use crate::git_local;
use crate::hub_client::HubClient;
use anyhow::Result;
use outpost_protocol::*;
use serde_json::{Value, json};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tracing::{debug, error};

pub async fn serve_stdio(client: Arc<HubClient>) -> Result<()> {
    // Establish initial hub connection eagerly so protocol mismatches fail fast
    if let Err(e) = client.connect().await {
        if e.to_string().contains("INCOMPATIBLE_PROTOCOL") {
            return Err(e);
        }
        error!(error = %e, "initial hub connection failed; will retry on tool calls");
    }

    let stdin = tokio::io::stdin();
    let mut stdout = tokio::io::stdout();
    let mut lines = BufReader::new(stdin).lines();

    while let Some(line) = lines.next_line().await? {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let req: Value = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(e) => {
                let err = json!({
                    "jsonrpc": "2.0",
                    "id": null,
                    "error": { "code": -32700, "message": format!("parse error: {e}") }
                });
                write_json_line(&mut stdout, &err).await?;
                continue;
            }
        };

        let id = req.get("id").cloned();
        let method = req.get("method").and_then(|m| m.as_str()).unwrap_or("");
        let params = req.get("params").cloned().unwrap_or(json!({}));
        debug!(%method, "mcp request");

        // Notifications have no id and expect no response
        if id.is_none() {
            continue;
        }
        let id = id.unwrap();

        let response = match method {
            "initialize" => {
                let proto = params
                    .get("protocolVersion")
                    .and_then(|v| v.as_str())
                    .unwrap_or("2024-11-05");
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "protocolVersion": proto,
                        "capabilities": {
                            "tools": {}
                        },
                        "serverInfo": {
                            "name": "outpost",
                            "version": APP_VERSION
                        }
                    }
                })
            }
            "ping" => json!({ "jsonrpc": "2.0", "id": id, "result": {} }),
            "tools/list" => json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": { "tools": tool_definitions() }
            }),
            "tools/call" => {
                let tool_name = params.get("name").and_then(|v| v.as_str()).unwrap_or("");
                let args = params.get("arguments").cloned().unwrap_or(json!({}));
                match dispatch_tool(&client, tool_name, args).await {
                    Ok(val) => {
                        let text = serde_json::to_string_pretty(&val).unwrap_or_default();
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "content": [{ "type": "text", "text": text }],
                                "isError": false
                            }
                        })
                    }
                    Err(rpc_err) => {
                        let text = serde_json::to_string_pretty(&rpc_err).unwrap_or_else(|_| rpc_err.to_string());
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "content": [{ "type": "text", "text": text }],
                                "isError": true
                            }
                        })
                    }
                }
            }
            _ => json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": { "code": -32601, "message": format!("method not found: {method}") }
            }),
        };

        write_json_line(&mut stdout, &response).await?;
    }

    Ok(())
}

async fn write_json_line(stdout: &mut tokio::io::Stdout, val: &Value) -> Result<()> {
    let mut s = serde_json::to_string(val)?;
    s.push('\n');
    stdout.write_all(s.as_bytes()).await?;
    stdout.flush().await?;
    Ok(())
}

pub async fn dispatch_tool(client: &HubClient, name: &str, args: Value) -> Result<Value, RpcError> {
    let default_timeout = Duration::from_secs(90);
    match name {
        "hub_info" => client.call_rpc("hub.info", json!({}), Duration::from_secs(15)).await,
        "list_workers" => client.call_rpc("hub.list_workers", args, Duration::from_secs(15)).await,
        "start_session" => {
            let wait_ms = args.get("wait_timeout_ms").and_then(|v| v.as_u64()).unwrap_or(30_000);
            client
                .call_rpc("session.start", args, Duration::from_millis(wait_ms + 30_000))
                .await
        }
        "session_status" => client.call_rpc("session.status", args, Duration::from_secs(15)).await,
        "end_session" => client.call_rpc("session.end", args, Duration::from_secs(30)).await,
        "run_command" => {
            let wait_ms = args.get("wait_ms").and_then(|v| v.as_u64()).unwrap_or(10_000);
            client
                .call_rpc(
                    "session.run_command",
                    args,
                    Duration::from_millis(wait_ms + 45_000),
                )
                .await
        }
        "manage_task" => client.call_rpc("session.manage_task", args, default_timeout).await,
        "read_file" => client.call_rpc("session.read_file", args, default_timeout).await,
        "write_file" => client.call_rpc("session.write_file", args, default_timeout).await,
        "edit_file" => client.call_rpc("session.edit_file", args, default_timeout).await,
        "list_dir" => client.call_rpc("session.list_dir", args, default_timeout).await,
        "find_files" => client.call_rpc("session.find_files", args, default_timeout).await,
        "grep" => client.call_rpc("session.grep", args, default_timeout).await,
        "put_file" => {
            let session_id = req_str(&args, "session_id")?;
            let local_path = req_str(&args, "local_path")?;
            let remote_path = req_str(&args, "remote_path")?;
            let overwrite = args.get("overwrite").and_then(|v| v.as_bool()).unwrap_or(false);
            let res = client
                .put_file(session_id, Path::new(local_path), remote_path, overwrite)
                .await?;
            Ok(serde_json::to_value(res).unwrap())
        }
        "fetch_file" => {
            let session_id = req_str(&args, "session_id")?;
            let remote_path = req_str(&args, "remote_path")?;
            let local_path = req_str(&args, "local_path")?;
            let overwrite = args.get("overwrite").and_then(|v| v.as_bool()).unwrap_or(false);
            let res = client
                .fetch_file(session_id, remote_path, Path::new(local_path), overwrite)
                .await?;
            Ok(serde_json::to_value(res).unwrap())
        }
        "git_sync_push" => {
            let session_id = req_str(&args, "session_id")?;
            let local_repo_path = req_str(&args, "local_repo_path")?;
            let repo_name = args.get("repo_name").and_then(|v| v.as_str());
            let force = args.get("force").and_then(|v| v.as_bool()).unwrap_or(false);
            let res = git_local::git_sync_push(
                client,
                session_id,
                Path::new(local_repo_path),
                repo_name,
                force,
            )
            .await?;
            Ok(serde_json::to_value(res).unwrap())
        }
        "git_sync_pull" => {
            let session_id = req_str(&args, "session_id")?;
            let repo_name = req_str(&args, "repo_name")?;
            let local_repo_path = req_str(&args, "local_repo_path")?;
            let dry_run = args.get("dry_run").and_then(|v| v.as_bool()).unwrap_or(false);
            let res = git_local::git_sync_pull(
                client,
                session_id,
                repo_name,
                Path::new(local_repo_path),
                dry_run,
            )
            .await?;
            Ok(serde_json::to_value(res).unwrap())
        }
        _ => Err(RpcError::new(
            ErrorCode::UnsupportedOperation,
            format!("unknown MCP tool '{name}'"),
        )),
    }
}

fn req_str<'a>(args: &'a Value, key: &str) -> Result<&'a str, RpcError> {
    args.get(key)
        .and_then(|v| v.as_str())
        .ok_or_else(|| RpcError::new(ErrorCode::InvalidParams, format!("missing required '{key}'")))
}

pub fn tool_definitions() -> Value {
    json!([
        {
            "name": "hub_info",
            "description": "Return Outpost Hub protocol/app version, worker & session counts, and outdated or incompatible peer notices.",
            "inputSchema": { "type": "object", "properties": {} }
        },
        {
            "name": "list_workers",
            "description": "List connected Outpost hardware workers, their traits, status (idle/busy/offline), queue depth, and software versions.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "match": { "type": "object", "additionalProperties": { "type": "string" }, "description": "Exact key-value trait attributes to match (e.g. {\"os\":\"linux\",\"arch\":\"aarch64\"})." },
                    "tags": { "type": "array", "items": { "type": "string" }, "description": "Required worker tags." },
                    "include_offline": { "type": "boolean" }
                }
            }
        },
        {
            "name": "start_session",
            "description": "Acquire an exclusive stateful session on a specific worker or any free worker matching hardware traits. Sessions isolate workdirs/worktrees and transparently hibernate when idle.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "worker_id": { "type": "string", "description": "Specific worker ID to lock (omit to select by traits)." },
                    "match": { "type": "object", "additionalProperties": { "type": "string" } },
                    "tags": { "type": "array", "items": { "type": "string" } },
                    "workspace": { "type": "string", "description": "Optional persistent named workspace to reuse across sessions." },
                    "cwd": { "type": "string", "description": "Optional initial working directory." },
                    "idle_lock_ttl_s": { "type": "integer", "description": "Seconds of idle (with no running tasks) before suspending and freeing the machine lock." },
                    "wait_timeout_ms": { "type": "integer", "description": "Milliseconds to wait in FIFO queue if worker is busy." },
                    "queue_ticket_id": { "type": "string", "description": "Ticket ID from a prior WORKER_BUSY response to preserve FIFO queue position." },
                    "persist_on_disconnect": { "type": "boolean", "description": "Keep running tasks alive if this client disconnects." },
                    "max_detached_ttl_s": { "type": "integer" }
                }
            }
        },
        {
            "name": "session_status",
            "description": "Inspect a session's state (active/suspended/purged), cwd, active tasks, idle time, and synced repositories.",
            "inputSchema": {
                "type": "object",
                "required": ["session_id"],
                "properties": { "session_id": { "type": "string" } }
            }
        },
        {
            "name": "end_session",
            "description": "End a session, terminating its tasks, releasing the worker lock, and purging its isolated session workdir/worktrees.",
            "inputSchema": {
                "type": "object",
                "required": ["session_id"],
                "properties": { "session_id": { "type": "string" } }
            }
        },
        {
            "name": "run_command",
            "description": "Execute a shell command in the session. Working directory (cd) and environment variables (export/source) persist across calls. Long commands automatically move to background tasks after wait_ms.",
            "inputSchema": {
                "type": "object",
                "required": ["session_id", "command"],
                "properties": {
                    "session_id": { "type": "string" },
                    "command": { "type": "string" },
                    "wait_ms": { "type": "integer", "description": "Milliseconds to wait before returning a background task_id (default 10000)." },
                    "timeout_ms": { "type": "integer", "description": "Optional hard execution timeout in ms." },
                    "is_daemon": { "type": "boolean", "description": "Set true for indefinite background servers." }
                }
            }
        },
        {
            "name": "manage_task",
            "description": "List, check status/logs, send stdin input to, or kill background tasks running inside a session.",
            "inputSchema": {
                "type": "object",
                "required": ["session_id", "action"],
                "properties": {
                    "session_id": { "type": "string" },
                    "action": { "type": "string", "enum": ["list", "status", "send_input", "kill"] },
                    "task_id": { "type": "string" },
                    "input": { "type": "string" },
                    "tail_bytes": { "type": "integer" }
                }
            }
        },
        {
            "name": "read_file",
            "description": "Read a file on the worker with line numbers (relative paths resolve against session cwd).",
            "inputSchema": {
                "type": "object",
                "required": ["session_id", "path"],
                "properties": {
                    "session_id": { "type": "string" },
                    "path": { "type": "string" },
                    "start_line": { "type": "integer" },
                    "end_line": { "type": "integer" },
                    "byte_offset": { "type": "integer" }
                }
            }
        },
        {
            "name": "write_file",
            "description": "Create, overwrite, or append to a file on the worker.",
            "inputSchema": {
                "type": "object",
                "required": ["session_id", "path", "content"],
                "properties": {
                    "session_id": { "type": "string" },
                    "path": { "type": "string" },
                    "content": { "type": "string" },
                    "overwrite": { "type": "boolean" },
                    "append": { "type": "boolean" }
                }
            }
        },
        {
            "name": "edit_file",
            "description": "Atomically apply exact target->replacement edits to a file on the worker.",
            "inputSchema": {
                "type": "object",
                "required": ["session_id", "path", "edits"],
                "properties": {
                    "session_id": { "type": "string" },
                    "path": { "type": "string" },
                    "edits": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "required": ["target", "replacement"],
                            "properties": {
                                "target": { "type": "string" },
                                "replacement": { "type": "string" }
                            }
                        }
                    }
                }
            }
        },
        {
            "name": "list_dir",
            "description": "List directory entries on the worker.",
            "inputSchema": {
                "type": "object",
                "required": ["session_id"],
                "properties": {
                    "session_id": { "type": "string" },
                    "path": { "type": "string" },
                    "max_depth": { "type": "integer" }
                }
            }
        },
        {
            "name": "find_files",
            "description": "Find files matching a glob pattern on the worker (respects .gitignore).",
            "inputSchema": {
                "type": "object",
                "required": ["session_id", "glob"],
                "properties": {
                    "session_id": { "type": "string" },
                    "glob": { "type": "string" },
                    "path": { "type": "string" },
                    "max_results": { "type": "integer" }
                }
            }
        },
        {
            "name": "grep",
            "description": "Search file contents by regex on the worker (respects .gitignore).",
            "inputSchema": {
                "type": "object",
                "required": ["session_id", "pattern"],
                "properties": {
                    "session_id": { "type": "string" },
                    "pattern": { "type": "string" },
                    "path": { "type": "string" },
                    "glob": { "type": "string" },
                    "case_insensitive": { "type": "boolean" },
                    "max_matches": { "type": "integer" }
                }
            }
        },
        {
            "name": "put_file",
            "description": "Stream a local file directly host-to-host onto the worker without passing file contents through LLM context.",
            "inputSchema": {
                "type": "object",
                "required": ["session_id", "local_path", "remote_path"],
                "properties": {
                    "session_id": { "type": "string" },
                    "local_path": { "type": "string" },
                    "remote_path": { "type": "string" },
                    "overwrite": { "type": "boolean" }
                }
            }
        },
        {
            "name": "fetch_file",
            "description": "Stream a remote file directly host-to-host from the worker onto local disk without passing file contents through LLM context.",
            "inputSchema": {
                "type": "object",
                "required": ["session_id", "remote_path", "local_path"],
                "properties": {
                    "session_id": { "type": "string" },
                    "remote_path": { "type": "string" },
                    "local_path": { "type": "string" },
                    "overwrite": { "type": "boolean" }
                }
            }
        },
        {
            "name": "git_sync_push",
            "description": "Sync a local Git repo (HEAD + uncommitted changes + non-ignored untracked files) into the session's isolated remote worktree via a delta bundle without creating local WIP commits. Preserves .gitignored build outputs and unchanged file mtimes.",
            "inputSchema": {
                "type": "object",
                "required": ["session_id", "local_repo_path"],
                "properties": {
                    "session_id": { "type": "string" },
                    "local_repo_path": { "type": "string" },
                    "repo_name": { "type": "string" },
                    "force": { "type": "boolean", "description": "Overwrite unsynced remote worktree edits." }
                }
            }
        },
        {
            "name": "git_sync_pull",
            "description": "Pull edits made in the session's remote worktree back into the local Git repository as uncommitted changes.",
            "inputSchema": {
                "type": "object",
                "required": ["session_id", "repo_name", "local_repo_path"],
                "properties": {
                    "session_id": { "type": "string" },
                    "repo_name": { "type": "string" },
                    "local_repo_path": { "type": "string" },
                    "dry_run": { "type": "boolean" }
                }
            }
        }
    ])
}
