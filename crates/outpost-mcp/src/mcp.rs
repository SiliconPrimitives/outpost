use crate::git_local;
use crate::hub_client::HubClient;
use crate::transfers::TransferManager;
use anyhow::Result;
use outpost_protocol::*;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{Mutex, mpsc};
use tracing::{debug, error, warn};

const WAIT_TASK_CHUNK_MS: u64 = 60_000;
const DEFAULT_OFFLINE_GRACE_MS: u64 = 300_000;
const INITIAL_RECONNECT_BACKOFF_MS: u64 = 500;
const MAX_RECONNECT_BACKOFF_MS: u64 = 10_000;

pub async fn serve_stdio(client: Arc<HubClient>) -> Result<()> {
    // Establish initial hub connection eagerly so protocol mismatches fail fast
    if let Err(e) = client.connect().await {
        if e.to_string().contains("INCOMPATIBLE_PROTOCOL") {
            return Err(e);
        }
        error!(error = %e, "initial hub connection failed; will retry on tool calls");
    }

    let transfers = Arc::new(TransferManager::new());
    let (out_tx, mut out_rx) = mpsc::channel::<Value>(256);
    let in_flight: Arc<Mutex<HashMap<String, tokio::task::AbortHandle>>> =
        Arc::new(Mutex::new(HashMap::new()));

    // Single stdout writer task so concurrent tool responses and notifications never interleave.
    let writer = tokio::spawn(async move {
        let mut stdout = tokio::io::stdout();
        while let Some(val) = out_rx.recv().await {
            if let Ok(mut s) = serde_json::to_string(&val) {
                s.push('\n');
                if stdout.write_all(s.as_bytes()).await.is_err() {
                    break;
                }
                if stdout.flush().await.is_err() {
                    break;
                }
            }
        }
    });

    let stdin = tokio::io::stdin();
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
                let _ = out_tx.send(err).await;
                continue;
            }
        };

        let id = req.get("id").cloned();
        let method = req.get("method").and_then(|m| m.as_str()).unwrap_or("");
        let params = req.get("params").cloned().unwrap_or(json!({}));
        debug!(%method, "mcp request");

        // Notifications have no id and expect no response
        if id.is_none() {
            if method == "notifications/cancelled" {
                if let Some(req_id) = params.get("requestId") {
                    let key = req_id.to_string();
                    if let Some(handle) = in_flight.lock().await.remove(&key) {
                        handle.abort();
                        debug!(request_id = %key, "cancelled in-flight MCP request");
                    }
                }
            }
            continue;
        }
        let id = id.unwrap();

        match method {
            "initialize" => {
                let proto = params
                    .get("protocolVersion")
                    .and_then(|v| v.as_str())
                    .unwrap_or("2024-11-05");
                let response = json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "protocolVersion": proto,
                        "capabilities": {
                            "tools": {},
                            "logging": {}
                        },
                        "serverInfo": {
                            "name": "outpost",
                            "version": APP_VERSION
                        },
                        "instructions": "OUTPOST WORKFLOW: (1) Open ONE session per target hardware worker with start_session (passing your Conversation/Session ID as caller_id if available) and REUSE that session_id throughout the conversation; calling start_session with the same caller_id automatically resumes your existing warm session across restarts or /compact, and end_session suspends by default (pass purge=true only to delete the workspace). (2) Prefer Outpost's structured file/search tools (read_file, list_dir, find_files, grep, edit_file, write_file) over single-purpose cat/sed/head/ls/find/grep shell commands—they resolve paths relative to session cwd, include line numbers, handle truncation cleanly, and respect .gitignore. (3) Export repeated env vars once in the session instead of prefixing every run_command. (4) For long-running background commands, call wait_task(session_id, task_id) instead of polling manage_task(action='status') or scheduling long timers (and use wait_transfer(transfer_id) for background put_file/fetch_file transfers)."
                    }
                });
                let _ = out_tx.send(response).await;
            }
            "ping" => {
                let _ = out_tx
                    .send(json!({ "jsonrpc": "2.0", "id": id, "result": {} }))
                    .await;
            }
            "tools/list" => {
                let _ = out_tx
                    .send(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": { "tools": tool_definitions() }
                    }))
                    .await;
            }
            "tools/call" => {
                let tool_name = params
                    .get("name")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let mut args = params.get("arguments").cloned().unwrap_or(json!({}));
                let meta = params.get("_meta").cloned();
                let progress_token = meta.as_ref().and_then(|m| m.get("progressToken")).cloned();
                if tool_name == "start_session" {
                    inject_implicit_caller_id(&mut args, meta.as_ref());
                }

                let client_c = client.clone();
                let transfers_c = transfers.clone();
                let out_tx_c = out_tx.clone();
                let in_flight_c = in_flight.clone();
                let id_key = id.to_string();
                let id_key_c = id_key.clone();

                // Hold the map lock across spawn+insert so a fast tool cannot remove before insert.
                let mut map = in_flight.lock().await;
                let handle = tokio::spawn(async move {
                    let response = match dispatch_tool_with_transfers(
                        &client_c,
                        &transfers_c,
                        Some(out_tx_c.clone()),
                        progress_token,
                        &tool_name,
                        args,
                    )
                    .await
                    {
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
                            let text = serde_json::to_string_pretty(&rpc_err)
                                .unwrap_or_else(|_| rpc_err.to_string());
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "content": [{ "type": "text", "text": text }],
                                    "isError": true
                                }
                            })
                        }
                    };
                    in_flight_c.lock().await.remove(&id_key_c);
                    let _ = out_tx_c.send(response).await;
                });
                map.insert(id_key, handle.abort_handle());
            }
            _ => {
                let _ = out_tx
                    .send(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": { "code": -32601, "message": format!("method not found: {method}") }
                    }))
                    .await;
            }
        }
    }

    // Abort any remaining in-flight tool calls on stdin EOF so stdout closes cleanly.
    for (_, handle) in in_flight.lock().await.drain() {
        handle.abort();
    }
    drop(out_tx);
    let _ = writer.await;
    Ok(())
}

pub async fn dispatch_tool(
    client: &Arc<HubClient>,
    name: &str,
    args: Value,
) -> Result<Value, RpcError> {
    let transfers = TransferManager::new();
    dispatch_tool_with_transfers(client, &transfers, None, None, name, args).await
}

pub async fn dispatch_tool_with_transfers(
    client: &Arc<HubClient>,
    transfers: &TransferManager,
    notify_tx: Option<mpsc::Sender<Value>>,
    progress_token: Option<Value>,
    name: &str,
    args: Value,
) -> Result<Value, RpcError> {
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
        "manage_task" => {
            let timeout = if args.get("action").and_then(|v| v.as_str()) == Some("wait") {
                let wait_ms = args.get("wait_ms").and_then(|v| v.as_u64()).unwrap_or(30_000);
                Duration::from_millis(wait_ms.min(300_000) + 45_000)
            } else {
                default_timeout
            };
            client.call_rpc("session.manage_task", args, timeout).await
        }
        "wait_task" => wait_for_task(client, args, notify_tx, progress_token).await,
        "read_file" => client.call_rpc("session.read_file", args, default_timeout).await,
        "write_file" => client.call_rpc("session.write_file", args, default_timeout).await,
        "edit_file" => client.call_rpc("session.edit_file", args, default_timeout).await,
        "list_dir" => client.call_rpc("session.list_dir", args, default_timeout).await,
        "find_files" => client.call_rpc("session.find_files", args, default_timeout).await,
        "grep" => client.call_rpc("session.grep", args, default_timeout).await,
        "put_file" => {
            let session_id = req_str(&args, "session_id")?.to_string();
            let local_path = PathBuf::from(req_str(&args, "local_path")?);
            let remote_path = req_str(&args, "remote_path")?.to_string();
            let overwrite = args.get("overwrite").and_then(|v| v.as_bool()).unwrap_or(false);
            let background = args.get("background").and_then(|v| v.as_bool()).unwrap_or(false);
            let wait_ms = args.get("wait_ms").and_then(|v| v.as_u64());
            let snap = transfers
                .start_put(
                    client.clone(),
                    notify_tx,
                    progress_token,
                    session_id,
                    local_path,
                    remote_path,
                    overwrite,
                    background,
                    wait_ms,
                )
                .await?;
            Ok(serde_json::to_value(snap).unwrap())
        }
        "fetch_file" => {
            let session_id = req_str(&args, "session_id")?.to_string();
            let remote_path = req_str(&args, "remote_path")?.to_string();
            let local_path = PathBuf::from(req_str(&args, "local_path")?);
            let overwrite = args.get("overwrite").and_then(|v| v.as_bool()).unwrap_or(false);
            let background = args.get("background").and_then(|v| v.as_bool()).unwrap_or(false);
            let wait_ms = args.get("wait_ms").and_then(|v| v.as_u64());
            let snap = transfers
                .start_fetch(
                    client.clone(),
                    notify_tx,
                    progress_token,
                    session_id,
                    remote_path,
                    local_path,
                    overwrite,
                    background,
                    wait_ms,
                )
                .await?;
            Ok(serde_json::to_value(snap).unwrap())
        }
        "manage_transfer" => {
            let action = req_str(&args, "action")?;
            let transfer_id = args.get("transfer_id").and_then(|v| v.as_str());
            let wait_ms = args.get("wait_ms").and_then(|v| v.as_u64());
            transfers
                .manage(action, transfer_id, wait_ms, notify_tx, progress_token)
                .await
        }
        "wait_transfer" => {
            let transfer_id = req_str(&args, "transfer_id")?;
            let timeout_ms = args.get("timeout_ms").and_then(|v| v.as_u64());
            let snap = transfers
                .wait_until_done(transfer_id, timeout_ms, notify_tx, progress_token)
                .await?;
            Ok(serde_json::to_value(snap).unwrap())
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

fn is_terminal_wait_error(code: &ErrorCode) -> bool {
    matches!(
        code,
        ErrorCode::SessionNotFound
            | ErrorCode::SessionPurged
            | ErrorCode::WorkerNotFound
            | ErrorCode::InvalidParams
            | ErrorCode::Unauthorized
            | ErrorCode::IncompatibleProtocol
            | ErrorCode::UnsupportedOperation
    )
}

async fn emit_wait_progress(
    notify_tx: &Option<mpsc::Sender<Value>>,
    progress_token: &Option<Value>,
    elapsed_s: u64,
    message: String,
) {
    if let (Some(tx), Some(tok)) = (notify_tx, progress_token) {
        let _ = tx
            .send(json!({
                "jsonrpc": "2.0",
                "method": "notifications/progress",
                "params": {
                    "progressToken": tok,
                    "progress": elapsed_s,
                    "message": message
                }
            }))
            .await;
    }
}

async fn wait_for_task(
    client: &Arc<HubClient>,
    args: Value,
    notify_tx: Option<mpsc::Sender<Value>>,
    progress_token: Option<Value>,
) -> Result<Value, RpcError> {
    let session_id = req_str(&args, "session_id")?.to_string();
    let task_id = req_str(&args, "task_id")?.to_string();
    let timeout_ms = args.get("timeout_ms").and_then(|v| v.as_u64()).unwrap_or(0);
    let tail_bytes = args.get("tail_bytes").and_then(|v| v.as_u64()).unwrap_or(8192);
    let offline_grace_ms = args
        .get("offline_grace_ms")
        .and_then(|v| v.as_u64())
        .unwrap_or(DEFAULT_OFFLINE_GRACE_MS);

    let started = Instant::now();
    let deadline = if timeout_ms > 0 {
        Some(started + Duration::from_millis(timeout_ms))
    } else {
        None
    };

    let mut offline_since: Option<Instant> = None;
    let mut backoff_ms = INITIAL_RECONNECT_BACKOFF_MS;
    let mut reconnect_count: u64 = 0;

    loop {
        let chunk_wait_ms = match deadline {
            Some(dl) => {
                let now = Instant::now();
                if now >= dl {
                    1
                } else {
                    let rem = (dl - now).as_millis() as u64;
                    WAIT_TASK_CHUNK_MS.min(rem.max(1))
                }
            }
            None => WAIT_TASK_CHUNK_MS,
        };

        let rpc_params = json!({
            "session_id": session_id,
            "action": "wait",
            "task_id": task_id,
            "wait_ms": chunk_wait_ms,
            "tail_bytes": tail_bytes,
        });
        let rpc_timeout = Duration::from_millis(chunk_wait_ms + 45_000);

        match client
            .call_rpc("session.manage_task", rpc_params, rpc_timeout)
            .await
        {
            Ok(mut val) => {
                offline_since = None;
                backoff_ms = INITIAL_RECONNECT_BACKOFF_MS;

                let status = val
                    .get("task")
                    .and_then(|t| t.get("status"))
                    .and_then(|s| s.as_str());

                let finished = status != Some("running");
                let timed_out = deadline.is_some_and(|dl| Instant::now() >= dl);

                if finished || timed_out {
                    if let Some(obj) = val.as_object_mut() {
                        let elapsed = (started.elapsed().as_secs_f64() * 100.0).round() / 100.0;
                        obj.insert("elapsed_wait_seconds".to_string(), json!(elapsed));
                        if reconnect_count > 0 {
                            obj.insert("reconnect_count".to_string(), json!(reconnect_count));
                        }
                        if !finished && timed_out {
                            obj.insert("wait_timed_out".to_string(), json!(true));
                        }
                    }
                    return Ok(val);
                }

                let elapsed_s = started.elapsed().as_secs();
                emit_wait_progress(
                    &notify_tx,
                    &progress_token,
                    elapsed_s,
                    format!("{task_id} still running ({elapsed_s}s elapsed)"),
                )
                .await;
            }
            Err(err) => {
                if is_terminal_wait_error(&err.code) {
                    if err.code == ErrorCode::InvalidParams
                        && err.message.contains("not found")
                    {
                        return Err(RpcError::new(
                            ErrorCode::InvalidParams,
                            format!(
                                "{} (the worker may have restarted or crashed, or the task_id is invalid)",
                                err.message
                            ),
                        ));
                    }
                    return Err(err);
                }

                let first_offline = *offline_since.get_or_insert_with(Instant::now);
                reconnect_count += 1;
                let offline_elapsed = first_offline.elapsed();

                if offline_elapsed >= Duration::from_millis(offline_grace_ms) {
                    return Err(RpcError::new(
                        err.code,
                        format!(
                            "wait_task gave up after {:.1}s offline ({reconnect_count} retries): {}",
                            offline_elapsed.as_secs_f64(),
                            err.message
                        ),
                    ));
                }

                if let Some(dl) = deadline {
                    if Instant::now() >= dl {
                        return Err(RpcError::new(
                            ErrorCode::Timeout,
                            format!(
                                "wait_task timed out after {timeout_ms}ms while reconnecting: {}",
                                err.message
                            ),
                        ));
                    }
                }

                warn!(
                    session_id = %session_id,
                    task_id = %task_id,
                    retry = reconnect_count,
                    error = %err,
                    "wait_task transient disconnect; reconnecting"
                );
                let elapsed_s = started.elapsed().as_secs();
                emit_wait_progress(
                    &notify_tx,
                    &progress_token,
                    elapsed_s,
                    format!(
                        "{task_id} waiting for hub/worker reconnect (retry {reconnect_count}, {:.0}s offline)",
                        offline_elapsed.as_secs_f64()
                    ),
                )
                .await;

                let mut sleep_dur = Duration::from_millis(backoff_ms);
                let grace_rem = Duration::from_millis(offline_grace_ms).saturating_sub(offline_elapsed);
                sleep_dur = sleep_dur.min(grace_rem);
                if let Some(dl) = deadline {
                    let dl_rem = dl.saturating_duration_since(Instant::now());
                    sleep_dur = sleep_dur.min(dl_rem);
                }
                if !sleep_dur.is_zero() {
                    tokio::time::sleep(sleep_dur).await;
                }
                backoff_ms = (backoff_ms * 2).min(MAX_RECONNECT_BACKOFF_MS);
            }
        }
    }
}

/// Automatically fill `caller_id` on `start_session` if the caller did not pass one explicitly:
/// 1. Explicit `args.caller_id` (highest priority — e.g. Antigravity Conversation ID)
/// 2. MCP `_meta` session ID (`ai.opencode/sessionID`, `sessionId`, `session_id`, `conversationId`, `conversation_id`)
/// 3. `OUTPOST_CALLER_ID` environment variable
pub fn inject_implicit_caller_id(args: &mut Value, meta: Option<&Value>) {
    let Some(obj) = args.as_object_mut() else {
        return;
    };
    let has_explicit = obj
        .get("caller_id")
        .and_then(|v| v.as_str())
        .is_some_and(|s| !s.trim().is_empty());
    if has_explicit {
        return;
    }

    if let Some(m) = meta.and_then(|v| v.as_object()) {
        for key in [
            "ai.opencode/sessionID",
            "sessionId",
            "session_id",
            "conversationId",
            "conversation_id",
        ] {
            if let Some(id) = m
                .get(key)
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                obj.insert("caller_id".to_string(), Value::String(id.to_string()));
                return;
            }
        }
    }

    if let Ok(env_id) = std::env::var("OUTPOST_CALLER_ID") {
        let trimmed = env_id.trim();
        if !trimmed.is_empty() {
            obj.insert("caller_id".to_string(), Value::String(trimmed.to_string()));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_inject_implicit_caller_id_from_opencode_meta() {
        let mut args = json!({ "worker_id": "linux-gpu-01" });
        let meta = json!({ "ai.opencode/sessionID": "ses_abc123" });
        inject_implicit_caller_id(&mut args, Some(&meta));
        assert_eq!(args["caller_id"].as_str(), Some("ses_abc123"));
    }

    #[test]
    fn test_explicit_caller_id_takes_precedence_over_meta() {
        let mut args = json!({ "worker_id": "linux-gpu-01", "caller_id": "conv-explicit" });
        let meta = json!({ "ai.opencode/sessionID": "ses_ignored" });
        inject_implicit_caller_id(&mut args, Some(&meta));
        assert_eq!(args["caller_id"].as_str(), Some("conv-explicit"));
    }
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
            "description": "Acquire or resume a stateful session on a specific worker or any free worker matching hardware traits. Pass your Conversation/Session ID as caller_id (if available in your context) so Outpost automatically resumes your existing warm session, worktree, and build caches across tasks, restarts, or compaction. Reuse the returned session_id across tool calls.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "worker_id": { "type": "string", "description": "Specific worker ID to lock (omit to select by traits)." },
                    "match": { "type": "object", "additionalProperties": { "type": "string" } },
                    "tags": { "type": "array", "items": { "type": "string" } },
                    "caller_id": { "type": "string", "description": "Your current Conversation/Session ID from system context (e.g. Conversation ID UUID), or a stable key like '<repo>:<branch>' if your harness does not expose one. Used to automatically resume your existing session on this worker." },
                    "force_new": { "type": "boolean", "description": "Force creating a brand-new session even if an existing session for caller_id exists." },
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
            "description": "Release the worker lock for a session. By default (purge=false) this suspends the session—freeing the machine immediately for other agents while preserving its cwd, git worktree, and build cache for instant resume (until 24h TTL). Pass purge=true only when you want to permanently delete the session workspace.",
            "inputSchema": {
                "type": "object",
                "required": ["session_id"],
                "properties": {
                    "session_id": { "type": "string" },
                    "purge": { "type": "boolean", "description": "If true, permanently delete the session's workdir and git worktrees instead of suspending (default false)." }
                }
            }
        },
        {
            "name": "run_command",
            "description": "Execute a shell command in the session. Working directory (cd) and environment variables (export/source) persist across calls—export shared env vars once instead of repeating them on every call. Long commands automatically move to background tasks after wait_ms—call wait_task(session_id, task_id) to wait for completion instead of polling manage_task(action='status') or setting long timers. For reading, listing, or searching remote files, prefer read_file, list_dir, find_files, and grep instead of single-purpose cat/sed/head/ls/find/grep commands.",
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
            "description": "List, inspect status/logs, wait briefly, send stdin input to, or kill background tasks running inside a session. For waiting until a long-running task completes, prefer wait_task over polling action='status'.",
            "inputSchema": {
                "type": "object",
                "required": ["session_id", "action"],
                "properties": {
                    "session_id": { "type": "string" },
                    "action": { "type": "string", "enum": ["list", "status", "wait", "send_input", "kill"] },
                    "task_id": { "type": "string" },
                    "input": { "type": "string" },
                    "tail_bytes": { "type": "integer" },
                    "wait_ms": { "type": "integer", "description": "For action='wait': milliseconds to wait for task exit before returning (default 30000, max 300000)." }
                }
            }
        },
        {
            "name": "wait_task",
            "description": "Wait until a background remote command finishes and return its exit code and tail output. Automatically reconnects across transient Hub/Worker WebSocket disconnects (up to offline_grace_ms) and fails fast if the task disappears (e.g., worker restart). Designed to be configured with background='always' in harnesses that support backgrounded MCP tools so the agent wakes reactively on completion with zero polling.",
            "inputSchema": {
                "type": "object",
                "required": ["session_id", "task_id"],
                "properties": {
                    "session_id": { "type": "string" },
                    "task_id": { "type": "string" },
                    "timeout_ms": { "type": "integer", "description": "Optional maximum wait time in ms (0 or omitted = wait until the task finishes)." },
                    "tail_bytes": { "type": "integer", "description": "Maximum bytes of task log tail to return on completion (default 8192)." },
                    "offline_grace_ms": { "type": "integer", "description": "Milliseconds to keep retrying if Hub or Worker disconnects before giving up (default 300000 = 5 minutes)." }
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
            "description": "Stream a local file directly host-to-host onto the worker without passing file contents through LLM context. Small files finish inline; large files (or background=true) run asynchronously and return a transfer_id manageable via manage_transfer.",
            "inputSchema": {
                "type": "object",
                "required": ["session_id", "local_path", "remote_path"],
                "properties": {
                    "session_id": { "type": "string" },
                    "local_path": { "type": "string" },
                    "remote_path": { "type": "string" },
                    "overwrite": { "type": "boolean" },
                    "background": { "type": "boolean", "description": "Return immediately with a transfer_id and run the upload in the background." },
                    "wait_ms": { "type": "integer", "description": "Milliseconds to wait before returning status=running with transfer_id (default 30000)." }
                }
            }
        },
        {
            "name": "fetch_file",
            "description": "Stream a remote file directly host-to-host from the worker onto local disk without passing file contents through LLM context. Small files finish inline; large files (or background=true) run asynchronously and return a transfer_id manageable via manage_transfer.",
            "inputSchema": {
                "type": "object",
                "required": ["session_id", "remote_path", "local_path"],
                "properties": {
                    "session_id": { "type": "string" },
                    "remote_path": { "type": "string" },
                    "local_path": { "type": "string" },
                    "overwrite": { "type": "boolean" },
                    "background": { "type": "boolean", "description": "Return immediately with a transfer_id and run the download in the background." },
                    "wait_ms": { "type": "integer", "description": "Milliseconds to wait before returning status=running with transfer_id (default 30000)." }
                }
            }
        },
        {
            "name": "manage_transfer",
            "description": "List, inspect progress (bytes, percent, MiB/s, ETA), wait briefly, or cancel background put_file / fetch_file transfers. For waiting until a large transfer completes, prefer wait_transfer.",
            "inputSchema": {
                "type": "object",
                "required": ["action"],
                "properties": {
                    "action": { "type": "string", "enum": ["list", "status", "wait", "cancel"] },
                    "transfer_id": { "type": "string" },
                    "wait_ms": { "type": "integer", "description": "For action=wait: milliseconds to wait for completion (default 30000, max 300000)." }
                }
            }
        },
        {
            "name": "wait_transfer",
            "description": "Wait until a background put_file or fetch_file transfer completes (or fails/cancels) and return its final TransferSnapshot (bytes, rate, sha256). Designed to be configured with background='always' in harnesses that support backgrounded MCP tools.",
            "inputSchema": {
                "type": "object",
                "required": ["transfer_id"],
                "properties": {
                    "transfer_id": { "type": "string" },
                    "timeout_ms": { "type": "integer", "description": "Optional maximum wait time in ms (0 or omitted = wait until the transfer finishes)." }
                }
            }
        },
        {
            "name": "git_sync_push",
            "description": "Sync a local Git repo (HEAD + uncommitted changes + non-ignored untracked files) into the session's isolated remote worktree via a delta bundle without creating local WIP commits. Reuse the same session_id across edit/build cycles so incremental builds, .gitignored build outputs (target/, build/), and unchanged file mtimes are preserved.",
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
