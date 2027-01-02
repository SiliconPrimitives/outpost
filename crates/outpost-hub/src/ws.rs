use crate::http::check_bearer_token;
use crate::state::{HubState, WsTx};
use axum::{
    extract::{
        State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
};
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use outpost_protocol::*;
use semver::Version;
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tracing::{debug, info, warn};
use uuid::Uuid;

pub async fn ws_worker_handler(
    ws: WebSocketUpgrade,
    headers: HeaderMap,
    State(state): State<Arc<HubState>>,
) -> impl IntoResponse {
    if !check_bearer_token(&headers, state.config.worker_token.as_deref()) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    ws.on_upgrade(move |socket| handle_peer_socket(socket, state, PeerRole::Worker))
}

pub async fn ws_client_handler(
    ws: WebSocketUpgrade,
    headers: HeaderMap,
    State(state): State<Arc<HubState>>,
) -> impl IntoResponse {
    if !check_bearer_token(&headers, state.config.client_token.as_deref()) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    ws.on_upgrade(move |socket| handle_peer_socket(socket, state, PeerRole::Client))
}

async fn handle_peer_socket(mut socket: WebSocket, state: Arc<HubState>, expected_role: PeerRole) {
    // Step 1: Expect Hello handshake
    let hello = match tokio::time::timeout(Duration::from_secs(10), socket.recv()).await {
        Ok(Some(Ok(Message::Text(txt)))) => match serde_json::from_str::<HandshakeMessage>(&txt) {
            Ok(HandshakeMessage::Hello(h)) => h,
            _ => {
                let _ = socket.close().await;
                return;
            }
        },
        _ => {
            let _ = socket.close().await;
            return;
        }
    };

    if hello.role != expected_role {
        let reject = HandshakeMessage::HelloReject(HelloReject {
            code: ErrorCode::InvalidParams,
            hub_protocol_version: PROTOCOL_VERSION.to_string(),
            hub_app_version: APP_VERSION.to_string(),
            message: format!("expected role {:?}, got {:?}", expected_role, hello.role),
        });
        let _ = socket
            .send(Message::Text(serde_json::to_string(&reject).unwrap().into()))
            .await;
        let _ = socket.close().await;
        return;
    }

    let hub_proto = protocol_version();
    let hub_app = app_version();
    let peer_proto = match Version::parse(&hello.protocol_version) {
        Ok(v) => v,
        Err(e) => {
            let reject = HandshakeMessage::HelloReject(HelloReject {
                code: ErrorCode::IncompatibleProtocol,
                hub_protocol_version: PROTOCOL_VERSION.to_string(),
                hub_app_version: APP_VERSION.to_string(),
                message: format!("invalid protocol_version '{}': {e}", hello.protocol_version),
            });
            let _ = socket
                .send(Message::Text(serde_json::to_string(&reject).unwrap().into()))
                .await;
            let _ = socket.close().await;
            return;
        }
    };
    let peer_app = Version::parse(&hello.app_version).unwrap_or_else(|_| Version::new(0, 0, 0));

    let update_status = evaluate_peer_versions(&hub_proto, &hub_app, &peer_proto, &peer_app);
    if update_status == UpdateStatus::Incompatible {
        let reason = format!(
            "Incompatible protocol: peer is {} (app {}), hub is {} (app {}). Hub major must equal peer major and hub minor must be >= peer minor.",
            hello.protocol_version, hello.app_version, PROTOCOL_VERSION, APP_VERSION
        );
        warn!(peer_id = %hello.peer_id, role = ?hello.role, %reason, "rejected incompatible peer");
        state
            .record_incompatible_peer(IncompatiblePeerRecord {
                timestamp: Utc::now(),
                peer_id: hello.peer_id.clone(),
                role: hello.role,
                protocol_version: hello.protocol_version.clone(),
                app_version: hello.app_version.clone(),
                reason: reason.clone(),
            })
            .await;
        let reject = HandshakeMessage::HelloReject(HelloReject {
            code: ErrorCode::IncompatibleProtocol,
            hub_protocol_version: PROTOCOL_VERSION.to_string(),
            hub_app_version: APP_VERSION.to_string(),
            message: reason,
        });
        let _ = socket
            .send(Message::Text(serde_json::to_string(&reject).unwrap().into()))
            .await;
        let _ = socket.close().await;
        return;
    }

    let msg_text = if update_status == UpdateStatus::OutdatedCompatible {
        warn!(
            peer_id = %hello.peer_id,
            role = ?hello.role,
            peer_protocol = %hello.protocol_version,
            peer_app = %hello.app_version,
            hub_protocol = PROTOCOL_VERSION,
            hub_app = APP_VERSION,
            "connected peer is outdated (compatible); consider updating"
        );
        format!(
            "Connected (outdated compatible: peer app {} / protocol {}, hub app {} / protocol {})",
            hello.app_version, hello.protocol_version, APP_VERSION, PROTOCOL_VERSION
        )
    } else {
        "Connected".to_string()
    };

    let ack = HandshakeMessage::HelloAck(HelloAck {
        hub_protocol_version: PROTOCOL_VERSION.to_string(),
        hub_app_version: APP_VERSION.to_string(),
        update_status,
        heartbeat_interval_ms: state.config.heartbeat_interval_ms,
        message: msg_text,
    });
    if socket
        .send(Message::Text(serde_json::to_string(&ack).unwrap().into()))
        .await
        .is_err()
    {
        return;
    }

    let conn_id = Uuid::new_v4();
    let (mut ws_sink, mut ws_stream) = socket.split();
    let (ctl_tx, mut ctl_rx) = mpsc::channel::<Message>(256);
    let (bin_tx, mut bin_rx) = mpsc::channel::<Message>(32);
    let tx = WsTx {
        ctl: ctl_tx,
        bin: bin_tx,
    };

    // Priority writer: control/heartbeat frames preempt bulk binary data, and queued
    // frames are pipelined with feed() + single flush() for high throughput.
    let writer = tokio::spawn(async move {
        loop {
            let first = tokio::select! {
                biased;
                m = ctl_rx.recv() => m,
                m = bin_rx.recv() => m,
            };
            let Some(msg) = first else {
                break;
            };
            if ws_sink.feed(msg).await.is_err() {
                break;
            }
            let mut batched = 1usize;
            while batched < 16 {
                if let Ok(m) = ctl_rx.try_recv() {
                    if ws_sink.feed(m).await.is_err() {
                        return;
                    }
                    batched += 1;
                } else if let Ok(m) = bin_rx.try_recv() {
                    if ws_sink.feed(m).await.is_err() {
                        return;
                    }
                    batched += 1;
                } else {
                    break;
                }
            }
            if ws_sink.flush().await.is_err() {
                break;
            }
        }
    });

    match expected_role {
        PeerRole::Worker => {
            let worker_id = hello.peer_id.clone();
            state
                .register_worker(
                    worker_id.clone(),
                    conn_id,
                    hello.protocol_version,
                    hello.app_version,
                    update_status,
                    hello.traits,
                    tx.clone(),
                )
                .await;
            info!(worker_id = %worker_id, %conn_id, "worker registered");

            while let Some(Ok(frame)) = ws_stream.next().await {
                match frame {
                    Message::Text(text) => {
                        if let Ok(wire) = serde_json::from_str::<WireMessage>(&text) {
                            match wire {
                                WireMessage::Res { .. } => {
                                    state.resolve_worker_rpc(wire).await;
                                }
                                WireMessage::Evt { event, data } => {
                                    if event == "heartbeat" {
                                        state.record_worker_heartbeat(&worker_id, conn_id).await;
                                    } else if event == "task_finished" {
                                        if let (Some(sid), Some(active)) = (
                                            data.get("session_id").and_then(|v| v.as_str()),
                                            data.get("active_tasks").and_then(|v| v.as_u64()),
                                        ) {
                                            state
                                                .update_session_after_exec(
                                                    sid,
                                                    None,
                                                    Some(active as usize),
                                                    None,
                                                )
                                                .await;
                                            state
                                                .record_event(
                                                    "task_finished",
                                                    "info",
                                                    Some(worker_id.clone()),
                                                    Some(sid.to_string()),
                                                    format!("background task finished (active_tasks={active})"),
                                                )
                                                .await;
                                        }
                                    }
                                }
                                WireMessage::Req { id, method, .. } => {
                                    let resp = WireMessage::err(
                                        id,
                                        RpcError::new(
                                            ErrorCode::UnsupportedOperation,
                                            format!("hub does not handle worker request '{method}'"),
                                        ),
                                    );
                                    let _ = tx
                                        .send_ctl(Message::Text(
                                            serde_json::to_string(&resp).unwrap().into(),
                                        ))
                                        .await;
                                }
                            }
                        }
                    }
                    Message::Binary(bin) => {
                        state.relay_binary_frame(conn_id, bin).await;
                    }
                    Message::Ping(p) => {
                        let _ = tx.send_ctl(Message::Pong(p)).await;
                        state.record_worker_heartbeat(&worker_id, conn_id).await;
                    }
                    Message::Close(_) => break,
                    _ => {}
                }
            }

            state.unregister_worker(&worker_id, conn_id).await;
            info!(worker_id = %worker_id, %conn_id, "worker disconnected");
        }
        PeerRole::Client => {
            let peer_id = hello.peer_id.clone();
            state
                .register_client(
                    conn_id,
                    peer_id.clone(),
                    hello.protocol_version,
                    hello.app_version,
                    update_status,
                    tx.clone(),
                )
                .await;
            info!(client_id = %peer_id, %conn_id, "client connected");

            while let Some(Ok(frame)) = ws_stream.next().await {
                match frame {
                    Message::Text(text) => {
                        if let Ok(WireMessage::Req { id, method, params }) =
                            serde_json::from_str::<WireMessage>(&text)
                        {
                            let st = state.clone();
                            let tx_clone = tx.clone();
                            tokio::spawn(async move {
                                let response = match handle_client_rpc(
                                    &st,
                                    conn_id,
                                    &tx_clone,
                                    &method,
                                    params,
                                )
                                .await
                                {
                                    Ok(val) => WireMessage::ok(id, val),
                                    Err(err) => WireMessage::err(id, err),
                                };
                                let _ = tx_clone
                                    .send_ctl(Message::Text(
                                        serde_json::to_string(&response).unwrap().into(),
                                    ))
                                    .await;
                            });
                        }
                    }
                    Message::Binary(bin) => {
                        state.relay_binary_frame(conn_id, bin).await;
                    }
                    Message::Ping(p) => {
                        let _ = tx.send_ctl(Message::Pong(p)).await;
                    }
                    Message::Close(_) => break,
                    _ => {}
                }
            }

            state.unregister_client(conn_id).await;
            debug!(client_id = %peer_id, %conn_id, "client disconnected");
        }
    }

    writer.abort();
}

fn attach_session_notice(val: &mut Value, notice: Option<String>) {
    if let Some(n) = notice {
        if let Some(obj) = val.as_object_mut() {
            obj.insert("session_notice".to_string(), Value::String(n));
        }
    }
}

async fn handle_client_rpc(
    state: &Arc<HubState>,
    client_conn_id: Uuid,
    client_tx: &WsTx,
    method: &str,
    params: Value,
) -> Result<Value, RpcError> {
    match method {
        "hub.info" => Ok(serde_json::to_value(state.hub_info().await).unwrap()),
        "hub.list_workers" => {
            let p: ListWorkersParams = serde_json::from_value(params).unwrap_or_default();
            Ok(serde_json::to_value(state.list_workers(p).await).unwrap())
        }
        "session.start" => {
            let p: StartSessionParams = serde_json::from_value(params)
                .map_err(|e| RpcError::new(ErrorCode::InvalidParams, e.to_string()))?;
            let res = state.start_session(client_conn_id, p).await?;
            Ok(serde_json::to_value(res).unwrap())
        }
        "session.status" => {
            let p: SessionStatusParams = serde_json::from_value(params)
                .map_err(|e| RpcError::new(ErrorCode::InvalidParams, e.to_string()))?;
            let res = state.session_status(&p.session_id).await?;
            Ok(serde_json::to_value(res).unwrap())
        }
        "session.end" => {
            let p: EndSessionParams = serde_json::from_value(params)
                .map_err(|e| RpcError::new(ErrorCode::InvalidParams, e.to_string()))?;
            let res = if p.purge {
                state.purge_session(&p.session_id).await?
            } else {
                state.suspend_session(&p.session_id, "client_end_session").await?;
                EndSessionResult {
                    session_id: p.session_id,
                    purged: false,
                    state: Some(SessionState::Suspended),
                }
            };
            Ok(serde_json::to_value(res).unwrap())
        }
        // Standard forwarded session tools
        "session.run_command"
        | "session.manage_task"
        | "session.read_file"
        | "session.write_file"
        | "session.edit_file"
        | "session.list_dir"
        | "session.find_files"
        | "session.grep"
        | "session.git_refs" => {
            let session_id = params
                .get("session_id")
                .and_then(|v| v.as_str())
                .ok_or_else(|| RpcError::new(ErrorCode::InvalidParams, "missing session_id"))?
                .to_string();
            let (worker_id, notice) = state
                .ensure_session_active(&session_id, client_conn_id, None)
                .await?;
            let worker_method = method.replacen("session.", "worker.", 1);
            let timeout = if method == "session.run_command" {
                let wait_ms = params.get("wait_ms").and_then(|v| v.as_u64()).unwrap_or(10_000);
                Duration::from_millis(wait_ms.saturating_add(30_000))
            } else if method == "session.manage_task"
                && params.get("action").and_then(|v| v.as_str()) == Some("wait")
            {
                let wait_ms = params.get("wait_ms").and_then(|v| v.as_u64()).unwrap_or(30_000);
                Duration::from_millis(wait_ms.min(300_000).saturating_add(30_000))
            } else {
                Duration::from_secs(60)
            };
            let cmd_preview = if method == "session.run_command" {
                params
                    .get("command")
                    .and_then(|v| v.as_str())
                    .map(|c| {
                        let one_line = c.lines().next().unwrap_or(c).trim();
                        if one_line.chars().count() > 80 {
                            let trunc: String = one_line.chars().take(80).collect();
                            format!("{trunc}…")
                        } else {
                            one_line.to_string()
                        }
                    })
            } else {
                None
            };
            let mut val = match state
                .call_worker(&worker_id, &worker_method, params, timeout)
                .await
            {
                Ok(v) => v,
                Err(e) => {
                    if e.code == ErrorCode::SessionNotFound {
                        state.release_missing_session(&session_id).await;
                    }
                    state
                        .record_event(
                            "rpc_error",
                            "error",
                            Some(worker_id.clone()),
                            Some(session_id.clone()),
                            format!("{method} failed ({:?}): {}", e.code, e.message),
                        )
                        .await;
                    return Err(e);
                }
            };
            if let Some(cmd) = cmd_preview {
                let status = val.get("status").and_then(|v| v.as_str()).unwrap_or("ok");
                let detail = if status == "running" {
                    let tid = val.get("task_id").and_then(|v| v.as_str()).unwrap_or("?");
                    format!("cmd [{tid} running]: {cmd}")
                } else {
                    let code = val.get("exit_code").and_then(|v| v.as_i64()).unwrap_or(-1);
                    format!("cmd [exit {code}]: {cmd}")
                };
                let lvl = if val.get("exit_code").and_then(|v| v.as_i64()).unwrap_or(0) != 0 {
                    "warn"
                } else {
                    "info"
                };
                state
                    .record_event(
                        "command",
                        lvl,
                        Some(worker_id.clone()),
                        Some(session_id.clone()),
                        detail,
                    )
                    .await;
            }
            let new_cwd = val.get("cwd").and_then(|v| v.as_str()).map(|s| s.to_string());
            let active_tasks = val
                .get("active_tasks")
                .and_then(|v| v.as_u64())
                .map(|n| n as usize);
            state
                .update_session_after_exec(&session_id, new_cwd, active_tasks, None)
                .await;
            attach_session_notice(&mut val, notice);
            Ok(val)
        }
        // Client -> Worker binary uploads
        "session.put_file_prepare" | "session.git_sync_push_prepare" => {
            let session_id = params
                .get("session_id")
                .and_then(|v| v.as_str())
                .ok_or_else(|| RpcError::new(ErrorCode::InvalidParams, "missing session_id"))?
                .to_string();
            let (worker_id, notice) = state
                .ensure_session_active(&session_id, client_conn_id, None)
                .await?;
            let worker_method = method.replacen("session.", "worker.", 1);
            let mut val = match state
                .call_worker(&worker_id, &worker_method, params, Duration::from_secs(30))
                .await
            {
                Ok(v) => v,
                Err(e) => {
                    if e.code == ErrorCode::SessionNotFound {
                        state.release_missing_session(&session_id).await;
                    }
                    return Err(e);
                }
            };
            if let Some(stream_id_str) = val.get("stream_id").and_then(|v| v.as_str()) {
                if let Ok(stream_id) = Uuid::parse_str(stream_id_str) {
                    let worker_tx = {
                        let inner = state.inner.lock().await;
                        inner
                            .workers
                            .get(&worker_id)
                            .and_then(|w| w.ws_tx.clone())
                    };
                    if let Some(wtx) = worker_tx {
                        state
                            .register_stream_route(stream_id, client_conn_id, session_id.clone(), wtx)
                            .await;
                    }
                }
            }
            attach_session_notice(&mut val, notice);
            Ok(val)
        }
        "session.put_file_commit" | "session.git_sync_push_commit" => {
            let session_id = params
                .get("session_id")
                .and_then(|v| v.as_str())
                .ok_or_else(|| RpcError::new(ErrorCode::InvalidParams, "missing session_id"))?
                .to_string();
            let stream_id = params
                .get("stream_id")
                .and_then(|v| v.as_str())
                .and_then(|s| Uuid::parse_str(s).ok());
            let (worker_id, _) = state
                .ensure_session_active(&session_id, client_conn_id, None)
                .await?;
            let worker_method = method.replacen("session.", "worker.", 1);
            let res = state
                .call_worker(&worker_id, &worker_method, params, Duration::from_secs(3600))
                .await;
            if let Some(sid) = stream_id {
                state.remove_stream_route(&sid).await;
            }
            let val = res?;
            let synced_repo = val
                .get("remote_repo_path")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());
            let bytes = val.get("bytes_transferred").and_then(|v| v.as_u64()).unwrap_or(0);
            let evt_kind = if method == "session.git_sync_push_commit" {
                "git_sync"
            } else {
                "transfer"
            };
            let target = val
                .get("remote_repo_path")
                .or_else(|| val.get("remote_path"))
                .and_then(|v| v.as_str())
                .unwrap_or("?");
            state
                .record_event(
                    evt_kind,
                    "info",
                    Some(worker_id),
                    Some(session_id.clone()),
                    format!("{evt_kind} push -> {target} ({bytes} B)"),
                )
                .await;
            state
                .update_session_after_exec(&session_id, None, None, synced_repo)
                .await;
            Ok(val)
        }
        // Worker -> Client binary downloads
        "session.fetch_file" | "session.git_sync_pull" => {
            let session_id = params
                .get("session_id")
                .and_then(|v| v.as_str())
                .ok_or_else(|| RpcError::new(ErrorCode::InvalidParams, "missing session_id"))?
                .to_string();
            let stream_id = params
                .get("stream_id")
                .and_then(|v| v.as_str())
                .and_then(|s| Uuid::parse_str(s).ok())
                .ok_or_else(|| RpcError::new(ErrorCode::InvalidParams, "missing valid stream_id"))?;
            let (worker_id, notice) = state
                .ensure_session_active(&session_id, client_conn_id, None)
                .await?;
            let worker_conn_id = {
                let inner = state.inner.lock().await;
                inner
                    .workers
                    .get(&worker_id)
                    .map(|w| w.conn_id)
                    .ok_or_else(|| RpcError::new(ErrorCode::WorkerOffline, "worker offline"))?
            };
            state
                .register_stream_route(stream_id, worker_conn_id, session_id.clone(), client_tx.clone())
                .await;
            let worker_method = method.replacen("session.", "worker.", 1);
            let res = state
                .call_worker(&worker_id, &worker_method, params, Duration::from_secs(3600))
                .await;
            state.remove_stream_route(&stream_id).await;
            let mut val = match res {
                Ok(v) => v,
                Err(e) => {
                    if e.code == ErrorCode::SessionNotFound {
                        state.release_missing_session(&session_id).await;
                    }
                    return Err(e);
                }
            };
            let bytes = val.get("bytes_transferred").and_then(|v| v.as_u64()).unwrap_or(0);
            let evt_kind = if method == "session.git_sync_pull" {
                "git_sync"
            } else {
                "transfer"
            };
            state
                .record_event(
                    evt_kind,
                    "info",
                    Some(worker_id),
                    Some(session_id.clone()),
                    format!("{method} completed ({bytes} B)"),
                )
                .await;
            state
                .update_session_after_exec(&session_id, None, None, None)
                .await;
            attach_session_notice(&mut val, notice);
            Ok(val)
        }
        _ => Err(RpcError::new(
            ErrorCode::UnsupportedOperation,
            format!("unknown method '{method}'"),
        )),
    }
}
