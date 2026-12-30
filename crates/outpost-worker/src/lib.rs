pub mod config;
pub mod fs_tools;
pub mod git_sync;
pub mod platform;
pub mod session;

use anyhow::{Result, bail};
use config::WorkerConfig;
use futures_util::{SinkExt, StreamExt};
use outpost_protocol::*;
use serde_json::Value;
use session::{BinItem, WorkerRuntime, WorkerWsTx};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{Message, client::IntoClientRequest, http::HeaderValue},
};
use tracing::{error, info, warn};

/// Run the worker daemon with automatic reconnect backoff.
pub async fn run_worker(config: WorkerConfig) -> Result<()> {
    let runtime = WorkerRuntime::new(config);
    let mut backoff = Duration::from_secs(1);

    loop {
        match run_worker_once(runtime.clone()).await {
            Ok(()) => {
                info!("worker connection closed cleanly");
                backoff = Duration::from_secs(1);
            }
            Err(e) => {
                let msg = e.to_string();
                if msg.contains("INCOMPATIBLE_PROTOCOL") {
                    error!(error = %msg, "fatal protocol mismatch; stopping worker");
                    return Err(e);
                }
                warn!(error = %msg, retry_in_s = backoff.as_secs(), "worker disconnected; reconnecting");
            }
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(30));
    }
}

/// Connect once to the Hub, perform the SemVer handshake, and serve RPCs until disconnected.
pub async fn run_worker_once(runtime: Arc<WorkerRuntime>) -> Result<()> {
    let mut req = runtime.config.hub_url.as_str().into_client_request()?;
    if let Some(ref token) = runtime.config.token {
        req.headers_mut().insert(
            "Authorization",
            HeaderValue::from_str(&format!("Bearer {token}"))?,
        );
    }

    let (ws_stream, _) = connect_async_with_config(req, None, true).await?;
    let (mut ws_sink, mut ws_rx) = ws_stream.split();

    // Auto-detect traits and merge static overrides
    let mut traits = platform::detect_traits();
    traits.merge_overrides(&runtime.config.traits);

    let hello = HandshakeMessage::Hello(Hello {
        role: PeerRole::Worker,
        protocol_version: PROTOCOL_VERSION.to_string(),
        app_version: APP_VERSION.to_string(),
        peer_id: runtime.config.worker_id.clone(),
        traits,
    });
    ws_sink
        .send(Message::Text(serde_json::to_string(&hello)?.into()))
        .await?;

    let ack = match tokio::time::timeout(Duration::from_secs(10), ws_rx.next()).await {
        Ok(Some(Ok(Message::Text(txt)))) => match serde_json::from_str::<HandshakeMessage>(&txt)? {
            HandshakeMessage::HelloAck(ack) => ack,
            HandshakeMessage::HelloReject(rej) => {
                bail!("INCOMPATIBLE_PROTOCOL ({:?}): {}", rej.code, rej.message);
            }
            _ => bail!("unexpected handshake response"),
        },
        _ => bail!("timed out waiting for hub HelloAck"),
    };

    if ack.update_status == UpdateStatus::OutdatedCompatible {
        warn!(
            hub_protocol = %ack.hub_protocol_version,
            hub_app = %ack.hub_app_version,
            message = %ack.message,
            "worker connected but is outdated; please update"
        );
    } else {
        info!(
            worker_id = %runtime.config.worker_id,
            hub_protocol = %ack.hub_protocol_version,
            hub_app = %ack.hub_app_version,
            "worker connected to hub"
        );
    }

    let (ctl_tx, mut ctl_rx) = mpsc::channel::<Message>(256);
    let (bin_tx, mut bin_rx) = mpsc::channel::<BinItem>(32);
    let ws_tx = WorkerWsTx {
        ctl: ctl_tx.clone(),
        bin: bin_tx,
    };
    runtime.set_ws_tx(Some(ws_tx)).await;

    let writer = tokio::spawn(async move {
        let mut pending_flushes = Vec::new();
        loop {
            let mut need_flush = false;
            tokio::select! {
                biased;
                m = ctl_rx.recv() => {
                    let Some(msg) = m else { break };
                    if ws_sink.feed(msg).await.is_err() { break; }
                }
                b = bin_rx.recv() => {
                    let Some(item) = b else { break };
                    match item {
                        BinItem::Frame(msg) => {
                            if ws_sink.feed(msg).await.is_err() { break; }
                        }
                        BinItem::Flush(done) => {
                            pending_flushes.push(done);
                            need_flush = true;
                        }
                    }
                }
            }
            let mut batched = 1usize;
            while batched < 16 && !need_flush {
                if let Ok(m) = ctl_rx.try_recv() {
                    if ws_sink.feed(m).await.is_err() {
                        return;
                    }
                    batched += 1;
                } else if let Ok(item) = bin_rx.try_recv() {
                    match item {
                        BinItem::Frame(m) => {
                            if ws_sink.feed(m).await.is_err() {
                                return;
                            }
                            batched += 1;
                        }
                        BinItem::Flush(done) => {
                            pending_flushes.push(done);
                            need_flush = true;
                        }
                    }
                } else {
                    break;
                }
            }
            if ws_sink.flush().await.is_err() {
                break;
            }
            for done in pending_flushes.drain(..) {
                let _ = done.send(());
            }
        }
    });

    let hb_ms = ack.heartbeat_interval_ms.max(2_000);
    let hb_tx = ctl_tx.clone();
    let hb_task = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(hb_ms));
        loop {
            interval.tick().await;
            let evt = WireMessage::evt("heartbeat", serde_json::json!({}));
            if let Ok(txt) = serde_json::to_string(&evt) {
                if hb_tx.send(Message::Text(txt.into())).await.is_err() {
                    break;
                }
            }
        }
    });

    let rt_reap = runtime.clone();
    let stream_reaper = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(30));
        loop {
            interval.tick().await;
            rt_reap.reap_stale_streams().await;
        }
    });

    while let Some(frame_res) = ws_rx.next().await {
        let frame = match frame_res {
            Ok(f) => f,
            Err(e) => {
                stream_reaper.abort();
                hb_task.abort();
                writer.abort();
                runtime.set_ws_tx(None).await;
                runtime.cleanup_all_streams().await;
                return Err(e.into());
            }
        };
        match frame {
            Message::Text(text) => {
                if let Ok(WireMessage::Req { id, method, params }) =
                    serde_json::from_str::<WireMessage>(&text)
                {
                    let rt = runtime.clone();
                    let tx_c = ctl_tx.clone();
                    tokio::spawn(async move {
                        let resp = match dispatch_worker_rpc(&rt, &method, params).await {
                            Ok(val) => WireMessage::ok(id, val),
                            Err(err) => WireMessage::err(id, err),
                        };
                        let _ = tx_c
                            .send(Message::Text(serde_json::to_string(&resp).unwrap().into()))
                            .await;
                    });
                }
            }
            Message::Binary(bin) => {
                runtime.handle_incoming_binary(&bin).await;
            }
            Message::Ping(p) => {
                let _ = ctl_tx.send(Message::Pong(p)).await;
            }
            Message::Close(_) => break,
            _ => {}
        }
    }

    stream_reaper.abort();
    hb_task.abort();
    writer.abort();
    runtime.set_ws_tx(None).await;
    runtime.cleanup_all_streams().await;
    Ok(())
}

async fn dispatch_worker_rpc(
    rt: &Arc<WorkerRuntime>,
    method: &str,
    params: Value,
) -> Result<Value, RpcError> {
    match method {
        "worker.session_open" => {
            let p: WorkerSessionOpenParams = parse_params(params)?;
            to_val(rt.session_open(p).await?)
        }
        "worker.session_suspend" => {
            let p: WorkerSessionIdParams = parse_params(params)?;
            to_val(rt.session_suspend(p).await?)
        }
        "worker.session_purge" => {
            let p: WorkerSessionIdParams = parse_params(params)?;
            rt.session_purge(p).await?;
            Ok(serde_json::json!({ "purged": true }))
        }
        "worker.run_command" => {
            let p: RunCommandParams = parse_params(params)?;
            to_val(rt.run_command(p).await?)
        }
        "worker.manage_task" => {
            let p: ManageTaskParams = parse_params(params)?;
            to_val(rt.manage_task(p).await?)
        }
        "worker.read_file" => {
            let p: ReadFileParams = parse_params(params)?;
            let cwd = session_cwd(rt, &p.session_id).await?;
            to_val(fs_tools::read_file(&cwd, &rt.config.allowed_roots, &p)?)
        }
        "worker.write_file" => {
            let p: WriteFileParams = parse_params(params)?;
            let cwd = session_cwd(rt, &p.session_id).await?;
            to_val(fs_tools::write_file(&cwd, &rt.config.allowed_roots, &p)?)
        }
        "worker.edit_file" => {
            let p: EditFileParams = parse_params(params)?;
            let cwd = session_cwd(rt, &p.session_id).await?;
            to_val(fs_tools::edit_file(&cwd, &rt.config.allowed_roots, &p)?)
        }
        "worker.list_dir" => {
            let p: ListDirParams = parse_params(params)?;
            let cwd = session_cwd(rt, &p.session_id).await?;
            to_val(fs_tools::list_dir(&cwd, &rt.config.allowed_roots, &p)?)
        }
        "worker.find_files" => {
            let p: FindFilesParams = parse_params(params)?;
            let cwd = session_cwd(rt, &p.session_id).await?;
            to_val(fs_tools::find_files(&cwd, &rt.config.allowed_roots, &p)?)
        }
        "worker.grep" => {
            let p: GrepParams = parse_params(params)?;
            let cwd = session_cwd(rt, &p.session_id).await?;
            to_val(fs_tools::grep(&cwd, &rt.config.allowed_roots, &p)?)
        }
        "worker.put_file_prepare" => {
            let p: PutFilePrepareParams = parse_params(params)?;
            to_val(rt.put_file_prepare(p).await?)
        }
        "worker.put_file_commit" => {
            let p: PutFileCommitParams = parse_params(params)?;
            to_val(rt.put_file_commit(p).await?)
        }
        "worker.fetch_file" => {
            let p: FetchFileParams = parse_params(params)?;
            to_val(rt.fetch_file(p).await?)
        }
        "worker.git_refs" => {
            let p: GitRefsParams = parse_params(params)?;
            to_val(rt.git_refs(p).await?)
        }
        "worker.git_sync_push_prepare" => {
            let p: GitSyncPushPrepareParams = parse_params(params)?;
            to_val(rt.git_sync_push_prepare(p).await?)
        }
        "worker.git_sync_push_commit" => {
            let p: GitSyncPushCommitParams = parse_params(params)?;
            to_val(rt.git_sync_push_commit(p).await?)
        }
        "worker.git_sync_pull" => {
            let p: GitSyncPullParams = parse_params(params)?;
            to_val(rt.git_sync_pull(p).await?)
        }
        _ => Err(RpcError::new(
            ErrorCode::UnsupportedOperation,
            format!(
                "worker '{}' (protocol {}) does not support '{}'",
                rt.config.worker_id, PROTOCOL_VERSION, method
            ),
        )),
    }
}

async fn session_cwd(rt: &Arc<WorkerRuntime>, session_id: &str) -> Result<std::path::PathBuf, RpcError> {
    let sess = rt.get_session(session_id).await?;
    let cwd = sess.lock().await.cwd.clone();
    Ok(cwd)
}

fn parse_params<T: serde::de::DeserializeOwned>(v: Value) -> Result<T, RpcError> {
    serde_json::from_value(v).map_err(|e| RpcError::new(ErrorCode::InvalidParams, e.to_string()))
}

fn to_val<T: serde::Serialize>(v: T) -> Result<Value, RpcError> {
    serde_json::to_value(v).map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))
}
