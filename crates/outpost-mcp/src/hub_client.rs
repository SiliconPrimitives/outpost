use crate::config::ClientConfig;
use anyhow::{Result, bail};
use futures_util::{SinkExt, StreamExt};
use outpost_protocol::*;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fs::File;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, mpsc, oneshot};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Message, client::IntoClientRequest, http::HeaderValue},
};
use tracing::{info, warn};
use uuid::Uuid;

struct DownloadReceiver {
    temp_path: PathBuf,
    file: File,
    hasher: Sha256,
    bytes: u64,
    finished: bool,
    aborted: bool,
    eof_notify: Option<oneshot::Sender<Result<(u64, String), RpcError>>>,
}

struct ActiveConn {
    ws_tx: mpsc::Sender<Message>,
    reader_handle: tokio::task::JoinHandle<()>,
    writer_handle: tokio::task::JoinHandle<()>,
}

pub struct HubClient {
    config: ClientConfig,
    conn: Mutex<Option<ActiveConn>>,
    pending: Arc<Mutex<HashMap<Uuid, oneshot::Sender<WireMessage>>>>,
    downloads: Arc<Mutex<HashMap<Uuid, DownloadReceiver>>>,
}

impl HubClient {
    pub fn new(config: ClientConfig) -> Arc<Self> {
        Arc::new(Self {
            config,
            conn: Mutex::new(None),
            pending: Arc::new(Mutex::new(HashMap::new())),
            downloads: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    pub async fn connect(&self) -> Result<HelloAck> {
        let mut req = self.config.hub_url.as_str().into_client_request()?;
        if let Some(ref token) = self.config.token {
            req.headers_mut().insert(
                "Authorization",
                HeaderValue::from_str(&format!("Bearer {token}"))?,
            );
        }

        let (ws_stream, _) = connect_async(req).await?;
        let (mut ws_sink, mut ws_rx) = ws_stream.split();

        let hello = HandshakeMessage::Hello(Hello {
            role: PeerRole::Client,
            protocol_version: PROTOCOL_VERSION.to_string(),
            app_version: APP_VERSION.to_string(),
            peer_id: self.config.client_id.clone(),
            traits: Traits::default(),
        });
        ws_sink
            .send(Message::Text(serde_json::to_string(&hello)?.into()))
            .await?;

        let ack = match tokio::time::timeout(Duration::from_secs(10), ws_rx.next()).await {
            Ok(Some(Ok(Message::Text(txt)))) => {
                match serde_json::from_str::<HandshakeMessage>(&txt)? {
                    HandshakeMessage::HelloAck(ack) => ack,
                    HandshakeMessage::HelloReject(rej) => {
                        bail!("INCOMPATIBLE_PROTOCOL ({:?}): {}", rej.code, rej.message);
                    }
                    _ => bail!("unexpected handshake response"),
                }
            }
            _ => bail!("timed out waiting for hub HelloAck"),
        };

        if ack.update_status == UpdateStatus::OutdatedCompatible {
            warn!(
                hub_protocol = %ack.hub_protocol_version,
                hub_app = %ack.hub_app_version,
                message = %ack.message,
                "MCP client connected but is outdated"
            );
        } else {
            info!(
                hub_protocol = %ack.hub_protocol_version,
                hub_app = %ack.hub_app_version,
                "MCP client connected to hub"
            );
        }

        let (tx, mut rx) = mpsc::channel::<Message>(256);
        let writer_handle = tokio::spawn(async move {
            while let Some(m) = rx.recv().await {
                if ws_sink.send(m).await.is_err() {
                    break;
                }
            }
        });

        let pending = self.pending.clone();
        let downloads = self.downloads.clone();
        let tx_pong = tx.clone();
        let reader_handle = tokio::spawn(async move {
            while let Some(Ok(frame)) = ws_rx.next().await {
                match frame {
                    Message::Text(text) => {
                        if let Ok(wire) = serde_json::from_str::<WireMessage>(&text) {
                            if let WireMessage::Res { id, .. } = &wire {
                                let sender = pending.lock().await.remove(id);
                                if let Some(s) = sender {
                                    let _ = s.send(wire);
                                }
                            }
                        }
                    }
                    Message::Binary(bin) => {
                        handle_download_binary(&downloads, &bin).await;
                    }
                    Message::Ping(p) => {
                        let _ = tx_pong.send(Message::Pong(p)).await;
                    }
                    Message::Close(_) => break,
                    _ => {}
                }
            }
            // Fail any in-flight RPCs on disconnect
            let mut p = pending.lock().await;
            p.clear();
        });

        let mut guard = self.conn.lock().await;
        if let Some(old) = guard.take() {
            old.reader_handle.abort();
            old.writer_handle.abort();
        }
        *guard = Some(ActiveConn {
            ws_tx: tx,
            reader_handle,
            writer_handle,
        });

        Ok(ack)
    }

    async fn get_ws_tx(&self) -> Result<mpsc::Sender<Message>, RpcError> {
        {
            let guard = self.conn.lock().await;
            if let Some(ref c) = *guard {
                if !c.ws_tx.is_closed() {
                    return Ok(c.ws_tx.clone());
                }
            }
        }
        self.connect()
            .await
            .map_err(|e| RpcError::new(ErrorCode::WorkerOffline, format!("hub connect failed: {e}")))?;
        let guard = self.conn.lock().await;
        guard
            .as_ref()
            .map(|c| c.ws_tx.clone())
            .ok_or_else(|| RpcError::new(ErrorCode::WorkerOffline, "hub not connected"))
    }

    pub async fn call_rpc(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, RpcError> {
        let tx = self.get_ws_tx().await?;
        let (req_id, msg) = WireMessage::req(method, params);
        let text = serde_json::to_string(&msg)
            .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;

        let (otx, orx) = oneshot::channel();
        self.pending.lock().await.insert(req_id, otx);

        if tx.send(Message::Text(text.into())).await.is_err() {
            self.pending.lock().await.remove(&req_id);
            return Err(RpcError::new(
                ErrorCode::WorkerOffline,
                "failed to send RPC to hub",
            ));
        }

        match tokio::time::timeout(timeout, orx).await {
            Ok(Ok(WireMessage::Res {
                ok: true, result, ..
            })) => Ok(result.unwrap_or(Value::Null)),
            Ok(Ok(WireMessage::Res {
                ok: false, error, ..
            })) => Err(error.unwrap_or_else(|| {
                RpcError::new(ErrorCode::InternalError, "hub returned unspecified error")
            })),
            Ok(Ok(_)) => Err(RpcError::new(
                ErrorCode::InternalError,
                "unexpected wire message",
            )),
            Ok(Err(_)) => Err(RpcError::new(
                ErrorCode::WorkerOffline,
                "hub connection lost while awaiting RPC response",
            )),
            Err(_) => {
                self.pending.lock().await.remove(&req_id);
                Err(RpcError::new(
                    ErrorCode::Timeout,
                    format!("RPC '{method}' timed out"),
                ))
            }
        }
    }

    /// Stream a local file as binary frames to the Hub for `stream_id`, returning `(bytes, sha256)`.
    pub async fn stream_file_upload(
        &self,
        stream_id: Uuid,
        local_path: &Path,
    ) -> Result<(u64, String), RpcError> {
        let tx = self.get_ws_tx().await?;
        let mut f = File::open(local_path).map_err(|e| {
            RpcError::new(
                ErrorCode::InvalidParams,
                format!("failed to open local file '{}': {e}", local_path.display()),
            )
        })?;

        let mut buf = vec![0u8; DEFAULT_CHUNK_SIZE];
        let mut seq = 0u64;
        let mut total = 0u64;
        let mut hasher = Sha256::new();

        loop {
            let n = f
                .read(&mut buf)
                .map_err(|e| RpcError::new(ErrorCode::TransferError, e.to_string()))?;
            if n == 0 {
                let eof = BinaryFrame {
                    stream_id,
                    seq,
                    flags: BINARY_FLAG_EOF,
                    payload: Vec::new(),
                };
                tx.send(Message::Binary(eof.encode().into()))
                    .await
                    .map_err(|e| RpcError::new(ErrorCode::TransferError, e.to_string()))?;
                break;
            }
            hasher.update(&buf[..n]);
            total += n as u64;
            let frame = BinaryFrame {
                stream_id,
                seq,
                flags: BINARY_FLAG_DATA,
                payload: buf[..n].to_vec(),
            };
            tx.send(Message::Binary(frame.encode().into()))
                .await
                .map_err(|e| RpcError::new(ErrorCode::TransferError, e.to_string()))?;
            seq += 1;
        }

        Ok((total, hex::encode(hasher.finalize())))
    }

    pub async fn register_download(&self, stream_id: Uuid, temp_path: PathBuf) -> Result<(), RpcError> {
        let file = File::create(&temp_path)
            .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;
        self.downloads.lock().await.insert(
            stream_id,
            DownloadReceiver {
                temp_path,
                file,
                hasher: Sha256::new(),
                bytes: 0,
                finished: false,
                aborted: false,
                eof_notify: None,
            },
        );
        Ok(())
    }

    pub async fn wait_download(&self, stream_id: Uuid) -> Result<(PathBuf, u64, String), RpcError> {
        let rx_opt = {
            let mut map = self.downloads.lock().await;
            let Some(dl) = map.get_mut(&stream_id) else {
                return Err(RpcError::new(
                    ErrorCode::TransferError,
                    "download stream missing",
                ));
            };
            if dl.finished {
                None
            } else {
                let (tx, rx) = oneshot::channel();
                dl.eof_notify = Some(tx);
                Some(rx)
            }
        };

        if let Some(rx) = rx_opt {
            match tokio::time::timeout(Duration::from_secs(120), rx).await {
                Ok(Ok(Ok(_))) => {}
                Ok(Ok(Err(e))) => {
                    if let Some(dl) = self.downloads.lock().await.remove(&stream_id) {
                        let _ = std::fs::remove_file(&dl.temp_path);
                    }
                    return Err(e);
                }
                _ => {
                    if let Some(dl) = self.downloads.lock().await.remove(&stream_id) {
                        let _ = std::fs::remove_file(&dl.temp_path);
                    }
                    return Err(RpcError::new(
                        ErrorCode::Timeout,
                        "timed out waiting for download stream EOF",
                    ));
                }
            }
        }

        let dl = self
            .downloads
            .lock()
            .await
            .remove(&stream_id)
            .ok_or_else(|| RpcError::new(ErrorCode::TransferError, "download disappeared"))?;
        drop(dl.file);
        if dl.aborted {
            let _ = std::fs::remove_file(&dl.temp_path);
            return Err(RpcError::new(ErrorCode::TransferError, "download aborted"));
        }
        let digest = hex::encode(dl.hasher.finalize());
        Ok((dl.temp_path, dl.bytes, digest))
    }

    pub async fn cancel_download(&self, stream_id: Uuid) {
        if let Some(dl) = self.downloads.lock().await.remove(&stream_id) {
            drop(dl.file);
            let _ = std::fs::remove_file(&dl.temp_path);
        }
    }

    /// High-level host-to-host file upload (`put_file`).
    pub async fn put_file(
        &self,
        session_id: &str,
        local_path: &Path,
        remote_path: &str,
        overwrite: bool,
    ) -> Result<PutFileCommitResult, RpcError> {
        if !local_path.is_file() {
            return Err(RpcError::new(
                ErrorCode::InvalidParams,
                format!("local file '{}' does not exist", local_path.display()),
            ));
        }

        #[cfg(unix)]
        let mode = {
            use std::os::unix::fs::PermissionsExt;
            std::fs::metadata(local_path)
                .ok()
                .map(|m| m.permissions().mode() & 0o777)
        };
        #[cfg(not(unix))]
        let mode = None;

        let prep_val = self
            .call_rpc(
                "session.put_file_prepare",
                serde_json::to_value(PutFilePrepareParams {
                    session_id: session_id.to_string(),
                    remote_path: remote_path.to_string(),
                    overwrite,
                    mode,
                })
                .unwrap(),
                Duration::from_secs(60),
            )
            .await?;
        let prep: PutFilePrepareResult = serde_json::from_value(prep_val)
            .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;

        let (_bytes, sha256) = self.stream_file_upload(prep.stream_id, local_path).await?;

        let commit_val = self
            .call_rpc(
                "session.put_file_commit",
                serde_json::to_value(PutFileCommitParams {
                    session_id: session_id.to_string(),
                    stream_id: prep.stream_id,
                    expected_sha256: sha256,
                })
                .unwrap(),
                Duration::from_secs(120),
            )
            .await?;
        serde_json::from_value(commit_val)
            .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))
    }

    /// High-level host-to-host file download (`fetch_file`).
    pub async fn fetch_file(
        &self,
        session_id: &str,
        remote_path: &str,
        local_path: &Path,
        overwrite: bool,
    ) -> Result<FetchFileResult, RpcError> {
        if local_path.exists() && !overwrite {
            return Err(RpcError::new(
                ErrorCode::InvalidParams,
                format!(
                    "local file '{}' already exists (pass overwrite=true)",
                    local_path.display()
                ),
            ));
        }
        if let Some(parent) = local_path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)
                    .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;
            }
        }

        let stream_id = Uuid::new_v4();
        let tmp_path = local_path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."))
            .join(format!(".outpost-fetch-{stream_id}.tmp"));
        self.register_download(stream_id, tmp_path).await?;

        let rpc_res = self
            .call_rpc(
                "session.fetch_file",
                serde_json::to_value(FetchFileParams {
                    session_id: session_id.to_string(),
                    stream_id,
                    remote_path: remote_path.to_string(),
                })
                .unwrap(),
                Duration::from_secs(120),
            )
            .await;

        let fetch_res: FetchFileResult = match rpc_res {
            Ok(v) => serde_json::from_value(v)
                .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?,
            Err(e) => {
                self.cancel_download(stream_id).await;
                return Err(e);
            }
        };

        let (dl_tmp, _bytes, digest) = self.wait_download(stream_id).await?;
        if digest != fetch_res.sha256 {
            let _ = std::fs::remove_file(&dl_tmp);
            return Err(RpcError::new(
                ErrorCode::TransferChecksumMismatch,
                format!(
                    "download checksum mismatch: expected {}, got {}",
                    fetch_res.sha256, digest
                ),
            ));
        }
        std::fs::rename(&dl_tmp, local_path).map_err(|e| {
            let _ = std::fs::remove_file(&dl_tmp);
            RpcError::new(ErrorCode::InternalError, e.to_string())
        })?;

        Ok(fetch_res)
    }
}

async fn handle_download_binary(
    downloads: &Arc<Mutex<HashMap<Uuid, DownloadReceiver>>>,
    raw: &[u8],
) {
    let Ok(frame) = BinaryFrame::decode(raw) else {
        return;
    };
    let mut map = downloads.lock().await;
    let Some(dl) = map.get_mut(&frame.stream_id) else {
        return;
    };
    if (frame.flags & BINARY_FLAG_ABORT) != 0 {
        dl.aborted = true;
        dl.finished = true;
        if let Some(tx) = dl.eof_notify.take() {
            let _ = tx.send(Err(RpcError::new(
                ErrorCode::TransferError,
                "download aborted by worker",
            )));
        }
        return;
    }
    if !frame.payload.is_empty() {
        if let Err(e) = dl.file.write_all(&frame.payload) {
            dl.aborted = true;
            dl.finished = true;
            if let Some(tx) = dl.eof_notify.take() {
                let _ = tx.send(Err(RpcError::new(ErrorCode::TransferError, e.to_string())));
            }
            return;
        }
        dl.hasher.update(&frame.payload);
        dl.bytes += frame.payload.len() as u64;
    }
    if (frame.flags & BINARY_FLAG_EOF) != 0 {
        let _ = dl.file.flush();
        dl.finished = true;
        let digest = hex::encode(dl.hasher.clone().finalize());
        if let Some(tx) = dl.eof_notify.take() {
            let _ = tx.send(Ok((dl.bytes, digest)));
        }
    }
}
