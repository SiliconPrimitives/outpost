use crate::config::ClientConfig;
use anyhow::{Result, bail};
use futures_util::{SinkExt, StreamExt};
use outpost_protocol::*;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, mpsc, oneshot};
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{Message, client::IntoClientRequest, http::HeaderValue},
};
use tracing::{info, warn};
use uuid::Uuid;

const STREAM_STALL_TIMEOUT: Duration = Duration::from_secs(60);
const FILE_IO_BUF_SIZE: usize = 1024 * 1024;

enum ClientBinItem {
    Frame(Message),
    Flush(oneshot::Sender<()>),
}

#[derive(Clone)]
struct ClientWsTx {
    ctl: mpsc::Sender<Message>,
    bin: mpsc::Sender<ClientBinItem>,
}

struct DownloadReceiver {
    temp_path: PathBuf,
    file: BufWriter<File>,
    hasher: Sha256,
    bytes: u64,
    last_activity: Instant,
    progress_counter: Option<Arc<AtomicU64>>,
    finished: bool,
    aborted: bool,
    eof_notify: Option<oneshot::Sender<Result<(u64, String), RpcError>>>,
}

struct ActiveConn {
    ws_tx: ClientWsTx,
    alive: Arc<AtomicBool>,
    reader_handle: tokio::task::JoinHandle<()>,
    writer_handle: tokio::task::JoinHandle<()>,
}

pub struct HubClient {
    config: ClientConfig,
    conn: Mutex<Option<ActiveConn>>,
    connect_lock: Mutex<()>,
    pending: Arc<Mutex<HashMap<Uuid, oneshot::Sender<WireMessage>>>>,
    downloads: Arc<Mutex<HashMap<Uuid, DownloadReceiver>>>,
}

impl HubClient {
    pub fn new(config: ClientConfig) -> Arc<Self> {
        Arc::new(Self {
            config,
            conn: Mutex::new(None),
            connect_lock: Mutex::new(()),
            pending: Arc::new(Mutex::new(HashMap::new())),
            downloads: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    /// Force-close the current WebSocket connection (useful for reconnect testing or recovery).
    pub async fn disconnect(&self) {
        let mut guard = self.conn.lock().await;
        if let Some(old) = guard.take() {
            old.alive.store(false, Ordering::SeqCst);
            old.reader_handle.abort();
            old.writer_handle.abort();
        }
        self.pending.lock().await.clear();
    }

    pub async fn connect(&self) -> Result<HelloAck> {
        let mut req = self.config.hub_url.as_str().into_client_request()?;
        if let Some(ref token) = self.config.token {
            req.headers_mut().insert(
                "Authorization",
                HeaderValue::from_str(&format!("Bearer {token}"))?,
            );
        }

        let (ws_stream, _) = connect_async_with_config(req, None, true).await?;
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

        let (ctl_tx, mut ctl_rx) = mpsc::channel::<Message>(256);
        let (bin_tx, mut bin_rx) = mpsc::channel::<ClientBinItem>(32);
        let ws_tx = ClientWsTx {
            ctl: ctl_tx.clone(),
            bin: bin_tx,
        };
        let alive = Arc::new(AtomicBool::new(true));
        let alive_writer = alive.clone();
        let writer_handle = tokio::spawn(async move {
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
                            ClientBinItem::Frame(msg) => {
                                if ws_sink.feed(msg).await.is_err() { break; }
                            }
                            ClientBinItem::Flush(done) => {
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
                            alive_writer.store(false, Ordering::SeqCst);
                            return;
                        }
                        batched += 1;
                    } else if let Ok(item) = bin_rx.try_recv() {
                        match item {
                            ClientBinItem::Frame(m) => {
                                if ws_sink.feed(m).await.is_err() {
                                    alive_writer.store(false, Ordering::SeqCst);
                                    return;
                                }
                                batched += 1;
                            }
                            ClientBinItem::Flush(done) => {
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
            alive_writer.store(false, Ordering::SeqCst);
        });

        let pending = self.pending.clone();
        let downloads = self.downloads.clone();
        let tx_pong = ctl_tx;
        let alive_reader = alive.clone();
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
            // Mark connection dead immediately and fail any in-flight RPCs on disconnect
            alive_reader.store(false, Ordering::SeqCst);
            let mut p = pending.lock().await;
            p.clear();
        });

        let mut guard = self.conn.lock().await;
        if let Some(old) = guard.take() {
            old.alive.store(false, Ordering::SeqCst);
            old.reader_handle.abort();
            old.writer_handle.abort();
        }
        *guard = Some(ActiveConn {
            ws_tx,
            alive,
            reader_handle,
            writer_handle,
        });

        Ok(ack)
    }

    async fn get_ws_tx(&self) -> Result<ClientWsTx, RpcError> {
        {
            let guard = self.conn.lock().await;
            if let Some(ref c) = *guard {
                if c.alive.load(Ordering::SeqCst) && !c.ws_tx.ctl.is_closed() {
                    return Ok(c.ws_tx.clone());
                }
            }
        }
        let _reconnect_guard = self.connect_lock.lock().await;
        {
            let guard = self.conn.lock().await;
            if let Some(ref c) = *guard {
                if c.alive.load(Ordering::SeqCst) && !c.ws_tx.ctl.is_closed() {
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

        if tx.ctl.send(Message::Text(text.into())).await.is_err() {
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
        self.stream_file_upload_with_progress(stream_id, local_path, None, None)
            .await
    }

    pub async fn stream_file_upload_with_progress(
        &self,
        stream_id: Uuid,
        local_path: &Path,
        progress: Option<Arc<AtomicU64>>,
        cancel: Option<Arc<AtomicBool>>,
    ) -> Result<(u64, String), RpcError> {
        let tx = self.get_ws_tx().await?;
        let f = File::open(local_path).map_err(|e| {
            RpcError::new(
                ErrorCode::InvalidParams,
                format!("failed to open local file '{}': {e}", local_path.display()),
            )
        })?;
        let mut reader = BufReader::with_capacity(FILE_IO_BUF_SIZE, f);

        let mut buf = vec![0u8; DEFAULT_CHUNK_SIZE];
        let mut seq = 0u64;
        let mut total = 0u64;
        let mut hasher = Sha256::new();

        loop {
            if cancel
                .as_ref()
                .is_some_and(|c| c.load(Ordering::Relaxed))
            {
                let abort = BinaryFrame::encode_slice(stream_id, seq, BINARY_FLAG_ABORT, &[]);
                let _ = tx
                    .bin
                    .send(ClientBinItem::Frame(Message::Binary(abort.into())))
                    .await;
                let (ftx, frx) = oneshot::channel();
                let _ = tx.bin.send(ClientBinItem::Flush(ftx)).await;
                let _ = frx.await;
                return Err(RpcError::new(
                    ErrorCode::TransferError,
                    "transfer canceled",
                ));
            }
            let n = reader
                .read(&mut buf)
                .map_err(|e| RpcError::new(ErrorCode::TransferError, e.to_string()))?;
            if n == 0 {
                let eof = BinaryFrame::encode_slice(stream_id, seq, BINARY_FLAG_EOF, &[]);
                tx.bin
                    .send(ClientBinItem::Frame(Message::Binary(eof.into())))
                    .await
                    .map_err(|e| RpcError::new(ErrorCode::TransferError, e.to_string()))?;
                let (ftx, frx) = oneshot::channel();
                tx.bin
                    .send(ClientBinItem::Flush(ftx))
                    .await
                    .map_err(|e| RpcError::new(ErrorCode::TransferError, e.to_string()))?;
                let _ = frx.await;
                break;
            }
            hasher.update(&buf[..n]);
            total += n as u64;
            let encoded = BinaryFrame::encode_slice(stream_id, seq, BINARY_FLAG_DATA, &buf[..n]);
            tx.bin
                .send(ClientBinItem::Frame(Message::Binary(encoded.into())))
                .await
                .map_err(|e| RpcError::new(ErrorCode::TransferError, e.to_string()))?;
            if let Some(ref p) = progress {
                p.store(total, Ordering::Relaxed);
            }
            seq += 1;
        }

        Ok((total, hex::encode(hasher.finalize())))
    }

    pub async fn register_download(&self, stream_id: Uuid, temp_path: PathBuf) -> Result<(), RpcError> {
        self.register_download_with_progress(stream_id, temp_path, None)
            .await
    }

    pub async fn register_download_with_progress(
        &self,
        stream_id: Uuid,
        temp_path: PathBuf,
        progress: Option<Arc<AtomicU64>>,
    ) -> Result<(), RpcError> {
        let file = File::create(&temp_path)
            .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;
        self.downloads.lock().await.insert(
            stream_id,
            DownloadReceiver {
                temp_path,
                file: BufWriter::with_capacity(FILE_IO_BUF_SIZE, file),
                hasher: Sha256::new(),
                bytes: 0,
                last_activity: Instant::now(),
                progress_counter: progress,
                finished: false,
                aborted: false,
                eof_notify: None,
            },
        );
        Ok(())
    }

    pub async fn wait_download(&self, stream_id: Uuid) -> Result<(PathBuf, u64, String), RpcError> {
        self.wait_download_with_cancel(stream_id, None).await
    }

    pub async fn wait_download_with_cancel(
        &self,
        stream_id: Uuid,
        cancel: Option<Arc<AtomicBool>>,
    ) -> Result<(PathBuf, u64, String), RpcError> {
        let mut rx_opt = {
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

        if let Some(ref mut rx) = rx_opt {
            loop {
                if cancel
                    .as_ref()
                    .is_some_and(|c| c.load(Ordering::Relaxed))
                {
                    self.cancel_download(stream_id).await;
                    return Err(RpcError::new(
                        ErrorCode::TransferError,
                        "transfer canceled",
                    ));
                }
                match tokio::time::timeout(Duration::from_millis(500), &mut *rx).await {
                    Ok(Ok(Ok(_))) => break,
                    Ok(Ok(Err(e))) => {
                        if let Some(dl) = self.downloads.lock().await.remove(&stream_id) {
                            let _ = std::fs::remove_file(&dl.temp_path);
                        }
                        return Err(e);
                    }
                    Ok(Err(_)) => {
                        if let Some(dl) = self.downloads.lock().await.remove(&stream_id) {
                            let _ = std::fs::remove_file(&dl.temp_path);
                        }
                        return Err(RpcError::new(
                            ErrorCode::TransferError,
                            "download stream channel closed unexpectedly",
                        ));
                    }
                    Err(_) => {
                        let stalled = {
                            let map = self.downloads.lock().await;
                            map.get(&stream_id)
                                .map(|dl| dl.last_activity.elapsed() > STREAM_STALL_TIMEOUT)
                                .unwrap_or(true)
                        };
                        if stalled {
                            if let Some(dl) = self.downloads.lock().await.remove(&stream_id) {
                                let _ = std::fs::remove_file(&dl.temp_path);
                            }
                            return Err(RpcError::new(
                                ErrorCode::Timeout,
                                "download stalled (no chunks received for 60s)",
                            ));
                        }
                    }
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
        self.put_file_with_progress(session_id, local_path, remote_path, overwrite, None, None)
            .await
    }

    pub async fn put_file_with_progress(
        &self,
        session_id: &str,
        local_path: &Path,
        remote_path: &str,
        overwrite: bool,
        progress: Option<Arc<AtomicU64>>,
        cancel: Option<Arc<AtomicBool>>,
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

        let (_bytes, sha256) = self
            .stream_file_upload_with_progress(prep.stream_id, local_path, progress, cancel)
            .await?;

        let commit_val = self
            .call_rpc(
                "session.put_file_commit",
                serde_json::to_value(PutFileCommitParams {
                    session_id: session_id.to_string(),
                    stream_id: prep.stream_id,
                    expected_sha256: sha256,
                })
                .unwrap(),
                Duration::from_secs(3600),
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
        self.fetch_file_with_progress(session_id, remote_path, local_path, overwrite, None, None)
            .await
    }

    pub async fn fetch_file_with_progress(
        &self,
        session_id: &str,
        remote_path: &str,
        local_path: &Path,
        overwrite: bool,
        progress: Option<Arc<AtomicU64>>,
        cancel: Option<Arc<AtomicBool>>,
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
        self.register_download_with_progress(stream_id, tmp_path, progress)
            .await?;

        let rpc_res = self
            .call_rpc(
                "session.fetch_file",
                serde_json::to_value(FetchFileParams {
                    session_id: session_id.to_string(),
                    stream_id,
                    remote_path: remote_path.to_string(),
                })
                .unwrap(),
                Duration::from_secs(3600),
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

        let (dl_tmp, _bytes, digest) = self.wait_download_with_cancel(stream_id, cancel).await?;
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
    let Ok((stream_id, _seq, flags, payload)) = BinaryFrame::decode_ref(raw) else {
        return;
    };
    let mut map = downloads.lock().await;
    let Some(dl) = map.get_mut(&stream_id) else {
        return;
    };
    dl.last_activity = Instant::now();
    if (flags & BINARY_FLAG_ABORT) != 0 {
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
    if !payload.is_empty() {
        if let Err(e) = dl.file.write_all(payload) {
            dl.aborted = true;
            dl.finished = true;
            if let Some(tx) = dl.eof_notify.take() {
                let _ = tx.send(Err(RpcError::new(ErrorCode::TransferError, e.to_string())));
            }
            return;
        }
        dl.hasher.update(payload);
        dl.bytes += payload.len() as u64;
        if let Some(ref p) = dl.progress_counter {
            p.store(dl.bytes, Ordering::Relaxed);
        }
    }
    if (flags & BINARY_FLAG_EOF) != 0 {
        if let Err(e) = dl.file.flush() {
            dl.aborted = true;
            dl.finished = true;
            if let Some(tx) = dl.eof_notify.take() {
                let _ = tx.send(Err(RpcError::new(ErrorCode::TransferError, e.to_string())));
            }
            return;
        }
        dl.finished = true;
        let digest = hex::encode(dl.hasher.clone().finalize());
        if let Some(tx) = dl.eof_notify.take() {
            let _ = tx.send(Ok((dl.bytes, digest)));
        }
    }
}
