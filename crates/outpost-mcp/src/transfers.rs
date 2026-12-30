use crate::hub_client::HubClient;
use chrono::{DateTime, Utc};
use outpost_protocol::*;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, Notify, mpsc};
use uuid::Uuid;

const DEFAULT_TRANSFER_WAIT_MS: u64 = 30_000;
const MAX_TRANSFER_WAIT_MS: u64 = 300_000;

#[derive(Debug, Clone)]
enum TransferOutcome {
    Running,
    Completed {
        bytes_transferred: u64,
        sha256: String,
        remote_path: String,
        elapsed_seconds: f64,
    },
    Failed {
        error: String,
        elapsed_seconds: f64,
    },
    Canceled {
        elapsed_seconds: f64,
    },
}

struct TransferEntry {
    transfer_id: String,
    direction: String,
    session_id: String,
    local_path: String,
    remote_path: String,
    total_bytes: Option<u64>,
    bytes_transferred: Arc<AtomicU64>,
    cancel_flag: Arc<AtomicBool>,
    started_at: Instant,
    started_at_utc: DateTime<Utc>,
    outcome: Mutex<TransferOutcome>,
    done_notify: Notify,
    task_handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransferSnapshot {
    pub transfer_id: String,
    pub direction: String,
    pub session_id: String,
    pub local_path: String,
    pub remote_path: String,
    pub status: String,
    pub bytes_transferred: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub percent: Option<f64>,
    pub elapsed_seconds: f64,
    pub rate_mib_s: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eta_seconds: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub started_at: DateTime<Utc>,
}

impl TransferEntry {
    async fn snapshot(&self) -> TransferSnapshot {
        let outcome = self.outcome.lock().await.clone();
        let live_bytes = self.bytes_transferred.load(Ordering::Relaxed);
        let (status, bytes, remote_path, elapsed, sha256, error) = match outcome {
            TransferOutcome::Running => (
                "running".to_string(),
                live_bytes,
                self.remote_path.clone(),
                self.started_at.elapsed().as_secs_f64(),
                None,
                None,
            ),
            TransferOutcome::Completed {
                bytes_transferred,
                sha256,
                remote_path,
                elapsed_seconds,
            } => (
                "completed".to_string(),
                bytes_transferred,
                remote_path,
                elapsed_seconds,
                Some(sha256),
                None,
            ),
            TransferOutcome::Failed {
                error,
                elapsed_seconds,
            } => (
                "failed".to_string(),
                live_bytes,
                self.remote_path.clone(),
                elapsed_seconds,
                None,
                Some(error),
            ),
            TransferOutcome::Canceled { elapsed_seconds } => (
                "canceled".to_string(),
                live_bytes,
                self.remote_path.clone(),
                elapsed_seconds,
                None,
                None,
            ),
        };

        let elapsed_rounded = (elapsed * 100.0).round() / 100.0;
        let rate_mib_s = if elapsed > 0.001 {
            let mib = bytes as f64 / (1024.0 * 1024.0);
            ((mib / elapsed) * 100.0).round() / 100.0
        } else {
            0.0
        };

        let percent = self.total_bytes.map(|tot| {
            if tot == 0 {
                100.0
            } else {
                (((bytes as f64 / tot as f64) * 100.0).min(100.0) * 10.0).round() / 10.0
            }
        });

        let eta_seconds = if status == "running" {
            self.total_bytes.and_then(|tot| {
                if bytes > 0 && tot > bytes && elapsed > 0.05 {
                    let rate_bps = bytes as f64 / elapsed;
                    let rem = (tot - bytes) as f64 / rate_bps;
                    Some((rem * 10.0).round() / 10.0)
                } else {
                    None
                }
            })
        } else {
            None
        };

        TransferSnapshot {
            transfer_id: self.transfer_id.clone(),
            direction: self.direction.clone(),
            session_id: self.session_id.clone(),
            local_path: self.local_path.clone(),
            remote_path,
            status,
            bytes_transferred: bytes,
            total_bytes: self.total_bytes,
            percent,
            elapsed_seconds: elapsed_rounded,
            rate_mib_s,
            eta_seconds,
            sha256,
            error,
            started_at: self.started_at_utc,
        }
    }

    async fn is_finished(&self) -> bool {
        !matches!(*self.outcome.lock().await, TransferOutcome::Running)
    }
}

pub struct TransferManager {
    entries: Mutex<HashMap<String, Arc<TransferEntry>>>,
}

impl Default for TransferManager {
    fn default() -> Self {
        Self::new()
    }
}

impl TransferManager {
    pub fn new() -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
        }
    }

    pub async fn start_put(
        &self,
        client: Arc<HubClient>,
        notify_tx: Option<mpsc::Sender<Value>>,
        progress_token: Option<Value>,
        session_id: String,
        local_path: PathBuf,
        remote_path: String,
        overwrite: bool,
        background: bool,
        wait_ms: Option<u64>,
    ) -> Result<TransferSnapshot, RpcError> {
        if !local_path.is_file() {
            return Err(RpcError::new(
                ErrorCode::InvalidParams,
                format!("local file '{}' does not exist", local_path.display()),
            ));
        }
        let total_bytes = std::fs::metadata(&local_path).ok().map(|m| m.len());
        let transfer_id = format!("xfer-{}", &Uuid::new_v4().to_string()[..8]);
        let bytes_counter = Arc::new(AtomicU64::new(0));
        let cancel_flag = Arc::new(AtomicBool::new(false));

        let entry = Arc::new(TransferEntry {
            transfer_id: transfer_id.clone(),
            direction: "put".to_string(),
            session_id: session_id.clone(),
            local_path: local_path.to_string_lossy().to_string(),
            remote_path: remote_path.clone(),
            total_bytes,
            bytes_transferred: bytes_counter.clone(),
            cancel_flag: cancel_flag.clone(),
            started_at: Instant::now(),
            started_at_utc: Utc::now(),
            outcome: Mutex::new(TransferOutcome::Running),
            done_notify: Notify::new(),
            task_handle: Mutex::new(None),
        });

        self.entries
            .lock()
            .await
            .insert(transfer_id.clone(), entry.clone());

        let entry_c = entry.clone();
        let notify_c = notify_tx.clone();
        let handle = tokio::spawn(async move {
            let res = client
                .put_file_with_progress(
                    &session_id,
                    &local_path,
                    &remote_path,
                    overwrite,
                    Some(bytes_counter),
                    Some(cancel_flag.clone()),
                )
                .await;
            let elapsed = entry_c.started_at.elapsed().as_secs_f64();
            {
                let mut out = entry_c.outcome.lock().await;
                if !matches!(*out, TransferOutcome::Canceled { .. }) {
                    *out = match res {
                        Ok(r) => TransferOutcome::Completed {
                            bytes_transferred: r.bytes_transferred,
                            sha256: r.sha256,
                            remote_path: r.remote_path,
                            elapsed_seconds: elapsed,
                        },
                        Err(e) if cancel_flag.load(Ordering::Relaxed) => {
                            let _ = e;
                            TransferOutcome::Canceled {
                                elapsed_seconds: elapsed,
                            }
                        }
                        Err(e) => TransferOutcome::Failed {
                            error: e.to_string(),
                            elapsed_seconds: elapsed,
                        },
                    };
                }
            }
            entry_c.done_notify.notify_waiters();
            if let Some(tx) = notify_c {
                let snap = entry_c.snapshot().await;
                emit_completion_log(&tx, &snap).await;
            }
        });
        *entry.task_handle.lock().await = Some(handle);

        let effective_wait = if background {
            0
        } else {
            wait_ms
                .unwrap_or(DEFAULT_TRANSFER_WAIT_MS)
                .min(MAX_TRANSFER_WAIT_MS)
        };

        let snap = self
            .wait_entry(&entry, effective_wait, notify_tx, progress_token)
            .await;

        // Preserve direct error propagation for synchronous foreground calls that failed fast
        if !background && snap.status == "failed" {
            return Err(RpcError::new(
                ErrorCode::TransferError,
                snap.error.unwrap_or_else(|| "transfer failed".to_string()),
            ));
        }
        Ok(snap)
    }

    pub async fn start_fetch(
        &self,
        client: Arc<HubClient>,
        notify_tx: Option<mpsc::Sender<Value>>,
        progress_token: Option<Value>,
        session_id: String,
        remote_path: String,
        local_path: PathBuf,
        overwrite: bool,
        background: bool,
        wait_ms: Option<u64>,
    ) -> Result<TransferSnapshot, RpcError> {
        if local_path.exists() && !overwrite {
            return Err(RpcError::new(
                ErrorCode::InvalidParams,
                format!(
                    "local file '{}' already exists (pass overwrite=true)",
                    local_path.display()
                ),
            ));
        }
        let transfer_id = format!("xfer-{}", &Uuid::new_v4().to_string()[..8]);
        let bytes_counter = Arc::new(AtomicU64::new(0));
        let cancel_flag = Arc::new(AtomicBool::new(false));

        let entry = Arc::new(TransferEntry {
            transfer_id: transfer_id.clone(),
            direction: "fetch".to_string(),
            session_id: session_id.clone(),
            local_path: local_path.to_string_lossy().to_string(),
            remote_path: remote_path.clone(),
            total_bytes: None,
            bytes_transferred: bytes_counter.clone(),
            cancel_flag: cancel_flag.clone(),
            started_at: Instant::now(),
            started_at_utc: Utc::now(),
            outcome: Mutex::new(TransferOutcome::Running),
            done_notify: Notify::new(),
            task_handle: Mutex::new(None),
        });

        self.entries
            .lock()
            .await
            .insert(transfer_id.clone(), entry.clone());

        let entry_c = entry.clone();
        let notify_c = notify_tx.clone();
        let handle = tokio::spawn(async move {
            let res = client
                .fetch_file_with_progress(
                    &session_id,
                    &remote_path,
                    Path::new(&local_path),
                    overwrite,
                    Some(bytes_counter),
                    Some(cancel_flag.clone()),
                )
                .await;
            let elapsed = entry_c.started_at.elapsed().as_secs_f64();
            {
                let mut out = entry_c.outcome.lock().await;
                if !matches!(*out, TransferOutcome::Canceled { .. }) {
                    *out = match res {
                        Ok(r) => TransferOutcome::Completed {
                            bytes_transferred: r.bytes_transferred,
                            sha256: r.sha256,
                            remote_path: r.remote_path,
                            elapsed_seconds: elapsed,
                        },
                        Err(e) if cancel_flag.load(Ordering::Relaxed) => {
                            let _ = e;
                            TransferOutcome::Canceled {
                                elapsed_seconds: elapsed,
                            }
                        }
                        Err(e) => TransferOutcome::Failed {
                            error: e.to_string(),
                            elapsed_seconds: elapsed,
                        },
                    };
                }
            }
            entry_c.done_notify.notify_waiters();
            if let Some(tx) = notify_c {
                let snap = entry_c.snapshot().await;
                emit_completion_log(&tx, &snap).await;
            }
        });
        *entry.task_handle.lock().await = Some(handle);

        let effective_wait = if background {
            0
        } else {
            wait_ms
                .unwrap_or(DEFAULT_TRANSFER_WAIT_MS)
                .min(MAX_TRANSFER_WAIT_MS)
        };

        let snap = self
            .wait_entry(&entry, effective_wait, notify_tx, progress_token)
            .await;

        if !background && snap.status == "failed" {
            return Err(RpcError::new(
                ErrorCode::TransferError,
                snap.error.unwrap_or_else(|| "transfer failed".to_string()),
            ));
        }
        Ok(snap)
    }

    async fn wait_entry(
        &self,
        entry: &Arc<TransferEntry>,
        wait_ms: u64,
        notify_tx: Option<mpsc::Sender<Value>>,
        progress_token: Option<Value>,
    ) -> TransferSnapshot {
        if wait_ms == 0 || entry.is_finished().await {
            return entry.snapshot().await;
        }

        let deadline = Instant::now() + Duration::from_millis(wait_ms);
        loop {
            let notified = entry.done_notify.notified();
            if entry.is_finished().await {
                break;
            }
            let now = Instant::now();
            if now >= deadline {
                break;
            }
            let step = (deadline - now).min(Duration::from_secs(2));
            let _ = tokio::time::timeout(step, notified).await;

            if let (Some(tx), Some(tok)) = (&notify_tx, &progress_token) {
                let snap = entry.snapshot().await;
                emit_progress(tx, tok, &snap).await;
            }
        }
        entry.snapshot().await
    }

    pub async fn wait_until_done(
        &self,
        transfer_id: &str,
        timeout_ms: Option<u64>,
        notify_tx: Option<mpsc::Sender<Value>>,
        progress_token: Option<Value>,
    ) -> Result<TransferSnapshot, RpcError> {
        let entry = self.get_entry(transfer_id).await?;
        if entry.is_finished().await {
            return Ok(entry.snapshot().await);
        }

        let deadline = timeout_ms
            .filter(|&ms| ms > 0)
            .map(|ms| Instant::now() + Duration::from_millis(ms));

        loop {
            let notified = entry.done_notify.notified();
            if entry.is_finished().await {
                break;
            }
            let step = match deadline {
                Some(dl) => {
                    let now = Instant::now();
                    if now >= dl {
                        break;
                    }
                    (dl - now).min(Duration::from_secs(2))
                }
                None => Duration::from_secs(2),
            };
            let _ = tokio::time::timeout(step, notified).await;

            if let (Some(tx), Some(tok)) = (&notify_tx, &progress_token) {
                let snap = entry.snapshot().await;
                emit_progress(tx, tok, &snap).await;
            }
        }
        Ok(entry.snapshot().await)
    }

    pub async fn manage(
        &self,
        action: &str,
        transfer_id: Option<&str>,
        wait_ms: Option<u64>,
        notify_tx: Option<mpsc::Sender<Value>>,
        progress_token: Option<Value>,
    ) -> Result<Value, RpcError> {
        match action {
            "list" => {
                let list: Vec<Arc<TransferEntry>> =
                    self.entries.lock().await.values().cloned().collect();
                let mut snaps = Vec::with_capacity(list.len());
                let mut active = 0usize;
                for e in list {
                    let s = e.snapshot().await;
                    if s.status == "running" {
                        active += 1;
                    }
                    snaps.push(s);
                }
                snaps.sort_by(|a, b| b.started_at.cmp(&a.started_at));
                Ok(json!({
                    "transfers": snaps,
                    "active_transfers": active,
                }))
            }
            "status" => {
                let tid = transfer_id.ok_or_else(|| {
                    RpcError::new(ErrorCode::InvalidParams, "transfer_id is required for status")
                })?;
                let entry = self.get_entry(tid).await?;
                Ok(serde_json::to_value(entry.snapshot().await).unwrap())
            }
            "wait" => {
                let tid = transfer_id.ok_or_else(|| {
                    RpcError::new(ErrorCode::InvalidParams, "transfer_id is required for wait")
                })?;
                let entry = self.get_entry(tid).await?;
                let w = wait_ms
                    .unwrap_or(DEFAULT_TRANSFER_WAIT_MS)
                    .min(MAX_TRANSFER_WAIT_MS);
                let snap = self
                    .wait_entry(&entry, w, notify_tx, progress_token)
                    .await;
                Ok(serde_json::to_value(snap).unwrap())
            }
            "cancel" => {
                let tid = transfer_id.ok_or_else(|| {
                    RpcError::new(ErrorCode::InvalidParams, "transfer_id is required for cancel")
                })?;
                let entry = self.get_entry(tid).await?;
                entry.cancel_flag.store(true, Ordering::Relaxed);
                {
                    let mut out = entry.outcome.lock().await;
                    if matches!(*out, TransferOutcome::Running) {
                        *out = TransferOutcome::Canceled {
                            elapsed_seconds: entry.started_at.elapsed().as_secs_f64(),
                        };
                    }
                }
                entry.done_notify.notify_waiters();
                // Allow a short window for the transfer task to send ABORT and remove temp files cleanly
                let _ = tokio::time::timeout(
                    Duration::from_millis(500),
                    async {
                        if let Some(handle) = entry.task_handle.lock().await.take() {
                            let _ = handle.await;
                        }
                    },
                )
                .await;
                if let Some(handle) = entry.task_handle.lock().await.take() {
                    handle.abort();
                }
                Ok(serde_json::to_value(entry.snapshot().await).unwrap())
            }
            _ => Err(RpcError::new(
                ErrorCode::InvalidParams,
                format!("unknown manage_transfer action '{action}' (expected list|status|wait|cancel)"),
            )),
        }
    }

    async fn get_entry(&self, transfer_id: &str) -> Result<Arc<TransferEntry>, RpcError> {
        self.entries
            .lock()
            .await
            .get(transfer_id)
            .cloned()
            .ok_or_else(|| {
                RpcError::new(
                    ErrorCode::InvalidParams,
                    format!("transfer '{transfer_id}' not found"),
                )
            })
    }
}

async fn emit_progress(tx: &mpsc::Sender<Value>, token: &Value, snap: &TransferSnapshot) {
    let mut params = json!({
        "progressToken": token,
        "progress": snap.bytes_transferred,
        "message": format!(
            "{} {}: {:.1} MiB ({:.1} MiB/s)",
            snap.direction,
            snap.transfer_id,
            snap.bytes_transferred as f64 / (1024.0 * 1024.0),
            snap.rate_mib_s
        ),
    });
    if let Some(tot) = snap.total_bytes {
        params["total"] = json!(tot);
    }
    let _ = tx
        .send(json!({
            "jsonrpc": "2.0",
            "method": "notifications/progress",
            "params": params
        }))
        .await;
}

async fn emit_completion_log(tx: &mpsc::Sender<Value>, snap: &TransferSnapshot) {
    let level = if snap.status == "failed" {
        "error"
    } else {
        "info"
    };
    let _ = tx
        .send(json!({
            "jsonrpc": "2.0",
            "method": "notifications/message",
            "params": {
                "level": level,
                "logger": "outpost.transfer",
                "data": snap
            }
        }))
        .await;
}
