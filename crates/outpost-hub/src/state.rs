use crate::config::HubConfig;
use axum::extract::ws::Message;
use chrono::{DateTime, Utc};
use outpost_protocol::*;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, RwLock, broadcast, mpsc, oneshot};
use tracing::{info, warn};
use uuid::Uuid;

const MAX_EVENT_HISTORY: usize = 300;
const HUB_STATE_VERSION: u32 = 1;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedHubState {
    version: u32,
    #[serde(default)]
    sessions: Vec<PersistedSession>,
    #[serde(default)]
    workers: Vec<PersistedWorker>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedWorker {
    worker_id: String,
    #[serde(default)]
    protocol_version: String,
    #[serde(default)]
    app_version: String,
    #[serde(default)]
    traits: Traits,
    epoch: u64,
    #[serde(default)]
    last_session_id: Option<String>,
    #[serde(default)]
    active_session_id: Option<String>,
    #[serde(default)]
    last_heartbeat_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedSession {
    session_id: String,
    worker_id: String,
    #[serde(default)]
    caller_id: Option<String>,
    state: SessionState,
    workspace_dir: String,
    cwd: String,
    #[serde(default)]
    active_tasks: usize,
    #[serde(default)]
    daemon_only_tasks: bool,
    last_epoch: u64,
    idle_lock_ttl_s: u64,
    purge_ttl_s: u64,
    #[serde(default)]
    persist_on_disconnect: bool,
    max_detached_ttl_s: u64,
    created_at: DateTime<Utc>,
    last_active_at: DateTime<Utc>,
    #[serde(default)]
    suspended_at: Option<DateTime<Utc>>,
    #[serde(default)]
    stopped_tasks_on_suspend: usize,
    #[serde(default)]
    synced_repos: Vec<String>,
}

#[derive(Clone)]
pub struct WsTx {
    pub ctl: mpsc::Sender<Message>,
    pub bin: mpsc::Sender<Message>,
}

impl WsTx {
    pub async fn send_ctl(&self, msg: Message) -> Result<(), mpsc::error::SendError<Message>> {
        self.ctl.send(msg).await
    }

    pub async fn send_bin(&self, msg: Message) -> Result<(), mpsc::error::SendError<Message>> {
        self.bin.send(msg).await
    }
}

pub struct WorkerEntry {
    pub worker_id: String,
    pub conn_id: Uuid,
    pub protocol_version: String,
    pub app_version: String,
    pub update_status: UpdateStatus,
    pub traits: Traits,
    pub status: WorkerStatus,
    pub epoch: u64,
    pub last_session_id: Option<String>,
    pub active_session_id: Option<String>,
    pub last_heartbeat_at: DateTime<Utc>,
    pub ws_tx: Option<WsTx>,
}

pub struct ClientEntry {
    pub conn_id: Uuid,
    pub peer_id: String,
    pub protocol_version: String,
    pub app_version: String,
    pub update_status: UpdateStatus,
    pub ws_tx: WsTx,
}

pub struct SessionEntry {
    pub session_id: String,
    pub worker_id: String,
    pub caller_id: Option<String>,
    pub client_conn_id: Option<Uuid>,
    pub state: SessionState,
    pub workspace_dir: String,
    pub cwd: String,
    pub active_tasks: usize,
    pub active_transfers: usize,
    pub daemon_only_tasks: bool,
    pub last_epoch: u64,
    pub idle_lock_ttl_s: u64,
    pub purge_ttl_s: u64,
    pub persist_on_disconnect: bool,
    pub max_detached_ttl_s: u64,
    pub created_at: DateTime<Utc>,
    pub last_active_at: DateTime<Utc>,
    pub disconnected_at: Option<DateTime<Utc>>,
    pub suspended_at: Option<DateTime<Utc>>,
    pub stopped_tasks_on_suspend: usize,
    pub synced_repos: Vec<String>,
}

#[derive(Clone)]
pub enum WaitTarget {
    SpecificWorker(String),
    TraitQuery {
        match_attrs: BTreeMap<String, String>,
        tags: Vec<String>,
    },
}

pub struct QueueWaiter {
    pub ticket_id: String,
    pub target: WaitTarget,
    pub session_id: Option<String>,
    pub notify: Option<oneshot::Sender<String>>,
    pub enqueued_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

pub struct StreamRoute {
    pub sender_conn_id: Uuid,
    pub session_id: String,
    pub target_tx: WsTx,
}

pub struct HubInner {
    pub started_at: DateTime<Utc>,
    pub workers: HashMap<String, WorkerEntry>,
    pub clients: HashMap<Uuid, ClientEntry>,
    pub sessions: HashMap<String, SessionEntry>,
    pub wait_queue: VecDeque<QueueWaiter>,
    pub pending_worker_rpcs: HashMap<Uuid, oneshot::Sender<WireMessage>>,
    pub recent_incompatible_peers: VecDeque<IncompatiblePeerRecord>,
    pub events: VecDeque<HubEvent>,
    pub next_event_seq: u64,
}

pub struct HubState {
    pub config: HubConfig,
    pub inner: Mutex<HubInner>,
    pub stream_routes: RwLock<HashMap<Uuid, StreamRoute>>,
    pub event_tx: broadcast::Sender<HubEvent>,
}

impl HubState {
    pub fn new(config: HubConfig) -> Arc<Self> {
        let (event_tx, _) = broadcast::channel(256);
        let mut inner = HubInner {
            started_at: Utc::now(),
            workers: HashMap::new(),
            clients: HashMap::new(),
            sessions: HashMap::new(),
            wait_queue: VecDeque::new(),
            pending_worker_rpcs: HashMap::new(),
            recent_incompatible_peers: VecDeque::new(),
            events: VecDeque::new(),
            next_event_seq: 1,
        };
        if let Some(ref data_dir) = config.data_dir {
            Self::load_persisted_state(data_dir, &mut inner);
        }
        Arc::new(Self {
            config,
            inner: Mutex::new(inner),
            stream_routes: RwLock::new(HashMap::new()),
            event_tx,
        })
    }

    fn state_file_path(data_dir: &PathBuf) -> PathBuf {
        data_dir.join("state.json")
    }

    fn load_persisted_state(data_dir: &PathBuf, inner: &mut HubInner) {
        let path = Self::state_file_path(data_dir);
        let Ok(raw) = fs::read_to_string(&path) else {
            return;
        };
        let parsed: PersistedHubState = match serde_json::from_str(&raw) {
            Ok(p) => p,
            Err(e) => {
                warn!(path = %path.display(), error = %e, "failed to parse persisted hub state.json; starting fresh");
                return;
            }
        };

        let now = Utc::now();
        let mut restored_sessions = 0usize;
        for ps in parsed.sessions {
            if ps.state == SessionState::Purged {
                continue;
            }
            inner.sessions.insert(
                ps.session_id.clone(),
                SessionEntry {
                    session_id: ps.session_id,
                    worker_id: ps.worker_id,
                    caller_id: ps.caller_id,
                    client_conn_id: None,
                    state: ps.state,
                    workspace_dir: ps.workspace_dir,
                    cwd: ps.cwd,
                    active_tasks: ps.active_tasks,
                    active_transfers: 0,
                    daemon_only_tasks: ps.daemon_only_tasks,
                    last_epoch: ps.last_epoch,
                    idle_lock_ttl_s: ps.idle_lock_ttl_s,
                    purge_ttl_s: ps.purge_ttl_s,
                    persist_on_disconnect: ps.persist_on_disconnect,
                    max_detached_ttl_s: ps.max_detached_ttl_s,
                    created_at: ps.created_at,
                    last_active_at: ps.last_active_at,
                    disconnected_at: None,
                    suspended_at: ps.suspended_at,
                    stopped_tasks_on_suspend: ps.stopped_tasks_on_suspend,
                    synced_repos: ps.synced_repos,
                },
            );
            restored_sessions += 1;
        }

        // Seed offline worker placeholders so epochs, last_session_id, and active session
        // locks survive Hub restarts and clients get WorkerOffline (retryable) rather than
        // WorkerNotFound while workers reconnect (~1s).
        for pw in parsed.workers {
            let active_sid = pw.active_session_id.filter(|sid| {
                inner
                    .sessions
                    .get(sid)
                    .is_some_and(|s| s.state == SessionState::Active && s.worker_id == pw.worker_id)
            });
            inner.workers.insert(
                pw.worker_id.clone(),
                WorkerEntry {
                    worker_id: pw.worker_id,
                    conn_id: Uuid::nil(),
                    protocol_version: if pw.protocol_version.is_empty() {
                        PROTOCOL_VERSION.to_string()
                    } else {
                        pw.protocol_version
                    },
                    app_version: if pw.app_version.is_empty() {
                        APP_VERSION.to_string()
                    } else {
                        pw.app_version
                    },
                    update_status: UpdateStatus::Current,
                    traits: pw.traits,
                    status: WorkerStatus::Offline,
                    epoch: pw.epoch,
                    last_session_id: pw.last_session_id,
                    active_session_id: active_sid,
                    last_heartbeat_at: pw.last_heartbeat_at.unwrap_or(now),
                    ws_tx: None,
                },
            );
        }

        // Ensure every restored session's worker has an offline placeholder entry
        let session_refs: Vec<(String, String, SessionState, u64)> = inner
            .sessions
            .values()
            .map(|s| (s.worker_id.clone(), s.session_id.clone(), s.state, s.last_epoch))
            .collect();
        for (wid, sid, state, epoch) in session_refs {
            let entry = inner.workers.entry(wid.clone()).or_insert_with(|| WorkerEntry {
                worker_id: wid,
                conn_id: Uuid::nil(),
                protocol_version: PROTOCOL_VERSION.to_string(),
                app_version: APP_VERSION.to_string(),
                update_status: UpdateStatus::Current,
                traits: Traits::default(),
                status: WorkerStatus::Offline,
                epoch,
                last_session_id: Some(sid.clone()),
                active_session_id: None,
                last_heartbeat_at: now,
                ws_tx: None,
            });
            if state == SessionState::Active && entry.active_session_id.is_none() {
                entry.active_session_id = Some(sid);
            }
        }

        if restored_sessions > 0 || !inner.workers.is_empty() {
            info!(
                path = %path.display(),
                sessions = restored_sessions,
                workers = inner.workers.len(),
                "restored persisted hub state"
            );
        }
    }

    fn save_state_locked(&self, inner: &HubInner) {
        let Some(ref data_dir) = self.config.data_dir else {
            return;
        };
        if let Err(e) = fs::create_dir_all(data_dir) {
            warn!(dir = %data_dir.display(), error = %e, "failed to create hub data_dir");
            return;
        }
        let sessions: Vec<PersistedSession> = inner
            .sessions
            .values()
            .filter(|s| s.state != SessionState::Purged)
            .map(|s| PersistedSession {
                session_id: s.session_id.clone(),
                worker_id: s.worker_id.clone(),
                caller_id: s.caller_id.clone(),
                state: s.state,
                workspace_dir: s.workspace_dir.clone(),
                cwd: s.cwd.clone(),
                active_tasks: s.active_tasks,
                daemon_only_tasks: s.daemon_only_tasks,
                last_epoch: s.last_epoch,
                idle_lock_ttl_s: s.idle_lock_ttl_s,
                purge_ttl_s: s.purge_ttl_s,
                persist_on_disconnect: s.persist_on_disconnect,
                max_detached_ttl_s: s.max_detached_ttl_s,
                created_at: s.created_at,
                last_active_at: s.last_active_at,
                suspended_at: s.suspended_at,
                stopped_tasks_on_suspend: s.stopped_tasks_on_suspend,
                synced_repos: s.synced_repos.clone(),
            })
            .collect();
        let workers: Vec<PersistedWorker> = inner
            .workers
            .values()
            .map(|w| PersistedWorker {
                worker_id: w.worker_id.clone(),
                protocol_version: w.protocol_version.clone(),
                app_version: w.app_version.clone(),
                traits: w.traits.clone(),
                epoch: w.epoch,
                last_session_id: w.last_session_id.clone(),
                active_session_id: w.active_session_id.clone(),
                last_heartbeat_at: Some(w.last_heartbeat_at),
            })
            .collect();
        let snapshot = PersistedHubState {
            version: HUB_STATE_VERSION,
            sessions,
            workers,
        };
        let Ok(json_bytes) = serde_json::to_vec_pretty(&snapshot) else {
            return;
        };
        let path = Self::state_file_path(data_dir);
        let tmp_path = data_dir.join("state.json.tmp");
        if let Err(e) = fs::write(&tmp_path, json_bytes) {
            warn!(path = %tmp_path.display(), error = %e, "failed to write hub state.json.tmp");
            return;
        }
        if let Err(e) = fs::rename(&tmp_path, &path) {
            warn!(path = %path.display(), error = %e, "failed to rename hub state.json");
        }
    }

    fn push_event_locked(
        inner: &mut HubInner,
        event_tx: &broadcast::Sender<HubEvent>,
        kind: &str,
        level: &str,
        worker_id: Option<String>,
        session_id: Option<String>,
        message: impl Into<String>,
    ) {
        let evt = HubEvent {
            seq: inner.next_event_seq,
            timestamp: Utc::now(),
            kind: kind.to_string(),
            level: level.to_string(),
            worker_id,
            session_id,
            message: message.into(),
        };
        inner.next_event_seq += 1;
        if inner.events.len() >= MAX_EVENT_HISTORY {
            inner.events.pop_front();
        }
        inner.events.push_back(evt.clone());
        let _ = event_tx.send(evt);
    }

    pub async fn record_event(
        &self,
        kind: &str,
        level: &str,
        worker_id: Option<String>,
        session_id: Option<String>,
        message: impl Into<String>,
    ) {
        let mut inner = self.inner.lock().await;
        Self::push_event_locked(
            &mut inner,
            &self.event_tx,
            kind,
            level,
            worker_id,
            session_id,
            message,
        );
    }

    pub async fn list_events(&self, limit: usize) -> Vec<HubEvent> {
        let inner = self.inner.lock().await;
        let len = inner.events.len();
        let skip = len.saturating_sub(limit);
        inner.events.iter().skip(skip).cloned().collect()
    }

    pub fn subscribe_events(&self) -> broadcast::Receiver<HubEvent> {
        self.event_tx.subscribe()
    }

    /// Force-send a WebSocket Close frame to a worker (used in tests to simulate Hub shutdown).
    pub async fn force_close_worker(&self, worker_id: &str) {
        let tx = {
            let mut inner = self.inner.lock().await;
            inner.workers.get_mut(worker_id).and_then(|w| w.ws_tx.take())
        };
        if let Some(wtx) = tx {
            let _ = wtx.send_ctl(Message::Close(None)).await;
        }
    }

    pub async fn list_session_tasks(&self, session_id: &str) -> Result<ManageTaskResult, RpcError> {
        let (worker_id, state) = {
            let inner = self.inner.lock().await;
            let Some(s) = inner.sessions.get(session_id) else {
                return Err(RpcError::new(
                    ErrorCode::SessionNotFound,
                    format!("session '{session_id}' not found"),
                ));
            };
            (s.worker_id.clone(), s.state)
        };
        if state != SessionState::Active {
            return Ok(ManageTaskResult {
                tasks: Some(Vec::new()),
                task: None,
                output: None,
                message: "session suspended".to_string(),
                active_tasks: 0,
                session_notice: None,
            });
        }
        let val = self
            .call_worker(
                &worker_id,
                "worker.manage_task",
                serde_json::to_value(ManageTaskParams {
                    session_id: session_id.to_string(),
                    action: TaskAction::List,
                    task_id: None,
                    input: None,
                    tail_bytes: None,
                    wait_ms: None,
                })
                .unwrap(),
                Duration::from_secs(10),
            )
            .await?;
        serde_json::from_value(val)
            .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))
    }

    pub async fn record_incompatible_peer(&self, record: IncompatiblePeerRecord) {
        let mut inner = self.inner.lock().await;
        let msg = format!(
            "rejected {:?} '{}' (proto={} app={}): {}",
            record.role, record.peer_id, record.protocol_version, record.app_version, record.reason
        );
        let wid = if record.role == PeerRole::Worker {
            Some(record.peer_id.clone())
        } else {
            None
        };
        if inner.recent_incompatible_peers.len() >= self.config.max_incompatible_history {
            inner.recent_incompatible_peers.pop_front();
        }
        inner.recent_incompatible_peers.push_back(record);
        Self::push_event_locked(&mut inner, &self.event_tx, "incompatible_peer", "warn", wid, None, msg);
    }

    pub async fn register_worker(
        &self,
        worker_id: String,
        conn_id: Uuid,
        protocol_version: String,
        app_version: String,
        update_status: UpdateStatus,
        traits: Traits,
        ws_tx: WsTx,
    ) {
        let mut inner = self.inner.lock().await;
        let now = Utc::now();
        let is_outdated = update_status == UpdateStatus::OutdatedCompatible;
        let evt_msg = format!(
            "worker online (app={} proto={}{})",
            app_version,
            protocol_version,
            if is_outdated { ", OUTDATED" } else { "" }
        );
        let reconnected = inner.workers.contains_key(&worker_id);
        if let Some(existing) = inner.workers.get_mut(&worker_id) {
            existing.conn_id = conn_id;
            existing.protocol_version = protocol_version;
            existing.app_version = app_version;
            existing.update_status = update_status;
            existing.traits = traits;
            existing.last_heartbeat_at = now;
            existing.ws_tx = Some(ws_tx);
            existing.status = if existing.active_session_id.is_some() {
                WorkerStatus::OnlineBusy
            } else {
                WorkerStatus::OnlineIdle
            };
        } else {
            inner.workers.insert(
                worker_id.clone(),
                WorkerEntry {
                    worker_id: worker_id.clone(),
                    conn_id,
                    protocol_version,
                    app_version,
                    update_status,
                    traits,
                    status: WorkerStatus::OnlineIdle,
                    epoch: 0,
                    last_session_id: None,
                    active_session_id: None,
                    last_heartbeat_at: now,
                    ws_tx: Some(ws_tx),
                },
            );
        }
        Self::push_event_locked(
            &mut inner,
            &self.event_tx,
            if reconnected { "worker_reconnect" } else { "worker_online" },
            if is_outdated { "warn" } else { "info" },
            Some(worker_id),
            None,
            evt_msg,
        );
        Self::dispatch_queue_locked(&mut inner);
        self.save_state_locked(&inner);
    }

    pub async fn unregister_worker(&self, worker_id: &str, conn_id: Uuid) {
        let mut inner = self.inner.lock().await;
        let mut went_offline = false;
        let mut suspended_sid = None;
        if let Some(w) = inner.workers.get_mut(worker_id) {
            if w.conn_id == conn_id {
                w.status = WorkerStatus::Offline;
                w.ws_tx = None;
                went_offline = true;
                if let Some(sid) = w.active_session_id.take() {
                    suspended_sid = Some(sid.clone());
                    if let Some(s) = inner.sessions.get_mut(&sid) {
                        if s.state == SessionState::Active {
                            s.state = SessionState::Suspended;
                            s.suspended_at = Some(Utc::now());
                            s.active_tasks = 0;
                            s.active_transfers = 0;
                        }
                    }
                }
            }
        }
        if went_offline {
            Self::push_event_locked(
                &mut inner,
                &self.event_tx,
                "worker_offline",
                "warn",
                Some(worker_id.to_string()),
                suspended_sid,
                "worker disconnected (offline)",
            );
            self.save_state_locked(&inner);
        }
        drop(inner);
        self.cleanup_streams_for_conn(conn_id).await;
    }

    pub async fn record_worker_heartbeat(&self, worker_id: &str, conn_id: Uuid) {
        let mut inner = self.inner.lock().await;
        if let Some(w) = inner.workers.get_mut(worker_id) {
            if w.conn_id == conn_id {
                w.last_heartbeat_at = Utc::now();
            }
        }
    }

    pub async fn register_client(
        &self,
        conn_id: Uuid,
        peer_id: String,
        protocol_version: String,
        app_version: String,
        update_status: UpdateStatus,
        ws_tx: WsTx,
    ) {
        let mut inner = self.inner.lock().await;
        inner.clients.insert(
            conn_id,
            ClientEntry {
                conn_id,
                peer_id,
                protocol_version,
                app_version,
                update_status,
                ws_tx,
            },
        );
    }

    pub async fn unregister_client(&self, conn_id: Uuid) {
        {
            let mut inner = self.inner.lock().await;
            inner.clients.remove(&conn_id);
            let now = Utc::now();
            for s in inner.sessions.values_mut() {
                if s.client_conn_id == Some(conn_id) && s.state == SessionState::Active {
                    s.disconnected_at = Some(now);
                }
            }
        }
        self.cleanup_streams_for_conn(conn_id).await;
    }

    async fn cleanup_streams_for_conn(&self, conn_id: Uuid) {
        let removed_sessions: Vec<String> = {
            let mut routes = self.stream_routes.write().await;
            let mut sids = Vec::new();
            routes.retain(|_, r| {
                if r.sender_conn_id == conn_id {
                    sids.push(r.session_id.clone());
                    false
                } else {
                    true
                }
            });
            sids
        };
        if !removed_sessions.is_empty() {
            let mut inner = self.inner.lock().await;
            for sid in removed_sessions {
                if let Some(s) = inner.sessions.get_mut(&sid) {
                    s.active_transfers = s.active_transfers.saturating_sub(1);
                }
            }
        }
    }

    pub async fn resolve_worker_rpc(&self, msg: WireMessage) {
        if let WireMessage::Res { id, .. } = &msg {
            let tx = {
                let mut inner = self.inner.lock().await;
                inner.pending_worker_rpcs.remove(id)
            };
            if let Some(tx) = tx {
                let _ = tx.send(msg);
            }
        }
    }

    pub async fn register_stream_route(
        &self,
        stream_id: Uuid,
        sender_conn_id: Uuid,
        session_id: String,
        target_tx: WsTx,
    ) {
        {
            let mut inner = self.inner.lock().await;
            if let Some(s) = inner.sessions.get_mut(&session_id) {
                s.active_transfers += 1;
                s.last_active_at = Utc::now();
            }
        }
        let mut routes = self.stream_routes.write().await;
        routes.insert(
            stream_id,
            StreamRoute {
                sender_conn_id,
                session_id,
                target_tx,
            },
        );
    }

    pub async fn remove_stream_route(&self, stream_id: &Uuid) {
        let removed = {
            let mut routes = self.stream_routes.write().await;
            routes.remove(stream_id)
        };
        if let Some(r) = removed {
            let mut inner = self.inner.lock().await;
            if let Some(s) = inner.sessions.get_mut(&r.session_id) {
                s.active_transfers = s.active_transfers.saturating_sub(1);
                s.last_active_at = Utc::now();
            }
        }
    }

    pub async fn relay_binary_frame(&self, sender_conn_id: Uuid, raw: axum::body::Bytes) {
        let Ok(stream_id) = BinaryFrame::peek_stream_id(&raw) else {
            return;
        };
        let target_tx = {
            let routes = self.stream_routes.read().await;
            routes
                .get(&stream_id)
                .filter(|r| r.sender_conn_id == sender_conn_id)
                .map(|r| r.target_tx.clone())
        };
        if let Some(tx) = target_tx {
            let _ = tx.send_bin(Message::Binary(raw)).await;
        }
    }

    pub async fn call_worker(
        &self,
        worker_id: &str,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, RpcError> {
        let (req_id, msg) = WireMessage::req(method, params);
        let text = serde_json::to_string(&msg)
            .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;

        let (rx, ws_tx) = {
            let mut inner = self.inner.lock().await;
            let Some(w) = inner.workers.get(worker_id) else {
                return Err(RpcError::new(
                    ErrorCode::WorkerNotFound,
                    format!("worker '{worker_id}' not found"),
                ));
            };
            if w.status == WorkerStatus::Offline {
                return Err(RpcError::new(
                    ErrorCode::WorkerOffline,
                    format!("worker '{worker_id}' is offline"),
                ));
            }
            let Some(tx) = w.ws_tx.clone() else {
                return Err(RpcError::new(
                    ErrorCode::WorkerOffline,
                    format!("worker '{worker_id}' has no active connection"),
                ));
            };
            let (otx, orx) = oneshot::channel();
            inner.pending_worker_rpcs.insert(req_id, otx);
            (orx, tx)
        };

        if ws_tx.send_ctl(Message::Text(text.into())).await.is_err() {
            let mut inner = self.inner.lock().await;
            inner.pending_worker_rpcs.remove(&req_id);
            return Err(RpcError::new(
                ErrorCode::WorkerOffline,
                format!("failed to send RPC to worker '{worker_id}'"),
            ));
        }

        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(WireMessage::Res {
                ok: true, result, ..
            })) => Ok(result.unwrap_or(Value::Null)),
            Ok(Ok(WireMessage::Res {
                ok: false, error, ..
            })) => Err(error.unwrap_or_else(|| {
                RpcError::new(ErrorCode::InternalError, "worker returned unspecified error")
            })),
            Ok(Ok(_)) => Err(RpcError::new(
                ErrorCode::InternalError,
                "unexpected message type for worker RPC response",
            )),
            Ok(Err(_)) => Err(RpcError::new(
                ErrorCode::WorkerOffline,
                format!("worker '{worker_id}' disconnected while handling '{method}'"),
            )),
            Err(_) => {
                let mut inner = self.inner.lock().await;
                inner.pending_worker_rpcs.remove(&req_id);
                Err(RpcError::new(
                    ErrorCode::Timeout,
                    format!("timed out waiting for worker '{worker_id}' on '{method}'"),
                ))
            }
        }
    }

    /// Try to acquire a worker lock immediately or wait in the FIFO queue up to `wait_timeout`.
    async fn acquire_worker_lock(
        &self,
        target: WaitTarget,
        session_id: Option<String>,
        wait_timeout: Duration,
        existing_ticket: Option<String>,
    ) -> Result<String, RpcError> {
        let rx_opt;
        let ticket_id;
        {
            let mut inner = self.inner.lock().await;
            Self::prune_expired_waiters_locked(&mut inner);

            // Check that at least one online matching worker exists
            let any_online = match &target {
                WaitTarget::SpecificWorker(wid) => match inner.workers.get(wid) {
                    None => {
                        return Err(RpcError::new(
                            ErrorCode::WorkerNotFound,
                            format!("worker '{wid}' not found"),
                        ));
                    }
                    Some(w) if w.status == WorkerStatus::Offline => {
                        return Err(RpcError::new(
                            ErrorCode::WorkerOffline,
                            format!("worker '{wid}' is offline"),
                        ));
                    }
                    Some(_) => true,
                },
                WaitTarget::TraitQuery { match_attrs, tags } => inner.workers.values().any(|w| {
                    w.status != WorkerStatus::Offline && w.traits.matches(match_attrs, tags)
                }),
            };

            if !any_online {
                return Err(RpcError::new(
                    ErrorCode::NoMatchingWorker,
                    "no online worker matches the requested traits",
                ));
            }

            // Try immediate acquisition if no earlier waiter is ahead for the same worker
            if let Some(wid) = Self::find_idle_worker_locked(&inner, &target) {
                let w = inner.workers.get_mut(&wid).unwrap();
                w.status = WorkerStatus::OnlineBusy;
                w.active_session_id = session_id.clone();
                if let Some(ref tid) = existing_ticket {
                    inner.wait_queue.retain(|q| &q.ticket_id != tid);
                }
                return Ok(wid);
            }

            // Otherwise enqueue (or reuse existing ticket position)
            let (tx, rx) = oneshot::channel();
            let now = Utc::now();
            let expires_at = now + chrono::Duration::seconds(300);

            if let Some(tid) = existing_ticket {
                if let Some(pos) = inner.wait_queue.iter().position(|q| q.ticket_id == tid) {
                    inner.wait_queue[pos].notify = Some(tx);
                    inner.wait_queue[pos].expires_at = expires_at;
                    ticket_id = tid;
                } else {
                    ticket_id = format!("qt-{}", &Uuid::new_v4().to_string()[..8]);
                    inner.wait_queue.push_back(QueueWaiter {
                        ticket_id: ticket_id.clone(),
                        target: target.clone(),
                        session_id: session_id.clone(),
                        notify: Some(tx),
                        enqueued_at: now,
                        expires_at,
                    });
                }
            } else {
                ticket_id = format!("qt-{}", &Uuid::new_v4().to_string()[..8]);
                inner.wait_queue.push_back(QueueWaiter {
                    ticket_id: ticket_id.clone(),
                    target: target.clone(),
                    session_id: session_id.clone(),
                    notify: Some(tx),
                    enqueued_at: now,
                    expires_at,
                });
            }
            rx_opt = Some(rx);
        }

        let rx = rx_opt.unwrap();
        match tokio::time::timeout(wait_timeout, rx).await {
            Ok(Ok(wid)) => Ok(wid),
            _ => {
                // Timed out waiting; keep ticket alive in queue (clearing active oneshot) and report BUSY
                let mut inner = self.inner.lock().await;
                let queue_position = inner
                    .wait_queue
                    .iter()
                    .position(|q| q.ticket_id == ticket_id)
                    .map(|p| p + 1)
                    .unwrap_or(1);

                if let Some(entry) = inner.wait_queue.iter_mut().find(|q| q.ticket_id == ticket_id) {
                    entry.notify = None;
                }

                let details = Self::busy_details_locked(&inner, &target, &ticket_id, queue_position);
                Err(RpcError::with_details(
                    ErrorCode::WorkerBusy,
                    "requested worker is currently busy; retry with queue_ticket_id or wait",
                    details,
                ))
            }
        }
    }

    fn busy_details_locked(
        inner: &HubInner,
        target: &WaitTarget,
        ticket_id: &str,
        queue_position: usize,
    ) -> Value {
        let now = Utc::now();
        match target {
            WaitTarget::SpecificWorker(wid) => {
                let (active_tasks, holder_idle_s, holder_sid) = inner
                    .workers
                    .get(wid)
                    .and_then(|w| w.active_session_id.as_ref())
                    .and_then(|sid| inner.sessions.get(sid))
                    .map(|s| {
                        let idle = (now - s.last_active_at).num_seconds().max(0) as u64;
                        (s.active_tasks, idle, Some(s.session_id.clone()))
                    })
                    .unwrap_or((0, 0, None));
                json!({
                    "worker_id": wid,
                    "queue_ticket_id": ticket_id,
                    "queue_position": queue_position,
                    "active_tasks": active_tasks,
                    "holder_idle_seconds": holder_idle_s,
                    "holder_session_id": holder_sid,
                    "free_alternatives": []
                })
            }
            WaitTarget::TraitQuery { match_attrs, tags } => {
                let free_alts: Vec<String> = inner
                    .workers
                    .values()
                    .filter(|w| {
                        w.status == WorkerStatus::OnlineIdle && w.traits.matches(match_attrs, tags)
                    })
                    .map(|w| w.worker_id.clone())
                    .collect();
                json!({
                    "queue_ticket_id": ticket_id,
                    "queue_position": queue_position,
                    "free_alternatives": free_alts
                })
            }
        }
    }

    fn find_idle_worker_locked(inner: &HubInner, target: &WaitTarget) -> Option<String> {
        match target {
            WaitTarget::SpecificWorker(wid) => inner
                .workers
                .get(wid)
                .filter(|w| w.status == WorkerStatus::OnlineIdle && w.active_session_id.is_none())
                .map(|w| w.worker_id.clone()),
            WaitTarget::TraitQuery { match_attrs, tags } => inner
                .workers
                .values()
                .filter(|w| {
                    w.status == WorkerStatus::OnlineIdle
                        && w.active_session_id.is_none()
                        && w.traits.matches(match_attrs, tags)
                })
                .min_by_key(|w| w.epoch)
                .map(|w| w.worker_id.clone()),
        }
    }

    fn prune_expired_waiters_locked(inner: &mut HubInner) {
        let now = Utc::now();
        inner.wait_queue.retain(|q| q.expires_at > now);
    }

    fn dispatch_queue_locked(inner: &mut HubInner) {
        Self::prune_expired_waiters_locked(inner);
        let mut idx = 0;
        while idx < inner.wait_queue.len() {
            if inner.wait_queue[idx].notify.is_none() {
                idx += 1;
                continue;
            }
            let target = inner.wait_queue[idx].target.clone();
            if let Some(wid) = Self::find_idle_worker_locked(inner, &target) {
                let mut waiter = inner.wait_queue.remove(idx).unwrap();
                if let Some(tx) = waiter.notify.take() {
                    if let Some(w) = inner.workers.get_mut(&wid) {
                        w.status = WorkerStatus::OnlineBusy;
                        w.active_session_id = waiter.session_id.clone();
                    }
                    if tx.send(wid.clone()).is_err() {
                        // Receiver was dropped; release worker immediately
                        if let Some(w) = inner.workers.get_mut(&wid) {
                            w.status = WorkerStatus::OnlineIdle;
                            w.active_session_id = None;
                        }
                    }
                }
            } else {
                idx += 1;
            }
        }
    }

    pub async fn start_session(
        &self,
        client_conn_id: Uuid,
        params: StartSessionParams,
    ) -> Result<StartSessionResult, RpcError> {
        let caller_id = params
            .caller_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);

        // Get-or-resume: if caller_id is supplied (and force_new is false), resume an
        // existing non-purged session owned by this caller on the matching worker.
        if let Some(ref cid) = caller_id {
            if !params.force_new {
                let existing_sid = {
                    let inner = self.inner.lock().await;
                    inner
                        .sessions
                        .values()
                        .filter(|s| {
                            s.state != SessionState::Purged
                                && s.caller_id.as_deref() == Some(cid.as_str())
                        })
                        .filter(|s| {
                            if let Some(ref wid) = params.worker_id {
                                &s.worker_id == wid
                            } else {
                                inner.workers.get(&s.worker_id).is_some_and(|w| {
                                    w.status != WorkerStatus::Offline
                                        && w.traits.matches(&params.match_attrs, &params.tags)
                                })
                            }
                        })
                        .max_by_key(|s| s.last_active_at)
                        .map(|s| s.session_id.clone())
                };

                if let Some(existing_sid) = existing_sid {
                    let (worker_id, notice) = self
                        .ensure_session_active(&existing_sid, client_conn_id, params.wait_timeout_ms)
                        .await?;
                    let inner = self.inner.lock().await;
                    let s = inner.sessions.get(&existing_sid).ok_or_else(|| {
                        RpcError::new(ErrorCode::SessionNotFound, "session disappeared")
                    })?;
                    let traits = inner
                        .workers
                        .get(&worker_id)
                        .map(|w| w.traits.clone())
                        .unwrap_or_default();
                    return Ok(StartSessionResult {
                        session_id: existing_sid,
                        worker_id,
                        traits,
                        workspace_dir: s.workspace_dir.clone(),
                        cwd: s.cwd.clone(),
                        epoch: s.last_epoch,
                        resumed: true,
                        session_notice: notice,
                    });
                }
            }
        }

        let session_id = format!("sess-{}", &Uuid::new_v4().to_string()[..12]);
        let wait_timeout = Duration::from_millis(
            params
                .wait_timeout_ms
                .unwrap_or(self.config.default_wait_timeout_ms),
        );
        let target = if let Some(ref wid) = params.worker_id {
            WaitTarget::SpecificWorker(wid.clone())
        } else {
            WaitTarget::TraitQuery {
                match_attrs: params.match_attrs.clone(),
                tags: params.tags.clone(),
            }
        };

        let worker_id = self
            .acquire_worker_lock(
                target,
                Some(session_id.clone()),
                wait_timeout,
                params.queue_ticket_id.clone(),
            )
            .await?;

        // Open session workspace on the worker
        let open_res = self
            .call_worker(
                &worker_id,
                "worker.session_open",
                serde_json::to_value(WorkerSessionOpenParams {
                    session_id: session_id.clone(),
                    workspace: params.workspace.clone(),
                    cwd: params.cwd.clone(),
                })
                .unwrap(),
                Duration::from_secs(30),
            )
            .await;

        let opened: WorkerSessionOpenResult = match open_res {
            Ok(val) => serde_json::from_value(val)
                .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?,
            Err(e) => {
                // Roll back lock
                let mut inner = self.inner.lock().await;
                if let Some(w) = inner.workers.get_mut(&worker_id) {
                    if w.active_session_id.as_deref() == Some(session_id.as_str()) {
                        w.active_session_id = None;
                        if w.status == WorkerStatus::OnlineBusy {
                            w.status = WorkerStatus::OnlineIdle;
                        }
                    }
                }
                Self::dispatch_queue_locked(&mut inner);
                return Err(e);
            }
        };

        let mut inner = self.inner.lock().await;
        let now = Utc::now();
        let (epoch, traits) = {
            let w = inner.workers.get_mut(&worker_id).unwrap();
            if w.last_session_id.as_deref() != Some(session_id.as_str()) {
                w.epoch += 1;
                w.last_session_id = Some(session_id.clone());
            }
            w.active_session_id = Some(session_id.clone());
            w.status = WorkerStatus::OnlineBusy;
            (w.epoch, w.traits.clone())
        };

        inner.sessions.insert(
            session_id.clone(),
            SessionEntry {
                session_id: session_id.clone(),
                worker_id: worker_id.clone(),
                caller_id: caller_id.clone(),
                client_conn_id: Some(client_conn_id),
                state: SessionState::Active,
                workspace_dir: opened.workspace_dir.clone(),
                cwd: opened.cwd.clone(),
                active_tasks: 0,
                active_transfers: 0,
                daemon_only_tasks: false,
                last_epoch: epoch,
                idle_lock_ttl_s: params
                    .idle_lock_ttl_s
                    .unwrap_or(self.config.default_idle_lock_ttl_s),
                purge_ttl_s: self.config.default_purge_ttl_s,
                persist_on_disconnect: params.persist_on_disconnect,
                max_detached_ttl_s: params.max_detached_ttl_s.unwrap_or(14_400),
                created_at: now,
                last_active_at: now,
                disconnected_at: None,
                suspended_at: None,
                stopped_tasks_on_suspend: 0,
                synced_repos: Vec::new(),
            },
        );

        info!(session_id = %session_id, worker_id = %worker_id, caller_id = ?caller_id, epoch, "session started");
        Self::push_event_locked(
            &mut inner,
            &self.event_tx,
            "session_start",
            "info",
            Some(worker_id.clone()),
            Some(session_id.clone()),
            format!(
                "session started (epoch={epoch}{})",
                caller_id
                    .as_deref()
                    .map(|c| format!(", caller={c}"))
                    .unwrap_or_default()
            ),
        );
        self.save_state_locked(&inner);
        Ok(StartSessionResult {
            session_id,
            worker_id,
            traits,
            workspace_dir: opened.workspace_dir,
            cwd: opened.cwd,
            epoch,
            resumed: false,
            session_notice: None,
        })
    }

    /// Ensures session is ACTIVE (transparently reviving if SUSPENDED) and returns
    /// `(worker_id, optional_session_notice)`.
    pub async fn ensure_session_active(
        &self,
        session_id: &str,
        client_conn_id: Uuid,
        wait_timeout_ms: Option<u64>,
    ) -> Result<(String, Option<String>), RpcError> {
        let (state, worker_id) = {
            let mut inner = self.inner.lock().await;
            let Some(s) = inner.sessions.get_mut(session_id) else {
                return Err(RpcError::new(
                    ErrorCode::SessionNotFound,
                    format!("session '{session_id}' not found"),
                ));
            };
            match s.state {
                SessionState::Purged => {
                    return Err(RpcError::new(
                        ErrorCode::SessionPurged,
                        format!("session '{session_id}' has been purged"),
                    ));
                }
                SessionState::Active => {
                    s.last_active_at = Utc::now();
                    s.client_conn_id = Some(client_conn_id);
                    s.disconnected_at = None;
                    return Ok((s.worker_id.clone(), None));
                }
                SessionState::Suspended => (s.state, s.worker_id.clone()),
            }
        };

        debug_assert_eq!(state, SessionState::Suspended);
        let wait_timeout = Duration::from_millis(
            wait_timeout_ms.unwrap_or(self.config.default_wait_timeout_ms),
        );

        // Transparent revival: re-acquire lock on the pinned worker
        let _ = self
            .acquire_worker_lock(
                WaitTarget::SpecificWorker(worker_id.clone()),
                Some(session_id.to_string()),
                wait_timeout,
                None,
            )
            .await?;

        let mut inner = self.inner.lock().await;
        let now = Utc::now();
        let (new_epoch, prev_worker_epoch, other_sessions_ran) = {
            let w = inner.workers.get_mut(&worker_id).unwrap();
            let prev = w.epoch;
            let other = w.last_session_id.as_deref() != Some(session_id);
            if other {
                w.epoch += 1;
                w.last_session_id = Some(session_id.to_string());
            }
            w.active_session_id = Some(session_id.to_string());
            w.status = WorkerStatus::OnlineBusy;
            (w.epoch, prev, other)
        };

        let s = inner.sessions.get_mut(session_id).unwrap();
        let epoch_delta = prev_worker_epoch.saturating_sub(s.last_epoch);
        let stopped_tasks = s.stopped_tasks_on_suspend;
        s.state = SessionState::Active;
        s.client_conn_id = Some(client_conn_id);
        s.disconnected_at = None;
        s.suspended_at = None;
        s.last_active_at = now;
        s.last_epoch = new_epoch;
        s.stopped_tasks_on_suspend = 0;

        let mut notices = Vec::new();
        if other_sessions_ran || epoch_delta > 0 {
            notices.push(format!(
                "Session resumed after suspension; {} other session(s) ran on worker '{}' in the meantime (isolated files untouched; hardware/OS state may have changed).",
                epoch_delta.max(1),
                worker_id
            ));
        }
        if stopped_tasks > 0 {
            notices.push(format!(
                "{stopped_tasks} background task(s) were stopped when the session suspended."
            ));
        }
        let notice = if notices.is_empty() {
            None
        } else {
            Some(notices.join(" "))
        };

        info!(session_id = %session_id, worker_id = %worker_id, notice = ?notice, "session revived");
        Self::push_event_locked(
            &mut inner,
            &self.event_tx,
            "session_revive",
            "info",
            Some(worker_id.clone()),
            Some(session_id.to_string()),
            notice
                .clone()
                .unwrap_or_else(|| "session revived from suspended state".to_string()),
        );
        self.save_state_locked(&inner);
        Ok((worker_id, notice))
    }

    pub async fn update_session_after_exec(
        &self,
        session_id: &str,
        cwd: Option<String>,
        active_tasks: Option<usize>,
        synced_repo: Option<String>,
    ) {
        let mut inner = self.inner.lock().await;
        let mut changed = false;
        if let Some(s) = inner.sessions.get_mut(session_id) {
            s.last_active_at = Utc::now();
            if let Some(c) = cwd {
                if s.cwd != c {
                    s.cwd = c;
                    changed = true;
                }
            }
            if let Some(n) = active_tasks {
                if s.active_tasks != n {
                    s.active_tasks = n;
                    changed = true;
                }
            }
            if let Some(r) = synced_repo {
                if !s.synced_repos.contains(&r) {
                    s.synced_repos.push(r);
                    changed = true;
                }
            }
        }
        if changed {
            self.save_state_locked(&inner);
        }
    }

    pub async fn suspend_session(&self, session_id: &str, reason: &str) -> Result<(), RpcError> {
        let worker_id = {
            let inner = self.inner.lock().await;
            let Some(s) = inner.sessions.get(session_id) else {
                return Err(RpcError::new(
                    ErrorCode::SessionNotFound,
                    format!("session '{session_id}' not found"),
                ));
            };
            if s.state != SessionState::Active {
                return Ok(());
            }
            s.worker_id.clone()
        };

        let stopped_tasks = match self
            .call_worker(
                &worker_id,
                "worker.session_suspend",
                serde_json::to_value(WorkerSessionIdParams {
                    session_id: session_id.to_string(),
                })
                .unwrap(),
                Duration::from_secs(15),
            )
            .await
        {
            Ok(v) => serde_json::from_value::<WorkerSessionSuspendResult>(v)
                .map(|r| r.stopped_tasks)
                .unwrap_or(0),
            Err(e) => {
                warn!(session_id = %session_id, error = %e, "worker.session_suspend failed; releasing lock anyway");
                0
            }
        };

        let mut inner = self.inner.lock().await;
        if let Some(s) = inner.sessions.get_mut(session_id) {
            if s.state == SessionState::Active {
                s.state = SessionState::Suspended;
                s.suspended_at = Some(Utc::now());
                s.active_tasks = 0;
                s.stopped_tasks_on_suspend = stopped_tasks;
            }
        }
        if let Some(w) = inner.workers.get_mut(&worker_id) {
            if w.active_session_id.as_deref() == Some(session_id) {
                w.active_session_id = None;
                if w.status == WorkerStatus::OnlineBusy {
                    w.status = WorkerStatus::OnlineIdle;
                }
            }
        }
        Self::dispatch_queue_locked(&mut inner);
        Self::push_event_locked(
            &mut inner,
            &self.event_tx,
            "session_suspend",
            "info",
            Some(worker_id.clone()),
            Some(session_id.to_string()),
            format!("session suspended (reason={reason}, stopped_tasks={stopped_tasks})"),
        );
        self.save_state_locked(&inner);
        info!(session_id = %session_id, worker_id = %worker_id, reason = %reason, stopped_tasks, "session suspended");
        Ok(())
    }

    pub async fn purge_session(&self, session_id: &str) -> Result<EndSessionResult, RpcError> {
        let worker_id = {
            let inner = self.inner.lock().await;
            let Some(s) = inner.sessions.get(session_id) else {
                return Err(RpcError::new(
                    ErrorCode::SessionNotFound,
                    format!("session '{session_id}' not found"),
                ));
            };
            if s.state == SessionState::Purged {
                return Ok(EndSessionResult {
                    session_id: session_id.to_string(),
                    purged: true,
                    state: Some(SessionState::Purged),
                });
            }
            s.worker_id.clone()
        };

        if let Err(e) = self
            .call_worker(
                &worker_id,
                "worker.session_purge",
                serde_json::to_value(WorkerSessionIdParams {
                    session_id: session_id.to_string(),
                })
                .unwrap(),
                Duration::from_secs(20),
            )
            .await
        {
            warn!(session_id = %session_id, error = %e, "worker.session_purge failed; marking purged");
        }

        let mut inner = self.inner.lock().await;
        if let Some(s) = inner.sessions.get_mut(session_id) {
            s.state = SessionState::Purged;
            s.active_tasks = 0;
        }
        if let Some(w) = inner.workers.get_mut(&worker_id) {
            if w.active_session_id.as_deref() == Some(session_id) {
                w.active_session_id = None;
                if w.status == WorkerStatus::OnlineBusy {
                    w.status = WorkerStatus::OnlineIdle;
                }
            }
        }
        Self::dispatch_queue_locked(&mut inner);
        Self::push_event_locked(
            &mut inner,
            &self.event_tx,
            "session_purge",
            "info",
            Some(worker_id.clone()),
            Some(session_id.to_string()),
            "session purged",
        );
        self.save_state_locked(&inner);
        info!(session_id = %session_id, worker_id = %worker_id, "session purged");
        Ok(EndSessionResult {
            session_id: session_id.to_string(),
            purged: true,
            state: Some(SessionState::Purged),
        })
    }

    /// Force-release a zombie session lock locally on the Hub when a worker reports
    /// `SESSION_NOT_FOUND` (e.g. session directory was deleted externally).
    pub async fn release_missing_session(&self, session_id: &str) {
        let mut inner = self.inner.lock().await;
        let worker_id = if let Some(s) = inner.sessions.get_mut(session_id) {
            s.state = SessionState::Purged;
            s.active_tasks = 0;
            s.active_transfers = 0;
            Some(s.worker_id.clone())
        } else {
            None
        };
        if let Some(wid) = worker_id.clone() {
            if let Some(w) = inner.workers.get_mut(&wid) {
                if w.active_session_id.as_deref() == Some(session_id) {
                    w.active_session_id = None;
                    if w.status == WorkerStatus::OnlineBusy {
                        w.status = WorkerStatus::OnlineIdle;
                    }
                }
            }
        }
        Self::dispatch_queue_locked(&mut inner);
        Self::push_event_locked(
            &mut inner,
            &self.event_tx,
            "session_missing",
            "warn",
            worker_id,
            Some(session_id.to_string()),
            "released zombie session after worker reported SESSION_NOT_FOUND",
        );
        self.save_state_locked(&inner);
        warn!(session_id = %session_id, "released zombie session after worker reported SESSION_NOT_FOUND");
    }

    pub async fn session_status(&self, session_id: &str) -> Result<SessionSummary, RpcError> {
        let inner = self.inner.lock().await;
        let Some(s) = inner.sessions.get(session_id) else {
            return Err(RpcError::new(
                ErrorCode::SessionNotFound,
                format!("session '{session_id}' not found"),
            ));
        };
        let now = Utc::now();
        Ok(SessionSummary {
            session_id: s.session_id.clone(),
            worker_id: s.worker_id.clone(),
            state: s.state,
            workspace_dir: s.workspace_dir.clone(),
            cwd: s.cwd.clone(),
            active_tasks: s.active_tasks,
            active_transfers: s.active_transfers,
            idle_seconds: (now - s.last_active_at).num_seconds().max(0) as u64,
            idle_lock_ttl_s: s.idle_lock_ttl_s,
            epoch: s.last_epoch,
            created_at: s.created_at,
            last_active_at: s.last_active_at,
            caller_id: s.caller_id.clone(),
            synced_repos: s.synced_repos.clone(),
        })
    }

    pub async fn hub_info(&self) -> HubInfo {
        let inner = self.inner.lock().await;
        let now = Utc::now();
        let mut online_idle = 0;
        let mut online_busy = 0;
        let mut offline = 0;
        let mut outdated = 0;
        for w in inner.workers.values() {
            match w.status {
                WorkerStatus::OnlineIdle => online_idle += 1,
                WorkerStatus::OnlineBusy => online_busy += 1,
                WorkerStatus::Offline => offline += 1,
            }
            if w.status != WorkerStatus::Offline
                && w.update_status == UpdateStatus::OutdatedCompatible
            {
                outdated += 1;
            }
        }
        let mut active = 0;
        let mut suspended = 0;
        for s in inner.sessions.values() {
            match s.state {
                SessionState::Active => active += 1,
                SessionState::Suspended => suspended += 1,
                SessionState::Purged => {}
            }
        }
        HubInfo {
            protocol_version: PROTOCOL_VERSION.to_string(),
            app_version: APP_VERSION.to_string(),
            started_at: inner.started_at,
            uptime_seconds: (now - inner.started_at).num_seconds().max(0) as u64,
            workers_online_idle: online_idle,
            workers_online_busy: online_busy,
            workers_offline: offline,
            workers_outdated: outdated,
            sessions_active: active,
            sessions_suspended: suspended,
            sessions_queued: inner.wait_queue.len(),
            recent_incompatible_peers: inner.recent_incompatible_peers.iter().cloned().collect(),
        }
    }

    pub async fn list_workers(&self, params: ListWorkersParams) -> ListWorkersResult {
        let inner = self.inner.lock().await;
        let mut workers: Vec<WorkerInfo> = inner
            .workers
            .values()
            .filter(|w| {
                (params.include_offline || w.status != WorkerStatus::Offline)
                    && w.traits.matches(&params.match_attrs, &params.tags)
            })
            .map(|w| {
                let qd = inner
                    .wait_queue
                    .iter()
                    .filter(|q| match &q.target {
                        WaitTarget::SpecificWorker(id) => id == &w.worker_id,
                        WaitTarget::TraitQuery { match_attrs, tags } => {
                            w.traits.matches(match_attrs, tags)
                        }
                    })
                    .count();
                WorkerInfo {
                    worker_id: w.worker_id.clone(),
                    status: w.status,
                    traits: w.traits.clone(),
                    protocol_version: w.protocol_version.clone(),
                    app_version: w.app_version.clone(),
                    update_status: w.update_status,
                    epoch: w.epoch,
                    current_session_id: w.active_session_id.clone(),
                    queue_depth: qd,
                    last_heartbeat_at: w.last_heartbeat_at,
                }
            })
            .collect();
        workers.sort_by(|a, b| a.worker_id.cmp(&b.worker_id));
        ListWorkersResult { workers }
    }

    pub async fn list_sessions(&self) -> Vec<SessionSummary> {
        let inner = self.inner.lock().await;
        let now = Utc::now();
        let mut out: Vec<SessionSummary> = inner
            .sessions
            .values()
            .filter(|s| s.state != SessionState::Purged)
            .map(|s| SessionSummary {
                session_id: s.session_id.clone(),
                worker_id: s.worker_id.clone(),
                state: s.state,
                workspace_dir: s.workspace_dir.clone(),
                cwd: s.cwd.clone(),
                active_tasks: s.active_tasks,
                active_transfers: s.active_transfers,
                idle_seconds: (now - s.last_active_at).num_seconds().max(0) as u64,
                idle_lock_ttl_s: s.idle_lock_ttl_s,
                epoch: s.last_epoch,
                created_at: s.created_at,
                last_active_at: s.last_active_at,
                caller_id: s.caller_id.clone(),
                synced_repos: s.synced_repos.clone(),
            })
            .collect();
        out.sort_by(|a, b| b.last_active_at.cmp(&a.last_active_at));
        out
    }

    pub async fn reaper_tick(&self) {
        let now = Utc::now();
        let hb_timeout = chrono::Duration::milliseconds((self.config.heartbeat_interval_ms * 3) as i64);
        let disconnect_grace = chrono::Duration::seconds(self.config.disconnect_grace_s as i64);

        let mut to_suspend = Vec::new();
        let mut to_purge = Vec::new();

        {
            let mut inner = self.inner.lock().await;
            Self::prune_expired_waiters_locked(&mut inner);

            // Check stale worker heartbeats
            let mut timed_out_sessions = Vec::new();
            for w in inner.workers.values_mut() {
                if w.status != WorkerStatus::Offline && (now - w.last_heartbeat_at) > hb_timeout {
                    warn!(worker_id = %w.worker_id, "worker heartbeat timed out; marking OFFLINE");
                    w.status = WorkerStatus::Offline;
                    w.ws_tx = None;
                    if let Some(sid) = w.active_session_id.take() {
                        timed_out_sessions.push(sid);
                    }
                }
            }
            for sid in timed_out_sessions {
                if let Some(s) = inner.sessions.get_mut(&sid) {
                    if s.state == SessionState::Active {
                        s.state = SessionState::Suspended;
                        s.suspended_at = Some(now);
                        s.active_tasks = 0;
                    }
                }
            }

            // Check active sessions for idle suspension or disconnect grace expiry
            for s in inner.sessions.values() {
                match s.state {
                    SessionState::Active => {
                        if let Some(disc_at) = s.disconnected_at {
                            let limit = if s.persist_on_disconnect {
                                chrono::Duration::seconds(s.max_detached_ttl_s as i64)
                            } else {
                                disconnect_grace
                            };
                            if (now - disc_at) > limit {
                                to_suspend.push((s.session_id.clone(), "client_disconnect_timeout"));
                                continue;
                            }
                        }
                        let idle_secs = (now - s.last_active_at).num_seconds().max(0) as u64;
                        let finite_running = (s.active_tasks > 0 && !s.daemon_only_tasks) || s.active_transfers > 0;
                        if !finite_running && idle_secs >= s.idle_lock_ttl_s {
                            to_suspend.push((s.session_id.clone(), "idle_lock_ttl"));
                        }
                    }
                    SessionState::Suspended => {
                        let inactive_secs = (now - s.last_active_at).num_seconds().max(0) as u64;
                        if inactive_secs >= s.purge_ttl_s {
                            to_purge.push(s.session_id.clone());
                        }
                    }
                    SessionState::Purged => {}
                }
            }
        }

        for (sid, reason) in to_suspend {
            let _ = self.suspend_session(&sid, reason).await;
        }
        for sid in to_purge {
            let _ = self.purge_session(&sid).await;
        }
    }
}
