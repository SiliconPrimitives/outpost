use crate::config::WorkerConfig;
use crate::fs_tools;
use crate::git_sync;
use crate::platform;
use chrono::{DateTime, Utc};
use outpost_protocol::*;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File};
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;
use tokio::sync::{Mutex, Notify, mpsc, oneshot};
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

const MAX_INLINE_OUTPUT_BYTES: usize = 32 * 1024;
const STREAM_STALL_TIMEOUT: Duration = Duration::from_secs(60);
const STALE_STREAM_REAP_AGE: Duration = Duration::from_secs(120);
const FILE_IO_BUF_SIZE: usize = 1024 * 1024;

pub enum BinItem {
    Frame(Message),
    Flush(oneshot::Sender<()>),
}

#[derive(Clone)]
pub struct WorkerWsTx {
    pub ctl: mpsc::Sender<Message>,
    pub bin: mpsc::Sender<BinItem>,
}

pub struct TaskHandle {
    pub task_id: String,
    pub command: String,
    pub is_daemon: bool,
    pub pid: Option<u32>,
    pub status: String,
    pub exit_code: Option<i32>,
    pub log_path: PathBuf,
    pub started_at: DateTime<Utc>,
    pub stdin_tx: Option<mpsc::Sender<Vec<u8>>>,
    pub done_notify: Arc<Notify>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedSessionState {
    session_id: String,
    workspace_dir: PathBuf,
    #[serde(default)]
    is_named_workspace: bool,
    cwd: PathBuf,
    env: BTreeMap<String, String>,
    #[serde(default)]
    synced_repos: HashMap<String, (String, String)>,
}

pub struct WorkerSession {
    pub session_id: String,
    pub session_dir: PathBuf,
    pub workspace_dir: PathBuf,
    pub is_named_workspace: bool,
    pub cwd: PathBuf,
    pub env: BTreeMap<String, String>,
    pub tasks: HashMap<String, Arc<Mutex<TaskHandle>>>,
    /// repo_name -> (repo_key, last_synced_tree)
    pub synced_repos: HashMap<String, (String, String)>,
}

impl WorkerSession {
    pub fn repo_base_dir(&self) -> &Path {
        if self.is_named_workspace {
            &self.workspace_dir
        } else {
            &self.session_dir
        }
    }

    pub fn save_state(&self) {
        let state = PersistedSessionState {
            session_id: self.session_id.clone(),
            workspace_dir: self.workspace_dir.clone(),
            is_named_workspace: self.is_named_workspace,
            cwd: self.cwd.clone(),
            env: self.env.clone(),
            synced_repos: self.synced_repos.clone(),
        };
        let state_path = self.session_dir.join("state.json");
        if let Ok(bytes) = serde_json::to_vec(&state) {
            if let Ok(mut tmp) = tempfile::NamedTempFile::new_in(&self.session_dir) {
                if tmp.write_all(&bytes).is_ok() {
                    let _ = tmp.persist(&state_path);
                }
            }
        }
    }

    pub async fn active_task_count(&self) -> usize {
        let mut count = 0;
        for t in self.tasks.values() {
            let guard = t.lock().await;
            if guard.status == "running" {
                count += 1;
            }
        }
        count
    }
}

pub enum IncomingStreamKind {
    PutFile {
        remote_path: PathBuf,
        mode: Option<u32>,
    },
    GitSyncPush {
        session_id: String,
        repo_key: String,
        repo_name: String,
        snapshot_commit: String,
        snapshot_tree: String,
        force: bool,
    },
}

pub struct IncomingStream {
    pub temp_path: PathBuf,
    pub file: BufWriter<File>,
    pub hasher: Sha256,
    pub bytes: u64,
    pub last_activity: Instant,
    pub finished: bool,
    pub aborted: bool,
    pub eof_notify: Option<oneshot::Sender<Result<(u64, String), RpcError>>>,
    pub kind: IncomingStreamKind,
}

pub struct WorkerRuntime {
    pub config: WorkerConfig,
    pub sessions: Mutex<HashMap<String, Arc<Mutex<WorkerSession>>>>,
    pub incoming_streams: Mutex<HashMap<Uuid, IncomingStream>>,
    pub ws_tx: Mutex<Option<WorkerWsTx>>,
}

impl WorkerRuntime {
    pub fn new(config: WorkerConfig) -> Arc<Self> {
        Arc::new(Self {
            config,
            sessions: Mutex::new(HashMap::new()),
            incoming_streams: Mutex::new(HashMap::new()),
            ws_tx: Mutex::new(None),
        })
    }

    pub async fn set_ws_tx(&self, tx: Option<WorkerWsTx>) {
        *self.ws_tx.lock().await = tx;
    }

    async fn emit_event(&self, event: &str, data: serde_json::Value) {
        let tx = self.ws_tx.lock().await.clone();
        if let Some(tx) = tx {
            let msg = WireMessage::evt(event, data);
            if let Ok(txt) = serde_json::to_string(&msg) {
                let _ = tx.ctl.send(Message::Text(txt.into())).await;
            }
        }
    }

    async fn send_binary_raw(&self, encoded: Vec<u8>) -> Result<(), RpcError> {
        let tx = self
            .ws_tx
            .lock()
            .await
            .clone()
            .ok_or_else(|| RpcError::new(ErrorCode::WorkerOffline, "worker ws disconnected"))?;
        tx.bin
            .send(BinItem::Frame(Message::Binary(encoded.into())))
            .await
            .map_err(|e| RpcError::new(ErrorCode::TransferError, e.to_string()))
    }

    async fn flush_binary(&self) -> Result<(), RpcError> {
        let tx = self
            .ws_tx
            .lock()
            .await
            .clone()
            .ok_or_else(|| RpcError::new(ErrorCode::WorkerOffline, "worker ws disconnected"))?;
        let (otx, orx) = oneshot::channel();
        tx.bin
            .send(BinItem::Flush(otx))
            .await
            .map_err(|e| RpcError::new(ErrorCode::TransferError, e.to_string()))?;
        let _ = orx.await;
        Ok(())
    }

    pub async fn get_session(&self, session_id: &str) -> Result<Arc<Mutex<WorkerSession>>, RpcError> {
        {
            let sessions = self.sessions.lock().await;
            if let Some(s) = sessions.get(session_id) {
                return Ok(s.clone());
            }
        }

        // Rehydrate persisted session state after a worker restart
        let session_dir = self.config.data_dir.join("sessions").join(session_id);
        let state_path = session_dir.join("state.json");
        if state_path.is_file() {
            if let Ok(raw) = fs::read_to_string(&state_path) {
                if let Ok(persisted) = serde_json::from_str::<PersistedSessionState>(&raw) {
                    let _ = fs::create_dir_all(session_dir.join("logs"));
                    let _ = fs::create_dir_all(&persisted.workspace_dir);
                    let cwd = if persisted.cwd.exists() {
                        persisted.cwd
                    } else {
                        persisted.workspace_dir.clone()
                    };
                    let restored = Arc::new(Mutex::new(WorkerSession {
                        session_id: persisted.session_id,
                        session_dir,
                        workspace_dir: persisted.workspace_dir,
                        is_named_workspace: persisted.is_named_workspace,
                        cwd,
                        env: persisted.env,
                        tasks: HashMap::new(),
                        synced_repos: persisted.synced_repos,
                    }));
                    let mut sessions = self.sessions.lock().await;
                    let entry = sessions
                        .entry(session_id.to_string())
                        .or_insert_with(|| restored.clone())
                        .clone();
                    return Ok(entry);
                }
            }
        }

        Err(RpcError::new(
            ErrorCode::SessionNotFound,
            format!("worker has no session '{session_id}'"),
        ))
    }

    /// Reap abandoned incoming upload streams whose temp files would otherwise leak on disk.
    pub async fn reap_stale_streams(&self) {
        let mut removed = Vec::new();
        {
            let mut streams = self.incoming_streams.lock().await;
            let stale_ids: Vec<Uuid> = streams
                .iter()
                .filter(|(_, st)| st.last_activity.elapsed() > STALE_STREAM_REAP_AGE)
                .map(|(id, _)| *id)
                .collect();
            for id in stale_ids {
                if let Some(st) = streams.remove(&id) {
                    removed.push(st);
                }
            }
        }
        for mut st in removed {
            if let Some(tx) = st.eof_notify.take() {
                let _ = tx.send(Err(RpcError::new(
                    ErrorCode::Timeout,
                    "abandoned upload stream reaped",
                )));
            }
            drop(st.file);
            let _ = fs::remove_file(&st.temp_path);
        }
    }

    /// Clean up all unfinished incoming upload streams when the worker WebSocket disconnects.
    pub async fn cleanup_all_streams(&self) {
        let drained: Vec<IncomingStream> = {
            let mut streams = self.incoming_streams.lock().await;
            streams.drain().map(|(_, v)| v).collect()
        };
        for mut st in drained {
            if let Some(tx) = st.eof_notify.take() {
                let _ = tx.send(Err(RpcError::new(
                    ErrorCode::WorkerOffline,
                    "worker disconnected during upload",
                )));
            }
            drop(st.file);
            let _ = fs::remove_file(&st.temp_path);
        }
    }

    pub async fn handle_incoming_binary(&self, raw: &[u8]) {
        let Ok((stream_id, _seq, flags, payload)) = BinaryFrame::decode_ref(raw) else {
            return;
        };
        let mut streams = self.incoming_streams.lock().await;
        let Some(stream) = streams.get_mut(&stream_id) else {
            return;
        };
        stream.last_activity = Instant::now();
        if (flags & BINARY_FLAG_ABORT) != 0 {
            stream.aborted = true;
            stream.finished = true;
            if let Some(tx) = stream.eof_notify.take() {
                let _ = tx.send(Err(RpcError::new(
                    ErrorCode::TransferError,
                    "transfer aborted by sender",
                )));
            }
            return;
        }
        if !payload.is_empty() {
            if self.config.max_transfer_bytes > 0
                && stream.bytes + payload.len() as u64 > self.config.max_transfer_bytes
            {
                stream.aborted = true;
                stream.finished = true;
                if let Some(tx) = stream.eof_notify.take() {
                    let _ = tx.send(Err(RpcError::new(
                        ErrorCode::TransferError,
                        format!(
                            "transfer exceeded max_transfer_bytes ({} bytes)",
                            self.config.max_transfer_bytes
                        ),
                    )));
                }
                return;
            }
            if let Err(e) = stream.file.write_all(payload) {
                stream.aborted = true;
                stream.finished = true;
                if let Some(tx) = stream.eof_notify.take() {
                    let _ = tx.send(Err(RpcError::new(ErrorCode::TransferError, e.to_string())));
                }
                return;
            }
            stream.hasher.update(payload);
            stream.bytes += payload.len() as u64;
        }
        if (flags & BINARY_FLAG_EOF) != 0 {
            if let Err(e) = stream.file.flush() {
                stream.aborted = true;
                stream.finished = true;
                if let Some(tx) = stream.eof_notify.take() {
                    let _ = tx.send(Err(RpcError::new(ErrorCode::TransferError, e.to_string())));
                }
                return;
            }
            stream.finished = true;
            let digest = hex::encode(stream.hasher.clone().finalize());
            if let Some(tx) = stream.eof_notify.take() {
                let _ = tx.send(Ok((stream.bytes, digest)));
            }
        }
    }

    pub async fn session_open(
        &self,
        params: WorkerSessionOpenParams,
    ) -> Result<WorkerSessionOpenResult, RpcError> {
        let session_dir = self
            .config
            .data_dir
            .join("sessions")
            .join(&params.session_id);
        let scratch_dir = session_dir.join("scratch");
        let logs_dir = session_dir.join("logs");
        fs::create_dir_all(&scratch_dir)
            .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;
        fs::create_dir_all(&logs_dir)
            .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;

        let is_named_workspace = params.workspace.is_some();
        let workspace_dir = if let Some(ref ws_name) = params.workspace {
            let clean: String = ws_name
                .chars()
                .map(|c| {
                    if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                        c
                    } else {
                        '_'
                    }
                })
                .collect();
            let dir = self.config.data_dir.join("workspaces").join(clean);
            fs::create_dir_all(&dir)
                .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;
            dir
        } else {
            scratch_dir.clone()
        };

        let initial_cwd = if let Some(ref requested) = params.cwd {
            fs_tools::resolve_path(&workspace_dir, requested, &self.config.allowed_roots)?
        } else {
            workspace_dir.clone()
        };

        let mut env: BTreeMap<String, String> = std::env::vars().collect();
        for (k, v) in &self.config.default_env {
            env.insert(k.clone(), v.clone());
        }

        let ws = WorkerSession {
            session_id: params.session_id.clone(),
            session_dir,
            workspace_dir: workspace_dir.clone(),
            is_named_workspace,
            cwd: initial_cwd.clone(),
            env,
            tasks: HashMap::new(),
            synced_repos: HashMap::new(),
        };
        ws.save_state();
        let session = Arc::new(Mutex::new(ws));

        self.sessions
            .lock()
            .await
            .insert(params.session_id, session);

        Ok(WorkerSessionOpenResult {
            workspace_dir: workspace_dir.to_string_lossy().to_string(),
            cwd: initial_cwd.to_string_lossy().to_string(),
        })
    }

    pub async fn session_suspend(
        &self,
        params: WorkerSessionIdParams,
    ) -> Result<WorkerSessionSuspendResult, RpcError> {
        let sess_arc = match self.get_session(&params.session_id).await {
            Ok(s) => s,
            Err(_) => return Ok(WorkerSessionSuspendResult { stopped_tasks: 0 }),
        };
        let sess = sess_arc.lock().await;
        let mut stopped = 0;
        for t in sess.tasks.values() {
            let mut guard = t.lock().await;
            if guard.status == "running" {
                if let Some(pid) = guard.pid {
                    platform::kill_process_group(pid);
                }
                guard.status = "killed".to_string();
                guard.stdin_tx = None;
                stopped += 1;
            }
        }
        Ok(WorkerSessionSuspendResult {
            stopped_tasks: stopped,
        })
    }

    pub async fn session_purge(&self, params: WorkerSessionIdParams) -> Result<(), RpcError> {
        let _ = self
            .session_suspend(WorkerSessionIdParams {
                session_id: params.session_id.clone(),
            })
            .await;
        let removed = self.sessions.lock().await.remove(&params.session_id);
        let session_dir = removed
            .as_ref()
            .map(|_| {
                self.config
                    .data_dir
                    .join("sessions")
                    .join(&params.session_id)
            })
            .unwrap_or_else(|| {
                self.config
                    .data_dir
                    .join("sessions")
                    .join(&params.session_id)
            });

        if session_dir.exists() {
            git_sync::cleanup_session_worktrees(&self.config.data_dir, &session_dir);
            let _ = fs::remove_dir_all(&session_dir);
        }
        Ok(())
    }

    pub async fn run_command(
        self: &Arc<Self>,
        params: RunCommandParams,
    ) -> Result<RunCommandResult, RpcError> {
        let sess_arc = self.get_session(&params.session_id).await?;
        let (cwd, env, logs_dir) = {
            let s = sess_arc.lock().await;
            (s.cwd.clone(), s.env.clone(), s.session_dir.join("logs"))
        };

        let task_id = format!("task-{}", &Uuid::new_v4().to_string()[..8]);
        let log_path = logs_dir.join(format!("{task_id}.log"));
        let state_file = logs_dir.join(format!("{task_id}.state"));
        let (shell_bin, shell_args) = platform::build_stateful_shell(&params.command, &state_file);

        let mut cmd = Command::new(&shell_bin);
        cmd.args(&shell_args)
            .current_dir(&cwd)
            .env_clear()
            .envs(&env)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        platform::configure_process_group(&mut cmd);

        let mut child = cmd.spawn().map_err(|e| {
            RpcError::new(
                ErrorCode::InternalError,
                format!("failed to spawn shell '{shell_bin}': {e}"),
            )
        })?;
        let pid = child.id();
        let mut child_stdin = child.stdin.take();
        let mut child_stdout = child.stdout.take().unwrap();
        let mut child_stderr = child.stderr.take().unwrap();

        let (stdin_tx, mut stdin_rx) = mpsc::channel::<Vec<u8>>(32);
        tokio::spawn(async move {
            if let Some(ref mut si) = child_stdin {
                while let Some(data) = stdin_rx.recv().await {
                    if si.write_all(&data).await.is_err() {
                        break;
                    }
                    let _ = si.flush().await;
                }
            }
        });

        let task_done_notify = Arc::new(Notify::new());
        let task_handle = Arc::new(Mutex::new(TaskHandle {
            task_id: task_id.clone(),
            command: params.command.clone(),
            is_daemon: params.is_daemon,
            pid,
            status: "running".to_string(),
            exit_code: None,
            log_path: log_path.clone(),
            started_at: Utc::now(),
            stdin_tx: Some(stdin_tx),
            done_notify: task_done_notify.clone(),
        }));

        {
            let mut s = sess_arc.lock().await;
            s.tasks.insert(task_id.clone(), task_handle.clone());
        }

        let log_file = Arc::new(Mutex::new(
            File::create(&log_path)
                .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?,
        ));
        let stdout_buf = Arc::new(Mutex::new(Vec::<u8>::new()));
        let stderr_buf = Arc::new(Mutex::new(Vec::<u8>::new()));

        let out_buf_c = stdout_buf.clone();
        let out_log_c = log_file.clone();
        let out_reader = tokio::spawn(async move {
            let mut chunk = [0u8; 8192];
            while let Ok(n) = child_stdout.read(&mut chunk).await {
                if n == 0 {
                    break;
                }
                let slice = &chunk[..n];
                let _ = out_log_c.lock().await.write_all(slice);
                let mut buf = out_buf_c.lock().await;
                if buf.len() < MAX_INLINE_OUTPUT_BYTES * 2 {
                    buf.extend_from_slice(slice);
                }
            }
        });

        let err_buf_c = stderr_buf.clone();
        let err_log_c = log_file.clone();
        let err_reader = tokio::spawn(async move {
            let mut chunk = [0u8; 8192];
            while let Ok(n) = child_stderr.read(&mut chunk).await {
                if n == 0 {
                    break;
                }
                let slice = &chunk[..n];
                let _ = err_log_c.lock().await.write_all(slice);
                let mut buf = err_buf_c.lock().await;
                if buf.len() < MAX_INLINE_OUTPUT_BYTES * 2 {
                    buf.extend_from_slice(slice);
                }
            }
        });

        let (done_tx, done_rx) = oneshot::channel::<Option<i32>>();
        let rt_clone = self.clone();
        let sess_c = sess_arc.clone();
        let handle_c = task_handle.clone();
        let state_file_c = state_file.clone();
        let session_id_c = params.session_id.clone();
        let timeout_ms = params.timeout_ms;

        tokio::spawn(async move {
            let status_opt = if let Some(t_ms) = timeout_ms {
                match tokio::time::timeout(Duration::from_millis(t_ms), child.wait()).await {
                    Ok(Ok(st)) => st.code(),
                    _ => {
                        if let Some(p) = pid {
                            platform::kill_process_group(p);
                        }
                        let _ = child.wait().await;
                        None
                    }
                }
            } else {
                child.wait().await.ok().and_then(|st| st.code())
            };

            let _ = out_reader.await;
            let _ = err_reader.await;

            // Update session cwd + env if snapshot was written
            if let Ok(bytes) = fs::read(&state_file_c) {
                if let Some((new_cwd, new_env)) = platform::parse_state_snapshot(&bytes) {
                    let mut s = sess_c.lock().await;
                    let p = PathBuf::from(&new_cwd);
                    if p.exists() {
                        s.cwd = p;
                    }
                    if !new_env.is_empty() {
                        s.env = new_env;
                    }
                    s.save_state();
                }
                let _ = fs::remove_file(&state_file_c);
            }

            {
                let mut h = handle_c.lock().await;
                if h.status == "running" {
                    h.status = "completed".to_string();
                }
                h.exit_code = status_opt;
                h.stdin_tx = None;
                h.done_notify.notify_waiters();
            }

            let active = { sess_c.lock().await.active_task_count().await };
            rt_clone
                .emit_event(
                    "task_finished",
                    serde_json::json!({
                        "session_id": session_id_c,
                        "active_tasks": active,
                    }),
                )
                .await;

            let _ = done_tx.send(status_opt);
        });

        let wait_ms = params.wait_ms.unwrap_or(10_000).min(300_000);
        match tokio::time::timeout(Duration::from_millis(wait_ms), done_rx).await {
            Ok(Ok(exit_code)) => {
                let (stdout_str, t1) = truncate_utf8(&stdout_buf.lock().await, MAX_INLINE_OUTPUT_BYTES);
                let (stderr_str, t2) = truncate_utf8(&stderr_buf.lock().await, MAX_INLINE_OUTPUT_BYTES);
                let truncated = t1 || t2;
                let (new_cwd, active) = {
                    let s = sess_arc.lock().await;
                    (
                        s.cwd.to_string_lossy().to_string(),
                        s.active_task_count().await,
                    )
                };
                Ok(RunCommandResult {
                    status: "completed".to_string(),
                    exit_code,
                    task_id: None,
                    stdout: stdout_str,
                    stderr: stderr_str,
                    truncated,
                    log_path: if truncated {
                        Some(log_path.to_string_lossy().to_string())
                    } else {
                        None
                    },
                    cwd: new_cwd,
                    active_tasks: active,
                    session_notice: None,
                })
            }
            _ => {
                let (stdout_str, t1) = truncate_utf8(&stdout_buf.lock().await, MAX_INLINE_OUTPUT_BYTES);
                let (stderr_str, t2) = truncate_utf8(&stderr_buf.lock().await, MAX_INLINE_OUTPUT_BYTES);
                let (cur_cwd, active) = {
                    let s = sess_arc.lock().await;
                    (
                        s.cwd.to_string_lossy().to_string(),
                        s.active_task_count().await,
                    )
                };
                Ok(RunCommandResult {
                    status: "running".to_string(),
                    exit_code: None,
                    task_id: Some(task_id),
                    stdout: stdout_str,
                    stderr: stderr_str,
                    truncated: t1 || t2,
                    log_path: Some(log_path.to_string_lossy().to_string()),
                    cwd: cur_cwd,
                    active_tasks: active,
                    session_notice: None,
                })
            }
        }
    }

    pub async fn manage_task(&self, params: ManageTaskParams) -> Result<ManageTaskResult, RpcError> {
        let sess_arc = self.get_session(&params.session_id).await?;
        let sess = sess_arc.lock().await;
        let active = sess.active_task_count().await;

        match params.action {
            TaskAction::List => {
                let mut tasks = Vec::new();
                for t in sess.tasks.values() {
                    let h = t.lock().await;
                    tasks.push(TaskInfo {
                        task_id: h.task_id.clone(),
                        command: h.command.clone(),
                        status: h.status.clone(),
                        is_daemon: h.is_daemon,
                        exit_code: h.exit_code,
                        log_path: h.log_path.to_string_lossy().to_string(),
                        started_at: h.started_at,
                    });
                }
                tasks.sort_by(|a, b| a.started_at.cmp(&b.started_at));
                Ok(ManageTaskResult {
                    tasks: Some(tasks),
                    task: None,
                    output: None,
                    message: "ok".to_string(),
                    active_tasks: active,
                    session_notice: None,
                })
            }
            TaskAction::Status => {
                let tid = params.task_id.as_deref().ok_or_else(|| {
                    RpcError::new(ErrorCode::InvalidParams, "task_id is required for status")
                })?;
                let handle = sess.tasks.get(tid).ok_or_else(|| {
                    RpcError::new(ErrorCode::InvalidParams, format!("task '{tid}' not found"))
                })?;
                let h = handle.lock().await;
                let tail_bytes = params.tail_bytes.unwrap_or(16 * 1024);
                let output = read_tail(&h.log_path, tail_bytes);
                Ok(ManageTaskResult {
                    tasks: None,
                    task: Some(TaskInfo {
                        task_id: h.task_id.clone(),
                        command: h.command.clone(),
                        status: h.status.clone(),
                        is_daemon: h.is_daemon,
                        exit_code: h.exit_code,
                        log_path: h.log_path.to_string_lossy().to_string(),
                        started_at: h.started_at,
                    }),
                    output: Some(output),
                    message: "ok".to_string(),
                    active_tasks: active,
                    session_notice: None,
                })
            }
            TaskAction::Wait => {
                let tid = params.task_id.as_deref().ok_or_else(|| {
                    RpcError::new(ErrorCode::InvalidParams, "task_id is required for wait")
                })?;
                let handle = sess
                    .tasks
                    .get(tid)
                    .cloned()
                    .ok_or_else(|| {
                        RpcError::new(ErrorCode::InvalidParams, format!("task '{tid}' not found"))
                    })?;
                drop(sess);

                let (is_running, notify) = {
                    let h = handle.lock().await;
                    (h.status == "running", h.done_notify.clone())
                };
                if is_running {
                    let wait_ms = params.wait_ms.unwrap_or(30_000).min(300_000);
                    let notified = notify.notified();
                    if handle.lock().await.status == "running" {
                        let _ = tokio::time::timeout(Duration::from_millis(wait_ms), notified).await;
                    }
                }

                let (task_info, output) = {
                    let h = handle.lock().await;
                    let tail_bytes = params.tail_bytes.unwrap_or(16 * 1024);
                    let output = read_tail(&h.log_path, tail_bytes);
                    let info = TaskInfo {
                        task_id: h.task_id.clone(),
                        command: h.command.clone(),
                        status: h.status.clone(),
                        is_daemon: h.is_daemon,
                        exit_code: h.exit_code,
                        log_path: h.log_path.to_string_lossy().to_string(),
                        started_at: h.started_at,
                    };
                    (info, output)
                };
                let active_after = sess_arc.lock().await.active_task_count().await;
                Ok(ManageTaskResult {
                    tasks: None,
                    task: Some(task_info),
                    output: Some(output),
                    message: "ok".to_string(),
                    active_tasks: active_after,
                    session_notice: None,
                })
            }
            TaskAction::SendInput => {
                let tid = params.task_id.as_deref().ok_or_else(|| {
                    RpcError::new(ErrorCode::InvalidParams, "task_id is required for send_input")
                })?;
                let input = params.input.as_deref().ok_or_else(|| {
                    RpcError::new(ErrorCode::InvalidParams, "input is required for send_input")
                })?;
                let handle = sess.tasks.get(tid).ok_or_else(|| {
                    RpcError::new(ErrorCode::InvalidParams, format!("task '{tid}' not found"))
                })?;
                let tx = handle.lock().await.stdin_tx.clone().ok_or_else(|| {
                    RpcError::new(ErrorCode::InvalidParams, format!("task '{tid}' stdin closed"))
                })?;
                tx.send(input.as_bytes().to_vec())
                    .await
                    .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;
                Ok(ManageTaskResult {
                    tasks: None,
                    task: None,
                    output: None,
                    message: format!("sent {} bytes to task '{tid}'", input.len()),
                    active_tasks: active,
                    session_notice: None,
                })
            }
            TaskAction::Kill => {
                let tid = params.task_id.as_deref().ok_or_else(|| {
                    RpcError::new(ErrorCode::InvalidParams, "task_id is required for kill")
                })?;
                let handle = sess.tasks.get(tid).ok_or_else(|| {
                    RpcError::new(ErrorCode::InvalidParams, format!("task '{tid}' not found"))
                })?;
                {
                    let mut h = handle.lock().await;
                    if let Some(pid) = h.pid {
                        platform::kill_process_group(pid);
                    }
                    h.status = "killed".to_string();
                    h.stdin_tx = None;
                    h.done_notify.notify_waiters();
                }
                let active_after = sess.active_task_count().await;
                Ok(ManageTaskResult {
                    tasks: None,
                    task: None,
                    output: None,
                    message: format!("killed task '{tid}'"),
                    active_tasks: active_after,
                    session_notice: None,
                })
            }
        }
    }

    pub async fn put_file_prepare(
        &self,
        params: PutFilePrepareParams,
    ) -> Result<PutFilePrepareResult, RpcError> {
        let sess_arc = self.get_session(&params.session_id).await?;
        let cwd = sess_arc.lock().await.cwd.clone();
        let target = fs_tools::resolve_path(&cwd, &params.remote_path, &self.config.allowed_roots)?;
        if target.exists() && !params.overwrite {
            return Err(RpcError::new(
                ErrorCode::InvalidParams,
                format!(
                    "remote file '{}' already exists (pass overwrite=true)",
                    target.display()
                ),
            ));
        }
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)
                .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;
        }
        let stream_id = Uuid::new_v4();
        let tmp_path = target
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .join(format!(".outpost-upload-{stream_id}.tmp"));
        let file = File::create(&tmp_path)
            .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;

        self.incoming_streams.lock().await.insert(
            stream_id,
            IncomingStream {
                temp_path: tmp_path,
                file: BufWriter::with_capacity(FILE_IO_BUF_SIZE, file),
                hasher: Sha256::new(),
                bytes: 0,
                last_activity: Instant::now(),
                finished: false,
                aborted: false,
                eof_notify: None,
                kind: IncomingStreamKind::PutFile {
                    remote_path: target.clone(),
                    mode: params.mode,
                },
            },
        );

        Ok(PutFilePrepareResult {
            stream_id,
            remote_path: target.to_string_lossy().to_string(),
            session_notice: None,
        })
    }

    async fn wait_for_incoming_stream(&self, stream_id: Uuid) -> Result<(IncomingStream, u64, String), RpcError> {
        let mut rx_opt = {
            let mut streams = self.incoming_streams.lock().await;
            let Some(st) = streams.get_mut(&stream_id) else {
                return Err(RpcError::new(
                    ErrorCode::TransferError,
                    format!("unknown stream '{stream_id}'"),
                ));
            };
            if st.finished {
                None
            } else {
                let (tx, rx) = oneshot::channel();
                st.eof_notify = Some(tx);
                Some(rx)
            }
        };

        // Stall-based timeout: allow arbitrarily large transfers as long as chunks keep arriving.
        if let Some(ref mut rx) = rx_opt {
            loop {
                match tokio::time::timeout(Duration::from_secs(5), &mut *rx).await {
                    Ok(Ok(Ok(_))) => break,
                    Ok(Ok(Err(e))) => {
                        if let Some(st) = self.incoming_streams.lock().await.remove(&stream_id) {
                            let _ = fs::remove_file(&st.temp_path);
                        }
                        return Err(e);
                    }
                    Ok(Err(_)) => {
                        if let Some(st) = self.incoming_streams.lock().await.remove(&stream_id) {
                            let _ = fs::remove_file(&st.temp_path);
                        }
                        return Err(RpcError::new(
                            ErrorCode::TransferError,
                            "binary stream channel closed unexpectedly",
                        ));
                    }
                    Err(_) => {
                        let stalled = {
                            let streams = self.incoming_streams.lock().await;
                            streams
                                .get(&stream_id)
                                .map(|st| st.last_activity.elapsed() > STREAM_STALL_TIMEOUT)
                                .unwrap_or(true)
                        };
                        if stalled {
                            if let Some(st) = self.incoming_streams.lock().await.remove(&stream_id) {
                                let _ = fs::remove_file(&st.temp_path);
                            }
                            return Err(RpcError::new(
                                ErrorCode::Timeout,
                                "binary upload stalled (no chunks received for 60s)",
                            ));
                        }
                    }
                }
            }
        }

        let st = self
            .incoming_streams
            .lock()
            .await
            .remove(&stream_id)
            .ok_or_else(|| RpcError::new(ErrorCode::TransferError, "stream disappeared"))?;

        if st.aborted {
            let _ = fs::remove_file(&st.temp_path);
            return Err(RpcError::new(ErrorCode::TransferError, "stream aborted"));
        }
        let digest = hex::encode(st.hasher.clone().finalize());
        let bytes = st.bytes;
        Ok((st, bytes, digest))
    }

    pub async fn put_file_commit(
        &self,
        params: PutFileCommitParams,
    ) -> Result<PutFileCommitResult, RpcError> {
        let (st, bytes, digest) = self.wait_for_incoming_stream(params.stream_id).await?;
        let (remote_path, mode) = match st.kind {
            IncomingStreamKind::PutFile { remote_path, mode } => (remote_path, mode),
            _ => {
                let _ = fs::remove_file(&st.temp_path);
                return Err(RpcError::new(ErrorCode::InvalidParams, "wrong stream kind"));
            }
        };
        drop(st.file);

        if digest != params.expected_sha256 {
            let _ = fs::remove_file(&st.temp_path);
            return Err(RpcError::new(
                ErrorCode::TransferChecksumMismatch,
                format!("checksum mismatch: expected {}, got {}", params.expected_sha256, digest),
            ));
        }

        #[cfg(unix)]
        if let Some(m) = mode {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(&st.temp_path, fs::Permissions::from_mode(m));
        }
        #[cfg(not(unix))]
        let _ = mode;

        fs::rename(&st.temp_path, &remote_path).map_err(|e| {
            let _ = fs::remove_file(&st.temp_path);
            RpcError::new(ErrorCode::InternalError, e.to_string())
        })?;

        Ok(PutFileCommitResult {
            remote_path: remote_path.to_string_lossy().to_string(),
            bytes_transferred: bytes,
            sha256: digest,
        })
    }

    pub async fn fetch_file(&self, params: FetchFileParams) -> Result<FetchFileResult, RpcError> {
        let sess_arc = self.get_session(&params.session_id).await?;
        let cwd = sess_arc.lock().await.cwd.clone();
        let target = fs_tools::resolve_path(&cwd, &params.remote_path, &self.config.allowed_roots)?;
        let f = File::open(&target).map_err(|e| {
            RpcError::new(
                ErrorCode::InvalidParams,
                format!("failed to open '{}': {e}", target.display()),
            )
        })?;
        let mut reader = BufReader::with_capacity(FILE_IO_BUF_SIZE, f);

        let mut buf = vec![0u8; DEFAULT_CHUNK_SIZE];
        let mut seq = 0u64;
        let mut total = 0u64;
        let mut hasher = Sha256::new();

        loop {
            let n = reader
                .read(&mut buf)
                .map_err(|e| RpcError::new(ErrorCode::TransferError, e.to_string()))?;
            if n == 0 {
                let eof = BinaryFrame::encode_slice(params.stream_id, seq, BINARY_FLAG_EOF, &[]);
                self.send_binary_raw(eof).await?;
                self.flush_binary().await?;
                break;
            }
            if self.config.max_transfer_bytes > 0
                && total + n as u64 > self.config.max_transfer_bytes
            {
                let abort =
                    BinaryFrame::encode_slice(params.stream_id, seq, BINARY_FLAG_ABORT, &[]);
                let _ = self.send_binary_raw(abort).await;
                return Err(RpcError::new(
                    ErrorCode::TransferError,
                    format!(
                        "file exceeds max_transfer_bytes ({} bytes)",
                        self.config.max_transfer_bytes
                    ),
                ));
            }
            hasher.update(&buf[..n]);
            total += n as u64;
            let encoded =
                BinaryFrame::encode_slice(params.stream_id, seq, BINARY_FLAG_DATA, &buf[..n]);
            self.send_binary_raw(encoded).await?;
            seq += 1;
        }

        Ok(FetchFileResult {
            remote_path: target.to_string_lossy().to_string(),
            bytes_transferred: total,
            sha256: hex::encode(hasher.finalize()),
            session_notice: None,
        })
    }

    pub async fn git_refs(&self, params: GitRefsParams) -> Result<GitRefsResult, RpcError> {
        let sess_arc = self.get_session(&params.session_id).await?;
        let (repo_base, last_tree) = {
            let s = sess_arc.lock().await;
            (
                s.repo_base_dir().to_path_buf(),
                s.synced_repos.get(&params.repo_name).map(|(_, t)| t.clone()),
            )
        };
        git_sync::get_git_refs(&self.config.data_dir, &repo_base, last_tree, &params)
    }

    pub async fn git_sync_push_prepare(
        &self,
        params: GitSyncPushPrepareParams,
    ) -> Result<GitSyncPushPrepareResult, RpcError> {
        let sess_arc = self.get_session(&params.session_id).await?;
        let (session_dir, repo_base, last_tree) = {
            let s = sess_arc.lock().await;
            (
                s.session_dir.clone(),
                s.repo_base_dir().to_path_buf(),
                s.synced_repos.get(&params.repo_name).map(|(_, t)| t.clone()),
            )
        };

        // Fail fast before streaming bundle if worktree is dirty and force=false
        if !params.force {
            let wt = git_sync::worktree_path(&repo_base, &params.repo_name);
            let dirty = git_sync::check_worktree_drift(&wt, last_tree.as_deref())?;
            if !dirty.is_empty() {
                return Err(RpcError::with_details(
                    ErrorCode::DirtyWorktree,
                    format!(
                        "remote worktree '{}' has uncommitted changes; pull first or pass force=true",
                        wt.display()
                    ),
                    serde_json::json!({ "dirty_files": dirty }),
                ));
            }
        }

        let stream_id = Uuid::new_v4();
        let tmp_path = session_dir
            .join("logs")
            .join(format!("bundle-{stream_id}.bundle"));
        let file = File::create(&tmp_path)
            .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;

        self.incoming_streams.lock().await.insert(
            stream_id,
            IncomingStream {
                temp_path: tmp_path,
                file: BufWriter::with_capacity(FILE_IO_BUF_SIZE, file),
                hasher: Sha256::new(),
                bytes: 0,
                last_activity: Instant::now(),
                finished: false,
                aborted: false,
                eof_notify: None,
                kind: IncomingStreamKind::GitSyncPush {
                    session_id: params.session_id,
                    repo_key: params.repo_key,
                    repo_name: params.repo_name,
                    snapshot_commit: params.snapshot_commit,
                    snapshot_tree: params.snapshot_tree,
                    force: params.force,
                },
            },
        );

        Ok(GitSyncPushPrepareResult {
            stream_id,
            session_notice: None,
        })
    }

    pub async fn git_sync_push_commit(
        &self,
        params: GitSyncPushCommitParams,
    ) -> Result<GitSyncPushCommitResult, RpcError> {
        let (st, bytes, digest) = self.wait_for_incoming_stream(params.stream_id).await?;
        let (session_id, repo_key, repo_name, snapshot_commit, snapshot_tree, force) = match st.kind
        {
            IncomingStreamKind::GitSyncPush {
                session_id,
                repo_key,
                repo_name,
                snapshot_commit,
                snapshot_tree,
                force,
            } => (
                session_id,
                repo_key,
                repo_name,
                snapshot_commit,
                snapshot_tree,
                force,
            ),
            _ => {
                let _ = fs::remove_file(&st.temp_path);
                return Err(RpcError::new(ErrorCode::InvalidParams, "wrong stream kind"));
            }
        };
        drop(st.file);

        if digest != params.expected_sha256 {
            let _ = fs::remove_file(&st.temp_path);
            return Err(RpcError::new(
                ErrorCode::TransferChecksumMismatch,
                format!("bundle checksum mismatch: expected {}, got {}", params.expected_sha256, digest),
            ));
        }

        let sess_arc = self.get_session(&session_id).await?;
        let (repo_base, last_tree) = {
            let s = sess_arc.lock().await;
            (
                s.repo_base_dir().to_path_buf(),
                s.synced_repos.get(&repo_name).map(|(_, t)| t.clone()),
            )
        };

        let wt_res = git_sync::apply_git_bundle(
            &self.config.data_dir,
            &repo_base,
            &session_id,
            &repo_key,
            &repo_name,
            &snapshot_commit,
            &snapshot_tree,
            &st.temp_path,
            last_tree.as_deref(),
            force,
        );
        let _ = fs::remove_file(&st.temp_path);
        let wt = wt_res?;

        {
            let mut s = sess_arc.lock().await;
            s.synced_repos
                .insert(repo_name, (repo_key, snapshot_tree.clone()));
            s.save_state();
        }

        Ok(GitSyncPushCommitResult {
            remote_repo_path: wt.to_string_lossy().to_string(),
            synced_commit: snapshot_commit,
            synced_tree: snapshot_tree,
            bytes_transferred: bytes,
        })
    }

    pub async fn git_sync_pull(
        &self,
        params: GitSyncPullParams,
    ) -> Result<GitSyncPullResult, RpcError> {
        let sess_arc = self.get_session(&params.session_id).await?;
        let (repo_base, last_tree) = {
            let s = sess_arc.lock().await;
            let Some((_, tree)) = s.synced_repos.get(&params.repo_name) else {
                return Err(RpcError::new(
                    ErrorCode::InvalidParams,
                    format!(
                        "repo '{}' has not been synced to this session yet",
                        params.repo_name
                    ),
                ));
            };
            (s.repo_base_dir().to_path_buf(), tree.clone())
        };

        let wt = git_sync::worktree_path(&repo_base, &params.repo_name);
        let (patch_bytes, files_changed, diff_stat) =
            git_sync::generate_worktree_patch(&wt, &last_tree)?;

        let mut hasher = Sha256::new();
        hasher.update(&patch_bytes);
        let digest = hex::encode(hasher.finalize());
        let total = patch_bytes.len() as u64;

        let mut seq = 0u64;
        for chunk in patch_bytes.chunks(DEFAULT_CHUNK_SIZE) {
            let encoded =
                BinaryFrame::encode_slice(params.stream_id, seq, BINARY_FLAG_DATA, chunk);
            self.send_binary_raw(encoded).await?;
            seq += 1;
        }
        let eof = BinaryFrame::encode_slice(params.stream_id, seq, BINARY_FLAG_EOF, &[]);
        self.send_binary_raw(eof).await?;
        self.flush_binary().await?;

        Ok(GitSyncPullResult {
            bytes_transferred: total,
            sha256: digest,
            files_changed,
            diff_stat,
            session_notice: None,
        })
    }
}

fn truncate_utf8(bytes: &[u8], max_bytes: usize) -> (String, bool) {
    if bytes.len() <= max_bytes {
        (String::from_utf8_lossy(bytes).to_string(), false)
    } else {
        let mut s = String::from_utf8_lossy(&bytes[..max_bytes]).to_string();
        s.push_str("\n... [output truncated; inspect log_path for full output]");
        (s, true)
    }
}

fn read_tail(path: &Path, tail_bytes: usize) -> String {
    let Ok(mut f) = File::open(path) else {
        return String::new();
    };
    let len = f.metadata().map(|m| m.len()).unwrap_or(0);
    let start = len.saturating_sub(tail_bytes as u64);
    let _ = f.seek(SeekFrom::Start(start));
    let mut buf = Vec::new();
    let _ = f.read_to_end(&mut buf);
    String::from_utf8_lossy(&buf).to_string()
}
