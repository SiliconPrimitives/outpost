use crate::traits::Traits;
use crate::version::UpdateStatus;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use uuid::Uuid;

// ============================================================
// Discovery & Hub Info
// ============================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerStatus {
    OnlineIdle,
    OnlineBusy,
    Offline,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IncompatiblePeerRecord {
    pub timestamp: DateTime<Utc>,
    pub peer_id: String,
    pub role: crate::frame::PeerRole,
    pub protocol_version: String,
    pub app_version: String,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HubInfo {
    pub protocol_version: String,
    pub app_version: String,
    pub started_at: DateTime<Utc>,
    pub uptime_seconds: u64,
    pub workers_online_idle: usize,
    pub workers_online_busy: usize,
    pub workers_offline: usize,
    pub workers_outdated: usize,
    pub sessions_active: usize,
    pub sessions_suspended: usize,
    pub sessions_queued: usize,
    #[serde(default)]
    pub recent_incompatible_peers: Vec<IncompatiblePeerRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerInfo {
    pub worker_id: String,
    pub status: WorkerStatus,
    pub traits: Traits,
    pub protocol_version: String,
    pub app_version: String,
    pub update_status: UpdateStatus,
    pub epoch: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_session_id: Option<String>,
    pub queue_depth: usize,
    pub last_heartbeat_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ListWorkersParams {
    #[serde(default, rename = "match")]
    pub match_attrs: BTreeMap<String, String>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub include_offline: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListWorkersResult {
    pub workers: Vec<WorkerInfo>,
}

// ============================================================
// Sessions
// ============================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionState {
    Active,
    Suspended,
    Purged,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionSummary {
    pub session_id: String,
    pub worker_id: String,
    pub state: SessionState,
    pub workspace_dir: String,
    pub cwd: String,
    pub active_tasks: usize,
    #[serde(default)]
    pub active_transfers: usize,
    pub idle_seconds: u64,
    #[serde(default)]
    pub idle_lock_ttl_s: u64,
    pub epoch: u64,
    pub created_at: DateTime<Utc>,
    pub last_active_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller_id: Option<String>,
    #[serde(default)]
    pub synced_repos: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HubSessionsResult {
    pub sessions: Vec<SessionSummary>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HubEvent {
    pub seq: u64,
    pub timestamp: DateTime<Utc>,
    pub kind: String,
    pub level: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HubEventsResult {
    pub events: Vec<HubEvent>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StartSessionParams {
    #[serde(default)]
    pub worker_id: Option<String>,
    #[serde(default, rename = "match")]
    pub match_attrs: BTreeMap<String, String>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub caller_id: Option<String>,
    #[serde(default)]
    pub force_new: bool,
    #[serde(default)]
    pub workspace: Option<String>,
    #[serde(default)]
    pub cwd: Option<String>,
    #[serde(default)]
    pub idle_lock_ttl_s: Option<u64>,
    #[serde(default)]
    pub wait_timeout_ms: Option<u64>,
    #[serde(default)]
    pub queue_ticket_id: Option<String>,
    #[serde(default)]
    pub persist_on_disconnect: bool,
    #[serde(default)]
    pub max_detached_ttl_s: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StartSessionResult {
    pub session_id: String,
    pub worker_id: String,
    pub traits: Traits,
    pub workspace_dir: String,
    pub cwd: String,
    pub epoch: u64,
    #[serde(default)]
    pub resumed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_notice: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionStatusParams {
    pub session_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EndSessionParams {
    pub session_id: String,
    #[serde(default)]
    pub purge: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EndSessionResult {
    pub session_id: String,
    pub purged: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<SessionState>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReleaseSessionParams {
    /// "suspend" or "purge"
    #[serde(default = "default_release_action")]
    pub action: String,
}

fn default_release_action() -> String {
    "suspend".to_string()
}

// ============================================================
// Worker Internal Session Lifecycle RPCs
// ============================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerSessionOpenParams {
    pub session_id: String,
    #[serde(default)]
    pub workspace: Option<String>,
    #[serde(default)]
    pub cwd: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerSessionOpenResult {
    pub workspace_dir: String,
    pub cwd: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerSessionIdParams {
    pub session_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerSessionSuspendResult {
    pub stopped_tasks: usize,
}

// ============================================================
// Command Execution & Background Tasks
// ============================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunCommandParams {
    pub session_id: String,
    pub command: String,
    #[serde(default)]
    pub wait_ms: Option<u64>,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    #[serde(default)]
    pub is_daemon: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunCommandResult {
    /// "completed" or "running"
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    pub stdout: String,
    pub stderr: String,
    pub truncated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_path: Option<String>,
    pub cwd: String,
    #[serde(default)]
    pub active_tasks: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_notice: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskAction {
    List,
    Status,
    Wait,
    SendInput,
    Kill,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManageTaskParams {
    pub session_id: String,
    pub action: TaskAction,
    #[serde(default)]
    pub task_id: Option<String>,
    #[serde(default)]
    pub input: Option<String>,
    #[serde(default)]
    pub tail_bytes: Option<usize>,
    #[serde(default)]
    pub wait_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskInfo {
    pub task_id: String,
    pub command: String,
    pub status: String,
    pub is_daemon: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    pub log_path: String,
    pub started_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManageTaskResult {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tasks: Option<Vec<TaskInfo>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<TaskInfo>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<String>,
    #[serde(default)]
    pub message: String,
    #[serde(default)]
    pub active_tasks: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_notice: Option<String>,
}

// ============================================================
// Filesystem & Search
// ============================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadFileParams {
    pub session_id: String,
    pub path: String,
    #[serde(default)]
    pub start_line: Option<usize>,
    #[serde(default)]
    pub end_line: Option<usize>,
    #[serde(default)]
    pub byte_offset: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadFileResult {
    pub path: String,
    pub content: String,
    pub start_line: usize,
    pub end_line: usize,
    pub total_lines: usize,
    pub truncated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_notice: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WriteFileParams {
    pub session_id: String,
    pub path: String,
    pub content: String,
    #[serde(default)]
    pub overwrite: bool,
    #[serde(default)]
    pub append: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WriteFileResult {
    pub path: String,
    pub bytes_written: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_notice: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileEdit {
    pub target: String,
    pub replacement: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EditFileParams {
    pub session_id: String,
    pub path: String,
    pub edits: Vec<FileEdit>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EditFileResult {
    pub path: String,
    pub replacements_made: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_notice: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListDirParams {
    pub session_id: String,
    #[serde(default)]
    pub path: Option<String>,
    #[serde(default)]
    pub max_depth: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DirEntryInfo {
    pub path: String,
    pub kind: String,
    pub size: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListDirResult {
    pub path: String,
    pub entries: Vec<DirEntryInfo>,
    pub truncated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_notice: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FindFilesParams {
    pub session_id: String,
    pub glob: String,
    #[serde(default)]
    pub path: Option<String>,
    #[serde(default)]
    pub max_results: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FindFilesResult {
    pub files: Vec<String>,
    pub truncated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_notice: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GrepParams {
    pub session_id: String,
    pub pattern: String,
    #[serde(default)]
    pub path: Option<String>,
    #[serde(default)]
    pub glob: Option<String>,
    #[serde(default)]
    pub case_insensitive: bool,
    #[serde(default)]
    pub max_matches: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GrepMatch {
    pub path: String,
    pub line: usize,
    pub text: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GrepResult {
    pub matches: Vec<GrepMatch>,
    pub truncated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_notice: Option<String>,
}

// ============================================================
// Host-to-Host File Transfer (Binary Streamed)
// ============================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PutFilePrepareParams {
    pub session_id: String,
    pub remote_path: String,
    #[serde(default)]
    pub overwrite: bool,
    #[serde(default)]
    pub mode: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PutFilePrepareResult {
    pub stream_id: Uuid,
    pub remote_path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_notice: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PutFileCommitParams {
    pub session_id: String,
    pub stream_id: Uuid,
    pub expected_sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PutFileCommitResult {
    pub remote_path: String,
    pub bytes_transferred: u64,
    pub sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FetchFileParams {
    pub session_id: String,
    pub stream_id: Uuid,
    pub remote_path: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FetchFileResult {
    pub remote_path: String,
    pub bytes_transferred: u64,
    pub sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_notice: Option<String>,
}

// ============================================================
// Git Sync (Ephemeral Tree + Delta Bundle / Patch)
// ============================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GitRefsParams {
    pub session_id: String,
    pub repo_key: String,
    pub repo_name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GitRefsResult {
    pub has_bare_repo: bool,
    pub known_commits: Vec<String>,
    pub has_worktree: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_synced_tree: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_notice: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GitSyncPushPrepareParams {
    pub session_id: String,
    pub repo_key: String,
    pub repo_name: String,
    pub snapshot_commit: String,
    pub snapshot_tree: String,
    #[serde(default)]
    pub force: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GitSyncPushPrepareResult {
    pub stream_id: Uuid,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_notice: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GitSyncPushCommitParams {
    pub session_id: String,
    pub stream_id: Uuid,
    pub expected_sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GitSyncPushCommitResult {
    pub remote_repo_path: String,
    pub synced_commit: String,
    pub synced_tree: String,
    pub bytes_transferred: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GitSyncPullParams {
    pub session_id: String,
    pub stream_id: Uuid,
    pub repo_name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GitSyncPullResult {
    pub bytes_transferred: u64,
    pub sha256: String,
    pub files_changed: Vec<String>,
    pub diff_stat: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_notice: Option<String>,
}
