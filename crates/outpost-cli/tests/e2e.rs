use futures_util::{SinkExt, StreamExt};
use outpost_hub::{config::HubConfig, state::HubState};
use outpost_mcp::{
    ClientConfig, HubClient, TransferManager,
    mcp::{dispatch_tool, dispatch_tool_with_transfers},
    transfers::TransferSnapshot,
};
use outpost_protocol::*;
use outpost_worker::{config::WorkerConfig, session::WorkerRuntime};
use serde_json::json;
use std::process::Command;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio_tungstenite::{connect_async, tungstenite::Message};

async fn spawn_hub(mut cfg: HubConfig) -> (String, String, std::sync::Arc<HubState>) {
    cfg.listen = "127.0.0.1:0".into();
    cfg.data_dir = None; // Keep unit/e2e tests isolated from ~/.outpost-hub
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let state = HubState::new(cfg);
    let st_clone = state.clone();
    tokio::spawn(async move {
        let _ = outpost_hub::serve_with_state(listener, st_clone).await;
    });
    (
        format!("ws://{addr}"),
        format!("http://{addr}"),
        state,
    )
}

async fn spawn_worker(ws_base: &str, worker_id: &str, data_dir: std::path::PathBuf, tag: &str) {
    let mut cfg = WorkerConfig {
        worker_id: worker_id.to_string(),
        hub_url: format!("{ws_base}/ws/worker"),
        data_dir,
        ..Default::default()
    };
    cfg.traits.attributes.insert("board".into(), "test-board".into());
    cfg.traits.tags.insert(tag.into());
    let rt = WorkerRuntime::new(cfg);
    tokio::spawn(async move {
        let _ = outpost_worker::run_worker_once(rt).await;
    });
}

async fn wait_for_worker(client: &std::sync::Arc<HubClient>, worker_id: &str) {
    for _ in 0..40 {
        let v = dispatch_tool(client, "list_workers", json!({})).await.unwrap();
        let res: ListWorkersResult = serde_json::from_value(v).unwrap();
        if res.workers.iter().any(|w| w.worker_id == worker_id) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("worker '{worker_id}' did not register in time");
}

#[tokio::test]
async fn test_e2e_protocol_handshake_rejection_and_info() {
    let (ws_base, http_base, _state) = spawn_hub(HubConfig::default()).await;

    // Attempt connection with incompatible protocol 1.1.0 (hub is 1.0.0 -> must reject)
    let (mut ws, _) = connect_async(format!("{ws_base}/ws/worker")).await.unwrap();
    let hello = HandshakeMessage::Hello(Hello {
        role: PeerRole::Worker,
        protocol_version: "1.1.0".into(),
        app_version: "0.2.0".into(),
        peer_id: "future-worker".into(),
        traits: Traits::default(),
    });
    ws.send(Message::Text(serde_json::to_string(&hello).unwrap().into()))
        .await
        .unwrap();
    let reply = ws.next().await.unwrap().unwrap();
    let Message::Text(txt) = reply else {
        panic!("expected text HelloReject");
    };
    match serde_json::from_str::<HandshakeMessage>(&txt).unwrap() {
        HandshakeMessage::HelloReject(rej) => {
            assert_eq!(rej.code, ErrorCode::IncompatibleProtocol);
        }
        other => panic!("expected HelloReject, got {:?}", other),
    }

    // Verify /api/v1/info recorded the incompatible attempt
    let info: HubInfo = reqwest::get(format!("{http_base}/api/v1/info"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(info.protocol_version, PROTOCOL_VERSION);
    assert_eq!(info.recent_incompatible_peers.len(), 1);
    assert_eq!(info.recent_incompatible_peers[0].peer_id, "future-worker");
}

#[tokio::test]
async fn test_e2e_stateful_exec_files_tasks_transfer_and_git_sync() {
    let (ws_base, _http_base, _state) = spawn_hub(HubConfig::default()).await;
    let tmp = tempfile::tempdir().unwrap();
    spawn_worker(&ws_base, "w-alpha", tmp.path().join("worker-alpha"), "arm-sim").await;

    let client = HubClient::new(ClientConfig {
        hub_url: format!("{ws_base}/ws/client"),
        token: None,
        client_id: "test-client".into(),
    });
    client.connect().await.unwrap();
    wait_for_worker(&client, "w-alpha").await;

    // 1. Trait-based start_session
    let start_val = dispatch_tool(
        &client,
        "start_session",
        json!({
            "match": { "os": "linux", "board": "test-board" },
            "tags": ["arm-sim"]
        }),
    )
    .await
    .unwrap();
    let started: StartSessionResult = serde_json::from_value(start_val).unwrap();
    assert_eq!(started.worker_id, "w-alpha");
    let sid = started.session_id.clone();

    // 2. Stateful cwd & env across run_command calls
    let r1: RunCommandResult = serde_json::from_value(
        dispatch_tool(
            &client,
            "run_command",
            json!({
                "session_id": sid,
                "command": "mkdir -p sub/nested && cd sub/nested && export OUTPOST_TEST_VAR=hello_hw"
            }),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert_eq!(r1.exit_code, Some(0));
    assert!(r1.cwd.ends_with("sub/nested"));

    let r2: RunCommandResult = serde_json::from_value(
        dispatch_tool(
            &client,
            "run_command",
            json!({
                "session_id": sid,
                "command": "printf '%s|%s' \"$PWD\" \"$OUTPOST_TEST_VAR\""
            }),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert_eq!(r2.exit_code, Some(0));
    assert!(r2.stdout.ends_with("sub/nested|hello_hw"));

    // 3. Background task + manage_task
    let bg: RunCommandResult = serde_json::from_value(
        dispatch_tool(
            &client,
            "run_command",
            json!({
                "session_id": sid,
                "command": "echo started_bg; sleep 10; echo finished_bg",
                "wait_ms": 200
            }),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert_eq!(bg.status, "running");
    let tid = bg.task_id.unwrap();

    let kill_res: ManageTaskResult = serde_json::from_value(
        dispatch_tool(
            &client,
            "manage_task",
            json!({
                "session_id": sid,
                "action": "kill",
                "task_id": tid
            }),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert_eq!(kill_res.active_tasks, 0);

    // 4. File & search tools
    dispatch_tool(
        &client,
        "write_file",
        json!({
            "session_id": sid,
            "path": "notes.txt",
            "content": "line one\nhello outpost\nline three\n"
        }),
    )
    .await
    .unwrap();

    dispatch_tool(
        &client,
        "edit_file",
        json!({
            "session_id": sid,
            "path": "notes.txt",
            "edits": [{ "target": "hello outpost", "replacement": "hello hardware fleet" }]
        }),
    )
    .await
    .unwrap();

    let read_res: ReadFileResult = serde_json::from_value(
        dispatch_tool(&client, "read_file", json!({ "session_id": sid, "path": "notes.txt" }))
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(read_res.content.contains("hello hardware fleet"));

    let grep_res: GrepResult = serde_json::from_value(
        dispatch_tool(
            &client,
            "grep",
            json!({ "session_id": sid, "pattern": "hardware fleet" }),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert_eq!(grep_res.matches.len(), 1);

    // 5. Host-to-host binary put_file + fetch_file
    let local_bin = tmp.path().join("firmware.bin");
    let payload: Vec<u8> = (0..200_000).map(|i| (i % 251) as u8).collect();
    std::fs::write(&local_bin, &payload).unwrap();

    let put_res: PutFileCommitResult = serde_json::from_value(
        dispatch_tool(
            &client,
            "put_file",
            json!({
                "session_id": sid,
                "local_path": local_bin.to_string_lossy(),
                "remote_path": "fw_copy.bin"
            }),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert_eq!(put_res.bytes_transferred, payload.len() as u64);

    let fetched_bin = tmp.path().join("fetched.bin");
    let fetch_res: FetchFileResult = serde_json::from_value(
        dispatch_tool(
            &client,
            "fetch_file",
            json!({
                "session_id": sid,
                "remote_path": "fw_copy.bin",
                "local_path": fetched_bin.to_string_lossy()
            }),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert_eq!(fetch_res.sha256, put_res.sha256);
    assert_eq!(std::fs::read(&fetched_bin).unwrap(), payload);

    // 6. Git sync push + preserve .gitignore artifact + dirty check + git sync pull
    let local_repo = tmp.path().join("demo-repo");
    std::fs::create_dir_all(&local_repo).unwrap();
    run_git_cmd(&local_repo, &["init", "-b", "main"]);
    run_git_cmd(&local_repo, &["config", "user.email", "dev@example.com"]);
    run_git_cmd(&local_repo, &["config", "user.name", "Dev"]);
    std::fs::write(local_repo.join(".gitignore"), "build/\n").unwrap();
    std::fs::write(local_repo.join("main.c"), "int main() { return 0; }\n").unwrap();
    run_git_cmd(&local_repo, &["add", "."]);
    run_git_cmd(&local_repo, &["commit", "-m", "init"]);

    // Make an uncommitted local edit + new untracked file (do NOT commit!)
    std::fs::write(local_repo.join("main.c"), "int main() { return 1; }\n").unwrap();
    std::fs::write(local_repo.join("helper.h"), "#define HW 1\n").unwrap();
    let head_before = git_output(&local_repo, &["rev-parse", "HEAD"]);

    let push1: GitSyncPushCommitResult = serde_json::from_value(
        dispatch_tool(
            &client,
            "git_sync_push",
            json!({
                "session_id": sid,
                "local_repo_path": local_repo.to_string_lossy()
            }),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    // Local HEAD must be untouched!
    assert_eq!(head_before, git_output(&local_repo, &["rev-parse", "HEAD"]));

    // Verify remote worktree has both uncommitted edit & untracked file
    let remote_repo = std::path::PathBuf::from(&push1.remote_repo_path);
    assert_eq!(
        std::fs::read_to_string(remote_repo.join("main.c")).unwrap(),
        "int main() { return 1; }\n"
    );
    assert_eq!(
        std::fs::read_to_string(remote_repo.join("helper.h")).unwrap(),
        "#define HW 1\n"
    );

    // Create a gitignored build artifact on remote; verify a subsequent push preserves it
    std::fs::create_dir_all(remote_repo.join("build")).unwrap();
    std::fs::write(remote_repo.join("build/cache.o"), "cached-obj").unwrap();
    std::fs::write(local_repo.join("main.c"), "int main() { return 2; }\n").unwrap();
    dispatch_tool(
        &client,
        "git_sync_push",
        json!({
            "session_id": sid,
            "local_repo_path": local_repo.to_string_lossy()
        }),
    )
    .await
    .unwrap();
    assert_eq!(
        std::fs::read_to_string(remote_repo.join("build/cache.o")).unwrap(),
        "cached-obj"
    );

    // Now edit a file on remote -> pushing without force must fail with DIRTY_WORKTREE
    std::fs::write(remote_repo.join("main.c"), "int main() { return 42; }\n").unwrap();
    let dirty_err = dispatch_tool(
        &client,
        "git_sync_push",
        json!({
            "session_id": sid,
            "local_repo_path": local_repo.to_string_lossy()
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(dirty_err.code, ErrorCode::DirtyWorktree);

    // Pull remote edit back to local!
    let pull_val = dispatch_tool(
        &client,
        "git_sync_pull",
        json!({
            "session_id": sid,
            "repo_name": "demo-repo",
            "local_repo_path": local_repo.to_string_lossy()
        }),
    )
    .await
    .unwrap();
    assert_eq!(pull_val.get("applied").unwrap().as_bool(), Some(true));
    assert_eq!(
        std::fs::read_to_string(local_repo.join("main.c")).unwrap(),
        "int main() { return 42; }\n"
    );

    // Clean end_session
    dispatch_tool(&client, "end_session", json!({ "session_id": sid }))
        .await
        .unwrap();
}

#[tokio::test]
async fn test_e2e_session_suspend_busy_queue_and_transparent_revival() {
    let mut cfg = HubConfig::default();
    cfg.default_idle_lock_ttl_s = 60;
    let (ws_base, _http_base, state) = spawn_hub(cfg).await;
    let tmp = tempfile::tempdir().unwrap();
    spawn_worker(&ws_base, "w-solo", tmp.path().join("worker-solo"), "solo").await;

    let client = HubClient::new(ClientConfig {
        hub_url: format!("{ws_base}/ws/client"),
        token: None,
        client_id: "test-client-2".into(),
    });
    client.connect().await.unwrap();
    wait_for_worker(&client, "w-solo").await;

    // Session 1 starts and writes a file + changes cwd
    let s1: StartSessionResult = serde_json::from_value(
        dispatch_tool(&client, "start_session", json!({ "worker_id": "w-solo" }))
            .await
            .unwrap(),
    )
    .unwrap();
    dispatch_tool(
        &client,
        "run_command",
        json!({ "session_id": s1.session_id, "command": "mkdir -p work1 && cd work1 && echo s1 > marker.txt" }),
    )
    .await
    .unwrap();

    // While Session 1 is ACTIVE, Session 2 trying to claim w-solo with tiny wait_timeout_ms gets WORKER_BUSY
    let busy = dispatch_tool(
        &client,
        "start_session",
        json!({ "worker_id": "w-solo", "wait_timeout_ms": 100 }),
    )
    .await
    .unwrap_err();
    assert_eq!(busy.code, ErrorCode::WorkerBusy);

    // Suspend Session 1 (releasing machine lock while keeping isolated files/state)
    state.suspend_session(&s1.session_id, "test_idle").await.unwrap();

    // Session 2 runs on the same worker, incrementing worker epoch
    let s2: StartSessionResult = serde_json::from_value(
        dispatch_tool(&client, "start_session", json!({ "worker_id": "w-solo" }))
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(s2.epoch, 2);
    dispatch_tool(&client, "end_session", json!({ "session_id": s2.session_id }))
        .await
        .unwrap();

    // Now Session 1 calls run_command -> transparently revives, keeps its cwd + isolated file,
    // AND includes a session_notice warning that another session ran on the worker!
    let revived: RunCommandResult = serde_json::from_value(
        dispatch_tool(
            &client,
            "run_command",
            json!({ "session_id": s1.session_id, "command": "cat marker.txt" }),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert_eq!(revived.stdout.trim(), "s1");
    assert!(revived.cwd.ends_with("work1"));
    assert!(
        revived
            .session_notice
            .as_deref()
            .unwrap_or("")
            .contains("other session(s) ran"),
        "expected epoch-change notice, got {:?}",
        revived.session_notice
    );
}

#[tokio::test]
async fn test_e2e_fifo_queue_wakeup_and_long_task_idle_protection() {
    let mut cfg = HubConfig::default();
    cfg.default_idle_lock_ttl_s = 1; // 1s idle lock TTL for fast testing
    let (ws_base, _http_base, state) = spawn_hub(cfg).await;
    let tmp = tempfile::tempdir().unwrap();
    spawn_worker(&ws_base, "w-queue", tmp.path().join("worker-queue"), "q").await;

    let client = HubClient::new(ClientConfig {
        hub_url: format!("{ws_base}/ws/client"),
        token: None,
        client_id: "test-client-q".into(),
    });
    client.connect().await.unwrap();
    wait_for_worker(&client, "w-queue").await;

    // Start Session 1 with a 1s idle_lock_ttl_s and launch a 2.5s background task
    let s1: StartSessionResult = serde_json::from_value(
        dispatch_tool(
            &client,
            "start_session",
            json!({ "worker_id": "w-queue", "idle_lock_ttl_s": 1 }),
        )
        .await
        .unwrap(),
    )
    .unwrap();

    let bg: RunCommandResult = serde_json::from_value(
        dispatch_tool(
            &client,
            "run_command",
            json!({
                "session_id": s1.session_id,
                "command": "sleep 2; echo done",
                "wait_ms": 100
            }),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert_eq!(bg.status, "running");

    // Wait 1.2s (> idle_lock_ttl_s = 1s) and trigger reaper_tick -> MUST STAY ACTIVE because finite task is running!
    tokio::time::sleep(Duration::from_millis(1200)).await;
    state.reaper_tick().await;
    let st_during = state.session_status(&s1.session_id).await.unwrap();
    assert_eq!(st_during.state, SessionState::Active);

    // Enqueue Session 2 waiting up to 5s while Session 1 finishes & releases
    let client2 = client.clone();
    let waiter = tokio::spawn(async move {
        dispatch_tool(
            &client2,
            "start_session",
            json!({ "worker_id": "w-queue", "wait_timeout_ms": 5000 }),
        )
        .await
    });

    tokio::time::sleep(Duration::from_millis(150)).await;
    dispatch_tool(&client, "end_session", json!({ "session_id": s1.session_id }))
        .await
        .unwrap();

    // Session 2 should immediately wake up from the FIFO queue and acquire w-queue!
    let s2: StartSessionResult = serde_json::from_value(waiter.await.unwrap().unwrap()).unwrap();
    assert_eq!(s2.worker_id, "w-queue");
    dispatch_tool(&client, "end_session", json!({ "session_id": s2.session_id }))
        .await
        .unwrap();
}

#[tokio::test]
async fn test_e2e_background_transfer_manage_and_notification() {
    let (ws_base, _http_base, _state) = spawn_hub(HubConfig::default()).await;
    let tmp = tempfile::tempdir().unwrap();
    spawn_worker(&ws_base, "w-xfer", tmp.path().join("worker-xfer"), "xfer").await;

    let client = HubClient::new(ClientConfig {
        hub_url: format!("{ws_base}/ws/client"),
        token: None,
        client_id: "test-client-xfer".into(),
    });
    client.connect().await.unwrap();
    wait_for_worker(&client, "w-xfer").await;

    let transfers = TransferManager::new();
    let (ntx, mut nrx) = tokio::sync::mpsc::channel(32);

    let s: StartSessionResult = serde_json::from_value(
        dispatch_tool(&client, "start_session", json!({ "worker_id": "w-xfer" }))
            .await
            .unwrap(),
    )
    .unwrap();

    // Create an 8 MiB payload and launch background put_file
    let src = tmp.path().join("model.gguf");
    let data = vec![0x5Au8; 8 * 1024 * 1024];
    std::fs::write(&src, &data).unwrap();

    let started: TransferSnapshot = serde_json::from_value(
        dispatch_tool_with_transfers(
            &client,
            &transfers,
            Some(ntx.clone()),
            None,
            "put_file",
            json!({
                "session_id": s.session_id,
                "local_path": src.to_string_lossy(),
                "remote_path": "model.gguf",
                "background": true
            }),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert_eq!(started.direction, "put");
    assert_eq!(started.total_bytes, Some(data.len() as u64));

    // Wait via manage_transfer(action="wait")
    let finished: TransferSnapshot = serde_json::from_value(
        dispatch_tool_with_transfers(
            &client,
            &transfers,
            Some(ntx.clone()),
            None,
            "manage_transfer",
            json!({
                "action": "wait",
                "transfer_id": started.transfer_id,
                "wait_ms": 10000
            }),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert_eq!(finished.status, "completed");
    assert_eq!(finished.bytes_transferred, data.len() as u64);
    assert!(finished.sha256.is_some());

    // Verify MCP notifications/message completion event was emitted
    let notif = tokio::time::timeout(Duration::from_secs(2), nrx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(notif.get("method").and_then(|v| v.as_str()), Some("notifications/message"));
    assert_eq!(
        notif["params"]["data"]["transfer_id"].as_str(),
        Some(started.transfer_id.as_str())
    );
    assert_eq!(notif["params"]["data"]["status"].as_str(), Some("completed"));

    // Verify manage_transfer(action="list") reports it
    let list_val = dispatch_tool_with_transfers(
        &client,
        &transfers,
        None,
        None,
        "manage_transfer",
        json!({ "action": "list" }),
    )
    .await
    .unwrap();
    assert_eq!(list_val["active_transfers"].as_u64(), Some(0));
    assert_eq!(list_val["transfers"].as_array().unwrap().len(), 1);

    dispatch_tool(&client, "end_session", json!({ "session_id": s.session_id, "purge": true }))
        .await
        .unwrap();
}

#[tokio::test]
async fn test_e2e_caller_id_auto_resume_and_suspend_by_default() {
    let (ws_base, _http_base, _state) = spawn_hub(HubConfig::default()).await;
    let tmp = tempfile::tempdir().unwrap();
    spawn_worker(&ws_base, "w-resume", tmp.path().join("worker-resume"), "res").await;

    let client1 = HubClient::new(ClientConfig {
        hub_url: format!("{ws_base}/ws/client"),
        token: None,
        client_id: "harness-pid-1".into(),
    });
    client1.connect().await.unwrap();
    wait_for_worker(&client1, "w-resume").await;

    // Start session with caller_id (e.g. Conversation ID or OpenCode _meta sessionID)
    let s1: StartSessionResult = serde_json::from_value(
        dispatch_tool(
            &client1,
            "start_session",
            json!({ "worker_id": "w-resume", "caller_id": "conv-aa92d613" }),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert!(!s1.resumed);

    dispatch_tool(
        &client1,
        "run_command",
        json!({ "session_id": s1.session_id, "command": "mkdir -p proj && cd proj && echo warm > state.txt" }),
    )
    .await
    .unwrap();

    // Default end_session suspends (frees lock immediately without deleting workspace!)
    let ended: EndSessionResult = serde_json::from_value(
        dispatch_tool(&client1, "end_session", json!({ "session_id": s1.session_id }))
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(!ended.purged);
    assert_eq!(ended.state, Some(SessionState::Suspended));

    // Simulate harness restart + /resume with a brand-new MCP client connection
    let client2 = HubClient::new(ClientConfig {
        hub_url: format!("{ws_base}/ws/client"),
        token: None,
        client_id: "harness-pid-2".into(),
    });
    client2.connect().await.unwrap();

    let s2: StartSessionResult = serde_json::from_value(
        dispatch_tool(
            &client2,
            "start_session",
            json!({ "worker_id": "w-resume", "caller_id": "conv-aa92d613" }),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert!(s2.resumed);
    assert_eq!(s2.session_id, s1.session_id);
    assert!(s2.cwd.ends_with("proj"));

    // Verify warm files are still intact
    let out: RunCommandResult = serde_json::from_value(
        dispatch_tool(&client2, "run_command", json!({ "session_id": s2.session_id, "command": "cat state.txt" }))
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(out.stdout.trim(), "warm");

    // Explicit purge=true permanently purges the session
    let purged: EndSessionResult = serde_json::from_value(
        dispatch_tool(&client2, "end_session", json!({ "session_id": s2.session_id, "purge": true }))
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(purged.purged);
    assert_eq!(purged.state, Some(SessionState::Purged));

    // Next start_session with same caller_id creates a brand-new session
    let s3: StartSessionResult = serde_json::from_value(
        dispatch_tool(
            &client2,
            "start_session",
            json!({ "worker_id": "w-resume", "caller_id": "conv-aa92d613" }),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert!(!s3.resumed);
    assert_ne!(s3.session_id, s1.session_id);
}

#[tokio::test]
async fn test_e2e_worker_restart_rehydration_named_workspace_repos_and_task_wait() {
    let (ws_base, _http_base, _state) = spawn_hub(HubConfig::default()).await;
    let tmp = tempfile::tempdir().unwrap();
    let w_data = tmp.path().join("worker-persist");

    // Spawn worker #1 with an abortable handle so we can simulate a worker restart
    let mut cfg1 = WorkerConfig {
        worker_id: "w-persist".to_string(),
        hub_url: format!("{ws_base}/ws/worker"),
        data_dir: w_data.clone(),
        ..Default::default()
    };
    cfg1.traits.tags.insert("persist".into());
    let rt1 = WorkerRuntime::new(cfg1.clone());
    let w1_handle = tokio::spawn(async move {
        let _ = outpost_worker::run_worker_once(rt1).await;
    });

    let client = HubClient::new(ClientConfig {
        hub_url: format!("{ws_base}/ws/client"),
        token: None,
        client_id: "test-persist".into(),
    });
    client.connect().await.unwrap();
    wait_for_worker(&client, "w-persist").await;

    // 1. Named workspace + git_sync_push -> repo lives under workspaces/spasm-ws/repos/demo!
    let s1: StartSessionResult = serde_json::from_value(
        dispatch_tool(
            &client,
            "start_session",
            json!({ "worker_id": "w-persist", "workspace": "spasm-ws" }),
        )
        .await
        .unwrap(),
    )
    .unwrap();

    let local_repo = tmp.path().join("demo");
    std::fs::create_dir_all(&local_repo).unwrap();
    run_git_cmd(&local_repo, &["init", "-b", "main"]);
    run_git_cmd(&local_repo, &["config", "user.email", "dev@example.com"]);
    run_git_cmd(&local_repo, &["config", "user.name", "Dev"]);
    std::fs::write(local_repo.join(".gitignore"), "target/\n").unwrap();
    std::fs::write(local_repo.join("lib.rs"), "pub fn x() -> i32 { 1 }\n").unwrap();
    run_git_cmd(&local_repo, &["add", "."]);
    run_git_cmd(&local_repo, &["commit", "-m", "init"]);

    let push1: GitSyncPushCommitResult = serde_json::from_value(
        dispatch_tool(
            &client,
            "git_sync_push",
            json!({ "session_id": s1.session_id, "local_repo_path": local_repo.to_string_lossy() }),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert!(
        push1.remote_repo_path.contains("workspaces/spasm-ws/repos/demo"),
        "expected named workspace repo path, got {}",
        push1.remote_repo_path
    );

    // Create a gitignored build cache inside the named workspace repo + set cwd & env
    let build_cache = std::path::PathBuf::from(&push1.remote_repo_path).join("target/cached.o");
    std::fs::create_dir_all(build_cache.parent().unwrap()).unwrap();
    std::fs::write(&build_cache, "warm-build").unwrap();

    dispatch_tool(
        &client,
        "run_command",
        json!({
            "session_id": s1.session_id,
            "command": format!("cd {} && export MY_FLAG=retained", push1.remote_repo_path)
        }),
    )
    .await
    .unwrap();

    // 2. Test manage_task(action="wait") wakes immediately on background command completion
    let bg: RunCommandResult = serde_json::from_value(
        dispatch_tool(
            &client,
            "run_command",
            json!({ "session_id": s1.session_id, "command": "sleep 0.4; echo task_waited_ok", "wait_ms": 50 }),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert_eq!(bg.status, "running");
    let waited: ManageTaskResult = serde_json::from_value(
        dispatch_tool(
            &client,
            "manage_task",
            json!({
                "session_id": s1.session_id,
                "action": "wait",
                "task_id": bg.task_id.unwrap(),
                "wait_ms": 10000
            }),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert_eq!(waited.task.as_ref().unwrap().status, "completed");
    assert_eq!(waited.task.as_ref().unwrap().exit_code, Some(0));
    assert!(waited.output.unwrap_or_default().contains("task_waited_ok"));

    // 3. Simulate worker restart (abort worker #1, start fresh worker #2 with empty RAM & same data_dir)
    w1_handle.abort();
    tokio::time::sleep(Duration::from_millis(150)).await;
    let rt2 = WorkerRuntime::new(cfg1);
    tokio::spawn(async move {
        let _ = outpost_worker::run_worker_once(rt2).await;
    });
    wait_for_worker(&client, "w-persist").await;

    // Session s1 must seamlessly rehydrate from state.json with cwd & env intact!
    let after_restart: RunCommandResult = serde_json::from_value(
        dispatch_tool(
            &client,
            "run_command",
            json!({ "session_id": s1.session_id, "command": "printf '%s|%s' \"$PWD\" \"$MY_FLAG\"" }),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert!(after_restart.stdout.contains("workspaces/spasm-ws/repos/demo|retained"));

    // 4. Even after purging s1, the named workspace repo + build cache remain warm for a new session!
    dispatch_tool(
        &client,
        "end_session",
        json!({ "session_id": s1.session_id, "purge": true }),
    )
    .await
    .unwrap();
    assert_eq!(std::fs::read_to_string(&build_cache).unwrap(), "warm-build");
}

#[tokio::test]
async fn test_e2e_wait_task_reconnect_and_wait_transfer() {
    let (ws_base, _http_base, _state) = spawn_hub(HubConfig::default()).await;
    let tmp = tempfile::tempdir().unwrap();
    spawn_worker(&ws_base, "w-wait", tmp.path().join("worker-wait"), "wait").await;

    let client = HubClient::new(ClientConfig {
        hub_url: format!("{ws_base}/ws/client"),
        token: None,
        client_id: "test-wait".into(),
    });
    client.connect().await.unwrap();
    wait_for_worker(&client, "w-wait").await;

    let s: StartSessionResult = serde_json::from_value(
        dispatch_tool(
            &client,
            "start_session",
            json!({ "worker_id": "w-wait", "persist_on_disconnect": true }),
        )
        .await
        .unwrap(),
    )
    .unwrap();

    // Launch a ~2s background remote command
    let bg: RunCommandResult = serde_json::from_value(
        dispatch_tool(
            &client,
            "run_command",
            json!({
                "session_id": s.session_id,
                "command": "sleep 2; echo survived_ws_drop",
                "wait_ms": 100
            }),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert_eq!(bg.status, "running");
    let task_id = bg.task_id.unwrap();

    // Start wait_task in the background and simulate a client<->Hub WebSocket disconnect mid-wait
    let client_wait = client.clone();
    let sid_wait = s.session_id.clone();
    let tid_wait = task_id.clone();
    let waiter = tokio::spawn(async move {
        dispatch_tool(
            &client_wait,
            "wait_task",
            json!({
                "session_id": sid_wait,
                "task_id": tid_wait,
                "offline_grace_ms": 15000
            }),
        )
        .await
    });

    tokio::time::sleep(Duration::from_millis(300)).await;
    // Concurrent tool call works alongside in-flight wait_task
    let st = dispatch_tool(&client, "session_status", json!({ "session_id": s.session_id }))
        .await
        .unwrap();
    assert_eq!(st["state"].as_str(), Some("active"));

    // Force-drop the WebSocket connection mid-wait -> wait_task must reconnect and finish cleanly!
    client.disconnect().await;

    let waited_val = waiter.await.unwrap().unwrap();
    assert_eq!(waited_val["task"]["status"].as_str(), Some("completed"));
    assert_eq!(waited_val["task"]["exit_code"].as_i64(), Some(0));
    assert!(
        waited_val["output"]
            .as_str()
            .unwrap_or("")
            .contains("survived_ws_drop"),
        "expected output to contain survived_ws_drop, got {:?}",
        waited_val
    );
    assert!(
        waited_val["reconnect_count"].as_u64().unwrap_or(0) >= 1,
        "expected reconnect_count >= 1, got {:?}",
        waited_val
    );

    // Terminal error (missing task_id, e.g., after worker restart) fails fast with diagnostic hint
    let err = dispatch_tool(
        &client,
        "wait_task",
        json!({ "session_id": s.session_id, "task_id": "task-missing" }),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidParams);
    assert!(err.message.contains("restarted") || err.message.contains("not found"));

    // Verify wait_transfer waits for a background put_file until completion
    let transfers = TransferManager::new();
    let src = tmp.path().join("blob.bin");
    let payload = vec![0xABu8; 4 * 1024 * 1024];
    std::fs::write(&src, &payload).unwrap();

    let started: TransferSnapshot = serde_json::from_value(
        dispatch_tool_with_transfers(
            &client,
            &transfers,
            None,
            None,
            "put_file",
            json!({
                "session_id": s.session_id,
                "local_path": src.to_string_lossy(),
                "remote_path": "blob.bin",
                "background": true
            }),
        )
        .await
        .unwrap(),
    )
    .unwrap();

    let done: TransferSnapshot = serde_json::from_value(
        dispatch_tool_with_transfers(
            &client,
            &transfers,
            None,
            None,
            "wait_transfer",
            json!({ "transfer_id": started.transfer_id }),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert_eq!(done.status, "completed");
    assert_eq!(done.bytes_transferred, payload.len() as u64);
    assert!(done.sha256.is_some());

    dispatch_tool(
        &client,
        "end_session",
        json!({ "session_id": s.session_id, "purge": true }),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn test_e2e_hub_events_sse_and_session_tasks_api() {
    let (ws_base, http_base, _state) = spawn_hub(HubConfig::default()).await;
    let tmp = tempfile::tempdir().unwrap();
    spawn_worker(&ws_base, "w-mon", tmp.path().join("worker-mon"), "mon").await;

    let client = HubClient::new(ClientConfig {
        hub_url: format!("{ws_base}/ws/client"),
        token: None,
        client_id: "test-mon".into(),
    });
    client.connect().await.unwrap();
    wait_for_worker(&client, "w-mon").await;

    // Subscribe to live SSE stream before starting session
    let http = reqwest::Client::new();
    let sse_resp = http
        .get(format!("{http_base}/api/v1/events/stream"))
        .send()
        .await
        .unwrap();
    assert!(sse_resp.status().is_success());
    let mut sse_stream = sse_resp.bytes_stream();

    let s: StartSessionResult = serde_json::from_value(
        dispatch_tool(&client, "start_session", json!({ "worker_id": "w-mon" }))
            .await
            .unwrap(),
    )
    .unwrap();

    // Launch a background task and inspect it via GET /api/v1/sessions/{id}/tasks
    let bg: RunCommandResult = serde_json::from_value(
        dispatch_tool(
            &client,
            "run_command",
            json!({
                "session_id": s.session_id,
                "command": "sleep 2; echo mon_done",
                "wait_ms": 100
            }),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert_eq!(bg.status, "running");

    let tasks_res: ManageTaskResult = http
        .get(format!("{http_base}/api/v1/sessions/{}/tasks", s.session_id))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let tasks = tasks_res.tasks.unwrap_or_default();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].task_id, bg.task_id.unwrap());
    assert_eq!(tasks[0].status, "running");

    // Verify GET /api/v1/events returns worker_online + session_start + command events
    let evts: HubEventsResult = http
        .get(format!("{http_base}/api/v1/events?limit=50"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(evts.events.iter().any(|e| e.kind == "worker_online"));
    assert!(evts.events.iter().any(|e| e.kind == "session_start"));
    assert!(evts.events.iter().any(|e| e.kind == "command"));

    // Verify SSE stream pushed at least one live hub_event frame
    let first_chunk = tokio::time::timeout(Duration::from_secs(3), sse_stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let chunk_text = String::from_utf8_lossy(&first_chunk);
    assert!(
        chunk_text.contains("event: hub_event") && chunk_text.contains("data:"),
        "unexpected SSE payload: {chunk_text}"
    );

    dispatch_tool(
        &client,
        "end_session",
        json!({ "session_id": s.session_id, "purge": true }),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn test_e2e_hub_restart_preserves_sessions_and_mid_wait_task() {
    let tmp = tempfile::tempdir().unwrap();
    let hub_data = tmp.path().join("hub-data");
    let worker_data = tmp.path().join("worker-hub-restart");

    // Reserve a fixed local port so Hub #2 can rebind the same address after Hub #1 is killed
    let listener1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener1.local_addr().unwrap();
    let ws_base = format!("ws://{addr}");

    let mut cfg1 = HubConfig::default();
    cfg1.listen = addr.to_string();
    cfg1.data_dir = Some(hub_data.clone());
    let state1 = HubState::new(cfg1.clone());
    let state1_c = state1.clone();
    let hub1_handle = tokio::spawn(async move {
        let _ = outpost_hub::serve_with_state(listener1, state1_c).await;
    });

    // Spawn a real reconnecting worker (run_worker) so it reconnects to Hub #2 automatically
    let mut wcfg = WorkerConfig {
        worker_id: "w-hub-restart".to_string(),
        hub_url: format!("{ws_base}/ws/worker"),
        data_dir: worker_data,
        ..Default::default()
    };
    wcfg.traits.tags.insert("hub-restart".into());
    let worker_handle = tokio::spawn(async move {
        let _ = outpost_worker::run_worker(wcfg).await;
    });

    let client = HubClient::new(ClientConfig {
        hub_url: format!("{ws_base}/ws/client"),
        token: None,
        client_id: "test-hub-restart".into(),
    });
    client.connect().await.unwrap();
    wait_for_worker(&client, "w-hub-restart").await;

    // 1. Create a suspended session first to verify suspended sessions also survive Hub restart
    let s_susp: StartSessionResult = serde_json::from_value(
        dispatch_tool(
            &client,
            "start_session",
            json!({ "worker_id": "w-hub-restart", "caller_id": "conv-suspended" }),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    dispatch_tool(
        &client,
        "end_session",
        json!({ "session_id": s_susp.session_id }),
    )
    .await
    .unwrap();

    // 2. Start active session and launch a ~3s remote background command
    let s_act: StartSessionResult = serde_json::from_value(
        dispatch_tool(
            &client,
            "start_session",
            json!({
                "worker_id": "w-hub-restart",
                "caller_id": "conv-active",
                "persist_on_disconnect": true
            }),
        )
        .await
        .unwrap(),
    )
    .unwrap();

    let bg: RunCommandResult = serde_json::from_value(
        dispatch_tool(
            &client,
            "run_command",
            json!({
                "session_id": s_act.session_id,
                "command": "sleep 3; echo survived_hub_restart",
                "wait_ms": 100
            }),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert_eq!(bg.status, "running");
    let task_id = bg.task_id.unwrap();

    // Start wait_task in the background
    let client_wait = client.clone();
    let sid_wait = s_act.session_id.clone();
    let waiter = tokio::spawn(async move {
        dispatch_tool(
            &client_wait,
            "wait_task",
            json!({
                "session_id": sid_wait,
                "task_id": task_id,
                "offline_grace_ms": 20000
            }),
        )
        .await
    });

    // 3. Kill Hub #1 mid-wait_task and bring up Hub #2 with the same data_dir!
    tokio::time::sleep(Duration::from_millis(350)).await;
    // Force-close worker & client sockets + stop listener (simulating OS socket teardown on Hub exit)
    state1.force_close_worker("w-hub-restart").await;
    hub1_handle.abort();
    client.disconnect().await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    let listener2 = TcpListener::bind(addr).await.unwrap();
    let state2 = HubState::new(cfg1);
    let state2_c = state2.clone();
    let hub2_handle = tokio::spawn(async move {
        let _ = outpost_hub::serve_with_state(listener2, state2_c).await;
    });

    // wait_task must seamlessly reconnect to Hub #2 and return the completed task output!
    let waited_val = waiter.await.unwrap().unwrap();
    assert_eq!(waited_val["task"]["status"].as_str(), Some("completed"));
    assert_eq!(waited_val["task"]["exit_code"].as_i64(), Some(0));
    assert!(
        waited_val["output"]
            .as_str()
            .unwrap_or("")
            .contains("survived_hub_restart"),
        "expected survived_hub_restart, got {:?}",
        waited_val
    );

    // 4. Release active session and verify suspended session also survived Hub restart via caller_id!
    dispatch_tool(
        &client,
        "end_session",
        json!({ "session_id": s_act.session_id, "purge": true }),
    )
    .await
    .unwrap();

    let s_susp_resumed: StartSessionResult = serde_json::from_value(
        dispatch_tool(
            &client,
            "start_session",
            json!({ "worker_id": "w-hub-restart", "caller_id": "conv-suspended" }),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert!(s_susp_resumed.resumed);
    assert_eq!(s_susp_resumed.session_id, s_susp.session_id);

    dispatch_tool(
        &client,
        "end_session",
        json!({ "session_id": s_susp_resumed.session_id, "purge": true }),
    )
    .await
    .unwrap();

    worker_handle.abort();
    hub2_handle.abort();
}

fn run_git_cmd(dir: &std::path::Path, args: &[&str]) {
    let st = Command::new("git")
        .current_dir(dir)
        .args(args)
        .status()
        .unwrap();
    assert!(st.success(), "git {:?} failed", args);
}

fn git_output(dir: &std::path::Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .current_dir(dir)
        .args(args)
        .output()
        .unwrap();
    assert!(out.status.success());
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}
