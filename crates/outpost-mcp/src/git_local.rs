use crate::hub_client::HubClient;
use outpost_protocol::*;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::path::Path;
use std::process::Command;
use std::time::Duration;
use uuid::Uuid;

fn run_git(cwd: &Path, args: &[&str], extra_env: &[(&str, &str)]) -> Result<Vec<u8>, RpcError> {
    let mut cmd = Command::new("git");
    cmd.current_dir(cwd).args(args);
    for (k, v) in extra_env {
        cmd.env(k, v);
    }
    let out = cmd.output().map_err(|e| {
        RpcError::new(
            ErrorCode::InternalError,
            format!("failed to run git {:?}: {e}", args),
        )
    })?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
        return Err(RpcError::new(
            ErrorCode::InternalError,
            format!("git {:?} failed: {}", args, stderr),
        ));
    }
    Ok(out.stdout)
}

fn git_object_exists(cwd: &Path, sha: &str) -> bool {
    Command::new("git")
        .current_dir(cwd)
        .args(["cat-file", "-e", &format!("{sha}^{{commit}}")])
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

fn compute_repo_key(repo_root: &Path) -> String {
    let seed = run_git(repo_root, &["remote", "get-url", "origin"], &[])
        .ok()
        .map(|b| String::from_utf8_lossy(&b).trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| {
            std::fs::canonicalize(repo_root)
                .unwrap_or_else(|_| repo_root.to_path_buf())
                .to_string_lossy()
                .to_string()
        });
    let mut h = Sha256::new();
    h.update(seed.as_bytes());
    let hex_str = hex::encode(h.finalize());
    hex_str[..16].to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalGitSyncPullOutcome {
    pub files_changed: Vec<String>,
    pub applied: bool,
    pub diff_stat: String,
    pub bytes_transferred: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_notice: Option<String>,
}

/// Push local Git repo (HEAD + uncommitted edits + non-ignored untracked files)
/// to the session's isolated worktree via an ephemeral snapshot commit + delta bundle.
/// Never modifies local HEAD, branches, staging index, or git status.
pub async fn git_sync_push(
    client: &HubClient,
    session_id: &str,
    local_repo_path: &Path,
    repo_name_opt: Option<&str>,
    force: bool,
) -> Result<GitSyncPushCommitResult, RpcError> {
    let top_raw = run_git(local_repo_path, &["rev-parse", "--show-toplevel"], &[])?;
    let repo_root = Path::new(String::from_utf8_lossy(&top_raw).trim()).to_path_buf();
    let repo_name = repo_name_opt
        .map(|s| s.to_string())
        .or_else(|| {
            repo_root
                .file_name()
                .map(|n| n.to_string_lossy().to_string())
        })
        .unwrap_or_else(|| "repo".to_string());
    let repo_key = compute_repo_key(&repo_root);

    let local_head = String::from_utf8_lossy(&run_git(&repo_root, &["rev-parse", "HEAD"], &[])?)
        .trim()
        .to_string();

    // Create ephemeral snapshot commit using a temporary GIT_INDEX_FILE
    let tmp_idx = tempfile::NamedTempFile::new()
        .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;
    let idx_path = tmp_idx.path().to_string_lossy().to_string();
    drop(tmp_idx);
    let _ = std::fs::remove_file(&idx_path);

    let env = [("GIT_INDEX_FILE", idx_path.as_str())];
    run_git(&repo_root, &["read-tree", "HEAD"], &env)?;
    run_git(&repo_root, &["add", "-A"], &env)?;
    let snapshot_tree =
        String::from_utf8_lossy(&run_git(&repo_root, &["write-tree"], &env)?)
            .trim()
            .to_string();
    let _ = std::fs::remove_file(&idx_path);

    // Build an ephemeral commit parented on local_head (always distinct commit object)
    let commit_env = [
        ("GIT_AUTHOR_NAME", "outpost"),
        ("GIT_AUTHOR_EMAIL", "outpost@local"),
        ("GIT_COMMITTER_NAME", "outpost"),
        ("GIT_COMMITTER_EMAIL", "outpost@local"),
    ];
    let snapshot_commit = String::from_utf8_lossy(&run_git(
        &repo_root,
        &[
            "commit-tree",
            &snapshot_tree,
            "-p",
            &local_head,
            "-m",
            "outpost ephemeral sync snapshot",
        ],
        &commit_env,
    )?)
    .trim()
    .to_string();

    // Ask worker which commits it already has in its shared bare mirror
    let refs_val = client
        .call_rpc(
            "session.git_refs",
            serde_json::to_value(GitRefsParams {
                session_id: session_id.to_string(),
                repo_key: repo_key.clone(),
                repo_name: repo_name.clone(),
            })
            .unwrap(),
            Duration::from_secs(30),
        )
        .await?;
    let refs: GitRefsResult = serde_json::from_value(refs_val)
        .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;

    // Prepare upload on worker (also checks remote dirty worktree before creating bundle!)
    let prep_val = client
        .call_rpc(
            "session.git_sync_push_prepare",
            serde_json::to_value(GitSyncPushPrepareParams {
                session_id: session_id.to_string(),
                repo_key: repo_key.clone(),
                repo_name: repo_name.clone(),
                snapshot_commit: snapshot_commit.clone(),
                snapshot_tree: snapshot_tree.clone(),
                force,
            })
            .unwrap(),
            Duration::from_secs(60),
        )
        .await?;
    let prep: GitSyncPushPrepareResult = serde_json::from_value(prep_val)
        .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;

    // Create a temporary ref `refs/outpost/sync` just for `git bundle create`, then delete it
    let tmp_bundle = tempfile::NamedTempFile::new()
        .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;
    let bundle_path = tmp_bundle.path().to_path_buf();
    drop(tmp_bundle);

    run_git(
        &repo_root,
        &["update-ref", "refs/outpost/sync", &snapshot_commit],
        &[],
    )?;

    let mut bundle_args: Vec<String> = vec![
        "bundle".into(),
        "create".into(),
        bundle_path.to_string_lossy().to_string(),
        "refs/outpost/sync".into(),
    ];
    for known in &refs.known_commits {
        if known != &snapshot_commit && git_object_exists(&repo_root, known) {
            bundle_args.push(format!("^{known}"));
        }
    }
    let bundle_arg_refs: Vec<&str> = bundle_args.iter().map(|s| s.as_str()).collect();
    let bundle_res = run_git(&repo_root, &bundle_arg_refs, &[]);
    // Always clean up temporary ref from local repo immediately
    let _ = run_git(&repo_root, &["update-ref", "-d", "refs/outpost/sync"], &[]);

    if let Err(e) = bundle_res {
        let _ = std::fs::remove_file(&bundle_path);
        return Err(e);
    }

    let upload_res = client.stream_file_upload(prep.stream_id, &bundle_path).await;
    let _ = std::fs::remove_file(&bundle_path);
    let (_bytes, sha256) = upload_res?;

    let commit_val = client
        .call_rpc(
            "session.git_sync_push_commit",
            serde_json::to_value(GitSyncPushCommitParams {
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

/// Pull remote worktree edits back to the local repository as uncommitted changes.
pub async fn git_sync_pull(
    client: &HubClient,
    session_id: &str,
    repo_name: &str,
    local_repo_path: &Path,
    dry_run: bool,
) -> Result<LocalGitSyncPullOutcome, RpcError> {
    let top_raw = run_git(local_repo_path, &["rev-parse", "--show-toplevel"], &[])?;
    let repo_root = Path::new(String::from_utf8_lossy(&top_raw).trim()).to_path_buf();

    let stream_id = Uuid::new_v4();
    let tmp_patch = std::env::temp_dir().join(format!("outpost-pull-{stream_id}.patch"));
    client
        .register_download(stream_id, tmp_patch.clone())
        .await?;

    let rpc_res = client
        .call_rpc(
            "session.git_sync_pull",
            serde_json::to_value(GitSyncPullParams {
                session_id: session_id.to_string(),
                stream_id,
                repo_name: repo_name.to_string(),
            })
            .unwrap(),
            Duration::from_secs(3600),
        )
        .await;

    let pull_res: GitSyncPullResult = match rpc_res {
        Ok(v) => serde_json::from_value(v)
            .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?,
        Err(e) => {
            client.cancel_download(stream_id).await;
            return Err(e);
        }
    };

    let (patch_path, _bytes, digest) = client.wait_download(stream_id).await?;
    if digest != pull_res.sha256 {
        let _ = std::fs::remove_file(&patch_path);
        return Err(RpcError::new(
            ErrorCode::TransferChecksumMismatch,
            format!(
                "patch checksum mismatch: expected {}, got {}",
                pull_res.sha256, digest
            ),
        ));
    }

    if dry_run || pull_res.bytes_transferred == 0 {
        let _ = std::fs::remove_file(&patch_path);
        return Ok(LocalGitSyncPullOutcome {
            files_changed: pull_res.files_changed,
            applied: false,
            diff_stat: pull_res.diff_stat,
            bytes_transferred: pull_res.bytes_transferred,
            session_notice: pull_res.session_notice,
        });
    }

    let patch_str = patch_path.to_string_lossy().to_string();
    let apply_out = Command::new("git")
        .current_dir(&repo_root)
        .args(["apply", "--3way", &patch_str])
        .output()
        .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;

    let applied = if apply_out.status.success() {
        true
    } else {
        // Fallback to plain `git apply` (handles pure untracked/binary diffs if --3way lacks index blobs)
        let plain_out = Command::new("git")
            .current_dir(&repo_root)
            .args(["apply", &patch_str])
            .output()
            .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;
        if plain_out.status.success() {
            true
        } else {
            let _ = std::fs::remove_file(&patch_path);
            let stderr = String::from_utf8_lossy(&plain_out.stderr).trim().to_string();
            return Err(RpcError::with_details(
                ErrorCode::PatchConflict,
                format!("failed to apply remote patch cleanly: {stderr}"),
                serde_json::json!({ "files_changed": pull_res.files_changed }),
            ));
        }
    };

    let _ = std::fs::remove_file(&patch_path);
    Ok(LocalGitSyncPullOutcome {
        files_changed: pull_res.files_changed,
        applied,
        diff_stat: pull_res.diff_stat,
        bytes_transferred: pull_res.bytes_transferred,
        session_notice: pull_res.session_notice,
    })
}
