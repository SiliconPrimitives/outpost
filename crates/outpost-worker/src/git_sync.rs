use outpost_protocol::*;
use std::path::{Path, PathBuf};
use std::process::Command;

fn run_git(cwd: Option<&Path>, args: &[&str], extra_env: &[(&str, &str)]) -> Result<Vec<u8>, RpcError> {
    let mut cmd = Command::new("git");
    if let Some(dir) = cwd {
        cmd.current_dir(dir);
    }
    cmd.args(args);
    for (k, v) in extra_env {
        cmd.env(k, v);
    }
    let out = cmd.output().map_err(|e| {
        RpcError::new(
            ErrorCode::InternalError,
            format!("failed to execute git {:?}: {e}", args),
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

fn sanitize_name(s: &str) -> String {
    s.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

pub fn bare_repo_path(data_dir: &Path, repo_key: &str) -> PathBuf {
    data_dir
        .join("repos")
        .join(format!("{}.git", sanitize_name(repo_key)))
}

pub fn worktree_path(repo_base_dir: &Path, repo_name: &str) -> PathBuf {
    repo_base_dir.join("repos").join(sanitize_name(repo_name))
}

/// Inspect existing bare repo refs and worktree status on the worker.
pub fn get_git_refs(
    data_dir: &Path,
    repo_base_dir: &Path,
    last_synced_tree: Option<String>,
    params: &GitRefsParams,
) -> Result<GitRefsResult, RpcError> {
    let bare = bare_repo_path(data_dir, &params.repo_key);
    let has_bare_repo = bare.exists();
    let mut known_commits = Vec::new();
    if has_bare_repo {
        if let Ok(out) = run_git(
            Some(&bare),
            &["for-each-ref", "--format=%(objectname)"],
            &[],
        ) {
            for line in String::from_utf8_lossy(&out).lines() {
                let s = line.trim();
                if !s.is_empty() && !known_commits.contains(&s.to_string()) {
                    known_commits.push(s.to_string());
                }
            }
        }
    }
    let wt = worktree_path(repo_base_dir, &params.repo_name);
    Ok(GitRefsResult {
        has_bare_repo,
        known_commits,
        has_worktree: wt.exists(),
        last_synced_tree,
        session_notice: None,
    })
}

/// Check if an existing worktree has uncommitted drift relative to `last_synced_tree`
/// (falling back to the worktree's current `HEAD^{tree}` when reusing a named workspace).
pub fn check_worktree_drift(
    worktree_dir: &Path,
    last_synced_tree: Option<&str>,
) -> Result<Vec<String>, RpcError> {
    if !worktree_dir.exists() {
        return Ok(Vec::new());
    }
    let owned_head_tree;
    let base_tree = if let Some(t) = last_synced_tree {
        t
    } else if let Ok(out) = run_git(Some(worktree_dir), &["rev-parse", "HEAD^{tree}"], &[]) {
        owned_head_tree = String::from_utf8_lossy(&out).trim().to_string();
        if owned_head_tree.is_empty() {
            return Ok(Vec::new());
        }
        owned_head_tree.as_str()
    } else {
        return Ok(Vec::new());
    };
    let tmp_idx = tempfile::NamedTempFile::new()
        .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;
    let idx_path = tmp_idx.path().to_string_lossy().to_string();
    // Remove the empty temp file so git creates a fresh index cleanly
    drop(tmp_idx);
    let _ = std::fs::remove_file(&idx_path);

    let env = [("GIT_INDEX_FILE", idx_path.as_str())];
    let _ = run_git(Some(worktree_dir), &["read-tree", base_tree], &env)?;
    let _ = run_git(Some(worktree_dir), &["add", "-A"], &env)?;
    let out = run_git(
        Some(worktree_dir),
        &["diff", "--cached", "--name-only", base_tree],
        &env,
    )?;
    let _ = std::fs::remove_file(&idx_path);

    let dirty: Vec<String> = String::from_utf8_lossy(&out)
        .lines()
        .map(|l| l.trim().to_string())
        .filter(|l| !l.is_empty())
        .collect();
    Ok(dirty)
}

/// Apply a streamed Git bundle into the shared bare repo and update the isolated
/// session worktree cleanly while preserving `.gitignore`d build artifacts and
/// unchanged file `mtime`s.
pub fn apply_git_bundle(
    data_dir: &Path,
    repo_base_dir: &Path,
    session_id: &str,
    repo_key: &str,
    repo_name: &str,
    snapshot_commit: &str,
    snapshot_tree: &str,
    bundle_path: &Path,
    last_synced_tree: Option<&str>,
    force: bool,
) -> Result<PathBuf, RpcError> {
    let bare = bare_repo_path(data_dir, repo_key);
    if !bare.exists() {
        std::fs::create_dir_all(bare.parent().unwrap())
            .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;
        run_git(None, &["init", "--bare", &bare.to_string_lossy()], &[])?;
    }

    let wt = worktree_path(repo_base_dir, repo_name);
    if wt.exists() && !force {
        let dirty = check_worktree_drift(&wt, last_synced_tree)?;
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

    // Fetch bundle into session-scoped ref inside shared bare repo
    let ref_name = format!("refs/outpost/sessions/{}/synced", sanitize_name(session_id));
    let refspec = format!("refs/outpost/sync:{}", ref_name);
    let bundle_str = bundle_path.to_string_lossy().to_string();
    run_git(Some(&bare), &["fetch", "--force", &bundle_str, &refspec], &[])?;

    if !wt.exists() {
        std::fs::create_dir_all(wt.parent().unwrap())
            .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;
        run_git(
            Some(&bare),
            &[
                "worktree",
                "add",
                "--detach",
                &wt.to_string_lossy(),
                snapshot_commit,
            ],
            &[],
        )?;
    } else {
        // Update worktree in place using git checkout --detach so unchanged files keep mtime
        // and .gitignore'd build directories (target/, build/, .venv/) stay intact!
        if force {
            let _ = run_git(Some(&wt), &["reset", "--hard", "HEAD"], &[]);
            // Clean only non-ignored untracked files (do NOT pass -x so build artifacts remain!)
            let _ = run_git(Some(&wt), &["clean", "-fd"], &[]);
        }
        run_git(
            Some(&wt),
            &["checkout", "--detach", "--force", snapshot_commit],
            &[],
        )?;
    }

    // Sanity check tree matches
    let actual_tree = String::from_utf8_lossy(&run_git(
        Some(&wt),
        &["rev-parse", "HEAD^{tree}"],
        &[],
    )?)
    .trim()
    .to_string();
    if actual_tree != snapshot_tree {
        return Err(RpcError::new(
            ErrorCode::InternalError,
            format!(
                "synced tree mismatch: expected {}, got {}",
                snapshot_tree, actual_tree
            ),
        ));
    }

    Ok(wt)
}

/// Generate a binary-capable unified diff of all tracked and newly added non-ignored
/// changes in `worktree_dir` relative to `last_synced_tree`.
pub fn generate_worktree_patch(
    worktree_dir: &Path,
    last_synced_tree: &str,
) -> Result<(Vec<u8>, Vec<String>, String), RpcError> {
    if !worktree_dir.exists() {
        return Err(RpcError::new(
            ErrorCode::InvalidParams,
            format!("worktree '{}' does not exist", worktree_dir.display()),
        ));
    }

    let tmp_idx = tempfile::NamedTempFile::new()
        .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;
    let idx_path = tmp_idx.path().to_string_lossy().to_string();
    drop(tmp_idx);
    let _ = std::fs::remove_file(&idx_path);

    let env = [("GIT_INDEX_FILE", idx_path.as_str())];
    run_git(Some(worktree_dir), &["read-tree", last_synced_tree], &env)?;
    run_git(Some(worktree_dir), &["add", "-A"], &env)?;

    let patch = run_git(
        Some(worktree_dir),
        &["diff", "--cached", "--binary", last_synced_tree],
        &env,
    )?;
    let names_raw = run_git(
        Some(worktree_dir),
        &["diff", "--cached", "--name-only", last_synced_tree],
        &env,
    )?;
    let stat_raw = run_git(
        Some(worktree_dir),
        &["diff", "--cached", "--stat", last_synced_tree],
        &env,
    )?;
    let _ = std::fs::remove_file(&idx_path);

    let files_changed: Vec<String> = String::from_utf8_lossy(&names_raw)
        .lines()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    let diff_stat = String::from_utf8_lossy(&stat_raw).trim().to_string();

    Ok((patch, files_changed, diff_stat))
}

/// Remove any git worktrees under `session_dir/repos/` cleanly before deleting the session dir.
pub fn cleanup_session_worktrees(data_dir: &Path, session_dir: &Path) {
    let repos_dir = session_dir.join("repos");
    if let Ok(entries) = std::fs::read_dir(&repos_dir) {
        for entry in entries.flatten() {
            let wt = entry.path();
            if wt.is_dir() {
                // Find the gitdir link if any, and prune from bare repos afterwards
                let _ = std::fs::remove_dir_all(&wt);
            }
        }
    }
    let bare_root = data_dir.join("repos");
    if let Ok(entries) = std::fs::read_dir(&bare_root) {
        for entry in entries.flatten() {
            if entry.path().is_dir() {
                let _ = run_git(Some(&entry.path()), &["worktree", "prune"], &[]);
            }
        }
    }
}
