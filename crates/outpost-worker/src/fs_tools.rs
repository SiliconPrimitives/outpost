use globset::{Glob, GlobSetBuilder};
use ignore::WalkBuilder;
use outpost_protocol::*;
use regex::RegexBuilder;
use std::fs;
use std::io::Write;
use std::path::{Component, Path, PathBuf};

const MAX_READ_LINES: usize = 800;
const MAX_READ_BYTES: usize = 48 * 1024;
const DEFAULT_MAX_RESULTS: usize = 200;

/// Normalize a path lexically without requiring it to exist yet.
fn normalize_lexical(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            c => out.push(c.as_os_str()),
        }
    }
    out
}

/// Resolve `input` relative to `cwd` and enforce optional `allowed_roots`.
pub fn resolve_path(
    cwd: &Path,
    input: &str,
    allowed_roots: &[PathBuf],
) -> Result<PathBuf, RpcError> {
    let raw = Path::new(input);
    let combined = if raw.is_absolute() {
        raw.to_path_buf()
    } else {
        cwd.join(raw)
    };
    let resolved = if combined.exists() {
        fs::canonicalize(&combined).unwrap_or_else(|_| normalize_lexical(&combined))
    } else {
        normalize_lexical(&combined)
    };

    if !allowed_roots.is_empty() {
        let ok = allowed_roots.iter().any(|root| {
            let norm_root = fs::canonicalize(root).unwrap_or_else(|_| normalize_lexical(root));
            resolved.starts_with(&norm_root)
        });
        if !ok {
            return Err(RpcError::new(
                ErrorCode::PathDenied,
                format!("path '{}' is outside worker allowed_roots", resolved.display()),
            ));
        }
    }

    Ok(resolved)
}

pub fn read_file(
    cwd: &Path,
    allowed_roots: &[PathBuf],
    params: &ReadFileParams,
) -> Result<ReadFileResult, RpcError> {
    let path = resolve_path(cwd, &params.path, allowed_roots)?;
    let data = fs::read_to_string(&path).map_err(|e| {
        RpcError::new(
            ErrorCode::InvalidParams,
            format!("failed to read '{}': {e}", path.display()),
        )
    })?;

    let lines: Vec<&str> = data.lines().collect();
    let total_lines = lines.len();
    let start_1 = params.start_line.unwrap_or(1).max(1);
    let end_1 = params
        .end_line
        .unwrap_or(total_lines)
        .min(total_lines);

    if total_lines == 0 || start_1 > total_lines {
        return Ok(ReadFileResult {
            path: path.to_string_lossy().to_string(),
            content: String::new(),
            start_line: start_1,
            end_line: start_1.saturating_sub(1),
            total_lines,
            truncated: false,
            session_notice: None,
        });
    }

    let mut slice_text = String::new();
    let mut actual_end = start_1.saturating_sub(1);
    let mut truncated = false;
    let byte_offset = params.byte_offset.unwrap_or(0);

    for (idx, line) in lines
        .iter()
        .enumerate()
        .skip(start_1 - 1)
        .take(end_1.saturating_sub(start_1 - 1))
    {
        if (idx + 1 - start_1) >= MAX_READ_LINES {
            truncated = true;
            break;
        }
        let formatted = format!("{}: {}\n", idx + 1, line);
        slice_text.push_str(&formatted);
        actual_end = idx + 1;
    }

    if byte_offset > 0 && byte_offset < slice_text.len() {
        let mut off = byte_offset;
        while off < slice_text.len() && !slice_text.is_char_boundary(off) {
            off += 1;
        }
        slice_text = slice_text[off..].to_string();
    }

    if slice_text.len() > MAX_READ_BYTES {
        let mut cut = MAX_READ_BYTES;
        while cut > 0 && !slice_text.is_char_boundary(cut) {
            cut -= 1;
        }
        slice_text.truncate(cut);
        truncated = true;
    }

    Ok(ReadFileResult {
        path: path.to_string_lossy().to_string(),
        content: slice_text,
        start_line: start_1,
        end_line: actual_end,
        total_lines,
        truncated,
        session_notice: None,
    })
}

pub fn write_file(
    cwd: &Path,
    allowed_roots: &[PathBuf],
    params: &WriteFileParams,
) -> Result<WriteFileResult, RpcError> {
    let path = resolve_path(cwd, &params.path, allowed_roots)?;
    if params.overwrite && params.append {
        return Err(RpcError::new(
            ErrorCode::InvalidParams,
            "cannot set both overwrite=true and append=true",
        ));
    }
    if path.exists() && !params.overwrite && !params.append {
        return Err(RpcError::new(
            ErrorCode::InvalidParams,
            format!(
                "file '{}' already exists (pass overwrite=true or append=true)",
                path.display()
            ),
        ));
    }
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| {
            RpcError::new(
                ErrorCode::InternalError,
                format!("failed to create parent dirs for '{}': {e}", path.display()),
            )
        })?;
    }
    let bytes = params.content.as_bytes();
    if params.append {
        let mut f = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;
        f.write_all(bytes)
            .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;
    } else {
        // Atomic write via temp file in same directory
        let parent = path.parent().unwrap_or_else(|| Path::new("."));
        let mut tmp = tempfile::NamedTempFile::new_in(parent)
            .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;
        tmp.write_all(bytes)
            .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;
        tmp.persist(&path)
            .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;
    }

    Ok(WriteFileResult {
        path: path.to_string_lossy().to_string(),
        bytes_written: bytes.len(),
        session_notice: None,
    })
}

pub fn edit_file(
    cwd: &Path,
    allowed_roots: &[PathBuf],
    params: &EditFileParams,
) -> Result<EditFileResult, RpcError> {
    let path = resolve_path(cwd, &params.path, allowed_roots)?;
    let original = fs::read_to_string(&path).map_err(|e| {
        RpcError::new(
            ErrorCode::InvalidParams,
            format!("failed to read '{}': {e}", path.display()),
        )
    })?;

    if params.edits.is_empty() {
        return Err(RpcError::new(
            ErrorCode::InvalidParams,
            "edits array must not be empty",
        ));
    }

    // Validate all targets exist against original file before applying any edit
    let mut missing = Vec::new();
    for (idx, edit) in params.edits.iter().enumerate() {
        if edit.target.is_empty() || !original.contains(&edit.target) {
            missing.push(idx);
        }
    }
    if !missing.is_empty() {
        return Err(RpcError::with_details(
            ErrorCode::EditTargetNotFound,
            format!(
                "edit target(s) not found in '{}': indices {:?}",
                path.display(),
                missing
            ),
            serde_json::json!({ "missing_indices": missing }),
        ));
    }

    // Apply all edits cleanly on non-overlapping spans in original
    let mut updated = original.clone();
    let mut replacements_made = 0;
    for edit in &params.edits {
        let count = updated.matches(&edit.target).count();
        if count == 0 {
            return Err(RpcError::new(
                ErrorCode::EditTargetNotFound,
                "overlapping edits caused a target not to match",
            ));
        }
        updated = updated.replace(&edit.target, &edit.replacement);
        replacements_made += count;
    }

    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let mut tmp = tempfile::NamedTempFile::new_in(parent)
        .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;
    tmp.write_all(updated.as_bytes())
        .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;
    tmp.persist(&path)
        .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;

    Ok(EditFileResult {
        path: path.to_string_lossy().to_string(),
        replacements_made,
        session_notice: None,
    })
}

pub fn list_dir(
    cwd: &Path,
    allowed_roots: &[PathBuf],
    params: &ListDirParams,
) -> Result<ListDirResult, RpcError> {
    let base = match &params.path {
        Some(p) => resolve_path(cwd, p, allowed_roots)?,
        None => cwd.to_path_buf(),
    };
    let max_depth = params.max_depth.unwrap_or(2).min(10);
    let mut entries = Vec::new();
    let mut truncated = false;

    let mut walker = WalkBuilder::new(&base);
    walker.max_depth(Some(max_depth)).hidden(false).git_ignore(true);

    for dent in walker.build().flatten() {
        if dent.depth() == 0 {
            continue;
        }
        if entries.len() >= DEFAULT_MAX_RESULTS {
            truncated = true;
            break;
        }
        let rel = dent
            .path()
            .strip_prefix(&base)
            .unwrap_or(dent.path())
            .to_string_lossy()
            .to_string();
        let ft = dent.file_type();
        let kind = if ft.map(|t| t.is_dir()).unwrap_or(false) {
            "dir"
        } else if ft.map(|t| t.is_symlink()).unwrap_or(false) {
            "symlink"
        } else {
            "file"
        };
        let size = dent.metadata().map(|m| m.len()).unwrap_or(0);
        entries.push(DirEntryInfo {
            path: rel,
            kind: kind.to_string(),
            size,
        });
    }

    entries.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(ListDirResult {
        path: base.to_string_lossy().to_string(),
        entries,
        truncated,
        session_notice: None,
    })
}

pub fn find_files(
    cwd: &Path,
    allowed_roots: &[PathBuf],
    params: &FindFilesParams,
) -> Result<FindFilesResult, RpcError> {
    let base = match &params.path {
        Some(p) => resolve_path(cwd, p, allowed_roots)?,
        None => cwd.to_path_buf(),
    };
    let max_results = params.max_results.unwrap_or(DEFAULT_MAX_RESULTS);
    let mut builder = GlobSetBuilder::new();
    let g = Glob::new(&params.glob)
        .map_err(|e| RpcError::new(ErrorCode::InvalidParams, format!("invalid glob: {e}")))?;
    builder.add(g);
    let globset = builder
        .build()
        .map_err(|e| RpcError::new(ErrorCode::InvalidParams, e.to_string()))?;

    let mut files = Vec::new();
    let mut truncated = false;

    for dent in WalkBuilder::new(&base).hidden(false).git_ignore(true).build().flatten() {
        if !dent.file_type().map(|t| t.is_file()).unwrap_or(false) {
            continue;
        }
        let rel = dent.path().strip_prefix(&base).unwrap_or(dent.path());
        if globset.is_match(rel)
            || rel
                .file_name()
                .map(|n| globset.is_match(n))
                .unwrap_or(false)
        {
            if files.len() >= max_results {
                truncated = true;
                break;
            }
            files.push(rel.to_string_lossy().to_string());
        }
    }

    files.sort();
    Ok(FindFilesResult {
        files,
        truncated,
        session_notice: None,
    })
}

pub fn grep(
    cwd: &Path,
    allowed_roots: &[PathBuf],
    params: &GrepParams,
) -> Result<GrepResult, RpcError> {
    let base = match &params.path {
        Some(p) => resolve_path(cwd, p, allowed_roots)?,
        None => cwd.to_path_buf(),
    };
    let max_matches = params.max_matches.unwrap_or(DEFAULT_MAX_RESULTS);
    let re = RegexBuilder::new(&params.pattern)
        .case_insensitive(params.case_insensitive)
        .build()
        .map_err(|e| RpcError::new(ErrorCode::InvalidParams, format!("invalid regex: {e}")))?;

    let globset = if let Some(ref gstr) = params.glob {
        let mut b = GlobSetBuilder::new();
        b.add(
            Glob::new(gstr)
                .map_err(|e| RpcError::new(ErrorCode::InvalidParams, format!("invalid glob: {e}")))?,
        );
        Some(
            b.build()
                .map_err(|e| RpcError::new(ErrorCode::InvalidParams, e.to_string()))?,
        )
    } else {
        None
    };

    let mut matches = Vec::new();
    let mut truncated = false;

    for dent in WalkBuilder::new(&base).hidden(false).git_ignore(true).build().flatten() {
        if !dent.file_type().map(|t| t.is_file()).unwrap_or(false) {
            continue;
        }
        let rel = dent.path().strip_prefix(&base).unwrap_or(dent.path());
        if let Some(ref gs) = globset {
            if !gs.is_match(rel)
                && !rel.file_name().map(|n| gs.is_match(n)).unwrap_or(false)
            {
                continue;
            }
        }
        // Skip binary/unreadable files
        let Ok(text) = fs::read_to_string(dent.path()) else {
            continue;
        };
        for (idx, line) in text.lines().enumerate() {
            if re.is_match(line) {
                if matches.len() >= max_matches {
                    truncated = true;
                    break;
                }
                matches.push(GrepMatch {
                    path: rel.to_string_lossy().to_string(),
                    line: idx + 1,
                    text: line.chars().take(500).collect(),
                });
            }
        }
        if truncated {
            break;
        }
    }

    Ok(GrepResult {
        matches,
        truncated,
        session_notice: None,
    })
}
