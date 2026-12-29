use outpost_protocol::Traits;
use std::collections::BTreeMap;
use std::path::Path;
use std::process::Command as StdCommand;
use tokio::process::Command;

/// Auto-detect host hardware and OS traits.
pub fn detect_traits() -> Traits {
    let mut traits = Traits::default();
    traits
        .attributes
        .insert("os".into(), std::env::consts::OS.to_string());
    traits
        .attributes
        .insert("arch".into(), std::env::consts::ARCH.to_string());

    if let Ok(host) = hostname::get() {
        if let Ok(s) = host.into_string() {
            traits.attributes.insert("hostname".into(), s);
        }
    }

    if let Ok(n) = std::thread::available_parallelism() {
        traits
            .attributes
            .insert("cpu_cores".into(), n.get().to_string());
    }

    #[cfg(target_os = "linux")]
    detect_linux_traits(&mut traits);

    traits
}

#[cfg(target_os = "linux")]
fn detect_linux_traits(traits: &mut Traits) {
    // Kernel release
    if let Ok(release) = std::fs::read_to_string("/proc/sys/kernel/osrelease") {
        traits
            .attributes
            .insert("kernel".into(), release.trim().to_string());
    }

    // RAM in GiB (rounded)
    if let Ok(meminfo) = std::fs::read_to_string("/proc/meminfo") {
        for line in meminfo.lines() {
            if let Some(rest) = line.strip_prefix("MemTotal:") {
                if let Some(kb_str) = rest.split_whitespace().next() {
                    if let Ok(kb) = kb_str.parse::<u64>() {
                        let gb = (kb as f64 / (1024.0 * 1024.0)).round() as u64;
                        traits.attributes.insert("ram_gb".into(), gb.max(1).to_string());
                    }
                }
                break;
            }
        }
    }

    // Best-effort NVIDIA GPU probe
    if let Ok(out) = StdCommand::new("nvidia-smi")
        .args(["--query-gpu=name", "--format=csv,noheader"])
        .output()
    {
        if out.status.success() {
            let model = String::from_utf8_lossy(&out.stdout)
                .lines()
                .next()
                .unwrap_or("")
                .trim()
                .to_string();
            if !model.is_empty() {
                traits.attributes.insert("gpu.vendor".into(), "nvidia".into());
                traits.attributes.insert("gpu.model".into(), model);
                traits.attributes.insert("cuda".into(), "true".into());
            }
        }
    }

    // Best-effort AMD ROCm / DRM vendor fallback
    if !traits.attributes.contains_key("gpu.vendor") {
        if let Ok(entries) = std::fs::read_dir("/sys/class/drm") {
            for entry in entries.flatten() {
                let vendor_path = entry.path().join("device/vendor");
                if let Ok(v) = std::fs::read_to_string(vendor_path) {
                    let v = v.trim();
                    match v {
                        "0x1002" => {
                            traits.attributes.insert("gpu.vendor".into(), "amd".into());
                            break;
                        }
                        "0x8086" => {
                            traits.attributes.insert("gpu.vendor".into(), "intel".into());
                            break;
                        }
                        "0x10de" => {
                            traits.attributes.insert("gpu.vendor".into(), "nvidia".into());
                            break;
                        }
                        _ => {}
                    }
                }
            }
        }
    }

    if Path::new("/dev/kfd").exists() {
        traits.attributes.insert("rocm".into(), "true".into());
    }

    // Docker availability
    if Path::new("/var/run/docker.sock").exists() {
        traits.attributes.insert("docker".into(), "true".into());
    }
}

/// Configure a child command to run in its own process group so the entire
/// process tree can be terminated cleanly on timeout, kill, or session suspend.
pub fn configure_process_group(cmd: &mut Command) {
    #[cfg(unix)]
    unsafe {
        cmd.pre_exec(|| {
            if libc::setpgid(0, 0) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
}

/// Terminate an entire process group gracefully (SIGTERM), then forcefully (SIGKILL).
pub fn kill_process_group(pid: u32) {
    #[cfg(unix)]
    unsafe {
        let pgid = -(pid as libc::pid_t);
        libc::kill(pgid, libc::SIGTERM);
        std::thread::sleep(std::time::Duration::from_millis(150));
        libc::kill(pgid, libc::SIGKILL);
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
    }
}

/// Build a shell invocation that executes `user_cmd` and writes final `pwd` and
/// null-delimited `env -0` into `state_file` upon exit while preserving `$?`.
pub fn build_stateful_shell(user_cmd: &str, state_file: &Path) -> (String, Vec<String>) {
    #[cfg(unix)]
    {
        let shell = if Path::new("/bin/bash").exists() {
            "/bin/bash".to_string()
        } else {
            "sh".to_string()
        };
        let state_path_str = state_file.to_string_lossy();
        let script = format!(
            "__outpost_save_state() {{\n  __ec=$?\n  {{ printf '%s\\0' \"$PWD\"; env -0; }} > \"$__OUTPOST_STATE_FILE\" 2>/dev/null || true\n  exit $__ec\n}}\ntrap __outpost_save_state EXIT\nexport __OUTPOST_STATE_FILE='{}'\n{}",
            state_path_str.replace('\'', "'\"'\"'"),
            user_cmd
        );
        (shell, vec!["-c".to_string(), script])
    }
    #[cfg(windows)]
    {
        let _ = state_file;
        (
            "powershell".to_string(),
            vec!["-NoProfile".to_string(), "-Command".to_string(), user_cmd.to_string()],
        )
    }
}

/// Parse state snapshot written by `build_stateful_shell`:
/// First NUL-terminated entry is `PWD`, followed by `KEY=VALUE` entries from `env -0`.
pub fn parse_state_snapshot(bytes: &[u8]) -> Option<(String, BTreeMap<String, String>)> {
    if bytes.is_empty() {
        return None;
    }
    let mut parts = bytes.split(|&b| b == 0);
    let cwd_bytes = parts.next()?;
    if cwd_bytes.is_empty() {
        return None;
    }
    let cwd = String::from_utf8_lossy(cwd_bytes).to_string();
    let mut env = BTreeMap::new();
    for entry in parts {
        if entry.is_empty() {
            continue;
        }
        if let Some(eq_pos) = entry.iter().position(|&b| b == b'=') {
            let key = String::from_utf8_lossy(&entry[..eq_pos]).to_string();
            let val = String::from_utf8_lossy(&entry[eq_pos + 1..]).to_string();
            if matches!(
                key.as_str(),
                "_" | "SHLVL" | "PWD" | "OLDPWD" | "__OUTPOST_STATE_FILE" | "PIPESTATUS"
            ) || key.starts_with("BASH_FUNC_")
            {
                continue;
            }
            env.insert(key, val);
        }
    }
    Some((cwd, env))
}
