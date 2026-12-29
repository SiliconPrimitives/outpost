# Outpost — v1 Architecture & Protocol Specification

> **Status:** Draft v1.0.0  
> **Protocol Version:** `1.0.0`  
> **Target Language:** Rust (single Cargo workspace, portable across Linux now, macOS & Windows later)

---

## 1. Overview

**Outpost** enables AI coding agents (Antigravity, OpenCode, Claude Code, etc.) to develop, build, debug, and verify code across a fleet of heterogeneous hardware machines (PCs, laptops, ARM SBCs, GPU rigs, and eventually macOS/Windows hosts) through a standard **Model Context Protocol (MCP)** interface.

### Core Principles
1. **Reverse-connected hub-and-spoke:** Hardware workers connect *outbound* to a central Hub (no inbound SSH ports or firewall holes needed on lab machines).
2. **Exclusive locks with cheap hibernation:** Only one active session uses a worker at a time, but idle sessions quickly release the machine lock (`SUSPENDED`) without losing session state (`cwd`, `env`, isolated workdir) and transparently revive when the agent returns.
3. **Host-to-host binary transfer:** File transfers and Git sync bundles stream directly between local disk ↔ Hub ↔ Worker, never through the LLM's context window.
4. **Isolated workspaces + clean Git sync:** Sessions get isolated working directories / Git worktrees, and repositories sync via ephemeral Git trees + delta bundles without polluting commit history.
5. **Simple SemVer compatibility:** Always upgrade the Hub first; older Workers and Clients remain compatible across minor/patch bumps with zero downgrade shims.

---

## 2. System Topology

```text
┌─────────────────────┐        MCP (stdio)        ┌──────────────────────┐
│  AI Agent (agy,     │ ◄───────────────────────► │  outpost mcp         │
│  OpenCode, etc.)    │                           │  (Local MCP Client)  │
└─────────────────────┘                           └──────────┬───────────┘
                                                             │ Local Disk (put/fetch/git)
                                                             │ WebSocket (TLS/WS)
                                                             ▼
┌─────────────────────┐      HTTP /api/v1/*       ┌──────────────────────┐
│  Human / Future     │ ◄───────────────────────► │  outpost hub         │
│  Web UI or TUI      │                           │  (Central Server)    │
└─────────────────────┘                           └────┬────────────┬────┘
                                                       │ WS (out)   │ WS (out)
                                            ┌──────────▼──┐      ┌──▼──────────┐
                                            │ outpost     │      │ outpost     │
                                            │ worker      │ ...  │ worker      │
                                            │ (x86 GPU)   │      │ (ARM SBC)   │
                                            └─────────────┘      └─────────────┘
```

### Components
| Component | Command | Responsibility |
| :--- | :--- | :--- |
| **Hub** | `outpost hub` | Central broker: worker registry, traits & version tracking, session state machine, FIFO wait queue, binary stream relay, HTTP info/admin API. |
| **Worker** | `outpost worker` | Runs on each hardware machine: connects outbound to Hub, advertises auto-detected + static traits, manages isolated workdirs/worktrees, executes commands, tasks, file ops, and Git sync. |
| **MCP Client** | `outpost mcp` | Thin local `stdio` MCP server launched by the coding agent: translates MCP tools to Hub RPCs and streams local files/Git bundles directly from host disk. |
| **Admin CLI** | `outpost status`, `outpost release`, etc. | Lightweight CLI talking to the Hub's HTTP API for quick inspection and manual overrides. |

---

## 3. Cargo Workspace Layout

Single workspace producing a unified multi-subcommand binary (`outpost`) for trivial `git clone && cargo run` deployment (and easy static cross-compilation to ARM SBCs):

```text
outpost/
├── Cargo.toml                  # Workspace manifest
├── crates/
│   ├── outpost-protocol/       # Wire messages, SemVer rules, trait/session types, error codes
│   ├── outpost-hub/            # Axum HTTP + WS server, scheduler/queue, session manager, relay
│   ├── outpost-worker/         # Worker daemon, shell runner, task manager, fs/search, git sync, platform probes
│   ├── outpost-mcp/            # Local stdio MCP server + local git/file streaming client
│   └── outpost-cli/            # Binary entrypoint (`outpost hub|worker|mcp|status|release`)
└── SPEC.md
```

### Key Crate & Portability Choices
* **Async runtime & networking:** `tokio`, `axum` (single port serving both WebSockets and HTTP `/api/v1/*`), `tokio-tungstenite`.
* **Pure-Rust TLS:** `rustls` (avoids OpenSSL native dependency issues on ARM SBCs, distros, macOS, and Windows).
* **Platform abstraction (`outpost-worker/src/platform/`):**
  * `process`: Process-group / tree termination (`setpgid`, `killpg`, Linux `PR_SET_PDEATHSIG`; future Windows Job Objects).
  * `shell`: Stateful `cwd`/`env` wrapper (`bash`/`sh` on Unix; future `pwsh` on Windows).
  * `traits`: Hardware probing (Linux `/proc`, `/sys`, DRM/GPU/CUDA/ROCm/Docker probes; stubs for macOS/Windows).
* **Search:** `ignore` + `globset` + `regex` (ripgrep crates) for fast, consistent, `.gitignore`-aware `find_files` and `grep` across all OSes.

---

## 4. Protocol Versioning & Handshake

Outpost tracks **two separate SemVer versions** on every binary:
1. **`protocol_version`** (starts at `1.0.0`): Governs wire protocol compatibility.
2. **`app_version`** (e.g., `0.1.0+a1b2c3d`): The binary's own release/build version for fleet update visibility.

### 4.1 Compatibility Rule
```rust
let compatible = hub.protocol.major == peer.protocol.major
              && hub.protocol.minor >= peer.protocol.minor;
```
* **Operational rule:** Always upgrade the Hub first; Workers and Clients can be upgraded at your own pace.
* **No downgrade shims:** A peer never needs special logic for older Hubs—if `hub.minor < peer.minor` (or major differs), the handshake fails with a clear upgrade message.
* **Wire evolution rules (`serde`):**
  * Never use `#[serde(deny_unknown_fields)]` on incoming protocol structs (older peers silently ignore additive fields).
  * Any new optional field added in a minor bump (`1.1.0+`) MUST have `#[serde(default)]` on the Hub side.
  * If a newer Hub/Client invokes a brand-new `1.1.0+` RPC against an older `1.0.0` Worker, the Hub/Worker returns `UNSUPPORTED_OPERATION` with the required protocol version.

### 4.2 Handshake Flow
Immediately after WebSocket upgrade (`/ws/worker` or `/ws/client`):

1. **Peer → Hub (`Hello`):**
   ```json
   {
     "type": "hello",
     "role": "worker",
     "protocol_version": "1.0.0",
     "app_version": "0.1.0+a1b2c3d",
     "peer_id": "rpi5-lab-01",
     "traits": {
       "attributes": { "os": "linux", "arch": "arm64", "board": "rpi5", "cpu_cores": "4", "ram_gb": "8" },
       "tags": ["sbc", "gpio"]
     }
   }
   ```
2. **Hub → Peer (`HelloAck` or `HelloReject`):**
   * If **compatible**: Hub computes `update_status`:
     * `"current"` — `peer.protocol == hub.protocol && peer.app_version == hub.app_version`
     * `"outdated_compatible"` — compatible, but `peer.protocol < hub.protocol` or `peer.app_version != hub.app_version` (Hub logs a warning and exposes this in `/api/v1/info`).
     ```json
     {
       "type": "hello_ack",
       "hub_protocol_version": "1.1.0",
       "hub_app_version": "0.2.0+f9e8d7c",
       "update_status": "outdated_compatible",
       "heartbeat_interval_ms": 15000,
       "message": "Connected (worker is on app 0.1.0 / protocol 1.0.0; hub is 0.2.0 / 1.1.0)"
     }
     ```
   * If **incompatible**: Hub sends `hello_reject`, logs the attempt, records it in a bounded `recent_incompatible_peers` ring buffer (visible in `/api/v1/info` and future UI/TUI), and closes the socket:
     ```json
     {
       "type": "hello_reject",
       "code": "INCOMPATIBLE_PROTOCOL",
       "hub_protocol_version": "2.0.0",
       "hub_app_version": "1.0.0",
       "message": "Incompatible protocol: peer is 1.0.0, hub requires 2.x (<= 2.0.0). Please update peer."
     }
     ```

---

## 5. Wire Transport & Framing

### Endpoints (Single Hub Port)
* `GET /ws/worker` — Worker WebSocket connection (Bearer token in `Authorization` header).
* `GET /ws/client` — MCP Client WebSocket connection (Bearer token in `Authorization` header).
* `GET /api/v1/info`, `GET /api/v1/workers`, `GET /api/v1/sessions`, `POST /api/v1/sessions/{id}/release` — HTTP Info & Admin API.

### Multiplexed Frames
Every WebSocket connection carries two frame kinds:
1. **Text Frames (JSON Control Envelope):**
   * `request`: `{ "kind": "req", "id": "<uuid>", "method": "<op>", "params": { ... } }`
   * `response`: `{ "kind": "res", "id": "<uuid>", "ok": true, "result": { ... } }` or `{ "kind": "res", "id": "<uuid>", "ok": false, "error": { "code": "...", "message": "...", "details": { ... } } }`
   * `event`: `{ "kind": "evt", "event": "heartbeat" | "task_output" | "session_state", "data": { ... } }`
2. **Binary Frames (Chunked Data Streams):**
   Used for `put_file`, `fetch_file`, `git_sync_push`, and `git_sync_pull` so raw bytes bypass JSON/base64 overhead and flow directly between local disk and worker disk:
   ```text
   [ 16 bytes: stream_id (UUID) ]
   [  8 bytes: seq (u64 BE)     ]
   [  1 byte : flags (0x01=DATA, 0x02=EOF, 0x04=ABORT) ]
   [  N bytes: payload (default chunk size: 64 KiB)    ]
   ```
   The Hub relays binary frames for an active `stream_id` directly between the paired Client and Worker sockets with bounded channel backpressure and SHA-256 verification on completion.

---

## 6. Workers & Hardware Traits

### Trait Model
Each worker reports:
* **`attributes: BTreeMap<String, String>`** — structured key-value properties.
* **`tags: BTreeSet<String>`** — freeform boolean labels.

#### Auto-Detected Attributes (Linux v1, aligned with `spasm`)
Populated automatically at startup (can be overridden in `worker.toml`):
* **Host:** `os`, `arch`, `kernel`, `hostname`, `ram_gb`, `kfd`, `docker`, `board.model` (from `/proc/device-tree/model` on ARM SBCs)
* **CPU (`vendor / family / uarch / model`):**
  * `cpu.vendor` (`amd`, `intel`, `arm`, `apple`, `qualcomm`, etc.)
  * `cpu.family` (`x86_64`, `aarch64`, `arm`)
  * `cpu.uarch` (`avx512`, `avx2`, `x86_64`, `sve2`, `sve`, `neon`)
  * `cpu.model` (`x86_64_avx512`, `x86_64_avx2`, `x86_64`, `aarch64_sve2`, `aarch64_neon`, etc.)
  * `cpu.name`, `cpu.cores` (physical), `cpu.threads` (logical)
* **GPUs (all connected GPUs indexed `gpu.0.*`, `gpu.1.*`, ... + primary `gpu.*`):**
  * `gpu.count`
  * `gpu.<i>.vendor` (`amd`, `nvidia`, `intel`), `gpu.<i>.family` (`rdna`, `cdna`, `gcn`, `blackwell`, `hopper`, `ada`, `ampere`, `xe`), `gpu.<i>.uarch` (`rdna35`, `rdna4`, `rdna3`, `cdna3`, `sm89`, `sm90`, `sm120`, `xe2_hpg`), `gpu.<i>.model` (`gfx1150`, `gfx1201`, `sm_89`, PCI device ID)
  * `gpu.<i>.name`, `gpu.<i>.cu`, `gpu.<i>.vram_gb`, `gpu.<i>.unified_mem`, `gpu.<i>.has_display`, `gpu.<i>.pci_bus_id`, `gpu.<i>.drm_render`
  * Auto-populated searchable `tags` for every detected CPU & GPU target (e.g. `gfx1150`, `rdna35`, `rdna4`, `x86_64_avx512`, `kfd`, `apu`, `dgpu`) so multi-GPU matching works via `tags=["gfx1150"]` regardless of GPU index.

#### Static Attributes & Tags (from `worker.toml`)
Arbitrary hardware traits that cannot be auto-detected, e.g.:
```toml
worker_id = "rpi5-bench-01"
hub_url = "wss://hub.local:8443/ws/worker"
token_env = "OUTPOST_WORKER_TOKEN"

[traits.attributes]
board = "rpi5"
dut = "stm32h7"
debugger = "jlink"
rack = "bench-a"

[traits]
tags = ["sbc", "hil", "canbus"]
```

### Worker State & Epoch
* **States:** `ONLINE_IDLE`, `ONLINE_BUSY`, `OFFLINE`.
* **Monotonic `epoch: u64`:** Incremented on the worker every time a *different* session acquires the worker lock. Used during transparent session revival to detect whether another session interacted with the machine's hardware/OS in the interim.
* **Heartbeat:** Workers send periodic heartbeats (default 15s); missing 3 consecutive heartbeats marks the worker `OFFLINE`, fails in-flight RPCs with `WORKER_OFFLINE`, and transitions its active session appropriately.

---

## 7. Session Lifecycle, Locking, Revival & Queue

### 7.1 State Machine

```text
                      start_session (lock acquired)
                                   │
                                   ▼
                           ┌──────────────┐
       ┌──────────────────►│    ACTIVE    │◄────────────────────┐
       │                   │ (holds lock) │                     │
       │                   └──────┬───────┘                     │
       │                          │                             │
  transparent                     │ idle > idle_lock_ttl        │ explicit
  revival on                      │ (AND 0 active tasks)        │ end_session
  next tool call                  │ OR client disconnect        │ OR purge_ttl
  (re-acquires lock)              │    > disconnect_grace       │ (default 24h)
       │                          ▼                             │
       │                   ┌──────────────┐                     │
       └───────────────────│  SUSPENDED   │─────────────────────┤
                           │ (lock freed) │                     │
                           └──────────────┘                     ▼
                                                         ┌──────────────┐
                                                         │    PURGED    │
                                                         │ (cleaned up) │
                                                         └──────────────┘
```

### 7.2 Lock & Timeout Rules
1. **`idle_lock_ttl` (default: 5 min, configurable per Hub / `start_session`):**
   * Resets on every tool call in the session.
   * **Paused whenever any foreground or background task is actively running**—a 45-minute build or hardware soak test will never be killed by the idle timeout.
   * *(Optional safeguard: `is_daemon = true` background tasks—like a dev server—do not pause `idle_lock_ttl` indefinitely unless `keep_alive_for_daemons` is set, preventing forgotten servers from holding hardware forever.)*
2. **Client disconnect grace (`disconnect_grace`, default: 60s):**
   * If the MCP Client WebSocket drops, the Hub waits `disconnect_grace` for reconnection.
   * If not reconnected (and `persist_on_disconnect` is `false`), the session transitions to `SUSPENDED` (killing running processes and freeing the machine).
   * If `start_session(..., persist_on_disconnect = true, max_detached_ttl = 14400)` was set for an intentional long soak test, running tasks survive client disconnect up to `max_detached_ttl`.
3. **Transition `ACTIVE → SUSPENDED`:**
   * Terminates all processes/background tasks owned by the session (clean process-tree teardown).
   * Retains lightweight session state: `{ session_id, worker_id, workspace_dir, cwd, env, synced_repos, last_epoch, created_at, last_active_at }`.
   * Releases the worker lock and immediately dispatches the next queued waiter.
4. **Transparent Revival (`SUSPENDED → ACTIVE`):**
   * Any tool call referencing a `SUSPENDED` `session_id` automatically attempts to re-acquire the pinned `worker_id` (entering the worker's FIFO queue up to `wait_timeout_ms`).
   * **If `worker.epoch == session.last_epoch`:** Seamless revival; `{ cwd, env }` are restored and the tool executes normally.
   * **If `worker.epoch != session.last_epoch`:** The session's isolated files are untouched, *but* the tool response includes a `session_notice` metadata field noting that `N` other session(s) ran on this hardware while suspended (and whether background tasks were stopped on suspension), so the agent knows to re-check hardware/peripheral state if relevant.
5. **Purge (`PURGED`, default: 24h after last activity or explicit `end_session`):**
   * Worker removes `<data_dir>/sessions/<session_id>/` and prunes any associated `git worktree` entries.
   * Calling a purged session returns `SESSION_PURGED`.

### 7.3 FIFO Queue & Busy Handling
* Every worker has an in-memory **FIFO wait queue** for lock acquisition (covering `start_session` targeting that worker, trait-matched `start_session`, and transparent revivals).
* **Trait-matched `start_session(match, tags)`:**
  * Immediately picks an `ONLINE_IDLE` matching worker if available (tie-break: least recently used or lowest load).
  * If all matching workers are busy, queues against the matching pool until any matching worker frees up or `wait_timeout_ms` (default: 30s) expires.
  * Once bound, a session stays pinned to that `worker_id` for its lifetime (since its files/worktrees live on that machine).
* **If `wait_timeout_ms` expires while still busy:**
  Returns structured error `WORKER_BUSY`:
  ```json
  {
    "code": "WORKER_BUSY",
    "message": "Worker 'gpu-box-01' is busy (active task running for 124s).",
    "details": {
      "worker_id": "gpu-box-01",
      "queue_ticket_id": "qt-9f12a",
      "queue_position": 1,
      "active_tasks": 1,
      "holder_idle_seconds": 0,
      "free_alternatives": ["gpu-box-02"]
    }
  }
  ```
  *(Passing `queue_ticket_id` on retry preserves queue position while the ticket is valid; `free_alternatives` is populated for new sessions, empty for revivals.)*

---

## 8. Isolated Workspaces & Stateful Execution

### 8.1 Worker Directory Layout
```text
<worker_data_dir>/
├── repos/
│   └── <repo_key>.git/              # Shared bare Git mirror (object store)
├── workspaces/
│   └── <named_workspace>/           # Optional persistent named workspace (opt-in)
└── sessions/
    └── <session_id>/
        ├── scratch/                 # Default initial cwd
        ├── repos/
        │   └── <repo_name>/         # Isolated `git worktree` for this session
        ├── logs/                    # Full stdout/stderr logs for truncated commands & tasks
        └── state.json               # Persisted session metadata (cwd, env, synced refs)
```

* **Default:** Every `start_session` gets a fresh isolated `sessions/<session_id>/` directory.
* **Warm build caches:**
  * Workers can define default cache env vars in `worker.toml` (e.g., `SCCACHE_DIR`, `CCACHE_DIR`, or an optional shared `CARGO_TARGET_DIR`) injected into new sessions.
  * `start_session` also accepts an optional `workspace: "<name>"` parameter to intentionally reuse a persistent directory under `workspaces/<name>/` (with its warm `build/`/`target/` dirs) when desired.

### 8.2 Stateful `cwd` and `env` Without Persistent PTYs
Instead of fragile persistent interactive shells, each session stores `{ cwd, env }` explicitly:
1. `run_command` spawns a fresh shell (`bash -c` / `sh -c` on Unix; `pwsh` on Windows later) inside its own process group (`setpgid(0, 0)`), initialized with `session.cwd` and `session.env`.
2. A lightweight shell wrapper appends an exit trap/epilogue that emits the final `pwd` and null-delimited `env -0` to a private file descriptor / temp file upon completion.
3. On exit, the worker updates `session.cwd` and `session.env` (diffing/filtering volatile shell internals like `SHLVL`, `_`, `OLDPWD`, `PWD`).
4. **Result:** `cd`, `export`, `source .venv/bin/activate`, etc. persist naturally across calls, while every command has exact exit codes, clean timeouts, reliable `SIGINT`/`SIGKILL` tree teardown, and zero prompt-parsing bugs.

### 8.3 Background Tasks & Output Truncation
* `run_command` accepts `wait_ms` (default: e.g. `10000`, max `300000`) and `timeout_ms` (optional hard limit).
* If the command exits within `wait_ms`: returns `status: "completed"`, `exit_code`, and `stdout`/`stderr`.
* If still running after `wait_ms`: transitions to a background task and returns `status: "running"`, `task_id`, and partial output so far. The agent inspects/controls it with `manage_task`.
* **Truncation:** Inline output returned in MCP responses is capped (default: 32 KiB / 400 lines). Whenever truncated, the full output is saved in `sessions/<session_id>/logs/<cmd_or_task_id>.log` and its path is returned so the agent can inspect it with `read_file` or `grep`.

---

## 9. Git Sync & File Transfer

### 9.1 `git_sync_push(session_id, local_repo_path, repo_name?, force?)`
Syncs local uncommitted edits + unpushed commits to the worker's isolated worktree **without creating WIP commits or mutating local Git state**:

1. **Local MCP Client:**
   * Verifies `local_repo_path` is a Git repository and determines `repo_key` (normalized origin URL hash or local repo identifier) and `local_head = git rev-parse HEAD`.
   * Creates an **ephemeral snapshot commit** using a temporary index file (`GIT_INDEX_FILE` in a temp path):
     * Reads `HEAD` into the temp index, stages all tracked modifications/deletions + non-ignored untracked files (`git add -A`), runs `git write-tree` → `snapshot_tree`, and `git commit-tree <snapshot_tree> -p <local_head> -m "outpost-sync"` → `snapshot_commit`.
     * **Local repo untouched:** `HEAD`, branches, staging area, reflog, and `git status` are never modified.
2. **Negotiation & Delta Bundle:**
   * Client asks Worker for the commits/refs already present in `<data_dir>/repos/<repo_key>.git` (if it exists).
   * Local runs `git bundle create` containing only objects reachable from `snapshot_commit` and not already on the Worker (full bundle on first sync; tiny incremental bundle on subsequent syncs).
   * Local streams the bundle via Binary WS frames to the Worker (with SHA-256 checksum).
3. **Worker Application:**
   * Initializes `<data_dir>/repos/<repo_key>.git` (bare) if missing, and fetches the bundle into `refs/outpost/sessions/<session_id>/synced`.
   * If the session worktree `<session_dir>/repos/<repo_name>` already exists:
     * Checks whether the worktree has **uncommitted drift** relative to `last_synced_tree`.
     * If dirty and `force != true`, **refuses** with `DIRTY_WORKTREE` + the list of modified/untracked remote files (preventing accidental clobbering of remote fixes).
   * Creates or updates the detached worktree to `snapshot_commit` (using Git checkout/read-tree).
   * **Preserves all `.gitignore`d files** (`target/`, `build/`, `.venv/`, local configs) and **preserves `mtime` on unchanged files** so incremental builds stay fast.
   * Records `last_synced_tree = snapshot_tree` in session state and returns `{ remote_repo_path, synced_commit, files_changed, bytes_transferred }`.

### 9.2 `git_sync_pull(session_id, repo_name, local_repo_path, dry_run?)`
Pulls edits made on the remote worker back into the local working tree as clean uncommitted changes:

1. **Worker:**
   * In the session worktree, generates a binary-capable diff against `last_synced_tree` (staging new non-ignored untracked files via a temporary index so new files, renames, deletions, mode changes, and binaries are all included in a single unified binary patch).
   * Streams the patch (plus changed-file manifest) back to the Local MCP Client.
2. **Local MCP Client:**
   * If `dry_run = true`, returns the diff stat (`files_changed`, insertions/deletions) without modifying local disk.
   * Otherwise checks cleanliness/applies via `git apply --3way` (or fails atomically with `PATCH_CONFLICT` and the conflicting file list without leaving partial corruption).
   * Local `git diff` immediately reflects the remote changes for human review or clean committing.

### 9.3 Host-to-Host File Transfer (`put_file` / `fetch_file`)
* `put_file(session_id, local_path, remote_path, overwrite?, mode?)`: Local MCP Client streams `local_path` in binary chunks through Hub → Worker → `remote_path` (atomic temp-file + rename). Returns `{ bytes_transferred, sha256, remote_path }`.
* `fetch_file(session_id, remote_path, local_path, overwrite?)`: Worker streams `remote_path` in binary chunks through Hub → Local MCP Client → `local_path`. Returns `{ bytes_transferred, sha256, local_path }`.
* *(Recursive `sync_dir` is intentionally omitted in v1 to avoid destructive mirror mistakes; `git_sync_*` + explicit file transfer cover both source trees and binary artifacts safely.)*

---

## 10. MCP Tool Surface (Protocol v1.0.0)

Exposed by `outpost mcp` over `stdio`:

### Discovery & Fleet
| Tool | Key Arguments | Returns |
| :--- | :--- | :--- |
| `hub_info` | *(none)* | Hub `protocol_version`, `app_version`, uptime, worker/session counts, outdated/incompatible peer warnings. |
| `list_workers` | `match?: map<k,v>`, `tags?: string[]`, `include_offline?: bool` | Workers with `worker_id`, `status`, `traits`, `protocol_version`, `app_version`, `update_status`, `current_session`, `queue_depth`. |

### Session Lifecycle
| Tool | Key Arguments | Returns |
| :--- | :--- | :--- |
| `start_session` | `worker_id?`, `match?`, `tags?`, `workspace?`, `cwd?`, `idle_lock_ttl_s?`, `wait_timeout_ms?`, `queue_ticket_id?`, `persist_on_disconnect?`, `max_detached_ttl_s?` | `session_id`, `worker_id`, `traits`, `workspace_dir`, `cwd`, `epoch`. |
| `session_status` | `session_id` | State (`ACTIVE`/`SUSPENDED`/`PURGED`), `worker_id`, `cwd`, active background tasks, synced repos, idle time. |
| `end_session` | `session_id` | Terminates processes, releases lock, purges session workdir/worktrees. |

### Execution & Tasks
| Tool | Key Arguments | Returns |
| :--- | :--- | :--- |
| `run_command` | `session_id`, `command`, `wait_ms?`, `timeout_ms?`, `is_daemon?` | Completed (`exit_code`, `stdout`, `stderr`, `truncated`, `log_path?`, `cwd`) or running (`task_id`, partial output) + optional `session_notice`. |
| `manage_task` | `session_id`, `action: list\|status\|send_input\|kill`, `task_id?`, `input?`, `tail_bytes?` | Task list/status/recent output or confirmation of input/kill. |

### Filesystem & Search *(relative paths resolve against `session.cwd`)*
| Tool | Key Arguments | Returns |
| :--- | :--- | :--- |
| `read_file` | `session_id`, `path`, `start_line?`, `end_line?`, `byte_offset?` | Line-numbered content (capped, e.g. 800 lines / 48 KiB), `total_lines`, `truncated`. |
| `write_file` | `session_id`, `path`, `content`, `overwrite?`, `append?` | `path`, `bytes_written`. |
| `edit_file` | `session_id`, `path`, `edits: [{ target, replacement }]` | Atomic exact search-and-replace across all edits; returns `replacements_made` or fails cleanly reporting every unmatched target. |
| `list_dir` | `session_id`, `path?`, `max_depth?` | Entries with name, kind (`file`/`dir`/`symlink`), size. |
| `find_files` | `session_id`, `glob`, `path?`, `max_results?` | Matching file paths (respects `.gitignore` by default). |
| `grep` | `session_id`, `pattern`, `path?`, `glob?`, `case_insensitive?`, `max_matches?` | Matches (`path`, `line`, `text`). |

### Transfer & Git Sync
| Tool | Key Arguments | Returns |
| :--- | :--- | :--- |
| `put_file` | `session_id`, `local_path`, `remote_path`, `overwrite?` | `bytes_transferred`, `sha256`, `remote_path`. |
| `fetch_file` | `session_id`, `remote_path`, `local_path`, `overwrite?` | `bytes_transferred`, `sha256`, `local_path`. |
| `git_sync_push` | `session_id`, `local_repo_path`, `repo_name?`, `force?` | `remote_repo_path`, `synced_tree`, `files_changed`, `bytes_transferred`. |
| `git_sync_pull` | `session_id`, `repo_name`, `local_repo_path`, `dry_run?` | `files_changed`, `applied`, `diff_stat`. |

### Standard Error Codes
`INCOMPATIBLE_PROTOCOL`, `UNSUPPORTED_OPERATION`, `WORKER_OFFLINE`, `WORKER_NOT_FOUND`, `WORKER_BUSY`, `NO_MATCHING_WORKER`, `SESSION_NOT_FOUND`, `SESSION_PURGED`, `DIRTY_WORKTREE`, `PATCH_CONFLICT`, `PATH_DENIED`, `EDIT_TARGET_NOT_FOUND`, `TRANSFER_CHECKSUM_MISMATCH`, `TIMEOUT`.

---

## 11. Hub HTTP Info & Admin API

Served on the Hub's HTTP listener (designed to back both `outpost status` and a future Web UI / TUI):

* **`GET /api/v1/info`**
  * Hub `protocol_version`, `app_version`, `started_at`, `uptime_seconds`
  * Counts: workers (`online_idle`, `online_busy`, `offline`, `outdated`), sessions (`active`, `suspended`, `queued`)
  * `recent_incompatible_peers`: ring buffer (last ~50 rejected handshakes with `timestamp`, `peer_id`, `role`, `protocol_version`, `app_version`, `reason`)
* **`GET /api/v1/workers`**
  * Full worker list with traits, `protocol_version`, `app_version`, `update_status`, `status`, `epoch`, current session summary, queue depth, `last_heartbeat_at`.
* **`GET /api/v1/sessions`**
  * Active, suspended, and queued sessions with `session_id`, `worker_id`, `state`, `active_tasks`, `idle_seconds`, `created_at`, `last_active_at`.
* **`POST /api/v1/sessions/{id}/release`** *(admin-authenticated)*
  * Force-suspend (`action=suspend`) or force-purge (`action=purge`) a stuck session from CLI/UI.

---

## 12. Security & Guardrails

* **Authentication:** Bearer tokens (`OUTPOST_WORKER_TOKEN`, `OUTPOST_CLIENT_TOKEN`, `OUTPOST_ADMIN_TOKEN` or per-worker token map in `hub.toml`).
* **Transport security:** Native TLS via `rustls` (or plain WS/HTTP when explicitly configured on an already-encrypted Tailscale/WireGuard/private LAN).
* **Worker filesystem boundaries (optional config):** Workers default to allowing access anywhere the worker user can reach (matching normal dev ergonomics), with an optional `allowed_roots = [...]` setting in `worker.toml` to restrict file tools on shared/sensitive machines.
* **Transfer limits:** Configurable `max_transfer_bytes` (default e.g. 512 MiB) and stream idle timeouts to prevent runaway transfers from stalling the Hub.

---

## 13. Suggested Phased Implementation Plan

1. **Phase 1 — Core Skeleton, Protocol & Handshake**
   * Cargo workspace setup + `outpost-protocol` (SemVer check, `Hello`/`HelloAck`/`HelloReject`, control + binary frames).
   * `outpost-hub` WebSocket accept + worker registry + traits + `GET /api/v1/info` & `/api/v1/workers` + `recent_incompatible_peers`.
   * `outpost-worker` outbound connect + auto-detected Linux traits + `worker.toml` config + heartbeat.
   * `outpost-cli` (`outpost hub`, `outpost worker`, `outpost status`).
2. **Phase 2 — Sessions, Stateful Execution & Core MCP Tools**
   * Basic `ACTIVE` session locking + isolated session dirs + stateful `{ cwd, env }` `run_command` + process-group cleanup + background `manage_task`.
   * `read_file`, `write_file`, `edit_file`, `list_dir`, `find_files`, `grep`.
   * `outpost-mcp` (`stdio` MCP server) wired end-to-end with `agy`.
3. **Phase 3 — Hibernation, Queue, Host-to-Host Transfer & Git Sync**
   * `ACTIVE → SUSPENDED → PURGED` lifecycle, `epoch` tracking + transparent revival notices, FIFO queue + `WORKER_BUSY` tickets.
   * Binary WS chunk streaming for `put_file` / `fetch_file`.
   * Ephemeral tree + delta bundle `git_sync_push` and `git_sync_pull` using shared bare repos + per-session `git worktree`s.
4. **Phase 4 — Polish & Expansion**
   * `ratatui` TUI or embedded Web UI on Hub powered by `/api/v1/*`.
   * macOS & Windows `platform` implementations (`pwsh`, Job Objects, Metal/DX12 trait probes).
   * Optional cross-compile release workflow for ARM SBCs.
