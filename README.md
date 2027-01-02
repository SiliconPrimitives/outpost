# Outpost

**Outpost** is a multi-hardware remote development and verification platform for AI coding agents via the [Model Context Protocol (MCP)](https://modelcontextprotocol.io).

It lets an AI agent (Antigravity, OpenCode, Claude Code, or any MCP-compatible client) discover, lock, sync code to, build on, debug, and verify across a fleet of heterogeneous machines—desktop GPU rigs, laptops, and ARM SBCs—without setting up SSH/rsync per machine, punching inbound firewall holes, or pushing noisy WIP commits.

See [SPEC.md](SPEC.md) for the full v1 architecture and wire protocol specification.

---

## Key Features

* **Reverse-connected hub-and-spoke:** Hardware workers connect *outbound* over WebSocket to a central Hub. Works behind NAT and firewalls with zero inbound ports on worker machines.
* **Automatic CPU & GPU hardware trait detection:** Workers automatically probe host OS/arch, RAM, CPU (`vendor/family/uarch/model`, physical cores, AVX2/AVX-512/NEON/SVE), and all connected GPUs (AMD KFD RDNA/CDNA/GCN with CUs & VRAM, NVIDIA `nvidia-smi` compute capability, Intel Xe DRM) and merge them with custom static traits and tags.
* **Exclusive locking with cheap hibernation:** Only one active session uses a worker at a time, preventing agents from colliding on physical hardware. When an agent goes idle (e.g. waiting for a human reply), the session suspends after a short timeout—freeing the machine for others while preserving its `cwd`, environment variables, and isolated workspace—and **transparently revives** on the next tool call. Long-running finite builds/tests pause the idle timer so they are never cut short.
* **FIFO wait queue & trait matching:** Agents can claim a specific worker or request *any* free machine matching hardware traits (e.g. `tags: ["gfx1201"]` or `match: { "cpu.uarch": "avx512" }`).
* **Isolated workspaces & zero-commit Git sync:** Each session gets an isolated workdir and detached `git worktree` backed by a persistent shared bare mirror on the worker. `git_sync_push` transfers local uncommitted edits + unpushed commits via an ephemeral snapshot and delta bundle without touching local `HEAD`, branches, or `.gitignore`d build directories; `git_sync_pull` applies remote fixes cleanly back into your local working tree.
* **Host-to-host binary transfer:** `put_file`, `fetch_file`, and Git bundles stream directly between local disk ↔ Hub ↔ Worker over chunked binary WebSocket frames with SHA-256 verification—never through the LLM's context window.
* **Protocol SemVer & fleet version visibility:** Separate `protocol_version` (SemVer `1.0.0`) and `app_version` tracking. Upgrade the Hub first; older compatible Workers/Clients keep working and are flagged as outdated in `/api/v1/info` and `outpost status`, while incompatible connection attempts are logged for visibility.

---

## Architecture

```text
┌─────────────────────┐      MCP (stdio)       ┌─────────────────────┐
│  AI Agent (agy,     │ ◄────────────────────► │  outpost mcp        │
│  OpenCode, etc.)    │                        │  (Local MCP Client) │
└─────────────────────┘                        └──────────┬──────────┘
                                                          │ Local Disk (put/fetch/git)
                                                          │ WebSocket (WS / WSS)
                                                          ▼
┌─────────────────────┐     HTTP /api/v1/*     ┌─────────────────────┐
│  Human CLI /        │ ◄────────────────────► │  outpost hub        │
│  outpost status     │                        │  (Central Server)   │
└─────────────────────┘                        └────┬───────────┬────┘
                                                    │ WS (out)  │ WS (out)
                                         ┌──────────▼──┐     ┌──▼──────────┐
                                         │ outpost     │     │ outpost     │
                                         │ worker      │ ... │ worker      │
                                         │ (RDNA4 rig) │     │ (ARM SBC)   │
                                         └─────────────┘     └─────────────┘
```

Everything builds into a single portable Rust binary (`outpost`) with pure-Rust TLS (`rustls`, no OpenSSL dependency):

| Subcommand | Role |
| :--- | :--- |
| `outpost hub` | Central server: worker registry, session/lease state machine, FIFO queue, binary stream relay, HTTP status/admin API. |
| `outpost worker` | Daemon running on each hardware target: advertises traits, manages isolated workdirs/worktrees, executes commands & tools. |
| `outpost mcp` | Thin local `stdio` MCP server run by your AI agent; streams files and Git bundles directly from local disk. |
| `outpost status` | Query Hub info, connected workers (including hardware traits & update status), and active/suspended sessions. |
| `outpost probe` | Print locally auto-detected CPU/GPU traits without connecting to a Hub. |
| `outpost release` | Admin command to force-suspend or purge a session on the Hub. |
| `outpost version` | Print binary `app_version` and `protocol_version`. |

---

## Quickstart

### 1. Start the Hub
```bash
cargo run --release -- hub --listen 0.0.0.0:8443
```

### 2. Start one or more Workers (on your PCs, laptops, ARM SBCs)
```bash
cargo run --release -- worker \
  --id linux-gpu-01 \
  --hub ws://<hub-host>:8443/ws/worker \
  --attr board=desktop \
  --tag workstation
```

### 3. Inspect Local or Fleet Hardware
Check what a machine auto-detects locally:
```bash
cargo run --release -- probe
```

Check the Hub and all connected workers:
```bash
cargo run --release -- status --hub http://<hub-host>:8443
# Or machine-readable JSON:
cargo run --release -- status --hub http://<hub-host>:8443 --json
```

### 4. Register the MCP Server with Antigravity (`agy`)
Optionally install `outpost` onto your `PATH` (builds in release mode):
```bash
cargo install --path crates/outpost-cli
```

Then register it with `agy`:
```bash
agy mcp add outpost -- outpost mcp --hub ws://<hub-host>:8443/ws/client
```
*(Or point directly to `/path/to/outpost/target/release/outpost` without installing.)*

---

## Configuration Files, Environment Variables & CLI Flags

Every component (`hub`, `worker`, `mcp`) can be configured via a TOML config file (`--config <path>`), environment variables, and CLI flags.

**Precedence (highest wins):** CLI flags → environment variables → `--config` TOML file → built-in defaults.

Sample configs live in [`examples/`](examples/):
* [`examples/hub.toml`](examples/hub.toml)
* [`examples/worker.toml`](examples/worker.toml)
* [`examples/client.toml`](examples/client.toml)

### Hub Configuration (`hub.toml`)
Run with:
```bash
outpost hub --config examples/hub.toml
```

| TOML Key | CLI Flag / Env Var | Default | Description |
| :--- | :--- | :--- | :--- |
| `listen` | `--listen` | `"127.0.0.1:8443"` | Bind address for HTTP `/api/v1/*` and WebSockets (`/ws/worker`, `/ws/client`). |
| `data_dir` | `--data-dir` | `~/.outpost-hub` | Directory for persisting `state.json` (sessions & worker epochs) so Hub restarts are transparent even mid-`wait_task`. |
| `tls_cert`, `tls_key` | `--tls-cert`, `--tls-key` | *(none)* | PEM certificate and private key for `wss://` / `https://` (`rustls`). Omit for plaintext on a private LAN/Tailscale/WireGuard. |
| `worker_token` | `--worker-token` / `OUTPOST_WORKER_TOKEN` | *(none)* | Optional Bearer token required for `/ws/worker`. |
| `client_token` | `--client-token` / `OUTPOST_CLIENT_TOKEN` | *(none)* | Optional Bearer token required for `/ws/client`. |
| `admin_token` | `--admin-token` / `OUTPOST_ADMIN_TOKEN` | *(none)* | Optional Bearer token required for `POST /api/v1/sessions/{id}/release`. |
| `heartbeat_interval_ms` | *(TOML only)* | `15000` | Worker heartbeat interval (3 missed heartbeats marks a worker offline). |
| `default_idle_lock_ttl_s` | `--idle-lock-ttl-s` | `300` | Idle seconds (with 0 finite running tasks) before suspending an `ACTIVE` session and freeing the worker lock. |
| `default_purge_ttl_s` | *(TOML only)* | `86400` | Inactive seconds before a `SUSPENDED` session and its workdir are permanently purged. |
| `disconnect_grace_s` | *(TOML only)* | `60` | Grace window for an MCP client to reconnect before suspending its session. |
| `default_wait_timeout_ms` | *(TOML only)* | `30000` | Default time a `start_session` or revival waits in the FIFO queue before returning `WORKER_BUSY`. |
| `max_incompatible_history` | *(TOML only)* | `50` | Number of rejected incompatible handshake attempts kept in `/api/v1/info`. |

### Worker Configuration (`worker.toml`)
Run with:
```bash
outpost worker --config examples/worker.toml
```

| TOML Key | CLI Flag / Env Var | Default | Description |
| :--- | :--- | :--- | :--- |
| `worker_id` | `--id` | `<hostname>` | Unique name for this worker in the fleet. |
| `hub_url` | `--hub` / `OUTPOST_HUB_WS_URL` | `"ws://127.0.0.1:8443/ws/worker"` | Hub WebSocket URL (`ws://` or `wss://`). |
| `token` | `--token` / `OUTPOST_WORKER_TOKEN` | *(none)* | Bearer token matching Hub's `worker_token`. |
| `data_dir` | `--data-dir` | `~/.outpost-worker` | Directory for bare repo caches, session workspaces, and command logs. |
| `max_transfer_bytes` | *(TOML only)* | `0` (unlimited) | Optional max size in bytes for a single uploaded/downloaded file or Git bundle (`0` = unlimited). |
| `[default_env]` | *(TOML only)* | `{}` | Environment variables injected into every new session (e.g. `RUSTC_WRAPPER = "sccache"`). |
| `allowed_roots` | *(TOML only)* | `[]` (unrestricted) | Optional list of directory prefixes restricting file tools on shared/sensitive hosts. |
| `[traits.attributes]` | `--attr key=val` (repeatable) | *(auto-detected)* | Key-value attributes merged on top of auto-detected CPU/GPU traits. |
| `[traits] tags` | `--tag <tag>` (repeatable) | *(auto-detected)* | Boolean tags merged on top of auto-detected CPU/GPU tags. |

### MCP Client Configuration (`client.toml`)
Run with:
```bash
outpost mcp --config examples/client.toml
```
Or pass `--config` when registering with `agy`:
```bash
agy mcp add outpost -- outpost mcp --config /path/to/client.toml
```

For **Antigravity (`agy`)**, you can configure `wait_task` and `wait_transfer` to run as native background tasks in `~/.gemini/config/mcp_config.json` so the agent spends zero tokens while waiting and wakes up reactively the instant a remote command or multi-GiB transfer finishes:
```json
{
  "mcpServers": {
    "outpost": {
      "command": "/path/to/outpost",
      "args": ["mcp", "--config", "/path/to/client.toml"],
      "timeoutSeconds": -1,
      "tools": {
        "wait_task": { "background": "always" },
        "wait_transfer": { "background": "always" }
      }
    }
  }
}
```
Other MCP harnesses ignore or do not need these settings—`wait_task` and `wait_transfer` remain standard MCP tools (with optional `timeout_ms` and periodic `notifications/progress` heartbeats).

| TOML Key | CLI Flag / Env Var | Default | Description |
| :--- | :--- | :--- | :--- |
| `hub_url` | `--hub` / `OUTPOST_HUB_WS_URL` | `"ws://127.0.0.1:8443/ws/client"` | Hub WebSocket URL (`ws://` or `wss://`). |
| `token` | `--token` / `OUTPOST_CLIENT_TOKEN` | *(none)* | Bearer token matching Hub's `client_token`. |
| `client_id` | `--client-id` | `mcp-<host>-<pid>` | Client identifier shown in Hub logs. |

### Status, Live TUI & Admin CLI Environment Variables
* `outpost top` launches an interactive terminal dashboard (`ratatui`) showing live worker status & GPU/CPU traits, active/suspended sessions, running remote tasks, and a real-time SSE event log (with `s` to suspend and `p` to purge sessions).
* `OUTPOST_HUB_HTTP_URL` sets the default `--hub` URL for `outpost status`, `outpost top`, and `outpost release` (default `http://127.0.0.1:8443`).
* `OUTPOST_ADMIN_TOKEN` provides the Bearer token for `outpost release <session_id> --action suspend|purge` (and `s`/`p` actions inside `outpost top`).
* `RUST_LOG` controls logging verbosity on `stderr` (e.g. `RUST_LOG=debug`; defaults to `info`).

---

## Hardware Traits & Matching

On Linux, workers automatically populate `vendor / family / uarch / model` attributes for both CPUs and all connected GPUs:

* **CPU:** `cpu.vendor` (`amd`, `intel`, `arm`, ...), `cpu.family` (`x86_64`, `aarch64`, `arm`), `cpu.uarch` (`avx512`, `avx2`, `x86_64`, `sve2`, `sve`, `neon`), `cpu.model` (`x86_64_avx512`, `x86_64_avx2`, ...), `cpu.name`, `cpu.cores`, `cpu.threads`.
* **GPUs (indexed `gpu.0.*`, `gpu.1.*`, ... plus primary `gpu.*`):**
  * AMD KFD GPUs: `amd / rdna|cdna|gcn / rdna4|rdna35|rdna3|rdna2|rdna1|cdna1..4|vega / gfx*`, plus `cu`, `vram_gb`, `unified_mem`, `has_display`, `pci_bus_id`, `drm_render`.
  * NVIDIA GPUs (via `nvidia-smi`): `nvidia / blackwell|hopper|ada|ampere|turing|volta / sm* / sm_*`, plus `vram_gb`, `pci_bus_id`.
  * Intel / other DRM GPUs: `intel / xe / xe2_hpg|xe2_lpg|xe_hpg|xe_lpg|xe_hpc / 0x....`.
* **Auto-populated tags:** Every detected CPU & GPU target is also added to `traits.tags` (e.g. `gfx1201`, `rdna4`, `dgpu`, `gfx1150`, `rdna35`, `apu`, `x86_64_avx512`, `kfd`), so agents can match any connected GPU on multi-GPU hosts via `tags: ["gfx1201"]` regardless of GPU index.

---

## Workspace Layout & Git Sync Workflow

Workers do **not** require repositories to be cloned ahead of time. By default, a worker manages `~/.outpost-worker/`:

```text
~/.outpost-worker/
├── repos/<repo_key>.git/           # Shared bare Git cache (persists across sessions)
├── workspaces/<name>/              # Optional persistent named workspace (opt-in)
└── sessions/<session_id>/          # Isolated per-session dir (cleaned up on end_session / 24h purge)
    ├── scratch/                    # Default initial cwd
    ├── repos/<repo_name>/          # Isolated detached git worktree
    └── logs/                       # Full logs for truncated commands & background tasks
```

1. On the first `git_sync_push`, the local MCP client snapshots `HEAD` + uncommitted edits + non-ignored untracked files via a temporary index (never touching local `HEAD`, staging, or `git status`), streams a compressed bundle to the worker, and checks out an isolated worktree.
2. Subsequent `git_sync_push` calls negotiate cached commits from the shared bare mirror and send only tiny deltas, preserving `.gitignore`d build outputs (`target/`, `build/`, `.venv/`) and unchanged file `mtime`s. If the remote worktree has unsynced edits, Outpost refuses with `DIRTY_WORKTREE` unless `force=true`.
3. `git_sync_pull` streams remote worktree edits back as a binary-capable patch and applies them cleanly into your local working tree for review or committing.

---

## MCP Tools & Hub HTTP API

### MCP Tools (`outpost mcp`)
* **Discovery:** `hub_info`, `list_workers`
* **Sessions:** `start_session` (supports automatic get-or-resume via `caller_id`, OpenCode `_meta["ai.opencode/sessionID"]`, or `OUTPOST_CALLER_ID`), `session_status`, `end_session` (suspends & frees lock by default; `purge=true` deletes workspace)
* **Execution:** `run_command` (stateful `cwd`/`env`, auto-backgrounds after `wait_ms`), `manage_task` (`list` | `status` | `wait` | `send_input` | `kill`), `wait_task` (wait until completion with automatic WebSocket reconnect & offline grace window)
* **Filesystem & Search:** `read_file`, `write_file`, `edit_file`, `list_dir`, `find_files`, `grep`
* **Transfer & Git Sync:** `put_file`, `fetch_file` (inline for fast files, optional `background=true` / `wait_ms` for multi-GiB models), `manage_transfer` (`list` | `status` | `wait` | `cancel` with live progress/ETA & MCP completion notifications), `wait_transfer` (wait until a background transfer finishes), `git_sync_push`, `git_sync_pull`

### Hub HTTP API
* `GET /api/v1/info` — Hub `protocol_version`, `app_version`, uptime, worker/session/queue counts, and `recent_incompatible_peers`.
* `GET /api/v1/workers` — Full worker roster with traits, versions, `update_status`, `epoch`, and active session.
* `GET /api/v1/sessions` — Active and suspended sessions.
* `GET /api/v1/sessions/{id}/tasks` — Live background tasks inside an active session.
* `GET /api/v1/events` — Recent Hub activity ring buffer (`?limit=N`, up to 300).
* `GET /api/v1/events/stream` — Server-Sent Events (SSE) live stream of Hub events (`worker_online`, `worker_offline`, `session_*`, `command`, `task_finished`, `git_sync`, `transfer`, `rpc_error`).
* `POST /api/v1/sessions/{id}/release` — Force `{"action": "suspend"}` or `{"action": "purge"}` (protected by `admin_token` if configured).

---

## Protocol Compatibility

Outpost enforces simple one-way SemVer compatibility on `protocol_version` (currently `1.0.0`):
* Hub and peer must share the same **major** version (`hub.major == peer.major`).
* Hub **minor** version must be `>=` peer minor version (`hub.minor >= peer.minor`).

Always upgrade the Hub first; older Workers and MCP Clients continue working and are flagged as `outdated_compatible` in `outpost status` and `/api/v1/info`.

---

## License

Licensed under the [MIT License](LICENSE).
