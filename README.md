# Outpost

Multi-hardware remote development and verification platform for AI coding agents via MCP.

See [SPEC.md](SPEC.md) for the full v1 architecture and protocol specification.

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
  --tag gpu
```

### 3. Check Fleet Status
```bash
cargo run --release -- status --hub http://<hub-host>:8443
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
