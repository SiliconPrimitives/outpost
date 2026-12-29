# Outpost

Multi-hardware remote development and verification platform for AI coding agents via MCP.

See [SPEC.md](SPEC.md) for the full v1 architecture and protocol specification.

## Quickstart

### 1. Build
```bash
cargo build --release
```

### 2. Start the Hub
```bash
cargo run -- hub --listen 0.0.0.0:8443
```

### 3. Start one or more Workers (on your PCs, laptops, ARM SBCs)
```bash
cargo run -- worker \
  --id linux-gpu-01 \
  --hub ws://<hub-host>:8443/ws/worker \
  --attr board=desktop \
  --tag gpu
```

### 4. Check Fleet Status
```bash
cargo run -- status --hub http://<hub-host>:8443
```

### 5. Register the MCP Server with Antigravity (`agy`)
```bash
agy mcp add outpost -- /path/to/outpost/target/release/outpost mcp --hub ws://<hub-host>:8443/ws/client
```
