mod tui;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use outpost_hub::config::HubConfig;
use outpost_mcp::ClientConfig;
use outpost_protocol::*;
use outpost_worker::config::WorkerConfig;
use std::path::PathBuf;
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(
    name = "outpost",
    version = APP_VERSION,
    about = "Multi-hardware remote development and verification platform for AI agents"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Run the central Outpost Hub server
    Hub {
        #[arg(short, long)]
        config: Option<PathBuf>,
        #[arg(long)]
        listen: Option<String>,
        #[arg(long)]
        data_dir: Option<PathBuf>,
        #[arg(long, env = "OUTPOST_WORKER_TOKEN")]
        worker_token: Option<String>,
        #[arg(long, env = "OUTPOST_CLIENT_TOKEN")]
        client_token: Option<String>,
        #[arg(long, env = "OUTPOST_ADMIN_TOKEN")]
        admin_token: Option<String>,
        #[arg(long)]
        idle_lock_ttl_s: Option<u64>,
        #[arg(long)]
        tls_cert: Option<PathBuf>,
        #[arg(long)]
        tls_key: Option<PathBuf>,
    },
    /// Run an Outpost hardware worker daemon
    Worker {
        #[arg(short, long)]
        config: Option<PathBuf>,
        #[arg(long)]
        id: Option<String>,
        #[arg(long, env = "OUTPOST_HUB_WS_URL")]
        hub: Option<String>,
        #[arg(long, env = "OUTPOST_WORKER_TOKEN")]
        token: Option<String>,
        #[arg(long)]
        data_dir: Option<PathBuf>,
        /// Static trait attributes as key=value (repeatable)
        #[arg(long = "attr")]
        attrs: Vec<String>,
        /// Static trait tags (repeatable)
        #[arg(long = "tag")]
        tags: Vec<String>,
    },
    /// Run the local MCP stdio server for AI agents (Antigravity, OpenCode, etc.)
    Mcp {
        #[arg(short, long)]
        config: Option<PathBuf>,
        #[arg(long, env = "OUTPOST_HUB_WS_URL")]
        hub: Option<String>,
        #[arg(long, env = "OUTPOST_CLIENT_TOKEN")]
        token: Option<String>,
        #[arg(long)]
        client_id: Option<String>,
    },
    /// Query Hub info, workers, and sessions via HTTP API
    Status {
        #[arg(long, default_value = "http://127.0.0.1:8443", env = "OUTPOST_HUB_HTTP_URL")]
        hub: String,
        #[arg(long)]
        json: bool,
    },
    /// Interactive live terminal monitor for workers, sessions, tasks, and events
    Top {
        #[arg(long, default_value = "http://127.0.0.1:8443", env = "OUTPOST_HUB_HTTP_URL")]
        hub: String,
        #[arg(long, env = "OUTPOST_ADMIN_TOKEN")]
        admin_token: Option<String>,
        #[arg(long, default_value_t = 1500)]
        refresh_ms: u64,
    },
    /// Force-suspend or purge a session on the Hub
    Release {
        session_id: String,
        #[arg(long, default_value = "suspend")]
        action: String,
        #[arg(long, default_value = "http://127.0.0.1:8443", env = "OUTPOST_HUB_HTTP_URL")]
        hub: String,
        #[arg(long, env = "OUTPOST_ADMIN_TOKEN")]
        admin_token: Option<String>,
    },
    /// Print locally auto-detected CPU/GPU traits without connecting to a Hub
    Probe {
        #[arg(long)]
        json: bool,
    },
    /// Show binary and protocol SemVer versions
    Version,
}

fn load_toml<T: serde::de::DeserializeOwned + Default>(path: Option<PathBuf>) -> Result<T> {
    if let Some(p) = path {
        let raw = std::fs::read_to_string(&p)
            .with_context(|| format!("failed to read config '{}'", p.display()))?;
        let parsed = toml::from_str(&raw)
            .with_context(|| format!("failed to parse TOML config '{}'", p.display()))?;
        Ok(parsed)
    } else {
        Ok(T::default())
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    // Suppress stderr logs in interactive TUI mode so logs never corrupt the screen
    if !matches!(cli.command, Commands::Top { .. }) {
        // Always write logs to stderr so `outpost mcp` stdout stays strictly clean JSON-RPC
        let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
        tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_writer(std::io::stderr)
            .init();
    }

    match cli.command {
        Commands::Hub {
            config,
            listen,
            data_dir,
            worker_token,
            client_token,
            admin_token,
            idle_lock_ttl_s,
            tls_cert,
            tls_key,
        } => {
            let mut cfg: HubConfig = load_toml(config)?;
            if let Some(v) = listen {
                cfg.listen = v;
            }
            if data_dir.is_some() {
                cfg.data_dir = data_dir;
            }
            if worker_token.is_some() {
                cfg.worker_token = worker_token;
            }
            if client_token.is_some() {
                cfg.client_token = client_token;
            }
            if admin_token.is_some() {
                cfg.admin_token = admin_token;
            }
            if let Some(v) = idle_lock_ttl_s {
                cfg.default_idle_lock_ttl_s = v;
            }
            if tls_cert.is_some() {
                cfg.tls_cert = tls_cert;
            }
            if tls_key.is_some() {
                cfg.tls_key = tls_key;
            }
            outpost_hub::run_hub(cfg).await
        }
        Commands::Worker {
            config,
            id,
            hub,
            token,
            data_dir,
            attrs,
            tags,
        } => {
            let mut cfg: WorkerConfig = load_toml(config)?;
            if let Some(v) = id {
                cfg.worker_id = v;
            }
            if let Some(v) = hub {
                cfg.hub_url = v;
            }
            if token.is_some() {
                cfg.token = token;
            }
            if let Some(v) = data_dir {
                cfg.data_dir = v;
            }
            for kv in attrs {
                if let Some((k, v)) = kv.split_once('=') {
                    cfg.traits
                        .attributes
                        .insert(k.trim().to_string(), v.trim().to_string());
                }
            }
            for t in tags {
                cfg.traits.tags.insert(t);
            }
            outpost_worker::run_worker(cfg).await
        }
        Commands::Mcp {
            config,
            hub,
            token,
            client_id,
        } => {
            let mut cfg: ClientConfig = load_toml(config)?;
            if let Some(v) = hub {
                cfg.hub_url = v;
            }
            if token.is_some() {
                cfg.token = token;
            }
            if let Some(v) = client_id {
                cfg.client_id = v;
            }
            outpost_mcp::run_mcp(cfg).await
        }
        Commands::Status { hub, json } => {
            let base = hub.trim_end_matches('/');
            let client = reqwest::Client::new();
            let info: HubInfo = client
                .get(format!("{base}/api/v1/info"))
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            let workers: ListWorkersResult = client
                .get(format!("{base}/api/v1/workers"))
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            let sessions_val: serde_json::Value = client
                .get(format!("{base}/api/v1/sessions"))
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;

            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "info": info,
                        "workers": workers.workers,
                        "sessions": sessions_val.get("sessions").cloned().unwrap_or_default(),
                    }))?
                );
            } else {
                println!(
                    "Outpost Hub  app={}  protocol={}  uptime={}s",
                    info.app_version, info.protocol_version, info.uptime_seconds
                );
                println!(
                    "Workers: {} idle, {} busy, {} offline ({} outdated)",
                    info.workers_online_idle,
                    info.workers_online_busy,
                    info.workers_offline,
                    info.workers_outdated
                );
                println!(
                    "Sessions: {} active, {} suspended, {} queued\n",
                    info.sessions_active, info.sessions_suspended, info.sessions_queued
                );
                if !workers.workers.is_empty() {
                    println!("WORKERS:");
                    for w in &workers.workers {
                        println!(
                            "  - {:<20} status={:?}  app={}  proto={}  update={:?}  epoch={}  session={}",
                            w.worker_id,
                            w.status,
                            w.app_version,
                            w.protocol_version,
                            w.update_status,
                            w.epoch,
                            w.current_session_id.as_deref().unwrap_or("-")
                        );
                        print_traits_summary("      ", &w.traits);
                    }
                }
                if !info.recent_incompatible_peers.is_empty() {
                    println!("\nRECENT INCOMPATIBLE PEER ATTEMPTS:");
                    for rec in &info.recent_incompatible_peers {
                        println!(
                            "  - {}  peer={} ({:?})  proto={}  app={}  reason={}",
                            rec.timestamp,
                            rec.peer_id,
                            rec.role,
                            rec.protocol_version,
                            rec.app_version,
                            rec.reason
                        );
                    }
                }
            }
            Ok(())
        }
        Commands::Top {
            hub,
            admin_token,
            refresh_ms,
        } => tui::run_tui(hub, admin_token, refresh_ms).await,
        Commands::Release {
            session_id,
            action,
            hub,
            admin_token,
        } => {
            let base = hub.trim_end_matches('/');
            let client = reqwest::Client::new();
            let mut req = client
                .post(format!("{base}/api/v1/sessions/{session_id}/release"))
                .json(&ReleaseSessionParams { action });
            if let Some(tok) = admin_token {
                req = req.bearer_auth(tok);
            }
            let resp = req.send().await?;
            let status = resp.status();
            let text = resp.text().await?;
            println!("{status}: {text}");
            Ok(())
        }
        Commands::Probe { json } => {
            let traits = outpost_worker::platform::detect_traits();
            if json {
                println!("{}", serde_json::to_string_pretty(&traits)?);
            } else {
                println!("Detected local hardware traits:");
                print_traits_summary("  ", &traits);
            }
            Ok(())
        }
        Commands::Version => {
            println!("outpost {} (protocol {})", APP_VERSION, PROTOCOL_VERSION);
            Ok(())
        }
    }
}

fn print_traits_summary(indent: &str, traits: &Traits) {
    let a = &traits.attributes;
    let os = a.get("os").map(String::as_str).unwrap_or("?");
    let arch = a.get("arch").map(String::as_str).unwrap_or("?");
    let ram = a.get("ram_gb").map(|s| format!("{s} GiB")).unwrap_or_else(|| "?".into());

    let cpu_tuple = format!(
        "{}/{}/{}/{}",
        a.get("cpu.vendor").map(String::as_str).unwrap_or("?"),
        a.get("cpu.family").map(String::as_str).unwrap_or("?"),
        a.get("cpu.uarch").map(String::as_str).unwrap_or("?"),
        a.get("cpu.model").map(String::as_str).unwrap_or("?"),
    );
    let cpu_cores = a.get("cpu.cores").map(String::as_str).unwrap_or("?");
    let cpu_name = a
        .get("cpu.name")
        .map(|s| format!(" ({s})"))
        .unwrap_or_default();
    println!(
        "{indent}host: {os}/{arch}  ram={ram}  cpu={cpu_tuple} [{cpu_cores}c]{cpu_name}"
    );

    let gpu_count: usize = a
        .get("gpu.count")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    for i in 0..gpu_count {
        let p = format!("gpu.{i}");
        let g_tuple = format!(
            "{}/{}/{}/{}",
            a.get(&format!("{p}.vendor")).map(String::as_str).unwrap_or("?"),
            a.get(&format!("{p}.family")).map(String::as_str).unwrap_or("?"),
            a.get(&format!("{p}.uarch")).map(String::as_str).unwrap_or("?"),
            a.get(&format!("{p}.model")).map(String::as_str).unwrap_or("?"),
        );
        let cu = a
            .get(&format!("{p}.cu"))
            .map(|c| format!(" {c}CU"))
            .unwrap_or_default();
        let vram = a
            .get(&format!("{p}.vram_gb"))
            .map(|v| format!(" {v}GiB"))
            .unwrap_or_default();
        let gname = a
            .get(&format!("{p}.name"))
            .map(|s| format!(" ({s})"))
            .unwrap_or_default();
        println!("{indent}gpu.{i}: {g_tuple}{cu}{vram}{gname}");
    }

    if !traits.tags.is_empty() {
        let tags: Vec<&str> = traits.tags.iter().map(String::as_str).collect();
        println!("{indent}tags: [{}]", tags.join(", "));
    }
}
