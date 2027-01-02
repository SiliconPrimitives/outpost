pub mod config;
pub mod http;
pub mod state;
pub mod ws;

use anyhow::{Context, Result};
use axum::{
    Router,
    routing::{get, post},
};
use config::HubConfig;
use state::HubState;
use std::fs::File;
use std::io::BufReader;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tracing::{info, warn};

pub fn build_router(state: Arc<HubState>) -> Router {
    Router::new()
        .route("/ws/worker", get(ws::ws_worker_handler))
        .route("/ws/client", get(ws::ws_client_handler))
        .route("/api/v1/info", get(http::get_info))
        .route("/api/v1/workers", get(http::get_workers))
        .route("/api/v1/sessions", get(http::get_sessions))
        .route("/api/v1/sessions/{id}/tasks", get(http::get_session_tasks))
        .route(
            "/api/v1/sessions/{id}/release",
            post(http::post_release_session),
        )
        .route("/api/v1/events", get(http::get_events))
        .route("/api/v1/events/stream", get(http::get_events_stream))
        .with_state(state)
}

pub fn spawn_reaper(state: Arc<HubState>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(5));
        loop {
            interval.tick().await;
            state.reaper_tick().await;
        }
    })
}

pub async fn run_hub(config: HubConfig) -> Result<()> {
    if config.worker_token.is_none() || config.client_token.is_none() {
        warn!("running Hub without worker_token/client_token auth — only use on a trusted network");
    }
    let listen: SocketAddr = config
        .listen
        .parse()
        .with_context(|| format!("invalid listen address '{}'", config.listen))?;
    let listener = TcpListener::bind(listen).await?;
    let state = HubState::new(config.clone());
    serve_with_state(listener, state).await
}

pub async fn serve_with_state(listener: TcpListener, state: Arc<HubState>) -> Result<()> {
    let addr = listener.local_addr()?;
    let _reaper = spawn_reaper(state.clone());
    let app = build_router(state.clone());

    if let (Some(cert_path), Some(key_path)) = (&state.config.tls_cert, &state.config.tls_key) {
        let certs: Vec<_> = rustls_pemfile::certs(&mut BufReader::new(
            File::open(cert_path).with_context(|| format!("open TLS cert {:?}", cert_path))?,
        ))
        .collect::<std::result::Result<_, _>>()?;
        let key = rustls_pemfile::private_key(&mut BufReader::new(
            File::open(key_path).with_context(|| format!("open TLS key {:?}", key_path))?,
        ))?
        .context("no private key found in tls_key file")?;

        let tls_config = rustls::ServerConfig::builder_with_provider(
            Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
        )
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(certs, key)?;
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(tls_config));
        info!(%addr, protocol = outpost_protocol::PROTOCOL_VERSION, app = outpost_protocol::APP_VERSION, "outpost hub listening (TLS)");

        loop {
            let (tcp_stream, _) = listener.accept().await?;
            let _ = tcp_stream.set_nodelay(true);
            let acceptor = acceptor.clone();
            let app = app.clone();
            tokio::spawn(async move {
                if let Ok(tls_stream) = acceptor.accept(tcp_stream).await {
                    let io = hyper_util::rt::TokioIo::new(tls_stream);
                    let service = hyper_util::service::TowerToHyperService::new(app);
                    let _ = hyper_util::server::conn::auto::Builder::new(
                        hyper_util::rt::TokioExecutor::new(),
                    )
                    .serve_connection_with_upgrades(io, service)
                    .await;
                }
            });
        }
    } else {
        info!(%addr, protocol = outpost_protocol::PROTOCOL_VERSION, app = outpost_protocol::APP_VERSION, "outpost hub listening");
        axum::serve(listener, app).await?;
        Ok(())
    }
}
