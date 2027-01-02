use serde::{Deserialize, Serialize};
use std::path::PathBuf;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HubConfig {
    #[serde(default = "default_listen")]
    pub listen: String,
    #[serde(default = "default_data_dir")]
    pub data_dir: Option<PathBuf>,
    #[serde(default)]
    pub tls_cert: Option<PathBuf>,
    #[serde(default)]
    pub tls_key: Option<PathBuf>,
    #[serde(default)]
    pub worker_token: Option<String>,
    #[serde(default)]
    pub client_token: Option<String>,
    #[serde(default)]
    pub admin_token: Option<String>,
    #[serde(default = "default_heartbeat_interval_ms")]
    pub heartbeat_interval_ms: u64,
    #[serde(default = "default_idle_lock_ttl_s")]
    pub default_idle_lock_ttl_s: u64,
    #[serde(default = "default_purge_ttl_s")]
    pub default_purge_ttl_s: u64,
    #[serde(default = "default_disconnect_grace_s")]
    pub disconnect_grace_s: u64,
    #[serde(default = "default_wait_timeout_ms")]
    pub default_wait_timeout_ms: u64,
    #[serde(default = "default_max_incompatible_history")]
    pub max_incompatible_history: usize,
}

fn default_listen() -> String {
    "127.0.0.1:8443".to_string()
}
fn default_data_dir() -> Option<PathBuf> {
    if let Ok(home) = std::env::var("HOME") {
        Some(PathBuf::from(home).join(".outpost-hub"))
    } else {
        Some(PathBuf::from("./outpost-hub-data"))
    }
}
fn default_heartbeat_interval_ms() -> u64 {
    15_000
}
fn default_idle_lock_ttl_s() -> u64 {
    300
}
fn default_purge_ttl_s() -> u64 {
    86_400
}
fn default_disconnect_grace_s() -> u64 {
    60
}
fn default_wait_timeout_ms() -> u64 {
    30_000
}
fn default_max_incompatible_history() -> usize {
    50
}

impl Default for HubConfig {
    fn default() -> Self {
        Self {
            listen: default_listen(),
            data_dir: default_data_dir(),
            tls_cert: None,
            tls_key: None,
            worker_token: None,
            client_token: None,
            admin_token: None,
            heartbeat_interval_ms: default_heartbeat_interval_ms(),
            default_idle_lock_ttl_s: default_idle_lock_ttl_s(),
            default_purge_ttl_s: default_purge_ttl_s(),
            disconnect_grace_s: default_disconnect_grace_s(),
            default_wait_timeout_ms: default_wait_timeout_ms(),
            max_incompatible_history: default_max_incompatible_history(),
        }
    }
}
