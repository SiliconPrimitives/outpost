use outpost_protocol::Traits;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::PathBuf;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerConfig {
    #[serde(default = "default_worker_id")]
    pub worker_id: String,
    #[serde(default = "default_hub_url")]
    pub hub_url: String,
    #[serde(default)]
    pub token: Option<String>,
    #[serde(default = "default_data_dir")]
    pub data_dir: PathBuf,
    #[serde(default)]
    pub traits: Traits,
    #[serde(default)]
    pub default_env: BTreeMap<String, String>,
    #[serde(default)]
    pub allowed_roots: Vec<PathBuf>,
    #[serde(default = "default_max_transfer_bytes")]
    pub max_transfer_bytes: u64,
}

fn default_worker_id() -> String {
    hostname::get()
        .ok()
        .and_then(|h| h.into_string().ok())
        .unwrap_or_else(|| "outpost-worker".to_string())
}

fn default_hub_url() -> String {
    "ws://127.0.0.1:8443/ws/worker".to_string()
}

fn default_data_dir() -> PathBuf {
    if let Ok(home) = std::env::var("HOME") {
        PathBuf::from(home).join(".outpost-worker")
    } else {
        PathBuf::from("./outpost-data")
    }
}

/// Default max transfer size: 0 means unlimited (supports multi-GiB LLM models).
fn default_max_transfer_bytes() -> u64 {
    0
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            worker_id: default_worker_id(),
            hub_url: default_hub_url(),
            token: None,
            data_dir: default_data_dir(),
            traits: Traits::default(),
            default_env: BTreeMap::new(),
            allowed_roots: Vec::new(),
            max_transfer_bytes: default_max_transfer_bytes(),
        }
    }
}
