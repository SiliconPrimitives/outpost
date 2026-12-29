use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientConfig {
    #[serde(default = "default_hub_url")]
    pub hub_url: String,
    #[serde(default)]
    pub token: Option<String>,
    #[serde(default = "default_client_id")]
    pub client_id: String,
}

fn default_hub_url() -> String {
    "ws://127.0.0.1:8443/ws/client".to_string()
}

fn default_client_id() -> String {
    let host = hostname::get()
        .ok()
        .and_then(|h| h.into_string().ok())
        .unwrap_or_else(|| "mcp-client".to_string());
    format!("mcp-{host}-{}", std::process::id())
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            hub_url: default_hub_url(),
            token: None,
            client_id: default_client_id(),
        }
    }
}
