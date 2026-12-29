pub mod config;
pub mod git_local;
pub mod hub_client;
pub mod mcp;

pub use config::ClientConfig;
pub use hub_client::HubClient;

use anyhow::Result;

pub async fn run_mcp(config: ClientConfig) -> Result<()> {
    let client = HubClient::new(config);
    mcp::serve_stdio(client).await
}
