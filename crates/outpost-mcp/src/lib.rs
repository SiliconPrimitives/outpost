pub mod config;
pub mod git_local;
pub mod hub_client;
pub mod mcp;
pub mod transfers;

pub use config::ClientConfig;
pub use hub_client::HubClient;
pub use transfers::TransferManager;

use anyhow::Result;

pub async fn run_mcp(config: ClientConfig) -> Result<()> {
    let client = HubClient::new(config);
    mcp::serve_stdio(client).await
}
