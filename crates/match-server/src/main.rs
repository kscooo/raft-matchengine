use std::path::PathBuf;

use anyhow::{Context, Result};
use clap::Parser;
use match_raft::NodeId;
use tracing_subscriber::EnvFilter;

#[cfg(not(target_os = "macos"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[derive(Parser)]
#[command(name = "match-server", about = "Run one node of the matching cluster")]
struct Args {
    config: PathBuf,
    #[arg(long)]
    node_id: NodeId,
}

#[tokio::main]
async fn main() -> Result<()> {
    let filter = EnvFilter::try_from_default_env();
    let filter = filter.unwrap_or_else(|_| EnvFilter::new("warn,match_server=info"));
    tracing_subscriber::fmt().with_env_filter(filter).init();
    let Args { config, node_id } = Args::parse();
    let path = config.display();
    let text = std::fs::read_to_string(&config).with_context(|| format!("cannot read {path}"))?;
    let config = toml::from_str(&text).with_context(|| format!("invalid config {path}"))?;
    match_server::run(config, node_id).await
}
