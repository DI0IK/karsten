use anyhow::Result;
use clap::Parser;

#[tokio::main]
async fn main() -> Result<()> {
    let cli = karsten::cli::Cli::parse();
    karsten::cli::run_cli(cli).await
}
