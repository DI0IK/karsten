use std::sync::Arc;

use anyhow::Result;
use tokio::signal::unix::{SignalKind, signal};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let daemon = karsten::daemon::Daemon::new().await?;
    let shutdown_daemon = Arc::clone(&daemon);

    let mut sigterm = signal(SignalKind::terminate())?;
    tokio::select! {
        res = daemon.run_server() => {
            shutdown_daemon.shutdown().await;
            res
        }
        _ = tokio::signal::ctrl_c() => {
            shutdown_daemon.shutdown().await;
            Ok(())
        }
        _ = sigterm.recv() => {
            shutdown_daemon.shutdown().await;
            Ok(())
        }
    }
}
