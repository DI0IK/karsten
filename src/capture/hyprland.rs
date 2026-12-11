use anyhow::{Context, Result, bail};
use tokio::process::Command;
use tracing::{info, warn};

use crate::capture::{CaptureSession, CompositorBackend, portal};
use crate::types::{CaptureMode, CropRect};

const HEADLESS_OUTPUT_NAME: &str = "karsten-ext";

pub struct HyprlandBackend;

#[async_trait::async_trait]
impl CompositorBackend for HyprlandBackend {
    fn name(&self) -> &'static str {
        "Hyprland"
    }

    fn supports_extend(&self) -> bool {
        true
    }

    fn supports_region(&self) -> bool {
        true
    }

    async fn start_capture(&self, mode: &CaptureMode) -> Result<CaptureSession> {
        match mode {
            CaptureMode::Mirror => {
                let ps = portal::open_portal_screencast(true).await?;
                Ok(CaptureSession::new(ps.fd, ps.node_id, None, Some(ps.keep_alive)))
            }
            CaptureMode::Extend { width, height, fps } => {
                info!("Creating Hyprland headless output {HEADLESS_OUTPUT_NAME} ({width}x{height}@{fps})");
                let status = Command::new("hyprctl")
                    .args(["output", "create", "headless", HEADLESS_OUTPUT_NAME])
                    .status()
                    .await
                    .context("Failed to execute hyprctl output create")?;
                if !status.success() {
                    bail!("hyprctl output create headless failed");
                }

                let mon_spec = format!("{HEADLESS_OUTPUT_NAME},{width}x{height}@{fps},auto,1");
                let _ = Command::new("hyprctl")
                    .args(["keyword", "monitor", &mon_spec])
                    .status()
                    .await;

                // Small delay so xdg-desktop-portal-hyprland sees the new output
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;

                let res = portal::open_portal_screencast(false).await;
                let ps = match res {
                    Ok(v) => v,
                    Err(e) => {
                        let _ = Command::new("hyprctl")
                            .args(["output", "remove", HEADLESS_OUTPUT_NAME])
                            .status()
                            .await;
                        return Err(e);
                    }
                };

                let keep_alive = ps.keep_alive;
                let cleanup = Box::new(move || {
                    keep_alive();
                    let _ = std::process::Command::new("hyprctl")
                        .args(["output", "remove", HEADLESS_OUTPUT_NAME])
                        .status();
                });

                Ok(CaptureSession::new(ps.fd, ps.node_id, None, Some(cleanup)))
            }
            CaptureMode::Region => {
                let out = Command::new("slurp")
                    .args(["-f", "%x %y %w %h"])
                    .output()
                    .await
                    .context("Failed to run slurp for region selection")?;
                if !out.status.success() {
                    bail!("Region selection cancelled");
                }
                let raw = String::from_utf8_lossy(&out.stdout);
                let parts: Vec<u32> = raw
                    .split_whitespace()
                    .filter_map(|s| s.parse().ok())
                    .collect();
                if parts.len() != 4 {
                    warn!("Unexpected slurp output: {raw}");
                    bail!("Invalid region from slurp");
                }
                let crop = CropRect {
                    x: parts[0],
                    y: parts[1],
                    width: parts[2].max(16),
                    height: parts[3].max(16),
                };

                let ps = portal::open_portal_screencast(false).await?;
                Ok(CaptureSession::new(
                    ps.fd,
                    ps.node_id,
                    Some(crop),
                    Some(ps.keep_alive),
                ))
            }
        }
    }
}
