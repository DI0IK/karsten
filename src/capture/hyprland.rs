use anyhow::{Context, Result, bail};
use tokio::process::Command;
use tracing::{info, warn};

use crate::capture::{CaptureSession, CompositorBackend, portal};
use crate::types::{CaptureMode, CropRect};

pub const HEADLESS_OUTPUT_NAME: &str = "karsten-ext";
pub const UIBC_TOUCH_DEVICE_NAME: &str = "karsten-uibc-touch";

fn format_extend_monitor_spec(width: u32, height: u32, fps: u32) -> String {
    format!("{HEADLESS_OUTPUT_NAME},{width}x{height}@{fps},auto-right,1")
}

fn format_hl_monitor_eval(width: u32, height: u32, fps: u32) -> String {
    format!(
        "hl.monitor({{ output = \"{HEADLESS_OUTPUT_NAME}\", mode = \"{width}x{height}@{fps}\", position = \"auto-right\", scale = 1 }})"
    )
}

fn format_hl_device_output_eval(device_name: &str, output_name: &str) -> String {
    format!("hl.device({{ name = \"{device_name}\", output = \"{output_name}\" }})")
}

/// Bind the virtual UIBC touchscreen device to a specific Hyprland output (or `"[[Auto]]"`).
pub async fn bind_touch_device_to_output(output_name: &str) {
    if std::env::var_os("HYPRLAND_INSTANCE_SIGNATURE").is_none() {
        return;
    }
    let eval_expr = format_hl_device_output_eval(UIBC_TOUCH_DEVICE_NAME, output_name);
    let eval_ok = Command::new("hyprctl")
        .args(["eval", &eval_expr])
        .status()
        .await
        .map(|s| s.success())
        .unwrap_or(false);

    if !eval_ok {
        let key = format!("device[{UIBC_TOUCH_DEVICE_NAME}]:output");
        let _ = Command::new("hyprctl")
            .args(["keyword", &key, output_name])
            .status()
            .await;
    }
}

fn remove_headless_output_sync() {
    let _ = std::process::Command::new("hyprctl")
        .args(["output", "remove", HEADLESS_OUTPUT_NAME])
        .status();
}

/// Ensures `karsten-ext` is removed if `start_capture` fails or is cancelled mid-await.
struct HeadlessOutputGuard {
    active: bool,
}

impl HeadlessOutputGuard {
    fn disarm(mut self) {
        self.active = false;
    }
}

impl Drop for HeadlessOutputGuard {
    fn drop(&mut self) {
        if self.active {
            remove_headless_output_sync();
        }
    }
}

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
                // Clean up any stale headless output left behind by a prior crash.
                let _ = Command::new("hyprctl")
                    .args(["output", "remove", HEADLESS_OUTPUT_NAME])
                    .status()
                    .await;

                info!("Creating Hyprland headless output {HEADLESS_OUTPUT_NAME} ({width}x{height}@{fps})");
                let status = Command::new("hyprctl")
                    .args(["output", "create", "headless", HEADLESS_OUTPUT_NAME])
                    .status()
                    .await
                    .context("Failed to execute hyprctl output create")?;
                if !status.success() {
                    bail!("hyprctl output create headless failed");
                }
                let guard = HeadlessOutputGuard { active: true };

                let eval_expr = format_hl_monitor_eval(*width, *height, *fps);
                let eval_ok = Command::new("hyprctl")
                    .args(["eval", &eval_expr])
                    .status()
                    .await
                    .map(|s| s.success())
                    .unwrap_or(false);

                if !eval_ok {
                    let mon_spec = format_extend_monitor_spec(*width, *height, *fps);
                    let _ = Command::new("hyprctl")
                        .args(["keyword", "monitor", &mon_spec])
                        .status()
                        .await;
                }

                // Small delay so xdg-desktop-portal-hyprland sees the new output
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;

                let ps = portal::open_portal_screencast(false).await?;
                guard.disarm();

                let keep_alive = ps.keep_alive;
                let cleanup = Box::new(move || {
                    keep_alive();
                    remove_headless_output_sync();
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extend_monitor_uses_auto_right_placement() {
        assert_eq!(
            format_extend_monitor_spec(1920, 1080, 60),
            "karsten-ext,1920x1080@60,auto-right,1"
        );
        assert_eq!(
            format_hl_monitor_eval(1920, 1080, 60),
            "hl.monitor({ output = \"karsten-ext\", mode = \"1920x1080@60\", position = \"auto-right\", scale = 1 })"
        );
        assert_eq!(
            format_hl_device_output_eval("karsten-uibc-touch", "karsten-ext"),
            "hl.device({ name = \"karsten-uibc-touch\", output = \"karsten-ext\" })"
        );
    }
}
