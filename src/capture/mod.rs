pub mod hyprland;
pub mod portal;
pub mod pw_audio;
pub mod pw_capture;

use std::os::fd::OwnedFd;

use anyhow::Result;
use async_trait::async_trait;

use crate::types::{CaptureMode, CropRect};

/// Handle to an active screen capture session.
/// Dropping or calling `cleanup()` tears down any virtual monitor created for Extend mode.
pub struct CaptureSession {
    pub pipewire_fd: OwnedFd,
    pub node_id: u32,
    pub crop: Option<CropRect>,
    cleanup_fn: Option<Box<dyn FnOnce() + Send>>,
}

impl CaptureSession {
    pub fn new(
        pipewire_fd: OwnedFd,
        node_id: u32,
        crop: Option<CropRect>,
        cleanup_fn: Option<Box<dyn FnOnce() + Send>>,
    ) -> Self {
        Self {
            pipewire_fd,
            node_id,
            crop,
            cleanup_fn,
        }
    }

    pub fn cleanup(mut self) {
        if let Some(f) = self.cleanup_fn.take() {
            f();
        }
    }
}

impl Drop for CaptureSession {
    fn drop(&mut self) {
        if let Some(f) = self.cleanup_fn.take() {
            f();
        }
    }
}

/// Extensible compositor/desktop-environment backend trait.
/// Implement this trait to add native Extend / Region support for Sway, Niri, KDE, etc.
#[async_trait]
pub trait CompositorBackend: Send + Sync {
    fn name(&self) -> &'static str;
    fn supports_extend(&self) -> bool;
    fn supports_region(&self) -> bool;

    async fn start_capture(&self, mode: &CaptureMode) -> Result<CaptureSession>;
}

/// Auto-detect the active Wayland compositor / desktop environment.
pub fn detect_compositor() -> Box<dyn CompositorBackend> {
    if std::env::var_os("HYPRLAND_INSTANCE_SIGNATURE").is_some() {
        Box::new(hyprland::HyprlandBackend)
    } else {
        Box::new(portal::GenericPortalBackend)
    }
}
