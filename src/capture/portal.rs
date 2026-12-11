use anyhow::{Context, Result, bail};
use ashpd::desktop::PersistMode;
use ashpd::desktop::screencast::{CursorMode, Screencast, SourceType};
use std::os::fd::OwnedFd;

pub struct PortalStream {
    pub fd: OwnedFd,
    pub node_id: u32,
    pub keep_alive: Box<dyn FnOnce() + Send>,
}

/// Open a PipeWire ScreenCast stream via xdg-desktop-portal (works across Hyprland, GNOME, KDE, Sway, etc.).
pub async fn open_portal_screencast(allow_windows: bool) -> Result<PortalStream> {
    let proxy = Screencast::new()
        .await
        .context("Failed to connect to org.freedesktop.portal.ScreenCast")?;

    let session = proxy
        .create_session()
        .await
        .context("Failed to create portal ScreenCast session")?;

    let sources = if allow_windows {
        SourceType::Monitor | SourceType::Window
    } else {
        SourceType::Monitor.into()
    };

    proxy
        .select_sources(
            &session,
            CursorMode::Embedded,
            sources,
            false,
            None,
            PersistMode::DoNot,
        )
        .await
        .context("Failed to select ScreenCast sources")?;

    let response = proxy
        .start(&session, None)
        .await
        .context("Failed to start ScreenCast session")?
        .response()
        .context("Portal ScreenCast cancelled by user")?;

    let stream = response
        .streams()
        .first()
        .context("Portal ScreenCast returned no streams")?;
    let node_id = stream.pipe_wire_node_id();
    let fd = proxy
        .open_pipe_wire_remote(&session)
        .await
        .context("Failed to open PipeWire remote FD")?;

    // Keep the portal session & proxy alive until CaptureSession is dropped
    let keep_alive = Box::new(move || {
        drop(session);
        drop(proxy);
    });

    Ok(PortalStream {
        fd,
        node_id,
        keep_alive,
    })
}

pub struct GenericPortalBackend;

#[async_trait::async_trait]
impl super::CompositorBackend for GenericPortalBackend {
    fn name(&self) -> &'static str {
        "xdg-desktop-portal"
    }

    fn supports_extend(&self) -> bool {
        false
    }

    fn supports_region(&self) -> bool {
        false
    }

    async fn start_capture(&self, mode: &crate::types::CaptureMode) -> Result<super::CaptureSession> {
        match mode {
            crate::types::CaptureMode::Mirror => {
                let ps = open_portal_screencast(true).await?;
                Ok(super::CaptureSession::new(
                    ps.fd,
                    ps.node_id,
                    None,
                    Some(ps.keep_alive),
                ))
            }
            crate::types::CaptureMode::Extend { .. } => {
                bail!("Extend mode is not implemented for generic xdg-desktop-portal (supported on Hyprland)")
            }
            crate::types::CaptureMode::Region => {
                bail!("Region mode is not implemented for generic xdg-desktop-portal (supported on Hyprland)")
            }
        }
    }
}
