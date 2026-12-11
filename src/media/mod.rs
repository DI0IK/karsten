pub mod encoder;
pub mod ts_rtp;

use std::os::fd::OwnedFd;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;

use anyhow::{Context, Result};
use nix_dup_fd::dup_owned_fd;
use tokio::sync::mpsc;
use tracing::{debug, warn};

use crate::capture::CaptureSession;
use crate::capture::pw_capture::PipeWireCapture;
use crate::protocol::{MediaControl, MediaTarget};

pub struct ActivePipeline {
    pub encoder_name: String,
    force_idr: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
    encode_thread: Option<JoinHandle<()>>,
    pw_capture: Option<PipeWireCapture>,
    _capture: CaptureSession,
}

impl ActivePipeline {
    pub fn force_keyframe(&self) {
        self.force_idr.store(true, Ordering::Release);
    }

    pub fn stop(mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(t) = self.encode_thread.take() {
            let _ = t.join();
        }
        if let Some(pw) = self.pw_capture.take() {
            pw.stop();
        }
        self._capture.cleanup();
    }
}

pub fn start_pipeline(
    capture: CaptureSession,
    target: MediaTarget,
    mut ctrl_rx: mpsc::UnboundedReceiver<MediaControl>,
) -> Result<ActivePipeline> {
    let MediaTarget::RtpUdp {
        peer_ip,
        rtp_port,
        width,
        height,
        fps,
        audio: _,
    } = target;

    let pw_fd: OwnedFd = dup_owned_fd(&capture.pipewire_fd)?;
    let pw_capture = PipeWireCapture::start(pw_fd, capture.node_id)
        .context("Failed to start PipeWire capture")?;
    let latest_frame = Arc::clone(&pw_capture.latest_frame);
    let crop = capture.crop;

    let force_idr = Arc::new(AtomicBool::new(true));
    let stop = Arc::new(AtomicBool::new(false));
    let (enc_name_tx, enc_name_rx) = std::sync::mpsc::channel();

    let force_idr_enc = Arc::clone(&force_idr);
    let stop_enc = Arc::clone(&stop);
    let encode_thread = std::thread::Builder::new()
        .name("karsten-enc".into())
        .spawn(move || {
            encoder::run_encode_loop(
                latest_frame,
                crop,
                peer_ip.to_string(),
                rtp_port,
                width,
                height,
                fps,
                force_idr_enc,
                stop_enc,
                enc_name_tx,
            );
        })
        .context("Failed to spawn encoder thread")?;

    let encoder_name = enc_name_rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .unwrap_or_else(|_| "ffmpeg".into());

    let force_idr_ctrl = Arc::clone(&force_idr);
    let stop_ctrl = Arc::clone(&stop);
    tokio::spawn(async move {
        while let Some(cmd) = ctrl_rx.recv().await {
            match cmd {
                MediaControl::ForceKeyframe => {
                    debug!("Flagging IDR keyframe for encoder");
                    force_idr_ctrl.store(true, Ordering::Release);
                }
                MediaControl::Stop => {
                    warn!("Received stop from RTSP control loop");
                    stop_ctrl.store(true, Ordering::Release);
                    break;
                }
            }
        }
    });

    Ok(ActivePipeline {
        encoder_name,
        force_idr,
        stop,
        encode_thread: Some(encode_thread),
        pw_capture: Some(pw_capture),
        _capture: capture,
    })
}

mod nix_dup_fd {
    use std::os::fd::{AsFd, OwnedFd};
    use anyhow::Result;

    pub fn dup_owned_fd(fd: &OwnedFd) -> Result<OwnedFd> {
        Ok(fd.as_fd().try_clone_to_owned()?)
    }
}
