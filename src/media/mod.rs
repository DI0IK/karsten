pub mod audio_ring;
pub mod encoder;
pub mod fmp4_http;
pub mod fmp4_muxer;
pub mod ts_rtp;
pub mod ts_rtp_recv;

use std::os::fd::OwnedFd;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;

use anyhow::{Context, Result};
use nix_dup_fd::dup_owned_fd;
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, warn};

use crate::capture::CaptureSession;
use crate::capture::pw_audio::PipeWireAudioCapture;
use crate::capture::pw_capture::PipeWireCapture;
use crate::media::encoder::EncodeTarget;
use crate::media::fmp4_http::{Fmp4Broadcaster, spawn_http_server};
use crate::protocol::{MediaControl, MediaTarget};

pub struct ActivePipeline {
    pub encoder_name: String,
    force_idr: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
    http_stop_tx: Option<oneshot::Sender<()>>,
    encode_thread: Option<JoinHandle<()>>,
    pw_capture: Option<PipeWireCapture>,
    pw_audio: Option<PipeWireAudioCapture>,
    _capture: CaptureSession,
}

impl ActivePipeline {
    pub fn force_keyframe(&self) {
        self.force_idr.store(true, Ordering::Release);
    }

    pub fn stop(mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(tx) = self.http_stop_tx.take() {
            let _ = tx.send(());
        }
        if let Some(t) = self.encode_thread.take() {
            let _ = t.join();
        }
        if let Some(pw) = self.pw_capture.take() {
            pw.stop();
        }
        if let Some(pa) = self.pw_audio.take() {
            pa.stop();
        }
        self._capture.cleanup();
    }
}

pub fn start_pipeline(
    capture: CaptureSession,
    target: MediaTarget,
    mut ctrl_rx: mpsc::UnboundedReceiver<MediaControl>,
) -> Result<ActivePipeline> {
    let (width, height, fps, audio, encode_target, http_stop_tx) = match target {
        MediaTarget::RtpUdp {
            peer_ip,
            rtp_port,
            width,
            height,
            fps,
            audio,
        } => (
            width,
            height,
            fps,
            audio,
            EncodeTarget::RtpUdp {
                peer_ip: peer_ip.to_string(),
                rtp_port,
            },
            None,
        ),
        MediaTarget::HttpFmp4 {
            stream_path,
            width,
            height,
            fps,
            audio,
            ready_tx,
        } => {
            let broadcaster = Fmp4Broadcaster::new();
            let (stop_tx, stop_rx) = oneshot::channel();
            spawn_http_server(stream_path, broadcaster.clone(), ready_tx, stop_rx);
            (
                width,
                height,
                fps,
                audio,
                EncodeTarget::HttpFmp4 { broadcaster },
                Some(stop_tx),
            )
        }
        MediaTarget::AirPlayMirror {
            frame_tx,
            width,
            height,
            fps,
            audio,
        } => (
            width,
            height,
            fps,
            audio,
            EncodeTarget::AirPlayMirror { frame_tx },
            None,
        ),
    };

    let pw_fd: OwnedFd = dup_owned_fd(&capture.pipewire_fd)?;
    let pw_capture = PipeWireCapture::start(pw_fd, capture.node_id)
        .context("Failed to start PipeWire capture")?;
    let latest_frame = Arc::clone(&pw_capture.latest_frame);
    let crop = capture.crop;

    let mut pw_audio = if audio {
        match PipeWireAudioCapture::start() {
            Ok(pa) => Some(pa),
            Err(e) => {
                warn!("PipeWire audio capture unavailable ({e:#}), continuing video-only");
                None
            }
        }
    } else {
        None
    };
    let audio_input = pw_audio.as_mut().and_then(|pa| pa.take_input());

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
                audio_input,
                crop,
                encode_target,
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
                    warn!("Received stop from protocol control loop");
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
        http_stop_tx,
        encode_thread: Some(encode_thread),
        pw_capture: Some(pw_capture),
        pw_audio,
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
