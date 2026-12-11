pub mod airplay;
pub mod chromecast;
pub mod mdns;
pub mod miracast;
pub mod ms_mice;

use std::net::IpAddr;

use anyhow::Result;
use async_trait::async_trait;
use tokio::sync::{mpsc, oneshot};

use crate::types::{CropRect, SinkInfo, SinkProtocol};

/// Encoded H.264 / AAC frame sent to the AirPlay mirroring streamer.
#[derive(Debug, Clone)]
pub enum AirPlayFrame {
    VideoAvcc {
        data: Vec<u8>,
        pts_us: u64,
        is_idr: bool,
        width: u32,
        height: u32,
        sps_pps: Option<(Vec<u8>, Vec<u8>)>,
    },
    AudioAac {
        data: Vec<u8>,
        pts_us: u64,
    },
}

/// Target endpoint negotiated by a `SinkBackend` for the media pipeline.
#[derive(Debug)]
pub enum MediaTarget {
    /// MPEG-TS over RTP/UDP (used by Miracast P2P & MS-MICE).
    RtpUdp {
        peer_ip: IpAddr,
        rtp_port: u16,
        width: u32,
        height: u32,
        fps: u32,
        audio: bool,
    },
    /// Local HTTP fragmented MP4 stream (used by Chromecast Default Media Receiver).
    HttpFmp4 {
        stream_path: String,
        width: u32,
        height: u32,
        fps: u32,
        audio: bool,
        ready_tx: oneshot::Sender<u16>,
    },
    /// AirPlay screen mirroring frame stream (H.264 AVCC + optional AAC).
    AirPlayMirror {
        frame_tx: mpsc::Sender<AirPlayFrame>,
        width: u32,
        height: u32,
        fps: u32,
        audio: bool,
    },
}

impl MediaTarget {
    pub fn resolution_label(&self) -> String {
        match self {
            Self::RtpUdp { width, height, fps, .. }
            | Self::HttpFmp4 { width, height, fps, .. }
            | Self::AirPlayMirror { width, height, fps, .. } => format!("{width}x{height}@{fps}"),
        }
    }
}

/// Commands that a streaming session can send back to the media pipeline.
#[derive(Debug, Clone)]
pub enum MediaControl {
    ForceKeyframe,
    Stop,
}

#[derive(Debug, Clone)]
pub enum BackendEvent {
    SinksChanged(Vec<SinkInfo>),
    StageUpdate(String),
    Disconnected(Option<String>),
}

/// Connection parameters passed from the daemon to a `SinkBackend`.
#[derive(Debug, Clone)]
pub struct ConnectParams<'a> {
    pub pin: Option<&'a str>,
    pub audio: bool,
    pub touch: bool,
    pub crop: Option<CropRect>,
    pub touch_output: Option<&'a str>,
}

/// Extensible protocol backend trait (Miracast P2P, MS-MICE, Chromecast, AirPlay).
#[async_trait]
pub trait SinkBackend: Send + Sync {
    fn protocol(&self) -> SinkProtocol;

    async fn start_discovery(&self, events: mpsc::UnboundedSender<BackendEvent>) -> Result<()>;

    async fn stop_discovery(&self) -> Result<()>;

    async fn list_sinks(&self) -> Result<Vec<SinkInfo>>;

    async fn request_pin(&self, sink_id: &str) -> Result<()>;

    /// Connect to `sink_id`, negotiate session parameters, and return the
    /// media target + a control receiver for keyframe/stop requests.
    async fn connect(
        &self,
        sink_id: &str,
        params: ConnectParams<'_>,
        events: mpsc::UnboundedSender<BackendEvent>,
    ) -> Result<(MediaTarget, mpsc::UnboundedReceiver<MediaControl>)>;

    async fn disconnect(&self) -> Result<()>;
}
