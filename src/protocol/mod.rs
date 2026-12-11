pub mod miracast;

use std::net::IpAddr;

use anyhow::Result;
use async_trait::async_trait;
use tokio::sync::mpsc;

use crate::types::{SinkInfo, SinkProtocol};

/// Target endpoint negotiated by a `SinkBackend` for the media pipeline.
#[derive(Debug, Clone)]
pub enum MediaTarget {
    /// MPEG-TS over RTP/UDP (used by Miracast / MS-MICE).
    RtpUdp {
        peer_ip: IpAddr,
        rtp_port: u16,
        width: u32,
        height: u32,
        fps: u32,
        audio: bool,
    },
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

/// Extensible protocol backend trait (Miracast P2P, MS-MICE, Chromecast, etc.).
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
        pin: Option<&str>,
        audio: bool,
        events: mpsc::UnboundedSender<BackendEvent>,
    ) -> Result<(MediaTarget, mpsc::UnboundedReceiver<MediaControl>)>;

    async fn disconnect(&self) -> Result<()>;
}
