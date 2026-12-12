pub mod notify;
pub mod supervisor;

use std::net::IpAddr;

use anyhow::Result;
use async_trait::async_trait;
use tokio::sync::mpsc;

use crate::types::SinkProtocol;

#[derive(Debug, Clone)]
pub enum PairingInfo {
    DisplayPin { pin: String },
    PushButton,
}

#[derive(Debug, Clone)]
pub enum ReceiverEvent {
    IncomingPairing {
        session_id: String,
        peer_name: String,
        pairing_info: PairingInfo,
    },
    SessionReady {
        session_id: String,
        peer_name: String,
        peer_ip: IpAddr,
        rtp_port: u16,
        uibc_port: Option<u16>,
        width: u32,
        height: u32,
        fps: u32,
    },
    SessionEnded {
        session_id: String,
        reason: Option<String>,
    },
}

/// Protocol-agnostic wireless display receiver (Sink) backend.
#[async_trait]
pub trait ReceiverBackend: Send + Sync {
    fn protocol(&self) -> SinkProtocol;
    async fn start_listening(&self, events: mpsc::UnboundedSender<ReceiverEvent>) -> Result<()>;
    async fn stop_listening(&self) -> Result<()>;
    async fn respond_pairing(&self, session_id: &str, accept: bool) -> Result<()>;
    async fn disconnect_session(&self, session_id: &str) -> Result<()>;
}
