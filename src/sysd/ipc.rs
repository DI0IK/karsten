use std::net::IpAddr;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::config::PairingPreference;
use crate::input::TouchCommand;
use crate::types::SinkInfo;

pub const DEFAULT_SYSD_SOCKET: &str = "/run/karsten-sysd.sock";

pub fn sysd_socket_path() -> PathBuf {
    std::env::var_os("KARSTEN_SYSD_SOCKET")
        .or_else(|| std::env::var_os("KARSTEN_INPUTD_SOCKET"))
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(DEFAULT_SYSD_SOCKET))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "cmd", rename_all = "snake_case")]
pub enum SysRequest {
    Touch(TouchCommand),
    StartP2pListen {
        device_name: String,
        preferred_pairing: PairingPreference,
    },
    StopP2pListen,
    RespondP2pPairing {
        session_id: String,
        accept: bool,
    },
    DisconnectP2p {
        session_id: String,
    },
    StartP2pFind,
    StopP2pFind,
    ListP2pPeers,
    RequestP2pPin {
        sink_id: String,
    },
    ConnectP2pSource {
        sink_id: String,
        pin: Option<String>,
    },
    DisconnectP2pSource,
    SubscribeP2p,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum SysResponse {
    Ok,
    Error { message: String },
    Peers { peers: Vec<SinkInfo> },
    SourceConnected {
        peer_ip: IpAddr,
        local_ip: IpAddr,
        iface: String,
    },
    Event { event: SysP2pEvent },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum SysP2pEvent {
    PeersUpdated {
        peers: Vec<SinkInfo>,
    },
    IncomingPairing {
        session_id: String,
        peer_name: String,
        pin: Option<String>,
    },
    GroupReady {
        session_id: String,
        peer_name: String,
        peer_ip: IpAddr,
        local_ip: IpAddr,
        iface: String,
        control_port: u16,
    },
    GroupEnded {
        session_id: String,
        reason: Option<String>,
    },
}
