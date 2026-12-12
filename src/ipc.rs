use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::types::{CaptureMode, CastState, SinkInfo, SinkProtocol};

pub fn socket_path() -> PathBuf {
    let runtime = std::env::var_os("XDG_RUNTIME_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/tmp"));
    runtime.join("karstend.sock")
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "cmd", rename_all = "snake_case")]
pub enum Request {
    Ping,
    ListSinks,
    RefreshDiscovery,
    RequestPin {
        sink_id: String,
    },
    Connect {
        sink_id: String,
        pin: Option<String>,
        mode: CaptureMode,
        audio: bool,
        #[serde(default)]
        touch: bool,
    },
    Disconnect,
    Status,
    ReceiverStatus,
    SetReceiverEnabled {
        enabled: bool,
    },
    StopReceiving,
    Subscribe,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Response {
    Pong,
    Sinks { sinks: Vec<SinkInfo> },
    Status { state: CastState },
    ReceiverStatus {
        enabled: bool,
        listening: bool,
        protocols: Vec<SinkProtocol>,
        state: CastState,
    },
    Ok,
    Error { message: String },
    Event { event: DaemonEvent },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum DaemonEvent {
    SinksUpdated { sinks: Vec<SinkInfo> },
    StateChanged { state: CastState },
}
