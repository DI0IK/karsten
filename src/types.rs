use serde::{Deserialize, Serialize};

/// Supported wireless display protocols.
/// Adding a new protocol (e.g. Chromecast, MsMice) only requires implementing
/// `protocol::SinkBackend` and registering it in `castd`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SinkProtocol {
    MiracastP2p,
}

impl std::fmt::Display for SinkProtocol {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MiracastP2p => write!(f, "Miracast (Wi-Fi Direct)"),
        }
    }
}

/// Supported pairing methods detected for a sink.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PairingMode {
    /// Push-Button Configuration only (no PIN required).
    PbcOnly,
    /// Display/Keypad PIN required.
    PinRequired,
    /// Sink advertises both PIN and Push-Button.
    PinOrPbc,
    /// Config methods unavailable (e.g. wpa_supplicant D-Bus restricted);
    /// client will request a PIN and allow blank input for PBC.
    #[default]
    Unknown,
}

impl std::fmt::Display for PairingMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::PbcOnly => write!(f, "PBC"),
            Self::PinRequired => write!(f, "PIN"),
            Self::PinOrPbc => write!(f, "PIN/PBC"),
            Self::Unknown => write!(f, "Auto"),
        }
    }
}

/// Discovered wireless display sink.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SinkInfo {
    /// Stable identifier within the backend (e.g. P2P MAC address).
    pub id: String,
    pub name: String,
    pub protocol: SinkProtocol,
    pub pairing_mode: PairingMode,
    pub is_group_owner: bool,
    pub strength: u8,
}

/// Screen capture mode requested by the client.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind")]
pub enum CaptureMode {
    /// Mirror a monitor or window selected via xdg-desktop-portal.
    Mirror,
    /// Create a virtual extended monitor (compositor-specific, e.g. Hyprland headless).
    Extend {
        #[serde(default = "default_width")]
        width: u32,
        #[serde(default = "default_height")]
        height: u32,
        #[serde(default = "default_fps")]
        fps: u32,
    },
    /// Select a screen region interactively (e.g. via slurp) and crop the monitor stream.
    Region,
}

fn default_width() -> u32 {
    1920
}
fn default_height() -> u32 {
    1080
}
fn default_fps() -> u32 {
    30
}

impl Default for CaptureMode {
    fn default() -> Self {
        Self::Mirror
    }
}

impl std::fmt::Display for CaptureMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Mirror => write!(f, "Mirror"),
            Self::Extend { width, height, fps } => write!(f, "Extend ({width}x{height}@{fps})"),
            Self::Region => write!(f, "Region"),
        }
    }
}

/// Crop rectangle in monitor-local pixel coordinates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CropRect {
    pub x: u32,
    pub y: u32,
    pub width: u32,
    pub height: u32,
}

/// High-level daemon connection state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "state")]
pub enum CastState {
    Idle,
    Discovering,
    ConnectingP2p { sink_name: String },
    NegotiatingRtsp { sink_name: String, stage: String },
    Streaming {
        sink_name: String,
        sink_id: String,
        mode: CaptureMode,
        audio: bool,
        resolution: String,
        encoder: String,
    },
    Error { message: String },
}

impl std::fmt::Display for CastState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Idle => write!(f, "Idle"),
            Self::Discovering => write!(f, "Discovering displays..."),
            Self::ConnectingP2p { sink_name } => write!(f, "Connecting Wi-Fi Direct -> {sink_name}"),
            Self::NegotiatingRtsp { sink_name, stage } => {
                write!(f, "Negotiating RTSP ({stage}) -> {sink_name}")
            }
            Self::Streaming {
                sink_name,
                mode,
                audio,
                resolution,
                encoder,
                ..
            } => {
                let aud = if *audio { "+audio" } else { "video-only" };
                write!(f, "Streaming to {sink_name} [{mode}, {resolution}, {encoder}, {aud}]")
            }
            Self::Error { message } => write!(f, "Error: {message}"),
        }
    }
}
