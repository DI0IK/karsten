use serde::{Deserialize, Serialize};

/// Supported wireless display and casting protocols.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SinkProtocol {
    MiracastP2p,
    MsMice,
    Chromecast,
    AirPlay,
}

impl SinkProtocol {
    pub fn short_label(&self) -> &'static str {
        match self {
            Self::MiracastP2p => "Miracast",
            Self::MsMice => "MS-MICE",
            Self::Chromecast => "Cast",
            Self::AirPlay => "AirPlay",
        }
    }
}

impl std::fmt::Display for SinkProtocol {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MiracastP2p => write!(f, "Miracast (Wi-Fi Direct)"),
            Self::MsMice => write!(f, "MS-MICE (LAN)"),
            Self::Chromecast => write!(f, "Chromecast"),
            Self::AirPlay => write!(f, "AirPlay"),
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
#[derive(Default)]
pub enum CaptureMode {
    /// Mirror a monitor or window selected via xdg-desktop-portal.
    #[default]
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
    Connecting {
        sink_name: String,
        protocol: SinkProtocol,
        stage: String,
    },
    Streaming {
        sink_name: String,
        sink_id: String,
        protocol: SinkProtocol,
        mode: CaptureMode,
        audio: bool,
        #[serde(default)]
        touch_enabled: bool,
        resolution: String,
        encoder: String,
    },
    Receiving {
        peer_name: String,
        protocol: SinkProtocol,
        stage: String,
    },
    Error { message: String },
}

impl std::fmt::Display for CastState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Idle => write!(f, "Idle"),
            Self::Discovering => write!(f, "Discovering displays..."),
            Self::Connecting {
                sink_name,
                protocol,
                stage,
            } => write!(f, "Connecting {} ({stage}) -> {sink_name}", protocol.short_label()),
            Self::Streaming {
                sink_name,
                protocol,
                mode,
                audio,
                touch_enabled,
                resolution,
                encoder,
                ..
            } => {
                let aud = if *audio { "+audio" } else { "video-only" };
                let touch = if *touch_enabled { ", +touch" } else { "" };
                write!(
                    f,
                    "Streaming [{}] to {sink_name} [{mode}, {resolution}, {encoder}, {aud}{touch}]",
                    protocol.short_label()
                )
            }
            Self::Receiving {
                peer_name,
                protocol,
                stage,
            } => write!(
                f,
                "Receiving [{}] from {peer_name} ({stage})",
                protocol.short_label()
            ),
            Self::Error { message } => write!(f, "Error: {message}"),
        }
    }
}
