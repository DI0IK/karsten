pub mod uibc;

use std::path::PathBuf;

use serde::{Deserialize, Serialize};

pub const DEFAULT_INPUTD_SOCKET: &str = "/run/karsten-inputd.sock";

pub fn inputd_socket_path() -> PathBuf {
    std::env::var_os("KARSTEN_INPUTD_SOCKET")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(DEFAULT_INPUTD_SOCKET))
}

/// Touch-only IPC events sent from `karstend` to the privilege-separated `karsten-inputd`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum TouchCommand {
    Configure { width: u32, height: u32 },
    TouchDown { slot: u8, x: i32, y: i32 },
    TouchMove { slot: u8, x: i32, y: i32 },
    TouchUp { slot: u8 },
    Sync,
}
