pub mod uibc;

use serde::{Deserialize, Serialize};

/// Touch-only IPC events sent from `karstend` to the privilege-separated `karsten-sysd`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum TouchCommand {
    Configure { width: u32, height: u32 },
    TouchDown { slot: u8, x: i32, y: i32 },
    TouchMove { slot: u8, x: i32, y: i32 },
    TouchUp { slot: u8 },
    Sync,
}
