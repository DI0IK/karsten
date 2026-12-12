use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use tracing::warn;

use crate::types::SinkProtocol;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum PairingPreference {
    #[default]
    PinDisplay,
    Pbc,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ReceiverConfig {
    pub enabled: bool,
    pub device_name: String,
    pub protocols: Vec<SinkProtocol>,
    pub preferred_pairing: PairingPreference,
    pub auto_accept_pbc: bool,
}

impl Default for ReceiverConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            device_name: default_device_name(),
            protocols: vec![SinkProtocol::MiracastP2p, SinkProtocol::MsMice],
            preferred_pairing: PairingPreference::PinDisplay,
            auto_accept_pbc: false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct Config {
    pub receiver: ReceiverConfig,
}

fn default_device_name() -> String {
    std::fs::read_to_string("/etc/hostname")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "karsten-laptop".to_string())
}

pub fn config_path() -> PathBuf {
    if let Some(xdg) = std::env::var_os("XDG_CONFIG_HOME").filter(|v| !v.is_empty()) {
        PathBuf::from(xdg).join("karsten/config.toml")
    } else if let Some(home) = std::env::var_os("HOME").filter(|v| !v.is_empty()) {
        PathBuf::from(home).join(".config/karsten/config.toml")
    } else {
        PathBuf::from("/etc/karsten/config.toml")
    }
}

impl Config {
    pub fn load() -> Self {
        let user_path = config_path();
        if user_path.exists() {
            return Self::load_from(&user_path);
        }
        let sys_path = Path::new("/etc/karsten/config.toml");
        if sys_path.exists() {
            return Self::load_from(sys_path);
        }
        Self::default()
    }

    pub fn load_from(path: &Path) -> Self {
        let raw = match std::fs::read_to_string(path) {
            Ok(s) => s,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Self::default(),
            Err(e) => {
                warn!("Failed to read {}: {e}; using defaults", path.display());
                return Self::default();
            }
        };
        Self::parse_toml(&raw).unwrap_or_else(|e| {
            warn!("Invalid config at {}: {e}; using defaults", path.display());
            Self::default()
        })
    }

    pub fn parse_toml(raw: &str) -> Result<Self, toml::de::Error> {
        toml::from_str(raw)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_default_and_custom_config() {
        let cfg = Config::parse_toml("").unwrap();
        assert!(cfg.receiver.enabled);
        assert_eq!(
            cfg.receiver.protocols,
            vec![SinkProtocol::MiracastP2p, SinkProtocol::MsMice]
        );
        assert_eq!(cfg.receiver.preferred_pairing, PairingPreference::PinDisplay);
        assert!(!cfg.receiver.auto_accept_pbc);

        let custom = r#"
[receiver]
enabled = false
device_name = "thinkpad-sink"
protocols = ["miracast_p2p"]
preferred_pairing = "pbc"
auto_accept_pbc = true
"#;
        let cfg = Config::parse_toml(custom).unwrap();
        assert!(!cfg.receiver.enabled);
        assert_eq!(cfg.receiver.device_name, "thinkpad-sink");
        assert_eq!(cfg.receiver.protocols, vec![SinkProtocol::MiracastP2p]);
        assert_eq!(cfg.receiver.preferred_pairing, PairingPreference::Pbc);
        assert!(cfg.receiver.auto_accept_pbc);
    }
}
