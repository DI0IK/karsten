use std::collections::HashMap;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use tokio::sync::mpsc;
use tracing::{debug, info, warn};
use zbus::proxy::{Builder as ProxyBuilder, CacheProperties};
use zbus::{Connection, OwnedObjectPath, Proxy, Variant as Value};

use crate::types::{PairingMode, SinkInfo, SinkProtocol};

const WPA_SERVICE: &str = "fi.w1.wpa_supplicant1";
const WPA_PATH: &str = "/fi/w1/wpa_supplicant1";
const WPA_IFACE: &str = "fi.w1.wpa_supplicant1";
const WPA_P2P_IFACE: &str = "fi.w1.wpa_supplicant1.Interface.P2PDevice";
const WPA_PEER_IFACE: &str = "fi.w1.wpa_supplicant1.Peer";

const NM_SERVICE: &str = "org.freedesktop.NetworkManager";
const NM_PATH: &str = "/org/freedesktop/NetworkManager";
const NM_IFACE: &str = "org.freedesktop.NetworkManager";
const NM_DEVICE_IFACE: &str = "org.freedesktop.NetworkManager.Device";
const NM_P2P_IFACE: &str = "org.freedesktop.NetworkManager.Device.WifiP2P";
const NM_PEER_IFACE: &str = "org.freedesktop.NetworkManager.WifiP2PPeer";
const NM_AC_IFACE: &str = "org.freedesktop.NetworkManager.Connection.Active";

/// NM_DEVICE_TYPE_WIFI_P2P = 30
const NM_DEVICE_TYPE_WIFI_P2P: u32 = 30;
const PEER_STALE_SECS: i64 = 60;
/// WFD Source IE: Primary Source, Available, Preferred Connectivity P2P, Control Port 7236, Max Throughput 200 Mbps
const WFD_SOURCE_IES: &[u8] = b"\x00\x00\x06\x00\x10\x1c\x44\x00\xc8";

fn system_uptime_secs() -> Option<i64> {
    let raw = std::fs::read_to_string("/proc/uptime").ok()?;
    let first = raw.split_whitespace().next()?;
    first.parse::<f64>().ok().map(|v| v as i64)
}

fn is_peer_fresh(last_seen: i32, uptime_secs: Option<i64>, max_age_secs: i64) -> bool {
    if last_seen <= 0 {
        return true;
    }
    match uptime_secs {
        Some(up) => up.saturating_sub(last_seen as i64) <= max_age_secs,
        None => true,
    }
}

#[derive(Debug, Clone)]
pub struct NmPeer {
    pub path: OwnedObjectPath,
    pub info: SinkInfo,
}

pub struct NmP2pClient {
    conn: Connection,
}

impl NmP2pClient {
    pub async fn new() -> Result<Self> {
        let conn = Connection::system()
            .await
            .context("Failed to connect to system D-Bus")?;
        Ok(Self { conn })
    }

    pub async fn find_p2p_device(&self) -> Result<OwnedObjectPath> {
        let nm = Proxy::new(&self.conn, NM_SERVICE, NM_PATH, NM_IFACE).await?;
        let devices: Vec<OwnedObjectPath> = nm.call("GetDevices", &()).await?;

        for dev_path in devices {
            let dev = Proxy::new(&self.conn, NM_SERVICE, dev_path.as_str(), NM_DEVICE_IFACE).await?;
            let dev_type: u32 = dev.get_property("DeviceType").await.unwrap_or(0);
            if dev_type == NM_DEVICE_TYPE_WIFI_P2P {
                return Ok(dev_path);
            }
        }
        bail!("No Wi-Fi P2P device found in NetworkManager (is wpa_supplicant running?)")
    }

    /// Best-effort set `WFDIEs` on `wpa_supplicant` so P2P discovery / GO Negotiation
    /// advertises us as an available WFD Source on port 7236.
    async fn set_wfd_ies(&self) {
        let Ok(wpa) = self.uncached_proxy(WPA_PATH, WPA_IFACE).await else {
            return;
        };
        match wpa.set_property("WFDIEs", WFD_SOURCE_IES.to_vec()).await {
            Ok(()) => debug!("Set wpa_supplicant WFDIEs"),
            Err(e) => debug!("Could not set wpa_supplicant WFDIEs: {e}"),
        }
    }

    pub async fn start_find(&self) -> Result<()> {
        self.set_wfd_ies().await;
        let dev_path = self.find_p2p_device().await?;
        let p2p = Proxy::new(&self.conn, NM_SERVICE, dev_path.as_str(), NM_P2P_IFACE).await?;

        let opts: HashMap<&str, Value<'_>> = HashMap::new();
        let _: () = p2p
            .call("StartFind", &(opts,))
            .await
            .context("NM WifiP2P.StartFind failed")?;
        Ok(())
    }

    pub async fn stop_find(&self) -> Result<()> {
        let dev_path = self.find_p2p_device().await?;
        let p2p = Proxy::new(&self.conn, NM_SERVICE, dev_path.as_str(), NM_P2P_IFACE).await?;
        let _: () = p2p.call("StopFind", &()).await.unwrap_or(());
        Ok(())
    }

    pub async fn list_peers(&self) -> Result<Vec<NmPeer>> {
        let dev_path = self.find_p2p_device().await?;
        let p2p = Proxy::new(&self.conn, NM_SERVICE, dev_path.as_str(), NM_P2P_IFACE).await?;
        let peer_paths: Vec<OwnedObjectPath> = p2p.get_property("Peers").await?;
        let wps_methods = self.query_wps_config_methods().await;
        let uptime = system_uptime_secs();

        let mut peers = Vec::new();
        for path in peer_paths {
            if let Ok(peer) = self.read_peer(&path, &wps_methods, uptime).await {
                peers.push(peer);
            }
        }
        peers.sort_by(|a, b| a.info.name.cmp(&b.info.name));
        Ok(peers)
    }

    async fn uncached_proxy<'a>(
        &'a self,
        path: &'a str,
        iface: &'a str,
    ) -> Result<Proxy<'a>> {
        Ok(ProxyBuilder::<Proxy<'_>>::new(&self.conn)
            .destination(WPA_SERVICE)
            .path(path)
            .interface(iface)
            .cache_properties(CacheProperties::No)
            .build()
            .await?)
    }

    /// Best-effort lookup of WPS `config_method` and `groupcapability` from wpa_supplicant D-Bus.
    /// Returns an empty map if wpa_supplicant D-Bus policy denies unprivileged access.
    async fn query_wps_config_methods(&self) -> HashMap<String, (u16, u8)> {
        let mut out = HashMap::new();
        let Ok(wpa) = self.uncached_proxy(WPA_PATH, WPA_IFACE).await else {
            return out;
        };
        let Ok(ifaces) = wpa.get_property::<Vec<OwnedObjectPath>>("Interfaces").await else {
            return out;
        };
        for iface_path in ifaces {
            let Ok(p2p) = self
                .uncached_proxy(iface_path.as_str(), WPA_P2P_IFACE)
                .await
            else {
                continue;
            };
            let Ok(peers) = p2p.get_property::<Vec<OwnedObjectPath>>("Peers").await else {
                continue;
            };
            for peer_path in peers {
                let Ok(peer) = self
                    .uncached_proxy(peer_path.as_str(), WPA_PEER_IFACE)
                    .await
                else {
                    continue;
                };
                if let (Ok(addr), Ok(cm)) = (
                    peer.get_property::<Vec<u8>>("DeviceAddress").await,
                    peer.get_property::<u16>("config_method").await,
                ) {
                    let group_cap = peer.get_property::<u8>("groupcapability").await.unwrap_or(0);
                    if addr.len() == 6 {
                        let mac = format!(
                            "{:02X}:{:02X}:{:02X}:{:02X}:{:02X}:{:02X}",
                            addr[0], addr[1], addr[2], addr[3], addr[4], addr[5]
                        );
                        out.insert(mac, (cm, group_cap));
                    }
                }
            }
        }
        out
    }

    fn pairing_mode_from_wps(cm: Option<u16>) -> PairingMode {
        let Some(cm) = cm else {
            return PairingMode::Unknown;
        };
        let has_pbc = (cm & 0x0080) != 0;
        // 0x0004 = Label, 0x0008 = Display (sink displays PIN), 0x0100 = Keypad
        let has_pin = (cm & 0x010c) != 0;
        match (has_pin, has_pbc) {
            (false, true) => PairingMode::PbcOnly,
            (true, false) => PairingMode::PinRequired,
            (true, true) => PairingMode::PinOrPbc,
            (false, false) => PairingMode::Unknown,
        }
    }

    async fn read_peer(
        &self,
        path: &OwnedObjectPath,
        wps_methods: &HashMap<String, (u16, u8)>,
        uptime_secs: Option<i64>,
    ) -> Result<NmPeer> {
        let proxy = Proxy::new(&self.conn, NM_SERVICE, path.as_str(), NM_PEER_IFACE).await?;
        let last_seen: i32 = proxy.get_property("LastSeen").await.unwrap_or(-1);
        if !is_peer_fresh(last_seen, uptime_secs, PEER_STALE_SECS) {
            bail!("Peer {} is stale (last_seen={last_seen})", path.as_str());
        }
        let name: String = proxy.get_property("Name").await.unwrap_or_default();
        let hw: String = proxy.get_property("HwAddress").await.unwrap_or_default();
        let strength: u8 = proxy.get_property("Strength").await.unwrap_or(0);
        let flags: u32 = proxy.get_property("Flags").await.unwrap_or(0);
        let wfd_ies: Vec<u8> = proxy.get_property("WfdIEs").await.unwrap_or_default();

        if hw.is_empty() || wfd_ies.is_empty() {
            // Skip non-WFD peers unless they have a valid MAC
            if hw.is_empty() {
                bail!("Peer has no HwAddress");
            }
        }

        let id = hw.to_uppercase();
        let wpa_info = wps_methods.get(&id).copied();
        let pairing_mode = Self::pairing_mode_from_wps(wpa_info.map(|(cm, _)| cm));
        let is_group_owner = ((flags & 0x01) != 0) || wpa_info.is_some_and(|(_, gc)| (gc & 0x01) != 0);
        let display_name = if name.is_empty() { hw.clone() } else { name };
        Ok(NmPeer {
            path: path.clone(),
            info: SinkInfo {
                id,
                name: display_name,
                protocol: SinkProtocol::MiracastP2p,
                pairing_mode,
                is_group_owner,
                strength,
            },
        })
    }

    async fn find_peer_by_id(&self, sink_id: &str) -> Result<NmPeer> {
        let needle = sink_id.trim().to_uppercase();
        let peers = self.list_peers().await?;
        peers
            .into_iter()
            .find(|p| p.info.id == needle || p.info.name.eq_ignore_ascii_case(sink_id.trim()))
            .ok_or_else(|| anyhow!("Peer '{sink_id}' not found in P2P scan results"))
    }

    fn build_connection<'a>(
        con_id: &'a str,
        user_perm: Option<&'a str>,
    ) -> HashMap<&'a str, HashMap<&'a str, Value<'a>>> {
        let mut conn_map: HashMap<&str, HashMap<&str, Value<'_>>> = HashMap::new();

        let mut connection = HashMap::new();
        connection.insert("id", Value::from(con_id));
        connection.insert("type", Value::from("wifi-p2p"));
        if let Some(perm) = user_perm {
            connection.insert("permissions", Value::from(vec![perm]));
        }
        conn_map.insert("connection", connection);

        let mut wifi_p2p = HashMap::new();
        wifi_p2p.insert("wfd-ies", Value::from(WFD_SOURCE_IES.to_vec()));
        conn_map.insert("wifi-p2p", wifi_p2p);

        let mut ipv4 = HashMap::new();
        ipv4.insert("method", Value::from("auto"));
        ipv4.insert("never-default", Value::from(true));
        conn_map.insert("ipv4", ipv4);

        let mut ipv6 = HashMap::new();
        ipv6.insert("method", Value::from("auto"));
        ipv6.insert("never-default", Value::from(true));
        ipv6.insert("may-fail", Value::from(true));
        conn_map.insert("ipv6", ipv6);

        conn_map
    }

    fn current_user_perm() -> Option<String> {
        std::env::var("USER")
            .or_else(|_| std::env::var("LOGNAME"))
            .ok()
            .filter(|u| !u.is_empty())
            .map(|u| format!("user:{u}"))
    }

    pub async fn request_pin(&self, sink_id: &str) -> Result<()> {
        let dev_path = self.find_p2p_device().await?;
        let peer = self.find_peer_by_id(sink_id).await?;
        let nm = Proxy::new(&self.conn, NM_SERVICE, NM_PATH, NM_IFACE).await?;

        let perm = Self::current_user_perm();
        let con = Self::build_connection("wfd-prov:keypad", perm.as_deref());
        let mut opts: HashMap<&str, Value<'_>> = HashMap::new();
        opts.insert("persist", Value::from("volatile"));
        opts.insert("bind-activation", Value::from("dbus-client"));

        // nm-p2p-fix.patch intentionally returns failure after sending ProvisionDiscoveryRequest
        let res: zbus::Result<(OwnedObjectPath, OwnedObjectPath, HashMap<String, zbus::OwnedVariant>)> = nm
            .call(
                "AddAndActivateConnection2",
                &(con, dev_path, peer.path, opts),
            )
            .await;
        if let Err(e) = res {
            let msg = e.to_string();
            if msg.contains("PermissionDenied") {
                warn!("NM denied AddAndActivateConnection2 for wfd-prov:keypad: {msg}");
            } else {
                debug!("wfd-prov:keypad returned (expected): {msg}");
            }
        }
        // NM stops P2P discovery when activating wfd-prov:keypad; let connect_p2p run cleanly.
        Ok(())
    }

    /// Activates the P2P connection and returns the ActiveConnection D-Bus path.
    pub async fn connect_p2p(&self, sink_id: &str, pin: Option<&str>) -> Result<OwnedObjectPath> {
        let dev_path = self.find_p2p_device().await?;
        let peer = self.find_peer_by_id(sink_id).await?;
        let nm = Proxy::new(&self.conn, NM_SERVICE, NM_PATH, NM_IFACE).await?;

        let join_prefix = if peer.info.is_group_owner {
            "wfd-join:"
        } else {
            "wfd-neg:"
        };
        let con_id = match pin.map(str::trim).filter(|p| !p.is_empty()) {
            Some(p) => format!("{join_prefix}wfd-pin:{p}"),
            None => format!("{join_prefix}wfd-pbc"),
        };

        info!("Activating NM P2P connection '{con_id}' to {} ({})", peer.info.name, peer.info.id);
        let perm = Self::current_user_perm();
        let con = Self::build_connection(&con_id, perm.as_deref());
        let mut opts: HashMap<&str, Value<'_>> = HashMap::new();
        opts.insert("persist", Value::from("volatile"));
        opts.insert("bind-activation", Value::from("dbus-client"));

        let (_settings_path, ac_path, _result): (
            OwnedObjectPath,
            OwnedObjectPath,
            HashMap<String, zbus::OwnedVariant>,
        ) = nm
            .call(
                "AddAndActivateConnection2",
                &(con, dev_path, peer.path, opts),
            )
            .await
            .context("NetworkManager AddAndActivateConnection2 failed")?;

        // Poll ActiveConnection.State until Activated (2) or Deactivated (4)
        let ac = Proxy::new(&self.conn, NM_SERVICE, ac_path.as_str(), NM_AC_IFACE).await?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
        loop {
            let state: u32 = ac.get_property("State").await.unwrap_or(0);
            match state {
                2 => {
                    info!("P2P ActiveConnection activated: {}", ac_path.as_str());
                    return Ok(ac_path);
                }
                3 | 4 => {
                    bail!("Wi-Fi P2P connection failed or deactivated (state={state})");
                }
                _ => {
                    if tokio::time::Instant::now() >= deadline {
                        let _ = self.deactivate(&ac_path).await;
                        bail!("Timed out waiting for Wi-Fi P2P connection");
                    }
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
            }
        }
    }

    pub async fn deactivate(&self, ac_path: &OwnedObjectPath) -> Result<()> {
        let nm = Proxy::new(&self.conn, NM_SERVICE, NM_PATH, NM_IFACE).await?;
        let _: () = nm
            .call("DeactivateConnection", &(ac_path,))
            .await
            .unwrap_or_else(|e| warn!("DeactivateConnection error: {e}"));
        Ok(())
    }

    /// Background watcher polling `Peers` changes and refreshing StartFind every 20s
    /// (matching GNOME Network Displays' `device_restart_find_timeout`).
    pub async fn watch_peers(
        &self,
        tx: mpsc::UnboundedSender<Vec<SinkInfo>>,
        mut stop_rx: tokio::sync::oneshot::Receiver<()>,
    ) {
        let mut last: Option<Vec<SinkInfo>> = None;
        let mut ticks: u32 = 0;
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                _ = tokio::time::sleep(Duration::from_secs(2)) => {
                    ticks = ticks.wrapping_add(1);
                    if ticks.is_multiple_of(10) {
                        let _ = self.start_find().await;
                    }
                    if let Ok(peers) = self.list_peers().await {
                        let infos: Vec<SinkInfo> = peers.into_iter().map(|p| p.info).collect();
                        if last.as_ref() != Some(&infos) {
                            last = Some(infos.clone());
                            if tx.send(infos).is_err() {
                                break;
                            }
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filters_stale_p2p_peers() {
        assert!(is_peer_fresh(950, Some(1000), 60));
        assert!(!is_peer_fresh(900, Some(1000), 60));
        assert!(is_peer_fresh(-1, Some(1000), 60));
        assert!(is_peer_fresh(900, None, 60));
    }

    #[test]
    fn maps_wps_config_methods_to_pairing_mode() {
        assert_eq!(NmP2pClient::pairing_mode_from_wps(None), PairingMode::Unknown);
        assert_eq!(NmP2pClient::pairing_mode_from_wps(Some(0x0080)), PairingMode::PbcOnly);
        assert_eq!(NmP2pClient::pairing_mode_from_wps(Some(0x0004)), PairingMode::PinRequired);
        assert_eq!(NmP2pClient::pairing_mode_from_wps(Some(0x0008)), PairingMode::PinRequired);
        assert_eq!(NmP2pClient::pairing_mode_from_wps(Some(0x0100)), PairingMode::PinRequired);
        assert_eq!(NmP2pClient::pairing_mode_from_wps(Some(0x0084)), PairingMode::PinOrPbc);
        assert_eq!(NmP2pClient::pairing_mode_from_wps(Some(0x0188)), PairingMode::PinOrPbc);
    }
}
