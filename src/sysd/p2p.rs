use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use futures_util::StreamExt;
use rand::RngExt;
use tokio::sync::{Mutex, broadcast, oneshot};
use tracing::{debug, info, warn};
use zbus::proxy::{Builder as ProxyBuilder, CacheProperties};
use zbus::{Connection, OwnedObjectPath, Proxy, Variant as Value};

use crate::config::PairingPreference;
use crate::protocol::miracast::wfd::{WfdDeviceType, build_wfd_ies};
use crate::sysd::ipc::SysP2pEvent;
use crate::sysd::net;
use crate::types::{PairingMode, SinkInfo, SinkProtocol};

const WPA_SERVICE: &str = "fi.w1.wpa_supplicant1";
const WPA_PATH: &str = "/fi/w1/wpa_supplicant1";
const WPA_IFACE: &str = "fi.w1.wpa_supplicant1";
const WPA_INTERFACE_IFACE: &str = "fi.w1.wpa_supplicant1.Interface";
const WPA_P2P_IFACE: &str = "fi.w1.wpa_supplicant1.Interface.P2PDevice";
const WPA_PEER_IFACE: &str = "fi.w1.wpa_supplicant1.Peer";

/// Duty-cycled P2P listen window (seconds) so normal STA Wi-Fi on a single radio
/// still gets regular uninterrupted channel and scan time.
const P2P_LISTEN_DURATION_SECS: i32 = 3;
/// Interval between P2P listen windows when idle (seconds).
const P2P_LISTEN_INTERVAL_SECS: u64 = 10;
/// Delay before retrying `find_p2p_interface` after an interface disappears (e.g. suspend/resume).
const P2P_IFACE_RETRY_SECS: u64 = 2;

/// Returns `true` when `wpa_supplicant`'s STA `State` is actively scanning or connecting.
fn is_sta_busy_state(state: &str) -> bool {
    matches!(
        state,
        "scanning" | "authenticating" | "associating" | "associated" | "4way_handshake" | "group_handshake"
    )
}

/// Compute the 8th (checksum) digit of a 7-digit WPS PIN per WFA WPS spec.
pub fn wps_pin_checksum(pin7: u32) -> u8 {
    let mut accum = 0u32;
    let mut n = pin7;
    accum += 3 * (n % 10);
    n /= 10;
    accum += n % 10;
    n /= 10;
    accum += 3 * (n % 10);
    n /= 10;
    accum += n % 10;
    n /= 10;
    accum += 3 * (n % 10);
    n /= 10;
    accum += n % 10;
    n /= 10;
    accum += 3 * (n % 10);
    ((10 - (accum % 10)) % 10) as u8
}

/// Generate a random valid 8-digit WPS PIN string.
pub fn generate_wps_pin() -> String {
    let mut rng = rand::rng();
    let pin7: u32 = rng.random_range(100_000..10_000_000);
    let chk = wps_pin_checksum(pin7);
    format!("{pin7:07}{chk}")
}

/// Validate an 8-digit WPS PIN's checksum.
pub fn validate_wps_pin(pin: &str) -> bool {
    if pin.len() != 8 || !pin.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    let Ok(pin7) = pin[..7].parse::<u32>() else {
        return false;
    };
    let chk = pin.as_bytes()[7] - b'0';
    wps_pin_checksum(pin7) == chk
}

pub fn pairing_mode_from_wps(cm: Option<u16>) -> PairingMode {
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

struct PendingPairing {
    peer_path: OwnedObjectPath,
    peer_name: String,
    pin: Option<String>,
    wps_method: &'static str,
    join_go: bool,
    op_freq: Option<i32>,
    created_at: Instant,
}

struct WpaPeerInfo {
    path: OwnedObjectPath,
    info: SinkInfo,
}

struct P2pState {
    listening: bool,
    finding: bool,
    listen_device_name: Option<String>,
    listen_stop_tx: Option<oneshot::Sender<()>>,
    find_stop_tx: Option<oneshot::Sender<()>>,
    pending_pairing: HashMap<String, PendingPairing>,
    active_group_path: Option<OwnedObjectPath>,
    active_session_id: Option<String>,
    source_group_waiter: Option<oneshot::Sender<Result<(IpAddr, IpAddr, String)>>>,
    dhcp_stop_tx: Option<oneshot::Sender<()>>,
    preferred_pairing: PairingPreference,
}

pub struct P2pManager {
    conn: Connection,
    events_tx: broadcast::Sender<SysP2pEvent>,
    state: Mutex<P2pState>,
}

impl P2pManager {
    pub async fn new() -> Result<Arc<Self>> {
        let conn = Connection::system()
            .await
            .context("Failed to connect to system D-Bus")?;
        let (events_tx, _) = broadcast::channel(64);
        Ok(Arc::new(Self {
            conn,
            events_tx,
            state: Mutex::new(P2pState {
                listening: false,
                finding: false,
                listen_device_name: None,
                listen_stop_tx: None,
                find_stop_tx: None,
                pending_pairing: HashMap::new(),
                active_group_path: None,
                active_session_id: None,
                source_group_waiter: None,
                dhcp_stop_tx: None,
                preferred_pairing: PairingPreference::PinDisplay,
            }),
        }))
    }

    pub fn subscribe(&self) -> broadcast::Receiver<SysP2pEvent> {
        self.events_tx.subscribe()
    }

    async fn uncached_proxy<'a>(&'a self, path: &'a str, iface: &'a str) -> Result<Proxy<'a>> {
        Ok(ProxyBuilder::<Proxy<'_>>::new(&self.conn)
            .destination(WPA_SERVICE)
            .path(path)
            .interface(iface)
            .cache_properties(CacheProperties::No)
            .build()
            .await?)
    }

    async fn find_p2p_interface(&self) -> Result<OwnedObjectPath> {
        let wpa = self.uncached_proxy(WPA_PATH, WPA_IFACE).await?;
        let ifaces: Vec<OwnedObjectPath> = wpa
            .get_property("Interfaces")
            .await
            .context("Failed to query wpa_supplicant Interfaces")?;
        for path in ifaces {
            if let Ok(p2p) = self.uncached_proxy(path.as_str(), WPA_P2P_IFACE).await
                && p2p.get_property::<Vec<OwnedObjectPath>>("Peers").await.is_ok()
            {
                return Ok(path);
            }
        }
        bail!("No wpa_supplicant P2PDevice interface found")
    }

    async fn set_wfd_ies(&self, device_type: WfdDeviceType, device_name: Option<&str>) -> Result<()> {
        let wpa = self.uncached_proxy(WPA_PATH, WPA_IFACE).await?;
        let ies = build_wfd_ies(device_type, 7236, 200);
        wpa.set_property("WFDIEs", ies)
            .await
            .context("Failed to set wpa_supplicant WFDIEs")?;

        if let Some(name) = device_name
            && let Ok(iface_path) = self.find_p2p_interface().await
            && let Ok(p2p) = self.uncached_proxy(iface_path.as_str(), WPA_P2P_IFACE).await
        {
            let mut cfg: HashMap<&str, Value<'_>> = HashMap::new();
            cfg.insert("DeviceName", Value::from(name.to_string()));
            let _ = p2p.set_property("P2PDeviceConfig", Value::from(cfg)).await;
        }
        Ok(())
    }

    // -------------------------------------------------------------------------
    // Source-mode P2P (Find / List / RequestPin / Connect / Disconnect)
    // -------------------------------------------------------------------------

    async fn list_wpa_peers(&self) -> Result<Vec<WpaPeerInfo>> {
        let iface_path = self.find_p2p_interface().await?;
        let p2p = self.uncached_proxy(iface_path.as_str(), WPA_P2P_IFACE).await?;
        let peer_paths: Vec<OwnedObjectPath> = p2p.get_property("Peers").await?;

        let mut peers = Vec::new();
        for path in peer_paths {
            let Ok(peer) = self.uncached_proxy(path.as_str(), WPA_PEER_IFACE).await else {
                continue;
            };
            let Ok(addr) = peer.get_property::<Vec<u8>>("DeviceAddress").await else {
                continue;
            };
            if addr.len() != 6 {
                continue;
            }
            let mac = format!(
                "{:02X}:{:02X}:{:02X}:{:02X}:{:02X}:{:02X}",
                addr[0], addr[1], addr[2], addr[3], addr[4], addr[5]
            );
            let name = peer
                .get_property::<String>("DeviceName")
                .await
                .unwrap_or_default();
            let cm = peer.get_property::<u16>("config_method").await.ok();
            let group_cap = peer.get_property::<u8>("groupcapability").await.unwrap_or(0);
            let level = peer.get_property::<i32>("level").await.unwrap_or(-60);
            let strength = (level + 100).clamp(0, 100) as u8;

            peers.push(WpaPeerInfo {
                path,
                info: SinkInfo {
                    id: mac.clone(),
                    name: if name.is_empty() { mac } else { name },
                    protocol: SinkProtocol::MiracastP2p,
                    pairing_mode: pairing_mode_from_wps(cm),
                    is_group_owner: (group_cap & 0x01) != 0,
                    strength,
                },
            });
        }
        peers.sort_by(|a, b| a.info.name.cmp(&b.info.name));
        Ok(peers)
    }

    pub async fn list_peers(&self) -> Result<Vec<SinkInfo>> {
        Ok(self.list_wpa_peers().await?.into_iter().map(|p| p.info).collect())
    }

    async fn find_peer_by_id(&self, sink_id: &str) -> Result<WpaPeerInfo> {
        let needle = sink_id.trim().to_uppercase();
        self.list_wpa_peers()
            .await?
            .into_iter()
            .find(|p| p.info.id == needle || p.info.name.eq_ignore_ascii_case(sink_id.trim()))
            .ok_or_else(|| anyhow!("Peer '{sink_id}' not found in wpa_supplicant P2P peers"))
    }

    pub async fn start_find(self: &Arc<Self>) -> Result<()> {
        {
            let mut st = self.state.lock().await;
            if st.listening {
                // Do not clobber WFD PrimarySink IEs / P2PDevice.Listen while receiver is active.
                return Ok(());
            }
            if st.finding {
                return Ok(());
            }
            st.finding = true;
        }

        let setup_res: Result<OwnedObjectPath> = async {
            self.set_wfd_ies(WfdDeviceType::PrimarySource, None).await?;
            let iface_path = self.find_p2p_interface().await?;
            let p2p = self.uncached_proxy(iface_path.as_str(), WPA_P2P_IFACE).await?;
            let opts: HashMap<&str, Value<'_>> = HashMap::new();
            let _: () = p2p
                .call("Find", &(opts,))
                .await
                .context("wpa_supplicant P2PDevice.Find failed")?;
            Ok(iface_path)
        }
        .await;
        let iface_path = match setup_res {
            Ok(p) => p,
            Err(e) => {
                self.state.lock().await.finding = false;
                return Err(e);
            }
        };

        let (stop_tx, mut stop_rx) = oneshot::channel();
        self.state.lock().await.find_stop_tx = Some(stop_tx);

        let this = Arc::clone(self);
        tokio::spawn(async move {
            let mut last: Option<Vec<SinkInfo>> = None;
            let mut ticks: u32 = 0;
            loop {
                tokio::select! {
                    _ = &mut stop_rx => break,
                    _ = tokio::time::sleep(Duration::from_secs(2)) => {
                        ticks = ticks.wrapping_add(1);
                        if ticks.is_multiple_of(10)
                            && let Ok(p2p) = this.uncached_proxy(iface_path.as_str(), WPA_P2P_IFACE).await
                        {
                            let opts: HashMap<&str, Value<'_>> = HashMap::new();
                            let _ = p2p.call::<_, _, ()>("Find", &(opts,)).await;
                        }
                        if let Ok(peers) = this.list_peers().await
                            && last.as_ref() != Some(&peers)
                        {
                            last = Some(peers.clone());
                            let _ = this.events_tx.send(SysP2pEvent::PeersUpdated { peers });
                        }
                    }
                }
            }
        });

        Ok(())
    }

    pub async fn stop_find(&self) -> Result<()> {
        let stop_tx = {
            let mut st = self.state.lock().await;
            st.finding = false;
            st.find_stop_tx.take()
        };
        if let Some(tx) = stop_tx {
            let _ = tx.send(());
        }
        if let Ok(iface_path) = self.find_p2p_interface().await
            && let Ok(p2p) = self.uncached_proxy(iface_path.as_str(), WPA_P2P_IFACE).await
        {
            let _: () = p2p.call("StopFind", &()).await.unwrap_or(());
        }
        Ok(())
    }

    pub async fn request_pin(&self, sink_id: &str) -> Result<()> {
        let peer = self.find_peer_by_id(sink_id).await?;
        let iface_path = self.find_p2p_interface().await?;
        let p2p = self.uncached_proxy(iface_path.as_str(), WPA_P2P_IFACE).await?;
        let _: () = p2p
            .call("ProvisionDiscoveryRequest", &(peer.path, "keypad"))
            .await
            .context("wpa_supplicant ProvisionDiscoveryRequest failed")?;
        Ok(())
    }

    pub async fn connect_source(
        self: &Arc<Self>,
        sink_id: &str,
        pin: Option<&str>,
    ) -> Result<(IpAddr, IpAddr, String)> {
        self.stop_find().await?;
        self.set_wfd_ies(WfdDeviceType::PrimarySource, None).await?;
        let peer = self.find_peer_by_id(sink_id).await?;
        let iface_path = self.find_p2p_interface().await?;
        let p2p = self.uncached_proxy(iface_path.as_str(), WPA_P2P_IFACE).await?;

        let (wait_tx, wait_rx) = oneshot::channel();
        {
            let mut st = self.state.lock().await;
            st.source_group_waiter = Some(wait_tx);
        }

        // Register GroupStarted/GroupFinished signal streams before calling Connect.
        let this = Arc::clone(self);
        let iface_clone = iface_path.clone();
        let (sig_stop_tx, mut sig_stop_rx) = oneshot::channel();
        let (sig_ready_tx, sig_ready_rx) = oneshot::channel();
        tokio::spawn(async move {
            this.watch_source_group_events(iface_clone, sig_ready_tx, &mut sig_stop_rx)
                .await;
        });
        let _ = sig_ready_rx.await;

        // Cancel active P2P Listen/Find remain-on-channel before calling Connect so
        // wpa_supplicant can immediately transmit GO Negotiation / Join frames.
        let _: () = p2p.call("StopFind", &()).await.unwrap_or(());

        let mut args: HashMap<&str, Value<'_>> = HashMap::new();
        args.insert("peer", Value::from(peer.path));
        if let Some(p) = pin.map(str::trim).filter(|p| !p.is_empty()) {
            args.insert("wps_method", Value::from("keypad"));
            args.insert("pin", Value::from(p.to_string()));
        } else {
            args.insert("wps_method", Value::from("pbc"));
        }
        if peer.info.is_group_owner {
            args.insert("join", Value::from(true));
        } else {
            args.insert("persistent", Value::from(false));
            args.insert("go_intent", Value::from(14i32));
        }

        info!("Connecting P2P source to {} ({})", peer.info.name, peer.info.id);
        let connect_res: Result<String> = p2p
            .call("Connect", &(args,))
            .await
            .context("wpa_supplicant P2PDevice.Connect failed");
        if let Err(e) = connect_res {
            self.state.lock().await.source_group_waiter = None;
            let _ = sig_stop_tx.send(());
            return Err(e);
        }

        let res = tokio::time::timeout(Duration::from_secs(60), wait_rx).await;
        let _ = sig_stop_tx.send(());
        match res {
            Ok(Ok(inner)) => inner,
            Ok(Err(e)) => {
                self.state.lock().await.source_group_waiter = None;
                Err(e.into())
            }
            Err(_) => {
                self.state.lock().await.source_group_waiter = None;
                Err(anyhow!("Timed out waiting for P2P GroupStarted"))
            }
        }
    }

    pub async fn disconnect_source(&self) -> Result<()> {
        let (group_path, dhcp_stop) = {
            let mut st = self.state.lock().await;
            st.source_group_waiter = None;
            (st.active_group_path.take(), st.dhcp_stop_tx.take())
        };
        if let Some(tx) = dhcp_stop {
            let _ = tx.send(());
        }
        if group_path.is_some()
            && let Ok(iface_path) = self.find_p2p_interface().await
            && let Ok(p2p) = self.uncached_proxy(iface_path.as_str(), WPA_P2P_IFACE).await
        {
            let _: () = p2p.call("Disconnect", &()).await.unwrap_or(());
        }
        Ok(())
    }

    async fn watch_source_group_events(
        self: &Arc<Self>,
        iface_path: OwnedObjectPath,
        ready_tx: oneshot::Sender<()>,
        stop_rx: &mut oneshot::Receiver<()>,
    ) {
        let Ok(p2p) = self.uncached_proxy(iface_path.as_str(), WPA_P2P_IFACE).await else {
            let _ = ready_tx.send(());
            return;
        };
        let Ok(mut grp_started) = p2p.receive_signal("GroupStarted").await else {
            let _ = ready_tx.send(());
            return;
        };
        let Ok(mut grp_finished) = p2p.receive_signal("GroupFinished").await else {
            let _ = ready_tx.send(());
            return;
        };
        let _ = ready_tx.send(());

        loop {
            tokio::select! {
                _ = &mut *stop_rx => break,
                Some(sig) = grp_started.next() => {
                    match sig.body().deserialize::<HashMap<String, zbus::OwnedVariant>>() {
                        Ok(props) => self.handle_group_started(props).await,
                        Err(e) => warn!("GroupStarted deserialize failed: {e}"),
                    }
                }
                Some(_) = grp_finished.next() => {
                    if let Some(w) = self.state.lock().await.source_group_waiter.take() {
                        let _ = w.send(Err(anyhow!("P2P group finished before IPv4 ready")));
                    }
                    break;
                }
            }
        }
    }

    // -------------------------------------------------------------------------
    // Sink-mode P2P (Listen / IncomingPairing / GroupStarted)
    // -------------------------------------------------------------------------

    async fn is_sta_busy(&self, iface_proxy: &Proxy<'_>) -> Result<bool> {
        let scanning: bool = iface_proxy
            .get_property("Scanning")
            .await
            .context("Failed to query wpa_supplicant Interface.Scanning")?;
        let state: String = iface_proxy
            .get_property("State")
            .await
            .context("Failed to query wpa_supplicant Interface.State")?;
        Ok(scanning || is_sta_busy_state(&state))
    }

    pub async fn start_listen(
        self: &Arc<Self>,
        device_name: String,
        preferred_pairing: PairingPreference,
    ) -> Result<()> {
        {
            let mut st = self.state.lock().await;
            st.preferred_pairing = preferred_pairing;
            st.listen_device_name = Some(device_name.clone());
            if st.listening {
                return Ok(());
            }
            st.listening = true;
        }

        let setup_res: Result<OwnedObjectPath> = async {
            // Stop any active Source P2P Find loop so it doesn't clobber WFDIEs / Listen.
            self.stop_find().await?;
            let iface_path = self.find_p2p_interface().await?;
            self.set_wfd_ies(WfdDeviceType::PrimarySink, Some(&device_name))
                .await?;
            let iface_proxy = self.uncached_proxy(iface_path.as_str(), WPA_INTERFACE_IFACE).await?;
            if !self.is_sta_busy(&iface_proxy).await.unwrap_or(false) {
                let p2p = self.uncached_proxy(iface_path.as_str(), WPA_P2P_IFACE).await?;
                let _: () = p2p
                    .call("Listen", &(P2P_LISTEN_DURATION_SECS,))
                    .await
                    .context("wpa_supplicant P2PDevice.Listen failed")?;
            } else {
                debug!("Deferring initial P2P Listen while STA interface is scanning/connecting");
            }
            Ok(iface_path)
        }
        .await;
        let iface_path = match setup_res {
            Ok(p) => p,
            Err(e) => {
                self.state.lock().await.listening = false;
                return Err(e);
            }
        };

        let (stop_tx, mut stop_rx) = oneshot::channel();
        self.state.lock().await.listen_stop_tx = Some(stop_tx);
        info!("P2P Sink listening on {}", iface_path.as_str());

        let this = Arc::clone(self);
        tokio::spawn(async move {
            this.run_p2p_event_loop(iface_path, &mut stop_rx).await;
        });

        Ok(())
    }

    pub async fn stop_listen(&self) -> Result<()> {
        let stop_tx = {
            let mut st = self.state.lock().await;
            st.listening = false;
            st.pending_pairing.clear();
            st.listen_stop_tx.take()
        };
        if let Some(tx) = stop_tx {
            let _ = tx.send(());
        }
        if let Ok(iface_path) = self.find_p2p_interface().await
            && let Ok(p2p) = self.uncached_proxy(iface_path.as_str(), WPA_P2P_IFACE).await
        {
            let _: () = p2p.call("StopFind", &()).await.unwrap_or(());
        }
        Ok(())
    }

    pub async fn respond_pairing(self: &Arc<Self>, session_id: &str, accept: bool) -> Result<()> {
        let pending = self.state.lock().await.pending_pairing.remove(session_id);
        let Some(pending) = pending else {
            bail!("Unknown pairing session '{session_id}'");
        };

        let iface_path = self.find_p2p_interface().await?;
        let p2p = self.uncached_proxy(iface_path.as_str(), WPA_P2P_IFACE).await?;

        if !accept {
            let _: () = p2p.call("Cancel", &()).await.unwrap_or(());
            let _ = self.events_tx.send(SysP2pEvent::GroupEnded {
                session_id: session_id.to_string(),
                reason: Some("Declined by user".into()),
            });
            return Ok(());
        }

        self.state.lock().await.active_session_id = Some(session_id.to_string());

        // Cancel active P2P Listen/Find remain-on-channel before calling Connect so
        // wpa_supplicant can immediately transmit GO Negotiation / Join frames.
        let _: () = p2p.call("StopFind", &()).await.unwrap_or(());

        if !pending.join_go && pending.wps_method == "pbc" {
            // In Listen-only mode wpa_supplicant may not yet know the peer's listen
            // channel; run a brief Find alongside ProvisionDiscoveryRequest(pbc) and
            // wait for ProvisionDiscoveryPBCResponse before starting Connect.
            let mut pd_resp = p2p.receive_signal("ProvisionDiscoveryPBCResponse").await.ok();
            let mut find_opts: HashMap<&str, Value<'_>> = HashMap::new();
            find_opts.insert("Timeout", Value::from(5i32));
            let _ = p2p.call::<_, _, ()>("Find", &(find_opts,)).await;

            match p2p
                .call::<_, _, ()>("ProvisionDiscoveryRequest", &(&pending.peer_path, "pbc"))
                .await
            {
                Ok(()) => {
                    debug!("Sent ProvisionDiscoveryRequest(pbc) to {}", pending.peer_name);
                    if let Some(ref mut stream) = pd_resp {
                        let peer_target = pending.peer_path.clone();
                        let got_resp = tokio::time::timeout(Duration::from_secs(3), async {
                            while let Some(sig) = stream.next().await {
                                if let Ok(p) = sig.body().deserialize::<OwnedObjectPath>()
                                    && p == peer_target
                                {
                                    return true;
                                }
                            }
                            false
                        })
                        .await
                        .unwrap_or(false);
                        debug!(
                            "ProvisionDiscoveryPBCResponse for {}: {}",
                            pending.peer_name, got_resp
                        );
                    }
                }
                Err(e) => warn!("ProvisionDiscoveryRequest(pbc) failed: {e}"),
            }
            let _: () = p2p.call("StopFind", &()).await.unwrap_or(());
        }

        let mut args: HashMap<&str, Value<'_>> = HashMap::new();
        args.insert("peer", Value::from(pending.peer_path));
        args.insert("wps_method", Value::from(pending.wps_method));
        if let Some(pin) = pending.pin {
            args.insert("pin", Value::from(pin));
        }
        if pending.join_go {
            args.insert("join", Value::from(true));
            if let Some(freq) = pending.op_freq.filter(|&f| f > 0) {
                args.insert("frequency", Value::from(freq));
            }
        } else {
            args.insert("go_intent", Value::from(0i32));
            args.insert("persistent", Value::from(false));
        }

        let res: Result<String> = p2p
            .call("Connect", &(args,))
            .await
            .context("wpa_supplicant P2PDevice.Connect failed");
        if let Err(e) = res {
            let mut st = self.state.lock().await;
            if st.active_session_id.as_deref() == Some(session_id) {
                st.active_session_id = None;
            }
            return Err(e);
        }
        info!(
            "Accepted P2P pairing for {} (join_go={}, freq={:?})",
            pending.peer_name, pending.join_go, pending.op_freq
        );
        Ok(())
    }

    pub async fn disconnect(&self, session_id: &str) -> Result<()> {
        let (should_disconnect_group, dhcp_stop) = {
            let mut st = self.state.lock().await;
            st.pending_pairing.remove(session_id);
            if st.active_session_id.as_deref() == Some(session_id) {
                st.active_session_id = None;
                (st.active_group_path.take().is_some(), st.dhcp_stop_tx.take())
            } else {
                (false, None)
            }
        };
        if let Some(tx) = dhcp_stop {
            let _ = tx.send(());
        }
        if should_disconnect_group
            && let Ok(iface_path) = self.find_p2p_interface().await
            && let Ok(p2p) = self.uncached_proxy(iface_path.as_str(), WPA_P2P_IFACE).await
        {
            let _: () = p2p.call("Disconnect", &()).await.unwrap_or(());
        }
        Ok(())
    }

    async fn read_peer_name(&self, peer_path: &OwnedObjectPath) -> String {
        if let Ok(peer) = self.uncached_proxy(peer_path.as_str(), WPA_PEER_IFACE).await
            && let Ok(name) = peer.get_property::<String>("DeviceName").await
            && !name.is_empty()
        {
            return name;
        }
        "Miracast Source".to_string()
    }

    async fn try_listen_if_idle(&self, p2p: &Proxy<'_>, iface_proxy: &Proxy<'_>) -> Result<()> {
        let idle = {
            let st = self.state.lock().await;
            st.listening && st.active_group_path.is_none() && st.active_session_id.is_none()
        };
        if !idle {
            return Ok(());
        }
        if self.is_sta_busy(iface_proxy).await? {
            debug!("Deferring P2P Listen while STA interface is scanning/connecting");
            return Ok(());
        }
        p2p.call::<_, _, ()>("Listen", &(P2P_LISTEN_DURATION_SECS,))
            .await
            .context("wpa_supplicant P2PDevice.Listen failed")?;
        Ok(())
    }

    async fn run_p2p_event_loop(
        self: &Arc<Self>,
        initial_iface_path: OwnedObjectPath,
        stop_rx: &mut oneshot::Receiver<()>,
    ) {
        let mut current_iface = Some(initial_iface_path);
        loop {
            if !self.state.lock().await.listening {
                break;
            }
            let iface_path = match current_iface.take() {
                Some(p) => p,
                None => match self.find_p2p_interface().await {
                    Ok(p) => {
                        let dev_name = self.state.lock().await.listen_device_name.clone();
                        if let Err(e) = self
                            .set_wfd_ies(WfdDeviceType::PrimarySink, dev_name.as_deref())
                            .await
                        {
                            warn!("Failed to re-apply WFDIEs on {}: {e:#}", p.as_str());
                        }
                        info!("P2P Sink re-attached to {}", p.as_str());
                        p
                    }
                    Err(e) => {
                        debug!("Waiting for wpa_supplicant P2P interface: {e:#}");
                        tokio::select! {
                            _ = &mut *stop_rx => break,
                            _ = tokio::time::sleep(Duration::from_secs(P2P_IFACE_RETRY_SECS)) => continue,
                        }
                    }
                },
            };

            if !self.run_p2p_iface_loop(iface_path, stop_rx).await {
                break;
            }
            // Interface disappeared (e.g. suspend/resume); wait briefly before re-resolving.
            tokio::select! {
                _ = &mut *stop_rx => break,
                _ = tokio::time::sleep(Duration::from_secs(P2P_IFACE_RETRY_SECS)) => {}
            }
        }
        self.state.lock().await.listening = false;
    }

    /// Run the P2P event loop for a single `iface_path`.
    /// Returns `true` if the interface disappeared and should be re-resolved,
    /// or `false` if listening was stopped.
    async fn run_p2p_iface_loop(
        self: &Arc<Self>,
        iface_path: OwnedObjectPath,
        stop_rx: &mut oneshot::Receiver<()>,
    ) -> bool {
        let Ok(p2p) = self.uncached_proxy(iface_path.as_str(), WPA_P2P_IFACE).await else {
            warn!("Failed to create P2PDevice proxy for {}", iface_path.as_str());
            return true;
        };
        let Ok(iface_proxy) = self.uncached_proxy(iface_path.as_str(), WPA_INTERFACE_IFACE).await else {
            warn!("Failed to create Interface proxy for {}", iface_path.as_str());
            return true;
        };
        let wpa_proxy = self.uncached_proxy(WPA_PATH, WPA_IFACE).await.ok();

        let mut prov_pin = match p2p.receive_signal("ProvisionDiscoveryRequestDisplayPin").await {
            Ok(s) => s,
            Err(e) => {
                warn!("receive_signal(ProvisionDiscoveryRequestDisplayPin) failed: {e}");
                return true;
            }
        };
        let mut prov_pbc = match p2p.receive_signal("ProvisionDiscoveryPBCRequest").await {
            Ok(s) => s,
            Err(e) => {
                warn!("receive_signal(ProvisionDiscoveryPBCRequest) failed: {e}");
                return true;
            }
        };
        let mut go_req = match p2p.receive_signal("GONegotiationRequest").await {
            Ok(s) => s,
            Err(e) => {
                warn!("receive_signal(GONegotiationRequest) failed: {e}");
                return true;
            }
        };
        let mut inv_req = match p2p.receive_signal("InvitationReceived").await {
            Ok(s) => s,
            Err(e) => {
                warn!("receive_signal(InvitationReceived) failed: {e}");
                return true;
            }
        };
        let mut grp_started = match p2p.receive_signal("GroupStarted").await {
            Ok(s) => s,
            Err(e) => {
                warn!("receive_signal(GroupStarted) failed: {e}");
                return true;
            }
        };
        let mut grp_finished = match p2p.receive_signal("GroupFinished").await {
            Ok(s) => s,
            Err(e) => {
                warn!("receive_signal(GroupFinished) failed: {e}");
                return true;
            }
        };
        let mut grp_fail = match p2p.receive_signal("GroupFormationFailure").await {
            Ok(s) => s,
            Err(e) => {
                warn!("receive_signal(GroupFormationFailure) failed: {e}");
                return true;
            }
        };
        let mut go_neg_fail = match p2p.receive_signal("GONegotiationFailure").await {
            Ok(s) => s,
            Err(e) => {
                warn!("receive_signal(GONegotiationFailure) failed: {e}");
                return true;
            }
        };
        let mut wps_fail = match p2p.receive_signal("WpsFailed").await {
            Ok(s) => s,
            Err(e) => {
                warn!("receive_signal(WpsFailed) failed: {e}");
                return true;
            }
        };
        let mut prov_pbc_resp = p2p.receive_signal("ProvisionDiscoveryPBCResponse").await.ok();
        let mut prov_fail = p2p.receive_signal("ProvisionDiscoveryFailure").await.ok();
        let mut iface_props_changed = iface_proxy.receive_signal("PropertiesChanged").await.ok();
        let mut iface_removed = match wpa_proxy.as_ref() {
            Some(wpa) => wpa.receive_signal("InterfaceRemoved").await.ok(),
            None => None,
        };
        debug!("Subscribed to all P2PDevice D-Bus signals on {}", iface_path.as_str());

        let mut listen_refresh =
            tokio::time::interval(Duration::from_secs(P2P_LISTEN_INTERVAL_SECS));
        listen_refresh.tick().await;

        loop {
            tokio::select! {
                _ = &mut *stop_rx => return false,
                _ = listen_refresh.tick() => {
                    if let Err(e) = self.try_listen_if_idle(&p2p, &iface_proxy).await {
                        warn!("P2P Listen tick failed on {}: {e:#}", iface_path.as_str());
                        return true;
                    }
                }
                Some(sig) = async {
                    match iface_props_changed.as_mut() {
                        Some(s) => s.next().await,
                        None => std::future::pending().await,
                    }
                } => {
                    if let Ok(props) = sig.body().deserialize::<HashMap<String, zbus::OwnedVariant>>() {
                        let scanning_now = props
                            .get("Scanning")
                            .and_then(|v| bool::try_from(v.clone()).ok())
                            .unwrap_or(false);
                        let state_busy = props
                            .get("State")
                            .and_then(|v| String::try_from(v.clone()).ok())
                            .is_some_and(|s| is_sta_busy_state(&s));
                        if scanning_now || state_busy {
                            let idle = {
                                let st = self.state.lock().await;
                                st.active_group_path.is_none() && st.active_session_id.is_none()
                            };
                            if idle {
                                debug!("Yielding P2P Listen for STA scan/connect");
                                let _ = p2p.call::<_, _, ()>("StopFind", &()).await;
                            }
                        }
                    }
                }
                Some(sig) = async {
                    match iface_removed.as_mut() {
                        Some(s) => s.next().await,
                        None => std::future::pending().await,
                    }
                } => {
                    if let Ok(removed) = sig.body().deserialize::<OwnedObjectPath>()
                        && removed == iface_path
                    {
                        warn!("wpa_supplicant removed {}", iface_path.as_str());
                        return true;
                    }
                }
                Some(sig) = prov_pin.next() => {
                    match sig.body().deserialize::<(OwnedObjectPath, String)>() {
                        Ok((peer_path, pin)) => {
                            self.handle_incoming_pairing(peer_path, true, Some(pin), false, None)
                                .await;
                        }
                        Err(e) => warn!("ProvisionDiscoveryRequestDisplayPin deserialize failed: {e}"),
                    }
                }
                Some(sig) = prov_pbc.next() => {
                    match sig.body().deserialize::<OwnedObjectPath>() {
                        Ok(peer_path) => {
                            self.handle_incoming_pairing(peer_path, false, None, false, None)
                                .await;
                        }
                        Err(e) => warn!("ProvisionDiscoveryPBCRequest deserialize failed: {e}"),
                    }
                }
                Some(sig) = go_req.next() => {
                    match sig.body().deserialize::<(OwnedObjectPath, u16, u8)>() {
                        Ok((peer_path, dev_passwd_id, _go_intent)) => {
                            // dev_passwd_id 0x0004 = PushButton (PBC)
                            let use_pin = if dev_passwd_id == 0x0004 {
                                false
                            } else {
                                matches!(
                                    self.state.lock().await.preferred_pairing,
                                    PairingPreference::PinDisplay
                                )
                            };
                            self.handle_incoming_pairing(peer_path, use_pin, None, false, None)
                                .await;
                        }
                        Err(e) => warn!("GONegotiationRequest deserialize failed: {e}"),
                    }
                }
                Some(sig) = inv_req.next() => {
                    match sig.body().deserialize::<HashMap<String, zbus::OwnedVariant>>() {
                        Ok(props) => self.handle_invitation_received(&iface_path, props).await,
                        Err(e) => warn!("InvitationReceived deserialize failed: {e}"),
                    }
                }
                Some(sig) = grp_started.next() => {
                    match sig.body().deserialize::<HashMap<String, zbus::OwnedVariant>>() {
                        Ok(props) => self.handle_group_started(props).await,
                        Err(e) => warn!("GroupStarted deserialize failed: {e}"),
                    }
                }
                Some(sig) = grp_fail.next() => {
                    let reason = sig.body().deserialize::<String>().unwrap_or_default();
                    warn!("P2P GroupFormationFailure: {reason}");
                    let sid = self.state.lock().await.active_session_id.take();
                    if let Some(session_id) = sid {
                        let _ = self.events_tx.send(SysP2pEvent::GroupEnded {
                            session_id,
                            reason: Some(format!("Group formation failed: {reason}")),
                        });
                    }
                    if let Err(e) = self.try_listen_if_idle(&p2p, &iface_proxy).await {
                        warn!("P2P Listen after GroupFormationFailure failed: {e:#}");
                        return true;
                    }
                }
                Some(sig) = go_neg_fail.next() => {
                    let props = sig.body().deserialize::<HashMap<String, zbus::OwnedVariant>>();
                    warn!("P2P GONegotiationFailure: {props:?}");
                    let sid = self.state.lock().await.active_session_id.take();
                    if let Some(session_id) = sid {
                        let _ = self.events_tx.send(SysP2pEvent::GroupEnded {
                            session_id,
                            reason: Some("GO negotiation failed".into()),
                        });
                    }
                    if let Err(e) = self.try_listen_if_idle(&p2p, &iface_proxy).await {
                        warn!("P2P Listen after GONegotiationFailure failed: {e:#}");
                        return true;
                    }
                }
                Some(sig) = wps_fail.next() => {
                    let info = sig.body().deserialize::<(String, HashMap<String, zbus::OwnedVariant>)>();
                    warn!("P2P WpsFailed: {info:?}");
                }
                Some(_sig) = async {
                    match prov_pbc_resp.as_mut() {
                        Some(s) => s.next().await,
                        None => std::future::pending().await,
                    }
                } => {
                    debug!("P2P ProvisionDiscoveryPBCResponse received");
                }
                Some(sig) = async {
                    match prov_fail.as_mut() {
                        Some(s) => s.next().await,
                        None => std::future::pending().await,
                    }
                } => {
                    let status = sig.body().deserialize::<(OwnedObjectPath, i32)>().map(|(_, s)| s).unwrap_or(-1);
                    warn!("P2P ProvisionDiscoveryFailure status={status}");
                }
                Some(_) = grp_finished.next() => {
                    let (sid, dhcp_stop) = {
                        let mut st = self.state.lock().await;
                        st.active_group_path = None;
                        (st.active_session_id.take(), st.dhcp_stop_tx.take())
                    };
                    if let Some(tx) = dhcp_stop {
                        let _ = tx.send(());
                    }
                    if let Some(session_id) = sid {
                        let _ = self.events_tx.send(SysP2pEvent::GroupEnded {
                            session_id,
                            reason: Some("P2P group finished".into()),
                        });
                    }
                    if let Err(e) = self.try_listen_if_idle(&p2p, &iface_proxy).await {
                        warn!("P2P Listen after GroupFinished failed: {e:#}");
                        return true;
                    }
                }
            }
        }
    }

    async fn handle_invitation_received(
        &self,
        iface_path: &OwnedObjectPath,
        props: HashMap<String, zbus::OwnedVariant>,
    ) {
        let Some(sa) = props.get("sa").and_then(|v| Vec::<u8>::try_from(v.clone()).ok()) else {
            warn!("InvitationReceived missing 'sa' (keys: {:?})", props.keys().collect::<Vec<_>>());
            return;
        };
        if sa.len() != 6 {
            return;
        }
        let hex_mac = format!(
            "{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
            sa[0], sa[1], sa[2], sa[3], sa[4], sa[5]
        );
        let peer_path_str = format!("{}/Peers/{hex_mac}", iface_path.as_str());
        let Ok(peer_path) = OwnedObjectPath::try_from(peer_path_str) else {
            return;
        };
        // When wpa_supplicant logs `unknown-network`, it already replied FAIL_UNKNOWN_GROUP
        // to the peer's persistent-group Invitation, so no GO is active on the air.
        // Fall back to ProvisionDiscoveryRequest + GO Negotiation (go_intent=0).
        let join_go = false;
        let op_freq = props
            .get("op_freq")
            .and_then(|v| i32::try_from(v.clone()).ok())
            .or_else(|| {
                props
                    .get("op_freq")
                    .and_then(|v| u32::try_from(v.clone()).ok())
                    .map(|f| f as i32)
            });
        // Invitations (active-GO joins) use WPS PBC.
        let use_pin = false;
        debug!(
            "Received P2P Invitation from {hex_mac} (join_go={join_go}, use_pin={use_pin}, op_freq={op_freq:?}, keys={:?})",
            props.keys().collect::<Vec<_>>()
        );
        self.handle_incoming_pairing(peer_path, use_pin, None, join_go, op_freq)
            .await;
    }

    async fn handle_incoming_pairing(
        &self,
        peer_path: OwnedObjectPath,
        use_pin: bool,
        provided_pin: Option<String>,
        join_go: bool,
        op_freq: Option<i32>,
    ) {
        let peer_name = self.read_peer_name(&peer_path).await;
        let session_id = format!("p2p-{}", peer_path.as_str().rsplit('/').next().unwrap_or("peer"));
        let (pin, wps_method) = if use_pin {
            let resolved = provided_pin
                .filter(|p| !p.is_empty())
                .unwrap_or_else(generate_wps_pin);
            (Some(resolved), "display")
        } else {
            (None, "pbc")
        };

        {
            let mut st = self.state.lock().await;
            let now = Instant::now();
            st.pending_pairing
                .retain(|_, p| now.duration_since(p.created_at) < Duration::from_secs(60));
            if st.active_session_id.as_deref() == Some(session_id.as_str())
                || st.pending_pairing.contains_key(&session_id)
            {
                return;
            }
            st.pending_pairing.insert(
                session_id.clone(),
                PendingPairing {
                    peer_path,
                    peer_name: peer_name.clone(),
                    pin: pin.clone(),
                    wps_method,
                    join_go,
                    op_freq,
                    created_at: now,
                },
            );
        }

        let _ = self.events_tx.send(SysP2pEvent::IncomingPairing {
            session_id,
            peer_name,
            pin,
        });
    }

    async fn handle_group_started(&self, props: HashMap<String, zbus::OwnedVariant>) {
        let iface_obj = props
            .get("interface_object")
            .and_then(|v| OwnedObjectPath::try_from(v.clone()).ok());
        let group_obj = props
            .get("group_object")
            .and_then(|v| OwnedObjectPath::try_from(v.clone()).ok());
        let role = props
            .get("role")
            .and_then(|v| String::try_from(v.clone()).ok())
            .unwrap_or_else(|| "client".into());

        let iface = if let Some(ref io) = iface_obj {
            if let Ok(p) = self
                .uncached_proxy(io.as_str(), "fi.w1.wpa_supplicant1.Interface")
                .await
            {
                p.get_property::<String>("Ifname")
                    .await
                    .unwrap_or_else(|_| "p2p-wlan0-0".to_string())
            } else {
                "p2p-wlan0-0".to_string()
            }
        } else {
            "p2p-wlan0-0".to_string()
        };

        let parse_ipv4_prop = |key: &str| -> Option<Ipv4Addr> {
            let bytes = props
                .get(key)
                .and_then(|v| Vec::<u8>::try_from(v.clone()).ok())?;
            if bytes.len() == 4 && bytes != [0, 0, 0, 0] {
                Some(Ipv4Addr::new(bytes[0], bytes[1], bytes[2], bytes[3]))
            } else {
                None
            }
        };
        let assigned_ip = parse_ipv4_prop("IpAddr").or_else(|| parse_ipv4_prop("ip_addr"));
        let assigned_mask = parse_ipv4_prop("IpAddrMask")
            .or_else(|| parse_ipv4_prop("ip_mask"))
            .unwrap_or(Ipv4Addr::new(255, 255, 255, 0));
        let assigned_go = parse_ipv4_prop("IpAddrGo").or_else(|| parse_ipv4_prop("go_ip_addr"));

        let is_go = role.eq_ignore_ascii_case("GO");
        info!(
            "P2P GroupStarted on {iface} (role={role}, assigned_ip={assigned_ip:?}, assigned_go={assigned_go:?}, keys={:?})",
            props.keys().collect::<Vec<_>>()
        );
        let (session_id, source_waiter, prev_dhcp) = {
            let mut st = self.state.lock().await;
            st.active_group_path = group_obj;
            (
                st.active_session_id
                    .clone()
                    .unwrap_or_else(|| format!("p2p-{iface}")),
                st.source_group_waiter.take(),
                st.dhcp_stop_tx.take(),
            )
        };
        if let Some(tx) = prev_dhcp {
            let _ = tx.send(());
        }

        let ipv4_res = if !is_go
            && let (Some(local), Some(go)) = (assigned_ip, assigned_go)
        {
            net::set_iface_ipv4(&iface, local, assigned_mask)
                .map(|()| (IpAddr::V4(local), IpAddr::V4(go), None))
        } else {
            setup_p2p_ipv4(&iface, is_go).await
        };

        match ipv4_res {
            Ok((local_ip, peer_ip, dhcp_stop)) => {
                if let Some(tx) = dhcp_stop {
                    self.state.lock().await.dhcp_stop_tx = Some(tx);
                }
                if let Some(waiter) = source_waiter {
                    info!("P2P Source ready on {iface} (local={local_ip}, peer={peer_ip})");
                    let _ = waiter.send(Ok((peer_ip, local_ip, iface)));
                    return;
                }
                info!("P2P GroupReady on {iface} (local={local_ip}, peer={peer_ip})");
                let _ = self.events_tx.send(SysP2pEvent::GroupReady {
                    session_id,
                    peer_name: "Miracast Source".into(),
                    peer_ip,
                    local_ip,
                    iface,
                    control_port: 7236,
                });
            }
            Err(e) => {
                warn!("Failed to configure IPv4 on {iface}: {e:#}");
                {
                    let mut st = self.state.lock().await;
                    st.active_group_path = None;
                    st.active_session_id = None;
                }
                if let Ok(iface_path) = self.find_p2p_interface().await
                    && let Ok(p2p) = self.uncached_proxy(iface_path.as_str(), WPA_P2P_IFACE).await
                {
                    let _: () = p2p.call("Disconnect", &()).await.unwrap_or(());
                }
                if let Some(waiter) = source_waiter {
                    let _ = waiter.send(Err(e));
                    return;
                }
                let _ = self.events_tx.send(SysP2pEvent::GroupEnded {
                    session_id,
                    reason: Some(format!("IPv4 setup failed: {e}")),
                });
            }
        }
    }
}

async fn setup_p2p_ipv4(
    iface: &str,
    is_go: bool,
) -> Result<(IpAddr, IpAddr, Option<oneshot::Sender<()>>)> {
    if is_go {
        net::set_iface_ipv4(
            iface,
            Ipv4Addr::new(192, 168, 49, 1),
            Ipv4Addr::new(255, 255, 255, 0),
        )?;
        let (stop_tx, stop_rx) = oneshot::channel();
        let iface_owned = iface.to_string();
        std::thread::spawn(move || {
            net::run_minimal_dhcp_server(&iface_owned, stop_rx);
        });
        return Ok((
            IpAddr::V4(Ipv4Addr::new(192, 168, 49, 1)),
            IpAddr::V4(Ipv4Addr::new(192, 168, 49, 2)),
            Some(stop_tx),
        ));
    }

    let iface_owned = iface.to_string();
    let (local_ip, peer_ip) = tokio::task::spawn_blocking(move || net::run_minimal_dhcp_client(&iface_owned))
        .await??;
    Ok((local_ip, peer_ip, None))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generates_valid_wps_pin() {
        for _ in 0..20 {
            let pin = generate_wps_pin();
            assert_eq!(pin.len(), 8);
            assert!(validate_wps_pin(&pin));
        }
        assert!(validate_wps_pin("12345670"));
        assert!(!validate_wps_pin("12345671"));
    }

    #[test]
    fn maps_wps_config_methods_to_pairing_mode() {
        assert_eq!(pairing_mode_from_wps(None), PairingMode::Unknown);
        assert_eq!(pairing_mode_from_wps(Some(0x0080)), PairingMode::PbcOnly);
        assert_eq!(pairing_mode_from_wps(Some(0x0004)), PairingMode::PinRequired);
        assert_eq!(pairing_mode_from_wps(Some(0x0008)), PairingMode::PinRequired);
        assert_eq!(pairing_mode_from_wps(Some(0x0100)), PairingMode::PinRequired);
        assert_eq!(pairing_mode_from_wps(Some(0x0188)), PairingMode::PinOrPbc);
    }

    #[test]
    fn detects_sta_busy_states() {
        for busy in [
            "scanning",
            "authenticating",
            "associating",
            "associated",
            "4way_handshake",
            "group_handshake",
        ] {
            assert!(is_sta_busy_state(busy), "expected {busy} to be busy");
        }
        for idle in ["completed", "disconnected", "inactive", "interface_disabled"] {
            assert!(!is_sta_busy_state(idle), "expected {idle} to be idle");
        }
    }
}
