use std::net::IpAddr;
use std::process::Stdio;
use std::sync::Arc;

use anyhow::Result;
use tokio::process::Child;
use tokio::sync::{Mutex, mpsc, oneshot};
use tracing::{error, info, warn};

use crate::config::ReceiverConfig;
use crate::receiver::notify::{NotificationOutcome, PairingNotification};
use crate::receiver::{PairingInfo, ReceiverBackend, ReceiverEvent};
use crate::types::{CastState, SinkProtocol};

pub type StateCallback = Arc<dyn Fn(CastState) + Send + Sync>;

struct ActiveSession {
    backend_idx: usize,
    session_id: String,
    viewer_kill_tx: Option<oneshot::Sender<()>>,
}

struct SupervisorInner {
    enabled: bool,
    listening: bool,
    paused_for_outgoing: bool,
    scan_pause_count: usize,
    active_session: Option<ActiveSession>,
}

pub struct ReceiverSupervisor {
    config: ReceiverConfig,
    backends: Vec<Arc<dyn ReceiverBackend>>,
    inner: Mutex<SupervisorInner>,
    on_state_change: StateCallback,
}

impl ReceiverSupervisor {
    pub fn new(
        config: ReceiverConfig,
        backends: Vec<Arc<dyn ReceiverBackend>>,
        on_state_change: StateCallback,
    ) -> Arc<Self> {
        let enabled = config.enabled;
        Arc::new(Self {
            config,
            backends,
            inner: Mutex::new(SupervisorInner {
                enabled,
                listening: false,
                paused_for_outgoing: false,
                scan_pause_count: 0,
                active_session: None,
            }),
            on_state_change,
        })
    }

    pub fn protocols(&self) -> Vec<SinkProtocol> {
        self.backends.iter().map(|b| b.protocol()).collect()
    }

    pub async fn status(&self) -> (bool, bool, Vec<SinkProtocol>) {
        let st = self.inner.lock().await;
        (st.enabled, st.listening, self.protocols())
    }

    pub async fn set_enabled(self: &Arc<Self>, enabled: bool) -> Result<()> {
        {
            let mut st = self.inner.lock().await;
            st.enabled = enabled;
        }
        if enabled {
            self.start_listening_if_idle().await;
        } else {
            self.stop_active_and_listen().await;
        }
        Ok(())
    }

    pub fn start_listening_if_idle(
        self: &Arc<Self>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
        let should_start = {
            let mut st = self.inner.lock().await;
            if !st.enabled
                || st.paused_for_outgoing
                || st.scan_pause_count > 0
                || st.listening
                || st.active_session.is_some()
            {
                false
            } else {
                st.listening = true;
                true
            }
        };
        if !should_start {
            return;
        }

        let (agg_tx, mut agg_rx) = mpsc::unbounded_channel::<(usize, ReceiverEvent)>();
        let mut started_any = false;
        for (idx, backend) in self.backends.iter().enumerate() {
            let (b_tx, mut b_rx) = mpsc::unbounded_channel();
            if let Err(e) = backend.start_listening(b_tx).await {
                warn!("Receiver {} failed to start listening: {e:#}", backend.protocol());
                continue;
            }
            started_any = true;
            let agg_tx = agg_tx.clone();
            tokio::spawn(async move {
                while let Some(ev) = b_rx.recv().await {
                    if agg_tx.send((idx, ev)).is_err() {
                        break;
                    }
                }
            });
        }
        drop(agg_tx);
        if !started_any {
            self.inner.lock().await.listening = false;
            return;
        }

        let this = Arc::clone(self);
        tokio::spawn(async move {
            while let Some((idx, ev)) = agg_rx.recv().await {
                this.handle_backend_event(idx, ev).await;
            }
        });
        })
    }

    pub async fn pause_for_outgoing(&self) {
        let (should_stop, session) = {
            let mut st = self.inner.lock().await;
            st.paused_for_outgoing = true;
            let was_listening = st.listening;
            st.listening = false;
            (was_listening, st.active_session.take())
        };
        if let Some(mut sess) = session {
            if let Some(tx) = sess.viewer_kill_tx.take() {
                let _ = tx.send(());
            }
            if let Some(backend) = self.backends.get(sess.backend_idx) {
                let _ = backend.disconnect_session(&sess.session_id).await;
            }
        }
        if should_stop {
            for b in &self.backends {
                let _ = b.stop_listening().await;
            }
        }
    }

    pub async fn resume_after_outgoing(self: &Arc<Self>) {
        {
            let mut st = self.inner.lock().await;
            st.paused_for_outgoing = false;
        }
        self.start_listening_if_idle().await;
    }

    /// Pause idle receiver listening while the TUI is open so Miracast P2P Source discovery
    /// can run. Returns `true` if P2P radio is now free for scanning (i.e. no active incoming session).
    pub async fn pause_for_tui_scan(&self) -> bool {
        let (should_stop, has_active) = {
            let mut st = self.inner.lock().await;
            st.scan_pause_count = st.scan_pause_count.saturating_add(1);
            let has_active = st.active_session.is_some();
            if !has_active && st.listening {
                st.listening = false;
                (true, false)
            } else {
                (false, has_active)
            }
        };
        if should_stop {
            for b in &self.backends {
                let _ = b.stop_listening().await;
            }
        }
        !has_active
    }

    /// Resume receiver listening when a TUI client closes.
    pub async fn resume_after_tui_scan(self: &Arc<Self>) {
        let count_zero = {
            let mut st = self.inner.lock().await;
            st.scan_pause_count = st.scan_pause_count.saturating_sub(1);
            st.scan_pause_count == 0
        };
        if count_zero {
            self.start_listening_if_idle().await;
        }
    }

    pub async fn stop_active_session(self: &Arc<Self>) {
        let session = {
            let mut st = self.inner.lock().await;
            st.active_session.take()
        };
        if let Some(mut sess) = session {
            if let Some(tx) = sess.viewer_kill_tx.take() {
                let _ = tx.send(());
            }
            if let Some(backend) = self.backends.get(sess.backend_idx) {
                let _ = backend.disconnect_session(&sess.session_id).await;
            }
            (self.on_state_change)(CastState::Idle);
        }
        self.start_listening_if_idle().await;
    }

    async fn stop_active_and_listen(&self) {
        let session = {
            let mut st = self.inner.lock().await;
            st.listening = false;
            st.active_session.take()
        };
        if let Some(mut sess) = session {
            if let Some(tx) = sess.viewer_kill_tx.take() {
                let _ = tx.send(());
            }
            if let Some(backend) = self.backends.get(sess.backend_idx) {
                let _ = backend.disconnect_session(&sess.session_id).await;
            }
            (self.on_state_change)(CastState::Idle);
        }
        for b in &self.backends {
            let _ = b.stop_listening().await;
        }
    }

    async fn handle_backend_event(self: &Arc<Self>, backend_idx: usize, ev: ReceiverEvent) {
        let proto = self.backends[backend_idx].protocol();
        match ev {
            ReceiverEvent::IncomingPairing {
                session_id,
                peer_name,
                pairing_info,
            } => {
                info!("Incoming {proto} pairing from {peer_name} (session={session_id})");
                (self.on_state_change)(CastState::Receiving {
                    peer_name: peer_name.clone(),
                    protocol: proto,
                    stage: "Pairing".into(),
                });

                let backend = Arc::clone(&self.backends[backend_idx]);
                let auto_pbc = self.config.auto_accept_pbc;
                let this = Arc::clone(self);

                tokio::spawn(async move {
                    match pairing_info {
                        PairingInfo::DisplayPin { pin } => {
                            let mut notif = PairingNotification::show_pin(&peer_name, &pin).await.ok();
                            // Display PIN: accept immediately so wpa_supplicant starts GO/WPS with this PIN,
                            // while allowing the user to click Decline on the notification.
                            if let Err(e) = backend.respond_pairing(&session_id, true).await {
                                warn!("Failed to accept PIN pairing: {e:#}");
                                if let Some(n) = notif {
                                    n.close().await;
                                }
                                (this.on_state_change)(CastState::Idle);
                                return;
                            }
                            if let Some(ref mut n) = notif {
                                let outcome = n.wait_outcome().await;
                                if outcome == NotificationOutcome::Declined {
                                    let _ = backend.disconnect_session(&session_id).await;
                                    (this.on_state_change)(CastState::Idle);
                                }
                            }
                        }
                        PairingInfo::PushButton => {
                            if auto_pbc {
                                let _ = backend.respond_pairing(&session_id, true).await;
                                return;
                            }
                            let accepted = match PairingNotification::show_pbc(&peer_name).await {
                                Ok(mut n) => {
                                    let out = n.wait_outcome().await;
                                    n.close().await;
                                    out == NotificationOutcome::Accepted
                                }
                                Err(e) => {
                                    warn!("Failed to show PBC notification: {e:#}");
                                    false
                                }
                            };
                            if let Err(e) = backend.respond_pairing(&session_id, accepted).await {
                                warn!("Failed to respond to PBC pairing: {e:#}");
                            }
                            if !accepted {
                                (this.on_state_change)(CastState::Idle);
                            }
                        }
                    }
                });
            }
            ReceiverEvent::SessionReady {
                session_id,
                peer_name,
                peer_ip,
                rtp_port,
                uibc_port,
                width,
                height,
                fps,
            } => {
                info!(
                    "Receiver session ready: {peer_name} ({peer_ip}:{rtp_port}, uibc={uibc_port:?}, {width}x{height}@{fps})"
                );
                match spawn_viewer(rtp_port, peer_ip, &peer_name, uibc_port) {
                    Ok(mut child) => {
                        let (kill_tx, mut kill_rx) = oneshot::channel();
                        {
                            let mut st = self.inner.lock().await;
                            st.active_session = Some(ActiveSession {
                                backend_idx,
                                session_id: session_id.clone(),
                                viewer_kill_tx: Some(kill_tx),
                            });
                        }
                        (self.on_state_change)(CastState::Receiving {
                            peer_name,
                            protocol: proto,
                            stage: format!("Playing ({width}x{height}@{fps})"),
                        });

                        let this = Arc::clone(self);
                        let sid = session_id.clone();
                        tokio::spawn(async move {
                            tokio::select! {
                                _ = &mut kill_rx => {
                                    let _ = child.kill().await;
                                    let _ = child.wait().await;
                                }
                                _ = child.wait() => {
                                    let still_active = {
                                        let st = this.inner.lock().await;
                                        st.active_session.as_ref().is_some_and(|s| s.session_id == sid)
                                    };
                                    if still_active {
                                        info!("Viewer exited; tearing down receiver session {sid}");
                                        Box::pin(this.stop_active_session()).await;
                                    }
                                }
                            }
                        });
                    }
                    Err(e) => {
                        error!("Failed to spawn karsten viewer: {e:#}");
                        let _ = self.backends[backend_idx]
                            .disconnect_session(&session_id)
                            .await;
                        (self.on_state_change)(CastState::Idle);
                    }
                }
            }
            ReceiverEvent::SessionEnded { session_id, reason } => {
                info!("Receiver session {session_id} ended: {reason:?}");
                let should_clear = {
                    let st = self.inner.lock().await;
                    st.active_session
                        .as_ref()
                        .is_some_and(|s| s.session_id == session_id)
                };
                if should_clear {
                    self.stop_active_session().await;
                } else {
                    (self.on_state_change)(CastState::Idle);
                }
            }
        }
    }
}

fn spawn_viewer(
    rtp_port: u16,
    peer_ip: IpAddr,
    peer_name: &str,
    uibc_port: Option<u16>,
) -> Result<Child> {
    let exe = std::env::current_exe().unwrap_or_else(|_| "karsten".into());
    let karsten_bin = exe
        .parent()
        .map(|p| p.join("karsten"))
        .filter(|p| p.exists())
        .unwrap_or_else(|| "karsten".into());

    let mut args = vec![
        "viewer".to_string(),
        "--port".to_string(),
        rtp_port.to_string(),
        "--peer".to_string(),
        peer_ip.to_string(),
        "--title".to_string(),
        peer_name.to_string(),
    ];
    if let Some(port) = uibc_port {
        args.push("--uibc-port".to_string());
        args.push(port.to_string());
    }

    let child = tokio::process::Command::new(karsten_bin)
        .args(&args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()?;

    Ok(child)
}
