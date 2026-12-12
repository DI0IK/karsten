use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{Mutex, broadcast, mpsc, watch};
use tracing::{error, info, warn};

use crate::capture::{CompositorBackend, detect_compositor};
use crate::config::Config;
use crate::ipc::{DaemonEvent, Request, Response, socket_path};
use crate::media::{self, ActivePipeline};
use crate::protocol::airplay::AirPlayBackend;
use crate::protocol::chromecast::ChromecastBackend;
use crate::protocol::mdns::MdnsRegistry;
use crate::protocol::miracast::MiracastBackend;
use crate::protocol::miracast::p2p_sink::MiracastSinkBackend;
use crate::protocol::ms_mice::MsMiceBackend;
use crate::protocol::ms_mice::receiver::MsMiceReceiver;
use crate::protocol::{BackendEvent, ConnectParams, SinkBackend};
use crate::receiver::ReceiverBackend;
use crate::receiver::supervisor::ReceiverSupervisor;
use crate::types::{CaptureMode, CastState, SinkInfo, SinkProtocol};

struct DaemonState {
    sinks_by_protocol: HashMap<SinkProtocol, Vec<SinkInfo>>,
    cast_state: CastState,
    active_pipeline: Option<ActivePipeline>,
    active_backend_idx: Option<usize>,
    session_gen: u64,
    connect_cancel: Option<watch::Sender<bool>>,
}

impl DaemonState {
    fn merged_sinks(&self) -> Vec<SinkInfo> {
        let mut all: Vec<SinkInfo> = self
            .sinks_by_protocol
            .values()
            .flat_map(|v| v.iter().cloned())
            .collect();
        all.sort_by_key(|a| a.name.to_lowercase());
        all
    }
}

pub struct Daemon {
    backends: Vec<Arc<dyn SinkBackend>>,
    mdns: Option<MdnsRegistry>,
    compositor: Box<dyn CompositorBackend>,
    receiver: Arc<ReceiverSupervisor>,
    state: Mutex<DaemonState>,
    op_lock: Mutex<()>,
    discovery_tx: Mutex<Option<mpsc::UnboundedSender<(SinkProtocol, BackendEvent)>>>,
    events_tx: broadcast::Sender<DaemonEvent>,
}

impl Daemon {
    pub async fn new() -> Result<Arc<Self>> {
        let mut backends: Vec<Arc<dyn SinkBackend>> = Vec::new();

        match MiracastBackend::new().await {
            Ok(b) => backends.push(Arc::new(b)),
            Err(e) => warn!("Miracast P2P backend unavailable: {e:#}"),
        }

        let mdns = match MdnsRegistry::new() {
            Ok(mdns) => {
                backends.push(Arc::new(MsMiceBackend::new(mdns.clone())));
                backends.push(Arc::new(ChromecastBackend::new(mdns.clone())));
                backends.push(Arc::new(AirPlayBackend::new(mdns.clone())));
                Some(mdns)
            }
            Err(e) => {
                warn!("mDNS discovery unavailable (MS-MICE/Chromecast/AirPlay disabled): {e:#}");
                None
            }
        };

        let config = Config::load();
        let mut recv_backends: Vec<Arc<dyn ReceiverBackend>> = Vec::new();
        for proto in &config.receiver.protocols {
            match proto {
                SinkProtocol::MiracastP2p => {
                    recv_backends.push(Arc::new(MiracastSinkBackend::new(
                        config.receiver.device_name.clone(),
                        config.receiver.preferred_pairing,
                    )));
                }
                SinkProtocol::MsMice => {
                    if let Some(ref mdns_reg) = mdns {
                        recv_backends.push(Arc::new(MsMiceReceiver::new(
                            mdns_reg.clone(),
                            config.receiver.device_name.clone(),
                        )));
                    }
                }
                _ => {}
            }
        }

        let compositor = detect_compositor();
        info!("Detected compositor backend: {}", compositor.name());

        let (events_tx, _) = broadcast::channel(64);
        let (recv_state_tx, mut recv_state_rx) = mpsc::unbounded_channel::<CastState>();
        let receiver = ReceiverSupervisor::new(
            config.receiver,
            recv_backends,
            Arc::new(move |st| {
                let _ = recv_state_tx.send(st);
            }),
        );

        let daemon = Arc::new(Self {
            backends,
            mdns,
            compositor,
            receiver,
            state: Mutex::new(DaemonState {
                sinks_by_protocol: HashMap::new(),
                cast_state: CastState::Idle,
                active_pipeline: None,
                active_backend_idx: None,
                session_gen: 0,
                connect_cancel: None,
            }),
            op_lock: Mutex::new(()),
            discovery_tx: Mutex::new(None),
            events_tx,
        });

        let this_recv = Arc::clone(&daemon);
        tokio::spawn(async move {
            while let Some(next) = recv_state_rx.recv().await {
                let mut st = this_recv.state.lock().await;
                if matches!(st.cast_state, CastState::Idle | CastState::Receiving { .. }) {
                    st.cast_state = next.clone();
                    let _ = this_recv
                        .events_tx
                        .send(DaemonEvent::StateChanged { state: next });
                }
            }
        });

        daemon.receiver.start_listening_if_idle().await;
        daemon.start_discovery_all().await;
        Ok(daemon)
    }

    async fn spawn_backend_discovery(
        backend: &Arc<dyn SinkBackend>,
        agg_tx: &mpsc::UnboundedSender<(SinkProtocol, BackendEvent)>,
    ) {
        let proto = backend.protocol();
        let (b_tx, mut b_rx) = mpsc::unbounded_channel();
        if let Err(e) = backend.start_discovery(b_tx).await {
            warn!("Discovery failed for {proto}: {e}");
            return;
        }
        let agg_tx = agg_tx.clone();
        tokio::spawn(async move {
            while let Some(ev) = b_rx.recv().await {
                if agg_tx.send((proto, ev)).is_err() {
                    break;
                }
            }
        });
    }

    async fn start_discovery_all(self: &Arc<Self>) {
        if self.discovery_tx.lock().await.is_some() {
            // Discovery aggregator is already running; only refresh Miracast P2P find.
            self.restart_miracast_discovery().await;
            return;
        }

        let (tx, mut rx) = mpsc::unbounded_channel();
        *self.discovery_tx.lock().await = Some(tx.clone());

        for backend in &self.backends {
            Self::spawn_backend_discovery(backend, &tx).await;
        }

        let this = Arc::clone(self);
        tokio::spawn(async move {
            while let Some((proto, ev)) = rx.recv().await {
                match ev {
                    BackendEvent::SinksChanged(sinks) => {
                        let merged = {
                            let mut st = this.state.lock().await;
                            st.sinks_by_protocol.insert(proto, sinks);
                            st.merged_sinks()
                        };
                        let _ = this.events_tx.send(DaemonEvent::SinksUpdated { sinks: merged });
                    }
                    BackendEvent::StageUpdate(stage) => {
                        let mut st = this.state.lock().await;
                        if let CastState::Connecting {
                            sink_name,
                            protocol,
                            ..
                        } = &st.cast_state
                        {
                            let next = CastState::Connecting {
                                sink_name: sink_name.clone(),
                                protocol: *protocol,
                                stage,
                            };
                            st.cast_state = next.clone();
                            let _ = this.events_tx.send(DaemonEvent::StateChanged { state: next });
                        }
                    }
                    BackendEvent::Disconnected(reason) => {
                        warn!("Backend {proto} disconnected: {reason:?}");
                        let sess_gen = this.state.lock().await.session_gen;
                        let _ = this.disconnect_internal(Some(sess_gen)).await;
                    }
                }
            }
        });
    }

    async fn restart_miracast_discovery(&self) {
        let Some(tx) = self.discovery_tx.lock().await.clone() else {
            return;
        };
        for backend in &self.backends {
            if backend.protocol() == SinkProtocol::MiracastP2p {
                Self::spawn_backend_discovery(backend, &tx).await;
            }
        }
    }

    async fn set_state(&self, state: CastState) {
        self.state.lock().await.cast_state = state.clone();
        let _ = self.events_tx.send(DaemonEvent::StateChanged { state });
    }

    async fn refresh_sinks(&self) -> Result<Vec<SinkInfo>> {
        let mut map = HashMap::new();
        for backend in &self.backends {
            if let Ok(list) = backend.list_sinks().await {
                map.insert(backend.protocol(), list);
            }
        }
        let mut st = self.state.lock().await;
        st.sinks_by_protocol = map;
        Ok(st.merged_sinks())
    }

    async fn find_backend_for_sink(&self, sink_id: &str) -> Option<(usize, SinkInfo)> {
        let sinks = self.refresh_sinks().await.ok()?;
        let sink = sinks
            .into_iter()
            .find(|s| s.id.eq_ignore_ascii_case(sink_id) || s.name.eq_ignore_ascii_case(sink_id))?;
        let idx = self
            .backends
            .iter()
            .position(|b| b.protocol() == sink.protocol)?;
        Some((idx, sink))
    }

    pub async fn shutdown(self: &Arc<Self>) {
        info!("Shutting down karstend, cleaning up active sessions");
        let _ = self.receiver.set_enabled(false).await;
        let _ = self.disconnect_internal(None).await;
        if let Some(mdns) = &self.mdns {
            mdns.shutdown();
        }
        for backend in &self.backends {
            let _ = tokio::time::timeout(Duration::from_secs(1), backend.stop_discovery()).await;
        }
    }

    async fn signal_connect_cancel(&self) {
        if let Some(tx) = self.state.lock().await.connect_cancel.take() {
            let _ = tx.send(true);
        }
    }

    async fn disconnect_locked(&self, expected_gen: Option<u64>) -> Result<bool> {
        let (pipeline, backend_idx) = {
            let mut st = self.state.lock().await;
            if let Some(g) = expected_gen
                && st.session_gen != g {
                    return Ok(false);
                }
            st.session_gen = st.session_gen.wrapping_add(1);
            st.connect_cancel = None;
            (st.active_pipeline.take(), st.active_backend_idx.take())
        };

        // Disconnect the protocol backend first so network ports/listeners and channels
        // (RTSP 7236, UIBC 19001, AirPlay/Cast) close immediately before joining threads.
        let mut was_miracast = false;
        if let Some(idx) = backend_idx
            && let Some(b) = self.backends.get(idx) {
                was_miracast = b.protocol() == SinkProtocol::MiracastP2p;
                if tokio::time::timeout(Duration::from_secs(3), b.disconnect())
                    .await
                    .is_err()
                {
                    warn!("Timed out waiting for {} backend disconnect", b.protocol());
                }
            }

        if let Some(p) = pipeline {
            let stop_res = tokio::time::timeout(
                Duration::from_secs(5),
                tokio::task::spawn_blocking(move || p.stop()),
            )
            .await;
            if stop_res.is_err() {
                warn!("Timed out stopping media pipeline");
            }
        }

        self.set_state(CastState::Idle).await;
        Ok(was_miracast)
    }

    async fn disconnect_internal(self: &Arc<Self>, expected_gen: Option<u64>) -> Result<()> {
        self.signal_connect_cancel().await;
        let _guard = self.op_lock.lock().await;
        let was_miracast = self.disconnect_locked(expected_gen).await?;
        if was_miracast {
            self.restart_miracast_discovery().await;
        }
        self.receiver.resume_after_outgoing().await;
        Ok(())
    }

    async fn handle_connect(
        self: &Arc<Self>,
        sink_id: String,
        pin: Option<String>,
        mode: CaptureMode,
        audio: bool,
        touch: bool,
    ) -> Result<()> {
        self.receiver.pause_for_outgoing().await;
        self.signal_connect_cancel().await;
        let _guard = self.op_lock.lock().await;

        let needs_disconnect = {
            let st = self.state.lock().await;
            st.active_pipeline.is_some() || st.active_backend_idx.is_some()
        };
        if needs_disconnect {
            let was_miracast = self.disconnect_locked(None).await?;
            if was_miracast {
                self.restart_miracast_discovery().await;
            }
        }

        let (backend_idx, sink) = match self.find_backend_for_sink(&sink_id).await {
            Some(found) => found,
            None => {
                self.receiver.resume_after_outgoing().await;
                anyhow::bail!("Sink '{sink_id}' not found");
            }
        };

        let backend = Arc::clone(&self.backends[backend_idx]);
        let (cancel_tx, mut cancel_rx) = watch::channel(false);
        let my_gen = {
            let mut st = self.state.lock().await;
            st.session_gen = st.session_gen.wrapping_add(1);
            st.connect_cancel = Some(cancel_tx);
            st.session_gen
        };

        self.set_state(CastState::Connecting {
            sink_name: sink.name.clone(),
            protocol: sink.protocol,
            stage: "Initializing".into(),
        })
        .await;

        let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
        let this = Arc::clone(self);
        let sink_name_ev = sink.name.clone();
        let sink_proto = sink.protocol;
        tokio::spawn(async move {
            while let Some(ev) = ev_rx.recv().await {
                match ev {
                    BackendEvent::StageUpdate(stage) => {
                        let mut st = this.state.lock().await;
                        if st.session_gen == my_gen {
                            let next = CastState::Connecting {
                                sink_name: sink_name_ev.clone(),
                                protocol: sink_proto,
                                stage,
                            };
                            st.cast_state = next.clone();
                            let _ = this.events_tx.send(DaemonEvent::StateChanged { state: next });
                        }
                    }
                    BackendEvent::Disconnected(_) => {
                        let _ = this.disconnect_internal(Some(my_gen)).await;
                        break;
                    }
                    BackendEvent::SinksChanged(_) => {}
                }
            }
        });

        let touch_output = match &mode {
            CaptureMode::Extend { .. }
                if std::env::var_os("HYPRLAND_INSTANCE_SIGNATURE").is_some() =>
            {
                Some(crate::capture::hyprland::HEADLESS_OUTPUT_NAME)
            }
            _ => None,
        };

        let connect_fut = async {
            if matches!(mode, CaptureMode::Region) && touch {
                let capture = self.compositor.start_capture(&mode).await?;
                let params = ConnectParams {
                    pin: pin.as_deref(),
                    audio,
                    touch,
                    crop: capture.crop,
                    touch_output,
                };
                match backend.connect(&sink.id, params, ev_tx).await {
                    Ok((target, ctrl_rx)) => Ok((capture, target, ctrl_rx)),
                    Err(e) => {
                        capture.cleanup();
                        Err(e)
                    }
                }
            } else {
                // Start handshake immediately alongside screen capture selection so any PIN
                // doesn't expire while the user picks a monitor.
                let params = ConnectParams {
                    pin: pin.as_deref(),
                    audio,
                    touch,
                    crop: None,
                    touch_output,
                };
                let (capture_res, connect_res) = tokio::join!(
                    self.compositor.start_capture(&mode),
                    backend.connect(&sink.id, params, ev_tx),
                );

                let capture = match capture_res {
                    Ok(c) => c,
                    Err(e) => {
                        if connect_res.is_ok() {
                            let _ = tokio::time::timeout(
                                Duration::from_secs(2),
                                backend.disconnect(),
                            )
                            .await;
                        }
                        return Err(e);
                    }
                };

                let (target, ctrl_rx) = match connect_res {
                    Ok(v) => v,
                    Err(e) => {
                        capture.cleanup();
                        return Err(e);
                    }
                };
                Ok((capture, target, ctrl_rx))
            }
        };

        let setup_res = tokio::select! {
            res = connect_fut => res,
            _ = cancel_rx.changed() => {
                // connect_fut is dropped here, triggering HeadlessOutputGuard / AbortOnDrop cleanup.
                let _ = tokio::time::timeout(Duration::from_secs(2), backend.disconnect()).await;
                self.state.lock().await.connect_cancel = None;
                self.set_state(CastState::Idle).await;
                if sink.protocol == SinkProtocol::MiracastP2p {
                    self.restart_miracast_discovery().await;
                }
                self.receiver.resume_after_outgoing().await;
                anyhow::bail!("Connection cancelled");
            }
        };

        let (capture, target, ctrl_rx) = match setup_res {
            Ok(v) => v,
            Err(e) => {
                self.state.lock().await.connect_cancel = None;
                self.set_state(CastState::Error {
                    message: format!("{e:#}"),
                })
                .await;
                if sink.protocol == SinkProtocol::MiracastP2p {
                    self.restart_miracast_discovery().await;
                }
                self.receiver.resume_after_outgoing().await;
                return Err(e);
            }
        };

        let resolution = target.resolution_label();

        let active = match media::start_pipeline(capture, target, ctrl_rx) {
            Ok(p) => p,
            Err(e) => {
                let _ = tokio::time::timeout(Duration::from_secs(2), backend.disconnect()).await;
                self.state.lock().await.connect_cancel = None;
                self.set_state(CastState::Error {
                    message: format!("{e:#}"),
                })
                .await;
                if sink.protocol == SinkProtocol::MiracastP2p {
                    self.restart_miracast_discovery().await;
                }
                self.receiver.resume_after_outgoing().await;
                return Err(e);
            }
        };

        let encoder_name = active.encoder_name.clone();
        {
            let mut st = self.state.lock().await;
            st.connect_cancel = None;
            st.active_pipeline = Some(active);
            st.active_backend_idx = Some(backend_idx);
        }

        self.set_state(CastState::Streaming {
            sink_name: sink.name,
            sink_id: sink.id,
            protocol: sink.protocol,
            mode,
            audio,
            touch_enabled: touch
                && matches!(sink.protocol, SinkProtocol::MiracastP2p | SinkProtocol::MsMice),
            resolution,
            encoder: encoder_name,
        })
        .await;

        Ok(())
    }

    pub async fn run_server(self: Arc<Self>) -> Result<()> {
        let path = socket_path();
        if path.exists() {
            let _ = std::fs::remove_file(&path);
        }
        let listener = UnixListener::bind(&path)?;
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
        }
        info!("karstend listening on {}", path.display());

        let my_uid = unsafe { libc::geteuid() };
        loop {
            let (stream, _) = listener.accept().await?;
            if let Ok(cred) = stream.peer_cred()
                && cred.uid() != my_uid
            {
                warn!("Rejected karstend IPC client from UID {}", cred.uid());
                continue;
            }
            let this = Arc::clone(&self);
            tokio::spawn(async move {
                if let Err(e) = this.handle_client(stream).await {
                    error!("IPC client error: {e}");
                }
            });
        }
    }

    async fn handle_client(self: Arc<Self>, stream: UnixStream) -> Result<()> {
        let (read_half, mut write_half) = stream.into_split();
        let mut reader = BufReader::new(read_half);
        let mut line = String::new();

        while reader.read_line(&mut line).await? > 0 {
            let req: Request = match serde_json::from_str(line.trim()) {
                Ok(r) => r,
                Err(e) => {
                    let resp = Response::Error {
                        message: format!("Invalid request: {e}"),
                    };
                    write_json(&mut write_half, &resp).await?;
                    line.clear();
                    continue;
                }
            };
            line.clear();

            match req {
                Request::Ping => {
                    write_json(&mut write_half, &Response::Pong).await?;
                }
                Request::ListSinks => {
                    let sinks = self.refresh_sinks().await.unwrap_or_default();
                    write_json(&mut write_half, &Response::Sinks { sinks }).await?;
                }
                Request::RefreshDiscovery => {
                    self.start_discovery_all().await;
                    write_json(&mut write_half, &Response::Ok).await?;
                }
                Request::RequestPin { sink_id } => {
                    match self.find_backend_for_sink(&sink_id).await {
                        Some((idx, sink)) => {
                            let res = self.backends[idx].request_pin(&sink.id).await;
                            let resp = match res {
                                Ok(()) => Response::Ok,
                                Err(e) => {
                                    error!("RequestPin failed for {}: {e:#}", sink.id);
                                    Response::Error {
                                        message: e.to_string(),
                                    }
                                }
                            };
                            write_json(&mut write_half, &resp).await?;
                        }
                        None => {
                            write_json(
                                &mut write_half,
                                &Response::Error {
                                    message: format!("Sink '{sink_id}' not found"),
                                },
                            )
                            .await?;
                        }
                    }
                }
                Request::Connect {
                    sink_id,
                    pin,
                    mode,
                    audio,
                    touch,
                } => {
                    let resp = match self.handle_connect(sink_id, pin, mode, audio, touch).await {
                        Ok(()) => Response::Ok,
                        Err(e) => {
                            error!("Connect failed: {e:#}");
                            Response::Error {
                                message: format!("{e:#}"),
                            }
                        }
                    };
                    write_json(&mut write_half, &resp).await?;
                }
                Request::Disconnect => {
                    let _ = self.disconnect_internal(None).await;
                    write_json(&mut write_half, &Response::Ok).await?;
                }
                Request::Status => {
                    let state = self.state.lock().await.cast_state.clone();
                    write_json(&mut write_half, &Response::Status { state }).await?;
                }
                Request::ReceiverStatus => {
                    let (enabled, listening, protocols) = self.receiver.status().await;
                    let state = self.state.lock().await.cast_state.clone();
                    write_json(
                        &mut write_half,
                        &Response::ReceiverStatus {
                            enabled,
                            listening,
                            protocols,
                            state,
                        },
                    )
                    .await?;
                }
                Request::SetReceiverEnabled { enabled } => {
                    let resp = match self.receiver.set_enabled(enabled).await {
                        Ok(()) => Response::Ok,
                        Err(e) => Response::Error {
                            message: format!("{e:#}"),
                        },
                    };
                    write_json(&mut write_half, &resp).await?;
                }
                Request::StopReceiving => {
                    self.receiver.stop_active_session().await;
                    write_json(&mut write_half, &Response::Ok).await?;
                }
                Request::Subscribe => {
                    let mut rx = self.events_tx.subscribe();
                    write_json(&mut write_half, &Response::Ok).await?;

                    // Auto-pause idle receiver listening while the TUI is open so
                    // Miracast P2P Source discovery can find sinks to cast to.
                    if self.receiver.pause_for_tui_scan().await {
                        self.restart_miracast_discovery().await;
                    }

                    let mut eof_line = String::new();
                    loop {
                        tokio::select! {
                            ev = rx.recv() => {
                                match ev {
                                    Ok(event) => {
                                        if write_json(&mut write_half, &Response::Event { event })
                                            .await
                                            .is_err()
                                        {
                                            break;
                                        }
                                    }
                                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                                    Err(broadcast::error::RecvError::Closed) => break,
                                }
                            }
                            read_res = reader.read_line(&mut eof_line) => {
                                match read_res {
                                    Ok(0) | Err(_) => break,
                                    Ok(_) => eof_line.clear(),
                                }
                            }
                        }
                    }

                    self.receiver.resume_after_tui_scan().await;
                    break;
                }
            }
        }
        Ok(())
    }
}

async fn write_json(stream: &mut tokio::net::unix::OwnedWriteHalf, resp: &Response) -> Result<()> {
    let mut s = serde_json::to_string(resp)?;
    s.push('\n');
    stream.write_all(s.as_bytes()).await?;
    stream.flush().await?;
    Ok(())
}
