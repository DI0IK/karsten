use std::collections::HashMap;
use std::sync::Arc;

use anyhow::Result;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{Mutex, broadcast, mpsc};
use tracing::{error, info, warn};

use crate::capture::{CompositorBackend, detect_compositor};
use crate::ipc::{DaemonEvent, Request, Response, socket_path};
use crate::media::{self, ActivePipeline};
use crate::protocol::airplay::AirPlayBackend;
use crate::protocol::chromecast::ChromecastBackend;
use crate::protocol::mdns::MdnsRegistry;
use crate::protocol::miracast::MiracastBackend;
use crate::protocol::ms_mice::MsMiceBackend;
use crate::protocol::{BackendEvent, ConnectParams, SinkBackend};
use crate::types::{CaptureMode, CastState, SinkInfo, SinkProtocol};

struct DaemonState {
    sinks_by_protocol: HashMap<SinkProtocol, Vec<SinkInfo>>,
    cast_state: CastState,
    active_pipeline: Option<ActivePipeline>,
    active_backend_idx: Option<usize>,
}

impl DaemonState {
    fn merged_sinks(&self) -> Vec<SinkInfo> {
        let mut all: Vec<SinkInfo> = self
            .sinks_by_protocol
            .values()
            .flat_map(|v| v.iter().cloned())
            .collect();
        all.sort_by(|a, b| a.name.to_lowercase().cmp(&b.name.to_lowercase()));
        all
    }
}

pub struct Daemon {
    backends: Vec<Arc<dyn SinkBackend>>,
    compositor: Box<dyn CompositorBackend>,
    state: Mutex<DaemonState>,
    events_tx: broadcast::Sender<DaemonEvent>,
}

impl Daemon {
    pub async fn new() -> Result<Arc<Self>> {
        let mut backends: Vec<Arc<dyn SinkBackend>> = Vec::new();

        match MiracastBackend::new().await {
            Ok(b) => backends.push(Arc::new(b)),
            Err(e) => warn!("Miracast P2P backend unavailable: {e:#}"),
        }

        match MdnsRegistry::new() {
            Ok(mdns) => {
                backends.push(Arc::new(MsMiceBackend::new(mdns.clone())));
                backends.push(Arc::new(ChromecastBackend::new(mdns.clone())));
                backends.push(Arc::new(AirPlayBackend::new(mdns)));
            }
            Err(e) => warn!("mDNS discovery unavailable (MS-MICE/Chromecast/AirPlay disabled): {e:#}"),
        }

        let compositor = detect_compositor();
        info!("Detected compositor backend: {}", compositor.name());

        let (events_tx, _) = broadcast::channel(64);
        let daemon = Arc::new(Self {
            backends,
            compositor,
            state: Mutex::new(DaemonState {
                sinks_by_protocol: HashMap::new(),
                cast_state: CastState::Idle,
                active_pipeline: None,
                active_backend_idx: None,
            }),
            events_tx,
        });

        daemon.start_discovery_all().await;
        Ok(daemon)
    }

    fn start_discovery_all(
        self: &Arc<Self>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            let (tx, mut rx) = mpsc::unbounded_channel();
            for backend in &self.backends {
                let proto = backend.protocol();
                let (b_tx, mut b_rx) = mpsc::unbounded_channel();
                if let Err(e) = backend.start_discovery(b_tx).await {
                    warn!("Discovery failed for {proto}: {e}");
                    continue;
                }
                let agg_tx = tx.clone();
                tokio::spawn(async move {
                    while let Some(ev) = b_rx.recv().await {
                        if agg_tx.send((proto, ev)).is_err() {
                            break;
                        }
                    }
                });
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
                            let _ = this.disconnect_internal().await;
                        }
                    }
                }
            });
        })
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

    async fn disconnect_internal(self: &Arc<Self>) -> Result<()> {
        let (pipeline, backend_idx) = {
            let mut st = self.state.lock().await;
            (st.active_pipeline.take(), st.active_backend_idx.take())
        };
        if let Some(p) = pipeline {
            p.stop();
        }
        if let Some(idx) = backend_idx {
            if let Some(b) = self.backends.get(idx) {
                let _ = b.disconnect().await;
            }
        }
        self.set_state(CastState::Idle).await;
        let this = Arc::clone(self);
        tokio::spawn(async move {
            Box::pin(this.start_discovery_all()).await;
        });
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
        let needs_disconnect = {
            let st = self.state.lock().await;
            st.active_pipeline.is_some() || st.active_backend_idx.is_some()
        };
        if needs_disconnect {
            let _ = self.disconnect_internal().await;
        }

        let (backend_idx, sink) = self
            .find_backend_for_sink(&sink_id)
            .await
            .ok_or_else(|| anyhow::anyhow!("Sink '{sink_id}' not found"))?;

        let backend = Arc::clone(&self.backends[backend_idx]);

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
                        this.set_state(CastState::Connecting {
                            sink_name: sink_name_ev.clone(),
                            protocol: sink_proto,
                            stage,
                        })
                        .await;
                    }
                    BackendEvent::Disconnected(_) => {
                        let _ = this.disconnect_internal().await;
                        break;
                    }
                    BackendEvent::SinksChanged(_) => {}
                }
            }
        });

        let (capture, target, ctrl_rx) = if matches!(mode, CaptureMode::Region) && touch {
            let capture = match self.compositor.start_capture(&mode).await {
                Ok(c) => c,
                Err(e) => {
                    self.set_state(CastState::Error {
                        message: e.to_string(),
                    })
                    .await;
                    return Err(e);
                }
            };
            let params = ConnectParams {
                pin: pin.as_deref(),
                audio,
                touch,
                crop: capture.crop,
            };
            match backend.connect(&sink.id, params, ev_tx).await {
                Ok((target, ctrl_rx)) => (capture, target, ctrl_rx),
                Err(e) => {
                    capture.cleanup();
                    self.set_state(CastState::Error {
                        message: e.to_string(),
                    })
                    .await;
                    return Err(e);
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
            };
            let (capture_res, connect_res) = tokio::join!(
                self.compositor.start_capture(&mode),
                backend.connect(&sink.id, params, ev_tx),
            );

            let capture = match capture_res {
                Ok(c) => c,
                Err(e) => {
                    if connect_res.is_ok() {
                        let _ = backend.disconnect().await;
                    }
                    self.set_state(CastState::Error {
                        message: e.to_string(),
                    })
                    .await;
                    return Err(e);
                }
            };

            let (target, ctrl_rx) = match connect_res {
                Ok(v) => v,
                Err(e) => {
                    capture.cleanup();
                    self.set_state(CastState::Error {
                        message: e.to_string(),
                    })
                    .await;
                    return Err(e);
                }
            };
            (capture, target, ctrl_rx)
        };

        let resolution = target.resolution_label();

        let active = match media::start_pipeline(capture, target, ctrl_rx) {
            Ok(p) => p,
            Err(e) => {
                let _ = backend.disconnect().await;
                self.set_state(CastState::Error {
                    message: e.to_string(),
                })
                .await;
                return Err(e);
            }
        };

        let encoder_name = active.encoder_name.clone();
        {
            let mut st = self.state.lock().await;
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
        info!("karstend listening on {}", path.display());

        loop {
            let (stream, _) = listener.accept().await?;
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
                            self.set_state(CastState::Error {
                                message: format!("{e:#}"),
                            })
                            .await;
                            Response::Error {
                                message: format!("{e:#}"),
                            }
                        }
                    };
                    write_json(&mut write_half, &resp).await?;
                }
                Request::Disconnect => {
                    let _ = self.disconnect_internal().await;
                    write_json(&mut write_half, &Response::Ok).await?;
                }
                Request::Status => {
                    let state = self.state.lock().await.cast_state.clone();
                    write_json(&mut write_half, &Response::Status { state }).await?;
                }
                Request::Subscribe => {
                    let mut rx = self.events_tx.subscribe();
                    write_json(&mut write_half, &Response::Ok).await?;
                    while let Ok(event) = rx.recv().await {
                        if write_json(&mut write_half, &Response::Event { event })
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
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
