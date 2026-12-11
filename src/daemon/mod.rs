use std::sync::Arc;

use anyhow::Result;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{Mutex, broadcast, mpsc};
use tracing::{error, info, warn};

use crate::capture::{CompositorBackend, detect_compositor};
use crate::ipc::{DaemonEvent, Request, Response, socket_path};
use crate::media::{self, ActivePipeline};
use crate::protocol::miracast::MiracastBackend;
use crate::protocol::{BackendEvent, SinkBackend};
use crate::types::{CaptureMode, CastState, SinkInfo};

struct DaemonState {
    sinks: Vec<SinkInfo>,
    cast_state: CastState,
    active_pipeline: Option<ActivePipeline>,
    active_backend_idx: Option<usize>,
}

pub struct Daemon {
    backends: Vec<Arc<dyn SinkBackend>>,
    compositor: Box<dyn CompositorBackend>,
    state: Mutex<DaemonState>,
    events_tx: broadcast::Sender<DaemonEvent>,
}

impl Daemon {
    pub async fn new() -> Result<Arc<Self>> {
        let miracast: Arc<dyn SinkBackend> = Arc::new(MiracastBackend::new().await?);
        let compositor = detect_compositor();
        info!("Detected compositor backend: {}", compositor.name());

        let (events_tx, _) = broadcast::channel(64);
        let daemon = Arc::new(Self {
            backends: vec![miracast],
            compositor,
            state: Mutex::new(DaemonState {
                sinks: Vec::new(),
                cast_state: CastState::Idle,
                active_pipeline: None,
                active_backend_idx: None,
            }),
            events_tx,
        });

        daemon.start_discovery_all().await;
        Ok(daemon)
    }

    async fn start_discovery_all(self: &Arc<Self>) {
        let (tx, mut rx) = mpsc::unbounded_channel();
        for backend in &self.backends {
            if let Err(e) = backend.start_discovery(tx.clone()).await {
                warn!("Discovery failed for {}: {e}", backend.protocol());
            }
        }

        let this = Arc::clone(self);
        tokio::spawn(async move {
            while let Some(ev) = rx.recv().await {
                match ev {
                    BackendEvent::SinksChanged(sinks) => {
                        let mut st = this.state.lock().await;
                        st.sinks = sinks.clone();
                        let _ = this.events_tx.send(DaemonEvent::SinksUpdated { sinks });
                    }
                    BackendEvent::StageUpdate(stage) => {
                        let mut st = this.state.lock().await;
                        if let CastState::ConnectingP2p { sink_name }
                        | CastState::NegotiatingRtsp { sink_name, .. } = &st.cast_state
                        {
                            let next = CastState::NegotiatingRtsp {
                                sink_name: sink_name.clone(),
                                stage,
                            };
                            st.cast_state = next.clone();
                            let _ = this.events_tx.send(DaemonEvent::StateChanged { state: next });
                        }
                    }
                    BackendEvent::Disconnected(reason) => {
                        warn!("Backend disconnected: {reason:?}");
                        let _ = this.disconnect_internal().await;
                    }
                }
            }
        });
    }

    async fn set_state(&self, state: CastState) {
        self.state.lock().await.cast_state = state.clone();
        let _ = self.events_tx.send(DaemonEvent::StateChanged { state });
    }

    async fn refresh_sinks(&self) -> Result<Vec<SinkInfo>> {
        let mut all = Vec::new();
        for backend in &self.backends {
            if let Ok(mut list) = backend.list_sinks().await {
                all.append(&mut list);
            }
        }
        self.state.lock().await.sinks = all.clone();
        Ok(all)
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

    async fn disconnect_internal(&self) -> Result<()> {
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
        // Resume discovery
        let (tx, _) = mpsc::unbounded_channel();
        for b in &self.backends {
            let _ = b.start_discovery(tx.clone()).await;
        }
        Ok(())
    }

    async fn handle_connect(
        self: &Arc<Self>,
        sink_id: String,
        pin: Option<String>,
        mode: CaptureMode,
        audio: bool,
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

        self.set_state(CastState::ConnectingP2p {
            sink_name: sink.name.clone(),
        })
        .await;

        let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
        let this = Arc::clone(self);
        let sink_name_ev = sink.name.clone();
        tokio::spawn(async move {
            while let Some(ev) = ev_rx.recv().await {
                match ev {
                    BackendEvent::StageUpdate(stage) => {
                        this.set_state(CastState::NegotiatingRtsp {
                            sink_name: sink_name_ev.clone(),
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

        // Start P2P handshake immediately alongside screen capture selection so the PIN
        // doesn't expire while the user picks a monitor/region.
        let (capture_res, connect_res) = tokio::join!(
            self.compositor.start_capture(&mode),
            backend.connect(&sink.id, pin.as_deref(), audio, ev_tx),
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

        let resolution = match &target {
            crate::protocol::MediaTarget::RtpUdp {
                width, height, fps, ..
            } => format!("{width}x{height}@{fps}"),
        };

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
            mode,
            audio,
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
                    let (tx, _) = mpsc::unbounded_channel();
                    for b in &self.backends {
                        let _ = b.start_discovery(tx.clone()).await;
                    }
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
                } => {
                    let resp = match self.handle_connect(sink_id, pin, mode, audio).await {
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
