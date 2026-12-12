use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use async_trait::async_trait;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::sync::{Mutex, mpsc, oneshot};
use tracing::warn;

use crate::config::PairingPreference;
use crate::protocol::miracast::rtsp_sink;
use crate::receiver::{PairingInfo, ReceiverBackend, ReceiverEvent};
use crate::sysd::ipc::{SysP2pEvent, SysRequest, SysResponse, sysd_socket_path};
use crate::types::SinkProtocol;

pub struct MiracastSinkBackend {
    device_name: String,
    preferred_pairing: PairingPreference,
    sub_stop_tx: Mutex<Option<oneshot::Sender<()>>>,
    teardown_tx: Arc<Mutex<Option<oneshot::Sender<()>>>>,
}

impl MiracastSinkBackend {
    pub fn new(device_name: String, preferred_pairing: PairingPreference) -> Self {
        Self {
            device_name,
            preferred_pairing,
            sub_stop_tx: Mutex::new(None),
            teardown_tx: Arc::new(Mutex::new(None)),
        }
    }

    async fn connect_sysd_with_retry() -> Result<UnixStream> {
        let path = sysd_socket_path();
        let mut last_err = None;
        for _ in 0..10 {
            match UnixStream::connect(&path).await {
                Ok(s) => return Ok(s),
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
                    ) =>
                {
                    last_err = Some(e);
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }
                Err(e) => {
                    return Err(e).with_context(|| {
                        format!("Failed to connect to karsten-sysd at {}", path.display())
                    });
                }
            }
        }
        Err(last_err.unwrap()).with_context(|| {
            format!("Failed to connect to karsten-sysd at {}", path.display())
        })
    }

    async fn send_sys_req(&self, req: &SysRequest) -> Result<()> {
        let mut stream = Self::connect_sysd_with_retry().await?;
        let mut line = serde_json::to_string(req)?;
        line.push('\n');
        stream.write_all(line.as_bytes()).await?;
        stream.flush().await?;

        let mut reader = BufReader::new(stream);
        let mut resp_line = String::new();
        if reader.read_line(&mut resp_line).await? > 0 {
            match serde_json::from_str::<SysResponse>(resp_line.trim())? {
                SysResponse::Ok | SysResponse::Event { .. } | SysResponse::Peers { .. } | SysResponse::SourceConnected { .. } => Ok(()),
                SysResponse::Error { message } => anyhow::bail!("karsten-sysd: {message}"),
            }
        } else {
            anyhow::bail!("karsten-sysd closed connection");
        }
    }
}

#[async_trait]
impl ReceiverBackend for MiracastSinkBackend {
    fn protocol(&self) -> SinkProtocol {
        SinkProtocol::MiracastP2p
    }

    async fn start_listening(&self, events: mpsc::UnboundedSender<ReceiverEvent>) -> Result<()> {
        let mut sub_stream = Self::connect_sysd_with_retry().await?;
        let mut sub_req = serde_json::to_string(&SysRequest::SubscribeP2p)?;
        sub_req.push('\n');
        sub_stream.write_all(sub_req.as_bytes()).await?;
        sub_stream.flush().await?;

        let mut reader = BufReader::new(sub_stream);
        let mut ack = String::new();
        let _ = reader.read_line(&mut ack).await?;

        self.send_sys_req(&SysRequest::StartP2pListen {
            device_name: self.device_name.clone(),
            preferred_pairing: self.preferred_pairing,
        })
        .await?;

        let (stop_tx, mut stop_rx) = oneshot::channel();
        *self.sub_stop_tx.lock().await = Some(stop_tx);

        let teardown_clone = Arc::clone(&self.teardown_tx);

        tokio::spawn(async move {
            let mut line = String::new();
            let mut active_negotiation: Option<tokio::task::JoinHandle<()>> = None;
            loop {
                line.clear();
                tokio::select! {
                    _ = &mut stop_rx => {
                        if let Some(h) = active_negotiation.take() {
                            h.abort();
                        }
                        break;
                    }
                    res = reader.read_line(&mut line) => {
                        let Ok(n) = res else { break; };
                        if n == 0 { break; }
                        let Ok(SysResponse::Event { event }) = serde_json::from_str(line.trim()) else {
                            continue;
                        };
                        match event {
                            SysP2pEvent::IncomingPairing { session_id, peer_name, pin } => {
                                let pairing_info = match pin {
                                    Some(p) => PairingInfo::DisplayPin { pin: p },
                                    None => PairingInfo::PushButton,
                                };
                                let _ = events.send(ReceiverEvent::IncomingPairing {
                                    session_id,
                                    peer_name,
                                    pairing_info,
                                });
                            }
                            SysP2pEvent::GroupReady { session_id, peer_name, peer_ip, control_port, .. } => {
                                if let Some(h) = active_negotiation.take() {
                                    h.abort();
                                }
                                let td_slot = Arc::clone(&teardown_clone);
                                let ev_tx = events.clone();
                                active_negotiation = Some(tokio::spawn(async move {
                                    let (ended_tx, mut ended_rx) = mpsc::unbounded_channel();
                                    match rtsp_sink::connect_and_negotiate(peer_ip, control_port, ended_tx).await {
                                        Ok((sess, td_tx)) => {
                                            *td_slot.lock().await = Some(td_tx);
                                            let _ = ev_tx.send(ReceiverEvent::SessionReady {
                                                session_id: session_id.clone(),
                                                peer_name,
                                                peer_ip: sess.peer_ip,
                                                rtp_port: sess.rtp_port,
                                                uibc_port: sess.uibc_port,
                                                width: sess.width,
                                                height: sess.height,
                                                fps: sess.fps,
                                            });
                                            if let Some(reason) = ended_rx.recv().await {
                                                let _ = ev_tx.send(ReceiverEvent::SessionEnded { session_id, reason });
                                            }
                                        }
                                        Err(e) => {
                                            warn!("Miracast RTSP Sink negotiation failed: {e:#}");
                                            let _ = ev_tx.send(ReceiverEvent::SessionEnded {
                                                session_id,
                                                reason: Some(e.to_string()),
                                            });
                                        }
                                    }
                                }));
                            }
                            SysP2pEvent::GroupEnded { session_id, reason } => {
                                if let Some(h) = active_negotiation.take() {
                                    h.abort();
                                }
                                if let Some(tx) = teardown_clone.lock().await.take() {
                                    let _ = tx.send(());
                                }
                                let _ = events.send(ReceiverEvent::SessionEnded { session_id, reason });
                            }
                            SysP2pEvent::PeersUpdated { .. } => {}
                        }
                    }
                }
            }
        });

        Ok(())
    }

    async fn stop_listening(&self) -> Result<()> {
        if let Some(tx) = self.sub_stop_tx.lock().await.take() {
            let _ = tx.send(());
        }
        self.send_sys_req(&SysRequest::StopP2pListen).await
    }

    async fn respond_pairing(&self, session_id: &str, accept: bool) -> Result<()> {
        self.send_sys_req(&SysRequest::RespondP2pPairing {
            session_id: session_id.to_string(),
            accept,
        })
        .await
    }

    async fn disconnect_session(&self, session_id: &str) -> Result<()> {
        if let Some(tx) = self.teardown_tx.lock().await.take() {
            let _ = tx.send(());
        }
        self.send_sys_req(&SysRequest::DisconnectP2p {
            session_id: session_id.to_string(),
        })
        .await
    }
}
