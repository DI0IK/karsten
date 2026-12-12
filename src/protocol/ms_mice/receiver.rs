use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, mpsc, oneshot};
use tracing::info;

use crate::protocol::mdns::MdnsRegistry;
use crate::protocol::miracast::rtsp_sink;
use crate::protocol::ms_mice::wire::{
    CMD_SOURCE_READY, CMD_STOP_PROJECTION, MICE_DEFAULT_PORT, MICE_SERVICE_TYPE,
    encode_mice_message, parse_source_ready, read_mice_message,
};
use crate::receiver::{PairingInfo, ReceiverBackend, ReceiverEvent};
use crate::types::SinkProtocol;

struct PendingMiceSession {
    peer_ip: IpAddr,
    peer_name: String,
    rtsp_port: u16,
    stream: TcpStream,
}

struct MiceReceiverState {
    registered_fullname: Option<String>,
    stop_tx: Option<oneshot::Sender<()>>,
    events_tx: Option<mpsc::UnboundedSender<ReceiverEvent>>,
    pending: HashMap<String, PendingMiceSession>,
    teardown_tx: Option<oneshot::Sender<()>>,
    active_control: Option<TcpStream>,
}

pub struct MsMiceReceiver {
    mdns: MdnsRegistry,
    device_name: String,
    state: Arc<Mutex<MiceReceiverState>>,
}

impl MsMiceReceiver {
    pub fn new(mdns: MdnsRegistry, device_name: String) -> Self {
        Self {
            mdns,
            device_name,
            state: Arc::new(Mutex::new(MiceReceiverState {
                registered_fullname: None,
                stop_tx: None,
                events_tx: None,
                pending: HashMap::new(),
                teardown_tx: None,
                active_control: None,
            })),
        }
    }
}

#[async_trait]
impl ReceiverBackend for MsMiceReceiver {
    fn protocol(&self) -> SinkProtocol {
        SinkProtocol::MsMice
    }

    async fn start_listening(&self, events: mpsc::UnboundedSender<ReceiverEvent>) -> Result<()> {
        {
            let st = self.state.lock().await;
            if st.stop_tx.is_some() {
                return Ok(());
            }
        }

        let listener = TcpListener::bind(("0.0.0.0", MICE_DEFAULT_PORT))
            .await
            .with_context(|| format!("Failed to bind MS-MICE TCP port {MICE_DEFAULT_PORT}"))?;

        let container_id = format!("karsten-{}", self.device_name);
        let fullname = self.mdns.register(
            MICE_SERVICE_TYPE,
            &self.device_name,
            MICE_DEFAULT_PORT,
            &[
                ("container_id", &container_id),
                ("device_name", &self.device_name),
                ("display_ready", "1"),
                ("pin", "0"),
            ],
        )?;

        let (stop_tx, mut stop_rx) = oneshot::channel();
        {
            let mut st = self.state.lock().await;
            st.registered_fullname = Some(fullname.clone());
            st.stop_tx = Some(stop_tx);
            st.events_tx = Some(events.clone());
        }

        info!("MS-MICE receiver listening on 0.0.0.0:{MICE_DEFAULT_PORT} ({fullname})");

        let state = Arc::clone(&self.state);
        tokio::spawn(async move {
            let mut seq: u64 = 0;
            loop {
                tokio::select! {
                    _ = &mut stop_rx => break,
                    res = listener.accept() => {
                        let Ok((mut stream, addr)) = res else { break; };
                        let peer_ip = addr.ip();
                        let msg_res = tokio::time::timeout(
                            Duration::from_secs(10),
                            read_mice_message(&mut stream),
                        ).await;

                        let Ok(Ok(msg)) = msg_res else {
                            continue;
                        };
                        if msg.command != CMD_SOURCE_READY {
                            continue;
                        }
                        let Ok(info) = parse_source_ready(&msg) else {
                            continue;
                        };
                        seq = seq.wrapping_add(1);
                        let session_id = format!("mice-{seq}");
                        let peer_name = info.friendly_name.clone();

                        {
                            let mut st = state.lock().await;
                            st.pending.insert(
                                session_id.clone(),
                                PendingMiceSession {
                                    peer_ip,
                                    peer_name: peer_name.clone(),
                                    rtsp_port: info.rtsp_port,
                                    stream,
                                },
                            );
                        }

                        // Always require user confirmation via notification on LAN.
                        let _ = events.send(ReceiverEvent::IncomingPairing {
                            session_id,
                            peer_name,
                            pairing_info: PairingInfo::PushButton,
                        });
                    }
                }
            }
        });

        Ok(())
    }

    async fn stop_listening(&self) -> Result<()> {
        let (fullname, stop_tx) = {
            let mut st = self.state.lock().await;
            (st.registered_fullname.take(), st.stop_tx.take())
        };
        if let Some(tx) = stop_tx {
            let _ = tx.send(());
        }
        if let Some(name) = fullname {
            let _ = self.mdns.unregister(&name);
        }
        Ok(())
    }

    async fn respond_pairing(&self, session_id: &str, accept: bool) -> Result<()> {
        let pending = {
            let mut st = self.state.lock().await;
            st.pending.remove(session_id)
        };
        let Some(mut sess) = pending else {
            bail!("Unknown MS-MICE session '{session_id}'");
        };

        if !accept {
            let stop = encode_mice_message(CMD_STOP_PROJECTION, &[]);
            let _ = sess.stream.write_all(&stop).await;
            let _ = sess.stream.shutdown().await;
            return Ok(());
        }

        let (ended_tx, mut ended_rx) = mpsc::unbounded_channel();
        let (rtsp_sess, td_tx) =
            rtsp_sink::connect_and_negotiate(sess.peer_ip, sess.rtsp_port, ended_tx).await?;
        let events_tx = {
            let mut st = self.state.lock().await;
            st.teardown_tx = Some(td_tx);
            st.active_control = Some(sess.stream);
            st.events_tx.clone()
        };
        info!(
            "MS-MICE session ready: {} ({}:{})",
            sess.peer_name, rtsp_sess.peer_ip, rtsp_sess.rtp_port
        );
        if let Some(ev_tx) = events_tx {
            let _ = ev_tx.send(ReceiverEvent::SessionReady {
                session_id: session_id.to_string(),
                peer_name: sess.peer_name,
                peer_ip: rtsp_sess.peer_ip,
                rtp_port: rtsp_sess.rtp_port,
                uibc_port: rtsp_sess.uibc_port,
                width: rtsp_sess.width,
                height: rtsp_sess.height,
                fps: rtsp_sess.fps,
            });
            let sid = session_id.to_string();
            tokio::spawn(async move {
                if let Some(reason) = ended_rx.recv().await {
                    let _ = ev_tx.send(ReceiverEvent::SessionEnded {
                        session_id: sid,
                        reason,
                    });
                }
            });
        }
        Ok(())
    }

    async fn disconnect_session(&self, _session_id: &str) -> Result<()> {
        let (td_tx, ctrl) = {
            let mut st = self.state.lock().await;
            (st.teardown_tx.take(), st.active_control.take())
        };
        if let Some(tx) = td_tx {
            let _ = tx.send(());
        }
        if let Some(mut stream) = ctrl {
            let stop = encode_mice_message(CMD_STOP_PROJECTION, &[]);
            let _ = stream.write_all(&stop).await;
            let _ = stream.shutdown().await;
        }
        Ok(())
    }
}
