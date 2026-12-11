pub mod cast_channel;
pub mod proto;

use std::collections::HashMap;
use std::net::{IpAddr, UdpSocket};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::sync::{Mutex, mpsc, oneshot};
use tracing::{debug, info, warn};

use crate::protocol::chromecast::cast_channel::{
    connect_cast_tls, read_cast_message, send_cast_message,
};
use crate::protocol::chromecast::proto::CastMessage;
use crate::protocol::mdns::{DiscoveredService, MdnsRegistry};
use crate::protocol::{BackendEvent, ConnectParams, MediaControl, MediaTarget, SinkBackend};
use crate::types::{PairingMode, SinkInfo, SinkProtocol};

const CAST_SERVICE_TYPE: &str = "_googlecast._tcp.local.";
const DEFAULT_MEDIA_RECEIVER_APP_ID: &str = "CC1AD845";

const NS_CONNECTION: &str = "urn:x-cast:com.google.cast.tp.connection";
const NS_HEARTBEAT: &str = "urn:x-cast:com.google.cast.tp.heartbeat";
const NS_RECEIVER: &str = "urn:x-cast:com.google.cast.receiver";
const NS_MEDIA: &str = "urn:x-cast:com.google.cast.media";

const SENDER_ID: &str = "sender-karsten";

pub struct ChromecastBackend {
    mdns: MdnsRegistry,
    services: Arc<StdMutex<HashMap<String, DiscoveredService>>>,
    teardown_tx: Mutex<Option<oneshot::Sender<()>>>,
}

impl ChromecastBackend {
    pub fn new(mdns: MdnsRegistry) -> Self {
        Self {
            mdns,
            services: Arc::new(StdMutex::new(HashMap::new())),
            teardown_tx: Mutex::new(None),
        }
    }

    fn to_sink_info(svc: &DiscoveredService) -> SinkInfo {
        let friendly = svc
            .txt_get("fn")
            .filter(|s| !s.is_empty())
            .unwrap_or(&svc.instance_name)
            .to_string();
        let id = svc
            .txt_get("id")
            .filter(|s| !s.is_empty())
            .unwrap_or(&svc.fullname)
            .to_string();
        SinkInfo {
            id,
            name: friendly,
            protocol: SinkProtocol::Chromecast,
            pairing_mode: PairingMode::PbcOnly,
            is_group_owner: false,
            strength: 100,
        }
    }

    fn find_service(&self, sink_id: &str) -> Option<DiscoveredService> {
        let map = self.services.lock().unwrap();
        map.values()
            .find(|s| {
                s.txt_get("id") == Some(sink_id)
                    || s.fullname.eq_ignore_ascii_case(sink_id)
                    || s.txt_get("fn")
                        .map(|f| f.eq_ignore_ascii_case(sink_id))
                        .unwrap_or(false)
                    || s.instance_name.eq_ignore_ascii_case(sink_id)
            })
            .cloned()
    }
}

fn local_ip_for_peer(peer: IpAddr, port: u16) -> Result<IpAddr> {
    let sock = UdpSocket::bind("0.0.0.0:0")?;
    sock.connect((peer, port))?;
    Ok(sock.local_addr()?.ip())
}

#[async_trait]
impl SinkBackend for ChromecastBackend {
    fn protocol(&self) -> SinkProtocol {
        SinkProtocol::Chromecast
    }

    async fn start_discovery(&self, events: mpsc::UnboundedSender<BackendEvent>) -> Result<()> {
        let (tx, mut rx) = mpsc::unbounded_channel();
        self.mdns
            .browse(CAST_SERVICE_TYPE, Arc::clone(&self.services), tx)?;

        tokio::spawn(async move {
            while let Some(list) = rx.recv().await {
                let sinks = list.iter().map(Self::to_sink_info).collect();
                if events.send(BackendEvent::SinksChanged(sinks)).is_err() {
                    break;
                }
            }
        });
        Ok(())
    }

    async fn stop_discovery(&self) -> Result<()> {
        Ok(())
    }

    async fn list_sinks(&self) -> Result<Vec<SinkInfo>> {
        let map = self.services.lock().unwrap();
        Ok(map.values().map(Self::to_sink_info).collect())
    }

    async fn request_pin(&self, _sink_id: &str) -> Result<()> {
        bail!("Chromecast does not require a pairing PIN")
    }

    async fn connect(
        &self,
        sink_id: &str,
        params: ConnectParams<'_>,
        events: mpsc::UnboundedSender<BackendEvent>,
    ) -> Result<(MediaTarget, mpsc::UnboundedReceiver<MediaControl>)> {
        let svc = self
            .find_service(sink_id)
            .ok_or_else(|| anyhow::anyhow!("Chromecast '{sink_id}' not found"))?;
        let ip = svc
            .primary_ip()
            .ok_or_else(|| anyhow::anyhow!("No IP resolved for Chromecast '{sink_id}'"))?;
        let port = if svc.port > 0 { svc.port } else { 8009 };
        let local_ip = local_ip_for_peer(ip, port)?;

        let _ = events.send(BackendEvent::StageUpdate(format!("Connecting Cast TLS ({ip}:{port})")));
        let (mut reader, mut writer) = connect_cast_tls(ip, port).await?;

        // 1. Virtual connection to receiver-0
        send_cast_message(
            &mut writer,
            &CastMessage::utf8(
                SENDER_ID,
                "receiver-0",
                NS_CONNECTION,
                r#"{"type":"CONNECT"}"#,
            ),
        )
        .await?;

        // 2. Launch Default Media Receiver (CC1AD845)
        let _ = events.send(BackendEvent::StageUpdate("Launching Media Receiver".into()));
        let launch_req = json!({
            "type": "LAUNCH",
            "requestId": 1,
            "appId": DEFAULT_MEDIA_RECEIVER_APP_ID,
        });
        send_cast_message(
            &mut writer,
            &CastMessage::utf8(SENDER_ID, "receiver-0", NS_RECEIVER, launch_req.to_string()),
        )
        .await?;

        // 3. Wait for transportId in RECEIVER_STATUS
        let (transport_id, session_id) = tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let msg = read_cast_message(&mut reader).await?;
                if msg.namespace == NS_HEARTBEAT {
                    if let Some(p) = &msg.payload_utf8 {
                        if p.contains("PING") {
                            let _ = send_cast_message(
                                &mut writer,
                                &CastMessage::utf8(
                                    SENDER_ID,
                                    "receiver-0",
                                    NS_HEARTBEAT,
                                    r#"{"type":"PONG"}"#,
                                ),
                            )
                            .await;
                        }
                    }
                    continue;
                }
                if msg.namespace == NS_RECEIVER {
                    if let Some(txt) = &msg.payload_utf8 {
                        if let Ok(v) = serde_json::from_str::<Value>(txt) {
                            if let Some(apps) = v["status"]["applications"].as_array() {
                                for app in apps {
                                    if app["appId"].as_str() == Some(DEFAULT_MEDIA_RECEIVER_APP_ID) {
                                        if let (Some(tid), Some(sid)) = (
                                            app["transportId"].as_str(),
                                            app["sessionId"].as_str(),
                                        ) {
                                            return Ok::<_, anyhow::Error>((
                                                tid.to_string(),
                                                sid.to_string(),
                                            ));
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        })
        .await
        .context("Timed out waiting for Chromecast receiver launch")??;

        info!("Chromecast launched {DEFAULT_MEDIA_RECEIVER_APP_ID} (transport={transport_id})");

        // 4. Connect to app transport
        send_cast_message(
            &mut writer,
            &CastMessage::utf8(SENDER_ID, &transport_id, NS_CONNECTION, r#"{"type":"CONNECT"}"#),
        )
        .await?;

        let (ready_tx, ready_rx) = oneshot::channel::<u16>();
        let (ctrl_tx, ctrl_rx) = mpsc::unbounded_channel();
        let (teardown_tx, mut teardown_rx) = oneshot::channel::<()>();
        *self.teardown_tx.lock().await = Some(teardown_tx);

        let stream_path = "/stream.mp4".to_string();
        let stream_path_bg = stream_path.clone();

        tokio::spawn(async move {
            // Wait for fmp4_http server to report its bound port, then send LOAD
            if let Ok(http_port) = ready_rx.await {
                let media_url = format!("http://{local_ip}:{http_port}{stream_path_bg}");
                info!("Sending Cast LOAD -> {media_url}");
                let load_msg = json!({
                    "type": "LOAD",
                    "requestId": 2,
                    "autoplay": true,
                    "media": {
                        "contentId": media_url,
                        "contentType": "video/mp4",
                        "streamType": "LIVE"
                    }
                });
                let _ = send_cast_message(
                    &mut writer,
                    &CastMessage::utf8(SENDER_ID, &transport_id, NS_MEDIA, load_msg.to_string()),
                )
                .await;
                let _ = events.send(BackendEvent::StageUpdate("Streaming".into()));
            }

            let mut hb = tokio::time::interval(Duration::from_secs(5));
            hb.tick().await;

            loop {
                tokio::select! {
                    _ = &mut teardown_rx => {
                        let stop_msg = json!({
                            "type": "STOP",
                            "requestId": 99,
                            "sessionId": session_id,
                        });
                        let _ = send_cast_message(
                            &mut writer,
                            &CastMessage::utf8(SENDER_ID, "receiver-0", NS_RECEIVER, stop_msg.to_string()),
                        ).await;
                        let _ = ctrl_tx.send(MediaControl::Stop);
                        break;
                    }
                    _ = hb.tick() => {
                        if send_cast_message(
                            &mut writer,
                            &CastMessage::utf8(SENDER_ID, "receiver-0", NS_HEARTBEAT, r#"{"type":"PING"}"#),
                        ).await.is_err() {
                            let _ = ctrl_tx.send(MediaControl::Stop);
                            let _ = events.send(BackendEvent::Disconnected(Some("Cast heartbeat failed".into())));
                            break;
                        }
                    }
                    msg = read_cast_message(&mut reader) => {
                        match msg {
                            Ok(m) => {
                                if m.namespace == NS_HEARTBEAT && m.payload_utf8.as_deref().unwrap_or("").contains("PING") {
                                    let _ = send_cast_message(
                                        &mut writer,
                                        &CastMessage::utf8(SENDER_ID, "receiver-0", NS_HEARTBEAT, r#"{"type":"PONG"}"#),
                                    ).await;
                                } else {
                                    debug!("Cast RX [{}]: {:?}", m.namespace, m.payload_utf8);
                                }
                            }
                            Err(e) => {
                                warn!("Cast channel closed: {e}");
                                let _ = ctrl_tx.send(MediaControl::Stop);
                                let _ = events.send(BackendEvent::Disconnected(Some("Cast connection closed".into())));
                                break;
                            }
                        }
                    }
                }
            }
        });

        Ok((
            MediaTarget::HttpFmp4 {
                stream_path,
                width: 1920,
                height: 1080,
                fps: 30,
                audio: params.audio,
                ready_tx,
            },
            ctrl_rx,
        ))
    }

    async fn disconnect(&self) -> Result<()> {
        if let Some(tx) = self.teardown_tx.lock().await.take() {
            let _ = tx.send(());
        }
        Ok(())
    }
}
