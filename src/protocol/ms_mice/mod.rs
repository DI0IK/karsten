pub mod receiver;
pub mod wire;

use std::collections::HashMap;
use std::sync::{Arc, Mutex as StdMutex};

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{Mutex, mpsc, oneshot};
use tracing::info;

use crate::protocol::mdns::{DiscoveredService, MdnsRegistry};
use crate::protocol::miracast::rtsp;
use crate::protocol::{BackendEvent, ConnectParams, MediaControl, MediaTarget, SinkBackend};
use crate::types::{PairingMode, SinkInfo, SinkProtocol};

pub use self::wire::{
    CMD_SOURCE_READY, CMD_STOP_PROJECTION, MICE_DEFAULT_PORT, MICE_SERVICE_TYPE,
    build_source_ready, encode_mice_message,
};

pub struct MsMiceBackend {
    mdns: MdnsRegistry,
    services: Arc<StdMutex<HashMap<String, DiscoveredService>>>,
    control_stream: Mutex<Option<TcpStream>>,
    teardown_tx: Mutex<Option<oneshot::Sender<()>>>,
}

impl MsMiceBackend {
    pub fn new(mdns: MdnsRegistry) -> Self {
        Self {
            mdns,
            services: Arc::new(StdMutex::new(HashMap::new())),
            control_stream: Mutex::new(None),
            teardown_tx: Mutex::new(None),
        }
    }

    fn to_sink_info(svc: &DiscoveredService) -> SinkInfo {
        let pairing_mode = match svc.txt_get("pin") {
            Some(v) if v == "1" || v.eq_ignore_ascii_case("true") => PairingMode::PinRequired,
            Some(v) if v == "0" || v.eq_ignore_ascii_case("false") => PairingMode::PbcOnly,
            _ => PairingMode::Unknown,
        };
        SinkInfo {
            id: svc.fullname.clone(),
            name: svc.instance_name.clone(),
            protocol: SinkProtocol::MsMice,
            pairing_mode,
            is_group_owner: false,
            strength: 100,
        }
    }
}

#[async_trait]
impl SinkBackend for MsMiceBackend {
    fn protocol(&self) -> SinkProtocol {
        SinkProtocol::MsMice
    }

    async fn start_discovery(&self, events: mpsc::UnboundedSender<BackendEvent>) -> Result<()> {
        let (tx, mut rx) = mpsc::unbounded_channel();
        self.mdns
            .browse(MICE_SERVICE_TYPE, Arc::clone(&self.services), tx)?;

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
        // MS-MICE receivers display their PIN on screen when SOURCE_READY arrives without a PIN.
        Ok(())
    }

    async fn connect(
        &self,
        sink_id: &str,
        params: ConnectParams<'_>,
        events: mpsc::UnboundedSender<BackendEvent>,
    ) -> Result<(MediaTarget, mpsc::UnboundedReceiver<MediaControl>)> {
        let svc = {
            let map = self.services.lock().unwrap();
            map.get(sink_id)
                .or_else(|| {
                    map.values()
                        .find(|s| s.instance_name.eq_ignore_ascii_case(sink_id))
                })
                .cloned()
        }
        .ok_or_else(|| anyhow::anyhow!("MS-MICE sink '{sink_id}' not found"))?;

        let ip = svc
            .primary_ip()
            .ok_or_else(|| anyhow::anyhow!("No IP address resolved for MS-MICE sink"))?;
        let port = if svc.port > 0 { svc.port } else { MICE_DEFAULT_PORT };

        let _ = events.send(BackendEvent::StageUpdate(format!("Connecting MS-MICE ({ip}:{port})")));

        let rtsp_events = events.clone();
        let audio = params.audio;
        let touch = params.touch;
        let crop = params.crop;
        let touch_output = params.touch_output.map(str::to_string);
        let rtsp_fut = tokio::spawn(async move {
            rtsp::accept_and_negotiate(audio, touch, crop, touch_output, rtsp_events).await
        });

        let mut tcp = TcpStream::connect((ip, port))
            .await
            .with_context(|| format!("Failed to connect MS-MICE TCP {ip}:{port}"))?;

        let hostname = std::fs::read_to_string("/etc/hostname")
            .map(|s| s.trim().to_string())
            .unwrap_or_else(|_| "karsten".into());
        let msg = build_source_ready(&hostname, 7236, params.pin);
        tcp.write_all(&msg).await?;
        tcp.flush().await?;

        // Read optional MICE acknowledgement / PIN prompt response
        let mut ack = [0u8; 256];
        if let Ok(Ok(n)) =
            tokio::time::timeout(std::time::Duration::from_millis(500), tcp.read(&mut ack)).await
            && n >= 4 && ack[3] == CMD_STOP_PROJECTION {
                rtsp_fut.abort();
                bail!("MS-MICE receiver rejected projection (PIN may be required)");
            }

        info!("MS-MICE SOURCE_READY sent to {ip}:{port}, waiting for RTSP");
        *self.control_stream.lock().await = Some(tcp);

        let (session, ctrl_rx, teardown_tx) = rtsp_fut.await??;
        *self.teardown_tx.lock().await = Some(teardown_tx);

        Ok((
            MediaTarget::RtpUdp {
                peer_ip: session.peer_ip,
                rtp_port: session.rtp_port,
                width: session.width,
                height: session.height,
                fps: session.fps,
                audio,
            },
            ctrl_rx,
        ))
    }

    async fn disconnect(&self) -> Result<()> {
        if let Some(tx) = self.teardown_tx.lock().await.take() {
            let _ = tx.send(());
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
        if let Some(mut stream) = self.control_stream.lock().await.take() {
            let stop_msg = encode_mice_message(CMD_STOP_PROJECTION, &[]);
            let _ = stream.write_all(&stop_msg).await;
            let _ = stream.shutdown().await;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mice_source_ready_framing() {
        let pkt = build_source_ready("karsten", 7236, Some("1234"));
        let declared_len = u16::from_be_bytes([pkt[0], pkt[1]]) as usize;
        assert_eq!(declared_len, pkt.len());
        assert_eq!(pkt[2], 0x01); // version
        assert_eq!(pkt[3], CMD_SOURCE_READY);
    }
}
