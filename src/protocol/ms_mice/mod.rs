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

const MICE_SERVICE_TYPE: &str = "_display._tcp.local.";
const MICE_DEFAULT_PORT: u16 = 7250;

// MS-MICE message commands (per [MS-MICE] 2.2)
const CMD_SOURCE_READY: u8 = 0x01;
const CMD_STOP_PROJECTION: u8 = 0x02;

// TLV types
const TLV_FRIENDLY_NAME: u8 = 0x00;
const TLV_RTSP_PORT: u8 = 0x01;
const TLV_SOURCE_ID: u8 = 0x02;
const TLV_PIN: u8 = 0x04;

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

/// Encode an MS-MICE message: `[size: u16 BE][version: u8 = 1][command: u8][TLVs...]`.
pub fn encode_mice_message(command: u8, tlvs: &[(u8, &[u8])]) -> Vec<u8> {
    let mut body = Vec::new();
    for (t, val) in tlvs {
        body.push(*t);
        body.extend_from_slice(&(val.len() as u16).to_be_bytes());
        body.extend_from_slice(val);
    }
    let total_len = (4 + body.len()) as u16;
    let mut out = Vec::with_capacity(total_len as usize);
    out.extend_from_slice(&total_len.to_be_bytes());
    out.push(0x01); // Version 1
    out.push(command);
    out.extend_from_slice(&body);
    out
}

pub fn build_source_ready(friendly_name: &str, rtsp_port: u16, pin: Option<&str>) -> Vec<u8> {
    let name_utf16: Vec<u8> = friendly_name
        .encode_utf16()
        .flat_map(|u| u.to_le_bytes())
        .collect();
    let port_bytes = rtsp_port.to_be_bytes();
    let source_id = b"karsten-source\0";

    let mut tlvs: Vec<(u8, &[u8])> = vec![
        (TLV_FRIENDLY_NAME, &name_utf16),
        (TLV_RTSP_PORT, &port_bytes),
        (TLV_SOURCE_ID, source_id),
    ];
    let pin_utf16: Vec<u8>;
    if let Some(p) = pin {
        pin_utf16 = p.encode_utf16().flat_map(|u| u.to_le_bytes()).collect();
        tlvs.push((TLV_PIN, &pin_utf16));
    }
    encode_mice_message(CMD_SOURCE_READY, &tlvs)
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
