pub mod hap;
pub mod mirror;

use std::collections::HashMap;
use std::sync::{Arc, Mutex as StdMutex};

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use tokio::net::TcpStream;
use tokio::sync::{Mutex, mpsc, oneshot};
use tracing::info;

use crate::protocol::airplay::hap::{
    TLV_ERROR, TLV_METHOD, TLV_PROOF, TLV_PUBLIC_KEY, TLV_SALT, TLV_STATE, decode_tlv8,
    encode_tlv8, srp_client_step, tlv_find,
};
use crate::protocol::airplay::mirror::{build_stream_plist, http_exchange, run_mirror_stream};
use crate::protocol::mdns::{DiscoveredService, MdnsRegistry};
use crate::protocol::{
    AirPlayFrame, BackendEvent, ConnectParams, MediaControl, MediaTarget, SinkBackend,
};
use crate::types::{PairingMode, SinkInfo, SinkProtocol};

const AIRPLAY_SERVICE_TYPE: &str = "_airplay._tcp.local.";

pub struct AirPlayBackend {
    mdns: MdnsRegistry,
    services: Arc<StdMutex<HashMap<String, DiscoveredService>>>,
    teardown_tx: Mutex<Option<oneshot::Sender<()>>>,
}

impl AirPlayBackend {
    pub fn new(mdns: MdnsRegistry) -> Self {
        Self {
            mdns,
            services: Arc::new(StdMutex::new(HashMap::new())),
            teardown_tx: Mutex::new(None),
        }
    }

    fn to_sink_info(svc: &DiscoveredService) -> SinkInfo {
        let flags = svc
            .txt_get("flags")
            .and_then(|f| u64::from_str_radix(f.trim_start_matches("0x"), 16).ok());
        let pw = svc.txt_get("pw");
        let pin_req = flags.is_some_and(|f| (f & 0x08) != 0) // Bit 3: PIN required
            || pw.is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
        let pairing_mode = if pin_req {
            PairingMode::PinRequired
        } else if flags.is_none() && pw.is_none() {
            PairingMode::Unknown
        } else {
            PairingMode::PbcOnly
        };

        let id = svc
            .txt_get("deviceid")
            .filter(|s| !s.is_empty())
            .unwrap_or(&svc.fullname)
            .to_string();

        SinkInfo {
            id,
            name: svc.instance_name.clone(),
            protocol: SinkProtocol::AirPlay,
            pairing_mode,
            is_group_owner: false,
            strength: 100,
        }
    }

    fn find_service(&self, sink_id: &str) -> Option<DiscoveredService> {
        let map = self.services.lock().unwrap();
        map.values()
            .find(|s| {
                s.txt_get("deviceid") == Some(sink_id)
                    || s.fullname.eq_ignore_ascii_case(sink_id)
                    || s.instance_name.eq_ignore_ascii_case(sink_id)
            })
            .cloned()
    }
}

#[async_trait]
impl SinkBackend for AirPlayBackend {
    fn protocol(&self) -> SinkProtocol {
        SinkProtocol::AirPlay
    }

    async fn start_discovery(&self, events: mpsc::UnboundedSender<BackendEvent>) -> Result<()> {
        let (tx, mut rx) = mpsc::unbounded_channel();
        self.mdns
            .browse(AIRPLAY_SERVICE_TYPE, Arc::clone(&self.services), tx)?;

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

    async fn request_pin(&self, sink_id: &str) -> Result<()> {
        let svc = self
            .find_service(sink_id)
            .ok_or_else(|| anyhow::anyhow!("AirPlay receiver '{sink_id}' not found"))?;
        let ip = svc
            .primary_ip()
            .ok_or_else(|| anyhow::anyhow!("No IP resolved for AirPlay '{sink_id}'"))?;
        let port = if svc.port > 0 { svc.port } else { 7000 };

        let mut tcp = TcpStream::connect((ip, port)).await?;
        let (status, _) = http_exchange(&mut tcp, "POST", "/pair-pin-start", None, &[]).await?;
        if status >= 400 {
            bail!("AirPlay /pair-pin-start failed with HTTP {status}");
        }
        info!("Requested PIN display on AirPlay receiver {ip}:{port}");
        Ok(())
    }

    async fn connect(
        &self,
        sink_id: &str,
        params: ConnectParams<'_>,
        events: mpsc::UnboundedSender<BackendEvent>,
    ) -> Result<(MediaTarget, mpsc::UnboundedReceiver<MediaControl>)> {
        let svc = self
            .find_service(sink_id)
            .ok_or_else(|| anyhow::anyhow!("AirPlay receiver '{sink_id}' not found"))?;
        let ip = svc
            .primary_ip()
            .ok_or_else(|| anyhow::anyhow!("No IP resolved for AirPlay '{sink_id}'"))?;
        let port = if svc.port > 0 { svc.port } else { 7000 };

        let _ = events.send(BackendEvent::StageUpdate(format!("Connecting AirPlay ({ip}:{port})")));
        let mut ctrl = TcpStream::connect((ip, port))
            .await
            .with_context(|| format!("Failed to connect AirPlay {ip}:{port}"))?;

        // 1. Query receiver /info
        let (info_status, info_body) = http_exchange(&mut ctrl, "GET", "/info", None, &[]).await?;
        if info_status == 200
            && let Ok(plist::Value::Dictionary(dict)) = plist::from_bytes::<plist::Value>(&info_body)
                && let Some(plist::Value::Integer(feat)) = dict.get("features")
                    && let Some(f) = feat.as_unsigned() {
                        // Bit 14 (0x4000) / FairPlay SAP requirement check if MFi/FairPlay enforced
                        if (f & (1 << 14)) != 0 && params.pin.is_none() {
                            info!("AirPlay receiver advertises FairPlay/MFi bit; attempting open stream");
                        }
                    }

        // 2. HAP Pair-Setup if PIN was supplied
        if let Some(pin) = params.pin {
            let _ = events.send(BackendEvent::StageUpdate("AirPlay HAP PIN pairing".into()));
            let m1 = encode_tlv8(&[(TLV_METHOD, &[0x00]), (TLV_STATE, &[0x01])]);
            let (st1, b1) = http_exchange(
                &mut ctrl,
                "POST",
                "/pair-setup",
                Some("application/octet-stream"),
                &m1,
            )
            .await?;
            if st1 >= 400 {
                bail!("AirPlay /pair-setup M1 failed: HTTP {st1}");
            }
            let tlv_m2 = decode_tlv8(&b1)?;
            if let Some(err) = tlv_find(&tlv_m2, TLV_ERROR) {
                bail!("AirPlay /pair-setup M2 error: {err:?}");
            }
            let salt = tlv_find(&tlv_m2, TLV_SALT).context("Missing HAP SRP salt")?;
            let server_b = tlv_find(&tlv_m2, TLV_PUBLIC_KEY).context("Missing HAP SRP B")?;

            let (client_a, m1_proof, _session_key) =
                srp_client_step("Pair-Setup", pin, salt, server_b)?;

            let m3 = encode_tlv8(&[
                (TLV_STATE, &[0x03]),
                (TLV_PUBLIC_KEY, &client_a),
                (TLV_PROOF, &m1_proof),
            ]);
            let (st3, b3) = http_exchange(
                &mut ctrl,
                "POST",
                "/pair-setup",
                Some("application/octet-stream"),
                &m3,
            )
            .await?;
            if st3 >= 400 {
                bail!("AirPlay /pair-setup M3 failed: HTTP {st3}");
            }
            let tlv_m4 = decode_tlv8(&b3)?;
            if let Some(err) = tlv_find(&tlv_m4, TLV_ERROR) {
                bail!("AirPlay PIN rejected (HAP error {err:?})");
            }
        }

        // 3. Negotiate mirror stream via POST /stream
        let _ = events.send(BackendEvent::StageUpdate("Starting AirPlay mirror stream".into()));
        let plist_body = build_stream_plist(1)?;
        let (st_stream, resp_stream) = http_exchange(
            &mut ctrl,
            "POST",
            "/stream",
            Some("application/x-apple-binary-plist"),
            &plist_body,
        )
        .await?;

        if st_stream == 403 || st_stream == 470 {
            bail!(
                "AirPlay receiver requires FairPlay SAP or pairing (HTTP {st_stream}); \
                 try `karsten request-pin` first or disable 'Require Password/AirPlay 2 FairPlay' on receiver"
            );
        }
        if st_stream >= 400 {
            bail!("AirPlay POST /stream failed with HTTP {st_stream}");
        }

        let mirror_port = plist::from_bytes::<plist::Value>(&resp_stream)
            .ok()
            .and_then(|v| v.as_dictionary()?.get("dataPort")?.as_unsigned_integer())
            .map(|p| p as u16)
            .unwrap_or(7100);

        let (frame_tx, frame_rx) = mpsc::channel::<AirPlayFrame>(8);
        let (ctrl_tx, ctrl_rx) = mpsc::unbounded_channel();
        let (teardown_tx, stop_rx) = oneshot::channel::<()>();
        *self.teardown_tx.lock().await = Some(teardown_tx);

        let ev_bg = events.clone();
        tokio::spawn(async move {
            let _keep_ctrl = ctrl;
            if let Err(e) = run_mirror_stream(ip, mirror_port, frame_rx, stop_rx).await {
                let _ = ev_bg.send(BackendEvent::Disconnected(Some(e.to_string())));
            }
            let _ = ctrl_tx.send(MediaControl::Stop);
        });

        Ok((
            MediaTarget::AirPlayMirror {
                frame_tx,
                width: 1920,
                height: 1080,
                fps: 30,
                audio: params.audio,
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
