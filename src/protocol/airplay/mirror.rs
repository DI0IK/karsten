use std::io::Cursor;
use std::net::IpAddr;

use anyhow::{Context, Result, bail};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use crate::protocol::AirPlayFrame;

/// Build a binary AirPlay mirror stream packet (128-byte header + payload).
/// `payload_type`: 0 = H.264 AVCC video frame, 1 = AVCDecoderConfigurationRecord.
pub fn build_mirror_packet(payload_type: u16, pts_us: u64, payload: &[u8]) -> Vec<u8> {
    let mut hdr = [0u8; 128];
    hdr[0..4].copy_from_slice(&(payload.len() as u32).to_le_bytes());
    hdr[4..6].copy_from_slice(&payload_type.to_le_bytes());
    // NTP-like timestamp in microseconds
    hdr[8..16].copy_from_slice(&pts_us.to_le_bytes());

    let mut out = Vec::with_capacity(128 + payload.len());
    out.extend_from_slice(&hdr);
    out.extend_from_slice(payload);
    out
}

pub fn build_avcc_config(sps: &[u8], pps: &[u8]) -> Vec<u8> {
    let mut cfg = Vec::with_capacity(11 + sps.len() + pps.len());
    cfg.push(1);
    cfg.push(*sps.get(1).unwrap_or(&0x42));
    cfg.push(*sps.get(2).unwrap_or(&0xC0));
    cfg.push(*sps.get(3).unwrap_or(&0x28));
    cfg.push(0xFF);
    cfg.push(0xE1);
    cfg.extend_from_slice(&(sps.len() as u16).to_be_bytes());
    cfg.extend_from_slice(sps);
    cfg.push(1);
    cfg.extend_from_slice(&(pps.len() as u16).to_be_bytes());
    cfg.extend_from_slice(pps);
    cfg
}

/// Send an HTTP/1.1 request over an AirPlay control connection and read the status + body.
pub async fn http_exchange(
    stream: &mut TcpStream,
    method: &str,
    path: &str,
    content_type: Option<&str>,
    body: &[u8],
) -> Result<(u16, Vec<u8>)> {
    let mut req = format!(
        "{method} {path} HTTP/1.1\r\n\
         User-Agent: AirPlay/320.20\r\n\
         X-Apple-Device-ID: 0x112233445566\r\n\
         Content-Length: {}\r\n",
        body.len()
    );
    if let Some(ct) = content_type {
        req.push_str(&format!("Content-Type: {ct}\r\n"));
    }
    req.push_str("\r\n");

    stream.write_all(req.as_bytes()).await?;
    if !body.is_empty() {
        stream.write_all(body).await?;
    }
    stream.flush().await?;

    let mut raw = Vec::new();
    let mut tmp = [0u8; 4096];
    let header_end;
    loop {
        let n = stream.read(&mut tmp).await.context("AirPlay HTTP EOF")?;
        if n == 0 {
            bail!("AirPlay connection closed");
        }
        raw.extend_from_slice(&tmp[..n]);
        if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            header_end = pos + 4;
            break;
        }
    }

    let hdr_str = String::from_utf8_lossy(&raw[..header_end]);
    let status = hdr_str
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(500);

    let content_len = hdr_str
        .lines()
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            if k.trim().eq_ignore_ascii_case("content-length") {
                v.trim().parse::<usize>().ok()
            } else {
                None
            }
        })
        .unwrap_or(0);

    while raw.len() < header_end + content_len {
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            break;
        }
        raw.extend_from_slice(&tmp[..n]);
    }

    let resp_body = raw[header_end..(header_end + content_len).min(raw.len())].to_vec();
    Ok((status, resp_body))
}

/// Start AirPlay mirroring session (`POST /stream` + TCP mirror video loop).
pub async fn run_mirror_stream(
    ip: IpAddr,
    mirror_port: u16,
    mut frame_rx: mpsc::Receiver<AirPlayFrame>,
    mut stop_rx: tokio::sync::oneshot::Receiver<()>,
) -> Result<()> {
    let mut video_tcp = TcpStream::connect((ip, mirror_port))
        .await
        .with_context(|| format!("Failed to connect AirPlay mirror port {ip}:{mirror_port}"))?;
    info!("Connected AirPlay mirror video socket to {ip}:{mirror_port}");

    let mut sent_config = false;
    loop {
        tokio::select! {
            _ = &mut stop_rx => {
                debug!("AirPlay mirror stream stopping");
                break;
            }
            frame = frame_rx.recv() => {
                let Some(f) = frame else { break; };
                if let AirPlayFrame::VideoAvcc { data, pts_us, sps_pps, .. } = f {
                    if !sent_config {
                        if let Some((sps, pps)) = sps_pps {
                            let cfg = build_avcc_config(&sps, &pps);
                            let pkt = build_mirror_packet(1, pts_us, &cfg);
                            if video_tcp.write_all(&pkt).await.is_err() {
                                break;
                            }
                            sent_config = true;
                        }
                    }
                    if sent_config && !data.is_empty() {
                        let pkt = build_mirror_packet(0, pts_us, &data);
                        if video_tcp.write_all(&pkt).await.is_err() {
                            warn!("AirPlay mirror TCP write closed");
                            break;
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

pub fn build_stream_plist(stream_conn_id: u64) -> Result<Vec<u8>> {
    let mut dict = plist::Dictionary::new();
    dict.insert("deviceID".into(), plist::Value::String("11:22:33:44:55:66".into()));
    dict.insert("sessionID".into(), plist::Value::String("karsten-ap-1".into()));
    dict.insert("streamConnectionID".into(), plist::Value::Integer((stream_conn_id as i64).into()));
    dict.insert("type".into(), plist::Value::Integer(110.into()));
    let mut buf = Cursor::new(Vec::new());
    plist::to_writer_binary(&mut buf, &plist::Value::Dictionary(dict))?;
    Ok(buf.into_inner())
}
