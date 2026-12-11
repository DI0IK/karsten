use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use crate::input::uibc;
use crate::protocol::{BackendEvent, MediaControl};
use crate::types::CropRect;

/// Result of RTSP M1-M4 negotiation before SETUP/PLAY.
#[derive(Debug, Clone)]
pub struct NegotiatedWfdSession {
    pub peer_ip: IpAddr,
    pub rtp_port: u16,
    pub width: u32,
    pub height: u32,
    pub fps: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RtspMessage {
    Request {
        method: String,
        uri: String,
        headers: HashMap<String, String>,
        body: String,
    },
    Response {
        status: u16,
        reason: String,
        headers: HashMap<String, String>,
        body: String,
    },
}

impl RtspMessage {
    pub fn cseq(&self) -> Option<u32> {
        let headers = match self {
            Self::Request { headers, .. } | Self::Response { headers, .. } => headers,
        };
        headers.get("cseq").and_then(|v| v.trim().parse().ok())
    }
}

pub async fn read_rtsp_message<R: AsyncBufReadExt + Unpin>(reader: &mut R) -> Result<RtspMessage> {
    let mut start_line = String::new();
    loop {
        start_line.clear();
        let n = reader.read_line(&mut start_line).await?;
        if n == 0 {
            bail!("RTSP connection closed by peer");
        }
        let trimmed = start_line.trim();
        if !trimmed.is_empty() {
            break;
        }
    }

    let mut headers = HashMap::new();
    let mut content_length = 0usize;
    loop {
        let mut line = String::new();
        let n = reader.read_line(&mut line).await?;
        if n == 0 {
            bail!("RTSP EOF inside headers");
        }
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            break;
        }
        if let Some((k, v)) = trimmed.split_once(':') {
            let key = k.trim().to_ascii_lowercase();
            let val = v.trim().to_string();
            if key == "content-length" {
                content_length = val.parse().unwrap_or(0);
            }
            headers.insert(key, val);
        }
    }

    let mut body = String::new();
    if content_length > 0 {
        let mut buf = vec![0u8; content_length];
        reader.read_exact(&mut buf).await?;
        body = String::from_utf8_lossy(&buf).into_owned();
    }

    let parts: Vec<&str> = start_line.trim().splitn(3, ' ').collect();
    if parts.len() < 2 {
        bail!("Malformed RTSP start line: {}", start_line.trim());
    }

    if parts[0].starts_with("RTSP/") {
        let status = parts[1].parse::<u16>().context("Invalid RTSP status code")?;
        let reason = parts.get(2).copied().unwrap_or("").to_string();
        Ok(RtspMessage::Response {
            status,
            reason,
            headers,
            body,
        })
    } else {
        Ok(RtspMessage::Request {
            method: parts[0].to_string(),
            uri: parts[1].to_string(),
            headers,
            body,
        })
    }
}

pub fn format_request(
    method: &str,
    uri: &str,
    cseq: u32,
    extra_headers: &[(&str, &str)],
    body: &str,
) -> String {
    let mut out = format!("{method} {uri} RTSP/1.0\r\nCSeq: {cseq}\r\n");
    for (k, v) in extra_headers {
        out.push_str(&format!("{k}: {v}\r\n"));
    }
    if !body.is_empty() {
        out.push_str(&format!(
            "Content-Type: text/parameters\r\nContent-Length: {}\r\n",
            body.len()
        ));
    }
    out.push_str("\r\n");
    out.push_str(body);
    out
}

pub fn format_response(
    status: u16,
    reason: &str,
    cseq: u32,
    extra_headers: &[(&str, &str)],
    body: &str,
) -> String {
    let mut out = format!("RTSP/1.0 {status} {reason}\r\nCSeq: {cseq}\r\n");
    for (k, v) in extra_headers {
        out.push_str(&format!("{k}: {v}\r\n"));
    }
    if !body.is_empty() {
        out.push_str(&format!(
            "Content-Type: text/parameters\r\nContent-Length: {}\r\n",
            body.len()
        ));
    }
    out.push_str("\r\n");
    out.push_str(body);
    out
}

/// Parse `wfd_client_rtp_ports: RTP/AVP/UDP;unicast 19000 0 mode=play` -> `19000`.
pub fn parse_client_rtp_port(body: &str) -> Option<u16> {
    for line in body.lines() {
        let line = line.trim();
        if let Some(rest) = line.strip_prefix("wfd_client_rtp_ports:") {
            for token in rest.split_whitespace() {
                if let Ok(port) = token.parse::<u16>()
                    && port > 0 {
                        return Some(port);
                    }
            }
        }
    }
    None
}

async fn write_all(stream: &mut tokio::net::tcp::OwnedWriteHalf, msg: &str) -> Result<()> {
    debug!("RTSP TX:\n{}", msg.trim_end());
    stream.write_all(msg.as_bytes()).await?;
    stream.flush().await?;
    Ok(())
}

/// Bind TCP 0.0.0.0:7236, accept the Miracast sink, run M1-M5, and spawn the
/// M6/M7/keepalive loop. Returns the negotiated session + MediaControl receiver.
pub async fn accept_and_negotiate(
    audio: bool,
    uibc_enabled: bool,
    crop: Option<CropRect>,
    touch_output: Option<String>,
    events: mpsc::UnboundedSender<BackendEvent>,
) -> Result<(
    NegotiatedWfdSession,
    mpsc::UnboundedReceiver<MediaControl>,
    tokio::sync::oneshot::Sender<()>,
)> {
    let listener = TcpListener::bind("0.0.0.0:7236")
        .await
        .context("Failed to bind RTSP server on 0.0.0.0:7236")?;
    info!("Listening for Miracast RTSP sink on 0.0.0.0:7236");

    let (stream, addr): (TcpStream, SocketAddr) = tokio::time::timeout(
        Duration::from_secs(30),
        listener.accept(),
    )
    .await
    .context("Timed out waiting for sink to connect to RTSP port 7236")??;

    let peer_ip = addr.ip();
    info!("Miracast sink connected from {addr}");
    let _ = events.send(BackendEvent::StageUpdate("RTSP M1/M2 OPTIONS".into()));

    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    let mut next_cseq: u32 = 1;

    // M1: Source -> Sink OPTIONS *
    let m1 = format_request(
        "OPTIONS",
        "*",
        next_cseq,
        &[("Require", "org.wfa.wfd1.0")],
        "",
    );
    next_cseq += 1;
    write_all(&mut write_half, &m1).await?;

    // Wait for M1 200 OK and M2 OPTIONS * from Sink (in either order)
    let mut m1_done = false;
    let mut m2_done = false;
    while !(m1_done && m2_done) {
        match read_rtsp_message(&mut reader).await? {
            RtspMessage::Response { status: 200, .. } => {
                m1_done = true;
            }
            RtspMessage::Response { status, reason, .. } => {
                bail!("M1 OPTIONS failed: {status} {reason}");
            }
            RtspMessage::Request { method, headers, .. } if method == "OPTIONS" => {
                let cseq = headers.get("cseq").and_then(|s| s.parse().ok()).unwrap_or(1);
                let resp = format_response(
                    200,
                    "OK",
                    cseq,
                    &[(
                        "Public",
                        "org.wfa.wfd1.0, SETUP, TEARDOWN, PLAY, PAUSE, GET_PARAMETER, SET_PARAMETER",
                    )],
                    "",
                );
                write_all(&mut write_half, &resp).await?;
                m2_done = true;
            }
            other => {
                warn!("Unexpected RTSP message during M1/M2: {other:?}");
            }
        }
    }

    // M3: GET_PARAMETER (matching Android's Cynap-compatible query list, no Server: header)
    let _ = events.send(BackendEvent::StageUpdate("RTSP M3 GET_PARAMETER".into()));
    let m3_body = "wfd_video_formats\r\nwfd_audio_codecs\r\nwfd_uibc_capability\r\nwfd_client_rtp_ports\r\nwfd_content_protection\r\n";
    let m3_cseq = next_cseq;
    next_cseq += 1;
    let m3 = format_request("GET_PARAMETER", "rtsp://localhost/wfd1.0", m3_cseq, &[], m3_body);
    write_all(&mut write_half, &m3).await?;

    let m3_resp_body = loop {
        match read_rtsp_message(&mut reader).await? {
            RtspMessage::Response { status: 200, body, .. } => break body,
            RtspMessage::Response { status, reason, .. } => {
                bail!("M3 GET_PARAMETER failed: {status} {reason}");
            }
            RtspMessage::Request { method, headers, .. } if method == "OPTIONS" => {
                let cseq = headers.get("cseq").and_then(|s| s.parse().ok()).unwrap_or(1);
                let resp = format_response(
                    200,
                    "OK",
                    cseq,
                    &[(
                        "Public",
                        "org.wfa.wfd1.0, SETUP, TEARDOWN, PLAY, PAUSE, GET_PARAMETER, SET_PARAMETER",
                    )],
                    "",
                );
                write_all(&mut write_half, &resp).await?;
            }
            other => debug!("Ignoring RTSP message while waiting for M3: {other:?}"),
        }
    };

    let rtp_port = parse_client_rtp_port(&m3_resp_body).unwrap_or(19000);
    info!("Negotiated sink RTP port: {rtp_port}");

    // Determine local IP for wfd_presentation_URL (best effort: query socket local addr)
    let local_ip = write_half
        .local_addr()
        .map(|a| a.ip().to_string())
        .unwrap_or_else(|_| "192.168.1.2".to_string());

    let mut uibc_stop_tx: Option<tokio::sync::oneshot::Sender<()>> = None;
    let uibc_lines = if uibc_enabled {
        if let Some(cap) = uibc::parse_uibc_capability(&m3_resp_body) {
            if cap.generic_touch {
                if let Err(e) = uibc::check_inputd_available().await {
                    warn!("UIBC touch unavailable ({e:#}); continuing without touch input");
                    String::new()
                } else {
                    let uibc_port = cap.port.unwrap_or(uibc::DEFAULT_UIBC_PORT);
                    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
                    match uibc::spawn_uibc_listener(
                        uibc_port,
                        1920,
                        1080,
                        crop,
                        touch_output,
                        stop_rx,
                    )
                    .await
                    {
                        Ok(()) => {
                            uibc_stop_tx = Some(stop_tx);
                            info!("UIBC touch receive enabled on port {uibc_port}");
                            uibc::format_uibc_m4_params(uibc_port)
                        }
                        Err(e) => {
                            warn!("Failed to start UIBC listener: {e:#}");
                            String::new()
                        }
                    }
                }
            } else {
                info!("Sink UIBC capability does not advertise generic touch");
                String::new()
            }
        } else {
            info!("Sink does not advertise UIBC capability");
            String::new()
        }
    } else {
        String::new()
    };

    // M4: SET_PARAMETER (1920x1080p30 Constrained Baseline)
    let _ = events.send(BackendEvent::StageUpdate("RTSP M4 SET_PARAMETER".into()));
    let audio_line = if audio {
        "wfd_audio_codecs: AAC 00000001 00\r\n"
    } else {
        ""
    };
    let m4_body = format!(
        "wfd_video_formats: 00 00 02 04 00000080 00000000 00000000 00 0000 0000 00 none none\r\n\
         {audio_line}\
         {uibc_lines}\
         wfd_presentation_URL: rtsp://{local_ip}/wfd1.0/streamid=0 none\r\n\
         wfd_client_rtp_ports: RTP/AVP/UDP;unicast {rtp_port} 0 mode=play\r\n"
    );
    let m4_cseq = next_cseq;
    next_cseq += 1;
    let m4 = format_request("SET_PARAMETER", "rtsp://localhost/wfd1.0", m4_cseq, &[], &m4_body);
    write_all(&mut write_half, &m4).await?;

    loop {
        match read_rtsp_message(&mut reader).await? {
            RtspMessage::Response { status: 200, .. } => break,
            RtspMessage::Response { status, reason, .. } => {
                bail!("M4 SET_PARAMETER failed: {status} {reason}");
            }
            other => debug!("Ignoring RTSP message while waiting for M4: {other:?}"),
        }
    }

    // M5: Trigger SETUP
    let _ = events.send(BackendEvent::StageUpdate("RTSP M5-M7 SETUP/PLAY".into()));
    let m5_cseq = next_cseq;
    next_cseq += 1;
    let m5 = format_request(
        "SET_PARAMETER",
        "rtsp://localhost/wfd1.0",
        m5_cseq,
        &[],
        "wfd_trigger_method: SETUP\r\n",
    );
    write_all(&mut write_half, &m5).await?;

    loop {
        match read_rtsp_message(&mut reader).await? {
            RtspMessage::Response { status: 200, .. } => break,
            RtspMessage::Response { status, reason, .. } => {
                bail!("M5 trigger SETUP failed: {status} {reason}");
            }
            other => debug!("Ignoring RTSP message while waiting for M5: {other:?}"),
        }
    }

    let (ctrl_tx, ctrl_rx) = mpsc::unbounded_channel();
    let (teardown_tx, mut teardown_rx) = tokio::sync::oneshot::channel::<()>();

    // Spawn M6/M7 + keepalive + IDR request + TEARDOWN loop
    tokio::spawn(async move {
        let session_id = "karstend-wfd-1";
        let mut keepalive_interval = tokio::time::interval(Duration::from_secs(25));
        keepalive_interval.tick().await;

        loop {
            tokio::select! {
                _ = &mut teardown_rx => {
                    if let Some(tx) = uibc_stop_tx.take() {
                        let _ = tx.send(());
                    }
                    let cseq = next_cseq;
                    let td = format_request(
                        "SET_PARAMETER",
                        "rtsp://localhost/wfd1.0",
                        cseq,
                        &[("Session", session_id)],
                        "wfd_trigger_method: TEARDOWN\r\n",
                    );
                    let _ = tokio::time::timeout(
                        Duration::from_millis(500),
                        write_all(&mut write_half, &td),
                    )
                    .await;
                    // Give the sink a brief moment to process TEARDOWN before dropping Wi-Fi
                    let _ = tokio::time::timeout(Duration::from_millis(300), read_rtsp_message(&mut reader)).await;
                    let _ = ctrl_tx.send(MediaControl::Stop);
                    break;
                }
                _ = keepalive_interval.tick() => {
                    let cseq = next_cseq;
                    next_cseq += 1;
                    let ka = format_request("GET_PARAMETER", "rtsp://localhost/wfd1.0", cseq, &[("Session", session_id)], "");
                    if write_all(&mut write_half, &ka).await.is_err() {
                        if let Some(tx) = uibc_stop_tx.take() {
                            let _ = tx.send(());
                        }
                        let _ = ctrl_tx.send(MediaControl::Stop);
                        let _ = events.send(BackendEvent::Disconnected(Some("RTSP keepalive failed".into())));
                        break;
                    }
                }
                msg = read_rtsp_message(&mut reader) => {
                    match msg {
                        Ok(RtspMessage::Request { method, headers, body, .. }) => {
                            let cseq = headers.get("cseq").and_then(|s| s.parse().ok()).unwrap_or(1);
                            match method.as_str() {
                                "SETUP" => {
                                    let transport = format!(
                                        "RTP/AVP/UDP;unicast;client_port={rtp_port};server_port=19000"
                                    );
                                    let sess_hdr = format!("{session_id};timeout=60");
                                    let resp = format_response(
                                        200,
                                        "OK",
                                        cseq,
                                        &[("Session", &sess_hdr), ("Transport", &transport)],
                                        "",
                                    );
                                    if write_all(&mut write_half, &resp).await.is_err() {
                                        break;
                                    }
                                }
                                "PLAY" => {
                                    let resp = format_response(
                                        200,
                                        "OK",
                                        cseq,
                                        &[("Session", session_id)],
                                        "",
                                    );
                                    if write_all(&mut write_half, &resp).await.is_err() {
                                        break;
                                    }
                                    let _ = ctrl_tx.send(MediaControl::ForceKeyframe);
                                    let _ = events.send(BackendEvent::StageUpdate("Streaming".into()));
                                }
                                "SET_PARAMETER" => {
                                    if body.contains("wfd_idr_request") {
                                        debug!("Sink requested IDR keyframe");
                                        let _ = ctrl_tx.send(MediaControl::ForceKeyframe);
                                    }
                                    let resp = format_response(200, "OK", cseq, &[("Session", session_id)], "");
                                    let _ = write_all(&mut write_half, &resp).await;
                                }
                                "GET_PARAMETER" => {
                                    let resp = format_response(200, "OK", cseq, &[("Session", session_id)], "");
                                    let _ = write_all(&mut write_half, &resp).await;
                                }
                                "TEARDOWN" => {
                                    if let Some(tx) = uibc_stop_tx.take() {
                                        let _ = tx.send(());
                                    }
                                    let resp = format_response(200, "OK", cseq, &[("Session", session_id)], "");
                                    let _ = write_all(&mut write_half, &resp).await;
                                    let _ = ctrl_tx.send(MediaControl::Stop);
                                    let _ = events.send(BackendEvent::Disconnected(Some("Sink sent TEARDOWN".into())));
                                    break;
                                }
                                _ => {
                                    let resp = format_response(200, "OK", cseq, &[], "");
                                    let _ = write_all(&mut write_half, &resp).await;
                                }
                            }
                        }
                        Ok(RtspMessage::Response { .. }) => {}
                        Err(e) => {
                            if let Some(tx) = uibc_stop_tx.take() {
                                let _ = tx.send(());
                            }
                            let _ = ctrl_tx.send(MediaControl::Stop);
                            let _ = events.send(BackendEvent::Disconnected(Some(e.to_string())));
                            break;
                        }
                    }
                }
            }
        }
    });

    Ok((
        NegotiatedWfdSession {
            peer_ip,
            rtp_port,
            width: 1920,
            height: 1080,
            fps: 30,
        },
        ctrl_rx,
        teardown_tx,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_client_rtp_port() {
        let body = "wfd_audio_codecs: AAC 0000000F 00\r\nwfd_client_rtp_ports: RTP/AVP/UDP;unicast 19000 0 mode=play\r\n";
        assert_eq!(parse_client_rtp_port(body), Some(19000));
    }

    #[test]
    fn formats_m3_without_server_header() {
        let req = format_request(
            "GET_PARAMETER",
            "rtsp://localhost/wfd1.0",
            2,
            &[],
            "wfd_video_formats\r\n",
        );
        assert!(req.starts_with("GET_PARAMETER rtsp://localhost/wfd1.0 RTSP/1.0\r\nCSeq: 2\r\n"));
        assert!(!req.contains("Server:"));
        assert!(req.contains("Content-Length: 19\r\n"));
    }

    #[tokio::test]
    async fn parses_rtsp_response() {
        let raw = b"RTSP/1.0 200 OK\r\nCSeq: 2\r\nContent-Length: 5\r\n\r\nhello";
        let mut reader = BufReader::new(&raw[..]);
        let msg = read_rtsp_message(&mut reader).await.unwrap();
        match msg {
            RtspMessage::Response { status, body, .. } => {
                assert_eq!(status, 200);
                assert_eq!(body, "hello");
            }
            _ => panic!("expected response"),
        }
    }
}
