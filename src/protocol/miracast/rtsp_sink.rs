use std::net::{IpAddr, UdpSocket};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, info, warn};

use super::rtsp_codec::{RtspMessage, format_request, format_response, read_rtsp_message};

#[derive(Debug, Clone)]
pub struct NegotiatedSinkSession {
    pub peer_ip: IpAddr,
    pub rtp_port: u16,
    pub uibc_port: Option<u16>,
    pub width: u32,
    pub height: u32,
    pub fps: u32,
}

fn pick_ephemeral_udp_port() -> Result<u16> {
    let sock = UdpSocket::bind("0.0.0.0:0").context("Failed to allocate ephemeral UDP port")?;
    Ok(sock.local_addr()?.port())
}

async fn write_all(stream: &mut tokio::net::tcp::OwnedWriteHalf, msg: &str) -> Result<()> {
    debug!("RTSP Sink TX:\n{}", msg.trim_end());
    stream.write_all(msg.as_bytes()).await?;
    stream.flush().await?;
    Ok(())
}

async fn connect_with_retry(peer_ip: IpAddr, control_port: u16) -> Result<TcpStream> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        match TcpStream::connect((peer_ip, control_port)).await {
            Ok(s) => return Ok(s),
            Err(e) if tokio::time::Instant::now() < deadline => {
                debug!("Waiting for RTSP source {peer_ip}:{control_port}: {e}");
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            Err(e) => {
                return Err(e).with_context(|| {
                    format!("Failed to connect RTSP client to {peer_ip}:{control_port}")
                });
            }
        }
    }
}

/// Connect as a WFD Sink (RTSP Client) to `peer_ip:control_port`, run M1-M7,
/// and return the negotiated RTP port + teardown handle.
pub async fn connect_and_negotiate(
    peer_ip: IpAddr,
    control_port: u16,
    ended_tx: mpsc::UnboundedSender<Option<String>>,
) -> Result<(NegotiatedSinkSession, oneshot::Sender<()>)> {
    let rtp_port = pick_ephemeral_udp_port()?;
    let stream = connect_with_retry(peer_ip, control_port).await?;
    info!("RTSP Sink connected to {peer_ip}:{control_port}, local RTP port={rtp_port}");

    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    let mut next_cseq: u32 = 1;

    let read_timeout = Duration::from_secs(15);

    // M1: Wait for Source OPTIONS * and reply 200 OK before sending M2.
    loop {
        let msg = tokio::time::timeout(read_timeout, read_rtsp_message(&mut reader))
            .await
            .context("Timed out waiting for M1 OPTIONS from source")??;
        match msg {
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
                break;
            }
            other => warn!("Unexpected RTSP message waiting for M1: {other:?}"),
        }
    }

    // M2: Send Sink OPTIONS * and wait for 200 OK.
    let m2 = format_request(
        "OPTIONS",
        "*",
        next_cseq,
        &[("Require", "org.wfa.wfd1.0")],
        "",
    );
    next_cseq += 1;
    write_all(&mut write_half, &m2).await?;

    loop {
        let msg = tokio::time::timeout(read_timeout, read_rtsp_message(&mut reader))
            .await
            .context("Timed out waiting for M2 OPTIONS response")??;
        match msg {
            RtspMessage::Response { status: 200, .. } => break,
            RtspMessage::Response { status, reason, .. } => {
                bail!("M2 OPTIONS failed: {status} {reason}");
            }
            RtspMessage::Request { method, headers, .. } => {
                let cseq = headers.get("cseq").and_then(|s| s.parse().ok()).unwrap_or(1);
                let resp = format_response(200, "OK", cseq, &[], "");
                write_all(&mut write_half, &resp).await?;
                debug!("Handled interleaved {method} during M2");
            }
        }
    }

    // M3: Respond to Source GET_PARAMETER; M4: SET_PARAMETER; M5: SET_PARAMETER trigger SETUP
    let mut presentation_url = format!("rtsp://{peer_ip}/wfd1.0/streamid=0");
    let mut uibc_port: Option<u16> = None;
    loop {
        let msg = tokio::time::timeout(read_timeout, read_rtsp_message(&mut reader))
            .await
            .context("Timed out waiting for M3-M5 from source")??;
        match msg {
            RtspMessage::Request {
                method,
                headers,
                body,
                ..
            } => {
                let cseq = headers.get("cseq").and_then(|s| s.parse().ok()).unwrap_or(1);
                match method.as_str() {
                    "GET_PARAMETER" => {
                        let resp_body = build_m3_response(&body, rtp_port);
                        let resp = format_response(200, "OK", cseq, &[], &resp_body);
                        write_all(&mut write_half, &resp).await?;
                    }
                    "SET_PARAMETER" => {
                        if let Some(url) = parse_presentation_url(&body) {
                            presentation_url = url;
                        }
                        if let Some(port) = crate::input::uibc::parse_uibc_m4_port(&body) {
                            info!("Source enabled UIBC on port {port}");
                            uibc_port = Some(port);
                        }
                        let resp = format_response(200, "OK", cseq, &[], "");
                        write_all(&mut write_half, &resp).await?;
                        if body.contains("wfd_trigger_method:") && body.contains("SETUP") {
                            break;
                        }
                    }
                    other => {
                        debug!("Ignoring RTSP request {other} before M5");
                        let resp = format_response(200, "OK", cseq, &[], "");
                        write_all(&mut write_half, &resp).await?;
                    }
                }
            }
            RtspMessage::Response { .. } => {}
        }
    }

    // M6: Sink -> Source SETUP
    let transport = format!("RTP/AVP/UDP;unicast;client_port={rtp_port}");
    let setup_req = format_request(
        "SETUP",
        &presentation_url,
        next_cseq,
        &[("Transport", &transport)],
        "",
    );
    next_cseq += 1;
    write_all(&mut write_half, &setup_req).await?;

    let (session_id, keepalive_secs) = loop {
        let msg = tokio::time::timeout(read_timeout, read_rtsp_message(&mut reader))
            .await
            .context("Timed out waiting for M6 SETUP response")??;
        match msg {
            RtspMessage::Response {
                status: 200,
                headers,
                ..
            } => {
                let raw = headers
                    .get("session")
                    .map(String::as_str)
                    .unwrap_or("12345678");
                let mut parts = raw.split(';');
                let sid = parts.next().unwrap_or("12345678").trim().to_string();
                let timeout_s = parts
                    .find_map(|p| {
                        p.trim()
                            .strip_prefix("timeout=")
                            .and_then(|v| v.trim().parse::<u64>().ok())
                    })
                    .unwrap_or(60)
                    .clamp(15, 300);
                break (sid, timeout_s);
            }
            RtspMessage::Response { status, reason, .. } => {
                bail!("M6 SETUP failed: {status} {reason}");
            }
            RtspMessage::Request { method, headers, .. } => {
                let cseq = headers.get("cseq").and_then(|s| s.parse().ok()).unwrap_or(1);
                let resp = format_response(200, "OK", cseq, &[], "");
                write_all(&mut write_half, &resp).await?;
                debug!("Handled interleaved {method} during M6");
            }
        }
    };

    // M7: Sink -> Source PLAY
    let play_req = format_request(
        "PLAY",
        &presentation_url,
        next_cseq,
        &[("Session", &session_id)],
        "",
    );
    next_cseq += 1;
    write_all(&mut write_half, &play_req).await?;

    loop {
        let msg = tokio::time::timeout(read_timeout, read_rtsp_message(&mut reader))
            .await
            .context("Timed out waiting for M7 PLAY response")??;
        match msg {
            RtspMessage::Response { status: 200, .. } => break,
            RtspMessage::Response { status, reason, .. } => {
                bail!("M7 PLAY failed: {status} {reason}");
            }
            RtspMessage::Request { headers, .. } => {
                let cseq = headers.get("cseq").and_then(|s| s.parse().ok()).unwrap_or(1);
                let resp = format_response(200, "OK", cseq, &[("Session", &session_id)], "");
                write_all(&mut write_half, &resp).await?;
            }
        }
    }

    let (teardown_tx, mut teardown_rx) = oneshot::channel();
    let idle_timeout = Duration::from_secs(keepalive_secs.saturating_add(15));
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut teardown_rx => {
                    let td = format_request("TEARDOWN", &presentation_url, next_cseq, &[("Session", &session_id)], "");
                    let _ = write_all(&mut write_half, &td).await;
                    break;
                }
                msg = tokio::time::timeout(idle_timeout, read_rtsp_message(&mut reader)) => {
                    match msg {
                        Ok(Ok(RtspMessage::Request { method, headers, body, .. })) => {
                            let cseq = headers.get("cseq").and_then(|s| s.parse().ok()).unwrap_or(1);
                            let resp = format_response(200, "OK", cseq, &[("Session", &session_id)], "");
                            if write_all(&mut write_half, &resp).await.is_err() {
                                let _ = ended_tx.send(Some("RTSP write failed".into()));
                                break;
                            }
                            let trigger_teardown = method == "SET_PARAMETER"
                                && body.contains("wfd_trigger_method:")
                                && body.contains("TEARDOWN");
                            if method == "TEARDOWN" || trigger_teardown {
                                if trigger_teardown {
                                    let td = format_request("TEARDOWN", &presentation_url, next_cseq, &[("Session", &session_id)], "");
                                    let _ = write_all(&mut write_half, &td).await;
                                }
                                let _ = ended_tx.send(Some("Source requested TEARDOWN".into()));
                                break;
                            }
                        }
                        Ok(Ok(RtspMessage::Response { .. })) => {}
                        Ok(Err(e)) => {
                            let _ = ended_tx.send(Some(e.to_string()));
                            break;
                        }
                        Err(_) => {
                            let _ = ended_tx.send(Some("RTSP keepalive timed out".into()));
                            break;
                        }
                    }
                }
            }
        }
    });

    Ok((
        NegotiatedSinkSession {
            peer_ip,
            rtp_port,
            uibc_port,
            width: 1920,
            height: 1080,
            fps: 60,
        },
        teardown_tx,
    ))
}

fn build_m3_response(query_body: &str, rtp_port: u16) -> String {
    let mut lines = Vec::new();
    for param in query_body.lines().map(str::trim).filter(|l| !l.is_empty()) {
        match param {
            "wfd_video_formats" => {
                // Native 1080p60 (CEA idx 7 -> 0x38), H.264 CBP+CHP (0x03), Level 3.1-4.2 (0x1F)
                lines.push("wfd_video_formats: 38 00 03 1F 0001FFFF 1FFFFFFF 00000000 00 0000 0000 00 none none".to_string());
            }
            "wfd_audio_codecs" => {
                // LPCM 48kHz + AAC-LC 48kHz
                lines.push("wfd_audio_codecs: LPCM 00000003 00, AAC 0000000F 00".to_string());
            }
            "wfd_client_rtp_ports" => {
                lines.push(format!(
                    "wfd_client_rtp_ports: RTP/AVP/UDP;unicast {rtp_port} 0 mode=play"
                ));
            }
            "wfd_coupled_sink" => {
                lines.push("wfd_coupled_sink: 00 none".to_string());
            }
            "wfd_uibc_capability" => {
                lines.push(
                    "wfd_uibc_capability: input_category_list=GENERIC; generic_cap_list=Mouse, Keyboard, SingleTouch; hidc_cap_list=none; port=none"
                        .to_string(),
                );
            }
            "wfd_content_protection" => {
                lines.push("wfd_content_protection: none".to_string());
            }
            other => {
                lines.push(format!("{other}: none"));
            }
        }
    }
    if lines.is_empty() {
        lines.push(format!(
            "wfd_client_rtp_ports: RTP/AVP/UDP;unicast {rtp_port} 0 mode=play"
        ));
    }
    let mut out = lines.join("\r\n");
    out.push_str("\r\n");
    out
}

fn parse_presentation_url(body: &str) -> Option<String> {
    for line in body.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("wfd_presentation_URL:") {
            for tok in rest.split_whitespace() {
                if tok.starts_with("rtsp://") {
                    return Some(tok.to_string());
                }
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::miracast::rtsp;

    #[tokio::test]
    async fn m3_response_contains_rtp_port() {
        let resp = build_m3_response(
            "wfd_video_formats\r\nwfd_client_rtp_ports\r\nwfd_uibc_capability\r\n",
            24500,
        );
        assert!(resp.contains("wfd_video_formats:"));
        assert!(resp.contains("RTP/AVP/UDP;unicast 24500 0 mode=play"));
        assert!(resp.contains("wfd_uibc_capability: input_category_list=GENERIC"));
        assert_eq!(rtsp::parse_client_rtp_port(&resp), Some(24500));
    }
}
