use std::collections::HashMap;

use anyhow::{Context, Result, bail};
use tokio::io::{AsyncBufReadExt, AsyncReadExt};

const MAX_RTSP_HEADERS: usize = 64;
const MAX_RTSP_LINE_BYTES: usize = 8 * 1024;
const MAX_RTSP_BODY_BYTES: usize = 64 * 1024;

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

async fn read_bounded_line<R: AsyncBufReadExt + Unpin>(reader: &mut R) -> Result<String> {
    let mut line = String::new();
    let n = reader
        .take((MAX_RTSP_LINE_BYTES + 1) as u64)
        .read_line(&mut line)
        .await?;
    if n > MAX_RTSP_LINE_BYTES {
        bail!("RTSP header line exceeds {MAX_RTSP_LINE_BYTES} bytes");
    }
    Ok(line)
}

pub async fn read_rtsp_message<R: AsyncBufReadExt + Unpin>(reader: &mut R) -> Result<RtspMessage> {
    let mut start_line;
    loop {
        start_line = read_bounded_line(reader).await?;
        if start_line.is_empty() {
            bail!("RTSP connection closed by peer");
        }
        if !start_line.trim().is_empty() {
            break;
        }
    }

    let mut headers = HashMap::new();
    let mut content_length = 0usize;
    loop {
        if headers.len() >= MAX_RTSP_HEADERS {
            bail!("RTSP message exceeds {MAX_RTSP_HEADERS} headers");
        }
        let line = read_bounded_line(reader).await?;
        if line.is_empty() {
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
                content_length = val
                    .parse::<usize>()
                    .context("Invalid RTSP Content-Length")?;
                if content_length > MAX_RTSP_BODY_BYTES {
                    bail!("RTSP Content-Length {content_length} exceeds {MAX_RTSP_BODY_BYTES} bytes");
                }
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
                    && port > 0
                {
                    return Some(port);
                }
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::BufReader;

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

    #[tokio::test]
    async fn rejects_oversized_content_length() {
        let raw = b"RTSP/1.0 200 OK\r\nCSeq: 1\r\nContent-Length: 9999999\r\n\r\n";
        let mut reader = BufReader::new(&raw[..]);
        assert!(read_rtsp_message(&mut reader).await.is_err());
    }
}
