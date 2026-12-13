use anyhow::{Result, bail};
use tokio::io::{AsyncRead, AsyncReadExt};

pub const MICE_SERVICE_TYPE: &str = "_display._tcp.local.";
pub const MICE_DEFAULT_PORT: u16 = 7250;

// MS-MICE message commands (per [MS-MICE] 2.2)
pub const CMD_SOURCE_READY: u8 = 0x01;
pub const CMD_STOP_PROJECTION: u8 = 0x02;

// TLV types
pub const TLV_FRIENDLY_NAME: u8 = 0x00;
pub const TLV_RTSP_PORT: u8 = 0x01;
pub const TLV_SOURCE_ID: u8 = 0x02;
pub const TLV_PIN: u8 = 0x04;

pub const MAX_MICE_FRAME_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MiceMessage {
    pub command: u8,
    pub tlvs: Vec<(u8, Vec<u8>)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceReadyInfo {
    pub friendly_name: String,
    pub rtsp_port: u16,
    pub source_id: Vec<u8>,
    pub pin: Option<String>,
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

/// Read and decode a single bounded MS-MICE frame from a stream.
pub async fn read_mice_message<R: AsyncRead + Unpin>(reader: &mut R) -> Result<MiceMessage> {
    let mut hdr = [0u8; 4];
    reader.read_exact(&mut hdr).await?;
    let total_len = u16::from_be_bytes([hdr[0], hdr[1]]) as usize;
    if !(4..=MAX_MICE_FRAME_BYTES).contains(&total_len) {
        bail!("Invalid MS-MICE frame length: {total_len}");
    }
    if hdr[2] != 0x01 {
        bail!("Unsupported MS-MICE version: {}", hdr[2]);
    }
    let command = hdr[3];
    let body_len = total_len - 4;
    let mut body = vec![0u8; body_len];
    if body_len > 0 {
        reader.read_exact(&mut body).await?;
    }

    let mut tlvs = Vec::new();
    let mut pos = 0;
    while pos < body.len() {
        if pos + 3 > body.len() {
            bail!("Truncated MS-MICE TLV header");
        }
        let t = body[pos];
        let len = u16::from_be_bytes([body[pos + 1], body[pos + 2]]) as usize;
        pos += 3;
        if pos + len > body.len() {
            bail!("Truncated MS-MICE TLV payload");
        }
        tlvs.push((t, body[pos..pos + len].to_vec()));
        pos += len;
    }

    Ok(MiceMessage { command, tlvs })
}

fn decode_utf16_le(bytes: &[u8]) -> String {
    let units: Vec<u16> = bytes
        .as_chunks::<2>()
        .0
        .iter()
        .map(|c| u16::from_le_bytes([c[0], c[1]]))
        .collect();
    String::from_utf16_lossy(&units)
        .trim_end_matches('\0')
        .to_string()
}

pub fn parse_source_ready(msg: &MiceMessage) -> Result<SourceReadyInfo> {
    if msg.command != CMD_SOURCE_READY {
        bail!("Expected CMD_SOURCE_READY, got 0x{:02x}", msg.command);
    }
    let mut friendly_name = String::from("MS-MICE Source");
    let mut rtsp_port = 7236u16;
    let mut source_id = Vec::new();
    let mut pin = None;

    for (t, val) in &msg.tlvs {
        match *t {
            TLV_FRIENDLY_NAME => {
                let decoded = decode_utf16_le(val);
                if !decoded.is_empty() {
                    friendly_name = decoded;
                }
            }
            TLV_RTSP_PORT if val.len() == 2 => {
                rtsp_port = u16::from_be_bytes([val[0], val[1]]);
            }
            TLV_SOURCE_ID => {
                source_id = val.clone();
            }
            TLV_PIN => {
                let decoded = decode_utf16_le(val);
                if !decoded.is_empty() {
                    pin = Some(decoded);
                }
            }
            _ => {}
        }
    }

    Ok(SourceReadyInfo {
        friendly_name,
        rtsp_port,
        source_id,
        pin,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn roundtrips_source_ready() {
        let pkt = build_source_ready("karsten-host", 7236, Some("12345678"));
        let mut cursor = &pkt[..];
        let msg = read_mice_message(&mut cursor).await.unwrap();
        let info = parse_source_ready(&msg).unwrap();
        assert_eq!(info.friendly_name, "karsten-host");
        assert_eq!(info.rtsp_port, 7236);
        assert_eq!(info.pin.as_deref(), Some("12345678"));
    }

    #[tokio::test]
    async fn rejects_invalid_length_frame() {
        let bad = [0x00, 0x02, 0x01, CMD_SOURCE_READY];
        let mut cursor = &bad[..];
        assert!(read_mice_message(&mut cursor).await.is_err());
    }
}
