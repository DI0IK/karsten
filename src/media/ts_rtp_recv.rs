use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::net::{IpAddr, UdpSocket};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{Context, Result};
use tracing::debug;

const RTP_PT_MP2T: u8 = 33;
const TS_PACKET_SIZE: usize = 188;
const MAX_REORDER_WINDOW: usize = 16;

/// Extracts the MPEG-TS payload from a single RTP (PT=33) packet.
/// Returns `(sequence_number, ts_payload_slice)`.
pub fn parse_rtp_mp2t(pkt: &[u8]) -> Option<(u16, &[u8])> {
    if pkt.len() < 12 {
        return None;
    }
    let version = pkt[0] >> 6;
    if version != 2 {
        return None;
    }
    let pt = pkt[1] & 0x7F;
    if pt != RTP_PT_MP2T {
        return None;
    }
    let has_ext = (pkt[0] & 0x10) != 0;
    let has_pad = (pkt[0] & 0x20) != 0;
    let cc = (pkt[0] & 0x0F) as usize;
    let seq = u16::from_be_bytes([pkt[2], pkt[3]]);

    let mut offset = 12 + cc * 4;
    if has_ext {
        if pkt.len() < offset + 4 {
            return None;
        }
        let ext_words = u16::from_be_bytes([pkt[offset + 2], pkt[offset + 3]]) as usize;
        offset += 4 + ext_words * 4;
    }
    if offset >= pkt.len() {
        return None;
    }

    let mut end = pkt.len();
    if has_pad {
        let pad_len = pkt[end - 1] as usize;
        if pad_len == 0 || pad_len > end - offset {
            return None;
        }
        end -= pad_len;
    }

    let payload = &pkt[offset..end];
    if payload.is_empty() || !payload.len().is_multiple_of(TS_PACKET_SIZE) {
        // Still allow non-aligned payloads if they start with sync byte 0x47
        if payload.first().copied() != Some(0x47) {
            return None;
        }
    }
    Some((seq, payload))
}

/// Blocking RTP/UDP receiver that strips RTP headers, performs bounded sequence
/// reordering, and implements `std::io::Read` for FFmpeg's `mpegts` demuxer.
pub struct TsRtpReceiver {
    socket: UdpSocket,
    stop: Arc<AtomicBool>,
    pending_bytes: VecDeque<u8>,
    reorder_buf: BTreeMap<u64, Vec<u8>>,
    next_seq: Option<u64>,
    udp_buf: [u8; 2048],
}

impl TsRtpReceiver {
    pub fn bind(port: u16, peer_ip: Option<IpAddr>, stop: Arc<AtomicBool>) -> Result<Self> {
        let socket = UdpSocket::bind(("0.0.0.0", port))
            .with_context(|| format!("Failed to bind RTP UDP socket on 0.0.0.0:{port}"))?;
        if let Some(ip) = peer_ip {
            // Pin UDP socket to the negotiated peer IP so random LAN hosts cannot inject packets.
            socket
                .connect((ip, 0))
                .with_context(|| format!("Failed to pin RTP socket to peer {ip}"))?;
        }
        socket.set_read_timeout(Some(Duration::from_millis(200)))?;
        Ok(Self {
            socket,
            stop,
            pending_bytes: VecDeque::with_capacity(64 * 1024),
            reorder_buf: BTreeMap::new(),
            next_seq: None,
            udp_buf: [0u8; 2048],
        })
    }

    fn flush_ordered(&mut self) {
        while let Some(expected) = self.next_seq {
            if let Some(data) = self.reorder_buf.remove(&expected) {
                self.pending_bytes.extend(data);
                self.next_seq = Some(expected + 1);
            } else {
                break;
            }
        }
        // If buffer grows beyond window, skip lost packet(s) and advance to earliest buffered seq.
        while self.reorder_buf.len() > MAX_REORDER_WINDOW {
            if let Some((&oldest_seq, _)) = self.reorder_buf.iter().next() {
                if let Some(expected) = self.next_seq {
                    debug!(
                        "RTP packet drop detected: expected seq {expected}, jumping to {oldest_seq}"
                    );
                }
                if let Some(data) = self.reorder_buf.remove(&oldest_seq) {
                    self.pending_bytes.extend(data);
                    self.next_seq = Some(oldest_seq + 1);
                    self.flush_ordered();
                    continue;
                }
            }
            break;
        }
    }

    fn recv_more(&mut self) -> io::Result<()> {
        while self.pending_bytes.is_empty() {
            if self.stop.load(Ordering::Acquire) {
                return Ok(());
            }
            match self.socket.recv(&mut self.udp_buf) {
                Ok(n) => {
                    if let Some((seq, payload)) = parse_rtp_mp2t(&self.udp_buf[..n]) {
                        let unwrapped = match self.next_seq {
                            None => {
                                let s = seq as u64;
                                self.next_seq = Some(s);
                                s
                            }
                            Some(expected) => {
                                let diff = seq.wrapping_sub(expected as u16) as i16;
                                if diff < -3000 {
                                    // Stream reset / discontinuity
                                    self.reorder_buf.clear();
                                    let s = seq as u64;
                                    self.next_seq = Some(s);
                                    s
                                } else if diff < 0 {
                                    // Late or duplicate packet; drop to avoid rewinding next_seq
                                    continue;
                                } else {
                                    expected + (diff as u64)
                                }
                            }
                        };
                        self.reorder_buf.insert(unwrapped, payload.to_vec());
                        self.flush_ordered();
                    }
                }
                Err(e)
                    if e.kind() == io::ErrorKind::WouldBlock
                        || e.kind() == io::ErrorKind::TimedOut =>
                {
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}

impl io::Read for TsRtpReceiver {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.pending_bytes.is_empty() {
            self.recv_more()?;
        }
        if self.pending_bytes.is_empty() {
            return Ok(0); // EOF on stop
        }
        let n = buf.len().min(self.pending_bytes.len());
        for (dst, src) in buf[..n].iter_mut().zip(self.pending_bytes.drain(..n)) {
            *dst = src;
        }
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::media::ts_rtp::TsRtpSender;
    use std::io::Read;

    #[test]
    fn roundtrips_ts_rtp_sender_to_receiver() {
        let stop = Arc::new(AtomicBool::new(false));
        let mut recv = TsRtpReceiver::bind(0, None, Arc::clone(&stop)).unwrap();
        let port = recv.socket.local_addr().unwrap().port();

        let mut sender = TsRtpSender::connect("127.0.0.1", port, false).unwrap();
        // Minimal Annex-B IDR NAL
        let nal = [0u8, 0, 0, 1, 0x65, 0x88, 0x84, 0x21, 0xA0];
        sender.send_h264_access_unit(&nal, 90_000, true).unwrap();

        let mut out = [0u8; 188 * 4];
        let n = recv.read(&mut out).unwrap();
        assert!(n >= 188);
        assert_eq!(out[0], 0x47);
    }
}
