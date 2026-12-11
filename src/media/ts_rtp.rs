use std::net::UdpSocket;

use anyhow::Result;

pub const TS_PACKET_SIZE: usize = 188;
const TS_SYNC_BYTE: u8 = 0x47;
const PAT_PID: u16 = 0x0000;
const PMT_PID: u16 = 0x0100;
const VIDEO_PID: u16 = 0x1011;
const AUDIO_PID: u16 = 0x1012;
const STREAM_TYPE_H264: u8 = 0x1B;
const STREAM_TYPE_AAC: u8 = 0x0F;
const MAX_TS_PER_RTP: usize = 7; // 7 * 188 = 1316 bytes (+ 12B RTP = 1328B < MTU)
const RTP_PT_MP2T: u8 = 33;

/// Zero-buffer MPEG-TS + RTP (PT=33) packetizer for Miracast (WFD) & MS-MICE.
/// Flushes every encoded H.264 access unit / AAC frame immediately as 1328-byte UDP datagrams.
pub struct TsRtpSender {
    socket: UdpSocket,
    ssrc: u32,
    rtp_seq: u16,
    cc_pat: u8,
    cc_pmt: u8,
    cc_video: u8,
    cc_audio: u8,
    audio_enabled: bool,
    frames_since_psi: u32,
}

impl TsRtpSender {
    pub fn connect(peer_ip: &str, rtp_port: u16, audio_enabled: bool) -> Result<Self> {
        let socket = UdpSocket::bind("0.0.0.0:0")?;
        socket.connect((peer_ip, rtp_port))?;
        Ok(Self {
            socket,
            ssrc: 0x4B41_5253, // "KARS"
            rtp_seq: 1,
            cc_pat: 0,
            cc_pmt: 0,
            cc_video: 0,
            cc_audio: 0,
            audio_enabled,
            frames_since_psi: 0,
        })
    }

    /// Packetize one H.264 Annex-B access unit and send all RTP datagrams immediately.
    pub fn send_h264_access_unit(&mut self, annex_b: &[u8], pts_90k: u64, is_idr: bool) -> Result<()> {
        if annex_b.is_empty() {
            return Ok(());
        }

        let mut rtp_batch = Vec::with_capacity(MAX_TS_PER_RTP * TS_PACKET_SIZE);

        // Emit PAT + PMT before every IDR and at least every 5 frames (~166ms at 30fps)
        if is_idr || self.frames_since_psi >= 5 {
            self.frames_since_psi = 0;
            let pat = self.build_pat();
            self.push_ts_packet(&mut rtp_batch, &pat, pts_90k as u32)?;
            let pmt = self.build_pmt();
            self.push_ts_packet(&mut rtp_batch, &pmt, pts_90k as u32)?;
        } else {
            self.frames_since_psi += 1;
        }

        // Prepend H.264 AUD (00 00 00 01 09 F0) if the encoder didn't already emit one
        let needs_aud = !starts_with_aud(annex_b);
        let pes_hdr = encode_pes_header(pts_90k);

        let mut payload_iter = ByteChain::new(&pes_hdr, if needs_aud { &[0, 0, 0, 1, 0x09, 0xF0] } else { &[] }, annex_b);
        let mut first = true;

        while payload_iter.remaining() > 0 {
            let mut pkt = [0xFFu8; TS_PACKET_SIZE];
            pkt[0] = TS_SYNC_BYTE;
            let pusi = if first { 0x40 } else { 0x00 };
            pkt[1] = pusi | ((VIDEO_PID >> 8) as u8 & 0x1F);
            pkt[2] = (VIDEO_PID & 0xFF) as u8;

            let cc = self.cc_video & 0x0F;
            self.cc_video = (self.cc_video + 1) & 0x0F;

            if first {
                // Include 8-byte adaptation field with PCR on the first TS packet of each frame
                pkt[3] = 0x30 | cc; // adaptation + payload
                pkt[4] = 7; // adaptation field length
                pkt[5] = 0x10; // PCR_flag
                encode_pcr(&mut pkt[6..12], pts_90k);
                let avail = TS_PACKET_SIZE - 12;
                let n = payload_iter.read(&mut pkt[12..]);
                if n < avail {
                    // Rare tiny frame: shift payload to end so stuffing is inside adaptation field
                    let pad = avail - n;
                    pkt.copy_within(12..12 + n, 12 + pad);
                    pkt[4] = (7 + pad) as u8;
                    pkt[12..12 + pad].fill(0xFF);
                }
                first = false;
            } else {
                let rem = payload_iter.remaining();
                if rem >= 184 {
                    pkt[3] = 0x10 | cc; // payload only
                    payload_iter.read(&mut pkt[4..]);
                } else {
                    // Final packet with adaptation-field stuffing
                    pkt[3] = 0x30 | cc; // adaptation + payload
                    let pad = 184 - rem;
                    if pad == 1 {
                        pkt[4] = 0; // 1-byte adaptation_field_length = 0
                        payload_iter.read(&mut pkt[5..]);
                    } else {
                        pkt[4] = (pad - 1) as u8;
                        pkt[5] = 0x00; // flags
                        pkt[6..4 + pad].fill(0xFF);
                        payload_iter.read(&mut pkt[4 + pad..]);
                    }
                }
            }

            self.push_ts_packet(&mut rtp_batch, &pkt, pts_90k as u32)?;
        }

        self.flush_rtp(&mut rtp_batch, pts_90k as u32)?;
        Ok(())
    }

    fn push_ts_packet(
        &mut self,
        batch: &mut Vec<u8>,
        pkt: &[u8; TS_PACKET_SIZE],
        rtp_ts: u32,
    ) -> Result<()> {
        batch.extend_from_slice(pkt);
        if batch.len() >= MAX_TS_PER_RTP * TS_PACKET_SIZE {
            self.flush_rtp(batch, rtp_ts)?;
        }
        Ok(())
    }

    fn flush_rtp(&mut self, batch: &mut Vec<u8>, rtp_ts: u32) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let mut datagram = Vec::with_capacity(12 + batch.len());
        datagram.push(0x80); // V=2, P=0, X=0, CC=0
        datagram.push(RTP_PT_MP2T); // M=0, PT=33
        datagram.extend_from_slice(&self.rtp_seq.to_be_bytes());
        datagram.extend_from_slice(&rtp_ts.to_be_bytes());
        datagram.extend_from_slice(&self.ssrc.to_be_bytes());
        datagram.extend_from_slice(batch);
        self.rtp_seq = self.rtp_seq.wrapping_add(1);
        batch.clear();
        // Ignore ConnectionRefused (ICMP Port Unreachable) while sink hasn't bound its RTP port yet (before SETUP/PLAY).
        match self.socket.send(&datagram) {
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionRefused => {}
            Err(e) => return Err(e.into()),
        }
        Ok(())
    }

    fn build_pat(&mut self) -> [u8; TS_PACKET_SIZE] {
        let mut pkt = [0xFFu8; TS_PACKET_SIZE];
        pkt[0] = TS_SYNC_BYTE;
        pkt[1] = 0x40 | ((PAT_PID >> 8) as u8 & 0x1F);
        pkt[2] = (PAT_PID & 0xFF) as u8;
        pkt[3] = 0x10 | (self.cc_pat & 0x0F);
        self.cc_pat = (self.cc_pat + 1) & 0x0F;
        pkt[4] = 0x00; // pointer_field

        let sec = &mut pkt[5..];
        sec[0] = 0x00; // table_id = PAT
        // section_length = 13 (5 header + 4 program + 4 CRC)
        sec[1] = 0xB0;
        sec[2] = 13;
        sec[3] = 0x00; // transport_stream_id = 1
        sec[4] = 0x01;
        sec[5] = 0xC1; // version 0, current_next = 1
        sec[6] = 0x00; // section_number
        sec[7] = 0x00; // last_section_number
        // Program 1 -> PMT_PID
        sec[8] = 0x00;
        sec[9] = 0x01;
        sec[10] = 0xE0 | ((PMT_PID >> 8) as u8 & 0x1F);
        sec[11] = (PMT_PID & 0xFF) as u8;
        let crc = mpeg_crc32(&sec[..12]);
        sec[12..16].copy_from_slice(&crc.to_be_bytes());
        pkt
    }

    /// Packetize one ADTS-framed AAC audio access unit and send over RTP/UDP.
    pub fn send_aac_adts_frame(&mut self, adts_frame: &[u8], pts_90k: u64) -> Result<()> {
        if !self.audio_enabled || adts_frame.is_empty() {
            return Ok(());
        }
        let mut rtp_batch = Vec::with_capacity(MAX_TS_PER_RTP * TS_PACKET_SIZE);
        let pes_hdr = encode_pes_header_with_id(0xC0, pts_90k);
        let mut payload_iter = ByteChain::new(&pes_hdr, &[], adts_frame);
        let mut first = true;

        while payload_iter.remaining() > 0 {
            let mut pkt = [0xFFu8; TS_PACKET_SIZE];
            pkt[0] = TS_SYNC_BYTE;
            let pusi = if first { 0x40 } else { 0x00 };
            pkt[1] = pusi | ((AUDIO_PID >> 8) as u8 & 0x1F);
            pkt[2] = (AUDIO_PID & 0xFF) as u8;
            let cc = self.cc_audio & 0x0F;
            self.cc_audio = (self.cc_audio + 1) & 0x0F;

            let avail = TS_PACKET_SIZE - 4;
            let rem = payload_iter.remaining();
            if rem < avail {
                let stuff = avail - rem;
                pkt[3] = 0x30 | cc;
                if stuff == 1 {
                    pkt[4] = 0;
                    payload_iter.read(&mut pkt[5..]);
                } else {
                    pkt[4] = (stuff - 1) as u8;
                    pkt[5] = 0x00;
                    for b in &mut pkt[6..(4 + stuff)] {
                        *b = 0xFF;
                    }
                    payload_iter.read(&mut pkt[(4 + stuff)..]);
                }
            } else {
                pkt[3] = 0x10 | cc;
                payload_iter.read(&mut pkt[4..]);
            }

            first = false;
            self.push_ts_packet(&mut rtp_batch, &pkt, pts_90k as u32)?;
        }

        if !rtp_batch.is_empty() {
            self.flush_rtp(&mut rtp_batch, pts_90k as u32)?;
        }
        Ok(())
    }

    fn build_pmt(&mut self) -> [u8; TS_PACKET_SIZE] {
        let mut pkt = [0xFFu8; TS_PACKET_SIZE];
        pkt[0] = TS_SYNC_BYTE;
        pkt[1] = 0x40 | ((PMT_PID >> 8) as u8 & 0x1F);
        pkt[2] = (PMT_PID & 0xFF) as u8;
        pkt[3] = 0x10 | (self.cc_pmt & 0x0F);
        self.cc_pmt = (self.cc_pmt + 1) & 0x0F;
        pkt[4] = 0x00; // pointer_field

        let sec = &mut pkt[5..];
        sec[0] = 0x02; // table_id = PMT
        let section_len: u8 = if self.audio_enabled { 23 } else { 18 };
        sec[1] = 0xB0;
        sec[2] = section_len;
        sec[3] = 0x00; // program_number = 1
        sec[4] = 0x01;
        sec[5] = 0xC1; // version 0, current_next = 1
        sec[6] = 0x00;
        sec[7] = 0x00;
        sec[8] = 0xE0 | ((VIDEO_PID >> 8) as u8 & 0x1F); // PCR_PID
        sec[9] = (VIDEO_PID & 0xFF) as u8;
        sec[10] = 0xF0; // program_info_length = 0
        sec[11] = 0x00;
        // Video ES: H.264
        sec[12] = STREAM_TYPE_H264;
        sec[13] = 0xE0 | ((VIDEO_PID >> 8) as u8 & 0x1F);
        sec[14] = (VIDEO_PID & 0xFF) as u8;
        sec[15] = 0xF0; // ES_info_length = 0
        sec[16] = 0x00;
        let crc_end = if self.audio_enabled {
            sec[17] = STREAM_TYPE_AAC;
            sec[18] = 0xE0 | ((AUDIO_PID >> 8) as u8 & 0x1F);
            sec[19] = (AUDIO_PID & 0xFF) as u8;
            sec[20] = 0xF0;
            sec[21] = 0x00;
            22
        } else {
            17
        };
        let crc = mpeg_crc32(&sec[..crc_end]);
        sec[crc_end..crc_end + 4].copy_from_slice(&crc.to_be_bytes());
        pkt
    }
}

fn starts_with_aud(data: &[u8]) -> bool {
    (data.len() >= 5 && data[0..4] == [0, 0, 0, 1] && (data[4] & 0x1F) == 9)
        || (data.len() >= 4 && data[0..3] == [0, 0, 1] && (data[3] & 0x1F) == 9)
}

fn encode_pes_header(pts_90k: u64) -> [u8; 14] {
    encode_pes_header_with_id(0xE0, pts_90k)
}

fn encode_pes_header_with_id(stream_id: u8, pts_90k: u64) -> [u8; 14] {
    let mut h = [0u8; 14];
    h[0..4].copy_from_slice(&[0x00, 0x00, 0x01, stream_id]);
    h[4] = 0x00;
    h[5] = 0x00;
    h[6] = 0x80; // MPEG-2 PES
    h[7] = 0x80; // PTS only
    h[8] = 5; // PES_header_data_length
    let pts = pts_90k & 0x1_FFFF_FFFF;
    h[9] = 0x21 | (((pts >> 29) as u8) & 0x0E);
    h[10] = ((pts >> 22) & 0xFF) as u8;
    h[11] = 0x01 | (((pts >> 14) as u8) & 0xFE);
    h[12] = ((pts >> 7) & 0xFF) as u8;
    h[13] = 0x01 | (((pts << 1) as u8) & 0xFE);
    h
}

fn encode_pcr(out: &mut [u8], pcr_90k: u64) {
    let base = pcr_90k & 0x1_FFFF_FFFF;
    out[0] = ((base >> 25) & 0xFF) as u8;
    out[1] = ((base >> 17) & 0xFF) as u8;
    out[2] = ((base >> 9) & 0xFF) as u8;
    out[3] = ((base >> 1) & 0xFF) as u8;
    out[4] = (((base & 1) as u8) << 7) | 0x7E;
    out[5] = 0x00;
}

fn mpeg_crc32(data: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &b in data {
        crc ^= (b as u32) << 24;
        for _ in 0..8 {
            if (crc & 0x8000_0000) != 0 {
                crc = (crc << 1) ^ 0x04C1_1DB7;
            } else {
                crc <<= 1;
            }
        }
    }
    crc
}

struct ByteChain<'a> {
    slices: [&'a [u8]; 3],
    idx: usize,
    offset: usize,
}

impl<'a> ByteChain<'a> {
    fn new(a: &'a [u8], b: &'a [u8], c: &'a [u8]) -> Self {
        Self {
            slices: [a, b, c],
            idx: 0,
            offset: 0,
        }
    }

    fn remaining(&self) -> usize {
        let mut total = 0;
        for i in self.idx..3 {
            let start = if i == self.idx { self.offset } else { 0 };
            total += self.slices[i].len().saturating_sub(start);
        }
        total
    }

    fn read(&mut self, dst: &mut [u8]) -> usize {
        let mut written = 0;
        while written < dst.len() && self.idx < 3 {
            let cur = &self.slices[self.idx][self.offset..];
            if cur.is_empty() {
                self.idx += 1;
                self.offset = 0;
                continue;
            }
            let n = cur.len().min(dst.len() - written);
            dst[written..written + n].copy_from_slice(&cur[..n]);
            written += n;
            self.offset += n;
            if self.offset >= self.slices[self.idx].len() {
                self.idx += 1;
                self.offset = 0;
            }
        }
        written
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::UdpSocket;

    #[test]
    fn pat_and_pmt_have_valid_sync_and_crc() {
        let mut sender = TsRtpSender::connect("127.0.0.1", 19999, false).unwrap();
        let pat = sender.build_pat();
        assert_eq!(pat.len(), 188);
        assert_eq!(pat[0], 0x47);
        assert_eq!(mpeg_crc32(&pat[5..21]), 0);

        let pmt = sender.build_pmt();
        assert_eq!(pmt.len(), 188);
        assert_eq!(pmt[0], 0x47);
        assert_eq!(mpeg_crc32(&pmt[5..26]), 0);
    }

    #[test]
    fn sends_valid_rtp_mp2t_datagram() {
        let rx = UdpSocket::bind("127.0.0.1:0").unwrap();
        let port = rx.local_addr().unwrap().port();
        let mut sender = TsRtpSender::connect("127.0.0.1", port, false).unwrap();

        let fake_idr = [0x00, 0x00, 0x00, 0x01, 0x65, 0xAA, 0xBB, 0xCC];
        sender.send_h264_access_unit(&fake_idr, 90_000, true).unwrap();

        let mut buf = [0u8; 2048];
        let n = rx.recv(&mut buf).unwrap();
        assert_eq!(buf[0], 0x80);
        assert_eq!(buf[1], 33);
        assert_eq!((n - 12) % 188, 0);
        // PAT + PMT + 1 video TS packet = 3 * 188
        assert_eq!(n, 12 + 3 * 188);
        assert_eq!(buf[12], 0x47);
        assert_eq!(buf[12 + 188], 0x47);
        assert_eq!(buf[12 + 376], 0x47);
    }
}
