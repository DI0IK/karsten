use std::collections::VecDeque;
use std::io::Write;
use std::net::{IpAddr, SocketAddr, TcpStream as StdTcpStream};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use anyhow::Result;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, UnixStream};
use tokio::sync::{oneshot, watch};
use tracing::{debug, info, warn};

use crate::input::TouchCommand;
use crate::sysd::ipc::{SysRequest, sysd_socket_path};
use crate::types::CropRect;

pub const DEFAULT_UIBC_PORT: u16 = 19001;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UibcCapability {
    pub generic_touch: bool,
    pub generic_mouse: bool,
    pub port: Option<u16>,
}

/// Parse `wfd_uibc_capability: ...` from an RTSP M3 `GET_PARAMETER` response body.
pub fn parse_uibc_capability(body: &str) -> Option<UibcCapability> {
    for line in body.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("wfd_uibc_capability:") {
            let val = rest.trim();
            if val.eq_ignore_ascii_case("none") {
                return None;
            }
            let lower = val.to_ascii_lowercase();
            let generic_touch = lower.contains("singletouch")
                || lower.contains("multitouch")
                || lower.contains("generic");
            let generic_mouse = lower.contains("mouse");
            let port = val
                .split(';')
                .find_map(|part| {
                    let p = part.trim();
                    p.strip_prefix("port=")
                        .and_then(|num| num.trim().parse::<u16>().ok())
                });
            return Some(UibcCapability {
                generic_touch,
                generic_mouse,
                port,
            });
        }
    }
    None
}

/// Format M4 `SET_PARAMETER` lines to enable UIBC generic touch on `port`.
pub fn format_uibc_m4_params(port: u16) -> String {
    format!(
        "wfd_uibc_capability: input_category_list=GENERIC; generic_cap_list=SingleTouch, MultiTouch; hidc_cap_list=none; port={port}\r\n\
         wfd_uibc_setting: enable\r\n"
    )
}

/// Parse UIBC TCP port from a Source M4 `SET_PARAMETER` body when `wfd_uibc_setting: enable` is set.
pub fn parse_uibc_m4_port(body: &str) -> Option<u16> {
    let mut enabled = false;
    let mut port = None;
    for line in body.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("wfd_uibc_setting:") {
            enabled = rest.trim().eq_ignore_ascii_case("enable");
        } else if trimmed.starts_with("wfd_uibc_capability:") {
            port = parse_uibc_capability(trimmed).and_then(|c| c.port);
        }
    }
    if enabled { port } else { None }
}

fn wrap_uibc_generic_ie(ie_id: u8, ie_data: &[u8]) -> Vec<u8> {
    let ie_len = ie_data.len() as u16;
    let total_len = 4u16 + 3u16 + ie_len;
    let mut pkt = Vec::with_capacity(total_len as usize);
    // WFD Spec Table 4-11: ver=0, T=0, input_category=GENERIC (0)
    pkt.push(0x00);
    pkt.push(0x00);
    pkt.extend_from_slice(&total_len.to_be_bytes());
    pkt.push(ie_id);
    pkt.extend_from_slice(&ie_len.to_be_bytes());
    pkt.extend_from_slice(ie_data);
    pkt
}

/// Encode a WFD UIBC Generic pointer/touch packet (`ie_id`: 0=Down, 1=Up, 2=Move).
pub fn encode_uibc_pointer_packet(ie_id: u8, pointer_id: u8, x: u16, y: u16) -> Vec<u8> {
    let mut ie_data = [0u8; 6];
    ie_data[0] = 1; // num_pointers = 1
    ie_data[1] = pointer_id;
    ie_data[2..4].copy_from_slice(&x.to_be_bytes());
    ie_data[4..6].copy_from_slice(&y.to_be_bytes());
    wrap_uibc_generic_ie(ie_id, &ie_data)
}

/// Encode a WFD UIBC Generic key packet (`ie_id`: 3=KeyDown, 4=KeyUp).
pub fn encode_uibc_key_packet(ie_id: u8, key_code1: u16, key_code2: u16) -> Vec<u8> {
    let mut ie_data = [0u8; 5];
    ie_data[0] = 0; // reserved
    ie_data[1..3].copy_from_slice(&key_code1.to_be_bytes());
    ie_data[3..5].copy_from_slice(&key_code2.to_be_bytes());
    wrap_uibc_generic_ie(ie_id, &ie_data)
}

/// Encode a WFD UIBC Generic scroll packet (`vertical`: 6=VScroll, 7=HScroll).
pub fn encode_uibc_scroll_packet(vertical: bool, amount: i16) -> Vec<u8> {
    let ie_id = if vertical { 6 } else { 7 };
    wrap_uibc_generic_ie(ie_id, &amount.to_be_bytes())
}

#[derive(Default)]
struct UibcQueue {
    critical: VecDeque<Vec<u8>>,
    pending_move: Option<Vec<u8>>,
    closed: bool,
}

/// Non-blocking UIBC TCP client used by `karsten viewer` to forward input to the Source.
pub struct UibcSender {
    state: Arc<(Mutex<UibcQueue>, Condvar)>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl UibcSender {
    pub fn connect(peer_ip: IpAddr, port: u16) -> Self {
        let state = Arc::new((Mutex::new(UibcQueue::default()), Condvar::new()));
        let state_t = Arc::clone(&state);
        let thread = std::thread::Builder::new()
            .name("karsten-uibc-tx".into())
            .spawn(move || {
                let addr = SocketAddr::new(peer_ip, port);
                let mut stream = match StdTcpStream::connect_timeout(&addr, Duration::from_secs(3))
                {
                    Ok(s) => {
                        let _ = s.set_nodelay(true);
                        info!("Connected UIBC input channel to {addr}");
                        s
                    }
                    Err(e) => {
                        warn!("Failed to connect UIBC input channel to {addr}: {e}");
                        return;
                    }
                };
                let (lock, cvar) = &*state_t;
                loop {
                    let pkt = {
                        let mut q = lock.lock().unwrap_or_else(|e| e.into_inner());
                        while q.critical.is_empty() && q.pending_move.is_none() && !q.closed {
                            q = cvar.wait(q).unwrap_or_else(|e| e.into_inner());
                        }
                        if let Some(p) = q.critical.pop_front() {
                            p
                        } else if let Some(p) = q.pending_move.take() {
                            p
                        } else {
                            break;
                        }
                    };
                    if let Err(e) = stream.write_all(&pkt) {
                        debug!("UIBC write failed ({addr}): {e}");
                        break;
                    }
                }
            })
            .ok();
        Self { state, thread }
    }

    /// Queue a critical UIBC packet (Down, Up, Key, Scroll) that must not be dropped.
    pub fn send_packet(&self, pkt: Vec<u8>) {
        let (lock, cvar) = &*self.state;
        let mut q = lock.lock().unwrap_or_else(|e| e.into_inner());
        q.critical.push_back(pkt);
        cvar.notify_one();
    }

    /// Queue a coalesced pointer-move packet; supersedes any unsent move packet.
    pub fn send_move(&self, pkt: Vec<u8>) {
        let (lock, cvar) = &*self.state;
        let mut q = lock.lock().unwrap_or_else(|e| e.into_inner());
        q.pending_move = Some(pkt);
        cvar.notify_one();
    }
}

impl Drop for UibcSender {
    fn drop(&mut self) {
        let (lock, cvar) = &*self.state;
        {
            let mut q = lock.lock().unwrap_or_else(|e| e.into_inner());
            q.closed = true;
        }
        cvar.notify_all();
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TouchContact {
    pub pointer_id: u8,
    pub x: u16,
    pub y: u16,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UibcGenericEvent {
    TouchDown(Vec<TouchContact>),
    TouchUp(Vec<TouchContact>),
    TouchMove(Vec<TouchContact>),
}

/// Decode one WFD UIBC packet (4-byte header + payload).
/// Returns `Ok(Some((total_bytes_consumed, event)))`, `Ok(None)` if non-touch/unsupported,
/// or `Err` if more bytes are needed.
pub fn decode_uibc_packet(buf: &[u8]) -> Option<(usize, Option<UibcGenericEvent>)> {
    if buf.len() < 4 {
        return None;
    }
    // WFD Spec Table 4-11:
    // Byte 0: Version (3b) | T (1b) | Reserved (4b)
    // Byte 1: Reserved (4b) | Input Category (4b): 0=GENERIC, 1=HIDC
    // Bytes 2..4: Length (u16 BE, total packet length including 4-byte header)
    let input_category = buf[1] & 0x0F;
    let total_len = u16::from_be_bytes([buf[2], buf[3]]) as usize;
    if total_len < 4 {
        // Malformed header; consume 4 bytes to avoid permanently wedging the stream.
        return Some((4, None));
    }
    if buf.len() < total_len {
        return None;
    }

    let has_timestamp = (buf[0] & 0x10) != 0;
    let body_offset = if has_timestamp { 6 } else { 4 };
    if total_len <= body_offset || input_category != 0 {
        return Some((total_len, None));
    }

    let body = &buf[body_offset..total_len];
    if body.len() < 3 {
        return Some((total_len, None));
    }
    let ie_id = body[0];
    let ie_len = u16::from_be_bytes([body[1], body[2]]) as usize;
    let Some(ie_data) = body.get(3..3 + ie_len) else {
        return Some((total_len, None));
    };

    let ev = match ie_id {
        0..=2 => {
            // Byte 0 of ie_data: num_pointers
            // Followed by num_pointers * 5 bytes: (pointer_id: u8, x: u16 BE, y: u16 BE)
            if ie_data.is_empty() {
                return Some((total_len, None));
            }
            let num_pts = ie_data[0] as usize;
            let mut contacts = Vec::with_capacity(num_pts);
            for i in 0..num_pts {
                let off = 1 + i * 5;
                if off + 5 > ie_data.len() {
                    break;
                }
                let pointer_id = ie_data[off];
                let x = u16::from_be_bytes([ie_data[off + 1], ie_data[off + 2]]);
                let y = u16::from_be_bytes([ie_data[off + 3], ie_data[off + 4]]);
                contacts.push(TouchContact { pointer_id, x, y });
            }
            match ie_id {
                0 => Some(UibcGenericEvent::TouchDown(contacts)),
                1 => Some(UibcGenericEvent::TouchUp(contacts)),
                _ => Some(UibcGenericEvent::TouchMove(contacts)),
            }
        }
        _ => None,
    };

    Some((total_len, ev))
}

/// Map UIBC sink coordinates `(x, y)` in `[0..stream_w, 0..stream_h]` into target
/// display coordinates, accounting for `CropRect` if in `Region` mode.
pub fn map_uibc_coords(
    x: u16,
    y: u16,
    stream_w: u32,
    stream_h: u32,
    crop: Option<CropRect>,
) -> (i32, i32) {
    let sw = stream_w.max(1) as f64;
    let sh = stream_h.max(1) as f64;
    let nx = (x as f64 / sw).clamp(0.0, 1.0);
    let ny = (y as f64 / sh).clamp(0.0, 1.0);

    match crop {
        Some(c) => (
            c.x as i32 + (nx * c.width as f64).round() as i32,
            c.y as i32 + (ny * c.height as f64).round() as i32,
        ),
        None => (x as i32, y as i32),
    }
}

/// Verify that `karsten-sysd` is reachable and we have permission to connect.
pub async fn check_inputd_available() -> Result<()> {
    let sock_path = sysd_socket_path();
    let res = tokio::time::timeout(Duration::from_millis(500), UnixStream::connect(&sock_path))
        .await
        .map_err(|_| anyhow::anyhow!("Timed out connecting to {}", sock_path.display()))?;
    match res {
        Ok(_stream) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied => {
            anyhow::bail!(
                "Permission denied connecting to {} (ensure your user is in the 'karsten' group)",
                sock_path.display()
            )
        }
        Err(e) => {
            anyhow::bail!("Failed to connect to {}: {e}", sock_path.display())
        }
    }
}

/// Spawn UIBC TCP listener on `port`, forwarding decoded touch events to `karsten-inputd`.
pub async fn spawn_uibc_listener(
    port: u16,
    stream_w: u32,
    stream_h: u32,
    crop: Option<CropRect>,
    touch_output: Option<String>,
    mut stop_rx: oneshot::Receiver<()>,
) -> Result<()> {
    let listener = TcpListener::bind(("0.0.0.0", port)).await?;
    info!("UIBC TCP listener bound on 0.0.0.0:{port}");

    let (shutdown_tx, _) = watch::channel(false);

    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stop_rx => {
                    debug!("UIBC listener stopping");
                    let _ = shutdown_tx.send(true);
                    break;
                }
                res = listener.accept() => {
                    match res {
                        Ok((stream, addr)) => {
                            info!("Miracast sink connected UIBC from {addr}");
                            let mut client_shutdown = shutdown_tx.subscribe();
                            let shutdown_on_perm_err = shutdown_tx.clone();
                            let output_name = touch_output.clone();
                            tokio::spawn(async move {
                                if let Err(e) = handle_uibc_client(
                                    stream,
                                    addr,
                                    stream_w,
                                    stream_h,
                                    crop,
                                    output_name,
                                    &mut client_shutdown,
                                )
                                .await
                                {
                                    warn!("UIBC session ended ({addr}): {e:#}");
                                    if e.to_string().contains("Permission denied") {
                                        let _ = shutdown_on_perm_err.send(true);
                                    }
                                }
                            });
                        }
                        Err(e) => {
                            warn!("UIBC accept error: {e}");
                            let _ = shutdown_tx.send(true);
                            break;
                        }
                    }
                }
            }
        }
    });

    Ok(())
}

async fn handle_uibc_client(
    mut tcp: tokio::net::TcpStream,
    _addr: SocketAddr,
    stream_w: u32,
    stream_h: u32,
    crop: Option<CropRect>,
    touch_output: Option<String>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<()> {
    if *shutdown_rx.borrow() {
        return Ok(());
    }
    let sock_path = sysd_socket_path();
    let mut inputd = UnixStream::connect(&sock_path).await.map_err(|e| {
        anyhow::anyhow!(
            "Failed to connect to karsten-sysd at {}: {e}",
            sock_path.display()
        )
    })?;

    let (cfg_w, cfg_h) = match crop {
        Some(c) => (c.x + c.width, c.y + c.height),
        None => (stream_w, stream_h),
    };
    send_touch_cmd(&mut inputd, &TouchCommand::Configure { width: cfg_w, height: cfg_h }).await?;
    crate::capture::hyprland::bind_touch_device_to_output(
        touch_output.as_deref().unwrap_or("[[Auto]]"),
    )
    .await;

    let mut buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 1024];

    loop {
        let n = tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
                continue;
            }
            res = tcp.read(&mut tmp) => res?,
        };
        if n == 0 {
            break;
        }
        if buf.len() + n > 64 * 1024 {
            warn!("UIBC input buffer exceeded 64 KiB; closing client");
            break;
        }
        buf.extend_from_slice(&tmp[..n]);

        while let Some((consumed, ev_opt)) = decode_uibc_packet(&buf) {
            buf.drain(..consumed);
            if let Some(ev) = ev_opt {
                match ev {
                    UibcGenericEvent::TouchDown(pts) => {
                        for p in pts {
                            let (mx, my) = map_uibc_coords(p.x, p.y, stream_w, stream_h, crop);
                            send_touch_cmd(
                                &mut inputd,
                                &TouchCommand::TouchDown {
                                    slot: p.pointer_id,
                                    x: mx,
                                    y: my,
                                },
                            )
                            .await?;
                        }
                        send_touch_cmd(&mut inputd, &TouchCommand::Sync).await?;
                    }
                    UibcGenericEvent::TouchMove(pts) => {
                        for p in pts {
                            let (mx, my) = map_uibc_coords(p.x, p.y, stream_w, stream_h, crop);
                            send_touch_cmd(
                                &mut inputd,
                                &TouchCommand::TouchMove {
                                    slot: p.pointer_id,
                                    x: mx,
                                    y: my,
                                },
                            )
                            .await?;
                        }
                        send_touch_cmd(&mut inputd, &TouchCommand::Sync).await?;
                    }
                    UibcGenericEvent::TouchUp(pts) => {
                        for p in pts {
                            send_touch_cmd(
                                &mut inputd,
                                &TouchCommand::TouchUp { slot: p.pointer_id },
                            )
                            .await?;
                        }
                        send_touch_cmd(&mut inputd, &TouchCommand::Sync).await?;
                    }
                }
            }
        }
    }

    Ok(())
}

async fn send_touch_cmd(stream: &mut UnixStream, cmd: &TouchCommand) -> Result<()> {
    let mut line = serde_json::to_string(&SysRequest::Touch(*cmd))?;
    line.push('\n');
    stream.write_all(line.as_bytes()).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_uibc_capability_line() {
        let body = "wfd_video_formats: 00\r\n\
                    wfd_uibc_capability: input_category_list=GENERIC; generic_cap_list=SingleTouch, MultiTouch; hidc_cap_list=none; port=19001\r\n";
        let cap = parse_uibc_capability(body).unwrap();
        assert!(cap.generic_touch);
        assert_eq!(cap.port, Some(19001));
    }

    #[test]
    fn decode_touch_down_packet() {
        // Header: ver=0, T=0, cat=GENERIC(0), len=13
        // Body: ie_id=0 (TouchDown), ie_len=6, num_pts=1, ptr=0, x=500, y=300
        let mut pkt = vec![0x00, 0x00, 0x00, 13];
        pkt.push(0x00); // TouchDown
        pkt.extend_from_slice(&6u16.to_be_bytes());
        pkt.push(1); // 1 pointer
        pkt.push(0); // pointer_id = 0
        pkt.extend_from_slice(&500u16.to_be_bytes());
        pkt.extend_from_slice(&300u16.to_be_bytes());

        let (consumed, ev) = decode_uibc_packet(&pkt).unwrap();
        assert_eq!(consumed, 13);
        assert_eq!(
            ev,
            Some(UibcGenericEvent::TouchDown(vec![TouchContact {
                pointer_id: 0,
                x: 500,
                y: 300
            }]))
        );
    }

    #[test]
    fn map_coords_with_crop_rect() {
        let crop = Some(CropRect {
            x: 100,
            y: 200,
            width: 800,
            height: 600,
        });
        let (x, y) = map_uibc_coords(960, 540, 1920, 1080, crop);
        assert_eq!(x, 500);
        assert_eq!(y, 500);
    }

    #[tokio::test]
    async fn uibc_listener_stops_while_client_connected() {
        // Find an ephemeral free port
        let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = probe.local_addr().unwrap().port();
        drop(probe);

        let (stop_tx, stop_rx) = oneshot::channel();
        spawn_uibc_listener(port, 1920, 1080, None, None, stop_rx)
            .await
            .unwrap();

        let client = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        // Give accept loop a moment to spawn handle_uibc_client
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Trigger stop while client is still open; port must become re-bindable promptly
        let _ = stop_tx.send(());
        drop(client);

        let mut rebound = false;
        for _ in 0..20 {
            if TcpListener::bind(("0.0.0.0", port)).await.is_ok() {
                rebound = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(rebound, "UIBC port {port} stayed open after stop_tx");
    }

    #[test]
    fn roundtrip_encode_decode_pointer_packet() {
        let pkt = encode_uibc_pointer_packet(0, 1, 1234, 567);
        let (consumed, ev) = decode_uibc_packet(&pkt).unwrap();
        assert_eq!(consumed, pkt.len());
        assert_eq!(
            ev,
            Some(UibcGenericEvent::TouchDown(vec![TouchContact {
                pointer_id: 1,
                x: 1234,
                y: 567
            }]))
        );
    }

    #[test]
    fn encode_key_and_scroll_packets_layout() {
        let key_pkt = encode_uibc_key_packet(3, 0x0041, 0);
        assert_eq!(key_pkt, vec![0x00, 0x00, 0x00, 12, 3, 0x00, 5, 0, 0x00, 0x41, 0x00, 0x00]);

        let scroll_pkt = encode_uibc_scroll_packet(true, -120);
        assert_eq!(scroll_pkt[..7], [0x00, 0x00, 0x00, 9, 6, 0x00, 2]);
        assert_eq!(i16::from_be_bytes([scroll_pkt[7], scroll_pkt[8]]), -120);
    }

    #[test]
    fn parse_m4_uibc_port_requires_enable() {
        let enabled = "wfd_uibc_capability: input_category_list=GENERIC; generic_cap_list=SingleTouch; hidc_cap_list=none; port=19001\r\n\
                       wfd_uibc_setting: enable\r\n";
        assert_eq!(parse_uibc_m4_port(enabled), Some(19001));

        let disabled = "wfd_uibc_capability: input_category_list=GENERIC; port=19001\r\n\
                        wfd_uibc_setting: disable\r\n";
        assert_eq!(parse_uibc_m4_port(disabled), None);
    }
}
