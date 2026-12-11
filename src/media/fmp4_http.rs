use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, oneshot};
use tracing::{debug, info, warn};

/// Broadcasts an `fMP4` initialization segment (`ftyp` + `moov`) followed by
/// live `moof` + `mdat` fragments to connected HTTP clients (e.g. Chromecast).
#[derive(Clone)]
pub struct Fmp4Broadcaster {
    init_segment: Arc<Mutex<Vec<u8>>>,
    chunks_tx: broadcast::Sender<Vec<u8>>,
}

impl Fmp4Broadcaster {
    pub fn new() -> Self {
        let (chunks_tx, _) = broadcast::channel(128);
        Self {
            init_segment: Arc::new(Mutex::new(Vec::new())),
            chunks_tx,
        }
    }

    /// Push raw bytes written by FFmpeg's fragmented MP4 muxer.
    /// Everything before the first `moof` box is accumulated into `init_segment`
    /// (`ftyp` + `moov`) so late-joining HTTP clients always receive a valid header.
    pub fn push_bytes(&self, data: &[u8]) {
        if data.is_empty() {
            return;
        }
        let is_moof = data.len() >= 8 && &data[4..8] == b"moof";
        let has_init = {
            let mut init = self.init_segment.lock().unwrap();
            if !is_moof && !starts_with_moof_after_init(&init) {
                init.extend_from_slice(data);
                false
            } else {
                true
            }
        };
        if has_init || is_moof {
            let _ = self.chunks_tx.send(data.to_vec());
        }
    }

    pub fn init_snapshot(&self) -> Vec<u8> {
        self.init_segment.lock().unwrap().clone()
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Vec<u8>> {
        self.chunks_tx.subscribe()
    }
}

impl Default for Fmp4Broadcaster {
    fn default() -> Self {
        Self::new()
    }
}

fn starts_with_moof_after_init(init: &[u8]) -> bool {
    // Once we have at least ftyp+moov (> 32 bytes), any subsequent moof triggers streaming mode.
    init.len() > 32 && init.windows(4).any(|w| w == b"moov")
}

/// Spawn an HTTP/1.1 server serving `stream_path` from `broadcaster`.
/// Reports the bound port on `ready_tx` and runs until `stop_rx` fires.
pub fn spawn_http_server(
    stream_path: String,
    broadcaster: Fmp4Broadcaster,
    ready_tx: oneshot::Sender<u16>,
    mut stop_rx: oneshot::Receiver<()>,
) {
    tokio::spawn(async move {
        let listener = match TcpListener::bind("0.0.0.0:0").await {
            Ok(l) => l,
            Err(e) => {
                warn!("Failed to bind fMP4 HTTP server: {e}");
                return;
            }
        };
        let port = match listener.local_addr() {
            Ok(SocketAddr::V4(a)) => a.port(),
            Ok(SocketAddr::V6(a)) => a.port(),
            Err(_) => return,
        };
        info!("fMP4 HTTP server listening on 0.0.0.0:{port}{stream_path}");
        let _ = ready_tx.send(port);

        loop {
            tokio::select! {
                _ = &mut stop_rx => {
                    debug!("fMP4 HTTP server shutting down");
                    break;
                }
                res = listener.accept() => {
                    match res {
                        Ok((stream, addr)) => {
                            let path = stream_path.clone();
                            let bc = broadcaster.clone();
                            tokio::spawn(async move {
                                if let Err(e) = handle_http_client(stream, &path, bc).await {
                                    debug!("fMP4 HTTP client {addr} closed: {e}");
                                }
                            });
                        }
                        Err(e) => {
                            warn!("fMP4 HTTP accept error: {e}");
                            break;
                        }
                    }
                }
            }
        }
    });
}

async fn handle_http_client(
    stream: TcpStream,
    expected_path: &str,
    broadcaster: Fmp4Broadcaster,
) -> Result<()> {
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    let mut req_line = String::new();
    reader
        .read_line(&mut req_line)
        .await
        .context("HTTP EOF")?;

    let mut parts = req_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let path = parts.next().unwrap_or("");

    // Drain request headers
    let mut hdr = String::new();
    loop {
        hdr.clear();
        if reader.read_line(&mut hdr).await? == 0 || hdr.trim().is_empty() {
            break;
        }
    }

    if path != expected_path && path != "/" {
        let resp = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        write_half.write_all(resp.as_bytes()).await?;
        return Ok(());
    }

    let headers = concat!(
        "HTTP/1.1 200 OK\r\n",
        "Content-Type: video/mp4\r\n",
        "Cache-Control: no-cache, no-store\r\n",
        "Access-Control-Allow-Origin: *\r\n",
        "Connection: close\r\n\r\n"
    );
    write_half.write_all(headers.as_bytes()).await?;

    if method.eq_ignore_ascii_case("HEAD") {
        write_half.flush().await?;
        return Ok(());
    }

    // Wait briefly for init segment if stream just started
    let mut init = broadcaster.init_snapshot();
    for _ in 0..40 {
        if starts_with_moof_after_init(&init) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        init = broadcaster.init_snapshot();
    }
    if !init.is_empty() {
        write_half.write_all(&init).await?;
    }

    let mut rx = broadcaster.subscribe();
    loop {
        match rx.recv().await {
            Ok(chunk) => {
                if write_half.write_all(&chunk).await.is_err() {
                    break;
                }
            }
            Err(broadcast::error::RecvError::Lagged(n)) => {
                debug!("fMP4 HTTP client lagged {n} chunks");
            }
            Err(broadcast::error::RecvError::Closed) => break,
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn broadcaster_caches_init_and_forwards_moof() {
        let bc = Fmp4Broadcaster::new();
        let mut rx = bc.subscribe();

        // Fake ftyp + moov (> 32 bytes)
        let mut init = Vec::new();
        init.extend_from_slice(&[0, 0, 0, 20]);
        init.extend_from_slice(b"ftypisom");
        init.extend_from_slice(&[0; 8]);
        init.extend_from_slice(&[0, 0, 0, 24]);
        init.extend_from_slice(b"moov");
        init.extend_from_slice(&[0; 16]);
        bc.push_bytes(&init);

        assert_eq!(bc.init_snapshot().len(), init.len());

        let mut moof = vec![0, 0, 0, 16];
        moof.extend_from_slice(b"moof");
        moof.extend_from_slice(&[1, 2, 3, 4, 5, 6, 7, 8]);
        bc.push_bytes(&moof);

        let received = rx.try_recv().unwrap();
        assert_eq!(received, moof);
    }
}
