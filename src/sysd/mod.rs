pub mod input;
pub mod ipc;
pub mod net;
pub mod p2p;

use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixListener as StdUnixListener;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::broadcast::error::RecvError;
use tracing::{error, info, warn};

const MAX_SYSD_IPC_LINE: usize = 64 * 1024;

use self::input::TouchSession;
use self::ipc::{SysRequest, SysResponse, sysd_socket_path};
use self::p2p::P2pManager;

pub async fn run_sysd() -> Result<()> {
    let listener = bind_or_systemd_socket()?;
    let p2p = P2pManager::new().await?;
    info!("karsten-sysd ready (P2P Sink + uinput touch bridge)");

    loop {
        let (stream, _) = listener.accept().await?;
        if let Err(e) = verify_peer_is_karstend(&stream) {
            warn!("Rejected unauthorized karsten-sysd client: {e:#}");
            continue;
        }
        let p2p = Arc::clone(&p2p);
        tokio::spawn(async move {
            if let Err(e) = handle_client(stream, p2p).await {
                error!("karsten-sysd client error: {e:#}");
            }
        });
    }
}

fn bind_or_systemd_socket() -> Result<UnixListener> {
    let listen_fds = std::env::var("LISTEN_FDS").ok();
    let listen_pid = std::env::var("LISTEN_PID")
        .ok()
        .and_then(|s| s.parse::<u32>().ok());
    if listen_fds.as_deref() == Some("1") && listen_pid == Some(std::process::id()) {
        use std::os::fd::FromRawFd;
        // SAFETY: systemd passes fd 3 as a pre-opened AF_UNIX listening socket when LISTEN_FDS=1
        // and LISTEN_PID matches our PID.
        let std_listener = unsafe { StdUnixListener::from_raw_fd(3) };
        std_listener.set_nonblocking(true)?;
        return Ok(UnixListener::from_std(std_listener)?);
    }

    let path = sysd_socket_path();
    if path.exists() {
        let _ = std::fs::remove_file(&path);
    }
    let listener = UnixListener::bind(&path)
        .with_context(|| format!("Failed to bind {}", path.display()))?;
    let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o660));
    info!("karsten-sysd listening on {}", path.display());
    Ok(listener)
}

fn is_karstend_name(name: &str) -> bool {
    name.starts_with("karstend") || name.starts_with(".karstend-wrap")
}

/// Verify via SO_PEERCRED that the connecting process is `karstend`.
fn verify_peer_is_karstend(stream: &UnixStream) -> Result<()> {
    let cred = stream.peer_cred().context("Failed to read SO_PEERCRED")?;
    let pid = cred.pid().ok_or_else(|| anyhow::anyhow!("No peer PID"))?;

    match std::fs::read_link(format!("/proc/{pid}/exe")) {
        Ok(exe_path) => {
            let name = exe_path.file_name().and_then(|n| n.to_str()).unwrap_or("");
            if !is_karstend_name(name) {
                bail!("Peer PID {pid} executable '{name}' is not karstend");
            }
            return Ok(());
        }
        Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied => {}
        Err(e) => {
            return Err(e).with_context(|| format!("Failed to read /proc/{pid}/exe"));
        }
    }

    if let Ok(cmdline) = std::fs::read(format!("/proc/{pid}/cmdline")) {
        let argv0 = cmdline.split(|&b| b == 0).next().unwrap_or(&[]);
        if let Some(arg0_str) = std::str::from_utf8(argv0).ok().filter(|s| !s.is_empty()) {
            let name = std::path::Path::new(arg0_str)
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("");
            if is_karstend_name(name) {
                return Ok(());
            }
        }
    }

    let comm = std::fs::read_to_string(format!("/proc/{pid}/comm"))
        .with_context(|| format!("Failed to read /proc/{pid}/comm"))?;
    let trimmed = comm.trim();
    if is_karstend_name(trimmed) {
        return Ok(());
    }

    bail!("Peer PID {pid} ('{trimmed}') is not karstend");
}

async fn handle_client(stream: UnixStream, p2p: Arc<P2pManager>) -> Result<()> {
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    let mut line = String::new();
    let mut touch = TouchSession::default();

    while {
        line.clear();
        let n = (&mut reader)
            .take((MAX_SYSD_IPC_LINE + 1) as u64)
            .read_line(&mut line)
            .await?;
        if n > MAX_SYSD_IPC_LINE {
            bail!("IPC request line exceeded {MAX_SYSD_IPC_LINE} bytes");
        }
        n > 0
    } {
        let req: SysRequest = match serde_json::from_str(line.trim()) {
            Ok(r) => r,
            Err(e) => {
                write_resp(
                    &mut write_half,
                    &SysResponse::Error {
                        message: format!("Invalid sysd request: {e}"),
                    },
                )
                .await?;
                line.clear();
                continue;
            }
        };
        line.clear();

        match req {
            SysRequest::Touch(cmd) => {
                touch.handle(cmd)?;
            }
            SysRequest::StartP2pListen {
                device_name,
                preferred_pairing,
            } => {
                let resp = match p2p.start_listen(device_name, preferred_pairing).await {
                    Ok(()) => SysResponse::Ok,
                    Err(e) => SysResponse::Error {
                        message: format!("{e:#}"),
                    },
                };
                write_resp(&mut write_half, &resp).await?;
            }
            SysRequest::StopP2pListen => {
                let resp = match p2p.stop_listen().await {
                    Ok(()) => SysResponse::Ok,
                    Err(e) => SysResponse::Error {
                        message: format!("{e:#}"),
                    },
                };
                write_resp(&mut write_half, &resp).await?;
            }
            SysRequest::RespondP2pPairing { session_id, accept } => {
                let resp = match p2p.respond_pairing(&session_id, accept).await {
                    Ok(()) => SysResponse::Ok,
                    Err(e) => SysResponse::Error {
                        message: format!("{e:#}"),
                    },
                };
                write_resp(&mut write_half, &resp).await?;
            }
            SysRequest::DisconnectP2p { session_id } => {
                let resp = match p2p.disconnect(&session_id).await {
                    Ok(()) => SysResponse::Ok,
                    Err(e) => SysResponse::Error {
                        message: format!("{e:#}"),
                    },
                };
                write_resp(&mut write_half, &resp).await?;
            }
            SysRequest::StartP2pFind => {
                let resp = match p2p.start_find().await {
                    Ok(()) => SysResponse::Ok,
                    Err(e) => SysResponse::Error {
                        message: format!("{e:#}"),
                    },
                };
                write_resp(&mut write_half, &resp).await?;
            }
            SysRequest::StopP2pFind => {
                let resp = match p2p.stop_find().await {
                    Ok(()) => SysResponse::Ok,
                    Err(e) => SysResponse::Error {
                        message: format!("{e:#}"),
                    },
                };
                write_resp(&mut write_half, &resp).await?;
            }
            SysRequest::ListP2pPeers => {
                let resp = match p2p.list_peers().await {
                    Ok(peers) => SysResponse::Peers { peers },
                    Err(e) => SysResponse::Error {
                        message: format!("{e:#}"),
                    },
                };
                write_resp(&mut write_half, &resp).await?;
            }
            SysRequest::RequestP2pPin { sink_id } => {
                let resp = match p2p.request_pin(&sink_id).await {
                    Ok(()) => SysResponse::Ok,
                    Err(e) => SysResponse::Error {
                        message: format!("{e:#}"),
                    },
                };
                write_resp(&mut write_half, &resp).await?;
            }
            SysRequest::ConnectP2pSource { sink_id, pin } => {
                let resp = match p2p.connect_source(&sink_id, pin.as_deref()).await {
                    Ok((peer_ip, local_ip, iface)) => SysResponse::SourceConnected {
                        peer_ip,
                        local_ip,
                        iface,
                    },
                    Err(e) => SysResponse::Error {
                        message: format!("{e:#}"),
                    },
                };
                write_resp(&mut write_half, &resp).await?;
            }
            SysRequest::DisconnectP2pSource => {
                let resp = match p2p.disconnect_source().await {
                    Ok(()) => SysResponse::Ok,
                    Err(e) => SysResponse::Error {
                        message: format!("{e:#}"),
                    },
                };
                write_resp(&mut write_half, &resp).await?;
            }
            SysRequest::SubscribeP2p => {
                let mut rx = p2p.subscribe();
                write_resp(&mut write_half, &SysResponse::Ok).await?;
                loop {
                    match rx.recv().await {
                        Ok(event) => {
                            if write_resp(&mut write_half, &SysResponse::Event { event })
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                        Err(RecvError::Lagged(skipped)) => {
                            warn!("SubscribeP2p client lagged, skipped {skipped} events");
                        }
                        Err(RecvError::Closed) => break,
                    }
                }
                break;
            }
        }
    }

    Ok(())
}

async fn write_resp(
    stream: &mut tokio::net::unix::OwnedWriteHalf,
    resp: &SysResponse,
) -> Result<()> {
    let mut s = serde_json::to_string(resp)?;
    s.push('\n');
    stream.write_all(s.as_bytes()).await?;
    stream.flush().await?;
    Ok(())
}
