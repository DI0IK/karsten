use std::os::unix::net::UnixListener as StdUnixListener;

use anyhow::{Context, Result, bail};
use evdev::uinput::VirtualDevice;
use evdev::{AbsInfo, AbsoluteAxisCode, AttributeSet, EventType, InputEvent, KeyCode, UinputAbsSetup};
use karsten::input::{TouchCommand, inputd_socket_path};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let listener = bind_or_systemd_socket()?;
    info!("karsten-inputd ready (touchscreen-only uinput bridge)");

    loop {
        let (stream, _) = listener.accept().await?;
        if let Err(e) = verify_peer_is_karstend(&stream) {
            warn!("Rejected unauthorized karsten-inputd client: {e:#}");
            continue;
        }
        tokio::spawn(async move {
            if let Err(e) = handle_client(stream).await {
                error!("karsten-inputd client error: {e:#}");
            }
        });
    }
}

fn bind_or_systemd_socket() -> Result<UnixListener> {
    // Support systemd socket activation (LISTEN_FDS=1 -> fd 3)
    if std::env::var("LISTEN_FDS").ok().as_deref() == Some("1") {
        use std::os::fd::FromRawFd;
        // SAFETY: systemd passes fd 3 as a pre-opened AF_UNIX listening socket when LISTEN_FDS=1.
        let std_listener = unsafe { StdUnixListener::from_raw_fd(3) };
        std_listener.set_nonblocking(true)?;
        return Ok(UnixListener::from_std(std_listener)?);
    }

    let path = inputd_socket_path();
    if path.exists() {
        let _ = std::fs::remove_file(&path);
    }
    let listener = UnixListener::bind(&path)
        .with_context(|| format!("Failed to bind {}", path.display()))?;
    info!("karsten-inputd listening on {}", path.display());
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
        Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied => {
            // Unprivileged karsten-input user cannot read /proc/<pid>/exe of another user
            // without CAP_SYS_PTRACE; fall back to world-readable cmdline / comm.
        }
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

fn build_touchscreen(width: i32, height: i32) -> Result<VirtualDevice> {
    let mut keys = AttributeSet::<KeyCode>::new();
    keys.insert(KeyCode::BTN_TOUCH);

    let x_setup = UinputAbsSetup::new(
        AbsoluteAxisCode::ABS_MT_POSITION_X,
        AbsInfo::new(0, 0, width.max(1), 0, 0, 1),
    );
    let y_setup = UinputAbsSetup::new(
        AbsoluteAxisCode::ABS_MT_POSITION_Y,
        AbsInfo::new(0, 0, height.max(1), 0, 0, 1),
    );
    let slot_setup = UinputAbsSetup::new(
        AbsoluteAxisCode::ABS_MT_SLOT,
        AbsInfo::new(0, 0, 9, 0, 0, 0),
    );
    let track_setup = UinputAbsSetup::new(
        AbsoluteAxisCode::ABS_MT_TRACKING_ID,
        AbsInfo::new(0, 0, 65535, 0, 0, 0),
    );

    let dev = VirtualDevice::builder()?
        .name("karsten-uibc-touch")
        .with_keys(&keys)?
        .with_absolute_axis(&slot_setup)?
        .with_absolute_axis(&track_setup)?
        .with_absolute_axis(&x_setup)?
        .with_absolute_axis(&y_setup)?
        .build()
        .context("Failed to create uinput touchscreen device")?;

    Ok(dev)
}

async fn handle_client(stream: UnixStream) -> Result<()> {
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    let mut dev: Option<VirtualDevice> = None;

    while reader.read_line(&mut line).await? > 0 {
        let cmd: TouchCommand = serde_json::from_str(line.trim())?;
        line.clear();

        match cmd {
            TouchCommand::Configure { width, height } => {
                info!("Creating uinput touchscreen ({width}x{height})");
                dev = Some(build_touchscreen(width as i32, height as i32)?);
            }
            TouchCommand::TouchDown { slot, x, y } => {
                if let Some(d) = dev.as_mut() {
                    let evs = [
                        InputEvent::new(EventType::ABSOLUTE.0, AbsoluteAxisCode::ABS_MT_SLOT.0, slot as i32),
                        InputEvent::new(EventType::ABSOLUTE.0, AbsoluteAxisCode::ABS_MT_TRACKING_ID.0, slot as i32 + 1),
                        InputEvent::new(EventType::ABSOLUTE.0, AbsoluteAxisCode::ABS_MT_POSITION_X.0, x),
                        InputEvent::new(EventType::ABSOLUTE.0, AbsoluteAxisCode::ABS_MT_POSITION_Y.0, y),
                        InputEvent::new(EventType::KEY.0, KeyCode::BTN_TOUCH.0, 1),
                    ];
                    d.emit(&evs)?;
                }
            }
            TouchCommand::TouchMove { slot, x, y } => {
                if let Some(d) = dev.as_mut() {
                    let evs = [
                        InputEvent::new(EventType::ABSOLUTE.0, AbsoluteAxisCode::ABS_MT_SLOT.0, slot as i32),
                        InputEvent::new(EventType::ABSOLUTE.0, AbsoluteAxisCode::ABS_MT_POSITION_X.0, x),
                        InputEvent::new(EventType::ABSOLUTE.0, AbsoluteAxisCode::ABS_MT_POSITION_Y.0, y),
                    ];
                    d.emit(&evs)?;
                }
            }
            TouchCommand::TouchUp { slot } => {
                if let Some(d) = dev.as_mut() {
                    let evs = [
                        InputEvent::new(EventType::ABSOLUTE.0, AbsoluteAxisCode::ABS_MT_SLOT.0, slot as i32),
                        InputEvent::new(EventType::ABSOLUTE.0, AbsoluteAxisCode::ABS_MT_TRACKING_ID.0, -1),
                        InputEvent::new(EventType::KEY.0, KeyCode::BTN_TOUCH.0, 0),
                    ];
                    d.emit(&evs)?;
                }
            }
            TouchCommand::Sync => {
                if let Some(d) = dev.as_mut() {
                    d.emit(&[InputEvent::new(EventType::SYNCHRONIZATION.0, 0, 0)])?;
                }
            }
        }
    }

    info!("UIBC client disconnected, destroying virtual touchscreen");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::is_karstend_name;

    #[test]
    fn recognizes_unwrapped_and_nix_wrapped_karstend() {
        assert!(is_karstend_name("karstend"));
        assert!(is_karstend_name(".karstend-wrapped"));
        assert!(is_karstend_name(".karstend-wrapp"));
        assert!(!is_karstend_name("bash"));
        assert!(!is_karstend_name("karsten"));
    }
}
