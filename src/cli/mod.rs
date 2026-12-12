use std::io::{self, IsTerminal, Write};
use std::net::IpAddr;
use std::process::Stdio;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand, ValueEnum};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

use crate::ipc::{Request, Response, socket_path};
use crate::types::{CaptureMode, PairingMode, SinkProtocol};

#[derive(Debug, Parser)]
#[command(
    name = "karsten",
    about = "Wireless display TUI & CLI (Miracast, MS-MICE, Chromecast, AirPlay)"
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Option<Command>,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum ModeArg {
    Mirror,
    Extend,
    Region,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum ProtocolArg {
    Miracast,
    MsMice,
    Chromecast,
    Airplay,
}

impl ProtocolArg {
    fn matches(self, proto: SinkProtocol) -> bool {
        matches!(
            (self, proto),
            (Self::Miracast, SinkProtocol::MiracastP2p)
                | (Self::MsMice, SinkProtocol::MsMice)
                | (Self::Chromecast, SinkProtocol::Chromecast)
                | (Self::Airplay, SinkProtocol::AirPlay)
        )
    }
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// List discovered wireless displays and casting devices
    List {
        #[arg(long)]
        json: bool,
        #[arg(short, long, value_enum)]
        protocol: Option<ProtocolArg>,
    },
    /// Request a PIN to be shown on the target display
    RequestPin {
        /// Display name or ID/MAC address
        target: String,
    },
    /// Connect and cast to a display
    Connect {
        /// Display name or ID/MAC address
        target: String,
        #[arg(short, long)]
        pin: Option<String>,
        /// Force Push-Button Configuration (skip PIN request)
        #[arg(long, conflicts_with = "pin")]
        pbc: bool,
        #[arg(short, long, value_enum, default_value_t = ModeArg::Mirror)]
        mode: ModeArg,
        #[arg(long, default_value_t = 1920)]
        width: u32,
        #[arg(long, default_value_t = 1080)]
        height: u32,
        #[arg(long, default_value_t = 30)]
        fps: u32,
        #[arg(short, long)]
        audio: bool,
        /// Enable Miracast/MS-MICE UIBC touch receive (requires karsten-inputd)
        #[arg(long)]
        touch: bool,
    },
    /// Disconnect active cast session
    Disconnect,
    /// Show current karstend status
    Status,
    /// Manage wireless display receiver (Sink) mode
    Receiver {
        #[command(subcommand)]
        action: ReceiverAction,
    },
    /// Stop an active incoming receiver session
    StopReceiving,
    /// Launch the MPEG-TS/RTP viewer window (used by karstend)
    Viewer {
        #[arg(long)]
        port: u16,
        #[arg(long)]
        peer: Option<IpAddr>,
        #[arg(long, default_value = "Wireless Display")]
        title: String,
        #[arg(long)]
        uibc_port: Option<u16>,
    },
}

#[derive(Debug, Subcommand)]
pub enum ReceiverAction {
    Enable,
    Disable,
    Status,
}

pub async fn ensure_daemon() -> Result<UnixStream> {
    let path = socket_path();
    if let Ok(stream) = UnixStream::connect(&path).await {
        return Ok(stream);
    }

    // Prefer starting the systemd user service if installed so logs and lifecycle
    // are managed by systemd; fall back to spawning karstend directly.
    let started_via_systemd = tokio::process::Command::new("systemctl")
        .args(["--user", "start", "karstend.service"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await
        .map(|s| s.success())
        .unwrap_or(false);

    if !started_via_systemd {
        let exe = std::env::current_exe().unwrap_or_else(|_| "karstend".into());
        let karstend_bin = exe
            .parent()
            .map(|p| p.join("karstend"))
            .filter(|p| p.exists())
            .unwrap_or_else(|| "karstend".into());

        std::process::Command::new(karstend_bin)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .context("Failed to auto-start karstend")?;
    }

    for _ in 0..30 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if let Ok(stream) = UnixStream::connect(&path).await {
            return Ok(stream);
        }
    }

    bail!("Timed out waiting for karstend socket at {}", path.display())
}

pub async fn send_request(req: &Request) -> Result<Response> {
    let mut stream = ensure_daemon().await?;
    let mut line = serde_json::to_string(req)?;
    line.push('\n');
    stream.write_all(line.as_bytes()).await?;
    stream.flush().await?;

    let mut reader = BufReader::new(stream);
    let mut resp_line = String::new();
    let n = reader.read_line(&mut resp_line).await?;
    if n == 0 {
        bail!("karstend closed IPC connection");
    }
    Ok(serde_json::from_str(resp_line.trim())?)
}

pub async fn run_cli(cli: Cli) -> Result<()> {
    let Some(cmd) = cli.command else {
        return crate::tui::run_tui().await;
    };

    match cmd {
        Command::List { json, protocol } => match send_request(&Request::ListSinks).await? {
            Response::Sinks { sinks } => {
                let filtered: Vec<_> = sinks
                    .into_iter()
                    .filter(|s| protocol.map(|p| p.matches(s.protocol)).unwrap_or(true))
                    .collect();
                if json {
                    println!("{}", serde_json::to_string_pretty(&filtered)?);
                } else if filtered.is_empty() {
                    println!("No wireless displays discovered yet.");
                } else {
                    for s in filtered {
                        let go = if s.is_group_owner { " [GO]" } else { "" };
                        println!(
                            "{:<26} {:<22} [{}] {:<10} {}{}",
                            s.name,
                            s.id,
                            s.pairing_mode,
                            s.protocol.short_label(),
                            s.protocol,
                            go
                        );
                    }
                }
            }
            Response::Error { message } => bail!("{message}"),
            other => bail!("Unexpected response: {other:?}"),
        },
        Command::RequestPin { target } => {
            match send_request(&Request::RequestPin { sink_id: target }).await? {
                Response::Ok => println!("PIN request sent."),
                Response::Error { message } => bail!("{message}"),
                other => bail!("Unexpected response: {other:?}"),
            }
        }
        Command::Connect {
            target,
            pin,
            pbc,
            mode,
            width,
            height,
            fps,
            audio,
            touch,
        } => {
            let resolved_pin = resolve_connect_pin(&target, pin, pbc).await?;
            let cap_mode = match mode {
                ModeArg::Mirror => CaptureMode::Mirror,
                ModeArg::Extend => CaptureMode::Extend { width, height, fps },
                ModeArg::Region => CaptureMode::Region,
            };
            match send_request(&Request::Connect {
                sink_id: target,
                pin: resolved_pin,
                mode: cap_mode,
                audio,
                touch,
            })
            .await?
            {
                Response::Ok => println!("Streaming started."),
                Response::Error { message } => bail!("{message}"),
                other => bail!("Unexpected response: {other:?}"),
            }
        }
        Command::Disconnect => match send_request(&Request::Disconnect).await? {
            Response::Ok => println!("Disconnected."),
            Response::Error { message } => bail!("{message}"),
            other => bail!("Unexpected response: {other:?}"),
        },
        Command::Status => match send_request(&Request::Status).await? {
            Response::Status { state } => println!("{state}"),
            Response::Error { message } => bail!("{message}"),
            other => bail!("Unexpected response: {other:?}"),
        },
        Command::Receiver { action } => match action {
            ReceiverAction::Enable => {
                match send_request(&Request::SetReceiverEnabled { enabled: true }).await? {
                    Response::Ok => println!("Receiver enabled."),
                    Response::Error { message } => bail!("{message}"),
                    other => bail!("Unexpected response: {other:?}"),
                }
            }
            ReceiverAction::Disable => {
                match send_request(&Request::SetReceiverEnabled { enabled: false }).await? {
                    Response::Ok => println!("Receiver disabled."),
                    Response::Error { message } => bail!("{message}"),
                    other => bail!("Unexpected response: {other:?}"),
                }
            }
            ReceiverAction::Status => match send_request(&Request::ReceiverStatus).await? {
                Response::ReceiverStatus {
                    enabled,
                    listening,
                    protocols,
                    state,
                } => {
                    let protos: Vec<_> = protocols.iter().map(|p| p.short_label()).collect();
                    println!(
                        "Receiver: enabled={enabled}, listening={listening}, protocols=[{}], state={state}",
                        protos.join(", ")
                    );
                }
                Response::Error { message } => bail!("{message}"),
                other => bail!("Unexpected response: {other:?}"),
            },
        },
        Command::StopReceiving => match send_request(&Request::StopReceiving).await? {
            Response::Ok => println!("Stopped incoming receiver session."),
            Response::Error { message } => bail!("{message}"),
            other => bail!("Unexpected response: {other:?}"),
        },
        Command::Viewer {
            port,
            peer,
            title,
            uibc_port,
        } => {
            crate::viewer::run_viewer(port, peer, title, uibc_port)?;
        }
    }
    Ok(())
}

/// Auto-detect whether a PIN is needed when neither `--pin` nor `--pbc` was given.
async fn resolve_connect_pin(
    target: &str,
    pin: Option<String>,
    pbc: bool,
) -> Result<Option<String>> {
    if pbc || pin.is_some() {
        return Ok(pin);
    }

    let (pairing_mode, protocol) = match send_request(&Request::ListSinks).await {
        Ok(Response::Sinks { sinks }) => sinks
            .into_iter()
            .find(|s| {
                s.id.eq_ignore_ascii_case(target.trim())
                    || s.name.eq_ignore_ascii_case(target.trim())
            })
            .map(|s| (s.pairing_mode, Some(s.protocol)))
            .unwrap_or((PairingMode::Unknown, None)),
        _ => (PairingMode::Unknown, None),
    };

    if protocol == Some(crate::types::SinkProtocol::Chromecast) {
        return Ok(None);
    }

    if !io::stdin().is_terminal() {
        return Ok(None);
    }

    let prompt = match pairing_mode {
        PairingMode::PinRequired => "Enter PIN shown on display: ",
        _ => "Enter PIN (leave blank for Push-Button): ",
    };
    print!("{prompt}");
    io::stdout().flush()?;

    let mut line = String::new();
    io::stdin().read_line(&mut line)?;
    let trimmed = line.trim();
    if trimmed.is_empty() {
        if pairing_mode == PairingMode::PinRequired {
            bail!("This display requires a PIN.");
        }
        Ok(None)
    } else {
        Ok(Some(trimmed.to_string()))
    }
}
