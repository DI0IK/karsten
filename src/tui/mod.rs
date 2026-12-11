use std::io;
use std::time::Duration;

use anyhow::Result;
use crossterm::event::{self, Event, KeyCode, KeyEventKind};
use crossterm::execute;
use crossterm::terminal::{
    EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode,
};
use ratatui::Terminal;
use ratatui::backend::CrosstermBackend;
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Clear, List, ListItem, ListState, Paragraph};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;

use crate::cli::{ensure_daemon, send_request};
use crate::ipc::{DaemonEvent, Request, Response};
use crate::types::{CaptureMode, CastState, PairingMode, SinkInfo};

struct App {
    sinks: Vec<SinkInfo>,
    selected: usize,
    mode_idx: usize,
    audio: bool,
    state: CastState,
    pin_modal: Option<PinModal>,
    notice: Option<String>,
}

struct PinModal {
    sink: SinkInfo,
    input: String,
}

impl App {
    fn current_mode(&self) -> CaptureMode {
        match self.mode_idx % 3 {
            0 => CaptureMode::Mirror,
            1 => CaptureMode::Extend {
                width: 1920,
                height: 1080,
                fps: 30,
            },
            _ => CaptureMode::Region,
        }
    }
}

pub async fn run_tui() -> Result<()> {
    // Ensure daemon is up and fetch initial state
    let _ = ensure_daemon().await?;
    let initial_sinks = match send_request(&Request::ListSinks).await? {
        Response::Sinks { sinks } => sinks,
        _ => Vec::new(),
    };
    let initial_state = match send_request(&Request::Status).await? {
        Response::Status { state } => state,
        _ => CastState::Idle,
    };

    // Subscribe to live daemon events
    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        if let Ok(mut stream) = ensure_daemon().await {
            let mut req = serde_json::to_string(&Request::Subscribe).unwrap();
            req.push('\n');
            if stream.write_all(req.as_bytes()).await.is_ok() {
                let mut reader = BufReader::new(stream);
                let mut line = String::new();
                while let Ok(n) = reader.read_line(&mut line).await {
                    if n == 0 {
                        break;
                    }
                    if let Ok(Response::Event { event }) = serde_json::from_str(line.trim()) {
                        let _ = ev_tx.send(event);
                    }
                    line.clear();
                }
            }
        }
    });

    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    let mut app = App {
        sinks: initial_sinks,
        selected: 0,
        mode_idx: 0,
        audio: false,
        state: initial_state,
        pin_modal: None,
        notice: None,
    };

    let res = event_loop(&mut terminal, &mut app, &mut ev_rx).await;

    disable_raw_mode()?;
    execute!(terminal.backend_mut(), LeaveAlternateScreen)?;
    terminal.show_cursor()?;

    res
}

async fn event_loop(
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
    app: &mut App,
    ev_rx: &mut mpsc::UnboundedReceiver<DaemonEvent>,
) -> Result<()> {
    let (notice_tx, mut notice_rx) = mpsc::unbounded_channel::<String>();
    loop {
        while let Ok(msg) = notice_rx.try_recv() {
            app.notice = Some(msg);
        }
        while let Ok(ev) = ev_rx.try_recv() {
            match ev {
                DaemonEvent::SinksUpdated { sinks } => {
                    app.sinks = sinks;
                    if app.selected >= app.sinks.len() && !app.sinks.is_empty() {
                        app.selected = app.sinks.len() - 1;
                    }
                }
                DaemonEvent::StateChanged { state } => {
                    app.state = state;
                }
            }
        }

        terminal.draw(|f| draw(f, app))?;

        if event::poll(Duration::from_millis(100))? {
            if let Event::Key(key) = event::read()? {
                if key.kind != KeyEventKind::Press {
                    continue;
                }

                if let Some(modal) = &mut app.pin_modal {
                    match key.code {
                        KeyCode::Esc => app.pin_modal = None,
                        KeyCode::Backspace => {
                            modal.input.pop();
                        }
                        KeyCode::Char(c) if c.is_ascii_alphanumeric() => {
                            modal.input.push(c);
                        }
                        KeyCode::Enter => {
                            let sink = modal.sink.clone();
                            let trimmed = modal.input.trim();
                            if trimmed.is_empty() && sink.pairing_mode == PairingMode::PinRequired {
                                app.notice = Some(format!(
                                    "{} requires a PIN — enter the PIN shown on the display",
                                    sink.name
                                ));
                                continue;
                            }
                            let pin = if trimmed.is_empty() {
                                None
                            } else {
                                Some(trimmed.to_string())
                            };
                            app.pin_modal = None;
                            let mode = app.current_mode();
                            let audio = app.audio;
                            app.notice = Some(format!("Connecting to {}...", sink.name));
                            // Spawn connect so TUI stays responsive
                            let tx = notice_tx.clone();
                            tokio::spawn(async move {
                                match send_request(&Request::Connect {
                                    sink_id: sink.id,
                                    pin,
                                    mode,
                                    audio,
                                })
                                .await
                                {
                                    Ok(Response::Ok) => {
                                        let _ = tx.send("Streaming started".into());
                                    }
                                    Ok(Response::Error { message }) => {
                                        let _ = tx.send(format!("Error: {message}"));
                                    }
                                    Err(e) => {
                                        let _ = tx.send(format!("IPC error: {e}"));
                                    }
                                    _ => {}
                                }
                            });
                        }
                        _ => {}
                    }
                    continue;
                }

                match key.code {
                    KeyCode::Char('q') | KeyCode::Esc => break,
                    KeyCode::Down | KeyCode::Char('j') => {
                        if !app.sinks.is_empty() {
                            app.selected = (app.selected + 1) % app.sinks.len();
                        }
                    }
                    KeyCode::Up | KeyCode::Char('k') => {
                        if !app.sinks.is_empty() {
                            app.selected = if app.selected == 0 {
                                app.sinks.len() - 1
                            } else {
                                app.selected - 1
                            };
                        }
                    }
                    KeyCode::Char('m') => {
                        app.mode_idx = (app.mode_idx + 1) % 3;
                    }
                    KeyCode::Char('a') => {
                        app.audio = !app.audio;
                    }
                    KeyCode::Char('r') => {
                        if let Some(sink) = app.sinks.get(app.selected).cloned() {
                            app.notice = Some(format!("Requested PIN on {}", sink.name));
                            tokio::spawn(async move {
                                let _ = send_request(&Request::RequestPin { sink_id: sink.id }).await;
                            });
                        }
                    }
                    KeyCode::Char('d') => {
                        app.notice = Some("Disconnecting...".into());
                        tokio::spawn(async move {
                            let _ = send_request(&Request::Disconnect).await;
                        });
                    }
                    KeyCode::Enter => {
                        if let Some(sink) = app.sinks.get(app.selected).cloned() {
                            if sink.pairing_mode == PairingMode::PbcOnly {
                                let mode = app.current_mode();
                                let audio = app.audio;
                                app.notice = Some(format!(
                                    "Connecting to {} (Push-Button)...",
                                    sink.name
                                ));
                                let tx = notice_tx.clone();
                                tokio::spawn(async move {
                                    match send_request(&Request::Connect {
                                        sink_id: sink.id,
                                        pin: None,
                                        mode,
                                        audio,
                                    })
                                    .await
                                    {
                                        Ok(Response::Ok) => {
                                            let _ = tx.send("Streaming started".into());
                                        }
                                        Ok(Response::Error { message }) => {
                                            let _ = tx.send(format!("Error: {message}"));
                                        }
                                        Err(e) => {
                                            let _ = tx.send(format!("IPC error: {e}"));
                                        }
                                        _ => {}
                                    }
                                });
                            } else {
                                let sink_id = sink.id.clone();
                                app.notice = Some(format!(
                                    "Sent PIN discovery request to {}",
                                    sink.name
                                ));
                                let tx = notice_tx.clone();
                                tokio::spawn(async move {
                                    if let Ok(Response::Error { message }) =
                                        send_request(&Request::RequestPin { sink_id }).await
                                    {
                                        let _ = tx.send(format!("PIN request error: {message}"));
                                    }
                                });
                                app.pin_modal = Some(PinModal {
                                    sink,
                                    input: String::new(),
                                });
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
    }
    Ok(())
}

fn draw(f: &mut ratatui::Frame, app: &App) {
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),
            Constraint::Min(8),
            Constraint::Length(3),
            Constraint::Length(3),
        ])
        .split(f.area());

    let mode = app.current_mode();
    let audio_str = if app.audio { "ON" } else { "OFF (low-latency)" };
    let header = Paragraph::new(Line::from(vec![
        Span::styled(
            " karsten ",
            Style::default().fg(Color::Black).bg(Color::Cyan).add_modifier(Modifier::BOLD),
        ),
        Span::raw(format!("  Mode: {mode}   Audio: {audio_str}")),
    ]))
    .block(Block::default().borders(Borders::ALL).title("Wireless Display"));
    f.render_widget(header, chunks[0]);

    let items: Vec<ListItem> = if app.sinks.is_empty() {
        vec![ListItem::new("  Scanning for Wi-Fi Direct displays...")]
    } else {
        app.sinks
            .iter()
            .map(|s| {
                let go = if s.is_group_owner { " [GO]" } else { "" };
                ListItem::new(format!(
                    "  {:<26} {:<18} [{}] {}{}",
                    s.name, s.id, s.pairing_mode, s.protocol, go
                ))
            })
            .collect()
    };
    let mut list_state = ListState::default();
    if !app.sinks.is_empty() {
        list_state.select(Some(app.selected));
    }
    let list = List::new(items)
        .block(Block::default().borders(Borders::ALL).title("Displays"))
        .highlight_style(Style::default().fg(Color::Black).bg(Color::LightCyan))
        .highlight_symbol("> ");
    f.render_stateful_widget(list, chunks[1], &mut list_state);

    let status_text = app
        .notice
        .as_deref()
        .map(|n| format!("{}  |  {n}", app.state))
        .unwrap_or_else(|| app.state.to_string());
    let status = Paragraph::new(status_text)
        .block(Block::default().borders(Borders::ALL).title("Status"));
    f.render_widget(status, chunks[2]);

    let help = Paragraph::new(
        " [↑/↓] Select  [Enter] Connect  [r] Request PIN  [m] Mode  [a] Audio  [d] Disconnect  [q] Quit ",
    )
    .block(Block::default().borders(Borders::ALL));
    f.render_widget(help, chunks[3]);

    if let Some(modal) = &app.pin_modal {
        let area = centered_rect(54, 28, f.area());
        f.render_widget(Clear, area);
        let hint = match modal.sink.pairing_mode {
            PairingMode::PinRequired => {
                format!("PIN requested on {}.\nEnter PIN shown on display:", modal.sink.name)
            }
            PairingMode::PinOrPbc | PairingMode::Unknown => format!(
                "PIN requested on {}.\nEnter PIN (or leave blank for Push-Button):",
                modal.sink.name
            ),
            PairingMode::PbcOnly => format!("Press Enter to connect to {}:", modal.sink.name),
        };
        let prompt = Paragraph::new(format!("{hint}\n\n> {}_", modal.input))
            .block(Block::default().borders(Borders::ALL).title("Wi-Fi Display PIN"));
        f.render_widget(prompt, area);
    }
}

fn centered_rect(percent_x: u16, percent_y: u16, r: Rect) -> Rect {
    let popup_layout = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Percentage((100 - percent_y) / 2),
            Constraint::Percentage(percent_y),
            Constraint::Percentage((100 - percent_y) / 2),
        ])
        .split(r);
    Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Percentage((100 - percent_x) / 2),
            Constraint::Percentage(percent_x),
            Constraint::Percentage((100 - percent_x) / 2),
        ])
        .split(popup_layout[1])[1]
}
