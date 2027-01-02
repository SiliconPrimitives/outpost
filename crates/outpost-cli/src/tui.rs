use anyhow::Result;
use chrono::{Local, Utc};
use crossterm::{
    event::{self, Event as CEvent, KeyCode, KeyEventKind, KeyModifiers},
    execute,
    terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
};
use futures_util::StreamExt;
use outpost_protocol::*;
use ratatui::{
    Frame, Terminal,
    backend::CrosstermBackend,
    layout::{Constraint, Direction, Layout, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Cell, Paragraph, Row, Table, TableState, Wrap},
};
use std::collections::VecDeque;
use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, Notify, mpsc};

const MAX_UI_EVENTS: usize = 300;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FocusPane {
    Workers,
    Sessions,
    Events,
}

impl FocusPane {
    fn next(self) -> Self {
        match self {
            FocusPane::Workers => FocusPane::Sessions,
            FocusPane::Sessions => FocusPane::Events,
            FocusPane::Events => FocusPane::Workers,
        }
    }

    fn prev(self) -> Self {
        match self {
            FocusPane::Workers => FocusPane::Events,
            FocusPane::Sessions => FocusPane::Workers,
            FocusPane::Events => FocusPane::Sessions,
        }
    }
}

enum BgUpdate {
    Snapshot {
        info: HubInfo,
        workers: Vec<WorkerInfo>,
        sessions: Vec<SessionSummary>,
        selected_tasks: Option<(String, Vec<TaskInfo>)>,
    },
    HubError(String),
    EventSeed(Vec<HubEvent>),
    EventPush(HubEvent),
    EventsUnsupported,
    ActionFeedback {
        message: String,
        is_error: bool,
    },
}

struct AppState {
    hub_url: String,
    connected: bool,
    last_error: Option<String>,
    last_refresh: Option<Instant>,
    info: Option<HubInfo>,
    workers: Vec<WorkerInfo>,
    sessions: Vec<SessionSummary>,
    session_tasks: Option<(String, Vec<TaskInfo>)>,
    events: VecDeque<HubEvent>,
    events_unsupported: bool,
    focus: FocusPane,
    worker_state: TableState,
    session_state: TableState,
    event_scroll: usize,
    event_follow: bool,
    confirm_purge: Option<String>,
    toast: Option<(String, bool, Instant)>,
}

impl AppState {
    fn new(hub_url: String) -> Self {
        Self {
            hub_url,
            connected: false,
            last_error: None,
            last_refresh: None,
            info: None,
            workers: Vec::new(),
            sessions: Vec::new(),
            session_tasks: None,
            events: VecDeque::new(),
            events_unsupported: false,
            focus: FocusPane::Workers,
            worker_state: TableState::default(),
            session_state: TableState::default(),
            event_scroll: 0,
            event_follow: true,
            confirm_purge: None,
            toast: None,
        }
    }

    fn selected_worker(&self) -> Option<&WorkerInfo> {
        self.worker_state
            .selected()
            .and_then(|i| self.workers.get(i))
    }

    fn selected_session(&self) -> Option<&SessionSummary> {
        self.session_state
            .selected()
            .and_then(|i| self.sessions.get(i))
    }

    /// Resolve the session ID targeted by `s` (suspend) / `p` (purge):
    /// - If Sessions pane is focused, use the selected session.
    /// - If Workers pane is focused, use that worker's active session (if any).
    fn action_target_session_id(&self) -> Option<String> {
        match self.focus {
            FocusPane::Sessions => self.selected_session().map(|s| s.session_id.clone()),
            FocusPane::Workers => self
                .selected_worker()
                .and_then(|w| w.current_session_id.clone())
                .or_else(|| self.selected_session().map(|s| s.session_id.clone())),
            FocusPane::Events => self.selected_session().map(|s| s.session_id.clone()),
        }
    }

    fn clamp_selections(&mut self) {
        if self.workers.is_empty() {
            self.worker_state.select(None);
        } else {
            let idx = self
                .worker_state
                .selected()
                .unwrap_or(0)
                .min(self.workers.len() - 1);
            self.worker_state.select(Some(idx));
        }

        if self.sessions.is_empty() {
            self.session_state.select(None);
        } else {
            let idx = self
                .session_state
                .selected()
                .unwrap_or(0)
                .min(self.sessions.len() - 1);
            self.session_state.select(Some(idx));
        }
    }

    fn push_event(&mut self, evt: HubEvent) {
        if self.events.back().is_some_and(|e| e.seq >= evt.seq) {
            return;
        }
        if self.events.len() >= MAX_UI_EVENTS {
            self.events.pop_front();
        }
        self.events.push_back(evt);
    }

    fn set_toast(&mut self, msg: String, is_error: bool) {
        self.toast = Some((msg, is_error, Instant::now() + Duration::from_secs(5)));
    }

    fn active_toast(&self) -> Option<(&str, bool)> {
        self.toast.as_ref().and_then(|(m, err, until)| {
            if Instant::now() < *until {
                Some((m.as_str(), *err))
            } else {
                None
            }
        })
    }

    fn move_down(&mut self) {
        match self.focus {
            FocusPane::Workers => {
                if !self.workers.is_empty() {
                    let cur = self.worker_state.selected().unwrap_or(0);
                    self.worker_state
                        .select(Some((cur + 1).min(self.workers.len() - 1)));
                }
            }
            FocusPane::Sessions => {
                if !self.sessions.is_empty() {
                    let cur = self.session_state.selected().unwrap_or(0);
                    self.session_state
                        .select(Some((cur + 1).min(self.sessions.len() - 1)));
                }
            }
            FocusPane::Events => {
                self.event_scroll = self.event_scroll.saturating_add(1);
                if self.event_scroll >= self.events.len().saturating_sub(1) {
                    self.event_follow = true;
                }
            }
        }
    }

    fn move_up(&mut self) {
        match self.focus {
            FocusPane::Workers => {
                if !self.workers.is_empty() {
                    let cur = self.worker_state.selected().unwrap_or(0);
                    self.worker_state.select(Some(cur.saturating_sub(1)));
                }
            }
            FocusPane::Sessions => {
                if !self.sessions.is_empty() {
                    let cur = self.session_state.selected().unwrap_or(0);
                    self.session_state.select(Some(cur.saturating_sub(1)));
                }
            }
            FocusPane::Events => {
                self.event_follow = false;
                self.event_scroll = self.event_scroll.saturating_sub(1);
            }
        }
    }

    fn jump_top(&mut self) {
        match self.focus {
            FocusPane::Workers => {
                if !self.workers.is_empty() {
                    self.worker_state.select(Some(0));
                }
            }
            FocusPane::Sessions => {
                if !self.sessions.is_empty() {
                    self.session_state.select(Some(0));
                }
            }
            FocusPane::Events => {
                self.event_follow = false;
                self.event_scroll = 0;
            }
        }
    }

    fn jump_bottom(&mut self) {
        match self.focus {
            FocusPane::Workers => {
                if !self.workers.is_empty() {
                    self.worker_state.select(Some(self.workers.len() - 1));
                }
            }
            FocusPane::Sessions => {
                if !self.sessions.is_empty() {
                    self.session_state.select(Some(self.sessions.len() - 1));
                }
            }
            FocusPane::Events => {
                self.event_follow = true;
                self.event_scroll = self.events.len().saturating_sub(1);
            }
        }
    }
}

pub async fn run_tui(
    hub_url: String,
    admin_token: Option<String>,
    refresh_ms: u64,
) -> Result<()> {
    let base = hub_url.trim_end_matches('/').to_string();
    let refresh_dur = Duration::from_millis(refresh_ms.clamp(250, 30_000));

    // Install panic hook so terminal state is always restored cleanly on panic
    let prev_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let _ = disable_raw_mode();
        let _ = execute!(io::stdout(), LeaveAlternateScreen);
        prev_hook(info);
    }));

    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;
    terminal.clear()?;

    let res = run_tui_loop(&mut terminal, base, admin_token, refresh_dur).await;

    let _ = disable_raw_mode();
    let _ = execute!(terminal.backend_mut(), LeaveAlternateScreen);
    let _ = terminal.show_cursor();
    res
}

async fn run_tui_loop(
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
    base_url: String,
    admin_token: Option<String>,
    refresh_dur: Duration,
) -> Result<()> {
    let (tx, mut rx) = mpsc::channel::<BgUpdate>(256);
    let refresh_notify = Arc::new(Notify::new());
    let selected_session_shared: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));

    // Background snapshot poller
    let poller_handle = {
        let tx = tx.clone();
        let base = base_url.clone();
        let notify = refresh_notify.clone();
        let selected_sid = selected_session_shared.clone();
        tokio::spawn(async move {
            let client = reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap_or_default();
            loop {
                match fetch_snapshot(&client, &base, &selected_sid).await {
                    Ok(update) => {
                        let _ = tx.send(update).await;
                    }
                    Err(e) => {
                        let _ = tx.send(BgUpdate::HubError(e.to_string())).await;
                    }
                }
                tokio::select! {
                    _ = tokio::time::sleep(refresh_dur) => {}
                    _ = notify.notified() => {}
                }
            }
        })
    };

    // Background SSE live event stream + initial ring-buffer seed
    let sse_handle = {
        let tx = tx.clone();
        let base = base_url.clone();
        let notify = refresh_notify.clone();
        tokio::spawn(async move {
            let seed_client = reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap_or_default();
            let stream_client = reqwest::Client::new();
            loop {
                if let Ok(resp) = seed_client.get(format!("{base}/api/v1/events?limit=150")).send().await {
                    if resp.status() == reqwest::StatusCode::NOT_FOUND {
                        let _ = tx.send(BgUpdate::EventsUnsupported).await;
                        tokio::time::sleep(Duration::from_secs(10)).await;
                        continue;
                    }
                    if let Ok(parsed) = resp.json::<HubEventsResult>().await {
                        let _ = tx.send(BgUpdate::EventSeed(parsed.events)).await;
                    }
                }

                let Ok(resp) = stream_client
                    .get(format!("{base}/api/v1/events/stream"))
                    .send()
                    .await
                else {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    continue;
                };
                if resp.status() == reqwest::StatusCode::NOT_FOUND {
                    let _ = tx.send(BgUpdate::EventsUnsupported).await;
                    tokio::time::sleep(Duration::from_secs(10)).await;
                    continue;
                }
                if !resp.status().is_success() {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    continue;
                }

                let mut bytes_stream = resp.bytes_stream();
                let mut buf = String::new();
                while let Some(chunk_res) = bytes_stream.next().await {
                    let Ok(chunk) = chunk_res else { break };
                    buf.push_str(&String::from_utf8_lossy(&chunk));
                    while let Some(pos) = buf.find('\n') {
                        let line = buf[..pos].trim_end_matches('\r').to_string();
                        buf.drain(..=pos);
                        if let Some(json_str) = line.strip_prefix("data:") {
                            let trimmed = json_str.trim();
                            if let Ok(evt) = serde_json::from_str::<HubEvent>(trimmed) {
                                let _ = tx.send(BgUpdate::EventPush(evt)).await;
                                notify.notify_one();
                            }
                        }
                    }
                }
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        })
    };

    let mut app = AppState::new(base_url.clone());

    loop {
        // Drain all pending background updates before rendering
        while let Ok(upd) = rx.try_recv() {
            match upd {
                BgUpdate::Snapshot {
                    info,
                    workers,
                    sessions,
                    selected_tasks,
                } => {
                    app.connected = true;
                    app.last_error = None;
                    app.last_refresh = Some(Instant::now());
                    app.info = Some(info);
                    app.workers = workers;
                    app.sessions = sessions;
                    app.clamp_selections();
                    if let Some(tasks) = selected_tasks {
                        app.session_tasks = Some(tasks);
                    }
                }
                BgUpdate::HubError(err) => {
                    app.connected = false;
                    app.last_error = Some(err);
                }
                BgUpdate::EventSeed(evts) => {
                    app.events_unsupported = false;
                    for e in evts {
                        app.push_event(e);
                    }
                }
                BgUpdate::EventPush(evt) => {
                    app.events_unsupported = false;
                    app.push_event(evt);
                }
                BgUpdate::EventsUnsupported => {
                    app.events_unsupported = true;
                }
                BgUpdate::ActionFeedback { message, is_error } => {
                    app.set_toast(message, is_error);
                }
            }
        }

        // Sync selected active session ID for live task fetching
        {
            let desired = app
                .selected_session()
                .filter(|s| s.state == SessionState::Active)
                .map(|s| s.session_id.clone());
            let mut guard = selected_session_shared.lock().await;
            if *guard != desired {
                *guard = desired;
                if guard.is_some() {
                    refresh_notify.notify_one();
                } else {
                    app.session_tasks = None;
                }
            }
        }

        terminal.draw(|f| draw_ui(f, &mut app))?;

        // Poll terminal input at ~20 FPS (50ms) so UI stays snappy with near-zero CPU
        if event::poll(Duration::from_millis(50))? {
            if let CEvent::Key(key) = event::read()? {
                if key.kind != KeyEventKind::Press {
                    continue;
                }

                // Handle purge confirmation prompt first
                if let Some(sid) = app.confirm_purge.clone() {
                    match key.code {
                        KeyCode::Char('y') | KeyCode::Char('Y') => {
                            app.confirm_purge = None;
                            spawn_release_action(
                                base_url.clone(),
                                admin_token.clone(),
                                sid,
                                "purge".to_string(),
                                tx.clone(),
                                refresh_notify.clone(),
                            );
                        }
                        _ => {
                            app.confirm_purge = None;
                            app.set_toast("Purge cancelled".to_string(), false);
                        }
                    }
                    continue;
                }

                if key.modifiers.contains(KeyModifiers::CONTROL) && key.code == KeyCode::Char('c') {
                    break;
                }

                match key.code {
                    KeyCode::Char('q') | KeyCode::Esc => break,
                    KeyCode::Tab => app.focus = app.focus.next(),
                    KeyCode::BackTab => app.focus = app.focus.prev(),
                    KeyCode::Char('1') => app.focus = FocusPane::Workers,
                    KeyCode::Char('2') => app.focus = FocusPane::Sessions,
                    KeyCode::Char('3') => app.focus = FocusPane::Events,
                    KeyCode::Down | KeyCode::Char('j') => app.move_down(),
                    KeyCode::Up | KeyCode::Char('k') => app.move_up(),
                    KeyCode::Home | KeyCode::Char('g') => app.jump_top(),
                    KeyCode::End | KeyCode::Char('G') => app.jump_bottom(),
                    KeyCode::Char('r') => {
                        refresh_notify.notify_one();
                        app.set_toast("Refreshing…".to_string(), false);
                    }
                    KeyCode::Char('s') => {
                        if let Some(sid) = app.action_target_session_id() {
                            spawn_release_action(
                                base_url.clone(),
                                admin_token.clone(),
                                sid,
                                "suspend".to_string(),
                                tx.clone(),
                                refresh_notify.clone(),
                            );
                        } else {
                            app.set_toast("No session selected to suspend".to_string(), true);
                        }
                    }
                    KeyCode::Char('p') => {
                        if let Some(sid) = app.action_target_session_id() {
                            app.confirm_purge = Some(sid);
                        } else {
                            app.set_toast("No session selected to purge".to_string(), true);
                        }
                    }
                    _ => {}
                }
            }
        }
    }

    poller_handle.abort();
    sse_handle.abort();
    Ok(())
}

async fn fetch_snapshot(
    client: &reqwest::Client,
    base: &str,
    selected_sid: &Arc<Mutex<Option<String>>>,
) -> Result<BgUpdate> {
    let (info_res, workers_res, sessions_res) = tokio::join!(
        client.get(format!("{base}/api/v1/info")).send(),
        client.get(format!("{base}/api/v1/workers")).send(),
        client.get(format!("{base}/api/v1/sessions")).send(),
    );

    let info: HubInfo = info_res?.error_for_status()?.json().await?;
    let workers: ListWorkersResult = workers_res?.error_for_status()?.json().await?;
    let sessions: HubSessionsResult = sessions_res?.error_for_status()?.json().await?;

    let target_sid = selected_sid.lock().await.clone();
    let selected_tasks = if let Some(sid) = target_sid {
        match client
            .get(format!("{base}/api/v1/sessions/{sid}/tasks"))
            .send()
            .await
        {
            Ok(resp) if resp.status().is_success() => {
                if let Ok(parsed) = resp.json::<ManageTaskResult>().await {
                    Some((sid, parsed.tasks.unwrap_or_default()))
                } else {
                    None
                }
            }
            _ => None,
        }
    } else {
        None
    };

    Ok(BgUpdate::Snapshot {
        info,
        workers: workers.workers,
        sessions: sessions.sessions,
        selected_tasks,
    })
}

fn spawn_release_action(
    base: String,
    admin_token: Option<String>,
    session_id: String,
    action: String,
    tx: mpsc::Sender<BgUpdate>,
    refresh_notify: Arc<Notify>,
) {
    tokio::spawn(async move {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap_or_default();
        let mut req = client
            .post(format!("{base}/api/v1/sessions/{session_id}/release"))
            .json(&ReleaseSessionParams {
                action: action.clone(),
            });
        if let Some(tok) = admin_token {
            req = req.bearer_auth(tok);
        }
        let feedback = match req.send().await {
            Ok(resp) if resp.status().is_success() => BgUpdate::ActionFeedback {
                message: format!("{action}d session {session_id}"),
                is_error: false,
            },
            Ok(resp) => BgUpdate::ActionFeedback {
                message: format!(
                    "{action} failed ({}): {}",
                    resp.status(),
                    resp.text().await.unwrap_or_default()
                ),
                is_error: true,
            },
            Err(e) => BgUpdate::ActionFeedback {
                message: format!("{action} request error: {e}"),
                is_error: true,
            },
        };
        let _ = tx.send(feedback).await;
        refresh_notify.notify_one();
    });
}

fn draw_ui(f: &mut Frame, app: &mut AppState) {
    let area = f.area();
    let root = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(4),  // Header
            Constraint::Min(10),    // Workers + Sessions
            Constraint::Length(7),  // Contextual detail pane
            Constraint::Length(10), // Live events
            Constraint::Length(1),  // Footer
        ])
        .split(area);

    draw_header(f, app, root[0]);

    // Responsive split: side-by-side when wide, stacked vertically in narrow tmux panes
    let mid_dir = if area.width >= 115 {
        Direction::Horizontal
    } else {
        Direction::Vertical
    };
    let mid = Layout::default()
        .direction(mid_dir)
        .constraints([Constraint::Percentage(52), Constraint::Percentage(48)])
        .split(root[1]);

    draw_workers(f, app, mid[0]);
    draw_sessions(f, app, mid[1]);
    draw_details(f, app, root[2]);
    draw_events(f, app, root[3]);
    draw_footer(f, app, root[4]);
}

fn draw_header(f: &mut Frame, app: &AppState, area: Rect) {
    let status_span = if app.connected {
        Span::styled(
            " ● CONNECTED ",
            Style::default()
                .fg(Color::Black)
                .bg(Color::Green)
                .add_modifier(Modifier::BOLD),
        )
    } else {
        Span::styled(
            " ○ RECONNECTING ",
            Style::default()
                .fg(Color::White)
                .bg(Color::Red)
                .add_modifier(Modifier::BOLD),
        )
    };

    let mut line1 = vec![
        Span::styled(
            " OUTPOST TOP ",
            Style::default()
                .fg(Color::Black)
                .bg(Color::Cyan)
                .add_modifier(Modifier::BOLD),
        ),
        Span::raw(" "),
        status_span,
        Span::raw(format!("  {} ", app.hub_url)),
    ];

    let line2 = if let Some(ref info) = app.info {
        line1.push(Span::styled(
            format!(
                " v{} (proto {})  up {}",
                info.app_version,
                info.protocol_version,
                fmt_duration(info.uptime_seconds)
            ),
            Style::default().fg(Color::DarkGray),
        ));

        let mut spans = vec![
            Span::raw(" Workers: "),
            Span::styled(
                format!("{} idle", info.workers_online_idle),
                Style::default().fg(Color::Green),
            ),
            Span::raw(" · "),
            Span::styled(
                format!("{} busy", info.workers_online_busy),
                Style::default().fg(Color::Cyan),
            ),
            Span::raw(" · "),
            Span::styled(
                format!("{} offline", info.workers_offline),
                Style::default().fg(if info.workers_offline > 0 {
                    Color::Red
                } else {
                    Color::DarkGray
                }),
            ),
        ];
        if info.workers_outdated > 0 {
            spans.push(Span::raw(" · "));
            spans.push(Span::styled(
                format!("{} outdated!", info.workers_outdated),
                Style::default()
                    .fg(Color::Yellow)
                    .add_modifier(Modifier::BOLD),
            ));
        }
        if !info.recent_incompatible_peers.is_empty() {
            spans.push(Span::raw(" · "));
            spans.push(Span::styled(
                format!("{} incompat!", info.recent_incompatible_peers.len()),
                Style::default().fg(Color::Red).add_modifier(Modifier::BOLD),
            ));
        }
        spans.extend([
            Span::raw("    Sessions: "),
            Span::styled(
                format!("{} active", info.sessions_active),
                Style::default().fg(Color::Green),
            ),
            Span::raw(" · "),
            Span::styled(
                format!("{} suspended", info.sessions_suspended),
                Style::default().fg(Color::Yellow),
            ),
            Span::raw(" · "),
            Span::styled(
                format!("{} queued", info.sessions_queued),
                Style::default().fg(if info.sessions_queued > 0 {
                    Color::Magenta
                } else {
                    Color::DarkGray
                }),
            ),
        ]);
        Line::from(spans)
    } else if let Some(ref err) = app.last_error {
        Line::from(Span::styled(
            format!(" Waiting for Hub… ({err})"),
            Style::default().fg(Color::Red),
        ))
    } else {
        Line::from(Span::styled(
            " Connecting to Outpost Hub…",
            Style::default().fg(Color::DarkGray),
        ))
    };

    let block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(Color::DarkGray));
    let para = Paragraph::new(vec![Line::from(line1), line2]).block(block);
    f.render_widget(para, area);
}

fn draw_workers(f: &mut Frame, app: &mut AppState, area: Rect) {
    let focused = app.focus == FocusPane::Workers;
    let border_style = if focused {
        Style::default().fg(Color::Cyan)
    } else {
        Style::default().fg(Color::DarkGray)
    };

    let header = Row::new(["Worker", "Status", "Hardware", "RAM", "Ver", "Session", "Q"])
        .style(
            Style::default()
                .fg(Color::White)
                .add_modifier(Modifier::BOLD),
        )
        .bottom_margin(0);

    let rows: Vec<Row> = app
        .workers
        .iter()
        .map(|w| {
            let (st_label, st_color) = match w.status {
                WorkerStatus::OnlineIdle => ("idle", Color::Green),
                WorkerStatus::OnlineBusy => ("busy", Color::Cyan),
                WorkerStatus::Offline => ("offline", Color::Red),
            };
            let ver = if w.update_status == UpdateStatus::OutdatedCompatible {
                format!("{}!", w.app_version)
            } else {
                w.app_version.clone()
            };
            let ver_style = if w.update_status == UpdateStatus::OutdatedCompatible {
                Style::default()
                    .fg(Color::Yellow)
                    .add_modifier(Modifier::BOLD)
            } else {
                Style::default().fg(Color::DarkGray)
            };
            let ram = w
                .traits
                .attributes
                .get("ram_gb")
                .map(|r| format!("{r}G"))
                .unwrap_or_else(|| "-".into());
            let sess = w
                .current_session_id
                .as_deref()
                .map(short_session_id)
                .unwrap_or_else(|| "-".into());
            let q = if w.queue_depth > 0 {
                w.queue_depth.to_string()
            } else {
                "-".into()
            };

            Row::new(vec![
                Cell::from(w.worker_id.clone()),
                Cell::from(st_label).style(Style::default().fg(st_color).add_modifier(Modifier::BOLD)),
                Cell::from(compact_hw_summary(&w.traits)),
                Cell::from(ram),
                Cell::from(ver).style(ver_style),
                Cell::from(sess),
                Cell::from(q),
            ])
        })
        .collect();

    let widths = [
        Constraint::Length(14),
        Constraint::Length(8),
        Constraint::Min(18),
        Constraint::Length(5),
        Constraint::Length(7),
        Constraint::Length(13),
        Constraint::Length(2),
    ];

    let title = format!(" [1] Workers ({}) ", app.workers.len());
    let table = Table::new(rows, widths)
        .header(header)
        .block(
            Block::default()
                .title(title)
                .borders(Borders::ALL)
                .border_style(border_style),
        )
        .row_highlight_style(
            Style::default()
                .bg(if focused { Color::DarkGray } else { Color::Reset })
                .add_modifier(Modifier::BOLD),
        )
        .highlight_symbol(if focused { "▸ " } else { "  " });

    f.render_stateful_widget(table, area, &mut app.worker_state);
}

fn draw_sessions(f: &mut Frame, app: &mut AppState, area: Rect) {
    let focused = app.focus == FocusPane::Sessions;
    let border_style = if focused {
        Style::default().fg(Color::Cyan)
    } else {
        Style::default().fg(Color::DarkGray)
    };

    let header = Row::new(["Session", "Worker", "State", "Caller/WS", "T", "X", "Idle", "Cwd"])
        .style(
            Style::default()
                .fg(Color::White)
                .add_modifier(Modifier::BOLD),
        );

    let rows: Vec<Row> = app
        .sessions
        .iter()
        .map(|s| {
            let (st_label, st_color) = match s.state {
                SessionState::Active => ("active", Color::Green),
                SessionState::Suspended => ("susp", Color::Yellow),
                SessionState::Purged => ("purged", Color::DarkGray),
            };
            let caller_ws = extract_workspace_name(&s.workspace_dir)
                .or_else(|| s.caller_id.as_deref().map(|c| trunc_chars(c, 12)))
                .unwrap_or_else(|| "-".into());
            let idle = if s.state == SessionState::Active && s.idle_lock_ttl_s > 0 {
                format!(
                    "{}/{}",
                    fmt_short_secs(s.idle_seconds),
                    fmt_short_secs(s.idle_lock_ttl_s)
                )
            } else {
                fmt_short_secs(s.idle_seconds)
            };
            let tasks_style = if s.active_tasks > 0 {
                Style::default()
                    .fg(Color::Cyan)
                    .add_modifier(Modifier::BOLD)
            } else {
                Style::default().fg(Color::DarkGray)
            };
            let xfer_style = if s.active_transfers > 0 {
                Style::default()
                    .fg(Color::Magenta)
                    .add_modifier(Modifier::BOLD)
            } else {
                Style::default().fg(Color::DarkGray)
            };

            Row::new(vec![
                Cell::from(short_session_id(&s.session_id)),
                Cell::from(s.worker_id.clone()),
                Cell::from(st_label).style(Style::default().fg(st_color)),
                Cell::from(caller_ws),
                Cell::from(s.active_tasks.to_string()).style(tasks_style),
                Cell::from(s.active_transfers.to_string()).style(xfer_style),
                Cell::from(idle),
                Cell::from(tail_path(&s.cwd, 24)),
            ])
        })
        .collect();

    let widths = [
        Constraint::Length(13),
        Constraint::Length(12),
        Constraint::Length(7),
        Constraint::Length(13),
        Constraint::Length(2),
        Constraint::Length(2),
        Constraint::Length(9),
        Constraint::Min(12),
    ];

    let title = format!(" [2] Sessions ({}) ", app.sessions.len());
    let table = Table::new(rows, widths)
        .header(header)
        .block(
            Block::default()
                .title(title)
                .borders(Borders::ALL)
                .border_style(border_style),
        )
        .row_highlight_style(
            Style::default()
                .bg(if focused { Color::DarkGray } else { Color::Reset })
                .add_modifier(Modifier::BOLD),
        )
        .highlight_symbol(if focused { "▸ " } else { "  " });

    f.render_stateful_widget(table, area, &mut app.session_state);
}

fn draw_details(f: &mut Frame, app: &AppState, area: Rect) {
    let show_session = app.focus == FocusPane::Sessions && app.selected_session().is_some();

    let (title, lines) = if show_session {
        let s = app.selected_session().unwrap();
        let mut out = vec![
            Line::from(vec![
                Span::styled("Session: ", Style::default().fg(Color::DarkGray)),
                Span::styled(
                    &s.session_id,
                    Style::default().fg(Color::White).add_modifier(Modifier::BOLD),
                ),
                Span::raw(format!(
                    "   worker={}   state={:?}   epoch={}   caller={}",
                    s.worker_id,
                    s.state,
                    s.epoch,
                    s.caller_id.as_deref().unwrap_or("-")
                )),
            ]),
            Line::from(vec![
                Span::styled("Cwd: ", Style::default().fg(Color::DarkGray)),
                Span::raw(&s.cwd),
                Span::styled("   Repos: ", Style::default().fg(Color::DarkGray)),
                Span::raw(if s.synced_repos.is_empty() {
                    "-".to_string()
                } else {
                    s.synced_repos
                        .iter()
                        .map(|r| tail_path(r, 20))
                        .collect::<Vec<_>>()
                        .join(", ")
                }),
            ]),
        ];

        if let Some((ref tid_sid, ref tasks)) = app.session_tasks {
            if tid_sid == &s.session_id {
                if tasks.is_empty() {
                    out.push(Line::from(Span::styled(
                        "Tasks: (none)",
                        Style::default().fg(Color::DarkGray),
                    )));
                } else {
                    for t in tasks.iter().rev().take(3) {
                        let st_col = match t.status.as_str() {
                            "running" => Color::Cyan,
                            "completed" if t.exit_code == Some(0) => Color::Green,
                            _ => Color::Red,
                        };
                        let exit = t
                            .exit_code
                            .map(|c| format!(" exit={c}"))
                            .unwrap_or_default();
                        let one_line = t.command.lines().next().unwrap_or(&t.command).trim();
                        out.push(Line::from(vec![
                            Span::styled(format!(" {} ", t.task_id), Style::default().fg(Color::DarkGray)),
                            Span::styled(
                                format!("[{}{}] ", t.status, exit),
                                Style::default().fg(st_col).add_modifier(Modifier::BOLD),
                            ),
                            Span::raw(trunc_chars(one_line, 90)),
                        ]));
                    }
                }
            }
        } else if s.state == SessionState::Suspended {
            out.push(Line::from(Span::styled(
                "Session is suspended (lock released; warm workspace preserved for instant resume).",
                Style::default().fg(Color::Yellow),
            )));
        }

        (" Session Detail & Tasks ".to_string(), out)
    } else if let Some(w) = app.selected_worker() {
        let a = &w.traits.attributes;
        let hb_age = (Utc::now() - w.last_heartbeat_at).num_seconds().max(0);
        let os = a.get("os").map(String::as_str).unwrap_or("?");
        let arch = a.get("arch").map(String::as_str).unwrap_or("?");
        let host = a.get("hostname").map(String::as_str).unwrap_or("?");
        let kernel = a.get("kernel").map(String::as_str).unwrap_or("?");
        let ram = a.get("ram_gb").map(|s| format!("{s} GiB")).unwrap_or_else(|| "?".into());
        let cpu_name = a.get("cpu.name").map(String::as_str).unwrap_or("?");
        let cpu_cores = a.get("cpu.cores").map(String::as_str).unwrap_or("?");
        let cpu_threads = a.get("cpu.threads").map(String::as_str).unwrap_or("?");

        let mut out = vec![
            Line::from(vec![
                Span::styled(&w.worker_id, Style::default().fg(Color::White).add_modifier(Modifier::BOLD)),
                Span::raw(format!(
                    "  host={host}  {os}/{arch}  kernel={kernel}  RAM={ram}  epoch={}  hb={hb_age}s ago",
                    w.epoch
                )),
            ]),
            Line::from(vec![
                Span::styled("CPU: ", Style::default().fg(Color::DarkGray)),
                Span::raw(format!("{cpu_name} ({cpu_cores}c/{cpu_threads}t)")),
            ]),
        ];

        let gpu_count: usize = a
            .get("gpu.count")
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        if gpu_count > 0 {
            let mut gpu_parts = Vec::new();
            for i in 0..gpu_count.min(4) {
                let p = format!("gpu.{i}");
                let model = a.get(&format!("{p}.model")).map(String::as_str).unwrap_or("?");
                let uarch = a.get(&format!("{p}.uarch")).map(String::as_str).unwrap_or("?");
                let cu = a.get(&format!("{p}.cu")).map(|c| format!(" {c}CU")).unwrap_or_default();
                let vram = a.get(&format!("{p}.vram_gb")).map(|v| format!(" {v}G")).unwrap_or_default();
                let disp = if a.get(&format!("{p}.has_display")).map(String::as_str) == Some("true") {
                    " [disp]"
                } else {
                    ""
                };
                gpu_parts.push(format!("gpu.{i}: {uarch}/{model}{cu}{vram}{disp}"));
            }
            out.push(Line::from(vec![
                Span::styled("GPUs: ", Style::default().fg(Color::DarkGray)),
                Span::raw(gpu_parts.join("   |   ")),
            ]));
        }

        if !w.traits.tags.is_empty() {
            let tags: Vec<&str> = w.traits.tags.iter().map(String::as_str).collect();
            out.push(Line::from(vec![
                Span::styled("Tags: ", Style::default().fg(Color::DarkGray)),
                Span::styled(tags.join(", "), Style::default().fg(Color::DarkGray)),
            ]));
        }

        (" Worker Hardware & Traits ".to_string(), out)
    } else {
        (
            " Detail ".to_string(),
            vec![Line::from(Span::styled(
                "No workers connected.",
                Style::default().fg(Color::DarkGray),
            ))],
        )
    };

    let block = Block::default()
        .title(title)
        .borders(Borders::ALL)
        .border_style(Style::default().fg(Color::DarkGray));
    let para = Paragraph::new(lines)
        .block(block)
        .wrap(Wrap { trim: false });
    f.render_widget(para, area);
}

fn draw_events(f: &mut Frame, app: &mut AppState, area: Rect) {
    let focused = app.focus == FocusPane::Events;
    let border_style = if focused {
        Style::default().fg(Color::Cyan)
    } else {
        Style::default().fg(Color::DarkGray)
    };

    let inner_height = area.height.saturating_sub(2) as usize;
    let lines: Vec<Line> = if app.events_unsupported {
        vec![Line::from(Span::styled(
            " Hub predates /api/v1/events — rebuild and restart `outpost hub` to stream live activity.",
            Style::default().fg(Color::Yellow),
        ))]
    } else if app.events.is_empty() {
        vec![Line::from(Span::styled(
            " Listening for live Hub events (worker connects, sessions, commands, git syncs, transfers)…",
            Style::default().fg(Color::DarkGray),
        ))]
    } else {
        if app.event_follow {
            app.event_scroll = app.events.len().saturating_sub(inner_height.max(1));
        } else {
            let max_scroll = app.events.len().saturating_sub(inner_height.max(1));
            app.event_scroll = app.event_scroll.min(max_scroll);
        }

        app.events
            .iter()
            .skip(app.event_scroll)
            .take(inner_height.max(1))
            .map(|e| {
                let ts = e.timestamp.with_timezone(&Local).format("%H:%M:%S");
                let (lvl_str, lvl_col) = match e.level.as_str() {
                    "error" => ("ERR ", Color::Red),
                    "warn" => ("WARN", Color::Yellow),
                    _ => ("INFO", Color::Cyan),
                };
                let mut scope = String::new();
                if let Some(ref w) = e.worker_id {
                    scope.push_str(w);
                }
                if let Some(ref s) = e.session_id {
                    if !scope.is_empty() {
                        scope.push('/');
                    }
                    scope.push_str(&short_session_id(s));
                }
                let scope_text = if scope.is_empty() {
                    String::new()
                } else {
                    format!("[{scope}] ")
                };

                Line::from(vec![
                    Span::styled(format!(" {ts} "), Style::default().fg(Color::DarkGray)),
                    Span::styled(
                        format!("{lvl_str} "),
                        Style::default().fg(lvl_col).add_modifier(Modifier::BOLD),
                    ),
                    Span::styled(scope_text, Style::default().fg(Color::Blue)),
                    Span::raw(&e.message),
                ])
            })
            .collect()
    };

    let follow_tag = if app.event_follow { "live" } else { "paused" };
    let title = format!(" [3] Events ({}, {follow_tag}) ", app.events.len());
    let block = Block::default()
        .title(title)
        .borders(Borders::ALL)
        .border_style(border_style);
    let para = Paragraph::new(lines).block(block);
    f.render_widget(para, area);
}

fn draw_footer(f: &mut Frame, app: &AppState, area: Rect) {
    let line = if let Some(ref sid) = app.confirm_purge {
        Line::from(vec![
            Span::styled(
                format!(" CONFIRM PURGE '{sid}'? This deletes the session workdir! [y/N] "),
                Style::default()
                    .fg(Color::White)
                    .bg(Color::Red)
                    .add_modifier(Modifier::BOLD),
            ),
        ])
    } else if let Some((msg, is_err)) = app.active_toast() {
        Line::from(Span::styled(
            format!(" {msg}"),
            Style::default()
                .fg(if is_err { Color::Red } else { Color::Green })
                .add_modifier(Modifier::BOLD),
        ))
    } else {
        Line::from(vec![
            Span::styled(" Tab/1-3", Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD)),
            Span::raw(":pane  "),
            Span::styled("↑↓/jk", Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD)),
            Span::raw(":move  "),
            Span::styled("s", Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
            Span::raw(":suspend  "),
            Span::styled("p", Style::default().fg(Color::Red).add_modifier(Modifier::BOLD)),
            Span::raw(":purge  "),
            Span::styled("r", Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD)),
            Span::raw(":refresh  "),
            Span::styled("q", Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD)),
            Span::raw(":quit"),
        ])
    };
    f.render_widget(Paragraph::new(line), area);
}

fn compact_hw_summary(traits: &Traits) -> String {
    let a = &traits.attributes;
    let cores = a.get("cpu.cores").map(String::as_str).unwrap_or("?");
    let uarch = a.get("cpu.uarch").map(String::as_str).unwrap_or("");
    let cpu = if uarch.is_empty() {
        format!("{cores}c")
    } else {
        format!("{cores}c {uarch}")
    };

    let gpu_count: usize = a
        .get("gpu.count")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    if gpu_count == 0 {
        return cpu;
    }

    let mut counts: Vec<(String, usize, Option<String>)> = Vec::new();
    for i in 0..gpu_count {
        let model = a
            .get(&format!("gpu.{i}.model"))
            .cloned()
            .unwrap_or_else(|| "gpu".into());
        let vram = a.get(&format!("gpu.{i}.vram_gb")).cloned();
        if let Some(entry) = counts.iter_mut().find(|(m, _, v)| *m == model && *v == vram) {
            entry.1 += 1;
        } else {
            counts.push((model, 1, vram));
        }
    }
    let gpu_str = counts
        .into_iter()
        .map(|(m, n, vram)| {
            let prefix = if n > 1 { format!("{n}×") } else { String::new() };
            let vsuf = vram.map(|v| format!(" {v}G")).unwrap_or_default();
            format!("{prefix}{m}{vsuf}")
        })
        .collect::<Vec<_>>()
        .join("+");

    format!("{cpu} · {gpu_str}")
}

fn short_session_id(sid: &str) -> String {
    if sid.len() > 12 {
        sid[..12].to_string()
    } else {
        sid.to_string()
    }
}

fn extract_workspace_name(workspace_dir: &str) -> Option<String> {
    let marker = "/workspaces/";
    let idx = workspace_dir.find(marker)?;
    let rest = &workspace_dir[idx + marker.len()..];
    let name = rest.split('/').next()?;
    if name.is_empty() {
        None
    } else {
        Some(trunc_chars(name, 12))
    }
}

fn tail_path(path: &str, max_chars: usize) -> String {
    let count = path.chars().count();
    if count <= max_chars {
        return path.to_string();
    }
    let tail: String = path.chars().skip(count.saturating_sub(max_chars.saturating_sub(1))).collect();
    format!("…{tail}")
}

fn trunc_chars(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        s.to_string()
    } else {
        let t: String = s.chars().take(max_chars.saturating_sub(1)).collect();
        format!("{t}…")
    }
}

fn fmt_duration(secs: u64) -> String {
    let d = secs / 86400;
    let h = (secs % 86400) / 3600;
    let m = (secs % 3600) / 60;
    let s = secs % 60;
    if d > 0 {
        format!("{d}d {h}h {m}m")
    } else if h > 0 {
        format!("{h}h {m}m {s}s")
    } else if m > 0 {
        format!("{m}m {s}s")
    } else {
        format!("{s}s")
    }
}

fn fmt_short_secs(secs: u64) -> String {
    if secs >= 3600 {
        format!("{}h", secs / 3600)
    } else if secs >= 60 {
        format!("{}m", secs / 60)
    } else {
        format!("{secs}s")
    }
}
