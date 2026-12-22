mod collector;
mod config;
mod extract;
mod global_db;
mod ipc;
mod models;
mod stats;
mod storage;
mod ui_dashboard;
mod ui_feed;
mod ui_multi;
mod ui_setup;
mod ui_summary;

use std::io;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
use chrono::{Local, Utc};
use crossterm::{
    event::{self, DisableMouseCapture, EnableMouseCapture, Event, KeyCode, KeyEventKind, MouseButton, MouseEventKind},
    execute,
    terminal::{disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen},
};
use ratatui::{
    backend::CrosstermBackend,
    layout::{Constraint, Direction, Layout},
    Terminal,
};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::config::{parse_cli, parse_streamers, AppConfig, CliMode};
use crate::global_db::GlobalDbHandle;
use crate::ipc::{spawn_feed_console, IpcBroadcaster};
use crate::models::{DashboardSnapshot, StorageCmd};
use crate::stats::StatsEngine;
use crate::storage::StorageHandle;
use crate::ui_dashboard::{render_dashboard, DashAction, DashboardUiState};
use crate::ui_feed::run_feed_console;
use crate::ui_multi::{
    render_add_modal, render_all_streams, render_session_bar, MultiAction, MultiUiState,
    SessionBarItem,
};
use crate::ui_setup::{render_setup, SetupAction, SetupState};
use crate::ui_summary::{render_summary, SummaryAction, SummaryUiState};

fn install_panic_hook() {
    let orig = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let _ = disable_raw_mode();
        let _ = execute!(io::stdout(), LeaveAlternateScreen, DisableMouseCapture);
        orig(info);
    }));
}

struct StreamSession {
    streamer: String,
    stats: Arc<Mutex<StatsEngine>>,
    storage: StorageHandle,
    ipc: IpcBroadcaster,
    cancel_tx: watch::Sender<bool>,
    task: Option<JoinHandle<()>>,
    ui: DashboardUiState,
    stopped: bool,
    ended_at: Option<String>,
}

impl StreamSession {
    async fn start(
        cfg: &AppConfig,
        streamer: String,
        global: GlobalDbHandle,
        open_feed: bool,
    ) -> Result<Self> {
        let session_id = format!(
            "{}_{}",
            Local::now().format("%Y%m%d_%H%M%S"),
            &Uuid::new_v4().to_string()[..6]
        );
        let session_dir = cfg.session_dir(&streamer);
        let storage = StorageHandle::start(session_dir, session_id.clone(), global)?;
        storage.send(StorageCmd::InitSession {
            session_id: session_id.clone(),
            streamer: streamer.clone(),
            started_at: Local::now().format("%Y-%m-%d %H:%M:%S").to_string(),
            started_at_ms: Utc::now().timestamp_millis(),
        });

        let ipc = IpcBroadcaster::bind().await?;
        let stats = Arc::new(Mutex::new(StatsEngine::new(
            streamer.clone(),
            session_id.clone(),
            cfg,
        )));

        if open_feed {
            if let Err(e) = spawn_feed_console(&ipc.addr, &streamer) {
                stats
                    .lock()
                    .unwrap()
                    .push_log(format!("Не удалось открыть 2-ю консоль: {e}"));
            } else {
                stats
                    .lock()
                    .unwrap()
                    .push_log("Открыта 2-я консоль с живой лентой событий");
            }
        }

        let mut single_cfg = cfg.clone();
        single_cfg.streamer = streamer.clone();
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let task = tokio::spawn(collector::run_collector(
            single_cfg,
            session_id,
            stats.clone(),
            storage.clone(),
            ipc.clone(),
            cancel_rx,
        ));

        Ok(Self {
            streamer,
            stats,
            storage,
            ipc,
            cancel_tx,
            task: Some(task),
            ui: DashboardUiState::default(),
            stopped: false,
            ended_at: None,
        })
    }

    fn snapshot(&self) -> DashboardSnapshot {
        let mut st = self.stats.lock().unwrap();
        st.snapshot(
            self.ipc.addr.clone(),
            self.ipc.client_count(),
            self.storage.metrics(),
        )
    }

    async fn stop(&mut self) {
        if self.stopped {
            return;
        }
        self.stopped = true;
        self.ended_at = Some(Local::now().format("%Y-%m-%d %H:%M:%S").to_string());
        let _ = self.cancel_tx.send(true);
        if let Some(t) = self.task.take() {
            let _ = tokio::time::timeout(Duration::from_secs(3), t).await;
        }
        self.storage.flush_now().await;
    }

    async fn shutdown(mut self) {
        self.stop().await;
        self.ipc.send_shutdown();
        self.storage.shutdown().await;
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    install_panic_hook();

    match parse_cli() {
        CliMode::Feed { ipc_addr, streamer } => run_feed_console(ipc_addr, streamer).await,
        CliMode::Main { preset_streamer } => run_main_app(preset_streamer).await,
    }
}

async fn run_main_app(preset_streamer: Option<String>) -> Result<()> {
    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(
        stdout,
        EnterAlternateScreen,
        EnableMouseCapture,
        crossterm::terminal::SetTitle("TikTok LIVE Collector — Мульти-стрим Аналитика")
    )?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    let mut cfg = AppConfig::load();
    if let Some(p) = preset_streamer {
        cfg.streamer = p;
    }

    loop {
        // Phase 1: Setup screen (supports comma/space-separated list of unlimited streamers)
        let mut setup = SetupState::new(cfg.clone());
        let start = loop {
            terminal.draw(|f| render_setup(f, &mut setup))?;
            if event::poll(Duration::from_millis(40))? {
                match event::read()? {
                    Event::Key(key)
                        if key.kind == KeyEventKind::Press
                            || (key.kind == KeyEventKind::Repeat
                                && matches!(
                                    key.code,
                                    KeyCode::Backspace | KeyCode::Up | KeyCode::Down | KeyCode::Left | KeyCode::Right
                                )) =>
                    {
                        match setup.handle_key(key) {
                            SetupAction::Start => break true,
                            SetupAction::Quit => break false,
                            SetupAction::None => {}
                        }
                    }
                    Event::Mouse(mouse) => match setup.handle_mouse(mouse) {
                        SetupAction::Start => break true,
                        SetupAction::Quit => break false,
                        SetupAction::None => {}
                    },
                    _ => {}
                }
            }
        };

        if !start {
            break;
        }

        cfg = setup.cfg;
        let streamers = cfg.parse_streamers_list();
        let data_root = PathBuf::from(&cfg.save_dir);
        let global_db = GlobalDbHandle::start(data_root)?;

        // Start all requested streamers concurrently!
        // Auto-open separate feed windows when <= 3 streamers to avoid window flood.
        let auto_open_each = cfg.auto_open_feed && streamers.len() <= 3;
        let mut sessions: Vec<StreamSession> = Vec::new();
        for sname in streamers {
            if let Ok(sess) = StreamSession::start(&cfg, sname, global_db.clone(), auto_open_each).await {
                sessions.push(sess);
            }
        }
        if sessions.is_empty() {
            global_db.shutdown().await;
            continue;
        }

        let mut selected: usize = 0;
        let mut view_all: bool = sessions.len() > 1;
        let mut multi_ui = MultiUiState::default();
        let mut back_to_setup = false;
        let mut summary_idx: Option<usize> = None;

        // Phase 2: Multi-stream live dashboard
        loop {
            if let Some(si) = summary_idx {
                let ended = sessions[si]
                    .ended_at
                    .clone()
                    .unwrap_or_else(|| Local::now().format("%Y-%m-%d %H:%M:%S").to_string());
                let others_alive = sessions.iter().enumerate().any(|(i, s)| i != si && !s.stopped);
                let mut sum_ui = SummaryUiState::new(ended, others_alive);
                let mut quit_app = false;
                let mut go_setup = false;

                loop {
                    let final_snap = sessions[si].snapshot();
                    terminal.draw(|f| render_summary(f, &final_snap, &mut sum_ui))?;
                    if event::poll(Duration::from_millis(80))? {
                        let action = match event::read()? {
                            Event::Key(key) if key.kind == KeyEventKind::Press => {
                                sum_ui.handle_key(key)
                            }
                            Event::Mouse(mouse) => sum_ui.handle_mouse(mouse),
                            _ => SummaryAction::None,
                        };
                        match action {
                            SummaryAction::None => {}
                            SummaryAction::ExportCsv => match sessions[si].storage.export_csv().await {
                                Ok(path) => sum_ui.toast = Some(format!("CSV экспортирован: {path}")),
                                Err(e) => sum_ui.toast = Some(format!("Ошибка CSV: {e}")),
                            },
                            SummaryAction::OpenFolder => {
                                let folder = final_snap.storage.data_root_dir.clone();
                                #[cfg(windows)]
                                {
                                    let _ = std::process::Command::new("explorer.exe")
                                        .arg(&folder)
                                        .spawn();
                                }
                                sum_ui.toast = Some(format!("Открыта папка: {folder}"));
                            }
                            SummaryAction::BackToStreams => {
                                summary_idx = None;
                                view_all = true;
                                break;
                            }
                            SummaryAction::NewStreamer => {
                                if others_alive {
                                    summary_idx = None;
                                    view_all = true;
                                    multi_ui.open_add();
                                } else {
                                    go_setup = true;
                                }
                                break;
                            }
                            SummaryAction::Quit => {
                                quit_app = true;
                                break;
                            }
                        }
                    }
                }
                if quit_app {
                    break;
                }
                if go_setup {
                    back_to_setup = true;
                    break;
                }
                continue;
            }

            // Build snapshots for top session bar + active view
            let snaps: Vec<DashboardSnapshot> = sessions.iter().map(|s| s.snapshot()).collect();
            let stopped_flags: Vec<bool> = sessions.iter().map(|s| s.stopped).collect();
            let bar_items: Vec<SessionBarItem> = snaps
                .iter()
                .zip(stopped_flags.iter())
                .enumerate()
                .map(|(i, (s, &st))| SessionBarItem {
                    index: i,
                    streamer: s.streamer.clone(),
                    state: s.state,
                    viewers: s.current_viewers,
                    coins: s.total_coins,
                    messages: s.total_messages,
                    stopped: st,
                })
                .collect();

            if selected >= sessions.len() {
                selected = sessions.len() - 1;
            }

            let title = if view_all {
                format!("TikTok LIVE Collector — Все стримеры ({})", sessions.len())
            } else {
                format!(
                    "TikTok LIVE Collector — @{} ({}/{})",
                    sessions[selected].streamer,
                    selected + 1,
                    sessions.len()
                )
            };
            let _ = execute!(terminal.backend_mut(), crossterm::terminal::SetTitle(title));

            terminal.draw(|f| {
                let outer = Layout::default()
                    .direction(Direction::Vertical)
                    .constraints([Constraint::Length(1), Constraint::Min(8)])
                    .split(f.area());
                render_session_bar(f, outer[0], &bar_items, selected, view_all, &mut multi_ui);
                if view_all {
                    render_all_streams(f, outer[1], &snaps, &stopped_flags, &mut multi_ui);
                } else {
                    render_dashboard(f, outer[1], &snaps[selected], &mut sessions[selected].ui);
                }
                if multi_ui.add_modal_open {
                    render_add_modal(f, &multi_ui);
                }
            })?;

            if !event::poll(Duration::from_millis(80))? {
                continue;
            }

            let ev = event::read()?;

            // Modal quick-add has priority
            if multi_ui.add_modal_open {
                if let Event::Key(key) = ev {
                    if key.kind == KeyEventKind::Press
                        || (key.kind == KeyEventKind::Repeat && key.code == KeyCode::Backspace)
                    {
                        if let MultiAction::AddSubmit(raw) = multi_ui.handle_add_key(key) {
                            let names = parse_streamers(&raw);
                            let mut added = 0usize;
                            for name in names {
                                if sessions.iter().any(|s| s.streamer.eq_ignore_ascii_case(&name) && !s.stopped) {
                                    continue;
                                }
                                if let Ok(sess) = StreamSession::start(
                                    &cfg,
                                    name,
                                    global_db.clone(),
                                    cfg.auto_open_feed && sessions.len() < 4,
                                )
                                .await
                                {
                                    sessions.push(sess);
                                    selected = sessions.len() - 1;
                                    view_all = false;
                                    added += 1;
                                }
                            }
                            if added > 0 {
                                multi_ui.set_toast(format!("Добавлено стримеров: {added}"));
                            } else {
                                multi_ui.set_toast("Все указанные стримеры уже запущены");
                            }
                        }
                    }
                }
                continue;
            }

            // Global bar click & switcher hotkeys work in BOTH views
            if let Event::Mouse(mouse) = &ev {
                if let MouseEventKind::Down(MouseButton::Left) = mouse.kind {
                    if let Some(bar_act) = multi_ui.handle_bar_click(mouse.column, mouse.row) {
                        match bar_act {
                            MultiAction::Select(idx) if idx < sessions.len() => {
                                selected = idx;
                                view_all = false;
                            }
                            MultiAction::ShowAll => view_all = true,
                            _ => {}
                        }
                        continue;
                    }
                }
            }

            if let Event::Key(key) = &ev {
                if key.kind == KeyEventKind::Press {
                    match key.code {
                        KeyCode::Char('0') => {
                            view_all = true;
                            continue;
                        }
                        KeyCode::Char('[') => {
                            if !sessions.is_empty() {
                                selected = if selected == 0 {
                                    sessions.len() - 1
                                } else {
                                    selected - 1
                                };
                                view_all = false;
                            }
                            continue;
                        }
                        KeyCode::Char(']') => {
                            if !sessions.is_empty() {
                                selected = (selected + 1) % sessions.len();
                                view_all = false;
                            }
                            continue;
                        }
                        KeyCode::Char('a') | KeyCode::Char('ф') | KeyCode::Char('+')
                            if !(!view_all && sessions[selected].ui.filtering_viewers) =>
                        {
                            multi_ui.open_add();
                            continue;
                        }
                        _ => {}
                    }
                }
            }

            if view_all {
                let mact = match ev {
                    Event::Key(key)
                        if key.kind == KeyEventKind::Press
                            || (key.kind == KeyEventKind::Repeat
                                && matches!(key.code, KeyCode::Up | KeyCode::Down | KeyCode::Char('j') | KeyCode::Char('k'))) =>
                    {
                        multi_ui.handle_all_key(key, sessions.len())
                    }
                    Event::Mouse(mouse) => multi_ui.handle_all_mouse(mouse, sessions.len()),
                    _ => MultiAction::None,
                };
                match mact {
                    MultiAction::Select(idx) if idx < sessions.len() => {
                        selected = idx;
                        view_all = false;
                    }
                    MultiAction::OpenFeed => {
                        let idx = multi_ui.all_sel.min(sessions.len() - 1);
                        let s = &sessions[idx];
                        match spawn_feed_console(&s.ipc.addr, &s.streamer) {
                            Ok(()) => multi_ui.set_toast(format!("Открыта лента @{}", s.streamer)),
                            Err(e) => multi_ui.set_toast(format!("Ошибка ленты: {e}")),
                        }
                    }
                    MultiAction::ExportCsv => {
                        let idx = multi_ui.all_sel.min(sessions.len() - 1);
                        match sessions[idx].storage.export_csv().await {
                            Ok(p) => multi_ui.set_toast(format!("CSV: {p}")),
                            Err(e) => multi_ui.set_toast(format!("Ошибка CSV: {e}")),
                        }
                    }
                    MultiAction::StopSelected => {
                        let idx = multi_ui.all_sel.min(sessions.len() - 1);
                        sessions[idx].stop().await;
                        global_db.flush().await;
                        summary_idx = Some(idx);
                    }
                    MultiAction::StopAll => {
                        for s in sessions.iter_mut() {
                            s.stop().await;
                        }
                        global_db.flush().await;
                        summary_idx = Some(multi_ui.all_sel.min(sessions.len() - 1));
                    }
                    MultiAction::Quit => break,
                    _ => {}
                }
            } else {
                let dact = match ev {
                    Event::Key(key)
                        if key.kind == KeyEventKind::Press
                            || (key.kind == KeyEventKind::Repeat
                                && matches!(
                                    key.code,
                                    KeyCode::Backspace | KeyCode::Up | KeyCode::Down | KeyCode::Char('j') | KeyCode::Char('k')
                                )) =>
                    {
                        sessions[selected].ui.handle_key(key)
                    }
                    Event::Mouse(mouse) => sessions[selected].ui.handle_mouse(mouse),
                    _ => DashAction::None,
                };
                match dact {
                    DashAction::None => {}
                    DashAction::OpenFeed => {
                        let s = &sessions[selected];
                        match spawn_feed_console(&s.ipc.addr, &s.streamer) {
                            Ok(()) => sessions[selected].ui.set_toast("Открыта 2-я консоль ленты"),
                            Err(e) => sessions[selected].ui.set_toast(format!("Ошибка открытия: {e}")),
                        }
                    }
                    DashAction::ExportCsv => match sessions[selected].storage.export_csv().await {
                        Ok(path) => sessions[selected].ui.set_toast(format!("CSV сохранён: {path}")),
                        Err(e) => sessions[selected].ui.set_toast(format!("Ошибка CSV: {e}")),
                    },
                    DashAction::Stop => {
                        sessions[selected].stop().await;
                        global_db.flush().await;
                        summary_idx = Some(selected);
                    }
                    DashAction::ChangeStreamer => {
                        multi_ui.open_add();
                    }
                    DashAction::Quit => break,
                }
            }
        }

        for sess in sessions {
            sess.shutdown().await;
        }
        global_db.shutdown().await;

        if !back_to_setup {
            break;
        }
    }

    disable_raw_mode()?;
    execute!(terminal.backend_mut(), LeaveAlternateScreen, DisableMouseCapture)?;
    terminal.show_cursor()?;
    Ok(())
}
