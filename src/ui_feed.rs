use std::collections::VecDeque;
use std::io;
use std::time::Duration;

use anyhow::Result;
use crossterm::{
    event::{
        self, DisableMouseCapture, EnableMouseCapture, Event, KeyCode, KeyEvent, KeyEventKind,
        KeyModifiers, MouseButton, MouseEvent, MouseEventKind,
    },
    execute,
    terminal::{disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen},
};
use ratatui::{
    backend::CrosstermBackend,
    layout::{Constraint, Direction, Layout, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Paragraph, Wrap},
    Frame, Terminal,
};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::mpsc;

use crate::models::{ConnectionState, FeedEvent, FeedHeader, FeedKind, IpcMessage};

const MAX_FEED_ITEMS: usize = 3000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FeedFilter {
    All,
    Chat,
    Gifts,
    Social,
    JoinsLikes,
    SpamOnly,
}

impl FeedFilter {
    fn label(self) -> &'static str {
        match self {
            FeedFilter::All => "ВСЕ",
            FeedFilter::Chat => "ЧАТ",
            FeedFilter::Gifts => "ПОДАРКИ",
            FeedFilter::Social => "СОЦ/SUB",
            FeedFilter::JoinsLikes => "ВХОДЫ/ЛАЙКИ",
            FeedFilter::SpamOnly => "ТОЛЬКО СПАМ",
        }
    }

    fn matches(self, ev: &FeedEvent) -> bool {
        match self {
            FeedFilter::All => true,
            FeedFilter::Chat => matches!(ev.kind, FeedKind::Chat | FeedKind::Emote | FeedKind::Question),
            FeedFilter::Gifts => matches!(ev.kind, FeedKind::GiftFinal | FeedKind::GiftCombo | FeedKind::Envelope),
            FeedFilter::Social => matches!(ev.kind, FeedKind::Follow | FeedKind::Share | FeedKind::Subscribe | FeedKind::Pin | FeedKind::Battle | FeedKind::Poll),
            FeedFilter::JoinsLikes => matches!(ev.kind, FeedKind::Join | FeedKind::Like),
            FeedFilter::SpamOnly => ev.is_spam || ev.is_duplicate,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FeedBtn {
    Filter(FeedFilter),
    Search,
    Pause,
    ToggleSpam,
    Clear,
    Quit,
}

fn rect_contains(r: Rect, x: u16, y: u16) -> bool {
    x >= r.x && x < r.x.saturating_add(r.width) && y >= r.y && y < r.y.saturating_add(r.height)
}

struct FeedState {
    streamer: String,
    header: Option<FeedHeader>,
    events: VecDeque<FeedEvent>,
    filter: FeedFilter,
    search: String,
    searching: bool,
    paused: bool,
    scroll_offset: usize,
    highlight_spam: bool,
    ipc_connected: bool,
    shutdown_received: bool,
    footer_rects: Vec<(FeedBtn, Rect)>,
}

impl FeedState {
    fn new(streamer: String) -> Self {
        Self {
            streamer,
            header: None,
            events: VecDeque::with_capacity(MAX_FEED_ITEMS),
            filter: FeedFilter::All,
            search: String::new(),
            searching: false,
            paused: false,
            scroll_offset: 0,
            highlight_spam: true,
            ipc_connected: false,
            shutdown_received: false,
            footer_rects: Vec::new(),
        }
    }

    fn handle_mouse(&mut self, mouse: MouseEvent) -> bool {
        let (mx, my) = (mouse.column, mouse.row);
        match mouse.kind {
            MouseEventKind::ScrollUp => {
                self.paused = true;
                self.scroll_offset = self.scroll_offset.saturating_add(3);
            }
            MouseEventKind::ScrollDown => {
                self.scroll_offset = self.scroll_offset.saturating_sub(3);
                if self.scroll_offset == 0 {
                    self.paused = false;
                }
            }
            MouseEventKind::Down(MouseButton::Left) => {
                for &(btn, r) in &self.footer_rects {
                    if rect_contains(r, mx, my) {
                        match btn {
                            FeedBtn::Filter(flt) => {
                                self.filter = flt;
                                self.scroll_offset = 0;
                                self.searching = false;
                            }
                            FeedBtn::Search => self.searching = true,
                            FeedBtn::Pause => {
                                self.paused = !self.paused;
                                if !self.paused {
                                    self.scroll_offset = 0;
                                }
                            }
                            FeedBtn::ToggleSpam => self.highlight_spam = !self.highlight_spam,
                            FeedBtn::Clear => {
                                self.events.clear();
                                self.scroll_offset = 0;
                            }
                            FeedBtn::Quit => return true,
                        }
                        break;
                    }
                }
            }
            _ => {}
        }
        false
    }

    fn push_event(&mut self, ev: FeedEvent) {
        if self.events.len() >= MAX_FEED_ITEMS {
            self.events.pop_front();
        }
        self.events.push_back(ev);
        if self.paused {
            self.scroll_offset = self.scroll_offset.saturating_add(1);
        }
    }

    fn handle_key(&mut self, key: KeyEvent) -> bool {
        if key.modifiers.contains(KeyModifiers::CONTROL) && key.code == KeyCode::Char('c') {
            return true;
        }
        if self.searching {
            match key.code {
                KeyCode::Esc | KeyCode::Enter => self.searching = false,
                KeyCode::Backspace => {
                    self.search.pop();
                }
                KeyCode::Char(c) => self.search.push(c),
                _ => {}
            }
            return false;
        }

        match key.code {
            KeyCode::Char('q') | KeyCode::Char('й') | KeyCode::Esc => return true,
            KeyCode::Char('1') => {
                self.filter = FeedFilter::All;
                self.scroll_offset = 0;
            }
            KeyCode::Char('2') => {
                self.filter = FeedFilter::Chat;
                self.scroll_offset = 0;
            }
            KeyCode::Char('3') => {
                self.filter = FeedFilter::Gifts;
                self.scroll_offset = 0;
            }
            KeyCode::Char('4') => {
                self.filter = FeedFilter::Social;
                self.scroll_offset = 0;
            }
            KeyCode::Char('5') => {
                self.filter = FeedFilter::JoinsLikes;
                self.scroll_offset = 0;
            }
            KeyCode::Char('6') => {
                self.filter = FeedFilter::SpamOnly;
                self.scroll_offset = 0;
            }
            KeyCode::Char('f') | KeyCode::Char('а') => self.searching = true,
            KeyCode::Char('p') | KeyCode::Char('з') | KeyCode::Char(' ') => {
                self.paused = !self.paused;
                if !self.paused {
                    self.scroll_offset = 0;
                }
            }
            KeyCode::Char('s') | KeyCode::Char('ы') => self.highlight_spam = !self.highlight_spam,
            KeyCode::Char('c') | KeyCode::Char('с') => {
                self.events.clear();
                self.scroll_offset = 0;
            }
            KeyCode::Up | KeyCode::Char('k') => {
                self.paused = true;
                self.scroll_offset = self.scroll_offset.saturating_add(1);
            }
            KeyCode::Down | KeyCode::Char('j') => {
                if self.scroll_offset > 0 {
                    self.scroll_offset -= 1;
                }
                if self.scroll_offset == 0 {
                    self.paused = false;
                }
            }
            KeyCode::PageUp => {
                self.paused = true;
                self.scroll_offset = self.scroll_offset.saturating_add(15);
            }
            KeyCode::PageDown => {
                self.scroll_offset = self.scroll_offset.saturating_sub(15);
                if self.scroll_offset == 0 {
                    self.paused = false;
                }
            }
            KeyCode::End => {
                self.scroll_offset = 0;
                self.paused = false;
            }
            _ => {}
        }
        false
    }
}

pub async fn run_feed_console(ipc_addr: String, streamer: String) -> Result<()> {
    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(
        stdout,
        EnterAlternateScreen,
        EnableMouseCapture,
        crossterm::terminal::SetTitle(format!("LIVE ЛЕНТА — @{streamer}"))
    )?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    let (tx, mut rx) = mpsc::channel::<IpcEvent>(1024);
    let addr_c = ipc_addr.clone();
    tokio::spawn(async move {
        match TcpStream::connect(&addr_c).await {
            Ok(stream) => {
                let _ = tx.send(IpcEvent::Connected).await;
                let mut reader = BufReader::new(stream).lines();
                while let Ok(Some(line)) = reader.next_line().await {
                    if let Ok(msg) = serde_json::from_str::<IpcMessage>(&line) {
                        if tx.send(IpcEvent::Message(msg)).await.is_err() {
                            break;
                        }
                    }
                }
                let _ = tx.send(IpcEvent::Disconnected).await;
            }
            Err(_) => {
                let _ = tx.send(IpcEvent::Disconnected).await;
            }
        }
    });

    let mut state = FeedState::new(streamer);
    let mut should_quit = false;

    while !should_quit {
        while let Ok(item) = rx.try_recv() {
            match item {
                IpcEvent::Connected => state.ipc_connected = true,
                IpcEvent::Disconnected => state.ipc_connected = false,
                IpcEvent::Message(msg) => match msg {
                    IpcMessage::Header(h) => state.header = Some(h),
                    IpcMessage::Event(e) => state.push_event(e),
                    IpcMessage::Backlog(list) => {
                        for e in list {
                            state.push_event(e);
                        }
                    }
                    IpcMessage::Shutdown => {
                        state.shutdown_received = true;
                        state.ipc_connected = false;
                    }
                },
            }
        }

        terminal.draw(|f| render_feed(f, &mut state))?;

        if event::poll(Duration::from_millis(40))? {
            match event::read()? {
                Event::Key(key) if key.kind == KeyEventKind::Press => {
                    should_quit = state.handle_key(key);
                }
                Event::Key(key)
                    if key.kind == KeyEventKind::Repeat
                        && matches!(
                            key.code,
                            KeyCode::Backspace
                                | KeyCode::Up
                                | KeyCode::Down
                                | KeyCode::PageUp
                                | KeyCode::PageDown
                                | KeyCode::Char('j')
                                | KeyCode::Char('k')
                        ) =>
                {
                    should_quit = state.handle_key(key);
                }
                Event::Mouse(mouse) => {
                    should_quit = state.handle_mouse(mouse);
                }
                _ => {}
            }
        }
    }

    disable_raw_mode()?;
    execute!(terminal.backend_mut(), LeaveAlternateScreen, DisableMouseCapture)?;
    terminal.show_cursor()?;
    Ok(())
}

enum IpcEvent {
    Connected,
    Disconnected,
    Message(IpcMessage),
}

fn render_feed(f: &mut Frame, state: &mut FeedState) {
    let area = f.area();
    f.render_widget(Block::default().style(Style::default().bg(Color::Rgb(10, 12, 18))), area);

    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3), // header
            Constraint::Min(5),    // live feed
            Constraint::Length(2), // footer
        ])
        .split(area);

    render_feed_header(f, chunks[0], state);
    render_feed_body(f, chunks[1], state);
    render_feed_footer(f, chunks[2], state);
}

fn render_feed_header(f: &mut Frame, area: Rect, state: &FeedState) {
    let hdr = state.header.as_ref();
    let (status_txt, status_col) = if state.shutdown_received {
        ("СЕССИЯ ЗАКРЫТА", Color::Gray)
    } else if !state.ipc_connected {
        ("НЕТ СВЯЗИ С КОНСОЛЬЮ 1", Color::LightRed)
    } else if let Some(h) = hdr {
        let c = match h.state {
            ConnectionState::Live => Color::LightGreen,
            ConnectionState::Connecting | ConnectionState::Reconnecting => Color::Yellow,
            ConnectionState::Ended => Color::Cyan,
            _ => Color::LightRed,
        };
        (h.state.label(), c)
    } else {
        ("ПОДКЛЮЧЕНИЕ", Color::Yellow)
    };

    let l1 = if let Some(h) = hdr {
        Line::from(vec![
            Span::styled(
                format!(" {status_txt} "),
                Style::default().fg(Color::Black).bg(status_col).add_modifier(Modifier::BOLD),
            ),
            Span::styled(
                format!("  @{} ", h.streamer),
                Style::default().fg(Color::White).add_modifier(Modifier::BOLD),
            ),
            Span::styled(
                format!("│ Зрителей: {} ", h.current_viewers),
                Style::default().fg(Color::Cyan),
            ),
            Span::styled(
                format!("│ Сообщ: {} ({:.1}/с) ", h.total_messages, h.msg_per_sec),
                Style::default().fg(Color::LightBlue),
            ),
            Span::styled(
                format!("│ Подарков: {} ({} монет) ", h.total_gifts, h.total_coins),
                Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD),
            ),
            Span::styled(
                format!("│ ♥ {}", h.total_likes),
                Style::default().fg(Color::LightMagenta),
            ),
        ])
    } else {
        Line::from(vec![
            Span::styled(
                format!(" {status_txt} "),
                Style::default().fg(Color::Black).bg(status_col).add_modifier(Modifier::BOLD),
            ),
            Span::styled(
                format!("  @{}  (ожидание событий...)", state.streamer),
                Style::default().fg(Color::White),
            ),
        ])
    };

    let l2 = Line::from(vec![
        Span::styled(" Фильтр: ", Style::default().fg(Color::DarkGray)),
        Span::styled(
            state.filter.label(),
            Style::default().fg(Color::LightGreen).add_modifier(Modifier::BOLD),
        ),
        Span::styled("   Поиск: ", Style::default().fg(Color::DarkGray)),
        Span::styled(
            if state.searching {
                format!("{}▌", state.search)
            } else if state.search.is_empty() {
                "нет".into()
            } else {
                state.search.clone()
            },
            Style::default().fg(if state.searching { Color::Yellow } else { Color::White }),
        ),
        Span::styled(
            if state.paused { "   [ПАУЗА]" } else { "   [АВТОПРОКРУТКА]" },
            Style::default()
                .fg(if state.paused { Color::Yellow } else { Color::LightGreen })
                .add_modifier(Modifier::BOLD),
        ),
        Span::styled(
            format!("   Событий в буфере: {}", state.events.len()),
            Style::default().fg(Color::DarkGray),
        ),
    ]);

    let p = Paragraph::new(vec![l1, l2]).block(
        Block::default()
            .borders(Borders::BOTTOM)
            .border_style(Style::default().fg(Color::Rgb(50, 65, 90))),
    );
    f.render_widget(p, area);
}

fn render_feed_body(f: &mut Frame, area: Rect, state: &FeedState) {
    let q = state.search.trim().to_lowercase();
    let filtered: Vec<&FeedEvent> = state
        .events
        .iter()
        .filter(|e| state.filter.matches(e))
        .filter(|e| {
            q.is_empty()
                || e.username.to_lowercase().contains(&q)
                || e.nickname.to_lowercase().contains(&q)
                || e.text.to_lowercase().contains(&q)
                || e.gift_name.to_lowercase().contains(&q)
        })
        .collect();

    let visible_height = area.height.saturating_sub(2) as usize;
    let total = filtered.len();
    let end = total.saturating_sub(state.scroll_offset.min(total));
    let start = end.saturating_sub(visible_height.max(1));

    let mut lines = Vec::with_capacity(end - start);
    for ev in &filtered[start..end] {
        lines.push(format_feed_line(ev, state.highlight_spam));
    }

    let p = Paragraph::new(lines)
        .wrap(Wrap { trim: false })
        .block(
            Block::default()
                .borders(Borders::LEFT | Borders::RIGHT)
                .border_style(Style::default().fg(Color::Rgb(35, 42, 60))),
        );
    f.render_widget(p, area);
}

fn format_feed_line(ev: &FeedEvent, highlight_spam: bool) -> Line<'static> {
    let t = Span::styled(
        format!("[{}] ", ev.time_str),
        Style::default().fg(Color::DarkGray),
    );

    let badge_span = if !ev.badges.is_empty() {
        Span::styled(
            format!("[{}] ", ev.badges),
            Style::default().fg(Color::Rgb(110, 190, 255)),
        )
    } else {
        Span::raw("")
    };

    match ev.kind {
        FeedKind::GiftFinal => Line::from(vec![
            t,
            Span::styled(
                " ★ ПОДАРОК ",
                Style::default()
                    .fg(Color::Black)
                    .bg(Color::Yellow)
                    .add_modifier(Modifier::BOLD),
            ),
            Span::raw(" "),
            badge_span,
            Span::styled(
                format!("{} ", ev.username),
                Style::default()
                    .fg(Color::LightYellow)
                    .add_modifier(Modifier::BOLD),
            ),
            Span::styled(
                ev.text.clone(),
                Style::default()
                    .fg(Color::Yellow)
                    .add_modifier(Modifier::BOLD),
            ),
        ]),
        FeedKind::GiftCombo => Line::from(vec![
            t,
            Span::styled(
                " ✦ КОМБО ",
                Style::default()
                    .fg(Color::Black)
                    .bg(Color::Rgb(215, 160, 40)),
            ),
            Span::raw(" "),
            Span::styled(
                format!("{} ", ev.username),
                Style::default().fg(Color::Yellow),
            ),
            Span::styled(ev.text.clone(), Style::default().fg(Color::Rgb(255, 210, 110))),
        ]),
        FeedKind::Envelope => Line::from(vec![
            t,
            Span::styled(
                " ◆ СУНДУК ",
                Style::default()
                    .fg(Color::Black)
                    .bg(Color::LightMagenta)
                    .add_modifier(Modifier::BOLD),
            ),
            Span::raw(" "),
            Span::styled(
                format!("{} ", ev.username),
                Style::default().fg(Color::LightMagenta).add_modifier(Modifier::BOLD),
            ),
            Span::styled(ev.text.clone(), Style::default().fg(Color::White).add_modifier(Modifier::BOLD)),
        ]),
        FeedKind::Follow => Line::from(vec![
            t,
            Span::styled(
                " +ПОДП ",
                Style::default().fg(Color::Black).bg(Color::LightGreen).add_modifier(Modifier::BOLD),
            ),
            Span::raw(" "),
            badge_span,
            Span::styled(format!("{} ", ev.username), Style::default().fg(Color::LightGreen).add_modifier(Modifier::BOLD)),
            Span::styled(ev.text.clone(), Style::default().fg(Color::White)),
        ]),
        FeedKind::Subscribe => Line::from(vec![
            t,
            Span::styled(
                " ★ SUB ",
                Style::default().fg(Color::Black).bg(Color::Cyan).add_modifier(Modifier::BOLD),
            ),
            Span::raw(" "),
            badge_span,
            Span::styled(format!("{} ", ev.username), Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD)),
            Span::styled(ev.text.clone(), Style::default().fg(Color::LightCyan).add_modifier(Modifier::BOLD)),
        ]),
        FeedKind::Share => Line::from(vec![
            t,
            Span::styled(" ↗ РЕПОСТ ", Style::default().fg(Color::Cyan)),
            badge_span,
            Span::styled(format!("{} ", ev.username), Style::default().fg(Color::Cyan)),
            Span::styled(ev.text.clone(), Style::default().fg(Color::Gray)),
        ]),
        FeedKind::Join => Line::from(vec![
            t,
            Span::styled(" → ", Style::default().fg(Color::Rgb(90, 120, 90))),
            Span::styled(format!("{} ", ev.username), Style::default().fg(Color::Rgb(130, 165, 130))),
            Span::styled(ev.text.clone(), Style::default().fg(Color::DarkGray)),
        ]),
        FeedKind::Like => Line::from(vec![
            t,
            Span::styled(" ♥ ", Style::default().fg(Color::LightMagenta)),
            Span::styled(format!("{} ", ev.username), Style::default().fg(Color::Magenta)),
            Span::styled(ev.text.clone(), Style::default().fg(Color::Gray)),
        ]),
        FeedKind::Question => Line::from(vec![
            t,
            Span::styled(" ? ВОПРОС ", Style::default().fg(Color::Black).bg(Color::LightCyan)),
            Span::raw(" "),
            badge_span,
            Span::styled(format!("{}: ", ev.username), Style::default().fg(Color::LightCyan).add_modifier(Modifier::BOLD)),
            Span::styled(ev.text.clone(), Style::default().fg(Color::White)),
        ]),
        FeedKind::Delete => Line::from(vec![
            t,
            Span::styled(" ✕ УДАЛ ", Style::default().fg(Color::LightRed).add_modifier(Modifier::BOLD)),
            Span::styled(ev.text.clone(), Style::default().fg(Color::Rgb(220, 120, 120))),
        ]),
        FeedKind::Pin | FeedKind::Battle | FeedKind::Poll => Line::from(vec![
            t,
            Span::styled(format!(" [{}] ", ev.username), Style::default().fg(Color::LightBlue).add_modifier(Modifier::BOLD)),
            Span::styled(ev.text.clone(), Style::default().fg(Color::White)),
        ]),
        FeedKind::System | FeedKind::Caption => Line::from(vec![
            t,
            Span::styled(format!("[{}] ", ev.username), Style::default().fg(Color::Yellow)),
            Span::styled(ev.text.clone(), Style::default().fg(Color::Gray)),
        ]),
        FeedKind::Chat | FeedKind::Emote | FeedKind::Other => {
            let mut spans = vec![t];
            if highlight_spam && ev.is_spam {
                spans.push(Span::styled(
                    " ⚠СПАМ ",
                    Style::default()
                        .fg(Color::White)
                        .bg(Color::Red)
                        .add_modifier(Modifier::BOLD),
                ));
                spans.push(Span::raw(" "));
            } else if highlight_spam && ev.is_duplicate {
                spans.push(Span::styled("[ДУБ] ", Style::default().fg(Color::Rgb(200, 130, 80))));
            }
            spans.push(badge_span);
            let name_col = if highlight_spam && ev.is_spam {
                Color::LightRed
            } else {
                Color::Cyan
            };
            spans.push(Span::styled(
                format!("{}", ev.username),
                Style::default().fg(name_col).add_modifier(Modifier::BOLD),
            ));
            if !ev.nickname.is_empty() && ev.nickname != ev.username.trim_start_matches('@') {
                spans.push(Span::styled(
                    format!(" ({})", ev.nickname),
                    Style::default().fg(Color::DarkGray),
                ));
            }
            spans.push(Span::styled(": ", Style::default().fg(Color::Gray)));
            spans.push(Span::styled(
                ev.text.clone(),
                Style::default().fg(if highlight_spam && ev.is_spam {
                    Color::Rgb(255, 190, 180)
                } else {
                    Color::White
                }),
            ));
            if highlight_spam && ev.is_spam && !ev.spam_reason.is_empty() {
                spans.push(Span::styled(
                    format!("  [{}]", ev.spam_reason),
                    Style::default().fg(Color::LightRed),
                ));
            }
            Line::from(spans)
        }
    }
}

fn render_feed_footer(f: &mut Frame, area: Rect, state: &mut FeedState) {
    state.footer_rects.clear();
    let mut spans = vec![Span::raw(" ")];
    let mut cur_x = area.x + 1;

    let spam_suffix = if state.highlight_spam { "(вкл)" } else { "(выкл)" };
    let items: Vec<(FeedBtn, &str, String, Color)> = vec![
        (FeedBtn::Filter(FeedFilter::All), "1", ":Все ".into(), Color::Yellow),
        (FeedBtn::Filter(FeedFilter::Chat), "2", ":Чат ".into(), Color::Yellow),
        (FeedBtn::Filter(FeedFilter::Gifts), "3", ":Подарки ".into(), Color::Yellow),
        (FeedBtn::Filter(FeedFilter::Social), "4", ":Соц ".into(), Color::Yellow),
        (FeedBtn::Filter(FeedFilter::JoinsLikes), "5", ":Входы ".into(), Color::Yellow),
        (FeedBtn::Filter(FeedFilter::SpamOnly), "6", ":Спам │ ".into(), Color::Yellow),
        (FeedBtn::Search, "f", ":поиск ".into(), Color::Cyan),
        (FeedBtn::Pause, "p", ":пауза ".into(), Color::Cyan),
        (FeedBtn::ToggleSpam, "s", format!(":спам{spam_suffix} "), Color::Cyan),
        (FeedBtn::Clear, "c", ":очист ".into(), Color::Cyan),
        (FeedBtn::Quit, "q", ":закрыть".into(), Color::LightRed),
    ];

    for (btn, key_lbl, desc, col) in items {
        let w = (unicode_width::UnicodeWidthStr::width(key_lbl)
            + unicode_width::UnicodeWidthStr::width(desc.as_str())) as u16;
        state.footer_rects.push((btn, Rect::new(cur_x, area.y, w, area.height)));
        cur_x = cur_x.saturating_add(w);
        spans.push(Span::styled(key_lbl, Style::default().fg(col).add_modifier(Modifier::BOLD)));
        spans.push(Span::raw(desc));
    }

    let p = Paragraph::new(Line::from(spans)).block(
        Block::default()
            .borders(Borders::TOP)
            .border_style(Style::default().fg(Color::Rgb(50, 65, 90))),
    );
    f.render_widget(p, area);
}
