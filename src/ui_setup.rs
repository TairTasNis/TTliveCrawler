use crossterm::event::{KeyCode, KeyEvent, KeyModifiers, MouseButton, MouseEvent, MouseEventKind};
use ratatui::{
    layout::{Alignment, Constraint, Direction, Layout, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Clear, Paragraph, Wrap},
    Frame,
};

use crate::config::AppConfig;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetupField {
    Streamer,
    Proxy,
    Cookies,
    Cdn,
    SaveDir,
    AutoOpenFeed,
    ShowJoins,
    SpamBurstCount,
    SpamBurstWindow,
    SpamRepeat,
    AudiencePoll,
    StartBtn,
}

impl SetupField {
    const ALL: &'static [SetupField] = &[
        SetupField::Streamer,
        SetupField::Proxy,
        SetupField::Cookies,
        SetupField::Cdn,
        SetupField::SaveDir,
        SetupField::AutoOpenFeed,
        SetupField::ShowJoins,
        SetupField::SpamBurstCount,
        SetupField::SpamBurstWindow,
        SetupField::SpamRepeat,
        SetupField::AudiencePoll,
        SetupField::StartBtn,
    ];

    fn next(self) -> Self {
        let idx = Self::ALL.iter().position(|&f| f == self).unwrap_or(0);
        Self::ALL[(idx + 1) % Self::ALL.len()]
    }

    fn prev(self) -> Self {
        let idx = Self::ALL.iter().position(|&f| f == self).unwrap_or(0);
        Self::ALL[(idx + Self::ALL.len() - 1) % Self::ALL.len()]
    }
}

pub enum SetupAction {
    None,
    Start,
    Quit,
}

pub struct SetupState {
    pub cfg: AppConfig,
    pub active: SetupField,
    pub error_msg: Option<String>,
    pub burst_buf: String,
    pub window_buf: String,
    pub repeat_buf: String,
    pub audience_buf: String,
    pub field_rects: Vec<(SetupField, Rect)>,
}

impl SetupState {
    pub fn new(cfg: AppConfig) -> Self {
        Self {
            burst_buf: cfg.spam_burst_count.to_string(),
            window_buf: cfg.spam_burst_window_secs.to_string(),
            repeat_buf: cfg.spam_repeat_threshold.to_string(),
            audience_buf: cfg.audience_poll_secs.to_string(),
            cfg,
            active: SetupField::Streamer,
            error_msg: None,
            field_rects: Vec::new(),
        }
    }

    pub fn handle_mouse(&mut self, mouse: MouseEvent) -> SetupAction {
        let pos = (mouse.column, mouse.row);
        match mouse.kind {
            MouseEventKind::ScrollDown => {
                self.active = self.active.next();
                self.error_msg = None;
            }
            MouseEventKind::ScrollUp => {
                self.active = self.active.prev();
                self.error_msg = None;
            }
            MouseEventKind::Down(MouseButton::Left) => {
                for &(field, rect) in &self.field_rects {
                    if rect_contains(rect, pos.0, pos.1) {
                        self.active = field;
                        self.error_msg = None;
                        match field {
                            SetupField::Cdn => self.cfg.cdn = self.cfg.cdn.next(),
                            SetupField::AutoOpenFeed => self.cfg.auto_open_feed = !self.cfg.auto_open_feed,
                            SetupField::ShowJoins => self.cfg.show_joins_in_feed = !self.cfg.show_joins_in_feed,
                            SetupField::StartBtn => return self.try_start(),
                            _ => {}
                        }
                        break;
                    }
                }
            }
            _ => {}
        }
        SetupAction::None
    }

    pub fn handle_key(&mut self, key: KeyEvent) -> SetupAction {
        if key.modifiers.contains(KeyModifiers::CONTROL) && key.code == KeyCode::Char('c') {
            return SetupAction::Quit;
        }

        match key.code {
            KeyCode::Esc => return SetupAction::Quit,
            KeyCode::Down | KeyCode::Tab => {
                self.active = self.active.next();
                self.error_msg = None;
            }
            KeyCode::Up | KeyCode::BackTab => {
                self.active = self.active.prev();
                self.error_msg = None;
            }
            KeyCode::Enter => {
                if self.active == SetupField::Cdn {
                    self.cfg.cdn = self.cfg.cdn.next();
                } else if self.active == SetupField::AutoOpenFeed {
                    self.cfg.auto_open_feed = !self.cfg.auto_open_feed;
                } else if self.active == SetupField::ShowJoins {
                    self.cfg.show_joins_in_feed = !self.cfg.show_joins_in_feed;
                } else {
                    return self.try_start();
                }
            }
            KeyCode::Char(' ') => match self.active {
                SetupField::Cdn => self.cfg.cdn = self.cfg.cdn.next(),
                SetupField::AutoOpenFeed => self.cfg.auto_open_feed = !self.cfg.auto_open_feed,
                SetupField::ShowJoins => self.cfg.show_joins_in_feed = !self.cfg.show_joins_in_feed,
                SetupField::StartBtn => return self.try_start(),
                _ => self.push_char(' '),
            },
            KeyCode::Left | KeyCode::Right => match self.active {
                SetupField::Cdn => self.cfg.cdn = self.cfg.cdn.next(),
                SetupField::AutoOpenFeed => self.cfg.auto_open_feed = !self.cfg.auto_open_feed,
                SetupField::ShowJoins => self.cfg.show_joins_in_feed = !self.cfg.show_joins_in_feed,
                _ => {}
            },
            KeyCode::Backspace => {
                self.pop_char();
            }
            KeyCode::Char(c) => {
                if c == 'q' && self.active == SetupField::StartBtn {
                    return SetupAction::Quit;
                }
                self.push_char(c);
            }
            _ => {}
        }
        SetupAction::None
    }

    fn push_char(&mut self, c: char) {
        self.error_msg = None;
        match self.active {
            SetupField::Streamer => {
                self.cfg.streamer.push(c);
            }
            SetupField::Proxy => self.cfg.proxy.push(c),
            SetupField::Cookies => self.cfg.cookies.push(c),
            SetupField::SaveDir => self.cfg.save_dir.push(c),
            SetupField::SpamBurstCount => {
                if c.is_ascii_digit() && self.burst_buf.len() < 4 {
                    self.burst_buf.push(c);
                }
            }
            SetupField::SpamBurstWindow => {
                if c.is_ascii_digit() && self.window_buf.len() < 4 {
                    self.window_buf.push(c);
                }
            }
            SetupField::SpamRepeat => {
                if c.is_ascii_digit() && self.repeat_buf.len() < 4 {
                    self.repeat_buf.push(c);
                }
            }
            SetupField::AudiencePoll => {
                if c.is_ascii_digit() && self.audience_buf.len() < 4 {
                    self.audience_buf.push(c);
                }
            }
            _ => {}
        }
    }

    fn pop_char(&mut self) {
        self.error_msg = None;
        match self.active {
            SetupField::Streamer => {
                self.cfg.streamer.pop();
            }
            SetupField::Proxy => {
                self.cfg.proxy.pop();
            }
            SetupField::Cookies => {
                self.cfg.cookies.pop();
            }
            SetupField::SaveDir => {
                self.cfg.save_dir.pop();
            }
            SetupField::SpamBurstCount => {
                self.burst_buf.pop();
            }
            SetupField::SpamBurstWindow => {
                self.window_buf.pop();
            }
            SetupField::SpamRepeat => {
                self.repeat_buf.pop();
            }
            SetupField::AudiencePoll => {
                self.audience_buf.pop();
            }
            _ => {}
        }
    }

    fn try_start(&mut self) -> SetupAction {
        let list = self.cfg.parse_streamers_list();
        if list.is_empty() {
            self.error_msg = Some("Укажите @username стримера (можно несколько через запятую)".to_string());
            self.active = SetupField::Streamer;
            return SetupAction::None;
        }
        self.cfg.streamer = list.join(", ");
        if self.cfg.save_dir.trim().is_empty() {
            self.cfg.save_dir = "data".to_string();
        }
        self.cfg.spam_burst_count = self.burst_buf.parse().unwrap_or(5).max(2);
        self.cfg.spam_burst_window_secs = self.window_buf.parse().unwrap_or(10).max(1);
        self.cfg.spam_repeat_threshold = self.repeat_buf.parse().unwrap_or(3).max(2);
        self.cfg.audience_poll_secs = self.audience_buf.parse().unwrap_or(30);
        self.cfg.save();
        SetupAction::Start
    }
}

fn rect_contains(r: Rect, x: u16, y: u16) -> bool {
    x >= r.x && x < r.x.saturating_add(r.width) && y >= r.y && y < r.y.saturating_add(r.height)
}

pub fn render_setup(f: &mut Frame, state: &mut SetupState) {
    state.field_rects.clear();
    let area = f.area();
    f.render_widget(Clear, area);

    let bg = Block::default().style(Style::default().bg(Color::Rgb(14, 16, 22)));
    f.render_widget(bg, area);

    let width = area.width.clamp(56, 86);
    let height = area.height.clamp(24, 34);
    let x = area.x + area.width.saturating_sub(width) / 2;
    let y = area.y + area.height.saturating_sub(height) / 2;
    let panel = Rect::new(x, y, width, height);

    let outer = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(Color::Cyan))
        .title(Span::styled(
            " TikTok LIVE Collector — Настройка подключения ",
            Style::default()
                .fg(Color::Cyan)
                .add_modifier(Modifier::BOLD),
        ))
        .style(Style::default().bg(Color::Rgb(18, 22, 30)).fg(Color::White));
    let inner = outer.inner(panel);
    f.render_widget(outer, panel);

    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .margin(1)
        .constraints([
            Constraint::Length(3), // banner
            Constraint::Length(3), // streamer
            Constraint::Length(3), // proxy
            Constraint::Length(3), // cookies
            Constraint::Length(3), // row: cdn + savedir
            Constraint::Length(2), // row: toggles
            Constraint::Length(3), // row: spam settings + audience poll
            Constraint::Length(2), // error / info
            Constraint::Length(3), // start button
            Constraint::Min(1),    // hints
        ])
        .split(inner);

    let intro = Paragraph::new(vec![
        Line::from(vec![
            Span::styled("Сбор сообщений, подарков (точные монеты), зрителей и антиспам-аналитика", Style::default().fg(Color::Gray)),
        ]),
        Line::from(vec![
            Span::styled("Без API-ключей  •  JSONL + SQLite  •  Авто-открытие 2-й консоли ленты", Style::default().fg(Color::Rgb(110, 175, 220))),
        ]),
    ])
    .alignment(Alignment::Center);
    f.render_widget(intro, chunks[0]);

    state.field_rects.push((SetupField::Streamer, chunks[1]));
    render_input_box(
        f,
        chunks[1],
        " @username стримера (можно несколько через запятую или пробел!) ",
        &state.cfg.streamer,
        state.active == SetupField::Streamer,
        "user1, user2, user3  (без ограничений по количеству)",
    );

    state.field_rects.push((SetupField::Proxy, chunks[2]));
    render_input_box(
        f,
        chunks[2],
        " Прокси (опционально) ",
        &state.cfg.proxy,
        state.active == SetupField::Proxy,
        "socks5://user:pass@127.0.0.1:1080 или http://...",
    );

    state.field_rects.push((SetupField::Cookies, chunks[3]));
    render_input_box(
        f,
        chunks[3],
        " Cookies для 18+ стримов (опционально) ",
        &state.cfg.cookies,
        state.active == SetupField::Cookies,
        "sessionid=...; sid_tt=...",
    );

    let row4 = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Length(22), Constraint::Min(20)])
        .split(chunks[4]);
    state.field_rects.push((SetupField::Cdn, row4[0]));
    render_toggle_box(
        f,
        row4[0],
        " Регион CDN ",
        state.cfg.cdn.label(),
        state.active == SetupField::Cdn,
    );
    state.field_rects.push((SetupField::SaveDir, row4[1]));
    render_input_box(
        f,
        row4[1],
        " Папка сохранения ",
        &state.cfg.save_dir,
        state.active == SetupField::SaveDir,
        "data",
    );

    let row5 = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(52), Constraint::Percentage(48)])
        .split(chunks[5]);
    state.field_rects.push((SetupField::AutoOpenFeed, row5[0]));
    render_bool_line(
        f,
        row5[0],
        "Открывать 2-ю консоль ленты",
        state.cfg.auto_open_feed,
        state.active == SetupField::AutoOpenFeed,
    );
    state.field_rects.push((SetupField::ShowJoins, row5[1]));
    render_bool_line(
        f,
        row5[1],
        "Показывать входы в ленте",
        state.cfg.show_joins_in_feed,
        state.active == SetupField::ShowJoins,
    );

    let row6 = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Percentage(25),
            Constraint::Percentage(25),
            Constraint::Percentage(25),
            Constraint::Percentage(25),
        ])
        .split(chunks[6]);
    state.field_rects.push((SetupField::SpamBurstCount, row6[0]));
    render_input_box(
        f,
        row6[0],
        " Спам: сообщ. ",
        &state.burst_buf,
        state.active == SetupField::SpamBurstCount,
        "5",
    );
    state.field_rects.push((SetupField::SpamBurstWindow, row6[1]));
    render_input_box(
        f,
        row6[1],
        " Окно (сек) ",
        &state.window_buf,
        state.active == SetupField::SpamBurstWindow,
        "10",
    );
    state.field_rects.push((SetupField::SpamRepeat, row6[2]));
    render_input_box(
        f,
        row6[2],
        " Повтор xN ",
        &state.repeat_buf,
        state.active == SetupField::SpamRepeat,
        "3",
    );
    state.field_rects.push((SetupField::AudiencePoll, row6[3]));
    render_input_box(
        f,
        row6[3],
        " Опрос ауд.(с) ",
        &state.audience_buf,
        state.active == SetupField::AudiencePoll,
        "30",
    );

    if let Some(err) = &state.error_msg {
        let p = Paragraph::new(Line::from(Span::styled(
            format!("⚠ {err}"),
            Style::default().fg(Color::LightRed).add_modifier(Modifier::BOLD),
        )))
        .alignment(Alignment::Center);
        f.render_widget(p, chunks[7]);
    } else {
        let p = Paragraph::new(Line::from(Span::styled(
            "Настройки автоматически сохраняются в collector_config.json",
            Style::default().fg(Color::DarkGray),
        )))
        .alignment(Alignment::Center);
        f.render_widget(p, chunks[7]);
    }

    let btn_style = if state.active == SetupField::StartBtn {
        Style::default()
            .bg(Color::Cyan)
            .fg(Color::Black)
            .add_modifier(Modifier::BOLD)
    } else {
        Style::default()
            .bg(Color::Rgb(30, 80, 100))
            .fg(Color::White)
            .add_modifier(Modifier::BOLD)
    };
    let btn = Paragraph::new(Line::from(Span::styled(
        "  ▶  ЗАПУСТИТЬ СБОР И ОТКРЫТЬ ЛЕНТУ (Enter)  ",
        btn_style,
    )))
    .alignment(Alignment::Center)
    .block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(if state.active == SetupField::StartBtn {
                Style::default().fg(Color::Yellow)
            } else {
                Style::default().fg(Color::DarkGray)
            }),
    );
    state.field_rects.push((SetupField::StartBtn, chunks[8]));
    f.render_widget(btn, chunks[8]);

    let help = Paragraph::new(Line::from(vec![
        Span::styled("Клик", Style::default().fg(Color::Cyan)),
        Span::raw(": выбрать/старт   "),
        Span::styled("↑/↓/Tab", Style::default().fg(Color::Yellow)),
        Span::raw(": поле   "),
        Span::styled("Space", Style::default().fg(Color::Yellow)),
        Span::raw(": перекл.   "),
        Span::styled("Enter", Style::default().fg(Color::Green)),
        Span::raw(": старт   "),
        Span::styled("Esc", Style::default().fg(Color::Red)),
        Span::raw(": выход"),
    ]))
    .alignment(Alignment::Center)
    .wrap(Wrap { trim: true });
    f.render_widget(help, chunks[9]);
}

fn render_input_box(
    f: &mut Frame,
    area: Rect,
    title: &str,
    value: &str,
    active: bool,
    placeholder: &str,
) {
    let border_color = if active { Color::Yellow } else { Color::Rgb(70, 80, 100) };
    let text = if value.is_empty() && !active {
        Line::from(Span::styled(placeholder, Style::default().fg(Color::DarkGray)))
    } else if active {
        Line::from(vec![
            Span::styled(value, Style::default().fg(Color::White).add_modifier(Modifier::BOLD)),
            Span::styled("▌", Style::default().fg(Color::Yellow)),
        ])
    } else {
        Line::from(Span::styled(value, Style::default().fg(Color::White)))
    };

    let p = Paragraph::new(text).block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(border_color))
            .title(Span::styled(
                title,
                Style::default().fg(if active { Color::Yellow } else { Color::Cyan }),
            )),
    );
    f.render_widget(p, area);
}

fn render_toggle_box(f: &mut Frame, area: Rect, title: &str, value: &str, active: bool) {
    let border_color = if active { Color::Yellow } else { Color::Rgb(70, 80, 100) };
    let p = Paragraph::new(Line::from(Span::styled(
        format!("◄  {value}  ►"),
        Style::default()
            .fg(Color::LightGreen)
            .add_modifier(Modifier::BOLD),
    )))
    .alignment(Alignment::Center)
    .block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(border_color))
            .title(Span::styled(
                title,
                Style::default().fg(if active { Color::Yellow } else { Color::Cyan }),
            )),
    );
    f.render_widget(p, area);
}

fn render_bool_line(f: &mut Frame, area: Rect, label: &str, val: bool, active: bool) {
    let mark = if val { "[✓]" } else { "[ ]" };
    let color = if val { Color::LightGreen } else { Color::Gray };
    let bg = if active { Color::Rgb(35, 45, 65) } else { Color::Reset };
    let p = Paragraph::new(Line::from(vec![
        Span::styled(
            format!(" {mark} "),
            Style::default().fg(color).add_modifier(Modifier::BOLD),
        ),
        Span::styled(
            label,
            Style::default().fg(if active { Color::Yellow } else { Color::White }),
        ),
    ]))
    .style(Style::default().bg(bg));
    f.render_widget(p, area);
}
