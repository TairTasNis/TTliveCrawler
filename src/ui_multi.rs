use crossterm::event::{KeyCode, KeyEvent, KeyModifiers, MouseButton, MouseEvent, MouseEventKind};
use ratatui::{
    layout::{Alignment, Constraint, Direction, Layout, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Cell, Clear, Paragraph, Row, Table, TableState, Wrap},
    Frame,
};

use crate::models::{ConnectionState, DashboardSnapshot};
use crate::ui_dashboard::{format_bytes, format_uptime};

#[derive(Clone, Debug)]
pub struct SessionBarItem {
    pub index: usize,
    pub streamer: String,
    pub state: ConnectionState,
    pub viewers: i64,
    pub coins: i64,
    pub messages: u64,
    pub stopped: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MultiBarTarget {
    AddBtn,
    AllBtn,
    Session(usize),
}

pub enum MultiAction {
    None,
    Select(usize),
    ShowAll,
    OpenAdd,
    AddSubmit(String),
    AddCancel,
    OpenFeed,
    ExportCsv,
    StopSelected,
    StopAll,
    Quit,
}

pub struct MultiUiState {
    pub bar_rects: Vec<(MultiBarTarget, Rect)>,
    pub all_table_rect: Rect,
    pub all_sel: usize,
    pub add_modal_open: bool,
    pub add_input: String,
    pub add_error: Option<String>,
    pub toast: Option<(String, std::time::Instant)>,
}

impl Default for MultiUiState {
    fn default() -> Self {
        Self {
            bar_rects: Vec::new(),
            all_table_rect: Rect::default(),
            all_sel: 0,
            add_modal_open: false,
            add_input: String::new(),
            add_error: None,
            toast: None,
        }
    }
}

fn rect_contains(r: Rect, x: u16, y: u16) -> bool {
    x >= r.x && x < r.x.saturating_add(r.width) && y >= r.y && y < r.y.saturating_add(r.height)
}

impl MultiUiState {
    pub fn set_toast(&mut self, msg: impl Into<String>) {
        self.toast = Some((msg.into(), std::time::Instant::now()));
    }

    pub fn open_add(&mut self) {
        self.add_modal_open = true;
        self.add_input.clear();
        self.add_error = None;
    }

    pub fn handle_add_key(&mut self, key: KeyEvent) -> MultiAction {
        if key.modifiers.contains(KeyModifiers::CONTROL) && key.code == KeyCode::Char('c') {
            return MultiAction::AddCancel;
        }
        match key.code {
            KeyCode::Esc => {
                self.add_modal_open = false;
                self.add_error = None;
                MultiAction::AddCancel
            }
            KeyCode::Enter => {
                let raw = self.add_input.trim().to_string();
                if raw.is_empty() {
                    self.add_error = Some("Введите хотя бы один @username".into());
                    MultiAction::None
                } else {
                    self.add_modal_open = false;
                    self.add_error = None;
                    MultiAction::AddSubmit(raw)
                }
            }
            KeyCode::Backspace => {
                self.add_input.pop();
                self.add_error = None;
                MultiAction::None
            }
            KeyCode::Char(c) => {
                self.add_input.push(c);
                self.add_error = None;
                MultiAction::None
            }
            _ => MultiAction::None,
        }
    }

    pub fn handle_bar_click(&mut self, mx: u16, my: u16) -> Option<MultiAction> {
        for &(target, r) in &self.bar_rects {
            if rect_contains(r, mx, my) {
                return Some(match target {
                    MultiBarTarget::AddBtn => {
                        self.open_add();
                        MultiAction::OpenAdd
                    }
                    MultiBarTarget::AllBtn => MultiAction::ShowAll,
                    MultiBarTarget::Session(idx) => MultiAction::Select(idx),
                });
            }
        }
        None
    }

    pub fn handle_all_key(&mut self, key: KeyEvent, count: usize) -> MultiAction {
        if key.modifiers.contains(KeyModifiers::CONTROL) && key.code == KeyCode::Char('c') {
            return MultiAction::Quit;
        }
        match key.code {
            KeyCode::Char('q') | KeyCode::Char('й') => MultiAction::Quit,
            KeyCode::Char('a') | KeyCode::Char('ф') | KeyCode::Char('+') => {
                self.open_add();
                MultiAction::OpenAdd
            }
            KeyCode::Char('o') | KeyCode::Char('щ') => MultiAction::OpenFeed,
            KeyCode::Char('e') | KeyCode::Char('у') => MultiAction::ExportCsv,
            KeyCode::Char('x') | KeyCode::Char('ч') => {
                if key.modifiers.contains(KeyModifiers::SHIFT) {
                    MultiAction::StopAll
                } else {
                    MultiAction::StopSelected
                }
            }
            KeyCode::Char('X') | KeyCode::Char('Ч') => MultiAction::StopAll,
            KeyCode::Enter => {
                if count > 0 {
                    MultiAction::Select(self.all_sel.min(count - 1))
                } else {
                    MultiAction::None
                }
            }
            KeyCode::Down | KeyCode::Char('j') => {
                if count > 0 {
                    self.all_sel = (self.all_sel + 1).min(count - 1);
                }
                MultiAction::None
            }
            KeyCode::Up | KeyCode::Char('k') => {
                self.all_sel = self.all_sel.saturating_sub(1);
                MultiAction::None
            }
            _ => MultiAction::None,
        }
    }

    pub fn handle_all_mouse(&mut self, mouse: MouseEvent, count: usize) -> MultiAction {
        let (mx, my) = (mouse.column, mouse.row);
        match mouse.kind {
            MouseEventKind::ScrollDown if count > 0 => {
                self.all_sel = (self.all_sel + 1).min(count - 1);
            }
            MouseEventKind::ScrollUp => {
                self.all_sel = self.all_sel.saturating_sub(1);
            }
            MouseEventKind::Down(MouseButton::Left) => {
                if let Some(a) = self.handle_bar_click(mx, my) {
                    return a;
                }
                let data_top = self.all_table_rect.y.saturating_add(2);
                let data_bot = self
                    .all_table_rect
                    .y
                    .saturating_add(self.all_table_rect.height.saturating_sub(1));
                if mx >= self.all_table_rect.x
                    && mx < self.all_table_rect.x.saturating_add(self.all_table_rect.width)
                    && my >= data_top
                    && my < data_bot
                {
                    let idx = (my - data_top) as usize;
                    if idx < count {
                        self.all_sel = idx;
                        return MultiAction::Select(idx);
                    }
                }
            }
            _ => {}
        }
        MultiAction::None
    }
}

pub fn render_session_bar(
    f: &mut Frame,
    area: Rect,
    items: &[SessionBarItem],
    selected: usize,
    view_all: bool,
    ui: &mut MultiUiState,
) {
    ui.bar_rects.clear();
    let mut spans = Vec::new();
    let mut cur_x = area.x;

    let add_lbl = " + Стример (a) ";
    let add_w = unicode_width::UnicodeWidthStr::width(add_lbl) as u16;
    ui.bar_rects
        .push((MultiBarTarget::AddBtn, Rect::new(cur_x, area.y, add_w, 1)));
    spans.push(Span::styled(
        add_lbl,
        Style::default()
            .bg(Color::Rgb(35, 110, 65))
            .fg(Color::White)
            .add_modifier(Modifier::BOLD),
    ));
    cur_x = cur_x.saturating_add(add_w);
    spans.push(Span::raw(" "));
    cur_x = cur_x.saturating_add(1);

    let all_lbl = format!(" 0 Все ({}) ", items.len());
    let all_w = unicode_width::UnicodeWidthStr::width(all_lbl.as_str()) as u16;
    ui.bar_rects
        .push((MultiBarTarget::AllBtn, Rect::new(cur_x, area.y, all_w, 1)));
    spans.push(Span::styled(
        all_lbl,
        if view_all {
            Style::default()
                .bg(Color::Cyan)
                .fg(Color::Black)
                .add_modifier(Modifier::BOLD)
        } else {
            Style::default()
                .bg(Color::Rgb(40, 48, 66))
                .fg(Color::White)
        },
    ));
    cur_x = cur_x.saturating_add(all_w);
    spans.push(Span::raw(" "));
    cur_x = cur_x.saturating_add(1);

    let max_x = area.x.saturating_add(area.width);
    for item in items {
        let dot = if item.stopped {
            "■"
        } else {
            match item.state {
                ConnectionState::Live => "●",
                ConnectionState::Connecting | ConnectionState::Reconnecting => "◐",
                _ => "○",
            }
        };
        let label = format!(" {dot} @{} ({}|{}♦) ", item.streamer, item.viewers, item.coins);
        let w = unicode_width::UnicodeWidthStr::width(label.as_str()) as u16;
        if cur_x.saturating_add(w) > max_x {
            spans.push(Span::styled("…", Style::default().fg(Color::DarkGray)));
            break;
        }
        let is_sel = !view_all && item.index == selected;
        let bg = if is_sel {
            Color::Yellow
        } else if item.stopped {
            Color::Rgb(55, 40, 40)
        } else {
            Color::Rgb(30, 36, 52)
        };
        let fg = if is_sel {
            Color::Black
        } else if item.stopped {
            Color::Gray
        } else {
            match item.state {
                ConnectionState::Live => Color::LightGreen,
                ConnectionState::Connecting | ConnectionState::Reconnecting => Color::Yellow,
                _ => Color::LightRed,
            }
        };
        ui.bar_rects
            .push((MultiBarTarget::Session(item.index), Rect::new(cur_x, area.y, w, 1)));
        spans.push(Span::styled(
            label,
            Style::default().bg(bg).fg(fg).add_modifier(if is_sel {
                Modifier::BOLD
            } else {
                Modifier::empty()
            }),
        ));
        cur_x = cur_x.saturating_add(w);
        spans.push(Span::raw(" "));
        cur_x = cur_x.saturating_add(1);
    }

    let p = Paragraph::new(Line::from(spans)).style(Style::default().bg(Color::Rgb(18, 22, 32)));
    f.render_widget(p, area);
}

pub fn render_all_streams(
    f: &mut Frame,
    area: Rect,
    snaps: &[DashboardSnapshot],
    stopped_flags: &[bool],
    ui: &mut MultiUiState,
) {
    if !snaps.is_empty() {
        ui.all_sel = ui.all_sel.min(snaps.len() - 1);
    } else {
        ui.all_sel = 0;
    }

    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(4), // combined KPI bar
            Constraint::Min(6),    // table of all streams
            Constraint::Length(2), // footer
        ])
        .split(area);

    let total_viewers: i64 = snaps.iter().map(|s| s.current_viewers).sum();
    let total_msgs: u64 = snaps.iter().map(|s| s.total_messages).sum();
    let total_coins: i64 = snaps.iter().map(|s| s.total_coins).sum();
    let total_gifts: u64 = snaps.iter().map(|s| s.total_gifts_final).sum();
    let total_likes: i64 = snaps
        .iter()
        .map(|s| s.total_likes_accumulated.max(s.total_likes_room))
        .sum();
    let total_spammers: usize = snaps.iter().map(|s| s.total_spammers).sum();
    let live_cnt = snaps
        .iter()
        .zip(stopped_flags.iter())
        .filter(|(s, &st)| !st && s.state == ConnectionState::Live)
        .count();

    let (gv_path, gs_path, gv_b, gs_b) = snaps
        .first()
        .map(|s| {
            (
                s.storage.global_viewers_db_path.as_str(),
                s.storage.global_streamers_db_path.as_str(),
                s.storage.global_viewers_bytes,
                s.storage.global_streamers_bytes,
            )
        })
        .unwrap_or(("—", "—", 0, 0));

    let kpi = Paragraph::new(vec![
        Line::from(vec![
            Span::styled(" Активных эфиров: ", Style::default().fg(Color::DarkGray)),
            Span::styled(
                format!("{live_cnt} / {}", snaps.len()),
                Style::default().fg(Color::LightGreen).add_modifier(Modifier::BOLD),
            ),
            Span::styled("   Зрителей: ", Style::default().fg(Color::DarkGray)),
            Span::styled(format!("{total_viewers}"), Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD)),
            Span::styled("   Сообщений: ", Style::default().fg(Color::DarkGray)),
            Span::styled(format!("{total_msgs}"), Style::default().fg(Color::LightBlue).add_modifier(Modifier::BOLD)),
            Span::styled("   Подарков: ", Style::default().fg(Color::DarkGray)),
            Span::styled(format!("{total_gifts} ({total_coins} монет)"), Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
            Span::styled("   Лайков: ", Style::default().fg(Color::DarkGray)),
            Span::styled(format!("{total_likes}"), Style::default().fg(Color::LightMagenta)),
            Span::styled("   Спамеров: ", Style::default().fg(Color::DarkGray)),
            Span::styled(format!("{total_spammers}"), Style::default().fg(Color::LightRed)),
        ]),
        Line::from(vec![
            Span::styled(" Общие БД: ", Style::default().fg(Color::DarkGray)),
            Span::styled(format!("{gv_path} ({})", format_bytes(gv_b)), Style::default().fg(Color::LightGreen)),
            Span::raw("  │  "),
            Span::styled(format!("{gs_path} ({})", format_bytes(gs_b)), Style::default().fg(Color::Cyan)),
        ]),
    ])
    .block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::Cyan))
            .title(Span::styled(" Все подключённые стримеры (параллельный сбор) ", Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD))),
    );
    f.render_widget(kpi, chunks[0]);

    let rows: Vec<Row> = snaps
        .iter()
        .zip(stopped_flags.iter())
        .map(|(s, &stopped)| {
            let (st_txt, st_col) = if stopped {
                ("ОСТАНОВЛЕН", Color::Gray)
            } else {
                let c = match s.state {
                    ConnectionState::Live => Color::LightGreen,
                    ConnectionState::Connecting | ConnectionState::Reconnecting => Color::Yellow,
                    ConnectionState::Ended => Color::Cyan,
                    _ => Color::LightRed,
                };
                (s.state.label(), c)
            };
            Row::new(vec![
                Cell::from(format!("@{}", s.streamer)).style(Style::default().fg(Color::White).add_modifier(Modifier::BOLD)),
                Cell::from(st_txt).style(Style::default().fg(st_col).add_modifier(Modifier::BOLD)),
                Cell::from(format_uptime(s.uptime_secs)),
                Cell::from(format!("{}/{}", s.current_viewers, s.peak_viewers)).style(Style::default().fg(Color::Cyan)),
                Cell::from(format!("{}", s.total_messages)).style(Style::default().fg(Color::LightBlue)),
                Cell::from(format!("{:.1}/с", s.msgs_per_sec_10s)).style(Style::default().fg(Color::LightGreen)),
                Cell::from(format!("{} ({})", s.total_coins, s.total_gifts_final)).style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
                Cell::from(format!("{}", s.total_likes_accumulated.max(s.total_likes_room))).style(Style::default().fg(Color::LightMagenta)),
                Cell::from(format!("{}", s.total_spammers)).style(Style::default().fg(Color::LightRed)),
                Cell::from(format!("{}", s.storage.metrics_written)).style(Style::default().fg(Color::Gray)),
                Cell::from(s.status_note.clone()).style(Style::default().fg(Color::DarkGray)),
            ])
        })
        .collect();

    let mut ts = TableState::default();
    if !snaps.is_empty() {
        ts.select(Some(ui.all_sel));
    }

    let table = Table::new(
        rows,
        [
            Constraint::Percentage(15),
            Constraint::Length(14),
            Constraint::Length(9),
            Constraint::Length(11),
            Constraint::Length(8),
            Constraint::Length(7),
            Constraint::Length(12),
            Constraint::Length(9),
            Constraint::Length(6),
            Constraint::Length(6),
            Constraint::Percentage(18),
        ],
    )
    .header(
        Row::new(vec![
            "Стример", "Статус", "Аптайм", "Зрит/Пик", "Сообщ", "Скор.", "Монет(Под)", "Лайки", "Спам", "1с", "Статус / заметка",
        ])
        .style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
    )
    .row_highlight_style(Style::default().bg(Color::Rgb(35, 50, 75)).add_modifier(Modifier::BOLD))
    .block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::Rgb(60, 80, 110)))
            .title(Span::styled(" Кликните строку или нажмите Enter, чтобы открыть дашборд стримера ", Style::default().fg(Color::Gray))),
    );
    ui.all_table_rect = chunks[1];
    f.render_stateful_widget(table, chunks[1], &mut ts);

    let mut fspans = vec![
        Span::styled(" a/+", Style::default().fg(Color::LightGreen).add_modifier(Modifier::BOLD)),
        Span::raw(": добавить стримера  "),
        Span::styled("Enter/клик", Style::default().fg(Color::Cyan)),
        Span::raw(": открыть  "),
        Span::styled("o", Style::default().fg(Color::Yellow)),
        Span::raw(": лента  "),
        Span::styled("x", Style::default().fg(Color::Rgb(255, 165, 60))),
        Span::raw(": стоп выбранного  "),
        Span::styled("Shift+X", Style::default().fg(Color::LightRed)),
        Span::raw(": стоп всех + итог  "),
        Span::styled("q", Style::default().fg(Color::LightRed)),
        Span::raw(": выход"),
    ];
    if let Some((msg, at)) = &ui.toast {
        if at.elapsed() < std::time::Duration::from_secs(5) {
            fspans.push(Span::styled(
                format!(" │ {msg}"),
                Style::default().fg(Color::Black).bg(Color::LightGreen).add_modifier(Modifier::BOLD),
            ));
        }
    }
    let footer = Paragraph::new(Line::from(fspans)).block(
        Block::default()
            .borders(Borders::TOP)
            .border_style(Style::default().fg(Color::Rgb(50, 60, 80))),
    );
    f.render_widget(footer, chunks[2]);
}

pub fn render_add_modal(f: &mut Frame, ui: &MultiUiState) {
    let area = f.area();
    let w = area.width.clamp(48, 72);
    let h = 9u16.min(area.height);
    let x = area.x + area.width.saturating_sub(w) / 2;
    let y = area.y + area.height.saturating_sub(h) / 2;
    let popup = Rect::new(x, y, w, h);

    f.render_widget(Clear, popup);
    let block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(Color::LightGreen))
        .title(Span::styled(
            " + Добавить стримера(ов) в параллельный сбор ",
            Style::default().fg(Color::LightGreen).add_modifier(Modifier::BOLD),
        ))
        .style(Style::default().bg(Color::Rgb(20, 26, 36)));
    let inner = block.inner(popup);
    f.render_widget(block, popup);

    let rows = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(1),
            Constraint::Length(3),
            Constraint::Length(1),
            Constraint::Min(1),
        ])
        .split(inner);

    f.render_widget(
        Paragraph::new("Можно ввести сразу несколько через запятую или пробел:")
            .style(Style::default().fg(Color::Gray)),
        rows[0],
    );
    f.render_widget(
        Paragraph::new(Line::from(vec![
            Span::styled(&ui.add_input, Style::default().fg(Color::White).add_modifier(Modifier::BOLD)),
            Span::styled("▌", Style::default().fg(Color::Yellow)),
        ]))
        .block(
            Block::default()
                .borders(Borders::ALL)
                .border_style(Style::default().fg(Color::Yellow)),
        ),
        rows[1],
    );
    if let Some(err) = &ui.add_error {
        f.render_widget(
            Paragraph::new(err.as_str()).style(Style::default().fg(Color::LightRed)),
            rows[2],
        );
    }
    f.render_widget(
        Paragraph::new(Line::from(vec![
            Span::styled("Enter", Style::default().fg(Color::LightGreen).add_modifier(Modifier::BOLD)),
            Span::raw(": подключить   "),
            Span::styled("Esc", Style::default().fg(Color::LightRed)),
            Span::raw(": отмена"),
        ]))
        .alignment(Alignment::Center)
        .wrap(Wrap { trim: true }),
        rows[3],
    );
}
