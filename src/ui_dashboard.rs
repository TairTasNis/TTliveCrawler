use crossterm::event::{KeyCode, KeyEvent, KeyModifiers, MouseButton, MouseEvent, MouseEventKind};
use ratatui::{
    layout::{Constraint, Direction, Layout, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Cell, Paragraph, Row, Sparkline, Table, TableState, Tabs, Wrap},
    Frame,
};

use crate::models::{ConnectionState, DashboardSnapshot, ViewerRow};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DashTab {
    Overview,
    Spam,
    Gifts,
    Viewers,
    Diagnostics,
}

impl DashTab {
    pub fn index(self) -> usize {
        match self {
            DashTab::Overview => 0,
            DashTab::Spam => 1,
            DashTab::Gifts => 2,
            DashTab::Viewers => 3,
            DashTab::Diagnostics => 4,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ViewerSort {
    Coins,
    Messages,
    Likes,
    AudienceScore,
    Followers,
}

impl ViewerSort {
    pub fn next(self) -> Self {
        match self {
            ViewerSort::Coins => ViewerSort::Messages,
            ViewerSort::Messages => ViewerSort::Likes,
            ViewerSort::Likes => ViewerSort::AudienceScore,
            ViewerSort::AudienceScore => ViewerSort::Followers,
            ViewerSort::Followers => ViewerSort::Coins,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            ViewerSort::Coins => "Монеты",
            ViewerSort::Messages => "Сообщения",
            ViewerSort::Likes => "Лайки",
            ViewerSort::AudienceScore => "Вклад ауд.",
            ViewerSort::Followers => "Подписчики",
        }
    }
}

pub enum DashAction {
    None,
    OpenFeed,
    ExportCsv,
    Stop,
    ChangeStreamer,
    Quit,
}

pub struct DashboardUiState {
    pub tab: DashTab,
    pub spam_sel: usize,
    pub viewer_sel: usize,
    pub viewer_sort: ViewerSort,
    pub viewer_filter: String,
    pub filtering_viewers: bool,
    pub toast: Option<(String, std::time::Instant)>,
    pub tab_rects: Vec<(DashTab, Rect)>,
    pub footer_rects: Vec<(FooterBtn, Rect)>,
    pub spam_table_rect: Rect,
    pub viewer_table_rect: Rect,
    pub viewer_filter_rect: Rect,
    pub viewer_sort_rect: Rect,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FooterBtn {
    OpenFeed,
    ExportCsv,
    Stop,
    ChangeStreamer,
    Quit,
}

impl Default for DashboardUiState {
    fn default() -> Self {
        Self {
            tab: DashTab::Overview,
            spam_sel: 0,
            viewer_sel: 0,
            viewer_sort: ViewerSort::Coins,
            viewer_filter: String::new(),
            filtering_viewers: false,
            toast: None,
            tab_rects: Vec::new(),
            footer_rects: Vec::new(),
            spam_table_rect: Rect::default(),
            viewer_table_rect: Rect::default(),
            viewer_filter_rect: Rect::default(),
            viewer_sort_rect: Rect::default(),
        }
    }
}

fn rect_contains(r: Rect, x: u16, y: u16) -> bool {
    x >= r.x && x < r.x.saturating_add(r.width) && y >= r.y && y < r.y.saturating_add(r.height)
}

impl DashboardUiState {
    pub fn set_toast(&mut self, msg: impl Into<String>) {
        self.toast = Some((msg.into(), std::time::Instant::now()));
    }

    pub fn handle_mouse(&mut self, mouse: MouseEvent) -> DashAction {
        let (mx, my) = (mouse.column, mouse.row);
        match mouse.kind {
            MouseEventKind::ScrollDown => match self.tab {
                DashTab::Spam => self.spam_sel = self.spam_sel.saturating_add(1),
                DashTab::Viewers => self.viewer_sel = self.viewer_sel.saturating_add(1),
                _ => {}
            },
            MouseEventKind::ScrollUp => match self.tab {
                DashTab::Spam => self.spam_sel = self.spam_sel.saturating_sub(1),
                DashTab::Viewers => self.viewer_sel = self.viewer_sel.saturating_sub(1),
                _ => {}
            },
            MouseEventKind::Down(MouseButton::Left) => {
                // Click tabs
                for &(t, r) in &self.tab_rects {
                    if rect_contains(r, mx, my) {
                        self.tab = t;
                        self.filtering_viewers = false;
                        return DashAction::None;
                    }
                }
                // Click footer buttons
                for &(btn, r) in &self.footer_rects {
                    if rect_contains(r, mx, my) {
                        return match btn {
                            FooterBtn::OpenFeed => DashAction::OpenFeed,
                            FooterBtn::ExportCsv => DashAction::ExportCsv,
                            FooterBtn::Stop => DashAction::Stop,
                            FooterBtn::ChangeStreamer => DashAction::ChangeStreamer,
                            FooterBtn::Quit => DashAction::Quit,
                        };
                    }
                }
                // Click inside active tab tables / controls
                match self.tab {
                    DashTab::Spam => {
                        let data_top = self.spam_table_rect.y.saturating_add(2);
                        let data_bot = self
                            .spam_table_rect
                            .y
                            .saturating_add(self.spam_table_rect.height.saturating_sub(1));
                        if mx >= self.spam_table_rect.x
                            && mx < self.spam_table_rect.x.saturating_add(self.spam_table_rect.width)
                            && my >= data_top
                            && my < data_bot
                        {
                            self.spam_sel = (my - data_top) as usize;
                        }
                    }
                    DashTab::Viewers => {
                        if rect_contains(self.viewer_sort_rect, mx, my) {
                            self.viewer_sort = self.viewer_sort.next();
                            self.viewer_sel = 0;
                            self.filtering_viewers = false;
                        } else if rect_contains(self.viewer_filter_rect, mx, my) {
                            self.filtering_viewers = true;
                        } else {
                            self.filtering_viewers = false;
                            let data_top = self.viewer_table_rect.y.saturating_add(2);
                            let data_bot = self
                                .viewer_table_rect
                                .y
                                .saturating_add(self.viewer_table_rect.height.saturating_sub(1));
                            if mx >= self.viewer_table_rect.x
                                && mx < self
                                    .viewer_table_rect
                                    .x
                                    .saturating_add(self.viewer_table_rect.width)
                                && my >= data_top
                                && my < data_bot
                            {
                                self.viewer_sel = (my - data_top) as usize;
                            }
                        }
                    }
                    _ => {}
                }
            }
            _ => {}
        }
        DashAction::None
    }

    pub fn handle_key(&mut self, key: KeyEvent) -> DashAction {
        if key.modifiers.contains(KeyModifiers::CONTROL) && key.code == KeyCode::Char('c') {
            return DashAction::Quit;
        }

        if self.filtering_viewers {
            match key.code {
                KeyCode::Esc | KeyCode::Enter => self.filtering_viewers = false,
                KeyCode::Backspace => {
                    self.viewer_filter.pop();
                    self.viewer_sel = 0;
                }
                KeyCode::Char(c) => {
                    self.viewer_filter.push(c);
                    self.viewer_sel = 0;
                }
                _ => {}
            }
            return DashAction::None;
        }

        match key.code {
            KeyCode::Char('q') | KeyCode::Char('й') => return DashAction::Quit,
            KeyCode::Char('1') => self.tab = DashTab::Overview,
            KeyCode::Char('2') => self.tab = DashTab::Spam,
            KeyCode::Char('3') => self.tab = DashTab::Gifts,
            KeyCode::Char('4') => self.tab = DashTab::Viewers,
            KeyCode::Char('5') => self.tab = DashTab::Diagnostics,
            KeyCode::Tab => {
                self.tab = match self.tab {
                    DashTab::Overview => DashTab::Spam,
                    DashTab::Spam => DashTab::Gifts,
                    DashTab::Gifts => DashTab::Viewers,
                    DashTab::Viewers => DashTab::Diagnostics,
                    DashTab::Diagnostics => DashTab::Overview,
                };
            }
            KeyCode::Char('o') | KeyCode::Char('щ') => return DashAction::OpenFeed,
            KeyCode::Char('e') | KeyCode::Char('у') => return DashAction::ExportCsv,
            KeyCode::Char('x') | KeyCode::Char('ч') => return DashAction::Stop,
            KeyCode::Char('n') | KeyCode::Char('т') => return DashAction::ChangeStreamer,
            KeyCode::Char('s') | KeyCode::Char('ы') if self.tab == DashTab::Viewers => {
                self.viewer_sort = self.viewer_sort.next();
                self.viewer_sel = 0;
            }
            KeyCode::Char('f') | KeyCode::Char('а') if self.tab == DashTab::Viewers => {
                self.filtering_viewers = true;
            }
            KeyCode::Down | KeyCode::Char('j') => match self.tab {
                DashTab::Spam => self.spam_sel = self.spam_sel.saturating_add(1),
                DashTab::Viewers => self.viewer_sel = self.viewer_sel.saturating_add(1),
                _ => {}
            },
            KeyCode::Up | KeyCode::Char('k') => match self.tab {
                DashTab::Spam => self.spam_sel = self.spam_sel.saturating_sub(1),
                DashTab::Viewers => self.viewer_sel = self.viewer_sel.saturating_sub(1),
                _ => {}
            },
            _ => {}
        }
        DashAction::None
    }
}

pub fn format_uptime(secs: u64) -> String {
    let h = secs / 3600;
    let m = (secs % 3600) / 60;
    let s = secs % 60;
    format!("{h:02}:{m:02}:{s:02}")
}

pub fn format_bytes(b: u64) -> String {
    if b >= 1_048_576 {
        format!("{:.2} МБ", b as f64 / 1_048_576.0)
    } else if b >= 1024 {
        format!("{:.1} КБ", b as f64 / 1024.0)
    } else {
        format!("{b} Б")
    }
}

pub fn render_dashboard(f: &mut Frame, area: Rect, snap: &DashboardSnapshot, ui: &mut DashboardUiState) {
    let root = Block::default().style(Style::default().bg(Color::Rgb(12, 14, 20)));
    f.render_widget(root, area);

    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3), // header
            Constraint::Length(2), // tabs
            Constraint::Min(10),   // body
            Constraint::Length(2), // footer
        ])
        .split(area);

    render_header(f, chunks[0], snap);
    render_tabs(f, chunks[1], ui, snap);

    match ui.tab {
        DashTab::Overview => render_overview(f, chunks[2], snap),
        DashTab::Spam => render_spam_tab(f, chunks[2], snap, ui),
        DashTab::Gifts => render_gifts_tab(f, chunks[2], snap),
        DashTab::Viewers => render_viewers_tab(f, chunks[2], snap, ui),
        DashTab::Diagnostics => render_diag_tab(f, chunks[2], snap),
    }

    render_footer(f, chunks[3], ui, snap);
}

fn render_header(f: &mut Frame, area: Rect, snap: &DashboardSnapshot) {
    let state_color = match snap.state {
        ConnectionState::Live => Color::LightGreen,
        ConnectionState::Connecting | ConnectionState::Reconnecting => Color::Yellow,
        ConnectionState::Ended => Color::Cyan,
        ConnectionState::Disconnected | ConnectionState::Error => Color::LightRed,
    };

    let dot = match snap.state {
        ConnectionState::Live => "●",
        ConnectionState::Connecting | ConnectionState::Reconnecting => "◐",
        _ => "○",
    };

    let title_part = if snap.room_title.is_empty() {
        String::new()
    } else {
        format!("  |  «{}»", snap.room_title)
    };

    let l1 = Line::from(vec![
        Span::styled(
            format!(" {dot} {} ", snap.state.label()),
            Style::default().fg(Color::Black).bg(state_color).add_modifier(Modifier::BOLD),
        ),
        Span::styled(
            format!("  @{} ", snap.streamer),
            Style::default().fg(Color::White).add_modifier(Modifier::BOLD),
        ),
        Span::styled(
            format!("(room: {})", if snap.room_id.is_empty() { "—" } else { &snap.room_id }),
            Style::default().fg(Color::Gray),
        ),
        Span::styled(title_part, Style::default().fg(Color::Rgb(160, 200, 255))),
    ]);

    let l2 = Line::from(vec![
        Span::styled(" Старт: ", Style::default().fg(Color::DarkGray)),
        Span::styled(&snap.started_at_str, Style::default().fg(Color::Gray)),
        Span::styled("   Аптайм: ", Style::default().fg(Color::DarkGray)),
        Span::styled(
            format_uptime(snap.uptime_secs),
            Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD),
        ),
        Span::styled("   2-я консоль: ", Style::default().fg(Color::DarkGray)),
        Span::styled(
            if snap.ipc_clients > 0 {
                format!("подкл. ({})", snap.ipc_clients)
            } else {
                "не открыта (o)".to_string()
            },
            Style::default().fg(if snap.ipc_clients > 0 { Color::LightGreen } else { Color::Yellow }),
        ),
        Span::styled(
            format!("   {}", snap.status_note),
            Style::default().fg(Color::DarkGray),
        ),
    ]);

    let p = Paragraph::new(vec![l1, l2]).block(
        Block::default()
            .borders(Borders::BOTTOM)
            .border_style(Style::default().fg(Color::Rgb(50, 60, 80))),
    );
    f.render_widget(p, area);
}

fn render_tabs(f: &mut Frame, area: Rect, ui: &mut DashboardUiState, snap: &DashboardSnapshot) {
    let tab_defs = vec![
        (DashTab::Overview, " 1 Обзор ".to_string()),
        (DashTab::Spam, format!(" 2 Спам ({}) ", snap.total_spammers)),
        (DashTab::Gifts, format!(" 3 Подарки ({} ♦) ", snap.total_coins)),
        (DashTab::Viewers, format!(" 4 Зрители ({}) ", snap.unique_viewers_seen)),
        (DashTab::Diagnostics, format!(" 5 События и БД ({}) ", snap.total_events_raw)),
    ];
    ui.tab_rects.clear();
    let mut cur_x = area.x;
    for (t, label) in &tab_defs {
        let w = unicode_width::UnicodeWidthStr::width(label.as_str()) as u16;
        ui.tab_rects.push((*t, Rect::new(cur_x, area.y, w, 1)));
        cur_x = cur_x.saturating_add(w + 1); // +1 for divider
    }
    let titles: Vec<String> = tab_defs.into_iter().map(|(_, s)| s).collect();
    let tabs = Tabs::new(titles)
        .select(ui.tab.index())
        .style(Style::default().fg(Color::Gray))
        .highlight_style(
            Style::default()
                .fg(Color::Black)
                .bg(Color::Cyan)
                .add_modifier(Modifier::BOLD),
        )
        .divider(Span::raw("│"));
    f.render_widget(tabs, area);
}

fn render_overview(f: &mut Frame, area: Rect, snap: &DashboardSnapshot) {
    let rows = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(5), // KPI cards
            Constraint::Length(5), // sparklines
            Constraint::Min(8),    // tables row 1
            Constraint::Min(7),    // tables row 2
            Constraint::Length(3), // recent big gift strip
        ])
        .split(area);

    // KPI Cards
    let kpis = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Percentage(20),
            Constraint::Percentage(20),
            Constraint::Percentage(20),
            Constraint::Percentage(20),
            Constraint::Percentage(20),
        ])
        .split(rows[0]);

    render_kpi(
        f,
        kpis[0],
        " Зрители ",
        format!("{}", snap.current_viewers),
        format!("Пик: {} | Входов: {}", snap.peak_viewers, snap.total_joins),
        format!("Уник. профилей: {}", snap.unique_viewers_seen),
        Color::Cyan,
    );

    let dup_pct = if snap.total_messages > 0 {
        (snap.duplicate_messages_global as f64 * 100.0) / snap.total_messages as f64
    } else {
        0.0
    };
    render_kpi(
        f,
        kpis[1],
        " Сообщения ",
        format!("{}", snap.total_messages),
        format!("Уник.: {} | Дублей: {:.0}%", snap.unique_messages_global, dup_pct),
        format!("Писало уник.: {} | Удал.: {}", snap.unique_chatters, snap.deleted_messages),
        Color::LightBlue,
    );

    render_kpi(
        f,
        kpis[2],
        " Скорость ",
        format!("{:.1} /с", snap.msgs_per_sec_10s),
        format!("За мин.: {:.0} | Пик: {:.1}/с", snap.msgs_per_min_60s, snap.peak_msgs_per_sec),
        format!("Событий/с: {:.1}", snap.events_per_sec_10s),
        Color::LightGreen,
    );

    let usd = snap.total_coins as f64 * snap.coin_usd_rate;
    render_kpi(
        f,
        kpis[3],
        " Подарки (Монеты) ",
        format!("{} монет", snap.total_coins),
        format!("≈ ${usd:.2} | Подарков: {} ({} шт)", snap.total_gifts_final, snap.total_gift_items),
        format!("Актив. комбо: {} | Сундуков: {}", snap.active_gift_streaks, snap.total_envelopes),
        Color::Yellow,
    );

    let total_likes = snap.total_likes_accumulated.max(snap.total_likes_room);
    render_kpi(
        f,
        kpis[4],
        " Вовлечение ",
        format!("{} ♥", total_likes),
        format!("Лайк/с: {:.1} | Фолл: {}", snap.likes_per_sec_10s, snap.total_follows),
        format!("Репост: {} | Sub: {}", snap.total_shares, snap.total_subscribes),
        Color::LightMagenta,
    );

    // Sparklines (4 panels: Viewers, Messages/s, Likes/s, Coins/s)
    let sp = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Percentage(25),
            Constraint::Percentage(25),
            Constraint::Percentage(25),
            Constraint::Percentage(25),
        ])
        .split(rows[1]);

    let viewer_sp = Sparkline::default()
        .block(
            Block::default()
                .borders(Borders::ALL)
                .border_style(Style::default().fg(Color::Rgb(45, 85, 100)))
                .title(Span::styled(
                    format!(" Зрители (60с) [1с: {}] ", snap.storage.metrics_written),
                    Style::default().fg(Color::Cyan),
                )),
        )
        .data(&snap.viewer_sparkline)
        .style(Style::default().fg(Color::Cyan));
    f.render_widget(viewer_sp, sp[0]);

    let msg_sp = Sparkline::default()
        .block(
            Block::default()
                .borders(Borders::ALL)
                .border_style(Style::default().fg(Color::Rgb(50, 70, 95)))
                .title(Span::styled(
                    format!(" Сообщ/с [{:.1}] ", snap.msgs_per_sec_10s),
                    Style::default().fg(Color::LightGreen),
                )),
        )
        .data(&snap.msg_sparkline)
        .style(Style::default().fg(Color::LightGreen));
    f.render_widget(msg_sp, sp[1]);

    let like_sp = Sparkline::default()
        .block(
            Block::default()
                .borders(Borders::ALL)
                .border_style(Style::default().fg(Color::Rgb(80, 50, 85)))
                .title(Span::styled(
                    format!(" Лайки/с [+{:.1}] ", snap.likes_per_sec_10s),
                    Style::default().fg(Color::LightMagenta),
                )),
        )
        .data(&snap.like_sparkline)
        .style(Style::default().fg(Color::LightMagenta));
    f.render_widget(like_sp, sp[2]);

    let coin_sp = Sparkline::default()
        .block(
            Block::default()
                .borders(Borders::ALL)
                .border_style(Style::default().fg(Color::Rgb(95, 80, 40)))
                .title(Span::styled(
                    " Монеты/с (60с) ",
                    Style::default().fg(Color::Yellow),
                )),
        )
        .data(&snap.coin_sparkline)
        .style(Style::default().fg(Color::Yellow));
    f.render_widget(coin_sp, sp[3]);

    // Row 1 tables: Top Spammers + Top Gifters
    let mid = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(52), Constraint::Percentage(48)])
        .split(rows[2]);

    let spam_rows: Vec<Row> = snap
        .top_spammers
        .iter()
        .take(8)
        .map(|s| {
            Row::new(vec![
                Cell::from(s.handle.clone()).style(Style::default().fg(Color::LightRed).add_modifier(Modifier::BOLD)),
                Cell::from(s.total_msgs.to_string()).style(Style::default().fg(Color::White)),
                Cell::from(s.dup_msgs.to_string()).style(Style::default().fg(Color::Yellow)),
                Cell::from(s.reason.clone()).style(Style::default().fg(Color::Rgb(255, 160, 120))),
            ])
        })
        .collect();
    let spam_table = Table::new(
        spam_rows,
        [
            Constraint::Percentage(30),
            Constraint::Length(7),
            Constraint::Length(7),
            Constraint::Percentage(45),
        ],
    )
    .header(
        Row::new(vec!["Юзер", "Всего", "Дубли", "Причина спама"])
            .style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
    )
    .block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::Rgb(110, 50, 50)))
            .title(Span::styled(
                format!(" ⚠ Спамеры ({}) ", snap.total_spammers),
                Style::default().fg(Color::LightRed).add_modifier(Modifier::BOLD),
            )),
    );
    f.render_widget(spam_table, mid[0]);

    let gifter_rows: Vec<Row> = snap
        .top_gifters
        .iter()
        .take(8)
        .map(|g| {
            Row::new(vec![
                Cell::from(g.handle.clone()).style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
                Cell::from(format!("{}", g.coins_spent)).style(Style::default().fg(Color::LightYellow).add_modifier(Modifier::BOLD)),
                Cell::from(g.gift_items.to_string()).style(Style::default().fg(Color::White)),
                Cell::from(g.top_gift.clone()).style(Style::default().fg(Color::Gray)),
            ])
        })
        .collect();
    let gifter_table = Table::new(
        gifter_rows,
        [
            Constraint::Percentage(34),
            Constraint::Length(10),
            Constraint::Length(6),
            Constraint::Percentage(40),
        ],
    )
    .header(
        Row::new(vec!["Даритель", "Монет", "Шт", "Топ подарок"])
            .style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
    )
    .block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::Rgb(110, 90, 40)))
            .title(Span::styled(
                " ★ Топ дарителей (монеты) ",
                Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD),
            )),
    );
    f.render_widget(gifter_table, mid[1]);

    // Row 2 tables: Top Repeated Messages + Top Chatters
    let bot = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(55), Constraint::Percentage(45)])
        .split(rows[3]);

    let rep_rows: Vec<Row> = snap
        .top_repeated_msgs
        .iter()
        .take(6)
        .map(|r| {
            Row::new(vec![
                Cell::from(format!("x{}", r.total_count)).style(Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD)),
                Cell::from(format!("{}", r.unique_authors)).style(Style::default().fg(Color::Gray)),
                Cell::from(r.top_author.clone()).style(Style::default().fg(Color::Yellow)),
                Cell::from(r.text.clone()).style(Style::default().fg(Color::White)),
            ])
        })
        .collect();
    let rep_table = Table::new(
        rep_rows,
        [
            Constraint::Length(6),
            Constraint::Length(6),
            Constraint::Percentage(28),
            Constraint::Percentage(55),
        ],
    )
    .header(
        Row::new(vec!["Раз", "Юзер.", "Чаще всего", "Повторяющееся сообщение"])
            .style(Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD)),
    )
    .block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::Rgb(50, 75, 95)))
            .title(Span::styled(
                " ↻ Повторяющиеся сообщения ",
                Style::default().fg(Color::Cyan),
            )),
    );
    f.render_widget(rep_table, bot[0]);

    let chat_rows: Vec<Row> = snap
        .top_chatters
        .iter()
        .take(6)
        .map(|c| {
            let sty = if c.is_spam {
                Style::default().fg(Color::LightRed)
            } else {
                Style::default().fg(Color::White)
            };
            Row::new(vec![
                Cell::from(c.handle.clone()).style(sty),
                Cell::from(c.msgs.to_string()),
                Cell::from(c.unique_msgs.to_string()).style(Style::default().fg(Color::LightGreen)),
                Cell::from(c.coins.to_string()).style(Style::default().fg(Color::Yellow)),
            ])
        })
        .collect();
    let chat_table = Table::new(
        chat_rows,
        [
            Constraint::Percentage(46),
            Constraint::Length(8),
            Constraint::Length(8),
            Constraint::Length(9),
        ],
    )
    .header(
        Row::new(vec!["Зритель", "Сообщ", "Уник", "Монет"])
            .style(Style::default().fg(Color::LightBlue).add_modifier(Modifier::BOLD)),
    )
    .block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::Rgb(50, 65, 95)))
            .title(Span::styled(
                " ≡ Самые активные в чате ",
                Style::default().fg(Color::LightBlue),
            )),
    );
    f.render_widget(chat_table, bot[1]);

    // Biggest gift / latest gift strip
    let strip_line = if let Some(bg) = &snap.biggest_gift {
        Line::from(vec![
            Span::styled(" ◆ РЕКОРДНЫЙ ПОДАРОК: ", Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
            Span::styled(format!("{} ", bg.handle), Style::default().fg(Color::White).add_modifier(Modifier::BOLD)),
            Span::styled(format!("({}) ", bg.nickname), Style::default().fg(Color::Gray)),
            Span::styled(
                format!("→ {} x{} ", bg.gift_name, bg.repeat_count),
                Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD),
            ),
            Span::styled(
                format!("= {} монет ({} за шт.) ", bg.total_diamonds, bg.unit_diamonds),
                Style::default().fg(Color::Black).bg(Color::Yellow).add_modifier(Modifier::BOLD),
            ),
            Span::styled(format!("  в {}", bg.time_str), Style::default().fg(Color::DarkGray)),
        ])
    } else {
        Line::from(Span::styled(
            " Ожидание подарков...",
            Style::default().fg(Color::DarkGray),
        ))
    };
    let strip = Paragraph::new(strip_line).block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::Rgb(95, 80, 35))),
    );
    f.render_widget(strip, rows[4]);
}

fn render_kpi(
    f: &mut Frame,
    area: Rect,
    title: &str,
    big: String,
    sub1: String,
    sub2: String,
    accent: Color,
) {
    let p = Paragraph::new(vec![
        Line::from(Span::styled(
            big,
            Style::default().fg(accent).add_modifier(Modifier::BOLD),
        )),
        Line::from(Span::styled(sub1, Style::default().fg(Color::White))),
        Line::from(Span::styled(sub2, Style::default().fg(Color::Gray))),
    ])
    .block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::Rgb(55, 65, 85)))
            .title(Span::styled(title, Style::default().fg(accent))),
    );
    f.render_widget(p, area);
}

fn render_spam_tab(f: &mut Frame, area: Rect, snap: &DashboardSnapshot, ui: &mut DashboardUiState) {
    if !snap.top_spammers.is_empty() {
        ui.spam_sel = ui.spam_sel.min(snap.top_spammers.len() - 1);
    } else {
        ui.spam_sel = 0;
    }

    let cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(58), Constraint::Percentage(42)])
        .split(area);

    let rows: Vec<Row> = snap
        .top_spammers
        .iter()
        .map(|s| {
            Row::new(vec![
                Cell::from(s.handle.clone()).style(Style::default().fg(Color::LightRed).add_modifier(Modifier::BOLD)),
                Cell::from(s.spam_score.to_string()).style(Style::default().fg(Color::Yellow)),
                Cell::from(s.total_msgs.to_string()),
                Cell::from(s.unique_msgs.to_string()).style(Style::default().fg(Color::LightGreen)),
                Cell::from(s.dup_msgs.to_string()).style(Style::default().fg(Color::LightRed)),
                Cell::from(format!("x{}", s.repeat_peak_count)),
                Cell::from(s.reason.clone()),
            ])
        })
        .collect();

    let mut ts = TableState::default();
    if !snap.top_spammers.is_empty() {
        ts.select(Some(ui.spam_sel));
    }

    let table = Table::new(
        rows,
        [
            Constraint::Percentage(24),
            Constraint::Length(6),
            Constraint::Length(7),
            Constraint::Length(6),
            Constraint::Length(7),
            Constraint::Length(6),
            Constraint::Percentage(30),
        ],
    )
    .header(
        Row::new(vec!["Юзер", "Очки", "Всего", "Уник", "Дубли", "Повт", "Причина"])
            .style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
    )
    .row_highlight_style(Style::default().bg(Color::Rgb(65, 35, 35)).add_modifier(Modifier::BOLD))
    .block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::LightRed))
            .title(Span::styled(
                format!(" Подозрительные и спамеры ({}) — ↑/↓ выбор ", snap.top_spammers.len()),
                Style::default().fg(Color::LightRed).add_modifier(Modifier::BOLD),
            )),
    );
    ui.spam_table_rect = cols[0];
    f.render_stateful_widget(table, cols[0], &mut ts);

    // Detail panel
    let detail_lines = if let Some(s) = snap.top_spammers.get(ui.spam_sel) {
        let mut lines = vec![
            Line::from(vec![
                Span::styled("Юзер: ", Style::default().fg(Color::DarkGray)),
                Span::styled(&s.handle, Style::default().fg(Color::LightRed).add_modifier(Modifier::BOLD)),
                Span::raw(format!("  ({})", s.nickname)),
            ]),
            Line::from(vec![
                Span::styled("ID: ", Style::default().fg(Color::DarkGray)),
                Span::raw(format!("{}", s.user_id)),
                Span::styled("  Бейджи: ", Style::default().fg(Color::DarkGray)),
                Span::styled(if s.badges.is_empty() { "—" } else { &s.badges }, Style::default().fg(Color::Cyan)),
            ]),
            Line::from(vec![
                Span::styled("Пик флуда: ", Style::default().fg(Color::DarkGray)),
                Span::styled(format!("{} сообщ/окно", s.max_burst_in_window), Style::default().fg(Color::Yellow)),
                Span::styled("  Пик повторов: ", Style::default().fg(Color::DarkGray)),
                Span::styled(format!("x{}", s.repeat_peak_count), Style::default().fg(Color::LightRed)),
            ]),
            Line::from(vec![
                Span::styled("Причина: ", Style::default().fg(Color::DarkGray)),
                Span::styled(&s.reason, Style::default().fg(Color::Rgb(255, 160, 120))),
            ]),
            Line::from(""),
            Line::from(Span::styled("Самое частое сообщение:", Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD))),
            Line::from(Span::styled(format!("  «{}»", s.top_repeated_msg), Style::default().fg(Color::White))),
            Line::from(""),
            Line::from(Span::styled("Последние сообщения:", Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD))),
        ];
        for (t, m) in s.recent_msgs.iter().rev() {
            lines.push(Line::from(vec![
                Span::styled(format!(" {t} "), Style::default().fg(Color::DarkGray)),
                Span::raw(m.clone()),
            ]));
        }
        lines
    } else {
        vec![Line::from(Span::styled(
            "Пока спамеров не обнаружено. Алгоритм отслеживает флуд, повторы и высокий % дублей.",
            Style::default().fg(Color::DarkGray),
        ))]
    };

    let detail = Paragraph::new(detail_lines)
        .wrap(Wrap { trim: false })
        .block(
            Block::default()
                .borders(Borders::ALL)
                .border_style(Style::default().fg(Color::Rgb(110, 60, 60)))
                .title(Span::styled(" Детали нарушителя ", Style::default().fg(Color::Yellow))),
        );
    f.render_widget(detail, cols[1]);
}

fn render_gifts_tab(f: &mut Frame, area: Rect, snap: &DashboardSnapshot) {
    let split = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Percentage(45), Constraint::Percentage(55)])
        .split(area);

    let top = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(50), Constraint::Percentage(50)])
        .split(split[0]);

    let gt_rows: Vec<Row> = snap
        .gift_types
        .iter()
        .map(|g| {
            let pct = if snap.total_coins > 0 {
                (g.total_diamonds as f64 * 100.0) / snap.total_coins as f64
            } else {
                0.0
            };
            Row::new(vec![
                Cell::from(g.gift_name.clone()).style(Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD)),
                Cell::from(format!("{}", g.unit_diamonds)),
                Cell::from(format!("{}", g.total_items)),
                Cell::from(format!("{}", g.total_diamonds)).style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
                Cell::from(format!("{pct:.1}%")).style(Style::default().fg(Color::Gray)),
            ])
        })
        .collect();
    let gt_table = Table::new(
        gt_rows,
        [
            Constraint::Percentage(40),
            Constraint::Length(8),
            Constraint::Length(8),
            Constraint::Length(12),
            Constraint::Length(8),
        ],
    )
    .header(
        Row::new(vec!["Подарок", "Цена", "Шт", "Сумма монет", "Доля"])
            .style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
    )
    .block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::Yellow))
            .title(Span::styled(" Разбивка по типам подарков ", Style::default().fg(Color::Yellow))),
    );
    f.render_widget(gt_table, top[0]);

    let gf_rows: Vec<Row> = snap
        .top_gifters
        .iter()
        .map(|g| {
            Row::new(vec![
                Cell::from(g.handle.clone()).style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
                Cell::from(g.nickname.clone()).style(Style::default().fg(Color::Gray)),
                Cell::from(format!("L{}", g.gifter_level)).style(Style::default().fg(Color::Cyan)),
                Cell::from(format!("{}", g.gift_items)),
                Cell::from(format!("{}", g.coins_spent)).style(Style::default().fg(Color::LightYellow).add_modifier(Modifier::BOLD)),
            ])
        })
        .collect();
    let gf_table = Table::new(
        gf_rows,
        [
            Constraint::Percentage(34),
            Constraint::Percentage(28),
            Constraint::Length(6),
            Constraint::Length(7),
            Constraint::Length(12),
        ],
    )
    .header(
        Row::new(vec!["Юзер", "Ник", "Ур.", "Шт", "Монет"])
            .style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
    )
    .block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::Yellow))
            .title(Span::styled(" Лидерборд дарителей ", Style::default().fg(Color::Yellow))),
    );
    f.render_widget(gf_table, top[1]);

    let log_rows: Vec<Row> = snap
        .recent_gifts
        .iter()
        .map(|g| {
            Row::new(vec![
                Cell::from(g.time_str.clone()).style(Style::default().fg(Color::DarkGray)),
                Cell::from(g.handle.clone()).style(Style::default().fg(Color::White).add_modifier(Modifier::BOLD)),
                Cell::from(g.gift_name.clone()).style(Style::default().fg(Color::Cyan)),
                Cell::from(format!("x{}", g.repeat_count)),
                Cell::from(format!("{}", g.unit_diamonds)).style(Style::default().fg(Color::Gray)),
                Cell::from(format!("{} монет", g.total_diamonds)).style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
                Cell::from(if g.is_combo { "комбо" } else { "разовый" }).style(Style::default().fg(Color::Gray)),
                Cell::from(if g.to_handle.is_empty() { "стример".into() } else { g.to_handle.clone() }),
            ])
        })
        .collect();
    let log_table = Table::new(
        log_rows,
        [
            Constraint::Length(9),
            Constraint::Percentage(22),
            Constraint::Percentage(20),
            Constraint::Length(6),
            Constraint::Length(8),
            Constraint::Length(14),
            Constraint::Length(9),
            Constraint::Percentage(15),
        ],
    )
    .header(
        Row::new(vec!["Время", "Отправитель", "Подарок", "Кол", "За шт", "ИТОГО", "Тип", "Кому"])
            .style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
    )
    .block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::Rgb(110, 90, 40)))
            .title(Span::styled(
                format!(
                    " Журнал финальных подарков (всего {} монет, сырых событий: {}, без двойного счёта комбо) ",
                    snap.total_coins, snap.total_gift_events_raw
                ),
                Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD),
            )),
    );
    f.render_widget(log_table, split[1]);
}

fn render_viewers_tab(f: &mut Frame, area: Rect, snap: &DashboardSnapshot, ui: &mut DashboardUiState) {
    let q = ui.viewer_filter.trim().to_lowercase();
    let mut list: Vec<&ViewerRow> = snap
        .all_viewers
        .iter()
        .filter(|v| {
            q.is_empty()
                || v.handle.to_lowercase().contains(&q)
                || v.nickname.to_lowercase().contains(&q)
                || v.badges.to_lowercase().contains(&q)
        })
        .collect();

    match ui.viewer_sort {
        ViewerSort::Coins => list.sort_by(|a, b| b.coins.cmp(&a.coins).then(b.msgs.cmp(&a.msgs))),
        ViewerSort::Messages => list.sort_by(|a, b| b.msgs.cmp(&a.msgs).then(b.coins.cmp(&a.coins))),
        ViewerSort::Likes => list.sort_by(|a, b| b.likes.cmp(&a.likes)),
        ViewerSort::AudienceScore => list.sort_by(|a, b| b.audience_score.cmp(&a.audience_score)),
        ViewerSort::Followers => list.sort_by(|a, b| b.follower_count.cmp(&a.follower_count)),
    }

    if !list.is_empty() {
        ui.viewer_sel = ui.viewer_sel.min(list.len() - 1);
    } else {
        ui.viewer_sel = 0;
    }

    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Length(3), Constraint::Min(6)])
        .split(area);

    let bar = Paragraph::new(Line::from(vec![
        Span::styled(" Фильтр (f): ", Style::default().fg(Color::Cyan)),
        Span::styled(
            if ui.filtering_viewers {
                format!("{}▌", ui.viewer_filter)
            } else if ui.viewer_filter.is_empty() {
                "нет".to_string()
            } else {
                ui.viewer_filter.clone()
            },
            Style::default().fg(if ui.filtering_viewers { Color::Yellow } else { Color::White }).add_modifier(Modifier::BOLD),
        ),
        Span::styled("     Сортировка (s): ", Style::default().fg(Color::Cyan)),
        Span::styled(ui.viewer_sort.label(), Style::default().fg(Color::LightGreen).add_modifier(Modifier::BOLD)),
        Span::styled(
            format!("     Найдено: {} / {}", list.len(), snap.all_viewers.len()),
            Style::default().fg(Color::Gray),
        ),
    ]))
    .block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(if ui.filtering_viewers { Color::Yellow } else { Color::Rgb(60, 75, 95) })),
    );
    f.render_widget(bar, chunks[0]);
    ui.viewer_filter_rect = Rect::new(chunks[0].x, chunks[0].y, 28.min(chunks[0].width), chunks[0].height);
    ui.viewer_sort_rect = Rect::new(
        chunks[0].x.saturating_add(28.min(chunks[0].width)),
        chunks[0].y,
        36.min(chunks[0].width.saturating_sub(28)),
        chunks[0].height,
    );

    let rows: Vec<Row> = list
        .iter()
        .take(200)
        .map(|v| {
            let hstyle = if v.is_spam {
                Style::default().fg(Color::LightRed).add_modifier(Modifier::BOLD)
            } else if v.coins > 0 {
                Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)
            } else {
                Style::default().fg(Color::White)
            };
            Row::new(vec![
                Cell::from(v.handle.clone()).style(hstyle),
                Cell::from(v.nickname.clone()).style(Style::default().fg(Color::Gray)),
                Cell::from(v.badges.clone()).style(Style::default().fg(Color::Cyan)),
                Cell::from(format!("{}", v.msgs)),
                Cell::from(format!("{}", v.unique_msgs)).style(Style::default().fg(Color::LightGreen)),
                Cell::from(format!("{}", v.likes)).style(Style::default().fg(Color::LightMagenta)),
                Cell::from(format!("{}", v.coins)).style(Style::default().fg(Color::Yellow)),
                Cell::from(format!("{}", v.audience_score)),
                Cell::from(format!("{}", v.follower_count)).style(Style::default().fg(Color::Gray)),
                Cell::from(format!("{}/{}", v.follows, v.shares)),
                Cell::from(v.last_seen.clone()).style(Style::default().fg(Color::DarkGray)),
            ])
        })
        .collect();

    let mut ts = TableState::default();
    if !list.is_empty() {
        ts.select(Some(ui.viewer_sel.min(199)));
    }

    let table = Table::new(
        rows,
        [
            Constraint::Percentage(20),
            Constraint::Percentage(15),
            Constraint::Length(12),
            Constraint::Length(6),
            Constraint::Length(6),
            Constraint::Length(7),
            Constraint::Length(8),
            Constraint::Length(8),
            Constraint::Length(9),
            Constraint::Length(7),
            Constraint::Length(9),
        ],
    )
    .header(
        Row::new(vec![
            "Юзер", "Ник", "Бейджи", "Сообщ", "Уник", "Лайки", "Монет", "Вклад", "Подп.", "Ф/Р", "Был",
        ])
        .style(Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD)),
    )
    .row_highlight_style(Style::default().bg(Color::Rgb(35, 50, 75)))
    .block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::Rgb(60, 80, 110)))
            .title(Span::styled(" База всех замеченных зрителей (топ 200 по сортировке) ", Style::default().fg(Color::Cyan))),
    );
    ui.viewer_table_rect = chunks[1];
    f.render_stateful_widget(table, chunks[1], &mut ts);
}

fn render_diag_tab(f: &mut Frame, area: Rect, snap: &DashboardSnapshot) {
    let cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(45), Constraint::Percentage(55)])
        .split(area);

    let ev_rows: Vec<Row> = snap
        .event_type_counts
        .iter()
        .map(|(k, v)| {
            Row::new(vec![
                Cell::from(k.clone()).style(Style::default().fg(Color::Cyan)),
                Cell::from(v.to_string()).style(Style::default().fg(Color::White).add_modifier(Modifier::BOLD)),
            ])
        })
        .collect();
    let ev_table = Table::new(ev_rows, [Constraint::Percentage(75), Constraint::Percentage(25)])
        .header(
            Row::new(vec!["Тип события TikTok", "Кол-во"])
                .style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
        )
        .block(
            Block::default()
                .borders(Borders::ALL)
                .border_style(Style::default().fg(Color::Rgb(60, 80, 110)))
                .title(Span::styled(
                    format!(" Все типы событий ({} видов) ", snap.event_type_counts.len()),
                    Style::default().fg(Color::Cyan),
                )),
        );
    f.render_widget(ev_table, cols[0]);

    let right = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Length(17), Constraint::Min(6)])
        .split(cols[1]);

    let st_lines = vec![
        Line::from(vec![
            Span::styled("Общая БД зрителей: ", Style::default().fg(Color::LightGreen).add_modifier(Modifier::BOLD)),
            Span::raw(&snap.storage.global_viewers_db_path),
        ]),
        Line::from(vec![
            Span::styled("  Размер: ", Style::default().fg(Color::DarkGray)),
            Span::styled(format_bytes(snap.storage.global_viewers_bytes), Style::default().fg(Color::LightGreen)),
        ]),
        Line::from(vec![
            Span::styled("Общая БД стримеров: ", Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD)),
            Span::raw(&snap.storage.global_streamers_db_path),
        ]),
        Line::from(vec![
            Span::styled("  Размер: ", Style::default().fg(Color::DarkGray)),
            Span::styled(format_bytes(snap.storage.global_streamers_bytes), Style::default().fg(Color::Cyan)),
        ]),
        Line::from(vec![
            Span::styled("JSONL событий: ", Style::default().fg(Color::Cyan)),
            Span::raw(&snap.storage.jsonl_path),
        ]),
        Line::from(vec![
            Span::styled("  Размер / записано: ", Style::default().fg(Color::DarkGray)),
            Span::styled(
                format!("{}  ({} строк)", format_bytes(snap.storage.jsonl_bytes), snap.storage.jsonl_written),
                Style::default().fg(Color::LightGreen),
            ),
        ]),
        Line::from(vec![
            Span::styled("JSONL метрик (1с): ", Style::default().fg(Color::Cyan)),
            Span::raw(&snap.storage.metrics_jsonl_path),
        ]),
        Line::from(vec![
            Span::styled("  Размер / снимков 1с: ", Style::default().fg(Color::DarkGray)),
            Span::styled(
                format!("{}  ({} сек)", format_bytes(snap.storage.metrics_jsonl_bytes), snap.storage.metrics_written),
                Style::default().fg(Color::LightGreen),
            ),
        ]),
        Line::from(vec![
            Span::styled("SQLite БД:  ", Style::default().fg(Color::Cyan)),
            Span::raw(&snap.storage.db_path),
        ]),
        Line::from(vec![
            Span::styled("  Размер / операций: ", Style::default().fg(Color::DarkGray)),
            Span::styled(
                format!("{}  ({} записей, ошибок: {})", format_bytes(snap.storage.db_bytes), snap.storage.db_written, snap.storage.db_errors),
                Style::default().fg(if snap.storage.db_errors == 0 { Color::LightGreen } else { Color::LightRed }),
            ),
        ]),
        Line::from(vec![
            Span::styled("IPC сервер ленты: ", Style::default().fg(Color::Cyan)),
            Span::raw(format!("{}  (клиентов: {})", snap.ipc_addr, snap.ipc_clients)),
        ]),
        Line::from(vec![
            Span::styled("ID сессии: ", Style::default().fg(Color::Cyan)),
            Span::raw(&snap.session_id),
        ]),
        Line::from(vec![
            Span::styled("Последний CSV экспорт: ", Style::default().fg(Color::Cyan)),
            Span::raw(snap.storage.last_export.as_deref().unwrap_or("— (нажмите e)")),
        ]),
        Line::from(vec![
            Span::styled("Уник. зрителей / всего в комнате: ", Style::default().fg(Color::Cyan)),
            Span::raw(format!("{} / {}", snap.unique_viewers_seen, snap.room_total_viewers)),
        ]),
    ];
    let st_box = Paragraph::new(st_lines).wrap(Wrap { trim: false }).block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::Rgb(60, 100, 75)))
            .title(Span::styled(" Хранилище (JSONL + SQLite) и IPC ", Style::default().fg(Color::LightGreen))),
    );
    f.render_widget(st_box, right[0]);

    let log_lines: Vec<Line> = snap
        .diagnostics_log
        .iter()
        .take(40)
        .map(|l| Line::from(Span::styled(l.clone(), Style::default().fg(Color::Gray))))
        .collect();
    let log_box = Paragraph::new(log_lines).wrap(Wrap { trim: false }).block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::Rgb(70, 75, 95)))
            .title(Span::styled(" Лог подключений и диагностики ", Style::default().fg(Color::Yellow))),
    );
    f.render_widget(log_box, right[1]);
}

fn render_footer(f: &mut Frame, area: Rect, ui: &mut DashboardUiState, snap: &DashboardSnapshot) {
    let prefix_key = " 1-5/Tab";
    let prefix_desc = ": вкладки  ";
    let mut spans = vec![
        Span::styled(prefix_key, Style::default().fg(Color::Yellow)),
        Span::raw(prefix_desc),
    ];
    ui.footer_rects.clear();
    let mut cur_x = area.x.saturating_add(
        (unicode_width::UnicodeWidthStr::width(prefix_key)
            + unicode_width::UnicodeWidthStr::width(prefix_desc)) as u16,
    );
    let buttons = [
        (FooterBtn::OpenFeed, "o", ": лента  ", Color::Yellow),
        (FooterBtn::ExportCsv, "e", ": CSV  ", Color::LightGreen),
        (FooterBtn::Stop, "x", ": стоп+итог  ", Color::Rgb(255, 165, 60)),
        (FooterBtn::ChangeStreamer, "n", ": стример  ", Color::Cyan),
        (FooterBtn::Quit, "q", ": выход ", Color::LightRed),
    ];
    for (btn, key_lbl, desc, col) in buttons {
        let w = (unicode_width::UnicodeWidthStr::width(key_lbl)
            + unicode_width::UnicodeWidthStr::width(desc)) as u16;
        ui.footer_rects.push((btn, Rect::new(cur_x, area.y, w, area.height)));
        cur_x = cur_x.saturating_add(w);
        spans.push(Span::styled(key_lbl, Style::default().fg(col).add_modifier(Modifier::BOLD)));
        spans.push(Span::raw(desc));
    }

    if let Some((msg, at)) = &ui.toast {
        if at.elapsed() < std::time::Duration::from_secs(6) {
            spans.push(Span::styled(
                format!(" │ {msg}"),
                Style::default().fg(Color::Black).bg(Color::LightGreen).add_modifier(Modifier::BOLD),
            ));
        }
    } else if snap.ipc_clients == 0 {
        spans.push(Span::styled(
            " │ Совет: нажмите 'o', чтобы открыть ленту",
            Style::default().fg(Color::DarkGray),
        ));
    }

    let p = Paragraph::new(Line::from(spans)).block(
        Block::default()
            .borders(Borders::TOP)
            .border_style(Style::default().fg(Color::Rgb(50, 60, 80))),
    );
    f.render_widget(p, area);
}
