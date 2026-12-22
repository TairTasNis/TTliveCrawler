use crossterm::event::{KeyCode, KeyEvent, KeyModifiers, MouseButton, MouseEvent, MouseEventKind};
use ratatui::{
    layout::{Alignment, Constraint, Direction, Layout, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Cell, Clear, Paragraph, Row, Table, Wrap},
    Frame,
};

use crate::models::DashboardSnapshot;
use crate::ui_dashboard::{format_bytes, format_uptime};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SummaryBtn {
    ExportCsv,
    OpenFolder,
    BackToStreams,
    NewStreamer,
    Quit,
}

pub enum SummaryAction {
    None,
    ExportCsv,
    OpenFolder,
    BackToStreams,
    NewStreamer,
    Quit,
}

pub struct SummaryUiState {
    pub ended_at: String,
    pub has_other_streams: bool,
    pub toast: Option<String>,
    pub btn_rects: Vec<(SummaryBtn, Rect)>,
}

impl SummaryUiState {
    pub fn new(ended_at: String, has_other_streams: bool) -> Self {
        Self {
            ended_at,
            has_other_streams,
            toast: None,
            btn_rects: Vec::new(),
        }
    }

    pub fn handle_key(&mut self, key: KeyEvent) -> SummaryAction {
        if key.modifiers.contains(KeyModifiers::CONTROL) && key.code == KeyCode::Char('c') {
            return SummaryAction::Quit;
        }
        match key.code {
            KeyCode::Char('e') | KeyCode::Char('у') => SummaryAction::ExportCsv,
            KeyCode::Char('d') | KeyCode::Char('в') => SummaryAction::OpenFolder,
            KeyCode::Char('b') | KeyCode::Char('и') => SummaryAction::BackToStreams,
            KeyCode::Char('n') | KeyCode::Char('т') => SummaryAction::NewStreamer,
            KeyCode::Esc => {
                if self.has_other_streams {
                    SummaryAction::BackToStreams
                } else {
                    SummaryAction::Quit
                }
            }
            KeyCode::Char('q') | KeyCode::Char('й') | KeyCode::Enter => SummaryAction::Quit,
            _ => SummaryAction::None,
        }
    }

    pub fn handle_mouse(&mut self, mouse: MouseEvent) -> SummaryAction {
        if let MouseEventKind::Down(MouseButton::Left) = mouse.kind {
            let (mx, my) = (mouse.column, mouse.row);
            for &(btn, r) in &self.btn_rects {
                if mx >= r.x
                    && mx < r.x.saturating_add(r.width)
                    && my >= r.y
                    && my < r.y.saturating_add(r.height)
                {
                    return match btn {
                        SummaryBtn::ExportCsv => SummaryAction::ExportCsv,
                        SummaryBtn::OpenFolder => SummaryAction::OpenFolder,
                        SummaryBtn::BackToStreams => SummaryAction::BackToStreams,
                        SummaryBtn::NewStreamer => SummaryAction::NewStreamer,
                        SummaryBtn::Quit => SummaryAction::Quit,
                    };
                }
            }
        }
        SummaryAction::None
    }
}

pub fn render_summary(f: &mut Frame, snap: &DashboardSnapshot, ui: &mut SummaryUiState) {
    let area = f.area();
    f.render_widget(Clear, area);
    f.render_widget(
        Block::default().style(Style::default().bg(Color::Rgb(12, 15, 22))),
        area,
    );

    let outer = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(Color::Cyan))
        .title(Span::styled(
            format!(" Парсер остановлен — Итоги сессии @{} ", snap.streamer),
            Style::default()
                .fg(Color::Cyan)
                .add_modifier(Modifier::BOLD),
        ))
        .style(Style::default().bg(Color::Rgb(16, 20, 28)).fg(Color::White));
    let inner = outer.inner(area);
    f.render_widget(outer, area);

    let rows = Layout::default()
        .direction(Direction::Vertical)
        .margin(1)
        .constraints([
            Constraint::Length(7), // KPI summary
            Constraint::Min(6),    // Top gifters + spammers
            Constraint::Length(10), // DB & file paths
            Constraint::Length(2), // toast
            Constraint::Length(3), // action buttons
        ])
        .split(inner);

    // Summary stats grid
    let total_likes = snap.total_likes_accumulated.max(snap.total_likes_room);
    let usd = snap.total_coins as f64 * snap.coin_usd_rate;
    let stat_lines = vec![
        Line::from(vec![
            Span::styled("Стример: ", Style::default().fg(Color::DarkGray)),
            Span::styled(format!("@{}", snap.streamer), Style::default().fg(Color::White).add_modifier(Modifier::BOLD)),
            Span::styled("   Комната: ", Style::default().fg(Color::DarkGray)),
            Span::raw(if snap.room_id.is_empty() { "—" } else { &snap.room_id }),
            Span::styled("   Старт: ", Style::default().fg(Color::DarkGray)),
            Span::raw(&snap.started_at_str),
            Span::styled("   Стоп: ", Style::default().fg(Color::DarkGray)),
            Span::raw(&ui.ended_at),
            Span::styled("   Время работы: ", Style::default().fg(Color::DarkGray)),
            Span::styled(
                format_uptime(snap.uptime_secs),
                Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD),
            ),
        ]),
        Line::from(""),
        Line::from(vec![
            Span::styled("Зрители: ", Style::default().fg(Color::Cyan)),
            Span::styled(
                format!("пик {} | средн. {:.0} | сейчас {} | входов: {} | уник. профилей: {}",
                    snap.peak_viewers, snap.avg_viewers, snap.current_viewers, snap.total_joins, snap.unique_viewers_seen),
                Style::default().fg(Color::White),
            ),
        ]),
        Line::from(vec![
            Span::styled("Сообщения: ", Style::default().fg(Color::LightBlue)),
            Span::styled(
                format!("{} всего | {} уникальных | {} дублей | {} писали | пик {:.1}/с | удал.: {}",
                    snap.total_messages, snap.unique_messages_global, snap.duplicate_messages_global,
                    snap.unique_chatters, snap.peak_msgs_per_sec, snap.deleted_messages),
                Style::default().fg(Color::White),
            ),
        ]),
        Line::from(vec![
            Span::styled("Подарки: ", Style::default().fg(Color::Yellow)),
            Span::styled(
                format!("{} монет (≈ ${usd:.2}) | {} подарков ({} шт) | сундуков: {}",
                    snap.total_coins, snap.total_gifts_final, snap.total_gift_items, snap.total_envelopes),
                Style::default().fg(Color::LightYellow).add_modifier(Modifier::BOLD),
            ),
        ]),
        Line::from(vec![
            Span::styled("Активность: ", Style::default().fg(Color::LightMagenta)),
            Span::styled(
                format!("{total_likes} лайков | {} подписок | {} репостов | {} sub | {} спамеров | {} событий | {} снимков 1с",
                    snap.total_follows, snap.total_shares, snap.total_subscribes,
                    snap.total_spammers, snap.total_events_raw, snap.storage.metrics_written),
                Style::default().fg(Color::White),
            ),
        ]),
    ];
    let stat_box = Paragraph::new(stat_lines).wrap(Wrap { trim: false }).block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::Rgb(60, 85, 115)))
            .title(Span::styled(" Итоговая статистика ", Style::default().fg(Color::Cyan))),
    );
    f.render_widget(stat_box, rows[0]);

    // Top 5 Gifters + Top 5 Spammers + Top 5 Chatters
    let cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Percentage(36),
            Constraint::Percentage(34),
            Constraint::Percentage(30),
        ])
        .split(rows[1]);

    let gf_rows: Vec<Row> = snap
        .top_gifters
        .iter()
        .take(5)
        .map(|g| {
            Row::new(vec![
                Cell::from(g.handle.clone()).style(Style::default().fg(Color::Yellow)),
                Cell::from(format!("{} монет", g.coins_spent)).style(Style::default().fg(Color::LightYellow)),
                Cell::from(format!("{} шт", g.gift_items)),
            ])
        })
        .collect();
    let gf_table = Table::new(
        gf_rows,
        [Constraint::Percentage(48), Constraint::Percentage(34), Constraint::Percentage(18)],
    )
    .header(Row::new(vec!["Даритель", "Сумма", "Кол"]).style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)))
    .block(Block::default().borders(Borders::ALL).border_style(Style::default().fg(Color::Rgb(110, 90, 40))).title(" Топ-5 дарителей "));
    f.render_widget(gf_table, cols[0]);

    let sp_rows: Vec<Row> = snap
        .top_spammers
        .iter()
        .take(5)
        .map(|s| {
            Row::new(vec![
                Cell::from(s.handle.clone()).style(Style::default().fg(Color::LightRed)),
                Cell::from(s.total_msgs.to_string()),
                Cell::from(s.reason.clone()),
            ])
        })
        .collect();
    let sp_table = Table::new(
        sp_rows,
        [Constraint::Percentage(38), Constraint::Length(6), Constraint::Percentage(52)],
    )
    .header(Row::new(vec!["Спамер", "Сообщ", "Причина"]).style(Style::default().fg(Color::LightRed).add_modifier(Modifier::BOLD)))
    .block(Block::default().borders(Borders::ALL).border_style(Style::default().fg(Color::Rgb(110, 50, 50))).title(" Топ-5 спамеров "));
    f.render_widget(sp_table, cols[1]);

    let ch_rows: Vec<Row> = snap
        .top_chatters
        .iter()
        .take(5)
        .map(|c| {
            Row::new(vec![
                Cell::from(c.handle.clone()).style(Style::default().fg(Color::LightBlue)),
                Cell::from(c.msgs.to_string()),
                Cell::from(c.unique_msgs.to_string()).style(Style::default().fg(Color::LightGreen)),
            ])
        })
        .collect();
    let ch_table = Table::new(
        ch_rows,
        [Constraint::Percentage(58), Constraint::Percentage(21), Constraint::Percentage(21)],
    )
    .header(Row::new(vec!["Активный", "Всего", "Уник"]).style(Style::default().fg(Color::LightBlue).add_modifier(Modifier::BOLD)))
    .block(Block::default().borders(Borders::ALL).border_style(Style::default().fg(Color::Rgb(50, 70, 105))).title(" Топ-5 чатеров "));
    f.render_widget(ch_table, cols[2]);

    // DB & File paths box
    let st = &snap.storage;
    let path_lines = vec![
        Line::from(vec![
            Span::styled(" Общая БД зрителей (все ники, сообщ., подарки, входы): ", Style::default().fg(Color::LightGreen).add_modifier(Modifier::BOLD)),
            Span::styled(format!("({})", format_bytes(st.global_viewers_bytes)), Style::default().fg(Color::Gray)),
        ]),
        Line::from(Span::styled(format!("   {}", st.global_viewers_db_path), Style::default().fg(Color::White))),
        Line::from(vec![
            Span::styled(" Общая БД стримеров (онлайн 1с, сообщ., подарки, аптайм): ", Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD)),
            Span::styled(format!("({})", format_bytes(st.global_streamers_bytes)), Style::default().fg(Color::Gray)),
        ]),
        Line::from(Span::styled(format!("   {}", st.global_streamers_db_path), Style::default().fg(Color::White))),
        Line::from(vec![
            Span::styled(" БД сессии: ", Style::default().fg(Color::Yellow)),
            Span::raw(format!("{}  ({})", st.db_path, format_bytes(st.db_bytes))),
        ]),
        Line::from(vec![
            Span::styled(" JSONL событий: ", Style::default().fg(Color::Yellow)),
            Span::raw(format!("{}  ({} строк, {})", st.jsonl_path, st.jsonl_written, format_bytes(st.jsonl_bytes))),
        ]),
        Line::from(vec![
            Span::styled(" JSONL метрик (1с): ", Style::default().fg(Color::Yellow)),
            Span::raw(format!("{}  ({} снимков, {})", st.metrics_jsonl_path, st.metrics_written, format_bytes(st.metrics_jsonl_bytes))),
        ]),
        Line::from(vec![
            Span::styled(" Папка CSV экспорта: ", Style::default().fg(Color::DarkGray)),
            Span::raw(st.last_export.as_deref().unwrap_or("— (нажмите e)")),
        ]),
    ];
    let path_box = Paragraph::new(path_lines).wrap(Wrap { trim: false }).block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::LightGreen))
            .title(Span::styled(" Пути к сохранённым базам данных и файлам (все изменения записаны) ", Style::default().fg(Color::LightGreen).add_modifier(Modifier::BOLD))),
    );
    f.render_widget(path_box, rows[2]);

    // Toast
    let toast_txt = ui
        .toast
        .as_deref()
        .unwrap_or("Все базы данных сброшены на диск (SQLite WAL). Выберите действие ниже или кликните мышкой.");
    let toast_p = Paragraph::new(Line::from(Span::styled(
        toast_txt,
        Style::default().fg(if ui.toast.is_some() { Color::LightGreen } else { Color::DarkGray }),
    )))
    .alignment(Alignment::Center);
    f.render_widget(toast_p, rows[3]);

    // Action buttons
    ui.btn_rects.clear();
    let defs: Vec<(SummaryBtn, &str, Color)> = if ui.has_other_streams {
        vec![
            (SummaryBtn::BackToStreams, " [b] К стримам ", Color::Cyan),
            (SummaryBtn::ExportCsv, " [e] Экспорт CSV ", Color::LightGreen),
            (SummaryBtn::OpenFolder, " [d] Папка БД ", Color::White),
            (SummaryBtn::NewStreamer, " [n] +Стример ", Color::Yellow),
            (SummaryBtn::Quit, " [q] Выход ", Color::LightRed),
        ]
    } else {
        vec![
            (SummaryBtn::ExportCsv, " [e] Экспорт CSV ", Color::LightGreen),
            (SummaryBtn::OpenFolder, " [d] Открыть папку БД ", Color::Cyan),
            (SummaryBtn::NewStreamer, " [n] Новый стример ", Color::Yellow),
            (SummaryBtn::Quit, " [q] Выход ", Color::LightRed),
        ]
    };
    let pct = (100 / defs.len() as u16).max(10);
    let constraints: Vec<Constraint> = (0..defs.len()).map(|_| Constraint::Percentage(pct)).collect();
    let btn_cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints(constraints)
        .split(rows[4]);
    for (i, (btn, label, col)) in defs.iter().enumerate() {
        ui.btn_rects.push((*btn, btn_cols[i]));
        let p = Paragraph::new(Line::from(Span::styled(
            *label,
            Style::default().fg(*col).add_modifier(Modifier::BOLD),
        )))
        .alignment(Alignment::Center)
        .block(
            Block::default()
                .borders(Borders::ALL)
                .border_style(Style::default().fg(*col)),
        );
        f.render_widget(p, btn_cols[i]);
    }
}
