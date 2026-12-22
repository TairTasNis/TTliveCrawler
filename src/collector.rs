use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{Local, Utc};
use piratetok_live_rs::helpers::gift_streak::GiftStreakTracker;
use piratetok_live_rs::helpers::like_accumulator::LikeAccumulator;
use piratetok_live_rs::http::api::{fetch_room_audience, fetch_room_info, fetch_room_id, AnchorId, FetchParams};
use piratetok_live_rs::http::ttwid::{fetch_ttwid, TtwidRequest};
use piratetok_live_rs::http::ua::{random_ua, system_locale, system_timezone};
use piratetok_live_rs::reconnect::{judge, ReconnectBudget, SessionAction, SessionExit, Verdict};
use piratetok_live_rs::structs::config::{CdnEndpoint, Endpoints};
use piratetok_live_rs::structs::TikTokLiveEvent;
use piratetok_live_rs::websocket::connection::{run_websocket, WsSession};
use serde_json::json;
use tokio::sync::{mpsc, watch};

use crate::config::AppConfig;
use crate::extract::{
    event_type_name, extract_audience_viewer, extract_chat, extract_gift, extract_viewer,
    render_text,
};
use crate::ipc::IpcBroadcaster;
use crate::models::{
    ConnectionState, FeedEvent, FeedKind, GenericEventRecord, JsonlEntry, RoomMeta, StorageCmd,
};
use crate::stats::StatsEngine;
use crate::storage::StorageHandle;

static FEED_SEQ: AtomicU64 = AtomicU64::new(1);

fn next_feed_id() -> u64 {
    FEED_SEQ.fetch_add(1, Ordering::Relaxed)
}

fn now_time_str() -> String {
    Local::now().format("%H:%M:%S").to_string()
}

fn now_ms() -> i64 {
    Utc::now().timestamp_millis()
}

fn push_jsonl(storage: &StorageHandle, session_id: &str, event_type: &str, payload: serde_json::Value) {
    storage.send(StorageCmd::Jsonl(JsonlEntry {
        session_id: session_id.to_string(),
        received_at: Local::now().to_rfc3339(),
        timestamp_ms: now_ms(),
        event_type: event_type.to_string(),
        payload,
    }));
}

fn build_wss_url(cdn: &CdnEndpoint, room_id: &str, tz: &str, lang: &str, region: &str) -> String {
    let browser_lang = format!("{lang}-{region}");
    let last_rtt = format!("{:.3}", 120.0);
    let tz_clean = tz.replace('/', "%2F").replace(' ', "%20");
    format!(
        "wss://{}/webcast/im/ws_proxy/ws_reuse_supplement/?version_code=180800&device_platform=web&cookie_enabled=true&screen_width=1920&screen_height=1080&browser_language={browser_lang}&browser_platform=Linux%20x86_64&browser_name=Mozilla&browser_version=5.0%20(X11)&browser_online=true&tz_name={tz_clean}&app_name=tiktok_web&sup_ws_ds_opt=1&update_version_code=2.0.0&compress=gzip&webcast_language={lang}&ws_direct=1&aid=1988&live_id=12&app_language={lang}&client_enter=1&room_id={room_id}&identity=audience&history_comment_count=6&last_rtt={last_rtt}&heartbeat_duration=10000&resp_content_type=protobuf&did_rule=3",
        cdn.host()
    )
}

async fn fetch_ttwid_reliable(
    user_agent: &str,
    proxy: Option<&str>,
    timeout: Duration,
) -> Result<(String, &'static str), String> {
    // TikTok now reliably issues ttwid on /live (often omits it on /).
    // Try /live first, then fall back to /.
    let mut last_err = String::new();
    for url in ["https://www.tiktok.com/live", "https://www.tiktok.com/"] {
        let req = TtwidRequest {
            url,
            timeout,
            user_agent,
            proxy,
            attempts: 3,
            retry_delay: Duration::from_millis(600),
        };
        match fetch_ttwid(&req).await {
            Ok(token) => return Ok((token, url)),
            Err(e) => last_err = format!("{url}: {e}"),
        }
    }
    Err(last_err)
}

fn cdn_cycle(initial: CdnEndpoint) -> [CdnEndpoint; 3] {
    match initial {
        CdnEndpoint::Global => [CdnEndpoint::Global, CdnEndpoint::Eu, CdnEndpoint::Us],
        CdnEndpoint::Eu => [CdnEndpoint::Eu, CdnEndpoint::Global, CdnEndpoint::Us],
        CdnEndpoint::Us => [CdnEndpoint::Us, CdnEndpoint::Global, CdnEndpoint::Eu],
    }
}

fn spawn_reliable_stream(
    cfg: AppConfig,
    username: String,
    room_id: String,
    stats: Arc<Mutex<StatsEngine>>,
    ipc: IpcBroadcaster,
    tx: mpsc::Sender<TikTokLiveEvent>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let (lang, region) = system_locale();
        let tz = system_timezone();
        let accept_lang = format!("{lang}-{region},{lang};q=0.9");
        let proxy_opt = if cfg.proxy.trim().is_empty() {
            None
        } else {
            Some(cfg.proxy.trim().to_string())
        };
        let extra_cookies = if cfg.cookies.trim().is_empty() {
            None
        } else {
            Some(cfg.cookies.trim().to_string())
        };
        let cdns = cdn_cycle(cfg.cdn.to_cdn());
        let mut cdn_idx: usize = 0;
        let mut held_session: Option<(String, String)> = None;
        let mut budget = ReconnectBudget::new(cfg.max_retries);

        let _ = tx.send(TikTokLiveEvent::Connected { room_id: room_id.clone() }).await;

        loop {
            let (ttwid, ua) = match held_session.take() {
                Some(pair) => pair,
                None => {
                    let ua = random_ua().to_string();
                    {
                        let mut st = stats.lock().unwrap();
                        st.status_note = format!("Получение ttwid для @{username}...");
                        ipc.send_header(st.feed_header());
                    }
                    match fetch_ttwid_reliable(&ua, proxy_opt.as_deref(), Duration::from_secs(12)).await {
                        Ok((token, src)) => {
                            let mut st = stats.lock().unwrap();
                            st.push_log(format!("ttwid получен с {src} ({} байт)", token.len()));
                            (token, ua)
                        }
                        Err(err) => {
                            let (attempt, delay) = {
                                let mut st = stats.lock().unwrap();
                                st.push_log(format!("Ошибка ttwid: {err}"));
                                st.status_note = format!("Нет ttwid: {err}");
                                match budget.record(judge(SessionExit::NoTtwid, Duration::ZERO).end) {
                                    Verdict::Retry { attempt, delay } => (attempt, delay),
                                    Verdict::GiveUp { .. } => break,
                                }
                            };
                            let _ = tx.send(TikTokLiveEvent::Reconnecting {
                                attempt,
                                max_retries: cfg.max_retries,
                                delay_secs: delay.as_secs(),
                            }).await;
                            tokio::time::sleep(delay).await;
                            continue;
                        }
                    }
                }
            };

            let cdn = &cdns[cdn_idx % cdns.len()];
            let ws_url = build_wss_url(cdn, &room_id, &tz, &lang, &region);
            let cookies = match &extra_cookies {
                Some(extra) => format!("ttwid={ttwid}; {extra}"),
                None => format!("ttwid={ttwid}"),
            };
            {
                let mut st = stats.lock().unwrap();
                st.push_log(format!("Подключение WSS ({})...", cdn.host()));
            }

            let ws_session = WsSession {
                url: &ws_url,
                cookies: &cookies,
                user_agent: &ua,
                room_id: &room_id,
                heartbeat_interval: Duration::from_secs(10),
                stale_timeout: Duration::from_secs(cfg.stale_timeout_secs),
                proxy: proxy_opt.as_deref(),
                accept_language: &accept_lang,
            };

            let started = std::time::Instant::now();
            let result = run_websocket(&ws_session, tx.clone()).await;
            let lived = started.elapsed();

            let (exit, err_note) = match result {
                Ok(()) => (SessionExit::Closed, format!("WSS закрылся через {}с", lived.as_secs())),
                Err(piratetok_live_rs::errors::TikTokLiveError::DeviceBlocked) => {
                    cdn_idx = cdn_idx.wrapping_add(1);
                    (SessionExit::DeviceBlocked, "DEVICE_BLOCKED (смена CDN)".to_string())
                }
                Err(e) => {
                    cdn_idx = cdn_idx.wrapping_add(1);
                    (SessionExit::Errored, format!("WSS: {e}"))
                }
            };

            let judgement = judge(exit, lived);
            if matches!(judgement.session, SessionAction::Keep) {
                held_session = Some((ttwid, ua));
            }
            {
                let mut st = stats.lock().unwrap();
                st.push_log(format!("Отключено ({err_note})"));
            }

            let (attempt, delay) = match budget.record(judgement.end) {
                Verdict::Retry { attempt, delay } => (attempt, delay),
                Verdict::GiveUp { attempt } => {
                    let mut st = stats.lock().unwrap();
                    st.push_log(format!("Превышен лимит попыток ({attempt}/{})", cfg.max_retries));
                    break;
                }
            };
            {
                let mut st = stats.lock().unwrap();
                st.status_note = format!("{err_note} — повтор {attempt}/{}", cfg.max_retries);
            }
            if tx.send(TikTokLiveEvent::Reconnecting {
                attempt,
                max_retries: cfg.max_retries,
                delay_secs: delay.as_secs(),
            }).await.is_err() {
                break;
            }
            tokio::time::sleep(delay).await;
        }
        let _ = tx.send(TikTokLiveEvent::Disconnected).await;
    })
}

pub async fn run_collector(
    cfg: AppConfig,
    session_id: String,
    stats: Arc<Mutex<StatsEngine>>,
    storage: StorageHandle,
    ipc: IpcBroadcaster,
    mut cancel_rx: watch::Receiver<bool>,
) {
    let username = cfg.clean_streamer();
    {
        let mut s = stats.lock().unwrap();
        s.state = ConnectionState::Connecting;
        s.status_note = format!("Поиск комнаты @{username}...");
        s.push_log(format!("Подключение к @{username} (CDN: {})", cfg.cdn.label()));
        ipc.send_header(s.feed_header());
    }

    let endpoints = Endpoints::tiktok();
    let params = FetchParams {
        timeout: Duration::from_secs(15),
        cookies: if cfg.cookies.trim().is_empty() { None } else { Some(cfg.cookies.trim()) },
        user_agent: None,
        proxy: if cfg.proxy.trim().is_empty() { None } else { Some(cfg.proxy.trim()) },
        language: None,
        region: None,
        endpoints: &endpoints,
    };

    let room_id = tokio::select! {
        res = fetch_room_id(&username, params) => match res {
            Ok(r) => r.room_id,
            Err(e) => {
                let mut st = stats.lock().unwrap();
                st.state = ConnectionState::Error;
                st.status_note = format!("Ошибка: {e}");
                st.push_log(format!("ОШИБКА получения комнаты: {e}"));
                ipc.send_header(st.feed_header());
                return;
            }
        },
        _ = cancel_rx.changed() => {
            return;
        }
    };

    let (ev_tx, mut ev_rx) = mpsc::channel::<TikTokLiveEvent>(512);
    let stream_task = spawn_reliable_stream(
        cfg.clone(),
        username.clone(),
        room_id,
        stats.clone(),
        ipc.clone(),
        ev_tx,
    );

    let mut gift_tracker = GiftStreakTracker::new();
    let mut like_acc = LikeAccumulator::new();
    let mut audience_handle: Option<tokio::task::JoinHandle<()>> = None;
    let mut stats_tick = tokio::time::interval(Duration::from_secs(2));
    let mut snap_tick = tokio::time::interval(Duration::from_secs(1));

    loop {
        tokio::select! {
            _ = cancel_rx.changed() => {
                if *cancel_rx.borrow() {
                    break;
                }
            }
            _ = stats_tick.tick() => {
                let header = {
                    let mut st = stats.lock().unwrap();
                    st.advance_buckets();
                    st.feed_header()
                };
                ipc.send_header(header);
            }
            _ = snap_tick.tick() => {
                let snapshot = {
                    let mut st = stats.lock().unwrap();
                    st.telemetry_snapshot(now_ms())
                };
                storage.send(StorageCmd::StatsSnapshot(snapshot));
            }
            ev_opt = ev_rx.recv() => {
                let event = match ev_opt {
                    Some(e) => e,
                    None => {
                        let mut st = stats.lock().unwrap();
                        if st.state != ConnectionState::Ended {
                            st.state = ConnectionState::Disconnected;
                        }
                        st.status_note = "Соединение закрыто".to_string();
                        st.push_log("Канал событий закрыт");
                        ipc.send_header(st.feed_header());
                        break;
                    }
                };

                // If we were in Reconnecting state and ANY real stream event arrives, immediately switch back to Live!
                if !matches!(
                    event,
                    TikTokLiveEvent::Reconnecting { .. }
                        | TikTokLiveEvent::Disconnected
                        | TikTokLiveEvent::LiveEnded(_)
                ) {
                    let mut st = stats.lock().unwrap();
                    if st.state == ConnectionState::Reconnecting {
                        st.state = ConnectionState::Live;
                        st.status_note = format!("Комната {} (восстановлено)", st.room_id);
                        st.push_log("Связь со стримом восстановлена!");
                        ipc.send_header(st.feed_header());
                    }
                }

                let ev_name = event_type_name(&event);
                let ts_now = now_ms();

                match event {
                    TikTokLiveEvent::Connected { room_id } => {
                        {
                            let mut st = stats.lock().unwrap();
                            st.state = ConnectionState::Live;
                            st.room_id = room_id.clone();
                            st.status_note = format!("Комната {room_id}");
                            st.push_log(format!("ПОДКЛЮЧЕНО! room_id={room_id}"));
                            ipc.send_header(st.feed_header());
                        }
                        push_jsonl(&storage, &session_id, ev_name, json!({ "room_id": room_id }));
                        ipc.send_event(FeedEvent {
                            id: next_feed_id(),
                            time_str: now_time_str(),
                            kind: FeedKind::System,
                            username: "SYSTEM".into(),
                            nickname: String::new(),
                            badges: String::new(),
                            text: format!("Подключено к @{username} (room_id: {room_id})"),
                            coins: 0,
                            unit_coins: 0,
                            repeat_count: 0,
                            gift_name: String::new(),
                            is_spam: false,
                            spam_reason: String::new(),
                            is_duplicate: false,
                        });

                        // Fetch room info & start periodic audience polling
                        let room_id_info = room_id.clone();
                        let cfg_info = cfg.clone();
                        let stats_info = stats.clone();
                        let storage_info = storage.clone();
                        let sid_info = session_id.clone();
                        tokio::spawn(async move {
                            let endpoints = Endpoints::tiktok();
                            let params = FetchParams {
                                timeout: Duration::from_secs(12),
                                cookies: if cfg_info.cookies.trim().is_empty() { None } else { Some(cfg_info.cookies.trim()) },
                                user_agent: None,
                                proxy: if cfg_info.proxy.trim().is_empty() { None } else { Some(cfg_info.proxy.trim()) },
                                language: None,
                                region: None,
                                endpoints: &endpoints,
                            };
                            if let Ok(info) = fetch_room_info(&room_id_info, params).await {
                                let meta = RoomMeta {
                                    room_id: room_id_info.clone(),
                                    title: info.title.clone(),
                                    viewers: info.viewers,
                                    likes: info.likes,
                                    total_viewers: info.total_viewers,
                                    has_stream_urls: info.stream_url.is_some(),
                                    raw_json: info.raw_json.clone(),
                                };
                                {
                                    let mut st = stats_info.lock().unwrap();
                                    st.apply_room_meta(&meta);
                                    st.push_log(format!(
                                        "Инфо комнаты: '{}' | зрителей: {} | всего: {} | лайков: {}",
                                        meta.title, meta.viewers, meta.total_viewers, meta.likes
                                    ));
                                }
                                push_jsonl(&storage_info, &sid_info, "RoomInfo", json!({
                                    "room_id": room_id_info,
                                    "title": info.title,
                                    "viewers": info.viewers,
                                    "likes": info.likes,
                                    "total_viewers": info.total_viewers,
                                    "stream_url": info.stream_url,
                                }));
                                storage_info.send(StorageCmd::UpdateRoom(meta));
                            }
                        });

                        if audience_handle.is_none() && cfg.audience_poll_secs >= 5 {
                            let rid = room_id.clone();
                            let cfg_a = cfg.clone();
                            let stats_a = stats.clone();
                            let storage_a = storage.clone();
                            let sid_a = session_id.clone();
                            let mut cancel_a = cancel_rx.clone();
                            audience_handle = Some(tokio::spawn(async move {
                                let mut interval = tokio::time::interval(Duration::from_secs(cfg_a.audience_poll_secs));
                                loop {
                                    tokio::select! {
                                        _ = cancel_a.changed() => break,
                                        _ = interval.tick() => {
                                            let endpoints = Endpoints::tiktok();
                                            let params = FetchParams {
                                                timeout: Duration::from_secs(12),
                                                cookies: if cfg_a.cookies.trim().is_empty() { None } else { Some(cfg_a.cookies.trim()) },
                                                user_agent: None,
                                                proxy: if cfg_a.proxy.trim().is_empty() { None } else { Some(cfg_a.proxy.trim()) },
                                                language: None,
                                                region: None,
                                                endpoints: &endpoints,
                                            };
                                            if let Ok(aud) = fetch_room_audience(&rid, AnchorId::FromRoomInfo, params).await {
                                                let ts = now_ms();
                                                let count = aud.viewers.len();
                                                for av in &aud.viewers {
                                                    let snap = extract_audience_viewer(av);
                                                    {
                                                        let mut st = stats_a.lock().unwrap();
                                                        st.touch_viewer(&snap, Some(av.score));
                                                    }
                                                    storage_a.send(StorageCmd::ViewerStats {
                                                        viewer: snap,
                                                        timestamp_ms: ts,
                                                        add_like: 0,
                                                        add_join: 0,
                                                        add_follow: 0,
                                                        add_share: 0,
                                                        add_sub: 0,
                                                        audience_score: Some(av.score),
                                                    });
                                                }
                                                {
                                                    let mut st = stats_a.lock().unwrap();
                                                    st.record_viewer_count(aud.total, -1);
                                                    st.push_log(format!("Аудитория: {} всего, {} именованных (анон: {})", aud.total, count, aud.anonymous));
                                                }
                                                push_jsonl(&storage_a, &sid_a, "AudiencePoll", json!({
                                                    "total": aud.total,
                                                    "anonymous": aud.anonymous,
                                                    "named_count": count,
                                                    "viewers": aud.viewers,
                                                }));
                                            }
                                        }
                                    }
                                }
                            }));
                        }
                    }

                    TikTokLiveEvent::Reconnecting { attempt, max_retries, delay_secs } => {
                        let mut st = stats.lock().unwrap();
                        st.state = ConnectionState::Reconnecting;
                        if st.status_note.starts_with("Комната ") || st.status_note.is_empty() {
                            st.status_note = format!("Попытка {attempt}/{max_retries} через {delay_secs}с");
                        }
                        st.push_log(format!("Переподключение {attempt}/{max_retries} через {delay_secs}с"));
                        ipc.send_header(st.feed_header());
                    }

                    TikTokLiveEvent::Disconnected => {
                        let mut st = stats.lock().unwrap();
                        if st.state != ConnectionState::Ended {
                            st.state = ConnectionState::Disconnected;
                            st.status_note = "Отключено от стрима".into();
                        }
                        st.push_log("Поток отключён");
                        ipc.send_header(st.feed_header());
                        break;
                    }

                    TikTokLiveEvent::LiveEnded(ctrl) => {
                        {
                            let mut st = stats.lock().unwrap();
                            st.record_event_type(ev_name);
                            st.state = ConnectionState::Ended;
                            st.status_note = format!("Эфир завершён ({})", ctrl.tips);
                            st.push_log(format!("ЭФИР ЗАВЕРШЁН: action={} tips={}", ctrl.action, ctrl.tips));
                            ipc.send_header(st.feed_header());
                        }
                        push_jsonl(&storage, &session_id, ev_name, json!({
                            "action": ctrl.action,
                            "tips": ctrl.tips,
                        }));
                        ipc.send_event(FeedEvent {
                            id: next_feed_id(),
                            time_str: now_time_str(),
                            kind: FeedKind::System,
                            username: "SYSTEM".into(),
                            nickname: String::new(),
                            badges: String::new(),
                            text: format!("Стрим завершён ({})", ctrl.tips),
                            coins: 0,
                            unit_coins: 0,
                            repeat_count: 0,
                            gift_name: String::new(),
                            is_spam: false,
                            spam_reason: String::new(),
                            is_duplicate: false,
                        });
                    }

                    TikTokLiveEvent::Chat(msg) => {
                        let rec = extract_chat(&msg, ts_now);
                        let outcome = {
                            let mut st = stats.lock().unwrap();
                            st.record_event_type(ev_name);
                            st.record_chat(&rec)
                        };
                        push_jsonl(&storage, &session_id, ev_name, rec.raw_json.clone());
                        ipc.send_event(FeedEvent {
                            id: next_feed_id(),
                            time_str: now_time_str(),
                            kind: FeedKind::Chat,
                            username: rec.user.display_handle(),
                            nickname: rec.user.nickname.clone(),
                            badges: rec.user.badge_compact(),
                            text: rec.comment.clone(),
                            coins: 0,
                            unit_coins: 0,
                            repeat_count: 0,
                            gift_name: String::new(),
                            is_spam: outcome.is_spam_flagged,
                            spam_reason: outcome.spam_reason,
                            is_duplicate: outcome.is_duplicate_of_user,
                        });
                        storage.send(StorageCmd::Chat {
                            record: rec,
                            is_duplicate_of_user: outcome.is_duplicate_of_user,
                            is_unique_global: outcome.is_unique_global,
                            is_spam_flagged: outcome.is_spam_flagged,
                        });
                    }

                    TikTokLiveEvent::Gift(msg) => {
                        let streak = gift_tracker.process(&msg);
                        let active = gift_tracker.active_streaks();
                        let rec = extract_gift(&msg, &streak, ts_now);
                        {
                            let mut st = stats.lock().unwrap();
                            st.record_event_type(ev_name);
                            st.record_gift(&rec, active);
                        }
                        push_jsonl(&storage, &session_id, ev_name, rec.raw_json.clone());

                        // Show all finals, and ongoing combos with delta > 0
                        if rec.is_final || rec.delta_count > 0 {
                            let kind = if rec.is_final {
                                FeedKind::GiftFinal
                            } else {
                                FeedKind::GiftCombo
                            };
                            let text = if rec.is_final {
                                let to_part = if !rec.to_unique_id.is_empty() {
                                    format!(" → @{}", rec.to_unique_id)
                                } else if !rec.to_nickname.is_empty() {
                                    format!(" → {}", rec.to_nickname)
                                } else {
                                    String::new()
                                };
                                format!(
                                    "{} x{} — {} монет ({} за шт.){}",
                                    rec.gift_name,
                                    rec.repeat_count.max(1),
                                    rec.total_diamonds,
                                    rec.unit_diamonds,
                                    to_part
                                )
                            } else {
                                format!(
                                    "[КОМБО] {} +{} (всего x{}, +{} монет)",
                                    rec.gift_name,
                                    rec.delta_count,
                                    rec.repeat_count,
                                    rec.delta_diamonds
                                )
                            };
                            ipc.send_event(FeedEvent {
                                id: next_feed_id(),
                                time_str: now_time_str(),
                                kind,
                                username: rec.user.display_handle(),
                                nickname: rec.user.nickname.clone(),
                                badges: rec.user.badge_compact(),
                                text,
                                coins: if rec.is_final { rec.total_diamonds } else { rec.delta_diamonds },
                                unit_coins: rec.unit_diamonds,
                                repeat_count: rec.repeat_count.max(1),
                                gift_name: rec.gift_name.clone(),
                                is_spam: false,
                                spam_reason: String::new(),
                                is_duplicate: false,
                            });
                        }
                        storage.send(StorageCmd::Gift(rec));
                    }

                    TikTokLiveEvent::Like(msg) => {
                        let ls = like_acc.process(&msg);
                        let user = msg.user.as_ref().map(extract_viewer);
                        {
                            let mut st = stats.lock().unwrap();
                            st.record_event_type(ev_name);
                            st.record_like(
                                user.as_ref(),
                                ls.event_like_count as i64,
                                ls.total_like_count,
                                ls.accumulated_count,
                            );
                        }
                        let raw = json!({
                            "like_count": msg.like_count,
                            "total_like_count": msg.total_like_count,
                            "accumulated": ls.accumulated_count,
                            "heat_level": msg.room_message_heat_level,
                            "user": user.as_ref().map(|u| &u.raw_json),
                        });
                        push_jsonl(&storage, &session_id, ev_name, raw.clone());
                        if let Some(u) = &user {
                            storage.send(StorageCmd::ViewerStats {
                                viewer: u.clone(),
                                timestamp_ms: ts_now,
                                add_like: ls.event_like_count as i64,
                                add_join: 0,
                                add_follow: 0,
                                add_share: 0,
                                add_sub: 0,
                                audience_score: None,
                            });
                            if ls.event_like_count >= 5 {
                                ipc.send_event(FeedEvent {
                                    id: next_feed_id(),
                                    time_str: now_time_str(),
                                    kind: FeedKind::Like,
                                    username: u.display_handle(),
                                    nickname: u.nickname.clone(),
                                    badges: u.badge_compact(),
                                    text: format!("+{} лайков (всего: {})", ls.event_like_count, ls.total_like_count),
                                    coins: 0,
                                    unit_coins: 0,
                                    repeat_count: ls.event_like_count,
                                    gift_name: String::new(),
                                    is_spam: false,
                                    spam_reason: String::new(),
                                    is_duplicate: false,
                                });
                            }
                        }
                    }

                    TikTokLiveEvent::Join(msg) => {
                        let user = msg.user.as_ref().map(extract_viewer);
                        {
                            let mut st = stats.lock().unwrap();
                            st.record_event_type(ev_name);
                            st.record_join(user.as_ref());
                            if msg.member_count > 0 {
                                st.record_viewer_count(msg.member_count as i64, -1);
                            }
                        }
                        let raw = json!({
                            "member_count": msg.member_count,
                            "action": msg.action,
                            "enter_type": msg.enter_type,
                            "is_top_user": msg.is_top_user,
                            "top_user_no": msg.top_user_no,
                            "client_enter_source": msg.client_enter_source,
                            "user": user.as_ref().map(|u| &u.raw_json),
                        });
                        push_jsonl(&storage, &session_id, ev_name, raw.clone());
                        if let Some(u) = user {
                            storage.send(StorageCmd::ViewerStats {
                                viewer: u.clone(),
                                timestamp_ms: ts_now,
                                add_like: 0,
                                add_join: 1,
                                add_follow: 0,
                                add_share: 0,
                                add_sub: 0,
                                audience_score: None,
                            });
                            if cfg.show_joins_in_feed {
                                ipc.send_event(FeedEvent {
                                    id: next_feed_id(),
                                    time_str: now_time_str(),
                                    kind: FeedKind::Join,
                                    username: u.display_handle(),
                                    nickname: u.nickname.clone(),
                                    badges: u.badge_compact(),
                                    text: format!("зашёл на стрим (зрителей: {})", msg.member_count),
                                    coins: 0,
                                    unit_coins: 0,
                                    repeat_count: 0,
                                    gift_name: String::new(),
                                    is_spam: false,
                                    spam_reason: String::new(),
                                    is_duplicate: false,
                                });
                            }
                        }
                    }

                    TikTokLiveEvent::Follow(msg) => {
                        let user = msg.user.as_ref().map(extract_viewer);
                        {
                            let mut st = stats.lock().unwrap();
                            st.record_event_type(ev_name);
                            st.record_follow(user.as_ref());
                        }
                        let raw = json!({
                            "action": msg.action,
                            "follow_count": msg.follow_count,
                            "user": user.as_ref().map(|u| &u.raw_json),
                        });
                        push_jsonl(&storage, &session_id, ev_name, raw.clone());
                        let (handle, nick, badges) = user
                            .as_ref()
                            .map(|u| (u.display_handle(), u.nickname.clone(), u.badge_compact()))
                            .unwrap_or(("unknown".into(), String::new(), String::new()));
                        ipc.send_event(FeedEvent {
                            id: next_feed_id(),
                            time_str: now_time_str(),
                            kind: FeedKind::Follow,
                            username: handle,
                            nickname: nick,
                            badges,
                            text: "подписался на стримера!".into(),
                            coins: 0,
                            unit_coins: 0,
                            repeat_count: 0,
                            gift_name: String::new(),
                            is_spam: false,
                            spam_reason: String::new(),
                            is_duplicate: false,
                        });
                        if let Some(u) = user {
                            storage.send(StorageCmd::ViewerStats {
                                viewer: u.clone(),
                                timestamp_ms: ts_now,
                                add_like: 0,
                                add_join: 0,
                                add_follow: 1,
                                add_share: 0,
                                add_sub: 0,
                                audience_score: None,
                            });
                            storage.send(StorageCmd::GenericEvent(GenericEventRecord {
                                event_type: ev_name.into(),
                                timestamp_ms: ts_now,
                                user: Some(u),
                                summary: "Подписка".into(),
                                raw_json: raw,
                            }));
                        }
                    }

                    TikTokLiveEvent::Share(msg) => {
                        let user = msg.user.as_ref().map(extract_viewer);
                        {
                            let mut st = stats.lock().unwrap();
                            st.record_event_type(ev_name);
                            st.record_share(user.as_ref());
                        }
                        let raw = json!({
                            "share_type": msg.share_type,
                            "share_target": msg.share_target,
                            "share_count": msg.share_count,
                            "user": user.as_ref().map(|u| &u.raw_json),
                        });
                        push_jsonl(&storage, &session_id, ev_name, raw.clone());
                        let (handle, nick, badges) = user
                            .as_ref()
                            .map(|u| (u.display_handle(), u.nickname.clone(), u.badge_compact()))
                            .unwrap_or(("unknown".into(), String::new(), String::new()));
                        ipc.send_event(FeedEvent {
                            id: next_feed_id(),
                            time_str: now_time_str(),
                            kind: FeedKind::Share,
                            username: handle,
                            nickname: nick,
                            badges,
                            text: if msg.share_target.is_empty() {
                                "поделился стримом".into()
                            } else {
                                format!("поделился стримом ({})", msg.share_target)
                            },
                            coins: 0,
                            unit_coins: 0,
                            repeat_count: msg.share_count,
                            gift_name: String::new(),
                            is_spam: false,
                            spam_reason: String::new(),
                            is_duplicate: false,
                        });
                        if let Some(u) = user {
                            storage.send(StorageCmd::ViewerStats {
                                viewer: u.clone(),
                                timestamp_ms: ts_now,
                                add_like: 0,
                                add_join: 0,
                                add_follow: 0,
                                add_share: 1,
                                add_sub: 0,
                                audience_score: None,
                            });
                            storage.send(StorageCmd::GenericEvent(GenericEventRecord {
                                event_type: ev_name.into(),
                                timestamp_ms: ts_now,
                                user: Some(u),
                                summary: format!("Поделился ({})", msg.share_target),
                                raw_json: raw,
                            }));
                        }
                    }

                    TikTokLiveEvent::RoomUserSeq(msg) => {
                        {
                            let mut st = stats.lock().unwrap();
                            st.record_event_type(ev_name);
                            st.record_viewer_count(msg.viewer_count, msg.total_user);
                        }
                        let mut top_list = Vec::new();
                        for c in msg.top_viewers() {
                            if let Some(u) = &c.user {
                                let vs = extract_viewer(u);
                                {
                                    let mut st = stats.lock().unwrap();
                                    st.touch_viewer(&vs, Some(c.score));
                                }
                                storage.send(StorageCmd::ViewerStats {
                                    viewer: vs.clone(),
                                    timestamp_ms: ts_now,
                                    add_like: 0,
                                    add_join: 0,
                                    add_follow: 0,
                                    add_share: 0,
                                    add_sub: 0,
                                    audience_score: Some(c.score),
                                });
                                top_list.push(json!({
                                    "rank": c.rank,
                                    "score": c.score,
                                    "delta": c.delta,
                                    "unique_id": vs.unique_id,
                                    "nickname": vs.nickname,
                                    "user_id": vs.user_id,
                                }));
                            }
                        }
                        push_jsonl(&storage, &session_id, ev_name, json!({
                            "viewer_count": msg.viewer_count,
                            "total_user": msg.total_user,
                            "popularity": msg.popularity,
                            "anonymous": msg.anonymous,
                            "top_viewers": top_list,
                        }));
                    }

                    TikTokLiveEvent::SubNotify(msg) => {
                        let user = msg.user.as_ref().or(msg.sender.as_ref()).map(extract_viewer);
                        {
                            let mut st = stats.lock().unwrap();
                            st.record_event_type(ev_name);
                            st.record_subscribe(user.as_ref());
                        }
                        let raw = json!({
                            "sub_month": msg.sub_month,
                            "subscribe_type": msg.subscribe_type,
                            "user": user.as_ref().map(|u| &u.raw_json),
                        });
                        push_jsonl(&storage, &session_id, ev_name, raw.clone());
                        let (handle, nick, badges) = user
                            .as_ref()
                            .map(|u| (u.display_handle(), u.nickname.clone(), u.badge_compact()))
                            .unwrap_or(("unknown".into(), String::new(), String::new()));
                        ipc.send_event(FeedEvent {
                            id: next_feed_id(),
                            time_str: now_time_str(),
                            kind: FeedKind::Subscribe,
                            username: handle,
                            nickname: nick,
                            badges,
                            text: format!("ПОДПИСКА (Sub)! мес: {}", msg.sub_month),
                            coins: 0,
                            unit_coins: 0,
                            repeat_count: msg.sub_month,
                            gift_name: String::new(),
                            is_spam: false,
                            spam_reason: String::new(),
                            is_duplicate: false,
                        });
                        if let Some(u) = user {
                            storage.send(StorageCmd::ViewerStats {
                                viewer: u.clone(),
                                timestamp_ms: ts_now,
                                add_like: 0,
                                add_join: 0,
                                add_follow: 0,
                                add_share: 0,
                                add_sub: 1,
                                audience_score: None,
                            });
                            storage.send(StorageCmd::GenericEvent(GenericEventRecord {
                                event_type: ev_name.into(),
                                timestamp_ms: ts_now,
                                user: Some(u),
                                summary: format!("Подписка мес.{}", msg.sub_month),
                                raw_json: raw,
                            }));
                        }
                    }

                    TikTokLiveEvent::Envelope(msg) => {
                        {
                            let mut st = stats.lock().unwrap();
                            st.record_event_type(ev_name);
                            st.total_envelopes += 1;
                        }
                        if let Some(env) = msg.envelope_info {
                            let raw = json!({
                                "envelope_id": env.envelope_id,
                                "send_user_name": env.send_user_name,
                                "send_user_id": env.send_user_id,
                                "diamond_count": env.diamond_count,
                                "people_count": env.people_count,
                                "unpack_at": env.unpack_at,
                            });
                            push_jsonl(&storage, &session_id, ev_name, raw.clone());
                            ipc.send_event(FeedEvent {
                                id: next_feed_id(),
                                time_str: now_time_str(),
                                kind: FeedKind::Envelope,
                                username: env.send_user_name,
                                nickname: String::new(),
                                badges: String::new(),
                                text: format!("СУНДУК! {} монет для {} чел.", env.diamond_count, env.people_count),
                                coins: env.diamond_count as i64,
                                unit_coins: env.diamond_count as i64,
                                repeat_count: env.people_count,
                                gift_name: "Сундук".into(),
                                is_spam: false,
                                spam_reason: String::new(),
                                is_duplicate: false,
                            });
                            storage.send(StorageCmd::GenericEvent(GenericEventRecord {
                                event_type: ev_name.into(),
                                timestamp_ms: ts_now,
                                user: None,
                                summary: format!("Сундук {} монет / {} чел.", env.diamond_count, env.people_count),
                                raw_json: raw,
                            }));
                        }
                    }

                    TikTokLiveEvent::EmoteChat(msg) => {
                        let user = msg.user.as_ref().map(extract_viewer);
                        let emotes: Vec<String> = msg
                            .emote_list
                            .iter()
                            .filter_map(|e| e.emote.as_ref().map(|d| d.emote_id.clone()))
                            .collect();
                        {
                            let mut st = stats.lock().unwrap();
                            st.record_event_type(ev_name);
                            if let Some(u) = &user {
                                st.touch_viewer(u, None);
                            }
                        }
                        let raw = json!({
                            "emotes": emotes,
                            "user": user.as_ref().map(|u| &u.raw_json),
                        });
                        push_jsonl(&storage, &session_id, ev_name, raw.clone());
                        if let Some(u) = user {
                            ipc.send_event(FeedEvent {
                                id: next_feed_id(),
                                time_str: now_time_str(),
                                kind: FeedKind::Emote,
                                username: u.display_handle(),
                                nickname: u.nickname.clone(),
                                badges: u.badge_compact(),
                                text: format!("[стикеры: {}]", emotes.join(", ")),
                                coins: 0,
                                unit_coins: 0,
                                repeat_count: 0,
                                gift_name: String::new(),
                                is_spam: false,
                                spam_reason: String::new(),
                                is_duplicate: false,
                            });
                            storage.send(StorageCmd::GenericEvent(GenericEventRecord {
                                event_type: ev_name.into(),
                                timestamp_ms: ts_now,
                                user: Some(u),
                                summary: format!("Эмодзи: {}", emotes.join(",")),
                                raw_json: raw,
                            }));
                        }
                    }

                    TikTokLiveEvent::QuestionNew(msg) => {
                        {
                            let mut st = stats.lock().unwrap();
                            st.record_event_type(ev_name);
                        }
                        if let Some(q) = msg.details {
                            let user = q.user.as_ref().map(extract_viewer);
                            let raw = json!({
                                "question_id": q.question_id,
                                "question_text": q.question_text,
                                "answer_status": q.answer_status,
                                "user": user.as_ref().map(|u| &u.raw_json),
                            });
                            push_jsonl(&storage, &session_id, ev_name, raw.clone());
                            let (handle, nick, badges) = user
                                .as_ref()
                                .map(|u| (u.display_handle(), u.nickname.clone(), u.badge_compact()))
                                .unwrap_or(("unknown".into(), String::new(), String::new()));
                            ipc.send_event(FeedEvent {
                                id: next_feed_id(),
                                time_str: now_time_str(),
                                kind: FeedKind::Question,
                                username: handle,
                                nickname: nick,
                                badges,
                                text: format!("ВОПРОС: {}", q.question_text),
                                coins: 0,
                                unit_coins: 0,
                                repeat_count: 0,
                                gift_name: String::new(),
                                is_spam: false,
                                spam_reason: String::new(),
                                is_duplicate: false,
                            });
                            storage.send(StorageCmd::GenericEvent(GenericEventRecord {
                                event_type: ev_name.into(),
                                timestamp_ms: ts_now,
                                user,
                                summary: q.question_text,
                                raw_json: raw,
                            }));
                        }
                    }

                    TikTokLiveEvent::Caption(msg) => {
                        {
                            let mut st = stats.lock().unwrap();
                            st.record_event_type(ev_name);
                        }
                        let text = msg
                            .content
                            .iter()
                            .map(|c| format!("[{}] {}", c.language, c.text))
                            .collect::<Vec<_>>()
                            .join(" ");
                        let raw = json!({
                            "sentence_id": msg.sentence_id,
                            "definite": msg.definite,
                            "text": text,
                        });
                        push_jsonl(&storage, &session_id, ev_name, raw);
                        if !text.is_empty() && msg.definite {
                            ipc.send_event(FeedEvent {
                                id: next_feed_id(),
                                time_str: now_time_str(),
                                kind: FeedKind::Caption,
                                username: "SUBTITLE".into(),
                                nickname: String::new(),
                                badges: String::new(),
                                text,
                                coins: 0,
                                unit_coins: 0,
                                repeat_count: 0,
                                gift_name: String::new(),
                                is_spam: false,
                                spam_reason: String::new(),
                                is_duplicate: false,
                            });
                        }
                    }

                    TikTokLiveEvent::ImDelete(msg) => {
                        {
                            let mut st = stats.lock().unwrap();
                            st.record_event_type(ev_name);
                            st.deleted_messages += msg.delete_msg_ids_list.len() as u64;
                        }
                        let raw = json!({
                            "deleted_msg_ids": msg.delete_msg_ids_list,
                            "deleted_user_ids": msg.delete_user_ids_list,
                        });
                        push_jsonl(&storage, &session_id, ev_name, raw.clone());
                        ipc.send_event(FeedEvent {
                            id: next_feed_id(),
                            time_str: now_time_str(),
                            kind: FeedKind::Delete,
                            username: "MOD".into(),
                            nickname: String::new(),
                            badges: String::new(),
                            text: format!(
                                "Удалено сообщений: {} / пользователей: {}",
                                msg.delete_msg_ids_list.len(),
                                msg.delete_user_ids_list.len()
                            ),
                            coins: 0,
                            unit_coins: 0,
                            repeat_count: 0,
                            gift_name: String::new(),
                            is_spam: false,
                            spam_reason: String::new(),
                            is_duplicate: false,
                        });
                        storage.send(StorageCmd::GenericEvent(GenericEventRecord {
                            event_type: ev_name.into(),
                            timestamp_ms: ts_now,
                            user: None,
                            summary: format!("Удалено {} сообщ.", msg.delete_msg_ids_list.len()),
                            raw_json: raw,
                        }));
                    }

                    TikTokLiveEvent::RoomPin(msg) => {
                        {
                            let mut st = stats.lock().unwrap();
                            st.record_event_type(ev_name);
                        }
                        let raw = json!({
                            "original_msg_type": msg.original_msg_type,
                            "timestamp": msg.timestamp,
                        });
                        push_jsonl(&storage, &session_id, ev_name, raw.clone());
                        ipc.send_event(FeedEvent {
                            id: next_feed_id(),
                            time_str: now_time_str(),
                            kind: FeedKind::Pin,
                            username: "PIN".into(),
                            nickname: String::new(),
                            badges: String::new(),
                            text: format!("Закреплено: {}", msg.original_msg_type),
                            coins: 0,
                            unit_coins: 0,
                            repeat_count: 0,
                            gift_name: String::new(),
                            is_spam: false,
                            spam_reason: String::new(),
                            is_duplicate: false,
                        });
                        storage.send(StorageCmd::GenericEvent(GenericEventRecord {
                            event_type: ev_name.into(),
                            timestamp_ms: ts_now,
                            user: None,
                            summary: msg.original_msg_type,
                            raw_json: raw,
                        }));
                    }

                    TikTokLiveEvent::LinkMicBattle(msg) => {
                        {
                            let mut st = stats.lock().unwrap();
                            st.record_event_type(ev_name);
                        }
                        let raw = json!({
                            "battle_id": msg.battle_id,
                            "action": msg.action,
                            "anchors": msg.anchor_info.len(),
                        });
                        push_jsonl(&storage, &session_id, ev_name, raw.clone());
                        ipc.send_event(FeedEvent {
                            id: next_feed_id(),
                            time_str: now_time_str(),
                            kind: FeedKind::Battle,
                            username: "PK".into(),
                            nickname: String::new(),
                            badges: String::new(),
                            text: format!("Баттл #{} (action={})", msg.battle_id, msg.action),
                            coins: 0,
                            unit_coins: 0,
                            repeat_count: 0,
                            gift_name: String::new(),
                            is_spam: false,
                            spam_reason: String::new(),
                            is_duplicate: false,
                        });
                        storage.send(StorageCmd::GenericEvent(GenericEventRecord {
                            event_type: ev_name.into(),
                            timestamp_ms: ts_now,
                            user: None,
                            summary: format!("Battle {} action={}", msg.battle_id, msg.action),
                            raw_json: raw,
                        }));
                    }

                    TikTokLiveEvent::RoomMessage(msg) => {
                        {
                            let mut st = stats.lock().unwrap();
                            st.record_event_type(ev_name);
                        }
                        let raw = json!({
                            "content": msg.content,
                            "is_welcome": msg.is_welcome,
                            "scene": msg.scene,
                            "display_text": msg.common.as_ref().map(|c| render_text(&c.display_text)).unwrap_or_default(),
                        });
                        push_jsonl(&storage, &session_id, ev_name, raw.clone());
                        if !msg.content.is_empty() {
                            ipc.send_event(FeedEvent {
                                id: next_feed_id(),
                                time_str: now_time_str(),
                                kind: FeedKind::System,
                                username: "ROOM".into(),
                                nickname: String::new(),
                                badges: String::new(),
                                text: msg.content.clone(),
                                coins: 0,
                                unit_coins: 0,
                                repeat_count: 0,
                                gift_name: String::new(),
                                is_spam: false,
                                spam_reason: String::new(),
                                is_duplicate: false,
                            });
                        }
                        storage.send(StorageCmd::GenericEvent(GenericEventRecord {
                            event_type: ev_name.into(),
                            timestamp_ms: ts_now,
                            user: None,
                            summary: msg.content,
                            raw_json: raw,
                        }));
                    }

                    TikTokLiveEvent::SystemMessage(msg) => {
                        {
                            let mut st = stats.lock().unwrap();
                            st.record_event_type(ev_name);
                        }
                        let raw = json!({ "message": msg.message });
                        push_jsonl(&storage, &session_id, ev_name, raw.clone());
                        if !msg.message.is_empty() {
                            ipc.send_event(FeedEvent {
                                id: next_feed_id(),
                                time_str: now_time_str(),
                                kind: FeedKind::System,
                                username: "SYS".into(),
                                nickname: String::new(),
                                badges: String::new(),
                                text: msg.message.clone(),
                                coins: 0,
                                unit_coins: 0,
                                repeat_count: 0,
                                gift_name: String::new(),
                                is_spam: false,
                                spam_reason: String::new(),
                                is_duplicate: false,
                            });
                        }
                        storage.send(StorageCmd::GenericEvent(GenericEventRecord {
                            event_type: ev_name.into(),
                            timestamp_ms: ts_now,
                            user: None,
                            summary: msg.message,
                            raw_json: raw,
                        }));
                    }

                    TikTokLiveEvent::Poll(msg) => {
                        {
                            let mut st = stats.lock().unwrap();
                            st.record_event_type(ev_name);
                        }
                        let raw = json!({ "poll_kind": msg.poll_kind, "debug": format!("{msg:?}") });
                        push_jsonl(&storage, &session_id, ev_name, raw.clone());
                        ipc.send_event(FeedEvent {
                            id: next_feed_id(),
                            time_str: now_time_str(),
                            kind: FeedKind::Poll,
                            username: "POLL".into(),
                            nickname: String::new(),
                            badges: String::new(),
                            text: format!("Опрос (kind={})", msg.poll_kind),
                            coins: 0,
                            unit_coins: 0,
                            repeat_count: 0,
                            gift_name: String::new(),
                            is_spam: false,
                            spam_reason: String::new(),
                            is_duplicate: false,
                        });
                        storage.send(StorageCmd::GenericEvent(GenericEventRecord {
                            event_type: ev_name.into(),
                            timestamp_ms: ts_now,
                            user: None,
                            summary: format!("Poll kind={}", msg.poll_kind),
                            raw_json: raw,
                        }));
                    }

                    // Member & Social are already processed via sub-routed Join / Follow / Share events!
                    // Count them in the histogram, but don't duplicate multi-MB protobuf blobs to DB/JSONL.
                    TikTokLiveEvent::Member(_) | TikTokLiveEvent::Social(_) => {
                        let mut st = stats.lock().unwrap();
                        st.record_event_type(ev_name);
                    }

                    // All remaining decoded event types are counted and stored compactly (no giant binary Debug dumps).
                    other => {
                        {
                            let mut st = stats.lock().unwrap();
                            st.record_event_type(ev_name);
                        }
                        let mut summary = format!("{other:?}");
                        if summary.len() > 160 {
                            let mut end = 160;
                            while !summary.is_char_boundary(end) {
                                end -= 1;
                            }
                            summary.truncate(end);
                            summary.push_str("...");
                        }
                        let raw = json!({
                            "event_type": ev_name,
                            "summary": summary,
                        });
                        push_jsonl(&storage, &session_id, ev_name, raw);
                        storage.send(StorageCmd::GenericEvent(GenericEventRecord {
                            event_type: ev_name.into(),
                            timestamp_ms: ts_now,
                            user: None,
                            summary,
                            raw_json: json!({}),
                        }));
                    }
                }
            }
        }
    }

    if let Some(h) = audience_handle {
        h.abort();
    }
    stream_task.abort();

    let snap = {
        let mut st = stats.lock().unwrap();
        st.snapshot(ipc.addr.clone(), ipc.client_count(), storage.metrics())
    };
    storage.send(StorageCmd::FinalizeSession {
        ended_at: Local::now().format("%Y-%m-%d %H:%M:%S").to_string(),
        uptime_secs: snap.uptime_secs,
        peak_viewers: snap.peak_viewers,
        avg_viewers: snap.avg_viewers,
        total_messages: snap.total_messages,
        total_unique_messages: snap.unique_messages_global,
        total_coins: snap.total_coins,
        total_gifts: snap.total_gifts_final,
        total_gift_items: snap.total_gift_items,
        total_likes: snap.total_likes_accumulated.max(snap.total_likes_room),
        total_follows: snap.total_follows,
        total_shares: snap.total_shares,
        total_joins: snap.total_joins,
        total_subs: snap.total_subscribes,
        total_spammers: snap.total_spammers,
    });
}
