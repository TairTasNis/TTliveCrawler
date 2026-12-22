use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Result;
use chrono::Local;
use rusqlite::{params, Connection};
use tokio::sync::{mpsc, oneshot};

use crate::models::{
    ChatRecord, GiftRecord, RoomMeta, TelemetrySnapshot, ViewerSnapshot,
};

fn clean_abs_path(p: &Path) -> String {
    let abs = fs::canonicalize(p).unwrap_or_else(|_| {
        std::env::current_dir()
            .map(|cwd| cwd.join(p))
            .unwrap_or_else(|_| p.to_path_buf())
    });
    let s = abs.to_string_lossy().to_string();
    s.strip_prefix(r"\\?\").unwrap_or(&s).to_string()
}

pub enum GlobalDbCmd {
    InitSession {
        session_id: String,
        streamer: String,
        started_at: String,
        started_at_ms: i64,
    },
    UpdateRoom {
        session_id: String,
        streamer: String,
        meta: RoomMeta,
    },
    Chat {
        session_id: String,
        streamer: String,
        record: ChatRecord,
        is_dup: bool,
        is_spam: bool,
    },
    Gift {
        session_id: String,
        streamer: String,
        gift: GiftRecord,
    },
    ViewerStats {
        session_id: String,
        streamer: String,
        viewer: ViewerSnapshot,
        timestamp_ms: i64,
        add_like: i64,
        add_join: i64,
        add_follow: i64,
        add_share: i64,
        add_sub: i64,
        audience_score: Option<i64>,
    },
    GenericEvent {
        session_id: String,
        streamer: String,
        viewer: ViewerSnapshot,
        event_type: String,
        summary: String,
        timestamp_ms: i64,
    },
    Metric1s {
        session_id: String,
        streamer: String,
        snap: TelemetrySnapshot,
    },
    FinalizeSession {
        session_id: String,
        streamer: String,
        ended_at: String,
        uptime_secs: u64,
        peak_viewers: i64,
        avg_viewers: f64,
        total_messages: u64,
        total_unique_messages: usize,
        total_coins: i64,
        total_gifts: u64,
        total_gift_items: u64,
        total_likes: i64,
        total_follows: u64,
        total_shares: u64,
        total_joins: u64,
        total_subs: u64,
        total_spammers: usize,
    },
    Flush(oneshot::Sender<()>),
    Shutdown(oneshot::Sender<()>),
}

#[derive(Clone, Debug)]
pub struct GlobalDbInfo {
    pub data_root_dir: String,
    pub viewers_db_path: String,
    pub streamers_db_path: String,
    pub viewers_bytes: u64,
    pub streamers_bytes: u64,
}

#[derive(Clone)]
pub struct GlobalDbHandle {
    tx: mpsc::Sender<GlobalDbCmd>,
    info: Arc<Mutex<GlobalDbInfo>>,
}

impl GlobalDbHandle {
    pub fn start(data_root: PathBuf) -> Result<Self> {
        fs::create_dir_all(&data_root)?;
        let gv_path = data_root.join("global_viewers.db");
        let gs_path = data_root.join("global_streamers.db");

        let info = Arc::new(Mutex::new(GlobalDbInfo {
            data_root_dir: clean_abs_path(&data_root),
            viewers_db_path: clean_abs_path(&gv_path),
            streamers_db_path: clean_abs_path(&gs_path),
            viewers_bytes: 0,
            streamers_bytes: 0,
        }));

        let (tx, rx) = mpsc::channel::<GlobalDbCmd>(32768);
        let info_t = info.clone();

        std::thread::Builder::new()
            .name("global-db-writer".to_string())
            .spawn(move || {
                run_global_writer(rx, gv_path, gs_path, info_t);
            })?;

        Ok(Self { tx, info })
    }

    pub fn send(&self, cmd: GlobalDbCmd) {
        let _ = self.tx.try_send(cmd);
    }

    pub fn info(&self) -> GlobalDbInfo {
        self.info.lock().map(|g| g.clone()).unwrap_or(GlobalDbInfo {
            data_root_dir: String::new(),
            viewers_db_path: String::new(),
            streamers_db_path: String::new(),
            viewers_bytes: 0,
            streamers_bytes: 0,
        })
    }

    pub async fn flush(&self) {
        let (tx, rx) = oneshot::channel();
        if self.tx.send(GlobalDbCmd::Flush(tx)).await.is_ok() {
            let _ = tokio::time::timeout(Duration::from_secs(5), rx).await;
        }
    }

    pub async fn shutdown(&self) {
        let (tx, rx) = oneshot::channel();
        if self.tx.send(GlobalDbCmd::Shutdown(tx)).await.is_ok() {
            let _ = tokio::time::timeout(Duration::from_secs(5), rx).await;
        }
    }
}

fn run_global_writer(
    mut rx: mpsc::Receiver<GlobalDbCmd>,
    gv_path: PathBuf,
    gs_path: PathBuf,
    info: Arc<Mutex<GlobalDbInfo>>,
) {
    let gv_conn = init_global_viewers_db(&gv_path).ok();
    let gs_conn = init_global_streamers_db(&gs_path).ok();
    let mut last_metrics = Instant::now();
    let mut last_checkpoint = Instant::now();
    let mut pending = Vec::<GlobalDbCmd>::with_capacity(256);

    loop {
        match rx.blocking_recv() {
            Some(cmd) => {
                let mut should_flush = None;
                let mut should_shutdown = None;
                match cmd {
                    GlobalDbCmd::Flush(tx) => should_flush = Some(tx),
                    GlobalDbCmd::Shutdown(tx) => should_shutdown = Some(tx),
                    other => pending.push(other),
                }
                while pending.len() < 512 {
                    match rx.try_recv() {
                        Ok(GlobalDbCmd::Flush(tx)) => {
                            should_flush = Some(tx);
                            break;
                        }
                        Ok(GlobalDbCmd::Shutdown(tx)) => {
                            should_shutdown = Some(tx);
                            break;
                        }
                        Ok(other) => pending.push(other),
                        Err(_) => break,
                    }
                }

                if !pending.is_empty() {
                    let gv_tx = gv_conn.as_ref().and_then(|c| c.unchecked_transaction().ok());
                    let gs_tx = gs_conn.as_ref().and_then(|c| c.unchecked_transaction().ok());
                    for item in pending.drain(..) {
                        match item {
                            GlobalDbCmd::InitSession {
                                session_id,
                                streamer,
                                started_at,
                                started_at_ms,
                            } => {
                                if let Some(ref gtx) = gs_tx {
                                    init_streamer_session(gtx, &session_id, &streamer, &started_at, started_at_ms);
                                }
                            }
                            GlobalDbCmd::UpdateRoom { session_id, streamer, meta } => {
                                if let Some(ref gtx) = gs_tx {
                                    update_streamer_room(gtx, &session_id, &streamer, &meta);
                                }
                            }
                            GlobalDbCmd::Chat {
                                session_id,
                                streamer,
                                record,
                                is_dup,
                                is_spam,
                            } => {
                                if let Some(ref gtx) = gv_tx {
                                    record_global_chat(gtx, &session_id, &streamer, &record, is_dup, is_spam);
                                }
                            }
                            GlobalDbCmd::Gift { session_id, streamer, gift } => {
                                if let Some(ref gtx) = gv_tx {
                                    record_global_gift(gtx, &session_id, &streamer, &gift);
                                }
                            }
                            GlobalDbCmd::ViewerStats {
                                session_id,
                                streamer,
                                viewer,
                                timestamp_ms,
                                add_like,
                                add_join,
                                add_follow,
                                add_share,
                                add_sub,
                                audience_score,
                            } => {
                                if let Some(ref gtx) = gv_tx {
                                    upsert_global_viewer(
                                        gtx, &viewer, &streamer, timestamp_ms,
                                        0, 0, 0, 0, 0,
                                        add_like, add_join, add_follow, add_share, add_sub,
                                    );
                                    if add_join > 0 {
                                        record_global_event(gtx, &session_id, &streamer, &viewer, "Join", "Зашёл на стрим", timestamp_ms);
                                    }
                                    if add_follow > 0 {
                                        record_global_event(gtx, &session_id, &streamer, &viewer, "Follow", "Подписался на стримера", timestamp_ms);
                                    }
                                    if add_share > 0 {
                                        record_global_event(gtx, &session_id, &streamer, &viewer, "Share", "Поделился стримом", timestamp_ms);
                                    }
                                    if add_sub > 0 {
                                        record_global_event(gtx, &session_id, &streamer, &viewer, "Subscribe", "Оформил подписку", timestamp_ms);
                                    }
                                    if audience_score.is_some() && add_join == 0 && add_like == 0 {
                                        let sc = audience_score.unwrap_or(0);
                                        record_global_event_with_score(
                                            gtx, &session_id, &streamer, &viewer,
                                            "OnlineAudience", &format!("На эфире (score={sc})"), sc, timestamp_ms,
                                        );
                                    }
                                }
                            }
                            GlobalDbCmd::GenericEvent {
                                session_id,
                                streamer,
                                viewer,
                                event_type,
                                summary,
                                timestamp_ms,
                            } => {
                                if let Some(ref gtx) = gv_tx {
                                    record_global_event(gtx, &session_id, &streamer, &viewer, &event_type, &summary, timestamp_ms);
                                }
                            }
                            GlobalDbCmd::Metric1s { session_id, streamer, snap } => {
                                if let Some(ref gtx) = gs_tx {
                                    record_streamer_metric_1s(gtx, &session_id, &streamer, &snap);
                                }
                            }
                            GlobalDbCmd::FinalizeSession {
                                session_id,
                                streamer,
                                ended_at,
                                uptime_secs,
                                peak_viewers,
                                avg_viewers,
                                total_messages,
                                total_unique_messages,
                                total_coins,
                                total_gifts,
                                total_gift_items,
                                total_likes,
                                total_follows,
                                total_shares,
                                total_joins,
                                total_subs,
                                total_spammers,
                            } => {
                                if let Some(ref gtx) = gs_tx {
                                    finalize_streamer_session(
                                        gtx, &session_id, &streamer, &ended_at, uptime_secs,
                                        peak_viewers, avg_viewers, total_messages, total_unique_messages,
                                        total_coins, total_gifts, total_gift_items, total_likes,
                                        total_follows, total_shares, total_joins, total_subs, total_spammers,
                                    );
                                }
                            }
                            GlobalDbCmd::Flush(_) | GlobalDbCmd::Shutdown(_) => {}
                        }
                    }
                    if let Some(gtx) = gv_tx {
                        let _ = gtx.commit();
                    }
                    if let Some(gtx) = gs_tx {
                        let _ = gtx.commit();
                    }
                }

                if should_flush.is_some() || should_shutdown.is_some() {
                    if let Some(c) = gv_conn.as_ref() {
                        let _ = c.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
                    }
                    if let Some(c) = gs_conn.as_ref() {
                        let _ = c.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
                    }
                    last_checkpoint = Instant::now();
                } else if last_checkpoint.elapsed() >= Duration::from_secs(60) {
                    if let Some(c) = gv_conn.as_ref() {
                        let _ = c.execute_batch("PRAGMA wal_checkpoint(PASSIVE);");
                    }
                    if let Some(c) = gs_conn.as_ref() {
                        let _ = c.execute_batch("PRAGMA wal_checkpoint(PASSIVE);");
                    }
                    last_checkpoint = Instant::now();
                }

                if last_metrics.elapsed() >= Duration::from_millis(500)
                    || should_flush.is_some()
                    || should_shutdown.is_some()
                {
                    let gvb = fs::metadata(&gv_path).map(|m| m.len()).unwrap_or(0);
                    let gsb = fs::metadata(&gs_path).map(|m| m.len()).unwrap_or(0);
                    if let Ok(mut inf) = info.lock() {
                        inf.viewers_bytes = gvb;
                        inf.streamers_bytes = gsb;
                        inf.viewers_db_path = clean_abs_path(&gv_path);
                        inf.streamers_db_path = clean_abs_path(&gs_path);
                    }
                    last_metrics = Instant::now();
                }

                if let Some(tx) = should_flush {
                    let _ = tx.send(());
                }
                if let Some(tx) = should_shutdown {
                    let _ = tx.send(());
                    break;
                }
            }
            None => {
                if let Some(c) = gv_conn.as_ref() {
                    let _ = c.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
                }
                if let Some(c) = gs_conn.as_ref() {
                    let _ = c.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
                }
                break;
            }
        }
    }
}

pub fn init_global_viewers_db(path: &Path) -> Result<Connection> {
    let conn = Connection::open(path)?;
    conn.execute_batch(
        "
        PRAGMA journal_mode = WAL;
        PRAGMA synchronous = NORMAL;
        PRAGMA temp_store = MEMORY;
        PRAGMA busy_timeout = 5000;

        CREATE TABLE IF NOT EXISTS global_viewers (
            user_id INTEGER PRIMARY KEY,
            unique_id TEXT NOT NULL,
            nickname TEXT DEFAULT '',
            sec_uid TEXT DEFAULT '',
            verified INTEGER DEFAULT 0,
            is_moderator INTEGER DEFAULT 0,
            is_subscriber INTEGER DEFAULT 0,
            follower_count INTEGER DEFAULT 0,
            gifter_level INTEGER DEFAULT 0,
            badge_summary TEXT DEFAULT '',
            first_seen_at TEXT NOT NULL,
            last_seen_at TEXT NOT NULL,
            first_seen_ms INTEGER NOT NULL,
            last_seen_ms INTEGER NOT NULL,
            last_streamer TEXT DEFAULT '',
            total_messages INTEGER DEFAULT 0,
            total_dup_messages INTEGER DEFAULT 0,
            total_gifts INTEGER DEFAULT 0,
            total_gift_items INTEGER DEFAULT 0,
            total_coins_spent INTEGER DEFAULT 0,
            total_likes INTEGER DEFAULT 0,
            total_joins INTEGER DEFAULT 0,
            total_follows INTEGER DEFAULT 0,
            total_shares INTEGER DEFAULT 0,
            total_subs INTEGER DEFAULT 0,
            raw_user_json TEXT
        );

        CREATE TABLE IF NOT EXISTS global_viewer_streamers (
            user_id INTEGER NOT NULL,
            streamer_username TEXT NOT NULL,
            unique_id TEXT DEFAULT '',
            nickname TEXT DEFAULT '',
            first_seen_ms INTEGER NOT NULL,
            last_seen_ms INTEGER NOT NULL,
            msgs INTEGER DEFAULT 0,
            gifts INTEGER DEFAULT 0,
            gift_items INTEGER DEFAULT 0,
            coins_spent INTEGER DEFAULT 0,
            likes INTEGER DEFAULT 0,
            joins INTEGER DEFAULT 0,
            follows INTEGER DEFAULT 0,
            shares INTEGER DEFAULT 0,
            subs INTEGER DEFAULT 0,
            PRIMARY KEY (user_id, streamer_username)
        );

        CREATE TABLE IF NOT EXISTS global_viewer_messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            session_id TEXT NOT NULL,
            streamer_username TEXT NOT NULL,
            user_id INTEGER DEFAULT 0,
            unique_id TEXT DEFAULT '',
            nickname TEXT DEFAULT '',
            comment TEXT NOT NULL,
            display_with_streamer TEXT NOT NULL,
            is_duplicate INTEGER DEFAULT 0,
            is_spam INTEGER DEFAULT 0,
            timestamp_ms INTEGER NOT NULL,
            iso_time TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS global_viewer_gifts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            session_id TEXT NOT NULL,
            streamer_username TEXT NOT NULL,
            user_id INTEGER DEFAULT 0,
            unique_id TEXT DEFAULT '',
            nickname TEXT DEFAULT '',
            gift_id INTEGER DEFAULT 0,
            gift_name TEXT DEFAULT '',
            unit_diamonds INTEGER DEFAULT 0,
            repeat_count INTEGER DEFAULT 0,
            total_diamonds INTEGER DEFAULT 0,
            is_combo INTEGER DEFAULT 0,
            timestamp_ms INTEGER NOT NULL,
            iso_time TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS global_viewer_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            session_id TEXT NOT NULL,
            streamer_username TEXT NOT NULL,
            user_id INTEGER DEFAULT 0,
            unique_id TEXT DEFAULT '',
            nickname TEXT DEFAULT '',
            event_type TEXT NOT NULL,
            summary TEXT DEFAULT '',
            hit_count INTEGER DEFAULT 1,
            max_score INTEGER DEFAULT 0,
            first_seen_ms INTEGER DEFAULT 0,
            timestamp_ms INTEGER NOT NULL,
            iso_time TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_gv_unique_id ON global_viewers(unique_id);
        CREATE INDEX IF NOT EXISTS idx_gv_coins ON global_viewers(total_coins_spent DESC);
        CREATE INDEX IF NOT EXISTS idx_gv_msgs ON global_viewers(total_messages DESC);
        CREATE INDEX IF NOT EXISTS idx_gvm_user ON global_viewer_messages(user_id);
        CREATE INDEX IF NOT EXISTS idx_gvm_streamer ON global_viewer_messages(streamer_username);
        CREATE INDEX IF NOT EXISTS idx_gvg_user ON global_viewer_gifts(user_id);
        CREATE INDEX IF NOT EXISTS idx_gve_user ON global_viewer_events(user_id);
        CREATE INDEX IF NOT EXISTS idx_gve_type ON global_viewer_events(event_type);
        ",
    )?;
    // Safe migration for existing DBs: add dedup columns
    for col in [
        "hit_count INTEGER DEFAULT 1",
        "max_score INTEGER DEFAULT 0",
        "first_seen_ms INTEGER DEFAULT 0",
    ] {
        let _ = conn.execute(
            &format!("ALTER TABLE global_viewer_events ADD COLUMN {col}"),
            [],
        );
    }
    let _ = conn.execute(
        "UPDATE global_viewer_events SET first_seen_ms = timestamp_ms WHERE first_seen_ms = 0",
        [],
    );
    // Deduplicate existing OnlineAudience / Join / Follow / Share / Subscribe rows safely
    let _ = conn.execute_batch(
        "
        CREATE TEMP TABLE IF NOT EXISTS _gve_dedup AS
        SELECT
            MIN(id) AS keep_id,
            session_id, streamer_username, user_id,
            MAX(unique_id) AS unique_id,
            MAX(nickname) AS nickname,
            event_type,
            MAX(summary) AS summary,
            SUM(COALESCE(hit_count, 1)) AS hit_count,
            MAX(COALESCE(max_score, 0)) AS max_score,
            MIN(COALESCE(NULLIF(first_seen_ms, 0), timestamp_ms)) AS first_seen_ms,
            MAX(timestamp_ms) AS timestamp_ms,
            MAX(iso_time) AS iso_time
        FROM global_viewer_events
        WHERE event_type IN ('OnlineAudience', 'Join', 'Follow', 'Share', 'Subscribe')
        GROUP BY session_id, user_id, event_type;

        UPDATE global_viewer_events
        SET
            hit_count = (SELECT d.hit_count FROM _gve_dedup d WHERE d.keep_id = global_viewer_events.id),
            first_seen_ms = (SELECT d.first_seen_ms FROM _gve_dedup d WHERE d.keep_id = global_viewer_events.id),
            timestamp_ms = (SELECT d.timestamp_ms FROM _gve_dedup d WHERE d.keep_id = global_viewer_events.id),
            iso_time = (SELECT d.iso_time FROM _gve_dedup d WHERE d.keep_id = global_viewer_events.id),
            summary = (SELECT d.summary FROM _gve_dedup d WHERE d.keep_id = global_viewer_events.id)
        WHERE id IN (SELECT keep_id FROM _gve_dedup);

        DELETE FROM global_viewer_events
        WHERE event_type IN ('OnlineAudience', 'Join', 'Follow', 'Share', 'Subscribe')
          AND id NOT IN (SELECT keep_id FROM _gve_dedup);

        DROP TABLE _gve_dedup;

        CREATE UNIQUE INDEX IF NOT EXISTS idx_gve_dedup_key
            ON global_viewer_events(session_id, user_id, event_type)
            WHERE event_type IN ('OnlineAudience', 'Join', 'Follow', 'Share', 'Subscribe');
        ",
    );
    Ok(conn)
}

pub fn init_global_streamers_db(path: &Path) -> Result<Connection> {
    let conn = Connection::open(path)?;
    conn.execute_batch(
        "
        PRAGMA journal_mode = WAL;
        PRAGMA synchronous = NORMAL;
        PRAGMA temp_store = MEMORY;
        PRAGMA busy_timeout = 5000;

        CREATE TABLE IF NOT EXISTS streamers (
            streamer_username TEXT PRIMARY KEY,
            last_room_id TEXT DEFAULT '',
            last_room_title TEXT DEFAULT '',
            total_sessions INTEGER DEFAULT 0,
            total_uptime_secs INTEGER DEFAULT 0,
            peak_viewers_all_time INTEGER DEFAULT 0,
            total_messages_all_time INTEGER DEFAULT 0,
            total_gifts_all_time INTEGER DEFAULT 0,
            total_gift_items_all_time INTEGER DEFAULT 0,
            total_coins_all_time INTEGER DEFAULT 0,
            total_likes_all_time INTEGER DEFAULT 0,
            first_parsed_at TEXT NOT NULL,
            last_parsed_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS streamer_sessions (
            session_id TEXT PRIMARY KEY,
            streamer_username TEXT NOT NULL,
            room_id TEXT DEFAULT '',
            room_title TEXT DEFAULT '',
            started_at TEXT NOT NULL,
            started_at_ms INTEGER NOT NULL,
            ended_at TEXT,
            uptime_secs INTEGER DEFAULT 0,
            initial_viewers INTEGER DEFAULT 0,
            peak_viewers INTEGER DEFAULT 0,
            avg_viewers REAL DEFAULT 0.0,
            total_messages INTEGER DEFAULT 0,
            total_unique_messages INTEGER DEFAULT 0,
            total_gifts INTEGER DEFAULT 0,
            total_gift_items INTEGER DEFAULT 0,
            total_coins INTEGER DEFAULT 0,
            total_likes INTEGER DEFAULT 0,
            total_follows INTEGER DEFAULT 0,
            total_shares INTEGER DEFAULT 0,
            total_joins INTEGER DEFAULT 0,
            total_subs INTEGER DEFAULT 0,
            total_spammers INTEGER DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS streamer_metrics_1s (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            session_id TEXT NOT NULL,
            streamer_username TEXT NOT NULL,
            timestamp_ms INTEGER NOT NULL,
            iso_time TEXT NOT NULL,
            parser_uptime_secs INTEGER DEFAULT 0,
            online_viewers INTEGER DEFAULT 0,
            peak_viewers INTEGER DEFAULT 0,
            room_total_viewers INTEGER DEFAULT 0,
            unique_viewers_seen INTEGER DEFAULT 0,
            total_messages INTEGER DEFAULT 0,
            msgs_this_sec INTEGER DEFAULT 0,
            msgs_per_sec REAL DEFAULT 0.0,
            msgs_per_min REAL DEFAULT 0.0,
            unique_messages_global INTEGER DEFAULT 0,
            duplicate_messages_global INTEGER DEFAULT 0,
            total_gifts_final INTEGER DEFAULT 0,
            total_gift_items INTEGER DEFAULT 0,
            total_coins INTEGER DEFAULT 0,
            coins_this_sec INTEGER DEFAULT 0,
            likes_this_sec INTEGER DEFAULT 0,
            likes_per_sec REAL DEFAULT 0.0,
            total_likes INTEGER DEFAULT 0,
            total_follows INTEGER DEFAULT 0,
            total_shares INTEGER DEFAULT 0,
            total_joins INTEGER DEFAULT 0,
            total_subs INTEGER DEFAULT 0,
            total_spammers INTEGER DEFAULT 0,
            total_events_raw INTEGER DEFAULT 0
        );

        CREATE INDEX IF NOT EXISTS idx_sm_streamer_ts ON streamer_metrics_1s(streamer_username, timestamp_ms);
        CREATE INDEX IF NOT EXISTS idx_sm_session ON streamer_metrics_1s(session_id);
        CREATE INDEX IF NOT EXISTS idx_ss_streamer ON streamer_sessions(streamer_username);
        ",
    )?;
    Ok(conn)
}

#[allow(clippy::too_many_arguments)]
pub fn upsert_global_viewer(
    tx: &rusqlite::Transaction<'_>,
    v: &ViewerSnapshot,
    streamer: &str,
    ts_ms: i64,
    add_msg: i64,
    add_dup: i64,
    add_gift: i64,
    add_gift_items: i64,
    add_coins: i64,
    add_like: i64,
    add_join: i64,
    add_follow: i64,
    add_share: i64,
    add_sub: i64,
) {
    if v.user_id == 0 {
        return;
    }
    let now_str = Local::now().format("%Y-%m-%d %H:%M:%S").to_string();
    let badges = v.badge_compact();
    let raw_json = serde_json::to_string(&v.raw_json).unwrap_or_else(|_| "{}".into());

    let _ = tx.execute(
        "INSERT INTO global_viewers (
            user_id, unique_id, nickname, sec_uid, verified, is_moderator, is_subscriber,
            follower_count, gifter_level, badge_summary,
            first_seen_at, last_seen_at, first_seen_ms, last_seen_ms, last_streamer,
            total_messages, total_dup_messages, total_gifts, total_gift_items, total_coins_spent,
            total_likes, total_joins, total_follows, total_shares, total_subs, raw_user_json
        ) VALUES (
            ?1,?2,?3,?4,?5,?6,?7,
            ?8,?9,?10,
            ?11,?11,?12,?12,?13,
            ?14,?15,?16,?17,?18,
            ?19,?20,?21,?22,?23,?24
        )
        ON CONFLICT(user_id) DO UPDATE SET
            unique_id = CASE WHEN excluded.unique_id != '' THEN excluded.unique_id ELSE global_viewers.unique_id END,
            nickname = CASE WHEN excluded.nickname != '' THEN excluded.nickname ELSE global_viewers.nickname END,
            sec_uid = CASE WHEN excluded.sec_uid != '' THEN excluded.sec_uid ELSE global_viewers.sec_uid END,
            verified = MAX(global_viewers.verified, excluded.verified),
            is_moderator = MAX(global_viewers.is_moderator, excluded.is_moderator),
            is_subscriber = MAX(global_viewers.is_subscriber, excluded.is_subscriber),
            follower_count = MAX(global_viewers.follower_count, excluded.follower_count),
            gifter_level = MAX(global_viewers.gifter_level, excluded.gifter_level),
            badge_summary = CASE WHEN excluded.badge_summary != '' THEN excluded.badge_summary ELSE global_viewers.badge_summary END,
            last_seen_at = excluded.last_seen_at,
            last_seen_ms = MAX(global_viewers.last_seen_ms, excluded.last_seen_ms),
            last_streamer = excluded.last_streamer,
            total_messages = global_viewers.total_messages + excluded.total_messages,
            total_dup_messages = global_viewers.total_dup_messages + excluded.total_dup_messages,
            total_gifts = global_viewers.total_gifts + excluded.total_gifts,
            total_gift_items = global_viewers.total_gift_items + excluded.total_gift_items,
            total_coins_spent = global_viewers.total_coins_spent + excluded.total_coins_spent,
            total_likes = global_viewers.total_likes + excluded.total_likes,
            total_joins = global_viewers.total_joins + excluded.total_joins,
            total_follows = global_viewers.total_follows + excluded.total_follows,
            total_shares = global_viewers.total_shares + excluded.total_shares,
            total_subs = global_viewers.total_subs + excluded.total_subs,
            raw_user_json = CASE WHEN length(excluded.raw_user_json) > length(COALESCE(global_viewers.raw_user_json, '')) THEN excluded.raw_user_json ELSE global_viewers.raw_user_json END
        ",
        params![
            v.user_id,
            v.unique_id,
            v.nickname,
            v.sec_uid,
            v.verified as i32,
            v.is_moderator as i32,
            v.is_subscriber as i32,
            v.follower_count,
            v.gifter_level,
            badges,
            now_str,
            ts_ms,
            streamer,
            add_msg,
            add_dup,
            add_gift,
            add_gift_items,
            add_coins,
            add_like,
            add_join,
            add_follow,
            add_share,
            add_sub,
            raw_json,
        ],
    );

    let _ = tx.execute(
        "INSERT INTO global_viewer_streamers (
            user_id, streamer_username, unique_id, nickname, first_seen_ms, last_seen_ms,
            msgs, gifts, gift_items, coins_spent, likes, joins, follows, shares, subs
        ) VALUES (?1,?2,?3,?4,?5,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14)
        ON CONFLICT(user_id, streamer_username) DO UPDATE SET
            unique_id = CASE WHEN excluded.unique_id != '' THEN excluded.unique_id ELSE global_viewer_streamers.unique_id END,
            nickname = CASE WHEN excluded.nickname != '' THEN excluded.nickname ELSE global_viewer_streamers.nickname END,
            last_seen_ms = MAX(global_viewer_streamers.last_seen_ms, excluded.last_seen_ms),
            msgs = global_viewer_streamers.msgs + excluded.msgs,
            gifts = global_viewer_streamers.gifts + excluded.gifts,
            gift_items = global_viewer_streamers.gift_items + excluded.gift_items,
            coins_spent = global_viewer_streamers.coins_spent + excluded.coins_spent,
            likes = global_viewer_streamers.likes + excluded.likes,
            joins = global_viewer_streamers.joins + excluded.joins,
            follows = global_viewer_streamers.follows + excluded.follows,
            shares = global_viewer_streamers.shares + excluded.shares,
            subs = global_viewer_streamers.subs + excluded.subs
        ",
        params![
            v.user_id,
            streamer,
            v.unique_id,
            v.nickname,
            ts_ms,
            add_msg,
            add_gift,
            add_gift_items,
            add_coins,
            add_like,
            add_join,
            add_follow,
            add_share,
            add_sub,
        ],
    );
}

pub fn record_global_chat(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
    streamer: &str,
    rec: &ChatRecord,
    is_dup: bool,
    is_spam: bool,
) {
    upsert_global_viewer(
        tx,
        &rec.user,
        streamer,
        rec.timestamp_ms,
        1,
        if is_dup { 1 } else { 0 },
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        0,
    );
    let iso = Local::now().format("%Y-%m-%d %H:%M:%S").to_string();
    let display = format!("(@{streamer}) {}", rec.comment);
    let _ = tx.execute(
        "INSERT INTO global_viewer_messages (
            session_id, streamer_username, user_id, unique_id, nickname,
            comment, display_with_streamer, is_duplicate, is_spam, timestamp_ms, iso_time
        ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
        params![
            session_id,
            streamer,
            rec.user.user_id,
            rec.user.unique_id,
            rec.user.nickname,
            rec.comment,
            display,
            is_dup as i32,
            is_spam as i32,
            rec.timestamp_ms,
            iso,
        ],
    );
}

pub fn record_global_gift(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
    streamer: &str,
    g: &GiftRecord,
) {
    if !g.is_final {
        return;
    }
    let items = g.repeat_count.max(1) as i64;
    upsert_global_viewer(
        tx,
        &g.user,
        streamer,
        g.timestamp_ms,
        0,
        0,
        1,
        items,
        g.total_diamonds,
        0,
        0,
        0,
        0,
        0,
    );
    let iso = Local::now().format("%Y-%m-%d %H:%M:%S").to_string();
    let _ = tx.execute(
        "INSERT INTO global_viewer_gifts (
            session_id, streamer_username, user_id, unique_id, nickname,
            gift_id, gift_name, unit_diamonds, repeat_count, total_diamonds, is_combo, timestamp_ms, iso_time
        ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)",
        params![
            session_id,
            streamer,
            g.user.user_id,
            g.user.unique_id,
            g.user.nickname,
            g.gift_id,
            g.gift_name,
            g.unit_diamonds,
            g.repeat_count.max(1),
            g.total_diamonds,
            g.is_combo as i32,
            g.timestamp_ms,
            iso,
        ],
    );
}

pub fn record_global_event_with_score(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
    streamer: &str,
    v: &ViewerSnapshot,
    event_type: &str,
    summary: &str,
    score: i64,
    ts_ms: i64,
) {
    if v.user_id == 0 {
        return;
    }
    let iso = Local::now().format("%Y-%m-%d %H:%M:%S").to_string();
    let is_dedup_type = matches!(
        event_type,
        "OnlineAudience" | "Join" | "Follow" | "Share" | "Subscribe"
    );
    if is_dedup_type {
        let _ = tx.execute(
            "INSERT INTO global_viewer_events (
                session_id, streamer_username, user_id, unique_id, nickname,
                event_type, summary, hit_count, max_score, first_seen_ms, timestamp_ms, iso_time
            ) VALUES (?1,?2,?3,?4,?5,?6,?7,1,?8,?9,?9,?10)
            ON CONFLICT(session_id, user_id, event_type)
            WHERE event_type IN ('OnlineAudience', 'Join', 'Follow', 'Share', 'Subscribe')
            DO UPDATE SET
                unique_id = CASE WHEN excluded.unique_id != '' THEN excluded.unique_id ELSE global_viewer_events.unique_id END,
                nickname = CASE WHEN excluded.nickname != '' THEN excluded.nickname ELSE global_viewer_events.nickname END,
                hit_count = global_viewer_events.hit_count + 1,
                max_score = MAX(global_viewer_events.max_score, excluded.max_score),
                summary = CASE
                    WHEN excluded.event_type = 'OnlineAudience' AND excluded.max_score >= global_viewer_events.max_score THEN excluded.summary
                    WHEN global_viewer_events.summary = '' THEN excluded.summary
                    ELSE global_viewer_events.summary
                END,
                timestamp_ms = MAX(global_viewer_events.timestamp_ms, excluded.timestamp_ms),
                iso_time = excluded.iso_time",
            params![
                session_id,
                streamer,
                v.user_id,
                v.unique_id,
                v.nickname,
                event_type,
                summary,
                score,
                ts_ms,
                iso,
            ],
        );
    } else {
        let _ = tx.execute(
            "INSERT INTO global_viewer_events (
                session_id, streamer_username, user_id, unique_id, nickname,
                event_type, summary, hit_count, max_score, first_seen_ms, timestamp_ms, iso_time
            ) VALUES (?1,?2,?3,?4,?5,?6,?7,1,?8,?9,?9,?10)",
            params![
                session_id,
                streamer,
                v.user_id,
                v.unique_id,
                v.nickname,
                event_type,
                summary,
                score,
                ts_ms,
                iso,
            ],
        );
    }
}

pub fn record_global_event(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
    streamer: &str,
    v: &ViewerSnapshot,
    event_type: &str,
    summary: &str,
    ts_ms: i64,
) {
    record_global_event_with_score(tx, session_id, streamer, v, event_type, summary, 0, ts_ms);
}

pub fn init_streamer_session(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
    streamer: &str,
    started_at: &str,
    started_at_ms: i64,
) {
    let _ = tx.execute(
        "INSERT INTO streamers (streamer_username, total_sessions, first_parsed_at, last_parsed_at)
         VALUES (?1, 1, ?2, ?2)
         ON CONFLICT(streamer_username) DO UPDATE SET
            total_sessions = streamers.total_sessions + 1,
            last_parsed_at = excluded.last_parsed_at",
        params![streamer, started_at],
    );
    let _ = tx.execute(
        "INSERT OR IGNORE INTO streamer_sessions (session_id, streamer_username, started_at, started_at_ms)
         VALUES (?1, ?2, ?3, ?4)",
        params![session_id, streamer, started_at, started_at_ms],
    );
}

pub fn update_streamer_room(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
    streamer: &str,
    meta: &RoomMeta,
) {
    let _ = tx.execute(
        "UPDATE streamers SET last_room_id = ?1, last_room_title = ?2 WHERE streamer_username = ?3",
        params![meta.room_id, meta.title, streamer],
    );
    let _ = tx.execute(
        "UPDATE streamer_sessions SET room_id = ?1, room_title = ?2,
            initial_viewers = CASE WHEN initial_viewers = 0 THEN ?3 ELSE initial_viewers END
         WHERE session_id = ?4",
        params![meta.room_id, meta.title, meta.viewers, session_id],
    );
}

pub fn record_streamer_metric_1s(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
    streamer: &str,
    s: &TelemetrySnapshot,
) {
    let total_likes = s.total_likes_accumulated.max(s.total_likes_room);
    let _ = tx.execute(
        "INSERT INTO streamer_metrics_1s (
            session_id, streamer_username, timestamp_ms, iso_time, parser_uptime_secs,
            online_viewers, peak_viewers, room_total_viewers, unique_viewers_seen,
            total_messages, msgs_this_sec, msgs_per_sec, msgs_per_min,
            unique_messages_global, duplicate_messages_global,
            total_gifts_final, total_gift_items, total_coins, coins_this_sec,
            likes_this_sec, likes_per_sec, total_likes,
            total_follows, total_shares, total_joins, total_subs,
            total_spammers, total_events_raw
        ) VALUES (
            ?1,?2,?3,?4,?5,
            ?6,?7,?8,?9,
            ?10,?11,?12,?13,
            ?14,?15,
            ?16,?17,?18,?19,
            ?20,?21,?22,
            ?23,?24,?25,?26,
            ?27,?28
        )",
        params![
            session_id,
            streamer,
            s.timestamp_ms,
            s.iso_time,
            s.uptime_secs as i64,
            s.viewer_count,
            s.peak_viewers,
            s.room_total_viewers,
            s.unique_viewers_seen as i64,
            s.total_messages as i64,
            s.msgs_this_sec as i64,
            s.msgs_per_sec,
            s.msgs_per_min,
            s.unique_messages_global as i64,
            s.duplicate_messages_global as i64,
            s.total_gifts_final as i64,
            s.total_gift_items as i64,
            s.total_coins,
            s.coins_this_sec as i64,
            s.likes_this_sec as i64,
            s.likes_per_sec,
            total_likes,
            s.total_follows as i64,
            s.total_shares as i64,
            s.total_joins as i64,
            s.total_subscribes as i64,
            s.total_spammers as i64,
            s.total_events_raw as i64,
        ],
    );
}

#[allow(clippy::too_many_arguments)]
pub fn finalize_streamer_session(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
    streamer: &str,
    ended_at: &str,
    uptime_secs: u64,
    peak_viewers: i64,
    avg_viewers: f64,
    total_messages: u64,
    total_unique_messages: usize,
    total_coins: i64,
    total_gifts: u64,
    total_gift_items: u64,
    total_likes: i64,
    total_follows: u64,
    total_shares: u64,
    total_joins: u64,
    total_subs: u64,
    total_spammers: usize,
) {
    let _ = tx.execute(
        "UPDATE streamer_sessions SET
            ended_at = ?1,
            uptime_secs = ?2,
            peak_viewers = ?3,
            avg_viewers = ?4,
            total_messages = ?5,
            total_unique_messages = ?6,
            total_gifts = ?7,
            total_gift_items = ?8,
            total_coins = ?9,
            total_likes = ?10,
            total_follows = ?11,
            total_shares = ?12,
            total_joins = ?13,
            total_subs = ?14,
            total_spammers = ?15
         WHERE session_id = ?16",
        params![
            ended_at,
            uptime_secs as i64,
            peak_viewers,
            avg_viewers,
            total_messages as i64,
            total_unique_messages as i64,
            total_gifts as i64,
            total_gift_items as i64,
            total_coins,
            total_likes,
            total_follows as i64,
            total_shares as i64,
            total_joins as i64,
            total_subs as i64,
            total_spammers as i64,
            session_id,
        ],
    );
    let _ = tx.execute(
        "UPDATE streamers SET
            total_uptime_secs = total_uptime_secs + ?1,
            peak_viewers_all_time = MAX(peak_viewers_all_time, ?2),
            total_messages_all_time = total_messages_all_time + ?3,
            total_gifts_all_time = total_gifts_all_time + ?4,
            total_gift_items_all_time = total_gift_items_all_time + ?5,
            total_coins_all_time = total_coins_all_time + ?6,
            total_likes_all_time = total_likes_all_time + ?7,
            last_parsed_at = ?8
         WHERE streamer_username = ?9",
        params![
            uptime_secs as i64,
            peak_viewers,
            total_messages as i64,
            total_gifts as i64,
            total_gift_items as i64,
            total_coins,
            total_likes,
            ended_at,
            streamer,
        ],
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn writes_global_viewers_and_streamers_dbs() {
        let dir = std::env::temp_dir().join(format!("sc_gdb_test_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let gv = init_global_viewers_db(&dir.join("global_viewers.db")).unwrap();
        let gs = init_global_streamers_db(&dir.join("global_streamers.db")).unwrap();

        let v = ViewerSnapshot {
            user_id: 777,
            unique_id: "viewer1".into(),
            nickname: "Viewer One".into(),
            raw_json: json!({}),
            ..Default::default()
        };
        let chat = ChatRecord {
            msg_id: 10,
            timestamp_ms: 1000,
            user: v.clone(),
            comment: "Привет!".into(),
            normalized: "привет!".into(),
            content_language: String::new(),
            at_user_id: 0,
            at_unique_id: String::new(),
            emotes: Vec::new(),
            user_consume_in_room: 0,
            user_like_cnt_in_room: 0,
            user_comment_cnt_in_room: 0,
            user_share_cnt_in_room: 0,
            quick_chat_scene: 0,
            is_flagged: 0,
            raw_json: json!({}),
        };

        {
            let tx = gv.unchecked_transaction().unwrap();
            record_global_chat(&tx, "s1", "streamerA", &chat, false, false);
            record_global_event(&tx, "s1", "streamerB", &v, "Join", "Зашёл на стрим", 2000);
            tx.commit().unwrap();
        }

        let disp: String = gv
            .query_row("SELECT display_with_streamer FROM global_viewer_messages", [], |r| r.get(0))
            .unwrap();
        assert_eq!(disp, "(@streamerA) Привет!");

        let ev_cnt: i64 = gv
            .query_row("SELECT COUNT(*) FROM global_viewer_events WHERE event_type='Join'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(ev_cnt, 1);

        // Verify deduplication: repeated Join & OnlineAudience keep 1 row and increment hit_count
        {
            let tx = gv.unchecked_transaction().unwrap();
            record_global_event(&tx, "s1", "streamerB", &v, "Join", "Зашёл на стрим", 3000);
            record_global_event_with_score(&tx, "s1", "streamerB", &v, "OnlineAudience", "score=2", 2, 3100);
            record_global_event_with_score(&tx, "s1", "streamerB", &v, "OnlineAudience", "score=5", 5, 3200);
            record_global_event(&tx, "s1", "streamerB", &v, "Follow", "Подписался", 3300);
            record_global_event(&tx, "s1", "streamerB", &v, "Follow", "Подписался", 3301);
            tx.commit().unwrap();
        }
        let (join_rows, join_hits): (i64, i64) = gv
            .query_row("SELECT COUNT(*), SUM(hit_count) FROM global_viewer_events WHERE event_type='Join'", [], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap();
        assert_eq!((join_rows, join_hits), (1, 2));
        let (oa_rows, oa_hits, oa_score): (i64, i64, i64) = gv
            .query_row("SELECT COUNT(*), hit_count, max_score FROM global_viewer_events WHERE event_type='OnlineAudience'", [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .unwrap();
        assert_eq!((oa_rows, oa_hits, oa_score), (1, 2, 5));
        let fol_rows: i64 = gv
            .query_row("SELECT COUNT(*) FROM global_viewer_events WHERE event_type='Follow'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(fol_rows, 1);

        {
            let tx = gs.unchecked_transaction().unwrap();
            init_streamer_session(&tx, "s1", "streamerA", "2026-12-22 23:00:00", 1000);
            let snap = TelemetrySnapshot {
                timestamp_ms: 2000,
                iso_time: "2026-12-22T23:00:01Z".into(),
                uptime_secs: 1,
                viewer_count: 150,
                peak_viewers: 150,
                room_total_viewers: 300,
                unique_viewers_seen: 25,
                total_joins: 10,
                total_messages: 5,
                unique_messages_global: 4,
                duplicate_messages_global: 1,
                unique_chatters: 3,
                msgs_per_sec: 1.5,
                msgs_per_min: 5.0,
                msgs_this_sec: 2,
                likes_per_sec: 10.0,
                likes_this_sec: 10,
                events_per_sec: 4.0,
                total_gifts_final: 1,
                total_gift_items: 5,
                total_coins: 50,
                coins_this_sec: 50,
                active_gift_streaks: 0,
                total_envelopes: 0,
                total_likes_accumulated: 10,
                total_likes_room: 10,
                total_follows: 1,
                total_shares: 0,
                total_subscribes: 0,
                total_spammers: 0,
                deleted_messages: 0,
                total_events_raw: 12,
            };
            record_streamer_metric_1s(&tx, "s1", "streamerA", &snap);
            finalize_streamer_session(&tx, "s1", "streamerA", "2026-12-22 23:01:00", 60, 150, 120.0, 5, 4, 50, 1, 5, 10, 1, 0, 10, 0, 0);
            tx.commit().unwrap();
        }

        let online: i64 = gs
            .query_row("SELECT online_viewers FROM streamer_metrics_1s", [], |r| r.get(0))
            .unwrap();
        assert_eq!(online, 150);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
