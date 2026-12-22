use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Result;
use chrono::Local;
use flate2::write::GzEncoder;
use flate2::Compression;
use rusqlite::{params, Connection};
use tokio::sync::mpsc;

type JsonlWriter = GzEncoder<BufWriter<File>>;

fn checkpoint_wal(conn: &Connection, mode: &str) {
    let _ = conn.execute_batch(&format!("PRAGMA wal_checkpoint({mode});"));
}

use crate::global_db::{GlobalDbCmd, GlobalDbHandle};
use crate::models::{StorageCmd, StorageMetrics};

fn clean_abs_path(p: &Path) -> String {
    let abs = fs::canonicalize(p).unwrap_or_else(|_| {
        std::env::current_dir()
            .map(|cwd| cwd.join(p))
            .unwrap_or_else(|_| p.to_path_buf())
    });
    let s = abs.to_string_lossy().to_string();
    s.strip_prefix(r"\\?\").unwrap_or(&s).to_string()
}

#[derive(Clone)]
pub struct StorageHandle {
    tx: mpsc::Sender<StorageCmd>,
    metrics: Arc<Mutex<StorageMetrics>>,
}

impl StorageHandle {
    pub fn start(dir: PathBuf, session_id: String, global: GlobalDbHandle) -> Result<Self> {
        fs::create_dir_all(&dir)?;
        let ginfo = global.info();

        let db_path = dir.join("stream_data.db");
        let jsonl_path = dir.join(format!("{session_id}_events.jsonl.gz"));
        let metrics_jsonl_path = dir.join(format!("{session_id}_metrics_1s.jsonl"));

        let metrics = Arc::new(Mutex::new(StorageMetrics {
            jsonl_path: clean_abs_path(&jsonl_path),
            metrics_jsonl_path: clean_abs_path(&metrics_jsonl_path),
            db_path: clean_abs_path(&db_path),
            global_viewers_db_path: ginfo.viewers_db_path,
            global_streamers_db_path: ginfo.streamers_db_path,
            data_root_dir: ginfo.data_root_dir,
            jsonl_bytes: 0,
            metrics_jsonl_bytes: 0,
            db_bytes: 0,
            global_viewers_bytes: ginfo.viewers_bytes,
            global_streamers_bytes: ginfo.streamers_bytes,
            jsonl_written: 0,
            metrics_written: 0,
            db_written: 0,
            db_errors: 0,
            last_export: None,
        }));

        let (tx, rx) = mpsc::channel::<StorageCmd>(8192);
        let metrics_thread = metrics.clone();
        let export_root = dir.join("exports");

        std::thread::Builder::new()
            .name("storage-writer".to_string())
            .spawn(move || {
                run_writer(
                    rx,
                    db_path,
                    jsonl_path,
                    metrics_jsonl_path,
                    global,
                    export_root,
                    session_id,
                    metrics_thread,
                );
            })?;

        Ok(Self { tx, metrics })
    }

    pub async fn flush_now(&self) {
        let (resp_tx, resp_rx) = tokio::sync::oneshot::channel();
        if self.tx.send(StorageCmd::FlushNow(resp_tx)).await.is_ok() {
            let _ = tokio::time::timeout(Duration::from_secs(5), resp_rx).await;
        }
    }

    pub fn send(&self, cmd: StorageCmd) {
        let _ = self.tx.try_send(cmd);
    }

    pub async fn export_csv(&self) -> Result<String, String> {
        let (resp_tx, resp_rx) = tokio::sync::oneshot::channel();
        self.tx
            .send(StorageCmd::ExportCsv(resp_tx))
            .await
            .map_err(|e| format!("Storage channel closed: {e}"))?;
        resp_rx
            .await
            .map_err(|e| format!("Export cancelled: {e}"))?
    }

    pub async fn shutdown(&self) {
        let (resp_tx, resp_rx) = tokio::sync::oneshot::channel();
        if self.tx.send(StorageCmd::Shutdown(resp_tx)).await.is_ok() {
            let _ = tokio::time::timeout(Duration::from_secs(5), resp_rx).await;
        }
    }

    pub fn metrics(&self) -> StorageMetrics {
        self.metrics
            .lock()
            .map(|m| m.clone())
            .unwrap_or(StorageMetrics {
                jsonl_path: String::new(),
                metrics_jsonl_path: String::new(),
                db_path: String::new(),
                global_viewers_db_path: String::new(),
                global_streamers_db_path: String::new(),
                data_root_dir: String::new(),
                jsonl_bytes: 0,
                metrics_jsonl_bytes: 0,
                db_bytes: 0,
                global_viewers_bytes: 0,
                global_streamers_bytes: 0,
                jsonl_written: 0,
                metrics_written: 0,
                db_written: 0,
                db_errors: 0,
                last_export: None,
            })
    }
}

fn init_db(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        "
        PRAGMA journal_mode = WAL;
        PRAGMA synchronous = NORMAL;
        PRAGMA temp_store = MEMORY;
        PRAGMA busy_timeout = 5000;

        CREATE TABLE IF NOT EXISTS sessions (
            session_id TEXT PRIMARY KEY,
            streamer_username TEXT NOT NULL,
            room_id TEXT DEFAULT '',
            room_title TEXT DEFAULT '',
            started_at TEXT NOT NULL,
            started_at_ms INTEGER NOT NULL,
            ended_at TEXT,
            initial_viewers INTEGER DEFAULT 0,
            peak_viewers INTEGER DEFAULT 0,
            total_viewers_room INTEGER DEFAULT 0,
            total_messages INTEGER DEFAULT 0,
            total_unique_messages INTEGER DEFAULT 0,
            total_coins INTEGER DEFAULT 0,
            total_gifts INTEGER DEFAULT 0,
            total_likes INTEGER DEFAULT 0,
            total_follows INTEGER DEFAULT 0,
            total_shares INTEGER DEFAULT 0,
            total_joins INTEGER DEFAULT 0,
            total_subs INTEGER DEFAULT 0,
            raw_room_info_json TEXT
        );

        CREATE TABLE IF NOT EXISTS viewers (
            user_id INTEGER PRIMARY KEY,
            unique_id TEXT NOT NULL,
            nickname TEXT DEFAULT '',
            sec_uid TEXT DEFAULT '',
            bio TEXT DEFAULT '',
            avatar_url TEXT DEFAULT '',
            verified INTEGER DEFAULT 0,
            verified_reason TEXT DEFAULT '',
            is_moderator INTEGER DEFAULT 0,
            is_super_admin INTEGER DEFAULT 0,
            is_muted INTEGER DEFAULT 0,
            is_subscriber INTEGER DEFAULT 0,
            is_follower INTEGER DEFAULT 0,
            is_following INTEGER DEFAULT 0,
            follow_status INTEGER DEFAULT 0,
            follower_count INTEGER DEFAULT 0,
            following_count INTEGER DEFAULT 0,
            gifter_level INTEGER DEFAULT 0,
            pay_score INTEGER DEFAULT 0,
            total_diamond_spent_account INTEGER DEFAULT 0,
            fan_club_name TEXT DEFAULT '',
            fan_club_level INTEGER DEFAULT 0,
            top_vip_no INTEGER DEFAULT 0,
            badge_summary TEXT DEFAULT '',
            first_seen_ms INTEGER NOT NULL,
            last_seen_ms INTEGER NOT NULL,
            msg_count INTEGER DEFAULT 0,
            dup_msg_count INTEGER DEFAULT 0,
            gift_count INTEGER DEFAULT 0,
            coins_spent INTEGER DEFAULT 0,
            like_count INTEGER DEFAULT 0,
            share_count INTEGER DEFAULT 0,
            join_count INTEGER DEFAULT 0,
            follow_count INTEGER DEFAULT 0,
            sub_count INTEGER DEFAULT 0,
            audience_score INTEGER DEFAULT 0,
            raw_user_json TEXT
        );

        CREATE TABLE IF NOT EXISTS messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            session_id TEXT NOT NULL,
            msg_id INTEGER DEFAULT 0,
            timestamp_ms INTEGER NOT NULL,
            user_id INTEGER DEFAULT 0,
            unique_id TEXT DEFAULT '',
            nickname TEXT DEFAULT '',
            comment TEXT NOT NULL,
            normalized_comment TEXT NOT NULL,
            content_language TEXT DEFAULT '',
            at_user_id INTEGER DEFAULT 0,
            at_unique_id TEXT DEFAULT '',
            emotes_json TEXT DEFAULT '[]',
            user_consume_in_room INTEGER DEFAULT 0,
            user_like_cnt_in_room INTEGER DEFAULT 0,
            user_comment_cnt_in_room INTEGER DEFAULT 0,
            user_share_cnt_in_room INTEGER DEFAULT 0,
            quick_chat_scene INTEGER DEFAULT 0,
            is_flagged INTEGER DEFAULT 0,
            is_duplicate_of_user INTEGER DEFAULT 0,
            is_unique_global INTEGER DEFAULT 0,
            is_spam_flagged INTEGER DEFAULT 0,
            raw_json TEXT
        );

        CREATE TABLE IF NOT EXISTS gifts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            session_id TEXT NOT NULL,
            msg_id INTEGER DEFAULT 0,
            streak_id INTEGER DEFAULT 0,
            timestamp_ms INTEGER NOT NULL,
            user_id INTEGER DEFAULT 0,
            unique_id TEXT DEFAULT '',
            nickname TEXT DEFAULT '',
            gift_id INTEGER DEFAULT 0,
            gift_name TEXT DEFAULT '',
            gift_describe TEXT DEFAULT '',
            gift_type INTEGER DEFAULT 0,
            unit_diamonds INTEGER DEFAULT 0,
            repeat_count INTEGER DEFAULT 0,
            delta_count INTEGER DEFAULT 0,
            delta_diamonds INTEGER DEFAULT 0,
            total_diamonds INTEGER DEFAULT 0,
            is_combo INTEGER DEFAULT 0,
            is_final INTEGER DEFAULT 0,
            to_user_id INTEGER DEFAULT 0,
            to_unique_id TEXT DEFAULT '',
            to_nickname TEXT DEFAULT '',
            order_id TEXT DEFAULT '',
            from_platform TEXT DEFAULT '',
            raw_json TEXT
        );

        CREATE TABLE IF NOT EXISTS events_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            session_id TEXT NOT NULL,
            event_type TEXT NOT NULL,
            timestamp_ms INTEGER NOT NULL,
            user_id INTEGER DEFAULT 0,
            unique_id TEXT DEFAULT '',
            summary TEXT DEFAULT '',
            raw_json TEXT
        );

        CREATE TABLE IF NOT EXISTS viewer_stats_snapshots (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            session_id TEXT NOT NULL,
            timestamp_ms INTEGER NOT NULL,
            iso_time TEXT DEFAULT '',
            uptime_secs INTEGER DEFAULT 0,
            viewer_count INTEGER DEFAULT 0,
            peak_viewers INTEGER DEFAULT 0,
            room_total_viewers INTEGER DEFAULT 0,
            unique_viewers_seen INTEGER DEFAULT 0,
            total_joins INTEGER DEFAULT 0,
            total_messages INTEGER DEFAULT 0,
            unique_messages_global INTEGER DEFAULT 0,
            duplicate_messages_global INTEGER DEFAULT 0,
            unique_chatters INTEGER DEFAULT 0,
            msg_per_sec REAL DEFAULT 0.0,
            msgs_per_min REAL DEFAULT 0.0,
            msgs_this_sec INTEGER DEFAULT 0,
            likes_per_sec REAL DEFAULT 0.0,
            likes_this_sec INTEGER DEFAULT 0,
            events_per_sec REAL DEFAULT 0.0,
            total_gifts_final INTEGER DEFAULT 0,
            total_gift_items INTEGER DEFAULT 0,
            total_coins INTEGER DEFAULT 0,
            coins_this_sec INTEGER DEFAULT 0,
            active_gift_streaks INTEGER DEFAULT 0,
            total_envelopes INTEGER DEFAULT 0,
            total_likes_accumulated INTEGER DEFAULT 0,
            total_likes_room INTEGER DEFAULT 0,
            total_follows INTEGER DEFAULT 0,
            total_shares INTEGER DEFAULT 0,
            total_subscribes INTEGER DEFAULT 0,
            total_spammers INTEGER DEFAULT 0,
            deleted_messages INTEGER DEFAULT 0,
            total_events_raw INTEGER DEFAULT 0
        );

        CREATE INDEX IF NOT EXISTS idx_messages_session ON messages(session_id);
        CREATE INDEX IF NOT EXISTS idx_messages_user ON messages(user_id);
        CREATE INDEX IF NOT EXISTS idx_messages_norm ON messages(normalized_comment);
        CREATE INDEX IF NOT EXISTS idx_gifts_session ON gifts(session_id);
        CREATE INDEX IF NOT EXISTS idx_gifts_user ON gifts(user_id);
        CREATE INDEX IF NOT EXISTS idx_events_session_type ON events_log(session_id, event_type);
        CREATE INDEX IF NOT EXISTS idx_viewers_coins ON viewers(coins_spent DESC);
        CREATE INDEX IF NOT EXISTS idx_snapshots_session_ts ON viewer_stats_snapshots(session_id, timestamp_ms);
        ",
    )?;
    // Safe migration for pre-existing stream_data.db created before per-second telemetry columns
    let migrate_cols = [
        "iso_time TEXT DEFAULT ''",
        "uptime_secs INTEGER DEFAULT 0",
        "peak_viewers INTEGER DEFAULT 0",
        "room_total_viewers INTEGER DEFAULT 0",
        "unique_viewers_seen INTEGER DEFAULT 0",
        "total_joins INTEGER DEFAULT 0",
        "unique_messages_global INTEGER DEFAULT 0",
        "duplicate_messages_global INTEGER DEFAULT 0",
        "unique_chatters INTEGER DEFAULT 0",
        "msgs_per_min REAL DEFAULT 0.0",
        "msgs_this_sec INTEGER DEFAULT 0",
        "likes_this_sec INTEGER DEFAULT 0",
        "events_per_sec REAL DEFAULT 0.0",
        "total_gifts_final INTEGER DEFAULT 0",
        "total_gift_items INTEGER DEFAULT 0",
        "coins_this_sec INTEGER DEFAULT 0",
        "active_gift_streaks INTEGER DEFAULT 0",
        "total_envelopes INTEGER DEFAULT 0",
        "total_likes_accumulated INTEGER DEFAULT 0",
        "total_likes_room INTEGER DEFAULT 0",
        "total_follows INTEGER DEFAULT 0",
        "total_shares INTEGER DEFAULT 0",
        "total_subscribes INTEGER DEFAULT 0",
        "total_spammers INTEGER DEFAULT 0",
        "deleted_messages INTEGER DEFAULT 0",
        "total_events_raw INTEGER DEFAULT 0",
    ];
    for col in migrate_cols {
        let _ = conn.execute(
            &format!("ALTER TABLE viewer_stats_snapshots ADD COLUMN {col}"),
            [],
        );
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn run_writer(
    mut rx: mpsc::Receiver<StorageCmd>,
    db_path: PathBuf,
    jsonl_path: PathBuf,
    metrics_jsonl_path: PathBuf,
    global: GlobalDbHandle,
    export_root: PathBuf,
    session_id: String,
    metrics: Arc<Mutex<StorageMetrics>>,
) {
    let conn = match Connection::open(&db_path) {
        Ok(c) => c,
        Err(_) => return,
    };
    let _ = init_db(&conn);

    let mut active_streamer = String::new();

    let jsonl_file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&jsonl_path)
        .ok()
        .map(|f| GzEncoder::new(BufWriter::new(f), Compression::fast()));
    let metrics_file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&metrics_jsonl_path)
        .ok()
        .map(BufWriter::new);

    let mut jsonl_writer: Option<JsonlWriter> = jsonl_file;
    let mut metrics_writer = metrics_file;
    let mut last_flush = Instant::now();
    let mut last_checkpoint = Instant::now();
    let mut pending = Vec::<StorageCmd>::with_capacity(128);
    let mut jsonl_written: u64 = 0;
    let mut metrics_written: u64 = 0;
    let mut db_written: u64 = 0;
    let mut db_errors: u64 = 0;

    loop {
        match rx.blocking_recv() {
            Some(cmd) => {
                let mut should_shutdown = None;
                let mut should_export = None;
                let mut should_flush = None;

                match cmd {
                    StorageCmd::Shutdown(tx) => should_shutdown = Some(tx),
                    StorageCmd::ExportCsv(tx) => should_export = Some(tx),
                    StorageCmd::FlushNow(tx) => should_flush = Some(tx),
                    other => pending.push(other),
                }

                // Drain immediately available items into one batch transaction
                while pending.len() < 256 {
                    match rx.try_recv() {
                        Ok(StorageCmd::Shutdown(tx)) => {
                            should_shutdown = Some(tx);
                            break;
                        }
                        Ok(StorageCmd::ExportCsv(tx)) => {
                            should_export = Some(tx);
                            break;
                        }
                        Ok(StorageCmd::FlushNow(tx)) => {
                            should_flush = Some(tx);
                            break;
                        }
                        Ok(other) => pending.push(other),
                        Err(_) => break,
                    }
                }

                if !pending.is_empty() {
                    let (jw, mw, dw, de) = flush_batch(
                        &conn,
                        &global,
                        &mut active_streamer,
                        &mut jsonl_writer,
                        &mut metrics_writer,
                        &session_id,
                        std::mem::take(&mut pending),
                    );
                    jsonl_written += jw;
                    metrics_written += mw;
                    db_written += dw;
                    db_errors += de;
                }

                if let Some(tx) = should_export {
                    if let Some(w) = jsonl_writer.as_mut() {
                        let _ = w.flush();
                    }
                    if let Some(w) = metrics_writer.as_mut() {
                        let _ = w.flush();
                    }
                    let res = export_session_csv(&conn, &export_root, &session_id);
                    if let Ok(ref p) = res {
                        if let Ok(mut m) = metrics.lock() {
                            m.last_export = Some(p.clone());
                        }
                    }
                    let _ = tx.send(res);
                }

                if last_flush.elapsed() >= Duration::from_millis(500)
                    || should_shutdown.is_some()
                    || should_flush.is_some()
                {
                    if should_shutdown.is_some() {
                        if let Some(w) = jsonl_writer.take() {
                            let _ = w.finish();
                        }
                    } else if let Some(w) = jsonl_writer.as_mut() {
                        let _ = w.flush();
                    }
                    if let Some(w) = metrics_writer.as_mut() {
                        let _ = w.flush();
                    }
                    if should_shutdown.is_some() || should_flush.is_some() {
                        checkpoint_wal(&conn, "TRUNCATE");
                        last_checkpoint = Instant::now();
                    } else if last_checkpoint.elapsed() >= Duration::from_secs(60) {
                        checkpoint_wal(&conn, "PASSIVE");
                        last_checkpoint = Instant::now();
                    }
                    let jb = fs::metadata(&jsonl_path).map(|m| m.len()).unwrap_or(0);
                    let mb = fs::metadata(&metrics_jsonl_path).map(|m| m.len()).unwrap_or(0);
                    let db = fs::metadata(&db_path).map(|m| m.len()).unwrap_or(0);
                    let ginfo = global.info();
                    if let Ok(mut m) = metrics.lock() {
                        m.jsonl_bytes = jb;
                        m.metrics_jsonl_bytes = mb;
                        m.db_bytes = db;
                        m.global_viewers_bytes = ginfo.viewers_bytes;
                        m.global_streamers_bytes = ginfo.streamers_bytes;
                        m.jsonl_written = jsonl_written;
                        m.metrics_written = metrics_written;
                        m.db_written = db_written;
                        m.db_errors = db_errors;
                        m.jsonl_path = clean_abs_path(&jsonl_path);
                        m.metrics_jsonl_path = clean_abs_path(&metrics_jsonl_path);
                        m.db_path = clean_abs_path(&db_path);
                        m.global_viewers_db_path = ginfo.viewers_db_path;
                        m.global_streamers_db_path = ginfo.streamers_db_path;
                        m.data_root_dir = ginfo.data_root_dir;
                    }
                    last_flush = Instant::now();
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
                if !pending.is_empty() {
                    let _ = flush_batch(
                        &conn,
                        &global,
                        &mut active_streamer,
                        &mut jsonl_writer,
                        &mut metrics_writer,
                        &session_id,
                        std::mem::take(&mut pending),
                    );
                }
                if let Some(w) = jsonl_writer.take() {
                    let _ = w.finish();
                }
                if let Some(w) = metrics_writer.as_mut() {
                    let _ = w.flush();
                }
                checkpoint_wal(&conn, "TRUNCATE");
                break;
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn flush_batch(
    conn: &Connection,
    global: &GlobalDbHandle,
    active_streamer: &mut String,
    jsonl_writer: &mut Option<JsonlWriter>,
    metrics_writer: &mut Option<BufWriter<File>>,
    session_id: &str,
    batch: Vec<StorageCmd>,
) -> (u64, u64, u64, u64) {
    let mut jsonl_written = 0u64;
    let mut metrics_written = 0u64;
    let mut db_written = 0u64;
    let mut db_errors = 0u64;

    let tx = match conn.unchecked_transaction() {
        Ok(t) => t,
        Err(_) => return (0, 0, 0, batch.len() as u64),
    };

    for cmd in batch {
        match cmd {
            StorageCmd::InitSession {
                session_id,
                streamer,
                started_at,
                started_at_ms,
            } => {
                *active_streamer = streamer.clone();
                global.send(GlobalDbCmd::InitSession {
                    session_id: session_id.clone(),
                    streamer: streamer.clone(),
                    started_at: started_at.clone(),
                    started_at_ms,
                });
                match tx.execute(
                    "INSERT OR IGNORE INTO sessions (session_id, streamer_username, started_at, started_at_ms)
                     VALUES (?1, ?2, ?3, ?4)",
                    params![session_id, streamer, started_at, started_at_ms],
                ) {
                    Ok(_) => db_written += 1,
                    Err(_) => db_errors += 1,
                }
            }
            StorageCmd::UpdateRoom(meta) => {
                global.send(GlobalDbCmd::UpdateRoom {
                    session_id: session_id.to_string(),
                    streamer: active_streamer.clone(),
                    meta: meta.clone(),
                });
                match tx.execute(
                    "UPDATE sessions SET room_id = ?1, room_title = ?2, initial_viewers = CASE WHEN initial_viewers = 0 THEN ?3 ELSE initial_viewers END, total_viewers_room = ?4, raw_room_info_json = ?5 WHERE session_id = ?6",
                    params![meta.room_id, meta.title, meta.viewers, meta.total_viewers, meta.raw_json, session_id],
                ) {
                    Ok(_) => db_written += 1,
                    Err(_) => db_errors += 1,
                }
            }
            StorageCmd::Chat {
                record,
                is_duplicate_of_user,
                is_unique_global,
                is_spam_flagged,
            } => {
                global.send(GlobalDbCmd::Chat {
                    session_id: session_id.to_string(),
                    streamer: active_streamer.clone(),
                    record: record.clone(),
                    is_dup: is_duplicate_of_user,
                    is_spam: is_spam_flagged,
                });
                if record.user.user_id != 0 {
                    let _ = upsert_viewer(
                        &tx,
                        &record.user,
                        record.timestamp_ms,
                        1,
                        if is_duplicate_of_user { 1 } else { 0 },
                        0,
                        0,
                        0,
                        0,
                        0,
                        0,
                        0,
                        None,
                    );
                }
                let emotes_json = serde_json::to_string(&record.emotes).unwrap_or_else(|_| "[]".into());
                // Full raw JSON is stored compressed in *_events.jsonl.gz; avoid duplicating it per SQLite row.
                let raw_json = "";
                match tx.execute(
                    "INSERT INTO messages (
                        session_id, msg_id, timestamp_ms, user_id, unique_id, nickname,
                        comment, normalized_comment, content_language, at_user_id, at_unique_id,
                        emotes_json, user_consume_in_room, user_like_cnt_in_room, user_comment_cnt_in_room,
                        user_share_cnt_in_room, quick_chat_scene, is_flagged, is_duplicate_of_user,
                        is_unique_global, is_spam_flagged, raw_json
                    ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22)",
                    params![
                        session_id,
                        record.msg_id,
                        record.timestamp_ms,
                        record.user.user_id,
                        record.user.unique_id,
                        record.user.nickname,
                        record.comment,
                        record.normalized,
                        record.content_language,
                        record.at_user_id,
                        record.at_unique_id,
                        emotes_json,
                        record.user_consume_in_room,
                        record.user_like_cnt_in_room,
                        record.user_comment_cnt_in_room,
                        record.user_share_cnt_in_room,
                        record.quick_chat_scene,
                        record.is_flagged,
                        is_duplicate_of_user as i32,
                        is_unique_global as i32,
                        is_spam_flagged as i32,
                        raw_json
                    ],
                ) {
                    Ok(_) => db_written += 1,
                    Err(_) => db_errors += 1,
                }
            }
            StorageCmd::Gift(g) => {
                global.send(GlobalDbCmd::Gift {
                    session_id: session_id.to_string(),
                    streamer: active_streamer.clone(),
                    gift: g.clone(),
                });
                if g.user.user_id != 0 {
                    let add_gift = if g.is_final { 1 } else { 0 };
                    let add_coins = if g.is_final { g.total_diamonds } else { 0 };
                    let _ = upsert_viewer(
                        &tx,
                        &g.user,
                        g.timestamp_ms,
                        0,
                        0,
                        add_gift,
                        add_coins,
                        0,
                        0,
                        0,
                        0,
                        0,
                        None,
                    );
                }
                // Full raw JSON is stored compressed in *_events.jsonl.gz; avoid duplicating it per SQLite row.
                let raw_json = "";
                match tx.execute(
                    "INSERT INTO gifts (
                        session_id, msg_id, streak_id, timestamp_ms, user_id, unique_id, nickname,
                        gift_id, gift_name, gift_describe, gift_type, unit_diamonds, repeat_count,
                        delta_count, delta_diamonds, total_diamonds, is_combo, is_final,
                        to_user_id, to_unique_id, to_nickname, order_id, from_platform, raw_json
                    ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23,?24)",
                    params![
                        session_id,
                        g.msg_id,
                        g.streak_id as i64,
                        g.timestamp_ms,
                        g.user.user_id,
                        g.user.unique_id,
                        g.user.nickname,
                        g.gift_id,
                        g.gift_name,
                        g.gift_describe,
                        g.gift_type,
                        g.unit_diamonds,
                        g.repeat_count,
                        g.delta_count,
                        g.delta_diamonds,
                        g.total_diamonds,
                        g.is_combo as i32,
                        g.is_final as i32,
                        g.to_user_id,
                        g.to_unique_id,
                        g.to_nickname,
                        g.order_id,
                        g.from_platform,
                        raw_json
                    ],
                ) {
                    Ok(_) => db_written += 1,
                    Err(_) => db_errors += 1,
                }
            }
            StorageCmd::ViewerStats {
                viewer,
                timestamp_ms,
                add_like,
                add_join,
                add_follow,
                add_share,
                add_sub,
                audience_score,
            } => {
                if viewer.user_id != 0 {
                    global.send(GlobalDbCmd::ViewerStats {
                        session_id: session_id.to_string(),
                        streamer: active_streamer.clone(),
                        viewer: viewer.clone(),
                        timestamp_ms,
                        add_like,
                        add_join,
                        add_follow,
                        add_share,
                        add_sub,
                        audience_score,
                    });
                    match upsert_viewer(
                        &tx,
                        &viewer,
                        timestamp_ms,
                        0,
                        0,
                        0,
                        0,
                        add_like,
                        add_share,
                        add_join,
                        add_follow,
                        add_sub,
                        audience_score,
                    ) {
                        Ok(_) => db_written += 1,
                        Err(_) => db_errors += 1,
                    }
                }
            }
            StorageCmd::GenericEvent(ev) => {
                // Follow/Share/Subscribe are already recorded into global_viewer_events from ViewerStats (avoid 2x duplicates).
                let already_logged = matches!(
                    ev.event_type.as_str(),
                    "Follow" | "Share" | "Subscribe" | "Join"
                );
                if !already_logged {
                    if let Some(ref u) = ev.user {
                        global.send(GlobalDbCmd::GenericEvent {
                            session_id: session_id.to_string(),
                            streamer: active_streamer.clone(),
                            viewer: u.clone(),
                            event_type: ev.event_type.clone(),
                            summary: ev.summary.clone(),
                            timestamp_ms: ev.timestamp_ms,
                        });
                    }
                }
                let (uid, uname) = match &ev.user {
                    Some(u) => (u.user_id, u.unique_id.as_str()),
                    None => (0, ""),
                };
                // Full raw JSON lives in *_events.jsonl.gz; SQLite stores compact structured summary only.
                let raw_json = "";
                match tx.execute(
                    "INSERT INTO events_log (session_id, event_type, timestamp_ms, user_id, unique_id, summary, raw_json)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                    params![session_id, ev.event_type, ev.timestamp_ms, uid, uname, ev.summary, raw_json],
                ) {
                    Ok(_) => db_written += 1,
                    Err(_) => db_errors += 1,
                }
            }
            StorageCmd::Jsonl(entry) => {
                if let Some(w) = jsonl_writer.as_mut() {
                    if let Ok(line) = serde_json::to_string(&entry) {
                        if w.write_all(line.as_bytes()).is_ok() && w.write_all(b"\n").is_ok() {
                            jsonl_written += 1;
                        }
                    }
                }
            }
            StorageCmd::StatsSnapshot(s) => {
                global.send(GlobalDbCmd::Metric1s {
                    session_id: session_id.to_string(),
                    streamer: active_streamer.clone(),
                    snap: s.clone(),
                });
                if let Some(w) = metrics_writer.as_mut() {
                    if let Ok(line) = serde_json::to_string(&s) {
                        if w.write_all(line.as_bytes()).is_ok() && w.write_all(b"\n").is_ok() {
                            metrics_written += 1;
                        }
                    }
                }
                match tx.execute(
                    "INSERT INTO viewer_stats_snapshots (
                        session_id, timestamp_ms, iso_time, uptime_secs,
                        viewer_count, peak_viewers, room_total_viewers, unique_viewers_seen, total_joins,
                        total_messages, unique_messages_global, duplicate_messages_global, unique_chatters,
                        msg_per_sec, msgs_per_min, msgs_this_sec, likes_per_sec, likes_this_sec, events_per_sec,
                        total_gifts_final, total_gift_items, total_coins, coins_this_sec, active_gift_streaks, total_envelopes,
                        total_likes_accumulated, total_likes_room, total_follows, total_shares, total_subscribes,
                        total_spammers, deleted_messages, total_events_raw
                    ) VALUES (
                        ?1,?2,?3,?4,
                        ?5,?6,?7,?8,?9,
                        ?10,?11,?12,?13,
                        ?14,?15,?16,?17,?18,?19,
                        ?20,?21,?22,?23,?24,?25,
                        ?26,?27,?28,?29,?30,
                        ?31,?32,?33
                    )",
                    params![
                        session_id,
                        s.timestamp_ms,
                        s.iso_time,
                        s.uptime_secs as i64,
                        s.viewer_count,
                        s.peak_viewers,
                        s.room_total_viewers,
                        s.unique_viewers_seen as i64,
                        s.total_joins as i64,
                        s.total_messages as i64,
                        s.unique_messages_global as i64,
                        s.duplicate_messages_global as i64,
                        s.unique_chatters as i64,
                        s.msgs_per_sec,
                        s.msgs_per_min,
                        s.msgs_this_sec as i64,
                        s.likes_per_sec,
                        s.likes_this_sec as i64,
                        s.events_per_sec,
                        s.total_gifts_final as i64,
                        s.total_gift_items as i64,
                        s.total_coins,
                        s.coins_this_sec as i64,
                        s.active_gift_streaks as i64,
                        s.total_envelopes as i64,
                        s.total_likes_accumulated,
                        s.total_likes_room,
                        s.total_follows as i64,
                        s.total_shares as i64,
                        s.total_subscribes as i64,
                        s.total_spammers as i64,
                        s.deleted_messages as i64,
                        s.total_events_raw as i64,
                    ],
                ) {
                    Ok(_) => db_written += 1,
                    Err(_) => db_errors += 1,
                }
            }
            StorageCmd::FinalizeSession {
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
                global.send(GlobalDbCmd::FinalizeSession {
                    session_id: session_id.to_string(),
                    streamer: active_streamer.clone(),
                    ended_at: ended_at.clone(),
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
                });
                let _ = tx.execute(
                    "UPDATE sessions SET
                        ended_at = ?1,
                        peak_viewers = ?2,
                        total_messages = ?3,
                        total_unique_messages = ?4,
                        total_coins = ?5,
                        total_gifts = ?6,
                        total_likes = ?7,
                        total_follows = ?8,
                        total_shares = ?9,
                        total_joins = ?10,
                        total_subs = ?11
                     WHERE session_id = ?12",
                    params![
                        ended_at,
                        peak_viewers,
                        total_messages as i64,
                        total_unique_messages as i64,
                        total_coins,
                        total_gifts as i64,
                        total_likes,
                        total_follows as i64,
                        total_shares as i64,
                        total_joins as i64,
                        total_subs as i64,
                        session_id
                    ],
                );
            }
            StorageCmd::ExportCsv(_) | StorageCmd::FlushNow(_) | StorageCmd::Shutdown(_) => {}
        }
    }

    if tx.commit().is_err() {
        db_errors += 1;
    }

    (jsonl_written, metrics_written, db_written, db_errors)
}

#[allow(clippy::too_many_arguments)]
fn upsert_viewer(
    tx: &rusqlite::Transaction<'_>,
    v: &crate::models::ViewerSnapshot,
    ts_ms: i64,
    add_msg: i64,
    add_dup_msg: i64,
    add_gift: i64,
    add_coins: i64,
    add_like: i64,
    add_share: i64,
    add_join: i64,
    add_follow: i64,
    add_sub: i64,
    audience_score: Option<i64>,
) -> Result<(), rusqlite::Error> {
    let badge_summary = v.badge_compact();
    let raw_json = serde_json::to_string(&v.raw_json).unwrap_or_else(|_| "{}".into());
    let aud_val = audience_score.unwrap_or(0);

    tx.execute(
        "INSERT INTO viewers (
            user_id, unique_id, nickname, sec_uid, bio, avatar_url, verified, verified_reason,
            is_moderator, is_super_admin, is_muted, is_subscriber, is_follower, is_following,
            follow_status, follower_count, following_count, gifter_level, pay_score,
            total_diamond_spent_account, fan_club_name, fan_club_level, top_vip_no,
            badge_summary, first_seen_ms, last_seen_ms,
            msg_count, dup_msg_count, gift_count, coins_spent, like_count, share_count,
            join_count, follow_count, sub_count, audience_score, raw_user_json
        ) VALUES (
            ?1,?2,?3,?4,?5,?6,?7,?8,
            ?9,?10,?11,?12,?13,?14,
            ?15,?16,?17,?18,?19,
            ?20,?21,?22,?23,
            ?24,?25,?26,
            ?27,?28,?29,?30,?31,?32,
            ?33,?34,?35,?36,?37
        )
        ON CONFLICT(user_id) DO UPDATE SET
            unique_id = CASE WHEN excluded.unique_id != '' THEN excluded.unique_id ELSE viewers.unique_id END,
            nickname = CASE WHEN excluded.nickname != '' THEN excluded.nickname ELSE viewers.nickname END,
            sec_uid = CASE WHEN excluded.sec_uid != '' THEN excluded.sec_uid ELSE viewers.sec_uid END,
            bio = CASE WHEN excluded.bio != '' THEN excluded.bio ELSE viewers.bio END,
            avatar_url = CASE WHEN excluded.avatar_url != '' THEN excluded.avatar_url ELSE viewers.avatar_url END,
            verified = MAX(viewers.verified, excluded.verified),
            is_moderator = MAX(viewers.is_moderator, excluded.is_moderator),
            is_super_admin = MAX(viewers.is_super_admin, excluded.is_super_admin),
            is_muted = MAX(viewers.is_muted, excluded.is_muted),
            is_subscriber = MAX(viewers.is_subscriber, excluded.is_subscriber),
            is_follower = MAX(viewers.is_follower, excluded.is_follower),
            is_following = MAX(viewers.is_following, excluded.is_following),
            follow_status = MAX(viewers.follow_status, excluded.follow_status),
            follower_count = MAX(viewers.follower_count, excluded.follower_count),
            following_count = MAX(viewers.following_count, excluded.following_count),
            gifter_level = MAX(viewers.gifter_level, excluded.gifter_level),
            pay_score = MAX(viewers.pay_score, excluded.pay_score),
            total_diamond_spent_account = MAX(viewers.total_diamond_spent_account, excluded.total_diamond_spent_account),
            fan_club_name = CASE WHEN excluded.fan_club_name != '' THEN excluded.fan_club_name ELSE viewers.fan_club_name END,
            fan_club_level = MAX(viewers.fan_club_level, excluded.fan_club_level),
            top_vip_no = CASE WHEN excluded.top_vip_no > 0 THEN excluded.top_vip_no ELSE viewers.top_vip_no END,
            badge_summary = CASE WHEN excluded.badge_summary != '' THEN excluded.badge_summary ELSE viewers.badge_summary END,
            last_seen_ms = MAX(viewers.last_seen_ms, excluded.last_seen_ms),
            msg_count = viewers.msg_count + excluded.msg_count,
            dup_msg_count = viewers.dup_msg_count + excluded.dup_msg_count,
            gift_count = viewers.gift_count + excluded.gift_count,
            coins_spent = viewers.coins_spent + excluded.coins_spent,
            like_count = viewers.like_count + excluded.like_count,
            share_count = viewers.share_count + excluded.share_count,
            join_count = viewers.join_count + excluded.join_count,
            follow_count = viewers.follow_count + excluded.follow_count,
            sub_count = viewers.sub_count + excluded.sub_count,
            audience_score = MAX(viewers.audience_score, excluded.audience_score),
            raw_user_json = CASE WHEN length(excluded.raw_user_json) > length(COALESCE(viewers.raw_user_json, '')) THEN excluded.raw_user_json ELSE viewers.raw_user_json END
        ",
        params![
            v.user_id,
            v.unique_id,
            v.nickname,
            v.sec_uid,
            v.bio,
            v.avatar_url,
            v.verified as i32,
            v.verified_reason,
            v.is_moderator as i32,
            v.is_super_admin as i32,
            v.is_muted as i32,
            v.is_subscriber as i32,
            v.is_follower as i32,
            v.is_following as i32,
            v.follow_status,
            v.follower_count,
            v.following_count,
            v.gifter_level,
            v.pay_score,
            v.total_diamond_spent_account,
            v.fan_club_name,
            v.fan_club_level,
            v.top_vip_no,
            badge_summary,
            ts_ms,
            ts_ms,
            add_msg,
            add_dup_msg,
            add_gift,
            add_coins,
            add_like,
            add_share,
            add_join,
            add_follow,
            add_sub,
            aud_val,
            raw_json
        ],
    )?;
    Ok(())
}

fn export_session_csv(conn: &Connection, export_root: &Path, session_id: &str) -> Result<String, String> {
    let stamp = Local::now().format("%Y%m%d_%H%M%S").to_string();
    let dir = export_root.join(format!("{session_id}_{stamp}"));
    fs::create_dir_all(&dir).map_err(|e| e.to_string())?;

    // messages.csv
    {
        let mut wtr = csv::Writer::from_path(dir.join("messages.csv")).map_err(|e| e.to_string())?;
        wtr.write_record([
            "timestamp_ms", "msg_id", "user_id", "unique_id", "nickname",
            "comment", "is_duplicate_of_user", "is_unique_global", "is_spam_flagged",
            "content_language", "at_unique_id", "user_consume_in_room",
        ]).map_err(|e| e.to_string())?;
        let mut stmt = conn
            .prepare(
                "SELECT timestamp_ms, msg_id, user_id, unique_id, nickname, comment,
                        is_duplicate_of_user, is_unique_global, is_spam_flagged,
                        content_language, at_unique_id, user_consume_in_room
                 FROM messages WHERE session_id = ?1 ORDER BY timestamp_ms ASC",
            )
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map([session_id], |r| {
                Ok(vec![
                    r.get::<_, i64>(0)?.to_string(),
                    r.get::<_, i64>(1)?.to_string(),
                    r.get::<_, i64>(2)?.to_string(),
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, String>(5)?,
                    r.get::<_, i32>(6)?.to_string(),
                    r.get::<_, i32>(7)?.to_string(),
                    r.get::<_, i32>(8)?.to_string(),
                    r.get::<_, String>(9)?,
                    r.get::<_, String>(10)?,
                    r.get::<_, i64>(11)?.to_string(),
                ])
            })
            .map_err(|e| e.to_string())?;
        for row in rows.flatten() {
            let _ = wtr.write_record(&row);
        }
        let _ = wtr.flush();
    }

    // gifts.csv
    {
        let mut wtr = csv::Writer::from_path(dir.join("gifts.csv")).map_err(|e| e.to_string())?;
        wtr.write_record([
            "timestamp_ms", "streak_id", "user_id", "unique_id", "nickname",
            "gift_id", "gift_name", "unit_diamonds", "repeat_count", "delta_count",
            "total_diamonds", "is_combo", "is_final", "to_unique_id", "order_id",
        ]).map_err(|e| e.to_string())?;
        let mut stmt = conn
            .prepare(
                "SELECT timestamp_ms, streak_id, user_id, unique_id, nickname,
                        gift_id, gift_name, unit_diamonds, repeat_count, delta_count,
                        total_diamonds, is_combo, is_final, to_unique_id, order_id
                 FROM gifts WHERE session_id = ?1 ORDER BY timestamp_ms ASC",
            )
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map([session_id], |r| {
                Ok(vec![
                    r.get::<_, i64>(0)?.to_string(),
                    r.get::<_, i64>(1)?.to_string(),
                    r.get::<_, i64>(2)?.to_string(),
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, i32>(5)?.to_string(),
                    r.get::<_, String>(6)?,
                    r.get::<_, i64>(7)?.to_string(),
                    r.get::<_, i32>(8)?.to_string(),
                    r.get::<_, i32>(9)?.to_string(),
                    r.get::<_, i64>(10)?.to_string(),
                    r.get::<_, i32>(11)?.to_string(),
                    r.get::<_, i32>(12)?.to_string(),
                    r.get::<_, String>(13)?,
                    r.get::<_, String>(14)?,
                ])
            })
            .map_err(|e| e.to_string())?;
        for row in rows.flatten() {
            let _ = wtr.write_record(&row);
        }
        let _ = wtr.flush();
    }

    // viewers.csv
    {
        let mut wtr = csv::Writer::from_path(dir.join("viewers.csv")).map_err(|e| e.to_string())?;
        wtr.write_record([
            "user_id", "unique_id", "nickname", "badges", "gifter_level",
            "follower_count", "msg_count", "dup_msg_count", "gift_count",
            "coins_spent", "like_count", "share_count", "join_count", "follow_count",
            "audience_score", "verified", "is_moderator", "is_subscriber", "is_follower",
        ]).map_err(|e| e.to_string())?;
        let mut stmt = conn
            .prepare(
                "SELECT user_id, unique_id, nickname, badge_summary, gifter_level,
                        follower_count, msg_count, dup_msg_count, gift_count,
                        coins_spent, like_count, share_count, join_count, follow_count,
                        audience_score, verified, is_moderator, is_subscriber, is_follower
                 FROM viewers ORDER BY coins_spent DESC, msg_count DESC",
            )
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map([], |r| {
                Ok(vec![
                    r.get::<_, i64>(0)?.to_string(),
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, i64>(4)?.to_string(),
                    r.get::<_, i64>(5)?.to_string(),
                    r.get::<_, i64>(6)?.to_string(),
                    r.get::<_, i64>(7)?.to_string(),
                    r.get::<_, i64>(8)?.to_string(),
                    r.get::<_, i64>(9)?.to_string(),
                    r.get::<_, i64>(10)?.to_string(),
                    r.get::<_, i64>(11)?.to_string(),
                    r.get::<_, i64>(12)?.to_string(),
                    r.get::<_, i64>(13)?.to_string(),
                    r.get::<_, i64>(14)?.to_string(),
                    r.get::<_, i32>(15)?.to_string(),
                    r.get::<_, i32>(16)?.to_string(),
                    r.get::<_, i32>(17)?.to_string(),
                    r.get::<_, i32>(18)?.to_string(),
                ])
            })
            .map_err(|e| e.to_string())?;
        for row in rows.flatten() {
            let _ = wtr.write_record(&row);
        }
        let _ = wtr.flush();
    }

    // metrics_1s.csv
    {
        let mut wtr = csv::Writer::from_path(dir.join("metrics_1s.csv")).map_err(|e| e.to_string())?;
        wtr.write_record([
            "iso_time", "timestamp_ms", "uptime_secs", "viewer_count", "peak_viewers",
            "room_total_viewers", "unique_viewers_seen", "total_joins",
            "total_messages", "unique_messages_global", "duplicate_messages_global", "unique_chatters",
            "msg_per_sec", "msgs_per_min", "msgs_this_sec",
            "likes_per_sec", "likes_this_sec", "events_per_sec",
            "total_gifts_final", "total_gift_items", "total_coins", "coins_this_sec",
            "active_gift_streaks", "total_envelopes",
            "total_likes_accumulated", "total_likes_room",
            "total_follows", "total_shares", "total_subscribes",
            "total_spammers", "deleted_messages", "total_events_raw",
        ]).map_err(|e| e.to_string())?;
        let mut stmt = conn
            .prepare(
                "SELECT iso_time, timestamp_ms, uptime_secs, viewer_count, peak_viewers,
                        room_total_viewers, unique_viewers_seen, total_joins,
                        total_messages, unique_messages_global, duplicate_messages_global, unique_chatters,
                        msg_per_sec, msgs_per_min, msgs_this_sec,
                        likes_per_sec, likes_this_sec, events_per_sec,
                        total_gifts_final, total_gift_items, total_coins, coins_this_sec,
                        active_gift_streaks, total_envelopes,
                        total_likes_accumulated, total_likes_room,
                        total_follows, total_shares, total_subscribes,
                        total_spammers, deleted_messages, total_events_raw
                 FROM viewer_stats_snapshots WHERE session_id = ?1 ORDER BY timestamp_ms ASC",
            )
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map([session_id], |r| {
                Ok(vec![
                    r.get::<_, String>(0).unwrap_or_default(),
                    r.get::<_, i64>(1)?.to_string(),
                    r.get::<_, i64>(2).unwrap_or(0).to_string(),
                    r.get::<_, i64>(3)?.to_string(),
                    r.get::<_, i64>(4).unwrap_or(0).to_string(),
                    r.get::<_, i64>(5).unwrap_or(0).to_string(),
                    r.get::<_, i64>(6).unwrap_or(0).to_string(),
                    r.get::<_, i64>(7).unwrap_or(0).to_string(),
                    r.get::<_, i64>(8).unwrap_or(0).to_string(),
                    r.get::<_, i64>(9).unwrap_or(0).to_string(),
                    r.get::<_, i64>(10).unwrap_or(0).to_string(),
                    r.get::<_, i64>(11).unwrap_or(0).to_string(),
                    format!("{:.3}", r.get::<_, f64>(12).unwrap_or(0.0)),
                    format!("{:.2}", r.get::<_, f64>(13).unwrap_or(0.0)),
                    r.get::<_, i64>(14).unwrap_or(0).to_string(),
                    format!("{:.3}", r.get::<_, f64>(15).unwrap_or(0.0)),
                    r.get::<_, i64>(16).unwrap_or(0).to_string(),
                    format!("{:.3}", r.get::<_, f64>(17).unwrap_or(0.0)),
                    r.get::<_, i64>(18).unwrap_or(0).to_string(),
                    r.get::<_, i64>(19).unwrap_or(0).to_string(),
                    r.get::<_, i64>(20).unwrap_or(0).to_string(),
                    r.get::<_, i64>(21).unwrap_or(0).to_string(),
                    r.get::<_, i64>(22).unwrap_or(0).to_string(),
                    r.get::<_, i64>(23).unwrap_or(0).to_string(),
                    r.get::<_, i64>(24).unwrap_or(0).to_string(),
                    r.get::<_, i64>(25).unwrap_or(0).to_string(),
                    r.get::<_, i64>(26).unwrap_or(0).to_string(),
                    r.get::<_, i64>(27).unwrap_or(0).to_string(),
                    r.get::<_, i64>(28).unwrap_or(0).to_string(),
                    r.get::<_, i64>(29).unwrap_or(0).to_string(),
                    r.get::<_, i64>(30).unwrap_or(0).to_string(),
                    r.get::<_, i64>(31).unwrap_or(0).to_string(),
                ])
            })
            .map_err(|e| e.to_string())?;
        for row in rows.flatten() {
            let _ = wtr.write_record(&row);
        }
        let _ = wtr.flush();
    }

    Ok(dir.to_string_lossy().to_string())
}
