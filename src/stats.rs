use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

use chrono::Local;

use crate::config::AppConfig;
use crate::models::{
    ChatRecord, ChatterRow, ConnectionState, DashboardSnapshot, FeedHeader, GiftRecord,
    GiftTypeRow, GifterRow, RecentGiftRow, RepeatedMsgRow, RoomMeta, SpammerRow, StorageMetrics,
    TelemetrySnapshot, ViewerRow, ViewerSnapshot,
};

struct ViewerAgg {
    user_id: i64,
    handle: String,
    nickname: String,
    badges: String,
    gifter_level: i64,
    follower_count: i64,
    msgs: u64,
    unique_msgs: u64,
    dup_msgs: u64,
    coins: i64,
    gifts: u64,
    gift_items: u64,
    gift_counts: HashMap<String, u64>,
    likes: u64,
    joins: u64,
    follows: u64,
    shares: u64,
    subs: u64,
    audience_score: i64,
    last_seen: String,
    seen_norms: HashMap<String, u32>,
    msg_timestamps: VecDeque<Instant>,
    max_burst_in_window: u32,
    repeat_peak_count: u32,
    top_repeated_msg: String,
    recent_msgs: VecDeque<(String, String)>,
    is_spam: bool,
    spam_score: u32,
    spam_reason: String,
}

impl ViewerAgg {
    fn from_snapshot(v: &ViewerSnapshot, now_str: &str) -> Self {
        Self {
            user_id: v.user_id,
            handle: v.display_handle(),
            nickname: v.nickname.clone(),
            badges: v.badge_compact(),
            gifter_level: v.gifter_level,
            follower_count: v.follower_count,
            msgs: 0,
            unique_msgs: 0,
            dup_msgs: 0,
            coins: 0,
            gifts: 0,
            gift_items: 0,
            gift_counts: HashMap::new(),
            likes: 0,
            joins: 0,
            follows: 0,
            shares: 0,
            subs: 0,
            audience_score: 0,
            last_seen: now_str.to_string(),
            seen_norms: HashMap::new(),
            msg_timestamps: VecDeque::new(),
            max_burst_in_window: 0,
            repeat_peak_count: 0,
            top_repeated_msg: String::new(),
            recent_msgs: VecDeque::with_capacity(10),
            is_spam: false,
            spam_score: 0,
            spam_reason: String::new(),
        }
    }

    fn merge_snapshot(&mut self, v: &ViewerSnapshot, now_str: &str) {
        if !v.unique_id.is_empty() {
            self.handle = format!("@{}", v.unique_id);
        }
        if !v.nickname.is_empty() {
            self.nickname = v.nickname.clone();
        }
        let b = v.badge_compact();
        if !b.is_empty() {
            self.badges = b;
        }
        if v.gifter_level > self.gifter_level {
            self.gifter_level = v.gifter_level;
        }
        if v.follower_count > self.follower_count {
            self.follower_count = v.follower_count;
        }
        self.last_seen = now_str.to_string();
    }

    fn top_gift_name(&self) -> String {
        self.gift_counts
            .iter()
            .max_by_key(|(_, c)| *c)
            .map(|(n, c)| format!("{n} ({c})"))
            .unwrap_or_default()
    }
}

struct GiftTypeAgg {
    gift_id: i32,
    gift_name: String,
    unit_diamonds: i64,
    times_sent: u64,
    total_items: u64,
    total_diamonds: i64,
}

struct RepeatedMsgAgg {
    sample: String,
    count: u64,
    authors: HashSet<i64>,
    author_counts: HashMap<String, u64>,
}

pub struct ChatOutcome {
    pub is_duplicate_of_user: bool,
    pub is_unique_global: bool,
    pub is_spam_flagged: bool,
    pub spam_reason: String,
}

pub struct StatsEngine {
    pub streamer: String,
    pub session_id: String,
    pub started_at: Instant,
    pub started_at_str: String,
    pub state: ConnectionState,
    pub status_note: String,
    pub room_id: String,
    pub room_title: String,
    pub current_viewers: i64,
    pub peak_viewers: i64,
    viewer_sample_sum: u128,
    viewer_sample_cnt: u64,
    pub room_total_viewers: i64,
    pub total_joins: u64,
    pub total_messages: u64,
    pub duplicate_messages_global: u64,
    pub total_gifts_final: u64,
    pub total_gift_items: u64,
    pub total_gift_events_raw: u64,
    pub total_coins: i64,
    pub active_gift_streaks: usize,
    pub total_likes_accumulated: i64,
    pub total_likes_room: i64,
    pub total_follows: u64,
    pub total_shares: u64,
    pub total_subscribes: u64,
    pub total_envelopes: u64,
    pub total_events_raw: u64,
    pub deleted_messages: u64,
    pub peak_msgs_per_sec: f64,

    spam_burst_count: u32,
    spam_burst_window: Duration,
    spam_repeat_threshold: u32,
    coin_usd_rate: f64,

    msg_times_10s: VecDeque<Instant>,
    msg_times_60s: VecDeque<Instant>,
    like_times_10s: VecDeque<(Instant, i64)>,
    event_times_10s: VecDeque<Instant>,

    // 60-second sparkline buckets (one per second)
    last_bucket_sec: u64,
    viewer_buckets: VecDeque<u64>,
    msg_buckets: VecDeque<u64>,
    like_buckets: VecDeque<u64>,
    coin_buckets: VecDeque<u64>,

    viewers: HashMap<i64, ViewerAgg>,
    gift_types: HashMap<i32, GiftTypeAgg>,
    repeated_msgs: HashMap<String, RepeatedMsgAgg>,
    event_type_counts: HashMap<String, u64>,
    recent_gifts: VecDeque<RecentGiftRow>,
    biggest_gift: Option<RecentGiftRow>,
    diagnostics_log: VecDeque<String>,
}

impl StatsEngine {
    pub fn new(streamer: String, session_id: String, cfg: &AppConfig) -> Self {
        Self {
            streamer,
            session_id,
            started_at: Instant::now(),
            started_at_str: Local::now().format("%Y-%m-%d %H:%M:%S").to_string(),
            state: ConnectionState::Connecting,
            status_note: "Инициализация...".to_string(),
            room_id: String::new(),
            room_title: String::new(),
            current_viewers: 0,
            peak_viewers: 0,
            viewer_sample_sum: 0,
            viewer_sample_cnt: 0,
            room_total_viewers: 0,
            total_joins: 0,
            total_messages: 0,
            duplicate_messages_global: 0,
            total_gifts_final: 0,
            total_gift_items: 0,
            total_gift_events_raw: 0,
            total_coins: 0,
            active_gift_streaks: 0,
            total_likes_accumulated: 0,
            total_likes_room: 0,
            total_follows: 0,
            total_shares: 0,
            total_subscribes: 0,
            total_envelopes: 0,
            total_events_raw: 0,
            deleted_messages: 0,
            peak_msgs_per_sec: 0.0,
            spam_burst_count: cfg.spam_burst_count.max(2),
            spam_burst_window: Duration::from_secs(cfg.spam_burst_window_secs.max(1)),
            spam_repeat_threshold: cfg.spam_repeat_threshold.max(2),
            coin_usd_rate: cfg.coin_usd_rate,
            msg_times_10s: VecDeque::new(),
            msg_times_60s: VecDeque::new(),
            like_times_10s: VecDeque::new(),
            event_times_10s: VecDeque::new(),
            last_bucket_sec: 0,
            viewer_buckets: VecDeque::from(vec![0; 60]),
            msg_buckets: VecDeque::from(vec![0; 60]),
            like_buckets: VecDeque::from(vec![0; 60]),
            coin_buckets: VecDeque::from(vec![0; 60]),
            viewers: HashMap::new(),
            gift_types: HashMap::new(),
            repeated_msgs: HashMap::new(),
            event_type_counts: HashMap::new(),
            recent_gifts: VecDeque::with_capacity(80),
            biggest_gift: None,
            diagnostics_log: VecDeque::with_capacity(120),
        }
    }

    pub fn push_log(&mut self, msg: impl Into<String>) {
        let line = format!("[{}] {}", Local::now().format("%H:%M:%S"), msg.into());
        if self.diagnostics_log.len() >= 120 {
            self.diagnostics_log.pop_front();
        }
        self.diagnostics_log.push_back(line);
    }

    pub fn advance_buckets(&mut self) {
        let elapsed_sec = self.started_at.elapsed().as_secs();
        if elapsed_sec > self.last_bucket_sec {
            let diff = (elapsed_sec - self.last_bucket_sec).min(60);
            let cur_v = self.current_viewers.max(0) as u64;
            for _ in 0..diff {
                self.viewer_buckets.push_back(cur_v);
                self.msg_buckets.push_back(0);
                self.like_buckets.push_back(0);
                self.coin_buckets.push_back(0);
                if self.viewer_buckets.len() > 60 {
                    self.viewer_buckets.pop_front();
                }
                if self.msg_buckets.len() > 60 {
                    self.msg_buckets.pop_front();
                }
                if self.like_buckets.len() > 60 {
                    self.like_buckets.pop_front();
                }
                if self.coin_buckets.len() > 60 {
                    self.coin_buckets.pop_front();
                }
            }
            self.last_bucket_sec = elapsed_sec;
        } else if let Some(last) = self.viewer_buckets.back_mut() {
            *last = self.current_viewers.max(0) as u64;
        }
    }

    fn prune_windows(&mut self, now: Instant) {
        let w10 = Duration::from_secs(10);
        let w60 = Duration::from_secs(60);
        while let Some(front) = self.msg_times_10s.front() {
            if now.duration_since(*front) > w10 {
                self.msg_times_10s.pop_front();
            } else {
                break;
            }
        }
        while let Some(front) = self.msg_times_60s.front() {
            if now.duration_since(*front) > w60 {
                self.msg_times_60s.pop_front();
            } else {
                break;
            }
        }
        while let Some((front, _)) = self.like_times_10s.front() {
            if now.duration_since(*front) > w10 {
                self.like_times_10s.pop_front();
            } else {
                break;
            }
        }
        while let Some(front) = self.event_times_10s.front() {
            if now.duration_since(*front) > w10 {
                self.event_times_10s.pop_front();
            } else {
                break;
            }
        }
    }

    pub fn record_event_type(&mut self, name: &str) {
        self.advance_buckets();
        self.total_events_raw += 1;
        *self.event_type_counts.entry(name.to_string()).or_insert(0) += 1;
        let now = Instant::now();
        self.event_times_10s.push_back(now);
        self.prune_windows(now);
    }

    pub fn apply_room_meta(&mut self, meta: &RoomMeta) {
        if !meta.room_id.is_empty() {
            self.room_id = meta.room_id.clone();
        }
        if !meta.title.is_empty() {
            self.room_title = meta.title.clone();
        }
        if meta.viewers > 0 {
            self.current_viewers = meta.viewers;
            if meta.viewers > self.peak_viewers {
                self.peak_viewers = meta.viewers;
            }
        }
        if meta.total_viewers > self.room_total_viewers {
            self.room_total_viewers = meta.total_viewers;
        }
        if meta.likes > self.total_likes_room {
            self.total_likes_room = meta.likes;
        }
    }

    pub fn record_viewer_count(&mut self, viewers: i64, total_user: i64) {
        if viewers >= 0 {
            self.current_viewers = viewers;
            if viewers > self.peak_viewers {
                self.peak_viewers = viewers;
            }
        }
        if total_user > self.room_total_viewers {
            self.room_total_viewers = total_user;
        }
    }

    pub fn touch_viewer(&mut self, v: &ViewerSnapshot, audience_score: Option<i64>) {
        if v.user_id == 0 {
            return;
        }
        let now_str = Local::now().format("%H:%M:%S").to_string();
        let entry = self
            .viewers
            .entry(v.user_id)
            .or_insert_with(|| ViewerAgg::from_snapshot(v, &now_str));
        entry.merge_snapshot(v, &now_str);
        if let Some(sc) = audience_score {
            if sc > entry.audience_score {
                entry.audience_score = sc;
            }
        }
    }

    pub fn record_chat(&mut self, chat: &ChatRecord) -> ChatOutcome {
        let now = Instant::now();
        let now_str = Local::now().format("%H:%M:%S").to_string();
        self.advance_buckets();

        self.total_messages += 1;
        self.msg_times_10s.push_back(now);
        self.msg_times_60s.push_back(now);
        if let Some(last) = self.msg_buckets.back_mut() {
            *last += 1;
        }
        self.prune_windows(now);

        let cur_rate = self.msg_times_10s.len() as f64 / 10.0;
        if cur_rate > self.peak_msgs_per_sec {
            self.peak_msgs_per_sec = cur_rate;
        }

        // Global uniqueness check
        let norm_key = if chat.normalized.is_empty() {
            chat.comment.trim().to_lowercase()
        } else {
            chat.normalized.clone()
        };

        let is_unique_global = if !norm_key.is_empty() {
            let entry = self.repeated_msgs.entry(norm_key.clone()).or_insert_with(|| {
                RepeatedMsgAgg {
                    sample: chat.comment.clone(),
                    count: 0,
                    authors: HashSet::new(),
                    author_counts: HashMap::new(),
                }
            });
            entry.count += 1;
            if chat.user.user_id != 0 {
                entry.authors.insert(chat.user.user_id);
            }
            *entry
                .author_counts
                .entry(chat.user.display_handle())
                .or_insert(0) += 1;
            if entry.count == 1 {
                true
            } else {
                self.duplicate_messages_global += 1;
                false
            }
        } else {
            true
        };

        let mut is_duplicate_of_user = false;
        let mut is_spam_flagged = false;
        let mut spam_reason = String::new();

        if chat.user.user_id != 0 {
            let burst_window = self.spam_burst_window;
            let burst_limit = self.spam_burst_count;
            let repeat_limit = self.spam_repeat_threshold;

            let v = self
                .viewers
                .entry(chat.user.user_id)
                .or_insert_with(|| ViewerAgg::from_snapshot(&chat.user, &now_str));
            v.merge_snapshot(&chat.user, &now_str);
            v.msgs += 1;

            if v.recent_msgs.len() >= 10 {
                v.recent_msgs.pop_front();
            }
            v.recent_msgs.push_back((now_str, chat.comment.clone()));

            // Per-user duplicate tracking
            if !norm_key.is_empty() {
                let c = v.seen_norms.entry(norm_key.clone()).or_insert(0);
                *c += 1;
                if *c == 1 {
                    v.unique_msgs += 1;
                } else {
                    v.dup_msgs += 1;
                    is_duplicate_of_user = true;
                }
                if *c > v.repeat_peak_count {
                    v.repeat_peak_count = *c;
                    v.top_repeated_msg = chat.comment.clone();
                }
            } else {
                v.unique_msgs += 1;
            }

            // Burst tracking
            v.msg_timestamps.push_back(now);
            while let Some(front) = v.msg_timestamps.front() {
                if now.duration_since(*front) > burst_window {
                    v.msg_timestamps.pop_front();
                } else {
                    break;
                }
            }
            let cur_burst = v.msg_timestamps.len() as u32;
            if cur_burst > v.max_burst_in_window {
                v.max_burst_in_window = cur_burst;
            }

            let mut reasons = Vec::new();
            let mut score = 0u32;
            if v.max_burst_in_window >= burst_limit {
                reasons.push(format!("флуд {}/{}с", v.max_burst_in_window, burst_window.as_secs()));
                score += (v.max_burst_in_window - burst_limit + 1) * 15;
            }
            if v.repeat_peak_count >= repeat_limit {
                reasons.push(format!("повтор x{}", v.repeat_peak_count));
                score += (v.repeat_peak_count - repeat_limit + 1) * 20;
            }
            if v.msgs >= 5 && v.dup_msgs as f64 / v.msgs as f64 >= 0.6 {
                reasons.push(format!("дубли {}%", (v.dup_msgs * 100) / v.msgs));
                score += 20;
            }

            if !reasons.is_empty() {
                v.is_spam = true;
                v.spam_score = score.max(v.spam_score);
                v.spam_reason = reasons.join(", ");
                is_spam_flagged = true;
                spam_reason = v.spam_reason.clone();
            }
        }

        ChatOutcome {
            is_duplicate_of_user,
            is_unique_global,
            is_spam_flagged,
            spam_reason,
        }
    }

    pub fn record_gift(&mut self, gift: &GiftRecord, active_streaks: usize) {
        self.advance_buckets();
        self.total_gift_events_raw += 1;
        self.active_gift_streaks = active_streaks;

        let now_str = Local::now().format("%H:%M:%S").to_string();
        if gift.user.user_id != 0 {
            let v = self
                .viewers
                .entry(gift.user.user_id)
                .or_insert_with(|| ViewerAgg::from_snapshot(&gift.user, &now_str));
            v.merge_snapshot(&gift.user, &now_str);
            if gift.is_final {
                v.gifts += 1;
                v.gift_items += gift.repeat_count.max(1) as u64;
                v.coins += gift.total_diamonds;
                *v.gift_counts.entry(gift.gift_name.clone()).or_insert(0) +=
                    gift.repeat_count.max(1) as u64;
            }
        }

        if gift.is_final {
            self.total_gifts_final += 1;
            self.total_gift_items += gift.repeat_count.max(1) as u64;
            self.total_coins += gift.total_diamonds;
            if let Some(last) = self.coin_buckets.back_mut() {
                *last += gift.total_diamonds.max(0) as u64;
            }

            let gt = self
                .gift_types
                .entry(gift.gift_id)
                .or_insert_with(|| GiftTypeAgg {
                    gift_id: gift.gift_id,
                    gift_name: gift.gift_name.clone(),
                    unit_diamonds: gift.unit_diamonds,
                    times_sent: 0,
                    total_items: 0,
                    total_diamonds: 0,
                });
            gt.times_sent += 1;
            gt.total_items += gift.repeat_count.max(1) as u64;
            gt.total_diamonds += gift.total_diamonds;
            if gift.unit_diamonds > 0 {
                gt.unit_diamonds = gift.unit_diamonds;
            }

            let row = RecentGiftRow {
                time_str: now_str,
                handle: gift.user.display_handle(),
                nickname: gift.user.nickname.clone(),
                gift_name: gift.gift_name.clone(),
                repeat_count: gift.repeat_count.max(1),
                unit_diamonds: gift.unit_diamonds,
                total_diamonds: gift.total_diamonds,
                is_combo: gift.is_combo,
                to_handle: if !gift.to_unique_id.is_empty() {
                    format!("@{}", gift.to_unique_id)
                } else {
                    gift.to_nickname.clone()
                },
            };

            if self
                .biggest_gift
                .as_ref()
                .map(|b| row.total_diamonds > b.total_diamonds)
                .unwrap_or(true)
            {
                self.biggest_gift = Some(row.clone());
            }

            if self.recent_gifts.len() >= 80 {
                self.recent_gifts.pop_front();
            }
            self.recent_gifts.push_back(row);
        }
    }

    pub fn record_like(&mut self, v: Option<&ViewerSnapshot>, delta: i64, room_total: i64, accumulated: i64) {
        self.advance_buckets();
        let now = Instant::now();
        self.total_likes_accumulated = accumulated;
        if room_total > self.total_likes_room {
            self.total_likes_room = room_total;
        }
        if delta > 0 {
            self.like_times_10s.push_back((now, delta));
            if let Some(last) = self.like_buckets.back_mut() {
                *last += delta as u64;
            }
        }
        self.prune_windows(now);
        if let Some(vs) = v {
            if vs.user_id != 0 {
                let now_str = Local::now().format("%H:%M:%S").to_string();
                let entry = self
                    .viewers
                    .entry(vs.user_id)
                    .or_insert_with(|| ViewerAgg::from_snapshot(vs, &now_str));
                entry.merge_snapshot(vs, &now_str);
                entry.likes += delta.max(0) as u64;
            }
        }
    }

    pub fn record_join(&mut self, v: Option<&ViewerSnapshot>) {
        self.total_joins += 1;
        if let Some(vs) = v {
            if vs.user_id != 0 {
                let now_str = Local::now().format("%H:%M:%S").to_string();
                let entry = self
                    .viewers
                    .entry(vs.user_id)
                    .or_insert_with(|| ViewerAgg::from_snapshot(vs, &now_str));
                entry.merge_snapshot(vs, &now_str);
                entry.joins += 1;
            }
        }
    }

    pub fn record_follow(&mut self, v: Option<&ViewerSnapshot>) {
        self.total_follows += 1;
        if let Some(vs) = v {
            if vs.user_id != 0 {
                let now_str = Local::now().format("%H:%M:%S").to_string();
                let entry = self
                    .viewers
                    .entry(vs.user_id)
                    .or_insert_with(|| ViewerAgg::from_snapshot(vs, &now_str));
                entry.merge_snapshot(vs, &now_str);
                entry.follows += 1;
            }
        }
    }

    pub fn record_share(&mut self, v: Option<&ViewerSnapshot>) {
        self.total_shares += 1;
        if let Some(vs) = v {
            if vs.user_id != 0 {
                let now_str = Local::now().format("%H:%M:%S").to_string();
                let entry = self
                    .viewers
                    .entry(vs.user_id)
                    .or_insert_with(|| ViewerAgg::from_snapshot(vs, &now_str));
                entry.merge_snapshot(vs, &now_str);
                entry.shares += 1;
            }
        }
    }

    pub fn record_subscribe(&mut self, v: Option<&ViewerSnapshot>) {
        self.total_subscribes += 1;
        if let Some(vs) = v {
            if vs.user_id != 0 {
                let now_str = Local::now().format("%H:%M:%S").to_string();
                let entry = self
                    .viewers
                    .entry(vs.user_id)
                    .or_insert_with(|| ViewerAgg::from_snapshot(vs, &now_str));
                entry.merge_snapshot(vs, &now_str);
                entry.subs += 1;
            }
        }
    }

    pub fn telemetry_snapshot(&mut self, timestamp_ms: i64) -> TelemetrySnapshot {
        self.advance_buckets();
        self.prune_windows(Instant::now());

        if self.current_viewers > 0 {
            self.viewer_sample_sum += self.current_viewers as u128;
            self.viewer_sample_cnt += 1;
        }

        let msgs_this_sec = self.msg_buckets.back().copied().unwrap_or(0);
        let likes_this_sec = self.like_buckets.back().copied().unwrap_or(0);
        let coins_this_sec = self.coin_buckets.back().copied().unwrap_or(0);

        let msgs_per_sec = self.msg_times_10s.len() as f64 / 10.0;
        let msgs_per_min = self.msg_times_60s.len() as f64;
        let likes_per_sec =
            self.like_times_10s.iter().map(|(_, d)| *d).sum::<i64>() as f64 / 10.0;
        let events_per_sec = self.event_times_10s.len() as f64 / 10.0;

        TelemetrySnapshot {
            timestamp_ms,
            iso_time: Local::now().to_rfc3339(),
            uptime_secs: self.started_at.elapsed().as_secs(),
            viewer_count: self.current_viewers,
            peak_viewers: self.peak_viewers,
            room_total_viewers: self.room_total_viewers,
            unique_viewers_seen: self.viewers.len(),
            total_joins: self.total_joins,
            total_messages: self.total_messages,
            unique_messages_global: self.repeated_msgs.len(),
            duplicate_messages_global: self.duplicate_messages_global,
            unique_chatters: self.viewers.values().filter(|v| v.msgs > 0).count(),
            msgs_per_sec,
            msgs_per_min,
            msgs_this_sec,
            likes_per_sec,
            likes_this_sec,
            events_per_sec,
            total_gifts_final: self.total_gifts_final,
            total_gift_items: self.total_gift_items,
            total_coins: self.total_coins,
            coins_this_sec,
            active_gift_streaks: self.active_gift_streaks,
            total_envelopes: self.total_envelopes,
            total_likes_accumulated: self.total_likes_accumulated,
            total_likes_room: self.total_likes_room,
            total_follows: self.total_follows,
            total_shares: self.total_shares,
            total_subscribes: self.total_subscribes,
            total_spammers: self.viewers.values().filter(|v| v.is_spam).count(),
            deleted_messages: self.deleted_messages,
            total_events_raw: self.total_events_raw,
        }
    }

    pub fn feed_header(&mut self) -> FeedHeader {
        self.prune_windows(Instant::now());
        FeedHeader {
            streamer: self.streamer.clone(),
            room_id: self.room_id.clone(),
            state: self.state,
            status_note: self.status_note.clone(),
            current_viewers: self.current_viewers,
            total_messages: self.total_messages,
            total_gifts: self.total_gifts_final,
            total_coins: self.total_coins,
            msg_per_sec: self.msg_times_10s.len() as f64 / 10.0,
            total_likes: self.total_likes_accumulated.max(self.total_likes_room),
        }
    }

    pub fn snapshot(
        &mut self,
        ipc_addr: String,
        ipc_clients: usize,
        storage: StorageMetrics,
    ) -> DashboardSnapshot {
        self.advance_buckets();
        self.prune_windows(Instant::now());

        let msgs_per_sec_10s = self.msg_times_10s.len() as f64 / 10.0;
        let msgs_per_min_60s = self.msg_times_60s.len() as f64;
        let likes_per_sec_10s: f64 =
            self.like_times_10s.iter().map(|(_, d)| *d).sum::<i64>() as f64 / 10.0;
        let events_per_sec_10s = self.event_times_10s.len() as f64 / 10.0;

        let unique_chatters = self.viewers.values().filter(|v| v.msgs > 0).count();
        let total_spammers = self.viewers.values().filter(|v| v.is_spam).count();

        let mut top_spammers: Vec<SpammerRow> = self
            .viewers
            .values()
            .filter(|v| v.is_spam)
            .map(|v| SpammerRow {
                user_id: v.user_id,
                handle: v.handle.clone(),
                nickname: v.nickname.clone(),
                badges: v.badges.clone(),
                total_msgs: v.msgs,
                unique_msgs: v.unique_msgs,
                dup_msgs: v.dup_msgs,
                max_burst_in_window: v.max_burst_in_window,
                repeat_peak_count: v.repeat_peak_count,
                spam_score: v.spam_score,
                reason: v.spam_reason.clone(),
                top_repeated_msg: v.top_repeated_msg.clone(),
                recent_msgs: v.recent_msgs.iter().cloned().collect(),
            })
            .collect();
        top_spammers.sort_by(|a, b| b.spam_score.cmp(&a.spam_score).then(b.total_msgs.cmp(&a.total_msgs)));
        top_spammers.truncate(50);

        let mut top_gifters: Vec<GifterRow> = self
            .viewers
            .values()
            .filter(|v| v.coins > 0 || v.gifts > 0)
            .map(|v| GifterRow {
                user_id: v.user_id,
                handle: v.handle.clone(),
                nickname: v.nickname.clone(),
                badges: v.badges.clone(),
                gifter_level: v.gifter_level,
                coins_spent: v.coins,
                gift_events: v.gifts,
                gift_items: v.gift_items,
                top_gift: v.top_gift_name(),
            })
            .collect();
        top_gifters.sort_by(|a, b| b.coins_spent.cmp(&a.coins_spent).then(b.gift_items.cmp(&a.gift_items)));
        top_gifters.truncate(50);

        let mut top_chatters: Vec<ChatterRow> = self
            .viewers
            .values()
            .filter(|v| v.msgs > 0)
            .map(|v| ChatterRow {
                handle: v.handle.clone(),
                nickname: v.nickname.clone(),
                msgs: v.msgs,
                unique_msgs: v.unique_msgs,
                coins: v.coins,
                is_spam: v.is_spam,
            })
            .collect();
        top_chatters.sort_by(|a, b| b.msgs.cmp(&a.msgs));
        top_chatters.truncate(30);

        let mut top_repeated_msgs: Vec<RepeatedMsgRow> = self
            .repeated_msgs
            .values()
            .filter(|r| r.count >= 2)
            .map(|r| {
                let top_author = r
                    .author_counts
                    .iter()
                    .max_by_key(|(_, c)| *c)
                    .map(|(a, c)| format!("{a} ({c})"))
                    .unwrap_or_default();
                RepeatedMsgRow {
                    text: r.sample.clone(),
                    total_count: r.count,
                    unique_authors: r.authors.len(),
                    top_author,
                }
            })
            .collect();
        top_repeated_msgs.sort_by(|a, b| b.total_count.cmp(&a.total_count));
        top_repeated_msgs.truncate(30);

        let mut gift_types: Vec<GiftTypeRow> = self
            .gift_types
            .values()
            .map(|g| GiftTypeRow {
                gift_id: g.gift_id,
                gift_name: g.gift_name.clone(),
                unit_diamonds: g.unit_diamonds,
                times_sent: g.times_sent,
                total_items: g.total_items,
                total_diamonds: g.total_diamonds,
            })
            .collect();
        gift_types.sort_by(|a, b| b.total_diamonds.cmp(&a.total_diamonds));

        let mut all_viewers: Vec<ViewerRow> = self
            .viewers
            .values()
            .map(|v| ViewerRow {
                user_id: v.user_id,
                handle: v.handle.clone(),
                nickname: v.nickname.clone(),
                badges: v.badges.clone(),
                gifter_level: v.gifter_level,
                follower_count: v.follower_count,
                msgs: v.msgs,
                unique_msgs: v.unique_msgs,
                likes: v.likes,
                coins: v.coins,
                gifts: v.gifts,
                joins: v.joins,
                follows: v.follows,
                shares: v.shares,
                audience_score: v.audience_score,
                is_spam: v.is_spam,
                last_seen: v.last_seen.clone(),
            })
            .collect();
        all_viewers.sort_by(|a, b| {
            b.coins
                .cmp(&a.coins)
                .then(b.msgs.cmp(&a.msgs))
                .then(b.audience_score.cmp(&a.audience_score))
        });

        let mut event_type_counts: Vec<(String, u64)> = self
            .event_type_counts
            .iter()
            .map(|(k, v)| (k.clone(), *v))
            .collect();
        event_type_counts.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));

        DashboardSnapshot {
            streamer: self.streamer.clone(),
            session_id: self.session_id.clone(),
            started_at_str: self.started_at_str.clone(),
            uptime_secs: self.started_at.elapsed().as_secs(),
            state: self.state,
            status_note: self.status_note.clone(),
            room_id: self.room_id.clone(),
            room_title: self.room_title.clone(),
            current_viewers: self.current_viewers,
            peak_viewers: self.peak_viewers,
            avg_viewers: if self.viewer_sample_cnt > 0 {
                self.viewer_sample_sum as f64 / self.viewer_sample_cnt as f64
            } else {
                self.current_viewers as f64
            },
            room_total_viewers: self.room_total_viewers,
            total_joins: self.total_joins,
            unique_viewers_seen: self.viewers.len(),
            total_messages: self.total_messages,
            unique_messages_global: self.repeated_msgs.len(),
            duplicate_messages_global: self.duplicate_messages_global,
            unique_chatters,
            msgs_per_sec_10s,
            msgs_per_min_60s,
            peak_msgs_per_sec: self.peak_msgs_per_sec,
            total_gifts_final: self.total_gifts_final,
            total_gift_items: self.total_gift_items,
            total_gift_events_raw: self.total_gift_events_raw,
            total_coins: self.total_coins,
            active_gift_streaks: self.active_gift_streaks,
            coin_usd_rate: self.coin_usd_rate,
            total_likes_accumulated: self.total_likes_accumulated,
            total_likes_room: self.total_likes_room,
            likes_per_sec_10s,
            total_follows: self.total_follows,
            total_shares: self.total_shares,
            total_subscribes: self.total_subscribes,
            total_envelopes: self.total_envelopes,
            total_events_raw: self.total_events_raw,
            events_per_sec_10s,
            total_spammers,
            deleted_messages: self.deleted_messages,
            viewer_sparkline: self.viewer_buckets.iter().copied().collect(),
            msg_sparkline: self.msg_buckets.iter().copied().collect(),
            like_sparkline: self.like_buckets.iter().copied().collect(),
            coin_sparkline: self.coin_buckets.iter().copied().collect(),
            top_spammers,
            top_gifters,
            top_chatters,
            top_repeated_msgs,
            gift_types,
            recent_gifts: self.recent_gifts.iter().rev().cloned().collect(),
            all_viewers,
            event_type_counts,
            diagnostics_log: self.diagnostics_log.iter().rev().cloned().collect(),
            ipc_addr,
            ipc_clients,
            storage,
            biggest_gift: self.biggest_gift.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::extract::normalize_message;
    use serde_json::json;

    fn mk_user(id: i64, name: &str) -> ViewerSnapshot {
        ViewerSnapshot {
            user_id: id,
            unique_id: name.to_string(),
            nickname: name.to_string(),
            raw_json: json!({}),
            ..Default::default()
        }
    }

    fn mk_chat(user: ViewerSnapshot, text: &str) -> ChatRecord {
        ChatRecord {
            msg_id: 1,
            timestamp_ms: 0,
            user,
            comment: text.to_string(),
            normalized: normalize_message(text),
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
        }
    }

    #[test]
    fn tracks_unique_duplicates_and_spam() {
        let mut cfg = AppConfig::default();
        cfg.spam_repeat_threshold = 3;
        cfg.spam_burst_count = 10;
        let mut engine = StatsEngine::new("host".into(), "s1".into(), &cfg);

        let u1 = mk_user(1, "alice");
        let u2 = mk_user(2, "bob");

        let o1 = engine.record_chat(&mk_chat(u1.clone(), "Привет всем!"));
        assert!(o1.is_unique_global);
        assert!(!o1.is_duplicate_of_user);
        assert!(!o1.is_spam_flagged);

        let o2 = engine.record_chat(&mk_chat(u2, "  привет   ВСЕМ! "));
        assert!(!o2.is_unique_global);
        assert!(!o2.is_duplicate_of_user);

        let o3 = engine.record_chat(&mk_chat(u1.clone(), "Привет всем!"));
        assert!(o3.is_duplicate_of_user);
        assert!(!o3.is_spam_flagged);

        let o4 = engine.record_chat(&mk_chat(u1, "Привет всем!"));
        assert!(o4.is_duplicate_of_user);
        assert!(o4.is_spam_flagged);

        assert_eq!(engine.total_messages, 4);
        assert_eq!(engine.duplicate_messages_global, 3);
    }

    #[test]
    fn counts_only_final_combo_gift_coins() {
        let cfg = AppConfig::default();
        let mut engine = StatsEngine::new("host".into(), "s1".into(), &cfg);
        let u = mk_user(42, "whale");

        let ongoing = GiftRecord {
            msg_id: 1,
            streak_id: 99,
            timestamp_ms: 0,
            user: u.clone(),
            gift_id: 5655,
            gift_name: "Rose".into(),
            gift_describe: String::new(),
            gift_type: 1,
            unit_diamonds: 1,
            repeat_count: 3,
            delta_count: 3,
            delta_diamonds: 3,
            total_diamonds: 3,
            is_combo: true,
            is_final: false,
            to_user_id: 0,
            to_unique_id: String::new(),
            to_nickname: String::new(),
            order_id: String::new(),
            from_platform: String::new(),
            raw_json: json!({}),
        };
        engine.record_gift(&ongoing, 1);
        assert_eq!(engine.total_coins, 0);
        assert_eq!(engine.total_gifts_final, 0);

        let mut fin = ongoing;
        fin.repeat_count = 10;
        fin.total_diamonds = 10;
        fin.is_final = true;
        engine.record_gift(&fin, 0);
        assert_eq!(engine.total_coins, 10);
        assert_eq!(engine.total_gifts_final, 1);
        assert_eq!(engine.total_gift_items, 10);
    }
}

