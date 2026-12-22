use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConnectionState {
    Connecting,
    Live,
    Reconnecting,
    Ended,
    Disconnected,
    Error,
}

impl ConnectionState {
    pub fn label(self) -> &'static str {
        match self {
            ConnectionState::Connecting => "ПОДКЛЮЧЕНИЕ...",
            ConnectionState::Live => "В ЭФИРЕ",
            ConnectionState::Reconnecting => "ПЕРЕПОДКЛЮЧЕНИЕ",
            ConnectionState::Ended => "ЭФИР ЗАВЕРШЁН",
            ConnectionState::Disconnected => "ОТКЛЮЧЕНО",
            ConnectionState::Error => "ОШИБКА",
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ViewerSnapshot {
    pub user_id: i64,
    pub unique_id: String,
    pub nickname: String,
    pub sec_uid: String,
    pub bio: String,
    pub avatar_url: String,
    pub verified: bool,
    pub verified_reason: String,
    pub is_moderator: bool,
    pub is_super_admin: bool,
    pub is_muted: bool,
    pub is_subscriber: bool,
    pub is_follower: bool,
    pub is_following: bool,
    pub follow_status: i64,
    pub follower_count: i64,
    pub following_count: i64,
    pub gifter_level: i64,
    pub pay_score: i64,
    pub total_diamond_spent_account: i64,
    pub fan_club_name: String,
    pub fan_club_level: i32,
    pub top_vip_no: i32,
    pub user_role: i32,
    pub badge_titles: Vec<String>,
    pub raw_json: Value,
}

impl ViewerSnapshot {
    pub fn display_handle(&self) -> String {
        if !self.unique_id.is_empty() {
            format!("@{}", self.unique_id)
        } else if !self.nickname.is_empty() {
            self.nickname.clone()
        } else if self.user_id != 0 {
            format!("id:{}", self.user_id)
        } else {
            "unknown".to_string()
        }
    }

    pub fn badge_compact(&self) -> String {
        let mut tags = Vec::new();
        if self.is_super_admin {
            tags.push("OWN".to_string());
        } else if self.is_moderator {
            tags.push("MOD".to_string());
        }
        if self.verified {
            tags.push("✓".to_string());
        }
        if self.is_subscriber {
            tags.push("SUB".to_string());
        }
        if self.gifter_level > 0 {
            tags.push(format!("G{}", self.gifter_level));
        }
        if self.fan_club_level > 0 {
            tags.push(format!("F{}", self.fan_club_level));
        }
        if self.top_vip_no > 0 {
            tags.push(format!("VIP{}", self.top_vip_no));
        }
        tags.join(" ")
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ChatRecord {
    pub msg_id: i64,
    pub timestamp_ms: i64,
    pub user: ViewerSnapshot,
    pub comment: String,
    pub normalized: String,
    pub content_language: String,
    pub at_user_id: i64,
    pub at_unique_id: String,
    pub emotes: Vec<String>,
    pub user_consume_in_room: i64,
    pub user_like_cnt_in_room: i64,
    pub user_comment_cnt_in_room: i64,
    pub user_share_cnt_in_room: i64,
    pub quick_chat_scene: i32,
    pub is_flagged: i32,
    pub raw_json: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GiftRecord {
    pub msg_id: i64,
    pub streak_id: u64,
    pub timestamp_ms: i64,
    pub user: ViewerSnapshot,
    pub gift_id: i32,
    pub gift_name: String,
    pub gift_describe: String,
    pub gift_type: i32,
    pub unit_diamonds: i64,
    pub repeat_count: i32,
    pub delta_count: i32,
    pub delta_diamonds: i64,
    pub total_diamonds: i64,
    pub is_combo: bool,
    pub is_final: bool,
    pub to_user_id: i64,
    pub to_unique_id: String,
    pub to_nickname: String,
    pub order_id: String,
    pub from_platform: String,
    pub raw_json: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GenericEventRecord {
    pub event_type: String,
    pub timestamp_ms: i64,
    pub user: Option<ViewerSnapshot>,
    pub summary: String,
    pub raw_json: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct JsonlEntry {
    pub session_id: String,
    pub received_at: String,
    pub timestamp_ms: i64,
    pub event_type: String,
    pub payload: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RoomMeta {
    pub room_id: String,
    pub title: String,
    pub viewers: i64,
    pub likes: i64,
    pub total_viewers: i64,
    pub has_stream_urls: bool,
    pub raw_json: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FeedKind {
    Chat,
    GiftFinal,
    GiftCombo,
    Follow,
    Share,
    Subscribe,
    Join,
    Like,
    Envelope,
    Poll,
    Pin,
    Battle,
    Emote,
    Question,
    Caption,
    System,
    Delete,
    Other,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FeedEvent {
    pub id: u64,
    pub time_str: String,
    pub kind: FeedKind,
    pub username: String,
    pub nickname: String,
    pub badges: String,
    pub text: String,
    pub coins: i64,
    pub unit_coins: i64,
    pub repeat_count: i32,
    pub gift_name: String,
    pub is_spam: bool,
    pub spam_reason: String,
    pub is_duplicate: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FeedHeader {
    pub streamer: String,
    pub room_id: String,
    pub state: ConnectionState,
    pub status_note: String,
    pub current_viewers: i64,
    pub total_messages: u64,
    pub total_gifts: u64,
    pub total_coins: i64,
    pub msg_per_sec: f64,
    pub total_likes: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum IpcMessage {
    Header(FeedHeader),
    Event(FeedEvent),
    Backlog(Vec<FeedEvent>),
    Shutdown,
}

#[derive(Clone, Debug)]
pub struct SpammerRow {
    pub user_id: i64,
    pub handle: String,
    pub nickname: String,
    pub badges: String,
    pub total_msgs: u64,
    pub unique_msgs: u64,
    pub dup_msgs: u64,
    pub max_burst_in_window: u32,
    pub repeat_peak_count: u32,
    pub spam_score: u32,
    pub reason: String,
    pub top_repeated_msg: String,
    pub recent_msgs: Vec<(String, String)>,
}

#[allow(dead_code)]
#[derive(Clone, Debug)]
pub struct GifterRow {
    pub user_id: i64,
    pub handle: String,
    pub nickname: String,
    pub badges: String,
    pub gifter_level: i64,
    pub coins_spent: i64,
    pub gift_events: u64,
    pub gift_items: u64,
    pub top_gift: String,
}

#[allow(dead_code)]
#[derive(Clone, Debug)]
pub struct GiftTypeRow {
    pub gift_id: i32,
    pub gift_name: String,
    pub unit_diamonds: i64,
    pub times_sent: u64,
    pub total_items: u64,
    pub total_diamonds: i64,
}

#[derive(Clone, Debug)]
pub struct RepeatedMsgRow {
    pub text: String,
    pub total_count: u64,
    pub unique_authors: usize,
    pub top_author: String,
}

#[allow(dead_code)]
#[derive(Clone, Debug)]
pub struct ViewerRow {
    pub user_id: i64,
    pub handle: String,
    pub nickname: String,
    pub badges: String,
    pub gifter_level: i64,
    pub follower_count: i64,
    pub msgs: u64,
    pub unique_msgs: u64,
    pub likes: u64,
    pub coins: i64,
    pub gifts: u64,
    pub joins: u64,
    pub follows: u64,
    pub shares: u64,
    pub audience_score: i64,
    pub is_spam: bool,
    pub last_seen: String,
}

#[derive(Clone, Debug)]
pub struct RecentGiftRow {
    pub time_str: String,
    pub handle: String,
    pub nickname: String,
    pub gift_name: String,
    pub repeat_count: i32,
    pub unit_diamonds: i64,
    pub total_diamonds: i64,
    pub is_combo: bool,
    pub to_handle: String,
}

#[allow(dead_code)]
#[derive(Clone, Debug)]
pub struct ChatterRow {
    pub handle: String,
    pub nickname: String,
    pub msgs: u64,
    pub unique_msgs: u64,
    pub coins: i64,
    pub is_spam: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TelemetrySnapshot {
    pub timestamp_ms: i64,
    pub iso_time: String,
    pub uptime_secs: u64,
    pub viewer_count: i64,
    pub peak_viewers: i64,
    pub room_total_viewers: i64,
    pub unique_viewers_seen: usize,
    pub total_joins: u64,
    pub total_messages: u64,
    pub unique_messages_global: usize,
    pub duplicate_messages_global: u64,
    pub unique_chatters: usize,
    pub msgs_per_sec: f64,
    pub msgs_per_min: f64,
    pub msgs_this_sec: u64,
    pub likes_per_sec: f64,
    pub likes_this_sec: u64,
    pub events_per_sec: f64,
    pub total_gifts_final: u64,
    pub total_gift_items: u64,
    pub total_coins: i64,
    pub coins_this_sec: u64,
    pub active_gift_streaks: usize,
    pub total_envelopes: u64,
    pub total_likes_accumulated: i64,
    pub total_likes_room: i64,
    pub total_follows: u64,
    pub total_shares: u64,
    pub total_subscribes: u64,
    pub total_spammers: usize,
    pub deleted_messages: u64,
    pub total_events_raw: u64,
}

#[derive(Clone, Debug)]
pub struct StorageMetrics {
    pub jsonl_path: String,
    pub metrics_jsonl_path: String,
    pub db_path: String,
    pub global_viewers_db_path: String,
    pub global_streamers_db_path: String,
    pub data_root_dir: String,
    pub jsonl_bytes: u64,
    pub metrics_jsonl_bytes: u64,
    pub db_bytes: u64,
    pub global_viewers_bytes: u64,
    pub global_streamers_bytes: u64,
    pub jsonl_written: u64,
    pub metrics_written: u64,
    pub db_written: u64,
    pub db_errors: u64,
    pub last_export: Option<String>,
}

#[derive(Clone, Debug)]
pub struct DashboardSnapshot {
    pub streamer: String,
    pub session_id: String,
    pub started_at_str: String,
    pub uptime_secs: u64,
    pub state: ConnectionState,
    pub status_note: String,
    pub room_id: String,
    pub room_title: String,
    pub current_viewers: i64,
    pub peak_viewers: i64,
    pub avg_viewers: f64,
    pub room_total_viewers: i64,
    pub total_joins: u64,
    pub unique_viewers_seen: usize,
    pub total_messages: u64,
    pub unique_messages_global: usize,
    pub duplicate_messages_global: u64,
    pub unique_chatters: usize,
    pub msgs_per_sec_10s: f64,
    pub msgs_per_min_60s: f64,
    pub peak_msgs_per_sec: f64,
    pub total_gifts_final: u64,
    pub total_gift_items: u64,
    pub total_gift_events_raw: u64,
    pub total_coins: i64,
    pub active_gift_streaks: usize,
    pub coin_usd_rate: f64,
    pub total_likes_accumulated: i64,
    pub total_likes_room: i64,
    pub likes_per_sec_10s: f64,
    pub total_follows: u64,
    pub total_shares: u64,
    pub total_subscribes: u64,
    pub total_envelopes: u64,
    pub total_events_raw: u64,
    pub events_per_sec_10s: f64,
    pub total_spammers: usize,
    pub deleted_messages: u64,
    pub viewer_sparkline: Vec<u64>,
    pub msg_sparkline: Vec<u64>,
    pub like_sparkline: Vec<u64>,
    pub coin_sparkline: Vec<u64>,
    pub top_spammers: Vec<SpammerRow>,
    pub top_gifters: Vec<GifterRow>,
    pub top_chatters: Vec<ChatterRow>,
    pub top_repeated_msgs: Vec<RepeatedMsgRow>,
    pub gift_types: Vec<GiftTypeRow>,
    pub recent_gifts: Vec<RecentGiftRow>,
    pub all_viewers: Vec<ViewerRow>,
    pub event_type_counts: Vec<(String, u64)>,
    pub diagnostics_log: Vec<String>,
    pub ipc_addr: String,
    pub ipc_clients: usize,
    pub storage: StorageMetrics,
    pub biggest_gift: Option<RecentGiftRow>,
}

pub enum StorageCmd {
    InitSession {
        session_id: String,
        streamer: String,
        started_at: String,
        started_at_ms: i64,
    },
    UpdateRoom(RoomMeta),
    Chat {
        record: ChatRecord,
        is_duplicate_of_user: bool,
        is_unique_global: bool,
        is_spam_flagged: bool,
    },
    Gift(GiftRecord),
    ViewerStats {
        viewer: ViewerSnapshot,
        timestamp_ms: i64,
        add_like: i64,
        add_join: i64,
        add_follow: i64,
        add_share: i64,
        add_sub: i64,
        audience_score: Option<i64>,
    },
    GenericEvent(GenericEventRecord),
    Jsonl(JsonlEntry),
    StatsSnapshot(TelemetrySnapshot),
    FinalizeSession {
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
    FlushNow(tokio::sync::oneshot::Sender<()>),
    ExportCsv(tokio::sync::oneshot::Sender<Result<String, String>>),
    Shutdown(tokio::sync::oneshot::Sender<()>),
}
