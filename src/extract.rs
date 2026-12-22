use piratetok_live_rs::helpers::gift_streak::GiftStreakEvent;
use piratetok_live_rs::structs::events::AudienceViewer;
use piratetok_live_rs::structs::proto::messages::{WebcastChatMessage, WebcastGiftMessage};
use piratetok_live_rs::structs::proto::types::{CommonMessageData, Text};
use piratetok_live_rs::structs::proto::user::UserIdentity;
use piratetok_live_rs::structs::TikTokLiveEvent;
use serde_json::{json, Map, Value};

/// Recursively strips null, empty strings, false, 0, and empty arrays/objects
/// so stored JSON keeps 100% of real non-default values at ~3x smaller size.
pub fn compact_json(v: Value) -> Value {
    match v {
        Value::Object(map) => {
            let mut out = Map::new();
            for (k, val) in map {
                let cv = compact_json(val);
                let is_empty = match &cv {
                    Value::Null => true,
                    Value::Bool(false) => true,
                    Value::Number(n) => n.as_i64() == Some(0) || n.as_u64() == Some(0) || n.as_f64() == Some(0.0),
                    Value::String(s) => s.is_empty(),
                    Value::Array(a) => a.is_empty(),
                    Value::Object(o) => o.is_empty(),
                    Value::Bool(true) => false,
                };
                if !is_empty {
                    out.insert(k, cv);
                }
            }
            Value::Object(out)
        }
        Value::Array(arr) => {
            let out: Vec<Value> = arr
                .into_iter()
                .map(compact_json)
                .filter(|x| !matches!(x, Value::Null))
                .collect();
            Value::Array(out)
        }
        other => other,
    }
}

use crate::models::{ChatRecord, GiftRecord, ViewerSnapshot};

pub fn normalize_message(text: &str) -> String {
    text.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

pub fn render_text(t: &Option<Text>) -> String {
    match t {
        Some(txt) => {
            if !txt.default_pattern.is_empty() {
                txt.default_pattern.clone()
            } else {
                txt.key.clone()
            }
        }
        None => String::new(),
    }
}

pub fn common_msg_id(c: &Option<CommonMessageData>) -> i64 {
    c.as_ref().map(|x| x.msg_id).unwrap_or(0)
}

pub fn common_create_time(c: &Option<CommonMessageData>, fallback_ms: i64) -> i64 {
    match c.as_ref().map(|x| x.create_time).unwrap_or(0) {
        t if t > 1_000_000_000_000 => t,
        t if t > 1_000_000_000 => t * 1000,
        _ => fallback_ms,
    }
}

pub fn extract_viewer(u: &UserIdentity) -> ViewerSnapshot {
    let avatar_url = u
        .avatar_thumb
        .as_ref()
        .and_then(|img| img.url_list.first().cloned())
        .or_else(|| u.avatar_medium.as_ref().and_then(|img| img.url_list.first().cloned()))
        .unwrap_or_default();

    let (is_moderator, is_super_admin, is_muted) = match &u.user_attr {
        Some(a) => (a.is_admin || a.is_super_admin, a.is_super_admin, a.is_muted),
        None => (false, false, false),
    };

    let is_subscriber = u.is_subscribe
        || u.subscribe_info
            .as_ref()
            .map(|s| s.is_subscribe)
            .unwrap_or(false);

    let (follower_count, following_count, follow_status) = match &u.follow_info {
        Some(f) => (f.follower_count, f.following_count, f.follow_status.max(u.follow_status)),
        None => (0, 0, u.follow_status),
    };

    let gifter_level = u
        .pay_grade
        .as_ref()
        .map(|p| p.level)
        .filter(|&l| l > 0)
        .or_else(|| u.user_honor.as_ref().map(|h| h.level as i64))
        .unwrap_or(0);

    let total_diamond_spent_account = u
        .pay_grade
        .as_ref()
        .map(|p| p.total_diamond_count)
        .filter(|&d| d > 0)
        .or_else(|| u.user_honor.as_ref().map(|h| h.total_diamond))
        .unwrap_or(0);

    let (fan_club_name, fan_club_level) = if let Some(fc) = u.fans_club.as_ref().and_then(|f| f.data.as_ref()) {
        (fc.club_name.clone(), fc.level)
    } else if let Some(fci) = &u.fans_club_info {
        (fci.fans_club_name.clone(), fci.fans_level as i32)
    } else {
        (String::new(), 0)
    };

    let mut badge_titles = Vec::new();
    for b in &u.badge_list {
        if let Some(ref sb) = b.string_badge {
            if !sb.str_value.is_empty() {
                badge_titles.push(sb.str_value.clone());
            }
        } else if let Some(ref tb) = b.text_badge {
            if !tb.default_pattern.is_empty() {
                badge_titles.push(tb.default_pattern.clone());
            }
        } else if let Some(ref cb) = b.combine_badge {
            if !cb.str_value.is_empty() {
                badge_titles.push(cb.str_value.clone());
            } else if let Some(ref txt) = cb.text {
                if !txt.default_pattern.is_empty() {
                    badge_titles.push(txt.default_pattern.clone());
                }
            }
        }
        if let Some(ref le) = b.log_extra {
            if !le.level.is_empty() && badge_titles.len() < 8 {
                let scene_label = match b.badge_scene {
                    1 => "ADMIN",
                    4 | 7 => "SUB",
                    6 => "RANK",
                    8 => "GIFT",
                    10 => "FAN",
                    11 => "PRO",
                    _ => "",
                };
                if !scene_label.is_empty() {
                    badge_titles.push(format!("{scene_label}:{}", le.level));
                }
            }
        }
    }

    let raw_json = compact_json(json!({
        "user_id": u.user_id,
        "id_str": u.id_str,
        "unique_id": u.unique_id,
        "nickname": u.nickname,
        "sec_uid": u.sec_uid,
        "bio_description": u.bio_description,
        "avatar_url": avatar_url,
        "verified": u.verified,
        "verified_reason": u.verified_reason,
        "verified_content": u.verified_content,
        "is_moderator": is_moderator,
        "is_super_admin": is_super_admin,
        "is_muted": is_muted,
        "is_subscriber": is_subscriber,
        "is_follower": u.is_follower,
        "is_following": u.is_following,
        "follow_status": follow_status,
        "follower_count": follower_count,
        "following_count": following_count,
        "gifter_level": gifter_level,
        "pay_score": u.pay_score.max(u.pay_scores),
        "total_diamond_spent_account": total_diamond_spent_account,
        "fan_club_name": fan_club_name,
        "fan_club_level": fan_club_level,
        "fan_ticket_count": u.fan_ticket_count,
        "top_vip_no": u.top_vip_no,
        "user_role": u.user_role,
        "create_time": u.create_time,
        "constellation": u.constellation,
        "is_anchor_marked": u.is_anchor_marked,
        "badge_titles": badge_titles,
        "pay_grade_name": u.pay_grade.as_ref().map(|p| p.name.as_str()).unwrap_or(""),
        "anchor_level": u.anchor_level.as_ref().map(|a| a.level).unwrap_or(0),
        "video_total_count": u.author_info.as_ref().map(|a| a.video_total_count).unwrap_or(0),
        "video_total_play_count": u.author_info.as_ref().map(|a| a.video_total_play_count).unwrap_or(0),
        "video_total_favorite_count": u.author_info.as_ref().map(|a| a.video_total_favorite_count).unwrap_or(0),
    }));

    ViewerSnapshot {
        user_id: u.user_id,
        unique_id: u.unique_id.clone(),
        nickname: u.nickname.clone(),
        sec_uid: u.sec_uid.clone(),
        bio: u.bio_description.clone(),
        avatar_url,
        verified: u.verified,
        verified_reason: u.verified_reason.clone(),
        is_moderator,
        is_super_admin,
        is_muted,
        is_subscriber,
        is_follower: u.is_follower,
        is_following: u.is_following,
        follow_status,
        follower_count,
        following_count,
        gifter_level,
        pay_score: u.pay_score.max(u.pay_scores),
        total_diamond_spent_account,
        fan_club_name,
        fan_club_level,
        top_vip_no: u.top_vip_no,
        user_role: u.user_role,
        badge_titles,
        raw_json,
    }
}

pub fn extract_audience_viewer(a: &AudienceViewer) -> ViewerSnapshot {
    let user_id = a.user_id.parse::<i64>().unwrap_or(0);
    let raw_json = compact_json(serde_json::to_value(a).unwrap_or(Value::Null));
    ViewerSnapshot {
        user_id,
        unique_id: a.username.clone(),
        nickname: a.nickname.clone(),
        sec_uid: a.sec_uid.clone(),
        avatar_url: a.avatar_url.clone().unwrap_or_default(),
        verified: a.verified,
        is_follower: a.is_follower,
        is_following: a.is_following,
        is_subscriber: a.is_subscriber,
        follower_count: a.follower_count,
        raw_json,
        ..Default::default()
    }
}

pub fn extract_chat(msg: &WebcastChatMessage, now_ms: i64) -> ChatRecord {
    let user = msg
        .user
        .as_ref()
        .map(extract_viewer)
        .unwrap_or_default();

    let (at_user_id, at_unique_id) = match &msg.at_user {
        Some(a) => (a.user_id, a.unique_id.clone()),
        None => (0, String::new()),
    };

    let emotes: Vec<String> = msg
        .emotes
        .iter()
        .filter_map(|e| e.emote.as_ref().map(|d| d.emote_id.clone()))
        .collect();

    let user_consume_in_room = msg
        .public_area_common
        .as_ref()
        .map(|p| p.user_consume_in_room)
        .unwrap_or(0);

    let (user_like_cnt_in_room, user_comment_cnt_in_room, user_share_cnt_in_room) = msg
        .public_area_message_common
        .as_ref()
        .and_then(|p| p.user_interaction_info.as_ref())
        .map(|i| (i.like_cnt, i.comment_cnt, i.share_cnt))
        .unwrap_or((0, 0, 0));

    let ts = common_create_time(&msg.common, now_ms);
    let msg_id = common_msg_id(&msg.common);
    let normalized = normalize_message(&msg.comment);

    let raw_json = compact_json(json!({
        "msg_id": msg_id,
        "timestamp_ms": ts,
        "comment": msg.comment,
        "content_language": msg.content_language,
        "input_type": msg.input_type,
        "quick_chat_scene": msg.quick_chat_scene,
        "communityflagged_status": msg.communityflagged_status,
        "visible_to_sender": msg.visible_to_sender,
        "comment_tag": msg.comment_tag,
        "emotes": emotes,
        "at_user_id": at_user_id,
        "at_unique_id": at_unique_id,
        "user_consume_in_room": user_consume_in_room,
        "user_interaction_info": {
            "like_cnt": user_like_cnt_in_room,
            "comment_cnt": user_comment_cnt_in_room,
            "share_cnt": user_share_cnt_in_room,
        },
        "user_identity_ctx": msg.user_identity.as_ref().map(|ctx| json!({
            "is_gift_giver": ctx.is_gift_giver_of_anchor,
            "is_subscriber": ctx.is_subscriber_of_anchor,
            "is_mutual_following": ctx.is_mutual_following_with_anchor,
            "is_follower": ctx.is_follower_of_anchor,
            "is_moderator": ctx.is_moderator_of_anchor,
            "is_anchor": ctx.is_anchor,
        })),
        "msg_filter": msg.msg_filter.as_ref().map(|f| json!({
            "is_gifter": f.is_gifter,
            "is_subscribed_to_anchor": f.is_subscribed_to_anchor,
        })),
        "user": user.raw_json,
    }));

    ChatRecord {
        msg_id,
        timestamp_ms: ts,
        user,
        comment: msg.comment.clone(),
        normalized,
        content_language: msg.content_language.clone(),
        at_user_id,
        at_unique_id,
        emotes,
        user_consume_in_room,
        user_like_cnt_in_room,
        user_comment_cnt_in_room,
        user_share_cnt_in_room,
        quick_chat_scene: msg.quick_chat_scene,
        is_flagged: msg.communityflagged_status,
        raw_json,
    }
}

pub fn extract_gift(msg: &WebcastGiftMessage, streak: &GiftStreakEvent, now_ms: i64) -> GiftRecord {
    let user = msg
        .user
        .as_ref()
        .map(extract_viewer)
        .unwrap_or_default();

    let (gift_name, gift_describe, gift_type, unit_diamonds) = match &msg.gift_details {
        Some(g) => (
            if g.gift_name.is_empty() {
                format!("Gift#{}", msg.gift_id)
            } else {
                g.gift_name.clone()
            },
            g.describe.clone(),
            g.gift_type,
            g.diamond_count as i64,
        ),
        None => (format!("Gift#{}", msg.gift_id), String::new(), 0, 0),
    };

    let (to_user_id, to_unique_id, to_nickname) = match &msg.to_user {
        Some(tu) => (tu.user_id, tu.unique_id.clone(), tu.nickname.clone()),
        None => (msg.to_member_id_int, String::new(), msg.to_member_nickname.clone()),
    };

    let from_platform = msg
        .gift_extra
        .as_ref()
        .map(|m| m.from_platform.clone())
        .unwrap_or_default();

    let ts = common_create_time(&msg.common, now_ms);
    let msg_id = common_msg_id(&msg.common);
    let is_combo = msg.is_combo_gift();

    let raw_json = compact_json(json!({
        "msg_id": msg_id,
        "streak_id": streak.streak_id,
        "timestamp_ms": ts,
        "gift_id": msg.gift_id,
        "gift_name": gift_name,
        "gift_describe": gift_describe,
        "gift_type": gift_type,
        "unit_diamonds": unit_diamonds,
        "repeat_count": msg.repeat_count,
        "repeat_end": msg.repeat_end,
        "combo_count": msg.combo_count,
        "group_count": msg.group_count,
        "delta_count": streak.event_gift_count,
        "delta_diamonds": streak.event_diamond_count,
        "total_diamonds": streak.total_diamond_count,
        "is_combo": is_combo,
        "is_final": streak.is_final,
        "fan_ticket_count": msg.fan_ticket_count,
        "room_fan_ticket_count": msg.room_fan_ticket_count,
        "send_type": msg.send_type,
        "is_first_sent": msg.is_first_sent,
        "order_id": msg.order_id,
        "log_id": msg.log_id,
        "from_platform": from_platform,
        "to_user_id": to_user_id,
        "to_unique_id": to_unique_id,
        "to_nickname": to_nickname,
        "tray_text": render_text(&msg.tray_display_text),
        "anchor_text": render_text(&msg.display_text_for_anchor),
        "audience_text": render_text(&msg.display_text_for_audience),
        "user": user.raw_json,
    }));

    GiftRecord {
        msg_id,
        streak_id: streak.streak_id,
        timestamp_ms: ts,
        user,
        gift_id: msg.gift_id,
        gift_name,
        gift_describe,
        gift_type,
        unit_diamonds,
        repeat_count: streak.total_gift_count.max(msg.repeat_count),
        delta_count: streak.event_gift_count,
        delta_diamonds: streak.event_diamond_count,
        total_diamonds: streak.total_diamond_count,
        is_combo,
        is_final: streak.is_final,
        to_user_id,
        to_unique_id,
        to_nickname,
        order_id: msg.order_id.clone(),
        from_platform,
        raw_json,
    }
}

pub fn event_type_name(ev: &TikTokLiveEvent) -> &'static str {
    match ev {
        TikTokLiveEvent::Connected { .. } => "Connected",
        TikTokLiveEvent::Reconnecting { .. } => "Reconnecting",
        TikTokLiveEvent::Disconnected => "Disconnected",
        TikTokLiveEvent::Chat(_) => "Chat",
        TikTokLiveEvent::Gift(_) => "Gift",
        TikTokLiveEvent::Like(_) => "Like",
        TikTokLiveEvent::Member(_) => "Member",
        TikTokLiveEvent::Social(_) => "Social",
        TikTokLiveEvent::RoomUserSeq(_) => "RoomUserSeq",
        TikTokLiveEvent::Control(_) => "Control",
        TikTokLiveEvent::Follow(_) => "Follow",
        TikTokLiveEvent::Share(_) => "Share",
        TikTokLiveEvent::Join(_) => "Join",
        TikTokLiveEvent::LiveEnded(_) => "LiveEnded",
        TikTokLiveEvent::LiveIntro(_) => "LiveIntro",
        TikTokLiveEvent::RoomMessage(_) => "RoomMessage",
        TikTokLiveEvent::Caption(_) => "Caption",
        TikTokLiveEvent::GoalUpdate(_) => "GoalUpdate",
        TikTokLiveEvent::ImDelete(_) => "ImDelete",
        TikTokLiveEvent::RankUpdate(_) => "RankUpdate",
        TikTokLiveEvent::Poll(_) => "Poll",
        TikTokLiveEvent::Envelope(_) => "Envelope",
        TikTokLiveEvent::RoomPin(_) => "RoomPin",
        TikTokLiveEvent::UnauthorizedMember(_) => "UnauthorizedMember",
        TikTokLiveEvent::LinkMicMethod(_) => "LinkMicMethod",
        TikTokLiveEvent::LinkMicBattle(_) => "LinkMicBattle",
        TikTokLiveEvent::LinkMicArmies(_) => "LinkMicArmies",
        TikTokLiveEvent::LinkMessage(_) => "LinkMessage",
        TikTokLiveEvent::LinkLayer(_) => "LinkLayer",
        TikTokLiveEvent::LinkMicLayoutState(_) => "LinkMicLayoutState",
        TikTokLiveEvent::GiftPanelUpdate(_) => "GiftPanelUpdate",
        TikTokLiveEvent::InRoomBanner(_) => "InRoomBanner",
        TikTokLiveEvent::Guide(_) => "Guide",
        TikTokLiveEvent::EmoteChat(_) => "EmoteChat",
        TikTokLiveEvent::QuestionNew(_) => "QuestionNew",
        TikTokLiveEvent::SubNotify(_) => "SubNotify",
        TikTokLiveEvent::Barrage(_) => "Barrage",
        TikTokLiveEvent::HourlyRank(_) => "HourlyRank",
        TikTokLiveEvent::MsgDetect(_) => "MsgDetect",
        TikTokLiveEvent::LinkMicFanTicket(_) => "LinkMicFanTicket",
        TikTokLiveEvent::RoomVerify(_) => "RoomVerify",
        TikTokLiveEvent::OecLiveShopping(_) => "OecLiveShopping",
        TikTokLiveEvent::GiftBroadcast(_) => "GiftBroadcast",
        TikTokLiveEvent::RankText(_) => "RankText",
        TikTokLiveEvent::GiftDynamicRestriction(_) => "GiftDynamicRestriction",
        TikTokLiveEvent::ViewerPicksUpdate(_) => "ViewerPicksUpdate",
        TikTokLiveEvent::SystemMessage(_) => "SystemMessage",
        TikTokLiveEvent::LiveGameIntro(_) => "LiveGameIntro",
        TikTokLiveEvent::AccessControl(_) => "AccessControl",
        TikTokLiveEvent::AccessRecall(_) => "AccessRecall",
        TikTokLiveEvent::AlertBoxAuditResult(_) => "AlertBoxAuditResult",
        TikTokLiveEvent::BindingGift(_) => "BindingGift",
        TikTokLiveEvent::BoostCard(_) => "BoostCard",
        TikTokLiveEvent::BottomMessage(_) => "BottomMessage",
        TikTokLiveEvent::GameRankNotify(_) => "GameRankNotify",
        TikTokLiveEvent::GiftPrompt(_) => "GiftPrompt",
        TikTokLiveEvent::LinkState(_) => "LinkState",
        TikTokLiveEvent::LinkMicBattlePunishFinish(_) => "LinkMicBattlePunishFinish",
        TikTokLiveEvent::LinkmicBattleTask(_) => "LinkmicBattleTask",
        TikTokLiveEvent::MarqueeAnnouncement(_) => "MarqueeAnnouncement",
        TikTokLiveEvent::Notice(_) => "Notice",
        TikTokLiveEvent::Notify(_) => "Notify",
        TikTokLiveEvent::PartnershipDropsUpdate(_) => "PartnershipDropsUpdate",
        TikTokLiveEvent::PartnershipGameOffline(_) => "PartnershipGameOffline",
        TikTokLiveEvent::PartnershipPunish(_) => "PartnershipPunish",
        TikTokLiveEvent::Perception(_) => "Perception",
        TikTokLiveEvent::Speaker(_) => "Speaker",
        TikTokLiveEvent::SubCapsule(_) => "SubCapsule",
        TikTokLiveEvent::SubPinEvent(_) => "SubPinEvent",
        TikTokLiveEvent::SubscriptionNotify(_) => "SubscriptionNotify",
        TikTokLiveEvent::Toast(_) => "Toast",
        TikTokLiveEvent::Unknown { .. } => "Unknown",
    }
}
