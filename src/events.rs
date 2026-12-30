// SPDX-License-Identifier: AGPL-3.0-or-later
//! Turns an SDK sync response into the small, ordered events the engine needs.
//!
//! Events are parsed with minimal serde structs, not full ruma types. That is cheaper,
//! and an odd or malformed event from a remote server becomes "ignored", never a crash.

use std::collections::HashSet;

use matrix_sdk::deserialized_responses::{TimelineEvent, TimelineEventKind};
use matrix_sdk::ruma::{OwnedEventId, OwnedRoomId, OwnedUserId, UserId};
use matrix_sdk::sync::{JoinedRoomUpdate, State, SyncResponse};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::text;

/// Message bodies are cut to this length. Commands and captcha answers are short.
pub const MAX_BODY: usize = 4096;

/// Display names in member events are cut to this length (Synapse allows 256 bytes).
pub const MAX_DISPLAYNAME: usize = 256;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Membership {
    Join,
    Leave,
    Ban,
    Invite,
    Knock,
    Other,
}

impl Membership {
    fn parse(s: &str) -> Self {
        match s {
            "join" => Membership::Join,
            "leave" => Membership::Leave,
            "ban" => Membership::Ban,
            "invite" => Membership::Invite,
            "knock" => Membership::Knock,
            _ => Membership::Other,
        }
    }
}

#[derive(Clone, Debug)]
pub struct MemberEv {
    pub room: OwnedRoomId,
    /// Who sent the event: the bot, for its own kicks.
    pub sender: OwnedUserId,
    pub user: OwnedUserId,
    pub membership: Membership,
    pub prev: Option<Membership>,
    /// Who sent the previous member event; for invite -> join, the inviter.
    pub prev_sender: Option<OwnedUserId>,
    pub event_id: OwnedEventId,
    pub ts: i64,
    /// Seen only in the state block: the timeline around it may be missing.
    pub from_gap: bool,
    pub pre_existing: bool,
    pub state_bot_joined: bool,
    /// The member's display name in the room, cut to [`MAX_DISPLAYNAME`]; `None` when absent
    /// or not a string.
    pub displayname: Option<String>,
}

#[derive(Clone, Debug)]
pub struct MessageEv {
    pub room: OwnedRoomId,
    pub sender: OwnedUserId,
    pub event_id: OwnedEventId,
    pub ts: i64,
    pub event_type: String,
    pub msgtype: Option<String>,
    /// Body with any reply fallback removed, cut to [`MAX_BODY`].
    pub body: Option<String>,
    pub is_edit: bool,
    pub utd: bool,
    /// For a reaction, the event it is on; `body` is then the emoji.
    pub reacts_to: Option<OwnedEventId>,
}

impl MessageEv {
    pub fn is_text(&self) -> bool {
        self.event_type == "m.room.message" && self.msgtype.as_deref() == Some("m.text") && !self.utd
    }
}

#[derive(Clone, Debug)]
pub enum Ev {
    Member(MemberEv),
    Message(MessageEv),
    PowerLevels {
        room: OwnedRoomId,
    },
    /// The room's join rule changed (or arrived with the room's state).
    JoinRules {
        room: OwnedRoomId,
    },
    /// The timeline of this room was cut: events may be missing.
    Gap {
        room: OwnedRoomId,
    },
    /// The bot was invited.
    Invited {
        room: OwnedRoomId,
        inviter: Option<OwnedUserId>,
        /// The invite asks for a direct chat (`is_direct` in the member event).
        direct: bool,
    },
    /// The bot is no longer in a room (left, kicked, banned).
    BotLeft {
        room: OwnedRoomId,
    },
    /// The room was upgraded: a tombstone points at its replacement (if the event names one).
    Tombstone {
        room: OwnedRoomId,
        replacement: Option<OwnedRoomId>,
    },
}

#[derive(Debug)]
pub struct Batch {
    pub events: Vec<Ev>,
    /// The first sync of a fresh state: history, not live activity.
    pub initial: bool,
}

/// The `is_direct` field of an invite's member event.
#[derive(Deserialize)]
struct DirectFlag {
    is_direct: Option<bool>,
}

#[derive(Deserialize)]
struct Minimal<'a> {
    #[serde(rename = "type", borrow)]
    ty: std::borrow::Cow<'a, str>,
    sender: Option<OwnedUserId>,
    event_id: Option<OwnedEventId>,
    origin_server_ts: Option<i64>,
    state_key: Option<String>,
    #[serde(borrow)]
    content: Option<&'a RawValue>,
    #[serde(borrow)]
    unsigned: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct MemberContent {
    membership: Option<String>,
    /// A value of another type must not drop the event, so it is read untyped.
    displayname: Option<serde_json::Value>,
}

#[derive(Deserialize)]
struct Unsigned {
    prev_content: Option<MemberContent>,
    /// Sender of the replaced member event (the inviter, for invite -> join).
    prev_sender: Option<OwnedUserId>,
}

#[derive(Deserialize)]
struct MessageContent {
    msgtype: Option<String>,
    body: Option<String>,
    #[serde(rename = "m.relates_to")]
    relates_to: Option<RelatesTo>,
}

#[derive(Deserialize)]
struct RelatesTo {
    rel_type: Option<String>,
}

#[derive(Deserialize)]
struct ReactionContent {
    #[serde(rename = "m.relates_to")]
    relates_to: Annotation,
}

#[derive(Deserialize)]
struct Annotation {
    event_id: OwnedEventId,
    key: String,
}

#[derive(Deserialize)]
struct TombstoneContent {
    replacement_room: Option<String>,
}

/// The room's own tombstone (state key ""). Odd content still means the room was upgraded,
/// so it gives a tombstone with no replacement.
fn parse_tombstone(room: &OwnedRoomId, m: &Minimal<'_>) -> Option<Ev> {
    if m.ty != "m.room.tombstone" || m.state_key.as_deref() != Some("") {
        return None;
    }
    let replacement = m
        .content
        .and_then(|c| serde_json::from_str::<TombstoneContent>(c.get()).ok())
        .and_then(|c| OwnedRoomId::try_from(c.replacement_room?).ok());
    Some(Ev::Tombstone { room: room.clone(), replacement })
}

fn parse_member(room: &OwnedRoomId, m: &Minimal<'_>, from_gap: bool, pre_existing: bool) -> Option<MemberEv> {
    if m.ty != "m.room.member" {
        return None;
    }
    let content: MemberContent = serde_json::from_str(m.content?.get()).ok()?;
    let unsigned = m.unsigned.and_then(|u| serde_json::from_str::<Unsigned>(u.get()).ok());
    let prev_sender = unsigned.as_ref().and_then(|u| u.prev_sender.clone());
    let prev = unsigned.and_then(|u| u.prev_content).and_then(|c| c.membership).map(|s| Membership::parse(&s));
    let displayname =
        content.displayname.as_ref().and_then(|v| v.as_str()).map(|n| text::truncate(n, MAX_DISPLAYNAME).to_owned());
    Some(MemberEv {
        room: room.clone(),
        sender: m.sender.clone()?,
        user: UserId::parse(m.state_key.as_deref()?).ok()?,
        membership: Membership::parse(&content.membership?),
        prev,
        prev_sender,
        event_id: m.event_id.clone()?,
        ts: m.origin_server_ts.unwrap_or(0),
        from_gap,
        pre_existing,
        state_bot_joined: false,
        displayname,
    })
}

fn timeline_event(room: &OwnedRoomId, ev: &TimelineEvent, pre_existing: bool) -> Option<Ev> {
    let utd = matches!(ev.kind, TimelineEventKind::UnableToDecrypt { .. });
    let json = ev.raw().json().get();
    let m: Minimal<'_> = serde_json::from_str(json).ok()?;
    // The SDK corrects timestamps it detects as malicious; prefer its value.
    let ts = ev.timestamp.map_or(m.origin_server_ts.unwrap_or(0), |t| i64::from(t.0));
    match &*m.ty {
        "m.room.member" if m.state_key.is_some() => parse_member(room, &m, false, pre_existing).map(Ev::Member),
        "m.room.power_levels" if m.state_key.as_deref() == Some("") => Some(Ev::PowerLevels { room: room.clone() }),
        "m.room.join_rules" if m.state_key.as_deref() == Some("") => Some(Ev::JoinRules { room: room.clone() }),
        "m.room.tombstone" if m.state_key.as_deref() == Some("") => parse_tombstone(room, &m),
        _ if m.state_key.is_some() => None,
        ty => {
            let (msgtype, body, is_edit) = if ty == "m.room.message" && !utd {
                match m.content.and_then(|c| serde_json::from_str::<MessageContent>(c.get()).ok()) {
                    Some(c) => {
                        let is_edit = c.relates_to.and_then(|r| r.rel_type).as_deref() == Some("m.replace");
                        let body = c.body.map(|b| text::truncate(text::strip_reply_fallback(&b), MAX_BODY).to_owned());
                        (c.msgtype, body, is_edit)
                    }
                    // Unparseable content still counts as activity.
                    None => (None, None, false),
                }
            } else {
                (None, None, false)
            };
            let reaction = (ty == "m.reaction" && !utd)
                .then(|| serde_json::from_str::<ReactionContent>(m.content?.get()).ok())
                .flatten()
                .map(|c| c.relates_to);
            let (reacts_to, body) = match reaction {
                Some(a) => (Some(a.event_id), Some(text::truncate(&a.key, MAX_BODY).to_owned())),
                None => (None, body),
            };
            Some(Ev::Message(MessageEv {
                room: room.clone(),
                sender: m.sender?,
                event_id: m.event_id?,
                ts,
                event_type: if utd { "m.room.encrypted".to_owned() } else { ty.to_owned() },
                msgtype,
                body,
                is_edit,
                utd,
                reacts_to,
            }))
        }
    }
}

/// Parse one event fetched outside sync (history scan, re-decryption).
pub fn from_timeline_event(room: &OwnedRoomId, ev: &TimelineEvent) -> Option<Ev> {
    timeline_event(room, ev, false)
}

fn joined_room(room: &OwnedRoomId, update: &JoinedRoomUpdate, bot: &UserId, out: &mut Vec<Ev>) {
    if update.timeline.limited {
        out.push(Ev::Gap { room: room.clone() });
    }
    let mut bot_join_timeline_idx = None;
    let mut timeline_evs = Vec::with_capacity(update.timeline.events.len());
    for (i, e) in update.timeline.events.iter().enumerate() {
        let ev = timeline_event(room, e, false);
        if bot_join_timeline_idx.is_none()
            && let Some(Ev::Member(m)) = &ev
            && m.user == bot
            && m.membership == Membership::Join
            && m.prev != Some(Membership::Join)
        {
            bot_join_timeline_idx = Some(i);
        }
        timeline_evs.push(ev);
    }
    if let Some(idx) = bot_join_timeline_idx {
        for ev in &mut timeline_evs[..=idx] {
            if let Some(Ev::Member(m)) = ev {
                m.pre_existing = true;
            }
        }
    }
    let bot_joined_in_timeline = bot_join_timeline_idx.is_some();
    let state_pre_existing = bot_joined_in_timeline || !update.timeline.limited;

    let in_timeline: HashSet<&matrix_sdk::ruma::EventId> =
        update.timeline.events.iter().filter_map(TimelineEvent::event_id).collect();
    let state = match &update.state {
        State::Before(s) | State::After(s) => s,
    };
    let mut bot_joined_in_state = false;
    let mut state_evs = Vec::with_capacity(state.len());
    for raw in state {
        let json = raw.json().get();
        let Ok(m) = serde_json::from_str::<Minimal<'_>>(json) else { continue };
        if m.event_id.as_deref().is_some_and(|id| in_timeline.contains(id)) {
            continue;
        }
        match &*m.ty {
            "m.room.member" => {
                if let Some(member) = parse_member(room, &m, true, state_pre_existing) {
                    if member.user == bot
                        && member.membership == Membership::Join
                        && member.prev != Some(Membership::Join)
                    {
                        bot_joined_in_state = true;
                    }
                    state_evs.push(Ev::Member(member));
                }
            }
            "m.room.power_levels" => state_evs.push(Ev::PowerLevels { room: room.clone() }),
            "m.room.join_rules" => state_evs.push(Ev::JoinRules { room: room.clone() }),
            "m.room.tombstone" => state_evs.extend(parse_tombstone(room, &m)),
            _ => {}
        }
    }
    if bot_joined_in_state {
        for ev in &mut state_evs {
            if let Ev::Member(m) = ev {
                m.state_bot_joined = true;
                m.pre_existing = false;
            }
        }
    }
    out.append(&mut state_evs);
    for ev in timeline_evs.into_iter().flatten() {
        out.push(ev);
    }
}

/// The inviter and `is_direct` of the bot's member event among an invite's stripped state.
/// The last one counts: the inviting server supplies the rest of the stripped state, and
/// Synapse appends the invite event it checked after it.
fn invite_info<'a>(raws: impl Iterator<Item = &'a str>, bot: &UserId) -> (Option<OwnedUserId>, bool) {
    let invite_ev = raws
        .filter_map(|raw| serde_json::from_str::<Minimal<'_>>(raw).ok())
        .filter(|m| m.ty == "m.room.member" && m.state_key.as_deref() == Some(bot.as_str()))
        .last();
    let direct = invite_ev
        .as_ref()
        .and_then(|m| m.content)
        .and_then(|c| serde_json::from_str::<DirectFlag>(c.get()).ok())
        .is_some_and(|d| d.is_direct == Some(true));
    (invite_ev.and_then(|m| m.sender), direct)
}

/// Convert a sync response, keeping per-room event order.
pub fn convert(resp: &SyncResponse, bot: &UserId, initial: bool) -> Batch {
    let mut events = Vec::new();
    for (room, update) in &resp.rooms.joined {
        joined_room(room, update, bot, &mut events);
    }
    for (room, invite) in &resp.rooms.invited {
        let (inviter, direct) = invite_info(invite.invite_state.events.iter().map(|raw| raw.json().get()), bot);
        events.push(Ev::Invited { room: room.clone(), inviter, direct });
    }
    for room in resp.rooms.left.keys() {
        events.push(Ev::BotLeft { room: room.clone() });
    }
    Batch { events, initial }
}

#[cfg(test)]
mod tests {
    #[test]
    fn invite_info_reads_inviter_and_is_direct() {
        let bot: &UserId = "@bot:x".try_into().unwrap();
        let member = |key: &str, direct: &str| {
            format!(
                r#"{{"type":"m.room.member","sender":"@a:x","state_key":"{key}","content":{{"membership":"invite"{direct}}}}}"#
            )
        };
        let (dm, other, plain) =
            (member("@bot:x", r#","is_direct":true"#), member("@c:x", r#","is_direct":true"#), member("@bot:x", ""));
        assert_eq!(
            invite_info([other.as_str(), dm.as_str()].into_iter(), bot),
            (Some("@a:x".try_into().unwrap()), true)
        );
        assert!(!invite_info([other.as_str(), plain.as_str()].into_iter(), bot).1);
        // A forged member event from the inviting server comes before the real invite.
        let forged = member("@bot:x", r#","is_direct":true"#).replace("@a:x", "@admin:x");
        assert_eq!(
            invite_info([forged.as_str(), plain.as_str()].into_iter(), bot),
            (Some("@a:x".try_into().unwrap()), false)
        );
        assert_eq!(invite_info(["junk"].into_iter(), bot), (None, false));
    }

    use super::*;
    use matrix_sdk::ruma::RoomId;
    use matrix_sdk::ruma::serde::Raw;

    fn room() -> OwnedRoomId {
        "!r:x".try_into().unwrap()
    }

    fn tl(json: serde_json::Value) -> TimelineEvent {
        TimelineEvent::from_plaintext(Raw::from_json(serde_json::value::to_raw_value(&json).unwrap()))
    }

    #[test]
    fn member_join_with_prev() {
        let ev = tl(serde_json::json!({
            "type": "m.room.member", "state_key": "@u:x", "sender": "@u:x", "event_id": "$1",
            "origin_server_ts": 5, "content": {"membership": "join"},
            "unsigned": {"prev_content": {"membership": "invite"}}
        }));
        let Some(Ev::Member(m)) = timeline_event(&room(), &ev, false) else { panic!("not a member event") };
        assert_eq!(m.membership, Membership::Join);
        assert_eq!(m.prev, Some(Membership::Invite));
        assert_eq!(m.user.as_str(), "@u:x");
        assert_eq!(m.sender.as_str(), "@u:x");
        assert!(!m.pre_existing);
    }

    /// The display name is kept, cut to `MAX_DISPLAYNAME`; a value that is not a string
    /// is dropped and the event still parses.
    #[test]
    fn member_event_carries_the_display_name() {
        let member = |content: serde_json::Value| {
            let ev = tl(serde_json::json!({
                "type": "m.room.member", "state_key": "@u:x", "sender": "@u:x", "event_id": "$1",
                "origin_server_ts": 5, "content": content
            }));
            let Some(Ev::Member(m)) = timeline_event(&room(), &ev, false) else { panic!("not a member event") };
            m
        };
        assert_eq!(
            member(serde_json::json!({"membership": "join", "displayname": "Hallpass"})).displayname.as_deref(),
            Some("Hallpass")
        );
        assert_eq!(member(serde_json::json!({"membership": "join"})).displayname, None);
        assert_eq!(member(serde_json::json!({"membership": "join", "displayname": null})).displayname, None);
        let odd = member(serde_json::json!({"membership": "join", "displayname": 7}));
        assert_eq!((odd.membership, odd.displayname), (Membership::Join, None));
        // Cut at a char boundary: 255 ASCII bytes, then a 2-byte char that does not fit.
        let long = format!("{}\u{e9}{}", "a".repeat(MAX_DISPLAYNAME - 1), "b".repeat(50));
        let cut = member(serde_json::json!({"membership": "join", "displayname": long})).displayname.unwrap();
        assert_eq!(cut, "a".repeat(MAX_DISPLAYNAME - 1));
    }

    #[test]
    fn message_with_reply_and_edit() {
        let ev = tl(serde_json::json!({
            "type": "m.room.message", "sender": "@u:x", "event_id": "$2", "origin_server_ts": 5,
            "content": {"msgtype": "m.text", "body": "> <@bot:x> code ABC\n\nhi",
                        "m.relates_to": {"rel_type": "m.replace"}}
        }));
        let Some(Ev::Message(m)) = timeline_event(&room(), &ev, false) else { panic!("not a message") };
        assert!(m.is_edit);
        assert_eq!(m.body.as_deref(), Some("hi"));
        assert!(m.is_text());
    }

    #[test]
    fn reaction_carries_its_target_and_key() {
        let reaction = |content: serde_json::Value| {
            let ev = tl(serde_json::json!({
                "type": "m.reaction", "sender": "@u:x", "event_id": "$r", "origin_server_ts": 5, "content": content
            }));
            let Some(Ev::Message(m)) = timeline_event(&room(), &ev, false) else { panic!("not a message") };
            m
        };
        let m = reaction(serde_json::json!({
            "m.relates_to": {"rel_type": "m.annotation", "event_id": "$notice", "key": ".hallpass help"}
        }));
        assert_eq!(m.reacts_to.as_ref().map(|e| e.as_str()), Some("$notice"));
        assert_eq!(m.body.as_deref(), Some(".hallpass help"));
        assert!(!m.is_text(), "a reaction is never a command");
        assert_eq!(reaction(serde_json::json!({"m.relates_to": {"key": 5}})).reacts_to, None);
    }

    #[test]
    fn tombstone_names_the_replacement_room() {
        let ev = tl(serde_json::json!({
            "type": "m.room.tombstone", "state_key": "", "sender": "@a:x", "event_id": "$t",
            "content": {"body": "upgraded", "replacement_room": "!new:x"}
        }));
        let Some(Ev::Tombstone { room: r, replacement }) = timeline_event(&room(), &ev, false) else {
            panic!("not a tombstone")
        };
        assert_eq!((r.as_str(), replacement.as_deref().map(RoomId::as_str)), ("!r:x", Some("!new:x")));

        // Odd content still means the room was upgraded; only the replacement is unknown.
        for content in [serde_json::json!({}), serde_json::json!({"replacement_room": 7}), serde_json::json!(5)] {
            let ev = tl(serde_json::json!({
                "type": "m.room.tombstone", "state_key": "", "sender": "@a:x", "event_id": "$t", "content": content
            }));
            assert!(matches!(timeline_event(&room(), &ev, false), Some(Ev::Tombstone { replacement: None, .. })));
        }
        // Not the room's tombstone: a keyed state event is ignored.
        let keyed = tl(serde_json::json!({
            "type": "m.room.tombstone", "state_key": "x", "sender": "@a:x", "event_id": "$t",
            "content": {"replacement_room": "!new:x"}
        }));
        assert!(timeline_event(&room(), &keyed, false).is_none());
    }

    #[test]
    fn tombstone_in_the_state_block_is_found() {
        let raw = Raw::from_json(
            serde_json::value::to_raw_value(&serde_json::json!({
                "type": "m.room.tombstone", "state_key": "", "sender": "@a:x", "event_id": "$t",
                "content": {"replacement_room": "!new:x"}
            }))
            .unwrap(),
        );
        let update = JoinedRoomUpdate { state: State::After(vec![raw]), ..JoinedRoomUpdate::default() };
        let bot: OwnedUserId = "@bot:x".try_into().unwrap();
        let mut out = Vec::new();
        joined_room(&room(), &update, &bot, &mut out);
        assert!(matches!(&out[..], [Ev::Tombstone { replacement: Some(r), .. }] if r.as_str() == "!new:x"), "{out:?}");
    }

    #[test]
    fn junk_is_ignored() {
        assert!(timeline_event(&room(), &tl(serde_json::json!({"type": 5})), false).is_none());
        assert!(
            timeline_event(
                &room(),
                &tl(serde_json::json!({
                    "type": "m.room.member", "state_key": "not-a-user", "sender": "@u:x",
                    "event_id": "$3", "content": {"membership": "join"}
                })),
                false
            )
            .is_none()
        );
        // A message with odd content still counts as activity.
        let Some(Ev::Message(m)) = timeline_event(
            &room(),
            &tl(serde_json::json!({
                "type": "m.room.message", "sender": "@u:x", "event_id": "$4", "content": {"body": 7}
            })),
            false,
        ) else {
            panic!()
        };
        assert!(m.body.is_none());
    }

    #[test]
    fn limited_timeline_with_bot_in_state_flags_state_bot_joined_without_pre_existing() {
        let mut update = JoinedRoomUpdate::default();
        update.timeline.limited = true;
        let raw_bot = Raw::from_json(
            serde_json::value::to_raw_value(&serde_json::json!({
                "type": "m.room.member", "state_key": "@bot:x", "sender": "@bot:x", "event_id": "$b",
                "origin_server_ts": 1, "content": {"membership": "join"},
                "unsigned": {"prev_content": {"membership": "invite"}}
            }))
            .unwrap(),
        );
        let raw_user = Raw::from_json(
            serde_json::value::to_raw_value(&serde_json::json!({
                "type": "m.room.member", "state_key": "@user:x", "sender": "@user:x", "event_id": "$u",
                "origin_server_ts": 2, "content": {"membership": "join"},
                "unsigned": {"prev_content": {"membership": "leave"}}
            }))
            .unwrap(),
        );
        update.state = State::After(vec![raw_bot, raw_user]);

        let bot: OwnedUserId = "@bot:x".try_into().unwrap();
        let mut out = Vec::new();
        joined_room(&room(), &update, &bot, &mut out);

        let user_ev = out
            .iter()
            .find_map(|ev| match ev {
                Ev::Member(m) if m.user.as_str() == "@user:x" => Some(m),
                _ => None,
            })
            .expect("user member event expected");

        assert!(user_ev.from_gap);
        assert!(!user_ev.pre_existing);
        assert!(user_ev.state_bot_joined);
    }

    #[test]
    fn bot_already_joined_in_state_does_not_flag_state_bot_joined() {
        let mut update = JoinedRoomUpdate::default();
        update.timeline.limited = true;
        let raw_bot = Raw::from_json(
            serde_json::value::to_raw_value(&serde_json::json!({
                "type": "m.room.member", "state_key": "@bot:x", "sender": "@bot:x", "event_id": "$b",
                "origin_server_ts": 1, "content": {"membership": "join"},
                "unsigned": {"prev_content": {"membership": "join"}}
            }))
            .unwrap(),
        );
        let raw_user = Raw::from_json(
            serde_json::value::to_raw_value(&serde_json::json!({
                "type": "m.room.member", "state_key": "@user:x", "sender": "@user:x", "event_id": "$u",
                "origin_server_ts": 2, "content": {"membership": "join"},
                "unsigned": {"prev_content": {"membership": "leave"}}
            }))
            .unwrap(),
        );
        update.state = State::After(vec![raw_bot, raw_user]);

        let bot: OwnedUserId = "@bot:x".try_into().unwrap();
        let mut out = Vec::new();
        joined_room(&room(), &update, &bot, &mut out);

        let user_ev = out
            .iter()
            .find_map(|ev| match ev {
                Ev::Member(m) if m.user.as_str() == "@user:x" => Some(m),
                _ => None,
            })
            .expect("user member event expected");

        assert!(user_ev.from_gap);
        assert!(!user_ev.state_bot_joined);
    }

    #[test]
    fn timeline_bot_join_sets_pre_existing_for_earlier_events() {
        let mut update = JoinedRoomUpdate::default();
        let raw_user1 = Raw::from_json(
            serde_json::value::to_raw_value(&serde_json::json!({
                "type": "m.room.member", "state_key": "@user1:x", "sender": "@user1:x", "event_id": "$u1",
                "origin_server_ts": 1, "content": {"membership": "join"}
            }))
            .unwrap(),
        );
        let raw_bot = Raw::from_json(
            serde_json::value::to_raw_value(&serde_json::json!({
                "type": "m.room.member", "state_key": "@bot:x", "sender": "@bot:x", "event_id": "$b",
                "origin_server_ts": 2, "content": {"membership": "join"},
                "unsigned": {"prev_content": {"membership": "invite"}}
            }))
            .unwrap(),
        );
        let raw_user2 = Raw::from_json(
            serde_json::value::to_raw_value(&serde_json::json!({
                "type": "m.room.member", "state_key": "@user2:x", "sender": "@user2:x", "event_id": "$u2",
                "origin_server_ts": 3, "content": {"membership": "join"}
            }))
            .unwrap(),
        );
        update.timeline.events = vec![
            TimelineEvent::from_plaintext(raw_user1),
            TimelineEvent::from_plaintext(raw_bot),
            TimelineEvent::from_plaintext(raw_user2),
        ];

        let bot: OwnedUserId = "@bot:x".try_into().unwrap();
        let mut out = Vec::new();
        joined_room(&room(), &update, &bot, &mut out);

        assert_eq!(out.len(), 3);
        let Ev::Member(u1) = &out[0] else { panic!("expected member") };
        assert_eq!(u1.user.as_str(), "@user1:x");
        assert!(u1.pre_existing);

        let Ev::Member(b) = &out[1] else { panic!("expected member") };
        assert_eq!(b.user.as_str(), "@bot:x");
        assert!(b.pre_existing);

        let Ev::Member(u2) = &out[2] else { panic!("expected member") };
        assert_eq!(u2.user.as_str(), "@user2:x");
        assert!(!u2.pre_existing);
    }
}
