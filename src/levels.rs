// SPDX-License-Identifier: AGPL-3.0-or-later
//! Edits of a room's `m.room.power_levels` content for mode `react`: giving voice to users
//! who passed, and muting newcomers. The content is edited as JSON so that fields the SDK
//! does not know survive.

use matrix_sdk::ruma::OwnedUserId;
use matrix_sdk::ruma::events::MessageLikeEventType;
use matrix_sdk::ruma::events::room::power_levels::RoomPowerLevels;
use serde_json::{Map, Value, json};

/// The power level that means "may post". Never higher: at a room's level 50, voice would
/// make moderators.
pub const VOICE_LEVEL: i64 = 1;

/// The events a muted user must not send.
const POSTS: [&str; 3] = ["m.room.message", "m.room.encrypted", "m.sticker"];

/// Old rooms may hold levels as strings.
fn level(v: Option<&Value>) -> Option<i64> {
    let v = v?;
    v.as_i64().or_else(|| v.as_str()?.trim().parse().ok())
}

fn top(levels: &Value, key: &str) -> i64 {
    level(levels.get(key)).unwrap_or(0)
}

fn event_level(levels: &Value, ty: &str) -> i64 {
    level(levels.get("events").and_then(|e| e.get(ty))).unwrap_or_else(|| top(levels, "events_default"))
}

/// The level needed to post, encrypted or not.
fn post_level(levels: &Value) -> i64 {
    event_level(levels, POSTS[0]).max(event_level(levels, POSTS[1]))
}

/// The object at `key`, created when missing.
fn object<'a>(levels: &'a mut Value, key: &str) -> Result<&'a mut Map<String, Value>, String> {
    levels
        .as_object_mut()
        .and_then(|m| m.entry(key).or_insert_with(|| json!({})).as_object_mut())
        .ok_or_else(|| "the room's power levels are malformed".to_owned())
}

/// Whether newcomers cannot post and voice lets them.
pub fn is_muted(pl: &RoomPowerLevels) -> bool {
    let post = [MessageLikeEventType::RoomMessage, MessageLikeEventType::RoomEncrypted]
        .into_iter()
        .map(|t| pl.events.get(&t.into()).copied().unwrap_or(pl.events_default))
        .max();
    post.is_some_and(|p| i64::from(p) == VOICE_LEVEL) && i64::from(pl.users_default) < VOICE_LEVEL
}

/// Whether newcomers can send reactions.
pub fn can_react(pl: &RoomPowerLevels) -> bool {
    pl.events.get(&MessageLikeEventType::Reaction.into()).copied().unwrap_or(pl.events_default) <= pl.users_default
}

/// Give voice to `users` and return those it was given to. Nobody, when the room is not
/// muted. A user with a level of their own keeps it: a moderator may have set it.
pub fn add_voice(levels: &mut Value, users: &[OwnedUserId]) -> Result<Vec<OwnedUserId>, String> {
    if post_level(levels) != VOICE_LEVEL || top(levels, "users_default") >= VOICE_LEVEL {
        return Ok(Vec::new());
    }
    let have = object(levels, "users")?;
    let mut given = Vec::new();
    for u in users {
        if !have.contains_key(u.as_str()) {
            have.insert(u.to_string(), json!(VOICE_LEVEL));
            given.push(u.clone());
        }
    }
    Ok(given)
}

/// Make posting need `VOICE_LEVEL` while anyone can react, or undo it. Returns whether
/// anything changed.
pub fn set_mute(levels: &mut Value, on: bool) -> Result<bool, String> {
    let before = levels.clone();
    let (post, newcomer) = (post_level(levels), top(levels, "users_default"));
    if post > VOICE_LEVEL {
        return Err(format!("posting in this room already needs power level {post}"));
    }
    if on && newcomer >= VOICE_LEVEL {
        return Err(format!("newcomers already have power level {newcomer} (users_default)"));
    }
    let can_react = event_level(levels, "m.reaction") <= newcomer;
    let from_default = top(levels, "events_default");
    // A default above `VOICE_LEVEL` covers other events only, so it stays.
    let default = match (on, from_default) {
        (true, d) => d.max(VOICE_LEVEL),
        (false, VOICE_LEVEL) => 0,
        (false, d) => d,
    };
    let events = object(levels, "events")?;
    for ty in POSTS {
        let Some(have) = level(events.get(ty)) else { continue };
        if on && have < VOICE_LEVEL {
            events.insert(ty.to_owned(), json!(VOICE_LEVEL));
        } else if !on && have == VOICE_LEVEL {
            events.insert(ty.to_owned(), json!(0));
        }
    }
    // Also when only `events_default` let them react until now.
    if on && (!can_react || !events.contains_key("m.reaction")) {
        events.insert("m.reaction".to_owned(), json!(newcomer));
    }
    if default != from_default {
        levels["events_default"] = json!(default);
    }
    Ok(*levels != before)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn uid(s: &str) -> OwnedUserId {
        s.try_into().unwrap()
    }

    #[test]
    fn voice_goes_to_users_without_a_level_in_a_muted_room() {
        let mut pl = json!({
            "users": {"@bot:x": 100, "@silenced:x": 0}, "events_default": "1", "events": {"m.reaction": 0}, "x.custom": [1]
        });
        let given = add_voice(&mut pl, &[uid("@u:x"), uid("@silenced:x"), uid("@bot:x")]).unwrap();
        assert_eq!(given, vec![uid("@u:x")]);
        assert_eq!(pl["users"], json!({"@bot:x": 100, "@silenced:x": 0, "@u:x": 1}));
        assert_eq!(pl["x.custom"], json!([1]), "unknown fields stay");
    }

    #[test]
    fn no_voice_outside_a_muted_room() {
        for levels in [
            json!({}),
            json!({"events_default": 50}),
            json!({"events": {"m.room.message": 50}, "events_default": 1}),
            json!({"events_default": 1, "users_default": 1}),
        ] {
            let mut pl = levels.clone();
            assert_eq!(add_voice(&mut pl, &[uid("@u:x")]), Ok(vec![]), "{levels}");
            assert_eq!(pl, levels);
        }
        assert!(add_voice(&mut json!({"events_default": 1, "users": 5}), &[uid("@u:x")]).is_err());
    }

    #[test]
    fn mute_and_unmute() {
        let mut pl = json!({"events": {"m.room.message": 0, "m.room.name": 50}, "users": {"@bot:x": 100}});
        assert_eq!(set_mute(&mut pl, true), Ok(true));
        assert_eq!(pl["events"], json!({"m.room.message": 1, "m.room.name": 50, "m.reaction": 0}));
        assert_eq!(pl["events_default"], json!(1));
        assert_eq!(set_mute(&mut pl, true), Ok(false), "already muted");
        assert_eq!(add_voice(&mut pl, &[uid("@u:x")]), Ok(vec![uid("@u:x")]));

        assert_eq!(set_mute(&mut pl, false), Ok(true));
        assert_eq!(pl["events"], json!({"m.room.message": 0, "m.room.name": 50, "m.reaction": 0}));
        assert_eq!((&pl["events_default"], &pl["users"]["@u:x"]), (&json!(0), &json!(1)));

        for on in [true, false] {
            assert!(set_mute(&mut json!({"events_default": 50}), on).unwrap_err().contains("50"));
        }
        assert!(set_mute(&mut json!({"users_default": 1}), true).is_err());
    }
}
