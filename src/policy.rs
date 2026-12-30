// SPDX-License-Identifier: AGPL-3.0-or-later
//! Pure decisions, no I/O: exemptions, message outcomes, deadlines, bans.

use crate::config::{self, Mode, Policy};
use crate::events::{Membership, MessageEv};
use crate::store::Pending;
use crate::text;
use matrix_sdk::ruma::events::room::join_rules::JoinRule;

/// Why a joiner is not challenged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Exemption {
    Admin,
    Power,
    Allowlist,
    Manual,
    PassedBefore,
    PassedElsewhere,
    Invited,
}

impl Exemption {
    pub fn as_str(self) -> &'static str {
        match self {
            Exemption::Admin => "admin",
            Exemption::Power => "power level",
            Exemption::Allowlist => "allowlist",
            Exemption::Manual => "manual exemption",
            Exemption::PassedBefore => "passed before",
            Exemption::PassedElsewhere => "passed in another room",
            Exemption::Invited => "invited",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UserPower {
    Infinite,
    Finite(i64),
    Unknown,
}

impl UserPower {
    pub fn exceeds(self, threshold: i64) -> bool {
        match self {
            UserPower::Infinite => true,
            UserPower::Finite(pl) => pl > threshold,
            UserPower::Unknown => false,
        }
    }

    pub fn at_least(self, threshold: i64) -> bool {
        match self {
            UserPower::Infinite => true,
            UserPower::Finite(pl) => pl >= threshold,
            UserPower::Unknown => false,
        }
    }
}

/// What the engine knows about a joiner.
pub struct JoinFacts {
    pub is_admin: bool,
    pub power: UserPower,
    pub allowlisted: bool,
    pub manually_exempt: bool,
    pub passed_before: bool,
    pub passed_elsewhere: bool,
    pub prev: Option<Membership>,
    /// The inviter is known and has power above `Policy::exempt_above`. Invite power
    /// is 0 by default, so an invite from an ordinary member vouches for nothing.
    pub inviter_trusted: bool,
}

pub fn exemption(policy: &Policy, f: &JoinFacts) -> Option<Exemption> {
    if f.is_admin {
        return Some(Exemption::Admin);
    }
    if f.power.exceeds(policy.exempt_above()) {
        return Some(Exemption::Power);
    }
    if f.allowlisted {
        return Some(Exemption::Allowlist);
    }
    if f.manually_exempt {
        return Some(Exemption::Manual);
    }
    if policy.remember_passed && f.passed_before {
        return Some(Exemption::PassedBefore);
    }
    if policy.cross_room_pass != config::CrossRoomPass::Off && f.passed_elsewhere {
        return Some(Exemption::PassedElsewhere);
    }
    // Only an invite from a trusted member. A knock alone is not.
    if policy.exempt_invited && f.prev == Some(Membership::Invite) && f.inviter_trusted {
        return Some(Exemption::Invited);
    }
    None
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// Not relevant to the challenge.
    Ignored,
    /// Counted toward `count` but not enough yet.
    Counted,
    /// Undecryptable; kept to retry before a kick.
    Undecryptable,
    /// A wrong captcha answer. `exhausted` once `max_attempts` is reached.
    Attempt {
        exhausted: bool,
    },
    Passed,
}

/// Whether an event counts in modes `any` and `count`. An undecryptable one does.
fn counts_as_activity(event_type: &str, undecryptable: bool) -> bool {
    undecryptable || config::COUNTED_EVENT_TYPES.contains(&event_type)
}

/// Apply a message from a pending user. Mutates counters on `p`.
pub fn on_message(p: &mut Pending, policy: &Policy, m: &MessageEv) -> Outcome {
    if m.is_edit {
        return Outcome::Ignored;
    }
    match p.mode {
        Mode::Any | Mode::Count => {
            if !counts_as_activity(&m.event_type, m.utd) {
                return Outcome::Ignored;
            }
            p.msg_count = p.msg_count.saturating_add(1);
            let need = if p.mode == Mode::Any { 1 } else { p.required.max(1) };
            if p.msg_count >= need { Outcome::Passed } else { Outcome::Counted }
        }
        Mode::Phrase | Mode::Code | Mode::React => {
            if m.utd {
                return Outcome::Undecryptable;
            }
            let answers = if p.mode == Mode::React {
                // On the user's own notice. After a crash its ID may be unknown: then any message will do.
                m.reacts_to.as_ref().is_some_and(|on| p.challenge_event_id.as_ref().is_none_or(|c| c == on))
            } else {
                m.is_text()
            };
            if !answers {
                return Outcome::Ignored;
            }
            // Out of attempts: a later right answer must not pass, or guesses sent in one
            // burst beat the limit. Still counted, so the engine's prefix retry stays out.
            if policy.max_attempts > 0 && p.attempts >= policy.max_attempts {
                p.attempts = p.attempts.saturating_add(1);
                return Outcome::Attempt { exhausted: true };
            }
            let body = m.body.as_deref().unwrap_or("");
            let ok = match p.mode {
                Mode::Code => p.code.as_deref().is_some_and(|c| text::matches_code(body, c)),
                Mode::React => p.code.as_deref().is_some_and(|name| text::matches_emoji(body, name)),
                // The phrase from the user's notice, or the room's current one.
                _ => [p.extra.phrase.as_deref(), policy.phrase.as_deref()]
                    .into_iter()
                    .flatten()
                    .any(|ph| text::matches_phrase(body, ph)),
            };
            if ok {
                return Outcome::Passed;
            }
            p.attempts = p.attempts.saturating_add(1);
            Outcome::Attempt { exhausted: policy.max_attempts > 0 && p.attempts >= policy.max_attempts }
        }
    }
}

/// Deadline for a join. `join_ts` must already be clamped to `[last_sync, now]`.
pub fn deadline(join_ts: i64, now: i64, timeout_ms: i64, grace_ms: i64) -> i64 {
    let natural = join_ts.saturating_add(timeout_ms);
    if natural > now { natural } else { now.saturating_add(grace_ms) }
}

/// Clamp a server timestamp to the window it can truly be from. A remote server
/// controls `origin_server_ts`; a forged old value must not skip the check, and a
/// forged future value must not extend the deadline.
pub fn clamp_ts(ts: i64, last_sync: i64, now: i64) -> i64 {
    ts.clamp(last_sync.min(now), now)
}

/// Ban instead of kick when this removal reaches `ban_after` within the window.
pub fn should_ban(prior_kicks_in_window: u32, ban_after: u32) -> bool {
    ban_after > 0 && prior_kicks_in_window.saturating_add(1) >= ban_after
}

/// Retry delay after a transient kick failure, in ms: 30s doubling, max 15m.
pub fn backoff_ms(failures: u32) -> i64 {
    let secs = 30u64.saturating_mul(1u64 << failures.min(5)).min(900);
    i64::try_from(secs * 1000).unwrap_or(900_000)
}

/// Whether joining this room normally takes an invite (invite-only, or knocking,
/// which a moderator accepts with an invite). With `exempt_invited`, nobody who
/// joins such a room by invite is checked.
pub fn invite_only(rule: &JoinRule) -> bool {
    matches!(rule, JoinRule::Invite | JoinRule::Knock | JoinRule::KnockRestricted(_) | JoinRule::Private)
}

/// Wait after an HTTP 429 that came with no `retry_after`, in ms.
pub const DEFAULT_RETRY_AFTER_MS: u64 = 10_000;
/// Longest wait honoured after a 429, in ms.
pub const MAX_RETRY_AFTER_MS: u64 = 60_000;

/// A wait after a 429 in ms: the server's `retry_after` (`DEFAULT_RETRY_AFTER_MS` if it gave
/// none), clamped to 1 s..`MAX_RETRY_AFTER_MS`.
pub fn retry_wait_ms(retry_after_ms: Option<u64>) -> u64 {
    retry_after_ms.unwrap_or(DEFAULT_RETRY_AFTER_MS).clamp(1_000, MAX_RETRY_AFTER_MS)
}

/// Wait before retrying a rate-limited removal: `retry_wait_ms` plus `jitter_ms` (taken mod
/// 1 s) so a raid's removals do not all retry in the same instant.
pub fn rate_limit_delay_ms(retry_after_ms: Option<u64>, jitter_ms: u32) -> i64 {
    i64::try_from(retry_wait_ms(retry_after_ms)).unwrap_or(i64::MAX) + i64::from(jitter_ms % 1_000)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::Extra;

    #[test]
    fn invite_only_rules() {
        assert!(invite_only(&JoinRule::Invite));
        assert!(invite_only(&JoinRule::Knock));
        assert!(!invite_only(&JoinRule::Public));
        assert!(!invite_only(&JoinRule::Restricted(matrix_sdk::ruma::events::room::join_rules::Restricted::new(
            vec![]
        ))));
    }

    #[test]
    fn rate_limit_delay_follows_the_server_within_bounds() {
        assert_eq!(rate_limit_delay_ms(Some(4_321), 0), 4_321);
        assert_eq!(rate_limit_delay_ms(Some(0), 0), 1_000);
        assert_eq!(rate_limit_delay_ms(Some(u64::MAX), 0), 60_000);
        assert_eq!(rate_limit_delay_ms(None, 0), 10_000);
        assert_eq!(rate_limit_delay_ms(Some(5_000), 1_999), 5_999);
        assert_eq!(rate_limit_delay_ms(Some(5_000), u32::MAX), 5_000 + i64::from(u32::MAX % 1_000));
    }

    fn pending(mode: Mode) -> Pending {
        Pending {
            room: "!r:x".try_into().unwrap(),
            user: "@u:x".try_into().unwrap(),
            join_event_id: "$j".try_into().unwrap(),
            joined_at: 0,
            deadline: 1,
            mode,
            required: 3,
            code: Some("K7P2QX".into()),
            msg_count: 0,
            attempts: 0,
            challenge_event_id: None,
            left_at: None,
            needs_verify: false,
            extra: Extra::default(),
        }
    }

    fn msg(ty: &str, body: Option<&str>, utd: bool) -> MessageEv {
        MessageEv {
            room: "!r:x".try_into().unwrap(),
            sender: "@u:x".try_into().unwrap(),
            event_id: "$m".try_into().unwrap(),
            ts: 0,
            event_type: ty.to_owned(),
            msgtype: body.map(|_| "m.text".to_owned()),
            body: body.map(str::to_owned),
            is_edit: false,
            utd,
            reacts_to: None,
        }
    }

    fn facts() -> JoinFacts {
        JoinFacts {
            is_admin: false,
            power: UserPower::Finite(0),
            allowlisted: false,
            manually_exempt: false,
            passed_before: false,
            passed_elsewhere: false,
            prev: None,
            inviter_trusted: true,
        }
    }

    #[test]
    fn admin_exemption_overrides_policy_and_power() {
        let high = Policy { exempt_power_above: 50, ..Policy::default() };
        let f = JoinFacts { is_admin: true, power: UserPower::Finite(0), ..facts() };
        assert_eq!(exemption(&high, &f), Some(Exemption::Admin));
    }

    #[test]
    fn exemptions_in_order() {
        let p = Policy::default();
        assert_eq!(exemption(&p, &facts()), None);
        assert_eq!(exemption(&p, &JoinFacts { power: UserPower::Finite(1), ..facts() }), None, "voice");
        assert_eq!(exemption(&p, &JoinFacts { power: UserPower::Finite(2), ..facts() }), Some(Exemption::Power));
        assert_eq!(exemption(&p, &JoinFacts { power: UserPower::Infinite, ..facts() }), Some(Exemption::Power));
        assert_eq!(exemption(&p, &JoinFacts { allowlisted: true, ..facts() }), Some(Exemption::Allowlist));
        assert_eq!(exemption(&p, &JoinFacts { passed_before: true, ..facts() }), Some(Exemption::PassedBefore));
        assert_eq!(exemption(&p, &JoinFacts { passed_elsewhere: true, ..facts() }), None);
        let cross = Policy { cross_room_pass: config::CrossRoomPass::All, ..Policy::default() };
        assert_eq!(
            exemption(&cross, &JoinFacts { passed_elsewhere: true, ..facts() }),
            Some(Exemption::PassedElsewhere)
        );
        assert_eq!(
            exemption(&cross, &JoinFacts { passed_before: true, passed_elsewhere: true, ..facts() }),
            Some(Exemption::PassedBefore)
        );
        assert_eq!(
            exemption(&cross, &JoinFacts { passed_elsewhere: true, prev: Some(Membership::Invite), ..facts() }),
            Some(Exemption::PassedElsewhere)
        );
        assert_eq!(exemption(&p, &JoinFacts { prev: Some(Membership::Invite), ..facts() }), Some(Exemption::Invited));
        assert_eq!(exemption(&p, &JoinFacts { prev: Some(Membership::Knock), ..facts() }), None);
        assert_eq!(
            exemption(&p, &JoinFacts { prev: Some(Membership::Invite), inviter_trusted: false, ..facts() }),
            None,
            "an invite from an ordinary member is not an exemption"
        );

        let off =
            Policy { exempt_power_above: 100, remember_passed: false, exempt_invited: false, ..Policy::default() };
        assert_eq!(
            exemption(
                &off,
                &JoinFacts {
                    power: UserPower::Finite(100),
                    passed_before: true,
                    prev: Some(Membership::Invite),
                    ..facts()
                }
            ),
            None
        );
        assert_eq!(exemption(&off, &JoinFacts { manually_exempt: true, ..facts() }), Some(Exemption::Manual));
    }

    #[test]
    fn power_exemption_fail_closed() {
        let p = Policy::default();
        assert_eq!(exemption(&p, &JoinFacts { power: UserPower::Unknown, ..facts() }), None);
        assert_eq!(exemption(&p, &JoinFacts { power: UserPower::Finite(0), ..facts() }), None);
        assert_eq!(exemption(&p, &JoinFacts { power: UserPower::Finite(1), ..facts() }), None, "voice");
        assert_eq!(exemption(&p, &JoinFacts { power: UserPower::Finite(2), ..facts() }), Some(Exemption::Power));
        assert_eq!(exemption(&p, &JoinFacts { power: UserPower::Infinite, ..facts() }), Some(Exemption::Power));
    }

    #[test]
    fn any_and_count_modes() {
        let pol = Policy::default();
        let mut p = pending(Mode::Any);
        assert_eq!(on_message(&mut p, &pol, &msg("m.reaction", None, false)), Outcome::Ignored);
        assert_eq!(on_message(&mut p, &pol, &msg("m.room.message", Some("hi"), false)), Outcome::Passed);

        let mut p = pending(Mode::Count);
        assert_eq!(on_message(&mut p, &pol, &msg("m.room.message", Some("a"), false)), Outcome::Counted);
        assert_eq!(on_message(&mut p, &pol, &msg("m.room.encrypted", None, true)), Outcome::Counted);
        assert_eq!(on_message(&mut p, &pol, &msg("m.sticker", None, false)), Outcome::Passed);
    }

    #[test]
    fn react_mode_takes_the_right_emoji_on_the_users_notice() {
        let pol = Policy { max_attempts: 2, ..Policy::default() };
        let react = |on: &str, key: &str| MessageEv {
            reacts_to: Some(on.try_into().unwrap()),
            ..msg("m.reaction", Some(key), false)
        };
        let new = || Pending {
            code: Some("rocket".into()),
            challenge_event_id: Some("$c".try_into().unwrap()),
            ..pending(Mode::React)
        };
        let mut p = new();
        assert_eq!(on_message(&mut p, &pol, &react("$other", "\u{1F680}")), Outcome::Ignored);
        assert_eq!(on_message(&mut p, &pol, &msg("m.room.message", Some("rocket"), false)), Outcome::Ignored);
        assert_eq!(p.attempts, 0);
        assert_eq!(on_message(&mut p, &pol, &react("$c", "\u{1F440}")), Outcome::Attempt { exhausted: false });
        assert_eq!(on_message(&mut p, &pol, &react("$c", "\u{1F680}")), Outcome::Passed);

        let mut p = new();
        for _ in 0..2 {
            on_message(&mut p, &pol, &react("$c", "\u{1F440}"));
        }
        assert_eq!(on_message(&mut p, &pol, &react("$c", "\u{1F680}")), Outcome::Attempt { exhausted: true });

        let mut p = Pending { challenge_event_id: None, ..new() };
        assert_eq!(on_message(&mut p, &pol, &react("$lost", "\u{1F680}")), Outcome::Passed);
        let mut p = Pending { code: None, ..new() };
        assert_eq!(on_message(&mut p, &pol, &react("$c", "\u{1F680}")), Outcome::Attempt { exhausted: false });
    }

    #[test]
    fn edits_never_count() {
        let mut m = msg("m.room.message", Some("K7P2QX"), false);
        m.is_edit = true;
        let mut p = pending(Mode::Code);
        assert_eq!(on_message(&mut p, &Policy::default(), &m), Outcome::Ignored);
    }

    #[test]
    fn code_and_phrase_modes() {
        let pol = Policy { max_attempts: 2, phrase: Some("I agree".into()), ..Policy::default() };
        let mut p = pending(Mode::Code);
        assert_eq!(
            on_message(&mut p, &pol, &msg("m.room.message", Some("nope"), false)),
            Outcome::Attempt { exhausted: false }
        );
        assert_eq!(on_message(&mut p, &pol, &msg("m.room.encrypted", None, true)), Outcome::Undecryptable);
        assert_eq!(on_message(&mut p, &pol, &msg("m.room.message", Some("k7p2qx"), false)), Outcome::Passed);

        let mut p = pending(Mode::Code);
        assert_eq!(on_message(&mut p, &pol, &msg("m.sticker", None, false)), Outcome::Ignored);
        assert_eq!(p.attempts, 0);
        assert_eq!(
            on_message(&mut p, &pol, &msg("m.room.message", Some("x"), false)),
            Outcome::Attempt { exhausted: false }
        );
        assert_eq!(p.attempts, 1);
        assert_eq!(
            on_message(&mut p, &pol, &msg("m.room.message", Some("x2"), false)),
            Outcome::Attempt { exhausted: true }
        );
        assert_eq!(p.attempts, 2);
        assert_eq!(on_message(&mut p, &pol, &msg("m.reaction", None, false)), Outcome::Ignored);
        assert_eq!(p.attempts, 2);

        let mut p = pending(Mode::Phrase);
        assert_eq!(on_message(&mut p, &pol, &msg("m.room.message", Some("i AGREE."), false)), Outcome::Passed);

        // The phrase snapshotted at the join passes after the room's phrase changes,
        // and so does the new one; with no room phrase at all, the snapshot works.
        let mut p = pending(Mode::Phrase);
        p.extra.phrase = Some("old words".into());
        assert_eq!(on_message(&mut p, &pol, &msg("m.room.message", Some("old words"), false)), Outcome::Passed);
        let mut p = pending(Mode::Phrase);
        p.extra.phrase = Some("old words".into());
        assert_eq!(on_message(&mut p, &pol, &msg("m.room.message", Some("I agree"), false)), Outcome::Passed);
        let none = Policy { phrase: None, ..pol.clone() };
        let mut p = pending(Mode::Phrase);
        p.extra.phrase = Some("old words".into());
        assert_eq!(on_message(&mut p, &none, &msg("m.room.message", Some("old words"), false)), Outcome::Passed);

        // A code row with no code never passes.
        let mut p = pending(Mode::Code);
        p.code = None;
        assert_eq!(
            on_message(&mut p, &pol, &msg("m.room.message", Some(""), false)),
            Outcome::Attempt { exhausted: false }
        );
    }

    #[test]
    fn non_text_events_ignored_in_phrase_and_code_modes() {
        let pol = Policy { max_attempts: 2, phrase: Some("I agree".into()), ..Policy::default() };

        let mut p = pending(Mode::Code);
        assert_eq!(on_message(&mut p, &pol, &msg("m.sticker", None, false)), Outcome::Ignored);
        assert_eq!(p.attempts, 0);

        let mut notice = msg("m.room.message", Some("k7p2qx"), false);
        notice.msgtype = Some("m.notice".into());
        assert_eq!(on_message(&mut p, &pol, &notice), Outcome::Ignored);
        assert_eq!(p.attempts, 0);

        let mut image = msg("m.room.message", None, false);
        image.msgtype = Some("m.image".into());
        assert_eq!(on_message(&mut p, &pol, &image), Outcome::Ignored);
        assert_eq!(p.attempts, 0);

        assert_eq!(on_message(&mut p, &pol, &msg("m.reaction", None, false)), Outcome::Ignored);
        assert_eq!(p.attempts, 0);

        let mut p = pending(Mode::Phrase);
        assert_eq!(on_message(&mut p, &pol, &msg("m.sticker", None, false)), Outcome::Ignored);
        assert_eq!(p.attempts, 0);

        let mut notice = msg("m.room.message", Some("I agree"), false);
        notice.msgtype = Some("m.notice".into());
        assert_eq!(on_message(&mut p, &pol, &notice), Outcome::Ignored);
        assert_eq!(p.attempts, 0);

        assert_eq!(on_message(&mut p, &pol, &image), Outcome::Ignored);
        assert_eq!(p.attempts, 0);

        assert_eq!(on_message(&mut p, &pol, &msg("m.reaction", None, false)), Outcome::Ignored);
        assert_eq!(p.attempts, 0);
    }

    #[test]
    fn time_math() {
        assert_eq!(deadline(1000, 1500, 600, 100), 1600);
        assert_eq!(deadline(0, 5000, 600, 100), 5100);
        assert_eq!(clamp_ts(10, 100, 200), 100);
        assert_eq!(clamp_ts(i64::MAX, 100, 200), 200);
        assert_eq!(clamp_ts(150, 100, 200), 150);
        // A last-sync time in the future (clock moved back) still clamps sanely.
        assert_eq!(clamp_ts(150, 300, 200), 200);
        assert!(!should_ban(5, 0));
        assert!(!should_ban(1, 3));
        assert!(should_ban(2, 3));
        assert!(should_ban(0, 1));
        assert_eq!(backoff_ms(0), 30_000);
        assert_eq!(backoff_ms(10), 900_000);
    }

    /// Out of attempts: the answer is not compared, so a burst of guesses cannot pass.
    #[test]
    fn exhausted_attempts_ignore_a_right_answer() {
        let pol = Policy { max_attempts: 1, ..Policy::default() };
        let mut p = pending(Mode::Code);
        let wrong = msg("m.room.message", Some("nope"), false);
        assert_eq!(on_message(&mut p, &pol, &wrong), Outcome::Attempt { exhausted: true });
        let right = msg("m.room.message", Some("k7p2qx"), false);
        assert_eq!(on_message(&mut p, &pol, &right), Outcome::Attempt { exhausted: true });
        assert_eq!(p.attempts, 2);
    }
}
