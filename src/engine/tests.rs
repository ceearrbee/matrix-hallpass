// SPDX-License-Identifier: AGPL-3.0-or-later

use super::*;
use crate::actions::Request;
use crate::config::{BotConfig, RoomConfig};
use crate::events::Batch;
use crate::testutil::TempDir;
use std::sync::Mutex;

const ROOM: &str = "!room:x";
const BOT: &str = "@bot:x";
const ADMIN: &str = "@admin:x";

fn room() -> OwnedRoomId {
    ROOM.try_into().unwrap()
}

fn uid(s: &str) -> OwnedUserId {
    s.try_into().unwrap()
}

fn eid(s: &str) -> OwnedEventId {
    s.try_into().unwrap()
}

fn config(extra: &str) -> Config {
    let text = format!(
        r#"
[matrix]
homeserver = "https://x"
user_id = "{BOT}"

[bot]
admins = ["{ADMIN}"]
control_room = "!control:x"
max_pending_per_room = 3
admin_room_only = false

[[room]]
id = "{ROOM}"
timeout = "1m"
{extra}
"#
    );
    let c: Config = toml::from_str(&text).unwrap();
    c.validate().unwrap();
    c
}

impl Engine {
    fn overflowing(&self, room: &RoomId) -> bool {
        self.rooms.get(room).is_some_and(|r| r.overflowing)
    }
}

struct T {
    e: Engine,
    rec: Arc<Mutex<Vec<Request>>>,
}

impl T {
    fn new(extra: &str) -> Self {
        Self::with_config(config(extra))
    }

    fn with_config(c: Config) -> Self {
        Self::build(c, Store::memory().unwrap())
    }

    /// An engine over the database file at `path`, to be dropped and reopened.
    fn on(path: &std::path::Path, extra: &str) -> Self {
        Self::build(config(extra), Store::open(path).unwrap())
    }

    fn build(c: Config, store: Store) -> Self {
        let (actions, rec) = Actions::recording(BOT.try_into().unwrap());
        let (_tx, rx) = mpsc::channel(1024);
        let audit = Audit::noop();
        let mut e = Engine::new(Arc::new(c), store, actions, audit, rx).unwrap();
        e.checked_rooms = true;
        e.test.powers.insert(uid(ADMIN), 100);
        e.test.batch_window = Some(Duration::ZERO);
        T { e, rec }
    }

    fn take(&self) -> Vec<Request> {
        std::mem::take(&mut *self.rec.lock().unwrap())
    }

    async fn feed(&mut self, events: Vec<Ev>) {
        self.e.on_batch(synced(events, false, "tok")).await;
    }

    fn key(user: &str) -> Key {
        (ROOM.try_into().unwrap(), user.try_into().unwrap())
    }

    fn pending(&self, user: &str) -> Option<&Pending> {
        self.e.entries.get(&Self::key(user)).map(|e| &e.p)
    }

    /// The join reference of the pending entry for `user`.
    fn jr(&self, user: &str) -> JoinRef {
        self.e.entries[&Self::key(user)].join_ref()
    }

    /// An engine where `@u:x` has just joined (event `$j`).
    async fn joined(extra: &str) -> Self {
        let mut t = Self::new(extra);
        t.feed(vec![join("@u:x", "$j", None)]).await;
        t
    }

    /// Wait for the audit lines to be posted; the requests sent so far.
    async fn flushed(&mut self) -> Vec<Request> {
        self.e.audit.flush().await;
        self.take()
    }

    /// Run timers as if `ms` had passed; the requests sent meanwhile.
    fn run(&mut self, ms: i64) -> Vec<Request> {
        self.after(ms);
        self.take()
    }

    /// Run timers past the 1 m deadline of a user who said nothing; the requests sent.
    fn lapse(&mut self) -> Vec<Request> {
        self.run(61_000)
    }

    /// Run timers as if `ms` had passed.
    /// A sync was handled at that time too: deadlines wait for one.
    fn after(&mut self, ms: i64) {
        let at = now_ms() + ms;
        self.e.last_sync_at = at;
        self.e.synced_until = at;
        self.e.tick(at);
    }
}

/// An engine over `store` with the default config, recording its requests nowhere.
fn engine_on(store: Store) -> Engine {
    let (actions, _rec) = Actions::recording(BOT.try_into().unwrap());
    let (_tx, rx) = mpsc::channel(1024);
    Engine::new(Arc::new(config("")), store, actions, Audit::noop(), rx).unwrap()
}

/// An engine that posts its audit lines to `!log:x`, with the requests it records and its audit.
fn logged() -> (Engine, Arc<Mutex<Vec<Request>>>, Audit) {
    let (actions, rec) = Actions::recording(BOT.try_into().unwrap());
    let (_tx, rx) = mpsc::channel(1024);
    let audit = Audit::start(Some(actions.clone()), Some("!log:x".try_into().unwrap()), Duration::from_secs(3600));
    let mut e = Engine::new(Arc::new(config("")), Store::memory().unwrap(), actions, audit.clone(), rx).unwrap();
    e.checked_rooms = true;
    (e, rec, audit)
}

/// A finished history scan for `join` that found `events`.
fn verified(join: JoinRef, events: Vec<MessageEv>) -> ActionResult {
    ActionResult::Verified { join, events, scan_complete: true, scan_exhausted: false }
}

fn synced(events: Vec<Ev>, initial: bool, token: &str) -> Synced {
    Synced { batch: Batch { events, initial }, token: token.into(), started_at: now_ms() }
}

fn join(user: &str, id: &str, prev: Option<Membership>) -> Ev {
    Ev::Member(MemberEv {
        room: ROOM.try_into().unwrap(),
        sender: user.try_into().unwrap(),
        user: user.try_into().unwrap(),
        membership: Membership::Join,
        prev,
        prev_sender: prev.filter(|m| *m == Membership::Invite).map(|_| uid(ADMIN)),
        event_id: id.try_into().unwrap(),
        ts: now_ms(),
        from_gap: false,
        pre_existing: false,
        state_bot_joined: false,
        displayname: None,
    })
}

fn leave(user: &str, id: &str) -> Ev {
    leave_by(user, user, id)
}

fn leave_by(sender: &str, user: &str, id: &str) -> Ev {
    Ev::Member(MemberEv {
        room: ROOM.try_into().unwrap(),
        sender: sender.try_into().unwrap(),
        user: user.try_into().unwrap(),
        membership: Membership::Leave,
        prev: Some(Membership::Join),
        prev_sender: None,
        event_id: id.try_into().unwrap(),
        ts: now_ms(),
        from_gap: false,
        pre_existing: false,
        state_bot_joined: false,
        displayname: None,
    })
}

fn text_in(room: &str, user: &str, id: &str, body: &str) -> Ev {
    Ev::Message(MessageEv {
        room: room.try_into().unwrap(),
        sender: user.try_into().unwrap(),
        event_id: id.try_into().unwrap(),
        ts: now_ms(),
        event_type: "m.room.message".into(),
        msgtype: Some("m.text".into()),
        body: Some(body.into()),
        is_edit: false,
        utd: false,
        reacts_to: None,
    })
}

fn text(user: &str, id: &str, body: &str) -> Ev {
    text_in(ROOM, user, id, body)
}

fn removes(reqs: &[Request]) -> Vec<(String, bool)> {
    reqs.iter()
        .filter_map(|r| match r {
            Request::Remove { join, ban, .. } => Some((join.user.to_string(), *ban)),
            _ => None,
        })
        .collect()
}

/// The moderators' kicks and bans of users who were not pending, as (user, ban).
fn moderates(reqs: &[Request]) -> Vec<(String, bool)> {
    reqs.iter()
        .filter_map(|r| match r {
            Request::Moderate { user, ban, .. } => Some((user.to_string(), *ban)),
            _ => None,
        })
        .collect()
}

fn removed_result(t: &T, user: &str, banned: bool) -> ActionResult {
    let p = t.pending(user).unwrap();
    ActionResult::Removed { join: t.e.entries[&T::key(user)].join_ref(), banned, counts: !p.extra.overflow }
}

/// A notice result for these users' current joins.
fn sent(t: &T, users: &[&str], event_id: Option<&str>) -> ActionResult {
    ActionResult::ChallengeSent {
        room: room(),
        users: users.iter().map(|u| (uid(u), t.e.entries[&T::key(u)].p.join_event_id.clone())).collect(),
        event_id: event_id.map(|e| e.try_into().unwrap()),
    }
}

fn utd_msg(user: &str, id: &str) -> Ev {
    Ev::Message(MessageEv {
        room: room(),
        sender: uid(user),
        event_id: id.try_into().unwrap(),
        ts: now_ms(),
        event_type: "m.room.encrypted".into(),
        msgtype: None,
        body: None,
        is_edit: false,
        utd: true,
        reacts_to: None,
    })
}

fn set_cap(t: &mut T, cap: usize) {
    Arc::get_mut(&mut t.e.cfg).unwrap().bot.max_pending_per_room = cap;
}

fn challenges(reqs: &[Request]) -> Vec<(usize, bool, String)> {
    reqs.iter()
        .filter_map(|r| match r {
            Request::Challenge { users, mention, body, .. } => Some((users.len(), *mention, body.clone())),
            _ => None,
        })
        .collect()
}

fn still_utd(id: &str) -> MessageEv {
    let Ev::Message(m) = utd_msg("@u:x", id) else { unreachable!() };
    m
}

fn make_pl(users: serde_json::Value) -> RoomPowerLevels {
    let content: matrix_sdk::ruma::events::room::power_levels::RoomPowerLevelsEventContent =
        serde_json::from_value(serde_json::json!({ "users": users })).unwrap();
    let rules = matrix_sdk::ruma::RoomVersionId::V11.rules().unwrap().authorization;
    RoomPowerLevels::new(
        matrix_sdk::ruma::events::room::power_levels::RoomPowerLevelsSource::Original(content),
        &rules,
        vec![],
    )
}

fn redacts(reqs: &[Request], id: &str) -> bool {
    reqs.iter().any(|r| matches!(r, Request::Redact { ids, .. } if ids.iter().any(|i| i.as_str() == id)))
}

fn kicks(t: &T, user: &str) -> u32 {
    t.e.store.kicks_since(&room(), &uid(user), 0).unwrap()
}

fn lost(why: &str, sent: bool) -> Failure {
    Failure::Transient { why: why.into(), sent }
}

fn ban_by(sender: &str, user: &str, id: &str) -> Ev {
    let Ev::Member(mut m) = leave_by(sender, user, id) else { unreachable!() };
    m.membership = Membership::Ban;
    Ev::Member(m)
}

fn token(t: &T) -> Option<String> {
    t.e.store.meta("sync_token").unwrap()
}

fn notices(reqs: &[Request]) -> Vec<(String, String)> {
    reqs.iter()
        .filter_map(|r| match r {
            Request::Notice { room, body, .. } => Some((room.to_string(), body.clone())),
            _ => None,
        })
        .collect()
}

/// Feed one batch through `Engine::run`, which returns once the batch fails.
async fn run_batch(t: &mut T, events: Vec<Ev>, token: &str) -> anyhow::Result<()> {
    let (stx, srx) = mpsc::channel(4);
    stx.send(synced(events, false, token)).await.unwrap();
    let (_sdtx, sdrx) = watch::channel(false);
    let (_rtx, rrx) = mpsc::channel(1);
    tokio::time::timeout(Duration::from_secs(5), t.e.run(srx, sdrx, rrx)).await.expect("run returns after the failure")
}

/// The batch is undone whole: no row, no command ID, no request, and the token stays.
fn assert_batch_undone(t: &T) {
    assert!(t.e.store.load_pending().unwrap().is_empty());
    assert_eq!(t.e.store.meta("recent_commands").unwrap(), None);
    assert_eq!(token(t).as_deref(), Some("tok1"));
}

#[tokio::test]
async fn silent_joiner_is_kicked_then_banned() {
    let mut t = T::new("ban_after = 2");
    t.feed(vec![join("@u:x", "$j1", Some(Membership::Leave))]).await;
    assert!(t.pending("@u:x").is_some());
    let reqs = t.run(0);
    assert!(
        matches!(&reqs[0], Request::Challenge { users, body, .. } if users.len() == 1 && body.contains("within 1m")),
        "{reqs:?}"
    );
    assert!(removes(&reqs).is_empty(), "not before the deadline");

    assert_eq!(removes(&t.lapse()), vec![("@u:x".into(), false)]);
    let r = removed_result(&t, "@u:x", false);
    t.e.on_result(r);
    assert!(t.pending("@u:x").is_none());

    // Second time within the window: ban.
    t.feed(vec![join("@u:x", "$j2", Some(Membership::Leave))]).await;
    assert_eq!(removes(&t.lapse()), vec![("@u:x".into(), true)]);
}

#[tokio::test]
async fn any_message_passes_and_counts_live_even_with_clock_skew() {
    let mut t = T::joined("").await;
    let Ev::Message(mut m) = text("@u:x", "$m", "hello") else { unreachable!() };
    m.ts = 0; // server clock far behind ours
    t.feed(vec![Ev::Message(m)]).await;
    assert!(t.pending("@u:x").is_none());
    assert!(t.e.store.is_passed(&room(), &uid("@u:x")).unwrap());
    let counts = t.e.store.stats(Some(&room())).unwrap();
    assert_eq!((counts.get("passed"), counts.get("pass_30s")), (Some(&1), Some(&1)), "an answer is timed");
    // Passed users are not challenged again.
    t.feed(vec![leave("@u:x", "$l"), join("@u:x", "$j2", Some(Membership::Leave))]).await;
    assert!(t.pending("@u:x").is_none());
}

#[tokio::test]
async fn late_seen_answer_is_timed_by_its_message() {
    let mut t = T::joined("").await;
    // The bot sees the answer 2 h after the join (outage or replay); it was sent after 10 s.
    let joined = now_ms() - 2 * 3_600_000;
    t.e.entries.get_mut(&T::key("@u:x")).unwrap().p.joined_at = joined;
    t.e.last_sync_at = joined;
    let Ev::Message(mut m) = text("@u:x", "$m", "hello") else { unreachable!() };
    m.ts = joined + 10_000;
    t.feed(vec![Ev::Message(m)]).await;
    let counts = t.e.store.stats(Some(&room())).unwrap();
    assert_eq!((counts.get("pass_30s"), counts.get("pass_more")), (Some(&1), None), "{counts:?}");
}

#[tokio::test]
async fn live_answer_with_a_skewed_timestamp_is_clamped_to_the_last_sync() {
    let mut t = T::joined("").await;
    let now = now_ms();
    // Joined 5 min ago; the last sync was 2 s ago, and the server clock claims the answer came 1 s after the join.
    t.e.entries.get_mut(&T::key("@u:x")).unwrap().p.joined_at = now - 300_000;
    t.e.last_sync_at = now - 2_000;
    let Ev::Message(mut m) = text("@u:x", "$m", "hello") else { unreachable!() };
    m.ts = now - 299_000;
    t.feed(vec![Ev::Message(m)]).await;
    let counts = t.e.store.stats(Some(&room())).unwrap();
    assert_eq!((counts.get("pass_5m"), counts.get("pass_30s")), (Some(&1), None), "{counts:?}");
}

#[tokio::test]
async fn history_answer_keeps_its_own_timestamp() {
    let mut t = T::joined("").await;
    let now = now_ms();
    t.e.entries.get_mut(&T::key("@u:x")).unwrap().p.joined_at = now - 300_000;
    t.e.last_sync_at = now - 2_000;
    let Ev::Message(mut m) = text("@u:x", "$m", "hello") else { unreachable!() };
    m.ts = now - 299_000;
    t.e.apply_message(&T::key("@u:x"), &m, Source::History);
    let counts = t.e.store.stats(Some(&room())).unwrap();
    assert_eq!((counts.get("pass_30s"), counts.get("pass_5m")), (Some(&1), None), "{counts:?}");
}

#[tokio::test]
async fn pass_after_a_rejoin_is_timed_from_the_rejoin() {
    let mut t = T::joined("").await;
    // The first join is 2 h old; the user left and came back just now.
    t.e.entries.get_mut(&T::key("@u:x")).unwrap().p.joined_at = now_ms() - 2 * 3_600_000;
    t.feed(vec![leave("@u:x", "$l"), join("@u:x", "$j2", Some(Membership::Leave))]).await;
    assert!(t.pending("@u:x").is_some_and(|p| p.joined_at >= now_ms() - 5_000));
    t.feed(vec![text("@u:x", "$m", "hello")]).await;
    let counts = t.e.store.stats(Some(&room())).unwrap();
    assert_eq!((counts.get("pass_30s"), counts.get("pass_more")), (Some(&1), None), "{counts:?}");
}

#[tokio::test]
async fn code_mode_with_challenge_redaction() {
    let mut t = T::new("mode = \"code\"\nmax_attempts = 2\nredact_replies = true");
    t.feed(vec![join("@u:x", "$j", None)]).await;
    let reqs = t.run(0);
    let Request::Challenge { body, .. } = &reqs[0] else { panic!("{reqs:?}") };
    let code = t.pending("@u:x").unwrap().code.clone().unwrap();
    assert!(body.contains(&code));
    t.e.on_result(sent(&t, &["@u:x"], Some("$chal")));
    // A reply that quotes the challenge does not pass by itself.
    t.feed(vec![text("@u:x", "$a1", "wrong")]).await;
    assert_eq!(t.pending("@u:x").unwrap().attempts, 1);
    t.feed(vec![text("@u:x", "$a2", &code.to_lowercase())]).await;
    assert!(t.pending("@u:x").is_none());
    // No powers are set here: with no client, unknown powers count as able to redact.
    let reqs = t.take();
    let redacted: Vec<&Vec<OwnedEventId>> =
        reqs.iter().filter_map(|r| if let Request::Redact { ids, .. } = r { Some(ids) } else { None }).collect();
    assert_eq!(redacted.len(), 2, "{reqs:?}");
    assert_eq!(redacted[0].len(), 2, "both answers");
    assert_eq!(redacted[1][0].as_str(), "$chal");
}

#[tokio::test]
async fn too_many_wrong_answers_removes_now() {
    let mut t = T::new("mode = \"code\"\nmax_attempts = 2");
    t.feed(vec![join("@u:x", "$j", None)]).await;
    t.feed(vec![text("@u:x", "$a1", "x"), text("@u:x", "$a2", "y")]).await;
    t.after(1);
    assert_eq!(removes(&t.take()), vec![("@u:x".into(), false)]);
}

#[tokio::test]
async fn count_mode_and_replays() {
    let mut t = T::new("mode = \"count\"\ncount = 2");
    t.feed(vec![join("@u:x", "$j", None)]).await;
    t.feed(vec![text("@u:x", "$1", "a")]).await;
    // The same event again (replayed sync) is not counted twice.
    t.feed(vec![join("@u:x", "$j", None), text("@u:x", "$1", "a")]).await;
    assert_eq!(t.pending("@u:x").unwrap().msg_count, 1);
    t.feed(vec![text("@u:x", "$2", "b")]).await;
    assert!(t.pending("@u:x").is_none());
}

#[tokio::test]
async fn exemptions_and_initial_sync() {
    let mut t = T::new("");
    t.feed(vec![join("@inv:x", "$j", Some(Membership::Invite))]).await;
    assert!(t.pending("@inv:x").is_none());
    t.e.on_batch(synced(vec![join("@old:x", "$j2", None)], true, "t")).await;
    assert!(t.pending("@old:x").is_none(), "history is not live activity");
    let mut t = T::new("exempt_invited = false\nallow_servers = [\"trusted.org\"]");
    t.feed(vec![join("@inv:x", "$j", Some(Membership::Invite)), join("@a:trusted.org", "$k", None)]).await;
    assert!(t.pending("@inv:x").is_some());
    assert!(!t.e.entries.contains_key(&T::key("@a:trusted.org")));
}

#[tokio::test]
async fn leaving_and_rejoining_keeps_the_clock() {
    let mut t = T::joined("").await;
    let deadline = t.pending("@u:x").unwrap().deadline;
    t.feed(vec![leave("@u:x", "$l")]).await;
    t.feed(vec![join("@u:x", "$j2", Some(Membership::Leave))]).await;
    assert_eq!(t.pending("@u:x").unwrap().deadline, deadline);

    // Leave, let the deadline pass, rejoin: only the short grace is left.
    t.feed(vec![leave("@u:x", "$l2")]).await;
    assert!(removes(&t.lapse()).is_empty(), "nobody to kick while away");
    let p = t.pending("@u:x").unwrap();
    assert!(p.extra.expired);
    t.feed(vec![join("@u:x", "$j3", Some(Membership::Leave))]).await;
    let grace = ms(config::RESTART_GRACE);
    let d = t.pending("@u:x").unwrap().deadline;
    assert!(d <= now_ms() + grace && d > now_ms() + grace - 5_000);
}

#[tokio::test]
async fn gap_forces_history_check_before_kick() {
    let mut t = T::new("");
    t.feed(vec![join("@u:x", "$j", None), Ev::Gap { room: ROOM.try_into().unwrap() }]).await;
    let reqs = t.lapse();
    let Some(Request::ScanRoom { id, .. }) = reqs.iter().find(|r| matches!(r, Request::ScanRoom { .. })) else {
        panic!("{reqs:?}")
    };
    assert!(reqs.iter().any(|r| matches!(r, Request::Verify { scan: true, .. })), "{reqs:?}");
    let Ev::Message(m) = text("@u:x", "$m", "hi") else { unreachable!() };
    t.e.on_result(scanned(*id, vec![m], &[]));
    assert!(t.pending("@u:x").is_none(), "the missed message counts");
    t.after(0);
    assert!(removes(&t.take()).is_empty());
}

/// A Verify still covers a user the room scan did not reach (an error, a timeout, its pages).
#[tokio::test]
async fn verify_covers_a_user_the_room_scan_did_not_reach() {
    let mut t = T::new("");
    t.feed(vec![join("@u:x", "$j", None), Ev::Gap { room: ROOM.try_into().unwrap() }]).await;
    t.after(0);
    let (id, _) = one_scan(t.take());
    let result = ActionResult::RoomScanned { room: room(), id, events: vec![], reached: vec![] };
    t.e.on_result(result);
    let reqs = t.lapse();
    let Some(Request::Verify { join, scan: true, .. }) = reqs.iter().find(|r| matches!(r, Request::Verify { .. }))
    else {
        panic!("{reqs:?}")
    };
    let Ev::Message(m) = text("@u:x", "$m", "hi") else { unreachable!() };
    t.e.on_result(verified(join.clone(), vec![m]));
    assert!(t.pending("@u:x").is_none(), "the missed message counts");
    assert!(removes(&t.take()).is_empty());
}

/// A gap that comes while a Verify is out keeps `needs_verify`: the scan may have missed
/// events, so the next Verify scans again. Without a gap it is cleared.
#[tokio::test]
async fn gap_during_verify_keeps_needs_verify() {
    for gap in [false, true] {
        let mut t = T::new("mode = \"code\"");
        t.feed(vec![join("@u:x", "$j", None), utd_msg("@u:x", "$enc")]).await;
        let reqs = t.lapse();
        assert!(reqs.iter().any(|r| matches!(r, Request::Verify { scan: false, .. })), "{reqs:?}");
        if gap {
            t.feed(vec![Ev::Gap { room: room() }]).await;
        }
        t.e.on_result(verified(t.jr("@u:x"), vec![]));
        assert_eq!(t.pending("@u:x").unwrap().needs_verify, gap, "gap {gap}");
    }
}

/// A gap while the deadline's Verify is out retries the Verify before a kick: the answer may
/// be in the gap.
#[tokio::test]
async fn gap_during_deadline_verify_retries_before_kicking() {
    for gap in [false, true] {
        let mut t = T::new("");
        t.feed(vec![join("@u:x", "$j", None), Ev::Gap { room: room() }]).await;
        t.after(0);
        let (id, _) = one_scan(t.take());
        t.e.on_result(ActionResult::RoomScanned { room: room(), id, events: vec![], reached: vec![] });
        let reqs = t.lapse();
        assert!(reqs.iter().any(|r| matches!(r, Request::Verify { scan: true, .. })), "{reqs:?}");
        if gap {
            t.feed(vec![Ev::Gap { room: room() }]).await;
        }
        t.e.on_result(verified(t.jr("@u:x"), vec![]));
        assert_eq!(removes(&t.take()).is_empty(), gap, "gap {gap}");
    }
}

/// In a raid every sync is limited: a second gap during the retried Verify kicks, and a read
/// error after the gap retry still gets its own retries.
#[tokio::test]
async fn gap_retries_the_deadline_verify_once() {
    for second_gap in [true, false] {
        let mut t = T::new("");
        t.feed(vec![join("@u:x", "$j", None), Ev::Gap { room: room() }]).await;
        t.after(0);
        let (id, _) = one_scan(t.take());
        t.e.on_result(ActionResult::RoomScanned { room: room(), id, events: vec![], reached: vec![] });
        t.lapse();
        t.feed(vec![Ev::Gap { room: room() }]).await;
        t.e.on_result(verified(t.jr("@u:x"), vec![]));
        assert!(removes(&t.take()).is_empty(), "first gap retries");
        let reqs = t.run(1_000_000);
        assert!(reqs.iter().any(|r| matches!(r, Request::Verify { .. })), "{reqs:?}");
        if second_gap {
            t.feed(vec![Ev::Gap { room: room() }]).await;
            t.e.on_result(verified(t.jr("@u:x"), vec![]));
            assert_eq!(removes(&t.take()), vec![("@u:x".into(), false)]);
        } else {
            let r = ActionResult::Verified {
                join: t.jr("@u:x"),
                events: vec![],
                scan_complete: false,
                scan_exhausted: false,
            };
            t.e.on_result(r);
            assert!(removes(&t.take()).is_empty(), "a read error still retries");
            assert!(t.pending("@u:x").is_some());
        }
    }
}

/// A room scan result for `room()` that reached `reached`.
fn scanned(id: u64, events: Vec<MessageEv>, reached: &[&str]) -> ActionResult {
    ActionResult::RoomScanned { room: room(), id, events, reached: reached.iter().map(|u| uid(u)).collect() }
}

/// After a gap, one room scan reads for every pending user: a found message passes one
/// user, and a reached join clears the other's history check.
#[tokio::test]
async fn gap_scans_the_room_once_for_all_users() {
    let mut t = T::new("");
    t.feed(vec![join("@a:x", "$ja", None), join("@b:x", "$jb", None), Ev::Gap { room: room() }]).await;
    t.after(0);
    let scans: Vec<_> = t.take().into_iter().filter(|r| matches!(r, Request::ScanRoom { .. })).collect();
    let [Request::ScanRoom { id, users, .. }] = scans.as_slice() else { panic!("{scans:?}") };
    assert_eq!(users.len(), 2);
    let Ev::Message(m) = text("@a:x", "$m", "hi") else { unreachable!() };
    t.e.on_result(scanned(*id, vec![m], &["@b:x"]));
    assert!(t.pending("@a:x").is_none(), "the missed message counts");
    assert!(!t.pending("@b:x").unwrap().needs_verify);
    let reqs = t.lapse();
    assert!(!reqs.iter().any(|r| matches!(r, Request::Verify { .. } | Request::ScanRoom { .. })), "{reqs:?}");
    assert_eq!(removes(&reqs), vec![("@b:x".into(), false)]);
}

/// A gap while a room scan is out: its result still counts messages, but the users keep
/// their history check, and a stale result is dropped.
#[tokio::test]
async fn room_scan_before_a_new_gap_keeps_the_check() {
    let mut t = T::new("");
    t.feed(vec![join("@b:x", "$jb", None), Ev::Gap { room: room() }]).await;
    t.after(0);
    let Some(Request::ScanRoom { id, .. }) = t.take().into_iter().find(|r| matches!(r, Request::ScanRoom { .. }))
    else {
        panic!()
    };
    t.feed(vec![Ev::Gap { room: room() }]).await;
    t.e.on_result(scanned(id + 7, vec![], &["@b:x"]));
    t.e.on_result(scanned(id, vec![], &["@b:x"]));
    assert!(t.pending("@b:x").unwrap().needs_verify);
    t.after(0);
    assert!(!t.take().iter().any(|r| matches!(r, Request::ScanRoom { .. })), "ROOM_SCAN_EVERY between scans");
    assert!(!t.e.scan_check && t.e.scan_due.is_some(), "the pause skips the entry walk until scan_due");
    t.e.rooms.get_mut(&room()).unwrap().scan_after = Some(Instant::now());
    t.e.scan_due = Some(Instant::now());
    t.after(0);
    assert!(t.take().iter().any(|r| matches!(r, Request::ScanRoom { .. })), "the new gap gets its own scan");
}

/// A raid limits every sync: each gap must not start a scan as soon as the last ends.
#[tokio::test]
async fn gaps_in_a_row_start_one_room_scan_per_pause() {
    let mut t = T::new("");
    t.feed(vec![join("@b:x", "$jb", None), Ev::Gap { room: room() }]).await;
    t.after(0);
    let mut sent = 0;
    for _ in 0..5 {
        for r in t.take() {
            if let Request::ScanRoom { id, .. } = r {
                sent += 1;
                t.feed(vec![Ev::Gap { room: room() }]).await;
                t.e.on_result(scanned(id, vec![], &[]));
            }
        }
        t.after(0);
    }
    assert_eq!(sent, 1);
}

/// A `RoomState` made again (the bot lost and rejoined the room) gets new gap numbers, so
/// an entry scanned before does not count as scanned.
#[tokio::test]
async fn a_new_room_state_does_not_reuse_gap_numbers() {
    let mut t = T::new("");
    t.feed(vec![join("@b:x", "$jb", None), Ev::Gap { room: room() }]).await;
    let before = t.e.rooms[&room()].gap_seq;
    t.e.rooms.get_mut(&room()).unwrap().gap_seq = 0;
    t.e.bump_gap(&room());
    assert!(t.e.rooms[&room()].gap_seq > before);
}

/// A gap in another room (a DM, the log room, a busy room) neither voids this room's scan
/// nor starts it again.
#[tokio::test]
async fn a_gap_elsewhere_keeps_the_room_scan() {
    let mut t = T::new("");
    t.feed(vec![join("@b:x", "$jb", None), Ev::Gap { room: room() }]).await;
    t.after(0);
    let Some(Request::ScanRoom { id, .. }) = t.take().into_iter().find(|r| matches!(r, Request::ScanRoom { .. }))
    else {
        panic!()
    };
    let other: OwnedRoomId = "!busy:x".try_into().unwrap();
    for _ in 0..3 {
        t.feed(vec![Ev::Gap { room: other.clone() }]).await;
    }
    t.e.on_result(scanned(id, vec![], &["@b:x"]));
    assert!(!t.pending("@b:x").unwrap().needs_verify);
    t.after(0);
    assert!(!t.take().iter().any(|r| matches!(r, Request::ScanRoom { .. })), "no scan again");
}

fn scan_requests(reqs: Vec<Request>) -> Vec<(u64, Vec<(OwnedUserId, OwnedEventId)>)> {
    reqs.into_iter()
        .filter_map(|r| match r {
            Request::ScanRoom { id, users, .. } => Some((id, users)),
            _ => None,
        })
        .collect()
}

/// The one room scan among `reqs`: its id and users with their stop events.
fn one_scan(reqs: Vec<Request>) -> (u64, Vec<(OwnedUserId, OwnedEventId)>) {
    let mut scans = scan_requests(reqs);
    assert_eq!(scans.len(), 1, "{scans:?}");
    scans.remove(0)
}

/// Lets the room's next scan start at once instead of after `ROOM_SCAN_EVERY`.
fn end_scan_pause(t: &mut T) {
    t.e.rooms.get_mut(&room()).unwrap().scan_after = Some(Instant::now());
    t.e.scan_due = Some(Instant::now());
}

/// A raid keeps the syncs limited: a gap during each scan must not discard what it found,
/// and a scan that no gap interrupts clears the check.
#[tokio::test]
async fn gaps_during_room_scans_keep_found_messages() {
    let mut t = T::new("mode = \"count\"\ncount = 3");
    t.feed(vec![join("@b:x", "$jb", None), Ev::Gap { room: room() }]).await;
    t.after(0);
    let b = uid("@b:x");
    for (round, found) in [(1, "$m1"), (2, "$m2")] {
        let (id, users) = one_scan(t.take());
        assert_eq!(users, [(b.clone(), eid("$jb"))], "round {round}");
        t.feed(vec![Ev::Gap { room: room() }]).await;
        let Ev::Message(m) = text("@b:x", found, "hi") else { unreachable!() };
        t.e.on_result(scanned(id, vec![m], &["@b:x"]));
        let p = t.pending("@b:x").unwrap();
        assert_eq!(p.msg_count, round, "the found message counts although a gap came");
        assert!(p.needs_verify, "the gap keeps the check");
        end_scan_pause(&mut t);
        t.after(0);
    }
    let (id, _) = one_scan(t.take());
    t.e.on_result(scanned(id, vec![], &["@b:x"]));
    let p = t.pending("@b:x").unwrap();
    assert!(!p.needs_verify, "a scan no gap interrupted clears the check");
    assert_eq!(p.msg_count, 2);
}

/// A user the scan did not reach (an error, a timeout, its pages) is not put in another room
/// scan: its own Verify takes over at the deadline.
#[tokio::test]
async fn unreached_users_are_not_scanned_again() {
    let mut t = T::new("");
    t.feed(vec![join("@b:x", "$jb", None), join("@c:x", "$jc", None), Ev::Gap { room: room() }]).await;
    t.after(0);
    let (id, users) = one_scan(t.take());
    assert_eq!(users.len(), 2);
    t.e.on_result(scanned(id, vec![], &["@b:x"]));
    assert!(!t.pending("@b:x").unwrap().needs_verify);
    end_scan_pause(&mut t);
    t.after(0);
    assert!(scan_requests(t.take()).is_empty(), "the same pages would be read again");
    let reqs = t.lapse();
    let verifies: Vec<_> = reqs
        .iter()
        .filter_map(|r| match r {
            Request::Verify { join, scan: true, .. } => Some(join.user.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(verifies, [uid("@c:x")], "{reqs:?}");
}

/// An entry due while a room scan runs sends its own Verify; the scan's answer, if it comes
/// first, clears the check and the entry goes to removal.
#[tokio::test]
async fn a_due_entry_sends_its_own_verify_while_a_room_scan_runs() {
    let mut t = T::new("");
    t.feed(vec![join("@a:x", "$ja", None), join("@b:x", "$jb", None), Ev::Gap { room: room() }]).await;
    t.after(0);
    let (id, _) = one_scan(t.take());
    let reqs = t.lapse();
    let verifies = reqs.iter().filter(|r| matches!(r, Request::Verify { scan: true, .. })).count();
    assert_eq!((verifies, removes(&reqs).len()), (2, 0), "{reqs:?}");
    t.e.on_result(scanned(id, vec![], &["@a:x"]));
    assert!(!t.pending("@a:x").unwrap().needs_verify);
    assert!(t.pending("@b:x").unwrap().needs_verify);
}

/// The scan reads for the users whose deadlines come first, not the oldest joins.
#[tokio::test]
async fn room_scan_takes_the_earliest_deadlines() {
    let mut t = T::new("");
    set_cap(&mut t, 100);
    let evs: Vec<Ev> =
        (0..ROOM_SCAN_USERS + 2).map(|i| join(&format!("@u{i:02}:x"), &format!("$j{i}"), None)).collect();
    t.feed(evs).await;
    let base = t.pending("@u00:x").unwrap().deadline;
    t.e.reschedule(&T::key("@u00:x"), base + 10_000_000);
    t.e.reschedule(&T::key(&format!("@u{:02}:x", ROOM_SCAN_USERS + 1)), base - 5_000);
    t.feed(vec![Ev::Gap { room: room() }]).await;
    t.after(0);
    let (_, users) = one_scan(t.take());
    assert_eq!(users.len(), ROOM_SCAN_USERS);
    let names: Vec<String> = users.iter().map(|(u, _)| u.to_string()).collect();
    assert!(names.contains(&format!("@u{:02}:x", ROOM_SCAN_USERS + 1)), "earliest deadline, joined last");
    assert!(!names.contains(&"@u00:x".to_owned()), "latest deadline, joined first");
}

/// Rows loaded for a room that came back need a history check, so a scan starts without a gap.
#[tokio::test]
async fn rows_of_a_returning_room_start_a_room_scan() {
    let mut t = T::joined("").await;
    let mut none = config("");
    none.rooms.clear();
    t.e.reload_config(none).await.unwrap();
    t.take();
    t.e.scan_check = false;
    t.e.reload_config(config("")).await.unwrap();
    assert!(t.e.scan_check, "the loaded row needs a check");
    t.after(0);
    assert_eq!(scan_requests(t.take()).len(), 1);
}

/// `next_wake` includes the end of a room scan's pause, so a limited-sync raid with no other
/// event still gets its next scan.
#[tokio::test]
async fn next_wake_includes_the_room_scan_pause() {
    let mut t = T::new("");
    t.e.scan_due = Some(Instant::now() + Duration::from_secs(3));
    let wake = t.e.next_wake();
    assert!(wake <= Duration::from_secs(3), "{wake:?}");
}

/// Long user IDs split a room scan so its sender filter stays under `ROOM_SCAN_ID_BYTES`.
#[tokio::test]
async fn long_user_ids_split_the_room_scan() {
    let mut t = T::new("");
    set_cap(&mut t, 100);
    let users: Vec<String> = (0..20).map(|i| format!("@{}{i:02}:x", "a".repeat(240))).collect();
    let mut evs: Vec<Ev> = users.iter().enumerate().map(|(i, u)| join(u, &format!("$j{i}"), None)).collect();
    evs.push(Ev::Gap { room: room() });
    t.feed(evs).await;
    t.after(0);
    let scans: Vec<_> = t.take().into_iter().filter(|r| matches!(r, Request::ScanRoom { .. })).collect();
    let [Request::ScanRoom { users, .. }] = scans.as_slice() else { panic!("{scans:?}") };
    assert_eq!(users.len(), ROOM_SCAN_ID_BYTES / 247, "one scan at a time, within the byte budget");
}

#[tokio::test]
async fn incomplete_history_scan_retries_before_kicking() {
    let mut t = T::new("");
    t.feed(vec![join("@u:x", "$j", None), Ev::Gap { room: ROOM.try_into().unwrap() }]).await;
    t.after(61_000);
    let join = t.jr("@u:x");
    t.take();
    t.e.on_result(ActionResult::Verified {
        join: join.clone(),
        events: vec![],
        scan_complete: false,
        scan_exhausted: false,
    });
    assert!(removes(&t.take()).is_empty());
    assert_eq!(t.e.entries[&T::key("@u:x")].phase, Phase::Idle);
}

#[tokio::test]
async fn ban_without_power_falls_back_to_kick_and_transient_retries() {
    let mut t = T::joined("ban_after = 1").await;
    t.after(61_000);
    let join = t.jr("@u:x");
    assert_eq!(removes(&t.take()), vec![("@u:x".into(), true)]);
    t.e.on_result(ActionResult::NoPower { join: join.clone(), banning: true });
    assert_eq!(removes(&t.take()), vec![("@u:x".into(), false)]);
    assert!(t.e.entries[&T::key("@u:x")].p.extra.cannot_ban);
    let join = t.jr("@u:x");
    t.e.on_result(ActionResult::RemoveFailed { join, failure: Failure::Transient { why: "429".into(), sent: true } });
    let e = &t.e.entries[&T::key("@u:x")];
    assert_eq!(e.phase, Phase::Idle);
    assert!(e.p.deadline >= now_ms() + 29_000);
    assert_eq!(removes(&t.lapse()), vec![("@u:x".into(), false)]);
}

#[tokio::test]
async fn rate_limited_removal_follows_retry_after_and_gives_up_after_an_hour() {
    let mut t = T::joined("").await;
    assert_eq!(removes(&t.lapse()), vec![("@u:x".into(), false)]);
    // Far more 429s than MAX_REMOVE_FAILURES: none of them count.
    for _ in 0..MAX_REMOVE_FAILURES * 3 {
        let before = now_ms();
        t.e.on_result(ActionResult::RemoveFailed {
            join: t.jr("@u:x"),
            failure: Failure::RateLimited { retry_after_ms: Some(5_000) },
        });
        let e = &t.e.entries[&T::key("@u:x")];
        assert_eq!((e.phase, e.p.extra.remove_failures), (Phase::Idle, 0));
        assert!(
            e.p.deadline >= before + 5_000 && e.p.deadline < now_ms() + 6_000,
            "server delay, plus under 1 s jitter"
        );
        t.after(7_000);
        assert_eq!(removes(&t.take()), vec![("@u:x".into(), false)], "retried");
    }
    // A plain transient failure in between still counts, and does not reset the 429 clock.
    let since = t.e.entries[&T::key("@u:x")].limited_since;
    let join = t.jr("@u:x");
    t.e.on_result(ActionResult::RemoveFailed {
        join: join.clone(),
        failure: Failure::Transient { why: "HTTP 502".into(), sent: true },
    });
    let e = &t.e.entries[&T::key("@u:x")];
    assert_eq!((e.p.extra.remove_failures, e.limited_since), (1, since));
    assert!(e.p.deadline >= now_ms() + 29_000);
    t.after(31_000);
    assert_eq!(removes(&t.take()).len(), 1);
    // After an hour of 429s it gives up.
    t.e.entries.get_mut(&T::key("@u:x")).unwrap().limited_since = now_ms() - ms(MAX_RATE_LIMITED);
    let join = t.jr("@u:x");
    t.e.on_result(ActionResult::RemoveFailed { join, failure: Failure::RateLimited { retry_after_ms: None } });
    assert!(t.pending("@u:x").is_none(), "dropped");
    t.after(120_000);
    assert!(removes(&t.take()).is_empty());
}

#[tokio::test]
async fn overflow_removes_without_challenge() {
    let mut t = T::new("");
    let joins: Vec<Ev> = (0..4).map(|i| join(&format!("@u{i}:x"), &format!("$j{i}"), None)).collect();
    t.feed(joins).await;
    t.after(1);
    let reqs = t.take();
    assert_eq!(removes(&reqs), vec![("@u3:x".into(), false)]);
    let Some(Request::Challenge { users, .. }) = reqs.iter().find(|r| matches!(r, Request::Challenge { .. })) else {
        panic!("{reqs:?}")
    };
    assert_eq!(users.len(), 3, "one batched notice for three joiners");
}

#[tokio::test]
async fn commands_auth_and_settings() {
    let mut t = T::new("");
    // Moderator check fails (no client in tests means power 0): silent.
    t.feed(vec![text("@rando:x", "$c1", ".hallpass set timeout 5m")]).await;
    assert!(t.take().is_empty());
    // Admin from the control room, room given explicitly.
    t.feed(vec![text_in("!control:x", ADMIN, "$c2", ".hallpass set !room:x timeout 5m")]).await;
    let reqs = t.take();
    assert!(matches!(&reqs[..], [Request::Notice { body, .. }] if body.starts_with("timeout = 5m *")), "{reqs:?}");
    assert_eq!(t.e.policy(&room()).timeout, Duration::from_secs(300));
    // Invalid values are refused and nothing changes.
    t.feed(vec![text_in("!control:x", ADMIN, "$c3", ".hallpass set !room:x timeout 1s")]).await;
    assert!(matches!(&t.take()[..], [Request::Notice { body, .. }] if body.contains("between")));
    assert_eq!(t.e.policy(&room()).timeout, Duration::from_secs(300));
    assert_eq!(t.e.store.stats(Some(&room())).unwrap().get("settings_changed"), Some(&1), "only the saved set counts");
    // With one watched room, control-room commands default to it; unknown rooms are reported.
    t.feed(vec![text_in("!control:x", ADMIN, "$c4", ".hallpass pending")]).await;
    assert!(matches!(&t.take()[..], [Request::Notice { body, .. }] if body == "nobody is pending"));
    t.feed(vec![text_in("!control:x", ADMIN, "$c5", ".hallpass pending !other:x")]).await;
    assert!(matches!(&t.take()[..], [Request::Notice { body, .. }] if body.contains("not watched")));
    // Overrides survive a restart (they are in the store).
    let layer = t.e.store.overrides(&room()).unwrap().unwrap();
    assert_eq!(layer.timeout, Some(Duration::from_secs(300)));
}

#[tokio::test]
async fn pass_and_exempt_commands() {
    let mut t = T::new("");
    t.feed(vec![join("@u:x", "$j", None), join("@v:x", "$k", None)]).await;
    t.take();
    t.feed(vec![text(ADMIN, "$c1", ".hallpass pass @u:x"), text(ADMIN, "$c2", ".hallpass exempt @v:x")]).await;
    assert!(t.pending("@u:x").is_none());
    assert!(t.pending("@v:x").is_none());
    t.feed(vec![leave("@v:x", "$l"), join("@v:x", "$k2", Some(Membership::Leave))]).await;
    assert!(t.pending("@v:x").is_none(), "manual exemption sticks");
}

#[tokio::test]
async fn invites_only_from_admins_to_known_rooms() {
    let mut t = T::new("");
    t.feed(vec![
        Ev::Invited { room: ROOM.try_into().unwrap(), inviter: Some(ADMIN.try_into().unwrap()), direct: false },
        Ev::Invited { room: ROOM.try_into().unwrap(), inviter: Some("@rando:x".try_into().unwrap()), direct: false },
        Ev::Invited {
            room: "!elsewhere:x".try_into().unwrap(),
            inviter: Some(ADMIN.try_into().unwrap()),
            direct: false,
        },
    ])
    .await;
    let accepts: Vec<bool> = t
        .take()
        .iter()
        .filter_map(|r| if let Request::Invite { accept, .. } = r { Some(*accept) } else { None })
        .collect();
    assert_eq!(accepts, vec![true, false, false]);
}

/// An admin's direct chat is accepted where DM commands work: not with `admin_room_only`
/// and a control room. Nobody else's is.
#[tokio::test]
async fn admin_dm_invites_follow_admin_room_only() {
    let mut t = T::new("");
    let dm = |who: &str| Ev::Invited { room: "!dm:x".try_into().unwrap(), inviter: Some(uid(who)), direct: true };
    t.feed(vec![dm(ADMIN), dm("@rando:x")]).await;
    let accepts = |t: &mut T| -> Vec<bool> {
        t.take()
            .iter()
            .filter_map(|r| if let Request::Invite { accept, .. } = r { Some(*accept) } else { None })
            .collect()
    };
    assert_eq!(accepts(&mut t), vec![true, false]);
    Arc::make_mut(&mut t.e.cfg).bot.admin_room_only = true;
    t.feed(vec![dm(ADMIN)]).await;
    assert_eq!(accepts(&mut t), vec![false]);
}

/// A refused invite reaches the log room once per room per hour, and at most
/// `MAX_INVITE_LOGS` rooms do; every invite is still answered.
#[tokio::test]
async fn refused_invites_are_logged_once_per_room() {
    let (mut e, rec, audit) = logged();
    let invite =
        |r: String| Ev::Invited { room: r.as_str().try_into().unwrap(), inviter: Some(uid("@rando:x")), direct: false };
    let mut evs: Vec<Ev> = (0..3).map(|_| invite("!spam:x".to_owned())).collect();
    evs.extend((0..MAX_INVITE_LOGS + 5).map(|i| invite(format!("!r{i}:x"))));
    e.on_batch(synced(evs, false, "tok")).await;
    audit.flush().await;
    let reqs = std::mem::take(&mut *rec.lock().unwrap());
    let answers = reqs.iter().filter(|r| matches!(r, Request::Invite { accept: false, .. })).count();
    assert_eq!(answers, MAX_INVITE_LOGS + 8);
    let lines: usize = reqs
        .iter()
        .filter_map(|r| match r {
            Request::Notice { room, body, .. } if room.as_str() == "!log:x" => Some(body.matches("invite").count()),
            _ => None,
        })
        .sum();
    assert_eq!(lines, MAX_INVITE_LOGS, "{reqs:?}");
}

/// Refusals of invites from a bot admin have their own `MAX_ADMIN_INVITE_LOGS` log lines an hour,
/// so a flood from strangers that used up `MAX_INVITE_LOGS` does not hide them.
#[tokio::test]
async fn admin_invite_refusals_keep_their_own_log_cap() {
    let (mut e, rec, audit) = logged();
    let invite = |r: String, who: &str| Ev::Invited {
        room: r.as_str().try_into().unwrap(),
        inviter: Some(uid(who)),
        direct: false,
    };
    let mut evs: Vec<Ev> = (0..MAX_INVITE_LOGS + 5).map(|i| invite(format!("!r{i}:x"), "@rando:x")).collect();
    evs.extend((0..MAX_ADMIN_INVITE_LOGS + 3).map(|i| invite(format!("!a{i}:x"), ADMIN)));
    e.on_batch(synced(evs, false, "tok")).await;
    audit.flush().await;
    let reqs = std::mem::take(&mut *rec.lock().unwrap());
    let lines = |prefix: &str| -> usize {
        reqs.iter()
            .filter_map(|r| match r {
                Request::Notice { room, body, .. } if room.as_str() == "!log:x" => Some(body.matches(prefix).count()),
                _ => None,
            })
            .sum()
    };
    assert_eq!(lines("!a"), MAX_ADMIN_INVITE_LOGS, "{reqs:?}");
    assert_eq!(lines("!r"), MAX_INVITE_LOGS);
}

#[tokio::test]
async fn pending_survives_restart_with_grace() {
    let dir = TempDir::new("engine");
    let store_path = &dir.db();
    {
        let (actions, _rec) = Actions::recording(BOT.try_into().unwrap());
        let (_tx, rx) = mpsc::channel(1024);
        let mut e =
            Engine::new(Arc::new(config("")), Store::open(store_path).unwrap(), actions, Audit::noop(), rx).unwrap();
        e.on_batch(synced(vec![join("@u:x", "$j", None)], false, "tok")).await;
        let key = T::key("@u:x");
        // Pretend the deadline passed while we were down.
        e.reschedule(&key, 1);
    }
    let e = engine_on(Store::open(store_path).unwrap());
    let p = &e.entries[&T::key("@u:x")].p;
    assert!(p.deadline > now_ms() + 60_000, "restart grace applied");
    assert_eq!(e.sync_token().as_deref(), Some("tok"));
}

/// A restart loop must not defer an overdue kick for ever: the grace is granted once, and
/// a new deadline (reschedule) earns it again.
#[tokio::test]
async fn restart_grace_is_granted_once_per_entry() {
    let dir = TempDir::new("grace-once");
    let key = T::key("@u:x");
    let overdue = |t: &mut T| {
        let mut p = t.pending("@u:x").unwrap().clone();
        p.deadline = 1;
        t.e.store.upsert_pending(&p).unwrap();
    };
    {
        let mut t = T::on(&dir.db(), "");
        t.feed(vec![join("@u:x", "$j", None)]).await;
        t.e.reschedule(&key, 1);
    }
    {
        let mut t = T::on(&dir.db(), "");
        let p = t.pending("@u:x").unwrap();
        assert!(p.extra.grace_given && p.deadline > now_ms() + 60_000, "first restart: grace");
        overdue(&mut t);
    }
    {
        let mut t = T::on(&dir.db(), "");
        assert_eq!(t.pending("@u:x").unwrap().deadline, 1, "second restart: no new grace");
        t.after(1);
        let reqs = t.take();
        let history = |r: &Request| matches!(r, Request::Verify { .. } | Request::ScanRoom { .. });
        assert!(reqs.iter().any(history), "overdue: history first, {reqs:?}");
    }
    {
        let mut t = T::on(&dir.db(), "");
        t.e.reschedule(&key, 1);
        assert!(t.pending("@u:x").unwrap().extra.grace_given, "the same deadline keeps the mark");
        t.e.reschedule(&key, 2);
        assert!(!t.pending("@u:x").unwrap().extra.grace_given, "a new deadline clears the mark");
    }
    let t = T::on(&dir.db(), "");
    assert!(t.pending("@u:x").unwrap().deadline > now_ms() + 60_000, "and earns the grace again");
}

/// Leaving and rejoining keeps the deadline, so it must not hand out the restart grace again.
#[tokio::test]
async fn rejoin_with_the_same_deadline_keeps_the_grace_mark() {
    let mut t = T::joined("").await;
    t.e.entries.get_mut(&T::key("@u:x")).unwrap().p.extra.grace_given = true;
    let deadline = t.pending("@u:x").unwrap().deadline;
    t.feed(vec![leave("@u:x", "$l"), join("@u:x", "$j2", Some(Membership::Leave))]).await;
    let p = t.pending("@u:x").unwrap();
    assert_eq!(p.deadline, deadline);
    assert!(p.extra.grace_given);
}

/// A restart re-queues missed notices for normal joiners only, not raid overflow.
#[tokio::test]
async fn restart_does_not_notify_overflow() {
    let dir = TempDir::new("requeue");
    let store_path = &dir.db();
    {
        let (actions, _rec) = Actions::recording(BOT.try_into().unwrap());
        let (_tx, rx) = mpsc::channel(1024);
        let mut e =
            Engine::new(Arc::new(config("")), Store::open(store_path).unwrap(), actions, Audit::noop(), rx).unwrap();
        let joins = (0..4).map(|i| join(&format!("@u{i}:x"), &format!("$j{i}"), None)).collect();
        e.on_batch(synced(joins, false, "tok")).await;
        assert!(e.entries[&T::key("@u3:x")].p.extra.overflow);
    }
    let e = engine_on(Store::open(store_path).unwrap());
    let queued = &e.rooms[&room()].queue.as_ref().unwrap().waiting;
    assert_eq!(queued.len(), 3);
    assert!(!queued.contains(&uid("@u3:x")));
    assert!(e.overflowing(&room()), "the raid episode resumes");
}

#[tokio::test]
async fn invite_by_ordinary_member_is_not_exempt() {
    let mut t = T::new("");
    let Ev::Member(mut m) = join("@u:x", "$j", Some(Membership::Invite)) else { unreachable!() };
    m.prev_sender = Some(uid("@member:x"));
    t.feed(vec![Ev::Member(m)]).await;
    assert!(t.pending("@u:x").is_some());
}

#[tokio::test]
async fn tombstones_do_not_fill_the_raid_cap() {
    let mut t = T::new("");
    for i in 0..3 {
        t.feed(vec![join(&format!("@a{i}:x"), &format!("$j{i}"), None), leave(&format!("@a{i}:x"), &format!("$l{i}"))])
            .await;
    }
    t.feed(vec![join("@real:x", "$r", None)]).await;
    let p = t.pending("@real:x").unwrap();
    assert!(!p.extra.overflow);
    assert!(p.deadline > now_ms() + 50_000);
}

#[tokio::test]
async fn overflow_removals_never_ban() {
    let mut t = T::new("ban_after = 1");
    let joins: Vec<Ev> = (0..4).map(|i| join(&format!("@u{i}:x"), &format!("$j{i}"), None)).collect();
    t.feed(joins).await;
    t.after(1);
    assert_eq!(removes(&t.take()), vec![("@u3:x".into(), false)]);
    let r = removed_result(&t, "@u3:x", false);
    t.e.on_result(r);
    assert_eq!(t.e.store.kicks_since(&room(), &uid("@u3:x"), 0).unwrap(), 0);
}

#[tokio::test]
async fn answer_during_removal_cancels_it() {
    let mut t = T::joined("").await;
    assert_eq!(removes(&t.lapse()).len(), 1);
    let cancel = t.e.entries[&T::key("@u:x")].cancel.clone();
    t.feed(vec![text("@u:x", "$late", "sorry, here")]).await;
    assert!(t.pending("@u:x").is_none());
    assert!(cancel.load(Ordering::SeqCst), "the waiting removal is cancelled");
}

#[tokio::test]
async fn rejoin_during_a_history_scan_restarts_the_check() {
    let mut t = T::new("");
    t.feed(vec![join("@u:x", "$j", None), Ev::Gap { room: room() }]).await;
    t.after(61_000);
    assert_eq!(t.e.entries[&T::key("@u:x")].phase, Phase::Verifying);
    t.feed(vec![join("@u:x", "$j2", Some(Membership::Leave))]).await;
    let e = &t.e.entries[&T::key("@u:x")];
    assert_eq!(e.phase, Phase::Idle);
    assert!(e.p.needs_verify);
}

#[tokio::test]
async fn rejoin_soon_keeps_the_notice_and_cross_room_commands_are_refused() {
    let mut t = T::new("mode = \"code\"");
    t.feed(vec![join("@u:x", "$j", None)]).await;
    t.after(0);
    t.e.on_result(sent(&t, &["@u:x"], Some("$chal")));
    t.take();
    t.feed(vec![leave("@u:x", "$l"), join("@u:x", "$j2", Some(Membership::Leave))]).await;
    let reqs = t.run(0);
    assert!(!reqs.iter().any(|r| matches!(r, Request::Redact { .. } | Request::Challenge { .. })), "{reqs:?}");
    assert_eq!(t.pending("@u:x").unwrap().challenge_event_id.as_ref().map(|e| e.as_str()), Some("$chal"));

    t.feed(vec![text(ADMIN, "$c", ".hallpass pending !other:x")]).await;
    assert!(matches!(&t.take()[..], [Request::Notice { body, .. }] if body.contains("not watched")));
}

/// Batches already queued are all handled before deadlines fire, so a queued
/// answer beats a deadline that passed while the engine was busy.
#[tokio::test]
async fn queued_answer_beats_the_deadline() {
    let mut t = T::joined("").await;
    t.take();
    t.e.reschedule(&T::key("@u:x"), now_ms() - 1);
    let rec = t.rec.clone();
    let (stx, srx) = mpsc::channel(64);
    stx.send(synced(vec![], false, "t1")).await.unwrap();
    stx.send(synced(vec![text("@u:x", "$ans", "hi")], false, "t2")).await.unwrap();
    let (sdtx, sdrx) = watch::channel(false);
    let (_rtx, rrx) = mpsc::channel(1);
    let stop = async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        sdtx.send(true).unwrap();
    };
    let (stopped, ()) = tokio::join!(t.e.run(srx, sdrx, rrx), stop);
    stopped.unwrap();
    let reqs = std::mem::take(&mut *rec.lock().unwrap());
    assert!(removes(&reqs).is_empty(), "{reqs:?}");
}

/// A sync whose request was sent before the deadline does not make it fire,
/// even if it is handled after it.
#[tokio::test]
async fn deadline_waits_for_a_sync_sent_after_it() {
    let mut t = T::joined("").await;
    t.take();
    let deadline = now_ms() + 1_000;
    t.e.reschedule(&T::key("@u:x"), deadline);
    let mut s = synced(vec![], false, "t");
    s.started_at = deadline - 1;
    t.e.on_batch(s).await;
    t.e.tick(deadline + 5_000);
    assert!(removes(&t.take()).is_empty());
    let mut s = synced(vec![], false, "t2");
    s.started_at = deadline + 1;
    t.e.on_batch(s).await;
    t.e.tick(deadline + 5_000);
    assert_eq!(removes(&t.take()), vec![("@u:x".into(), false)]);
}

/// The phrase a pending user was shown still passes after a moderator
/// changes it, and after the room leaves phrase mode.
#[tokio::test]
async fn phrase_changes_do_not_fail_pending_users() {
    let mut t = T::new("mode = \"phrase\"\nphrase = \"old words\"\nmax_attempts = 1");
    t.feed(vec![join("@u:x", "$j", None), join("@v:x", "$k", None)]).await;
    t.feed(vec![text(ADMIN, "$c", ".hallpass set phrase new words")]).await;
    let reqs = t.take();
    assert!(reqs.iter().any(|r| matches!(r, Request::Notice { body, .. } if body.contains("2 pending"))), "{reqs:?}");
    t.feed(vec![text("@u:x", "$a", "old words"), text("@v:x", "$b", "new words")]).await;
    assert!(t.pending("@u:x").is_none());
    assert!(t.pending("@v:x").is_none());

    let mut t = T::new("mode = \"phrase\"\nphrase = \"hello there\"");
    t.feed(vec![join("@u:x", "$j", None)]).await;
    t.feed(vec![text(ADMIN, "$c1", ".hallpass set mode any")]).await;
    t.feed(vec![text("@u:x", "$a", "hello there")]).await;
    assert!(t.pending("@u:x").is_none());
}

/// A failed read at join time fails open and shows in the status line.
#[tokio::test]
async fn database_read_errors_fail_open() {
    let mut t = T::new("");
    t.e.store.exec("DROP TABLE exempt");
    t.feed(vec![join("@v:x", "$j", None)]).await;
    assert!(t.pending("@v:x").is_none(), "a read error lets the joiner in");
    t.feed(vec![text(ADMIN, "$c2", ".hallpass status")]).await;
    assert!(t.take().iter().any(|r| matches!(r, Request::Notice { body, .. } if body.contains("DATABASE ERRORS"))));
}

/// Database read errors reach the log room once, then at most every `DB_REPORT_EVERY`.
#[tokio::test]
async fn database_errors_reach_the_log_room() {
    let (mut e, rec, audit) = logged();
    e.report_db_errors();
    e.store.exec("DROP TABLE exempt");
    e.on_batch(synced(vec![join("@u:x", "$j", None)], false, "tok")).await;
    e.report_db_errors();
    e.on_batch(synced(vec![join("@v:x", "$k", None)], false, "tok2")).await;
    e.report_db_errors();
    audit.flush().await;
    let reqs = std::mem::take(&mut *rec.lock().unwrap());
    let reports: Vec<_> = reqs
        .iter()
        .filter(|r| matches!(r, Request::Notice { room, body, .. } if room.as_str() == "!log:x" && body.contains("database error")))
        .collect();
    assert_eq!(reports.len(), 1, "{reqs:?}");
}

/// An initial sync with a saved sync token means the SDK store was reset: joins made while
/// the bot was down are missing, and the log room is told. A first-ever sync says nothing.
#[tokio::test]
async fn a_fresh_sync_with_saved_state_reaches_the_log_room() {
    let (mut e, rec, audit) = logged();
    let fresh_lines = |rec: &Arc<Mutex<Vec<Request>>>| {
        rec.lock()
            .unwrap()
            .iter()
            .filter(|r| matches!(r, Request::Notice { room, body, .. } if room.as_str() == "!log:x" && body.contains("fresh sync")))
            .count()
    };
    e.on_batch(synced(vec![], true, "t1")).await;
    audit.flush().await;
    assert_eq!(fresh_lines(&rec), 0, "the first sync ever");
    e.on_batch(synced(vec![], false, "t2")).await;
    audit.flush().await;
    assert_eq!(fresh_lines(&rec), 0, "a normal sync");
    e.on_batch(synced(vec![], true, "t3")).await;
    audit.flush().await;
    assert_eq!(fresh_lines(&rec), 1, "initial sync with a saved token");
}

#[tokio::test]
async fn invite_only_room_with_exempt_invited_warns_once() {
    let (mut e, rec, audit) = logged();
    e.test.powers.insert(uid(ADMIN), 100);
    let warnings = |rec: &Arc<Mutex<Vec<Request>>>| {
        rec.lock()
            .unwrap()
            .iter()
            .filter(|r| matches!(r, Request::Notice { room, body, .. } if room.as_str() == "!log:x" && body.contains("invite-only room")))
            .count()
    };
    let rules = |e: &mut Engine, rule: JoinRule| {
        e.test.join_rules.insert(room(), rule);
    };
    let ev = || Ev::JoinRules { room: room() };
    rules(&mut e, JoinRule::Public);
    e.on_batch(synced(vec![ev()], false, "t1")).await;
    rules(&mut e, JoinRule::Invite);
    e.on_batch(synced(vec![ev(), ev()], false, "t2")).await;
    audit.flush().await;
    assert_eq!(warnings(&rec), 1, "once, not per event");
    // Turning exempt_invited off clears it; turning it back on warns again.
    e.on_batch(synced(
        vec![text_in("!control:x", ADMIN, "$c1", ".hallpass set !room:x exempt_invited off")],
        false,
        "t3",
    ))
    .await;
    e.on_batch(synced(vec![ev()], false, "t4")).await;
    audit.flush().await;
    assert_eq!(warnings(&rec), 1);
    e.on_batch(synced(
        vec![text_in("!control:x", ADMIN, "$c2", ".hallpass set !room:x exempt_invited on")],
        false,
        "t5",
    ))
    .await;
    audit.flush().await;
    assert_eq!(warnings(&rec), 2);
    // Unwatched rooms are ignored.
    e.test.join_rules.insert("!other:x".try_into().unwrap(), JoinRule::Invite);
    e.on_batch(synced(vec![Ev::JoinRules { room: "!other:x".try_into().unwrap() }], false, "t6")).await;
    audit.flush().await;
    assert_eq!(warnings(&rec), 2);
}

/// Tombstones per room are capped, in memory and on disk.
#[tokio::test]
async fn tombstones_are_capped() {
    let mut t = T::new("");
    for i in 0..50 {
        t.feed(vec![join(&format!("@a{i}:x"), &format!("$j{i}"), None), leave(&format!("@a{i}:x"), &format!("$l{i}"))])
            .await;
    }
    assert_eq!(t.e.entries.len(), 3);
    assert_eq!(t.e.store.load_pending().unwrap().len(), 3);
    // The newest are kept.
    assert!(t.pending("@a49:x").is_some());
    // A capped tombstone that rejoins is a fresh join, and the count is right.
    t.feed(vec![join("@a49:x", "$r", Some(Membership::Leave))]).await;
    assert_eq!(t.e.rooms[&room()].live, 1);
    assert_eq!(t.e.rooms[&room()].tombs.len(), 2);
}

/// The tombstone cap never drops an entry whose moderator ban is still waiting.
#[tokio::test]
async fn tombstone_cap_keeps_a_waiting_ban() {
    let mut t = T::joined("").await;
    t.lapse();
    t.e.execute(&uid(ADMIN), Cmd::Ban { user: uid("@u:x") }, Some(room()), &room()).await.unwrap();
    t.feed(vec![leave_by(BOT, "@u:x", "$l")]).await;
    for i in 0..10 {
        t.feed(vec![join(&format!("@a{i}:x"), &format!("$j{i}"), None), leave(&format!("@a{i}:x"), &format!("$l{i}"))])
            .await;
    }
    assert!(t.pending("@u:x").is_some(), "kept past the cap");
    t.e.on_result(removed_result(&t, "@u:x", false));
    assert_eq!(removes(&t.take()), vec![("@u:x".into(), true)]);
}

/// An answer that is still undecryptable at the deadline is retried with
/// backoff; after the retries the user stays, with a warning.
#[tokio::test]
async fn undecryptable_answer_is_retried_then_kept() {
    let mut t = T::new("mode = \"code\"");
    log_room(&mut t);
    t.feed(vec![join("@u:x", "$j", None)]).await;
    t.feed(vec![utd_msg("@u:x", "$enc")]).await;
    t.take();
    let Ev::Message(still) = utd_msg("@u:x", "$enc") else { unreachable!() };
    for _ in 0..MAX_UTD_RETRIES {
        t.after(61_000 + 2_000_000);
        assert!(t.take().iter().any(|r| matches!(r, Request::Verify { .. })));
        let jr = t.jr("@u:x");
        t.e.on_result(verified(jr, vec![still.clone()]));
        assert!(removes(&t.take()).is_empty());
        assert_eq!(t.e.entries[&T::key("@u:x")].phase, Phase::Idle);
    }
    t.after(61_000 + 2_000_000);
    t.take();
    let jr = t.jr("@u:x");
    t.e.on_result(verified(jr, vec![still]));
    let reqs = t.flushed().await;
    assert!(removes(&reqs).is_empty(), "kept once the retries are used up: {reqs:?}");
    assert!(t.pending("@u:x").is_none());
    let lines = log_lines(&reqs);
    assert!(lines.iter().any(|l| l.contains("[warn]") && l.contains("undecryptable")), "{lines:?}");

    // A late key: the answer decrypts on a retry and passes.
    let mut t = T::new("mode = \"code\"");
    t.feed(vec![join("@u:x", "$j", None), utd_msg("@u:x", "$enc")]).await;
    let code = t.pending("@u:x").unwrap().code.clone().unwrap();
    t.after(61_000);
    let jr = t.jr("@u:x");
    t.e.on_result(verified(jr, vec![still_utd("$enc")]));
    t.after(200_000);
    let jr = t.jr("@u:x");
    let Ev::Message(mut m) = text("@u:x", "$enc", &code) else { unreachable!() };
    m.event_type = "m.room.message".into();
    t.e.on_result(verified(jr, vec![m]));
    assert!(t.pending("@u:x").is_none());
    assert!(removes(&t.take()).is_empty());
}

/// A raced removal of an overflow user does not count toward a ban.
#[tokio::test]
async fn raced_overflow_kick_does_not_count() {
    let mut t = T::new("ban_after = 1");
    let joins: Vec<Ev> = (0..4).map(|i| join(&format!("@u{i}:x"), &format!("$j{i}"), None)).collect();
    t.feed(joins).await;
    t.after(1);
    t.take();
    let r = removed_result(&t, "@u3:x", false);
    t.feed(vec![text(ADMIN, "$p", ".hallpass pass @u3:x")]).await;
    t.e.on_result(r);
    assert_eq!(t.e.store.kicks_since(&room(), &uid("@u3:x"), 0).unwrap(), 0);
}

/// Many joiners in one window get one generic notice that names nobody;
/// code notices are bounded per window and the rest follow.
#[tokio::test]
async fn raid_notices_are_bounded() {
    let mut t = T::new("");
    set_cap(&mut t, 1000);
    let joins: Vec<Ev> = (0..30).map(|i| join(&format!("@u{i}:x"), &format!("$j{i}"), None)).collect();
    t.feed(joins).await;
    t.after(0);
    let c = challenges(&t.take());
    assert_eq!(c.len(), 1, "{c:?}");
    assert_eq!(c[0].0, 30);
    assert!(!c[0].1, "no mentions");
    assert!(!c[0].2.contains('@'), "no user IDs: {}", c[0].2);

    let mut t = T::new("mode = \"code\"");
    set_cap(&mut t, 1000);
    let joins: Vec<Ev> = (0..60).map(|i| join(&format!("@u{i}:x"), &format!("$j{i}"), None)).collect();
    t.feed(joins).await;
    t.after(0);
    let c = challenges(&t.take());
    assert_eq!(c.iter().map(|c| c.0).collect::<Vec<_>>(), vec![25, 25]);
    t.after(0);
    let c = challenges(&t.take());
    assert_eq!(c.iter().map(|c| c.0).collect::<Vec<_>>(), vec![10]);
}

/// Control-room commands find a room by its configured name.
#[tokio::test]
async fn commands_by_room_name() {
    let mut t = T::new("name = \"main\"");
    t.feed(vec![text_in("!control:x", ADMIN, "$n1", ".hallpass timeout main 5m")]).await;
    let reqs = t.take();
    assert!(matches!(&reqs[..], [Request::Notice { body, .. }] if body == "timeout = 5m * in main"), "{reqs:?}");
    assert_eq!(t.e.policy(&room()).timeout, Duration::from_secs(300));
    t.feed(vec![text_in("!control:x", ADMIN, "$n2", ".hallpass dryrun")]).await;
    assert!(matches!(&t.take()[..], [Request::Notice { body, .. }] if body == "dry_run = false in main"));
}

/// A room's own texts replace the built-in raid notice and the overflow kick reason.
#[tokio::test]
async fn custom_group_notice_and_overflow_reason() {
    let mut t = T::new("group_notice_template = \"Hi all, talk within {time}\"\noverflow_reason = \"Room is full\"");
    set_cap(&mut t, 1000);
    let joins: Vec<Ev> = (0..30).map(|i| join(&format!("@u{i}:x"), &format!("$j{i}"), None)).collect();
    t.feed(joins).await;
    t.after(0);
    let c = challenges(&t.take());
    assert!(c.len() == 1 && c[0].2.starts_with("Hi all, talk within "), "{c:?}");

    let mut t = T::new("overflow_reason = \"Room is full\"");
    let joins: Vec<Ev> = (0..4).map(|i| join(&format!("@u{i}:x"), &format!("$j{i}"), None)).collect();
    t.feed(joins).await;
    t.after(1);
    let reasons: Vec<String> = t
        .take()
        .into_iter()
        .filter_map(|r| if let Request::Remove { reason, .. } = r { Some(reason) } else { None })
        .collect();
    assert_eq!(reasons, vec!["Room is full".to_owned()]);

    let mut t = T::new("");
    set_cap(&mut t, 1);
    let joins: Vec<Ev> = (0..4).map(|i| join(&format!("@u{i}:x"), &format!("$j{i}"), None)).collect();
    t.feed(joins).await;
    t.after(1);
    let reasons: Vec<String> = t
        .take()
        .into_iter()
        .filter_map(|r| if let Request::Remove { reason, .. } = r { Some(reason) } else { None })
        .collect();
    assert!(!reasons.is_empty() && reasons.iter().all(|r| r == config::OVERFLOW_REASON), "{reasons:?}");
}

/// When the bot is removed from a room, its pending users are dropped
/// rather than failing one by one.
#[tokio::test]
async fn bot_removed_drops_pending() {
    let mut t = T::joined("").await;
    t.feed(vec![Ev::BotLeft { room: room() }]).await;
    assert!(t.e.entries.is_empty());
    assert!(removes(&t.lapse()).is_empty());
}

/// A room the bot lost is still in the config: its policy and its (no) powers stay,
/// and what sync taught the engine goes.
#[tokio::test]
async fn a_lost_room_keeps_only_its_conf_and_powers() {
    let mut t = T::new("mode = \"count\"");
    t.feed(vec![join("@u:x", "$j", None)]).await;
    assert!(!t.e.rooms[&room()].joined.is_empty() && t.e.rooms[&room()].seen == Seen::Synced);
    t.feed(vec![Ev::BotLeft { room: room() }]).await;
    let st = &t.e.rooms[&room()];
    assert!(st.joined.is_empty() && st.seen == Seen::Unseen && st.queue.is_none() && st.label.is_none());
    assert!(t.e.is_watched(&room()));
    assert_eq!(t.e.policy(&room()).mode, Mode::Count);
    assert!(st.powers.is_some_and(|p| !p.kick && !p.redact));
}

/// Unreadable stored overrides and pending rows do not stop the start.
#[tokio::test]
async fn bad_stored_rows_do_not_stop_the_start() {
    let store = Store::memory().unwrap();
    store.exec(
        "INSERT INTO overrides(room_id, layer) VALUES ('!room:x', '{\"renamed_key\": 1}');
         INSERT INTO pending(room_id, user_id, join_event_id, joined_at, deadline, mode, required)
           VALUES ('!room:x', '@u:x', '$j', 0, 0, 'nonsense', 1);",
    );
    let e = engine_on(store);
    assert!(e.entries.is_empty());
    assert!(e.store.load_pending().unwrap().is_empty(), "the bad row is gone");
}

/// Messages from a user who left do not count.
#[tokio::test]
async fn messages_after_leaving_do_not_count() {
    let mut t = T::new("");
    t.feed(vec![join("@u:x", "$j", None), leave("@u:x", "$l"), text("@u:x", "$m", "hi")]).await;
    let p = t.pending("@u:x").unwrap();
    assert!(p.left_at.is_some());
    assert_eq!(p.msg_count, 0);
}

/// A result for the wrong phase is dropped.
#[tokio::test]
async fn result_for_another_phase_is_dropped() {
    let mut t = T::new("");
    t.feed(vec![join("@u:x", "$j", None), Ev::Gap { room: room() }]).await;
    t.after(61_000);
    assert_eq!(t.e.entries[&T::key("@u:x")].phase, Phase::Verifying);
    let r = removed_result(&t, "@u:x", false);
    t.e.on_result(r);
    assert_eq!(t.e.entries[&T::key("@u:x")].phase, Phase::Verifying, "still waiting for the check");
}

/// With `admin_room_only`, a watched room takes commands about itself; global
/// commands there are refused.
#[tokio::test]
async fn admin_room_only_allows_room_commands_in_the_room() {
    let mut t = T::new("");
    Arc::make_mut(&mut t.e.cfg).bot.admin_room_only = true;
    t.feed(vec![text(ADMIN, "$c1", ".hallpass pending")]).await;
    assert!(matches!(&t.take()[..], [Request::Notice { .. }]));
    t.feed(vec![text(ADMIN, "$c2", ".hallpass rooms")]).await;
    let reqs = t.take();
    assert!(
        reqs.iter().any(|r| matches!(r, Request::Notice { body, .. } if body.contains("run commands for other rooms in the control room"))),
        "{reqs:?}"
    );
}

/// A command replayed after a crash (same event ID) runs once.
#[tokio::test]
async fn replayed_command_runs_once() {
    let mut t = T::new("");
    t.feed(vec![text(ADMIN, "$c", ".hallpass pending")]).await;
    assert_eq!(t.take().len(), 1);
    t.feed(vec![text(ADMIN, "$c", ".hallpass pending")]).await;
    assert!(t.take().is_empty());
}

/// A command in one watched room about another watched room is refused.
#[tokio::test]
async fn cross_room_commands_are_refused() {
    let mut t = T::new("\n[[room]]\nid = \"!two:x\"");
    t.feed(vec![text(ADMIN, "$c", ".hallpass pending !two:x")]).await;
    assert!(
        matches!(&t.take()[..], [Request::Notice { body, .. }] if body.contains("control room")),
        "a watched room must not see another room's state"
    );
}

/// A user who left while history was checked is not kicked.
#[tokio::test]
async fn leave_during_verify_does_not_kick() {
    let mut t = T::new("");
    t.feed(vec![join("@u:x", "$j", None), Ev::Gap { room: room() }]).await;
    t.after(61_000);
    let jr = t.jr("@u:x");
    t.feed(vec![leave("@u:x", "$l")]).await;
    t.e.on_result(verified(jr, vec![]));
    t.after(62_000);
    assert!(removes(&t.take()).is_empty());
    assert!(t.pending("@u:x").unwrap().left_at.is_some(), "kept as a tombstone");
}

/// A join older than `CATCHUP_MAX_AGE` (seen after downtime) is not checked.
#[tokio::test]
async fn joins_older_than_the_catchup_limit_are_not_checked() {
    let mut t = T::new("");
    let old = now_ms() - 2 * 3600 * 1000;
    t.e.last_sync_at = old;
    let Ev::Member(mut m) = join("@u:x", "$j", None) else { unreachable!() };
    m.ts = old;
    t.feed(vec![Ev::Member(m)]).await;
    assert!(t.pending("@u:x").is_none());
    let Ev::Member(mut m) = join("@v:x", "$k", None) else { unreachable!() };
    m.ts = now_ms() - 60_000;
    t.feed(vec![Ev::Member(m)]).await;
    assert!(t.pending("@v:x").is_some());
}

/// Messages in an initial (fresh) sync are history and do not count.
#[tokio::test]
async fn initial_sync_messages_do_not_count() {
    let mut t = T::joined("").await;
    t.e.on_batch(synced(vec![text("@u:x", "$old", "hi")], true, "t")).await;
    let p = t.pending("@u:x").unwrap();
    assert_eq!(p.msg_count, 0);
    assert!(p.needs_verify, "checked against history instead");
}

/// Commands replayed after downtime are ignored.
#[tokio::test]
async fn old_commands_are_not_replayed() {
    let mut t = T::new("");
    t.e.catching_up = true;
    let Ev::Message(mut m) = text(ADMIN, "$c", ".hallpass status") else { unreachable!() };
    m.ts = now_ms() - 10 * 60 * 1000;
    t.feed(vec![Ev::Message(m)]).await;
    assert!(t.take().is_empty());
    t.feed(vec![text(ADMIN, "$c2", ".hallpass status")]).await;
    assert_eq!(t.take().len(), 1);
}

/// Live commands run even when the homeserver clock is skewed by more than the age limit.
#[tokio::test]
async fn live_commands_ignore_skewed_timestamps() {
    let mut t = T::new("");
    t.e.catching_up = false;
    let Ev::Message(mut m) = text(ADMIN, "$c", ".hallpass status") else { unreachable!() };
    m.ts = now_ms() - 10 * 60 * 1000;
    t.feed(vec![Ev::Message(m)]).await;
    assert_eq!(t.take().len(), 1);
}

/// A pending user given power passes, even while their removal is in flight,
/// and that removal is cancelled.
#[tokio::test]
async fn promotion_passes_in_any_phase() {
    let mut t = T::new("");
    t.feed(vec![join("@u:x", "$j", None), join("@v:x", "$k", None)]).await;
    t.after(61_000);
    assert_eq!(t.e.entries[&T::key("@u:x")].phase, Phase::Removing);
    let cancel = t.e.entries[&T::key("@u:x")].cancel.clone();
    t.e.pass_promoted(&room(), 0, |u| if u.as_str() == "@u:x" { UserPower::Finite(50) } else { UserPower::Finite(0) });
    assert!(t.pending("@u:x").is_none());
    let counts = t.e.store.stats(Some(&room())).unwrap();
    assert!(counts.keys().all(|k| !k.starts_with("pass_")), "a promotion is not timed: {counts:?}");
    assert!(cancel.load(Ordering::SeqCst));
    assert!(t.pending("@v:x").is_some(), "no power, still pending");
}

/// Without redact power, nothing is redacted when a user resolves.
#[tokio::test]
async fn no_redactions_without_power() {
    let mut t = T::new("mode = \"code\"\nredact_replies = true");
    t.e.room_mut(&room()).powers =
        Some(Powers { kick: true, ban: true, redact: false, send: true, voice: true, reactions: true });
    t.feed(vec![join("@u:x", "$j", None)]).await;
    t.after(0);
    t.e.on_result(sent(&t, &["@u:x"], Some("$chal")));
    let code = t.pending("@u:x").unwrap().code.clone().unwrap();
    t.feed(vec![text("@u:x", "$a", &code)]).await;
    assert!(t.pending("@u:x").is_none());
    assert!(!t.take().iter().any(|r| matches!(r, Request::Redact { .. })));
}

#[tokio::test]
async fn ban_command_forces_ban() {
    let mut t = T::joined("").await;
    assert!(t.pending("@u:x").is_some());
    t.feed(vec![text(ADMIN, "$c", ".hallpass ban @u:x")]).await;
    let reqs = t.take();
    assert!(reqs.iter().any(|r| matches!(r, Request::Notice { body, .. } if body.contains("banning @u:x"))));
    t.after(0);
    let rem = t.take();
    assert!(rem.iter().any(|r| matches!(r, Request::Remove { ban: true, .. })));
}

#[tokio::test]
async fn stats_command_prints_one_line_per_room() {
    let mut t = T::new("");
    let now = now_ms();
    t.e.store.record_stat(now - 10_000, &room(), "passed").unwrap();
    t.e.store.record_stat(now - 5_000, &room(), "kicked").unwrap();
    t.feed(vec![join("@pending:x", "$j", None)]).await;
    t.take();

    t.feed(vec![text_in("!control:x", ADMIN, "$c", ".hallpass stats all")]).await;
    let reqs = t.take();
    let Some(Request::Notice { body, .. }) = reqs.iter().find(|r| matches!(r, Request::Notice { .. })) else {
        panic!("no stats notice: {reqs:?}");
    };
    let lines: Vec<&str> = body.lines().collect();
    assert_eq!(lines.len(), 2, "all rooms, then the one watched room: {body}");
    assert_eq!(
        lines[0],
        "all rooms: 1 pending, 1 challenged, 1 passed, 0 timed out, 0 wrong answers, 0 left, 1 kicked, 0 banned, 0 removed by others"
    );
    assert!(lines[1].starts_with("!room:x: 1 pending, 1 challenged, 1 passed"), "{body}");

    // From the watched room, `stats` reports that room only.
    t.feed(vec![text(ADMIN, "$c2", ".hallpass stats")]).await;
    let reqs = t.take();
    let Some(Request::Notice { body, .. }) = reqs.iter().find(|r| matches!(r, Request::Notice { .. })) else {
        panic!("no room stats notice: {reqs:?}");
    };
    assert_eq!(body.lines().count(), 1, "{body}");
    assert!(body.starts_with("!room:x: 1 pending"), "{body}");

    // A moderator may not read the global line.
    t.e.test.powers.insert(uid("@mod:x"), 50);
    t.feed(vec![text("@mod:x", "$c3", ".hallpass stats all")]).await;
    assert!(
        t.take()
            .iter()
            .any(|r| matches!(r, Request::Notice { body, .. } if body.contains("run commands for other rooms")))
    );
}

#[tokio::test]
async fn challenge_notice_shows_full_timeout() {
    let text = format!(
        r#"
[matrix]
homeserver = "https://x"
user_id = "{BOT}"

[bot]
admins = ["{ADMIN}"]
control_room = "!control:x"
max_pending_per_room = 10
admin_room_only = false

[[room]]
id = "{ROOM}"
timeout = "10m"
mode = "code"
"#
    );
    let c: Config = toml::from_str(&text).unwrap();
    let mut t = T::with_config(c);
    t.e.test.batch_window = None;
    t.feed(vec![join("@u:x", "$j", None)]).await;
    let reqs = t.take();
    assert!(!reqs.iter().any(|r| matches!(r, Request::Challenge { .. })));

    let entry = t.e.entries.get_mut(&T::key("@u:x")).unwrap();
    entry.p.joined_at -= 2_000;
    entry.p.deadline -= 2_000;

    if let Some(q) = t.e.room_mut(&room()).queue.as_mut() {
        q.since = Instant::now().checked_sub(Duration::from_secs(2)).unwrap();
    }
    t.e.flush_challenges();
    let reqs = t.take();
    let challenge = reqs.iter().find(|r| matches!(r, Request::Challenge { .. })).expect("challenge sent");
    if let Request::Challenge { body, html, .. } = challenge {
        assert!(body.contains("within 10m."));
        assert!(!body.contains("9m58s"));
        let h = html.as_ref().expect("html");
        assert!(h.contains("<b>10m</b>"));
    } else {
        panic!("expected challenge request");
    }
}

#[tokio::test]
async fn ban_after_one_bans_on_the_first_failure() {
    let mut t = T::joined("ban_after = 1").await;
    assert_eq!(removes(&t.lapse()), vec![("@u:x".into(), true)]);
}

#[tokio::test]
async fn audit_formats_failure_reason_and_room_label() {
    let (mut e, rec, audit) = logged();
    e.room_mut(&room()).label = Some("Lobby".to_owned());
    e.on_batch(synced(vec![join("@u:x", "$j", None)], false, "tok")).await;
    let _ = std::mem::take(&mut *rec.lock().unwrap());

    let deadline = e.entries.get(&T::key("@u:x")).unwrap().p.deadline;
    let at = deadline + 1_000;
    e.last_sync_at = at;
    e.synced_until = at;
    e.tick(at);
    let entry = e.entries.get(&T::key("@u:x")).unwrap();
    let join_ref = entry.join_ref();
    e.on_result(ActionResult::Removed { join: join_ref, banned: false, counts: true });

    audit.flush().await;
    let reqs = std::mem::take(&mut *rec.lock().unwrap());
    let log_notice = reqs
        .iter()
        .find(|r| matches!(r, Request::Notice { room, body, .. } if room.as_str() == "!log:x" && body.contains("kicked @u:x")))
        .expect("audit notice");
    if let Request::Notice { body, html, .. } = log_notice {
        assert!(body.contains("kicked @u:x in !room:x (Lobby): timed out after 1m"));
        let h = html.as_ref().expect("html format");
        assert!(h.contains("<b>[Kicked]</b>"));
        assert!(h.contains("<code>@u:x</code>"));
        assert!(h.contains("<b>Lobby</b> (<code>!room:x</code>)"));
        assert!(h.contains("timed out after 1m"));
    } else {
        panic!("expected log notice");
    }
}

#[tokio::test]
async fn existing_members_not_challenged_when_bot_joins_room() {
    let mut t = T::new("");
    let ev = Ev::Member(MemberEv {
        room: ROOM.try_into().unwrap(),
        sender: "@existing:x".try_into().unwrap(),
        user: "@existing:x".try_into().unwrap(),
        membership: Membership::Join,
        prev: None,
        prev_sender: None,
        event_id: "$e1".try_into().unwrap(),
        ts: now_ms(),
        from_gap: false,
        pre_existing: true,
        state_bot_joined: false,
        displayname: None,
    });
    t.feed(vec![ev]).await;
    assert!(t.pending("@existing:x").is_none());

    t.feed(vec![join("@newcomer:x", "$j1", None)]).await;
    assert!(t.pending("@newcomer:x").is_some());
}

#[tokio::test]
async fn power_level_lookup_failure_fails_closed() {
    let mut t = T::new("exempt_power_above = 0");
    t.e.test.fail_power_lookup = true;

    t.feed(vec![join("@joiner:x", "$j1", None)]).await;
    assert!(t.pending("@joiner:x").is_some());
}

#[tokio::test]
async fn dry_run_mode_logs_without_kicking() {
    let mut t = T::new("dry_run = true");
    t.feed(vec![join("@u:x", "$j1", None)]).await;
    assert!(t.pending("@u:x").is_some());

    t.after(61_000);
    assert!(t.pending("@u:x").is_none());

    let reqs = t.take();
    assert!(reqs.iter().all(|r| !matches!(r, Request::Remove { .. })));
}

#[test]
fn custom_notice_template_renders_in_html() {
    let custom = "Welcome {user}! Your code is <b>{code}</b> within {timeout}.";
    let html = render_challenge_html(Some(custom), "", "@alice:example.org", Some("XYZ123"), "10m", "", 1);
    assert_eq!(html, "Welcome @alice:example.org! Your code is &lt;b&gt;XYZ123&lt;/b&gt; within 10m.");
}

#[tokio::test]
async fn graceful_shutdown_drains_action_results() {
    let (actions, _rec) = Actions::recording(BOT.try_into().unwrap());
    let (tx, rx) = mpsc::channel(1024);
    let audit = Audit::noop();
    let c = config("");
    let mut e = Engine::new(Arc::new(c), Store::memory().unwrap(), actions.clone(), audit, rx).unwrap();
    e.checked_rooms = true;

    e.on_batch(synced(vec![join("@u:x", "$j1", None)], false, "tok")).await;
    assert!(e.entries.contains_key(&(room(), uid("@u:x"))));

    let join_ref = JoinRef { room: room(), user: uid("@u:x"), join_event_id: "$j1".try_into().unwrap(), attempt: 0 };
    tx.send(verified(join_ref, vec![])).await.unwrap();

    e.drain_results(&actions).await;

    assert!(e.results.try_recv().is_err());
}

#[tokio::test]
async fn a_state_block_join_in_a_synced_room_is_tracked() {
    let mut t = T::new("");
    t.feed(vec![join("@initial:x", "$j0", None)]).await;
    assert_eq!(t.e.rooms[&room()].seen, Seen::Synced);
    assert!(t.pending("@initial:x").is_some());

    let newcomer_join = Ev::Member(MemberEv {
        room: room(),
        sender: uid("@gap_user:x"),
        user: uid("@gap_user:x"),
        membership: Membership::Join,
        prev: None,
        prev_sender: None,
        event_id: "$j1".try_into().unwrap(),
        ts: now_ms(),
        from_gap: true,
        pre_existing: false,
        state_bot_joined: true,
        displayname: None,
    });
    t.feed(vec![Ev::Gap { room: room() }, newcomer_join]).await;

    assert!(t.pending("@gap_user:x").is_some());
}

#[tokio::test]
async fn backdated_gap_join_is_still_tracked() {
    let mut t = T::new("");
    t.feed(vec![join("@initial:x", "$j0", None)]).await;
    let old = now_ms() - 30 * 24 * 3600 * 1000;
    let ev = Ev::Member(MemberEv {
        room: room(),
        sender: uid("@raider:x"),
        user: uid("@raider:x"),
        membership: Membership::Join,
        prev: None,
        prev_sender: None,
        event_id: "$j1".try_into().unwrap(),
        ts: old,
        from_gap: true,
        pre_existing: false,
        state_bot_joined: true,
        displayname: None,
    });
    t.feed(vec![Ev::Gap { room: room() }, ev]).await;
    assert!(t.pending("@raider:x").is_some());
}

#[tokio::test]
async fn global_commands_rejected_in_watched_non_control_room() {
    let mut t = T::new("");
    let commands = [".hallpass stats all", ".hallpass rooms"];
    for (i, cmd) in commands.iter().enumerate() {
        t.e.buckets.clear();
        t.feed(vec![text(ADMIN, &format!("$cmd{i}"), cmd)]).await;
        let reqs = t.take();
        assert!(
            reqs.iter().any(|r| matches!(r, Request::Notice { body, .. } if body.contains("run commands for other rooms in the control room"))),
            "expected rejection for command {cmd}"
        );
    }
    // Without a room name, `config` in a watched room is about that room only.
    t.e.buckets.clear();
    t.feed(vec![text(ADMIN, "$cfg", ".hallpass config")]).await;
    let bodies = notices(&t.take());
    assert!(bodies.iter().any(|n| n.1.contains("mode = any")), "{bodies:?}");
    assert!(!bodies.iter().any(|n| n.1.contains("bot settings")), "{bodies:?}");
}

#[tokio::test]
async fn drain_results_completes_follow_up_actions_and_audit() {
    let (actions, rec) = Actions::recording(BOT.try_into().unwrap());
    let (tx, rx) = mpsc::channel(1024);
    let audit = Audit::start(Some(actions.clone()), Some("!log:x".try_into().unwrap()), Duration::from_secs(3600));
    let c = config("ban_after = 1");
    let mut e = Engine::new(Arc::new(c), Store::memory().unwrap(), actions.clone(), audit, rx).unwrap();
    e.checked_rooms = true;

    e.on_batch(synced(vec![join("@u:x", "$j1", None)], false, "tok")).await;
    let key = (room(), uid("@u:x"));
    e.entries.get_mut(&key).unwrap().phase = Phase::Removing;

    let join_ref = JoinRef { room: room(), user: uid("@u:x"), join_event_id: "$j1".try_into().unwrap(), attempt: 0 };
    tx.send(ActionResult::NoPower { join: join_ref, banning: true }).await.unwrap();

    e.drain_results(&actions).await;

    let reqs = std::mem::take(&mut *rec.lock().unwrap());
    assert!(reqs.iter().any(|r| matches!(r, Request::Remove { ban: false, .. })));
    assert!(reqs.iter().any(
        |r| matches!(r, Request::Notice { room, body, .. } if room.as_str() == "!log:x" && body.contains("cannot ban"))
    ));
    assert!(e.results.try_recv().is_err());
}

#[tokio::test]
async fn config_reload_updates_policy_and_rejects_identity_changes() {
    let mut t = T::new("");
    let mut new_cfg = config("");
    new_cfg.rooms[0].policy.timeout = Some(Duration::from_secs(15 * 60));
    new_cfg.rooms.push(RoomConfig {
        id: "!extra:x".try_into().unwrap(),
        name: None,
        policy: PolicyLayer::default(),
        from_command: false,
    });

    t.e.reload_config(new_cfg).await.unwrap();
    assert_eq!(t.e.policy(&room()).timeout, Duration::from_secs(15 * 60));
    assert!(t.e.is_watched(&OwnedRoomId::try_from("!extra:x").unwrap()));

    let mut bad_cfg = config("");
    bad_cfg.matrix.homeserver = url::Url::parse("https://other.server/").unwrap();
    let res = t.e.reload_config(bad_cfg).await;
    assert!(res.is_err());
    assert_eq!(t.e.cfg.matrix.homeserver.as_str(), "https://x/");
}

#[tokio::test]
async fn reload_warns_about_overrides_only_when_the_file_changed() {
    let (mut e, rec, audit) = logged();
    let cfg = |attempts: Option<u32>, timeout: Option<u64>| {
        let mut c = config("");
        c.bot.log_room = Some("!log:x".try_into().unwrap());
        c.rooms[0].policy.max_attempts = attempts;
        c.rooms[0].policy.timeout = timeout.map(Duration::from_secs);
        c
    };
    // `count` differs from the file throughout and must not cause a warning.
    let layer = PolicyLayer { timeout: Some(Duration::from_secs(600)), count: Some(7), ..PolicyLayer::default() };
    e.apply_layer(&room(), &PolicyLayer::default(), layer).unwrap();
    // The first reload sets the log room; the second changes nothing in the file.
    e.reload_config(cfg(None, None)).await.unwrap();
    audit.flush().await;
    rec.lock().unwrap().clear();
    e.reload_config(cfg(None, None)).await.unwrap();
    audit.flush().await;
    assert!(!format!("{:?}", rec.lock().unwrap()).contains("setting overridden"), "file unchanged");
    e.reload_config(cfg(Some(3), None)).await.unwrap();
    audit.flush().await;
    assert!(!format!("{:?}", rec.lock().unwrap()).contains("setting overridden"), "a key the override does not set");
    e.reload_config(cfg(Some(3), Some(300))).await.unwrap();
    audit.flush().await;
    let reqs = rec.lock().unwrap().clone();
    assert!(log_lines(&reqs).iter().any(|l| l.contains("setting overridden")), "file changed: {reqs:?}");
    rec.lock().unwrap().clear();
    e.reload_config(cfg(Some(3), Some(600))).await.unwrap();
    audit.flush().await;
    assert!(!format!("{:?}", rec.lock().unwrap()).contains("setting overridden"), "the file now equals the override");
}

#[tokio::test]
async fn power_cache_usage_and_invalidation() {
    let mut t = T::new("");
    let u = uid("@user:x");

    let pl_json = serde_json::json!({
        "users": {
            "@user:x": 75
        }
    });
    let content: matrix_sdk::ruma::events::room::power_levels::RoomPowerLevelsEventContent =
        serde_json::from_value(pl_json).unwrap();
    let rules = matrix_sdk::ruma::RoomVersionId::V11.rules().unwrap().authorization;
    let pl = RoomPowerLevels::new(
        matrix_sdk::ruma::events::room::power_levels::RoomPowerLevelsSource::Original(content),
        &rules,
        vec![],
    );
    t.e.room_mut(&room()).power_cache = Some(pl.clone());

    assert_eq!(t.e.power_of(&room(), &u).await, Ok(UserPower::Finite(75)));

    t.feed(vec![Ev::PowerLevels { room: room() }]).await;
    assert!(t.e.rooms[&room()].power_cache.is_none());

    t.e.room_mut(&room()).power_cache = Some(pl);
    t.e.next_maintenance = Instant::now().checked_sub(Duration::from_secs(1)).unwrap();
    t.e.tick(now_ms());
    assert!(t.e.rooms.values().all(|r| r.power_cache.is_none()));
}

#[tokio::test]
async fn dry_run_suppresses_challenge() {
    let mut t = T::new("dry_run = true");
    t.feed(vec![join("@joiner:x", "$j1", None)]).await;
    t.after(5_000);
    let reqs = t.take();
    assert!(reqs.iter().all(|r| !matches!(r, Request::Challenge { .. })));
    assert!(t.pending("@joiner:x").is_some());
}

#[tokio::test]
async fn moderators_cannot_remove_users_at_or_above_their_power() {
    let mut t = T::new("exempt_power_above = 100");
    t.e.test.powers.insert(uid("@mod:x"), 50);
    t.e.test.powers.insert(uid("@peer_mod:x"), 50);
    t.e.test.powers.insert(uid("@admin_target:x"), 100);
    t.e.test.powers.insert(uid("@senior_mod:x"), 75);

    t.feed(vec![join("@peer_mod:x", "$j1", None), join("@admin_target:x", "$j2", None)]).await;

    t.feed(vec![text("@mod:x", "$c1", ".hallpass kick @peer_mod:x")]).await;
    let reqs = t.take();
    assert!(reqs.iter().any(|r| matches!(r, Request::Notice { body, .. }
        if body.contains("insufficient power level"))));

    t.feed(vec![text("@mod:x", "$c2", ".hallpass ban @admin_target:x")]).await;
    let reqs = t.take();
    assert!(reqs.iter().any(|r| matches!(r, Request::Notice { body, .. }
        if body.contains("insufficient power level"))));

    t.feed(vec![text("@senior_mod:x", "$c3", ".hallpass kick @peer_mod:x")]).await;
    let reqs = t.take();
    assert!(reqs.iter().any(|r| matches!(r, Request::Notice { body, .. }
        if body.contains("removing @peer_mod:x"))));

    t.feed(vec![text(ADMIN, "$c4", ".hallpass ban @admin_target:x")]).await;
    let reqs = t.take();
    assert!(reqs.iter().any(|r| matches!(r, Request::Notice { body, .. }
        if body.contains("banning @admin_target:x"))));
}

fn mod_levels(kick: i64, ban: i64) -> RoomPowerLevels {
    let content: matrix_sdk::ruma::events::room::power_levels::RoomPowerLevelsEventContent =
        serde_json::from_value(serde_json::json!({ "kick": kick, "ban": ban })).unwrap();
    let rules = matrix_sdk::ruma::RoomVersionId::V11.rules().unwrap().authorization;
    RoomPowerLevels::new(
        matrix_sdk::ruma::events::room::power_levels::RoomPowerLevelsSource::Original(content),
        &rules,
        vec![],
    )
}

#[tokio::test]
async fn moderator_commands_respect_the_rooms_kick_and_ban_levels() {
    let mut t = T::new("");
    t.e.test.powers.insert(uid("@mod:x"), 50);
    t.e.test.powers.insert(uid("@u:x"), 0);
    t.e.test.room_power_levels.insert(room(), mod_levels(50, 100));

    t.feed(vec![text("@mod:x", "$c1", ".hallpass ban @u:x")]).await;
    let reqs = t.take();
    assert!(reqs.iter().any(|r| matches!(r, Request::Notice { body, .. } if body.contains("needs 100 to ban"))));
    assert!(moderates(&reqs).is_empty());

    t.feed(vec![text("@mod:x", "$c2", ".hallpass kick @u:x")]).await;
    let reqs = t.take();
    assert_eq!(moderates(&reqs), vec![("@u:x".to_owned(), false)]);

    // Admins are not bound by the room's levels.
    t.feed(vec![text(ADMIN, "$c3", ".hallpass ban @u:x")]).await;
    assert_eq!(moderates(&t.take()), vec![("@u:x".to_owned(), true)]);
}

#[tokio::test]
async fn members_past_ten_thousand_are_still_known_after_a_gap() {
    let mut t = T::new("");
    let joined = &mut t.e.room_mut(&room()).joined;
    for i in 0..10_000 {
        joined.insert(uid(&format!("@m{i}:x")));
    }
    // Seen in the initial sync: a member from before the bot started.
    t.e.on_batch(synced(vec![join("@late:x", "$j1", None)], true, "t")).await;
    t.feed(vec![Ev::Gap { room: room() }]).await;
    // A profile change after the gap arrives without `prev_content`.
    t.feed(vec![join("@late:x", "$j2", None)]).await;
    assert!(t.pending("@late:x").is_none());
}

#[tokio::test]
async fn admins_are_exempt_below_exempt_power_above() {
    let mut t = T::new("exempt_power_above = 100");
    t.feed(vec![join(ADMIN, "$j_admin", None)]).await;
    assert!(t.pending(ADMIN).is_none());
}

#[tokio::test]
async fn history_scan_exhausted_removes() {
    let mut t = T::new("");
    t.feed(vec![join("@u:x", "$j", None), Ev::Gap { room: room() }]).await;
    t.after(61_000);
    let join = t.jr("@u:x");
    t.take();
    t.e.on_result(ActionResult::Verified { join, events: vec![], scan_complete: false, scan_exhausted: true });
    assert_eq!(removes(&t.take()), vec![("@u:x".into(), false)]);
}

#[tokio::test]
async fn action_result_not_member_and_permanent_removal_failure() {
    let mut t = T::new("");
    t.feed(vec![join("@u1:x", "$j1", None)]).await;
    assert_eq!(removes(&t.lapse()), vec![("@u1:x".into(), false)]);
    let join1 = t.jr("@u1:x");
    t.e.on_result(ActionResult::NotMember { join: join1 });
    let e1 = &t.e.entries[&T::key("@u1:x")];
    assert!(e1.p.left_at.is_some());

    t.feed(vec![join("@u2:x", "$j2", None)]).await;
    assert_eq!(removes(&t.lapse()), vec![("@u2:x".into(), false)]);
    let join2 = t.jr("@u2:x");
    t.e.on_result(ActionResult::RemoveFailed {
        join: join2,
        failure: Failure::Permanent("user cannot be removed".into()),
    });
    assert!(t.pending("@u2:x").is_none());
}

#[tokio::test]
async fn challenge_sent_event_id_none_retries_twice() {
    let mut t = T::joined("").await;
    t.after(5_000);
    let reqs = t.take();
    assert!(reqs.iter().any(|r| matches!(r, Request::Challenge { .. })));

    t.e.on_result(sent(&t, &["@u:x"], None));
    assert_eq!(t.pending("@u:x").unwrap().extra.challenge_retries, 1);
    t.after(5_000);
    let reqs = t.take();
    assert!(reqs.iter().any(|r| matches!(r, Request::Challenge { .. })));

    t.e.on_result(sent(&t, &["@u:x"], None));
    assert_eq!(t.pending("@u:x").unwrap().extra.challenge_retries, 2);
    t.after(5_000);
    let reqs = t.take();
    assert!(reqs.iter().any(|r| matches!(r, Request::Challenge { .. })));

    t.e.on_result(sent(&t, &["@u:x"], None));
    assert_eq!(t.pending("@u:x").unwrap().extra.challenge_retries, 2);
    t.after(5_000);
    assert!(t.take().iter().all(|r| !matches!(r, Request::Challenge { .. })));
}

#[tokio::test]
async fn repeat_join_event_is_ignored_until_leave() {
    let mut t = T::new("");
    t.feed(vec![join("@user:x", "$j1", None)]).await;
    assert!(t.pending("@user:x").is_some());
    assert!(t.e.rooms.get(&room()).is_some_and(|r| r.joined.contains(&uid("@user:x"))));

    t.feed(vec![join("@user:x", "$j2", None)]).await;
    assert_eq!(t.pending("@user:x").unwrap().join_event_id.as_str(), "$j1");

    t.feed(vec![leave("@user:x", "$l1")]).await;
    assert!(!t.e.rooms.get(&room()).is_some_and(|r| r.joined.contains(&uid("@user:x"))));

    t.feed(vec![join("@user:x", "$j3", None)]).await;
    assert_eq!(t.pending("@user:x").unwrap().join_event_id.as_str(), "$j3");
}

#[tokio::test]
async fn direct_kick_and_ban_non_pending_user() {
    let mut t = T::new("");
    let target = uid("@target:x");
    t.e.test.powers.insert(target.clone(), 0);

    let reply = t.e.execute(&uid(ADMIN), Cmd::Kick(target.clone()), Some(room()), &room()).await.unwrap();
    assert_eq!(reply.plain, "removing @target:x");
    assert_eq!(moderates(&t.take()), vec![("@target:x".into(), false)]);

    let reply_ban = t.e.execute(&uid(ADMIN), Cmd::Ban { user: target.clone() }, Some(room()), &room()).await.unwrap();
    assert_eq!(reply_ban.plain, "banning @target:x");
    assert_eq!(moderates(&t.take()), vec![("@target:x".into(), true)], "one request each, sent at once");

    t.e.cfg = Arc::new(Config { bot: BotConfig { dry_run: true, ..t.e.cfg.bot.clone() }, ..(*t.e.cfg).clone() });
    let reply_dry = t.e.execute(&uid(ADMIN), Cmd::Kick(target.clone()), Some(room()), &room()).await.unwrap();
    assert_eq!(reply_dry.plain, "(dry-run) removing @target:x");
    assert!(moderates(&t.take()).is_empty());

    let reply_ban_dry =
        t.e.execute(&uid(ADMIN), Cmd::Ban { user: target.clone() }, Some(room()), &room()).await.unwrap();
    assert_eq!(reply_ban_dry.plain, "(dry-run) banning @target:x");
    assert!(moderates(&t.take()).is_empty());

    let err_self = t.e.execute(&uid(ADMIN), Cmd::Kick(uid(BOT)), Some(room()), &room()).await.unwrap_err();
    assert_eq!(err_self, "cannot moderate the bot itself");
    let err_admin = t.e.execute(&uid(ADMIN), Cmd::Ban { user: uid(ADMIN) }, Some(room()), &room()).await.unwrap_err();
    assert_eq!(err_admin, "cannot moderate a bot admin");

    t.e.cfg = Arc::new(Config { bot: BotConfig { dry_run: false, ..t.e.cfg.bot.clone() }, ..(*t.e.cfg).clone() });
    let mod_user = uid("@mod:x");
    let peer_mod = uid("@peer:x");
    let admin_target = uid("@admin_target:x");
    t.e.test.powers.insert(mod_user.clone(), 50);
    t.e.test.powers.insert(peer_mod.clone(), 50);
    t.e.test.powers.insert(admin_target.clone(), 100);
    let err_mod = t.e.execute(&mod_user, Cmd::Kick(peer_mod), Some(room()), &room()).await.unwrap_err();
    assert_eq!(err_mod, "insufficient power level to moderate this user");
    let err_admin_target =
        t.e.execute(&mod_user, Cmd::Ban { user: admin_target }, Some(room()), &room()).await.unwrap_err();
    assert_eq!(err_admin_target, "insufficient power level to moderate this user");

    t.e.test.fail_power_lookup = true;
    let err_lookup = t.e.execute(&mod_user, Cmd::Kick(target), Some(room()), &room()).await.unwrap_err();
    assert!(err_lookup.contains("power level lookup failed"));
}

/// A moderator's removal of a user who is not pending is audited from its own result. A
/// success counts in `stats`, but not toward a ban (no `kicks` row).
#[tokio::test]
async fn moderator_removal_results_are_audited_and_counted() {
    let (mut e, rec, audit) = logged();
    e.test.powers.insert(uid(ADMIN), 100);

    let target = uid("@target:x");
    e.test.powers.insert(target.clone(), 0);

    let reply = e.execute(&uid(ADMIN), Cmd::Kick(target.clone()), Some(room()), &room()).await.unwrap();
    assert_eq!(reply.plain, "removing @target:x");

    let done =
        |ban, result| ActionResult::Moderated { room: room(), user: target.clone(), ban, reply_room: room(), result };
    e.on_result(done(false, Ok(())));
    e.on_result(done(true, Err(Failure::Permanent("HTTP 403: Forbidden".into()))));
    e.on_result(done(true, Err(Failure::RateLimited { retry_after_ms: Some(1_000) })));
    audit.flush().await;

    let notices = rec.lock().unwrap().clone();
    let said = |text: &str| notices.iter().any(|r| matches!(r, Request::Notice { body, .. } if body.contains(text)));
    assert!(said("manually kicked by moderator"));
    assert!(said("manual ban failed: HTTP 403: Forbidden"));
    assert!(said("manual ban failed: rate limited; try again"));
    assert!(!said("raced with a pass"));
    assert_eq!(moderates(&notices), vec![("@target:x".into(), false)], "no retry after the 429");

    let counts = e.store.stats(None).unwrap();
    assert_eq!((counts.get("kicked"), counts.get("banned")), (Some(&1), None));
    assert_eq!(e.store.kicks_since(&room(), &target, 0).unwrap(), 0);
}

#[tokio::test]
async fn config_without_a_room_needs_an_admin_and_shows_bot_and_defaults() {
    let mut t = T::new("");
    let mod_user = uid("@mod:x");
    t.e.test.powers.insert(mod_user.clone(), 50);

    let err = t.e.execute(&mod_user, Cmd::Config { bot: true }, None, &room()).await.unwrap_err();
    assert_eq!(err, "only bot admins can view the bot configuration");

    let reply = t.e.execute(&uid(ADMIN), Cmd::Config { bot: true }, None, &room()).await.unwrap();
    assert!(reply.plain.contains("bot settings") && reply.plain.contains("defaults (from the config file)"));
    let reply = t.e.execute(&mod_user, Cmd::Config { bot: false }, Some(room()), &room()).await.unwrap();
    assert!(reply.plain.contains("mode = any"), "a room's settings need no admin");
}

#[tokio::test]
async fn self_and_admin_cannot_be_moderated_even_when_pending() {
    let mut t = T::new("");
    let admin_user = uid(ADMIN);
    let bot_user = uid(BOT);

    let make_pending = |user: OwnedUserId| Pending {
        room: room(),
        user,
        join_event_id: "$j1".try_into().unwrap(),
        joined_at: now_ms(),
        deadline: now_ms() + 60_000,
        mode: Mode::Any,
        required: 1,
        code: None,
        msg_count: 0,
        attempts: 0,
        challenge_event_id: None,
        left_at: None,
        needs_verify: false,
        extra: Extra::default(),
    };
    t.e.insert(make_pending(admin_user.clone()));
    t.e.insert(make_pending(bot_user.clone()));

    assert_eq!(t.e.entries[&T::key(ADMIN)].phase, Phase::Idle);
    assert_eq!(t.e.entries[&T::key(BOT)].phase, Phase::Idle);

    let err_kick_bot = t.e.execute(&admin_user, Cmd::Kick(bot_user.clone()), Some(room()), &room()).await.unwrap_err();
    assert_eq!(err_kick_bot, "cannot moderate the bot itself");

    let err_ban_bot =
        t.e.execute(&admin_user, Cmd::Ban { user: bot_user.clone() }, Some(room()), &room()).await.unwrap_err();
    assert_eq!(err_ban_bot, "cannot moderate the bot itself");

    let err_kick_admin =
        t.e.execute(&admin_user, Cmd::Kick(admin_user.clone()), Some(room()), &room()).await.unwrap_err();
    assert_eq!(err_kick_admin, "cannot moderate a bot admin");

    let err_ban_admin =
        t.e.execute(&admin_user, Cmd::Ban { user: admin_user.clone() }, Some(room()), &room()).await.unwrap_err();
    assert_eq!(err_ban_admin, "cannot moderate a bot admin");
}

#[tokio::test]
async fn a_gap_keeps_joined_members_so_a_profile_change_is_not_a_join() {
    let mut t = T::new("remember_passed = false");
    t.feed(vec![join("@u:x", "$j1", None)]).await;
    assert!(t.pending("@u:x").is_some());
    assert!(t.e.rooms.get(&room()).is_some_and(|r| r.joined.contains(&uid("@u:x"))));

    t.e.finish(&T::key("@u:x"), Resolution::Passed(PassedBy::Answered));
    assert!(t.pending("@u:x").is_none());
    assert!(t.e.rooms.get(&room()).is_some_and(|r| r.joined.contains(&uid("@u:x"))));

    t.feed(vec![Ev::Gap { room: room() }]).await;
    assert!(t.e.rooms.get(&room()).is_some_and(|r| r.joined.contains(&uid("@u:x"))));

    t.take();
    t.feed(vec![join("@u:x", "$j2", None)]).await;
    assert!(t.pending("@u:x").is_none(), "existing member profile update after gap must not re-challenge");
}

#[tokio::test]
async fn a_pending_users_prefixed_text_still_counts_as_an_answer() {
    let mut t = T::new("mode = \"code\"");
    t.feed(vec![join("@coder:x", "$j1", None)]).await;
    let code = t.pending("@coder:x").unwrap().code.clone().unwrap();

    let msg_body = format!(".hallpass {code}");
    t.feed(vec![text("@coder:x", "$m1", &msg_body)]).await;
    assert!(t.pending("@coder:x").is_none(), "prefixed code should pass challenge");

    let mut t2 = T::new("mode = \"count\"\ncount = 2");
    t2.feed(vec![join("@counter:x", "$j2", None)]).await;
    assert_eq!(t2.pending("@counter:x").unwrap().msg_count, 0);

    t2.feed(vec![text("@counter:x", "$m2", ".hallpass help")]).await;
    assert_eq!(t2.pending("@counter:x").unwrap().msg_count, 1, ".hallpass help should count towards message count");

    let mut t3 = T::new("mode = \"phrase\"\nphrase = \"open sesame\"");
    t3.feed(vec![join("@phraser:x", "$j3", None)]).await;
    assert!(t3.pending("@phraser:x").is_some());

    t3.feed(vec![text("@phraser:x", "$m3", ".hallpass open sesame")]).await;
    assert!(t3.pending("@phraser:x").is_none(), "prefixed phrase should pass challenge");
}

#[tokio::test]
async fn code_empty_reply_quote_does_not_pass() {
    let mut t = T::new("mode = \"code\"");
    t.feed(vec![join("@quoter:x", "$j1", None)]).await;
    let code = t.pending("@quoter:x").unwrap().code.clone().unwrap();

    let raw_reply = format!("> <@bot:x> code {code}\n\n");
    let stripped = text::strip_reply_fallback(&raw_reply);
    t.feed(vec![text("@quoter:x", "$m1", stripped)]).await;
    assert!(t.pending("@quoter:x").is_some(), "quote-only reply fallback must not pass challenge");
}

#[tokio::test]
async fn on_power_levels_reports_missing_ban_when_ban_after_is_set() {
    let (actions, rec) = Actions::recording(BOT.try_into().unwrap());
    let (_tx, rx) = mpsc::channel(1024);
    let audit = Audit::start(Some(actions.clone()), Some("!log:x".try_into().unwrap()), Duration::from_secs(3600));
    let c = config("ban_after = 1");
    let mut e = Engine::new(Arc::new(c), Store::memory().unwrap(), actions, audit.clone(), rx).unwrap();
    e.checked_rooms = true;

    let pl_json = serde_json::json!({
        "users": {
            BOT: 20
        },
        "kick": 10,
        "ban": 50,
        "redact": 10,
    });
    let content: matrix_sdk::ruma::events::room::power_levels::RoomPowerLevelsEventContent =
        serde_json::from_value(pl_json).unwrap();
    let rules = matrix_sdk::ruma::RoomVersionId::V11.rules().unwrap().authorization;
    let pl = RoomPowerLevels::new(
        matrix_sdk::ruma::events::room::power_levels::RoomPowerLevelsSource::Original(content),
        &rules,
        vec![],
    );
    e.test.room_power_levels.insert(room(), pl);

    e.on_power_levels(&room()).await;
    audit.flush().await;

    let reqs = std::mem::take(&mut *rec.lock().unwrap());
    let notice = reqs
        .iter()
        .find(|r| matches!(r, Request::Notice { room, body, .. } if room.as_str() == "!log:x" && body.contains("missing power")))
        .expect("missing power audit notice");
    if let Request::Notice { body, .. } = notice {
        assert!(body.contains("the bot cannot ban; raise its power level"));
    } else {
        panic!("expected notice");
    }
}

/// Ban requested while a kick is in flight: one ban follows, one removal is counted.
#[tokio::test]
async fn ban_during_kick_upgrades_once() {
    let mut t = T::joined("").await;
    assert_eq!(removes(&t.lapse()), vec![("@u:x".into(), false)]);
    t.e.execute(&uid(ADMIN), Cmd::Ban { user: uid("@u:x") }, Some(room()), &room()).await.unwrap();
    assert!(removes(&t.take()).is_empty(), "no second request while the kick is in flight");
    let jr = t.jr("@u:x");
    t.e.on_result(ActionResult::Removed { join: jr.clone(), banned: false, counts: true });
    assert_eq!(removes(&t.take()), vec![("@u:x".into(), true)]);
    let jr = t.jr("@u:x");
    t.e.on_result(ActionResult::Removed { join: jr, banned: true, counts: true });
    assert!(t.pending("@u:x").is_none());
    assert_eq!(t.e.store.kicks_since(&room(), &uid("@u:x"), 0).unwrap(), 1);
}

#[tokio::test]
async fn moderate_user_in_progress_and_verifying() {
    let mut t = T::new("");
    let u = uid("@target:x");
    let admin = uid(ADMIN);
    t.feed(vec![join("@target:x", "$j1", None)]).await;
    assert!(t.pending("@target:x").is_some());

    {
        let e = t.e.entries.get_mut(&T::key("@target:x")).unwrap();
        e.phase = Phase::Removing;
        e.p.extra.force_ban = false;
    }

    let err = t.e.execute(&admin, Cmd::Kick(u.clone()), Some(room()), &room()).await.unwrap_err();
    assert_eq!(err, "removal of @target:x is already in progress");

    let res_ban = t.e.execute(&admin, Cmd::Ban { user: u.clone() }, Some(room()), &room()).await;
    assert!(res_ban.is_ok());
    assert!(t.e.entries.get(&T::key("@target:x")).unwrap().p.extra.force_ban);

    {
        let e = t.e.entries.get_mut(&T::key("@target:x")).unwrap();
        e.phase = Phase::Removing;
    }

    let err_ban = t.e.execute(&admin, Cmd::Ban { user: u.clone() }, Some(room()), &room()).await.unwrap_err();
    assert_eq!(err_ban, "removal of @target:x is already in progress");

    {
        let e = t.e.entries.get_mut(&T::key("@target:x")).unwrap();
        e.phase = Phase::Verifying;
        e.p.extra.force_ban = false;
        e.p.needs_verify = true;
        e.p.extra.add_utd(OwnedEventId::try_from("$ev").unwrap());
    }
    let _ = t.take();

    let res_kick = t.e.execute(&admin, Cmd::Kick(u.clone()), Some(room()), &room()).await;
    assert!(res_kick.is_ok());

    let reqs = t.take();
    assert!(!reqs.iter().any(|r| matches!(r, Request::Remove { .. })));

    let entry = t.e.entries.get(&T::key("@target:x")).unwrap();
    assert!(!entry.p.needs_verify);
    assert!(entry.p.extra.utd.is_empty());
    assert_eq!(entry.p.extra.fail_reason.as_deref(), Some("kicked by @admin:x"));
}

#[tokio::test]
async fn reload_config_succeeds_with_default_state_dir() {
    let mut t = T::new("");
    let mut explicit_cfg = config("");
    explicit_cfg.bot.state_dir = Some(PathBuf::from("./data"));
    assert!(t.e.reload_config(explicit_cfg).await.is_ok());

    let mut diff_cfg = config("");
    diff_cfg.bot.state_dir = Some(PathBuf::from("./other_data"));
    let err = t.e.reload_config(diff_cfg).await.unwrap_err();
    assert_eq!(err, "immutable identity fields changed");
}

#[tokio::test]
async fn shared_notice_shows_the_full_timeout() {
    let text = format!(
        r#"
[matrix]
homeserver = "https://x"
user_id = "{BOT}"

[bot]
admins = ["{ADMIN}"]
control_room = "!control:x"
max_pending_per_room = 10
admin_room_only = false

[[room]]
id = "{ROOM}"
timeout = "10m"
mode = "count"
count = 3
"#
    );
    let c: Config = toml::from_str(&text).unwrap();
    let mut t = T::with_config(c);
    t.e.test.batch_window = None;
    t.feed(vec![join("@u1:x", "$j1", None), join("@u2:x", "$j2", None)]).await;
    let reqs = t.take();
    assert!(!reqs.iter().any(|r| matches!(r, Request::Challenge { .. })));

    for user in ["@u1:x", "@u2:x"] {
        let entry = t.e.entries.get_mut(&T::key(user)).unwrap();
        entry.p.joined_at -= 2_000;
        entry.p.deadline -= 2_000;
    }

    if let Some(q) = t.e.room_mut(&room()).queue.as_mut() {
        q.since = Instant::now().checked_sub(Duration::from_secs(2)).unwrap();
    }
    t.e.flush_challenges();
    let reqs = t.take();
    let challenge = reqs.iter().find(|r| matches!(r, Request::Challenge { .. })).expect("challenge sent");
    if let Request::Challenge { body, html, .. } = challenge {
        assert!(body.contains("within 10m"));
        assert!(!body.contains("9m58s"));
        let h = html.as_ref().expect("html");
        assert!(h.contains("<b>10m</b>"));
    } else {
        panic!("expected challenge request");
    }
}

#[tokio::test]
async fn control_room_moderator_cannot_act_on_other_watched_room_without_target_pl() {
    let mut t = T::new("");
    let control: OwnedRoomId = "!control:x".try_into().unwrap();
    t.e.room_mut(&control).power_cache = Some(make_pl(serde_json::json!({ "@ctrl_mod:x": 50 })));
    t.e.room_mut(&room()).power_cache = Some(make_pl(serde_json::json!({})));

    t.feed(vec![join("@u:x", "$j1", None)]).await;
    t.take();
    t.feed(vec![text_in("!control:x", "@ctrl_mod:x", "$c1", ".hallpass pass !room:x @u:x")]).await;
    let reqs = t.take();
    assert!(!reqs.iter().any(|r| matches!(r, Request::Notice { .. })));
    assert!(t.pending("@u:x").is_some(), "control room mod without target PL must not pass user");
}

#[tokio::test]
async fn log_room_only_rejects_commands() {
    let text_cfg = format!(
        r#"
[matrix]
homeserver = "https://x"
user_id = "{BOT}"

[bot]
admins = ["{ADMIN}"]
log_room = "!log:x"

[[room]]
id = "{ROOM}"
timeout = "1m"
"#
    );
    let c: Config = toml::from_str(&text_cfg).unwrap();
    let mut t = T::with_config(c);
    t.feed(vec![text_in("!log:x", ADMIN, "$c1", ".hallpass status !room:x")]).await;
    assert!(!t.take().iter().any(|r| matches!(r, Request::Notice { .. })));
}

#[tokio::test]
async fn watched_room_mod_cannot_view_global_stats_or_room_list() {
    let mut t = T::new("");
    t.e.room_mut(&room()).power_cache = Some(make_pl(serde_json::json!({ "@mod:x": 50 })));

    t.feed(vec![text_in("!control:x", "@mod:x", "$c1", ".hallpass stats !room:x all")]).await;
    assert!(!t.take().iter().any(|r| matches!(r, Request::Notice { .. })));

    t.feed(vec![text_in("!control:x", ADMIN, "$c1b", ".hallpass stats !room:x all")]).await;
    let reqs = t.take();
    assert!(
        reqs.iter().any(|r| matches!(r, Request::Notice { body, .. } if body.starts_with("usage: .hallpass stats ")))
    );

    t.feed(vec![text_in("!control:x", "@mod:x", "$c2", ".hallpass rooms !room:x")]).await;
    let reqs = t.take();
    assert!(reqs.iter().any(
        |r| matches!(r, Request::Notice { body, .. } if body.contains("only bot admins can list all watched rooms"))
    ));
}

/// `--dry-run` is not in the config file, so a reload keeps it on.
#[tokio::test]
async fn reload_keeps_cli_dry_run_on() {
    let mut t = T::new("");
    t.e.cli_dry_run = true;
    t.e.reload_config(config("")).await.unwrap();
    assert!(t.e.cfg.bot.dry_run);
}

/// A TOML `dry_run = true` that the operator sets back to false takes effect on reload.
#[tokio::test]
async fn reload_turns_toml_dry_run_off() {
    let mut t = T::new("");
    let mut on = config("");
    on.bot.dry_run = true;
    t.e.reload_config(on).await.unwrap();
    assert!(t.e.cfg.bot.dry_run);
    t.e.reload_config(config("")).await.unwrap();
    assert!(!t.e.cfg.bot.dry_run);
}

#[tokio::test]
async fn dry_run_does_not_redact_replies() {
    let mut t = T::new("mode = \"code\"\nredact_replies = true\ndry_run = true");
    t.feed(vec![join("@u:x", "$j1", None)]).await;
    let code = t.pending("@u:x").unwrap().code.clone().unwrap();
    t.take();
    t.feed(vec![text("@u:x", "$a1", &code)]).await;
    assert!(t.pending("@u:x").is_none());
    assert!(!t.take().iter().any(|r| matches!(r, Request::Redact { .. })));
}

/// Joiners past twice the cap stay tracked, so a rate-limited kick is retried.
#[tokio::test]
async fn joins_past_twice_cap_are_tracked_and_retried() {
    let mut t = T::new("");
    // max_pending_per_room = 3
    for i in 0..6 {
        t.feed(vec![join(&format!("@u{i}:x"), &format!("$j{i}"), None)]).await;
    }
    t.take();
    t.feed(vec![join("@raider:x", "$jr", None)]).await;
    assert!(t.pending("@raider:x").is_some_and(|p| p.extra.overflow));
    t.after(0);
    assert!(removes(&t.take()).contains(&("@raider:x".into(), false)));
    let jr = t.jr("@raider:x");
    t.e.on_result(ActionResult::RemoveFailed {
        join: jr,
        failure: Failure::RateLimited { retry_after_ms: Some(1_000) },
    });
    assert!(t.pending("@raider:x").is_some());
    t.after(2_000);
    assert!(removes(&t.take()).contains(&("@raider:x".into(), false)));
}

#[tokio::test]
async fn scan_and_decrypt_retries_have_separate_limits() {
    let mut t = T::new("mode = \"code\"");
    t.feed(vec![join("@u:x", "$j1", None)]).await;
    t.feed(vec![Ev::Gap { room: room() }, utd_msg("@u:x", "$u1")]).await;
    t.after(61_000);
    for _ in 0..MAX_SCAN_RETRIES {
        t.e.on_result(ActionResult::Verified {
            join: t.jr("@u:x"),
            events: vec![],
            scan_complete: false,
            scan_exhausted: false,
        });
        t.after(120_000);
    }
    // Scan succeeds on the 4th attempt, but $u1 is still UTD.
    t.e.on_result(verified(t.jr("@u:x"), vec![]));
    let e = t.e.entries.get(&T::key("@u:x")).expect("must still get UTD retries");
    assert_eq!(e.utd_failures, 1);
}

#[tokio::test]
async fn scan_exhausted_removal_redacts_challenge() {
    let mut t = T::new("mode = \"code\"");
    t.feed(vec![join("@u:x", "$j1", None), Ev::Gap { room: room() }]).await;
    t.after(0);
    t.e.on_result(sent(&t, &["@u:x"], Some("$chal")));
    t.take();
    t.after(61_000);
    let join = t.jr("@u:x");
    t.e.on_result(ActionResult::Verified {
        join: join.clone(),
        events: vec![],
        scan_complete: false,
        scan_exhausted: true,
    });
    assert_eq!(removes(&t.take()), vec![("@u:x".into(), false)]);
    let join = t.jr("@u:x");
    t.e.on_result(ActionResult::Removed { join, banned: false, counts: true });
    assert!(t.pending("@u:x").is_none());
    let reqs = t.take();
    assert!(
        reqs.iter().any(
            |r| matches!(r, Request::Redact { ids, .. } if ids == &vec![OwnedEventId::try_from("$chal").unwrap()])
        )
    );
}

#[tokio::test]
async fn reload_config_cleans_up_removed_room_state() {
    let mut t = T::new("");
    t.feed(vec![join("@u:x", "$j1", None)]).await;
    assert!(!t.e.rooms[&room()].joined.is_empty());
    let mut new_cfg = config("");
    new_cfg.rooms.clear();
    t.e.reload_config(new_cfg).await.unwrap();
    assert!(!t.e.rooms.contains_key(&room()), "joined members, sync flags and the queue go with the room");
}

#[tokio::test]
async fn queued_batches_are_capped_per_turn() {
    let mut t = T::new("");
    let (tx, mut rx) = mpsc::channel(64);
    for i in 0..20 {
        tx.send(synced(vec![], false, &format!("t{i}"))).await.unwrap();
    }
    let first = rx.recv().await.unwrap();
    t.e.on_batches(first, &mut rx).await;
    // Batches t0..t7 were handled; the other 12 wait for the next turn, after timers.
    assert_eq!(t.e.sync_token().as_deref(), Some("t7"));
    assert_eq!(rx.len(), 12);
}

#[tokio::test]
async fn drain_loop_pings_watchdog() {
    let mut t = T::new("");
    t.e.last_ping = Instant::now().checked_sub(WATCHDOG_EVERY * 2).expect("monotonic clock far enough along");
    // A batch with events pings between them, not only at the end of the loop turn.
    t.feed(vec![join("@u:x", "$j", None)]).await;
    assert!(t.e.last_ping.elapsed() < WATCHDOG_EVERY);
}

/// A kick that landed with its result lost: after a restart the retry finds the user
/// gone, and that still counts as a kick.
#[tokio::test]
async fn notmember_after_sent_kick_counts() {
    let dir = TempDir::new("sent");
    {
        let mut t = T::on(&dir.db(), "ban_after = 2");
        t.feed(vec![join("@u:x", "$j", None)]).await;
        t.after(61_000);
        assert!(t.take().iter().any(|r| matches!(r, Request::Remove { .. })));
        // Saved before the request left, so a crash now keeps it.
        assert_eq!(t.e.store.load_pending().unwrap()[0].extra.removal, RemoveState::Sending);
    }
    let mut t = T::on(&dir.db(), "ban_after = 2");
    assert_eq!(removes(&t.lapse()), vec![("@u:x".into(), false)]);
    t.e.on_result(ActionResult::NotMember { join: t.jr("@u:x") });
    assert!(!t.e.entries.contains_key(&T::key("@u:x")));
    assert_eq!(kicks(&t, "@u:x"), 1);
    let counts = t.e.store.stats(None).unwrap();
    assert_eq!((counts["timed_out"], counts["kicked"]), (1, 1));
}

/// A first attempt that finds nobody is a user who left: tombstone, no kick on record.
#[tokio::test]
async fn notmember_on_first_kick_keeps_the_tombstone() {
    let mut t = T::joined("").await;
    t.lapse();
    t.e.on_result(ActionResult::NotMember { join: t.jr("@u:x") });
    let p = t.pending("@u:x").unwrap();
    assert!(p.left_at.is_some());
    assert_eq!(p.extra.removal, RemoveState::Idle);
    assert_eq!(t.e.store.kicks_since(&room(), &uid("@u:x"), 0).unwrap(), 0);
}

/// A moderator's ban asked for during an in-flight kick still goes out when the kick
/// finds nobody, since bans skip the membership check.
#[tokio::test]
async fn moderator_ban_is_sent_when_the_kick_finds_nobody() {
    let mut t = T::joined("").await;
    t.lapse();
    t.e.execute(&uid(ADMIN), Cmd::Ban { user: uid("@u:x") }, Some(room()), &room()).await.unwrap();
    t.e.on_result(ActionResult::NotMember { join: t.jr("@u:x") });
    assert_eq!(removes(&t.take()), vec![("@u:x".into(), true)]);
    t.e.on_result(removed_result(&t, "@u:x", true));
    assert!(t.pending("@u:x").is_none());
    assert_eq!(t.e.store.kicks_since(&room(), &uid("@u:x"), 0).unwrap(), 1);
}

/// A moderator's ban and the reason for the removal are saved: after a restart the
/// removal is still a ban and records no second `timed_out`.
#[tokio::test]
async fn force_ban_survives_restart() {
    let dir = TempDir::new("forceban");
    {
        let mut t = T::on(&dir.db(), "");
        t.feed(vec![join("@u:x", "$j", None)]).await;
        t.after(61_000);
        t.e.execute(&uid(ADMIN), Cmd::Ban { user: uid("@u:x") }, Some(room()), &room()).await.unwrap();
    }
    let mut t = T::on(&dir.db(), "");
    let p = t.pending("@u:x").unwrap();
    assert!(p.extra.force_ban);
    assert_eq!(p.extra.fail_reason.as_deref(), Some("banned by @admin:x"));
    assert_eq!(removes(&t.lapse()), vec![("@u:x".into(), true)]);
    assert_eq!(t.e.store.stats(None).unwrap()["timed_out"], 1);
}

/// The kick landed and the follow-up ban is refused: finish as kicked, no second kick.
#[tokio::test]
async fn ban_without_power_after_a_landed_kick_finishes_as_kicked() {
    let mut t = T::new("");
    t.e.audit = Audit::start(Some(t.e.actions.clone()), Some("!log:x".try_into().unwrap()), Duration::from_secs(3600));
    t.feed(vec![join("@u:x", "$j", None)]).await;
    t.after(61_000);
    t.e.execute(&uid(ADMIN), Cmd::Ban { user: uid("@u:x") }, Some(room()), &room()).await.unwrap();
    t.e.on_result(removed_result(&t, "@u:x", false));
    t.take();
    t.e.on_result(ActionResult::NoPower { join: t.jr("@u:x"), banning: true });
    let reqs = t.flushed().await;
    assert!(removes(&reqs).is_empty(), "no second kick: {reqs:?}");
    assert!(t.pending("@u:x").is_none());
    assert_eq!(t.e.store.kicks_since(&room(), &uid("@u:x"), 0).unwrap(), 1);
    assert!(reqs.iter().any(|r| matches!(r, Request::Notice { body, .. } if body.contains("cannot ban"))), "{reqs:?}");
}

/// A moderator's ban applies to a raid-overflow joiner, whose kicks never escalate.
#[tokio::test]
async fn overflow_entry_honours_force_ban() {
    let mut t = T::new("");
    let joins: Vec<Ev> = (0..4).map(|i| join(&format!("@u{i}:x"), &format!("$j{i}"), None)).collect();
    t.feed(joins).await;
    t.e.execute(&uid(ADMIN), Cmd::Ban { user: uid("@u3:x") }, Some(room()), &room()).await.unwrap();
    t.after(1);
    assert_eq!(removes(&t.take()), vec![("@u3:x".into(), true)]);
}

/// A late result from an older attempt must not touch the live one.
#[tokio::test]
async fn a_rate_limit_result_for_an_old_attempt_is_dropped() {
    let mut t = T::joined("").await;
    t.lapse();
    let old = t.jr("@u:x");
    t.e.on_result(ActionResult::RemoveFailed {
        join: old.clone(),
        failure: Failure::RateLimited { retry_after_ms: Some(5_000) },
    });
    t.after(10_000);
    assert_eq!(removes(&t.take()).len(), 1, "retried");
    let live = t.jr("@u:x");
    assert_eq!(live.attempt, old.attempt + 1);
    let deadline = t.pending("@u:x").unwrap().deadline;
    t.e.on_result(ActionResult::RemoveFailed {
        join: old,
        failure: Failure::RateLimited { retry_after_ms: Some(5_000) },
    });
    let e = &t.e.entries[&T::key("@u:x")];
    assert_eq!((e.phase, e.p.deadline), (Phase::Removing, deadline));
    t.e.on_result(ActionResult::Removed { join: live, banned: false, counts: true });
    assert!(t.pending("@u:x").is_none());
}

/// The episode ends once the room is down to half the cap.
#[tokio::test]
async fn raid_ends_at_half_the_cap() {
    let mut t = T::new("");
    set_cap(&mut t, 4);
    let joins: Vec<Ev> = (1..=5).map(|i| join(&format!("@u{i}:x"), &format!("$j{i}"), None)).collect();
    t.feed(joins).await;
    assert!(t.e.overflowing(&room()));
    t.after(0);
    assert_eq!(challenges(&t.take()).iter().map(|c| c.0).sum::<usize>(), 4, "the overflow user gets none");
    for i in 1..=2 {
        t.feed(vec![text(&format!("@u{i}:x"), &format!("$m{i}"), "hi")]).await;
    }
    assert!(t.e.overflowing(&room()), "three pending: still above half the cap");
    t.feed(vec![text("@u3:x", "$m3", "hi")]).await;
    assert!(!t.e.overflowing(&room()), "two pending: down to half the cap");
}

/// With a cap of 1, half the cap is 0: the episode ends when the room is empty.
#[tokio::test]
async fn raid_episode_ends_with_cap_one() {
    let mut t = T::new("");
    set_cap(&mut t, 1);
    t.feed(vec![join("@u1:x", "$j1", None), join("@u2:x", "$j2", None)]).await;
    assert!(t.e.overflowing(&room()));
    t.feed(vec![text("@u1:x", "$m", "hi")]).await;
    assert!(t.e.overflowing(&room()), "u2 is still pending");
    t.after(1);
    t.e.on_result(removed_result(&t, "@u2:x", false));
    assert!(!t.e.overflowing(&room()));
}

/// A rejoin that gets a fresh notice starts its retries and notice time over.
#[tokio::test]
async fn rejoin_resets_challenge_retries_and_notice_time() {
    let mut t = T::joined("").await;
    t.run(0);
    t.e.on_result(sent(&t, &["@u:x"], Some("$c")));
    {
        let e = t.e.entries.get_mut(&T::key("@u:x")).unwrap();
        e.p.extra.challenge_retries = 2;
        e.p.extra.notified_at -= RENOTIFY_MS + 1;
    }
    t.feed(vec![leave("@u:x", "$l")]).await;
    t.feed(vec![join("@u:x", "$j2", Some(Membership::Leave))]).await;
    let p = t.pending("@u:x").unwrap();
    assert_eq!((p.extra.challenge_retries, p.extra.notified_at), (0, 0));
    assert!(p.challenge_event_id.is_none());
    let saved = &t.e.store.load_pending().unwrap()[0];
    assert_eq!((saved.extra.challenge_retries, saved.extra.notified_at), (0, 0));
    t.after(0);
    assert_eq!(challenges(&t.take()).iter().map(|c| c.0).sum::<usize>(), 1, "notice queued again");
}

/// A reload that drops a room forgets its entries and counters, but redacts nothing: the
/// rows keep their notice and replies, and a room that returns needs them.
#[tokio::test]
async fn dropping_a_room_forgets_entries_and_redacts_nothing() {
    let mut t = T::new("mode = \"code\"\nredact_replies = true");
    t.feed(vec![join("@u:x", "$j", None)]).await;
    t.after(0);
    t.e.on_result(sent(&t, &["@u:x"], Some("$c")));
    t.feed(vec![text("@u:x", "$a1", "wrong")]).await;
    assert_eq!(t.pending("@u:x").unwrap().extra.replies.len(), 1);
    t.e.room_mut(&room()).overflowing = true;
    t.take();
    let mut new_cfg = config("");
    new_cfg.rooms.clear();
    t.e.reload_config(new_cfg).await.unwrap();
    assert!(!t.take().iter().any(|r| matches!(r, Request::Redact { .. })));
    assert!(t.pending("@u:x").is_none());
    assert!(!t.e.rooms.contains_key(&room()), "the counters go with the room");
    let row = &t.e.store.load_pending().unwrap()[0];
    assert_eq!(row.challenge_event_id.as_ref().map(|e| e.as_str()), Some("$c"));
    assert_eq!(row.extra.replies.len(), 1);
}

/// The 429 clock starts at the first 429 and is not restarted by later ones.
#[tokio::test]
async fn rate_limit_clock_starts_at_the_first_429() {
    let mut t = T::joined("").await;
    t.after(61_000);
    assert_eq!(t.e.entries[&T::key("@u:x")].limited_since, 0);
    let limited = Failure::RateLimited { retry_after_ms: Some(1_000) };
    t.e.on_result(ActionResult::RemoveFailed { join: t.jr("@u:x"), failure: limited.clone() });
    let first = t.e.entries[&T::key("@u:x")].limited_since;
    assert_ne!(first, 0, "set by the first 429");
    t.after(7_000);
    t.e.on_result(ActionResult::RemoveFailed { join: t.jr("@u:x"), failure: limited });
    assert_eq!(t.e.entries[&T::key("@u:x")].limited_since, first);
}

#[test]
fn challenge_queue_lists_each_waiting_user_once_in_order() {
    let mut q = ChallengeQueue::from_users(Vec::new());
    for u in ["@a:x", "@b:x", "@a:x", "@c:x"] {
        q.push(uid(u), ());
    }
    q.drop_user(&uid("@b:x"));
    q.push(uid("@b:x"), ());
    q.drop_user(&uid("@c:x"));
    assert_eq!(q.into_users(), vec![uid("@a:x"), uid("@b:x")]);
}

/// One notice can cover several joiners: it is redacted when the last of them resolves.
#[tokio::test]
async fn a_shared_challenge_is_redacted_when_its_last_user_resolves() {
    let mut t = T::new("");
    t.feed(vec![join("@u1:x", "$j1", None), join("@u2:x", "$j2", None)]).await;
    t.run(0);
    t.e.on_result(sent(&t, &["@u1:x", "@u2:x"], Some("$c")));
    t.feed(vec![text("@u1:x", "$m1", "hi")]).await;
    assert!(!redacts(&t.take(), "$c"));
    t.feed(vec![text("@u2:x", "$m2", "hi")]).await;
    assert!(redacts(&t.take(), "$c"));
    assert!(t.e.challenge_refs.is_empty());
}

/// The kick's leave event tombstones the entry; a moderator's ban that then fails is
/// still retried, and the removal counts once.
#[tokio::test]
async fn ban_after_a_landed_kick_is_retried() {
    let mut t = T::joined("").await;
    t.lapse();
    t.e.execute(&uid(ADMIN), Cmd::Ban { user: uid("@u:x") }, Some(room()), &room()).await.unwrap();
    t.feed(vec![leave_by(BOT, "@u:x", "$l")]).await;
    assert!(t.pending("@u:x").unwrap().left_at.is_some());
    t.e.on_result(removed_result(&t, "@u:x", false));
    assert_eq!(removes(&t.take()), vec![("@u:x".into(), true)]);
    t.e.on_result(ActionResult::RemoveFailed { join: t.jr("@u:x"), failure: lost("HTTP 502", true) });
    t.after(31_000);
    assert_eq!(removes(&t.take()), vec![("@u:x".into(), true)], "the ban is retried");
    t.e.on_result(removed_result(&t, "@u:x", true));
    assert!(t.pending("@u:x").is_none());
    assert_eq!(kicks(&t, "@u:x"), 1);
}

/// A kick whose result was lost counts when the bot's own leave event arrives. A leave
/// by the user proves nothing and keeps the tombstone.
#[tokio::test]
async fn lost_kick_result_counts_on_the_bots_leave_event() {
    let mut t = T::new("");
    t.feed(vec![join("@u:x", "$j", None), join("@v:x", "$k", None)]).await;
    t.lapse();
    for user in ["@u:x", "@v:x"] {
        t.e.on_result(ActionResult::RemoveFailed { join: t.jr(user), failure: lost("timed out", true) });
    }
    t.feed(vec![leave("@v:x", "$lv")]).await;
    assert!(t.pending("@v:x").unwrap().left_at.is_some());
    assert_eq!(kicks(&t, "@v:x"), 0);
    t.feed(vec![leave_by(BOT, "@u:x", "$lu")]).await;
    assert!(t.pending("@u:x").is_none());
    assert_eq!(kicks(&t, "@u:x"), 1);
}

/// The kick landed, its result was lost, and a moderator asked for a ban: the ban goes out.
#[tokio::test]
async fn lost_kick_result_still_sends_the_moderators_ban() {
    let mut t = T::joined("").await;
    t.lapse();
    t.e.execute(&uid(ADMIN), Cmd::Ban { user: uid("@u:x") }, Some(room()), &room()).await.unwrap();
    t.e.on_result(ActionResult::RemoveFailed { join: t.jr("@u:x"), failure: lost("timed out", true) });
    t.feed(vec![leave_by(BOT, "@u:x", "$l")]).await;
    assert_eq!(removes(&t.take()), vec![("@u:x".into(), true)]);
    t.e.on_result(removed_result(&t, "@u:x", true));
    assert!(t.pending("@u:x").is_none());
    assert_eq!(kicks(&t, "@u:x"), 1);
}

/// A permanent failure or a give-up after the kick landed finishes as a kick, not a drop.
#[tokio::test]
async fn failures_after_a_landed_kick_finish_as_kicked() {
    let mut t = T::new("");
    t.feed(vec![join("@u:x", "$j", None), join("@v:x", "$k", None)]).await;
    t.lapse();
    for user in ["@u:x", "@v:x"] {
        t.e.execute(&uid(ADMIN), Cmd::Ban { user: uid(user) }, Some(room()), &room()).await.unwrap();
        t.e.on_result(removed_result(&t, user, false));
    }
    let permanent = Failure::Permanent("HTTP 403: Forbidden".into());
    t.e.on_result(ActionResult::RemoveFailed { join: t.jr("@u:x"), failure: permanent });
    assert!(t.pending("@u:x").is_none());
    assert_eq!(kicks(&t, "@u:x"), 1);

    t.e.entries.get_mut(&T::key("@v:x")).unwrap().p.extra.remove_failures = MAX_REMOVE_FAILURES - 1;
    t.e.on_result(ActionResult::RemoveFailed { join: t.jr("@v:x"), failure: lost("HTTP 502", true) });
    assert!(t.pending("@v:x").is_none());
    assert_eq!(kicks(&t, "@v:x"), 1);
}

/// A failure before the request left must not leave the removal marked sent: a later
/// not-member result would count a kick that never happened.
#[tokio::test]
async fn removal_state_is_restored_when_nothing_was_sent() {
    let mut t = T::joined("").await;
    t.lapse();
    assert_eq!(t.pending("@u:x").unwrap().extra.removal, RemoveState::Sending);
    t.e.on_result(ActionResult::RemoveFailed { join: t.jr("@u:x"), failure: lost("power_levels timed out", false) });
    assert_eq!(t.pending("@u:x").unwrap().extra.removal, RemoveState::Idle);
    t.after(31_000);
    t.take();
    t.e.on_result(ActionResult::NotMember { join: t.jr("@u:x") });
    assert!(t.pending("@u:x").unwrap().left_at.is_some(), "a tombstone, not a counted kick");
    assert_eq!(kicks(&t, "@u:x"), 0);

    // A failure after the request left keeps it marked, and a retry then counts a gone user.
    t.feed(vec![join("@w:x", "$w", None)]).await;
    t.lapse();
    t.e.on_result(ActionResult::RemoveFailed { join: t.jr("@w:x"), failure: lost("timed out", true) });
    assert_eq!(t.pending("@w:x").unwrap().extra.removal, RemoveState::Sending);
    t.after(31_000);
    t.take();
    t.e.on_result(ActionResult::NotMember { join: t.jr("@w:x") });
    assert!(t.pending("@w:x").is_none(), "finished as a kick");
    assert_eq!(kicks(&t, "@w:x"), 1);
}

/// The bot's leave event arrives before the kick's result: the result finishes the
/// entry, and the kick counts once.
#[tokio::test]
async fn leave_event_before_the_kick_result_counts_once() {
    let mut t = T::joined("").await;
    t.lapse();
    t.feed(vec![leave_by(BOT, "@u:x", "$l")]).await;
    assert!(t.pending("@u:x").is_some(), "the in-flight result decides");
    t.e.on_result(removed_result(&t, "@u:x", false));
    assert!(t.pending("@u:x").is_none());
    assert_eq!(kicks(&t, "@u:x"), 1);
    assert!(removes(&t.take()).is_empty());
    let counts = t.e.store.stats(Some(&room())).unwrap();
    assert_eq!((counts.get("kicked"), counts.get("left"), counts.get("removed_by_other")), (Some(&1), None, None));
}

/// A pending user who leaves counts once as `left`, through a leave and rejoin loop.
#[tokio::test]
async fn a_pending_user_who_leaves_counts_once_as_left() {
    let mut t = T::joined("").await;
    t.feed(vec![leave("@u:x", "$l1")]).await;
    t.feed(vec![join("@u:x", "$j2", Some(Membership::Leave))]).await;
    t.feed(vec![leave("@u:x", "$l2")]).await;
    let counts = t.e.store.stats(Some(&room())).unwrap();
    assert_eq!((counts.get("left"), counts.get("removed_by_other")), (Some(&1), None));
}

/// Someone else's kick of a pending user counts as `removed_by_other`, not as the bot's kick.
#[tokio::test]
async fn another_users_kick_counts_as_removed_by_other() {
    let mut t = T::joined("").await;
    t.feed(vec![leave_by("@mod:x", "@u:x", "$l")]).await;
    let counts = t.e.store.stats(Some(&room())).unwrap();
    assert_eq!((counts.get("removed_by_other"), counts.get("left"), counts.get("kicked")), (Some(&1), None, None));
}

/// A dry-run timeout counts `would_kick`, and no kick.
#[tokio::test]
async fn dry_run_timeout_counts_would_kick() {
    let mut t = T::joined("dry_run = true").await;
    t.after(61_000);
    let counts = t.e.store.stats(Some(&room())).unwrap();
    assert_eq!((counts.get("timed_out"), counts.get("would_kick"), counts.get("kicked")), (Some(&1), Some(&1), None));
    let line = report::format_stats_line("r", 0, &counts);
    assert!(line.ends_with("0 removed by others, 1 would kick"), "{line}");
}

/// An unreadable `recent_commands` row fails the start, as other stored settings do;
/// one that no longer parses is skipped.
#[tokio::test]
async fn unreadable_recent_commands_fail_the_start() {
    let start = |store: Store| {
        let (actions, _rec) = Actions::recording(BOT.try_into().unwrap());
        let (_tx, rx) = mpsc::channel(1024);
        Engine::new(Arc::new(config("")), store, actions, Audit::noop(), rx)
    };
    let store = Store::memory().unwrap();
    store.exec("INSERT INTO meta(key, value) VALUES ('recent_commands', x'00ff');");
    assert!(start(store).is_err());
    let store = Store::memory().unwrap();
    store.exec("INSERT INTO meta(key, value) VALUES ('recent_commands', 'not json');");
    assert!(start(store).unwrap().recent_commands.is_empty());
}

/// Rows with times no clock can have are skipped at the start: the engine's time
/// arithmetic would overflow on them.
#[tokio::test]
async fn implausible_stored_times_are_dropped_at_start() {
    let store = Store::memory().unwrap();
    let now = now_ms();
    store.exec(&format!(
        "INSERT INTO pending(room_id, user_id, join_event_id, joined_at, deadline, mode, required)
           VALUES ('!room:x', '@old:x', '$a', -9223372036854775808, 0, 'any', 1);
         INSERT INTO pending(room_id, user_id, join_event_id, joined_at, deadline, mode, required)
           VALUES ('!room:x', '@far:x', '$b', 9223372036854775807, {now}, 'any', 1);
         INSERT INTO pending(room_id, user_id, join_event_id, joined_at, deadline, mode, required, extra)
           VALUES ('!room:x', '@told:x', '$c', {now}, {now}, 'any', 1, '{{\"notified_at\": -9223372036854775808}}');
         INSERT INTO pending(room_id, user_id, join_event_id, joined_at, deadline, mode, required)
           VALUES ('!room:x', '@ok:x', '$d', {now}, {now} + 60000, 'any', 1);"
    ));
    let e = engine_on(store);
    let mut users: Vec<&str> = e.entries.keys().map(|k| k.1.as_str()).collect();
    users.sort_unstable();
    assert_eq!(users, ["@ok:x"]);
    assert_eq!(e.store.load_pending().unwrap().len(), 4, "the bad rows are skipped, not deleted");
}

/// A raider whose kick was rate limited is still an overflow removal when the raid ends:
/// no notice, and the kick never counts toward a ban.
#[tokio::test]
async fn rate_limited_overflow_kick_is_not_challenged_when_the_raid_ends() {
    let mut t = T::new("ban_after = 1");
    let joins: Vec<Ev> = (1..=4).map(|i| join(&format!("@u{i}:x"), &format!("$j{i}"), None)).collect();
    t.feed(joins).await;
    assert!(t.pending("@u4:x").unwrap().extra.overflow);
    t.run(0);
    let limited = Failure::RateLimited { retry_after_ms: Some(30_000) };
    t.e.on_result(ActionResult::RemoveFailed { join: t.jr("@u4:x"), failure: limited });
    t.feed(vec![text("@u1:x", "$m1", "hi"), text("@u2:x", "$m2", "hi"), text("@u3:x", "$m3", "hi")]).await;
    assert!(!t.e.overflowing(&room()), "the raid is over");
    t.after(0);
    assert!(challenges(&t.take()).is_empty());
    assert!(t.pending("@u4:x").unwrap().extra.overflow);
    t.after(40_000);
    t.take();
    t.e.on_result(removed_result(&t, "@u4:x", false));
    assert_eq!(kicks(&t, "@u4:x"), 0);
}

/// A message that could not be decrypted counts once, however many history checks
/// return it.
#[tokio::test]
async fn redecrypted_message_counts_once_across_scan_retries() {
    let mut t = T::new("mode = \"code\"");
    t.feed(vec![join("@u:x", "$j", None), Ev::Gap { room: room() }, utd_msg("@u:x", "$enc")]).await;
    let decrypted = || {
        let Ev::Message(mut m) = text("@u:x", "$enc", "hi") else { unreachable!() };
        m.event_type = "m.room.message".into();
        m
    };
    let verified = |t: &T, complete: bool| ActionResult::Verified {
        join: t.jr("@u:x"),
        events: vec![decrypted(), decrypted()],
        scan_complete: complete,
        scan_exhausted: false,
    };
    t.after(61_000);
    t.e.on_result(verified(&t, false));
    assert_eq!(t.pending("@u:x").map(|p| p.attempts), Some(1), "found twice in one scan");
    t.after(180_000);
    t.e.on_result(verified(&t, true));
    assert_eq!(t.pending("@u:x").map(|p| p.attempts), Some(1), "returned again by a retry");
}

/// `seen` keeps the last `MAX_SEEN` event IDs. Events that count for nothing (edits) must
/// not push counted ones out of it: a history scan would count those messages again and
/// pass a user who sent fewer than `count`.
#[tokio::test]
async fn a_history_scan_does_not_count_a_message_twice() {
    let mut t = T::new("mode = \"count\"\ncount = 100");
    t.feed(vec![join("@u:x", "$j", None)]).await;
    let message = |id: String, edit: bool| {
        let Ev::Message(mut m) = text("@u:x", &id, "hi") else { unreachable!() };
        m.is_edit = edit;
        m
    };
    let real: Vec<MessageEv> = (0..70).map(|i| message(format!("$m{i}"), false)).collect();
    let edits: Vec<MessageEv> = (0..crate::store::MAX_SEEN).map(|i| message(format!("$e{i}"), true)).collect();
    t.feed(real.iter().chain(&edits).cloned().map(Ev::Message).collect()).await;
    t.feed(vec![Ev::Gap { room: room() }]).await;
    t.lapse();
    let scan = verified(t.jr("@u:x"), real.into_iter().chain(edits).collect());
    t.e.on_result(scan);
    assert_eq!(t.pending("@u:x").map(|p| p.msg_count), Some(70), "70 messages, counted once each");
    assert_eq!(removes(&t.take()), vec![("@u:x".into(), false)]);
}

/// Commands from people who may not run them leave no trace: they cannot push the
/// IDs of real commands out of the replay list.
#[tokio::test]
async fn unauthorised_commands_do_not_fill_the_replay_list() {
    let mut t = T::new("");
    t.feed(vec![text(ADMIN, "$real", ".hallpass pending")]).await;
    for i in 0..RECENT_COMMANDS + 6 {
        t.feed(vec![text(&format!("@r{i}:x"), &format!("$spam{i}"), ".hallpass pending")]).await;
    }
    let ids: Vec<&str> = t.e.recent_commands.iter().map(|c| c.as_str()).collect();
    assert_eq!(ids, ["$real"]);
}

/// A moderator's ban asked for while a kick is in flight still goes out when the kick
/// is refused for lack of power.
#[tokio::test]
async fn refused_kick_with_a_ban_queued_sends_the_ban() {
    let mut t = T::joined("").await;
    t.lapse();
    t.e.execute(&uid(ADMIN), Cmd::Ban { user: uid("@u:x") }, Some(room()), &room()).await.unwrap();
    t.e.on_result(ActionResult::NoPower { join: t.jr("@u:x"), banning: false });
    assert_eq!(removes(&t.take()), vec![("@u:x".into(), true)]);
}

/// The bot's own ban event ends the entry, as its kick event does, when the result
/// was lost.
#[tokio::test]
async fn bots_ban_event_finishes_the_entry() {
    let mut t = T::joined("ban_after = 1").await;
    assert_eq!(removes(&t.lapse()), vec![("@u:x".into(), true)]);
    t.e.on_result(ActionResult::RemoveFailed { join: t.jr("@u:x"), failure: lost("timed out", true) });
    t.feed(vec![ban_by(BOT, "@u:x", "$b")]).await;
    assert!(t.pending("@u:x").is_none());
    assert_eq!(kicks(&t, "@u:x"), 1);
}

/// A notice posted for an earlier join does not attach to the entry after a rejoin.
#[tokio::test]
async fn notice_for_an_earlier_join_is_not_attached_after_a_rejoin() {
    let mut t = T::new("");
    t.feed(vec![join("@u:x", "$j1", None)]).await;
    t.after(0);
    let first = sent(&t, &["@u:x"], Some("$old"));
    t.feed(vec![leave("@u:x", "$l"), join("@u:x", "$j2", Some(Membership::Leave))]).await;
    t.run(0);
    t.e.on_result(first);
    assert!(t.pending("@u:x").unwrap().challenge_event_id.is_none(), "the old notice is for the old join");
    assert!(!t.e.challenge_refs.contains_key(&OwnedEventId::try_from("$old").unwrap()));
    t.e.on_result(sent(&t, &["@u:x"], Some("$new")));
    assert_eq!(t.pending("@u:x").unwrap().challenge_event_id.as_ref().map(|e| e.as_str()), Some("$new"));
}

/// The watchdog goes quiet when no sync batch arrives for `SYNC_STALL`, unless sync is
/// failing and its current attempt is younger than that (a hung attempt needs the restart).
#[test]
fn watchdog_stops_for_a_stalled_sync_only() {
    let secs = Duration::from_secs;
    assert!(watchdog_ok(secs(30), false, secs(30)));
    assert!(!watchdog_ok(SYNC_STALL, false, secs(1)));
    assert!(watchdog_ok(SYNC_STALL * 6, true, secs(40)), "failing and retrying");
    assert!(!watchdog_ok(SYNC_STALL * 6, true, SYNC_STALL), "the attempt itself hangs");
}

/// Sync that fails for `SYNC_ALERT_AFTER` is logged to the service log only (the log room
/// is on the homeserver that is failing). One log-room line follows when it recovers, with
/// how long it failed.
#[tokio::test]
async fn a_long_sync_failure_reaches_the_log_room_once_it_recovers() {
    let (actions, rec) = Actions::recording(BOT.try_into().unwrap());
    let (_tx, rx) = mpsc::channel(1024);
    let audit = Audit::start(Some(actions.clone()), Some("!log:x".try_into().unwrap()), Duration::from_secs(3600));
    let mut e = Engine::new(Arc::new(config("")), Store::memory().unwrap(), actions, audit.clone(), rx).unwrap();
    let lines = |rec: &Arc<Mutex<Vec<Request>>>| -> Vec<String> {
        let mut out = Vec::new();
        for r in rec.lock().unwrap().drain(..) {
            if let Request::Notice { room, body, .. } = r
                && room.as_str() == "!log:x"
            {
                out.push(body);
            }
        }
        out
    };
    e.report_sync(None);
    e.report_sync(Some(Duration::from_secs(14 * 60)));
    e.report_sync(None);
    audit.flush().await;
    assert!(lines(&rec).is_empty(), "a failure under the limit recovers silently");
    e.report_sync(Some(SYNC_ALERT_AFTER));
    e.report_sync(Some(SYNC_ALERT_AFTER * 2));
    audit.flush().await;
    assert!(lines(&rec).is_empty(), "nothing is posted while sync fails");
    assert!(e.sync_alerted);
    e.report_sync(None);
    e.report_sync(None);
    audit.flush().await;
    let recovered = lines(&rec);
    assert_eq!(recovered.len(), 1, "{recovered:?}");
    assert!(recovered[0].contains("sync recovered") && recovered[0].contains("30 min"), "{recovered:?}");
    assert!(!e.sync_alerted);
}

/// A moderator's kick or ban that fails says so, in one line, in the room the command
/// came from. It is not retried.
#[tokio::test]
async fn a_failed_moderator_removal_is_reported_to_the_command_room() {
    let mut t = T::new("");
    let target = uid("@target:x");
    t.e.test.powers.insert(target.clone(), 0);
    let control: OwnedRoomId = "!control:x".try_into().unwrap();
    t.e.execute(&uid(ADMIN), Cmd::Kick(target.clone()), Some(room()), &control).await.unwrap();
    assert!(matches!(&t.take()[..], [Request::Moderate { reply_room, .. }] if *reply_room == control));
    let done = |ban, result| ActionResult::Moderated {
        room: room(),
        user: target.clone(),
        ban,
        reply_room: control.clone(),
        result,
    };
    t.e.on_result(done(false, Ok(())));
    assert!(notices(&t.take()).is_empty(), "a success is only audited");
    t.e.on_result(done(true, Err(Failure::Permanent("HTTP 403: Forbidden\nmore".into()))));
    t.e.on_result(done(false, Err(Failure::RateLimited { retry_after_ms: Some(1_000) })));
    assert_eq!(
        notices(&t.take()),
        vec![
            ("!control:x".into(), "ban of @target:x failed: HTTP 403: Forbidden".into()),
            ("!control:x".into(), "kick of @target:x failed: rate limited; try again".into()),
        ]
    );
}

/// A row whose joined time lies more than a year ahead, with a deadline that fits, is
/// skipped and kept: no clock jump made it.
#[tokio::test]
async fn rows_ahead_of_the_clock_are_kept_and_skipped() {
    let store = Store::memory().unwrap();
    let now = now_ms();
    let ahead = now + 2 * MAX_STORED_AHEAD_MS;
    store.exec(&format!(
        "INSERT INTO pending(room_id, user_id, join_event_id, joined_at, deadline, mode, required)
           VALUES ('!room:x', '@u:x', '$j', {ahead}, {now} + 60000, 'any', 1);"
    ));
    let e = engine_on(store);
    assert!(e.entries.is_empty());
    assert_eq!(e.store.load_pending().unwrap().len(), 1);
}

/// A deadline set while the clock was ahead would never fire: at the start it is re-based
/// to the restart grace and saved. The row's other times from the jump come back to now.
#[tokio::test]
async fn deadlines_from_a_clock_jump_are_rebased_at_start() {
    let store = Store::memory().unwrap();
    let now = now_ms();
    let (month, years) = (now + 30 * DAY_MS, now + 2 * MAX_STORED_AHEAD_MS);
    store.exec(&format!(
        "INSERT INTO pending(room_id, user_id, join_event_id, joined_at, deadline, mode, required)
           VALUES ('!room:x', '@month:x', '$a', {now}, {month}, 'any', 1),
                  ('!room:x', '@years:x', '$b', {years}, {years}, 'any', 1),
                  ('!room:x', '@week:x', '$c', {now}, {now} + {}, 'any', 1);",
        ms(config::MAX_TIMEOUT)
    ));
    let e = engine_on(store);
    let grace = ms(config::RESTART_GRACE);
    let stored = e.store.load_pending().unwrap();
    for user in ["@month:x", "@years:x"] {
        let p = &e.entries[&T::key(user)].p;
        assert!(p.deadline <= now_ms() + grace && p.deadline > now_ms(), "{user}: {}", p.deadline - now);
        assert!(p.joined_at <= now_ms() && p.extra.grace_given, "{user}");
        let row = stored.iter().find(|r| r.user.as_str() == user).unwrap();
        assert_eq!(row, p, "{user}: saved");
    }
    let week = &e.entries[&T::key("@week:x")].p;
    assert_eq!(week.deadline, now + ms(config::MAX_TIMEOUT), "the longest timeout is left alone");
}

/// A far deadline is re-based only when the clock did not go back since the last sync: a
/// boot clock of 1970 must not rewrite the deadlines of rows from the real future.
#[tokio::test]
async fn far_deadlines_are_kept_when_the_clock_went_back() {
    let store = Store::memory().unwrap();
    let now = now_ms();
    let month = now + 30 * DAY_MS;
    store.set_meta("last_sync_at", &(now + 2 * MAX_STORED_AHEAD_MS).to_string()).unwrap();
    store.exec(&format!(
        "INSERT INTO pending(room_id, user_id, join_event_id, joined_at, deadline, mode, required)
           VALUES ('!room:x', '@month:x', '$a', {now}, {month}, 'any', 1);"
    ));
    let e = engine_on(store);
    assert!(e.entries.is_empty(), "skipped in memory");
    let rows = e.store.load_pending().unwrap();
    assert_eq!((rows.len(), rows[0].deadline), (1, month), "and left alone on disk");
}

/// A clock that jumps years ahead does not prune the kick history.
#[tokio::test]
async fn clock_jump_ahead_keeps_kick_history() {
    let mut t = T::new("");
    t.e.store.record_kick(&room(), &uid("@u:x"), now_ms()).unwrap();
    t.after(10 * KICK_RETENTION_MS);
    assert_eq!(kicks(&t, "@u:x"), 1);
}

/// The saved prune clock, not the wall clock, sets how far pruning goes: a jump that moved the
/// saved sync time too cannot empty the tables, and each run advances the clock by at most
/// the time since the last run (a day at the first run after a start).
#[tokio::test]
async fn pruning_advances_at_real_time_speed() {
    let mut t = T::new("");
    let now = now_ms();
    let (r, u) = (room(), uid("@u:x"));
    t.e.store.record_kick(&r, &u, now).unwrap();
    t.e.store.add_passed(&r, &u, now).unwrap();
    t.e.store.record_stat(now - 48 * DAY_MS, &r, "passed").unwrap();
    t.e.store.set_meta("prune_clock", &(now - 20 * DAY_MS).to_string()).unwrap();
    t.after(10 * KICK_RETENTION_MS);
    assert_eq!(kicks(&t, "@u:x"), 1);
    assert!(t.e.store.is_passed(&r, &u).unwrap());
    assert_eq!(
        t.e.store.stats(Some(&r)).unwrap()["passed"],
        1,
        "older than the retention, but the clock moved a day only"
    );
    let clock = |t: &T| t.e.store.meta("prune_clock").unwrap().unwrap().parse::<i64>().unwrap();
    let first = clock(&t);
    assert_eq!(first, now - 19 * DAY_MS);
    t.e.last_prune = Instant::now().checked_sub(Duration::from_secs(6 * 3600));
    t.e.next_maintenance = Instant::now();
    t.after(10 * KICK_RETENTION_MS);
    let advanced = clock(&t) - first;
    assert!((6 * 3600 * 1000..6 * 3600 * 1000 + 60_000).contains(&advanced), "{advanced}");
}

/// A bot that sees no traffic still prunes to the retention: the prune clock follows now.
#[tokio::test]
async fn a_quiet_bot_prunes_to_the_retention() {
    let mut t = T::new("");
    let now = now_ms();
    let stats = ms(config::STATS_RETENTION);
    t.e.store.set_meta("prune_clock", &(now - DAY_MS).to_string()).unwrap();
    t.e.store.record_stat(now - stats - DAY_MS / 2, &room(), "old").unwrap();
    t.e.store.record_stat(now - stats + DAY_MS, &room(), "recent").unwrap();
    t.after(0);
    let left = t.e.store.stats(Some(&room())).unwrap();
    assert_eq!((left.contains_key("old"), left.contains_key("recent")), (false, true));
}

/// Corrupt negative times in meta are held at 0: `at - now` and `clock - retention` would
/// overflow and abort the process on every start.
#[tokio::test]
async fn negative_meta_times_do_not_overflow() {
    let store = Store::memory().unwrap();
    store.set_meta("toggles", &format!(r#"{{"!room:x":{{"at":{},"enabled":true}}}}"#, i64::MIN)).unwrap();
    store.set_meta("prune_clock", &i64::MIN.to_string()).unwrap();
    let (actions, _rec) = Actions::recording(BOT.try_into().unwrap());
    let (_tx, rx) = mpsc::channel(1024);
    let audit = Audit::start(None, None, Duration::from_secs(3600));
    let mut e = Engine::new(Arc::new(config("")), store, actions, audit, rx).unwrap();
    assert_eq!(e.toggles[&room()].at, 0);
    let _ = e.next_wake();
    e.prune_stored(now_ms());
    let clock: i64 = e.store.meta("prune_clock").unwrap().unwrap().parse().unwrap();
    assert!(clock >= 0, "{clock}");
}

/// Unreadable stored command IDs are reported to the log room.
#[tokio::test]
async fn corrupt_recent_commands_are_reported() {
    let store = Store::memory().unwrap();
    store.set_meta("recent_commands", "not json").unwrap();
    let (actions, rec) = Actions::recording(BOT.try_into().unwrap());
    let (_tx, rx) = mpsc::channel(1024);
    let audit = Audit::start(Some(actions.clone()), Some("!log:x".try_into().unwrap()), Duration::from_secs(3600));
    let e = Engine::new(Arc::new(config("")), store, actions, audit.clone(), rx).unwrap();
    assert!(e.recent_commands.is_empty());
    audit.flush().await;
    let reqs = std::mem::take(&mut *rec.lock().unwrap());
    assert!(
        reqs.iter().any(|r| matches!(r, Request::Notice { room, body, .. }
            if room.as_str() == "!log:x" && body.contains("recent_commands"))),
        "{reqs:?}"
    );
}

/// An overflow user who left before the kick and rejoins once the room is under the cap
/// is challenged with a full timeout. At the cap, the rejoin stays overflow.
#[tokio::test]
async fn overflow_rejoin_goes_through_the_cap_check() {
    let mut t = T::new("");
    t.feed((1..=4).map(|i| join(&format!("@u{i}:x"), &format!("$j{i}"), None)).collect()).await;
    assert!(t.pending("@u4:x").unwrap().extra.overflow);
    t.feed(vec![leave("@u4:x", "$l4"), join("@u4:x", "$j4b", Some(Membership::Leave))]).await;
    assert!(t.pending("@u4:x").unwrap().extra.overflow, "still at the cap");
    t.feed(vec![leave("@u4:x", "$l4b"), text("@u1:x", "$m1", "hi")]).await;
    t.feed(vec![join("@u4:x", "$j4c", Some(Membership::Leave))]).await;
    t.after(0);
    let p = t.pending("@u4:x").unwrap();
    assert!(!p.extra.overflow);
    assert!(p.deadline >= now_ms() + 55_000);
    let reqs = t.take();
    assert!(challenges(&reqs).iter().any(|c| c.2.contains("@u4:x")), "{reqs:?}");
    assert!(removes(&reqs).is_empty());
}

/// A moderator's kick still goes out after the room's checks were disabled.
#[tokio::test]
async fn moderator_kick_goes_out_in_a_disabled_room() {
    let mut t = T::joined("").await;
    t.feed(vec![text(ADMIN, "$c1", ".hallpass disable"), text(ADMIN, "$c2", ".hallpass kick @u:x")]).await;
    t.take();
    t.after(0);
    assert_eq!(removes(&t.take()), vec![("@u:x".into(), false)]);
}

/// A moderator's `kick` stays a kick at `ban_after = 1`: the moderator may lack the ban level.
#[tokio::test]
async fn moderator_kick_does_not_escalate_to_a_ban() {
    let mut t = T::joined("ban_after = 1").await;
    t.feed(vec![text(ADMIN, "$c1", ".hallpass kick @u:x")]).await;
    t.take();
    t.after(0);
    assert_eq!(removes(&t.take()), vec![("@u:x".into(), false)]);
}

/// A moderator's ban queued behind a kick goes out when the kick fails for good, once.
#[tokio::test]
async fn moderator_ban_survives_a_failed_kick() {
    let mut t = T::joined("").await;
    t.lapse();
    t.feed(vec![text(ADMIN, "$c", ".hallpass ban @u:x")]).await;
    let failed =
        |t: &T| ActionResult::RemoveFailed { join: t.jr("@u:x"), failure: Failure::Permanent("HTTP 404".into()) };
    let r = failed(&t);
    t.e.on_result(r);
    assert_eq!(removes(&t.take()), vec![("@u:x".into(), true)]);
    let r = failed(&t);
    t.e.on_result(r);
    assert!(t.pending("@u:x").is_none(), "a failed ban is not retried");
    assert!(removes(&t.take()).is_empty());
}

/// Once out of attempts, a right answer in the same batch does not pass.
#[tokio::test]
async fn right_answer_after_the_last_attempt_does_not_pass() {
    let mut t = T::new("mode = \"code\"\nmax_attempts = 2");
    t.feed(vec![join("@u:x", "$j", None)]).await;
    let code = t.pending("@u:x").unwrap().code.clone().unwrap();
    let late = format!(".hallpass {code}");
    t.feed(vec![text("@u:x", "$a1", "x"), text("@u:x", "$a2", "y"), text("@u:x", "$a3", &late)]).await;
    t.feed(vec![text("@u:x", "$a4", &code)]).await;
    assert!(t.pending("@u:x").is_some());
    t.after(1);
    assert_eq!(removes(&t.take()), vec![("@u:x".into(), false)]);
}

/// A failed read of the kick history stops the engine: a default of no kicks would send a
/// kick where the policy says ban.
#[tokio::test]
async fn an_unreadable_kick_history_stops_the_engine_before_the_removal() {
    let mut t = T::joined("ban_after = 2").await;
    t.take();
    t.e.store.exec("DROP TABLE kicks");
    t.after(61_000);
    assert!(t.e.check_fatal().is_err());
    assert!(removes(&t.take()).is_empty());
}

/// Stored overrides that no longer validate are not applied, but `set` builds on the stored
/// layer: it neither drops them nor their neighbours.
#[tokio::test]
async fn set_keeps_stored_overrides_that_no_longer_validate() {
    let store = Store::memory().unwrap();
    let stale = PolicyLayer { count: Some(500), timeout: Some(Duration::from_secs(7200)), ..PolicyLayer::default() };
    store.set_overrides(&room(), &stale).unwrap();
    let mut t = T::build(config(""), store);
    t.feed(vec![text(ADMIN, "$c1", ".hallpass set max_attempts 5")]).await;
    assert_eq!(t.e.store.overrides(&room()).unwrap(), Some(stale), "refused: count 500 is still stored");
    t.feed(vec![text(ADMIN, "$c2", ".hallpass set count 7")]).await;
    let kept = t.e.store.overrides(&room()).unwrap().unwrap();
    assert_eq!((kept.count, kept.timeout), (Some(7), Some(Duration::from_secs(7200))));
}

/// A log-room line leaves with the transaction it belongs to: after the commit, and never
/// when the batch is undone (the replay writes it again). The failure itself goes at once.
#[tokio::test]
async fn log_room_lines_wait_for_the_commit() {
    let mut t = T::new("");
    t.e.audit = Audit::start(Some(t.e.actions.clone()), Some("!log:x".try_into().unwrap()), Duration::from_secs(3600));
    let log = |t: &T| -> Vec<String> {
        notices(&t.take()).into_iter().filter(|(room, _)| room == "!log:x").map(|(_, body)| body).collect()
    };
    t.e.begin_tx();
    t.e.audit_record(Level::Info, "kicked", Some(&room()), Some(&uid("@u:x")), "");
    t.e.audit.flush().await;
    assert!(log(&t).is_empty(), "posted before the commit");
    t.e.end_batch_tx();
    t.e.audit.flush().await;
    let lines = log(&t);
    assert!(lines.len() == 1 && lines[0].contains("kicked"), "{lines:?}");

    t.e.begin_tx();
    t.e.audit_record(Level::Info, "passed", Some(&room()), Some(&uid("@v:x")), "");
    t.e.fail("disk full", false);
    t.e.end_batch_tx();
    t.e.audit.flush().await;
    let lines = log(&t);
    assert!(lines.len() == 1 && lines[0].contains("database error"), "{lines:?}");
}

/// A stored layer that cannot be read fails the command and is not overwritten.
#[tokio::test]
async fn set_fails_when_the_stored_overrides_cannot_be_read() {
    let store = Store::memory().unwrap();
    store.set_overrides(&room(), &PolicyLayer { count: Some(7), ..PolicyLayer::default() }).unwrap();
    let mut t = T::build(config(""), store);
    t.e.store.exec("UPDATE overrides SET layer = x'ff'");
    let cmd = Cmd::Set(vec![("max_attempts".into(), "5".into())]);
    let err = t.e.execute(&uid(ADMIN), cmd, Some(room()), &room()).await.unwrap_err();
    assert_eq!(err, DB_FAILED);
    assert!(t.e.store.overrides(&room()).is_err(), "the unreadable row is still there");
}

/// Disabling a room works whatever else is stored, keeps the stored keys, and survives a
/// restart.
#[tokio::test]
async fn disable_works_with_another_stored_key_invalid() {
    let dir = TempDir::new("disable-stale");
    let stale = PolicyLayer { count: Some(500), timeout: Some(Duration::from_secs(7200)), ..PolicyLayer::default() };
    Store::open(&dir.db()).unwrap().set_overrides(&room(), &stale).unwrap();
    {
        let mut t = T::on(&dir.db(), "");
        t.feed(vec![text(ADMIN, "$c", ".hallpass disable")]).await;
        assert!(!t.e.policy(&room()).enabled);
        let kept = t.e.store.overrides(&room()).unwrap().unwrap();
        assert_eq!((kept.enabled, kept.count, kept.timeout), (Some(false), Some(500), stale.timeout));
    }
    assert!(!T::on(&dir.db(), "").e.policy(&room()).enabled, "still disabled after a restart");
}

/// A kick that went out as the user passed does not count toward a ban.
#[tokio::test]
async fn kick_that_raced_a_pass_does_not_count() {
    let mut t = T::joined("").await;
    t.lapse();
    let r = removed_result(&t, "@u:x", false);
    t.feed(vec![text("@u:x", "$m", "hi")]).await;
    assert!(t.pending("@u:x").is_none());
    t.e.on_result(r);
    assert_eq!(kicks(&t, "@u:x"), 0);
}

/// The result of a kick sent for the old join does not finish the rejoined entry.
#[tokio::test]
async fn old_kick_result_does_not_finish_a_rejoin() {
    let mut t = T::joined("").await;
    t.lapse();
    let r = removed_result(&t, "@u:x", false);
    t.feed(vec![leave("@u:x", "$l"), join("@u:x", "$j2", Some(Membership::Leave))]).await;
    t.e.on_result(r);
    let p = t.pending("@u:x").expect("the rejoin is still pending");
    assert_eq!(p.join_event_id.as_str(), "$j2");
    assert_eq!(kicks(&t, "@u:x"), 1, "the kick landed on the rejoined user");
}

/// The bot leaving a room mid-raid ends the episode without a "raid over" line.
#[tokio::test]
async fn bot_removed_mid_raid_ends_the_episode_quietly() {
    let mut t = T::new("");
    t.e.audit = Audit::start(Some(t.e.actions.clone()), Some("!log:x".try_into().unwrap()), Duration::from_secs(3600));
    t.feed((1..=5).map(|i| join(&format!("@u{i}:x"), &format!("$j{i}"), None)).collect()).await;
    assert!(t.e.overflowing(&room()));
    t.feed(vec![Ev::BotLeft { room: room() }]).await;
    let reqs = t.flushed().await;
    assert!(!notices(&reqs).iter().any(|n| n.1.contains("raid over")), "{reqs:?}");
}

/// Past the tombstone cap, an idle tombstone goes before one whose kick landed.
#[tokio::test]
async fn tombstone_cap_keeps_a_landed_kick() {
    let mut t = T::new("");
    set_cap(&mut t, 1);
    t.feed(vec![join("@a:x", "$ja", None)]).await;
    t.e.entries.get_mut(&T::key("@a:x")).unwrap().p.extra.removal = RemoveState::Landed;
    t.feed(vec![leave("@a:x", "$la")]).await;
    t.feed(vec![join("@b:x", "$jb", None)]).await;
    t.feed(vec![leave("@b:x", "$lb")]).await;
    assert!(t.pending("@a:x").is_some(), "the landed kick is kept");
    assert!(t.pending("@b:x").is_none());
}

/// Code joiners held back by the notice limit get the wait added to their deadline.
#[tokio::test]
async fn deferred_code_notices_get_the_wait_back() {
    let mut t = T::new("mode = \"code\"");
    set_cap(&mut t, 1000);
    let n = CHALLENGE_CHUNK * MAX_CODE_NOTICES_PER_WINDOW + 1;
    t.feed((0..n).map(|i| join(&format!("@u{i}:x"), &format!("$j{i}"), None)).collect()).await;
    t.run(0);
    // As if the held-back notice had waited 10 s.
    let last = format!("@u{}:x", n - 1);
    let early = t.pending(&last).unwrap().deadline - 10_000;
    t.e.reschedule(&T::key(&last), early);
    let q = t.e.rooms.get_mut(&room()).unwrap().queue.as_mut().unwrap();
    q.since = Instant::now().checked_sub(Duration::from_secs(10)).unwrap();
    t.after(0);
    assert_eq!(challenges(&t.take()).len(), 1);
    assert!(t.pending(&last).unwrap().deadline >= early + 9_000);
}

/// A batch handled twice (leave, then rejoin) leaves the user live, on the same deadline.
#[tokio::test]
async fn replayed_leave_and_rejoin_keeps_the_user_live() {
    let mut t = T::joined("").await;
    let batch = || vec![leave("@u:x", "$l"), join("@u:x", "$j2", Some(Membership::Leave))];
    t.feed(batch()).await;
    let deadline = t.pending("@u:x").unwrap().deadline;
    t.feed(batch()).await;
    let p = t.pending("@u:x").unwrap();
    assert!(p.left_at.is_none());
    assert_eq!(p.deadline, deadline);
    assert_eq!(t.e.rooms[&room()].live, 1);
    assert_eq!(removes(&t.lapse()), vec![("@u:x".into(), false)]);
}

/// A user who rejoins while checks are off is live again once they are back on.
#[tokio::test]
async fn rejoin_in_a_disabled_room_is_tracked() {
    let mut t = T::joined("").await;
    t.feed(vec![leave("@u:x", "$l")]).await;
    t.feed(vec![text(ADMIN, "$c1", ".hallpass disable")]).await;
    t.feed(vec![join("@u:x", "$j2", Some(Membership::Leave))]).await;
    t.feed(vec![text(ADMIN, "$c2", ".hallpass enable")]).await;
    t.take();
    assert_eq!(removes(&t.lapse()), vec![("@u:x".into(), false)]);
}

/// A rejoin starts a new removal reason: an overflow user readmitted under the cap is
/// not still marked as raid overflow.
#[tokio::test]
async fn rejoin_clears_the_failure_reason() {
    let mut t = T::new("");
    t.feed((1..=4).map(|i| join(&format!("@u{i}:x"), &format!("$j{i}"), None)).collect()).await;
    t.after(0);
    assert!(t.pending("@u4:x").unwrap().extra.fail_reason.is_some());
    t.take();
    t.feed(vec![leave("@u4:x", "$l4"), text("@u1:x", "$m1", "hi")]).await;
    t.feed(vec![join("@u4:x", "$j4b", Some(Membership::Leave))]).await;
    let p = t.pending("@u4:x").unwrap();
    assert!(!p.extra.overflow);
    assert!(p.extra.fail_reason.is_none());
}

/// A permanent failure after an earlier request that may have landed counts as a kick.
#[tokio::test]
async fn permanent_failure_after_a_possibly_landed_request_counts() {
    let mut t = T::joined("").await;
    t.lapse();
    t.e.on_result(ActionResult::RemoveFailed { join: t.jr("@u:x"), failure: lost("timed out", true) });
    t.after(31_000);
    t.take();
    assert_eq!(t.pending("@u:x").unwrap().extra.removal, RemoveState::Sent);
    let permanent = Failure::Permanent("HTTP 403: Forbidden".into());
    t.e.on_result(ActionResult::RemoveFailed { join: t.jr("@u:x"), failure: permanent });
    assert!(t.pending("@u:x").is_none());
    assert_eq!(kicks(&t, "@u:x"), 1);
}

/// Every power-level lookup pings the watchdog: a command can chain several slow ones.
#[tokio::test]
async fn power_lookup_pings_the_watchdog() {
    let mut t = T::new("");
    t.e.last_ping = Instant::now().checked_sub(WATCHDOG_EVERY * 2).expect("monotonic clock far enough along");
    let _ = t.e.power_of(&room(), &uid("@u:x")).await;
    assert!(t.e.last_ping.elapsed() < WATCHDOG_EVERY);
}

/// A batch with a failing write ends `run` with an error, sends no request, and keeps the
/// token. SQLite may abort the statement only, roll the whole transaction back, or refuse
/// the COMMIT.
#[tokio::test]
async fn a_failed_write_stops_the_engine_and_undoes_the_batch() {
    for (trigger, message) in [
        ("CREATE TRIGGER fail BEFORE INSERT ON pending BEGIN SELECT RAISE(ABORT, 'disk full'); END;", "disk full"),
        (
            "CREATE TRIGGER fail BEFORE UPDATE ON meta WHEN NEW.key = 'sync_token' \
             BEGIN SELECT RAISE(ROLLBACK, 'disk full'); END;",
            "disk full",
        ),
        // A violated deferred foreign key is refused only when the transaction ends.
        (
            "CREATE TABLE fk_parent(id INTEGER PRIMARY KEY);
             CREATE TABLE fk_child(p INTEGER REFERENCES fk_parent(id) DEFERRABLE INITIALLY DEFERRED);
             CREATE TRIGGER bad_commit AFTER INSERT ON pending BEGIN INSERT INTO fk_child VALUES (1); END;",
            "",
        ),
    ] {
        let mut t = T::new("");
        t.e.on_batch(synced(vec![], false, "tok1")).await;
        t.e.store.exec(trigger);
        let events = vec![text(ADMIN, "$c", ".hallpass status"), join("@u:x", "$j", None)];
        let err = run_batch(&mut t, events, "tok2").await.expect_err("the write failed");
        assert!(err.to_string().contains(message), "{err}");
        assert!(!err.downcast_ref::<DbFailure>().unwrap().permanent, "a restart can retry a full disk");
        assert!(t.take().is_empty(), "the command reply waited for a commit that never came");
        assert_batch_undone(&t);
    }
}

/// A transaction SQLite ended by itself (disk full, I/O error) is noticed at the end of
/// the batch: the engine stops and sends nothing.
#[tokio::test]
async fn an_auto_rollback_stops_the_engine_and_sends_nothing() {
    let mut t = T::new("");
    t.e.on_batch(synced(vec![], false, "tok1")).await;
    t.e.begin_tx();
    let id: OwnedEventId = "$c".try_into().unwrap();
    t.e.first_time_command(&id);
    t.e.notice(room(), "held".into(), None);
    t.e.store.exec("ROLLBACK");
    t.e.end_batch_tx();
    assert!(t.e.check_fatal().is_err());
    assert!(t.take().is_empty());
    assert_batch_undone(&t);
}

/// A command's write that fails stops the engine; its reply is not sent.
#[tokio::test]
async fn a_failed_command_write_stops_the_engine() {
    let mut t = T::new("");
    t.e.store.exec("DROP TABLE exempt");
    t.feed(vec![text(ADMIN, "$c", ".hallpass exempt @v:x")]).await;
    assert!(t.e.check_fatal().is_err());
    assert!(t.take().is_empty());
}

type Step = for<'a> fn(&'a mut T) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + 'a>>;

/// One request kind: `act` runs in an open transaction, `want` checks what leaves after the commit.
struct Held {
    name: &'static str,
    setup: Step,
    act: Step,
    want: fn(&T, &[Request]) -> bool,
}

/// Requests leave only after the transaction that saved their state has committed: a kill
/// before that must not find them sent.
#[tokio::test]
async fn requests_wait_for_the_commit() {
    const NONE: Step = |_| Box::pin(async {});
    let cases = [
        Held {
            name: "redaction of a replaced challenge",
            setup: |t| {
                Box::pin(async move {
                    t.feed(vec![join("@u:x", "$j", None)]).await;
                    t.after(0);
                    t.e.on_result(sent(t, &["@u:x"], Some("$c")));
                })
            },
            act: |t| {
                Box::pin(async move {
                    let Ev::Message(m) = text("@u:x", "$m", "hi") else { unreachable!() };
                    t.e.on_message(m, false).await;
                })
            },
            want: |_, reqs| redacts(reqs, "$c"),
        },
        Held {
            // A notice whose users are all gone is redacted at once.
            name: "redaction of a notice for departed users",
            setup: NONE,
            act: |t| {
                Box::pin(async move {
                    t.e.handle_result(ActionResult::ChallengeSent {
                        room: room(),
                        users: vec![(uid("@gone:x"), "$g".try_into().unwrap())],
                        event_id: Some("$d".try_into().unwrap()),
                    });
                })
            },
            want: |_, reqs| redacts(reqs, "$d"),
        },
        Held {
            name: "challenge",
            setup: |t| Box::pin(async move { t.feed(vec![join("@u:x", "$j", None)]).await }),
            act: |t| Box::pin(async move { t.e.flush_challenges() }),
            want: |_, reqs| challenges(reqs).len() == 1,
        },
        Held {
            name: "history check",
            setup: |t| {
                Box::pin(async move {
                    t.feed(vec![join("@u:x", "$j", None), Ev::Gap { room: room() }]).await;
                    t.after(0);
                    // The gap's room scan did not reach @u:x: Verify is next.
                    let (id, _) = one_scan(t.take());
                    t.e.on_result(ActionResult::RoomScanned { room: room(), id, events: vec![], reached: vec![] });
                    t.e.synced_until = now_ms() + 61_000;
                })
            },
            act: |t| {
                Box::pin(async move {
                    let at = t.e.synced_until;
                    t.e.run_timers(at);
                })
            },
            want: |_, reqs| reqs.iter().any(|r| matches!(r, Request::Verify { .. })),
        },
        Held {
            name: "invite answer",
            setup: NONE,
            act: |t| Box::pin(async move { t.e.on_invite(room(), Some(&uid(ADMIN)), false) }),
            want: |_, reqs| reqs.iter().any(|r| matches!(r, Request::Invite { accept: true, .. })),
        },
        Held {
            name: "join",
            setup: NONE,
            act: |t| Box::pin(async move { t.e.check_rooms().await }),
            want: |_, reqs| reqs.iter().any(|r| matches!(r, Request::Join { room: r } if *r == room())),
        },
        Held {
            name: "removal, moderator kick and command reply",
            setup: |t| {
                Box::pin(async move {
                    t.e.test.powers.insert(uid("@v:x"), 0);
                    t.feed(vec![join("@u:x", "$j", None)]).await;
                    t.after(0);
                    t.e.synced_until = now_ms() + 61_000;
                })
            },
            act: |t| {
                Box::pin(async move {
                    let at = t.e.synced_until;
                    t.e.run_timers(at);
                    t.e.moderate_user(Some(&room()), uid("@v:x"), &uid(ADMIN), false, &room()).await.unwrap();
                    let Ev::Message(m) = text(ADMIN, "$c", ".hallpass status") else { unreachable!() };
                    t.e.on_message(m, false).await;
                    assert_eq!(t.e.store.load_pending().unwrap()[0].extra.removal, RemoveState::Sending);
                })
            },
            want: |t, reqs| {
                removes(reqs) == vec![("@u:x".into(), false)]
                    && moderates(reqs) == vec![("@v:x".into(), false)]
                    && notices(reqs).len() == 1
                    && t.e.recent_commands.iter().any(|c| c.as_str() == "$c")
            },
        },
    ];
    for c in cases {
        let mut t = T::new("");
        (c.setup)(&mut t).await;
        t.take();
        t.e.begin_tx();
        (c.act)(&mut t).await;
        assert!(t.take().is_empty(), "{}: a request left before the commit", c.name);
        t.e.end_batch_tx();
        let reqs = t.take();
        assert!((c.want)(&t, &reqs), "{}: {reqs:?}", c.name);
    }
}

/// A read error can make SQLite end the batch's transaction; later writes would then
/// autocommit, the sync token included.
#[tokio::test]
async fn a_read_error_after_an_auto_rollback_stops_the_engine() {
    let mut t = T::new("");
    t.e.on_batch(synced(vec![], false, "tok1")).await;
    t.e.begin_tx();
    t.e.store.exec("ROLLBACK");
    let _: u32 = t.e.db(Err(crate::store::StoreError::Corrupt("read failed".into())));
    assert!(t.e.check_fatal().is_err());
    t.e.write(|s| s.set_meta("sync_token", "tok2"));
    t.e.end_batch_tx();
    assert_eq!(token(&t).as_deref(), Some("tok1"));

    let mut t = T::new("");
    t.e.begin_tx();
    t.e.store.exec("ROLLBACK");
    let (_, failed) = t.e.db_or_true(Err(crate::store::StoreError::Corrupt("read failed".into())));
    assert!(failed && t.e.check_fatal().is_err());
}

#[tokio::test]
async fn a_write_after_an_auto_rollback_is_refused() {
    let mut t = T::new("");
    t.e.on_batch(synced(vec![], false, "tok1")).await;
    t.e.begin_tx();
    t.e.store.exec("ROLLBACK");
    t.e.write(|s| s.set_meta("sync_token", "tok2"));
    assert!(t.e.check_fatal().is_err());
    t.e.end_batch_tx();
    assert_eq!(token(&t).as_deref(), Some("tok1"), "the write autocommitted");
}

/// The first check of the rooms runs after the batch committed, in its own transaction.
#[tokio::test]
async fn the_first_room_check_joins_after_the_batch_commits() {
    let mut t = T::new("");
    t.e.checked_rooms = false;
    t.e.on_batch(synced(vec![], false, "tok1")).await;
    assert!(t.take().iter().any(|r| matches!(r, Request::Join { .. })));
    assert!(!t.e.in_batch && !t.e.store.in_tx());
    assert_eq!(token(&t).as_deref(), Some("tok1"));
}

/// Nothing is sent once a write has failed: a request would outrun the rolled-back state.
#[tokio::test]
async fn nothing_is_sent_after_a_failed_write() {
    let mut t = T::joined("").await;
    t.take();
    t.e.fail("disk full", false);
    t.e.flush_challenges();
    t.e.on_invite(room(), Some(&uid(ADMIN)), false);
    t.e.check_rooms().await;
    t.e.redact_challenge_if_unused(&room(), "$c".try_into().unwrap());
    assert!(t.take().is_empty());
    assert!(t.e.rooms[&room()].queue.is_some(), "the challenge queue was kept");
}

/// After a failed write the remaining due entries stay as they were.
#[tokio::test]
async fn timers_stop_after_a_failed_write() {
    let mut t = T::new("");
    t.feed(vec![join("@a:x", "$ja", None)]).await;
    t.feed(vec![join("@b:x", "$jb", None)]).await;
    t.e.store.exec("CREATE TRIGGER fail BEFORE INSERT ON stats_events BEGIN SELECT RAISE(ABORT, 'disk full'); END;");
    t.after(61_000);
    assert!(t.e.check_fatal().is_err());
    assert!(t.pending("@a:x").unwrap().extra.fail_reason.is_some(), "the first one fired");
    assert!(t.pending("@b:x").unwrap().extra.fail_reason.is_none(), "the second one did not");
}

/// A command whose ID could not be saved must not run: the replay would run it again.
#[tokio::test]
async fn a_command_is_not_run_when_its_id_cannot_be_saved() {
    let mut t = T::new("");
    t.e.store.exec("DROP TABLE meta");
    let id: OwnedEventId = "$c".try_into().unwrap();
    assert!(!t.e.first_time_command(&id));
    assert!(t.e.check_fatal().is_err());
}

/// A reload that brings a room back loads its rows in one transaction: a failed write
/// undoes the others.
#[tokio::test]
async fn a_failed_config_reload_undoes_the_loaded_rows() {
    let mut t = T::new("");
    t.feed(vec![join("@a:x", "$ja", None), join("@b:x", "$jb", None)]).await;
    let mut none = config("");
    none.rooms.clear();
    t.e.reload_config(none).await.unwrap();
    t.e.store.exec("UPDATE pending SET deadline = 1");
    t.e.store.exec(
        "CREATE TRIGGER fail BEFORE UPDATE ON pending WHEN OLD.user_id = '@b:x'
         BEGIN SELECT RAISE(ABORT, 'disk full'); END;",
    );
    let _ = t.e.reload_config(config("")).await;
    assert!(t.e.check_fatal().is_err());
    let rows = t.e.store.load_pending().unwrap();
    assert!(rows.iter().all(|p| p.deadline == 1), "the first row's new deadline was undone");
}

/// A room that left the config keeps its rows on disk; the engine forgets its users.
/// Putting the room back (a typo fixed) brings them back.
#[tokio::test]
async fn a_room_dropped_on_reload_keeps_its_rows() {
    let mut t = T::joined("").await;
    let mut none = config("");
    none.rooms.clear();
    t.e.reload_config(none).await.unwrap();
    assert!(t.pending("@u:x").is_none());
    assert_eq!(t.e.store.load_pending().unwrap().len(), 1);
    t.e.reload_config(config("")).await.unwrap();
    assert!(t.pending("@u:x").is_some(), "back in memory");
    assert_eq!(t.e.rooms[&room()].live, 1);
}

/// Rows of a room that came back, and rows overdue at the start, are checked against
/// history before a kick: the user may have answered while nobody was watching.
#[tokio::test]
async fn rows_loaded_late_get_a_history_check() {
    let mut t = T::joined("").await;
    assert!(!t.pending("@u:x").unwrap().needs_verify);
    let mut none = config("");
    none.rooms.clear();
    t.e.reload_config(none).await.unwrap();
    t.e.reload_config(config("")).await.unwrap();
    assert!(t.pending("@u:x").unwrap().needs_verify, "the room came back");
    assert!(t.e.store.load_pending().unwrap()[0].needs_verify, "and it is saved");

    let store = Store::memory().unwrap();
    let now = now_ms();
    store.exec(&format!(
        "INSERT INTO pending(room_id, user_id, join_event_id, joined_at, deadline, mode, required)
           VALUES ('!room:x', '@late:x', '$a', {now} - 120000, {now} - 60000, 'any', 1),
                  ('!room:x', '@fine:x', '$b', {now}, {now} + 60000, 'any', 1);"
    ));
    let e = engine_on(store);
    assert!(e.entries[&T::key("@late:x")].p.needs_verify, "overdue at the start");
    assert!(!e.entries[&T::key("@fine:x")].p.needs_verify);
}

/// A room missing from the config (a typo) keeps its rows on disk, out of memory.
#[tokio::test]
async fn rows_of_an_unwatched_room_are_kept_at_start() {
    let store = Store::memory().unwrap();
    let now = now_ms();
    store.exec(&format!(
        "INSERT INTO pending(room_id, user_id, join_event_id, joined_at, deadline, mode, required)
           VALUES ('!typo:x', '@a:x', '$a', {now}, {now} + 60000, 'any', 1),
                  ('!room:x', '@b:x', '$b', {now}, {now} + 60000, 'any', 1);"
    ));
    let e = engine_on(store);
    assert_eq!(e.entries.keys().map(|k| k.1.as_str()).collect::<Vec<_>>(), ["@b:x"]);
    assert_eq!(e.store.load_pending().unwrap().len(), 2);
}

/// The start loads the rows and evicts tombstones past the cap in one transaction: a write
/// that fails undoes the rest, so a restart cannot record the same kick twice.
#[tokio::test]
async fn loading_the_rows_at_start_is_one_transaction() {
    let dir = TempDir::new("start-tx");
    let now = now_ms();
    {
        let store = Store::open(&dir.db()).unwrap();
        let rows: Vec<String> = (1..=4)
            .map(|i| {
                format!(
                    "('!room:x', '@t{i}:x', '$j{i}', {now}, {now} + 3600000, 'any', 1, {}, '{{\"removal\":\"landed\"}}')",
                    now - 1000 + i
                )
            })
            .collect();
        store.exec(&format!(
            "INSERT INTO pending(room_id, user_id, join_event_id, joined_at, deadline, mode, required, left_at, extra)
               VALUES {};
             CREATE TRIGGER fail BEFORE INSERT ON stats_events BEGIN SELECT RAISE(ABORT, 'disk full'); END;",
            rows.join(",")
        ));
    }
    let (actions, _rec) = Actions::recording(BOT.try_into().unwrap());
    let (_tx, rx) = mpsc::channel(1024);
    let store = Store::open(&dir.db()).unwrap();
    let err = Engine::new(Arc::new(config("")), store, actions, Audit::noop(), rx).err().expect("the start fails");
    assert!(err.to_string().contains("disk full"), "{err}");
    let store = Store::open(&dir.db()).unwrap();
    assert_eq!(store.load_pending().unwrap().len(), 4, "the eviction was undone");
    assert_eq!(store.kicks_since(&room(), &uid("@t1:x"), 0).unwrap(), 0, "and so was the kick it recorded");
}

/// Rows of an unwatched room are pruned once nothing touched them for `STATS_RETENTION`.
#[tokio::test]
async fn stale_rows_of_unwatched_rooms_are_pruned() {
    let mut t = T::new("");
    let now = now_ms();
    t.e.store.record_stat(now, &room(), "passed").unwrap();
    let (old, recent) = (now - 40 * DAY_MS, now - 10 * DAY_MS);
    t.e.store.exec(&format!(
        "INSERT INTO pending(room_id, user_id, join_event_id, joined_at, deadline, mode, required)
           VALUES ('!gone:x', '@old:x', '$a', {old}, {old}, 'any', 1),
                  ('!gone:x', '@recent:x', '$b', {recent}, {recent}, 'any', 1),
                  ('!room:x', '@watched:x', '$c', {old}, {old}, 'any', 1);"
    ));
    t.after(0);
    let mut left: Vec<String> = t.e.store.load_pending().unwrap().iter().map(|p| p.user.to_string()).collect();
    left.sort();
    assert_eq!(left, ["@recent:x", "@watched:x"]);
}

/// A read-only or corrupt database stays that way after a restart: the failure says so,
/// and `main` exits with the config code.
#[tokio::test]
async fn a_readonly_database_is_a_permanent_failure() {
    let mut t = T::new("");
    t.e.on_batch(synced(vec![], false, "tok1")).await;
    t.e.store.exec("PRAGMA query_only = ON");
    let err = run_batch(&mut t, vec![join("@u:x", "$j", None)], "tok2").await.expect_err("the write failed");
    assert!(err.downcast_ref::<DbFailure>().unwrap().permanent, "{err}");
    assert_eq!(token(&t).as_deref(), Some("tok1"));
}

/// Route audit lines to a log room, to read back with `log_lines`.
fn log_room(t: &mut T) {
    t.e.audit = Audit::start(Some(t.e.actions.clone()), Some("!log:x".try_into().unwrap()), Duration::from_secs(3600));
}

fn log_lines(reqs: &[Request]) -> Vec<String> {
    notices(reqs).into_iter().filter(|(room, _)| room == "!log:x").map(|(_, body)| body).collect()
}

/// Joined in dry run with no notice posted: leaving dry run gives a full timeout and a notice.
#[tokio::test]
async fn leaving_dry_run_by_reload_notifies_joiners_and_restarts_the_clock() {
    let mut t = T::new("");
    let mut on = config("");
    on.bot.dry_run = true;
    t.e.reload_config(on).await.unwrap();
    t.feed(vec![join("@u:x", "$j", None), join("@v:x", "$k", None)]).await;
    t.after(0);
    assert!(challenges(&t.take()).is_empty(), "dry run posts nothing");
    // @v:x has a notice already; @u:x has little time left.
    t.e.entries.get_mut(&T::key("@v:x")).unwrap().p.challenge_event_id = Some("$n".try_into().unwrap());
    let soon = now_ms() + 5_000;
    t.e.reschedule(&T::key("@u:x"), soon);
    t.e.reschedule(&T::key("@v:x"), soon);

    t.e.reload_config(config("")).await.unwrap();
    let fresh = now_ms() + 59_000;
    assert!(t.pending("@u:x").unwrap().deadline >= fresh, "full timeout again");
    assert_eq!(t.pending("@v:x").unwrap().deadline, soon, "already told: unchanged");
    t.after(0);
    let c = challenges(&t.take());
    assert_eq!(c.iter().map(|c| c.0).sum::<usize>(), 1, "{c:?}");
    t.after(10_000);
    assert!(removes(&t.take()).iter().all(|(u, _)| u != "@u:x"), "not kicked at the old deadline");
}

#[tokio::test]
async fn leaving_dry_run_by_set_notifies_joiners_and_restarts_the_clock() {
    let mut t = T::joined("dry_run = true").await;
    t.run(0);
    t.e.reschedule(&T::key("@u:x"), now_ms() + 5_000);

    t.feed(vec![text(ADMIN, "$c1", ".hallpass set dry_run off")]).await;
    assert!(t.pending("@u:x").unwrap().deadline >= now_ms() + 59_000);
    t.after(0);
    assert_eq!(challenges(&t.take()).iter().map(|c| c.0).sum::<usize>(), 1);
}

/// With notices off there is nothing to post; the joiner still gets the full timeout.
#[tokio::test]
async fn leaving_dry_run_without_notices_only_restarts_the_clock() {
    let mut t = T::joined("dry_run = true\nnotify = false").await;
    t.e.reschedule(&T::key("@u:x"), now_ms() + 5_000);
    t.feed(vec![text(ADMIN, "$c1", ".hallpass set dry_run off")]).await;
    assert!(t.pending("@u:x").unwrap().deadline >= now_ms() + 59_000);
    t.after(0);
    assert!(challenges(&t.take()).is_empty());
}

/// Three posts failed: the user never saw the challenge, so the deadline drops the entry.
#[tokio::test]
async fn a_challenge_that_never_posted_drops_the_entry_instead_of_kicking() {
    let mut t = T::new("");
    log_room(&mut t);
    t.feed(vec![join("@u:x", "$j", None)]).await;
    t.after(0);
    for _ in 0..=MAX_CHALLENGE_RETRIES {
        t.e.on_result(sent(&t, &["@u:x"], None));
        t.after(5_000);
    }
    t.take();
    t.after(61_000);
    let reqs = t.flushed().await;
    assert!(removes(&reqs).is_empty(), "{reqs:?}");
    assert!(t.pending("@u:x").is_none());
    let lines = log_lines(&reqs);
    assert!(lines.iter().any(|l| l.contains("[warn]") && l.contains("challenge never posted")), "{lines:?}");
}

#[tokio::test]
async fn a_moderators_kick_goes_out_even_when_the_challenge_never_posted() {
    let mut t = T::joined("").await;
    t.after(0);
    for _ in 0..=MAX_CHALLENGE_RETRIES {
        t.e.on_result(sent(&t, &["@u:x"], None));
        t.after(5_000);
    }
    t.take();
    t.feed(vec![text(ADMIN, "$c1", ".hallpass kick @u:x")]).await;
    t.after(1_000);
    assert_eq!(removes(&t.take()), vec![("@u:x".into(), false)]);
}

/// The scan failed on every retry: the user may have answered, so the entry is dropped.
#[tokio::test]
async fn a_history_scan_that_keeps_failing_drops_the_entry_instead_of_kicking() {
    let mut t = T::new("");
    log_room(&mut t);
    t.feed(vec![join("@u:x", "$j", None), Ev::Gap { room: room() }]).await;
    t.after(61_000);
    let incomplete = |t: &T| ActionResult::Verified {
        join: t.jr("@u:x"),
        events: vec![],
        scan_complete: false,
        scan_exhausted: false,
    };
    for _ in 0..MAX_SCAN_RETRIES {
        let r = incomplete(&t);
        t.e.on_result(r);
        t.after(1_000_000);
    }
    t.take();
    let r = incomplete(&t);
    t.e.on_result(r);
    let reqs = t.flushed().await;
    assert!(removes(&reqs).is_empty(), "{reqs:?}");
    assert!(t.pending("@u:x").is_none());
    let lines = log_lines(&reqs);
    assert!(lines.iter().any(|l| l.contains("[warn]") && l.contains("history unreadable")), "{lines:?}");
}

#[tokio::test]
async fn a_moderators_kick_goes_out_even_when_history_is_unreadable() {
    let mut t = T::joined("").await;
    t.feed(vec![text(ADMIN, "$c1", ".hallpass kick @u:x")]).await;
    // A gap after the command marks the entry for a history check again.
    t.feed(vec![Ev::Gap { room: room() }]).await;
    t.after(1_000);
    t.take();
    for _ in 0..=MAX_SCAN_RETRIES {
        t.e.on_result(ActionResult::Verified {
            join: t.jr("@u:x"),
            events: vec![],
            scan_complete: false,
            scan_exhausted: false,
        });
        t.after(1_000_000);
    }
    assert_eq!(removes(&t.take()), vec![("@u:x".into(), false)]);
}

fn tombstone(replacement: Option<&str>) -> Ev {
    Ev::Tombstone { room: room(), replacement: replacement.map(|r| r.try_into().unwrap()) }
}

/// An upgraded room: its pending users are let in unchecked (the old room is closed to
/// posting), the log room hears of it once, and later joins are not challenged.
#[tokio::test]
async fn a_room_upgrade_drops_pending_users_and_stops_challenges() {
    let mut t = T::new("");
    log_room(&mut t);
    t.feed(vec![join("@u:x", "$j", None), join("@v:x", "$k", None)]).await;
    t.after(0);
    t.e.on_result(sent(&t, &["@u:x", "@v:x"], Some("$chal")));
    t.take();

    t.feed(vec![tombstone(Some("!new:x"))]).await;
    let reqs = t.flushed().await;
    assert!(t.pending("@u:x").is_none() && t.pending("@v:x").is_none());
    assert!(t.e.store.load_pending().unwrap().is_empty());
    let lines = log_lines(&reqs);
    let upgraded: Vec<_> = lines.iter().filter(|l| l.contains("[error]") && l.contains("room upgraded")).collect();
    assert!(upgraded.len() == 1 && upgraded[0].contains("!new:x") && upgraded[0].contains("config"), "{lines:?}");

    assert!(removes(&t.lapse()).is_empty(), "nobody is kicked");
    t.feed(vec![join("@w:x", "$w", None)]).await;
    assert!(t.pending("@w:x").is_none(), "no challenge in a closed room");
    assert!(removes(&t.lapse()).is_empty());
    // A second event, or the restart check finding it again, says nothing more.
    t.feed(vec![tombstone(Some("!new:x"))]).await;
    t.e.audit.flush().await;
    assert!(log_lines(&t.take()).iter().all(|l| !l.contains("room upgraded")));
}

#[tokio::test]
async fn a_tombstone_in_an_unwatched_room_is_ignored() {
    let mut t = T::new("");
    log_room(&mut t);
    t.feed(vec![Ev::Tombstone { room: "!other:x".try_into().unwrap(), replacement: None }]).await;
    t.e.audit.flush().await;
    assert!(log_lines(&t.take()).is_empty());
}

/// A restart does not replay the tombstone: the first room check reads it from the SDK.
#[tokio::test]
async fn the_first_room_check_finds_an_upgraded_room() {
    let mut t = T::new("");
    log_room(&mut t);
    t.feed(vec![join("@u:x", "$j", None)]).await;
    t.take();
    t.e.test.tombstones.insert(room(), Some("!new:x".try_into().unwrap()));
    t.e.check_rooms().await;
    let reqs = t.flushed().await;
    assert!(t.pending("@u:x").is_none());
    assert!(log_lines(&reqs).iter().any(|l| l.contains("room upgraded") && l.contains("!new:x")));
    assert!(
        !reqs.iter().any(|r| matches!(r, Request::Join { room: r, .. } if *r == room())),
        "no joining a closed room"
    );
    t.feed(vec![join("@w:x", "$w", None)]).await;
    assert!(t.pending("@w:x").is_none());
}

/// An admin's command in the control room, and the one reply it gets there.
async fn ask(t: &mut T, id: &str, body: &str) -> String {
    t.feed(vec![text_in("!control:x", ADMIN, id, &format!(".hallpass {body}"))]).await;
    let n = notices(&t.take());
    assert_eq!(n.len(), 1, "{body}: {n:?}");
    assert_eq!(n[0].0, "!control:x");
    n[0].1.clone()
}

/// `preview` fills the room's own texts with sample values and answers where it was asked.
#[tokio::test]
async fn preview_renders_the_room_texts() {
    let mut t = T::new(
        "name = \"main\"\nmode = \"code\"\nnotice_template = \"{user}: type {code} within {time}\"\nkick_reason = \"Bye\"",
    );
    let r = ask(&mut t, "$p1", "preview").await;
    assert_eq!(r, format!("preview of message in main:\n@admin:x: type {SAMPLE_CODE} within 1m"));
    let r = ask(&mut t, "$p2", "preview main kickmsg").await;
    assert_eq!(r, "preview of kickmsg in main:\nBye");
    let r = ask(&mut t, "$p3", "preview fullmsg").await;
    assert!(r.starts_with(&format!("preview of fullmsg in main:\n{}\n", config::OVERFLOW_REASON)), "{r}");
    let r = ask(&mut t, "$p4", "preview groupmsg").await;
    assert!(r.contains("never posted in mode code"), "{r}");
    let r = ask(&mut t, "$p5", "preview passmsg").await;
    assert!(r.contains("passmsg is off"), "{r}");
    let r = ask(&mut t, "$p6", "preview banmsg").await;
    assert!(r.contains("Repeatedly failed the room check") && r.contains("ban_after"), "{r}");
    assert!(t.e.entries.is_empty() && t.e.store.load_pending().unwrap().is_empty(), "a preview changes nothing");

    // The built-in text of a mode, with its values in bold in the HTML.
    let mut t = T::new("notify = false");
    t.feed(vec![text_in("!control:x", ADMIN, "$p7", ".hallpass preview")]).await;
    let reqs = t.take();
    let Some(Request::Notice { body, html: Some(html), .. }) = reqs.first() else { panic!("{reqs:?}") };
    assert!(body.contains("@admin:x: welcome! Please send a message within 1m"), "{body}");
    assert!(body.contains("welcome is off"), "{body}");
    assert!(html.contains("<b>1m</b>"), "{html}");
}

fn welcomes(reqs: &[Request]) -> Vec<(String, Vec<String>)> {
    reqs.iter()
        .filter_map(|r| match r {
            Request::Welcome { body, users, .. } => {
                Some((body.clone(), users.iter().map(ToString::to_string).collect()))
            }
            _ => None,
        })
        .collect()
}

/// An answer posts `passmsg` once, after the batch window; nothing else does.
#[tokio::test]
async fn pass_message_follows_an_answer_only() {
    let mut t = T::new("pass_template = \"Welcome {user}, see {time}!\"");
    t.feed(vec![join("@u:x", "$j1", None), join("@v:x", "$j2", None), join("@w:x", "$j3", None)]).await;
    t.run(0);
    t.feed(vec![text("@u:x", "$m1", "hello")]).await;
    assert!(welcomes(&t.take()).is_empty(), "it waits for the batch window");
    t.after(0);
    assert_eq!(welcomes(&t.take()), vec![("Welcome @u:x, see {time}!".to_owned(), vec!["@u:x".to_owned()])]);
    t.after(0);
    assert!(welcomes(&t.take()).is_empty(), "once");
    // Let in by a moderator, or exempted: no message.
    t.feed(vec![text(ADMIN, "$c1", ".hallpass pass @v:x"), text(ADMIN, "$c2", ".hallpass exempt @w:x")]).await;
    t.after(0);
    assert!(welcomes(&t.take()).is_empty());
}

/// Many passes in one window share messages of `CHALLENGE_CHUNK` names, at most
/// `MAX_WELCOMES_PER_WINDOW` per window; one who leaves first is not named.
#[tokio::test]
async fn pass_messages_are_batched_and_bounded() {
    let mut t = T::new("pass_template = \"Welcome {user}\"");
    set_cap(&mut t, 1000);
    let n = 2 * CHALLENGE_CHUNK + 10;
    let users: Vec<String> = (0..n).map(|i| format!("@u{i}:x")).collect();
    t.feed(users.iter().enumerate().map(|(i, u)| join(u, &format!("$j{i}"), None)).collect()).await;
    t.run(0);
    t.feed(users.iter().enumerate().map(|(i, u)| text(u, &format!("$m{i}"), "hi")).collect()).await;
    t.feed(vec![leave("@u0:x", "$l0")]).await;
    t.after(0);
    let first = welcomes(&t.take());
    assert_eq!(first.iter().map(|w| w.1.len()).collect::<Vec<_>>(), vec![CHALLENGE_CHUNK, CHALLENGE_CHUNK]);
    assert!(!first.iter().any(|w| w.1.contains(&"@u0:x".to_owned())), "left before the message");
    assert!(first[0].0.starts_with("Welcome @u1:x, @u2:x"), "{}", first[0].0);
    t.after(0);
    let second = welcomes(&t.take());
    assert_eq!(second.iter().map(|w| w.1.len()).collect::<Vec<_>>(), vec![9]);
}

/// A room in dry run posts nothing, a pass message included.
#[tokio::test]
async fn pass_message_is_not_posted_in_dry_run() {
    let mut t = T::new("pass_template = \"Welcome {user}\"\ndry_run = true");
    t.feed(vec![join("@u:x", "$j1", None)]).await;
    t.feed(vec![text("@u:x", "$m1", "hello")]).await;
    t.after(0);
    assert!(t.pending("@u:x").is_none());
    assert!(welcomes(&t.take()).is_empty());
}

/// A template that repeats `{user}` names fewer users per message, so it stays postable.
#[test]
fn long_pass_messages_name_fewer_users() {
    let users: Vec<OwnedUserId> = (0..CHALLENGE_CHUNK).map(|i| uid(&format!("@user{i:04}:example.org"))).collect();
    assert_eq!(welcome_chunk_len("hi {user}", &users), CHALLENGE_CHUNK);
    let heavy = "{user}".repeat(300);
    let n = welcome_chunk_len(&heavy, &users);
    assert!((1..CHALLENGE_CHUNK).contains(&n), "{n}");
    assert!(render_welcome(&heavy, &users[..n]).0.len() <= MAX_WELCOME_BYTES);
    assert_eq!(welcome_chunk_len(&"{user}".repeat(2000), &users), 1, "never none");
    assert_eq!(welcome_chunk_len("x", &users[..0]), 0);
}

/// Code notices of 2,000-byte lines hold fewer users, so plain plus HTML stays postable.
#[test]
fn long_code_notices_name_fewer_users() {
    let row = |len: usize| ((), "x".repeat(len), "y".repeat(len));
    let short: Vec<_> = (0..CHALLENGE_CHUNK + 3).map(|_| row(50)).collect();
    assert_eq!(notice_chunk_len(&short), CHALLENGE_CHUNK);
    let long: Vec<_> = (0..CHALLENGE_CHUNK).map(|_| row(2000)).collect();
    let n = notice_chunk_len(&long);
    assert!((1..CHALLENGE_CHUNK).contains(&n), "{n}");
    assert!(n * 4005 <= MAX_WELCOME_BYTES);
    assert_eq!(notice_chunk_len(&[row(40_000)]), 1, "never none");
    assert_eq!(notice_chunk_len::<()>(&[]), 0);
}

/// The log room gets one summary a day at `daily_summary`; a restart neither repeats nor
/// skips it, and a clock jump posts one.
#[tokio::test]
async fn daily_summary_fires_once_a_day() {
    let dir = TempDir::new("daily-summary");
    let path = dir.db();
    let build = || {
        let mut c = config("name = \"main\"");
        c.bot.log_room = Some("!log:x".try_into().unwrap());
        c.bot.daily_summary = Some("09:30".into());
        c.validate().unwrap();
        T::build(c, Store::open(&path).unwrap())
    };
    let summaries = |t: &T| -> Vec<String> {
        notices(&t.take())
            .into_iter()
            .filter(|(r, b)| r == "!log:x" && b.starts_with("daily summary"))
            .map(|n| n.1)
            .collect()
    };
    let mut t = build();
    let now = now_ms();
    t.e.tick(now);
    assert!(summaries(&t).is_empty(), "the first start only schedules it");
    let next: i64 = t.e.store.meta("summary_next_at").unwrap().unwrap().parse().unwrap();
    t.e.store.record_stat(next - 2 * DAY_MS, &room(), "passed").unwrap();
    t.e.store.record_stat(next - HOUR_MS, &room(), "passed").unwrap();
    assert_eq!(next.rem_euclid(DAY_MS), 9 * HOUR_MS + 30 * MIN_MS);
    assert!(next > now && next <= now + DAY_MS);
    t.e.tick(next - 1);
    assert!(summaries(&t).is_empty());
    t.e.tick(next);
    let s = summaries(&t);
    assert_eq!(s.len(), 1);
    assert!(s[0].contains("main: 0 pending, 0 challenged, 1 passed"), "{}", s[0]);
    t.e.tick(next + 1000);
    assert!(summaries(&t).is_empty(), "once");
    drop(t);

    let mut t = build();
    t.e.tick(next + 2000);
    assert!(summaries(&t).is_empty(), "a restart does not repeat it");
    t.e.tick(next + DAY_MS);
    assert_eq!(summaries(&t).len(), 1, "the next day");
    // The bot was down (or the clock jumped) for a week: one summary, then the usual time.
    t.e.tick(next + 8 * DAY_MS + 5);
    assert_eq!(summaries(&t).len(), 1);
    t.e.tick(next + 8 * DAY_MS + 10);
    assert!(summaries(&t).is_empty());
    assert_eq!(t.e.store.meta("summary_next_at").unwrap().unwrap(), (next + 9 * DAY_MS).to_string());
}

/// A stored time for another time of day, or more than a day ahead (the clock went back),
/// is replaced by the next configured time; without `daily_summary` nothing is posted.
#[tokio::test]
async fn daily_summary_rebases_a_stale_time() {
    let mut c = config("");
    c.bot.log_room = Some("!log:x".try_into().unwrap());
    c.bot.daily_summary = Some("00:00".into());
    let mut t = T::build(c, Store::memory().unwrap());
    let now = now_ms();
    let midnight = now - now.rem_euclid(DAY_MS) + DAY_MS;
    for stale in [midnight - 5, midnight + 30 * DAY_MS] {
        t.e.summary_next = None;
        t.e.store.set_meta("summary_next_at", &stale.to_string()).unwrap();
        t.e.tick(now);
        assert!(notices(&t.take()).is_empty(), "{stale}");
        assert_eq!(t.e.store.meta("summary_next_at").unwrap().unwrap(), midnight.to_string());
    }
    let mut t = T::new("");
    t.e.tick(now_ms() + 3 * DAY_MS);
    assert_eq!(t.e.store.meta("summary_next_at").unwrap(), None);
}

const NEW: &str = "!new:x";

fn join_in(room: &str, user: &str, id: &str) -> Ev {
    let Ev::Member(mut m) = join(user, id, None) else { unreachable!() };
    m.room = room.try_into().unwrap();
    Ev::Member(m)
}

/// A batch that covers `room`, so joins there after it are live.
async fn cover(t: &mut T, room: &str) {
    let Ev::Member(mut m) = join(BOT, "$botjoin", None) else { unreachable!() };
    m.room = room.try_into().unwrap();
    t.feed(vec![Ev::Member(m)]).await;
}

/// `watch` stores the room, joins it after the commit, and checks its joiners; its name
/// works in commands, and it survives a restart and a reload.
#[tokio::test]
async fn watch_adds_a_room_that_persists() {
    let dir = TempDir::new("watch");
    let path = dir.db();
    let mut t = T::on(&path, "name = \"main\"");
    let r = ask(&mut t, "$w1", &format!("watch {NEW} New")).await;
    assert!(r.contains("now watching new"), "{r}");
    let new: OwnedRoomId = NEW.try_into().unwrap();
    assert!(t.e.is_watched(&new));
    let row = t.e.store.watched().unwrap();
    assert_eq!((row.len(), row[0].name.as_deref(), row[0].added_by.as_str()), (1, Some("new"), ADMIN));

    cover(&mut t, NEW).await;
    t.feed(vec![join_in(NEW, "@u:x", "$j1")]).await;
    let key = (new.clone(), uid("@u:x"));
    assert!(t.e.entries.contains_key(&key), "joiners of the new room are checked");
    let r = ask(&mut t, "$w2", "timeout new 5m").await;
    assert_eq!(
        r,
        "timeout = 5m * in new; applies to new joins. 1 pending user(s) keep their challenge (they may also answer a new phrase; max_attempts applies to them now)"
    );
    let r = ask(&mut t, "$w3", "rooms").await;
    assert!(r.contains("!new:x") && r.contains("added by watch") && r.contains("config file"), "{r}");
    drop(t);

    let mut t = T::on(&path, "name = \"main\"");
    assert!(t.e.is_watched(&new), "a restart keeps it");
    assert!(t.e.entries.contains_key(&key), "and its pending users");
    assert_eq!(t.e.policy(&new).timeout, Duration::from_secs(300));
    t.e.reload_config(config("name = \"main\"")).await.unwrap();
    assert!(t.e.is_watched(&new), "a reload keeps it");
    assert_eq!(t.e.cfg.room_by_name("new").map(|r| r.id.as_str()), Some(NEW));
}

/// The bot joins a room it is not in, after the command's commit.
#[tokio::test]
async fn watch_joins_after_the_commit() {
    let mut t = T::new("");
    t.e.test.aliases.insert("#new:x".try_into().unwrap(), NEW.try_into().unwrap());
    t.feed(vec![text_in("!control:x", ADMIN, "$w1", ".hallpass watch #new:x")]).await;
    let reqs = t.take();
    let kinds: Vec<&str> = reqs
        .iter()
        .map(|r| match r {
            Request::Join { room } if room.as_str() == NEW => "join",
            Request::Notice { .. } => "reply",
            _ => "other",
        })
        .collect();
    assert_eq!(kinds, ["join", "reply"], "{reqs:?}");
    assert!(t.e.is_watched(&new_room()));
}

/// `unwatch` drops the room like a reload that leaves it out: pending users are let go,
/// their rows stay, and later joins are not checked. Config-file rooms stay.
#[tokio::test]
async fn unwatch_drops_a_room_added_by_command() {
    let mut t = T::new("name = \"main\"");
    ask(&mut t, "$w1", &format!("watch {NEW} new")).await;
    cover(&mut t, NEW).await;
    t.feed(vec![join_in(NEW, "@u:x", "$j1")]).await;
    t.take();
    let r = ask(&mut t, "$w2", "unwatch new").await;
    assert!(r.contains("stopped watching") && r.contains("1 pending"), "{r}");
    let new: OwnedRoomId = NEW.try_into().unwrap();
    assert!(!t.e.is_watched(&new) && t.e.entries.is_empty());
    assert!(t.e.store.watched().unwrap().is_empty());
    assert_eq!(t.e.store.load_pending().unwrap().len(), 1, "the row waits in case the room comes back");
    assert!(t.e.cfg.room(&new).is_none() && t.e.cfg.room_by_name("new").is_none());
    t.feed(vec![join_in(NEW, "@v:x", "$j2")]).await;
    assert!(t.e.entries.is_empty());
    t.after(120_000);
    assert!(removes(&t.take()).is_empty(), "nobody is removed from an unwatched room");

    let r = ask(&mut t, "$w3", "unwatch main").await;
    assert!(r.contains("config file"), "{r}");
    assert!(t.e.is_watched(&room()));
    // Watched again: the saved user is back, and checked against history first.
    ask(&mut t, "$w4", &format!("watch {NEW}")).await;
    assert!(t.e.entries.get(&(new, uid("@u:x"))).is_some_and(|e| e.p.needs_verify));
}

/// What `watch` refuses: non-admins, the control room, a watched room, a name in use,
/// and more than `MAX_ROOMS` rooms. Nothing is stored then.
#[tokio::test]
async fn watch_refusals() {
    let mut t = T::new("name = \"main\"");
    for (i, (cmd, want)) in [
        ("watch !control:x", "control or log room"),
        (&format!("watch {ROOM}"), "already watched"),
        ("watch !b:x main", "already used"),
        ("watch #unknown:x", "could not look up"),
    ]
    .into_iter()
    .enumerate()
    {
        let r = ask(&mut t, &format!("$r{i}"), cmd).await;
        assert!(r.contains(want), "{cmd}: {r}");
    }
    assert!(t.e.store.watched().unwrap().is_empty());
    // A moderator who is not a bot admin gets no reply in the control room.
    t.e.test.powers.insert(uid("@mod:x"), 100);
    t.feed(vec![text_in("!control:x", "@mod:x", "$m1", ".hallpass watch !b:x")]).await;
    assert!(t.take().is_empty());
    assert!(t.e.store.watched().unwrap().is_empty());
    // The bound counts every watched room.
    for i in 1..config::MAX_ROOMS {
        ask(&mut t, &format!("$n{i}"), &format!("watch !n{i}:x")).await;
    }
    assert_eq!(t.e.watched_rooms().len(), config::MAX_ROOMS);
    let r = ask(&mut t, "$full", "watch !one-more:x").await;
    assert!(r.contains(&config::MAX_ROOMS.to_string()), "{r}");
}

/// A failed write of the row stops the engine like any command write: the batch and its
/// join request are undone, and the room is not watched.
#[tokio::test]
async fn watch_write_failure_is_fatal() {
    let mut t = T::new("");
    t.e.on_batch(synced(vec![], false, "tok1")).await;
    t.e.store.exec("DROP TABLE watched");
    let events = vec![text_in("!control:x", ADMIN, "$w", &format!(".hallpass watch {NEW}"))];
    let err = run_batch(&mut t, events, "tok2").await.expect_err("the write failed");
    assert!(err.downcast_ref::<DbFailure>().is_some(), "{err:#}");
    assert!(t.take().is_empty(), "no reply and no join");
    assert!(!t.e.is_watched(&new_room()));
    assert_batch_undone(&t);
}

fn new_room() -> OwnedRoomId {
    NEW.try_into().unwrap()
}

/// A room added by `watch` has only `[defaults]`: when they make no valid policy (mode
/// phrase without a default phrase), `watch` refuses and stores nothing.
#[tokio::test]
async fn watch_refuses_defaults_that_do_not_validate() {
    let mut c = config("phrase = \"hello\"");
    c.defaults.mode = Some(Mode::Phrase);
    let mut t = T::build(c, Store::memory().unwrap());
    let r = ask(&mut t, "$w1", &format!("watch {NEW}")).await;
    assert!(r.contains("[defaults]") && r.contains("phrase"), "{r}");
    assert!(t.e.store.watched().unwrap().is_empty());
    assert!(!t.e.is_watched(&new_room()));
}

/// A `[[room]]` table for a room added by `watch` replaces its stored row, so removing
/// the table later stops watching the room.
#[tokio::test]
async fn a_config_table_replaces_the_watched_row() {
    let mut t = T::new("");
    ask(&mut t, "$w1", &format!("watch {NEW}")).await;
    let both = config(&format!("\n[[room]]\nid = \"{NEW}\""));
    t.e.reload_config(both).await.unwrap();
    assert!(t.e.store.watched().unwrap().is_empty(), "the file shadows the row");
    t.e.reload_config(config("")).await.unwrap();
    assert!(!t.e.is_watched(&new_room()));
}

/// `summary` shows, sets, turns off and drops the stored time; a new time re-bases the
/// saved next send, so the next summary follows it.
#[tokio::test]
async fn summary_command_sets_and_rebases() {
    let mut c = config("");
    c.bot.log_room = Some("!log:x".try_into().unwrap());
    c.bot.daily_summary = Some("00:00".into());
    let mut t = T::build(c, Store::memory().unwrap());
    let now = now_ms();
    t.e.tick(now);
    let r = ask(&mut t, "$s1", "summary").await;
    assert!(r.starts_with("daily_summary = 00:00 UTC; next in "), "{r}");
    let r = ask(&mut t, "$s2", "summary 9:30").await;
    assert!(r.starts_with("daily_summary = 9:30 UTC *; next in "), "{r}");
    assert_eq!(t.e.store.meta("bot.daily_summary").unwrap().as_deref(), Some("9:30"));
    let next: i64 = t.e.store.meta("summary_next_at").unwrap().unwrap().parse().unwrap();
    assert_eq!(next.rem_euclid(DAY_MS), 9 * HOUR_MS + 30 * MIN_MS);
    assert!(next > now && next <= now + DAY_MS + 1000);
    t.take();
    t.e.tick(next);
    assert!(notices(&t.take()).iter().any(|(r, b)| r == "!log:x" && b.starts_with("daily summary")));
    let r = ask(&mut t, "$s3", "summary off").await;
    assert_eq!(r, "daily_summary = (off) *");
    assert_eq!(t.e.cfg.bot.daily_summary, None);
    let r = ask(&mut t, "$s4", "summary default").await;
    assert!(r.starts_with("daily_summary = 00:00 UTC; next in "), "{r}");
    assert_eq!(t.e.store.meta("bot.daily_summary").unwrap(), None);
    let next: i64 = t.e.store.meta("summary_next_at").unwrap().unwrap().parse().unwrap();
    assert_eq!(next.rem_euclid(DAY_MS), 0);
}

/// `summary now` posts to the log room at once, or answers in place without one.
#[tokio::test]
async fn summary_now_posts_at_once() {
    let mut c = config("name = \"main\"");
    c.bot.log_room = Some("!log:x".try_into().unwrap());
    let mut t = T::build(c, Store::memory().unwrap());
    t.feed(vec![text_in("!control:x", ADMIN, "$n1", ".hallpass summary now")]).await;
    let n = notices(&t.take());
    assert!(n.iter().any(|(r, b)| r == "!log:x" && b.starts_with("daily summary") && b.contains("main: 0 pending")));
    assert!(n.iter().any(|(r, b)| r == "!control:x" && b == "summary posted to the log room"), "{n:?}");
    let mut t = T::new("name = \"main\"");
    let r = ask(&mut t, "$n2", "summary now").await;
    assert!(r.starts_with("there is no log room; the summary:\ndaily summary") && r.contains("main: 0"), "{r}");
}

/// The three bot settings survive a restart and a reload, `config bot` marks them, and a
/// stored value that no longer parses is ignored.
#[tokio::test]
async fn bot_overrides_survive_restart_and_reload() {
    let dir = TempDir::new("bot-overrides");
    let path = dir.db();
    let mut t = T::on(&path, "");
    assert_eq!(ask(&mut t, "$b1", "maxpending").await, "max_pending_per_room = 3");
    assert_eq!(ask(&mut t, "$b2", "maxpending 7").await, "max_pending_per_room = 7 *");
    assert_eq!(ask(&mut t, "$b3", "dryrun all on").await, "dry_run = true *");
    ask(&mut t, "$b4", "summary 10:00").await;
    drop(t);

    let mut t = T::on(&path, "");
    let check = |t: &T| {
        let b = &t.e.cfg.bot;
        assert_eq!((b.max_pending_per_room, b.dry_run, b.daily_summary.as_deref()), (7, true, Some("10:00")));
    };
    check(&t);
    t.e.reload_config(config("")).await.unwrap();
    check(&t);
    let r = ask(&mut t, "$b5", "config bot").await;
    for line in ["max_pending_per_room = 7 *", "dry_run = true *", "daily_summary = 10:00 UTC *", "admins = @admin:x"] {
        assert!(r.lines().any(|l| l == line), "{line}: {r}");
    }
    assert_eq!(ask(&mut t, "$b6", "maxpending default").await, "max_pending_per_room = 3");
    assert_eq!(t.e.cfg.bot.max_pending_per_room, 3);
    t.e.store.set_meta("bot.max_pending_per_room", "lots").unwrap();
    t.e.store.set_meta("bot.dry_run", "maybe").unwrap();
    drop(t);
    let t = T::on(&path, "");
    assert_eq!((t.e.cfg.bot.max_pending_per_room, t.e.cfg.bot.dry_run), (3, false), "unreadable values are ignored");
    assert_eq!(t.e.cfg.bot.daily_summary.as_deref(), Some("10:00"));
}

/// Global dry run turned off by command re-arms joiners who never saw a notice, as a
/// reload does. With `--dry-run` the value is stored, and dry run stays on.
#[tokio::test]
async fn dryrun_all_off_notifies_unnotified_joiners() {
    let mut t = T::new("");
    ask(&mut t, "$d1", "dryrun all on").await;
    t.feed(vec![join("@u:x", "$j", None)]).await;
    t.after(0);
    assert!(challenges(&t.take()).is_empty(), "dry run posts nothing");
    t.e.reschedule(&T::key("@u:x"), now_ms() + 5_000);
    assert_eq!(ask(&mut t, "$d2", "dryrun all off").await, "dry_run = false *");
    assert!(t.pending("@u:x").unwrap().deadline >= now_ms() + 59_000, "full timeout again");
    t.after(0);
    assert_eq!(challenges(&t.take()).len(), 1);

    let mut t = T::new("");
    t.e.set_cli_dry_run(true);
    let r = ask(&mut t, "$d3", "dryrun all off").await;
    assert!(r.starts_with("dry_run = true (--dry-run) (stored; --dry-run"), "{r}");
    assert_eq!(t.e.store.meta("bot.dry_run").unwrap().as_deref(), Some("off"));
    assert!(t.e.cfg.bot.dry_run);
    let r = ask(&mut t, "$d5", "dryrun all default").await;
    assert!(r.contains("(stored value dropped; --dry-run"), "{r}");
    assert_eq!(t.e.store.meta("bot.dry_run").unwrap(), None);
    // Per-room dry run still works.
    let r = ask(&mut t, "$d4", "dryrun !room:x on").await;
    assert!(r.starts_with("dry_run = true *"), "{r}");
}

/// `dry_run` in `[defaults]` outlives `dryrun all off`, and the reply says so.
#[tokio::test]
async fn dryrun_all_off_names_rooms_still_dry() {
    let mut t = T::new("");
    let mut c = config("");
    c.defaults.dry_run = Some(true);
    t.e.reload_config(c).await.unwrap();
    let r = ask(&mut t, "$d1", "dryrun all off").await;
    assert_eq!(r, "dry_run = false *; 1 room(s) stay in dry run from their own settings or [defaults]");
    assert_eq!(ask(&mut t, "$d2", "dryrun all").await, "dry_run = false *", "showing it adds nothing");
    ask(&mut t, "$d3", "dryrun !room:x off").await;
    assert_eq!(ask(&mut t, "$d4", "dryrun all off").await, "dry_run = false *");
}

/// `rename` names a config-file room (stored, wins over the file, `off` clears even the
/// file's name) and a room added by `watch`; names stay unique across stored rows.
#[tokio::test]
async fn rename_rooms() {
    let dir = TempDir::new("rename");
    let path = dir.db();
    let mut t = T::on(&path, "name = \"main\"");
    let r = ask(&mut t, "$r1", "rename main lobby").await;
    assert_eq!(r, "main (!room:x) is now named lobby");
    assert_eq!(t.e.cfg.room_by_name("lobby").map(|c| c.id.as_str()), Some(ROOM));
    assert!(t.e.cfg.room_by_name("main").is_none());
    assert_eq!(ask(&mut t, "$r2", "timeout lobby").await, "timeout = 1m in lobby");
    ask(&mut t, "$r3", &format!("watch {NEW} new")).await;
    assert!(ask(&mut t, "$r4", "rename lobby new").await.contains("already used"));
    t.e.store.set_room_name(&OwnedRoomId::try_from("!gone:x").unwrap(), Some("ghost")).unwrap();
    // A stored row of a room not in the config blocks nothing.
    assert!(ask(&mut t, "$r5", "rename new ghost").await.contains("is now named ghost"));
    assert!(ask(&mut t, "$r6", "rename !nope:x x").await.contains("not watched"));
    assert!(ask(&mut t, "$r7", "rename ghost newer").await.contains("is now named newer"));
    assert_eq!(t.e.store.watched().unwrap()[0].name.as_deref(), Some("newer"));
    drop(t);

    let mut t = T::on(&path, "name = \"main\"");
    assert_eq!(t.e.cfg.room_by_name("lobby").map(|c| c.id.as_str()), Some(ROOM), "a restart keeps it");
    assert_eq!(t.e.cfg.room_by_name("newer").map(|c| c.id.as_str()), Some(NEW));
    t.e.reload_config(config("name = \"main\"")).await.unwrap();
    assert_eq!(t.e.cfg.room_by_name("lobby").map(|c| c.id.as_str()), Some(ROOM), "a reload keeps it");
    let r = ask(&mut t, "$r8", "rename lobby off").await;
    assert_eq!(r, "lobby (!room:x) has no command name now");
    drop(t);
    let t = T::on(&path, "name = \"main\"");
    assert_eq!(t.e.cfg.room(&room()).unwrap().name, None, "off wins over the file's name");
    assert!(t.e.cfg.room_by_name("main").is_none());
}

/// The bot-setting commands need an admin and the control room; `version` answers any
/// user who may run commands, also in a watched room.
#[tokio::test]
async fn bot_commands_need_admins_and_version_answers_moderators() {
    let mut t = T::new("name = \"main\"");
    t.e.test.powers.insert(uid("@mod:x"), 100);
    for (i, cmd) in
        ["summary 09:00", "maxpending 9", "dryrun all on", "rename main x", "summary now"].iter().enumerate()
    {
        t.feed(vec![text_in("!control:x", "@mod:x", &format!("$m{i}"), &format!(".hallpass {cmd}"))]).await;
        assert!(t.take().is_empty(), "{cmd}");
        t.feed(vec![text(ADMIN, &format!("$a{i}"), &format!(".hallpass {cmd}"))]).await;
        let n = notices(&t.take());
        assert!(n.len() == 1 && n[0].1.contains("in the control room"), "{cmd}: {n:?}");
    }
    t.e.buckets.clear();
    t.feed(vec![text("@mod:x", "$v1", ".hallpass version")]).await;
    let n = notices(&t.take());
    assert_eq!(n.len(), 1, "{n:?}");
    assert!(n[0].1.starts_with(concat!("matrix-hallpass ", env!("CARGO_PKG_VERSION"), " (")), "{n:?}");
    assert_eq!(t.e.cfg.bot.max_pending_per_room, 3);
    assert_eq!(t.e.store.meta("bot.max_pending_per_room").unwrap(), None);
}

/// A failed write of a bot setting or a room name stops the engine like any command write.
#[tokio::test]
async fn bot_setting_write_failure_is_fatal() {
    for (cmd, sql) in [
        (
            "maxpending 9",
            "CREATE TRIGGER no_bot BEFORE INSERT ON meta WHEN NEW.key LIKE 'bot.%' BEGIN SELECT RAISE(ABORT, 'no'); END;",
        ),
        (
            "rename !room:x lobby",
            "CREATE TRIGGER no_names BEFORE INSERT ON room_names BEGIN SELECT RAISE(ABORT, 'no'); END;",
        ),
    ] {
        let mut t = T::new("");
        t.e.on_batch(synced(vec![], false, "tok1")).await;
        t.e.store.exec(sql);
        let events = vec![text_in("!control:x", ADMIN, "$w", &format!(".hallpass {cmd}"))];
        let err = run_batch(&mut t, events, "tok2").await.expect_err("the write failed");
        assert!(err.downcast_ref::<DbFailure>().is_some(), "{cmd}: {err:#}");
        assert!(t.take().is_empty(), "{cmd}: no reply");
        assert_eq!(t.e.cfg.bot.max_pending_per_room, 3);
        assert!(t.e.cfg.room_by_name("lobby").is_none());
        assert_batch_undone(&t);
    }
}

/// The orphan row keeps its name on disk; when its room returns, a watch-added room that
/// took the name meanwhile keeps it.
#[tokio::test]
async fn a_returning_room_does_not_take_back_a_name() {
    let mut t = T::new("");
    t.e.store.set_room_name(&OwnedRoomId::try_from("!gone:x").unwrap(), Some("ghost")).unwrap();
    ask(&mut t, "$g1", &format!("watch {NEW} ghost")).await;
    t.e.reload_config(config("\n[[room]]\nid = \"!gone:x\"")).await.unwrap();
    assert_eq!(t.e.cfg.room_by_name("ghost").map(|c| c.id.as_str()), Some(NEW));
    assert_eq!(t.e.cfg.room(&OwnedRoomId::try_from("!gone:x").unwrap()).unwrap().name, None);
    assert_eq!(t.e.store.room_names().unwrap().len(), 1, "the row stays on disk");
}

/// A raised cap ends a raid the room is now well under, so the next raid alerts again.
#[tokio::test]
async fn raising_the_cap_ends_the_raid_episode() {
    let mut t = T::new("");
    log_room(&mut t);
    let joins: Vec<Ev> = (1..=4).map(|i| join(&format!("@u{i}:x"), &format!("$j{i}"), None)).collect();
    t.feed(joins).await;
    assert!(t.e.overflowing(&room()));
    t.e.audit.flush().await;
    t.take();
    ask_any(&mut t, "$c1", "maxpending 10").await;
    assert!(!t.e.overflowing(&room()), "4 pending, half the new cap is 5");
    let joins: Vec<Ev> = (5..=11).map(|i| join(&format!("@u{i}:x"), &format!("$j{i}"), None)).collect();
    t.feed(joins).await;
    assert!(t.e.overflowing(&room()));
    t.e.audit.flush().await;
    let lines = log_lines(&t.take());
    assert_eq!(lines.iter().filter(|l| l.contains("max_pending_per_room); new joiners")).count(), 1, "{lines:?}");
    // A reload that raises the cap ends the episode too.
    let mut c = config("");
    c.bot.max_pending_per_room = 100;
    t.e.store.delete_meta("bot.max_pending_per_room").unwrap();
    t.e.reload_config(c).await.unwrap();
    assert!(!t.e.overflowing(&room()));
}

/// A stored value that replaces a different file value is reported on reload.
#[tokio::test]
async fn reload_reports_overrides_that_mask_the_file() {
    let mut t = T::new("");
    log_room(&mut t);
    ask_any(&mut t, "$o1", "dryrun all off").await;
    let with_log = |dry: bool| {
        let mut c = config("");
        c.bot.log_room = Some("!log:x".try_into().unwrap());
        c.bot.dry_run = dry;
        c
    };
    t.e.reload_config(with_log(false)).await.unwrap();
    t.e.audit.flush().await;
    assert!(!log_lines(&t.take()).iter().any(|l| l.contains("replaces")), "same value: no warning");
    t.e.reload_config(with_log(true)).await.unwrap();
    assert!(!t.e.cfg.bot.dry_run);
    t.e.audit.flush().await;
    let lines = log_lines(&t.take());
    assert!(
        lines.iter().any(|l| l.contains("dry_run = false set by command replaces true in the config file")),
        "{lines:?}"
    );
}

/// Run an admin command in the control room; the log room may get lines too.
async fn ask_any(t: &mut T, id: &str, body: &str) {
    t.feed(vec![text_in("!control:x", ADMIN, id, &format!(".hallpass {body}"))]).await;
}

fn set_nicks(reqs: &[Request]) -> Vec<(String, Option<String>)> {
    reqs.iter()
        .filter_map(|r| match r {
            Request::SetNick { room, nick } => Some((room.to_string(), nick.clone())),
            _ => None,
        })
        .collect()
}

/// A command that changes `nick` sends one change; other settings and repeats send none; with
/// no nick left (and none in the file) the profile name goes back.
#[tokio::test]
async fn nick_commands_send_the_member_change() {
    let mut t = T::new("name = \"main\"");
    ask_any(&mut t, "$n1", "nick main Hallpass").await;
    let reqs = t.take();
    assert_eq!(set_nicks(&reqs), [(ROOM.to_owned(), Some("Hallpass".to_owned()))]);
    assert!(notices(&reqs).iter().any(|(_, b)| b == "nick = Hallpass * in main"), "{reqs:?}");
    assert_eq!(ask(&mut t, "$n2", "nick main").await, "nick = Hallpass * in main");

    ask_any(&mut t, "$n3", "nick main Hallpass").await;
    ask_any(&mut t, "$n4", "timeout main 5m").await;
    assert!(set_nicks(&t.take()).is_empty(), "same nick, other setting: nothing to send");

    ask_any(&mut t, "$n5", "nick main Hall Pass").await;
    assert_eq!(set_nicks(&t.take()), [(ROOM.to_owned(), Some("Hall Pass".to_owned()))]);
    ask_any(&mut t, "$n6", "unset main nick").await;
    assert_eq!(set_nicks(&t.take()), [(ROOM.to_owned(), None)], "no nick left: the profile name returns");
    ask_any(&mut t, "$n7", "nick main Again").await;
    t.take();
    ask_any(&mut t, "$n8", "reset main").await;
    assert_eq!(set_nicks(&t.take()), [(ROOM.to_owned(), None)]);
}

/// With a nick in the file, `unset` goes back to the file's nick, not the profile name.
#[tokio::test]
async fn unsetting_a_nick_returns_to_the_files_nick() {
    let mut t = T::new("name = \"main\"\nnick = \"Filed\"");
    ask_any(&mut t, "$n1", "nick main Other").await;
    t.take();
    ask_any(&mut t, "$n2", "unset main nick").await;
    assert_eq!(set_nicks(&t.take()), [(ROOM.to_owned(), Some("Filed".to_owned()))]);
}

#[tokio::test]
async fn a_nick_that_is_too_long_is_refused_and_nothing_is_sent() {
    let mut t = T::new("name = \"main\"");
    let long = "a".repeat(config::MAX_NICK_LEN + 1);
    let r = ask(&mut t, "$n1", &format!("nick main {long}")).await;
    assert!(r.contains("nick must be at most"), "{r}");
    assert!(t.take().is_empty());
}

/// `check_room` sets the nick when the bot's name in the room differs, and only then; a room
/// with no nick is never touched.
#[tokio::test]
async fn check_room_sets_a_differing_nick() {
    let mut t = T::new("nick = \"Hallpass\"");
    t.e.test.own_nicks.insert(room(), Some("hallpass-bot".to_owned()));
    t.e.check_room(&room(), Vec::new()).await;
    assert_eq!(set_nicks(&t.take()), [(ROOM.to_owned(), Some("Hallpass".to_owned()))]);

    t.e.test.own_nicks.insert(room(), Some("Hallpass".to_owned()));
    t.e.check_room(&room(), Vec::new()).await;
    assert!(set_nicks(&t.take()).is_empty(), "already right");

    t.e.test.own_nicks.insert(room(), None);
    t.e.check_room(&room(), Vec::new()).await;
    assert_eq!(set_nicks(&t.take()).len(), 1, "no display name in the room differs too");

    let mut t = T::new("");
    t.e.test.own_nicks.insert(room(), Some("whatever".to_owned()));
    t.e.check_room(&room(), Vec::new()).await;
    assert!(set_nicks(&t.take()).is_empty(), "no nick set: the room is left alone");
}

/// A reload that brings a nick sets it; a result is reported in the log room.
#[tokio::test]
async fn a_reload_applies_a_new_nick_and_the_result_is_logged() {
    let mut t = T::new("name = \"main\"");
    log_room(&mut t);
    t.e.test.own_nicks.insert(room(), Some("old".to_owned()));
    let mut c = config("name = \"main\"\nnick = \"New\"");
    c.bot.log_room = Some("!log:x".try_into().unwrap());
    t.e.reload_config(c).await.unwrap();
    // (The first log line is "config reloaded".)
    assert_eq!(set_nicks(&t.take()), [(ROOM.to_owned(), Some("New".to_owned()))]);

    let done =
        |nick: Option<&str>, result| ActionResult::NickSet { room: room(), nick: nick.map(str::to_owned), result };
    t.e.on_result(done(Some("New"), Ok(Some("New".into()))));
    t.e.on_result(done(None, Ok(Some("Profile".into()))));
    t.e.on_result(done(None, Ok(None)));
    t.e.on_result(done(Some("New"), Err("HTTP 403: Forbidden".into())));
    t.e.audit.flush().await;
    let lines = log_lines(&t.take()).join("\n");
    assert_eq!(
        lines.lines().skip(1).collect::<Vec<_>>(),
        [
            "nick in !room:x: set to \"New\"",
            "nick in !room:x: back to the profile name \"Profile\"",
            "nick in !room:x: back to the profile name (the account has none)",
            "[error] nick in !room:x: HTTP 403: Forbidden",
        ]
    );
}

fn nick_done(nick: Option<&str>, result: Result<Option<String>, String>) -> ActionResult {
    ActionResult::NickSet { room: room(), nick: nick.map(str::to_owned), result }
}

fn nick_applied(t: &T) -> Option<String> {
    t.e.store.meta(&nick_applied_key(&room())).unwrap()
}

/// A nick the bot set is undone when the file drops it on a reload; once the profile name is
/// back, the record is gone and later reloads send nothing.
#[tokio::test]
async fn a_nick_dropped_from_the_file_is_undone_on_reload() {
    let mut t = T::new("name = \"main\"\nnick = \"Filed\"");
    t.e.test.own_nicks.insert(room(), Some("hallpass-bot".to_owned()));
    t.e.on_result(nick_done(Some("Filed"), Ok(Some("Filed".into()))));
    assert_eq!(nick_applied(&t).as_deref(), Some("Filed"));
    t.take();

    t.e.test.own_nicks.insert(room(), Some("Filed".to_owned()));
    t.e.reload_config(config("name = \"main\"")).await.unwrap();
    assert_eq!(set_nicks(&t.take()), [(ROOM.to_owned(), None)], "the profile name returns");

    t.e.on_result(nick_done(None, Ok(Some("Profile".into()))));
    assert_eq!(nick_applied(&t), None, "no name of ours left");
    t.e.reload_config(config("name = \"main\"")).await.unwrap();
    assert!(set_nicks(&t.take()).is_empty());
}

/// The same after a restart: the record is in SQLite, and `check_room` at start reads it.
#[tokio::test]
async fn a_nick_dropped_from_the_file_is_undone_after_a_restart() {
    let dir = TempDir::new("nick-applied");
    {
        let mut t = T::on(&dir.db(), "nick = \"Filed\"");
        t.e.on_result(nick_done(Some("Filed"), Ok(Some("Filed".into()))));
    }
    let mut t = T::on(&dir.db(), "");
    t.e.test.own_nicks.insert(room(), Some("Filed".to_owned()));
    t.e.check_room(&room(), Vec::new()).await;
    assert_eq!(set_nicks(&t.take()), [(ROOM.to_owned(), None)]);
}

/// A failed change records nothing; a name someone else chose, or a room that never had a
/// nick, is left alone.
#[tokio::test]
async fn a_dropped_nick_leaves_other_names_alone() {
    let mut t = T::new("");
    t.e.on_result(nick_done(Some("Filed"), Err("HTTP 403: Forbidden".into())));
    assert_eq!(nick_applied(&t), None, "a failure records nothing");
    t.e.test.own_nicks.insert(room(), Some("Filed".to_owned()));
    t.e.check_room(&room(), Vec::new()).await;
    assert!(set_nicks(&t.take()).is_empty(), "never set by the bot");

    // Recorded by a run that still had the nick in the file.
    t.e.store.set_meta(&nick_applied_key(&room()), "Filed").unwrap();
    t.e.test.own_nicks.insert(room(), Some("Chosen".to_owned()));
    t.e.check_room(&room(), Vec::new()).await;
    assert!(set_nicks(&t.take()).is_empty(), "someone chose another name");
    t.e.test.own_nicks.insert(room(), None);
    t.e.check_room(&room(), Vec::new()).await;
    assert!(set_nicks(&t.take()).is_empty(), "no name in the room is not the bot's nick");
}

/// The bot's own member event in `ROOM` with display name `name`.
fn bot_member(id: &str, name: Option<&str>) -> Ev {
    Ev::Member(MemberEv {
        room: ROOM.try_into().unwrap(),
        sender: BOT.try_into().unwrap(),
        user: BOT.try_into().unwrap(),
        membership: Membership::Join,
        prev: Some(Membership::Join),
        prev_sender: None,
        event_id: id.try_into().unwrap(),
        ts: now_ms(),
        from_gap: false,
        pre_existing: false,
        state_bot_joined: false,
        displayname: name.map(str::to_owned),
    })
}

/// A rename of the bot in a live batch is put back; the echo of the fix, a room with no
/// `nick`, an unwatched room and the initial sync send nothing.
#[tokio::test]
async fn a_rename_of_the_bot_is_undone_live() {
    let mut t = T::new("nick = \"Hallpass\"");
    t.feed(vec![bot_member("$r1", Some("Other"))]).await;
    assert_eq!(set_nicks(&t.take()), [(ROOM.to_owned(), Some("Hallpass".to_owned()))]);
    t.feed(vec![bot_member("$r2", Some("Hallpass"))]).await;
    assert!(set_nicks(&t.take()).is_empty(), "the echo carries the nick");

    let mut t = T::new("nick = \"Hallpass\"");
    t.feed(vec![bot_member("$r1", None)]).await;
    assert_eq!(set_nicks(&t.take()).len(), 1, "an account with no name differs too");

    let mut t = T::new("nick = \"Hallpass\"");
    t.e.on_batch(synced(vec![bot_member("$r1", Some("Other"))], true, "tok")).await;
    assert!(set_nicks(&t.take()).is_empty(), "the initial sync: check_room covers the start");

    let mut t = T::new("");
    t.feed(vec![bot_member("$r1", Some("Other"))]).await;
    assert!(set_nicks(&t.take()).is_empty(), "no nick set");

    let mut t = T::new("nick = \"Hallpass\"");
    let Ev::Member(mut elsewhere) = bot_member("$r1", Some("Other")) else { unreachable!() };
    elsewhere.room = "!other:x".try_into().unwrap();
    t.feed(vec![Ev::Member(elsewhere)]).await;
    assert!(set_nicks(&t.take()).is_empty(), "not a watched room");
}

/// Two renames within the cooldown cost one change and one warning; after it, a rename is
/// put back again.
#[tokio::test]
async fn a_second_rename_within_the_cooldown_is_warned_not_fixed() {
    let mut t = T::new("nick = \"Hallpass\"");
    log_room(&mut t);
    t.feed(vec![bot_member("$r1", Some("A"))]).await;
    t.feed(vec![bot_member("$r2", Some("B"))]).await;
    t.feed(vec![bot_member("$r3", Some("C"))]).await;
    let reqs = t.flushed().await;
    assert_eq!(set_nicks(&reqs), [(ROOM.to_owned(), Some("Hallpass".to_owned()))], "one change");
    let lines = log_lines(&reqs);
    let warns: Vec<_> = lines.iter().filter(|l| l.contains("changed again within 60s")).collect();
    assert_eq!(warns.len(), 1, "one warning per cooldown: {lines:?}");
    assert!(warns[0].starts_with("[warn] nick in !room:x"), "{warns:?}");

    let past = Instant::now().checked_sub(config::NICK_FIX_COOLDOWN + Duration::from_secs(1)).unwrap();
    t.e.room_mut(&room()).nick_fixed_at = Some(past);
    t.feed(vec![bot_member("$r4", Some("D"))]).await;
    assert_eq!(set_nicks(&t.take()).len(), 1, "after the cooldown it is put back again");
    t.feed(vec![bot_member("$r5", Some("E"))]).await;
    t.e.audit.flush().await;
    let lines = log_lines(&t.take());
    assert_eq!(lines.iter().filter(|l| l.contains("changed again")).count(), 1, "a new cooldown warns again");
}

/// 50 is the default for kick and redact; `kick` and `redact` here move those thresholds.
fn bot_levels(level: i64, kick: i64, redact: i64) -> RoomPowerLevels {
    let content: matrix_sdk::ruma::events::room::power_levels::RoomPowerLevelsEventContent =
        serde_json::from_value(serde_json::json!({ "users": { BOT: level }, "kick": kick, "redact": redact })).unwrap();
    let rules = matrix_sdk::ruma::RoomVersionId::V11.rules().unwrap().authorization;
    RoomPowerLevels::new(
        matrix_sdk::ruma::events::room::power_levels::RoomPowerLevelsSource::Original(content),
        &rules,
        vec![],
    )
}

/// Missing powers are reported when they change; when they are back, `[Powers OK]` follows
/// once. A room that starts with full powers says nothing.
#[tokio::test]
async fn power_restored_is_reported_once() {
    async fn step(t: &mut T, pl: RoomPowerLevels) -> Vec<String> {
        t.e.test.room_power_levels.insert(room(), pl);
        t.e.on_power_levels(&room()).await;
        t.e.audit.flush().await;
        log_lines(&t.take())
    }
    let mut t = T::new("");
    log_room(&mut t);
    assert!(step(&mut t, bot_levels(50, 50, 50)).await.is_empty(), "full powers at first sight: quiet");
    assert_eq!(
        step(&mut t, bot_levels(0, 50, 50)).await,
        ["[error] missing power in !room:x: the bot cannot kick, redact; raise its power level"]
    );
    // Kick is back, redact is not: the remaining list is posted again.
    assert_eq!(
        step(&mut t, bot_levels(10, 10, 50)).await,
        ["[error] missing power in !room:x: the bot cannot redact; raise its power level"]
    );
    assert_eq!(step(&mut t, bot_levels(50, 50, 50)).await, ["powers ok in !room:x: the bot can now redact"]);
    // The same powers again, and a change that lacks nothing new: nothing.
    assert!(step(&mut t, bot_levels(50, 50, 50)).await.is_empty());
    assert!(step(&mut t, bot_levels(60, 50, 50)).await.is_empty());
}

#[test]
fn the_join_requirement_names_the_action_and_the_consequence() {
    let left = Duration::from_secs(1800);
    let with = |f: fn(&mut Policy)| {
        let mut p = Policy::default();
        f(&mut p);
        p
    };
    let line = |p: &Policy, dry| report::join_requirement(p, left, dry);
    let any = Policy::default();
    assert_eq!(line(&any, false), "must post any message within 30m or be kicked; notice posted");
    assert_eq!(
        line(&with(|p| p.mode = Mode::Count), false),
        "must post 3 messages within 30m or be kicked; notice posted"
    );
    assert_eq!(
        line(&with(|p| (p.mode, p.count) = (Mode::Count, 1)), false),
        "must post 1 message within 30m or be kicked; notice posted"
    );
    assert_eq!(
        line(&with(|p| p.mode = Mode::Phrase), false),
        "must post the phrase within 30m or be kicked; notice posted"
    );
    assert_eq!(
        line(&with(|p| p.mode = Mode::Code), false),
        "must post their code within 30m or be kicked; notice posted"
    );
    assert_eq!(line(&with(|p| p.ban_after = 1), false), "must post any message within 30m or be banned; notice posted");
    assert_eq!(
        line(&with(|p| (p.ban_after, p.ban_window) = (2, Duration::from_secs(86_400))), false),
        "must post any message within 30m or be kicked (ban at 2 kicks in 1d); notice posted",
        "ban_after above 1 names the rule; the prior kicks are not read"
    );
    assert_eq!(
        line(&with(|p| p.notify = false), false),
        "must post any message within 30m or be kicked; no notice (notify off)"
    );
    assert_eq!(line(&any, true), "must post any message within 30m or be kicked; dry run: no notice, no kick");
}

/// The join line in the log room, per mode; no second line, and none called "challenged".
#[tokio::test]
async fn the_join_line_says_what_the_joiner_must_do() {
    for (extra, want) in [
        ("", "must post any message within 1m or be kicked; notice posted"),
        ("mode = \"count\"\ncount = 2", "must post 2 messages within 1m or be kicked; notice posted"),
        ("mode = \"phrase\"\nphrase = \"open\"", "must post the phrase within 1m or be kicked; notice posted"),
        ("mode = \"code\"\nban_after = 1", "must post their code within 1m or be banned; notice posted"),
        ("notify = false", "must post any message within 1m or be kicked; no notice (notify off)"),
    ] {
        let mut t = T::new(extra);
        log_room(&mut t);
        t.feed(vec![join("@u:x", "$j", None)]).await;
        t.after(0);
        t.e.audit.flush().await;
        assert_eq!(log_lines(&t.take()), [format!("watching @u:x in !room:x: {want}")], "{extra}");
    }
}

/// Dry run: one line for the joiner, tagged as dry run, and later one `would kick`.
#[tokio::test]
async fn dry_run_logs_one_join_line_and_a_would_kick() {
    let mut t = T::new("dry_run = true");
    log_room(&mut t);
    t.feed(vec![join("@u:x", "$j", None)]).await;
    t.after(5_000);
    let reqs = t.flushed().await;
    assert!(challenges(&reqs).is_empty());
    assert_eq!(
        log_lines(&reqs),
        [
            "watching (dry run) @u:x in !room:x: must post any message within 1m or be kicked; dry run: no notice, no kick"
        ]
    );
    let html = reqs.iter().find_map(|r| match r {
        Request::Notice { room, html, .. } if room.as_str() == "!log:x" => html.clone(),
        _ => None,
    });
    assert!(html.unwrap().starts_with("<b>[Watching (dry run)]</b> <code>@u:x</code>"));

    t.after(61_000);
    t.e.audit.flush().await;
    assert_eq!(log_lines(&t.take()), ["would kick @u:x in !room:x: timed out after 1m"]);
}

/// A moderator's kick or ban of someone not pending, in dry run, reads `would kick`.
#[tokio::test]
async fn dry_run_moderation_logs_would_kick_and_would_ban() {
    let mut t = T::new("dry_run = true");
    log_room(&mut t);
    t.e.execute(&uid(ADMIN), Cmd::Kick(uid("@v:x")), Some(room()), &room()).await.unwrap();
    t.e.execute(&uid(ADMIN), Cmd::Ban { user: uid("@v:x") }, Some(room()), &room()).await.unwrap();
    t.e.audit.flush().await;
    // Both lines go out in one notice.
    assert_eq!(
        log_lines(&t.take()).join("\n"),
        "would kick @v:x in !room:x: by @admin:x\nwould ban @v:x in !room:x: by @admin:x"
    );
}

fn apple_facts() -> RoomFacts {
    RoomFacts {
        name: Some("Apple".into()),
        alias: Some("#apple:x".into()),
        bot_state: Some("joined"),
        members: Some(42),
    }
}

/// `rooms` gives a header and one block per room: identity, link, connection, assigned
/// settings (`*` = changed by command) and health.
#[tokio::test]
async fn rooms_shows_each_room_with_nick_and_pending_count() {
    let mut t = T::new("name = \"main\"\nnick = \"Hallpass\"\nmode = \"count\"\nexempt_invited = false");
    t.e.test.facts.insert(room(), apple_facts());
    t.e.test.join_rules.insert(room(), JoinRule::Public);
    t.feed(vec![join("@u:x", "$j", None), join("@v:x", "$k", None)]).await;
    t.e.store.add_exempt(&room(), &uid("@w:x"), &uid(ADMIN), 1).unwrap();
    t.e.store.record_stat(now_ms(), &room(), "passed").unwrap();
    t.e.store.record_stat(now_ms(), &room(), "passed").unwrap();
    t.e.store.record_stat(now_ms(), &room(), "kicked").unwrap();
    t.e.store.record_stat(now_ms() - 8 * DAY_MS, &room(), "banned").unwrap();
    t.e.room_mut(&room()).powers =
        Some(Powers { kick: true, ban: true, redact: false, send: true, voice: true, reactions: true });
    ask_any(&mut t, "$s1", "timeout main 5m").await;
    t.take();

    let r = ask(&mut t, "$r1", "rooms").await;
    let lines: Vec<&str> = r.lines().collect();
    assert_eq!(lines[0], "bot @bot:x, profile name unknown", "{r}");
    assert_eq!(lines[1], "control room !control:x, log room none");
    assert_eq!(lines[2], "dry run all off, max_pending_per_room 3, daily_summary off");
    assert_eq!(lines[3], "1 of 100 rooms watched");
    assert_eq!(lines[5], "Apple [main]");
    let block = &lines[6..11];
    assert_eq!(block[0], "  room     !room:x, #apple:x");
    assert_eq!(block[1], "  link     https://matrix.to/#/#apple:x");
    assert_eq!(block[2], "  bot      joined, 42 members, join rule public, config file");
    assert_eq!(
        block[3],
        "  assigned enabled, dry run off, mode count 3, timeout 5m *, notify on, nick \"Hallpass\", ban_after 0, exemptions 1"
    );
    assert_eq!(block[4], "  health   powers missing redact, 2 pending, 7 days: 2 passed, 0 left, 1 kicked, 0 banned");
    assert_eq!(lines.last(), Some(&"* = changed by command"));
}

/// A room the bot is not in, with no name and no alias, still gets a block; the link falls
/// back to the room ID.
#[tokio::test]
async fn rooms_shows_a_room_the_bot_is_not_in() {
    let mut t = T::new("name = \"main\"\ndry_run = true");
    t.e.test.facts.insert(room(), RoomFacts { bot_state: Some("not joined"), ..RoomFacts::default() });
    t.e.test.tombstones.insert(room(), Some(new_room()));
    let r = ask(&mut t, "$r1", "rooms main").await;
    assert!(
        r.starts_with("(no name) [main]\n  room     !room:x\n  link     https://matrix.to/#/!room:x?via=x\n"),
        "{r}"
    );
    assert!(r.contains("  bot      not joined, config file, upgraded, replaced by !new:x\n"), "{r}");
    assert!(r.contains("dry run on,"), "{r}");
    assert!(r.contains("no nick,") && r.contains("powers unknown, 0 pending"), "{r}");
    assert!(!r.contains("profile name"), "one room: no bot header");
}

#[tokio::test]
async fn rooms_short_is_one_line_per_room() {
    let mut t = T::new("name = \"main\"");
    let r = ask(&mut t, "$r1", "rooms short").await;
    assert_eq!(r, "!room:x [main]: enabled, mode any, config file");
}

/// A room name is a remote user's text: it stays on one line and is bounded.
#[test]
fn room_names_in_replies_are_flattened_and_bounded() {
    assert_eq!(report::one_line("two\nlines\u{7}here", 80), "two lines here");
    assert_eq!(report::one_line(&"a".repeat(200), 10), "aaaaaaaaaa...");
    assert_eq!(report::one_line("  plain  ", 80), "plain");
    assert_eq!(report::one_line("a\u{202e}b\u{2066}c\u{2069}d\u{202a}", 80), "abcd", "bidi controls are dropped");
    let o = report::RoomOverview {
        id: room(),
        name: Some("evil\n  health   powers ok".into()),
        command_name: None,
        alias: None,
        bot_state: None,
        members: None,
        join_rule: None,
        from_command: true,
        upgraded: None,
        policy: Policy::default(),
        changed: PolicyLayer::default(),
        dry: false,
        exemptions: None,
        powers: "unknown".into(),
        pending: 0,
        week: None,
    };
    let block = report::format_room_block(&o);
    assert_eq!(block.lines().next(), Some("evil   health   powers ok"));
    assert_eq!(block.lines().count(), 6, "{block}");
    assert!(
        block.contains("added by watch") && block.contains("exemptions ?") && block.contains("7 days: unavailable")
    );
}

/// Many rooms split across notices; no block is cut and nothing is lost.
#[test]
fn a_long_reply_is_split_between_blocks() {
    let blocks: Vec<String> = (0..60).map(|i| format!("room {i}\n{}", "x".repeat(1000))).collect();
    let reply = Reply::preformatted_blocks(&blocks, "\n\n");
    let all: Vec<&Reply> = std::iter::once(&reply).chain(reply.more.iter()).collect();
    assert!(all.len() > 1 && all.len() <= 6, "{}", all.len());
    assert!(all.iter().all(|r| r.plain.len() <= MAX_REPLY_BYTES));
    assert!(all.iter().all(|r| r.html.as_deref().is_some_and(|h| h.starts_with("<pre>"))));
    let joined = all.iter().map(|r| r.plain.as_str()).collect::<Vec<_>>().join("\n\n");
    assert_eq!(joined, blocks.join("\n\n"));
    // One block over the limit goes out alone; nothing at all is an empty reply.
    let big = Reply::preformatted_blocks(&["y".repeat(MAX_REPLY_BYTES + 5), "z".into()], "\n");
    assert_eq!((big.plain.len(), big.more.len()), (MAX_REPLY_BYTES + 5, 1));
    assert_eq!(Reply::preformatted_blocks(&[], "\n").plain, "");
}

/// `rooms` over many rooms posts more than one notice, in order, all to the asking room.
#[tokio::test]
async fn rooms_for_many_rooms_posts_several_notices() {
    let mut t = T::new("name = \"main\"");
    for i in 0..60 {
        let id: OwnedRoomId = format!("!r{i}:x").try_into().unwrap();
        let mut cfg = (*t.e.cfg).clone();
        cfg.rooms.push(config::RoomConfig {
            id: id.clone(),
            name: Some(format!("room-{i}")),
            policy: PolicyLayer::default(),
            from_command: true,
        });
        t.e.cfg = Arc::new(cfg);
        let conf = RoomConf { policy: t.e.cfg.policy_for(&id, None), overrides: None };
        t.e.room_mut(&id).conf = Some(conf);
        t.e.test.facts.insert(id, RoomFacts { name: Some("N".repeat(80)), ..apple_facts() });
    }
    t.feed(vec![text_in("!control:x", ADMIN, "$r1", ".hallpass rooms")]).await;
    let n = notices(&t.take());
    assert!(n.len() > 1 && n.iter().all(|(room, _)| room == "!control:x"), "{}", n.len());
    assert!(n[0].1.starts_with("bot @bot:x"));
    assert!(n.last().unwrap().1.ends_with("* = changed by command"));
    assert_eq!(n.iter().map(|(_, b)| b.matches("\n  health").count()).sum::<usize>(), 61);
}

/// `status` names the nick the room is set to.
#[tokio::test]
async fn status_shows_the_nick() {
    let mut t = T::new("name = \"main\"\nnick = \"Hallpass\"");
    let r = ask(&mut t, "$st", "status main").await;
    assert!(r.contains(", nick Hallpass, powers:"), "{r}");
    let mut t = T::new("name = \"main\"");
    assert!(!ask(&mut t, "$st", "status main").await.contains("nick"));
}

/// Two quick nick changes that finish out of order: the late result of the old nick does not
/// overwrite the record, and the current nick is sent again.
#[tokio::test]
async fn a_late_result_for_an_old_nick_resends_the_current_one() {
    let mut t = T::new("name = \"main\"");
    ask_any(&mut t, "$n1", "nick main A").await;
    ask_any(&mut t, "$n2", "nick main B").await;
    t.take();
    t.e.on_result(nick_done(Some("B"), Ok(Some("B".into()))));
    assert_eq!(nick_applied(&t).as_deref(), Some("B"));
    assert!(set_nicks(&t.take()).is_empty(), "the current nick landed");
    t.e.on_result(nick_done(Some("A"), Ok(Some("A".into()))));
    assert_eq!(nick_applied(&t).as_deref(), Some("B"), "the stale result is not recorded");
    assert_eq!(set_nicks(&t.take()), [(ROOM.to_owned(), Some("B".to_owned()))], "B is sent again");

    // Unset while A was in flight: the late A result puts the profile name back.
    ask_any(&mut t, "$n3", "unset main nick").await;
    t.take();
    t.e.on_result(nick_done(Some("A"), Ok(Some("A".into()))));
    assert_eq!(set_nicks(&t.take()), [(ROOM.to_owned(), None)]);
}

/// A rename inside the cooldown is put back by the timers once the cooldown ends, and a
/// rename back to the nick before then cancels it.
#[tokio::test]
async fn a_rename_within_the_cooldown_is_put_back_when_it_ends() {
    let past = || Instant::now().checked_sub(config::NICK_FIX_COOLDOWN + Duration::from_secs(1)).unwrap();
    let mut t = T::new("nick = \"Hallpass\"");
    log_room(&mut t);
    t.feed(vec![bot_member("$r1", Some("A"))]).await;
    t.feed(vec![bot_member("$r2", Some("B"))]).await;
    assert_eq!(set_nicks(&t.take()).len(), 1, "one fix inside the cooldown");
    t.e.fix_nicks();
    assert!(set_nicks(&t.take()).is_empty(), "still inside the cooldown");
    t.e.room_mut(&room()).nick_fixed_at = Some(past());
    t.e.fix_nicks();
    assert_eq!(set_nicks(&t.take()), [(ROOM.to_owned(), Some("Hallpass".to_owned()))]);
    t.e.fix_nicks();
    assert!(set_nicks(&t.take()).is_empty(), "sent once");
    t.feed(vec![bot_member("$r2b", Some("B2"))]).await;
    t.e.audit.flush().await;
    let lines = log_lines(&t.take());
    let warns = lines.iter().filter(|l| l.contains("changed again")).count();
    assert_eq!(warns, 1, "a running fight warns once: {lines:?}");

    t.feed(vec![bot_member("$r3", Some("C"))]).await;
    t.feed(vec![bot_member("$r4", Some("Hallpass"))]).await;
    t.e.room_mut(&room()).nick_fixed_at = Some(past());
    t.e.fix_nicks();
    assert!(set_nicks(&t.take()).is_empty(), "the name is right again: nothing to put back");
}

/// `[Powers OK]` names only powers the bot got back, and a setting that needs a power the bot
/// lacks is reported at once; one that stops needing it is dropped quietly.
#[tokio::test]
async fn missing_powers_follow_setting_changes() {
    async fn levels(t: &mut T, pl: RoomPowerLevels) -> Vec<String> {
        t.e.test.room_power_levels.insert(room(), pl);
        t.e.on_power_levels(&room()).await;
        t.e.audit.flush().await;
        log_lines(&t.take())
    }
    async fn cmd(t: &mut T, id: &str, body: &str) -> Vec<String> {
        ask_any(t, id, body).await;
        t.e.audit.flush().await;
        let lines = log_lines(&t.take()).join("\n");
        lines.lines().filter(|l| l.contains("power")).map(str::to_owned).collect()
    }
    let cannot_ban = "[error] missing power in !room:x: the bot cannot ban; raise its power level";
    let mut t = T::new("name = \"main\"\nban_after = 2");
    log_room(&mut t);
    // Ban needs 50; the bot has 20, enough for kick and redact at 10.
    assert_eq!(levels(&mut t, bot_levels(20, 10, 10)).await, [cannot_ban]);
    assert!(cmd(&mut t, "$p1", "set main ban_after 0").await.is_empty(), "no longer needed: quiet");
    assert_eq!(cmd(&mut t, "$p2", "set main ban_after 3").await, [cannot_ban], "needed again: reported");
    assert!(cmd(&mut t, "$p3", "set main ban_after 0").await.is_empty());
    // Ban came back while it was not needed: no line names it.
    assert!(levels(&mut t, bot_levels(60, 10, 10)).await.is_empty());
}

fn redacted(reqs: &[Request]) -> Vec<String> {
    reqs.iter()
        .filter_map(|r| match r {
            Request::Redact { ids, .. } => Some(ids.iter().map(ToString::to_string).collect::<Vec<_>>()),
            _ => None,
        })
        .flatten()
        .collect()
}

/// `redact_on_removal`: a moderator's kick of a pending user redacts what the bot saw, once.
#[tokio::test]
async fn removal_by_other_redacts_messages() {
    let mut t = T::new("mode = \"count\"\ncount = 5\nredact_on_removal = true\nredact_challenge = false");
    t.e.room_mut(&room()).powers =
        Some(Powers { kick: true, ban: true, redact: true, send: true, voice: true, reactions: true });
    t.feed(vec![join("@u:x", "$j", None)]).await;
    t.feed(vec![text("@u:x", "$m1", "spam"), text("@u:x", "$m2", "spam")]).await;
    t.take();
    t.feed(vec![leave_by(ADMIN, "@u:x", "$k")]).await;
    let mut ids = redacted(&t.take());
    ids.sort();
    assert_eq!(ids, ["$m1", "$m2"]);
    assert!(t.pending("@u:x").unwrap().extra.removal_redacted);
    // A later ban of the same join sends nothing again.
    let Ev::Member(mut ban) = leave_by(ADMIN, "@u:x", "$b") else { unreachable!() };
    ban.membership = Membership::Ban;
    t.feed(vec![Ev::Member(ban)]).await;
    assert!(redacted(&t.take()).is_empty());
}

/// Answers after `max_attempts` change no counter, yet `redact_on_removal` still covers them.
#[tokio::test]
async fn removal_redacts_answers_past_max_attempts() {
    let mut t = T::new(
        "mode = \"phrase\"\nphrase = \"open sesame\"\nmax_attempts = 1\nredact_on_removal = true\nredact_challenge = false",
    );
    t.e.room_mut(&room()).powers =
        Some(Powers { kick: true, ban: true, redact: true, send: true, voice: true, reactions: true });
    t.feed(vec![join("@u:x", "$j", None)]).await;
    t.feed(vec![text("@u:x", "$m1", "no"), text("@u:x", "$m2", "nope"), text("@u:x", "$m3", "still no")]).await;
    t.take();
    t.feed(vec![leave_by(ADMIN, "@u:x", "$k")]).await;
    let mut ids = redacted(&t.take());
    ids.sort();
    assert_eq!(ids, ["$m1", "$m2", "$m3"]);
}

/// Off by default, and a user who leaves on their own keeps their messages.
#[tokio::test]
async fn removal_redaction_needs_setting_and_other_sender() {
    for (extra, sender) in [("", ADMIN), ("redact_on_removal = true", "@u:x")] {
        let mut t = T::new(&format!("mode = \"count\"\ncount = 5\nredact_challenge = false\n{extra}"));
        t.e.room_mut(&room()).powers =
            Some(Powers { kick: true, ban: true, redact: true, send: true, voice: true, reactions: true });
        t.feed(vec![join("@u:x", "$j", None)]).await;
        t.feed(vec![text("@u:x", "$m1", "hi")]).await;
        t.take();
        t.feed(vec![leave_by(sender, "@u:x", "$k")]).await;
        assert!(redacted(&t.take()).is_empty(), "{extra} {sender}");
    }
}

/// Dry run redacts nothing.
#[tokio::test]
async fn removal_redaction_skipped_in_dry_run() {
    let mut t = T::new("mode = \"count\"\ncount = 5\nredact_on_removal = true\ndry_run = true");
    t.e.room_mut(&room()).powers =
        Some(Powers { kick: true, ban: true, redact: true, send: true, voice: true, reactions: true });
    t.feed(vec![join("@u:x", "$j", None)]).await;
    t.feed(vec![text("@u:x", "$m1", "hi")]).await;
    t.take();
    t.feed(vec![leave_by(ADMIN, "@u:x", "$k")]).await;
    assert!(redacted(&t.take()).is_empty());
}

const REDACT_ON_REMOVAL: &str = "mode = \"count\"\ncount = 5\nredact_on_removal = true\nredact_challenge = false";

/// A removal in the first batch comes before `check_rooms` reads the bot's powers: they are read
/// first, so the messages go when the bot may redact and stay when it may not.
#[tokio::test]
async fn removal_before_the_first_power_read_redacts_when_the_bot_may() {
    for (bot_level, want) in [(100, vec!["$m1"]), (0, vec![])] {
        let mut t = T::new(REDACT_ON_REMOVAL);
        t.e.test.room_power_levels.insert(room(), bot_levels(bot_level, 50, 50));
        t.feed(vec![join("@u:x", "$j", None), text("@u:x", "$m1", "spam")]).await;
        assert!(t.e.rooms[&room()].powers.is_none(), "not read yet");
        t.take();
        t.feed(vec![leave_by(ADMIN, "@u:x", "$k")]).await;
        assert_eq!(redacted(&t.take()), want, "bot at {bot_level}");
        assert!(t.e.rooms[&room()].powers.is_some());
    }
}

/// What a removal redacted is forgotten: a rejoin and a second removal redact only newer messages.
#[tokio::test]
async fn second_removal_redacts_only_messages_since_the_rejoin() {
    let mut t = T::new(REDACT_ON_REMOVAL);
    t.e.room_mut(&room()).powers =
        Some(Powers { kick: true, ban: true, redact: true, send: true, voice: true, reactions: true });
    t.feed(vec![join("@u:x", "$j", None), text("@u:x", "$m1", "spam")]).await;
    t.take();
    t.feed(vec![leave_by(ADMIN, "@u:x", "$k")]).await;
    assert_eq!(redacted(&t.take()), ["$m1"]);
    let x = &t.pending("@u:x").unwrap().extra;
    assert!(x.seen.is_empty() && x.sent.is_empty() && x.utd.is_empty());
    t.feed(vec![join("@u:x", "$j2", Some(Membership::Leave)), text("@u:x", "$m2", "more spam")]).await;
    t.take();
    t.feed(vec![leave_by(ADMIN, "@u:x", "$k2")]).await;
    assert_eq!(redacted(&t.take()), ["$m2"]);
}

/// A moderator's `kick` redacts through the bot only when the moderator has the room's redact
/// level; the kick itself goes out either way, and the reply says when the messages stay.
#[tokio::test]
async fn moderator_kick_redacts_only_with_the_redact_level() {
    for (redact_level, want) in [(50, vec!["$m1"]), (80, vec![])] {
        let mut t = T::new(REDACT_ON_REMOVAL);
        t.e.room_mut(&room()).powers =
            Some(Powers { kick: true, ban: true, redact: true, send: true, voice: true, reactions: true });
        t.e.test.powers.insert(uid("@mod:x"), 50);
        t.e.test.powers.insert(uid("@u:x"), 0);
        t.e.test.room_power_levels.insert(room(), bot_levels(100, 10, redact_level));
        t.feed(vec![join("@u:x", "$j", None), text("@u:x", "$m1", "spam")]).await;
        t.feed(vec![text("@mod:x", "$c", ".hallpass kick @u:x")]).await;
        let said = notices(&t.take()).iter().any(|(_, b)| b.contains("redact level"));
        assert_eq!(said, want.is_empty(), "redact level {redact_level}");
        t.after(0);
        assert_eq!(removes(&t.take()), [("@u:x".into(), false)]);
        let r = removed_result(&t, "@u:x", false);
        t.e.on_result(r);
        assert_eq!(redacted(&t.take()), want, "redact level {redact_level}");
    }
}

/// A kick from a client redacts only when the kicker has the room's redact level.
#[tokio::test]
async fn client_kick_redacts_only_with_the_redact_level() {
    for (redact_level, want) in [(50, vec!["$m1"]), (80, vec![])] {
        let mut t = T::new(REDACT_ON_REMOVAL);
        t.e.room_mut(&room()).powers =
            Some(Powers { kick: true, ban: true, redact: true, send: true, voice: true, reactions: true });
        t.e.test.powers.insert(uid("@mod:x"), 50);
        t.e.test.room_power_levels.insert(room(), bot_levels(100, 10, redact_level));
        t.feed(vec![join("@u:x", "$j", None), text("@u:x", "$m1", "spam")]).await;
        t.take();
        t.feed(vec![leave_by("@mod:x", "@u:x", "$l")]).await;
        assert_eq!(redacted(&t.take()), want, "redact level {redact_level}");
    }
}

/// A `ban` command for a user who already left redacts what the bot saw, once, like a ban from
/// a client; a moderator without the redact level bans without redacting.
#[tokio::test]
async fn ban_command_for_a_user_who_left_redacts_once() {
    for (who, redact_level, want) in [(ADMIN, 50, vec!["$m1"]), ("@mod:x", 50, vec!["$m1"]), ("@mod:x", 80, vec![])] {
        let mut t = T::new(REDACT_ON_REMOVAL);
        t.e.room_mut(&room()).powers =
            Some(Powers { kick: true, ban: true, redact: true, send: true, voice: true, reactions: true });
        t.e.test.powers.insert(uid("@mod:x"), 50);
        t.e.test.powers.insert(uid("@u:x"), 0);
        t.e.test.room_power_levels.insert(room(), bot_levels(100, 10, redact_level));
        t.feed(vec![join("@u:x", "$j", None), text("@u:x", "$m1", "spam"), leave_by("@u:x", "@u:x", "$l")]).await;
        t.take();
        t.feed(vec![text(who, "$c", ".hallpass ban @u:x")]).await;
        let reqs = t.take();
        assert_eq!(moderates(&reqs), [("@u:x".to_owned(), true)], "{who}");
        assert_eq!(redacted(&reqs), want, "{who} at {redact_level}");
        t.feed(vec![text(who, "$c2", ".hallpass ban @u:x")]).await;
        assert!(redacted(&t.take()).is_empty(), "once per join");
    }
}

/// `disable 6h` turns checks off, saves the reversal, and turns them on when it is due,
/// across a restart.
#[tokio::test]
async fn timed_disable_turns_back_on() {
    let dir = TempDir::new("toggle");
    let db = dir.db();
    let mut t = T::on(&db, "");
    t.feed(vec![text(ADMIN, "$c", ".hallpass disable 6h")]).await;
    let reqs = t.take();
    assert!(
        reqs.iter()
            .any(|r| matches!(r, Request::Notice { body, .. } if body.contains("disabled") && body.contains("6h")))
    );
    assert!(!t.e.policy(&room()).enabled);
    assert!(t.e.describe(&room()).contains("enabled = false * (enabled in"));
    drop(t);
    let mut t = T::on(&db, "");
    assert!(!t.e.policy(&room()).enabled);
    t.after(3 * 3_600_000);
    assert!(!t.e.policy(&room()).enabled, "not due yet");
    t.after(6 * 3_600_000 + 1000);
    assert!(t.e.policy(&room()).enabled);
    assert!(t.e.toggles.is_empty());
    assert_eq!(t.e.store.meta("toggles").unwrap().as_deref(), Some("{}"));
}

/// A plain `enable`, `set enabled` or `reset` cancels a timed reversal.
#[tokio::test]
async fn untimed_change_cancels_timed_toggle() {
    for cmd in [".hallpass enable", ".hallpass set enabled on", ".hallpass reset"] {
        let mut t = T::new("");
        t.feed(vec![text(ADMIN, "$c1", ".hallpass disable 1h")]).await;
        assert_eq!(t.e.toggles.len(), 1, "{cmd}");
        t.feed(vec![text(ADMIN, "$c2", cmd)]).await;
        assert!(t.e.toggles.is_empty(), "{cmd}");
        t.after(2 * 3_600_000);
        assert!(t.e.policy(&room()).enabled, "{cmd}");
    }
}

/// A timed toggle that changes nothing sets no timer: `disable 1h` on a disabled room must
/// not turn it on an hour later.
#[tokio::test]
async fn timed_toggle_to_the_current_state_sets_no_timer() {
    let mut t = T::new("");
    t.feed(vec![text(ADMIN, "$c1", ".hallpass disable")]).await;
    t.feed(vec![text(ADMIN, "$c2", ".hallpass disable 1h")]).await;
    assert!(t.e.toggles.is_empty());
    t.after(2 * 3_600_000);
    assert!(!t.e.policy(&room()).enabled);

    // A second `disable 6h` keeps the first timer running.
    let mut t = T::new("");
    t.feed(vec![text(ADMIN, "$c1", ".hallpass disable 6h")]).await;
    t.feed(vec![text(ADMIN, "$c2", ".hallpass disable 6h")]).await;
    assert_eq!(t.e.toggles.len(), 1);
    t.after(6 * 3_600_000 + 1000);
    assert!(t.e.policy(&room()).enabled);
}

/// A moderator's `kick` command counts as a removal by another; an unban does not.
#[tokio::test]
async fn removal_redaction_by_command_not_by_unban() {
    let mut t = T::new("mode = \"count\"\ncount = 5\nredact_on_removal = true\nredact_challenge = false");
    t.e.room_mut(&room()).powers =
        Some(Powers { kick: true, ban: true, redact: true, send: true, voice: true, reactions: true });
    t.feed(vec![join("@u:x", "$j", None)]).await;
    t.feed(vec![text("@u:x", "$m1", "spam")]).await;
    t.feed(vec![text(ADMIN, "$c", ".hallpass kick @u:x")]).await;
    t.run(0);
    let r = removed_result(&t, "@u:x", false);
    t.e.on_result(r);
    assert_eq!(redacted(&t.take()), ["$m1"]);

    // The bot's own leave event leaves a tombstone; a moderator's unban later redacts nothing.
    let mut t = T::new("mode = \"count\"\ncount = 5\nredact_on_removal = true\nredact_challenge = false");
    t.e.room_mut(&room()).powers =
        Some(Powers { kick: true, ban: true, redact: true, send: true, voice: true, reactions: true });
    t.feed(vec![join("@v:x", "$j", None)]).await;
    t.feed(vec![text("@v:x", "$m1", "hi")]).await;
    t.feed(vec![leave_by(BOT, "@v:x", "$l")]).await;
    t.take();
    let Ev::Member(mut unban) = leave_by(ADMIN, "@v:x", "$u") else { unreachable!() };
    unban.prev = Some(Membership::Ban);
    t.feed(vec![Ev::Member(unban)]).await;
    assert!(redacted(&t.take()).is_empty());
}

/// A reload that changes `enabled` in the file cancels a timed toggle; one that keeps it does not.
#[tokio::test]
async fn file_edit_of_enabled_cancels_timed_toggle() {
    let mut t = T::new("");
    t.feed(vec![text(ADMIN, "$c1", ".hallpass disable 1h")]).await;
    t.e.reload_config(config("")).await.unwrap();
    assert_eq!(t.e.toggles.len(), 1, "unchanged file keeps it");
    let mut cfg = config("");
    cfg.rooms[0].policy.enabled = Some(false);
    t.e.reload_config(cfg).await.unwrap();
    assert!(t.e.toggles.is_empty());
    assert_eq!(t.e.store.meta("toggles").unwrap().as_deref(), Some("{}"));
    t.after(2 * 3_600_000);
    assert!(!t.e.policy(&room()).enabled);
}

/// A reload that ends a timed `disable` also deletes the stored `enabled`, so the file's
/// value applies. Other stored keys stay.
#[tokio::test]
async fn file_edit_of_enabled_clears_stored_enabled() {
    let mut t = T::new("");
    t.feed(vec![text(ADMIN, "$c1", ".hallpass set timeout 5m")]).await;
    t.feed(vec![text(ADMIN, "$c2", ".hallpass disable 6h")]).await;
    assert!(!t.e.policy(&room()).enabled);
    let mut cfg = config("");
    cfg.rooms[0].policy.enabled = Some(true);
    t.e.reload_config(cfg).await.unwrap();
    assert!(t.e.toggles.is_empty());
    assert!(t.e.policy(&room()).enabled);
    let stored = t.e.store.overrides(&room()).unwrap().unwrap();
    assert_eq!(stored.enabled, None);
    assert_eq!(stored.timeout, Some(Duration::from_secs(300)));
    t.after(7 * 3_600_000);
    assert!(t.e.policy(&room()).enabled, "stays on after the old reversal time");
}

/// A timed reversal turns checks back on even when the stored layer no longer validates,
/// and keeps the other stored keys.
#[tokio::test]
async fn timed_reversal_works_with_invalid_stored_layer() {
    let mut t = T::new("");
    t.feed(vec![text(ADMIN, "$c1", ".hallpass disable 1h")]).await;
    let bad = PolicyLayer { enabled: Some(false), timeout: Some(Duration::from_secs(1)), ..PolicyLayer::default() };
    t.e.store.set_overrides(&room(), &bad).unwrap();
    t.after(2 * 3_600_000);
    assert!(t.e.policy(&room()).enabled);
    assert!(t.e.toggles.is_empty());
    let stored = t.e.store.overrides(&room()).unwrap().unwrap();
    assert_eq!(stored.enabled, None, "back to the file's value");
    assert_eq!(stored.timeout, Some(Duration::from_secs(1)));
}

/// A reversal back to the file's value stores no `enabled`, so a later edit of the file
/// applies on reload.
#[tokio::test]
async fn timed_reversal_leaves_the_file_value_in_charge() {
    let mut t = T::new("");
    t.feed(vec![text(ADMIN, "$c1", ".hallpass disable 1h")]).await;
    t.after(2 * 3_600_000);
    assert!(t.e.policy(&room()).enabled);
    let mut cfg = config("");
    cfg.rooms[0].policy.enabled = Some(false);
    t.e.reload_config(cfg).await.unwrap();
    assert!(!t.e.policy(&room()).enabled);
}

/// A `set` that fails validation keeps the timed reversal.
#[tokio::test]
async fn failed_set_keeps_timed_toggle() {
    let mut t = T::new("");
    t.feed(vec![text(ADMIN, "$c1", ".hallpass disable 1h")]).await;
    t.feed(vec![text(ADMIN, "$c2", ".hallpass set enabled on timeout 1s")]).await;
    assert_eq!(t.e.toggles.len(), 1);
}

/// A reversal that comes due while the room is unwatched is stored for its return.
#[tokio::test]
async fn timed_toggle_of_unwatched_room_is_stored() {
    let mut t = T::new("");
    t.feed(vec![text(ADMIN, "$c1", ".hallpass disable 1h")]).await;
    t.e.drop_room(&room());
    let mut cfg = (*t.e.cfg).clone();
    cfg.rooms.clear();
    t.e.cfg = Arc::new(cfg);
    t.after(2 * 3_600_000);
    assert!(t.e.toggles.is_empty());
    let stored = t.e.store.overrides(&room()).unwrap();
    assert_eq!(stored.and_then(|l| l.enabled), None, "the stored disable is gone");
}

#[tokio::test]
async fn config_bot_is_refused_in_watched_room() {
    let mut t = T::new("");
    t.feed(vec![text(ADMIN, "$c1", ".hallpass config bot")]).await;
    let n = notices(&t.take());
    assert_eq!(n.len(), 1);
    assert!(n[0].1.contains("control room") || n[0].1.contains("direct message"), "{n:?}");
}

#[tokio::test]
async fn dry_run_config_and_off_warn_when_global_dry_run_is_active() {
    let mut c = config("");
    c.bot.dry_run = true;
    let mut t = T::with_config(c);
    let cfg_reply = ask(&mut t, "$c1", "config").await;
    assert!(cfg_reply.contains("dry_run = false (overridden by global dry_run)"), "{cfg_reply}");
    let set_reply = ask(&mut t, "$c2", "dryrun off").await;
    assert!(set_reply.contains("global dry_run is on"), "{set_reply}");
}

#[tokio::test]
async fn max_attempts_kick_uses_wrong_answers_reason() {
    let mut t = T::new("mode = \"code\"\nmax_attempts = 2");
    t.feed(vec![join("@u:x", "$j", None)]).await;
    t.feed(vec![text("@u:x", "$a1", "x"), text("@u:x", "$a2", "y")]).await;
    t.after(1);
    let reasons: Vec<String> = t
        .take()
        .into_iter()
        .filter_map(|r| if let Request::Remove { reason, .. } = r { Some(reason) } else { None })
        .collect();
    assert_eq!(reasons, vec!["Too many wrong answers".to_owned()]);
}

#[tokio::test]
async fn incremental_allow_users_and_exemptions_summary() {
    let mut t = T::new("allow_users = [\"@a:x\"]\nexempt_power_above = 50");
    let r = ask(&mut t, "$c1", "set allow_users +@b:x").await;
    assert!(r.contains("@a:x") && r.contains("@b:x"), "{r}");
    let r = ask(&mut t, "$c2", "set allow_users -@a:x").await;
    assert!(!r.contains("@a:x") && r.contains("@b:x"), "{r}");
    let r = ask(&mut t, "$c3", "exemptions").await;
    assert!(r.contains("allow_users: 1") && r.contains("exempt_power_above: 50"), "{r}");
}

#[tokio::test]
async fn reload_removing_explicit_default_enabled_true_keeps_timed_toggle() {
    let mut c = config("");
    c.defaults.enabled = Some(true);
    let mut t = T::with_config(c);
    t.feed(vec![text(ADMIN, "$c1", ".hallpass disable 1h")]).await;
    assert_eq!(t.e.toggles.len(), 1);
    t.e.reload_config(config("")).await.unwrap();
    assert_eq!(t.e.toggles.len(), 1, "effective enabled stayed true so the toggle stays");
}

#[tokio::test]
async fn report_in_control_room_attaches_html_for_all_watched_rooms() {
    let r2: OwnedRoomId = "!room2:x".try_into().unwrap();
    let mut c = config("name = \"lobby\"");
    c.rooms.push(RoomConfig {
        id: r2.clone(),
        name: Some("second".into()),
        policy: PolicyLayer::default(),
        from_command: false,
    });
    let mut t = T::with_config(c);
    let now = now_ms();
    t.e.store.record_stat(now - 5_000, &room(), "passed").unwrap();
    t.e.store.record_stat(now - 5_000, &r2, "kicked").unwrap();

    t.feed(vec![text_in("!control:x", ADMIN, "$c1", ".hallpass report")]).await;
    let reqs = t.take();
    let Some(Request::Attachment { room: dst, filename, content_type, data }) =
        reqs.iter().find(|r| matches!(r, Request::Attachment { .. }))
    else {
        panic!("expected attachment, got {reqs:?}");
    };
    assert_eq!(dst.as_str(), "!control:x");
    assert!(
        filename.starts_with("hallpass-stats-")
            && std::path::Path::new(filename).extension().is_some_and(|ext| ext.eq_ignore_ascii_case("html")),
        "{filename}"
    );
    assert_eq!(content_type, "text/html; charset=utf-8");
    let html = String::from_utf8(data.clone()).unwrap();
    assert!(html.contains("All watched rooms"), "{html}");
    assert!(html.contains("!room:x") && html.contains("!room2:x"));
}

#[tokio::test]
async fn report_all_counts_a_person_removed_in_two_rooms_once() {
    let r2: OwnedRoomId = "!room2:x".try_into().unwrap();
    let mut c = config("");
    c.rooms.push(RoomConfig { id: r2.clone(), name: None, policy: PolicyLayer::default(), from_command: false });
    let mut t = T::with_config(c);
    let at = now_ms() - 5_000;
    let bob = uid("@bob:x");
    // Two removals in each room: two people per room-sum, but one person over both rooms.
    for r in [&room(), &r2] {
        t.e.store.record_stat(at, r, "kicked").unwrap();
        t.e.store.record_kick(r, &bob, at).unwrap();
        t.e.store.record_kick(r, &bob, at + 1).unwrap();
    }
    t.feed(vec![text_in("!control:x", ADMIN, "$c1", ".hallpass report all")]).await;
    let reqs = t.take();
    let Some(Request::Attachment { data, .. }) = reqs.iter().find(|r| matches!(r, Request::Attachment { .. })) else {
        panic!("expected attachment, got {reqs:?}");
    };
    let html = String::from_utf8(data.clone()).unwrap();
    assert!(html.contains("\"rep\":[0,1]"), "report-wide figure in the data");
}

/// Kicks are kept longer than the counts of an upgraded database: repeats start with the counts.
#[tokio::test]
async fn report_repeats_start_at_the_first_counted_day() {
    let mut t = T::new("");
    let now = now_ms();
    let (bob, ann) = (uid("@bob:x"), uid("@ann:x"));
    for i in 0..2 {
        t.e.store.record_kick(&room(), &bob, now - 10 * DAY_MS + i).unwrap();
        t.e.store.record_kick(&room(), &ann, now - DAY_MS + i).unwrap();
    }
    t.e.store.record_stat(now - 2 * DAY_MS, &room(), "kicked").unwrap();
    t.feed(vec![text(ADMIN, "$c1", ".hallpass report")]).await;
    let reqs = t.take();
    let Some(Request::Attachment { data, .. }) = reqs.iter().find(|r| matches!(r, Request::Attachment { .. })) else {
        panic!("expected attachment, got {reqs:?}");
    };
    let html = String::from_utf8(data.clone()).unwrap();
    assert_eq!(html.matches("\"rep\":[1,0]").count(), 2, "room and report figures count @ann:x only");
}

/// A quiet room's data starts the day the bot began watching it, joined yet or not.
#[tokio::test]
async fn report_of_a_room_with_no_events_starts_at_the_watch_day() {
    let mut t = T::new("");
    let today = now_ms().div_euclid(DAY_MS);
    t.e.check_room(&room(), Vec::new()).await;
    assert!(t.e.store.first_stat_day(&room()).unwrap().is_some_and(|d| d >= today));
    let mut t = T::new("");
    t.e.store.mark_watched(&room(), today - 90).unwrap();
    t.e.check_room(&room(), Vec::new()).await;
    t.e.store.record_stat(now_ms(), &room(), "challenged").unwrap();
    t.feed(vec![text(ADMIN, "$c1", ".hallpass report")]).await;
    let reqs = t.take();
    let Some(Request::Attachment { data, .. }) = reqs.iter().find(|r| matches!(r, Request::Attachment { .. })) else {
        panic!("expected attachment, got {reqs:?}");
    };
    let html = String::from_utf8(data.clone()).unwrap();
    assert_eq!(html.matches(&format!("\"first\":{}", today - 90)).count(), 2, "room and report data");
    assert!(!html.contains("Counts start 2"), "{html}");
}

/// The clock is behind at start: the old day would stay the room's first day for good.
#[tokio::test]
async fn watch_day_is_not_before_the_last_sync() {
    let mut t = T::new("");
    let day = now_ms().div_euclid(DAY_MS) + 10;
    t.e.clock_anchor = day * DAY_MS;
    t.e.check_room(&room(), Vec::new()).await;
    assert_eq!(t.e.store.first_stat_day(&room()).unwrap(), Some(day));
}

/// The clock was ahead and was corrected: the first counted day is after the report's last day.
#[tokio::test]
async fn report_with_only_future_counts_names_no_first_day() {
    let mut t = T::new("");
    t.e.store.record_stat(now_ms() + 2 * DAY_MS, &room(), "passed").unwrap();
    t.feed(vec![text(ADMIN, "$c1", ".hallpass report")]).await;
    let reqs = t.take();
    let Some(Request::Attachment { data, .. }) = reqs.iter().find(|r| matches!(r, Request::Attachment { .. })) else {
        panic!("expected attachment, got {reqs:?}");
    };
    let html = String::from_utf8(data.clone()).unwrap();
    assert!(html.contains("<p>Nothing was recorded in this period.</p>"), "no future start date: {html}");
    assert_eq!(html.matches("\"first\":null").count(), 2, "room and report data");
}

#[tokio::test]
async fn settings_changed_is_recorded_only_when_the_stored_layer_changes() {
    let mut t = T::new("");
    let changes = |t: &T| t.e.store.stats(Some(&room())).unwrap().get("settings_changed").copied().unwrap_or(0);
    // Each command twice: the second changes nothing; `enable` on an enabled room changes nothing.
    for (i, (cmd, want)) in [("enable", 0), ("set timeout 5m", 1), ("reset", 2)].into_iter().enumerate() {
        for n in 0..2 {
            t.feed(vec![text(ADMIN, &format!("$c{i}{n}"), &format!(".hallpass {cmd}"))]).await;
            t.take();
            assert_eq!(changes(&t), want, "{cmd} (run {n})");
        }
    }
}

#[tokio::test]
async fn disabling_over_an_invalid_stored_layer_records_one_change() {
    let mut t = T::new("");
    // A stored layer that no longer validates is not in memory; `disable` still stores its key.
    let bad = PolicyLayer { timeout: Some(Duration::from_secs(1)), ..PolicyLayer::default() };
    t.e.store.set_overrides(&room(), &bad).unwrap();
    for n in 0..2 {
        t.feed(vec![text(ADMIN, &format!("$d{n}"), ".hallpass disable")]).await;
        t.take();
    }
    let counts = t.e.store.stats(Some(&room())).unwrap();
    assert_eq!(counts.get("settings_changed"), Some(&1), "{counts:?}");
}

#[tokio::test]
async fn report_in_watched_room_scopes_to_that_room_and_refuses_all() {
    let r2: OwnedRoomId = "!room2:x".try_into().unwrap();
    let mut c = config("name = \"lobby\"");
    c.rooms.push(RoomConfig {
        id: r2.clone(),
        name: Some("second".into()),
        policy: PolicyLayer::default(),
        from_command: false,
    });
    let mut t = T::with_config(c);
    let now = now_ms();
    t.e.store.record_stat(now - 5_000, &room(), "passed").unwrap();
    t.e.store.record_stat(now - 5_000, &r2, "kicked").unwrap();

    // A moderator in the watched room gets a report scoped to that room only.
    t.e.test.powers.insert(uid("@mod:x"), 50);
    t.feed(vec![text("@mod:x", "$c1", ".hallpass report 7d")]).await;
    let reqs = t.take();
    let Some(Request::Attachment { room: dst, filename, data, .. }) =
        reqs.iter().find(|r| matches!(r, Request::Attachment { .. }))
    else {
        panic!("expected attachment, got {reqs:?}");
    };
    assert_eq!(*dst, room());
    assert!(filename.contains("lobby"), "{filename}");
    let html = String::from_utf8(data.clone()).unwrap();
    assert!(html.contains("!room:x"));
    assert!(!html.contains("!room2:x"));

    // `report all` is refused in a watched room.
    t.feed(vec![text(ADMIN, "$c2", ".hallpass report all")]).await;
    let n = notices(&t.take());
    assert_eq!(n.len(), 1);
    assert!(n[0].1.contains("control room"), "{n:?}");
}

#[tokio::test]
async fn report_all_requires_admin_in_control_room() {
    let mut t = T::new("");
    t.e.test.powers.insert(uid("@mod:x"), 50);
    t.feed(vec![text_in("!control:x", "@mod:x", "$c1", ".hallpass report all")]).await;
    let reqs = t.take();
    assert!(reqs.is_empty(), "non-admin cannot run global report: {reqs:?}");
}

#[tokio::test]
async fn prune_stored_keeps_daily_stats_for_365_days_and_prunes_past_365() {
    let mut t = T::new("");
    let now = now_ms();
    let day_40 = now - 40 * DAY_MS;
    let day_400 = now - 400 * DAY_MS;
    t.e.store.set_meta("prune_clock", &(now - DAY_MS).to_string()).unwrap();
    t.e.store.record_stat(day_40, &room(), "passed").unwrap();
    t.e.store.record_stat(day_400, &room(), "kicked").unwrap();
    t.after(0);

    // Raw stats_events are pruned after 30 days.
    assert!(t.e.store.stats(Some(&room())).unwrap().is_empty());
    // Daily stats keep day_40 (within 365d) and prune day_400 (past 365d).
    let rows = t.e.store.daily_stats(&room(), 0, i64::MAX).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].kind, "passed");
}

#[tokio::test]
async fn report_in_control_room_with_one_watched_room_scopes_to_that_room() {
    let mut t = T::new("name = \"lobby\"");
    t.e.store.record_stat(now_ms() - 5_000, &room(), "passed").unwrap();

    t.feed(vec![text_in("!control:x", ADMIN, "$c1", ".hallpass report")]).await;
    let reqs = t.take();
    let Some(Request::Attachment { filename, data, .. }) =
        reqs.iter().find(|r| matches!(r, Request::Attachment { .. }))
    else {
        panic!("expected attachment, got {reqs:?}");
    };
    assert!(filename.contains("lobby"), "{filename}");
    let html = String::from_utf8(data.clone()).unwrap();
    assert!(!html.contains("All watched rooms"), "{html}");
    assert!(html.contains("!room:x"));

    t.feed(vec![text_in("!control:x", ADMIN, "$c2", ".hallpass report all")]).await;
    let reqs = t.take();
    let Some(Request::Attachment { data, .. }) = reqs.iter().find(|r| matches!(r, Request::Attachment { .. })) else {
        panic!("expected attachment, got {reqs:?}");
    };
    let html = String::from_utf8(data.clone()).unwrap();
    assert!(html.contains("All watched rooms"), "{html}");
}

#[tokio::test]
async fn report_db_error_replies_with_db_failed() {
    let mut t = T::new("");
    t.e.store.exec("DROP TABLE stats_daily;");

    t.feed(vec![text_in("!control:x", ADMIN, "$c1", ".hallpass report")]).await;
    let reqs = t.take();
    assert!(!reqs.iter().any(|r| matches!(r, Request::Attachment { .. })), "{reqs:?}");
    let n = notices(&reqs);
    assert_eq!(n.len(), 1, "{n:?}");
    assert!(n[0].1.contains(DB_FAILED), "{n:?}");
}

#[tokio::test]
async fn report_in_control_room_moderator_scoping() {
    let r2: OwnedRoomId = "!room2:x".try_into().unwrap();
    let mut c = config("name = \"lobby\"");
    c.rooms.push(RoomConfig {
        id: r2.clone(),
        name: Some("second".into()),
        policy: PolicyLayer::default(),
        from_command: false,
    });
    let mut t = T::with_config(c);
    t.e.room_mut(&room()).power_cache = Some(make_pl(serde_json::json!({ "@mod:x": 50 })));
    t.e.room_mut(&r2).power_cache = Some(make_pl(serde_json::json!({})));
    let now = now_ms();
    t.e.store.record_stat(now - 5_000, &room(), "passed").unwrap();
    t.e.store.record_stat(now - 5_000, &r2, "kicked").unwrap();

    t.feed(vec![text_in("!control:x", "@mod:x", "$c1", ".hallpass report lobby")]).await;
    let reqs = t.take();
    let Some(Request::Attachment { data, .. }) = reqs.iter().find(|r| matches!(r, Request::Attachment { .. })) else {
        panic!("expected attachment for moderated room, got {reqs:?}");
    };
    let html = String::from_utf8(data.clone()).unwrap();
    assert!(html.contains("!room:x") && !html.contains("!room2:x"));

    t.feed(vec![text_in("!control:x", "@mod:x", "$c2", ".hallpass report second")]).await;
    assert!(t.take().is_empty(), "moderator of lobby cannot report second");

    t.feed(vec![text_in("!control:x", "@mod:x", "$c3", ".hallpass report")]).await;
    assert!(t.take().is_empty(), "non-admin cannot run multi-room report");
}

#[tokio::test]
async fn report_in_control_room_with_no_watched_rooms() {
    let mut c = config("");
    c.rooms.clear();
    let mut t = T::with_config(c);

    t.feed(vec![text_in("!control:x", ADMIN, "$c1", ".hallpass report")]).await;
    let reqs = t.take();
    let Some(Request::Attachment { data, .. }) = reqs.iter().find(|r| matches!(r, Request::Attachment { .. })) else {
        panic!("expected attachment, got {reqs:?}");
    };
    let html = String::from_utf8(data.clone()).unwrap();
    assert!(html.contains("Nothing was recorded in this period."), "{html}");
    assert!(html.contains("0 rooms."), "{html}");
}

fn leave_in(room: &str, user: &str, id: &str) -> Ev {
    Ev::Member(MemberEv {
        room: room.try_into().unwrap(),
        user: user.try_into().unwrap(),
        sender: user.try_into().unwrap(),
        event_id: id.try_into().unwrap(),
        membership: Membership::Leave,
        prev: Some(Membership::Join),
        prev_sender: None,
        displayname: None,
        ts: now_ms(),
        from_gap: false,
        pre_existing: false,
        state_bot_joined: false,
    })
}

fn cross_config(rooms: &[(&str, &str, PolicyLayer)]) -> Config {
    let mut c = config("name = \"a\"");
    c.rooms.clear();
    for (id, name, policy) in rooms {
        c.rooms.push(RoomConfig {
            id: (*id).try_into().unwrap(),
            name: Some((*name).to_owned()),
            policy: policy.clone(),
            from_command: false,
        });
    }
    c.validate().unwrap();
    c
}

#[tokio::test]
async fn cross_room_pass_modes_unwatched_and_non_transitive() {
    let ra: OwnedRoomId = "!a:x".try_into().unwrap();
    let rb: OwnedRoomId = "!b:x".try_into().unwrap();
    let rc: OwnedRoomId = "!c:x".try_into().unwrap();
    let rd: OwnedRoomId = "!d:x".try_into().unwrap();
    let re: OwnedRoomId = "!e:x".try_into().unwrap();
    let unwatched: OwnedRoomId = "!unwatched:x".try_into().unwrap();

    let c = cross_config(&[
        ("!a:x", "a", PolicyLayer::default()),
        ("!b:x", "b", PolicyLayer { cross_room_pass: Some(crate::config::CrossRoomPass::All), ..Default::default() }),
        (
            "!c:x",
            "c",
            PolicyLayer {
                cross_room_pass: Some(crate::config::CrossRoomPass::Allow),
                cross_room_rooms: Some(vec![rb.clone()]),
                ..Default::default()
            },
        ),
        (
            "!d:x",
            "d",
            PolicyLayer {
                cross_room_pass: Some(crate::config::CrossRoomPass::Deny),
                cross_room_rooms: Some(vec![ra.clone()]),
                ..Default::default()
            },
        ),
        ("!e:x", "e", PolicyLayer::default()),
    ]);
    let mut t = T::with_config(c);
    let u = uid("@u:x");

    t.e.store.add_passed(&unwatched, &u, now_ms()).unwrap();
    t.feed(vec![join_in("!b:x", "@u:x", "$jb0")]).await;
    assert!(t.e.entries.contains_key(&(rb.clone(), u.clone())), "unwatched source room must not exempt");

    t.feed(vec![join_in("!a:x", "@u:x", "$ja1"), text_in("!a:x", "@u:x", "$ma1", "hi")]).await;
    assert!(t.e.store.is_passed(&ra, &u).unwrap());
    assert!(!t.e.entries.contains_key(&(rb.clone(), u.clone())), "b trusts a and auto-passes");
    assert!(!t.e.store.is_passed(&rb, &u).unwrap(), "cross-room pass must not record passed in b");

    t.feed(vec![join_in("!c:x", "@u:x", "$jc1")]).await;
    assert!(t.e.entries.contains_key(&(rc, u.clone())), "c only trusts b, must not chain from a");

    t.feed(vec![join_in("!d:x", "@u:x", "$jd1")]).await;
    assert!(t.e.entries.contains_key(&(rd, u.clone())), "d denies a");

    t.feed(vec![join_in("!e:x", "@u:x", "$je1")]).await;
    assert!(t.e.entries.contains_key(&(re, u.clone())), "e has cross_room_pass off");
}

#[tokio::test]
async fn cross_room_live_propagation_tombstone_and_force_ban() {
    let ra: OwnedRoomId = "!a:x".try_into().unwrap();
    let rb: OwnedRoomId = "!b:x".try_into().unwrap();
    let rc: OwnedRoomId = "!c:x".try_into().unwrap();
    let rd: OwnedRoomId = "!d:x".try_into().unwrap();

    let all_layer = |tpl: Option<&str>| PolicyLayer {
        cross_room_pass: Some(crate::config::CrossRoomPass::All),
        cross_room_pass_template: tpl.map(str::to_owned),
        ..Default::default()
    };
    let c = cross_config(&[
        ("!a:x", "a", PolicyLayer::default()),
        ("!b:x", "b", all_layer(Some("Welcome {user}, verified in {from_room}!"))),
        ("!c:x", "c", all_layer(None)),
        ("!d:x", "d", all_layer(None)),
    ]);
    let mut t = T::with_config(c);
    let u = uid("@u:x");

    t.feed(vec![
        join_in("!a:x", "@u:x", "$ja"),
        join_in("!b:x", "@u:x", "$jb"),
        join_in("!c:x", "@u:x", "$jc"),
        join_in("!d:x", "@u:x", "$jd"),
    ])
    .await;
    t.e.flush_challenges();
    t.take();

    t.feed(vec![leave_in("!c:x", "@u:x", "$lc")]).await;
    assert!(t.e.entries.get(&(rc.clone(), u.clone())).unwrap().p.left_at.is_some());

    t.e.entries.get_mut(&(rd.clone(), u.clone())).unwrap().p.extra.force_ban = true;

    t.feed(vec![text_in("!a:x", "@u:x", "$ma", "hello")]).await;
    t.e.flush_challenges();
    let reqs = t.take();

    assert!(t.e.store.is_passed(&ra, &u).unwrap());
    assert!(!t.e.entries.contains_key(&(rb.clone(), u.clone())), "b auto-passed");
    assert!(!t.e.store.is_passed(&rb, &u).unwrap(), "no transitive passed row in b");
    assert_eq!(t.e.store.stats(Some(&rb)).unwrap().get("passed").copied().unwrap_or(0), 1);
    assert_eq!(welcomes(&reqs), vec![("Welcome @u:x, verified in a!".to_owned(), vec!["@u:x".to_owned()])]);
    assert!(!t.e.entries.contains_key(&(rc.clone(), u.clone())), "tombstone in c dropped");
    assert!(t.e.entries.contains_key(&(rd, u.clone())), "force_ban in d must not be auto-passed");

    t.feed(vec![join_in("!c:x", "@u:x", "$jc2")]).await;
    assert!(!t.e.entries.contains_key(&(rc, u)), "rejoin to c is exempt via a");
}

#[tokio::test]
async fn cross_room_greeting_grouping_dry_run_leave_and_cooldown() {
    let ra: OwnedRoomId = "!a:x".try_into().unwrap();
    let rb: OwnedRoomId = "!b:x".try_into().unwrap();
    let rc: OwnedRoomId = "!c:x".try_into().unwrap();
    let rd: OwnedRoomId = "!d:x".try_into().unwrap();

    let c = cross_config(&[
        ("!a:x", "alpha", PolicyLayer::default()),
        ("!b:x", "beta", PolicyLayer::default()),
        (
            "!c:x",
            "gamma",
            PolicyLayer {
                cross_room_pass: Some(crate::config::CrossRoomPass::All),
                cross_room_pass_template: Some("Hi {user} from {from_room}".into()),
                ..Default::default()
            },
        ),
        (
            "!d:x",
            "delta",
            PolicyLayer {
                cross_room_pass: Some(crate::config::CrossRoomPass::All),
                cross_room_pass_template: Some("Hi {user} from {from_room}".into()),
                dry_run: Some(true),
                ..Default::default()
            },
        ),
    ]);
    let mut t = T::with_config(c);
    let now = now_ms();
    t.e.store.add_passed(&ra, &uid("@u1:x"), now).unwrap();
    t.e.store.add_passed(&rb, &uid("@u2:x"), now).unwrap();
    t.e.store.add_passed(&ra, &uid("@u3:x"), now).unwrap();

    t.feed(vec![
        join_in("!c:x", "@u1:x", "$j1"),
        join_in("!c:x", "@u2:x", "$j2"),
        join_in("!c:x", "@u3:x", "$j3"),
        leave_in("!c:x", "@u3:x", "$l3"),
        join_in("!d:x", "@u1:x", "$jd1"),
    ])
    .await;
    t.e.flush_challenges();
    let got = welcomes(&t.take());
    assert_eq!(
        got,
        vec![
            ("Hi @u1:x from alpha".to_owned(), vec!["@u1:x".to_owned()]),
            ("Hi @u2:x from beta".to_owned(), vec!["@u2:x".to_owned()]),
        ]
    );
    assert!(!t.e.entries.contains_key(&(rc, uid("@u1:x"))));
    assert!(!t.e.entries.contains_key(&(rd, uid("@u1:x"))));

    t.feed(vec![leave_in("!c:x", "@u1:x", "$l1"), join_in("!c:x", "@u1:x", "$j1b")]).await;
    t.e.flush_challenges();
    assert!(welcomes(&t.take()).is_empty(), "cooldown stops leave/rejoin greeting spam");
}

#[tokio::test]
async fn cross_room_commands_resolve_names_preview_and_forget_hint() {
    let ra: OwnedRoomId = "!a:x".try_into().unwrap();
    let rb: OwnedRoomId = "!b:x".try_into().unwrap();
    let c = cross_config(&[("!a:x", "lobby", PolicyLayer::default()), ("!b:x", "dev", PolicyLayer::default())]);
    let mut t = T::with_config(c);

    t.feed(vec![text_in("!control:x", ADMIN, "$c1", ".hallpass crosspass dev allow lobby")]).await;
    let p = t.e.policy(&rb);
    assert_eq!(p.cross_room_pass, crate::config::CrossRoomPass::Allow);
    assert!(p.cross_room_rooms.contains(&ra));
    t.take();

    t.feed(vec![text_in("!control:x", ADMIN, "$c2", ".hallpass crossrooms dev -lobby")]).await;
    assert!(!t.e.policy(&rb).cross_room_rooms.contains(&ra));
    t.take();

    t.feed(vec![text_in("!control:x", ADMIN, "$c3", ".hallpass crossrooms dev +lobby")]).await;
    assert!(t.e.policy(&rb).cross_room_rooms.contains(&ra));
    t.take();

    t.feed(vec![text_in("!control:x", ADMIN, "$c4", ".hallpass crossmsg dev \"Welcome {user} from {from_room}\"")])
        .await;
    t.take();

    t.feed(vec![text_in("!control:x", ADMIN, "$c5", ".hallpass preview dev crossmsg")]).await;
    let replies = notices(&t.take());
    assert!(replies.iter().any(|(_, b)| b.contains("Welcome @admin:x from lobby")), "{replies:?}");

    t.e.store.add_passed(&ra, &uid("@u:x"), now_ms()).unwrap();
    t.feed(vec![text_in("!control:x", ADMIN, "$c6", ".hallpass forget dev @u:x")]).await;
    let replies = notices(&t.take());
    assert!(replies.iter().any(|(_, b)| b.contains("passed in lobby")), "{replies:?}");

    t.feed(vec![text_in("!b:x", ADMIN, "$c7", ".hallpass crossrooms lobby")]).await;
    assert_eq!(t.e.policy(&rb).cross_room_rooms, std::collections::HashSet::from([ra]));
}

#[tokio::test]
async fn invite_batch_keeps_room_awaiting_not_synced() {
    let mut t = T::new("name = \"lobby\"");
    t.feed(vec![Ev::Invited { room: room(), inviter: Some(uid(ADMIN)), direct: false }]).await;
    assert_eq!(t.e.rooms.get(&room()).map(|st| st.seen), Some(Seen::Awaiting));
}

#[tokio::test]
async fn cross_room_propagate_skips_removing_and_mod_kicked_and_exempt() {
    let rb: OwnedRoomId = "!b:x".try_into().unwrap();
    let c = cross_config(&[
        ("!a:x", "a", PolicyLayer::default()),
        (
            "!b:x",
            "b",
            PolicyLayer {
                cross_room_pass: Some(crate::config::CrossRoomPass::All),
                cross_room_pass_template: Some("Welcome {user} from {from_room}!".into()),
                ..Default::default()
            },
        ),
    ]);
    let mut t = T::with_config(c);
    let u = uid("@u:x");

    t.feed(vec![join_in("!a:x", "@u:x", "$ja"), join_in("!b:x", "@u:x", "$jb")]).await;
    t.e.entries.get_mut(&(rb.clone(), u.clone())).unwrap().p.extra.fail_reason = Some("kicked by @mod:x".into());
    t.feed(vec![text_in("!a:x", "@u:x", "$ma", "hi")]).await;
    t.e.flush_challenges();
    assert!(t.e.entries.contains_key(&(rb.clone(), u.clone())), "mod-kicked entry must not be auto-passed");
    assert!(welcomes(&t.take()).is_empty());

    let u2 = uid("@u2:x");
    t.feed(vec![join_in("!a:x", "@u2:x", "$ja2"), join_in("!b:x", "@u2:x", "$jb2")]).await;
    t.feed(vec![text_in("!control:x", ADMIN, "$ex", ".hallpass exempt a @u2:x")]).await;
    assert!(t.e.entries.contains_key(&(rb, u2)), "exempt must stay room-scoped");
}

#[tokio::test]
async fn cross_room_pass_releases_a_timed_out_user() {
    let rb: OwnedRoomId = "!b:x".try_into().unwrap();
    let key = (rb.clone(), uid("@u:x"));
    // (phase, reason, removal, left) -> (still tracked, counted as a kick)
    let timed_out = format!("{TIMED_OUT} 5m");
    for (phase, reason, removal, left, want) in [
        (Phase::Verifying, timed_out.as_str(), RemoveState::Idle, false, (false, 0)),
        (Phase::Idle, timed_out.as_str(), RemoveState::Idle, false, (false, 0)),
        (Phase::Removing, timed_out.as_str(), RemoveState::Sending, false, (true, 0)),
        (Phase::Verifying, "kicked by @mod:x", RemoveState::Idle, false, (true, 0)),
        (Phase::Idle, timed_out.as_str(), RemoveState::Landed, true, (false, 1)),
    ] {
        let mut t = T::with_config(cross_config(&[("!a:x", "a", PolicyLayer::default()), ("!b:x", "b", cross_all())]));
        t.feed(vec![join_in("!a:x", "@u:x", "$ja"), join_in("!b:x", "@u:x", "$jb")]).await;
        let e = t.e.entries.get_mut(&key).unwrap();
        e.phase = phase;
        e.p.extra.fail_reason = Some(reason.into());
        e.p.extra.removal = removal;
        e.p.left_at = left.then(now_ms);
        t.feed(vec![text_in("!a:x", "@u:x", "$ma", "hi")]).await;
        let got = (t.e.entries.contains_key(&key), t.e.store.kicks_since(&rb, &key.1, 0).unwrap());
        assert_eq!(got, want, "{phase:?} {reason} {removal:?}");
    }
}

#[tokio::test]
async fn cross_room_forget_notes_remaining_trust_when_local_removed() {
    let ra: OwnedRoomId = "!a:x".try_into().unwrap();
    let rb: OwnedRoomId = "!b:x".try_into().unwrap();
    let c = cross_config(&[
        ("!a:x", "lobby", PolicyLayer::default()),
        ("!b:x", "dev", PolicyLayer { cross_room_pass: Some(crate::config::CrossRoomPass::All), ..Default::default() }),
    ]);
    let mut t = T::with_config(c);
    let u = uid("@u:x");
    let now = now_ms();
    t.e.store.add_passed(&ra, &u, now).unwrap();
    t.e.store.add_passed(&rb, &u, now).unwrap();
    t.feed(vec![text_in("!control:x", ADMIN, "$f1", ".hallpass forget dev @u:x")]).await;
    let replies = notices(&t.take());
    assert!(replies.iter().any(|(_, b)| b.contains("still trusted via lobby")), "{replies:?}");
}

#[tokio::test]
async fn flush_challenges_skips_when_disabled_or_notify_off() {
    let mut t = T::new("notify = true");
    t.feed(vec![join_in("!room:x", "@u:x", "$j1")]).await;
    t.feed(vec![text_in("!control:x", ADMIN, "$off", ".hallpass welcome off")]).await;
    t.take();
    t.e.flush_challenges();
    assert!(!t.take().iter().any(|r| matches!(r, Request::Challenge { .. })));
}

#[tokio::test]
async fn leave_dry_run_rearms_verifying_timeout_without_notice() {
    let mut t = T::new("dry_run = true");
    let u = uid("@u:x");
    t.feed(vec![join_in("!room:x", "@u:x", "$j1")]).await;
    let key = (room(), u.clone());
    let e = t.e.entries.get_mut(&key).unwrap();
    e.phase = Phase::Verifying;
    e.p.extra.fail_reason = Some(format!("{TIMED_OUT} 5m"));
    e.p.challenge_event_id = None;
    t.e.leave_dry_run(&room());
    let e = t.e.entries.get(&key).unwrap();
    assert_eq!(e.phase, Phase::Idle);
    assert!(e.p.extra.fail_reason.is_none());
}

fn cross_all() -> PolicyLayer {
    PolicyLayer { cross_room_pass: Some(crate::config::CrossRoomPass::All), ..Default::default() }
}

#[tokio::test]
async fn a_ban_revokes_the_pass_other_rooms_trust_and_a_kick_does_not() {
    let (ra, rb): (OwnedRoomId, OwnedRoomId) = ("!a:x".try_into().unwrap(), "!b:x".try_into().unwrap());
    let mut t = T::with_config(cross_config(&[("!a:x", "a", PolicyLayer::default()), ("!b:x", "b", cross_all())]));
    for (user, membership, trusted) in [("@banned:x", Membership::Ban, false), ("@kicked:x", Membership::Leave, true)] {
        let u = uid(user);
        let id = |s: &str| format!("${s}-{}", u.localpart());
        t.feed(vec![join_in("!a:x", user, &id("ja")), text_in("!a:x", user, &id("m"), "hi")]).await;
        assert!(t.e.store.is_passed(&ra, &u).unwrap());
        let Ev::Member(mut out) = leave_in("!a:x", user, &id("out")) else { unreachable!() };
        out.sender = uid("@mod:x");
        out.membership = membership;
        t.feed(vec![Ev::Member(out)]).await;
        assert_eq!(t.e.store.is_passed(&ra, &u).unwrap(), trusted, "{user}");
        t.feed(vec![join_in("!b:x", user, &id("jb"))]).await;
        assert_eq!(t.e.entries.contains_key(&(rb.clone(), u)), !trusted, "{user}");
    }
}

#[tokio::test]
async fn exempting_a_pending_user_records_no_pass() {
    let (ra, rb): (OwnedRoomId, OwnedRoomId) = ("!a:x".try_into().unwrap(), "!b:x".try_into().unwrap());
    let mut t = T::with_config(cross_config(&[("!a:x", "a", PolicyLayer::default()), ("!b:x", "b", cross_all())]));
    let u = uid("@u:x");
    t.feed(vec![join_in("!a:x", "@u:x", "$ja"), text_in("!control:x", ADMIN, "$ex", ".hallpass exempt a @u:x")]).await;
    assert!(!t.e.entries.contains_key(&(ra.clone(), u.clone())));
    assert!(!t.e.store.is_passed(&ra, &u).unwrap());
    t.feed(vec![join_in("!b:x", "@u:x", "$jb")]).await;
    assert!(t.e.entries.contains_key(&(rb, u)), "an exemption in a is not a pass");
}

#[tokio::test]
async fn cross_room_settings_without_effect_say_so() {
    let mut t = T::with_config(cross_config(&[("!a:x", "a", PolicyLayer::default())]));
    for (id, cmd, note) in [
        ("$1", "crossmsg a \"hi {user}\"", Some("cross_room_pass is off")),
        ("$2", "crosspass a allow", Some("cross_room_rooms is empty")),
        ("$3", "crosspass a all", None),
        ("$4", "crosspass a off", None),
    ] {
        t.take();
        t.feed(vec![text_in("!control:x", ADMIN, id, &format!(".hallpass {cmd}"))]).await;
        let replies = notices(&t.take());
        match note {
            Some(n) => assert!(replies.iter().any(|(_, b)| b.contains(n)), "{cmd}: {replies:?}"),
            None => assert!(replies.iter().all(|(_, b)| !b.contains("note:")), "{cmd}: {replies:?}"),
        }
    }
}

const REACT: &str = "mode = \"react\"\nemoji = \"rocket\"";

fn react(user: &str, id: &str, on: &str, key: &str) -> Ev {
    Ev::Message(MessageEv {
        room: room(),
        sender: uid(user),
        event_id: eid(id),
        ts: now_ms(),
        event_type: "m.reaction".into(),
        msgtype: None,
        body: Some(key.into()),
        is_edit: false,
        utd: false,
        reacts_to: Some(eid(on)),
    })
}

/// The users of each voice request.
fn voiced(reqs: &[Request]) -> Vec<Vec<String>> {
    reqs.iter()
        .filter_map(|r| match r {
            Request::GiveVoice { users, .. } => Some(users.iter().map(ToString::to_string).collect()),
            _ => None,
        })
        .collect()
}

fn voice_result(users: &[&str], result: Result<(), Failure>) -> ActionResult {
    let users: Vec<OwnedUserId> = users.iter().map(|u| uid(u)).collect();
    ActionResult::VoiceGiven { room: room(), users: users.clone(), result: result.map(|()| users) }
}

fn levels_from(content: serde_json::Value) -> RoomPowerLevels {
    let content: matrix_sdk::ruma::events::room::power_levels::RoomPowerLevelsEventContent =
        serde_json::from_value(content).unwrap();
    let rules = matrix_sdk::ruma::RoomVersionId::V11.rules().unwrap().authorization;
    RoomPowerLevels::new(
        matrix_sdk::ruma::events::room::power_levels::RoomPowerLevelsSource::Original(content),
        &rules,
        vec![],
    )
}

#[tokio::test]
async fn react_mode_shares_notices_only_in_a_raid() {
    let joins = |n: usize| -> Vec<Ev> { (0..n).map(|i| join(&format!("@u{i}:x"), &format!("$j{i}"), None)).collect() };
    let mut t = T::new(REACT);
    t.feed(joins(MAX_CODE_NOTICES_PER_WINDOW)).await;
    let own = challenges(&t.run(0));
    assert_eq!(own.len(), 2, "{own:?}");
    assert!(own.iter().all(|(n, mention, body)| *n == 1 && *mention && body.contains("the rocket emoji")));

    let mut t = T::new(REACT);
    set_cap(&mut t, 1000);
    t.feed(joins(60)).await;
    let shared = challenges(&t.run(0));
    assert_eq!(shared.iter().map(|c| c.0).collect::<Vec<_>>(), vec![25, 25]);
    assert!(shared.iter().all(|c| c.1 && c.2.lines().count() == 25), "one line per user, all mentioned");
    assert_eq!(challenges(&t.run(0)).iter().map(|c| c.0).collect::<Vec<_>>(), vec![10]);
}

#[tokio::test]
async fn a_shared_react_notice_is_per_user_and_goes_with_its_last_one() {
    let mut t = T::new("mode = \"react\"");
    t.e.room_mut(&room()).powers =
        Some(Powers { kick: true, ban: true, redact: true, send: true, voice: true, reactions: true });
    let users = ["@a:x", "@b:x", "@c:x"];
    t.feed(users.iter().zip(["$a", "$b", "$c"]).map(|(u, id)| join(u, id, None)).collect()).await;
    for (u, emoji) in users.iter().zip(["rocket", "eyes", "eyes"]) {
        t.e.entries.get_mut(&T::key(u)).unwrap().p.code = Some(emoji.into());
    }
    assert_eq!(challenges(&t.run(0)).len(), 1);
    t.e.on_result(sent(&t, &users, Some("$n")));
    t.feed(vec![react("@a:x", "$r1", "$n", "\u{1F440}")]).await;
    assert!(t.pending("@a:x").is_some(), "another user's emoji does not pass");
    t.feed(vec![react("@a:x", "$r2", "$n", "\u{1F680}"), react("@b:x", "$r3", "$n", "\u{1F440}")]).await;
    assert!(t.pending("@a:x").is_none() && t.pending("@b:x").is_none());
    assert!(!redacts(&t.run(0), "$n"), "the last user still needs it");
    t.feed(vec![react("@c:x", "$r4", "$n", "\u{1F440}")]).await;
    assert!(redacts(&t.run(0), "$n"));
}

#[tokio::test]
async fn right_reaction_deletes_the_notice_and_gives_voice() {
    let mut t = T::joined(REACT).await;
    t.e.room_mut(&room()).powers =
        Some(Powers { kick: true, ban: true, redact: true, send: true, voice: true, reactions: true });
    t.run(0);
    t.e.on_result(sent(&t, &["@u:x"], Some("$n")));
    t.feed(vec![react("@u:x", "$r1", "$n", "\u{1F440}"), react("@u:x", "$r2", "$else", "\u{1F680}")]).await;
    assert!(voiced(&t.run(0)).is_empty() && t.pending("@u:x").is_some());
    t.feed(vec![react("@u:x", "$r3", "$n", "\u{1F680}")]).await;
    let reqs = t.run(0);
    assert!(t.pending("@u:x").is_none() && redacts(&reqs, "$n"));
    assert_eq!(voiced(&reqs), vec![vec!["@u:x".to_owned()]]);
    assert!(removes(&t.lapse()).is_empty());
}

#[tokio::test]
async fn passes_during_a_voice_request_go_in_the_next_one() {
    let mut t = T::new(REACT);
    t.feed(vec![join("@a:x", "$a", None), join("@b:x", "$b", None)]).await;
    t.feed(vec![react("@a:x", "$r1", "$n", "\u{1F680}")]).await;
    assert_eq!(voiced(&t.run(0)), vec![vec!["@a:x".to_owned()]]);
    t.feed(vec![react("@b:x", "$r2", "$n", "\u{1F680}")]).await;
    assert!(voiced(&t.run(0)).is_empty(), "one request at a time");
    t.e.on_result(voice_result(&["@a:x"], Ok(())));
    assert_eq!(voiced(&t.run(0)), vec![vec!["@b:x".to_owned()]]);
    t.e.on_result(voice_result(&["@b:x"], Ok(())));
    assert!(voiced(&t.run(0)).is_empty());
}

#[tokio::test]
async fn failed_voice_is_retried_and_survives_a_restart() {
    let dir = TempDir::new("voice-due");
    let mut t = T::on(&dir.db(), REACT);
    t.feed(vec![join("@u:x", "$j", None), react("@u:x", "$r", "$n", "\u{1F680}")]).await;
    assert_eq!(voiced(&t.run(0)).len(), 1);
    t.e.on_result(voice_result(&["@u:x"], Err(Failure::Permanent("HTTP 403".into()))));
    assert!(voiced(&t.run(0)).is_empty(), "waits before the retry");
    assert!(t.e.next_wake() <= Duration::from_secs(30));
    t.e.room_mut(&room()).voice.retry_at = Some(Instant::now());
    assert_eq!(voiced(&t.run(0)).len(), 1);
    // A retry due in a room that left mode react must not keep the loop awake.
    t.e.on_result(voice_result(&["@u:x"], Err(lost("down", true))));
    t.feed(vec![text(ADMIN, "$c", ".hallpass mode any")]).await;
    t.e.room_mut(&room()).voice.retry_at = Some(Instant::now());
    assert!(voiced(&t.run(0)).is_empty() && t.e.rooms[&room()].voice.retry_at.is_none());
    t.feed(vec![text(ADMIN, "$c2", ".hallpass unset mode")]).await;
    drop(t);

    let mut t = T::on(&dir.db(), REACT);
    assert_eq!(voiced(&t.run(0)), vec![vec!["@u:x".to_owned()]]);
    // A ban ends the claim; a leave would not.
    t.e.on_result(voice_result(&["@u:x"], Err(lost("down", true))));
    t.feed(vec![leave("@u:x", "$l")]).await;
    assert_eq!(t.e.store.voice_due(&room()).unwrap().len(), 1);
    t.feed(vec![ban_by("@mod:x", "@u:x", "$b")]).await;
    assert!(t.e.store.voice_due(&room()).unwrap().is_empty());
}

#[tokio::test]
async fn exempt_joiners_get_voice_unless_they_have_it() {
    let mut t = T::new(&format!("{REACT}\nallow_servers = [\"ok\"]"));
    t.e.test.powers.insert(uid("@voiced:x"), 2);
    t.feed(vec![join("@friend:ok", "$a", None), join("@voiced:x", "$b", None)]).await;
    assert_eq!(voiced(&t.run(0)), vec![vec!["@friend:ok".to_owned()]]);
}

#[tokio::test]
async fn no_voice_in_other_modes_or_dry_run() {
    let mut t = T::joined("").await;
    t.feed(vec![text("@u:x", "$m", "hi")]).await;
    assert!(t.pending("@u:x").is_none() && voiced(&t.run(0)).is_empty());

    let mut t = T::joined(&format!("{REACT}\ndry_run = true")).await;
    t.feed(vec![react("@u:x", "$r", "$n", "\u{1F680}")]).await;
    assert!(t.pending("@u:x").is_none() && voiced(&t.run(0)).is_empty());
}

#[tokio::test]
async fn mute_is_for_admins_and_waits_for_pending_joiners() {
    let mutes = |reqs: &[Request]| -> Vec<bool> {
        reqs.iter().filter_map(|r| if let Request::SetMute { on, .. } = r { Some(*on) } else { None }).collect()
    };
    let mut t = T::new("");
    t.e.test.powers.insert(uid("@mod:x"), 50);
    t.feed(vec![text("@mod:x", "$c1", ".hallpass mute on")]).await;
    let reqs = t.take();
    assert!(mutes(&reqs).is_empty() && notices(&reqs)[0].1.contains("only bot admins"));

    t.feed(vec![join("@u:x", "$j", None), text(ADMIN, "$c2", ".hallpass mute on")]).await;
    let reqs = t.take();
    assert!(mutes(&reqs).is_empty() && notices(&reqs).iter().any(|(_, b)| b.contains("1 pending")));
    assert_eq!(t.e.policy(&room()).mode, Mode::Any);

    t.feed(vec![text("@u:x", "$m", "hi"), text(ADMIN, "$c3", ".hallpass mute on")]).await;
    assert_eq!(mutes(&t.take()), vec![true]);
    assert_eq!(t.e.policy(&room()).mode, Mode::React);
    t.e.on_result(ActionResult::MuteSet {
        room: room(),
        on: true,
        reply_room: room(),
        result: Err(Failure::Permanent("HTTP 403: Forbidden".into())),
    });
    assert!(notices(&t.take())[0].1.contains("not changed: HTTP 403"));

    t.feed(vec![text(ADMIN, "$c4", ".hallpass mute off")]).await;
    assert_eq!(mutes(&t.take()), vec![false]);
}

#[tokio::test]
async fn react_mode_reports_levels_that_stop_it() {
    let mut t = T::new(REACT);
    let muted = |bot: i64, reaction: i64| {
        levels_from(serde_json::json!({
            "users": {BOT: bot}, "events_default": 1,
            "events": {"m.reaction": reaction, "m.room.power_levels": 100}
        }))
    };
    for (pl, missing) in [
        (muted(100, 0), vec![]),
        (muted(50, 0), vec![CHANGE_LEVELS]),
        (muted(100, 1), vec![GET_REACTIONS]),
        (levels_from(serde_json::json!({"users": {BOT: 50}})), vec![]),
    ] {
        t.e.test.room_power_levels.insert(room(), pl);
        t.e.on_power_levels(&room()).await;
        assert_eq!(t.e.rooms[&room()].missing, missing);
    }
    assert!(!t.e.builtin_notice(&room(), Mode::React).contains("given voice"));
    t.e.test.room_power_levels.insert(room(), muted(100, 0));
    t.e.on_power_levels(&room()).await;
    assert!(t.e.builtin_notice(&room(), Mode::React).contains("given voice"));
}

#[tokio::test]
async fn voice_neither_exempts_nor_makes_a_trusted_inviter() {
    let mut t = T::new(REACT);
    t.e.test.powers.insert(uid("@voiced:x"), 1);
    t.e.test.powers.insert(uid("@mod:x"), 50);
    let invited = |user: &str, id: &str, by: &str| {
        let Ev::Member(mut m) = join(user, id, Some(Membership::Invite)) else { unreachable!() };
        m.prev_sender = Some(uid(by));
        Ev::Member(m)
    };
    t.feed(vec![
        join("@voiced:x", "$a", None),
        invited("@bot2:x", "$b", "@voiced:x"),
        invited("@friend:x", "$c", "@mod:x"),
    ])
    .await;
    assert!(t.pending("@voiced:x").is_some() && t.pending("@bot2:x").is_some());
    assert!(t.pending("@friend:x").is_none());

    let pl = levels_from(serde_json::json!({"users": {BOT: 100, "@voiced:x": 1, "@bot2:x": 2}, "events_default": 1}));
    t.e.test.room_power_levels.insert(room(), pl);
    t.e.on_power_levels(&room()).await;
    assert!(t.pending("@voiced:x").is_some(), "voice is not a promotion");
    assert!(t.pending("@bot2:x").is_none());
}

#[tokio::test]
async fn a_muted_room_keeps_the_mode_that_gives_voice() {
    let levels = |default: i64| {
        levels_from(serde_json::json!({"users": {BOT: 100}, "events_default": default, "events": {"m.reaction": 0}}))
    };
    let mut t = T::new("");
    t.feed(vec![text(ADMIN, "$c0", ".hallpass mode react rocket")]).await;
    t.e.test.room_power_levels.insert(room(), levels(1));
    t.e.on_power_levels(&room()).await;
    let stored = t.e.store.overrides(&room()).unwrap();
    t.take();
    for (i, cmd) in ["mode any", "unset mode", "reset", "dryrun on"].into_iter().enumerate() {
        t.feed(vec![text(ADMIN, &format!("$m{i}"), &format!(".hallpass {cmd}"))]).await;
        assert!(notices(&t.take()).iter().any(|(_, b)| b.contains("mute off")), "{cmd}");
        assert_eq!(t.e.store.overrides(&room()).unwrap(), stored, "{cmd}");
    }
    t.feed(vec![text(ADMIN, "$t", ".hallpass timeout 5m")]).await;
    assert_eq!(t.e.policy(&room()).timeout, Duration::from_secs(300), "other settings still change");

    t.e.test.room_power_levels.insert(room(), levels(0));
    t.e.on_power_levels(&room()).await;
    t.feed(vec![text(ADMIN, "$m9", ".hallpass mode any")]).await;
    assert_eq!(t.e.policy(&room()).mode, Mode::Any);
}

#[tokio::test]
async fn turning_checks_off_in_a_muted_room_says_newcomers_stay_muted() {
    const WARNING: &str = "newcomers stay muted";
    let muted = levels_from(serde_json::json!({"users": {BOT: 100}, "events_default": 1, "events": {"m.reaction": 0}}));
    for (from, cmd) in [(ROOM, "disable"), (ROOM, "disable 5m"), ("!control:x", "dryrun all on")] {
        for is_muted in [true, false] {
            let mut t = T::new(REACT);
            if is_muted {
                t.e.test.room_power_levels.insert(room(), muted.clone());
                t.e.on_power_levels(&room()).await;
            }
            t.take();
            t.feed(vec![text_in(from, ADMIN, "$c", &format!(".hallpass {cmd}"))]).await;
            assert_eq!(notices(&t.take()).iter().any(|(_, b)| b.contains(WARNING)), is_muted, "{cmd}");
        }
    }

    // A room added with `watch`, then dropped.
    let new: OwnedRoomId = "!new:x".try_into().unwrap();
    let mut t = T::new("");
    t.e.test.room_power_levels.insert(new.clone(), muted.clone());
    for (id, cmd) in [("$1", "watch !new:x"), ("$2", "mode !new:x react"), ("$3", "unwatch !new:x")] {
        t.feed(vec![text_in("!control:x", ADMIN, id, &format!(".hallpass {cmd}"))]).await;
        t.e.on_power_levels(&new).await;
    }
    assert!(notices(&t.take()).iter().any(|(_, b)| b.contains(WARNING)));

    // A reload that takes the mode away.
    let mut t = T::new(REACT);
    t.e.test.room_power_levels.insert(room(), muted);
    t.e.on_power_levels(&room()).await;
    log_room(&mut t);
    let mut plain = config("");
    plain.bot.log_room = Some("!log:x".try_into().unwrap());
    t.e.reload_config(plain).await.unwrap();
    t.e.audit.flush().await;
    assert!(log_lines(&t.take()).iter().any(|b| b.contains(WARNING)));
}
