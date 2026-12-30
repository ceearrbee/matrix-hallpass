// SPDX-License-Identifier: AGPL-3.0-or-later
//! The engine: one task that owns all challenge state, so events, timers and action
//! results never race. Requests go to [`Actions`]; the engine itself awaits only SDK
//! store reads, `/members` and SQLite, each bounded by `ENGINE_OP_TIMEOUT`.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::fmt::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use matrix_sdk::RoomState as SdkRoomState;
use matrix_sdk::ruma::events::room::join_rules::JoinRule;
use matrix_sdk::ruma::events::room::power_levels::{RoomPowerLevels, UserPowerLevel};
use matrix_sdk::ruma::events::{MessageLikeEventType, StateEventType};
use matrix_sdk::ruma::{EventId, OwnedEventId, OwnedRoomId, OwnedServerName, OwnedUserId, RoomId, UserId};
use tokio::sync::{mpsc, watch};

use crate::actions::{ActionResult, Actions, Failure, JoinRef, Notified, RoomFacts};
use crate::audit::{Audit, Level, Line};
use crate::commands::{self, Change, Cmd, Parsed, RoomRef};
use crate::config::{self, BotOverrides, Config, Mode, Policy, PolicyLayer};
use crate::duration::Human;
use crate::events::{Ev, MemberEv, Membership, MessageEv};
use crate::levels;
use crate::policy::{self, JoinFacts, Outcome, UserPower};
use crate::store::{Extra, Pending, RemoveState, Store};
use crate::sync::{SyncHealth, Synced};

mod exec;
mod html_report;
mod report;
use crate::text;

#[derive(Debug, Clone)]
pub struct Attachment {
    pub filename: String,
    pub content_type: mime::Mime,
    pub data: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct Reply {
    pub plain: String,
    pub html: Option<String>,
    /// Posted after this one, in order: a long answer split under `MAX_REPLY_BYTES`.
    pub more: Vec<Reply>,
    pub attachment: Option<Attachment>,
}

impl Reply {
    pub fn plain(s: impl Into<String>) -> Self {
        Reply { plain: s.into(), html: None, more: Vec::new(), attachment: None }
    }

    pub fn with_html(plain: impl Into<String>, html: impl Into<String>) -> Self {
        Reply { plain: plain.into(), html: Some(html.into()), more: Vec::new(), attachment: None }
    }

    pub fn attachment(filename: String, content_type: mime::Mime, data: Vec<u8>) -> Self {
        Reply {
            plain: String::new(),
            html: None,
            more: Vec::new(),
            attachment: Some(Attachment { filename, content_type, data }),
        }
    }

    /// Plain text that the HTML form shows monospaced.
    pub fn preformatted(plain: String) -> Self {
        let html = format!("<pre>{}</pre>", crate::audit::html_escape(&plain));
        Reply::with_html(plain, html)
    }

    /// Monospaced blocks joined by `sep`, in as few notices as keep each under
    /// `MAX_REPLY_BYTES`. A block is never cut; one over the limit goes out alone.
    pub fn preformatted_blocks(blocks: &[String], sep: &str) -> Self {
        let mut parts: Vec<String> = Vec::new();
        for b in blocks {
            match parts.last_mut() {
                Some(last) if last.len() + sep.len() + b.len() <= MAX_REPLY_BYTES => {
                    last.push_str(sep);
                    last.push_str(b);
                }
                _ => parts.push(b.clone()),
            }
        }
        let mut parts = parts.into_iter().map(Reply::preformatted);
        let mut first = parts.next().unwrap_or_else(|| Reply::preformatted(String::new()));
        first.more = parts.collect();
        first
    }
}

impl<T: Into<String>> From<T> for Reply {
    fn from(s: T) -> Self {
        Reply::plain(s)
    }
}

type Key = (OwnedRoomId, OwnedUserId);

/// Reply when a command's database access fails.
const DB_FAILED: &str = "database error; nothing was changed (see the service log)";
/// Notices mention at most this many users each.
const CHALLENGE_CHUNK: usize = 25;
/// A command reply that has to be split goes out in notices of at most this many plain bytes
/// (the HTML copy and the 64 KiB event limit leave room).
const MAX_REPLY_BYTES: usize = 16 * 1024;
/// Modes code and react: named notices posted per room per batch window. Other joiners wait
/// for the next window, so a raid cannot turn the bot into a notice flood that
/// republishes raider IDs. Other modes post one generic notice instead.
const MAX_CODE_NOTICES_PER_WINDOW: usize = 2;
/// Pass messages (`pass_template`) posted per room per batch window, each naming up to
/// `CHALLENGE_CHUNK` users. The rest wait for the next window.
const MAX_WELCOMES_PER_WINDOW: usize = 2;
/// A pass message or named challenge notice names fewer users when its text would pass
/// this many bytes, so it stays under the 64 KiB event limit with its HTML.
const MAX_WELCOME_BYTES: usize = 16 * 1024;
/// The code `preview` shows in place of a real one.
const SAMPLE_CODE: &str = "K7Q2XM";
/// Give up on a removal after this many transient failures.
const MAX_REMOVE_FAILURES: u32 = 8;
/// Stop retrying a removal that has been rate limited (HTTP 429) for this long.
/// 429s do not count toward `MAX_REMOVE_FAILURES`; this bounds them instead.
const MAX_RATE_LIMITED: Duration = Duration::from_secs(3600);
/// Command event IDs remembered to skip replays.
const RECENT_COMMANDS: usize = 64;
/// Retry an incomplete history scan this many times before removing anyway.
const MAX_SCAN_RETRIES: u32 = 3;
/// Starts the `fail_reason` of a removal that came from silence, not from a moderator or
/// wrong answers.
const TIMED_OUT: &str = "timed out after";
/// Failed challenge posts retried per joiner (persisted, so restarts do not reset it).
const MAX_CHALLENGE_RETRIES: u8 = 2;
/// Retry decrypting a pending user's undecryptable messages this many times
/// (with backoff) before removing them: room keys can arrive late.
const MAX_UTD_RETRIES: u32 = 3;
const SEC_MS: i64 = 1000;
const MIN_MS: i64 = 60 * SEC_MS;
const HOUR_MS: i64 = 60 * MIN_MS;
const DAY_MS: i64 = 24 * HOUR_MS;
/// Commands older than this (replayed after downtime) are ignored.
const MAX_COMMAND_AGE_MS: i64 = 5 * MIN_MS;
const MAINTENANCE_EVERY: Duration = Duration::from_secs(6 * 3600);
/// Kick records older than this are pruned (the largest allowed ban window).
const KICK_RETENTION_MS: i64 = 366 * DAY_MS;
/// How long a recorded pass is remembered.
const PASSED_RETENTION_MS: i64 = 365 * DAY_MS;
/// How long a "left before passing" record is kept after its deadline, so leaving
/// and rejoining cannot restart the clock.
const TOMBSTONE_MS: i64 = 6 * HOUR_MS;
/// A rejoin re-posts the challenge at most this often.
const RENOTIFY_MS: i64 = 10 * MIN_MS;
/// Minimum gap between watchdog pings.
const WATCHDOG_EVERY: Duration = Duration::from_secs(10);
/// No watchdog pings after this long without a sync batch, unless sync is failing and its
/// current request started less than this long ago: a sync that hangs needs the restart.
/// A healthy long-poll returns every 15 s.
const SYNC_STALL: Duration = Duration::from_secs(600);
/// Sync that has failed this long is logged, once; the log room hears when it recovers.
const SYNC_ALERT_AFTER: Duration = Duration::from_secs(15 * 60);
/// Limit for a request the engine awaits itself. Two in a row stay under systemd's
/// `WatchdogSec=120s`.
const ENGINE_OP_TIMEOUT: Duration = Duration::from_secs(30);
/// Sync batches handled in a row before timers and the watchdog get a turn. Under steady
/// traffic the queue never empties, and an unbounded drain would starve both.
const MAX_BATCHES_PER_TURN: usize = 8;
/// The longest the loop sleeps, so wall-clock jumps are noticed.
const MAX_SLEEP: Duration = Duration::from_secs(30);
/// New database errors reach the log room at most this often.
const DB_REPORT_EVERY: Duration = Duration::from_secs(600);
/// Bytes of a homeserver error shown in a room.
const MAX_ERROR_REPLY: usize = 200;
/// How far past now a stored time may lie (a deadline is at most `MAX_TIMEOUT` ahead).
const MAX_STORED_AHEAD_MS: i64 = 366 * DAY_MS;

/// The first time after `now` (ms) that is `at` ms past midnight UTC.
fn next_time_of_day(now: i64, at: i64) -> i64 {
    let t = now - now.rem_euclid(DAY_MS) + at;
    if t > now { t } else { t + DAY_MS }
}

pub fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

/// Whether the watchdog may be pinged: a batch came recently, or sync is failing and
/// retrying with a request that started recently (a restart would not fix the homeserver,
/// but it does fix a request that hangs).
fn watchdog_ok(since_batch: Duration, sync_failing: bool, attempt_age: Duration) -> bool {
    since_batch < SYNC_STALL || (sync_failing && attempt_age < SYNC_STALL)
}

/// Meta key holding `Engine::toggles` as JSON.
const META_TOGGLES: &str = "toggles";

/// A timed `enable`/`disable`: at `at` (ms), checks in the room turn to `enabled`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct Toggle {
    at: i64,
    enabled: bool,
}

/// Meta key holding the `nick` the bot last set in a room.
fn nick_applied_key(room: &RoomId) -> String {
    format!("nick_applied.{room}")
}

fn ms(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap_or(i64::MAX)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Idle,
    Verifying,
    Removing,
}

struct Entry {
    p: Pending,
    phase: Phase,
    scan_failures: u32,
    utd_failures: u32,
    /// Set to stop an in-flight removal (the user passed while it waited).
    cancel: Arc<AtomicBool>,
    /// Requests sent for this entry; a result for an older one is dropped.
    attempt: u32,
    /// When the current removal first got HTTP 429 (Unix ms, 0 for never). Not saved, so
    /// a restart gives the removal a fresh hour.
    limited_since: i64,
    /// The removal in flight is a ban.
    banning: bool,
    /// The gap count and join this entry was last in a room scan for (`start_room_scans`);
    /// it is not put in another until a new gap or join.
    room_scanned: Option<(u64, OwnedEventId)>,
    /// The room's `gap_seq` when the Verify in flight was sent: a result for a later one
    /// does not clear `needs_verify`.
    verify_seq: u64,
}

/// A challenge notice to send: plain body, HTML body, the users it names, and whether it mentions them.
type PlannedNotice = (String, Option<String>, Vec<Notified>, bool);

/// Time a batched notice may take to post and still count as the join's first notice.
const NOTICE_SLACK_MS: i64 = 5 * SEC_MS;

fn notified(e: &Entry) -> Notified {
    (e.p.user.clone(), e.p.join_event_id.clone())
}

impl Entry {
    fn join_ref(&self) -> JoinRef {
        JoinRef {
            room: self.p.room.clone(),
            user: self.p.user.clone(),
            join_event_id: self.p.join_event_id.clone(),
            attempt: self.attempt,
        }
    }

    /// The ref for a new request: the result must carry this attempt back.
    fn next_ref(&mut self) -> JoinRef {
        self.attempt += 1;
        self.join_ref()
    }

    /// A moderator asked for a ban and the bot can send it.
    fn will_ban(&self) -> bool {
        self.p.extra.force_ban && !self.p.extra.cannot_ban
    }

    fn time_left_ms(&self, now: i64, batch_window_ms: i64) -> u64 {
        let is_initial =
            self.p.challenge_event_id.is_none() && (now - self.p.joined_at) <= batch_window_ms + NOTICE_SLACK_MS;
        if is_initial {
            u64::try_from(self.p.deadline - self.p.joined_at).unwrap_or(0)
        } else {
            u64::try_from(self.p.deadline - now).unwrap_or(0)
        }
    }
}

/// Joiners waiting for a challenge notice or greeting in one room, in arrival order. A
/// dropped user leaves `waiting` at once and `order` at the next flush, so both are O(1).
struct ChallengeQueue<T = ()> {
    since: Instant,
    order: Vec<(OwnedUserId, T)>,
    waiting: HashSet<OwnedUserId>,
    /// Code joiners held back by `MAX_CODE_NOTICES_PER_WINDOW`; their wait is added to
    /// their deadlines.
    deferred: Vec<OwnedUserId>,
}

impl<T> ChallengeQueue<T> {
    fn new(order: Vec<(OwnedUserId, T)>) -> Self {
        let waiting = order.iter().map(|(u, _)| u.clone()).collect();
        ChallengeQueue { since: Instant::now(), order, waiting, deferred: Vec::new() }
    }

    fn push(&mut self, user: OwnedUserId, data: T) {
        if self.waiting.insert(user.clone()) {
            self.order.push((user, data));
        }
    }

    fn drop_user(&mut self, user: &UserId) {
        self.waiting.remove(user);
    }

    /// The entries still waiting, each user once.
    fn into_entries(mut self) -> Vec<(OwnedUserId, T)> {
        self.order.into_iter().filter(|(u, _)| self.waiting.remove(u)).collect()
    }
}

impl ChallengeQueue<()> {
    fn from_users(users: Vec<OwnedUserId>) -> Self {
        Self::new(users.into_iter().map(|u| (u, ())).collect())
    }

    fn into_users(self) -> Vec<OwnedUserId> {
        self.into_entries().into_iter().map(|(u, ())| u).collect()
    }
}

/// Cap on per-room `cross_greeted` cooldown entries.
const MAX_CROSS_GREETED: usize = 1024;

/// Where a message came from.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Source {
    /// From sync, as it happened.
    Live,
    /// Undecryptable on arrival, decrypted on a later fetch.
    Redecrypted,
    /// Found by a history scan after a sync gap.
    History,
}

/// A request that must not leave before the writes it depends on are committed. `Audit` is
/// a log-room line; the service log got its copy when the line was recorded.
enum Outgoing {
    Remove { join: JoinRef, ban: bool, counts: bool, reason: String, cancel: Arc<AtomicBool> },
    Moderate { room: OwnedRoomId, user: OwnedUserId, ban: bool, reason: String, reply_room: OwnedRoomId },
    Notice { room: OwnedRoomId, body: String, html: Option<String> },
    Attachment { room: OwnedRoomId, filename: String, content_type: mime::Mime, data: Vec<u8> },
    Verify { join: JoinRef, utd: Vec<OwnedEventId>, scan: bool },
    ScanRoom { room: OwnedRoomId, id: u64, users: Vec<(OwnedUserId, OwnedEventId)> },
    Challenge { room: OwnedRoomId, body: String, html: Option<String>, users: Vec<Notified>, mention: bool },
    Welcome { room: OwnedRoomId, body: String, html: String, users: Vec<OwnedUserId> },
    Redact { room: OwnedRoomId, ids: Vec<OwnedEventId>, reason: &'static str },
    Invite { room: OwnedRoomId, accept: bool },
    Join { room: OwnedRoomId, via: Vec<OwnedServerName> },
    SetNick { room: OwnedRoomId, nick: Option<String> },
    GiveVoice { room: OwnedRoomId, users: Vec<OwnedUserId> },
    SetMute { room: OwnedRoomId, on: bool, reply_room: OwnedRoomId },
    Audit(Line),
}

/// A database failure that stops the engine. `permanent` means a restart cannot fix it
/// (read-only, corrupt or unopenable file): `main` then exits with the config code.
#[derive(Debug, Clone, thiserror::Error)]
#[error("database write failed: {why}")]
pub struct DbFailure {
    pub why: String,
    pub permanent: bool,
}

/// How an entry ends. `Unwatched`: the room left the config, so the entry is forgotten in
/// memory and its row stays on disk in case the room comes back.
enum Resolution {
    Passed(PassedBy),
    PassedElsewhere { from_room: OwnedRoomId },
    Removed { banned: bool },
    Dropped(&'static str),
    Unwatched,
}

/// Why a pending user passed.
enum PassedBy {
    Answered,
    /// They were given power.
    Promoted,
    /// A moderator's `pass`.
    LetIn(OwnedUserId),
    /// A moderator's `exempt`.
    Exempted(OwnedUserId),
}

/// A per-sender token bucket for command replies.
struct Bucket {
    tokens: f64,
    at: Instant,
}

/// Numeric power levels for diagnostics when a required power is missing.
#[derive(Clone, PartialEq, Eq)]
struct PowerDetail {
    have: String,
    kick: i64,
    ban: i64,
    redact: i64,
    send: i64,
    levels: i64,
}

impl PowerDetail {
    fn from_levels(pl: &RoomPowerLevels, bot: &UserId) -> Self {
        let have = i64::from(pl.users.get(bot).copied().unwrap_or(pl.users_default)).to_string();
        let send_event: matrix_sdk::ruma::events::TimelineEventType = MessageLikeEventType::RoomMessage.into();
        let send = i64::from(pl.events.get(&send_event).copied().unwrap_or(pl.events_default));
        let levels = i64::from(pl.for_state(StateEventType::RoomPowerLevels));
        Self { have, kick: i64::from(pl.kick), ban: i64::from(pl.ban), redact: i64::from(pl.redact), send, levels }
    }

    fn note(&self, what: &str) -> String {
        let need = match what {
            "kick" => self.kick,
            "ban" => self.ban,
            "redact" => self.redact,
            CHANGE_LEVELS => self.levels,
            GET_REACTIONS => return "(newcomers may not send m.reaction)".to_owned(),
            _ => self.send,
        };
        format!("(have {}, need {need})", self.have)
    }
}

/// Names in `Powers::missing` for mode `react`.
const CHANGE_LEVELS: &str = "change power levels";
const GET_REACTIONS: &str = "get reactions from newcomers";

/// The `missing power` line for the log room.
fn missing_detail(missing: &[&str]) -> String {
    let fix = if missing.contains(&GET_REACTIONS) { "; `mute <room> on` lets newcomers react" } else { "" };
    format!("the bot cannot {}; raise its power level{fix}", missing.join(", "))
}

/// Bot permissions in a room, to report changes once.
#[derive(Clone, Copy, PartialEq, Eq)]
struct Powers {
    kick: bool,
    ban: bool,
    redact: bool,
    send: bool,
    /// The bot can give voice, or the room is not muted.
    voice: bool,
    /// Newcomers can send reactions.
    reactions: bool,
}

impl Powers {
    /// What the bot lacks that `policy` needs: bans only with `ban_after`, redactions only
    /// when a redaction setting is on, messages only with `notify`.
    fn missing(self, policy: &Policy) -> Vec<&'static str> {
        let mut missing = Vec::new();
        if !self.kick {
            missing.push("kick");
        }
        if !self.ban && policy.ban_after > 0 {
            missing.push("ban");
        }
        if !self.redact && (policy.redact_challenge || policy.redact_replies || policy.redact_on_removal) {
            missing.push("redact");
        }
        if !self.send && policy.notify {
            missing.push("send messages");
        }
        if policy.mode == Mode::React {
            if !self.voice {
                missing.push(CHANGE_LEVELS);
            }
            if !self.reactions {
                missing.push(GET_REACTIONS);
            }
        }
        missing
    }

    /// Whether the bot holds a power named by `missing`.
    fn has(self, what: &str) -> bool {
        match what {
            "kick" => self.kick,
            "ban" => self.ban,
            "redact" => self.redact,
            CHANGE_LEVELS => self.voice,
            GET_REACTIONS => self.reactions,
            _ => self.send,
        }
    }
}

/// Giving voice in one room: the users wait in the `voice_due` table.
#[derive(Default)]
struct VoiceState {
    /// The table is known to hold nobody for this room.
    idle: bool,
    /// A request is out; the next one waits for its result.
    sending: bool,
    /// Failures in a row, and when to try again.
    failures: u32,
    retry_at: Option<Instant>,
}

/// A watched room's policy, and the per-room overrides that `set` stored for it.
struct RoomConf {
    policy: Policy,
    overrides: Option<PolicyLayer>,
}

/// How far sync has covered a room.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Seen {
    #[default]
    Unseen,
    /// The bot joined or was added, and no sync batch has covered the room yet.
    Awaiting,
    /// A batch covered the room while it was watched.
    Synced,
}

/// Everything the engine keeps for one room, in `Engine::rooms`. Dropping a room is one
/// remove; a room the bot lost keeps only `conf` and `powers` (see `forget_room`).
#[derive(Default)]
struct RoomState {
    /// Set while the room is watched.
    conf: Option<RoomConf>,
    /// Live entries. Tombstones of users who left do not count, so they cannot fill the
    /// raid cap.
    live: usize,
    /// Tombstones (users who left before passing), oldest first. Capped at
    /// `max_pending_per_room`, since remote users control how many there are.
    tombs: BTreeSet<(i64, OwnedUserId)>,
    /// In a raid-overflow episode, so the log room is alerted once per episode.
    overflowing: bool,
    /// Joiners waiting for a challenge notice.
    queue: Option<ChallengeQueue>,
    /// Users who answered, waiting for the pass message.
    welcome: Option<ChallengeQueue>,
    /// Users exempted or auto-passed via another room, waiting for `cross_room_pass_template`.
    cross_welcome: Option<ChallengeQueue<Option<OwnedRoomId>>>,
    /// When each user was last queued for a cross-room greeting, to throttle leave/rejoin spam.
    cross_greeted: HashMap<OwnedUserId, Instant>,
    voice: VoiceState,
    /// Newcomers cannot post until they have voice (`levels::is_muted`).
    muted: bool,
    powers: Option<Powers>,
    power_detail: Option<PowerDetail>,
    /// What the last power report said the bot lacks, to tell when it is back.
    missing: Vec<&'static str>,
    power_cache: Option<RoomPowerLevels>,
    /// The room's name for audit lines, once it has been looked up and found.
    label: Option<String>,
    seen: Seen,
    /// Warned already: invite-only with `exempt_invited` on.
    invite_only_warned: bool,
    /// Joined members, to tell a join from a profile change.
    joined: HashSet<OwnedUserId>,
    /// The room was upgraded: it is closed to posting, so joiners are not challenged.
    upgraded: bool,
    /// When the bot's name here was last put back after a rename (`config::NICK_FIX_COOLDOWN`).
    nick_fixed_at: Option<Instant>,
    /// A rename inside a cooldown was reported; cleared once a fix holds for a full cooldown,
    /// so a client that keeps renaming the bot gets one warning.
    nick_warned: bool,
    /// A rename inside the cooldown waits to be put back when it ends (`fix_nicks`).
    nick_fix_due: bool,
    /// The room scan in flight (`start_room_scans`).
    scan: Option<RoomScan>,
    /// Changes at each of this room's sync gaps (and fresh syncs): a room scan sent before
    /// the latest one does not clear `needs_verify`. Per room, so a busy room cannot void
    /// every scan. Drawn from `Engine::gap_counter`, so a new `RoomState` never reuses a value.
    gap_seq: u64,
    /// No room scan starts before this (`ROOM_SCAN_EVERY` after the last result).
    scan_after: Option<Instant>,
}

/// A room history scan in flight: its id, `RoomState::gap_seq` when it was sent, and the
/// users (with their join) it reads for.
struct RoomScan {
    id: u64,
    seq: u64,
    users: HashMap<OwnedUserId, OwnedEventId>,
}

/// Users one room scan reads for: the `/messages` sender filter goes in the URL.
const ROOM_SCAN_USERS: usize = 50;
/// User-ID bytes one room scan names, so its URL stays under the common 8 KiB line limit
/// once the filter is percent-encoded.
const ROOM_SCAN_ID_BYTES: usize = 2048;
/// Least time between one room's scans: during a raid every sync is limited, and each gap
/// would otherwise start a new scan as soon as the last one ends.
const ROOM_SCAN_EVERY: Duration = Duration::from_secs(30);

/// A room whose invites the bot refuses gets one log-room line per hour; the rest go to
/// the service log only, so an invite flood does not bury other alerts.
const INVITE_LOG_EVERY: Duration = Duration::from_secs(3600);
/// Refused-invite log-room lines per `INVITE_LOG_EVERY`, all rooms together.
const MAX_INVITE_LOGS: usize = 20;
/// The same for invites from a bot admin, counted apart so strangers cannot use them up.
const MAX_ADMIN_INVITE_LOGS: usize = 5;

/// Rooms past this many keep state only for watched and admin rooms: the rest is cache.
const MAX_ROOM_STATES: usize = 1024;

pub struct Engine {
    cfg: Arc<Config>,
    bot: OwnedUserId,
    store: Store,
    actions: Actions,
    audit: Audit,
    results: mpsc::Receiver<ActionResult>,
    entries: HashMap<Key, Entry>,
    schedule: BTreeSet<(i64, Key)>,
    rooms: HashMap<OwnedRoomId, RoomState>,
    /// Entries (tombstones too) that refer to each challenge notice, so it is redacted
    /// when the last one resolves.
    challenge_refs: HashMap<OwnedEventId, usize>,
    /// Rooms whose refused invite reached the log room, when (`INVITE_LOG_EVERY`) and whether
    /// an admin sent it. Kept here: leaving the room forgets its `RoomState`.
    invite_logs: HashMap<OwnedRoomId, (Instant, bool)>,
    buckets: HashMap<OwnedUserId, Bucket>,
    pub db_errors: u64,
    pub last_db_error: Option<String>,
    in_batch: bool,
    /// Requests held back while a transaction is open, sent in order once it commits.
    outbox: Vec<Outgoing>,
    /// The first failed write, SAVEPOINT or COMMIT. The batch is rolled back, nothing is
    /// sent or written after it, and `run` returns an error so the restart replays.
    fatal: Option<DbFailure>,
    /// The stored `last_sync_at` at start: the first prune after it (with no saved
    /// `prune_clock`) never runs with a wall clock more than a day ahead of this.
    clock_anchor: i64,
    /// Event IDs of the last commands handled, oldest first.
    recent_commands: VecDeque<OwnedEventId>,
    /// Timed `enable`/`disable` reversals, saved in meta `toggles`.
    toggles: BTreeMap<OwnedRoomId, Toggle>,
    pub config_path: Option<PathBuf>,
    /// `--dry-run` was given; a reload keeps `dry_run` on while it is set.
    pub cli_dry_run: bool,
    /// When the last handled sync batch was handled (ms): the lower bound for
    /// clamping live timestamps.
    last_sync_at: i64,
    /// When the request of the last handled sync batch was sent (ms). Anything sent
    /// before then has been seen, so deadlines up to here may fire.
    synced_until: i64,
    /// The earliest scheduled deadline (ms, `i64::MAX` for none), for the sync loop:
    /// it ends a long-poll there, so the sync that lets the deadline fire is prompt.
    next_deadline: Arc<AtomicI64>,
    next_maintenance: Instant,
    /// Ids for room scans.
    next_scan_id: u64,
    /// Some entry may want a room scan: `start_room_scans` looks.
    scan_check: bool,
    /// Earliest `RoomState::scan_after` that held a room back: `start_room_scans` looks again then.
    scan_due: Option<Instant>,
    /// Source of `RoomState::gap_seq` values.
    gap_counter: u64,
    /// When pruning last ran in this process, to bound how far its cutoffs advance.
    last_prune: Option<Instant>,
    checked_rooms: bool,
    /// True until the first batch is handled: that batch is a catch-up.
    catching_up: bool,
    last_ping: Instant,
    /// When a sync batch was last handled (or the engine started).
    last_batch: Instant,
    /// Set by the sync loop: when its requests go out and how long they have failed.
    sync_health: Arc<SyncHealth>,
    /// Sync failed for `SYNC_ALERT_AFTER` and has not recovered; the log room is told then.
    sync_alerted: bool,
    /// How long sync had failed at the last check.
    sync_failed_for: Duration,
    /// `DB_ERRORS` when the log room was last told, and when.
    db_errors_reported: u64,
    db_reported_at: Option<Instant>,
    /// When the next daily summary is due (ms), as saved in `meta` `summary_next_at`;
    /// `None` until read.
    summary_next: Option<i64>,
    /// The bot settings commands changed, as stored; `self.cfg.bot` has them applied.
    bot_overrides: BotOverrides,
    /// `[bot]` as the config file has it, for `bot_overrides` to apply to.
    file_bot: config::BotConfig,
    #[cfg(test)]
    test: TestHooks,
}

/// Stand-ins for what the SDK client answers, which tests do not have.
#[cfg(test)]
#[derive(Default)]
struct TestHooks {
    powers: HashMap<OwnedUserId, i64>,
    join_rules: HashMap<OwnedRoomId, JoinRule>,
    /// Rooms the SDK reports as upgraded, with their replacement.
    tombstones: HashMap<OwnedRoomId, Option<OwnedRoomId>>,
    fail_power_lookup: bool,
    room_power_levels: HashMap<OwnedRoomId, RoomPowerLevels>,
    /// Replaces `CHALLENGE_BATCH_WINDOW`.
    batch_window: Option<Duration>,
    /// Room aliases `watch` resolves, in place of the homeserver.
    aliases: HashMap<matrix_sdk::ruma::OwnedRoomAliasId, OwnedRoomId>,
    /// The bot's display name in each room the bot counts as joined (see `check_room`).
    own_nicks: HashMap<OwnedRoomId, Option<String>>,
    /// What the SDK store would say of a room (name, alias, membership, members).
    facts: HashMap<OwnedRoomId, RoomFacts>,
}

/// The effective config: the file with the names `rename` stored for its rooms, the rooms
/// added by `watch` appended (see `Config::add_watched`), and the bot settings commands
/// changed; `--dry-run` keeps dry run on. Warnings go to the service log. Also returns the
/// stored rows a `[[room]]` table now shadows (the caller deletes them, so removing the
/// table later stops watching the room) and the bot overrides, which `config bot` marks.
fn with_watched(cfg: &Config, store: &Store, cli_dry_run: bool) -> Result<Effective, crate::store::StoreError> {
    let rows: Vec<_> = store.watched()?.into_iter().map(|w| (w.room, w.name)).collect();
    let shadowed = rows.iter().filter(|(id, _)| cfg.room(id).is_some()).map(|(id, _)| id.clone()).collect();
    let mut cfg = cfg.clone();
    let taken: Vec<String> =
        rows.iter().filter(|(id, _)| cfg.room(id).is_none()).filter_map(|(_, n)| n.clone()).collect();
    for w in cfg.apply_room_names(store.room_names()?, &taken) {
        tracing::warn!("{w}");
    }
    for w in cfg.add_watched(rows) {
        tracing::warn!("{w}");
    }
    let bot = load_bot_overrides(store)?;
    let masked = bot.masked(&cfg.bot);
    for m in &masked {
        tracing::warn!("{m}");
    }
    bot.apply(&mut cfg.bot);
    cfg.bot.dry_run |= cli_dry_run;
    Ok(Effective { cfg, shadowed, bot, masked })
}

/// What `with_watched` builds.
struct Effective {
    cfg: Config,
    shadowed: Vec<OwnedRoomId>,
    bot: BotOverrides,
    /// Stored bot values that replace a different file value, for the log room on reload.
    masked: Vec<String>,
}

/// The bot settings commands stored. An SQLite error fails the caller; a value that no
/// longer parses is ignored with a warning.
fn load_bot_overrides(store: &Store) -> Result<BotOverrides, crate::store::StoreError> {
    let summary = store.meta(config::META_DAILY_SUMMARY)?;
    let max_pending = store.meta(config::META_MAX_PENDING)?;
    let dry_run = store.meta(config::META_DRY_RUN)?;
    let (o, bad) = BotOverrides::parse(summary.as_deref(), max_pending.as_deref(), dry_run.as_deref());
    for key in bad {
        tracing::warn!(key, "stored bot setting is unreadable; ignoring it");
    }
    Ok(o)
}

struct LoadedConfs {
    confs: HashMap<OwnedRoomId, RoomConf>,
    invalid: Vec<(OwnedRoomId, String)>,
}

/// The policy and stored overrides of each room in the config, plus any rooms whose stored
/// overrides no longer validate with the file.
fn load_confs(cfg: &Config, store: &Store) -> Result<LoadedConfs, crate::store::StoreError> {
    let mut confs = HashMap::new();
    let mut invalid = Vec::new();
    for room in cfg.rooms.iter().map(|r| &r.id) {
        // An SQLite error fails the start: running without stored overrides would let
        // the next command overwrite them. A row that no longer parses is skipped.
        let layer = skip_corrupt(store.overrides(room), room.as_str())?;
        let (conf, err) = room_conf_checked(cfg, room, layer);
        if let Some(e) = err {
            invalid.push((room.clone(), e));
        }
        confs.insert(room.clone(), conf);
    }
    Ok(LoadedConfs { confs, invalid })
}

fn room_conf(cfg: &Config, room: &RoomId, layer: Option<PolicyLayer>) -> RoomConf {
    room_conf_checked(cfg, room, layer).0
}

/// A room's policy with its stored overrides. Overrides that no longer validate are
/// ignored, except `enabled`: a room an operator disabled stays disabled.
fn room_conf_checked(cfg: &Config, room: &RoomId, layer: Option<PolicyLayer>) -> (RoomConf, Option<String>) {
    let policy = cfg.policy_for(room, layer.as_ref());
    match policy.validate() {
        Ok(()) => (RoomConf { policy, overrides: layer }, None),
        Err(e) => {
            tracing::warn!(room = %room, error = %e, "stored overrides are invalid with this config; ignoring them");
            let only = PolicyLayer { enabled: layer.as_ref().and_then(|l| l.enabled), ..PolicyLayer::default() };
            let overrides = (only != PolicyLayer::default()).then_some(only);
            (RoomConf { policy: cfg.policy_for(room, overrides.as_ref()), overrides }, Some(e))
        }
    }
}

fn skip_corrupt<T: Default>(r: Result<T, crate::store::StoreError>, what: &str) -> Result<T, crate::store::StoreError> {
    match r {
        Err(crate::store::StoreError::Corrupt(e)) => {
            tracing::warn!(what, error = %e, "stored overrides are unreadable; ignoring them");
            Ok(T::default())
        }
        r => r,
    }
}

/// Stored times are Unix ms between the epoch and a year ahead (a deadline: `far`, the longest
/// timeout and a day of slack ahead). Anything else is corrupt, and the engine's time
/// arithmetic must never see it.
fn plausible_times(p: &Pending, now: i64, far: i64) -> bool {
    let ok = |t: i64| (0..=now.saturating_add(MAX_STORED_AHEAD_MS)).contains(&t);
    ok(p.joined_at) && (0..=far).contains(&p.deadline) && p.left_at.is_none_or(ok) && ok(p.extra.notified_at)
}

fn user_power(pl: &RoomPowerLevels, user: &UserId) -> UserPower {
    match pl.for_user(user) {
        UserPowerLevel::Int(i) => UserPower::Finite(i.into()),
        UserPowerLevel::Infinite => UserPower::Infinite,
        _ => UserPower::Finite(0),
    }
}

fn pl_lte(a: UserPower, b: UserPower) -> bool {
    match (a, b) {
        (UserPower::Infinite, UserPower::Finite(_)) => false,
        (UserPower::Finite(a), UserPower::Finite(b)) => a <= b,
        _ => true,
    }
}

impl Engine {
    pub fn new(
        cfg: Arc<Config>,
        store: Store,
        actions: Actions,
        audit: Audit,
        results: mpsc::Receiver<ActionResult>,
    ) -> anyhow::Result<Self> {
        let file_bot = cfg.bot.clone();
        let Effective { cfg, shadowed, bot: bot_overrides, .. } = with_watched(&cfg, &store, false)?;
        for room in &shadowed {
            store.remove_watched(room)?;
        }
        let cfg = Arc::new(cfg);
        let LoadedConfs { confs: loaded_confs, .. } = load_confs(&cfg, &store)?;
        let rooms = loaded_confs
            .into_iter()
            .map(|(room, conf)| (room, RoomState { conf: Some(conf), ..RoomState::default() }))
            .collect();
        let last_sync_at = store.meta("last_sync_at")?.and_then(|s| s.parse().ok()).unwrap_or_else(now_ms);
        let mut engine = Engine {
            bot: cfg.matrix.user_id.clone(),
            cfg,
            store,
            actions,
            audit,
            results,
            entries: HashMap::new(),
            schedule: BTreeSet::new(),
            rooms,
            challenge_refs: HashMap::new(),
            invite_logs: HashMap::new(),
            buckets: HashMap::new(),
            db_errors: 0,
            last_db_error: None,
            in_batch: false,
            outbox: Vec::new(),
            fatal: None,
            clock_anchor: last_sync_at,
            recent_commands: VecDeque::new(),
            toggles: BTreeMap::new(),
            config_path: None,
            cli_dry_run: false,
            last_sync_at,
            synced_until: 0,
            next_deadline: Arc::new(AtomicI64::new(i64::MAX)),
            next_maintenance: Instant::now(),
            next_scan_id: 0,
            scan_check: true,
            scan_due: None,
            gap_counter: 0,
            last_prune: None,
            checked_rooms: false,
            catching_up: true,
            last_ping: Instant::now(),
            last_batch: Instant::now(),
            sync_health: Arc::default(),
            sync_alerted: false,
            sync_failed_for: Duration::ZERO,
            db_errors_reported: 0,
            db_reported_at: None,
            summary_next: None,
            bot_overrides,
            file_bot,
            #[cfg(test)]
            test: TestHooks::default(),
        };
        // One transaction: a tombstone evicted here records its kick and deletes its row
        // together, so a crash cannot leave the kick recorded twice.
        engine.begin_tx();
        engine.check_fatal()?;
        if let Err(e) = engine.load_rows(None) {
            engine.in_batch = false;
            engine.store.rollback();
            return Err(e);
        }
        engine.end_batch_tx();
        engine.check_fatal()?;
        engine.resume_raids();
        engine.load_recent_commands()?;
        engine.load_toggles()?;
        tracing::info!(pending = engine.entries.len(), rooms = engine.watched_rooms().len(), "engine loaded");
        Ok(engine)
    }

    /// Load the saved pending entries of watched rooms (only those in `only`, when given).
    /// Rows of other rooms stay on disk in case the room comes back; rows with impossible
    /// times are skipped; a deadline from a clock jump is re-based; an expired one gets the
    /// restart grace, once.
    fn load_rows(&mut self, only: Option<&[OwnedRoomId]>) -> anyhow::Result<()> {
        let loaded = self.store.load_pending()?;
        let now = now_ms();
        let grace = ms(config::RESTART_GRACE);
        let (mut implausible, mut unwatched, mut rebased) = (0_usize, 0_usize, 0_usize);
        let clock_went_back = now < self.last_sync_at.saturating_sub(HOUR_MS);
        let far = now.saturating_add(ms(config::MAX_TIMEOUT)).saturating_add(DAY_MS);
        for mut p in loaded {
            if !self.is_watched(&p.room) {
                unwatched += 1;
                continue;
            }
            if only.is_some_and(|rooms| !rooms.contains(&p.room)) {
                continue;
            }
            // Past `far` the deadline was set while the clock was ahead and would never fire; the
            // row's other times come from the same jump. If the clock went back instead, the
            // deadline may be right: the row is skipped and kept (unloaded until a restart).
            if p.deadline > far && !clock_went_back {
                p.deadline = now.saturating_add(grace);
                p.joined_at = p.joined_at.min(now);
                p.left_at = p.left_at.map(|t| t.min(now));
                p.extra.notified_at = p.extra.notified_at.min(now);
                p.extra.grace_given = true;
                self.store.upsert_pending(&p)?;
                rebased += 1;
            }
            if !plausible_times(&p, now, far) {
                // Kept on disk: the clock may have gone back and come right again later.
                implausible += 1;
                continue;
            }
            if p.left_at.is_none() {
                self.room_mut(&p.room).joined.insert(p.user.clone());
            }
            // The user may have answered while nobody was watching (the bot was down, or the
            // room was out of the config): check history before a kick.
            let live = p.left_at.is_none();
            let overdue = p.deadline < now && live;
            let mut dirty = false;
            if (overdue || (only.is_some() && live)) && !p.needs_verify {
                p.needs_verify = true;
                dirty = true;
                self.scan_check = true;
            }
            // A deadline that passed while we were down gets the restart grace, once.
            if overdue && !p.extra.grace_given {
                p.deadline = now.saturating_add(grace);
                p.extra.grace_given = true;
                dirty = true;
            }
            if dirty {
                self.store.upsert_pending(&p)?;
            }
            let requeue = p.left_at.is_none()
                && !p.extra.overflow
                && self.policy(&p.room).notify
                && p.challenge_event_id.is_none()
                && p.extra.notified_at == 0
                && p.extra.challenge_retries < MAX_CHALLENGE_RETRIES;
            let key = (p.room.clone(), p.user.clone());
            self.insert(p);
            if requeue {
                self.queue_challenge(&key);
            }
        }
        if implausible > 0 {
            tracing::warn!(rows = implausible, "skipping pending rows with impossible times; is the clock right?");
        }
        if rebased > 0 {
            tracing::warn!(rows = rebased, "re-based deadlines set while the clock was ahead; is the clock right?");
        }
        if unwatched > 0 && only.is_none() {
            tracing::warn!(rows = unwatched, "keeping pending rows of rooms that are not in the config");
        }
        Ok(())
    }

    /// The saved users of rooms that are watched again (a typo fixed, a room watched
    /// again). A failure stops the engine like a failed write.
    fn load_added_rows(&mut self, added: &[OwnedRoomId]) {
        if let Err(e) = self.load_rows(Some(added)) {
            let permanent =
                e.downcast_ref::<crate::store::StoreError>().is_some_and(crate::store::StoreError::is_permanent);
            self.fail(&format!("{e:#}"), permanent);
        }
    }

    /// Start watching one room with `conf` (the config already lists it): its saved users
    /// come back, joins in the state block the next sync brings are not challenged, and
    /// the bot joins it through `via` unless it is in already.
    async fn add_room(&mut self, room: &RoomId, conf: RoomConf, via: Vec<OwnedServerName>) {
        self.room_mut(room).conf = Some(conf);
        self.load_added_rows(&[room.to_owned()]);
        let st = self.room_mut(room);
        if st.seen != Seen::Synced {
            st.seen = Seen::Awaiting;
        }
        self.check_room(room, via).await;
    }

    /// Resume the raid episodes that were running, so a restart does not alert again.
    fn resume_raids(&mut self) {
        let raided: HashSet<OwnedRoomId> = self
            .entries
            .values()
            .filter(|e| e.p.extra.overflow && e.p.left_at.is_none())
            .map(|e| e.p.room.clone())
            .collect();
        for room in raided {
            if self.rooms.get(&room).map_or(0, |r| r.live) > self.cfg.bot.max_pending_per_room / 2 {
                self.room_mut(&room).overflowing = true;
            }
        }
    }

    fn load_toggles(&mut self) -> anyhow::Result<()> {
        // A read error fails the start; an unreadable value is dropped with a warning.
        if let Some(text) = self.store.meta(META_TOGGLES)? {
            match serde_json::from_str(&text) {
                Ok(t) => {
                    // Saved while the clock was ahead: no reversal waits past the longest time. A
                    // negative time (corrupt row) would overflow `at - now` and abort.
                    let latest = now_ms().saturating_add(ms(config::MAX_TOGGLE_FOR));
                    self.toggles = t;
                    for t in self.toggles.values_mut() {
                        t.at = t.at.clamp(0, latest);
                    }
                }
                Err(e) => {
                    let detail = format!("stored timed enable/disable is unreadable ({e}); it will not run");
                    tracing::warn!(error = %e, "stored toggles are unreadable");
                    self.audit_record(Level::Warn, "database error", None, None, &detail);
                }
            }
        }
        Ok(())
    }

    /// Save `toggles`; `None` when the write failed.
    fn save_toggles(&mut self) -> Option<()> {
        let text = serde_json::to_string(&self.toggles).unwrap_or_default();
        self.try_write(|s| s.set_meta(META_TOGGLES, &text))
    }

    /// Run the timed `enable`/`disable` reversals that are due. An unwatched room gets the
    /// value stored, so it returns in the right state. A database read error retries in a
    /// minute; a failed write rolls the batch back, so it runs again.
    fn run_toggles(&mut self, now: i64) {
        let due: Vec<(OwnedRoomId, Toggle)> =
            self.toggles.iter().filter(|(_, t)| t.at <= now).map(|(r, t)| (r.clone(), *t)).collect();
        if due.is_empty() {
            return;
        }
        for (room, t) in due {
            let action = if t.enabled { "enabled" } else { "disabled" };
            let result = if self.is_watched(&room) {
                self.set_enabled(&room, t.enabled, true)
            } else {
                self.store_enabled(&room, t.enabled)
            };
            if self.fatal.is_some() {
                return;
            }
            match result {
                Err(e) if e == DB_FAILED => {
                    self.toggles.insert(room, Toggle { at: now + 60_000, ..t });
                    continue;
                }
                // Any other failure: reported once, not retried.
                Err(e) => {
                    let detail = format!("the timed change to {action} failed: {e}");
                    self.audit_record(Level::Warn, "setting error", Some(&room), None, &detail);
                }
                Ok(()) => self.audit_record(Level::Info, action, Some(&room), None, "the set time ended"),
            }
            self.toggles.remove(&room);
        }
        self.save_toggles();
    }

    fn load_recent_commands(&mut self) -> anyhow::Result<()> {
        // A read error fails the start; a row that no longer parses is skipped.
        if let Some(text) = self.store.meta("recent_commands")? {
            match serde_json::from_str(&text) {
                Ok(ids) => self.recent_commands = ids,
                Err(e) => {
                    tracing::warn!(error = %e, "stored recent_commands are unreadable; a replay may repeat commands");
                    let detail = format!("stored recent_commands are unreadable ({e}); a replay may repeat commands");
                    self.audit_record(Level::Warn, "database error", None, None, &detail);
                }
            }
        }
        Ok(())
    }

    pub fn next_deadline(&self) -> Arc<AtomicI64> {
        self.next_deadline.clone()
    }

    pub fn sync_health(&self) -> Arc<SyncHealth> {
        self.sync_health.clone()
    }

    #[cfg(test)]
    pub fn sync_token(&self) -> Option<String> {
        self.store.meta("sync_token").ok().flatten()
    }

    pub fn record_db_err(&mut self, e: &crate::store::StoreError) {
        self.db_errors += 1;
        self.last_db_error = Some(e.to_string());
        tracing::error!(error = %e, "database error");
    }

    /// A read whose failure may fall back to the default.
    fn db<T: Default>(&mut self, r: Result<T, crate::store::StoreError>) -> T {
        r.unwrap_or_else(|e| {
            self.record_db_err(&e);
            self.check_tx(&e);
            T::default()
        })
    }

    /// An error can make SQLite end the batch's transaction by itself. Writes after that
    /// would autocommit, the sync token among them, so the engine stops.
    fn check_tx(&mut self, cause: &crate::store::StoreError) {
        if self.in_batch && !self.store.in_tx() {
            self.fail("SQLite rolled the transaction back", cause.is_permanent());
        }
    }

    /// Run a write. After a failure nothing more is written, so the batch's transaction
    /// stays whole; `None` means this write failed or an earlier one did.
    fn try_write<T>(&mut self, f: impl FnOnce(&Store) -> Result<T, crate::store::StoreError>) -> Option<T> {
        if self.in_batch && !self.store.in_tx() {
            self.fail("SQLite rolled the transaction back", false);
        }
        if self.fatal.is_some() {
            return None;
        }
        match f(&self.store) {
            Ok(v) => Some(v),
            Err(e) => {
                self.fail(&e.to_string(), e.is_permanent());
                self.record_db_err(&e);
                None
            }
        }
    }

    fn write(&mut self, f: impl FnOnce(&Store) -> Result<(), crate::store::StoreError>) {
        self.try_write(f);
    }

    /// Stop the engine on a database failure: the batch rolls back, and the restart
    /// replays from the last saved sync token.
    fn fail(&mut self, why: &str, permanent: bool) {
        if self.fatal.is_none() {
            let detail = format!("{why}; stopping, the restart replays from the last saved sync token");
            self.audit_now(Level::Error, "database error", &detail);
            self.fatal = Some(DbFailure { why: why.to_owned(), permanent });
        }
    }

    fn check_fatal(&self) -> anyhow::Result<()> {
        match &self.fatal {
            Some(f) => Err(anyhow::Error::new(f.clone())),
            None => Ok(()),
        }
    }

    fn db_or_true(&mut self, r: Result<bool, crate::store::StoreError>) -> (bool, bool) {
        match r {
            Ok(v) => (v, false),
            Err(e) => {
                self.record_db_err(&e);
                self.check_tx(&e);
                (true, true)
            }
        }
    }

    /// The state of a room, created if it has none. Past `MAX_ROOM_STATES`, the rooms that
    /// are neither watched nor admin rooms (cache only) are forgotten first.
    fn room_mut(&mut self, room: &RoomId) -> &mut RoomState {
        if self.rooms.len() >= MAX_ROOM_STATES && !self.rooms.contains_key(room) {
            let cfg = &self.cfg;
            self.rooms.retain(|r, st| st.conf.is_some() || cfg.bot.is_admin_room(r));
        }
        self.rooms.entry(room.to_owned()).or_default()
    }

    fn is_watched(&self, room: &RoomId) -> bool {
        self.rooms.get(room).is_some_and(|r| r.conf.is_some())
    }

    fn watched_rooms(&self) -> Vec<&OwnedRoomId> {
        let mut rooms: Vec<&OwnedRoomId> =
            self.rooms.iter().filter(|(_, st)| st.conf.is_some()).map(|(room, _)| room).collect();
        rooms.sort();
        rooms
    }

    /// The entries of one room, tombstones included.
    fn entries_in<'a>(&'a self, room: &'a RoomId) -> impl Iterator<Item = (&'a Key, &'a Entry)> {
        self.entries.iter().filter(move |(k, _)| k.0 == room)
    }

    /// Users waiting to pass: tombstones left out. `None` counts every room.
    fn pending_count(&self, room: Option<&RoomId>) -> usize {
        self.entries.values().filter(|e| room.is_none_or(|r| e.p.room == r) && e.p.left_at.is_none()).count()
    }

    fn policy(&self, room: &RoomId) -> Policy {
        match self.rooms.get(room).and_then(|r| r.conf.as_ref()) {
            Some(conf) => conf.policy.clone(),
            None => self.cfg.policy_for(room, None),
        }
    }

    /// The overrides `set` stored for a room.
    fn overrides_of(&self, room: &RoomId) -> PolicyLayer {
        self.rooms.get(room).and_then(|r| r.conf.as_ref()).and_then(|c| c.overrides.clone()).unwrap_or_default()
    }

    /// Whether the bot may redact in a room. Powers not yet read count as no.
    fn can_redact(&self, room: &RoomId) -> bool {
        match self.rooms.get(room).and_then(|r| r.powers) {
            Some(p) => p.redact,
            None => self.actions.client().is_none(),
        }
    }

    fn label<'a>(&'a self, room: &RoomId) -> Option<&'a str> {
        self.rooms.get(room)?.label.as_deref()
    }

    /// Look the name up (a local read) until the room has one.
    fn refresh_room_label(&mut self, room: &RoomId) {
        if self.label(room).is_none()
            && let Some(label) = self.actions.room_label(room)
        {
            // Anyone can name a room that invites the bot: one line, 80 bytes.
            self.room_mut(room).label = Some(report::one_line(&label, 80));
        }
    }

    /// Record an action. Its log-room line waits for the commit of the open transaction, so
    /// a batch that is undone and replayed does not post it twice.
    fn audit_record(&mut self, level: Level, action: &str, room: Option<&RoomId>, user: Option<&UserId>, detail: &str) {
        let line = self.audit.log(level, action, room.map(|r| (r, self.label(r))), user, detail);
        if let Some(line) = line {
            self.send(Outgoing::Audit(line));
        }
    }

    /// Record an action and post it at once: for what a rolled-back batch must still report.
    fn audit_now(&self, level: Level, action: &str, detail: &str) {
        self.audit.record_with_label(level, action, None, None, detail);
    }

    pub async fn drain_results(&mut self, actions: &Actions) {
        loop {
            actions.drain().await;
            let mut processed = 0;
            while let Ok(res) = self.results.try_recv() {
                self.on_result(res);
                processed += 1;
            }
            if processed == 0 {
                break;
            }
        }
        self.audit.flush().await;
        actions.drain().await;
    }

    /// Count joined (live) entries only, so tombstones of users who left cannot fill the
    /// raid cap.
    fn count(&mut self, room: &RoomId, up: bool) {
        let st = self.room_mut(room);
        st.live = if up { st.live.saturating_add(1) } else { st.live.saturating_sub(1) };
        if !up {
            self.end_raid_if_drained(room);
        }
    }

    /// An overflow episode ends once the room is down to half the cap.
    fn end_raid_if_drained(&mut self, room: &RoomId) {
        let half = self.cfg.bot.max_pending_per_room / 2;
        let st = self.room_mut(room);
        let c = st.live;
        if c <= half && std::mem::take(&mut st.overflowing) {
            self.audit_record(Level::Info, "raid over", Some(room), None, &format!("{c} pending; challenges resume"));
        }
    }

    /// After the cap changed: end the raid episodes the new cap puts under half.
    fn end_drained_raids(&mut self) {
        let raided: Vec<OwnedRoomId> =
            self.rooms.iter().filter(|(_, st)| st.overflowing).map(|(r, _)| r.clone()).collect();
        for room in raided {
            self.end_raid_if_drained(&room);
        }
    }

    fn insert(&mut self, p: Pending) {
        let key = (p.room.clone(), p.user.clone());
        self.schedule.insert((p.deadline, key.clone()));
        let left_at = p.left_at;
        if left_at.is_none() {
            self.count(&p.room, true);
        }
        if let Some(c) = &p.challenge_event_id {
            *self.challenge_refs.entry(c.clone()).or_default() += 1;
        }
        self.entries.insert(
            key.clone(),
            Entry {
                p,
                phase: Phase::Idle,
                scan_failures: 0,
                utd_failures: 0,
                cancel: Arc::default(),
                attempt: 0,
                limited_since: 0,
                banning: false,
                room_scanned: None,
                verify_seq: 0,
            },
        );
        if let Some(at) = left_at {
            self.add_tomb(&key, at);
        }
    }

    fn remove(&mut self, key: &Key) -> Option<Entry> {
        self.detach(key, false)
    }

    /// Take an entry out of memory, and its row off disk unless `keep_row`.
    fn detach(&mut self, key: &Key, keep_row: bool) -> Option<Entry> {
        let e = self.entries.remove(key)?;
        self.schedule.remove(&(e.p.deadline, key.clone()));
        match e.p.left_at {
            None => self.count(&key.0, false),
            Some(at) => self.del_tomb(key, at),
        }
        if let Some(c) = &e.p.challenge_event_id {
            self.unref_challenge(c);
        }
        // Stop a removal that is still waiting for a permit.
        e.cancel.store(true, Ordering::SeqCst);
        if !keep_row {
            self.write(|s| s.delete_pending(&key.0, &key.1));
        }
        Some(e)
    }

    fn mark_left(&mut self, key: &Key, at: i64) {
        let Some(e) = self.entries.get_mut(key) else { return };
        if e.p.left_at.is_some() {
            return;
        }
        e.p.left_at = Some(at);
        self.count(&key.0, false);
        self.save(key);
        self.add_tomb(key, at);
    }

    /// Record a tombstone, dropping the oldest idle ones in the room past the cap.
    /// Losing one only gives that user's rejoin a fresh clock. Tombstones with a
    /// request in flight or a moderator's ban waiting are kept, and ones whose removal
    /// was sent go last; a landed one finishes as a kick.
    fn add_tomb(&mut self, key: &Key, at: i64) {
        let cap = self.cfg.bot.max_pending_per_room;
        let set = &mut self.rooms.entry(key.0.clone()).or_default().tombs;
        set.insert((at, key.1.clone()));
        let excess = set.len().saturating_sub(cap);
        if excess == 0 {
            return;
        }
        let entries = &self.entries;
        let pick = |sent: bool| {
            set.iter()
                .map(|(t, u)| (*t, (key.0.clone(), u.clone())))
                .filter(move |(_, k)| {
                    entries.get(k).map_or(!sent, |e| {
                        e.phase == Phase::Idle
                            && !e.p.extra.force_ban
                            && (e.p.extra.removal != RemoveState::Idle) == sent
                    })
                })
                .take(excess)
        };
        let evict: Vec<(i64, Key)> = pick(false).chain(pick(true)).take(excess).collect();
        for (t, k) in evict {
            self.del_tomb(&k, t);
            self.finish_removed_or_dropped(&k, "tombstone cap");
        }
    }

    fn del_tomb(&mut self, key: &Key, at: i64) {
        if let Some(st) = self.rooms.get_mut(&key.0) {
            st.tombs.remove(&(at, key.1.clone()));
        }
    }

    /// Move an entry to a new deadline and make it schedulable again. Work in
    /// flight for it is cancelled; a late result is dropped by the phase check.
    fn reschedule(&mut self, key: &Key, deadline: i64) {
        let Some(e) = self.entries.get_mut(key) else { return };
        self.schedule.remove(&(e.p.deadline, key.clone()));
        if e.phase == Phase::Removing {
            e.cancel.store(true, Ordering::SeqCst);
            e.cancel = Arc::default();
        }
        // A rejoin passes the same deadline again: it must not earn the restart grace anew.
        if e.p.deadline != deadline {
            e.p.extra.grace_given = false;
        }
        e.p.deadline = deadline;
        e.phase = Phase::Idle;
        self.schedule.insert((deadline, key.clone()));
        let p = e.p.clone();
        self.write(|s| s.upsert_pending(&p));
    }

    fn dry_rooms(&self) -> Vec<OwnedRoomId> {
        self.watched_rooms().into_iter().filter(|r| self.cfg.dry(&self.policy(r))).cloned().collect()
    }

    /// A room left dry run, which posted no notices: its joiners who never saw one get a full
    /// timeout again and, where the room notifies, a notice. A joiner kicked at the old
    /// deadline would have been removed unwarned.
    fn leave_dry_run(&mut self, room: &RoomId) {
        let policy = self.policy(room);
        let deadline = now_ms().saturating_add(ms(policy.timeout));
        let keys: Vec<Key> = self
            .entries_in(room)
            .filter(|(_, e)| {
                let x = &e.p.extra;
                e.p.left_at.is_none()
                    && !x.overflow
                    && e.p.challenge_event_id.is_none()
                    && (x.fail_reason.is_none()
                        || (e.phase == Phase::Verifying
                            && x.fail_reason.as_deref().is_some_and(|r| r.starts_with(TIMED_OUT))))
            })
            .map(|(k, _)| k.clone())
            .collect();
        for key in keys {
            if let Some(e) = self.entries.get_mut(&key) {
                e.phase = Phase::Idle;
                e.p.extra.fail_reason = None;
                e.p.extra.challenge_retries = 0;
            }
            self.reschedule(&key, deadline);
            if policy.enabled && policy.notify {
                self.queue_challenge(&key);
            }
        }
    }

    /// Re-arm the rooms of `was_dry` (from `dry_rooms` before a change) that left dry run.
    fn leave_dry_rooms(&mut self, was_dry: Vec<OwnedRoomId>) {
        for room in was_dry {
            if self.is_watched(&room) && !self.cfg.dry(&self.policy(&room)) {
                self.leave_dry_run(&room);
            }
        }
    }

    /// `--dry-run` was given: dry run stays on whatever the file or a command says.
    pub fn set_cli_dry_run(&mut self, on: bool) {
        self.cli_dry_run = on;
        if on && !self.cfg.bot.dry_run {
            let mut cfg = (*self.cfg).clone();
            cfg.bot.dry_run = true;
            self.cfg = Arc::new(cfg);
        }
    }

    /// Replace a watched room's settings. A room that leaves dry run is re-armed.
    fn set_conf(&mut self, room: &RoomId, conf: RoomConf) {
        let was_dry = self.cfg.dry(&self.policy(room));
        let Some(slot) = self.rooms.get_mut(room).and_then(|r| r.conf.as_mut()) else { return };
        *slot = conf;
        if was_dry && !self.cfg.dry(&self.policy(room)) {
            self.leave_dry_run(room);
        }
        self.refresh_missing(room);
    }

    /// Recompute what the bot lacks after a policy change, from the powers last seen. A newly
    /// needed power is reported; one no longer needed is dropped from the list quietly.
    fn refresh_missing(&mut self, room: &RoomId) {
        let Some(powers) = self.rooms.get(room).and_then(|r| r.powers) else { return };
        let missing = powers.missing(&self.policy(room));
        let before = std::mem::replace(&mut self.room_mut(room).missing, missing.clone());
        if missing.iter().any(|m| !before.contains(m)) {
            self.audit_record(Level::Error, "missing power", Some(room), None, &missing_detail(&missing));
        }
    }

    fn save(&mut self, key: &Key) {
        if let Some(e) = self.entries.get(key) {
            let p = e.p.clone();
            self.write(|s| s.upsert_pending(&p));
        }
    }

    pub async fn reload_from_disk(&mut self) -> Result<(), String> {
        let Some(path) = &self.config_path else {
            return Err("no config path configured".to_owned());
        };
        let new_cfg = Config::load(path).map_err(|e| format!("failed to load config from {}: {e}", path.display()))?;
        new_cfg.log_warnings();
        self.reload_config(new_cfg).await
    }

    pub async fn reload_config(&mut self, new_cfg: Config) -> Result<(), String> {
        if new_cfg.matrix.homeserver != self.cfg.matrix.homeserver
            || new_cfg.matrix.user_id != self.cfg.matrix.user_id
            || new_cfg.state_dir() != self.cfg.state_dir()
        {
            tracing::error!("cannot reload config: immutable identity fields (homeserver, user_id, state_dir) changed");
            return Err("immutable identity fields changed".to_owned());
        }
        // `--dry-run` is not in the file, so a reload keeps it on.
        let Effective { cfg, shadowed, bot: bot_overrides, masked } =
            with_watched(&new_cfg, &self.store, self.cli_dry_run).map_err(|e| format!("database error: {e}"))?;
        let LoadedConfs { mut confs, invalid: invalid_overrides } =
            load_confs(&cfg, &self.store).map_err(|e| format!("database error: {e}"))?;
        // One transaction: dropping rooms is one commit, and a failed write undoes all of it.
        self.begin_tx();
        let voice_before = self.rooms_giving_voice();
        for room in &shadowed {
            self.try_write(|s| s.remove_watched(room));
        }
        // Entries of a room that is no longer watched finish under the policy it had.
        let gone: HashSet<OwnedRoomId> = self
            .watched_rooms()
            .into_iter()
            .filter(|r| !confs.contains_key(*r))
            .cloned()
            .chain(self.entries.keys().map(|k| k.0.clone()).filter(|r| !confs.contains_key(r)))
            .collect();
        for room in &gone {
            self.drop_room(room);
        }
        let added: Vec<OwnedRoomId> = confs.keys().filter(|r| !self.is_watched(r)).cloned().collect();
        let was_dry = self.dry_rooms();
        // An edit of `enabled` in the file is the operator's latest word: it ends a timed toggle.
        let file_enabled =
            |c: &Config, room: &RoomId| (c.room(room).and_then(|r| r.policy.enabled), c.policy_for(room, None).enabled);
        let edited: Vec<OwnedRoomId> =
            self.toggles.keys().filter(|r| file_enabled(&self.cfg, r) != file_enabled(&cfg, r)).cloned().collect();
        let old_cfg = std::mem::replace(&mut self.cfg, Arc::new(cfg));
        for room in &edited {
            // The toggle's stored `enabled` goes too, so the file's value applies; `confs`
            // was read before and holds the old layer.
            let Ok(layer) = self.clear_stored_enabled(room) else { continue };
            if self.cancel_toggle(room).is_ok() {
                if let Some(conf) = confs.get_mut(room) {
                    *conf = room_conf(&self.cfg, room, layer);
                }
                self.audit_record(
                    Level::Info,
                    "toggle cancelled",
                    Some(room),
                    None,
                    "enabled changed in the config file",
                );
            }
        }
        self.bot_overrides = bot_overrides;
        self.file_bot = new_cfg.bot.clone();
        for (room, conf) in confs {
            // Only when this reload changed a file value that a stored setting overrides
            // with a different one.
            let file_only = self.cfg.policy_for(&room, None);
            if let Some(o) = &conf.overrides
                && conf.policy.hides_change(&old_cfg.policy_for(&room, None), &file_only, o)
            {
                self.audit_record(
                    Level::Warn,
                    "setting overridden",
                    Some(&room),
                    None,
                    "stored command settings override values from the config file",
                );
            }
            self.room_mut(&room).conf = Some(conf);
            self.refresh_missing(&room);
        }
        for (room, err) in invalid_overrides {
            self.audit_record(
                Level::Warn,
                "overrides ignored",
                Some(&room),
                None,
                &format!("stored overrides are invalid with this config ({err}); ignoring them"),
            );
        }
        for st in self.rooms.values_mut() {
            st.power_cache = None;
        }
        self.leave_dry_rooms(was_dry);
        self.end_drained_raids();
        for m in &masked {
            self.audit_record(Level::Warn, "setting overridden", None, None, m);
        }
        self.load_added_rows(&added);
        self.audit.set_room(self.cfg.bot.log_room.clone());
        if let Some(warning) = self.voice_lost(&voice_before) {
            self.audit_record(Level::Warn, "mute", None, None, &warning);
        }

        for room in added {
            let st = self.room_mut(&room);
            if st.seen != Seen::Synced {
                st.seen = Seen::Awaiting;
            }
            self.seed_joined_members(&room).await;
            self.ping_watchdog();
        }
        self.check_rooms().await;
        self.end_batch_tx();
        self.check_fatal().map_err(|e| e.to_string())?;
        self.audit_record(Level::Info, "config reloaded", None, None, "");
        Ok(())
    }

    /// Runs until shutdown. A database write failure ends it with an error.
    pub async fn run(
        &mut self,
        mut sync_rx: mpsc::Receiver<Synced>,
        mut shutdown: watch::Receiver<bool>,
        mut reload_rx: mpsc::Receiver<()>,
    ) -> anyhow::Result<()> {
        loop {
            let sleep = self.next_wake();
            tokio::select! {
                // Shutdown first, then queued batches before anything that runs timers.
                biased;
                _ = shutdown.changed() => break,
                batch = sync_rx.recv() => match batch {
                    Some(s) => self.on_batches(s, &mut sync_rx).await,
                    None => break,
                },
                Some(res) = self.results.recv() => self.on_result(res),
                Some(()) = reload_rx.recv() => {
                    if let Err(e) = self.reload_from_disk().await {
                        tracing::error!(error = %e, "config reload failed");
                        self.audit_record(Level::Error, "config reload failed", None, None, &e);
                    }
                }
                () = tokio::time::sleep(sleep) => {}
            }
            self.check_fatal()?;
            self.tick(now_ms());
            self.check_fatal()?;
            self.report_db_errors();
            self.report_sync(self.sync_health.failing_for());
            let next = self.schedule.first().map_or(i64::MAX, |(d, _)| *d);
            self.next_deadline.store(next, Ordering::Relaxed);
            // The loop wakes at least every MAX_SLEEP, so this proves it is alive.
            self.ping_watchdog();
        }
        tracing::info!(pending = self.entries.len(), "engine stopped; pending state is saved");
        Ok(())
    }

    /// Tell systemd the engine is alive, at most every `WATCHDOG_EVERY`, and only while
    /// sync is delivering. Cheap enough to call between events of a long batch.
    fn ping_watchdog(&mut self) {
        if self.last_ping.elapsed() >= WATCHDOG_EVERY {
            self.last_ping = Instant::now();
            let health = &self.sync_health;
            if watchdog_ok(self.last_batch.elapsed(), health.failing_for().is_some(), health.attempt_age()) {
                crate::sdnotify::notify("WATCHDOG=1");
            }
        }
    }

    /// Handle `first` and the queued batches behind it (up to `MAX_BATCHES_PER_TURN`)
    /// before any deadline fires: a queued batch may hold the answer.
    async fn on_batches(&mut self, first: Synced, sync_rx: &mut mpsc::Receiver<Synced>) {
        let mut next = Some(first);
        for _ in 0..MAX_BATCHES_PER_TURN {
            if self.fatal.is_some() {
                break;
            }
            let Some(s) = next.take().or_else(|| sync_rx.try_recv().ok()) else { break };
            self.on_batch(s).await;
            while let Ok(res) = self.results.try_recv() {
                self.on_result(res);
            }
        }
    }

    /// How long joiners queue for one challenge notice.
    #[cfg_attr(not(test), expect(clippy::unused_self, reason = "only tests change the window"))]
    fn batch_window(&self) -> Duration {
        #[cfg(test)]
        if let Some(w) = self.test.batch_window {
            return w;
        }
        config::CHALLENGE_BATCH_WINDOW
    }

    fn next_wake(&self) -> Duration {
        let now = now_ms();
        let mut wake = MAX_SLEEP;
        // A due deadline waits for the next sync (which wakes the loop itself).
        if let Some((d, _)) = self.schedule.first()
            && *d > now
        {
            let until = u64::try_from(*d - now).unwrap_or(0);
            wake = wake.min(Duration::from_millis(until));
        }
        let window = self.batch_window();
        for st in self.rooms.values() {
            for since in st
                .queue
                .iter()
                .map(|q| q.since)
                .chain(st.welcome.iter().map(|q| q.since))
                .chain(st.cross_welcome.iter().map(|q| q.since))
            {
                wake = wake.min((since + window).saturating_duration_since(Instant::now()));
            }
        }
        for t in self.toggles.values() {
            wake = wake.min(Duration::from_millis(u64::try_from(t.at - now).unwrap_or(0)));
        }
        for t in self.rooms.values().filter_map(|st| st.voice.retry_at) {
            wake = wake.min(t.saturating_duration_since(Instant::now()));
        }
        if let Some(t) = self.scan_due {
            wake = wake.min(t.saturating_duration_since(Instant::now()));
        }
        wake.min(self.next_maintenance.saturating_duration_since(Instant::now()))
    }

    /// Log it once when sync has failed for `SYNC_ALERT_AFTER`. The log room is on the
    /// homeserver that is failing, so the log-room line waits for the recovery and says how
    /// long it lasted. `failing_for` is `None` while sync works.
    fn report_sync(&mut self, failing_for: Option<Duration>) {
        match failing_for {
            Some(d) => {
                self.sync_failed_for = d;
                if d >= SYNC_ALERT_AFTER && !self.sync_alerted {
                    self.sync_alerted = true;
                    tracing::warn!(minutes = d.as_secs() / 60, "sync keeps failing; check the homeserver");
                }
            }
            None if self.sync_alerted => {
                self.sync_alerted = false;
                let detail = format!("sync failed for {} min", self.sync_failed_for.as_secs() / 60);
                self.audit_record(Level::Info, "sync recovered", None, None, &detail);
            }
            None => {}
        }
    }

    /// Tell the log room about new database read errors: the bot keeps working with the
    /// defaults, so an operator must look.
    fn report_db_errors(&mut self) {
        let errors = self.db_errors;
        if errors <= self.db_errors_reported || self.db_reported_at.is_some_and(|t| t.elapsed() < DB_REPORT_EVERY) {
            return;
        }
        let new = errors - self.db_errors_reported;
        self.db_errors_reported = errors;
        self.db_reported_at = Some(Instant::now());
        let last = self.last_db_error.as_deref().unwrap_or("");
        self.audit_record(
            Level::Error,
            "database error",
            None,
            None,
            &format!("{new} new ({errors} since start), latest: {last}; check the state directory"),
        );
    }

    fn tick(&mut self, now: i64) {
        if self.fatal.is_some() {
            return;
        }
        self.begin_tx();
        self.run_timers(now);
        self.end_batch_tx();
    }

    fn run_timers(&mut self, now: i64) {
        // Room scans start first.
        self.start_room_scans();
        let limit = now.min(self.synced_until);
        let mut due = Vec::new();
        while let Some((d, key)) = self.schedule.first().cloned() {
            if d > limit {
                break;
            }
            self.schedule.pop_first();
            due.push(key);
        }
        for key in due {
            if self.fatal.is_some() {
                return;
            }
            self.fire(&key, now);
        }
        if self.fatal.is_some() {
            return;
        }
        self.flush_challenges();
        self.flush_voice();
        self.fix_nicks();
        self.run_toggles(now);
        self.daily_summary(now);
        if Instant::now() >= self.next_maintenance {
            self.next_maintenance = Instant::now() + MAINTENANCE_EVERY;
            let cfg = &self.cfg;
            self.rooms.retain(|r, st| st.conf.is_some() || cfg.bot.is_admin_room(r));
            for st in self.rooms.values_mut() {
                st.power_cache = None;
                if st.conf.is_none() {
                    st.label = None;
                }
            }
            self.prune_stored(now);
            self.prune_buckets(Instant::now());
        }
    }

    /// Post the daily summary when it is due. The next time is saved in the same transaction
    /// as the post, so a restart neither repeats nor skips it; after downtime or a clock jump
    /// one summary goes out and the schedule continues from now.
    fn daily_summary(&mut self, now: i64) {
        let Some(at) = self.cfg.bot.daily_summary_ms() else { return };
        let saved = match self.summary_next {
            Some(n) => Some(n),
            None => match self.store.meta("summary_next_at") {
                Ok(v) => v.and_then(|s| s.parse::<i64>().ok()),
                Err(e) => {
                    self.record_db_err(&e);
                    self.check_tx(&e);
                    return;
                }
            },
        };
        let upcoming = next_time_of_day(now, at);
        // Another time of day (the setting changed), or past the next one (the clock went
        // back): start from the next configured time.
        let valid = saved.filter(|n| n.rem_euclid(DAY_MS) == at && *n <= upcoming);
        if let Some(n) = valid.filter(|n| *n > now) {
            self.summary_next = Some(n);
            return;
        }
        let due = valid.is_some();
        let text = upcoming.to_string();
        if self.try_write(|s| s.set_meta("summary_next_at", &text)).is_none() {
            return;
        }
        self.summary_next = Some(upcoming);
        if due {
            self.post_summary(now);
        }
    }

    fn post_summary(&mut self, now: i64) {
        let text = self.summary_text(now);
        tracing::info!(target: "audit", action = "daily summary", detail = %text);
        if let Some(log) = self.cfg.bot.log_room.clone() {
            let reply = Reply::preformatted(text);
            self.notice(log, reply.plain, reply.html);
        }
    }

    /// Save the next summary time for the current setting, so a changed time takes effect
    /// at once; `None` when the write failed.
    fn rebase_summary(&mut self, now: i64) -> Option<()> {
        let Some(at) = self.cfg.bot.daily_summary_ms() else {
            self.summary_next = None;
            return Some(());
        };
        let next = next_time_of_day(now, at);
        self.try_write(|s| s.set_meta("summary_next_at", &next.to_string()))?;
        self.summary_next = Some(next);
        Some(())
    }

    /// One line per watched room: the last 24 hours of `stats` and who is pending now.
    fn summary_text(&mut self, now: i64) -> String {
        let mut lines = vec!["daily summary, last 24 h".to_owned()];
        let rooms: Vec<OwnedRoomId> = self.watched_rooms().into_iter().cloned().collect();
        if rooms.is_empty() {
            lines.push("no rooms are watched".to_owned());
        }
        for room in rooms {
            let counts = self.db(self.store.stats_since(&room, now - DAY_MS));
            let dry = if self.cfg.dry(&self.policy(&room)) { " (dry run)" } else { "" };
            let who = format!("{}{dry}", self.room_display(&room));
            lines.push(report::format_stats_line(&who, self.pending_count(Some(&room)), &counts));
        }
        lines.join("\n")
    }

    /// Delete records past their retention, measured on a prune clock saved in meta
    /// `prune_clock`. It follows the wall clock but gains at most the monotonic time since the
    /// last run (a day at the first run after a start), so a clock that jumped ahead prunes at
    /// real-time speed. With none saved it is `now` held to `clock_anchor` + 1 day.
    fn prune_stored(&mut self, now: i64) {
        let step = self.last_prune.map_or(DAY_MS, |t| ms(t.elapsed()));
        self.last_prune = Some(Instant::now());
        let saved = match self.store.meta("prune_clock") {
            // Held at 0 or more: a corrupt negative value would overflow `clock - retention`.
            Ok(v) => v.and_then(|s| s.parse::<i64>().ok()).map(|s| s.max(0)),
            Err(e) => {
                self.record_db_err(&e);
                self.check_tx(&e);
                return;
            }
        };
        let clock = match saved {
            Some(s) => now.min(s.saturating_add(step)).max(s),
            None => now.min(self.clock_anchor.saturating_add(DAY_MS)),
        };
        let text = clock.to_string();
        if self.try_write(|s| s.set_meta("prune_clock", &text)).is_none() {
            return;
        }
        let pruned = self.try_write(|s| s.prune_kicks(clock - KICK_RETENTION_MS)).unwrap_or(0);
        if pruned > 0 {
            tracing::info!(pruned, "pruned old kick records");
        }
        let before = clock - ms(config::STATS_RETENTION);
        let pruned = self.try_write(|s| s.prune_stats(before)).unwrap_or(0);
        if pruned > 0 {
            tracing::info!(pruned, "pruned old stats records");
        }
        let before_day = clock.div_euclid(DAY_MS) - config::DAILY_STATS_RETENTION_DAYS;
        let pruned_daily = self.try_write(|s| s.prune_daily_stats(before_day)).unwrap_or(0);
        if pruned_daily > 0 {
            tracing::info!(pruned = pruned_daily, "pruned old daily stats records");
        }
        // Rows of rooms that are not watched wait for the room to come back, for a while.
        let watched: HashSet<String> = self.watched_rooms().iter().map(ToString::to_string).collect();
        let rows = self.try_write(|s| s.prune_unwatched_pending(before, |r| watched.contains(r)));
        if rows.unwrap_or(0) > 0 {
            tracing::info!(pruned = rows, "pruned old pending rows of rooms that are not watched");
        }
        let pruned = self.try_write(|s| s.prune_passed(clock - PASSED_RETENTION_MS)).unwrap_or(0);
        if pruned > 0 {
            tracing::info!(pruned, "pruned old passed records");
        }
    }

    /// Open the transaction that one batch, result or timer run writes in.
    fn begin_tx(&mut self) {
        self.in_batch = self.try_write(Store::begin).is_some();
    }

    async fn on_batch(&mut self, synced: Synced) {
        let Synced { batch, token, started_at } = synced;
        // One transaction per batch: its rows and its sync token land together.
        self.begin_tx();
        let initial = batch.initial;
        let saved_token = self.store.meta("sync_token");
        if initial && self.db(saved_token).is_some() {
            // Known limit: a fresh SDK store starts from the server's current state, so joins
            // made while the bot was down are never seen. Only pending users are re-checked.
            let detail = "the SDK store was empty at start, so joins made while the bot was down are not tracked";
            self.audit_record(Level::Warn, "fresh sync", None, None, detail);
        }
        if initial && !self.entries.is_empty() {
            // A fresh sync with saved pending users (the SDK store was reset):
            // their messages since the last sync are not in this batch.
            self.scan_check = true;
            let rooms: HashSet<OwnedRoomId> = self.entries.keys().map(|k| k.0.clone()).collect();
            for room in rooms {
                self.bump_gap(&room);
            }
            let keys: Vec<Key> = self.entries.keys().cloned().collect();
            for key in keys {
                if let Some(e) = self.entries.get_mut(&key) {
                    e.p.needs_verify = true;
                }
                self.save(&key);
            }
        }
        let seen_rooms: Vec<OwnedRoomId> = batch
            .events
            .iter()
            .filter_map(|ev| match ev {
                Ev::Member(m) => Some(m.room.clone()),
                Ev::Message(m) => Some(m.room.clone()),
                Ev::PowerLevels { room } | Ev::JoinRules { room } | Ev::Gap { room } | Ev::Tombstone { room, .. } => {
                    Some(room.clone())
                }
                Ev::Invited { .. } | Ev::BotLeft { .. } => None,
            })
            .collect();
        let mut left_rooms = HashSet::new();
        for ev in batch.events {
            if self.fatal.is_some() {
                break;
            }
            self.last_batch = Instant::now();
            self.ping_watchdog();
            match ev {
                Ev::Member(m) => self.on_member(m, initial).await,
                Ev::Message(m) => self.on_message(m, initial).await,
                Ev::PowerLevels { room } => self.on_power_levels(&room).await,
                Ev::JoinRules { room } => self.check_join_rule(&room),
                Ev::Gap { room } => self.on_gap(&room),
                Ev::Invited { room, inviter, direct } => self.on_invite(room, inviter.as_deref(), direct),
                Ev::BotLeft { room } => {
                    left_rooms.insert(room.clone());
                    self.on_bot_left(&room);
                }
                Ev::Tombstone { room, replacement } => self.on_tombstone(&room, replacement.as_deref()),
            }
        }
        for room in seen_rooms {
            if !left_rooms.contains(&room) && (self.is_watched(&room) || self.cfg.bot.is_admin_room(&room)) {
                self.room_mut(&room).seen = Seen::Synced;
            } else if let Some(st) = self.rooms.get_mut(&room).filter(|st| st.seen == Seen::Awaiting) {
                st.seen = Seen::Unseen;
            }
        }
        self.last_batch = Instant::now();
        self.last_sync_at = now_ms();
        self.synced_until = self.synced_until.max(started_at);
        // The token commits with the batch's rows, or not at all.
        let at = self.last_sync_at.to_string();
        self.write(|s| s.set_meta("sync_token", &token));
        self.write(|s| s.set_meta("last_sync_at", &at));
        self.end_batch_tx();
        if self.fatal.is_some() {
            return;
        }
        self.catching_up = false;
        if !self.checked_rooms {
            self.checked_rooms = true;
            self.begin_tx();
            self.check_rooms().await;
            self.end_batch_tx();
        }
    }

    /// Send now, or after the open transaction commits: a kill in between must not find
    /// a request sent whose state or command ID was rolled back.
    fn send(&mut self, o: Outgoing) {
        if self.in_batch {
            self.outbox.push(o);
        } else if self.fatal.is_none() {
            self.dispatch(o);
        }
    }

    fn notice(&mut self, room: OwnedRoomId, body: String, html: Option<String>) {
        self.send(Outgoing::Notice { room, body, html });
    }

    fn dispatch(&self, o: Outgoing) {
        match o {
            Outgoing::Remove { join, ban, counts, reason, cancel } => {
                self.actions.remove(join, ban, counts, reason, cancel);
            }
            Outgoing::Moderate { room, user, ban, reason, reply_room } => {
                self.actions.moderate(room, user, ban, reason, reply_room);
            }
            Outgoing::Notice { room, body, html } => self.actions.notice_html(room, body, html),
            Outgoing::Attachment { room, filename, content_type, data } => {
                self.actions.send_attachment(room, filename, content_type, data);
            }
            Outgoing::Verify { join, utd, scan } => self.actions.verify(join, utd, scan),
            Outgoing::ScanRoom { room, id, users } => self.actions.scan_room(room, id, users),
            Outgoing::Challenge { room, body, html, users, mention } => {
                self.actions.send_challenge(room, body, html, users, mention);
            }
            Outgoing::Welcome { room, body, html, users } => self.actions.welcome(room, body, html, users),
            Outgoing::Redact { room, ids, reason } => self.actions.redact(room, ids, reason),
            Outgoing::Invite { room, accept } => self.actions.answer_invite(room, accept),
            Outgoing::Join { room, via } => self.actions.join(room, via),
            Outgoing::SetNick { room, nick } => self.actions.set_nick(room, nick),
            Outgoing::GiveVoice { room, users } => self.actions.give_voice(room, users),
            Outgoing::SetMute { room, on, reply_room } => self.actions.set_mute(room, on, reply_room),
            Outgoing::Audit(line) => self.audit.post(line),
        }
    }

    /// Commit the open transaction, then send what waited for it. A failed write, a failed
    /// COMMIT or a rollback SQLite did by itself (disk full) undoes the batch and sends nothing.
    fn end_batch_tx(&mut self) {
        if std::mem::take(&mut self.in_batch) {
            if self.fatal.is_some() {
                self.store.rollback();
            } else if !self.store.in_tx() {
                self.fail("SQLite rolled the transaction back", false);
            } else if let Err(e) = self.store.commit() {
                self.fail(&e.to_string(), e.is_permanent());
                self.record_db_err(&e);
            }
        }
        let outbox = std::mem::take(&mut self.outbox);
        if self.fatal.is_none() {
            for o in outbox {
                self.dispatch(o);
            }
        }
    }

    fn record_kick(&mut self, room: &RoomId, user: &UserId, ts: i64) {
        self.write(|s| s.record_kick(room, user, ts));
    }

    fn record_passed(&mut self, room: &RoomId, user: &UserId, ts: i64) {
        self.write(|s| s.add_passed(room, user, ts));
    }

    async fn seed_joined_members(&mut self, room: &RoomId) {
        let Some(r) = self.actions.client().and_then(|c| c.get_room(room)) else { return };
        if r.state() != SdkRoomState::Joined {
            return;
        }
        let Ok(members) =
            tokio::time::timeout(ENGINE_OP_TIMEOUT, r.members_no_sync(matrix_sdk::RoomMemberships::JOIN)).await
        else {
            return;
        };
        let Ok(members) = members else { return };
        let set = &mut self.room_mut(room).joined;
        set.extend(members.iter().map(|m| m.user_id().to_owned()));
    }

    /// After the first sync: join configured rooms and report missing powers.
    async fn check_rooms(&mut self) {
        let mut rooms: Vec<OwnedRoomId> = self.watched_rooms().into_iter().cloned().collect();
        rooms.extend(self.cfg.bot.control_room.clone());
        rooms.extend(self.cfg.bot.log_room.clone());
        for room in rooms {
            self.check_room(&room, Vec::new()).await;
        }
    }

    /// Join a room the bot is not in (through `via`, if given); for a watched room it is
    /// in, read its members, powers and join rule.
    async fn check_room(&mut self, room: &RoomId, via: Vec<OwnedServerName>) {
        self.ping_watchdog();
        // A restart does not replay the tombstone, so the SDK's copy of it is read here.
        if self.is_watched(room) && self.is_tombstoned(room) {
            let replacement = self.replacement_of(room);
            self.on_tombstone(room, replacement.as_deref());
            return;
        }
        if self.is_watched(room) {
            // Not before the last sync: with the clock behind, the row would date the room's counts too early.
            let day = now_ms().max(self.clock_anchor).div_euclid(DAY_MS);
            self.write(|s| s.mark_watched(room, day));
        }
        let joined =
            self.actions.client().and_then(|c| c.get_room(room)).is_some_and(|r| r.state() == SdkRoomState::Joined);
        #[cfg(test)]
        let joined = joined || self.test.own_nicks.contains_key(room);
        if !joined {
            self.send(Outgoing::Join { room: room.to_owned(), via });
        } else if self.is_watched(room) {
            self.seed_joined_members(room).await;
            self.on_power_levels(room).await;
            self.check_join_rule(room);
            self.check_nick(room).await;
        }
    }

    /// Send the room's `nick` when the bot's name there differs. With no `nick`, a name the
    /// bot set earlier (meta `nick_applied.<room>`) goes back to the profile name, unless
    /// someone changed it since. A name the SDK does not know yet is left for the next check.
    async fn check_nick(&mut self, room: &RoomId) {
        let Some(want) = self.policy(room).nick else {
            let applied = self.db(self.store.meta(&nick_applied_key(room)));
            let Some(applied) = applied else { return };
            if self.own_nick(room).await.flatten().is_some_and(|have| have == applied) {
                self.send(Outgoing::SetNick { room: room.to_owned(), nick: None });
            }
            return;
        };
        if self.own_nick(room).await.is_some_and(|have| have.as_deref() != Some(want.as_str())) {
            self.send(Outgoing::SetNick { room: room.to_owned(), nick: Some(want) });
        }
    }

    /// The bot's display name in a room from the SDK store; the outer `None`: not known.
    async fn own_nick(&self, room: &RoomId) -> Option<Option<String>> {
        #[cfg(test)]
        if let Some(n) = self.test.own_nicks.get(room) {
            return Some(n.clone());
        }
        tokio::time::timeout(ENGINE_OP_TIMEOUT, self.actions.own_nick(room)).await.ok().flatten()
    }

    /// A `nick` change reached the room (or failed). A success saves the name the bot set,
    /// so a `nick` removed from the file later is undone; no name left deletes the record.
    fn on_nick_set(&mut self, room: &RoomId, nick: Option<&str>, result: Result<Option<String>, String>) {
        match result {
            Ok(name) => {
                let detail = match (nick, name) {
                    (Some(n), _) => format!("set to \"{n}\""),
                    (None, Some(p)) => format!("back to the profile name \"{p}\""),
                    (None, None) => "back to the profile name (the account has none)".to_owned(),
                };
                self.audit_record(Level::Info, "nick", Some(room), None, &detail);
                // A result for a nick the room no longer has (two quick changes that finished
                // out of order) may have landed last: send the current one again.
                if self.is_watched(room) {
                    let current = self.policy(room).nick;
                    if current.as_deref() != nick {
                        self.send(Outgoing::SetNick { room: room.to_owned(), nick: current });
                        return;
                    }
                }
                let key = nick_applied_key(room);
                match nick {
                    Some(n) => self.write(|s| s.set_meta(&key, n)),
                    None => self.write(|s| s.delete_meta(&key)),
                }
            }
            Err(why) => self.audit_record(Level::Error, "nick", Some(room), None, &why),
        }
    }

    /// The bot's own member event in a watched room, from a live batch: a display name other
    /// than the room's `nick` is put back, at most once per `NICK_FIX_COOLDOWN`. A rename
    /// inside the cooldown is put back when it ends (`fix_nicks`).
    fn on_own_member(&mut self, ev: &MemberEv) {
        let Some(want) = self.policy(&ev.room).nick else { return };
        let st = self.room_mut(&ev.room);
        if ev.displayname.as_deref() == Some(want.as_str()) {
            st.nick_fix_due = false;
            return;
        }
        if st.nick_fixed_at.is_some_and(|at| at.elapsed() < config::NICK_FIX_COOLDOWN) {
            st.nick_fix_due = true;
            if !std::mem::replace(&mut st.nick_warned, true) {
                let detail = format!(
                    "the bot's name was changed again within {}s; it is put back when that time is up",
                    config::NICK_FIX_COOLDOWN.as_secs()
                );
                self.audit_record(Level::Warn, "nick", Some(&ev.room), None, &detail);
            }
            return;
        }
        st.nick_warned = false;
        self.fix_nick(&ev.room, want);
    }

    fn fix_nick(&mut self, room: &RoomId, want: String) {
        let st = self.room_mut(room);
        st.nick_fixed_at = Some(Instant::now());
        st.nick_fix_due = false;
        self.send(Outgoing::SetNick { room: room.to_owned(), nick: Some(want) });
    }

    /// Put back the names that were changed during a cooldown that has now ended.
    fn fix_nicks(&mut self) {
        let due: Vec<OwnedRoomId> = self
            .rooms
            .iter()
            .filter(|(_, st)| {
                st.nick_fix_due && st.nick_fixed_at.is_none_or(|at| at.elapsed() >= config::NICK_FIX_COOLDOWN)
            })
            .map(|(r, _)| r.clone())
            .collect();
        for room in due {
            match self.is_watched(&room).then(|| self.policy(&room).nick).flatten() {
                Some(want) => self.fix_nick(&room, want),
                None => self.room_mut(&room).nick_fix_due = false,
            }
        }
    }

    async fn on_member(&mut self, ev: MemberEv, initial: bool) {
        if ev.user == self.bot {
            // An initial sync can carry an old leave followed by a rejoin; a room the
            // bot is really out of also arrives as `Ev::BotLeft`.
            if !initial && matches!(ev.membership, Membership::Leave | Membership::Ban) {
                self.on_bot_left(&ev.room);
            } else if !initial && ev.membership == Membership::Join && self.is_watched(&ev.room) {
                self.on_own_member(&ev);
            }
            return;
        }
        if !self.is_watched(&ev.room) {
            return;
        }
        let seen = self.rooms.get(&ev.room).map_or(Seen::Unseen, |r| r.seen);
        let pre_existing = ev.pre_existing || (ev.state_bot_joined && seen != Seen::Synced);
        match ev.membership {
            Membership::Join => {
                let already_joined = self.rooms.get(&ev.room).is_some_and(|r| r.joined.contains(&ev.user));
                let skip = ev.prev == Some(Membership::Join) || (ev.prev.is_none() && already_joined);
                if !skip && !initial && !pre_existing && seen != Seen::Awaiting {
                    self.on_join(ev.clone()).await;
                }
                self.room_mut(&ev.room).joined.insert(ev.user);
            }
            Membership::Leave | Membership::Ban => {
                if let Some(st) = self.rooms.get_mut(&ev.room) {
                    st.joined.remove(&ev.user);
                    if let Some(q) = st.welcome.as_mut() {
                        q.drop_user(&ev.user);
                    }
                    if let Some(q) = st.cross_welcome.as_mut() {
                        q.drop_user(&ev.user);
                    }
                }
                let by_bot = ev.sender == self.bot;
                let banned = ev.membership == Membership::Ban;
                let by_user = ev.sender == ev.user;
                // An unban or a withdrawn invite or knock is no removal.
                let removal =
                    banned || !matches!(ev.prev, Some(Membership::Ban | Membership::Invite | Membership::Knock));
                let key = (ev.room.clone(), ev.user.clone());
                if banned {
                    // Rooms with `cross_room_pass` must not trust a pass from a room that banned the user.
                    self.write(|s| s.remove_passed(&key.0, &key.1).map(drop));
                    self.write(|s| s.remove_voice_due(&key.0, &key.1));
                }
                self.on_leave(&key, by_bot, by_user, banned);
                // Same rule as the `kick`/`ban` commands: the remover needs the redact level.
                // `redact_on_removal` first: `may_redact` may read power levels from the store.
                if removal
                    && !by_bot
                    && !by_user
                    && self.policy(&ev.room).redact_on_removal
                    && self.may_redact(&ev.room, &ev.sender).await
                {
                    self.redact_removed(&key).await;
                }
            }
            _ => {}
        }
    }

    async fn on_join(&mut self, ev: MemberEv) {
        self.refresh_room_label(&ev.room);
        if self.rooms.get(&ev.room).is_some_and(|r| r.upgraded) {
            tracing::debug!(room = %ev.room, user = %ev.user, "joiner not checked, room upgraded");
            return;
        }
        let policy = self.policy(&ev.room);
        let now = now_ms();
        // A tracked user is updated even while checks are off, so the entry matches the join.
        if self.entries.contains_key(&(ev.room.clone(), ev.user.clone())) {
            self.on_rejoin(&ev, &policy, now);
            return;
        }
        if !policy.enabled {
            return;
        }
        // The joiner's server sets ev.ts, so only the clamped time decides age.
        let joined_at = policy::clamp_ts(ev.ts, self.last_sync_at, now);
        if now - joined_at > ms(config::CATCHUP_MAX_AGE) {
            self.audit_too_old(&ev);
            return;
        }

        let (facts, from_room) = self.join_facts(&ev, &policy).await;
        if let Some(x) = policy::exemption(&policy, &facts) {
            if x == policy::Exemption::PassedElsewhere {
                // `from_room` is `None` only when `passed_rooms` failed (already audited as "not checked").
                if let Some(src) = from_room {
                    let detail = format!("already passed in {}", self.room_display(&src));
                    self.audit_record(Level::Info, "passed elsewhere", Some(&ev.room), Some(&ev.user), &detail);
                    if policy.cross_room_pass_template.is_some() && !self.cfg.dry(&policy) {
                        self.queue_cross_welcome(&ev.room, &ev.user, Some(src));
                    }
                }
            } else if facts.passed_before {
                self.record_passed(&ev.room, &ev.user, now);
            }
            // Room creators have unlimited power and may not be given a level.
            if !facts.power.at_least(levels::VOICE_LEVEL) {
                self.queue_voice(&ev.room, &ev.user);
            }
            tracing::debug!(room = %ev.room, user = %ev.user, reason = x.as_str(), "joiner exempt");
            return;
        }
        self.admit_joiner(ev, &policy, joined_at, now);
    }

    fn audit_too_old(&mut self, ev: &MemberEv) {
        self.audit_record(
            Level::Warn,
            "not checked",
            Some(&ev.room),
            Some(&ev.user),
            &format!("joined while the bot was offline for more than {}", Human(config::CATCHUP_MAX_AGE)),
        );
    }

    /// A join event for a user the bot already tracks: a replay, a rejoin or a gap.
    fn on_rejoin(&mut self, ev: &MemberEv, policy: &Policy, now: i64) {
        let key = (ev.room.clone(), ev.user.clone());
        let under_cap = self.rooms.get(&ev.room).map_or(0, |r| r.live) < self.cfg.bot.max_pending_per_room;
        let Some(e) = self.entries.get_mut(&key) else { return };
        // A replayed join of the current id matters only when a replayed leave undid it.
        let replay = e.p.join_event_id == ev.event_id;
        if replay && e.p.left_at.is_none() {
            return;
        }
        if !replay {
            e.p.join_event_id = ev.event_id.clone();
            // The pass time counts from this join, not from the one before the user left.
            e.p.joined_at = policy::clamp_ts(ev.ts, self.last_sync_at, now);
            e.p.needs_verify |= ev.from_gap;
            self.scan_check |= ev.from_gap;
            // Work in flight belongs to the old join: its result is dropped by the join ID check.
            e.p.extra.removal = RemoveState::Idle;
            e.p.extra.removal_redacted = false;
        }
        let Some(left_at) = e.p.left_at.take() else {
            // Joined again without a leave we saw: a gap. Start the step again with a history check.
            e.p.needs_verify = true;
            self.scan_check = true;
            if e.phase == Phase::Idle {
                self.save(&key);
            } else {
                let d = e.p.deadline.max(now);
                self.reschedule(&key, d);
            }
            return;
        };
        // Leaving and rejoining does not reset the clock. After the deadline, only the
        // short grace is left. An overflow user (never challenged) back under the cap
        // is admitted like a new joiner.
        let readmit = e.p.extra.overflow && under_cap;
        if readmit {
            e.p.extra.overflow = false;
        }
        let deadline = if readmit {
            now.saturating_add(ms(policy.timeout))
        } else if e.p.extra.expired || e.p.deadline <= now {
            now.saturating_add(ms(config::RESTART_GRACE))
        } else {
            e.p.deadline
        };
        e.p.extra.expired = false;
        // A moderator's ban still applies to the new join, with its reason.
        if !e.p.extra.force_ban {
            e.p.extra.fail_reason = None;
        }
        e.scan_failures = 0;
        e.utd_failures = 0;
        e.p.extra.remove_failures = 0;
        e.limited_since = 0;
        // Overflow users get no notice.
        let renotify =
            policy.enabled && policy.notify && !e.p.extra.overflow && now - e.p.extra.notified_at >= RENOTIFY_MS;
        let old_challenge = if renotify { e.p.challenge_event_id.take() } else { None };
        if renotify {
            // The notice's post time sets `notified_at`; until then a restart re-queues it.
            e.p.extra.notified_at = 0;
            e.p.extra.challenge_retries = 0;
        }
        self.count(&key.0, true);
        self.del_tomb(&key, left_at);
        self.reschedule(&key, deadline);
        if let Some(old) = old_challenge {
            self.unref_challenge(&old);
            self.redact_challenge_if_unused(&key.0, old);
        }
        if renotify {
            self.queue_challenge(&key);
        }
        let detail = if readmit { "challenged with the full timeout" } else { "the earlier deadline still applies" };
        self.audit_record(Level::Info, "rejoined", Some(&ev.room), Some(&ev.user), detail);
    }

    /// Start tracking a new joiner, or remove it unchallenged when the room is over its cap.
    fn admit_joiner(&mut self, ev: MemberEv, policy: &Policy, joined_at: i64, now: i64) {
        let key = (ev.room.clone(), ev.user.clone());
        let in_room = self.rooms.get(&ev.room).map_or(0, |r| r.live);
        let cap = self.cfg.bot.max_pending_per_room;
        let overflow = in_room >= cap;
        let deadline = if overflow {
            now
        } else {
            policy::deadline(joined_at, now, ms(policy.timeout), ms(config::RESTART_GRACE))
        };
        let notify = policy.notify && !overflow;
        if overflow && !std::mem::replace(&mut self.room_mut(&ev.room).overflowing, true) {
            self.alert_raid(&ev.room, in_room);
        }
        let code = match policy.mode {
            Mode::Code => Some(text::new_code()),
            // The emoji's name, kept with the user: a change of the setting is for later joiners.
            Mode::React => Some(match policy.emoji.as_deref().and_then(text::emoji_name) {
                Some(name) => Ok(name.to_owned()),
                None => text::new_emoji(),
            }),
            _ => None,
        };
        // Fail closed: a row with no code cannot pass.
        let code = code.and_then(|c| c.inspect_err(|e| tracing::error!(error = %e, "OS random source failed")).ok());
        self.scan_check |= ev.from_gap;
        let p = Pending {
            room: ev.room.clone(),
            user: ev.user.clone(),
            join_event_id: ev.event_id,
            joined_at,
            deadline,
            mode: policy.mode,
            required: policy.count,
            code,
            msg_count: 0,
            attempts: 0,
            challenge_event_id: None,
            left_at: None,
            needs_verify: ev.from_gap,
            extra: Extra {
                overflow,
                notified_at: 0,
                // The phrase this user is shown; it still passes if a moderator
                // changes the room's phrase later.
                phrase: if policy.mode == Mode::Phrase { policy.phrase.clone() } else { None },
                ..Extra::default()
            },
        };
        self.write(|s| s.upsert_pending(&p));
        self.insert(p);
        self.write(|s| s.record_stat(now, &ev.room, "challenged"));
        if overflow {
            // One alert per episode went to the log room; each user goes to the service log.
            tracing::info!(target: "audit", action = "overflow", room = %ev.room, user = %ev.user);
            return;
        }
        if notify {
            self.queue_challenge(&key);
        }
        let dry = self.cfg.dry(policy);
        let left = Duration::from_secs(u64::try_from(deadline - now).unwrap_or(0).div_ceil(1000));
        let detail = report::join_requirement(policy, left, dry);
        let action = if dry { "watching (dry run)" } else { "watching" };
        self.audit_record(Level::Info, action, Some(&ev.room), Some(&ev.user), &detail);
    }

    fn alert_raid(&mut self, room: &RoomId, in_room: usize) {
        self.audit_record(
            Level::Error,
            "raid",
            Some(room),
            None,
            &format!(
                "{in_room} joiners pending (max_pending_per_room); new joiners are removed without a challenge until it is down to {}",
                self.cfg.bot.max_pending_per_room / 2
            ),
        );
    }

    async fn join_facts(&mut self, ev: &MemberEv, policy: &Policy) -> (JoinFacts, Option<OwnedRoomId>) {
        // A read error must not challenge someone who is exempt or passed before:
        // fail open, and say so.
        let (manually_exempt, e1) = self.db_or_true(self.store.is_exempt(&ev.room, &ev.user));
        let (passed_before, e2) = if policy.remember_passed {
            self.db_or_true(self.store.is_passed(&ev.room, &ev.user))
        } else {
            (false, false)
        };
        let is_admin = self.cfg.is_admin(&ev.user);
        let allowlisted = policy.allowlisted(&ev.user);
        let (passed_elsewhere, from_room, e3) = if policy.cross_room_pass == config::CrossRoomPass::Off
            || is_admin
            || allowlisted
            || manually_exempt
            || passed_before
        {
            (false, None, false)
        } else {
            match self.store.passed_rooms(&ev.user) {
                Ok(rooms) => {
                    let found =
                        rooms.into_iter().find(|src| self.is_watched(src) && policy.trusts_pass_from(&ev.room, src));
                    (found.is_some(), found, false)
                }
                Err(e) => {
                    self.record_db_err(&e);
                    self.check_tx(&e);
                    (true, None, true)
                }
            }
        };
        if e1 || e2 || e3 {
            self.audit_record(
                Level::Error,
                "not checked",
                Some(&ev.room),
                Some(&ev.user),
                "database read failed; letting the joiner in unchecked",
            );
        }
        let power = match self.power_of(&ev.room, &ev.user).await {
            Ok(p) => p,
            Err(e) => {
                self.audit_record(
                    Level::Warn,
                    "power lookup failed",
                    Some(&ev.room),
                    Some(&ev.user),
                    &format!("failed to fetch power levels ({e}); treating power as unknown"),
                );
                UserPower::Unknown
            }
        };
        let inviter_trusted = match (&ev.prev_sender, ev.prev) {
            (Some(inviter), Some(Membership::Invite)) if *inviter != ev.user => {
                match self.power_of(&ev.room, inviter).await {
                    Ok(p) => p.exceeds(policy.exempt_above()),
                    Err(_) => false,
                }
            }
            _ => false,
        };
        (
            JoinFacts {
                inviter_trusted,
                power,
                allowlisted: policy.allowlisted(&ev.user),
                manually_exempt,
                passed_before,
                passed_elsewhere,
                prev: ev.prev,
                is_admin: self.cfg.is_admin(&ev.user),
            },
            from_room,
        )
    }

    async fn power_of(&mut self, room: &RoomId, user: &UserId) -> Result<UserPower, String> {
        // A command can chain several lookups of up to `ENGINE_OP_TIMEOUT` each.
        self.ping_watchdog();
        #[cfg(test)]
        if self.test.fail_power_lookup {
            return Err("simulated power level lookup failure".to_string());
        }
        #[cfg(test)]
        if let Some(pl) = self.test.powers.get(user) {
            return Ok(UserPower::Finite(*pl));
        }
        // Cache hit without a clone: this runs for every joiner.
        if let Some(pl) = self.rooms.get(room).and_then(|r| r.power_cache.as_ref()) {
            return Ok(user_power(pl, user));
        }
        Ok(self.room_levels(room).await?.map_or(UserPower::Unknown, |pl| user_power(&pl, user)))
    }

    /// The room's power levels from the SDK store, cached until they change; None when
    /// the SDK does not know the room.
    async fn room_levels(&mut self, room: &RoomId) -> Result<Option<RoomPowerLevels>, String> {
        if let Some(pl) = self.rooms.get(room).and_then(|r| r.power_cache.as_ref()) {
            return Ok(Some(pl.clone()));
        }
        let Some(r) = self.actions.client().and_then(|c| c.get_room(room)) else { return Ok(None) };
        match tokio::time::timeout(ENGINE_OP_TIMEOUT, r.power_levels()).await {
            Ok(Ok(pl)) => {
                self.room_mut(room).power_cache = Some(pl.clone());
                Ok(Some(pl))
            }
            Ok(Err(e)) => Err(e.to_string()),
            Err(_) => Err("power_levels timed out".to_owned()),
        }
    }

    /// One of the room's levels (`kick`, `ban`, `redact`); the spec default 50 when the room is unknown.
    async fn room_level(&mut self, room: &RoomId, pick: fn(&RoomPowerLevels) -> i64) -> Result<i64, String> {
        #[cfg(test)]
        if let Some(pl) = self.test.room_power_levels.get(room) {
            return Ok(pick(pl));
        }
        Ok(self.room_levels(room).await?.map_or(50, |pl| pick(&pl)))
    }

    /// Whether a moderator may redact others' messages here: bot admins always, others at the
    /// room's `redact` level. A failed lookup counts as no.
    async fn may_redact(&mut self, room: &RoomId, actor: &UserId) -> bool {
        if self.cfg.is_admin(actor) {
            return true;
        }
        let Ok(level) = self.room_level(room, |pl| i64::from(pl.redact)).await else { return false };
        self.power_of(room, actor).await.is_ok_and(|p| p.at_least(level))
    }

    /// A non-admin needs more power than the target and the room's own kick or ban level.
    async fn check_mod_power(
        &mut self,
        room: &RoomId,
        actor: &UserId,
        target: &UserId,
        ban: bool,
    ) -> Result<(), String> {
        if !self.cfg.is_admin(actor) {
            let lookup = |e: String| format!("power level lookup failed: {e}");
            let actor_pl = self.power_of(room, actor).await.map_err(lookup)?;
            let target_pl = self.power_of(room, target).await.map_err(lookup)?;
            if pl_lte(actor_pl, target_pl) {
                return Err("insufficient power level to moderate this user".to_owned());
            }
            let needed = self
                .room_level(room, if ban { |pl| i64::from(pl.ban) } else { |pl| i64::from(pl.kick) })
                .await
                .map_err(lookup)?;
            if !actor_pl.at_least(needed) {
                let verb = if ban { "ban" } else { "kick" };
                return Err(format!("insufficient power level: this room needs {needed} to {verb}"));
            }
        }
        Ok(())
    }

    fn on_leave(&mut self, key: &Key, by_bot: bool, by_user: bool, banned: bool) {
        self.refresh_room_label(&key.0);
        // The bot's own Leave or Ban of a user it was removing is its removal landing.
        let our_kick = by_bot
            && self.entries.get(key).is_some_and(|e| {
                e.p.left_at.is_none()
                    && e.p.extra.removal != RemoveState::Landed
                    && (e.phase == Phase::Removing || e.p.extra.removal != RemoveState::Idle)
            });
        if !by_bot {
            self.count_departure(key, by_user);
        }
        // Keep a tombstone until the deadline so a rejoin keeps the same clock.
        self.mark_left(key, now_ms());
        self.dequeue_challenge(key);
        tracing::debug!(room = %key.0, user = %key.1, "pending user left");
        if our_kick {
            self.on_kick_landed(key, banned);
        }
    }

    /// `redact_on_removal`: someone else kicked or banned a tracked user, so the messages the
    /// bot saw from them go. Once per join; a rejoin clears `removal_redacted`. The bot's
    /// powers are read first: a removal in the first batch comes before `check_rooms`.
    async fn redact_removed(&mut self, key: &Key) {
        if self.policy(&key.0).redact_on_removal && self.rooms.get(&key.0).is_none_or(|r| r.powers.is_none()) {
            self.on_power_levels(&key.0).await;
        }
        let Some(mut x) = self.entries.get(key).map(|e| e.p.extra.clone()) else { return };
        if self.redact_seen(key, &mut x)
            && let Some(e) = self.entries.get_mut(key)
        {
            e.p.extra = x;
            self.save(key);
        }
    }

    /// Send `x`'s messages for redaction under `redact_on_removal` and mark it done;
    /// false when nothing changed.
    fn redact_seen(&mut self, key: &Key, x: &mut Extra) -> bool {
        let policy = self.policy(&key.0);
        if !policy.redact_on_removal || self.cfg.dry(&policy) || !self.can_redact(&key.0) || x.removal_redacted {
            return false;
        }
        x.removal_redacted = true;
        let mut ids: Vec<OwnedEventId> = std::mem::take(&mut x.replies);
        for id in x.seen.iter().chain(x.utd.iter()).chain(x.sent.iter()) {
            if !ids.contains(id) {
                ids.push(id.clone());
            }
        }
        // Sent: a rejoin and a second removal must not redact the same events again.
        x.seen.clear();
        x.utd.clear();
        x.sent.clear();
        let n = ids.len();
        if n > 0 {
            self.send(Outgoing::Redact { room: key.0.clone(), ids, reason: "removed by a moderator" });
            // Queued only: a full queue or a 403 can still drop them (logged by `actions`).
            let detail = format!("{n} message(s) sent for redaction after removal by a moderator");
            self.audit_record(Level::Info, "redacted", Some(&key.0), Some(&key.1), &detail);
        }
        true
    }

    /// Record `left` (the user left) or `removed_by_other` (someone else removed them) for
    /// a live entry that has not failed yet, once per entry.
    fn count_departure(&mut self, key: &Key, by_user: bool) {
        let Some(e) = self.entries.get_mut(key) else { return };
        if e.p.left_at.is_some() || e.p.extra.fail_reason.is_some() || e.p.extra.departure_counted {
            return;
        }
        e.p.extra.departure_counted = true;
        let kind = if by_user { "left" } else { "removed_by_other" };
        self.save(key);
        self.write(|s| s.record_stat(now_ms(), &key.0, kind));
    }

    /// The bot's kick or ban landed. While its request is in flight the result finishes
    /// the entry. Otherwise the result was lost: a ban finishes it, a kick sends the
    /// moderator's ban or finishes as a kick.
    fn on_kick_landed(&mut self, key: &Key, banned: bool) {
        let Some(e) = self.entries.get_mut(key) else { return };
        e.p.extra.removal = RemoveState::Landed;
        if e.phase == Phase::Removing {
            return;
        }
        if banned {
            self.finish(key, Resolution::Removed { banned: true });
        } else if e.will_ban() {
            self.send_removal(key, true);
        } else {
            self.finish(key, Resolution::Removed { banned: false });
        }
    }

    /// A new `gap_seq` for `room`: room scans sent before now no longer clear `needs_verify`.
    fn bump_gap(&mut self, room: &RoomId) {
        self.gap_counter += 1;
        let n = self.gap_counter;
        if let Some(st) = self.rooms.get_mut(room) {
            st.gap_seq = n;
        }
    }

    fn on_gap(&mut self, room: &RoomId) {
        self.refresh_room_label(room);
        self.bump_gap(room);
        let live = self.entries_in(room).any(|(_, e)| e.p.left_at.is_none());
        self.scan_check |= live;
        let keys: Vec<Key> = self
            .entries_in(room)
            .filter(|(_, e)| e.p.left_at.is_none() && !e.p.needs_verify)
            .map(|(k, _)| k.clone())
            .collect();
        for key in keys {
            if let Some(e) = self.entries.get_mut(&key) {
                e.p.needs_verify = true;
            }
            self.save(&key);
        }
    }

    fn join_rule(&self, room: &RoomId) -> Option<JoinRule> {
        #[cfg(test)]
        if let Some(rule) = self.test.join_rules.get(room) {
            return Some(rule.clone());
        }
        self.actions.client().and_then(|c| c.get_room(room)).and_then(|r| r.join_rule())
    }

    /// Warn once (until it changes) when a watched room is invite-only and
    /// `exempt_invited` is on: then nobody who joins by invite is checked.
    fn check_join_rule(&mut self, room: &RoomId) {
        if !self.is_watched(room) {
            return;
        }
        let exempts_all =
            self.policy(room).exempt_invited && self.join_rule(room).is_some_and(|r| policy::invite_only(&r));
        if !exempts_all {
            self.room_mut(room).invite_only_warned = false;
        } else if !std::mem::replace(&mut self.room_mut(room).invite_only_warned, true) {
            self.audit_record(
                Level::Warn,
                "invite-only room",
                Some(room),
                None,
                &format!(
                    "joiners invited by a moderator skip the check here (exempt_invited is on), so most joiners are not checked; \
                     to check them: `{} set exempt_invited off`",
                    self.cfg.bot.command_prefix
                ),
            );
        }
    }

    async fn on_power_levels(&mut self, room: &RoomId) {
        if let Some(st) = self.rooms.get_mut(room) {
            st.power_cache = None;
        }
        if !self.is_watched(room) {
            return;
        }
        #[cfg(test)]
        let test_pl = self.test.room_power_levels.get(room).cloned();
        #[cfg(not(test))]
        let test_pl = None;
        let pl_opt = match (test_pl, self.actions.client().and_then(|c| c.get_room(room))) {
            (Some(pl), _) => Some(pl),
            (None, Some(r)) => {
                tokio::time::timeout(ENGINE_OP_TIMEOUT, r.power_levels()).await.ok().and_then(Result::ok)
            }
            (None, None) => None,
        };
        let Some(pl) = pl_opt else { return };
        let muted = levels::is_muted(&pl);
        let now_powers = Powers {
            kick: pl.user_can_kick(&self.bot),
            ban: pl.user_can_ban(&self.bot),
            redact: pl.user_can_redact_event_of_other(&self.bot),
            send: pl.user_can_send_message(&self.bot, MessageLikeEventType::RoomMessage),
            voice: !muted || pl.user_can_send_state(&self.bot, StateEventType::RoomPowerLevels),
            reactions: levels::can_react(&pl),
        };
        self.room_mut(room).muted = muted;
        let detail = PowerDetail::from_levels(&pl, &self.bot);
        self.room_mut(room).power_detail = Some(detail);
        let policy = self.policy(room);
        if self.room_mut(room).powers.replace(now_powers) != Some(now_powers) {
            let missing = now_powers.missing(&policy);
            let before = std::mem::replace(&mut self.room_mut(room).missing, missing.clone());
            // Only powers the bot really got back: `before` may name one the policy no longer
            // needs. Nothing to say at first sight of a room, or when nothing was missing.
            let back: Vec<&str> = before.iter().copied().filter(|w| now_powers.has(w)).collect();
            if missing.is_empty() {
                if !back.is_empty() {
                    let detail = format!("the bot can now {}", back.join(", "));
                    self.audit_record(Level::Info, "powers ok", Some(room), None, &detail);
                }
            } else if missing != before {
                self.audit_record(Level::Error, "missing power", Some(room), None, &missing_detail(&missing));
            }
        }
        if now_powers.ban {
            let cleared: Vec<Key> =
                self.entries_in(room).filter(|(_, e)| e.p.extra.cannot_ban).map(|(k, _)| k.clone()).collect();
            for key in cleared {
                if let Some(e) = self.entries.get_mut(&key) {
                    e.p.extra.cannot_ban = false;
                }
                self.save(&key);
            }
        }
        self.pass_promoted(room, policy.exempt_above(), |u| user_power(&pl, u));
    }

    /// Pass every pending user whose power is now above `above`, whatever step
    /// they are in: finishing cancels a waiting removal and drops late results.
    fn pass_promoted(&mut self, room: &RoomId, above: i64, power: impl Fn(&UserId) -> UserPower) {
        let promoted: Vec<Key> = self
            .entries_in(room)
            .filter(|(_, e)| e.p.left_at.is_none())
            .filter(|(k, _)| power(&k.1).exceeds(above))
            .map(|(k, _)| k.clone())
            .collect();
        for key in promoted {
            self.finish(&key, Resolution::Passed(PassedBy::Promoted));
        }
    }

    fn on_invite(&mut self, room: OwnedRoomId, inviter: Option<&UserId>, direct: bool) {
        self.refresh_room_label(&room);
        // A direct chat from an admin is accepted where DM commands work (as in `on_message`).
        let dm_ok = direct && (!self.cfg.bot.admin_room_only || !self.cfg.bot.has_control_room());
        let known = self.is_watched(&room) || self.cfg.bot.is_admin_room(&room) || dm_ok;
        let by_admin = inviter.is_some_and(|u| self.cfg.is_admin(u));
        let accept = known && by_admin;
        if accept {
            self.room_mut(&room).seen = Seen::Awaiting;
        }
        self.send(Outgoing::Invite { room: room.clone(), accept });
        let detail = if accept {
            "accepted"
        } else if known {
            "refused: inviter is not in bot.admins"
        } else {
            "refused: room is not configured"
        };
        if !accept {
            self.invite_logs.retain(|_, (at, _)| at.elapsed() < INVITE_LOG_EVERY);
            let cap = if by_admin { MAX_ADMIN_INVITE_LOGS } else { MAX_INVITE_LOGS };
            let used = self.invite_logs.values().filter(|(_, admin)| *admin == by_admin).count();
            if self.invite_logs.contains_key(&room) || used >= cap {
                tracing::info!(room = %room, inviter = ?inviter, detail, "invite");
                return;
            }
            self.invite_logs.insert(room.clone(), (Instant::now(), by_admin));
        }
        self.audit_record(Level::Info, "invite", Some(&room), inviter, detail);
    }

    /// Forget what a room the bot lost (or never watched) left stale: everything learnt
    /// from sync and requests. What survives: the room's `conf` (it is still in the config)
    /// and its `powers`, which the caller sets to none.
    fn forget_room(&mut self, room: &RoomId) {
        let Some(st) = self.rooms.remove(room) else { return };
        if st.conf.is_some() {
            self.rooms.insert(room.to_owned(), RoomState { conf: st.conf, powers: st.powers, ..RoomState::default() });
        }
    }

    /// Stop watching a room: end its raid episode quietly, resolve every entry while
    /// its policy and powers are still known, then remove its state. The rows stay.
    fn drop_room(&mut self, room: &RoomId) {
        if let Some(st) = self.rooms.get_mut(room) {
            st.overflowing = false;
        }
        let keys: Vec<Key> = self.entries_in(room).map(|(k, _)| k.clone()).collect();
        for key in &keys {
            self.finish(key, Resolution::Unwatched);
        }
        self.rooms.remove(room);
    }

    fn is_tombstoned(&self, room: &RoomId) -> bool {
        #[cfg(test)]
        if self.test.tombstones.contains_key(room) {
            return true;
        }
        self.actions.client().and_then(|c| c.get_room(room)).is_some_and(|r| r.is_tombstoned())
    }

    fn replacement_of(&self, room: &RoomId) -> Option<OwnedRoomId> {
        #[cfg(test)]
        if let Some(r) = self.test.tombstones.get(room) {
            return r.clone();
        }
        self.actions.client().and_then(|c| c.get_room(room)).and_then(|r| r.successor_room()).map(|s| s.room_id)
    }

    /// A watched room was upgraded. Its users cannot post there (the server closes it), so
    /// nobody is kicked: pending entries are dropped and later joins are not challenged. The
    /// operator has to watch the replacement.
    fn on_tombstone(&mut self, room: &RoomId, replacement: Option<&RoomId>) {
        if !self.is_watched(room) {
            return;
        }
        self.refresh_room_label(room);
        let first = !std::mem::replace(&mut self.room_mut(room).upgraded, true);
        let keys: Vec<Key> = self.entries_in(room).map(|(k, _)| k.clone()).collect();
        let dropped = keys.iter().filter(|k| self.entries[*k].p.left_at.is_none()).count();
        for key in &keys {
            self.finish(key, Resolution::Dropped("room upgraded"));
        }
        if !first && keys.is_empty() {
            return;
        }
        let mut detail = match replacement {
            Some(new) if self.is_watched(new) => format!("replaced by {new}, which is already in the config"),
            Some(new) => format!("replaced by {new}; add it to the config and remove this room"),
            None => "the event names no replacement room; add the new room to the config".to_owned(),
        };
        if dropped > 0 {
            let _ = write!(detail, "; {dropped} pending user(s) were let in unchecked");
        }
        self.audit_record(Level::Error, "room upgraded", Some(room), None, &detail);
    }

    fn on_bot_left(&mut self, room: &RoomId) {
        self.refresh_room_label(room);
        if !(self.is_watched(room) || self.cfg.bot.is_admin_room(room)) {
            self.forget_room(room);
            return;
        }
        // Known limit: a kick and a re-invite in one sync also end up here, so the room's
        // pending users are dropped and not tracked again once the bot rejoins.
        // Nobody can be removed from here now; drop them rather than fail one by one.
        // Nothing can be redacted either. The raid episode ends without a "raid over".
        let st = self.room_mut(room);
        st.powers =
            Some(Powers { kick: false, ban: false, redact: false, send: false, voice: false, reactions: false });
        st.overflowing = false;
        let keys: Vec<Key> = self.entries_in(room).map(|(k, _)| k.clone()).collect();
        let dropped = keys.iter().filter(|k| self.entries[*k].p.left_at.is_none()).count();
        for key in &keys {
            self.finish(key, Resolution::Dropped("bot removed"));
        }
        self.forget_room(room);
        let detail = if dropped > 0 {
            format!("the bot is no longer in this room; {dropped} pending user(s) were let in unchecked")
        } else {
            "the bot is no longer in this room".to_owned()
        };
        self.audit_record(Level::Error, "bot removed", Some(room), None, &detail);
    }

    async fn on_message(&mut self, ev: MessageEv, initial: bool) {
        if ev.sender == self.bot || initial {
            return;
        }
        self.refresh_room_label(&ev.room);

        let in_watched = self.is_watched(&ev.room);
        let in_control = self.cfg.bot.is_control_room(&ev.room);
        let in_watched_only = in_watched && !in_control;

        let parsed = if ev.is_text() {
            ev.body.as_deref().map(str::trim_start).filter(|b| b.starts_with(&self.cfg.bot.command_prefix)).and_then(
                |b| commands::parse_in(b, &self.cfg.bot.command_prefix, &self.cfg.room_names(), in_watched_only),
            )
        } else {
            None
        };

        if !in_watched && !in_control {
            if self.cfg.bot.log_room.as_deref() == Some(&ev.room) {
                return;
            }
            let is_direct = self.actions.is_direct(&ev.room).await;
            let dm_allowed = is_direct
                && self.cfg.is_admin(&ev.sender)
                && (!self.cfg.bot.admin_room_only || !self.cfg.bot.has_control_room());
            if !dm_allowed {
                return;
            }
        }

        let key = (ev.room.clone(), ev.sender.clone());
        let is_pending = in_watched && self.entries.contains_key(&key);

        if !ev.is_edit && (!self.catching_up || now_ms().saturating_sub(ev.ts) <= MAX_COMMAND_AGE_MS) {
            if let Some(parsed) = parsed {
                // A pending user's command text counts as a message, not a command.
                let blocked = is_pending && !self.authorised(&ev.sender, Some(&ev.room), None).await;
                if !blocked {
                    self.on_command(&ev, parsed).await;
                    return;
                }
            }
        } else if parsed.is_some() && !is_pending {
            return;
        }

        if in_watched {
            self.apply_message(&key, &ev, Source::Live);
        }
    }

    fn apply_message(&mut self, key: &Key, m: &MessageEv, source: Source) {
        let policy = self.policy(&key.0);
        let Some(e) = self.entries.get_mut(key) else { return };
        // Messages still count while a removal waits: passing cancels it.
        if e.p.left_at.is_some() {
            return;
        }
        // Never filtered by timestamp: the server's clock may differ from ours. A
        // history scan stops at the join event instead.
        if source == Source::Redecrypted {
            if m.utd {
                return;
            }
            // It leaves `utd` once judged, so a repeat, from a retry or a second copy in
            // one scan, is skipped.
            let before = e.p.extra.utd.len();
            e.p.extra.utd.retain(|id| *id != m.event_id);
            if e.p.extra.utd.len() == before {
                return;
            }
        } else if e.p.extra.seen.contains(&m.event_id) {
            return;
        }
        let sent = policy.redact_on_removal && e.p.extra.add_sent(m.event_id.clone());
        let captcha = matches!(e.p.mode, Mode::Phrase | Mode::Code | Mode::React);
        let mut outcome = policy::on_message(&mut e.p, &policy, m);
        if matches!(outcome, Outcome::Attempt { .. } | Outcome::Ignored)
            && m.is_text()
            && let Some(rest) =
                m.body.as_deref().and_then(|b| b.trim_start().strip_prefix(&self.cfg.bot.command_prefix))
        {
            let remainder = rest.trim_start();
            if !remainder.is_empty() {
                let mut stripped = m.clone();
                stripped.body = Some(remainder.to_owned());
                if matches!(outcome, Outcome::Attempt { .. }) {
                    e.p.attempts = e.p.attempts.saturating_sub(1);
                }
                outcome = policy::on_message(&mut e.p, &policy, &stripped);
            }
        }
        // Only an event that changed a counter is remembered: edits and the like would push
        // counted messages out of `seen`, and a history scan would count them again.
        if !matches!(outcome, Outcome::Ignored) {
            e.p.extra.mark_seen(m.event_id.clone());
        }
        match outcome {
            Outcome::Ignored => {
                if m.utd {
                    e.p.extra.add_utd(m.event_id.clone());
                }
                if m.utd || sent {
                    self.save(key);
                }
            }
            Outcome::Counted => self.save(key),
            Outcome::Undecryptable => {
                e.p.extra.add_utd(m.event_id.clone());
                self.save(key);
            }
            Outcome::Attempt { exhausted } => {
                if policy.redact_replies {
                    e.p.extra.add_reply(m.event_id.clone());
                }
                if exhausted && e.phase == Phase::Idle && e.p.extra.fail_reason.is_none() {
                    let reason = format!("too many wrong answers ({}/{})", e.p.attempts, policy.max_attempts);
                    e.p.extra.fail_reason = Some(reason.clone());
                    let now = now_ms();
                    self.write(|s| s.record_stat(now, &key.0, "wrong_answers"));
                    self.audit_record(Level::Info, "failed", Some(&key.0), Some(&key.1), &reason);
                    self.reschedule(key, now);
                } else {
                    self.save(key);
                }
            }
            Outcome::Passed => {
                if captcha && policy.redact_replies {
                    e.p.extra.add_reply(m.event_id.clone());
                }
                // Timed by the message, so a replay or history scan does not add the bot's delay.
                // A live message's skewed `origin_server_ts` is clamped as join times are.
                let now = now_ms();
                let ts = if source == Source::Live { policy::clamp_ts(m.ts, self.last_sync_at, now) } else { m.ts };
                let dur = ts.clamp(e.p.joined_at, now.max(e.p.joined_at)) - e.p.joined_at;
                self.write(|s| s.record_stat(now, &key.0, html_report::pass_time_kind(dur)));
                self.finish(key, Resolution::Passed(PassedBy::Answered));
            }
        }
    }

    /// The notice failed `MAX_CHALLENGE_RETRIES` times and is not waiting in the queue: the
    /// user was never told, so a timeout must not remove them.
    fn challenge_never_posted(&self, key: &Key, policy: &Policy) -> bool {
        let queued = self.rooms.get(&key.0).and_then(|r| r.queue.as_ref()).is_some_and(|q| q.waiting.contains(&key.1));
        self.entries.get(key).is_some_and(|e| {
            let x = &e.p.extra;
            e.phase == Phase::Idle
                && e.p.left_at.is_none()
                && policy.enabled
                && policy.notify
                && !x.overflow
                && x.fail_reason.is_none()
                && e.p.challenge_event_id.is_none()
                && x.challenge_retries >= MAX_CHALLENGE_RETRIES
                && !queued
        })
    }

    fn fire(&mut self, key: &Key, now: i64) {
        let policy = self.policy(&key.0);
        if self.challenge_never_posted(key, &policy) {
            let detail = "challenge never posted; the user was never told, so they stay";
            self.audit_record(Level::Warn, "not removed", Some(&key.0), Some(&key.1), detail);
            self.finish(key, Resolution::Dropped("challenge never posted"));
            return;
        }
        let Some(e) = self.entries.get_mut(key) else { return };
        if e.phase != Phase::Idle {
            return;
        }
        if let Some(left_at) = e.p.left_at {
            // Bans skip the membership check, so a moderator's ban goes out for a user who
            // left. A landed kick whose result was lost still counts.
            if e.will_ban() {
                self.start_remove(key, now);
                return;
            }
            if e.p.extra.removal == RemoveState::Landed {
                self.finish(key, Resolution::Removed { banned: false });
                return;
            }
            let keep_until = left_at.max(e.p.deadline).saturating_add(TOMBSTONE_MS);
            if now >= keep_until {
                self.finish(key, Resolution::Dropped("left before the deadline"));
            } else {
                e.p.extra.expired = true;
                self.reschedule(key, keep_until);
            }
            return;
        }
        // An entry that already failed (a moderator's kick or ban, wrong answers) is removed.
        if !policy.enabled && e.p.extra.fail_reason.is_none() {
            self.finish(key, Resolution::Dropped("room disabled"));
            return;
        }
        if e.p.extra.fail_reason.is_none() {
            let overflow = e.p.extra.overflow;
            let reason = if overflow {
                "raid overflow".to_owned()
            } else {
                let timeout_str = Human(policy.timeout).to_string();
                format!("{TIMED_OUT} {timeout_str}")
            };
            e.p.extra.fail_reason = Some(reason.clone());
            let kind = if overflow { "overflow" } else { "timed_out" };
            // Saved first: a replay after a crash must not record the stat twice.
            self.save(key);
            self.write(|s| s.record_stat(now, &key.0, kind));
        }
        let seq = self.rooms.get(&key.0).map_or(0, |st| st.gap_seq);
        let Some(e) = self.entries.get_mut(key) else { return };
        if e.p.needs_verify || !e.p.extra.utd.is_empty() {
            e.phase = Phase::Verifying;
            e.verify_seq = seq;
            let join = e.next_ref();
            let (utd, scan) = (e.p.extra.utd.clone(), e.p.needs_verify);
            self.send(Outgoing::Verify { join, utd, scan });
            return;
        }
        self.start_remove(key, now);
    }

    fn start_remove(&mut self, key: &Key, now: i64) {
        let policy = self.policy(&key.0);
        let since = now - ms(policy.ban_window);
        // A failed read must not count as no kicks: that would skip a due ban.
        let Some(prior) = self.try_write(|s| s.kicks_since(&key.0, &key.1, since)) else { return };
        let Some(e) = self.entries.get_mut(key) else { return };
        // A moderator's ban applies to overflow joiners too; only escalation skips them. A
        // moderator's `kick` stays a kick: they may lack the room's ban level.
        let by_mod = e.p.extra.fail_reason.as_deref().is_some_and(|r| r.starts_with("kicked by "));
        let escalate = !e.p.extra.overflow && !by_mod && policy::should_ban(prior, policy.ban_after);
        let ban = !e.p.extra.cannot_ban && (e.p.extra.force_ban || escalate);
        if self.cfg.dry(&policy) {
            let action = if ban { "would ban" } else { "would kick" };
            let detail = e.p.extra.fail_reason.clone().unwrap_or_default();
            let kind = if ban { "would_ban" } else { "would_kick" };
            self.write(|s| s.record_stat(now, &key.0, kind));
            self.audit_record(Level::Info, action, Some(&key.0), Some(&key.1), &detail);
            self.remove(key);
            self.dequeue_challenge(key);
            return;
        }
        self.send_removal(key, ban);
    }

    /// Send one kick or ban. The removal state is saved before the request leaves, so a
    /// crash replay that finds the user gone knows the removal may have landed.
    fn send_removal(&mut self, key: &Key, ban: bool) {
        let policy = self.policy(&key.0);
        let Some(e) = self.entries.get_mut(key) else { return };
        e.p.extra.removal = e.p.extra.removal.send();
        e.phase = Phase::Removing;
        e.banning = ban;
        let (join, counts, cancel) = (e.next_ref(), !e.p.extra.overflow, e.cancel.clone());
        let wrong_answers = e.p.extra.fail_reason.as_deref().is_some_and(|r| r.starts_with("too many wrong answers"));
        self.save(key);
        let reason = match (ban, policy.overflow_reason) {
            (true, _) => policy.ban_reason,
            (false, Some(r)) if !counts => r,
            (false, None) if !counts => config::OVERFLOW_REASON.to_owned(),
            (false, _) if wrong_answers => "Too many wrong answers".to_owned(),
            (false, _) => policy.kick_reason,
        };
        self.send(Outgoing::Remove { join, ban, counts, reason, cancel });
    }

    fn matches(&self, join: &JoinRef, phase: Phase) -> Option<Key> {
        let key = (join.room.clone(), join.user.clone());
        let e = self.entries.get(&key)?;
        (e.p.join_event_id == join.join_event_id && e.attempt == join.attempt && e.phase == phase).then_some(key)
    }

    /// Audit the result of a moderator's kick or ban of a user who is not pending. A
    /// failure is also answered in the room the command came from; it is not retried.
    fn on_moderated(
        &mut self,
        room: &RoomId,
        user: &UserId,
        ban: bool,
        reply_room: &RoomId,
        result: Result<(), Failure>,
    ) {
        let verb = if ban { "ban" } else { "kick" };
        let why = match result {
            Ok(()) => {
                let done = if ban { "banned" } else { "kicked" };
                self.write(|s| s.record_stat(now_ms(), room, done));
                self.audit_record(
                    Level::Info,
                    "manual_remove",
                    Some(room),
                    Some(user),
                    &format!("manually {done} by moderator"),
                );
                return;
            }
            Err(Failure::Permanent(why) | Failure::Transient { why, .. }) => why,
            Err(Failure::RateLimited { .. }) => "rate limited; try again".to_owned(),
        };
        self.audit_record(
            Level::Warn,
            "manual_remove",
            Some(room),
            Some(user),
            &format!("manual {verb} failed: {why}"),
        );
        let why = text::truncate(why.lines().next().unwrap_or_default(), MAX_ERROR_REPLY);
        self.notice(reply_room.to_owned(), format!("{verb} of {user} failed: {why}"), None);
    }

    /// A kick or ban was done. A kick with a moderator's ban pending only clears the way
    /// for the ban, which then finishes the entry.
    fn on_removed(&mut self, join: &JoinRef, banned: bool, counts: bool, now: i64) {
        let Some(key) = self.matches(join, Phase::Removing) else {
            // Passed or dropped in the same instant: the removal still happened, but only
            // counts toward a ban if the user is still tracked (a rejoin).
            if counts && self.entries.contains_key(&(join.room.clone(), join.user.clone())) {
                self.record_kick(&join.room, &join.user, now);
            }
            let kind = if banned { "banned" } else { "kicked" };
            self.write(|s| s.record_stat(now, &join.room, kind));
            self.audit_record(Level::Warn, kind, Some(&join.room), Some(&join.user), "raced with a pass");
            return;
        };
        let Some(e) = self.entries.get_mut(&key) else { return };
        if !banned && e.will_ban() {
            e.p.extra.removal = RemoveState::Landed;
            self.send_removal(&key, true);
        } else {
            self.finish(&key, Resolution::Removed { banned });
        }
    }

    /// A kick found the user not joined. Bans skip that check, so a moderator's ban still
    /// goes out. If an earlier request was sent, it landed and only its result was lost:
    /// finish as a kick. Otherwise the user left, and the tombstone keeps their clock.
    fn on_not_member(&mut self, join: &JoinRef, now: i64) {
        let Some(key) = self.matches(join, Phase::Removing) else { return };
        let Some(e) = self.entries.get_mut(&key) else { return };
        e.p.extra.removal = e.p.extra.removal.unsent();
        if e.will_ban() {
            self.send_removal(&key, true);
        } else if e.p.extra.removal.may_have_landed() {
            self.finish(&key, Resolution::Removed { banned: false });
        } else {
            self.mark_left(&key, now);
            self.reschedule(&key, now);
        }
    }

    /// The bot may not kick or ban this user. A refused ban falls back to a kick, unless
    /// the kick already landed, which then stands as the removal.
    fn on_no_power(&mut self, join: &JoinRef, banning: bool) {
        let Some(key) = self.matches(join, Phase::Removing) else { return };
        let Some(e) = self.entries.get_mut(&key) else { return };
        e.p.extra.removal = e.p.extra.removal.unsent();
        if !banning {
            // Bans need their own power: a moderator's queued ban still goes out.
            let ban_queued = e.will_ban();
            self.audit_record(
                Level::Error,
                "cannot kick",
                Some(&join.room),
                Some(&join.user),
                "the bot lacks power, or the user outranks it",
            );
            if ban_queued {
                self.send_removal(&key, true);
            } else {
                self.finish(&key, Resolution::Dropped("no power"));
            }
            return;
        }
        e.p.extra.cannot_ban = true;
        if e.p.extra.removal == RemoveState::Landed {
            self.audit_record(Level::Warn, "cannot ban", Some(&join.room), Some(&join.user), "kicked, not banned");
            self.finish(&key, Resolution::Removed { banned: false });
        } else {
            self.audit_record(Level::Warn, "cannot ban", Some(&join.room), Some(&join.user), "kicking instead");
            self.send_removal(&key, false);
        }
    }

    fn on_result(&mut self, res: ActionResult) {
        // After a failed write, memory is ahead of the database; the replay redoes this.
        if self.fatal.is_some() {
            return;
        }
        self.begin_tx();
        self.handle_result(res);
        self.end_batch_tx();
    }

    fn handle_result(&mut self, res: ActionResult) {
        let now = now_ms();
        match res {
            ActionResult::Verified { join, events, scan_complete, scan_exhausted } => {
                self.on_verified(&join, &events, scan_complete, scan_exhausted, now);
            }
            ActionResult::RoomScanned { room, id, events, reached } => {
                self.on_room_scanned(&room, id, &events, &reached);
            }
            ActionResult::Cancelled => {}
            ActionResult::Removed { join, banned, counts } => self.on_removed(&join, banned, counts, now),
            ActionResult::NotMember { join } => self.on_not_member(&join, now),
            ActionResult::NoPower { join, banning } => self.on_no_power(&join, banning),
            ActionResult::RemoveFailed { join, failure } => self.on_remove_failed(&join, failure, now),
            ActionResult::ChallengeSent { room, users, event_id } => self.on_challenge_sent(room, users, event_id, now),
            ActionResult::Moderated { room, user, ban, reply_room, result } => {
                self.on_moderated(&room, &user, ban, &reply_room, result);
            }
            ActionResult::NickSet { room, nick, result } => self.on_nick_set(&room, nick.as_deref(), result),
            ActionResult::VoiceGiven { room, users, result } => self.on_voice_given(&room, &users, result),
            ActionResult::MuteSet { room, on, reply_room, result } => self.on_mute_set(&room, on, &reply_room, result),
        }
    }

    /// Send one history scan per room for up to `ROOM_SCAN_USERS` live, idle entries that
    /// need one (after a sync gap or a restart), earliest deadline first. One scan per room
    /// is in flight; its result starts the next. An entry left with `needs_verify` gets its
    /// own scan at its deadline (`fire`).
    fn start_room_scans(&mut self) {
        let now = Instant::now();
        let due = self.scan_due.is_some_and(|t| t <= now);
        if !(self.scan_check || due) || self.fatal.is_some() {
            return;
        }
        // Rooms that may start a scan now; the others are looked at again at `scan_due`.
        let mut next: Option<Instant> = None;
        let ready: HashMap<OwnedRoomId, u64> = self
            .rooms
            .iter()
            .filter(|(_, st)| st.scan.is_none())
            .filter(|(_, st)| match st.scan_after {
                Some(t) if t > now => {
                    next = Some(next.map_or(t, |n| n.min(t)));
                    false
                }
                _ => true,
            })
            .map(|(r, st)| (r.clone(), st.gap_seq))
            .collect();
        // A scan in flight sets `scan_check` again when it returns.
        self.scan_check = false;
        self.scan_due = next;
        if ready.is_empty() {
            return;
        }
        let mut want: HashMap<OwnedRoomId, Vec<(i64, Key)>> = HashMap::new();
        for (key, e) in &self.entries {
            let Some(&seq) = ready.get(&key.0) else { continue };
            let scanned = e.room_scanned.as_ref().is_some_and(|(s, j)| *s == seq && *j == e.p.join_event_id);
            if e.p.needs_verify && e.p.left_at.is_none() && e.phase == Phase::Idle && !scanned {
                want.entry(key.0.clone()).or_default().push((e.p.deadline, key.clone()));
            }
        }
        for (room, mut keys) in want {
            let seq = ready[&room];
            keys.sort();
            let mut users = HashMap::new();
            let mut send = Vec::new();
            let mut id_bytes = 0;
            for (_, key) in keys.into_iter().take(ROOM_SCAN_USERS) {
                // Senders go in the URL: long (attacker-chosen) IDs must not pass proxy limits.
                id_bytes += key.1.as_str().len();
                if !send.is_empty() && id_bytes > ROOM_SCAN_ID_BYTES {
                    break;
                }
                let Some(e) = self.entries.get_mut(&key) else { continue };
                e.room_scanned = Some((seq, e.p.join_event_id.clone()));
                users.insert(key.1.clone(), e.p.join_event_id.clone());
                send.push((key.1, e.p.join_event_id.clone()));
            }
            self.next_scan_id += 1;
            let id = self.next_scan_id;
            self.room_mut(&room).scan = Some(RoomScan { id, seq, users });
            self.send(Outgoing::ScanRoom { room, id, users: send });
        }
    }

    /// A room scan came back. Every message it found counts, gap or not (`Extra::seen`
    /// stops a repeat). A reached user's `needs_verify` clears unless a gap came since the
    /// scan was sent. A user not reached (an error, a timeout or the page limit) keeps
    /// `room_scanned` set and falls back to the per-user Verify at the deadline.
    fn on_room_scanned(&mut self, room: &RoomId, id: u64, events: &[MessageEv], reached: &[OwnedUserId]) {
        let Some(st) = self.rooms.get_mut(room) else { return };
        if st.scan.as_ref().is_none_or(|s| s.id != id) {
            return;
        }
        let Some(scan) = st.scan.take() else { return };
        let gap_moved = st.gap_seq != scan.seq;
        let current = |e: &Engine, user: &OwnedUserId| {
            let key = (room.to_owned(), user.clone());
            scan.users.get(user).is_some_and(|j| e.entries.get(&key).is_some_and(|en| en.p.join_event_id == *j))
        };
        for m in events {
            if current(self, &m.sender) {
                self.apply_message(&(room.to_owned(), m.sender.clone()), m, Source::History);
            }
        }
        for user in reached.iter().filter(|_| !gap_moved) {
            let key = (room.to_owned(), user.clone());
            if !current(self, user) {
                continue;
            }
            let Some(e) = self.entries.get_mut(&key) else { continue };
            if e.p.needs_verify {
                e.p.needs_verify = false;
                self.save(&key);
            }
        }
        self.room_mut(room).scan_after = Some(Instant::now() + ROOM_SCAN_EVERY);
        self.scan_check = true;
    }

    /// The history scan for a pending user came back: apply what it found, then remove,
    /// retry or wait for room keys.
    fn on_verified(
        &mut self,
        join: &JoinRef,
        events: &[MessageEv],
        scan_complete: bool,
        scan_exhausted: bool,
        now: i64,
    ) {
        let Some(key) = self.matches(join, Phase::Verifying) else { return };
        // A gap since the Verify was sent: its scan may have missed events, so `needs_verify` stays.
        let gap_moved =
            self.entries.get(&key).is_some_and(|e| self.rooms.get(&key.0).is_none_or(|st| st.gap_seq != e.verify_seq));
        let utd: HashSet<OwnedEventId> =
            self.entries.get(&key).map(|e| e.p.extra.utd.iter().cloned().collect()).unwrap_or_default();
        let decrypted: HashSet<&OwnedEventId> = events.iter().filter(|m| !m.utd).map(|m| &m.event_id).collect();
        let still_utd: Vec<OwnedEventId> = utd.iter().filter(|id| !decrypted.contains(id)).cloned().collect();
        for m in events {
            let source = if utd.contains(&m.event_id) { Source::Redecrypted } else { Source::History };
            self.apply_message(&key, m, source);
            if !self.entries.contains_key(&key) {
                return; // passed
            }
        }
        if scan_exhausted && self.entries.get(&key).is_some_and(|e| e.p.left_at.is_none()) {
            // Over 1000 events since joining and none passed: a retry reads the same pages.
            self.audit_record(
                Level::Warn,
                "verify_exhausted",
                Some(&key.0),
                Some(&key.1),
                "history scan hit the page budget without a passing message; removing",
            );
        }
        let Some(e) = self.entries.get_mut(&key) else { return };
        if e.p.left_at.is_some() {
            // Left while we checked: handle as a tombstone, do not kick.
            self.reschedule(&key, now);
            return;
        }
        // A gap retries once only: in a raid every sync is limited, and more would spend the
        // budget that a real read error needs.
        let gap_retry = gap_moved && scan_complete && e.scan_failures == 0;
        if (!scan_complete || gap_retry) && !scan_exhausted && e.scan_failures < MAX_SCAN_RETRIES {
            // Could not read history, or a gap may hold the answer: try again rather than kick blind.
            e.scan_failures += 1;
            let at = now + policy::backoff_ms(e.scan_failures - 1);
            self.reschedule(&key, at);
            return;
        }
        if !scan_complete
            && !scan_exhausted
            && e.p.extra.fail_reason.as_deref().is_some_and(|r| r.starts_with(TIMED_OUT))
        {
            // History stayed unreadable: the user may have answered, so a timeout keeps them.
            let detail = "history unreadable; the user may have answered, so they stay";
            self.audit_record(Level::Warn, "not removed", Some(&key.0), Some(&key.1), detail);
            self.finish(&key, Resolution::Dropped("history unreadable"));
            return;
        }
        if !gap_moved {
            e.p.needs_verify = false;
        }
        if !still_utd.is_empty() && e.utd_failures < MAX_UTD_RETRIES {
            // The answer may be in a message we cannot read yet (the room
            // key arrives late, or the sender's client withheld it).
            e.utd_failures += 1;
            e.p.extra.utd = still_utd;
            let at = now + policy::backoff_ms(e.utd_failures - 1);
            if e.utd_failures == 1 {
                self.audit_record(
                    Level::Warn,
                    "cannot decrypt",
                    Some(&key.0),
                    Some(&key.1),
                    "waiting for the room key before removing; check the bot's device is verified",
                );
            }
            self.reschedule(&key, at);
            return;
        }
        if !still_utd.is_empty() && e.p.extra.fail_reason.as_deref().is_some_and(|r| r.starts_with(TIMED_OUT)) {
            // An answer may be in a message we never decrypted: a timeout keeps them.
            let detail = "messages still undecryptable; the user may have answered, so they stay";
            self.audit_record(Level::Warn, "not removed", Some(&key.0), Some(&key.1), detail);
            self.finish(&key, Resolution::Dropped("answer undecryptable"));
            return;
        }
        e.p.extra.utd.clear();
        e.scan_failures = 0;
        e.utd_failures = 0;
        self.save(&key);
        self.start_remove(&key, now);
    }

    fn on_remove_failed(&mut self, join: &JoinRef, failure: Failure, now: i64) {
        let Some(key) = self.matches(join, Phase::Removing) else { return };
        match failure {
            Failure::Permanent(why) => {
                self.audit_record(Level::Error, "remove failed", Some(&join.room), Some(&join.user), &why);
                let Some(e) = self.entries.get_mut(&key) else { return };
                e.p.extra.removal = e.p.extra.removal.unsent();
                // A moderator's ban waiting behind the failed kick goes out on its own.
                if !e.banning && e.will_ban() {
                    self.send_removal(&key, true);
                } else {
                    self.finish_removed_or_dropped(&key, "removal failed");
                }
            }
            Failure::Transient { why, sent } => {
                let Some(e) = self.entries.get_mut(&key) else { return };
                if !sent {
                    e.p.extra.removal = e.p.extra.removal.unsent();
                }
                e.p.extra.remove_failures += 1;
                if e.p.extra.remove_failures >= MAX_REMOVE_FAILURES {
                    self.audit_record(Level::Error, "gave up", Some(&join.room), Some(&join.user), &why);
                    self.finish_removed_or_dropped(&key, "too many failures");
                } else {
                    tracing::warn!(room = %join.room, user = %join.user, error = %why, "removal failed; retrying");
                    let at = now + policy::backoff_ms(e.p.extra.remove_failures - 1);
                    self.reschedule(&key, at);
                }
            }
            Failure::RateLimited { retry_after_ms } => {
                let Some(e) = self.entries.get_mut(&key) else { return };
                // The server refused it, so nothing went out.
                e.p.extra.removal = e.p.extra.removal.unsent();
                let first = e.limited_since == 0;
                if first {
                    e.limited_since = now;
                }
                if now.saturating_sub(e.limited_since) >= ms(MAX_RATE_LIMITED) {
                    self.audit_record(
                        Level::Error,
                        "gave up",
                        Some(&join.room),
                        Some(&join.user),
                        "rate limited (HTTP 429) for an hour; exempt the bot from rate limits",
                    );
                    self.finish_removed_or_dropped(&key, "rate limited too long");
                    return;
                }
                // One warning per removal; a raid retries many times.
                if first {
                    tracing::warn!(room = %join.room, user = %join.user, retry_after_ms, "removal rate limited (HTTP 429); retrying after the server's delay");
                } else {
                    tracing::debug!(room = %join.room, user = %join.user, retry_after_ms, "removal still rate limited");
                }
                let jitter = getrandom::u32().unwrap_or(0);
                let at = now + policy::rate_limit_delay_ms(retry_after_ms, jitter);
                self.reschedule(&key, at);
            }
        }
    }

    /// Stop trying to remove a user: a kick that may have landed still stands as the
    /// removal, else the entry is dropped for `why`.
    fn finish_removed_or_dropped(&mut self, key: &Key, why: &'static str) {
        let landed = self.entries.get(key).is_some_and(|e| e.p.extra.removal.may_have_landed());
        let how = if landed { Resolution::Removed { banned: false } } else { Resolution::Dropped(why) };
        self.finish(key, how);
    }

    fn on_challenge_sent(&mut self, room: OwnedRoomId, users: Vec<Notified>, event_id: Option<OwnedEventId>, now: i64) {
        let Some(event_id) = event_id else {
            self.audit_record(Level::Warn, "notice failed", Some(&room), None, "could not post the challenge");
            let policy = self.policy(&room);
            if !self.is_watched(&room) || !policy.enabled || !policy.notify || self.cfg.dry(&policy) {
                return;
            }
            for (user, join) in users {
                let key = (room.clone(), user);
                if let Some(e) = self.entries.get_mut(&key)
                    && e.p.join_event_id == join
                    && e.p.left_at.is_none()
                    && e.p.challenge_event_id.is_none()
                    && !e.p.extra.overflow
                    && e.p.extra.challenge_retries < MAX_CHALLENGE_RETRIES
                {
                    e.p.extra.challenge_retries += 1;
                    self.save(&key);
                    self.queue_challenge(&key);
                }
            }
            return;
        };
        let mut live = 0;
        for (user, join) in users {
            let key = (room.clone(), user);
            if let Some(e) = self.entries.get_mut(&key)
                && e.p.join_event_id == join
                && e.p.left_at.is_none()
                && e.p.challenge_event_id.is_none()
            {
                e.p.challenge_event_id = Some(event_id.clone());
                e.p.extra.notified_at = now;
                live += 1;
                self.save(&key);
            }
        }
        if live > 0 {
            *self.challenge_refs.entry(event_id.clone()).or_default() += live;
        }
        if live == 0 && self.policy(&room).redact_challenge {
            self.send(Outgoing::Redact { room, ids: vec![event_id], reason: "room check finished" });
        }
    }

    fn finish(&mut self, key: &Key, how: Resolution) {
        let Some(mut e) = self.detach(key, matches!(how, Resolution::Unwatched)) else { return };
        let policy = self.policy(&key.0);
        let now = now_ms();
        match &how {
            Resolution::Passed(by) => {
                // An exemption is its own record: `unexempt` must end it, and it holds in this room only.
                let remember = policy.remember_passed && !matches!(by, PassedBy::Exempted(_));
                if remember {
                    self.record_passed(&key.0, &key.1, now);
                }
                let dur = now.saturating_sub(e.p.joined_at);
                let detail = match by {
                    PassedBy::Answered => {
                        let elapsed = Human(Duration::from_millis(u64::try_from(dur).unwrap_or(0)));
                        format!("answered in {elapsed} (mode {})", e.p.mode.as_str())
                    }
                    PassedBy::Promoted => "was given power".to_owned(),
                    PassedBy::LetIn(actor) => format!("let in by {actor}"),
                    PassedBy::Exempted(actor) => format!("exempted by {actor}"),
                };
                self.write(|s| s.record_stat(now, &key.0, "passed"));
                self.audit_record(Level::Info, "passed", Some(&key.0), Some(&key.1), &detail);
                // Only someone who answered is welcomed; a moderator's pass needs no message.
                if matches!(by, PassedBy::Answered) && policy.pass_template.is_some() && !self.cfg.dry(&policy) {
                    let st = self.room_mut(&key.0);
                    st.welcome.get_or_insert_with(|| ChallengeQueue::from_users(Vec::new())).push(key.1.clone(), ());
                }
                if remember {
                    self.propagate_pass(&key.0, &key.1);
                }
            }
            Resolution::PassedElsewhere { from_room } => {
                let detail = format!("passed in {}", self.room_display(from_room));
                self.write(|s| s.record_stat(now, &key.0, "passed"));
                self.audit_record(Level::Info, "passed", Some(&key.0), Some(&key.1), &detail);
                if policy.cross_room_pass_template.is_some() && !self.cfg.dry(&policy) {
                    self.queue_cross_welcome(&key.0, &key.1, Some(from_room.clone()));
                }
            }
            Resolution::Removed { banned } => {
                // A moderator's `kick`/`ban` command (see `moderate_user`) counts as removal by another.
                let by_moderator =
                    e.p.extra
                        .fail_reason
                        .as_deref()
                        .is_some_and(|r| r.starts_with("kicked by ") || r.starts_with("banned by "));
                if by_moderator {
                    self.redact_seen(key, &mut e.p.extra);
                }
                if !e.p.extra.overflow {
                    self.record_kick(&key.0, &key.1, now);
                }
                let kind = if *banned { "banned" } else { "kicked" };
                let detail = e.p.extra.fail_reason.as_deref().unwrap_or("");
                self.write(|s| s.record_stat(now, &key.0, kind));
                self.audit_record(Level::Info, kind, Some(&key.0), Some(&key.1), detail);
            }
            Resolution::Dropped(why) => tracing::debug!(room = %key.0, user = %key.1, why, "dropped pending"),
            Resolution::Unwatched => tracing::debug!(room = %key.0, user = %key.1, "dropped pending, room not watched"),
        }
        if matches!(how, Resolution::Passed(_) | Resolution::PassedElsewhere { .. }) {
            self.queue_voice(&key.0, &key.1);
        }
        self.dequeue_challenge(key);
        // The row keeps its notice and replies for a room that returns.
        if self.cfg.dry(&policy) || matches!(how, Resolution::Unwatched) {
            return;
        }
        let can_redact = self.can_redact(&key.0);
        if can_redact && policy.redact_replies && !e.p.extra.replies.is_empty() {
            self.send(Outgoing::Redact { room: key.0.clone(), ids: e.p.extra.replies, reason: "room check" });
        }
        if can_redact
            && policy.redact_challenge
            && let Some(c) = e.p.challenge_event_id
        {
            self.redact_challenge_if_unused(&key.0, c);
        }
    }

    /// Give a user who passed voice. The table keeps them until it is done, across restarts;
    /// `levels::add_voice` leaves the room alone when it is not muted.
    fn queue_voice(&mut self, room: &RoomId, user: &UserId) {
        let policy = self.policy(room);
        if policy.mode != Mode::React || self.cfg.dry(&policy) {
            return;
        }
        self.write(|s| s.add_voice_due(room, user));
        self.room_mut(room).voice.idle = false;
    }

    /// Send one voice request per room for everyone waiting there. Those who pass while it
    /// is out go in the next one, so a raid costs few state events.
    fn flush_voice(&mut self) {
        // In every room: a past time left in one that is no longer in mode react would keep
        // `next_wake` at zero.
        let now = Instant::now();
        for st in self.rooms.values_mut() {
            st.voice.retry_at = st.voice.retry_at.filter(|t| *t > now);
        }
        let ready: Vec<OwnedRoomId> = self
            .rooms
            .iter()
            .filter(|(_, st)| !st.voice.idle && !st.voice.sending && st.voice.retry_at.is_none())
            .filter(|(_, st)| {
                st.conf.as_ref().is_some_and(|c| c.policy.mode == Mode::React && !self.cfg.dry(&c.policy))
            })
            .map(|(r, _)| r.clone())
            .collect();
        for room in ready {
            let Some(users) = self.try_write(|s| s.voice_due(&room)) else { return };
            let voice = &mut self.room_mut(&room).voice;
            voice.idle = users.is_empty();
            voice.sending = !users.is_empty();
            if !users.is_empty() {
                self.send(Outgoing::GiveVoice { room, users });
            }
        }
    }

    /// A failure keeps the users and is tried again until it works: they cannot post without
    /// voice. The first failure in a row goes to the log room.
    fn on_voice_given(&mut self, room: &RoomId, users: &[OwnedUserId], result: Result<Vec<OwnedUserId>, Failure>) {
        const NAMED: usize = 10;
        let voice = &mut self.room_mut(room).voice;
        voice.sending = false;
        let (why, wait_ms) = match result {
            Ok(given) => {
                voice.failures = 0;
                for user in users {
                    self.write(|s| s.remove_voice_due(room, user));
                }
                if !given.is_empty() {
                    let mut names = given.iter().take(NAMED).map(|u| u.as_str()).collect::<Vec<_>>().join(", ");
                    if given.len() > NAMED {
                        let _ = write!(names, " and {} more", given.len() - NAMED);
                    }
                    self.audit_record(Level::Info, "voice", Some(room), None, &format!("given to {names}"));
                }
                return;
            }
            Err(Failure::RateLimited { retry_after_ms }) => {
                ("rate limited".to_owned(), policy::retry_wait_ms(retry_after_ms))
            }
            Err(Failure::Permanent(why) | Failure::Transient { why, .. }) => {
                (why, u64::try_from(policy::backoff_ms(voice.failures)).unwrap_or(0))
            }
        };
        voice.failures = voice.failures.saturating_add(1);
        voice.retry_at = Some(Instant::now() + Duration::from_millis(wait_ms));
        let first = voice.failures == 1;
        tracing::warn!(room = %room, error = %why, "giving voice failed");
        if first {
            let detail =
                format!("could not give voice to {} user(s), who cannot post; trying again: {why}", users.len());
            self.audit_record(Level::Error, "voice", Some(room), None, &detail);
        }
    }

    /// The `mute` command's request came back: answered where the command came from.
    fn on_mute_set(&mut self, room: &RoomId, on: bool, reply_room: &RoomId, result: Result<bool, Failure>) {
        let state = if on { "muted until they pass" } else { "not muted" };
        let (level, detail) = match result {
            Ok(true) => (Level::Info, format!("newcomers are now {state}")),
            Ok(false) => (Level::Info, format!("newcomers were already {state}")),
            Err(Failure::Permanent(why) | Failure::Transient { why, .. }) => {
                (Level::Error, format!("the power levels were not changed: {why}"))
            }
            Err(Failure::RateLimited { .. }) => {
                (Level::Error, "the power levels were not changed: rate limited; try again".to_owned())
            }
        };
        self.audit_record(level, "mute", Some(room), None, &detail);
        let reply = format!("mute in {}: {}", self.room_display(room), text::truncate(&detail, MAX_ERROR_REPLY));
        self.notice(reply_room.to_owned(), reply, None);
    }

    /// The built-in notice of a mode in this room.
    fn builtin_notice(&self, room: &RoomId, mode: Mode) -> &'static str {
        default_template(mode, self.rooms.get(room).is_some_and(|st| st.muted))
    }

    /// Redact a challenge notice once no entry (tombstones included: a rejoiner may
    /// still need the code) refers to it.
    fn redact_challenge_if_unused(&mut self, room: &RoomId, c: OwnedEventId) {
        let policy = self.policy(room);
        let can_redact = self.can_redact(room);
        if self.cfg.dry(&policy) || !policy.redact_challenge || !can_redact {
            return;
        }
        if !self.challenge_refs.contains_key(&c) {
            self.send(Outgoing::Redact { room: room.to_owned(), ids: vec![c], reason: "room check finished" });
        }
    }

    fn unref_challenge(&mut self, c: &EventId) {
        if let Some(n) = self.challenge_refs.get_mut(c) {
            *n -= 1;
            if *n == 0 {
                self.challenge_refs.remove(c);
            }
        }
    }

    fn dequeue_challenge(&mut self, key: &Key) {
        if let Some(q) = self.rooms.get_mut(&key.0).and_then(|st| st.queue.as_mut()) {
            q.drop_user(&key.1);
        }
    }

    fn queue_challenge(&mut self, key: &Key) {
        self.room_mut(&key.0)
            .queue
            .get_or_insert_with(|| ChallengeQueue::from_users(Vec::new()))
            .push(key.1.clone(), ());
    }

    fn queue_cross_welcome(&mut self, room: &RoomId, user: &UserId, from_room: Option<OwnedRoomId>) {
        let cooldown = Duration::from_millis(u64::try_from(RENOTIFY_MS).unwrap_or(600_000));
        let now = Instant::now();
        let st = self.room_mut(room);
        if st.cross_greeted.get(user).is_some_and(|at| now.saturating_duration_since(*at) < cooldown) {
            return;
        }
        st.cross_greeted.retain(|_, at| now.saturating_duration_since(*at) < cooldown);
        if st.cross_greeted.len() >= MAX_CROSS_GREETED
            && let Some(oldest) = st.cross_greeted.iter().min_by_key(|(_, at)| **at).map(|(u, _)| u.clone())
        {
            st.cross_greeted.remove(&oldest);
        }
        st.cross_greeted.insert(user.to_owned(), now);
        st.cross_welcome.get_or_insert_with(|| ChallengeQueue::new(Vec::new())).push(user.to_owned(), from_room);
    }

    /// A pass releases the user in every room that trusts `source_room`, also after a timeout
    /// there, until the removal request is out.
    fn propagate_pass(&mut self, source_room: &RoomId, user: &UserId) {
        let targets: Vec<(OwnedRoomId, bool)> = self
            .entries
            .iter()
            .filter(|((other_room, entry_user), e)| {
                other_room != source_room
                    && entry_user == user
                    && e.phase != Phase::Removing
                    && e.p.extra.fail_reason.as_deref().is_none_or(|r| r.starts_with(TIMED_OUT))
                    && !e.p.extra.overflow
                    && !e.p.extra.force_ban
                    && self.is_watched(other_room)
                    && self.policy(other_room).trusts_pass_from(other_room, source_room)
            })
            .map(|((other_room, _), e)| (other_room.clone(), e.p.left_at.is_some()))
            .collect();
        for (other_room, is_tombstone) in targets {
            let other_key = (other_room, user.to_owned());
            if is_tombstone {
                self.finish_removed_or_dropped(&other_key, "passed in another room");
            } else {
                self.finish(&other_key, Resolution::PassedElsewhere { from_room: source_room.to_owned() });
            }
        }
    }

    /// Record a command's event ID; false if it was already handled or the ID could not be
    /// saved. A sync replayed after a crash then does not run a command twice.
    pub(super) fn first_time_command(&mut self, id: &EventId) -> bool {
        if self.recent_commands.iter().any(|c| c == id) {
            return false;
        }
        if self.recent_commands.len() >= RECENT_COMMANDS {
            self.recent_commands.pop_front();
        }
        self.recent_commands.push_back(id.to_owned());
        let text = serde_json::to_string(&self.recent_commands).unwrap_or_default();
        self.try_write(|s| s.set_meta("recent_commands", &text)).is_some()
    }

    fn flush_challenges(&mut self) {
        if self.fatal.is_some() {
            return;
        }
        let window = self.batch_window();
        let due: Vec<OwnedRoomId> = self
            .rooms
            .iter()
            .filter(|(_, st)| st.queue.as_ref().is_some_and(|q| q.since.elapsed() >= window))
            .map(|(r, _)| r.clone())
            .collect();
        let now = now_ms();
        let batch_window_ms = i64::try_from(window.as_millis()).unwrap_or(2000);
        for room in due {
            let Some(mut q) = self.room_mut(&room).queue.take() else { continue };
            let (waited, deferred) = (q.since.elapsed(), std::mem::take(&mut q.deferred));
            let users = q.into_users();
            let policy = self.policy(&room);
            self.extend_deferred(&room, &deferred, ms(waited), ms(policy.timeout), now);
            // Disabled, unwatched, notify off, or dry run: nothing goes out.
            if !self.is_watched(&room) || !policy.enabled || !policy.notify || self.cfg.dry(&policy) {
                continue;
            }
            let (sends, later) = self.plan_notices(&room, &users, &policy, now, batch_window_ms);
            for (body, html, users, mention) in sends {
                self.send(Outgoing::Challenge { room: room.clone(), body, html, users, mention });
            }
            if !later.is_empty() {
                let mut q = ChallengeQueue::from_users(later.clone());
                q.deferred = later;
                self.room_mut(&room).queue = Some(q);
            }
        }
        self.flush_welcomes(window);
        self.flush_cross_welcomes(window);
    }

    /// Post the pass messages that waited a batch window: one per `CHALLENGE_CHUNK` users,
    /// at most `MAX_WELCOMES_PER_WINDOW` per room; the rest wait for the next window.
    fn flush_welcomes(&mut self, window: Duration) {
        let due: Vec<OwnedRoomId> = self
            .rooms
            .iter()
            .filter(|(_, st)| st.welcome.as_ref().is_some_and(|q| q.since.elapsed() >= window))
            .map(|(r, _)| r.clone())
            .collect();
        for room in due {
            let Some(q) = self.room_mut(&room).welcome.take() else { continue };
            let users = q.into_users();
            let policy = self.policy(&room);
            // Turned off, unwatched or put in dry run since: nothing is posted.
            let Some(template) = policy.pass_template.as_deref().filter(|_| self.is_watched(&room)) else { continue };
            if self.cfg.dry(&policy) {
                continue;
            }
            let mut rest = users.as_slice();
            for _ in 0..MAX_WELCOMES_PER_WINDOW {
                if rest.is_empty() {
                    break;
                }
                let (chunk, tail) = rest.split_at(welcome_chunk_len(template, rest));
                rest = tail;
                let (body, html) = render_welcome(template, chunk);
                self.send(Outgoing::Welcome { room: room.clone(), body, html, users: chunk.to_vec() });
            }
            let later = rest.to_vec();
            if !later.is_empty() {
                self.room_mut(&room).welcome = Some(ChallengeQueue::from_users(later));
            }
        }
    }

    fn flush_cross_welcomes(&mut self, window: Duration) {
        let due: Vec<OwnedRoomId> = self
            .rooms
            .iter()
            .filter(|(_, st)| st.cross_welcome.as_ref().is_some_and(|q| q.since.elapsed() >= window))
            .map(|(r, _)| r.clone())
            .collect();
        for room in due {
            let Some(q) = self.room_mut(&room).cross_welcome.take() else { continue };
            let entries = q.into_entries();
            let policy = self.policy(&room);
            let Some(template) = policy
                .cross_room_pass_template
                .as_deref()
                .filter(|_| self.is_watched(&room) && policy.cross_room_pass != config::CrossRoomPass::Off)
            else {
                continue;
            };
            if self.cfg.dry(&policy) {
                continue;
            }
            let by_source = template.contains("{from_room}");
            let groups: Vec<(Option<OwnedRoomId>, Vec<OwnedUserId>)> = if by_source {
                let mut groups: Vec<(Option<OwnedRoomId>, Vec<OwnedUserId>)> = Vec::new();
                for (u, src) in entries {
                    if let Some((_, users)) = groups.iter_mut().find(|(k, _)| *k == src) {
                        users.push(u);
                    } else {
                        groups.push((src, vec![u]));
                    }
                }
                groups
            } else {
                vec![(None, entries.into_iter().map(|(u, _)| u).collect())]
            };
            let mut sent = 0usize;
            let mut later: Vec<(OwnedUserId, Option<OwnedRoomId>)> = Vec::new();
            for (src, users) in groups {
                let from_label = if by_source {
                    src.as_deref()
                        .map_or_else(|| "another room".to_owned(), |s| report::one_line(&self.room_display(s), 80))
                } else {
                    String::new()
                };
                let mut rest = users.as_slice();
                while !rest.is_empty() && sent < MAX_WELCOMES_PER_WINDOW {
                    let (chunk, tail) = rest.split_at(cross_welcome_chunk_len(template, &from_label, rest));
                    rest = tail;
                    let (body, html) = render_cross_welcome_batch(template, &from_label, chunk);
                    self.send(Outgoing::Welcome { room: room.clone(), body, html, users: chunk.to_vec() });
                    sent += 1;
                }
                later.extend(rest.iter().map(|u| (u.clone(), src.clone())));
            }
            if !later.is_empty() {
                self.room_mut(&room).cross_welcome = Some(ChallengeQueue::new(later));
            }
        }
    }

    /// The notices for the users of one room whose challenge is due, and the code users
    /// whose notice waits for the next window. Many joiners in mode any, count or phrase
    /// share one generic notice; codes are per user, so those notices name them. In mode
    /// react each user gets a notice of their own, unless more wait than one window can post.
    fn plan_notices(
        &self,
        room: &RoomId,
        users: &[OwnedUserId],
        policy: &Policy,
        now: i64,
        batch_window_ms: i64,
    ) -> (Vec<PlannedNotice>, Vec<OwnedUserId>) {
        let live: Vec<&Entry> = users
            .iter()
            .filter_map(|u| self.entries.get(&(room.to_owned(), u.clone())))
            .filter(|e| e.p.left_at.is_none() && e.phase == Phase::Idle)
            .collect();
        let mut sends: Vec<PlannedNotice> = Vec::new();
        let mut named: Vec<&Entry> = Vec::new();
        for mode in [Mode::Any, Mode::Count, Mode::Phrase] {
            let group: Vec<&Entry> = live.iter().copied().filter(|e| e.p.mode == mode).collect();
            if group.len() > CHALLENGE_CHUNK {
                // Many joiners at once (a raid): one generic notice that names nobody.
                let users = group.iter().map(|e| notified(e)).collect();
                let (plain, html) = generic_notice(&group, policy, now, batch_window_ms);
                sends.push((plain, Some(html), users, false));
            } else {
                named.extend(group);
            }
        }
        named.extend(live.iter().copied().filter(|e| matches!(e.p.mode, Mode::Code | Mode::React)));
        // Codes are per user, so those notices must name them; bound how many go out.
        let rendered: Vec<(&Entry, String, String)> = named
            .iter()
            .map(|e| {
                let left_ms = e.time_left_ms(now, batch_window_ms);
                let left = Duration::from_secs(left_ms.div_ceil(1000)).max(Duration::from_secs(1));
                let left_str = Human(left).to_string();
                let builtin = self.builtin_notice(room, e.p.mode);
                let template = policy.notice_template.as_deref().unwrap_or(builtin);
                let phrase = e.p.extra.phrase.as_deref().or(policy.phrase.as_deref()).unwrap_or("");
                let code = e.p.code.as_deref().unwrap_or("(unavailable)");
                let plain = text::render(template, e.p.user.as_str(), code, &left_str, phrase, e.p.required);
                let html = render_challenge_html(
                    policy.notice_template.as_deref(),
                    builtin,
                    e.p.user.as_str(),
                    e.p.code.as_deref(),
                    &left_str,
                    phrase,
                    e.p.required,
                );
                (*e, plain, html)
            })
            .collect();
        let own_notice = named.iter().filter(|e| e.p.mode == Mode::React).count() <= MAX_CODE_NOTICES_PER_WINDOW;
        let mut later = Vec::new();
        let mut code_notices = 0;
        let mut rest = rendered.as_slice();
        while !rest.is_empty() {
            let alone = |r: &(&Entry, String, String)| own_notice && r.0.p.mode == Mode::React;
            let shared = rest.iter().position(alone).unwrap_or(rest.len());
            let (chunk, tail) = rest.split_at(notice_chunk_len(&rest[..shared]).max(1));
            rest = tail;
            if chunk.iter().any(|(e, ..)| matches!(e.p.mode, Mode::Code | Mode::React)) {
                if code_notices >= MAX_CODE_NOTICES_PER_WINDOW {
                    later.extend(chunk.iter().map(|(e, ..)| e.p.user.clone()));
                    continue;
                }
                code_notices += 1;
            }
            sends.push((
                chunk.iter().map(|(_, l, _)| l.as_str()).collect::<Vec<_>>().join("\n"),
                Some(chunk.iter().map(|(.., h)| h.as_str()).collect::<Vec<_>>().join("<br>\n")),
                chunk.iter().map(|(e, ..)| notified(e)).collect(),
                true,
            ));
        }
        (sends, later)
    }

    /// Give code joiners whose notice was held back the time it waited, so the notice
    /// leaves them at most a full timeout.
    fn extend_deferred(&mut self, room: &RoomId, users: &[OwnedUserId], waited: i64, timeout: i64, now: i64) {
        for user in users {
            let key = (room.to_owned(), user.clone());
            let Some(e) = self.entries.get(&key) else { continue };
            if e.phase != Phase::Idle || e.p.left_at.is_some() || e.p.challenge_event_id.is_some() {
                continue;
            }
            let d = e.p.deadline;
            let extended = d.saturating_add(waited).min(now.saturating_add(timeout)).max(d);
            if extended > d {
                self.reschedule(&key, extended);
            }
        }
    }
}

/// One notice for many joiners in mode any, count or phrase. It names nobody and
/// gives the shortest time any of them has left.
fn generic_notice(entries: &[&Entry], policy: &Policy, now: i64, batch_window_ms: i64) -> (String, String) {
    let left_ms = entries.iter().map(|e| e.time_left_ms(now, batch_window_ms)).min().unwrap_or(0);
    let left = Human(Duration::from_secs(left_ms.div_ceil(1000).max(1))).to_string();
    let count = entries.iter().map(|e| e.p.required).max().unwrap_or(1);
    let mode = entries.first().map_or(Mode::Any, |e| e.p.mode);
    let phrase = policy.phrase.as_deref().or_else(|| entries.iter().find_map(|e| e.p.extra.phrase.as_deref()));
    group_notice(policy, mode, &left, count, phrase)
}

/// The group notice's plain and HTML text: the room's `group_notice_template`, else the
/// built-in text of `mode`.
fn group_notice(policy: &Policy, mode: Mode, left: &str, count: u32, phrase: Option<&str>) -> (String, String) {
    if let Some(t) = &policy.group_notice_template {
        let ph = phrase.unwrap_or("");
        let plain = text::render(t, "", "", left, ph, count);
        let html = text::render(
            &crate::audit::html_escape(t),
            "",
            "",
            &crate::audit::html_escape(left),
            &crate::audit::html_escape(ph),
            count,
        );
        return (plain, html);
    }
    let (plain, html) = match (mode, phrase) {
        (Mode::Count, _) => (
            format!(
                "Welcome, new members! Please send {count} messages within {left}, or you will be removed from the room."
            ),
            format!(
                "Welcome, new members! Please send <b>{count}</b> messages within <b>{left}</b>, or you will be removed from the room."
            ),
        ),
        (Mode::Phrase, Some(ph)) => {
            let ph_esc = crate::audit::html_escape(ph);
            (
                format!("Welcome, new members! To stay, send this exact message within {left}: {ph}"),
                format!(
                    "Welcome, new members! To stay, send this exact message within <b>{left}</b>: <code>{ph_esc}</code>"
                ),
            )
        }
        _ => (
            format!("Welcome, new members! Please send a message within {left}, or you will be removed from the room."),
            format!(
                "Welcome, new members! Please send a message within <b>{left}</b>, or you will be removed from the room."
            ),
        ),
    };
    (plain, html)
}

/// The notice as HTML. A built-in template is the plain one with its values emphasised.
fn render_challenge_html(
    template: Option<&str>,
    builtin: &str,
    user: &str,
    code: Option<&str>,
    timeout: &str,
    phrase: &str,
    count: u32,
) -> String {
    use crate::audit::html_escape;
    let template = match template {
        Some(custom) => html_escape(custom),
        None => builtin
            .replace("{timeout}", "<b>{timeout}</b>")
            .replace("{count}", "<b>{count}</b>")
            .replace("{phrase}", "<code>{phrase}</code>")
            .replace("{code}", "<code><b>{code}</b></code>")
            .replace("{emoji}", "<b>{emoji}</b>"),
    };
    let code = html_escape(code.unwrap_or("(unavailable)"));
    text::render(&template, &html_escape(user), &code, &html_escape(timeout), &html_escape(phrase), count)
}

fn chunk_len_by_user(mut bytes: usize, per_user: usize, users: &[OwnedUserId]) -> usize {
    let mut n = 0;
    for u in users.iter().take(CHALLENGE_CHUNK) {
        bytes = bytes.saturating_add(per_user.saturating_mul(u.as_str().len() + 2));
        if n > 0 && bytes > MAX_WELCOME_BYTES {
            break;
        }
        n += 1;
    }
    n.max(1).min(users.len())
}

/// How many of `users` the next pass message names: up to `CHALLENGE_CHUNK`, fewer when
/// the text would pass `MAX_WELCOME_BYTES`, never none.
fn welcome_chunk_len(template: &str, users: &[OwnedUserId]) -> usize {
    chunk_len_by_user(template.len(), template.matches("{user}").count(), users)
}

/// How many of `rendered` (entry, plain line, HTML line) the next named notice holds: up to
/// `CHALLENGE_CHUNK`, fewer when plain plus HTML would pass `MAX_WELCOME_BYTES`, never none.
fn notice_chunk_len<T>(rendered: &[(T, String, String)]) -> usize {
    let mut bytes = 0usize;
    let mut n = 0;
    for (_, plain, html) in rendered.iter().take(CHALLENGE_CHUNK) {
        bytes = bytes.saturating_add(plain.len() + html.len() + 5);
        if n > 0 && bytes > MAX_WELCOME_BYTES {
            break;
        }
        n += 1;
    }
    n.max(1).min(rendered.len())
}

/// A pass message naming `users`: `{user}` becomes their IDs, comma-separated.
fn render_welcome(template: &str, users: &[OwnedUserId]) -> (String, String) {
    use crate::audit::html_escape;
    let names = users.iter().map(|u| u.as_str()).collect::<Vec<_>>().join(", ");
    (text::render_user(template, &names), text::render_user(&html_escape(template), &html_escape(&names)))
}

fn cross_welcome_chunk_len(template: &str, from_room: &str, users: &[OwnedUserId]) -> usize {
    let base = template.len().saturating_add(template.matches("{from_room}").count().saturating_mul(from_room.len()));
    chunk_len_by_user(base, template.matches("{user}").count(), users)
}

fn render_cross_welcome_batch(template: &str, from_room: &str, users: &[OwnedUserId]) -> (String, String) {
    use crate::audit::html_escape;
    let names = users.iter().map(|u| u.as_str()).collect::<Vec<_>>().join(", ");
    (
        text::render_cross_welcome(template, &names, from_room),
        text::render_cross_welcome(&html_escape(template), &html_escape(&names), &html_escape(from_room)),
    )
}

fn default_template(mode: Mode, muted: bool) -> &'static str {
    match mode {
        Mode::Any => "{user}: welcome! Please send a message within {timeout}, or you will be removed from the room.",
        Mode::Count => {
            "{user}: welcome! Please send {count} messages within {timeout}, or you will be removed from the room."
        }
        Mode::Phrase => "{user}: welcome! To stay, send this exact message within {timeout}: {phrase}",
        Mode::Code => "{user}: welcome! To stay, send the code {code} within {timeout}.",
        Mode::React if muted => {
            "Welcome {user}, react to this message with the {emoji} emoji within {timeout} to be given voice, or you will be removed from the room."
        }
        Mode::React => {
            "Welcome {user}, react to this message with the {emoji} emoji within {timeout}, or you will be removed from the room."
        }
    }
}

#[cfg(test)]
mod tests;
