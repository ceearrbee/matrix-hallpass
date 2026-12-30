// SPDX-License-Identifier: AGPL-3.0-or-later
//! Requests to the homeserver. Each runs as its own task behind a shared semaphore
//! and reports back to the engine over a channel.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use matrix_sdk::attachment::{AttachmentConfig, AttachmentInfo, BaseFileInfo};
use matrix_sdk::deserialized_responses::TimelineEvent;
use matrix_sdk::room::MessagesOptions;
use matrix_sdk::room::Room;
use matrix_sdk::ruma::api::client::membership::leave_room;
use matrix_sdk::ruma::api::client::state::get_state_event_for_key;
use matrix_sdk::ruma::api::error::{ErrorKind, RetryAfter};
use matrix_sdk::ruma::events::room::member::{MembershipState, RoomMemberEventContent};
use matrix_sdk::ruma::events::room::message::RoomMessageEventContent;
use matrix_sdk::ruma::events::{Mentions, StateEventType};
use matrix_sdk::ruma::{OwnedEventId, OwnedRoomId, OwnedServerName, OwnedUserId, RoomId, UInt, UserId};
use matrix_sdk::{Client, RoomState};
use tokio::sync::{Semaphore, mpsc, watch};

use crate::events::{self, Ev, MessageEv};
use crate::levels;
use crate::policy::{DEFAULT_RETRY_AFTER_MS, retry_wait_ms};

/// Identifies one request for one pending join, so a late result for an old join or an
/// older attempt is dropped.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct JoinRef {
    pub room: OwnedRoomId,
    pub user: OwnedUserId,
    pub join_event_id: OwnedEventId,
    /// Counts the requests the engine has sent for this entry; the result carries it back.
    pub attempt: u32,
}

/// A user a notice is for, with the join event it is for: a notice posted for an
/// earlier join of the same user must not attach to a later one.
pub type Notified = (OwnedUserId, OwnedEventId);

#[derive(Clone, Debug, PartialEq)]
pub enum Failure {
    /// Retrying will not help (forbidden, not found, bad request).
    Permanent(String),
    /// Server or network error. `sent` is false when a check failed before the request left.
    Transient { why: String, sent: bool },
    /// HTTP 429 that outlasted the SDK's own retries. `retry_after_ms` is the
    /// server's hint, if it gave one.
    RateLimited { retry_after_ms: Option<u64> },
}

/// What the SDK store knows of a room, for `rooms`. Local reads only.
#[derive(Clone, Debug, Default)]
pub struct RoomFacts {
    /// The room's own name, set by its moderators.
    pub name: Option<String>,
    pub alias: Option<String>,
    /// The bot's membership; `None` when the SDK does not know the room.
    pub bot_state: Option<&'static str>,
    pub members: Option<u64>,
}

#[derive(Debug)]
pub enum ActionResult {
    Verified {
        join: JoinRef,
        events: Vec<MessageEv>,
        scan_complete: bool,
        scan_exhausted: bool,
    },
    /// A room scan (`scan_room`) came back: the users' messages since their join, and the
    /// users it reached; for the others it saw only newer messages.
    RoomScanned {
        room: OwnedRoomId,
        id: u64,
        events: Vec<MessageEv>,
        reached: Vec<OwnedUserId>,
    },
    Removed {
        join: JoinRef,
        banned: bool,
        /// False for raid-overflow removals, which never count toward a ban.
        counts: bool,
    },
    /// The user passed while the removal waited; nothing was done.
    Cancelled,
    NotMember {
        join: JoinRef,
    },
    NoPower {
        join: JoinRef,
        banning: bool,
    },
    RemoveFailed {
        join: JoinRef,
        failure: Failure,
    },
    ChallengeSent {
        room: OwnedRoomId,
        users: Vec<Notified>,
        event_id: Option<OwnedEventId>,
    },
    /// A moderator's kick or ban of a user who is not pending. `reply_room` is where the
    /// command came from, for the error reply.
    Moderated {
        room: OwnedRoomId,
        user: OwnedUserId,
        ban: bool,
        reply_room: OwnedRoomId,
        result: Result<(), Failure>,
    },
    /// The bot's display name in a room was changed; `nick` is what was asked for. `Ok`
    /// holds the name now in the room (`None`: the account has no display name).
    NickSet {
        room: OwnedRoomId,
        nick: Option<String>,
        result: Result<Option<String>, String>,
    },
    /// Voice for `users`; `Ok` holds those who got it, without the ones who needed none.
    VoiceGiven {
        room: OwnedRoomId,
        users: Vec<OwnedUserId>,
        result: Result<Vec<OwnedUserId>, Failure>,
    },
    /// The `mute` command's change of the room's power levels; `Ok` says whether it changed any.
    MuteSet {
        room: OwnedRoomId,
        on: bool,
        reply_room: OwnedRoomId,
        result: Result<bool, Failure>,
    },
}

#[derive(Clone)]
pub struct Actions {
    client: Option<Client>,
    bot: OwnedUserId,
    sem: Arc<Semaphore>,
    /// Kicks and bans get their own permits, so notices, scans, redactions and the
    /// audit log cannot starve removals during a raid.
    mod_sem: Arc<Semaphore>,
    /// Paces kicks and bans after an HTTP 429.
    remove_gate: Arc<RemoveGate>,
    /// Redactions, one request at a time: a removal can redact hundreds of events, and
    /// they must not take the notice permits or slots.
    redact_sem: Arc<Semaphore>,
    /// Redaction tasks queued or running (see `MAX_QUEUED_REDACTIONS`).
    redactions: Arc<AtomicUsize>,
    /// Challenge notices and command replies, so history scans holding `sem` cannot hold
    /// them back.
    notice_sem: Arc<Semaphore>,
    /// Notices queued or running (see `MAX_QUEUED_NOTICES`).
    notices: Arc<AtomicUsize>,
    /// Attachment uploads, one at a time, so large uploads cannot starve challenge notices.
    attachment_sem: Arc<Semaphore>,
    attachments: Arc<AtomicUsize>,
    /// Invite answers: anyone can invite the bot, so a flood gets its own permit and cap
    /// (`MAX_QUEUED_INVITES`) and cannot hold back challenge notices.
    invite_sem: Arc<Semaphore>,
    invites: Arc<AtomicUsize>,
    /// Room history scans, one at a time, so a raid's scans cannot hold back `Verify`.
    scan_sem: Arc<Semaphore>,
    /// Power level changes, one at a time: each reads the levels, edits and writes them, so
    /// two at once would undo each other.
    power_sem: Arc<Semaphore>,
    /// Permits in each semaphore.
    permits: u32,
    notice_permits: u32,
    tx: mpsc::Sender<ActionResult>,
    /// Becomes true at shutdown, to end removals waiting at the gate.
    shutdown: watch::Receiver<bool>,
    #[cfg(test)]
    record: Option<Arc<std::sync::Mutex<Vec<Request>>>>,
    #[cfg(test)]
    pub test_non_direct_rooms: Arc<std::sync::Mutex<std::collections::HashSet<OwnedRoomId>>>,
}

/// What a test sees instead of network requests.
#[cfg(test)]
#[derive(Clone, Debug, PartialEq)]
pub enum Request {
    Verify { join: JoinRef, utd: Vec<OwnedEventId>, scan: bool },
    ScanRoom { room: OwnedRoomId, id: u64, users: Vec<(OwnedUserId, OwnedEventId)> },
    Remove { join: JoinRef, ban: bool, reason: String },
    Moderate { room: OwnedRoomId, user: OwnedUserId, ban: bool, reason: String, reply_room: OwnedRoomId },
    Challenge { room: OwnedRoomId, body: String, html: Option<String>, users: Vec<Notified>, mention: bool },
    Notice { room: OwnedRoomId, body: String, html: Option<String> },
    Attachment { room: OwnedRoomId, filename: String, content_type: String, data: Vec<u8> },
    Welcome { room: OwnedRoomId, body: String, users: Vec<OwnedUserId> },
    Redact { room: OwnedRoomId, ids: Vec<OwnedEventId> },
    Invite { room: OwnedRoomId, accept: bool },
    Join { room: OwnedRoomId },
    SetNick { room: OwnedRoomId, nick: Option<String> },
    GiveVoice { room: OwnedRoomId, users: Vec<OwnedUserId> },
    SetMute { room: OwnedRoomId, on: bool },
}

/// In tests, record the request and return instead of touching the network.
macro_rules! record {
    ($self:ident, $req:expr) => {
        #[cfg(test)]
        if let Some(rec) = &$self.record {
            rec.lock().unwrap_or_else(std::sync::PoisonError::into_inner).push($req);
            return;
        }
    };
}

/// Pages and events to scan when checking history after a sync gap.
const SCAN_PAGES_U32: u32 = 10;
pub(crate) const SCAN_PAGES: usize = SCAN_PAGES_U32 as usize;
/// The longest a room scan runs (it ends with what it read).
pub(crate) const ROOM_SCAN_LIMIT: Duration = OP_TIMEOUT.saturating_mul(SCAN_PAGES_U32);
const SCAN_PAGE_SIZE: u32 = 100;

/// One page of `/messages`: its events, newest first, and the token for the next older page.
/// `end` is `None` only at the start of the room.
struct HistoryPage {
    chunk: Vec<TimelineEvent>,
    end: Option<String>,
}

/// How a history scan ended.
#[derive(Debug, PartialEq, Eq)]
enum ScanEnd {
    /// Every user's join event was passed, or the room's start was reached.
    Reached,
    /// A page could not be read.
    Error,
    /// `SCAN_PAGES` pages were read without reaching them all.
    Budget,
}

/// One page of `/messages`. A 429 waits the server's `retry_after` (at most 10 s) and asks
/// once more; any other failure ends the page as `None`.
async fn fetch_page(room: &Room, senders: Vec<OwnedUserId>, from: Option<String>, what: &str) -> Option<HistoryPage> {
    let page = || {
        let mut opts = MessagesOptions::backward();
        opts.limit = UInt::from(SCAN_PAGE_SIZE);
        opts.filter.senders = Some(senders.clone());
        opts.from.clone_from(&from);
        async move { room.messages(opts).await }
    };
    match retry_bounded(page).await {
        Ok(p) => Some(HistoryPage { chunk: p.chunk, end: p.end }),
        Err(e) => {
            tracing::warn!(error = %e, room = %room.room_id(), "{what} failed");
            None
        }
    }
}

/// Read history backward for the senders in `open` (user to join event). A user is done at
/// their join event ID, never at a timestamp: a server's clock or a slow sender may put
/// events anywhere. Only `end == None` is the start of the room, where all are done; an
/// empty page with an `end` goes on. Messages go to `events`, finished users to `reached`.
async fn scan_history<F, Fut>(
    room: &OwnedRoomId,
    open: &mut HashMap<OwnedUserId, OwnedEventId>,
    events: &mut Vec<MessageEv>,
    reached: &mut Vec<OwnedUserId>,
    mut fetch: F,
) -> ScanEnd
where
    F: FnMut(Vec<OwnedUserId>, Option<String>) -> Fut,
    Fut: std::future::Future<Output = Option<HistoryPage>>,
{
    let mut from: Option<String> = None;
    for _ in 0..SCAN_PAGES {
        if open.is_empty() {
            return ScanEnd::Reached;
        }
        let Some(page) = fetch(open.keys().cloned().collect(), from.take()).await else {
            return ScanEnd::Error;
        };
        for ev in &page.chunk {
            let Some(sender) = ev.sender() else { continue };
            let Some(join) = open.get(&sender) else { continue };
            if ev.event_id().is_some_and(|i| i == *join) {
                open.remove(&sender);
                reached.push(sender);
                if open.is_empty() {
                    return ScanEnd::Reached;
                }
            } else if let Some(Ev::Message(m)) = events::from_timeline_event(room, ev)
                && m.sender == sender
            {
                events.push(m);
            }
        }
        match page.end {
            Some(end) => from = Some(end),
            None => {
                reached.extend(open.drain().map(|(u, _)| u));
                return ScanEnd::Reached;
            }
        }
    }
    ScanEnd::Budget
}

/// Redact `ids` one request at a time. A 429 waits the server's `retry_after`
/// (`policy::retry_wait_ms`) and repeats the same ID, until the waits add up to
/// `budget`; then the rest are dropped. Another failure skips that ID. `wait` returns false
/// at shutdown. Returns how many IDs were not redacted.
async fn redact_each<S, Fut, W, WFut>(
    room: &RoomId,
    ids: Vec<OwnedEventId>,
    budget: Duration,
    mut send: S,
    mut wait: W,
) -> usize
where
    S: FnMut(OwnedEventId) -> Fut,
    Fut: Future<Output = Result<(), Failure>>,
    W: FnMut(Duration) -> WFut,
    WFut: Future<Output = bool>,
{
    let mut waited = Duration::ZERO;
    let mut left = ids.len();
    let mut failed = 0;
    for id in ids {
        loop {
            match send(id.clone()).await {
                Ok(()) => break,
                Err(Failure::RateLimited { retry_after_ms }) => {
                    let delay = Duration::from_millis(retry_wait_ms(retry_after_ms));
                    if waited + delay > budget || !wait(delay).await {
                        tracing::warn!(room = %room, left, "redactions rate limited; dropping the rest");
                        return failed + left;
                    }
                    waited += delay;
                }
                Err(e) => {
                    // A 401 (token lost), a 403 (redact power lost) or a down or hung server: every
                    // later ID would fail the same way, a hung server at 60 s each.
                    let all_fail = match &e {
                        Failure::Permanent(why) => why.starts_with("HTTP 401") || why.starts_with("HTTP 403"),
                        _ => true,
                    };
                    if all_fail {
                        tracing::warn!(room = %room, left, error = ?e, "redaction failed; dropping the rest");
                        return failed + left;
                    }
                    tracing::warn!(room = %room, event = %id, error = ?e, "redaction failed");
                    failed += 1;
                    break;
                }
            }
        }
        left -= 1;
    }
    failed
}

/// Sends an empty `RoomScanned` if a room scan ends without a result (semaphore closed,
/// panic), so the engine's `RoomState::scan` does not stay in flight for ever.
struct ScanGuard {
    tx: mpsc::Sender<ActionResult>,
    room: Option<OwnedRoomId>,
    id: u64,
}

impl ScanGuard {
    /// The scan's result; afterwards the guard sends nothing.
    fn take(&mut self, events: Vec<MessageEv>, reached: Vec<OwnedUserId>) -> Option<ActionResult> {
        let room = self.room.take()?;
        Some(ActionResult::RoomScanned { room, id: self.id, events, reached })
    }
}

impl Drop for ScanGuard {
    fn drop(&mut self) {
        if let Some(r) = self.take(Vec::new(), Vec::new()) {
            let _ = self.tx.try_send(r);
        }
    }
}

pub(crate) const OP_TIMEOUT: Duration = Duration::from_secs(65);
const EVENT_FETCH_TIMEOUT: Duration = Duration::from_secs(10);
/// Notices queued or running at once. Past this they are dropped: with the homeserver
/// hung, each would otherwise wait for a permit and the queue would grow without bound.
const MAX_QUEUED_NOTICES: usize = 512;
/// Attachment uploads queued or running at once; more are dropped with a notice.
const MAX_QUEUED_ATTACHMENTS: usize = 8;
/// Maximum HTML report attachment size (bytes) before refusing upload locally.
pub(crate) const MAX_ATTACHMENT_BYTES: usize = 8 * 1024 * 1024;
/// Redaction tasks queued or running at once; more are dropped, on a count of their own so
/// a raid's redactions cannot take the notice slots.
const MAX_QUEUED_REDACTIONS: usize = 512;
/// The longest one redaction task spends waiting out HTTP 429s; the IDs left are dropped.
const MAX_REDACT_LIMITED: Duration = Duration::from_secs(300);
/// Invite refusals queued or running at once; more are dropped (the invite stays pending).
const MAX_QUEUED_INVITES: usize = 32;

fn classify(e: &matrix_sdk::Error) -> Failure {
    if let Some(api) = e.as_client_api_error() {
        let code = api.status_code.as_u16();
        if code == 429 {
            return Failure::RateLimited { retry_after_ms: retry_after_ms(api) };
        }
        // 408 comes from a proxy timing out: the request may succeed later.
        if code >= 500 || code == 408 {
            return Failure::Transient { why: format!("HTTP {code}"), sent: true };
        }
        return Failure::Permanent(format!("HTTP {code}: {}", api.status_code.canonical_reason().unwrap_or("")));
    }
    Failure::Transient { why: e.to_string(), sent: true }
}

/// The server's `retry_after` from an `M_LIMIT_EXCEEDED` body, in milliseconds.
fn retry_after_ms(api: &matrix_sdk::ruma::api::error::Error) -> Option<u64> {
    let Some(ErrorKind::LimitExceeded(data)) = api.error_kind() else { return None };
    let wait = match data.retry_after.as_ref()? {
        RetryAfter::Delay(d) => *d,
        RetryAfter::DateTime(t) => t.duration_since(std::time::SystemTime::now()).unwrap_or_default(),
    };
    Some(u64::try_from(wait.as_millis()).unwrap_or(u64::MAX))
}

/// How long to wait after a 429 (`None` if `e` is not one): the server's `retry_after`,
/// else `default_ms`, clamped to 1..=60 s (`retry_wait_ms`). With no `default_ms`, a 429 without a
/// `retry_after` is also `None`.
pub(crate) fn retry_after(e: &matrix_sdk::Error, default_ms: Option<u64>) -> Option<Duration> {
    let api = e.as_client_api_error()?;
    if api.status_code.as_u16() != 429 {
        return None;
    }
    let ms = retry_after_ms(api).or(default_ms)?;
    Some(Duration::from_millis(retry_wait_ms(Some(ms))))
}

/// `fut` within `limit`; a timeout is an I/O error "timed out", like any failed call.
async fn with_timeout<T>(
    limit: Duration,
    fut: impl Future<Output = Result<T, matrix_sdk::Error>>,
) -> Result<T, matrix_sdk::Error> {
    tokio::time::timeout(limit, fut)
        .await
        .unwrap_or_else(|_| Err(std::io::Error::from(std::io::ErrorKind::TimedOut).into()))
}

/// The longest a notice, redaction or join waits out a 429: removals and sync have
/// their own pacing, and these hold a permit while they wait.
const MAX_REQUEST_RETRY_WAIT: Duration = Duration::from_secs(10);

/// How long to wait before the one retry of a request that got a 429, if it should retry.
fn bounded_retry_delay(e: &matrix_sdk::Error) -> Option<Duration> {
    retry_after(e, Some(DEFAULT_RETRY_AFTER_MS)).map(|d| d.min(MAX_REQUEST_RETRY_WAIT))
}

/// Whether an upload error is HTTP 413 Payload Too Large, from either a homeserver JSON
/// response (`M_TOO_LARGE`) or a reverse proxy's HTML error page, or the SDK's own size check.
fn is_payload_too_large(e: &matrix_sdk::Error) -> bool {
    if matches!(e, matrix_sdk::Error::Media(matrix_sdk::media::MediaError::MediaTooLargeToUpload { .. })) {
        return true;
    }
    if e.as_client_api_error().is_some_and(|a| a.status_code.as_u16() == 413) {
        return true;
    }
    matches!(
        e,
        matrix_sdk::Error::Http(h)
            if matches!(h.as_ref(), matrix_sdk::HttpError::Reqwest(r) if r.status().is_some_and(|s| s.as_u16() == 413))
    )
}

/// `op` under `OP_TIMEOUT`, once more after a 429 (see `bounded_retry_delay`).
async fn retry_bounded<T, F, Fut>(op: F) -> Result<T, matrix_sdk::Error>
where
    F: Fn() -> Fut,
    Fut: Future<Output = Result<T, matrix_sdk::Error>>,
{
    let first = with_timeout(OP_TIMEOUT, op()).await;
    match first.as_ref().err().and_then(bounded_retry_delay) {
        Some(delay) => {
            tokio::time::sleep(delay).await;
            with_timeout(OP_TIMEOUT, op()).await
        }
        None => first,
    }
}

/// One kick or ban, as handed to the removal task.
struct Removal {
    join: JoinRef,
    ban: bool,
    counts: bool,
    reason: String,
    cancel: Arc<AtomicBool>,
}

/// Counts a queued or running notice until dropped.
struct NoticeSlot(Arc<AtomicUsize>);

/// A slot in `counter`, or `None` when `max` are taken.
fn take_slot(counter: &Arc<AtomicUsize>, max: usize) -> Option<NoticeSlot> {
    if counter.fetch_add(1, Ordering::SeqCst) >= max {
        counter.fetch_sub(1, Ordering::SeqCst);
        return None;
    }
    Some(NoticeSlot(counter.clone()))
}

impl Drop for NoticeSlot {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// What a removal needs from the room. A trait, so tests can run the real
/// sequence (checks, then the cancel check, then the request) against a fake.
trait RemoveTarget: Send + 'static {
    fn joined(&self) -> bool;
    /// `Some(false)` if the local store says the user is no longer joined.
    fn still_member(&self, user: &UserId) -> impl Future<Output = Option<bool>> + Send;
    fn may_remove(&self, bot: &UserId, user: &UserId, ban: bool) -> impl Future<Output = Result<bool, String>> + Send;
    fn send_remove(&self, user: &UserId, ban: bool, reason: &str) -> impl Future<Output = Result<(), Failure>> + Send;
}

impl RemoveTarget for Room {
    fn joined(&self) -> bool {
        self.state() == RoomState::Joined
    }

    async fn still_member(&self, user: &UserId) -> Option<bool> {
        // The local store is current as of the last sync; no request needed.
        let member = self.get_member_no_sync(user).await.ok()??;
        Some(matches!(member.membership(), MembershipState::Join))
    }

    async fn may_remove(&self, bot: &UserId, user: &UserId, ban: bool) -> Result<bool, String> {
        let levels = async { self.power_levels().await.map_err(matrix_sdk::Error::from) };
        let pl = with_timeout(OP_TIMEOUT, levels).await.map_err(|e| e.to_string())?;
        Ok(if ban { pl.user_can_ban_user(bot, user) } else { pl.user_can_kick_user(bot, user) })
    }

    async fn send_remove(&self, user: &UserId, ban: bool, reason: &str) -> Result<(), Failure> {
        // One attempt: a 429 goes back to the engine, which waits the server's retry_after.
        let req = async {
            if ban { self.ban_user(user, Some(reason)).await } else { self.kick_user(user, Some(reason)).await }
        };
        with_timeout(OP_TIMEOUT, req).await.map_err(|e| classify(&e))
    }
}

/// Longest wait at the removal gate; past it the removal goes back to the engine.
const MAX_GATE_WAIT_MS: i64 = 60_000;

/// Paces removals after an HTTP 429. The server's `retry_after` is the time until it takes
/// one more request, so waiting removals leave one per `spacing_ms`, not all at once.
#[derive(Default)]
struct RemoveGate(std::sync::Mutex<GateState>);

#[derive(Default)]
struct GateState {
    /// Unix ms before which the next removal may not go out; in the past when open.
    open_at: i64,
    spacing_ms: i64,
}

impl RemoveGate {
    fn state(&self) -> std::sync::MutexGuard<'_, GateState> {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The server answered 429 at `now` with this `retry_after`.
    fn limited(&self, now: i64, retry_after_ms: Option<u64>) {
        let wait = i64::try_from(retry_wait_ms(retry_after_ms)).unwrap_or(MAX_GATE_WAIT_MS);
        let mut g = self.state();
        g.open_at = g.open_at.max(now + wait);
        g.spacing_ms = wait;
    }

    /// Give back a slot taken by a removal that then sent nothing.
    fn unreserve(&self, now: i64) {
        let mut g = self.state();
        g.open_at = (g.open_at - g.spacing_ms).max(now);
    }

    /// Take the next release slot: `Ok(ms to wait)`, `Err(ms)` when the slot is past
    /// `MAX_GATE_WAIT_MS` (no slot is taken; the engine retries later).
    fn reserve(&self, now: i64) -> Result<i64, i64> {
        let mut g = self.state();
        if g.open_at <= now {
            return Ok(0);
        }
        let wait = g.open_at - now;
        if wait > MAX_GATE_WAIT_MS {
            return Err(wait);
        }
        g.open_at += g.spacing_ms;
        Ok(wait)
    }
}

/// Monotonic ms for the gate: a wall-clock step must not hold or release it.
fn mono_ms() -> i64 {
    static START: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    i64::try_from(START.get_or_init(std::time::Instant::now).elapsed().as_millis()).unwrap_or(i64::MAX)
}

/// Resolves when shutdown starts. Never resolves if the sender is gone.
async fn shutting_down(rx: &mut watch::Receiver<bool>) {
    if rx.wait_for(|stop| *stop).await.is_err() {
        std::future::pending::<()>().await;
    }
}

async fn run_remove<T: RemoveTarget>(
    target: Option<T>,
    bot: &UserId,
    gate: &RemoveGate,
    mut shutdown: watch::Receiver<bool>,
    r: Removal,
) -> ActionResult {
    let Removal { join, ban, counts, reason, cancel } = r;
    let Some(room) = target else {
        return ActionResult::RemoveFailed { join, failure: Failure::Permanent("bot is not in the room".into()) };
    };
    if !room.joined() {
        return ActionResult::RemoveFailed {
            join,
            failure: Failure::Permanent("bot is not joined to the room".into()),
        };
    }
    // A ban applies to non-members too, and stops a kicked or departed user rejoining.
    if !ban && room.still_member(&join.user).await == Some(false) {
        return ActionResult::NotMember { join };
    }
    match room.may_remove(bot, &join.user, ban).await {
        Ok(true) => {}
        Ok(false) => return ActionResult::NoPower { join, banning: ban },
        Err(why) => return ActionResult::RemoveFailed { join, failure: Failure::Transient { why, sent: false } },
    }
    if cancel.load(Ordering::SeqCst) {
        return ActionResult::Cancelled;
    }
    // After a 429, removals leave the gate one per retry_after, holding their permit.
    match gate.reserve(mono_ms()) {
        Ok(0) => {}
        Ok(wait) => {
            let wait = wait.cast_unsigned();
            tokio::select! {
                () = tokio::time::sleep(Duration::from_millis(wait)) => {}
                // Nothing went out: the engine retries after the restart.
                () = shutting_down(&mut shutdown) => {
                    let failure = Failure::RateLimited { retry_after_ms: Some(wait) };
                    return ActionResult::RemoveFailed { join, failure };
                }
            }
            // The user may have left while this waited, and a ban-less kick would then
            // get a 403 that drops the tombstone.
            if !ban && room.still_member(&join.user).await == Some(false) {
                gate.unreserve(mono_ms());
                return ActionResult::NotMember { join };
            }
            if cancel.load(Ordering::SeqCst) {
                gate.unreserve(mono_ms());
                return ActionResult::Cancelled;
            }
        }
        Err(wait) => {
            let failure = Failure::RateLimited { retry_after_ms: Some(wait.cast_unsigned()) };
            return ActionResult::RemoveFailed { join, failure };
        }
    }
    // Checked last, right before the request: the user may have passed while this
    // waited for a permit, the gate or the checks above.
    if cancel.load(Ordering::SeqCst) {
        return ActionResult::Cancelled;
    }
    match room.send_remove(&join.user, ban, &reason).await {
        Ok(()) => ActionResult::Removed { join, banned: ban, counts },
        Err(failure) => {
            if let Failure::RateLimited { retry_after_ms } = &failure {
                gate.limited(mono_ms(), *retry_after_ms);
            }
            ActionResult::RemoveFailed { join, failure }
        }
    }
}

/// The member event of the bot in `room_id` with the display name `nick` (`None`: the
/// account's profile name). The room avatar is read from the local store and kept; the
/// event repeats `join`, so the membership does not change.
async fn change_nick(
    client: &Client,
    bot: &UserId,
    room_id: &RoomId,
    nick: Option<&str>,
) -> Result<Option<String>, String> {
    let room = client
        .get_room(room_id)
        .filter(|r| r.state() == RoomState::Joined)
        .ok_or("the bot is not joined to the room")?;
    let want = match nick {
        Some(n) => Some(n.to_owned()),
        None => with_timeout(OP_TIMEOUT, client.account().get_display_name())
            .await
            .map_err(|e| format!("could not read the profile name: {e}"))?
            .filter(|n| !n.is_empty()),
    };
    let member = room
        .get_member_no_sync(bot)
        .await
        .map_err(|e| e.to_string())?
        .ok_or("the bot's member event is not in the local store yet")?;
    let mut content = RoomMemberEventContent::new(MembershipState::Join);
    content.displayname.clone_from(&want);
    content.avatar_url = member.avatar_url().map(ToOwned::to_owned);
    retry_bounded(|| async { room.send_state_event_for_key(bot, content.clone()).await })
        .await
        .map_err(|e| crate::text::truncate(&e.to_string(), 200).to_owned())?;
    Ok(want)
}

/// Read a room's power levels from the server, apply `edit` and write them back if they
/// changed. The SDK's copy may lack the bot's own last change until the next sync.
async fn edit_power_levels<T>(
    client: &Client,
    room_id: &RoomId,
    edit: impl FnOnce(&mut serde_json::Value) -> Result<T, String>,
) -> Result<T, Failure> {
    let room = client
        .get_room(room_id)
        .filter(|r| r.state() == RoomState::Joined)
        .ok_or_else(|| Failure::Permanent("bot is not joined to the room".into()))?;
    let read = async {
        let req = get_state_event_for_key::v3::Request::new(
            room_id.to_owned(),
            StateEventType::RoomPowerLevels,
            String::new(),
        );
        client.send(req).await.map_err(matrix_sdk::Error::from)
    };
    let current = with_timeout(OP_TIMEOUT, read).await.map_err(|e| classify(&e))?;
    let before: serde_json::Value =
        serde_json::from_str(current.event_or_content.get()).map_err(|e| Failure::Permanent(e.to_string()))?;
    let mut levels = before.clone();
    let done = edit(&mut levels).map_err(Failure::Permanent)?;
    if levels != before {
        let write = async { room.send_state_event_raw("m.room.power_levels", "", levels).await };
        with_timeout(OP_TIMEOUT, write).await.map_err(|e| classify(&e))?;
    }
    Ok(done)
}

impl Actions {
    pub fn new(
        client: Client,
        bot: OwnedUserId,
        concurrency: usize,
        tx: mpsc::Sender<ActionResult>,
        shutdown: watch::Receiver<bool>,
    ) -> Self {
        let notice_concurrency = (concurrency / 2).max(1);
        Actions {
            client: Some(client),
            bot,
            sem: Arc::new(Semaphore::new(concurrency)),
            mod_sem: Arc::new(Semaphore::new(concurrency)),
            remove_gate: Arc::default(),
            redact_sem: Arc::new(Semaphore::new(1)),
            redactions: Arc::default(),
            notice_sem: Arc::new(Semaphore::new(notice_concurrency)),
            notices: Arc::default(),
            attachment_sem: Arc::new(Semaphore::new(1)),
            attachments: Arc::default(),
            invite_sem: Arc::new(Semaphore::new(1)),
            invites: Arc::default(),
            scan_sem: Arc::new(Semaphore::new(1)),
            power_sem: Arc::new(Semaphore::new(1)),
            permits: u32::try_from(concurrency).unwrap_or(u32::MAX),
            notice_permits: u32::try_from(notice_concurrency).unwrap_or(u32::MAX),
            tx,
            shutdown,
            #[cfg(test)]
            record: None,
            #[cfg(test)]
            test_non_direct_rooms: Arc::new(std::sync::Mutex::new(std::collections::HashSet::new())),
        }
    }

    #[cfg(test)]
    pub fn recording(bot: OwnedUserId) -> (Self, Arc<std::sync::Mutex<Vec<Request>>>) {
        let rec = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (tx, _rx) = mpsc::channel(1024);
        let a = Actions {
            client: None,
            bot,
            sem: Arc::new(Semaphore::new(1)),
            mod_sem: Arc::new(Semaphore::new(1)),
            remove_gate: Arc::default(),
            redact_sem: Arc::new(Semaphore::new(1)),
            redactions: Arc::default(),
            notice_sem: Arc::new(Semaphore::new(1)),
            notices: Arc::default(),
            attachment_sem: Arc::new(Semaphore::new(1)),
            attachments: Arc::default(),
            invite_sem: Arc::new(Semaphore::new(1)),
            invites: Arc::default(),
            scan_sem: Arc::new(Semaphore::new(1)),
            power_sem: Arc::new(Semaphore::new(1)),
            permits: 1,
            notice_permits: 1,
            tx,
            shutdown: watch::channel(false).1,
            record: Some(rec.clone()),
            test_non_direct_rooms: Arc::new(std::sync::Mutex::new(std::collections::HashSet::new())),
        };
        (a, rec)
    }

    fn spawn<F>(&self, f: F)
    where
        F: Future<Output = Option<ActionResult>> + Send + 'static,
    {
        self.spawn_on(self.sem.clone(), f);
    }

    fn spawn_notice<F>(&self, f: F)
    where
        F: Future<Output = Option<ActionResult>> + Send + 'static,
    {
        self.spawn_on(self.notice_sem.clone(), f);
    }

    fn spawn_on<F>(&self, sem: Arc<Semaphore>, f: F)
    where
        F: Future<Output = Option<ActionResult>> + Send + 'static,
    {
        let tx = self.tx.clone();
        tokio::spawn(async move {
            let Ok(permit) = sem.acquire_owned().await else { return };
            let result = f.await;
            // Free the permit before the send, which waits while the results channel is
            // full: `drain` takes every permit and must not wait behind it.
            drop(permit);
            if let Some(r) = result {
                let _ = tx.send(r).await;
            }
        });
    }

    /// A slot for one queued notice, or `None` when `MAX_QUEUED_NOTICES` are waiting.
    fn notice_slot(&self) -> Option<NoticeSlot> {
        take_slot(&self.notices, MAX_QUEUED_NOTICES)
    }

    /// Retry decryption of `utd` events and, if `scan`, read the user's messages since
    /// their join from history.
    pub fn verify(&self, join: JoinRef, utd: Vec<OwnedEventId>, scan: bool) {
        record!(self, Request::Verify { join, utd, scan });
        let Some(client) = self.client.clone() else { return };
        tracing::debug!(room = %join.room, user = %join.user, scan, "verify");
        let mut stop = self.shutdown.clone();
        self.spawn(async move {
            let Some(room) = client.get_room(&join.room) else {
                return Some(ActionResult::Verified {
                    join,
                    events: Vec::new(),
                    scan_complete: false,
                    scan_exhausted: false,
                });
            };
            let mut found = Vec::new();
            for id in utd {
                match with_timeout(EVENT_FETCH_TIMEOUT, room.event(&id, None)).await {
                    Ok(ev) => {
                        if let Some(Ev::Message(m)) = events::from_timeline_event(&join.room, &ev) {
                            found.push(m);
                        }
                    }
                    Err(e) => tracing::debug!(error = %e, event = %id, "re-fetching event failed"),
                }
            }
            let mut scan_complete = !scan;
            let mut scan_exhausted = false;
            if scan {
                let mut open = HashMap::from([(join.user.clone(), join.join_event_id.clone())]);
                let mut reached = Vec::new();
                let pages = scan_history(&join.room, &mut open, &mut found, &mut reached, |senders, from| {
                    fetch_page(&room, senders, from, "history scan")
                });
                // Bounded like a room scan: it holds one of the shared `sem` permits.
                let end = tokio::select! {
                    () = shutting_down(&mut stop) => ScanEnd::Error,
                    r = tokio::time::timeout(ROOM_SCAN_LIMIT, pages) => r.unwrap_or(ScanEnd::Error),
                };
                scan_complete = end == ScanEnd::Reached;
                scan_exhausted = end == ScanEnd::Budget;
            }
            // Oldest first, as they happened.
            found.sort_by_key(|m| m.ts);
            Some(ActionResult::Verified { join, events: found, scan_complete, scan_exhausted })
        });
    }

    /// Read the messages of `users` (user, join event) in one backward history scan filtered
    /// to them, so a sync gap costs one scan per room instead of one per user. Ends at
    /// `ROOM_SCAN_LIMIT` or at shutdown, with what it has read.
    pub fn scan_room(&self, room: OwnedRoomId, id: u64, users: Vec<(OwnedUserId, OwnedEventId)>) {
        record!(self, Request::ScanRoom { room, id, users });
        let Some(client) = self.client.clone() else { return };
        let mut guard = ScanGuard { tx: self.tx.clone(), room: Some(room.clone()), id };
        let mut stop = self.shutdown.clone();
        self.spawn_on(self.scan_sem.clone(), async move {
            let mut events = Vec::new();
            let mut reached: Vec<OwnedUserId> = Vec::new();
            let Some(r) = client.get_room(&room) else { return guard.take(events, reached) };
            let mut open: HashMap<OwnedUserId, OwnedEventId> = users.into_iter().collect();
            let scan = scan_history(&room, &mut open, &mut events, &mut reached, |senders, from| {
                fetch_page(&r, senders, from, "room history scan")
            });
            tokio::select! {
                () = shutting_down(&mut stop) => {}
                _ = tokio::time::timeout(ROOM_SCAN_LIMIT, scan) => {}
            }
            events.sort_by_key(|m| m.ts);
            tracing::debug!(room = %room, found = events.len(), reached = reached.len(), "room scan done");
            guard.take(events, reached)
        });
    }

    /// Kick or ban, after checking the user is still joined and the bot has power.
    /// `cancel` is checked right before the request, so a user who passes while this
    /// waits for a permit is not removed. `counts` is passed back in the result.
    pub fn remove(&self, join: JoinRef, ban: bool, counts: bool, reason: String, cancel: Arc<AtomicBool>) {
        record!(self, Request::Remove { join: join.clone(), ban, reason: reason.clone() });
        let Some(client) = self.client.clone() else { return };
        let target = client.get_room(&join.room);
        self.spawn_remove(target, Removal { join, ban, counts, reason, cancel });
    }

    /// A moderator's kick or ban of a user who is not pending: one request, no retry.
    /// `reply_room` is the room the command came from; the result carries it back.
    pub fn moderate(&self, room: OwnedRoomId, user: OwnedUserId, ban: bool, reason: String, reply_room: OwnedRoomId) {
        record!(
            self,
            Request::Moderate { room: room.clone(), user: user.clone(), ban, reason: reason.clone(), reply_room }
        );
        let Some(client) = self.client.clone() else { return };
        self.spawn_on(self.mod_sem.clone(), async move {
            let result = match client.get_room(&room) {
                Some(r) if r.joined() => r.send_remove(&user, ban, &reason).await,
                _ => Err(Failure::Permanent("bot is not joined to the room".into())),
            };
            Some(ActionResult::Moderated { room, user, ban, reply_room, result })
        });
    }

    fn spawn_remove<T: RemoveTarget>(&self, target: Option<T>, r: Removal) {
        let bot = self.bot.clone();
        let gate = self.remove_gate.clone();
        let shutdown = self.shutdown.clone();
        self.spawn_on(self.mod_sem.clone(), async move { Some(run_remove(target, &bot, &gate, shutdown, r).await) });
    }
    /// Post a notice with these mentions, counted against `MAX_QUEUED_NOTICES`. `done` turns
    /// the new event's ID (`None`: dropped or failed) into the result for the engine, if any.
    fn post_notice(
        &self,
        room_id: OwnedRoomId,
        body: String,
        html: Option<String>,
        mentions: Mentions,
        what: &'static str,
        done: impl FnOnce(Option<OwnedEventId>) -> Option<ActionResult> + Send + 'static,
    ) {
        let Some(client) = self.client.clone() else { return };
        let Some(slot) = self.notice_slot() else {
            tracing::warn!(room = %room_id, "too many notices queued; dropping a {what}");
            // A challenge still answers as failed, which the engine retries a few times.
            if let Some(r) = done(None) {
                self.spawn_notice(async move { Some(r) });
            }
            return;
        };
        self.spawn_notice(async move {
            let _slot = slot;
            let sent = async {
                let room = client.get_room(&room_id)?;
                let content = match &html {
                    Some(h) => RoomMessageEventContent::notice_html(&body, h),
                    None => RoomMessageEventContent::notice_plain(&body),
                }
                .add_mentions(mentions);
                match retry_bounded(|| async { room.send(content.clone()).await }).await {
                    Ok(r) => Some(r.response.event_id),
                    Err(e) => {
                        tracing::warn!(room = %room_id, error = %e, "sending {what} failed");
                        None
                    }
                }
            };
            done(sent.await)
        });
    }

    /// Post a challenge notice for `users`. With `mention`, it mentions them (never
    /// @room); without, it mentions nobody (a generic notice during a raid).
    pub fn send_challenge(
        &self,
        room_id: OwnedRoomId,
        body: String,
        html: Option<String>,
        users: Vec<Notified>,
        mention: bool,
    ) {
        record!(
            self,
            Request::Challenge { room: room_id, body: body.clone(), html: html.clone(), users: users.clone(), mention }
        );
        let mentions =
            if mention { Mentions::with_user_ids(users.iter().map(|(u, _)| u.clone())) } else { Mentions::new() };
        let room = room_id.clone();
        self.post_notice(room_id, body, html, mentions, "challenge", move |event_id| {
            Some(ActionResult::ChallengeSent { room, users, event_id })
        });
    }

    /// A notice with no mentions: command replies and the audit log.
    pub fn notice_html(&self, room_id: OwnedRoomId, body: String, html: Option<String>) {
        record!(self, Request::Notice { room: room_id, body: body.clone(), html: html.clone() });
        self.post_notice(room_id, body, html, Mentions::new(), "notice", |_| None);
    }

    /// Upload and post a file attachment (e.g. an HTML report).
    pub fn send_attachment(&self, room_id: OwnedRoomId, filename: String, content_type: mime::Mime, data: Vec<u8>) {
        record!(
            self,
            Request::Attachment {
                room: room_id,
                filename: filename.clone(),
                content_type: content_type.to_string(),
                data: data.clone(),
            }
        );
        let Some(client) = self.client.clone() else { return };
        let Some(slot) = take_slot(&self.attachments, MAX_QUEUED_ATTACHMENTS) else {
            tracing::warn!(room = %room_id, "too many report uploads queued; dropping report attachment");
            self.post_notice(
                room_id,
                "too many report uploads in progress; try again shortly".into(),
                None,
                Mentions::new(),
                "notice",
                |_| None,
            );
            return;
        };
        let actions = self.clone();
        let attachment_sem = self.attachment_sem.clone();
        let shutdown = self.shutdown.clone();
        let mut stop = shutdown.clone();
        let file_size = UInt::try_from(data.len()).ok();
        tokio::spawn(async move {
            let permit = tokio::select! {
                res = attachment_sem.acquire_owned() => match res {
                    Ok(p) => p,
                    Err(_) => return,
                },
                () = shutting_down(&mut stop) => return,
            };
            if *shutdown.borrow() {
                return;
            }
            let Some(room) = client.get_room(&room_id) else {
                tracing::warn!(room = %room_id, "cannot send report attachment: room not in client");
                return;
            };
            let make_config = || {
                AttachmentConfig::new()
                    .info(AttachmentInfo::File(BaseFileInfo { size: file_size }))
                    .mentions(Some(Mentions::new()))
            };
            let first = with_timeout(OP_TIMEOUT, async {
                room.send_attachment(&filename, &content_type, data.clone(), make_config()).await
            })
            .await;
            let res = match first.as_ref().err().and_then(bounded_retry_delay) {
                Some(delay) => {
                    let proceed = tokio::select! {
                        () = tokio::time::sleep(delay) => true,
                        () = shutting_down(&mut stop) => false,
                    };
                    if !proceed {
                        return;
                    }
                    with_timeout(OP_TIMEOUT, async {
                        room.send_attachment(&filename, &content_type, data, make_config()).await
                    })
                    .await
                }
                None => first,
            };
            drop(permit);
            drop(slot);
            if let Err(e) = res {
                tracing::warn!(room = %room_id, error = %e, "sending report attachment failed");
                if *shutdown.borrow() {
                    return;
                }
                let msg = if is_payload_too_large(&e) {
                    "report is too large for the homeserver; try a shorter window or a single room"
                } else {
                    "failed to upload report attachment"
                };
                actions.post_notice(room_id, msg.into(), None, Mentions::new(), "notice", |_| None);
            }
        });
    }

    /// A pass message that mentions the users it names.
    pub fn welcome(&self, room_id: OwnedRoomId, body: String, html: String, users: Vec<OwnedUserId>) {
        record!(self, Request::Welcome { room: room_id, body: body.clone(), users: users.clone() });
        self.post_notice(room_id, body, Some(html), Mentions::with_user_ids(users), "pass message", |_| None);
    }

    pub fn room_label(&self, room: &RoomId) -> Option<String> {
        let r = self.client.as_ref()?.get_room(room)?;
        r.name().or_else(|| r.canonical_alias().map(|a| a.to_string()))
    }

    pub fn redact(&self, room_id: OwnedRoomId, ids: Vec<OwnedEventId>, reason: &'static str) {
        if ids.is_empty() {
            return;
        }
        let Some(slot) = take_slot(&self.redactions, MAX_QUEUED_REDACTIONS) else {
            tracing::warn!(room = %room_id, "too many redactions queued; dropping some");
            return;
        };
        record!(self, Request::Redact { room: room_id, ids: ids.clone() });
        let Some(client) = self.client.clone() else { return };
        let shutdown = self.shutdown.clone();
        self.spawn_on(self.redact_sem.clone(), async move {
            let _slot = slot;
            let room = client.get_room(&room_id)?;
            let send = |id: OwnedEventId| {
                let room = room.clone();
                async move {
                    let call = async { room.redact(&id, Some(reason), None).await.map_err(matrix_sdk::Error::from) };
                    with_timeout(OP_TIMEOUT, call).await.map(drop).map_err(|e| classify(&e))
                }
            };
            let wait = |delay: Duration| {
                let mut stop = shutdown.clone();
                async move {
                    tokio::select! {
                        () = tokio::time::sleep(delay) => true,
                        () = shutting_down(&mut stop) => false,
                    }
                }
            };
            redact_each(&room_id, ids, MAX_REDACT_LIMITED, send, wait).await;
            None
        });
    }

    /// Accept or refuse an invite.
    pub fn answer_invite(&self, room_id: OwnedRoomId, accept: bool) {
        // Only refusals are capped: an accept comes from an admin, and a dropped one would
        // be lost (incremental sync does not send the invite again).
        let slot = if accept {
            None
        } else {
            let Some(slot) = take_slot(&self.invites, MAX_QUEUED_INVITES) else {
                tracing::warn!(room = %room_id, "too many invite refusals queued; dropping one");
                return;
            };
            Some(slot)
        };
        record!(self, Request::Invite { room: room_id, accept });
        let Some(client) = self.client.clone() else { return };
        // Refusals have their own permit: an invite flood holds up neither removals, challenge
        // notices nor an admin's accept, which goes on the shared permits like a join.
        let sem = if accept { self.sem.clone() } else { self.invite_sem.clone() };
        self.spawn_on(sem, async move {
            let _slot = slot;
            let room = client.get_room(&room_id)?;
            // Not `Room::leave`: it also leaves the rooms named by the inviter's `predecessor`,
            // and loops for ever when that names the invite's own room.
            let refuse = || async {
                let req = leave_room::v3::Request::new(room_id.clone());
                client.send(req).await.map(drop).map_err(matrix_sdk::Error::from)
            };
            let fut = async { if accept { room.join().await } else { refuse().await } };
            match with_timeout(OP_TIMEOUT, fut).await {
                Ok(()) => tracing::info!(room = %room_id, accept, "answered invite"),
                Err(e) => tracing::warn!(room = %room_id, accept, error = %e, "answering invite failed"),
            }
            None
        });
    }

    /// Join a configured room the bot is not in yet, through the `via` servers if any.
    pub fn join(&self, room_id: OwnedRoomId, via: Vec<OwnedServerName>) {
        record!(self, Request::Join { room: room_id });
        let Some(client) = self.client.clone() else { return };
        self.spawn(async move {
            let join = || async {
                if via.is_empty() {
                    client.join_room_by_id(&room_id).await
                } else {
                    let target: &matrix_sdk::ruma::RoomOrAliasId = (&*room_id).into();
                    client.join_room_by_id_or_alias(target, &via).await
                }
            };
            match retry_bounded(join).await {
                Ok(_) => tracing::info!(room = %room_id, "joined configured room"),
                Err(e) => tracing::error!(room = %room_id, error = %e, "cannot join configured room; invite the bot"),
            }
            None
        });
    }

    /// Set the bot's display name in a room; `None` restores the account's profile name.
    /// One `m.room.member` event for the bot itself, which needs no power level.
    pub fn set_nick(&self, room_id: OwnedRoomId, nick: Option<String>) {
        record!(self, Request::SetNick { room: room_id, nick });
        let Some(client) = self.client.clone() else { return };
        let bot = self.bot.clone();
        self.spawn(async move {
            let result = change_nick(&client, &bot, &room_id, nick.as_deref()).await;
            Some(ActionResult::NickSet { room: room_id, nick, result })
        });
    }

    /// Give voice to users who passed (`levels::add_voice`).
    pub fn give_voice(&self, room: OwnedRoomId, users: Vec<OwnedUserId>) {
        record!(self, Request::GiveVoice { room, users });
        let Some(client) = self.client.clone() else { return };
        self.spawn_on(self.power_sem.clone(), async move {
            let result = edit_power_levels(&client, &room, |l| levels::add_voice(l, &users)).await;
            Some(ActionResult::VoiceGiven { room, users, result })
        });
    }

    /// Mute newcomers or undo it (`levels::set_mute`). `reply_room` is where the command came from.
    pub fn set_mute(&self, room: OwnedRoomId, on: bool, reply_room: OwnedRoomId) {
        record!(self, Request::SetMute { room, on });
        let Some(client) = self.client.clone() else { return };
        self.spawn_on(self.power_sem.clone(), async move {
            let result = edit_power_levels(&client, &room, |l| levels::set_mute(l, on)).await;
            Some(ActionResult::MuteSet { room, on, reply_room, result })
        });
    }

    /// The bot's display name in a room from the local store. The outer `None`: not known.
    pub async fn own_nick(&self, room_id: &RoomId) -> Option<Option<String>> {
        let room = self.client.as_ref()?.get_room(room_id)?;
        let member = room.get_member_no_sync(&self.bot).await.ok()??;
        Some(member.display_name().map(str::to_owned))
    }

    /// The bot's profile name. The outer `None`: the lookup failed. One request; the caller
    /// bounds the wait.
    pub async fn profile_name(&self) -> Option<Option<String>> {
        let name = self.client.as_ref()?.account().get_display_name().await.ok()?;
        Some(name.filter(|n| !n.is_empty()))
    }

    pub fn room_facts(&self, room_id: &RoomId) -> RoomFacts {
        let Some(r) = self.client.as_ref().and_then(|c| c.get_room(room_id)) else { return RoomFacts::default() };
        let bot_state = match r.state() {
            RoomState::Joined => "joined",
            RoomState::Invited => "invited",
            _ => "not joined",
        };
        RoomFacts {
            name: r.name(),
            alias: r.canonical_alias().map(|a| a.to_string()),
            bot_state: Some(bot_state),
            members: Some(r.joined_members_count()),
        }
    }

    /// Wait until every request queued so far has finished. The semaphores are
    /// fair, so taking all permits waits behind everything already waiting.
    pub async fn drain(&self) {
        let _a = self.sem.acquire_many(self.permits).await;
        let _b = self.mod_sem.acquire_many(self.permits).await;
        let _c = self.redact_sem.acquire().await;
        let _d = self.notice_sem.acquire_many(self.notice_permits).await;
        let _e = self.scan_sem.acquire().await;
        let _f = self.power_sem.acquire().await;
        // Not `invite_sem` or `attachment_sem`: queued refusals or large uploads on a dead server would outlast TimeoutStopSec.
    }

    /// The SDK client; `None` only in tests.
    pub fn client(&self) -> Option<&Client> {
        self.client.as_ref()
    }

    /// Whether a room is a 1:1 direct message with the bot.
    pub async fn is_direct(&self, room_id: &RoomId) -> bool {
        #[cfg(test)]
        if self.client.is_none() {
            return !self.test_non_direct_rooms.lock().unwrap().contains(room_id);
        }
        let Some(client) = self.client.as_ref() else { return false };
        let Some(room) = client.get_room(room_id) else { return false };
        room.is_direct().await.unwrap_or(false)
    }
}

/// An SDK error for a homeserver reply with this status and body.
#[cfg(test)]
pub(crate) fn test_sdk_error(status: u16, body: &str) -> matrix_sdk::Error {
    use matrix_sdk::ruma::api::EndpointError;
    use matrix_sdk::ruma::api::client::uiaa::UiaaResponse;
    use matrix_sdk::ruma::api::error::FromHttpResponseError;
    use matrix_sdk::ruma::exports::http;
    let resp = http::Response::builder().status(status).body(body.as_bytes()).unwrap();
    matrix_sdk::Error::Http(Box::new(matrix_sdk::HttpError::Api(Box::new(FromHttpResponseError::Server(
        UiaaResponse::from_http_response(resp),
    )))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    fn api_error(status: u16, body: &str) -> matrix_sdk::ruma::api::error::Error {
        use matrix_sdk::ruma::api::EndpointError;
        use matrix_sdk::ruma::exports::http;
        let resp = http::Response::builder().status(status).body(body.as_bytes()).unwrap();
        matrix_sdk::ruma::api::error::Error::from_http_response(resp)
    }

    #[tokio::test]
    async fn room_scan_answers_even_when_its_task_never_runs() {
        let (a, mut rx) = actions();
        let room: OwnedRoomId = "!r:x".try_into().unwrap();
        // A finished scan sends its own result; the guard adds nothing.
        let mut g = ScanGuard { tx: a.tx.clone(), room: Some(room.clone()), id: 1 };
        assert!(g.take(Vec::new(), Vec::new()).is_some());
        drop(g);
        assert!(rx.try_recv().is_err());
        // A closed scan permit drops the task unrun: the guard sends an empty result.
        let mut g = ScanGuard { tx: a.tx.clone(), room: Some(room.clone()), id: 2 };
        a.scan_sem.close();
        a.spawn_on(a.scan_sem.clone(), async move { g.take(Vec::new(), Vec::new()) });
        let r = tokio::time::timeout(Duration::from_secs(5), rx.recv()).await.unwrap().unwrap();
        assert!(matches!(r, ActionResult::RoomScanned { id: 2, ref reached, .. } if reached.is_empty()));
    }

    fn tl(json: serde_json::Value) -> TimelineEvent {
        use matrix_sdk::ruma::serde::Raw;
        TimelineEvent::from_plaintext(Raw::from_json(serde_json::value::to_raw_value(&json).unwrap()))
    }

    fn msg(id: &str, sender: &str, ts: u64) -> TimelineEvent {
        tl(serde_json::json!({
            "type": "m.room.message", "sender": sender, "event_id": id, "origin_server_ts": ts,
            "content": {"msgtype": "m.text", "body": "hi"}
        }))
    }

    fn join_ev(id: &str, user: &str) -> TimelineEvent {
        tl(serde_json::json!({
            "type": "m.room.member", "state_key": user, "sender": user, "event_id": id,
            "origin_server_ts": 5, "content": {"membership": "join"}
        }))
    }

    /// Runs `scan_history` over scripted pages; returns the end, the message IDs found, the
    /// users reached and the `from` token of each request. A request past the script fails.
    async fn run_scan(
        users: &[(&str, &str)],
        pages: Vec<(Vec<TimelineEvent>, Option<&str>)>,
    ) -> (ScanEnd, Vec<String>, Vec<String>, Vec<Option<String>>) {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let mut script: std::collections::VecDeque<_> =
            pages.into_iter().map(|(chunk, end)| HistoryPage { chunk, end: end.map(str::to_owned) }).collect();
        let seen = calls.clone();
        let mut open: HashMap<OwnedUserId, OwnedEventId> =
            users.iter().map(|(u, j)| ((*u).try_into().unwrap(), (*j).try_into().unwrap())).collect();
        let (mut events, mut reached) = (Vec::new(), Vec::new());
        let room: OwnedRoomId = "!r:x".try_into().unwrap();
        let end = scan_history(&room, &mut open, &mut events, &mut reached, |_, from| {
            seen.lock().unwrap().push(from);
            std::future::ready(script.pop_front())
        })
        .await;
        let ids = events.iter().map(|m| m.event_id.to_string()).collect();
        let mut users: Vec<String> = reached.iter().map(ToString::to_string).collect();
        users.sort();
        let calls = calls.lock().unwrap().clone();
        (end, ids, users, calls)
    }

    /// Messages far older than the join are still read, and only the join event ID stops the scan.
    #[tokio::test]
    async fn history_scan_stops_at_the_join_event_not_a_timestamp() {
        let chunk = vec![msg("$new", "@u:x", 4_000_000_000_000), msg("$ancient", "@u:x", 1), join_ev("$j", "@u:x")];
        let (end, ids, reached, calls) = run_scan(&[("@u:x", "$j")], vec![(chunk, Some("t1"))]).await;
        assert_eq!(
            (end, ids, reached),
            (ScanEnd::Reached, vec!["$new".into(), "$ancient".into()], vec!["@u:x".into()])
        );
        assert_eq!(calls, [None], "stopped on the first page");
    }

    /// An empty page that still has an `end` token is not the start of the room.
    #[tokio::test]
    async fn empty_history_page_with_an_end_token_keeps_paging() {
        let pages = vec![(vec![], Some("t1")), (vec![msg("$m", "@u:x", 9), join_ev("$j", "@u:x")], None)];
        let (end, ids, reached, calls) = run_scan(&[("@u:x", "$j")], pages).await;
        assert_eq!((end, ids, reached), (ScanEnd::Reached, vec!["$m".into()], vec!["@u:x".into()]));
        assert_eq!(calls, [None, Some("t1".to_owned())]);
    }

    /// No `end` token is the start of the room: every user still open is reached.
    #[tokio::test]
    async fn history_scan_without_an_end_token_reaches_everyone() {
        let (end, _, reached, calls) = run_scan(&[("@a:x", "$ja"), ("@b:x", "$jb")], vec![(vec![], None)]).await;
        assert_eq!((end, reached), (ScanEnd::Reached, vec!["@a:x".into(), "@b:x".into()]));
        assert_eq!(calls.len(), 1);
    }

    /// Pages that never reach a join stop at `SCAN_PAGES`; a failed page ends the scan as an error.
    #[tokio::test]
    async fn history_scan_is_bounded_by_the_page_budget() {
        let pages = (0..SCAN_PAGES + 5).map(|_| (vec![], Some("t"))).collect();
        let (end, _, reached, calls) = run_scan(&[("@u:x", "$j")], pages).await;
        assert_eq!((end, reached.len(), calls.len()), (ScanEnd::Budget, 0, SCAN_PAGES));
        let (end, ..) = run_scan(&[("@u:x", "$j")], vec![]).await;
        assert_eq!(end, ScanEnd::Error);
    }

    #[test]
    fn redactions_have_their_own_cap_apart_from_notices_and_invites() {
        let (a, rec) = Actions::recording("@bot:x".try_into().unwrap());
        let room: OwnedRoomId = "!r:x".try_into().unwrap();
        let ids: Vec<OwnedEventId> = vec!["$e".try_into().unwrap()];
        // Full notice slots do not stop a redaction, or an invite.
        let slots: Vec<_> = (0..MAX_QUEUED_NOTICES).map(|_| a.notice_slot().unwrap()).collect();
        a.redact(room.clone(), ids.clone(), "test");
        assert_eq!(rec.lock().unwrap().len(), 1);
        a.answer_invite(room.clone(), false);
        assert_eq!(rec.lock().unwrap().len(), 2, "a full notice queue does not block invites");
        drop(slots);
        // Full redaction slots drop redactions and leave the notice slots free.
        let reds: Vec<_> =
            (0..MAX_QUEUED_REDACTIONS).map(|_| take_slot(&a.redactions, MAX_QUEUED_REDACTIONS).unwrap()).collect();
        a.redact(room.clone(), ids.clone(), "test");
        assert_eq!(rec.lock().unwrap().len(), 2, "dropped while the redaction queue is full");
        assert!(a.notice_slot().is_some());
        drop(reds);
        a.redact(room.clone(), ids, "test");
        assert_eq!(rec.lock().unwrap().len(), 3);
        assert_eq!(a.redactions.load(Ordering::SeqCst), 0, "slots are given back");
        assert_eq!(a.notices.load(Ordering::SeqCst), 0, "a redaction takes no notice slot");

        // An invite flood fills only the invite cap: notices still get slots.
        let invites: Vec<_> =
            (0..MAX_QUEUED_INVITES).map(|_| take_slot(&a.invites, MAX_QUEUED_INVITES).unwrap()).collect();
        a.answer_invite(room.clone(), false);
        assert_eq!(rec.lock().unwrap().len(), 3, "dropped past the invite cap");
        a.answer_invite(room, true);
        assert_eq!(rec.lock().unwrap().len(), 4, "an accept is never dropped");
        assert!(a.notice_slot().is_some());
        drop(invites);
        assert_eq!(a.invites.load(Ordering::SeqCst), 0);
    }

    /// Runs `redact_each` over scripted outcomes; returns the IDs sent in order, the waits, and the result.
    async fn run_redact(
        n: usize,
        script: Vec<Result<(), Failure>>,
        budget: Duration,
        stop_after_waits: usize,
    ) -> (Vec<String>, Vec<Duration>, usize) {
        let room: OwnedRoomId = "!r:x".try_into().unwrap();
        let ids: Vec<OwnedEventId> = (0..n).map(|i| format!("$e{i}").try_into().unwrap()).collect();
        let sent = Arc::new(Mutex::new(Vec::new()));
        let waits = Arc::new(Mutex::new(Vec::new()));
        let script = Arc::new(Mutex::new(std::collections::VecDeque::from(script)));
        let (s2, w2) = (sent.clone(), waits.clone());
        let left = redact_each(
            &room,
            ids,
            budget,
            |id| {
                s2.lock().unwrap().push(id.to_string());
                let r = script.lock().unwrap().pop_front().unwrap_or(Ok(()));
                std::future::ready(r)
            },
            |d| {
                let mut w = w2.lock().unwrap();
                w.push(d);
                std::future::ready(w.len() <= stop_after_waits)
            },
        )
        .await;
        let (sent, waits) = (sent.lock().unwrap().clone(), waits.lock().unwrap().clone());
        (sent, waits, left)
    }

    fn rate_limited(ms: Option<u64>) -> Result<(), Failure> {
        Err(Failure::RateLimited { retry_after_ms: ms })
    }

    /// A 429 waits the server's `retry_after` and repeats the same ID; the rest follow in order.
    #[tokio::test]
    async fn redaction_waits_out_a_429_and_repeats_the_id() {
        let script = vec![Ok(()), rate_limited(Some(4_321)), rate_limited(None), Ok(())];
        let (sent, waits, left) = run_redact(3, script, MAX_REDACT_LIMITED, usize::MAX).await;
        assert_eq!(sent, ["$e0", "$e1", "$e1", "$e1", "$e2"]);
        assert_eq!(waits, [Duration::from_millis(4_321), Duration::from_millis(DEFAULT_RETRY_AFTER_MS)]);
        assert_eq!(left, 0);
    }

    /// Waits are bounded in total: past the budget the IDs left are dropped.
    #[tokio::test]
    async fn redaction_gives_up_when_the_waits_pass_the_budget() {
        let script = (0..20).map(|_| rate_limited(Some(60_000))).collect();
        let (sent, waits, left) = run_redact(3, script, Duration::from_secs(300), usize::MAX).await;
        assert_eq!(waits.len(), 5, "five waits of 60 s fill 300 s");
        assert_eq!(sent.len(), 6);
        assert_eq!(left, 3, "the stuck ID and the two after it");
    }

    /// A permanent failure other than 401 or 403 skips the ID; a 401, a 403, a transient failure
    /// or shutdown during a wait stops the rest.
    #[tokio::test]
    async fn redaction_skips_failed_ids_and_stops_at_shutdown() {
        let script = vec![Err(Failure::Permanent("HTTP 404: Not Found".into())), Ok(())];
        let (sent, waits, left) = run_redact(2, script, MAX_REDACT_LIMITED, usize::MAX).await;
        assert_eq!((sent.len(), waits.len(), left), (2, 0, 1));
        let transient = || Err(Failure::Transient { why: "timed out".into(), sent: true });
        let permanent = |why: &str| Err(Failure::Permanent(why.into()));
        for stop in [permanent("HTTP 401: Unauthorized"), permanent("HTTP 403: Forbidden"), transient()] {
            let (sent, _, left) = run_redact(4, vec![Ok(()), stop], MAX_REDACT_LIMITED, usize::MAX).await;
            assert_eq!((sent.len(), left), (2, 3));
        }
        let (sent, _, left) = run_redact(3, vec![Ok(()), rate_limited(Some(1_000))], MAX_REDACT_LIMITED, 0).await;
        assert_eq!((sent.len(), left), (2, 2));
    }

    /// `drain` also waits for a room scan and a notice, so shutdown does not lose them.
    #[tokio::test]
    async fn drain_waits_for_scans_and_notices() {
        for which in 0..2 {
            let (a, _rx) = actions();
            let sem = if which == 0 { a.scan_sem.clone() } else { a.notice_sem.clone() };
            let held = sem.acquire_owned().await.unwrap();
            let drain = a.drain();
            tokio::pin!(drain);
            assert!(tokio::time::timeout(Duration::from_millis(100), &mut drain).await.is_err());
            drop(held);
            tokio::time::timeout(Duration::from_secs(2), drain).await.expect("drain finishes once released");
        }
    }

    #[test]
    fn retry_after_is_read_from_a_429_body() {
        let limited = r#"{"errcode":"M_LIMIT_EXCEEDED","error":"Too Many Requests","retry_after_ms":4321}"#;
        assert_eq!(retry_after_ms(&api_error(429, limited)), Some(4321));
        assert_eq!(retry_after_ms(&api_error(429, r#"{"errcode":"M_LIMIT_EXCEEDED","error":"x"}"#)), None);
        assert_eq!(retry_after_ms(&api_error(429, "not json")), None);
        assert_eq!(retry_after_ms(&api_error(403, r#"{"errcode":"M_FORBIDDEN","error":"x"}"#)), None);
    }

    fn limited(retry_after_ms: Option<u64>) -> matrix_sdk::Error {
        let extra = retry_after_ms.map_or(String::new(), |ms| format!(r#","retry_after_ms":{ms}"#));
        test_sdk_error(429, &format!(r#"{{"errcode":"M_LIMIT_EXCEEDED","error":"x"{extra}}}"#))
    }

    #[test]
    fn retry_after_honours_the_server_up_to_a_minute() {
        let ms = |ms| Some(Duration::from_millis(ms));
        assert_eq!(retry_after(&limited(Some(30_000)), None), ms(30_000));
        assert_eq!(retry_after(&limited(Some(120_000)), None), ms(60_000));
        assert_eq!(retry_after(&limited(Some(10)), None), ms(1_000));
        // No hint: the default if there is one, else none.
        assert_eq!(retry_after(&limited(None), None), None);
        assert_eq!(retry_after(&limited(None), Some(DEFAULT_RETRY_AFTER_MS)), ms(DEFAULT_RETRY_AFTER_MS));
        assert_eq!(DEFAULT_RETRY_AFTER_MS, 10_000);
        assert_eq!(retry_after(&test_sdk_error(500, "{}"), Some(5_000)), None);
    }

    /// A room that records whether a kick was sent.
    struct Fake {
        sent: Arc<Mutex<bool>>,
        joined: bool,
        still_member: Option<bool>,
        /// The user leaves after the first membership check.
        leaves_after_first_check: bool,
        checks: Arc<Mutex<u32>>,
        may_remove: Result<bool, String>,
        send_remove: Result<(), Failure>,
    }

    impl Default for Fake {
        fn default() -> Self {
            Self {
                sent: Arc::new(Mutex::new(false)),
                joined: true,
                still_member: Some(true),
                leaves_after_first_check: false,
                checks: Arc::default(),
                may_remove: Ok(true),
                send_remove: Ok(()),
            }
        }
    }

    impl Fake {
        fn new(sent: Arc<Mutex<bool>>) -> Self {
            Self { sent, ..Default::default() }
        }
    }

    impl RemoveTarget for Fake {
        fn joined(&self) -> bool {
            self.joined
        }
        async fn still_member(&self, _: &UserId) -> Option<bool> {
            tokio::task::yield_now().await;
            let mut n = self.checks.lock().unwrap();
            *n += 1;
            if *n > 1 && self.leaves_after_first_check { Some(false) } else { self.still_member }
        }
        async fn may_remove(&self, _: &UserId, _: &UserId, _: bool) -> Result<bool, String> {
            tokio::task::yield_now().await;
            self.may_remove.clone()
        }
        async fn send_remove(&self, _: &UserId, _: bool, _: &str) -> Result<(), Failure> {
            tokio::task::yield_now().await;
            match &self.send_remove {
                Ok(()) => {
                    *self.sent.lock().unwrap() = true;
                    Ok(())
                }
                Err(f) => Err(f.clone()),
            }
        }
    }

    fn actions() -> (Actions, mpsc::Receiver<ActionResult>) {
        let (tx, rx) = mpsc::channel(1024);
        let a = Actions {
            client: None,
            bot: "@bot:x".try_into().unwrap(),
            sem: Arc::new(Semaphore::new(1)),
            mod_sem: Arc::new(Semaphore::new(1)),
            remove_gate: Arc::default(),
            redact_sem: Arc::new(Semaphore::new(1)),
            redactions: Arc::default(),
            notice_sem: Arc::new(Semaphore::new(1)),
            notices: Arc::default(),
            attachment_sem: Arc::new(Semaphore::new(1)),
            attachments: Arc::default(),
            invite_sem: Arc::new(Semaphore::new(1)),
            invites: Arc::default(),
            scan_sem: Arc::new(Semaphore::new(1)),
            power_sem: Arc::new(Semaphore::new(1)),
            permits: 1,
            notice_permits: 1,
            tx,
            shutdown: watch::channel(false).1,
            record: None,
            test_non_direct_rooms: Arc::new(std::sync::Mutex::new(std::collections::HashSet::new())),
        };
        (a, rx)
    }

    fn removal(cancel: &Arc<AtomicBool>) -> Removal {
        Removal {
            join: JoinRef {
                room: "!r:x".try_into().unwrap(),
                user: "@u:x".try_into().unwrap(),
                join_event_id: "$j".try_into().unwrap(),
                attempt: 1,
            },
            ban: false,
            counts: true,
            reason: "r".into(),
            cancel: cancel.clone(),
        }
    }

    /// A user who passes while the removal waits for a permit is not removed.
    #[tokio::test]
    async fn cancelled_while_waiting_sends_nothing() {
        let (a, mut rx) = actions();
        let busy = a.mod_sem.clone().acquire_owned().await.unwrap();
        let sent = Arc::new(Mutex::new(false));
        let cancel = Arc::new(AtomicBool::new(false));
        a.spawn_remove(Some(Fake::new(sent.clone())), removal(&cancel));
        tokio::task::yield_now().await;
        cancel.store(true, Ordering::SeqCst);
        drop(busy);
        assert!(matches!(rx.recv().await, Some(ActionResult::Cancelled)));
        assert!(!*sent.lock().unwrap());

        // Not cancelled: the kick goes out.
        let sent = Arc::new(Mutex::new(false));
        a.spawn_remove(Some(Fake::new(sent.clone())), removal(&Arc::default()));
        assert!(matches!(rx.recv().await, Some(ActionResult::Removed { counts: true, .. })));
        assert!(*sent.lock().unwrap());
    }

    #[tokio::test]
    async fn run_remove_not_member_when_membership_left() {
        let (a, mut rx) = actions();
        let fake = Fake { still_member: Some(false), ..Fake::default() };
        a.spawn_remove(Some(fake), removal(&Arc::default()));
        assert!(matches!(rx.recv().await, Some(ActionResult::NotMember { .. })));
    }

    #[tokio::test]
    async fn run_remove_429_sets_gate_and_cancel_is_checked_after_it() {
        let (a, mut rx) = actions();
        let fake = Fake { send_remove: Err(Failure::RateLimited { retry_after_ms: Some(300) }), ..Fake::default() };
        a.spawn_remove(Some(fake), removal(&Arc::default()));
        assert!(matches!(rx.recv().await, Some(ActionResult::RemoveFailed { .. })));
        assert!(a.remove_gate.state().open_at > mono_ms());
        let cancel = Arc::new(AtomicBool::new(false));
        a.spawn_remove(Some(Fake::default()), removal(&cancel));
        tokio::time::sleep(Duration::from_millis(100)).await;
        cancel.store(true, Ordering::SeqCst);
        assert!(matches!(rx.recv().await, Some(ActionResult::Cancelled)));
    }

    /// Removals queued behind a 429 leave one per `retry_after`, not together.
    #[test]
    fn gate_releases_one_removal_per_retry_after() {
        let gate = RemoveGate::default();
        assert_eq!(gate.reserve(1_000), Ok(0), "open before any 429");
        gate.limited(1_000, Some(2_000));
        assert_eq!(gate.reserve(1_000), Ok(2_000));
        assert_eq!(gate.reserve(1_000), Ok(4_000));
        assert_eq!(gate.reserve(1_500), Ok(5_500));
        // A queue longer than the cap goes back to the engine and takes no slot.
        let long = RemoveGate::default();
        long.limited(0, Some(30_000));
        assert_eq!(long.reserve(0), Ok(30_000));
        assert_eq!(long.reserve(0), Ok(60_000));
        assert_eq!(long.reserve(0), Err(90_000));
        assert_eq!(long.reserve(0), Err(90_000));
        // Once the last slot has passed the gate is open again.
        assert_eq!(long.reserve(90_000), Ok(0));
        // A later 429 never shortens the wait already promised.
        gate.limited(1_000, Some(500));
        assert_eq!(gate.reserve(1_000), Ok(8_000));
    }

    /// A user who leaves while the removal waits at the gate gets `NotMember`, not a kick
    /// that the server answers with a 403.
    #[tokio::test]
    async fn membership_is_checked_again_after_the_gate_wait() {
        let (a, mut rx) = actions();
        a.remove_gate.limited(mono_ms(), Some(500));
        let sent = Arc::new(Mutex::new(false));
        let fake = Fake { leaves_after_first_check: true, ..Fake::new(sent.clone()) };
        a.spawn_remove(Some(fake), removal(&Arc::default()));
        assert!(matches!(rx.recv().await, Some(ActionResult::NotMember { .. })));
        assert!(!*sent.lock().unwrap());
    }

    /// Removals asleep at the gate end at shutdown, so `drain` does not wait out the gate.
    #[tokio::test]
    async fn gate_sleep_ends_at_shutdown() {
        let (mut a, mut rx) = actions();
        let (stop, stopped) = watch::channel(false);
        a.shutdown = stopped;
        a.remove_gate.limited(mono_ms(), Some(60_000));
        let sent = Arc::new(Mutex::new(false));
        a.spawn_remove(Some(Fake::new(sent.clone())), removal(&Arc::default()));
        tokio::time::sleep(Duration::from_millis(50)).await;
        stop.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(2), a.drain()).await.expect("drain waited out the gate");
        let result = rx.recv().await;
        assert!(
            matches!(result, Some(ActionResult::RemoveFailed { failure: Failure::RateLimited { .. }, .. })),
            "{result:?}"
        );
        assert!(!*sent.lock().unwrap());
    }

    /// A 429 on a notice or redaction holds its permit for at most 10 s.
    #[test]
    fn request_retries_wait_at_most_ten_seconds() {
        let limited =
            |ms| test_sdk_error(429, &format!(r#"{{"errcode":"M_LIMIT_EXCEEDED","error":"x","retry_after_ms":{ms}}}"#));
        assert_eq!(bounded_retry_delay(&limited(60_000)), Some(Duration::from_secs(10)));
        assert_eq!(bounded_retry_delay(&limited(3_000)), Some(Duration::from_secs(3)));
        assert_eq!(bounded_retry_delay(&test_sdk_error(500, "{}")), None);
    }

    #[tokio::test]
    async fn run_remove_bans_non_member() {
        let (a, mut rx) = actions();
        let fake = Fake { still_member: Some(false), ..Fake::default() };
        a.spawn_remove(Some(fake), Removal { ban: true, ..removal(&Arc::default()) });
        assert!(matches!(rx.recv().await, Some(ActionResult::Removed { banned: true, .. })));
    }

    #[tokio::test]
    async fn run_remove_no_power_when_may_remove_false() {
        let (a, mut rx) = actions();
        let fake = Fake { may_remove: Ok(false), ..Fake::default() };
        a.spawn_remove(Some(fake), removal(&Arc::default()));
        assert!(matches!(rx.recv().await, Some(ActionResult::NoPower { banning: false, .. })));
    }

    #[tokio::test]
    async fn run_remove_permanent_failure() {
        let (a, mut rx) = actions();
        let fake = Fake { send_remove: Err(Failure::Permanent("forbidden".into())), ..Fake::default() };
        a.spawn_remove(Some(fake), removal(&Arc::default()));
        assert!(matches!(
            rx.recv().await,
            Some(ActionResult::RemoveFailed { failure: Failure::Permanent(s), .. }) if s == "forbidden"
        ));
    }

    #[tokio::test]
    async fn run_remove_rate_limited_failure() {
        let (a, mut rx) = actions();
        let fake = Fake { send_remove: Err(Failure::RateLimited { retry_after_ms: Some(5_000) }), ..Fake::default() };
        a.spawn_remove(Some(fake), removal(&Arc::default()));
        assert!(matches!(
            rx.recv().await,
            Some(ActionResult::RemoveFailed { failure: Failure::RateLimited { retry_after_ms: Some(5_000) }, .. })
        ));
    }

    /// A result send that waits on a full channel must not hold a permit: `drain`
    /// takes all of them.
    #[tokio::test]
    async fn a_blocked_result_send_does_not_hold_a_permit() {
        let (mut a, _rx) = actions();
        let (tx, mut results) = mpsc::channel(1);
        a.tx = tx;
        a.tx.send(ActionResult::Cancelled).await.unwrap();
        a.spawn(async { Some(ActionResult::Cancelled) });
        tokio::time::sleep(Duration::from_millis(50)).await;
        tokio::time::timeout(Duration::from_secs(2), a.drain()).await.expect("drain waited behind the send");
        assert!(results.recv().await.is_some());
        assert!(results.recv().await.is_some());
    }

    #[test]
    fn notices_past_the_cap_are_dropped_and_slots_come_back() {
        let (a, _rx) = actions();
        let slots: Vec<_> = (0..MAX_QUEUED_NOTICES).map(|_| a.notice_slot().expect("under the cap")).collect();
        assert!(a.notice_slot().is_none());
        assert!(a.notice_slot().is_none());
        drop(slots);
        assert!(a.notice_slot().is_some());
        assert_eq!(a.notices.load(Ordering::SeqCst), 0);
    }

    /// Notices have their own permits: scans holding every shared permit do not delay them.
    #[tokio::test]
    async fn notices_do_not_wait_behind_scans() {
        let (a, mut rx) = actions();
        let _scans = a.sem.clone().acquire_many_owned(a.permits).await.unwrap();
        a.spawn_notice(async { Some(ActionResult::Cancelled) });
        let got = tokio::time::timeout(Duration::from_secs(2), rx.recv()).await;
        assert!(matches!(got, Ok(Some(ActionResult::Cancelled))));
    }

    #[test]
    fn attachments_past_the_cap_are_dropped_and_slots_come_back() {
        let (a, _rx) = actions();
        let slots: Vec<_> = (0..MAX_QUEUED_ATTACHMENTS)
            .map(|_| take_slot(&a.attachments, MAX_QUEUED_ATTACHMENTS).expect("under the cap"))
            .collect();
        assert!(take_slot(&a.attachments, MAX_QUEUED_ATTACHMENTS).is_none());
        drop(slots);
        assert!(take_slot(&a.attachments, MAX_QUEUED_ATTACHMENTS).is_some());
        assert_eq!(a.attachments.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn payload_too_large_matches_json_and_html_413() {
        assert!(is_payload_too_large(&test_sdk_error(413, r#"{"errcode":"M_TOO_LARGE","error":"too big"}"#,)));
        assert!(is_payload_too_large(&test_sdk_error(413, "<html>413 Request Entity Too Large</html>")));
        assert!(!is_payload_too_large(&test_sdk_error(500, "{}")));
        let sdk =
            matrix_sdk::media::MediaError::MediaTooLargeToUpload { max: UInt::from(1u8), current: UInt::from(2u8) };
        assert!(is_payload_too_large(&matrix_sdk::Error::Media(sdk)), "the SDK's own size check");
    }
}
