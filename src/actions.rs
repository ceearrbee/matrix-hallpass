// SPDX-License-Identifier: AGPL-3.0-or-later
//! Requests to the homeserver. Each runs as its own task behind a shared semaphore
//! and reports back to the engine over a channel.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use matrix_sdk::room::MessagesOptions;
use matrix_sdk::room::Room;
use matrix_sdk::ruma::api::error::{ErrorKind, RetryAfter};
use matrix_sdk::ruma::events::Mentions;
use matrix_sdk::ruma::events::room::member::{MembershipState, RoomMemberEventContent};
use matrix_sdk::ruma::events::room::message::RoomMessageEventContent;
use matrix_sdk::ruma::{OwnedEventId, OwnedRoomId, OwnedServerName, OwnedUserId, RoomId, UInt, UserId};
use matrix_sdk::{Client, RoomState};
use tokio::sync::{Semaphore, mpsc, watch};

use crate::events::{self, Ev, MessageEv};
use crate::policy::{DEFAULT_RETRY_AFTER_MS, MAX_RETRY_AFTER_MS};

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
    redact_sem: Arc<Semaphore>,
    /// Challenge notices and command replies, so history scans holding `sem` cannot
    /// hold them back.
    notice_sem: Arc<Semaphore>,
    /// Notices, redactions and invite answers queued or running (see `MAX_QUEUED_NOTICES`).
    notices: Arc<AtomicUsize>,
    /// Permits in each semaphore.
    permits: u32,
    redact_permits: u32,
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
    Remove { join: JoinRef, ban: bool, reason: String },
    Moderate { room: OwnedRoomId, user: OwnedUserId, ban: bool, reason: String, reply_room: OwnedRoomId },
    Challenge { room: OwnedRoomId, body: String, html: Option<String>, users: Vec<Notified>, mention: bool },
    Notice { room: OwnedRoomId, body: String, html: Option<String> },
    Welcome { room: OwnedRoomId, body: String, users: Vec<OwnedUserId> },
    Redact { room: OwnedRoomId, ids: Vec<OwnedEventId> },
    Invite { room: OwnedRoomId, accept: bool },
    Join { room: OwnedRoomId },
    SetNick { room: OwnedRoomId, nick: Option<String> },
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
const SCAN_PAGES: usize = 10;
const SCAN_PAGE_SIZE: u32 = 100;

pub(crate) const OP_TIMEOUT: Duration = Duration::from_secs(65);
const EVENT_FETCH_TIMEOUT: Duration = Duration::from_secs(10);
const MIN_RETRY_AFTER_MS: u64 = 500;
/// Notices, redactions and invite answers queued or running at once. Past this they are
/// dropped: with the homeserver hung, each would otherwise wait for a permit and the
/// queue would grow without bound.
const MAX_QUEUED_NOTICES: usize = 512;

fn classify(e: &matrix_sdk::Error) -> Failure {
    if let Some(api) = e.as_client_api_error() {
        let code = api.status_code.as_u16();
        if code == 429 {
            return Failure::RateLimited { retry_after_ms: retry_after_ms(api) };
        }
        if code >= 500 {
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
/// else `default_ms`, clamped to 0.5..=60 s. With no `default_ms`, a 429 without a
/// `retry_after` is also `None`.
pub(crate) fn retry_after(e: &matrix_sdk::Error, default_ms: Option<u64>) -> Option<Duration> {
    let api = e.as_client_api_error()?;
    if api.status_code.as_u16() != 429 {
        return None;
    }
    let ms = retry_after_ms(api).or(default_ms)?;
    Some(Duration::from_millis(ms.clamp(MIN_RETRY_AFTER_MS, MAX_RETRY_AFTER_MS)))
}

#[derive(Debug)]
enum RetryError<E> {
    Call(E),
    TimedOut,
    TimedOutOnRetry,
}

impl<E: std::fmt::Display> std::fmt::Display for RetryError<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Call(e) => write!(f, "{e}"),
            Self::TimedOut => write!(f, "timed out"),
            Self::TimedOutOnRetry => write!(f, "timed out on retry"),
        }
    }
}

impl<E: std::fmt::Debug + std::fmt::Display> std::error::Error for RetryError<E> {}

/// The longest a notice, redaction or join waits out a 429: removals and sync have
/// their own pacing, and these hold a permit while they wait.
const MAX_REQUEST_RETRY_WAIT: Duration = Duration::from_secs(10);

/// How long to wait before the one retry of a request that got a 429, if it should retry.
fn bounded_retry_delay(e: &matrix_sdk::Error) -> Option<Duration> {
    retry_after(e, Some(DEFAULT_RETRY_AFTER_MS)).map(|d| d.min(MAX_REQUEST_RETRY_WAIT))
}

async fn retry_bounded<T, F, Fut>(op: F) -> Result<T, RetryError<matrix_sdk::Error>>
where
    F: Fn() -> Fut,
    Fut: Future<Output = Result<T, matrix_sdk::Error>>,
{
    match tokio::time::timeout(OP_TIMEOUT, op()).await {
        Ok(Ok(val)) => Ok(val),
        Ok(Err(e)) => {
            if let Some(delay) = bounded_retry_delay(&e) {
                tokio::time::sleep(delay).await;
                match tokio::time::timeout(OP_TIMEOUT, op()).await {
                    Ok(Ok(val)) => Ok(val),
                    Ok(Err(e2)) => Err(RetryError::Call(e2)),
                    Err(_) => Err(RetryError::TimedOutOnRetry),
                }
            } else {
                Err(RetryError::Call(e))
            }
        }
        Err(_) => Err(RetryError::TimedOut),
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
        let pl_res = tokio::time::timeout(OP_TIMEOUT, self.power_levels()).await;
        let pl = match pl_res {
            Ok(Ok(pl)) => pl,
            Ok(Err(e)) => return Err(e.to_string()),
            Err(_) => return Err("power_levels timed out".into()),
        };
        Ok(if ban { pl.user_can_ban_user(bot, user) } else { pl.user_can_kick_user(bot, user) })
    }

    async fn send_remove(&self, user: &UserId, ban: bool, reason: &str) -> Result<(), Failure> {
        // One attempt: a 429 goes back to the engine, which waits the server's retry_after.
        let req = async {
            if ban { self.ban_user(user, Some(reason)).await } else { self.kick_user(user, Some(reason)).await }
        };
        match tokio::time::timeout(OP_TIMEOUT, req).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(classify(&e)),
            Err(_) => Err(Failure::Transient { why: "timed out".into(), sent: true }),
        }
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
        let wait = retry_after_ms.unwrap_or(DEFAULT_RETRY_AFTER_MS).clamp(MIN_RETRY_AFTER_MS, MAX_RETRY_AFTER_MS);
        let wait = i64::try_from(wait).unwrap_or(MAX_GATE_WAIT_MS);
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
        None => tokio::time::timeout(OP_TIMEOUT, client.account().get_display_name())
            .await
            .map_err(|_| "reading the profile name timed out".to_owned())?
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

impl Actions {
    pub fn new(
        client: Client,
        bot: OwnedUserId,
        concurrency: usize,
        tx: mpsc::Sender<ActionResult>,
        shutdown: watch::Receiver<bool>,
    ) -> Self {
        let redact_concurrency = (concurrency / 2).max(1);
        Actions {
            client: Some(client),
            bot,
            sem: Arc::new(Semaphore::new(concurrency)),
            mod_sem: Arc::new(Semaphore::new(concurrency)),
            remove_gate: Arc::default(),
            redact_sem: Arc::new(Semaphore::new(redact_concurrency)),
            notice_sem: Arc::new(Semaphore::new(redact_concurrency)),
            notices: Arc::default(),
            permits: u32::try_from(concurrency).unwrap_or(u32::MAX),
            redact_permits: u32::try_from(redact_concurrency).unwrap_or(u32::MAX),
            notice_permits: u32::try_from(redact_concurrency).unwrap_or(u32::MAX),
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
            notice_sem: Arc::new(Semaphore::new(1)),
            notices: Arc::default(),
            permits: 1,
            redact_permits: 1,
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
        if self.notices.fetch_add(1, Ordering::SeqCst) >= MAX_QUEUED_NOTICES {
            self.notices.fetch_sub(1, Ordering::SeqCst);
            return None;
        }
        Some(NoticeSlot(self.notices.clone()))
    }

    /// Retry decryption of `utd` events and, if `scan`, read the user's messages
    /// since `since_ts` from history.
    pub fn verify(&self, join: JoinRef, utd: Vec<OwnedEventId>, scan: bool, since_ts: i64) {
        record!(self, Request::Verify { join, utd, scan });
        let Some(client) = self.client.clone() else { return };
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
                let ev_res = tokio::time::timeout(EVENT_FETCH_TIMEOUT, room.event(&id, None)).await;
                match ev_res {
                    Ok(Ok(ev)) => {
                        if let Some(Ev::Message(m)) = events::from_timeline_event(&join.room, &ev) {
                            found.push(m);
                        }
                    }
                    Ok(Err(e)) => tracing::debug!(error = %e, event = %id, "re-fetching event failed"),
                    Err(_) => tracing::debug!(event = %id, "re-fetching event timed out"),
                }
            }
            let mut scan_complete = !scan;
            let mut scan_exhausted = false;
            if scan {
                let mut from: Option<String> = None;
                let mut had_error = false;
                'pages: for _ in 0..SCAN_PAGES {
                    let mut opts = MessagesOptions::backward();
                    opts.limit = UInt::from(SCAN_PAGE_SIZE);
                    opts.filter.senders = Some(vec![join.user.clone()]);
                    opts.from = from.take();
                    let page_res = tokio::time::timeout(OP_TIMEOUT, room.messages(opts)).await;
                    let page = match page_res {
                        Ok(Ok(p)) => p,
                        Ok(Err(e)) => {
                            tracing::warn!(error = %e, room = %join.room, "history scan failed");
                            had_error = true;
                            break;
                        }
                        Err(_) => {
                            tracing::warn!(room = %join.room, "history scan timed out");
                            had_error = true;
                            break;
                        }
                    };
                    for ev in &page.chunk {
                        if ev.event_id().is_some_and(|id| id == join.join_event_id)
                            || ev.timestamp.is_some_and(|t| i64::from(t.0) < since_ts)
                        {
                            scan_complete = true;
                            break 'pages;
                        }
                        if let Some(Ev::Message(m)) = events::from_timeline_event(&join.room, ev)
                            && m.sender == join.user
                        {
                            found.push(m);
                        }
                    }
                    match page.end {
                        Some(end) if !page.chunk.is_empty() => from = Some(end),
                        _ => {
                            scan_complete = true;
                            break;
                        }
                    }
                }
                if !scan_complete && !had_error {
                    scan_exhausted = true;
                }
            }
            // Oldest first, as they happened.
            found.sort_by_key(|m| m.ts);
            Some(ActionResult::Verified { join, events: found, scan_complete, scan_exhausted })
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
        let Some(client) = self.client.clone() else { return };
        // Counted with notices, so a hung homeserver cannot queue posts without limit.
        // A dropped post reports as failed, which the engine retries a few times.
        let slot = self.notice_slot();
        self.spawn_notice(async move {
            let Some(_slot) = slot else {
                return Some(ActionResult::ChallengeSent { room: room_id, users, event_id: None });
            };
            let event_id = match client.get_room(&room_id) {
                Some(room) => {
                    let mentions = if mention {
                        Mentions::with_user_ids(users.iter().map(|(u, _)| u.clone()))
                    } else {
                        Mentions::new()
                    };
                    let content = match &html {
                        Some(h) => RoomMessageEventContent::notice_html(&body, h).add_mentions(mentions),
                        None => RoomMessageEventContent::notice_plain(&body).add_mentions(mentions),
                    };
                    match retry_bounded(|| async { room.send(content.clone()).await }).await {
                        Ok(r) => Some(r.response.event_id),
                        Err(e) => {
                            tracing::warn!(room = %room_id, error = %e, "sending challenge failed");
                            None
                        }
                    }
                }
                None => None,
            };
            Some(ActionResult::ChallengeSent { room: room_id, users, event_id })
        });
    }

    /// A notice with no mentions: command replies and the audit log.
    pub fn notice_html(&self, room_id: OwnedRoomId, body: String, html: Option<String>) {
        record!(self, Request::Notice { room: room_id, body: body.clone(), html: html.clone() });
        let Some(client) = self.client.clone() else { return };
        let Some(slot) = self.notice_slot() else {
            tracing::warn!(room = %room_id, "too many notices queued; dropping one");
            return;
        };
        self.spawn_notice(async move {
            let _slot = slot;
            let room = client.get_room(&room_id)?;
            let content = match &html {
                Some(h) => RoomMessageEventContent::notice_html(&body, h).add_mentions(Mentions::new()),
                None => RoomMessageEventContent::notice_plain(&body).add_mentions(Mentions::new()),
            };
            if let Err(e) = retry_bounded(|| async { room.send(content.clone()).await }).await {
                tracing::warn!(room = %room_id, error = %e, "sending notice failed");
            }
            None
        });
    }

    /// A pass message that mentions the users it names.
    pub fn welcome(&self, room_id: OwnedRoomId, body: String, html: String, users: Vec<OwnedUserId>) {
        record!(self, Request::Welcome { room: room_id, body: body.clone(), users: users.clone() });
        let Some(client) = self.client.clone() else { return };
        let Some(slot) = self.notice_slot() else {
            tracing::warn!(room = %room_id, "too many notices queued; dropping a pass message");
            return;
        };
        self.spawn_notice(async move {
            let _slot = slot;
            let room = client.get_room(&room_id)?;
            let content =
                RoomMessageEventContent::notice_html(&body, &html).add_mentions(Mentions::with_user_ids(users));
            if let Err(e) = retry_bounded(|| async { room.send(content.clone()).await }).await {
                tracing::warn!(room = %room_id, error = %e, "sending pass message failed");
            }
            None
        });
    }

    pub fn room_label(&self, room: &RoomId) -> Option<String> {
        let r = self.client.as_ref()?.get_room(room)?;
        r.name().or_else(|| r.canonical_alias().map(|a| a.to_string()))
    }

    pub fn redact(&self, room_id: OwnedRoomId, ids: Vec<OwnedEventId>, reason: &'static str) {
        if ids.is_empty() {
            return;
        }
        let Some(slot) = self.notice_slot() else {
            tracing::warn!(room = %room_id, "too many requests queued; dropping a redaction");
            return;
        };
        record!(self, Request::Redact { room: room_id, ids: ids.clone() });
        let Some(client) = self.client.clone() else { return };
        self.spawn_on(self.redact_sem.clone(), async move {
            let _slot = slot;
            let room = client.get_room(&room_id)?;
            for id in ids {
                if let Err(e) = retry_bounded(|| async {
                    room.redact(&id, Some(reason), None).await.map_err(matrix_sdk::Error::from)
                })
                .await
                {
                    tracing::warn!(room = %room_id, event = %id, error = %e, "redaction failed");
                }
            }
            None
        });
    }

    /// Accept or refuse an invite.
    pub fn answer_invite(&self, room_id: OwnedRoomId, accept: bool) {
        // Anyone can invite the bot, so these are capped like notices.
        let Some(slot) = self.notice_slot() else {
            tracing::warn!(room = %room_id, "too many requests queued; dropping an invite answer");
            return;
        };
        record!(self, Request::Invite { room: room_id, accept });
        let Some(client) = self.client.clone() else { return };
        self.spawn(async move {
            let _slot = slot;
            let room = client.get_room(&room_id)?;
            let fut = async { if accept { room.join().await } else { room.leave().await } };
            match tokio::time::timeout(OP_TIMEOUT, fut).await {
                Ok(Ok(())) => tracing::info!(room = %room_id, accept, "answered invite"),
                Ok(Err(e)) => tracing::warn!(room = %room_id, accept, error = %e, "answering invite failed"),
                Err(_) => tracing::warn!(room = %room_id, accept, "answering invite timed out"),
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
        let _c = self.redact_sem.acquire_many(self.redact_permits).await;
        let _d = self.notice_sem.acquire_many(self.notice_permits).await;
    }

    /// The SDK client; `None` only in tests.
    pub fn client(&self) -> Option<&Client> {
        self.client.as_ref()
    }

    /// Joined member count, for `status`. Local only.
    pub fn joined_count(&self, room_id: &OwnedRoomId) -> Option<u64> {
        Some(self.client.as_ref()?.get_room(room_id)?.joined_members_count())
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

    #[test]
    fn redactions_and_invite_answers_share_the_notice_cap() {
        let (a, rec) = Actions::recording("@bot:x".try_into().unwrap());
        let room: OwnedRoomId = "!r:x".try_into().unwrap();
        let ids: Vec<OwnedEventId> = vec!["$e".try_into().unwrap()];
        let slots: Vec<_> = (0..MAX_QUEUED_NOTICES).map(|_| a.notice_slot().unwrap()).collect();
        a.redact(room.clone(), ids.clone(), "test");
        a.answer_invite(room.clone(), false);
        assert!(rec.lock().unwrap().is_empty(), "dropped while the queue is full");
        drop(slots);
        a.redact(room.clone(), ids, "test");
        a.answer_invite(room, false);
        assert_eq!(rec.lock().unwrap().len(), 2);
        assert_eq!(a.notices.load(Ordering::SeqCst), 0, "slots are given back");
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
        assert_eq!(retry_after(&limited(Some(10)), None), ms(500));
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
            notice_sem: Arc::new(Semaphore::new(1)),
            notices: Arc::default(),
            permits: 1,
            redact_permits: 1,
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
}
