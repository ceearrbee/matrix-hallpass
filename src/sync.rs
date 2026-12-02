// SPDX-License-Identifier: AGPL-3.0-or-later
//! The sync loop. It hands each response to the engine and never processes events
//! itself, so a slow handler cannot stall the long-poll and vice versa.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use matrix_sdk::Client;
use matrix_sdk::config::{SyncSettings, SyncToken};
use matrix_sdk::ruma::OwnedUserId;
use matrix_sdk::ruma::UInt;
use matrix_sdk::ruma::api::client::filter::{FilterDefinition, LazyLoadOptions};
use matrix_sdk::ruma::api::client::sync::sync_events::v3::Filter;
use tokio::sync::{Notify, mpsc, watch};

use crate::events::{self, Batch};
use crate::sdnotify;

/// Longest long-poll; on a quiet server it bounds how late a removal can fire.
const POLL: Duration = Duration::from_secs(15);
const MIN_POLL: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(60);
/// Timeline events per room per sync. Larger means fewer gaps during raids.
const TIMELINE_LIMIT: u32 = 100;

fn filter() -> Filter {
    let mut f = FilterDefinition::default();
    f.room.timeline.limit = Some(UInt::from(TIMELINE_LIMIT));
    // No member lazy-loading: with it, a limited timeline's state block omits joins
    // by users who sent nothing, which is exactly who this bot must see.
    f.room.state.lazy_load_options = LazyLoadOptions::Disabled;
    f.room.timeline.lazy_load_options = LazyLoadOptions::Disabled;
    // Presence is noise for a bot.
    f.presence.types = Some(Vec::new());
    Filter::FilterDefinition(f)
}

/// One sync response, ready for the engine.
pub struct Synced {
    pub batch: Batch,
    pub token: String,
    /// When the request was sent (ms). Everything sent before this is in the batch
    /// or an earlier one, so deadlines up to this time may fire once it is handled.
    pub started_at: i64,
}

pub struct SyncLoop {
    pub client: Client,
    pub bot: OwnedUserId,
    pub token: Option<String>,
    pub tx: mpsc::Sender<Synced>,
    pub first_sync: Arc<Notify>,
    /// The engine's earliest deadline (ms).
    pub next_deadline: Arc<AtomicI64>,
    pub health: Arc<SyncHealth>,
}

/// What the sync loop tells the engine about its requests: the watchdog stays quiet for
/// a request that hangs, and the log room hears of a long failure.
pub struct SyncHealth {
    base: Instant,
    /// When the current request went out (ms since `base`).
    attempt: AtomicU64,
    /// When the current streak of failures began (ms since `base`, plus 1); 0 for none.
    failing: AtomicU64,
}

impl Default for SyncHealth {
    fn default() -> Self {
        SyncHealth { base: Instant::now(), attempt: AtomicU64::new(0), failing: AtomicU64::new(0) }
    }
}

impl SyncHealth {
    fn elapsed_ms(&self) -> u64 {
        u64::try_from(self.base.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    pub fn attempt_started(&self) {
        self.attempt.store(self.elapsed_ms(), Ordering::Relaxed);
    }

    /// Time since the current request went out (while the loop backs off, since the last one).
    pub fn attempt_age(&self) -> Duration {
        Duration::from_millis(self.elapsed_ms().saturating_sub(self.attempt.load(Ordering::Relaxed)))
    }

    /// A request failed; the first failure of a streak starts its clock.
    pub fn failed(&self) {
        let start = self.elapsed_ms().saturating_add(1);
        let _ = self.failing.compare_exchange(0, start, Ordering::Relaxed, Ordering::Relaxed);
    }

    pub fn worked(&self) {
        self.failing.store(0, Ordering::Relaxed);
    }

    /// How long requests have been failing, `None` while they work.
    pub fn failing_for(&self) -> Option<Duration> {
        match self.failing.load(Ordering::Relaxed) {
            0 => None,
            start => Some(Duration::from_millis(self.elapsed_ms().saturating_sub(start - 1))),
        }
    }
}

/// Long-poll timeout. A deadline fires only after a sync sent after it has been
/// handled, so end the poll at the next deadline, and once it has passed send one
/// sync that returns at once.
fn poll_timeout(next_deadline: i64, last_started: i64, now: i64) -> Duration {
    if next_deadline <= now {
        if last_started >= next_deadline { POLL } else { Duration::ZERO }
    } else {
        let until = u64::try_from(next_deadline - now).unwrap_or(u64::MAX);
        Duration::from_millis(until).clamp(MIN_POLL, POLL)
    }
}

fn is_fatal_sync_error(e: &matrix_sdk::Error) -> bool {
    crate::matrix::is_account_failure(e)
}

impl SyncLoop {
    /// Runs until shutdown. Returns an error only for a fatal account error (see `is_fatal_sync_error`).
    pub async fn run(self, mut shutdown: watch::Receiver<bool>) -> anyhow::Result<()> {
        let SyncLoop { client, bot, mut token, tx, first_sync, next_deadline, health } = self;
        // Our token is saved only after the engine handled the batch. With none,
        // this is a fresh start: the first response is history, not live activity.
        // Known limit: a fresh SDK store (no rooms) syncs from the server's current state, so
        // joins made while the bot was down are not seen; the engine tells the log room.
        let mut initial = token.is_none() || client.rooms().is_empty();
        if initial && token.is_some() {
            tracing::warn!("the SDK store is empty but a sync token was saved; starting a fresh sync");
            token = None;
        }
        let mut backoff = Duration::from_secs(1);
        let mut ready = false;
        let mut failing = false;
        let mut last_started = 0;
        sdnotify::notify("STATUS=first sync");
        loop {
            let started_at = crate::engine::now_ms();
            let timeout = if initial {
                Duration::ZERO
            } else {
                poll_timeout(next_deadline.load(Ordering::Relaxed), last_started, started_at)
            };
            last_started = started_at;
            health.attempt_started();
            let settings = SyncSettings::new()
                .timeout(timeout)
                .filter(filter())
                .token(token.clone().map_or(SyncToken::NoToken, SyncToken::Specific));
            let res = tokio::select! {
                _ = shutdown.changed() => return Ok(()),
                r = client.sync_once(settings) => r,
            };
            match res {
                Ok(resp) => {
                    health.worked();
                    backoff = Duration::from_secs(1);
                    let next = resp.next_batch.clone();
                    let batch = events::convert(&resp, &bot, initial);
                    drop(resp);
                    if tx.send(Synced { batch, token: next.clone(), started_at }).await.is_err() {
                        return Ok(());
                    }
                    token = Some(next);
                    initial = false;
                    if !ready {
                        ready = true;
                        first_sync.notify_one();
                        sdnotify::notify("READY=1\nSTATUS=syncing");
                        tracing::info!("first sync done");
                    } else if failing {
                        failing = false;
                        sdnotify::notify("STATUS=syncing");
                    }
                }
                Err(e) => {
                    failing = true;
                    health.failed();
                    if is_fatal_sync_error(&e) {
                        return Err(e.into());
                    }
                    let delay = crate::actions::retry_after(&e, None).unwrap_or(backoff);
                    tracing::warn!(error = %e, retry_in = ?delay, "sync failed");
                    sdnotify::notify("STATUS=sync failing; retrying");
                    tokio::select! {
                        _ = shutdown.changed() => return Ok(()),
                        () = tokio::time::sleep(delay) => {}
                    }
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn poll_ends_at_the_next_deadline() {
        assert_eq!(poll_timeout(i64::MAX, 0, 1000), POLL);
        assert_eq!(poll_timeout(4000, 0, 1000), Duration::from_secs(3));
        assert_eq!(poll_timeout(100_000, 0, 1000), POLL);
        assert_eq!(poll_timeout(1500, 0, 1000), MIN_POLL);
        assert_eq!(poll_timeout(1001, 0, 1000), MIN_POLL);
        // Passed and no sync sent since: return at once. Already sent one: normal poll.
        assert_eq!(poll_timeout(900, 800, 1000), Duration::ZERO);
        assert_eq!(poll_timeout(900, 950, 1000), POLL);
    }

    #[test]
    fn health_tracks_the_attempt_and_the_start_of_a_failure_streak() {
        let h = SyncHealth::default();
        assert!(h.failing_for().is_none());
        h.failed();
        std::thread::sleep(Duration::from_millis(20));
        h.failed();
        assert!(h.failing_for().is_some_and(|d| d >= Duration::from_millis(20)), "the first failure starts the clock");
        h.attempt_started();
        assert!(h.attempt_age() < Duration::from_millis(20));
        h.worked();
        assert!(h.failing_for().is_none());
    }

    #[test]
    fn fatal_sync_error_classification() {
        use crate::actions::test_sdk_error;
        let fatal =
            |code: &str| is_fatal_sync_error(&test_sdk_error(401, &format!(r#"{{"errcode":"{code}","error":"x"}}"#)));
        assert!(fatal("M_UNKNOWN_TOKEN"));
        assert!(fatal("M_MISSING_TOKEN"));
        assert!(fatal("M_USER_LOCKED"));
        assert!(fatal("M_USER_SUSPENDED"));
        assert!(fatal("M_USER_DEACTIVATED"));
        assert!(!fatal("M_FORBIDDEN"));
        assert!(!is_fatal_sync_error(&test_sdk_error(502, "")));
    }

    /// The SDK wraps a failed token refresh in `HttpError::RefreshToken`.
    fn refresh_failed(status: u16, body: &str) -> matrix_sdk::Error {
        use matrix_sdk::{HttpError, RefreshTokenError};
        let matrix_sdk::Error::Http(inner) = crate::actions::test_sdk_error(status, body) else { unreachable!() };
        let nested = RefreshTokenError::MatrixAuth(Arc::new(*inner));
        matrix_sdk::Error::Http(Box::new(HttpError::RefreshToken(nested)))
    }

    #[test]
    fn a_refresh_token_the_server_rejected_is_fatal_for_sync() {
        let rejected = r#"{"errcode":"M_UNKNOWN_TOKEN","error":"Invalid refresh token"}"#;
        assert!(is_fatal_sync_error(&refresh_failed(401, rejected)));
        assert!(is_fatal_sync_error(&refresh_failed(403, r#"{"errcode":"M_FORBIDDEN","error":"x"}"#)));
        assert!(!is_fatal_sync_error(&refresh_failed(502, "")));
    }

    #[test]
    fn sync_429_waits_the_servers_retry_after_or_backs_off() {
        use crate::actions::{retry_after, test_sdk_error};
        let limited = |extra: &str| {
            test_sdk_error(429, &format!(r#"{{"errcode":"M_LIMIT_EXCEEDED","error":"Too Many Requests"{extra}}}"#))
        };
        // No hint: the caller's own backoff applies.
        assert_eq!(retry_after(&limited(""), None), None);
        // A 30 s hint is followed, and a long one is capped at 60 s.
        assert_eq!(retry_after(&limited(r#","retry_after_ms":30000"#), None), Some(Duration::from_secs(30)));
        assert_eq!(retry_after(&limited(r#","retry_after_ms":600000"#), None), Some(Duration::from_secs(60)));
    }
}
