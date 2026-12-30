// SPDX-License-Identifier: AGPL-3.0-or-later
//! The bot's own SQLite state (separate from the SDK store).

use std::collections::HashMap;
use std::path::Path;

use matrix_sdk::ruma::{OwnedEventId, OwnedRoomId, OwnedUserId, RoomId, UserId};
use rusqlite::types::Value;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use crate::config::{Mode, PolicyLayer};

pub const MAX_SEEN: usize = 128;
pub const MAX_UTD: usize = 8;
pub const MAX_REPLIES: usize = 32;
pub const MAX_SENT: usize = 128;

/// The schema a new database starts with.
const BASELINE_VERSION: i64 = 3;
/// `MIGRATIONS[i]` takes a database from version `BASELINE_VERSION + i` to the next. Add a
/// step and raise `SCHEMA_VERSION` with it. A version outside the two is refused.
const MIGRATIONS: &[&str] = &[
    // 3 -> 4: rooms added with `watch`. Names are checked by the engine; a UNIQUE index would
    // turn a stale clash into a failed write, which stops the engine.
    "CREATE TABLE watched(room_id TEXT PRIMARY KEY, name TEXT, added_by TEXT NOT NULL,
       added_at INTEGER NOT NULL) WITHOUT ROWID;",
    // 4 -> 5: names `rename` gave config-file rooms; a NULL name clears the file's name.
    "CREATE TABLE room_names(room_id TEXT PRIMARY KEY, name TEXT) WITHOUT ROWID;",
    // 5 -> 6: no table change. Stored overrides may hold `nick`, which older builds cannot
    // read and would ignore with every other setting of the room; they refuse version 6.
    "",
    // 6 -> 7: `stats` and the daily summary read one room's rows since a time; this index
    // covers that query (and the one without a time).
    "DROP INDEX stats_by_room;
     CREATE INDEX stats_by_room_time ON stats_events(room_id, ts, kind);",
    // 7 -> 8: daily stats rollup table for long-term over-time reports, backfilled from `stats_events`.
    "CREATE TABLE stats_daily(
         day INTEGER NOT NULL,
         room_id TEXT NOT NULL,
         kind TEXT NOT NULL,
         count INTEGER NOT NULL,
         PRIMARY KEY (room_id, day, kind)
     ) WITHOUT ROWID;
     INSERT INTO stats_daily(day, room_id, kind, count)
         SELECT ts / 86400000, room_id, kind, COUNT(*)
         FROM stats_events
         WHERE typeof(ts) = 'integer' AND ts >= 0
         GROUP BY ts / 86400000, room_id, kind;",
    // 8 -> 9: index `passed` by user for cross-room lookups, and refuse older builds
    // that cannot read `cross_room_*` keys in `overrides`.
    "CREATE INDEX passed_by_user ON passed(user_id, passed_at DESC, room_id);",
    // 9 -> 10: users who passed and still have to be given voice (mode `react`). Older builds
    // cannot read `react` in `pending` and `overrides`; they refuse version 10.
    "CREATE TABLE voice_due(room_id TEXT NOT NULL, user_id TEXT NOT NULL,
       PRIMARY KEY(room_id, user_id)) WITHOUT ROWID;",
];
/// The newest schema this build reads.
const SCHEMA_VERSION: i64 = 10;

/// A joiner who has not yet passed.
#[derive(Clone, Debug, PartialEq)]
pub struct Pending {
    pub room: OwnedRoomId,
    pub user: OwnedUserId,
    pub join_event_id: OwnedEventId,
    /// Milliseconds since the epoch.
    pub joined_at: i64,
    pub deadline: i64,
    pub mode: Mode,
    pub required: u32,
    pub code: Option<String>,
    pub msg_count: u32,
    pub attempts: u32,
    pub challenge_event_id: Option<OwnedEventId>,
    /// Set when the user left before passing. The row is kept until the deadline, so
    /// leaving and rejoining does not restart the clock.
    pub left_at: Option<i64>,
    /// A sync gap happened after the join: check history before kicking.
    pub needs_verify: bool,
    pub extra: Extra,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Extra {
    /// Events already counted, so a replayed sync does not count twice.
    pub seen: Vec<OwnedEventId>,
    /// Encrypted events we could not decrypt yet. Retried before a kick.
    pub utd: Vec<OwnedEventId>,
    /// The user's captcha messages, redacted on resolution if configured.
    pub replies: Vec<OwnedEventId>,
    /// Every message while pending, for `redact_on_removal`: `seen` skips ones that changed
    /// no counter, such as answers after `max_attempts`.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub sent: Vec<OwnedEventId>,
    /// The user left and the deadline passed: a rejoin gets only the short grace.
    pub expired: bool,
    /// Removed for raid overflow, not for failing: never counts toward a ban.
    pub overflow: bool,
    /// When a challenge for this user was last queued (ms), to limit re-notices.
    pub notified_at: i64,
    /// Attempted ban failed due to missing permission; prevent repeat ban loops.
    #[serde(default)]
    pub cannot_ban: bool,
    /// Phrase mode: the phrase in force at the join. It passes even after the
    /// room's phrase changes (as does the new one).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub phrase: Option<String>,
    /// Failed challenge posts, capped so a broken room cannot loop across restarts.
    pub challenge_retries: u8,
    /// How far the removal of this join has gone, saved before each request leaves.
    pub removal: RemoveState,
    /// A moderator asked for a ban: it survives a restart instead of turning into a kick.
    pub force_ban: bool,
    /// Failed removal attempts, kept across restarts so the retry limit holds.
    pub remove_failures: u32,
    /// Why the removal started. Set once, so a replay records no second stat.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fail_reason: Option<String>,
    /// The restart grace was given for the current deadline; a restart loop must not
    /// grant it again. Cleared when the entry gets a new deadline.
    pub grace_given: bool,
    /// A `left` or `removed_by_other` stat was recorded, so a leave/rejoin loop counts once.
    pub departure_counted: bool,
    /// `redact_on_removal` sent this join's messages for redaction already.
    pub removal_redacted: bool,
}

/// Progress of the removal of one join. The engine saves it before each request leaves, so
/// a retry or replay that finds the user gone knows whether a request may have landed with
/// its result lost.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RemoveState {
    /// No request has gone out.
    #[default]
    Idle,
    /// The first request is out. After a crash it may have landed.
    Sending,
    /// An earlier request may have landed, so a user found gone counts as kicked.
    Sent,
    /// The kick is known to have landed: the bot's leave event arrived, or its ban is going out.
    Landed,
}

impl RemoveState {
    /// The state once another request goes out.
    pub fn send(self) -> Self {
        match self {
            Self::Idle => Self::Sending,
            Self::Sending | Self::Sent => Self::Sent,
            Self::Landed => Self::Landed,
        }
    }

    /// The state when the request that was going out never left (refused, or failed first).
    pub fn unsent(self) -> Self {
        if self == Self::Sending { Self::Idle } else { self }
    }

    /// Whether a request may have landed before the one now in flight, or before a restart.
    pub fn may_have_landed(self) -> bool {
        matches!(self, Self::Sent | Self::Landed)
    }
}

fn push_bounded(v: &mut Vec<OwnedEventId>, id: OwnedEventId, max: usize) {
    if v.len() >= max {
        v.remove(0);
    }
    v.push(id);
}

impl Extra {
    pub fn mark_seen(&mut self, id: OwnedEventId) -> bool {
        if self.seen.contains(&id) {
            return false;
        }
        push_bounded(&mut self.seen, id, MAX_SEEN);
        true
    }
    pub fn add_utd(&mut self, id: OwnedEventId) {
        if !self.utd.contains(&id) {
            push_bounded(&mut self.utd, id, MAX_UTD);
        }
    }
    pub fn add_reply(&mut self, id: OwnedEventId) {
        if !self.replies.contains(&id) {
            push_bounded(&mut self.replies, id, MAX_REPLIES);
        }
    }
    /// Whether `id` was new to `sent`.
    pub fn add_sent(&mut self, id: OwnedEventId) -> bool {
        if self.sent.contains(&id) {
            return false;
        }
        push_bounded(&mut self.sent, id, MAX_SENT);
        true
    }
}

/// A room added with `watch`.
#[derive(Clone, Debug, PartialEq)]
pub struct WatchedRow {
    pub room: OwnedRoomId,
    /// Lower case; checked again when the config is built, since the rules may change.
    pub name: Option<String>,
    pub added_by: String,
    pub added_at: i64,
}

pub struct Store {
    conn: Connection,
}

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("sqlite: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("corrupt row: {0}")]
    Corrupt(String),
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error(
        "{path} has schema version {version}, but this build uses {BASELINE_VERSION} to {SCHEMA_VERSION}; \
         use a build that reads it, or delete it and restart"
    )]
    Schema { path: String, version: i64 },
    #[error("{0} is read-only; the bot must be able to write its state directory")]
    ReadOnly(String),
    /// The copy before a migration failed for a reason a restart cannot clear.
    #[error(
        "copying {path} before migrating it failed ({why}); free room for one more copy of it, \
         or make its directory writable, and start again"
    )]
    Backup { path: String, why: String },
}

type Result<T> = std::result::Result<T, StoreError>;

impl StoreError {
    /// Restarting cannot fix it: the operator has to.
    pub fn is_permanent(&self) -> bool {
        match self {
            StoreError::Schema { .. }
            | StoreError::ReadOnly(_)
            | StoreError::Corrupt(_)
            | StoreError::Backup { .. } => true,
            StoreError::Sqlite(rusqlite::Error::SqliteFailure(e, _)) => matches!(
                e.code,
                rusqlite::ErrorCode::ReadOnly
                    | rusqlite::ErrorCode::CannotOpen
                    | rusqlite::ErrorCode::PermissionDenied
                    | rusqlite::ErrorCode::NotADatabase
                    | rusqlite::ErrorCode::DatabaseCorrupt
            ),
            _ => false,
        }
    }
}

/// Whether a failed backup needs the operator: a full disk, no permission or a read-only
/// mount. A busy database or an I/O hiccup may pass on the next start.
fn backup_error_is_permanent(e: &StoreError) -> bool {
    use std::io::ErrorKind::{PermissionDenied, QuotaExceeded, ReadOnlyFilesystem, StorageFull};
    match e {
        StoreError::Io(e) => matches!(e.kind(), StorageFull | QuotaExceeded | PermissionDenied | ReadOnlyFilesystem),
        StoreError::Sqlite(rusqlite::Error::SqliteFailure(e, _)) => matches!(
            e.code,
            rusqlite::ErrorCode::DiskFull | rusqlite::ErrorCode::ReadOnly | rusqlite::ErrorCode::PermissionDenied
        ),
        _ => false,
    }
}

/// Copy the database to `<path>.pre-v<SCHEMA_VERSION>` (mode 0600) before migrating it,
/// so the operator can go back by hand. A copy already there is kept when its `user_version`
/// is below the live one (`version`) and its sync token equals the live one: an interrupted
/// run of this migration made it, and nothing synced since. Any other
/// file there may predate a rollback and the rows written since, so it moves to `.old` and the
/// copy is redone. The copy goes to a `.tmp` file first and is renamed when whole. Only a full disk,
/// missing permission or a read-only mount is `StoreError::Backup` (exit 2); other errors
/// are plain I/O or SQLite errors, which a restart may clear.
fn backup_before_migrate(conn: &Connection, path: &str, version: i64) -> Result<()> {
    copy_before_migrate(conn, path, version).map_err(|e| {
        if backup_error_is_permanent(&e) { StoreError::Backup { path: path.to_owned(), why: e.to_string() } } else { e }
    })
}

fn saved_sync_token(c: &Connection) -> rusqlite::Result<Option<String>> {
    c.query_row("SELECT value FROM meta WHERE key = 'sync_token'", [], |r| r.get(0)).optional()
}

/// The `user_version` and sync token of `file` if it is a regular file that opens as a database.
fn copy_state(file: &str) -> Option<(i64, Option<String>)> {
    std::fs::symlink_metadata(file).ok().filter(std::fs::Metadata::is_file)?;
    let c = Connection::open_with_flags(file, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).ok()?;
    let version = c.pragma_query_value(None, "user_version", |r| r.get::<_, i64>(0)).ok()?;
    Some((version, saved_sync_token(&c).ok()?))
}

fn copy_before_migrate(conn: &Connection, path: &str, version: i64) -> Result<()> {
    let backup = format!("{path}.pre-v{SCHEMA_VERSION}");
    if let Some((v, token)) = copy_state(&backup)
        && (BASELINE_VERSION..version).contains(&v)
        && token == saved_sync_token(conn)?
    {
        return Ok(());
    }
    if std::fs::symlink_metadata(&backup).is_ok() {
        let old = format!("{backup}.old");
        std::fs::rename(&backup, &old)?;
        tracing::warn!(backup, old, "moved an earlier backup to .old");
    }
    let tmp = format!("{backup}.tmp");
    match std::fs::remove_file(&tmp) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
        _ => {}
    }
    crate::secrets::ensure_private_file(Path::new(&tmp))?;
    // Reads through the connection, so rows still in the WAL are copied too.
    if let Err(e) = conn.execute("VACUUM INTO ?1", [&tmp]) {
        let _ = std::fs::remove_file(&tmp);
        return Err(e.into());
    }
    std::fs::File::open(&tmp)?.sync_all()?;
    std::fs::rename(&tmp, &backup)?;
    // The copy is whole and in place; a directory that cannot sync only risks the name.
    if let Some(dir) = Path::new(&backup).parent().filter(|d| !d.as_os_str().is_empty())
        && let Err(e) = std::fs::File::open(dir).and_then(|d| d.sync_all())
    {
        tracing::warn!(error = %e, dir = %dir.display(), "could not sync the directory after the backup");
    }
    tracing::info!(backup, "copied the database before migrating it");
    Ok(())
}

/// Run the steps after `from`, each in its own transaction with its version bump.
fn migrate(conn: &Connection, from: i64, steps: &[&str]) -> Result<()> {
    let done = usize::try_from(from - BASELINE_VERSION).unwrap_or(0);
    for (i, sql) in steps.iter().enumerate().skip(done) {
        let tx = conn.unchecked_transaction()?;
        tx.execute_batch(sql)?;
        tx.pragma_update(None, "user_version", BASELINE_VERSION + i64::try_from(i).unwrap_or(0) + 1)?;
        tx.commit()?;
    }
    Ok(())
}

impl Store {
    pub fn open(path: &Path) -> Result<Self> {
        crate::secrets::ensure_private_file(path)?;
        let conn = Connection::open(path)?;
        // SQLite opens a file it cannot write read-only, without an error. Every
        // write would then fail while the bot keeps running, so refuse to start.
        if conn.is_readonly(rusqlite::MAIN_DB)? {
            return Err(StoreError::ReadOnly(path.display().to_string()));
        }
        Self::init(conn, &path.display().to_string())
    }

    #[cfg(test)]
    pub fn memory() -> Result<Self> {
        Self::init(Connection::open_in_memory()?, ":memory:")
    }

    /// Run raw SQL, to simulate corruption and failures in tests.
    #[cfg(test)]
    pub fn exec(&self, sql: &str) {
        self.conn.execute_batch(sql).unwrap();
    }

    fn init(conn: Connection, path: &str) -> Result<Self> {
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        // FULL syncs the WAL on every commit, so power loss keeps the last one. Writes are few.
        conn.pragma_update(None, "synchronous", "FULL")?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        conn.pragma_update(None, "trusted_schema", "OFF")?;
        Self::create(&conn, path)?;
        Ok(Store { conn })
    }

    /// Create the schema in an empty database, bring an older one up to date, and refuse a
    /// version outside the range this build reads.
    fn create(conn: &Connection, path: &str) -> Result<()> {
        let version: i64 = conn.pragma_query_value(None, "user_version", |r| r.get(0))?;
        if version != 0 {
            if !(BASELINE_VERSION..=SCHEMA_VERSION).contains(&version) {
                return Err(StoreError::Schema { path: path.to_owned(), version });
            }
            if version < SCHEMA_VERSION && path != ":memory:" {
                backup_before_migrate(conn, path, version)?;
            }
            return migrate(conn, version, MIGRATIONS);
        }
        conn.execute_batch(
            "BEGIN;
             CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID;
             CREATE TABLE pending(
               room_id TEXT NOT NULL, user_id TEXT NOT NULL,
               join_event_id TEXT NOT NULL, joined_at INTEGER NOT NULL, deadline INTEGER NOT NULL,
               mode TEXT NOT NULL, required INTEGER NOT NULL, code TEXT,
               msg_count INTEGER NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0,
               challenge_event_id TEXT, left_at INTEGER, needs_verify INTEGER NOT NULL DEFAULT 0,
               extra TEXT NOT NULL DEFAULT '{}',
               PRIMARY KEY(room_id, user_id)) WITHOUT ROWID;
             CREATE TABLE passed(room_id TEXT NOT NULL, user_id TEXT NOT NULL, passed_at INTEGER NOT NULL,
               PRIMARY KEY(room_id, user_id)) WITHOUT ROWID;
             CREATE INDEX passed_by_time ON passed(passed_at);
             CREATE TABLE exempt(room_id TEXT NOT NULL, user_id TEXT NOT NULL, added_by TEXT NOT NULL,
               added_at INTEGER NOT NULL, PRIMARY KEY(room_id, user_id)) WITHOUT ROWID;
             CREATE TABLE kicks(room_id TEXT NOT NULL, user_id TEXT NOT NULL, ts INTEGER NOT NULL);
             CREATE INDEX kicks_by_user ON kicks(room_id, user_id, ts);
             CREATE INDEX kicks_by_time ON kicks(ts);
             CREATE TABLE overrides(room_id TEXT PRIMARY KEY, layer TEXT NOT NULL) WITHOUT ROWID;
             CREATE TABLE stats_events(ts INTEGER NOT NULL, room_id TEXT NOT NULL, kind TEXT NOT NULL);
             CREATE INDEX stats_by_room ON stats_events(room_id, kind);
             CREATE INDEX stats_by_time ON stats_events(ts);
             PRAGMA user_version = 3;
             COMMIT;",
        )?;
        migrate(conn, BASELINE_VERSION, MIGRATIONS)
    }

    /// Open a transaction, or a savepoint inside one; end it with `commit` or `rollback`.
    pub fn begin(&self) -> Result<()> {
        Ok(self.conn.execute_batch("SAVEPOINT tx")?)
    }

    pub fn commit(&self) -> Result<()> {
        self.conn.execute_batch("RELEASE tx").inspect_err(|_| self.rollback())?;
        Ok(())
    }

    /// Undo and close the innermost open transaction; a no-op if SQLite already ended it.
    /// If that fails with a transaction still open (a RELEASE that keeps failing), end it all.
    pub fn rollback(&self) {
        if self.conn.execute_batch("ROLLBACK TO tx; RELEASE tx").is_err() && self.in_tx() {
            let _ = self.conn.execute_batch("ROLLBACK");
        }
    }

    /// A transaction is open. SQLite ends one by itself on some errors (disk full, I/O).
    pub fn in_tx(&self) -> bool {
        !self.conn.is_autocommit()
    }

    fn tx<T>(&self, f: impl FnOnce() -> Result<T>) -> Result<T> {
        self.begin()?;
        match f() {
            Ok(v) => self.commit().map(|()| v),
            Err(e) => {
                self.rollback();
                Err(e)
            }
        }
    }

    pub fn meta(&self, key: &str) -> Result<Option<String>> {
        Ok(self.conn.query_row("SELECT value FROM meta WHERE key = ?1", [key], |r| r.get(0)).optional()?)
    }

    pub fn set_meta(&self, key: &str, value: &str) -> Result<()> {
        self.conn.execute(
            "INSERT INTO meta(key, value) VALUES (?1, ?2) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![key, value],
        )?;
        Ok(())
    }

    pub fn delete_meta(&self, key: &str) -> Result<()> {
        self.conn.execute("DELETE FROM meta WHERE key = ?1", [key])?;
        Ok(())
    }

    /// Every pending row. A row that cannot be read (corrupt, or written by another
    /// version) is logged and deleted, so one bad row cannot stop the bot starting.
    pub fn load_pending(&self) -> Result<Vec<Pending>> {
        let mut stmt = self.conn.prepare(
            "SELECT room_id, user_id, join_event_id, joined_at, deadline, mode, required, code,
                    msg_count, attempts, challenge_event_id, left_at, needs_verify, extra
             FROM pending",
        )?;
        let mut rows = stmt.query([])?;
        let mut out = Vec::new();
        let mut bad: Vec<(Value, Value)> = Vec::new();
        while let Some(r) = rows.next()? {
            let parsed = (|| -> std::result::Result<Pending, &'static str> {
                let text = |i: usize, what| r.get::<_, String>(i).map_err(|_| what);
                let int = |i: usize, what| r.get::<_, i64>(i).map_err(|_| what);
                let count = |i: usize, what| r.get::<_, u32>(i).map_err(|_| what);
                Ok(Pending {
                    room: text(0, "room id")?.try_into().map_err(|_| "room id")?,
                    user: text(1, "user id")?.try_into().map_err(|_| "user id")?,
                    join_event_id: text(2, "event id")?.try_into().map_err(|_| "event id")?,
                    joined_at: int(3, "joined_at")?,
                    deadline: int(4, "deadline")?,
                    mode: Mode::parse(&text(5, "mode")?).ok_or("mode")?,
                    required: count(6, "required")?,
                    code: r.get(7).map_err(|_| "code")?,
                    msg_count: count(8, "msg_count")?,
                    attempts: count(9, "attempts")?,
                    challenge_event_id: r
                        .get::<_, Option<String>>(10)
                        .map_err(|_| "challenge id")?
                        .map(TryInto::try_into)
                        .transpose()
                        .map_err(|_| "challenge id")?,
                    left_at: r.get(11).map_err(|_| "left_at")?,
                    needs_verify: r.get(12).map_err(|_| "needs_verify")?,
                    extra: serde_json::from_str(&text(13, "extra")?).map_err(|_| "extra")?,
                })
            })();
            match parsed {
                Ok(p) => out.push(p),
                Err(what) => {
                    // The key columns are read untyped, so even a row with a bad key is deleted.
                    let (room, user): (Value, Value) = (r.get(0)?, r.get(1)?);
                    tracing::warn!(room = ?room, user = ?user, field = what, "dropping an unreadable pending row");
                    bad.push((room, user));
                }
            }
        }
        drop(rows);
        drop(stmt);
        if !bad.is_empty() {
            self.tx(|| {
                for (room, user) in bad {
                    self.conn
                        .execute("DELETE FROM pending WHERE room_id = ?1 AND user_id = ?2", params![room, user])?;
                }
                Ok(())
            })?;
        }
        Ok(out)
    }

    pub fn upsert_pending(&self, p: &Pending) -> Result<()> {
        let extra = serde_json::to_string(&p.extra).map_err(|e| StoreError::Corrupt(e.to_string()))?;
        self.conn.execute(
            "INSERT INTO pending(room_id, user_id, join_event_id, joined_at, deadline, mode, required, code,
                                 msg_count, attempts, challenge_event_id, left_at, needs_verify, extra)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)
             ON CONFLICT(room_id, user_id) DO UPDATE SET
               join_event_id = excluded.join_event_id, joined_at = excluded.joined_at,
               deadline = excluded.deadline, mode = excluded.mode, required = excluded.required,
               code = excluded.code, msg_count = excluded.msg_count, attempts = excluded.attempts,
               challenge_event_id = excluded.challenge_event_id, left_at = excluded.left_at,
               needs_verify = excluded.needs_verify, extra = excluded.extra",
            params![
                p.room.as_str(),
                p.user.as_str(),
                p.join_event_id.as_str(),
                p.joined_at,
                p.deadline,
                p.mode.as_str(),
                p.required,
                p.code,
                p.msg_count,
                p.attempts,
                p.challenge_event_id.as_ref().map(|e| e.as_str()),
                p.left_at,
                p.needs_verify,
                extra,
            ],
        )?;
        Ok(())
    }

    /// Delete pending rows of rooms `watched` rejects whose latest time (join, deadline or
    /// leave) is before `before`: nothing will touch them again.
    pub fn prune_unwatched_pending(&self, before: i64, watched: impl Fn(&str) -> bool) -> Result<usize> {
        const LATEST: &str = "max(joined_at, deadline, COALESCE(left_at, 0)) < ?1";
        let mut stmt = self.conn.prepare(&format!("SELECT DISTINCT room_id FROM pending WHERE {LATEST}"))?;
        let rooms: Vec<String> = stmt.query_map([before], |r| r.get(0))?.collect::<std::result::Result<_, _>>()?;
        let mut deleted = 0;
        for room in rooms.iter().filter(|r| !watched(r)) {
            let sql = format!("DELETE FROM pending WHERE room_id = ?2 AND {LATEST}");
            deleted += self.conn.execute(&sql, params![before, room])?;
        }
        Ok(deleted)
    }

    pub fn delete_pending(&self, room: &RoomId, user: &UserId) -> Result<()> {
        self.conn.execute(
            "DELETE FROM pending WHERE room_id = ?1 AND user_id = ?2",
            params![room.as_str(), user.as_str()],
        )?;
        Ok(())
    }

    pub fn is_passed(&self, room: &RoomId, user: &UserId) -> Result<bool> {
        Ok(self
            .conn
            .query_row(
                "SELECT 1 FROM passed WHERE room_id = ?1 AND user_id = ?2",
                params![room.as_str(), user.as_str()],
                |_| Ok(()),
            )
            .optional()?
            .is_some())
    }

    pub fn add_passed(&self, room: &RoomId, user: &UserId, ts: i64) -> Result<()> {
        self.conn.execute(
            "INSERT INTO passed(room_id, user_id, passed_at) VALUES (?1, ?2, ?3)
             ON CONFLICT(room_id, user_id) DO UPDATE SET passed_at = excluded.passed_at",
            params![room.as_str(), user.as_str(), ts],
        )?;
        Ok(())
    }

    pub fn remove_passed(&self, room: &RoomId, user: &UserId) -> Result<bool> {
        Ok(self
            .conn
            .execute("DELETE FROM passed WHERE room_id = ?1 AND user_id = ?2", params![room.as_str(), user.as_str()])?
            > 0)
    }

    /// Rooms where `user` has passed, most recent first. Unparseable room IDs are skipped.
    pub fn passed_rooms(&self, user: &UserId) -> Result<Vec<OwnedRoomId>> {
        let mut stmt = self.conn.prepare("SELECT room_id FROM passed WHERE user_id = ?1 ORDER BY passed_at DESC")?;
        let rows = stmt.query_map([user.as_str()], |r| r.get::<_, String>(0))?;
        let mut out = Vec::new();
        for row in rows {
            let room = row?;
            match OwnedRoomId::try_from(room.as_str()) {
                Ok(id) => out.push(id),
                Err(e) => tracing::warn!(room, error = %e, "skipping an unreadable passed room row"),
            }
        }
        Ok(out)
    }

    pub fn is_exempt(&self, room: &RoomId, user: &UserId) -> Result<bool> {
        Ok(self
            .conn
            .query_row(
                "SELECT 1 FROM exempt WHERE room_id = ?1 AND user_id = ?2",
                params![room.as_str(), user.as_str()],
                |_| Ok(()),
            )
            .optional()?
            .is_some())
    }

    pub fn add_exempt(&self, room: &RoomId, user: &UserId, by: &UserId, ts: i64) -> Result<()> {
        self.conn.execute(
            "INSERT INTO exempt(room_id, user_id, added_by, added_at) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(room_id, user_id) DO NOTHING",
            params![room.as_str(), user.as_str(), by.as_str(), ts],
        )?;
        Ok(())
    }

    pub fn remove_exempt(&self, room: &RoomId, user: &UserId) -> Result<bool> {
        Ok(self
            .conn
            .execute("DELETE FROM exempt WHERE room_id = ?1 AND user_id = ?2", params![room.as_str(), user.as_str()])?
            > 0)
    }

    pub fn list_exempt(&self, room: &RoomId, limit: usize) -> Result<Vec<String>> {
        let mut stmt = self.conn.prepare("SELECT user_id FROM exempt WHERE room_id = ?1 ORDER BY user_id LIMIT ?2")?;
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let rows = stmt.query_map(params![room.as_str(), limit], |r| r.get(0))?;
        Ok(rows.collect::<std::result::Result<_, _>>()?)
    }

    /// How many people are exempt in a room by command.
    pub fn count_exempt(&self, room: &RoomId) -> Result<u64> {
        Ok(self.conn.query_row("SELECT COUNT(*) FROM exempt WHERE room_id = ?1", [room.as_str()], |r| r.get(0))?)
    }

    pub fn record_kick(&self, room: &RoomId, user: &UserId, ts: i64) -> Result<()> {
        self.conn.execute(
            "INSERT INTO kicks(room_id, user_id, ts) VALUES (?1, ?2, ?3)",
            params![room.as_str(), user.as_str(), ts],
        )?;
        Ok(())
    }

    pub fn kicks_since(&self, room: &RoomId, user: &UserId, since: i64) -> Result<u32> {
        Ok(self.conn.query_row(
            "SELECT COUNT(*) FROM kicks WHERE room_id = ?1 AND user_id = ?2 AND ts >= ?3",
            params![room.as_str(), user.as_str(), since],
            |r| r.get(0),
        )?)
    }

    /// People removed since `since` in any of `rooms`, counted once across them: `[exactly 2, 3 or more]`.
    pub fn repeat_kicks(&self, rooms: &[&RoomId], since: i64) -> Result<[u64; 2]> {
        let marks = (2..rooms.len() + 2).map(|i| format!("?{i}")).collect::<Vec<_>>().join(",");
        let sql = format!(
            "SELECT COALESCE(SUM(n = 2), 0), COALESCE(SUM(n >= 3), 0) FROM
             (SELECT COUNT(*) AS n FROM kicks WHERE ts >= ?1 AND room_id IN ({marks}) GROUP BY user_id)"
        );
        let ids: Vec<&str> = rooms.iter().map(|r| r.as_str()).collect();
        let mut args: Vec<&dyn rusqlite::ToSql> = vec![&since];
        args.extend(ids.iter().map(|r| r as &dyn rusqlite::ToSql));
        Ok(self.conn.query_row(&sql, args.as_slice(), |r| Ok([r.get(0)?, r.get(1)?]))?)
    }

    pub fn prune_kicks(&self, before: i64) -> Result<usize> {
        Ok(self.conn.execute("DELETE FROM kicks WHERE ts < ?1", [before])?)
    }

    pub fn prune_passed(&self, before_ms: i64) -> Result<usize> {
        Ok(self.conn.execute("DELETE FROM passed WHERE passed_at < ?1", [before_ms])?)
    }

    pub fn prune_stats(&self, before: i64) -> Result<usize> {
        Ok(self.conn.execute("DELETE FROM stats_events WHERE ts < ?1", [before])?)
    }

    pub fn prune_daily_stats(&self, before_day: i64) -> Result<usize> {
        Ok(self.conn.execute("DELETE FROM stats_daily WHERE day < ?1 AND kind != 'watched'", [before_day])?)
    }

    pub fn overrides(&self, room: &RoomId) -> Result<Option<PolicyLayer>> {
        let text: Option<String> = self
            .conn
            .query_row("SELECT layer FROM overrides WHERE room_id = ?1", [room.as_str()], |r| r.get(0))
            .optional()?;
        text.map(|t| serde_json::from_str(&t).map_err(|e| StoreError::Corrupt(format!("overrides {room}: {e}"))))
            .transpose()
    }

    pub fn set_overrides(&self, room: &RoomId, layer: &PolicyLayer) -> Result<()> {
        if *layer == PolicyLayer::default() {
            self.conn.execute("DELETE FROM overrides WHERE room_id = ?1", [room.as_str()])?;
            return Ok(());
        }
        let text = serde_json::to_string(layer).map_err(|e| StoreError::Corrupt(e.to_string()))?;
        self.conn.execute(
            "INSERT INTO overrides(room_id, layer) VALUES (?1, ?2)
             ON CONFLICT(room_id) DO UPDATE SET layer = excluded.layer",
            params![room.as_str(), text],
        )?;
        Ok(())
    }

    /// Callers run inside the batch transaction, which rolls back both inserts on an error.
    pub fn record_stat(&self, ts: i64, room: &RoomId, kind: &str) -> Result<()> {
        self.conn.execute(
            "INSERT INTO stats_events(ts, room_id, kind) VALUES (?1, ?2, ?3)",
            params![ts, room.as_str(), kind],
        )?;
        if ts >= 0 {
            self.conn.execute(
                "INSERT INTO stats_daily(day, room_id, kind, count) VALUES (?1, ?2, ?3, 1)
                 ON CONFLICT(room_id, day, kind) DO UPDATE SET count = count + 1",
                params![ts.div_euclid(86_400_000), room.as_str(), kind],
            )?;
        }
        Ok(())
    }

    /// Remember that `user` must be given voice, until `remove_voice_due`.
    pub fn add_voice_due(&self, room: &RoomId, user: &UserId) -> Result<()> {
        self.conn.execute("INSERT OR IGNORE INTO voice_due VALUES (?1, ?2)", [room.as_str(), user.as_str()])?;
        Ok(())
    }

    pub fn voice_due(&self, room: &RoomId) -> Result<Vec<OwnedUserId>> {
        let mut stmt = self.conn.prepare("SELECT user_id FROM voice_due WHERE room_id = ?1")?;
        let rows = stmt.query_map([room.as_str()], |r| r.get::<_, String>(0))?;
        let ids = rows.collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(ids.into_iter().filter_map(|u| OwnedUserId::try_from(u).ok()).collect())
    }

    pub fn remove_voice_due(&self, room: &RoomId, user: &UserId) -> Result<()> {
        self.conn
            .execute("DELETE FROM voice_due WHERE room_id = ?1 AND user_id = ?2", [room.as_str(), user.as_str()])?;
        Ok(())
    }

    /// The rooms added with `watch`, by room ID. A row whose room ID no longer parses is
    /// skipped with a warning and left on disk.
    pub fn watched(&self) -> Result<Vec<WatchedRow>> {
        let mut stmt = self.conn.prepare("SELECT room_id, name, added_by, added_at FROM watched ORDER BY room_id")?;
        let mut rows = stmt.query([])?;
        let mut out = Vec::new();
        while let Some(r) = rows.next()? {
            let parsed = (|| -> std::result::Result<WatchedRow, rusqlite::Error> {
                let room: String = r.get(0)?;
                let room = OwnedRoomId::try_from(room)
                    .map_err(|e| rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, e.into()))?;
                Ok(WatchedRow { room, name: r.get(1)?, added_by: r.get(2)?, added_at: r.get(3)? })
            })();
            match parsed {
                Ok(w) => out.push(w),
                Err(e) => {
                    let room: Value = r.get(0)?;
                    tracing::warn!(room = ?room, error = %e, "skipping an unreadable watched room row");
                }
            }
        }
        Ok(out)
    }

    /// Store a room added with `watch`, replacing an earlier row of the same room.
    pub fn add_watched(&self, room: &RoomId, name: Option<&str>, by: &UserId, ts: i64) -> Result<()> {
        self.conn.execute(
            "INSERT INTO watched(room_id, name, added_by, added_at) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(room_id) DO UPDATE SET name = excluded.name, added_by = excluded.added_by,
               added_at = excluded.added_at",
            params![room.as_str(), name, by.as_str(), ts],
        )?;
        Ok(())
    }

    /// Change the name of a room added with `watch`; `false` when there is no row.
    pub fn set_watched_name(&self, room: &RoomId, name: Option<&str>) -> Result<bool> {
        Ok(self.conn.execute("UPDATE watched SET name = ?2 WHERE room_id = ?1", params![room.as_str(), name])? > 0)
    }

    /// Names `rename` gave config-file rooms (`None`: no name), by room ID. Rows whose
    /// room ID no longer parses are skipped and left on disk.
    pub fn room_names(&self) -> Result<Vec<(OwnedRoomId, Option<String>)>> {
        let mut stmt = self.conn.prepare("SELECT room_id, name FROM room_names ORDER BY room_id")?;
        let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?)))?;
        let mut out = Vec::new();
        for row in rows {
            let (room, name) = row?;
            match OwnedRoomId::try_from(room.as_str()) {
                Ok(id) => out.push((id, name)),
                Err(e) => tracing::warn!(room, error = %e, "skipping an unreadable room name row"),
            }
        }
        Ok(out)
    }

    /// Store the name of a config-file room; `None` stores that it has none.
    pub fn set_room_name(&self, room: &RoomId, name: Option<&str>) -> Result<()> {
        self.conn.execute(
            "INSERT INTO room_names(room_id, name) VALUES (?1, ?2)
             ON CONFLICT(room_id) DO UPDATE SET name = excluded.name",
            params![room.as_str(), name],
        )?;
        Ok(())
    }

    pub fn remove_watched(&self, room: &RoomId) -> Result<bool> {
        let removed = self.conn.execute("DELETE FROM watched WHERE room_id = ?1", [room.as_str()])? > 0;
        if removed {
            self.conn.execute("DELETE FROM stats_daily WHERE room_id = ?1 AND kind = 'watched'", [room.as_str()])?;
        }
        Ok(removed)
    }

    /// How many events of each kind were recorded in one room at or after `since` (ms).
    pub fn stats_since(&self, room: &RoomId, since: i64) -> Result<HashMap<String, u64>> {
        let mut stmt = self
            .conn
            .prepare("SELECT kind, COUNT(*) FROM stats_events WHERE room_id = ?1 AND ts >= ?2 GROUP BY kind")?;
        let rows = stmt.query_map(params![room.as_str(), since], |r| Ok((r.get(0)?, r.get(1)?)))?;
        Ok(rows.collect::<std::result::Result<_, _>>()?)
    }

    /// How many events of each kind were recorded, for one room or (`None`) all rooms.
    pub fn stats(&self, room: Option<&RoomId>) -> Result<HashMap<String, u64>> {
        // Two statements: `?1 IS NULL OR room_id = ?1` would scan instead of using `stats_by_room_time`.
        let (sql, args) = match room {
            Some(room) => {
                ("SELECT kind, COUNT(*) FROM stats_events WHERE room_id = ?1 GROUP BY kind", vec![room.as_str()])
            }
            None => ("SELECT kind, COUNT(*) FROM stats_events GROUP BY kind", Vec::new()),
        };
        let mut stmt = self.conn.prepare(sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(args), |r| Ok((r.get(0)?, r.get(1)?)))?;
        Ok(rows.collect::<std::result::Result<_, _>>()?)
    }

    /// Joins since `since` (ms) per UTC weekday and hour: 168 counts, Monday 00:00 first.
    pub fn join_hours(&self, room: &RoomId, since: i64) -> Result<Vec<u64>> {
        let mut stmt = self.conn.prepare(
            "SELECT ((ts / 86400000) + 3) % 7 * 24 + (ts % 86400000) / 3600000, COUNT(*) FROM stats_events
             WHERE room_id = ?1 AND ts >= ?2 AND typeof(ts) = 'integer' AND kind = 'challenged' GROUP BY 1",
        )?;
        let mut hours = vec![0u64; 168];
        let rows =
            stmt.query_map(params![room.as_str(), since.max(0)], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, u64>(1)?)))?;
        for row in rows {
            let (slot, n) = row?;
            if let Some(h) = usize::try_from(slot).ok().and_then(|i| hours.get_mut(i)) {
                *h = n;
            }
        }
        Ok(hours)
    }

    /// Note once when counting began: on `day`, or at the room's earliest count if that is older.
    /// The row outlives pruning, so a later event is not read as the start of the data.
    pub fn mark_watched(&self, room: &RoomId, day: i64) -> Result<()> {
        self.conn.execute(
            "INSERT INTO stats_daily(day, room_id, kind, count)
             SELECT MIN(?1, COALESCE((SELECT MIN(day) FROM stats_daily WHERE room_id = ?2), ?1)), ?2, 'watched', 0
             WHERE NOT EXISTS (SELECT 1 FROM stats_daily WHERE room_id = ?2 AND kind = 'watched' AND day <= ?1)",
            params![day, room.as_str()],
        )?;
        Ok(())
    }

    /// The first UTC day with any rolled-up count for the room, or its `mark_watched` day.
    pub fn first_stat_day(&self, room: &RoomId) -> Result<Option<i64>> {
        Ok(self.conn.query_row("SELECT MIN(day) FROM stats_daily WHERE room_id = ?1", [room.as_str()], |r| r.get(0))?)
    }

    /// One room's daily rolled-up stat counts in `since_day..=end_day` (UTC day numbers).
    pub fn daily_stats(&self, room: &RoomId, since_day: i64, end_day: i64) -> Result<Vec<DailyStatRow>> {
        let mut stmt = self.conn.prepare(
            "SELECT day, kind, count FROM stats_daily WHERE room_id = ?1 AND day >= ?2 AND day <= ?3 ORDER BY day, kind",
        )?;
        let rows = stmt.query_map(params![room.as_str(), since_day, end_day], |r| {
            Ok(DailyStatRow { day: r.get(0)?, kind: r.get(1)?, count: r.get(2)? })
        })?;
        Ok(rows.collect::<std::result::Result<_, _>>()?)
    }
}

/// One row from `stats_daily`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DailyStatRow {
    pub day: i64,
    pub kind: String,
    pub count: u64,
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::testutil::TempDir;

    #[test]
    fn read_only_database_is_refused() {
        use std::os::unix::fs::PermissionsExt;
        let dir = TempDir::new("ro");
        let path = dir.db();
        drop(Store::open(&path).unwrap());
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o400)).unwrap();
        // Root can write it anyway; there is nothing to test then.
        let writable = std::fs::OpenOptions::new().write(true).open(&path).is_ok();
        let res = Store::open(&path);
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        if !writable {
            assert!(matches!(res, Err(StoreError::ReadOnly(_))), "{:?}", res.err());
        }
    }

    fn sample() -> Pending {
        Pending {
            room: "!r:x".try_into().unwrap(),
            user: "@u:x".try_into().unwrap(),
            join_event_id: "$j".try_into().unwrap(),
            joined_at: 1,
            deadline: 2,
            mode: Mode::Code,
            required: 1,
            code: Some("ABC".into()),
            msg_count: 0,
            attempts: 0,
            challenge_event_id: None,
            left_at: None,
            needs_verify: false,
            extra: Extra::default(),
        }
    }

    #[test]
    fn pending_round_trip() {
        let s = Store::memory().unwrap();
        let mut p = sample();
        s.upsert_pending(&p).unwrap();
        p.attempts = 2;
        p.extra.add_utd("$e".try_into().unwrap());
        p.challenge_event_id = Some("$c".try_into().unwrap());
        s.upsert_pending(&p).unwrap();
        assert_eq!(s.load_pending().unwrap(), vec![p.clone()]);
        s.delete_pending(&p.room, &p.user).unwrap();
        assert!(s.load_pending().unwrap().is_empty());
    }

    /// A column of the wrong type drops only its row; the rest still load.
    #[test]
    fn load_pending_skips_badly_typed_rows() {
        let s = Store::memory().unwrap();
        let good = sample();
        s.upsert_pending(&good).unwrap();
        s.exec(
            "INSERT INTO pending(room_id, user_id, join_event_id, joined_at, deadline, mode, required)
               VALUES ('!r:x', '@text:x', '$j', 'soon', 2, 'code', 1),
                      ('!r:x', '@neg:x', '$j', 1, 2, 'code', -1);",
        );
        assert_eq!(s.load_pending().unwrap(), vec![good.clone()]);
        let left: i64 = s.conn.query_row("SELECT COUNT(*) FROM pending", [], |r| r.get(0)).unwrap();
        assert_eq!(left, 1, "the bad rows are deleted");
    }

    #[test]
    fn rollback_closes_a_leftover_outer_transaction() {
        let s = Store::memory().unwrap();
        s.exec("BEGIN");
        s.rollback();
        assert!(!s.in_tx());
    }

    #[test]
    fn commits_are_synced_in_full() {
        let s = Store::memory().unwrap();
        let mode: i64 = s.conn.pragma_query_value(None, "synchronous", |r| r.get(0)).unwrap();
        assert_eq!(mode, 2, "FULL");
    }

    #[test]
    fn kicks_window_and_lists() {
        let s = Store::memory().unwrap();
        let p = sample();
        s.record_kick(&p.room, &p.user, 100).unwrap();
        s.record_kick(&p.room, &p.user, 200).unwrap();
        assert_eq!(s.kicks_since(&p.room, &p.user, 150).unwrap(), 1);
        assert_eq!(s.prune_kicks(150).unwrap(), 1);
        assert!(!s.is_passed(&p.room, &p.user).unwrap());
        s.add_passed(&p.room, &p.user, 1).unwrap();
        assert!(s.is_passed(&p.room, &p.user).unwrap());
        s.add_exempt(&p.room, &p.user, &p.user, 1).unwrap();
        assert_eq!(s.list_exempt(&p.room, 10).unwrap(), vec!["@u:x".to_owned()]);
        assert!(s.remove_exempt(&p.room, &p.user).unwrap());
    }

    #[test]
    fn bounded_extra() {
        let mut e = Extra::default();
        for i in 0..(MAX_SEEN + 5) {
            assert!(e.mark_seen(format!("$e{i}").try_into().unwrap()));
        }
        assert_eq!(e.seen.len(), MAX_SEEN);
        assert!(!e.mark_seen(format!("$e{}", MAX_SEEN + 4).try_into().unwrap()));
    }

    #[test]
    fn overrides_round_trip_and_clear() {
        let s = Store::memory().unwrap();
        let room: OwnedRoomId = "!r:x".try_into().unwrap();
        let l = PolicyLayer { count: Some(4), ..Default::default() };
        s.set_overrides(&room, &l).unwrap();
        assert_eq!(s.overrides(&room).unwrap(), Some(l));
        s.set_overrides(&room, &PolicyLayer::default()).unwrap();
        assert_eq!(s.overrides(&room).unwrap(), None);
    }

    #[test]
    fn stats_count_events_by_kind_for_one_room_or_all() {
        let s = Store::memory().unwrap();
        let r1: OwnedRoomId = "!room1:example.org".try_into().unwrap();
        let r2: OwnedRoomId = "!room2:example.org".try_into().unwrap();
        for (room, kind) in [(&r1, "challenged"), (&r1, "passed"), (&r1, "passed"), (&r1, "kicked"), (&r2, "banned")] {
            s.record_stat(1_000, room, kind).unwrap();
        }
        let one = s.stats(Some(&r1)).unwrap();
        assert_eq!((one["challenged"], one["passed"], one["kicked"]), (1, 2, 1));
        assert!(!one.contains_key("banned"));
        let all = s.stats(None).unwrap();
        assert_eq!((all["passed"], all["kicked"], all["banned"]), (2, 1, 1));
        let none: OwnedRoomId = "!none:example.org".try_into().unwrap();
        assert!(s.stats(Some(&none)).unwrap().is_empty());
    }

    #[test]
    fn repeat_kicks_counts_people_removed_more_than_once() {
        let s = Store::memory().unwrap();
        let r: OwnedRoomId = "!r:x".try_into().unwrap();
        let other: OwnedRoomId = "!o:x".try_into().unwrap();
        let (ann, bob, cat): (OwnedUserId, OwnedUserId, OwnedUserId) =
            ("@a:x".try_into().unwrap(), "@b:x".try_into().unwrap(), "@c:x".try_into().unwrap());
        assert_eq!(s.repeat_kicks(&[&r], 0).unwrap(), [0, 0]);
        assert_eq!(s.repeat_kicks(&[], 0).unwrap(), [0, 0]);
        for (user, ts) in [(&ann, 10), (&ann, 20), (&bob, 10), (&bob, 20), (&bob, 30), (&cat, 10), (&cat, 1)] {
            s.record_kick(&r, user, ts).unwrap();
        }
        s.record_kick(&other, &ann, 30).unwrap();
        assert_eq!(s.repeat_kicks(&[&r], 5).unwrap(), [1, 1], "@c:x has one kick since 5");
        assert_eq!(s.repeat_kicks(&[&r], 0).unwrap(), [2, 1]);
        // Across both rooms @a:x has 3 removals: one person, 3 or more (per room: 2 and 1).
        assert_eq!(s.repeat_kicks(&[&r, &other], 5).unwrap(), [0, 2]);
    }

    #[test]
    fn first_stat_day_is_the_earliest_rolled_up_day() {
        let s = Store::memory().unwrap();
        let r: OwnedRoomId = "!r:x".try_into().unwrap();
        let other: OwnedRoomId = "!o:x".try_into().unwrap();
        assert_eq!(s.first_stat_day(&r).unwrap(), None);
        s.record_stat(5 * 86_400_000 + 1, &r, "passed").unwrap();
        s.record_stat(3 * 86_400_000, &r, "challenged").unwrap();
        s.record_stat(86_400_000, &other, "challenged").unwrap();
        assert_eq!(s.first_stat_day(&r).unwrap(), Some(3));
    }

    #[test]
    fn mark_watched_sets_the_first_day_once_and_survives_pruning() {
        let s = Store::memory().unwrap();
        let quiet: OwnedRoomId = "!q:x".try_into().unwrap();
        let busy: OwnedRoomId = "!b:x".try_into().unwrap();
        s.record_stat(3 * 86_400_000, &busy, "challenged").unwrap();
        // Counted while the clock was ahead: no start for the days before it.
        s.record_stat(90 * 86_400_000, &quiet, "challenged").unwrap();
        for day in [5, 6] {
            s.mark_watched(&quiet, day).unwrap();
            s.mark_watched(&busy, day).unwrap();
        }
        let watched = |r| s.daily_stats(r, 0, 80).unwrap().into_iter().filter(|d| d.kind == "watched").count();
        assert_eq!((watched(&quiet), watched(&busy)), (1, 1));
        assert_eq!(s.prune_daily_stats(50).unwrap(), 1, "only the count of day 3");
        assert_eq!(s.first_stat_day(&quiet).unwrap(), Some(5));
        assert_eq!(s.first_stat_day(&busy).unwrap(), Some(3), "outlives the pruned count");
    }

    #[test]
    fn join_hours_buckets_by_utc_weekday_and_hour() {
        let s = Store::memory().unwrap();
        let r: OwnedRoomId = "!r:x".try_into().unwrap();
        // Day 20_801 (2026-12-14) is a Monday; 18:30 UTC is slot 18.
        let monday = 20_801 * 86_400_000;
        s.record_stat(monday + 18 * 3_600_000 + 1_800_000, &r, "challenged").unwrap();
        s.record_stat(monday + 18 * 3_600_000 + 1_900_000, &r, "challenged").unwrap();
        s.record_stat(monday + 6 * 86_400_000 + 23 * 3_600_000, &r, "challenged").unwrap();
        s.record_stat(monday + 1000, &r, "passed").unwrap();
        s.record_stat(monday - 86_400_000, &r, "challenged").unwrap();
        // A stray non-integer ts must not fail the whole query.
        s.exec(&format!("INSERT INTO stats_events(ts, room_id, kind) VALUES ({}.5, '!r:x', 'challenged')", monday + 5));
        let h = s.join_hours(&r, monday).unwrap();
        assert_eq!((h.len(), h[18], h[6 * 24 + 23], h.iter().sum::<u64>()), (168, 2, 1, 3));
    }

    #[test]
    fn stats_since_counts_only_recent_events() {
        let s = Store::memory().unwrap();
        let r: OwnedRoomId = "!room:example.org".try_into().unwrap();
        let other: OwnedRoomId = "!other:example.org".try_into().unwrap();
        s.record_stat(100, &r, "passed").unwrap();
        s.record_stat(500, &r, "passed").unwrap();
        s.record_stat(900, &r, "kicked").unwrap();
        s.record_stat(900, &other, "kicked").unwrap();
        let recent = s.stats_since(&r, 500).unwrap();
        assert_eq!((recent["passed"], recent["kicked"]), (1, 1));
        assert!(s.stats_since(&r, 901).unwrap().is_empty());
    }

    #[test]
    fn stats_older_than_the_cutoff_are_pruned() {
        let s = Store::memory().unwrap();
        let r: OwnedRoomId = "!room:example.org".try_into().unwrap();
        s.record_stat(100, &r, "passed").unwrap();
        s.record_stat(900, &r, "passed").unwrap();
        assert_eq!(s.prune_stats(500).unwrap(), 1);
        assert_eq!(s.stats(Some(&r)).unwrap()["passed"], 1);
    }

    #[test]
    fn extra_cannot_ban_round_trip() {
        let s = Store::memory().unwrap();
        let mut p = sample();
        p.extra.cannot_ban = true;
        s.upsert_pending(&p).unwrap();
        let loaded = s.load_pending().unwrap();
        assert_eq!(loaded.len(), 1);
        assert!(loaded[0].extra.cannot_ban);
    }

    #[test]
    fn prune_passed_cleans_old_entries() {
        let s = Store::memory().unwrap();
        let r: OwnedRoomId = "!room:example.org".try_into().unwrap();
        let u1: OwnedUserId = "@u1:example.org".try_into().unwrap();
        let u2: OwnedUserId = "@u2:example.org".try_into().unwrap();

        s.add_passed(&r, &u1, 100).unwrap();
        s.add_passed(&r, &u2, 200).unwrap();

        let pruned = s.prune_passed(150).unwrap();
        assert_eq!(pruned, 1);
        assert!(!s.is_passed(&r, &u1).unwrap());
        assert!(s.is_passed(&r, &u2).unwrap());
    }

    fn version(s: &Store) -> i64 {
        s.conn.pragma_query_value(None, "user_version", |r| r.get(0)).unwrap()
    }

    /// A database at version 6 (before the `stats_by_room_time` index) with one stat row.
    fn v6_database(path: &Path) {
        let r: OwnedRoomId = "!r:example.org".try_into().unwrap();
        let s = Store::open(path).unwrap();
        s.record_stat(1000, &r, "passed").unwrap();
        s.exec("DROP TABLE voice_due; DROP INDEX passed_by_user; DROP TABLE stats_daily; DROP INDEX stats_by_room_time; CREATE INDEX stats_by_room ON stats_events(room_id, kind); PRAGMA user_version = 6;");
    }

    fn backup_path(path: &Path) -> String {
        format!("{}.pre-v{SCHEMA_VERSION}", path.display())
    }

    /// `user_version` and the `stats_events` row count of a copy, or `None` for a file that
    /// is not a database.
    fn copy_facts(file: &str) -> Option<(i64, i64)> {
        let c = Connection::open(file).ok()?;
        let v = c.pragma_query_value(None, "user_version", |r| r.get(0)).ok()?;
        let n = c.query_row("SELECT count(*) FROM stats_events", [], |r| r.get(0)).unwrap_or(-1);
        Some((v, n))
    }

    /// A partial copy left by a crash, or by the build that wrote the final name directly,
    /// is never trusted: it moves to `.old` and the copy is redone.
    #[test]
    fn a_partial_migration_copy_is_redone() {
        let dir = TempDir::new("schema-tmp");
        let path = dir.db();
        v6_database(&path);
        let backup = backup_path(&path);
        let tmp = format!("{backup}.tmp");
        std::fs::write(&tmp, b"half a database").unwrap();
        drop(Store::open(&path).unwrap());
        assert!(std::fs::metadata(&tmp).is_err(), "the temp copy is renamed");
        assert_eq!(copy_facts(&backup), Some((6, 1)));

        // A file under the final name that is not a database, and an older `.old`.
        let path = dir.join("second.db");
        v6_database(&path);
        let backup = backup_path(&path);
        std::fs::write(&backup, b"half a database").unwrap();
        std::fs::write(format!("{backup}.old"), b"older").unwrap();
        drop(Store::open(&path).unwrap());
        assert_eq!(copy_facts(&backup), Some((6, 1)));
        assert_eq!(std::fs::read(format!("{backup}.old")).unwrap(), b"half a database");
    }

    /// An earlier copy at the live version moves to `.old`: it may predate a rollback and the
    /// rows the older build wrote since. One below it is kept.
    #[test]
    fn an_existing_backup_is_redone_at_the_live_version() {
        let dir = TempDir::new("schema-keep");
        let path = dir.db();
        v6_database(&path);
        let backup = backup_path(&path);
        let c = Connection::open(&backup).unwrap();
        c.execute_batch("CREATE TABLE stats_events(x); PRAGMA user_version = 6;").unwrap();
        drop(c);
        drop(Store::open(&path).unwrap());
        assert_eq!(copy_facts(&backup), Some((6, 1)), "redone from the live database");
        assert_eq!(copy_facts(&format!("{backup}.old")), Some((6, 0)), "the stale copy is kept as .old");

        // A copy below the live version is from an interrupted run of this migration: kept.
        let path = dir.join("other.db");
        v6_database(&path);
        let backup = backup_path(&path);
        let c = Connection::open(&backup).unwrap();
        c.execute_batch(
            "CREATE TABLE stats_events(x); CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
             PRAGMA user_version = 5;",
        )
        .unwrap();
        drop(c);
        drop(Store::open(&path).unwrap());
        assert_eq!(copy_facts(&backup), Some((5, 0)), "the earlier copy stays");
        assert!(std::fs::metadata(format!("{backup}.old")).is_err());

        // One whose sync token differs is left from an older finished upgrade: redone.
        let path = dir.join("third.db");
        v6_database(&path);
        let backup = backup_path(&path);
        let c = Connection::open(&backup).unwrap();
        c.execute_batch(
            "CREATE TABLE stats_events(x); CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
             INSERT INTO meta VALUES ('sync_token', 'older'); PRAGMA user_version = 5;",
        )
        .unwrap();
        drop(c);
        drop(Store::open(&path).unwrap());
        assert_eq!(copy_facts(&backup), Some((6, 1)), "redone from the live database");
    }

    /// A copy that cannot be made because the directory blocks it is a plain I/O error that a
    /// restart may clear, not `Backup` (exit 2).
    #[test]
    fn a_blocked_migration_copy_is_transient() {
        let dir = TempDir::new("schema-fail");
        let path = dir.db();
        v6_database(&path);
        let tmp = format!("{}.tmp", backup_path(&path));
        std::fs::create_dir(&tmp).unwrap();
        std::fs::write(format!("{tmp}/x"), b"x").unwrap();
        let Err(e) = Store::open(&path) else { panic!("opened") };
        assert!(matches!(e, StoreError::Io(_)) && !e.is_permanent(), "{e}");
    }

    /// Only a full disk, missing permission or a read-only mount stop the start for good.
    #[test]
    fn only_disk_permission_and_read_only_backup_errors_are_permanent() {
        use std::io::{Error, ErrorKind};
        let io = |k| StoreError::Io(Error::from(k));
        let sqlite = |code| StoreError::Sqlite(rusqlite::Error::SqliteFailure(rusqlite::ffi::Error::new(code), None));
        for k in [ErrorKind::StorageFull, ErrorKind::PermissionDenied, ErrorKind::ReadOnlyFilesystem] {
            assert!(backup_error_is_permanent(&io(k)), "{k:?}");
        }
        for k in [ErrorKind::Interrupted, ErrorKind::IsADirectory, ErrorKind::Other, ErrorKind::TimedOut] {
            assert!(!backup_error_is_permanent(&io(k)), "{k:?}");
        }
        for code in [rusqlite::ffi::SQLITE_FULL, rusqlite::ffi::SQLITE_READONLY, rusqlite::ffi::SQLITE_PERM] {
            assert!(backup_error_is_permanent(&sqlite(code)), "{code}");
        }
        for code in [rusqlite::ffi::SQLITE_BUSY, rusqlite::ffi::SQLITE_IOERR, rusqlite::ffi::SQLITE_LOCKED] {
            assert!(!backup_error_is_permanent(&sqlite(code)), "{code}");
        }
    }

    /// A directory that refuses the copy file is `Backup`, which exits 2.
    #[test]
    fn a_migration_copy_without_permission_is_permanent() {
        use std::os::unix::fs::PermissionsExt;
        let dir = TempDir::new("schema-perm");
        let path = dir.db();
        v6_database(&path);
        let conn = Connection::open(&path).unwrap();
        std::fs::set_permissions(&*dir, std::fs::Permissions::from_mode(0o500)).unwrap();
        let root = std::fs::write(dir.join("probe"), b"").is_ok();
        let r = backup_before_migrate(&conn, &path.display().to_string(), 6);
        std::fs::set_permissions(&*dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        if root {
            return; // permissions do not apply to this user
        }
        let Err(e) = r else { panic!("copied") };
        assert!(matches!(e, StoreError::Backup { .. }) && e.is_permanent(), "{e}");
    }

    /// A version 3 database (before `watched`) is upgraded in place and keeps its rows.
    #[test]
    fn a_version_3_database_gets_the_watched_table() {
        let dir = TempDir::new("schema-3");
        let path = dir.db();
        let r: OwnedRoomId = "!r:example.org".try_into().unwrap();
        {
            let s = Store::open(&path).unwrap();
            s.record_stat(1000, &r, "passed").unwrap();
            s.exec("DROP TABLE voice_due; DROP INDEX passed_by_user; DROP TABLE stats_daily; DROP TABLE watched; DROP TABLE room_names; DROP INDEX stats_by_room_time; CREATE INDEX stats_by_room ON stats_events(room_id, kind); PRAGMA user_version = 3;");
        }
        let s = Store::open(&path).unwrap();
        assert_eq!(version(&s), SCHEMA_VERSION);
        assert_eq!(s.stats(Some(&r)).unwrap()["passed"], 1);
        assert!(s.watched().unwrap().is_empty());
        drop(s);

        // The copy taken before the migration is the version 3 database, private.
        let backup = format!("{}.pre-v{SCHEMA_VERSION}", path.display());
        let meta = std::fs::metadata(&backup).unwrap();
        assert_eq!(std::os::unix::fs::PermissionsExt::mode(&meta.permissions()) & 0o777, 0o600);
        let old = Connection::open(&backup).unwrap();
        assert_eq!(old.pragma_query_value(None, "user_version", |r| r.get::<_, i64>(0)).unwrap(), 3);
        let n: i64 = old.query_row("SELECT count(*) FROM stats_events", [], |r| r.get(0)).unwrap();
        assert_eq!(n, 1);
        // A current database is not copied again.
        std::fs::remove_file(&backup).unwrap();
        drop(Store::open(&path).unwrap());
        assert!(std::fs::metadata(&backup).is_err());
    }

    /// A version 4 database (before `room_names`) is upgraded in place and keeps its rows.
    #[test]
    fn a_version_4_database_gets_the_room_names_table() {
        let dir = TempDir::new("schema-4");
        let path = dir.db();
        let r: OwnedRoomId = "!r:example.org".try_into().unwrap();
        let by: OwnedUserId = "@admin:x".try_into().unwrap();
        {
            let s = Store::open(&path).unwrap();
            s.add_watched(&r, Some("main"), &by, 1).unwrap();
            s.exec("DROP TABLE voice_due; DROP INDEX passed_by_user; DROP TABLE stats_daily; DROP TABLE room_names; DROP INDEX stats_by_room_time; CREATE INDEX stats_by_room ON stats_events(room_id, kind); PRAGMA user_version = 4;");
        }
        let s = Store::open(&path).unwrap();
        assert_eq!(version(&s), SCHEMA_VERSION);
        assert_eq!(s.watched().unwrap()[0].name.as_deref(), Some("main"));
        assert!(s.room_names().unwrap().is_empty());
    }

    #[test]
    fn room_names_round_trip() {
        let s = Store::memory().unwrap();
        let (a, b): (OwnedRoomId, OwnedRoomId) = ("!a:x".try_into().unwrap(), "!b:x".try_into().unwrap());
        s.set_room_name(&b, None).unwrap();
        s.set_room_name(&a, Some("one")).unwrap();
        s.set_room_name(&a, Some("two")).unwrap();
        assert_eq!(s.room_names().unwrap(), [(a.clone(), Some("two".to_owned())), (b, None)]);
        s.exec("INSERT INTO room_names VALUES ('not a room', 'x')");
        assert_eq!(s.room_names().unwrap().len(), 2);
        let by: OwnedUserId = "@admin:x".try_into().unwrap();
        assert!(!s.set_watched_name(&a, Some("w")).unwrap(), "no watched row");
        s.add_watched(&a, None, &by, 1).unwrap();
        assert!(s.set_watched_name(&a, Some("w")).unwrap());
        assert_eq!(s.watched().unwrap()[0].name.as_deref(), Some("w"));
        s.set_meta("k", "v").unwrap();
        s.delete_meta("k").unwrap();
        assert_eq!(s.meta("k").unwrap(), None);
    }

    #[test]
    fn watched_rooms_round_trip() {
        let s = Store::memory().unwrap();
        let (a, b): (OwnedRoomId, OwnedRoomId) = ("!a:x".try_into().unwrap(), "!b:x".try_into().unwrap());
        let by: OwnedUserId = "@admin:x".try_into().unwrap();
        s.add_watched(&b, None, &by, 2).unwrap();
        s.add_watched(&a, Some("main"), &by, 1).unwrap();
        // The same room again replaces its row; two rows may not clash on a name in SQL.
        s.add_watched(&b, Some("main"), &by, 3).unwrap();
        let rows = s.watched().unwrap();
        assert_eq!(
            rows.iter().map(|w| (w.room.as_str(), w.name.as_deref())).collect::<Vec<_>>(),
            [("!a:x", Some("main")), ("!b:x", Some("main"))]
        );
        // Rows that no longer parse are skipped and kept.
        s.exec("INSERT INTO watched VALUES ('not a room', NULL, '@a:x', 1)");
        assert_eq!(s.watched().unwrap().len(), 2);
        assert!(s.remove_watched(&a).unwrap());
        assert!(!s.remove_watched(&a).unwrap());
        let left: i64 = s.conn.query_row("SELECT COUNT(*) FROM watched", [], |r| r.get(0)).unwrap();
        assert_eq!(left, 2);
    }

    /// `stats_since` reads one room's recent rows through the index, without a table scan.
    #[test]
    fn stats_since_uses_the_room_time_index() {
        let s = Store::memory().unwrap();
        let plan: Vec<String> = s
            .conn
            .prepare("EXPLAIN QUERY PLAN SELECT kind, COUNT(*) FROM stats_events WHERE room_id = ?1 AND ts >= ?2 GROUP BY kind")
            .unwrap()
            .query_map(params!["!r:x", 0], |r| r.get(3))
            .unwrap()
            .collect::<std::result::Result<_, _>>()
            .unwrap();
        assert!(plan.iter().any(|p| p.contains("stats_by_room_time")), "{plan:?}");
    }

    #[test]
    fn newest_schema_version_matches_the_migration_list() {
        assert_eq!(SCHEMA_VERSION, BASELINE_VERSION + i64::try_from(MIGRATIONS.len()).unwrap());
    }

    /// Steps run in order from the stored version; a step that fails changes nothing.
    #[test]
    fn migrations_apply_from_the_stored_version() {
        let s = Store::memory().unwrap();
        let (a, b) = ("ALTER TABLE meta ADD COLUMN a TEXT", "ALTER TABLE meta ADD COLUMN b TEXT");
        migrate(&s.conn, BASELINE_VERSION, &[a]).unwrap();
        assert_eq!(version(&s), 4);
        migrate(&s.conn, 4, &[a, b]).unwrap();
        assert_eq!(version(&s), 5, "the first step was already done");
        let broken = "ALTER TABLE meta ADD COLUMN c TEXT; DROP TABLE no_such_table";
        assert!(migrate(&s.conn, 5, &[a, b, broken]).is_err());
        assert_eq!(version(&s), 5);
        assert!(s.conn.prepare("SELECT c FROM meta").is_err(), "the step was undone");
    }

    #[test]
    fn schema_is_created_once_and_other_versions_are_refused() {
        let dir = TempDir::new("schema-version");
        let path = dir.db();
        let r: OwnedRoomId = "!r:example.org".try_into().unwrap();
        {
            let store = Store::open(&path).unwrap();
            let v: i64 = store.conn.pragma_query_value(None, "user_version", |r| r.get(0)).unwrap();
            assert_eq!(v, SCHEMA_VERSION);
            store.record_stat(1000, &r, "passed").unwrap();
        }
        let store = Store::open(&path).unwrap();
        assert_eq!(store.stats(Some(&r)).unwrap()["passed"], 1);
        // A version below the baseline or above the newest is refused, naming the file.
        for version in [1, 2, SCHEMA_VERSION + 1] {
            store.conn.pragma_update(None, "user_version", version).unwrap();
            let err = Store::open(&path).err().expect("another version is refused");
            assert!(matches!(err, StoreError::Schema { version: v, .. } if v == version), "{err}");
            assert!(err.is_permanent());
            let shown = err.to_string();
            assert!(shown.contains(&path.display().to_string()) && shown.contains("delete it"), "{shown}");
        }
    }

    #[test]
    fn v7_database_backfills_stats_daily() {
        let dir = TempDir::new("schema-7");
        let path = dir.db();
        let r1: OwnedRoomId = "!r1:example.org".try_into().unwrap();
        let r2: OwnedRoomId = "!r2:example.org".try_into().unwrap();
        {
            let s = Store::open(&path).unwrap();
            s.record_stat(86_400_000 * 10 + 1000, &r1, "passed").unwrap();
            s.record_stat(86_400_000 * 10 + 2000, &r1, "passed").unwrap();
            s.record_stat(86_400_000 * 11 + 500, &r2, "kicked").unwrap();
            s.exec("INSERT INTO stats_events(ts, room_id, kind) VALUES ('bad', '!r1:example.org', 'passed');");
            s.exec("DROP TABLE voice_due; DROP INDEX passed_by_user; DROP TABLE stats_daily; PRAGMA user_version = 7;");
        }
        let s = Store::open(&path).unwrap();
        assert_eq!(version(&s), SCHEMA_VERSION);
        assert_eq!(
            s.daily_stats(&r1, 0, i64::MAX).unwrap(),
            vec![DailyStatRow { day: 10, kind: "passed".into(), count: 2 }]
        );
        assert_eq!(
            s.daily_stats(&r2, 0, i64::MAX).unwrap(),
            vec![DailyStatRow { day: 11, kind: "kicked".into(), count: 1 }]
        );
    }

    #[test]
    fn record_stat_updates_daily_stats_and_prunes_by_day() {
        let s = Store::memory().unwrap();
        let r1: OwnedRoomId = "!r1:example.org".try_into().unwrap();
        let r2: OwnedRoomId = "!r2:example.org".try_into().unwrap();
        s.record_stat(86_400_000 * 5 + 100, &r1, "passed").unwrap();
        s.record_stat(86_400_000 * 5 + 200, &r1, "passed").unwrap();
        s.record_stat(86_400_000 * 6 + 300, &r1, "kicked").unwrap();
        s.record_stat(86_400_000 * 7 + 400, &r2, "banned").unwrap();

        let one = s.daily_stats(&r1, 6, i64::MAX).unwrap();
        assert_eq!(one, vec![DailyStatRow { day: 6, kind: "kicked".into(), count: 1 }]);

        assert_eq!(s.prune_daily_stats(6).unwrap(), 1);
        let days = |r| s.daily_stats(r, 0, i64::MAX).unwrap().into_iter().map(|d| d.day).collect::<Vec<_>>();
        assert_eq!(days(&r1), vec![6]);
        assert_eq!(days(&r2), vec![7]);
    }

    #[test]
    fn daily_stats_excludes_future_days() {
        let s = Store::memory().unwrap();
        let r1: OwnedRoomId = "!r1:example.org".try_into().unwrap();
        s.record_stat(86_400_000 * 5 + 100, &r1, "passed").unwrap();
        s.record_stat(86_400_000 * 6 + 100, &r1, "kicked").unwrap();
        s.record_stat(86_400_000 * 7 + 100, &r1, "banned").unwrap();
        let rows = s.daily_stats(&r1, 5, 6).unwrap();
        assert_eq!(
            rows,
            vec![
                DailyStatRow { day: 5, kind: "passed".into(), count: 1 },
                DailyStatRow { day: 6, kind: "kicked".into(), count: 1 },
            ]
        );
    }

    #[test]
    fn record_stat_rolls_back_with_outer_transaction() {
        let s = Store::memory().unwrap();
        let r1: OwnedRoomId = "!r1:example.org".try_into().unwrap();
        s.begin().unwrap();
        s.record_stat(86_400_000 * 5 + 100, &r1, "passed").unwrap();
        s.rollback();
        assert!(!s.in_tx());
        assert!(s.stats(Some(&r1)).unwrap().is_empty());
        assert!(s.daily_stats(&r1, 0, i64::MAX).unwrap().is_empty());
    }

    #[test]
    fn v8_database_migrates_to_v9_with_passed_by_user_index() {
        let dir = TempDir::new("schema-8");
        let path = dir.db();
        {
            let s = Store::open(&path).unwrap();
            s.exec("DROP TABLE voice_due; DROP INDEX passed_by_user; PRAGMA user_version = 8;");
        }
        let s = Store::open(&path).unwrap();
        assert_eq!(version(&s), SCHEMA_VERSION);
        let idx: Option<String> = s
            .conn
            .query_row("SELECT name FROM sqlite_master WHERE type = 'index' AND name = 'passed_by_user'", [], |r| {
                r.get(0)
            })
            .optional()
            .unwrap();
        assert_eq!(idx.as_deref(), Some("passed_by_user"));
    }

    #[test]
    fn v9_database_gets_the_voice_due_table() {
        let dir = TempDir::new("schema-9");
        let path = dir.db();
        Store::open(&path).unwrap().exec("DROP TABLE voice_due; PRAGMA user_version = 9;");
        let s = Store::open(&path).unwrap();
        assert_eq!(version(&s), SCHEMA_VERSION);
        let r: OwnedRoomId = "!r:x".try_into().unwrap();
        let u: OwnedUserId = "@u:x".try_into().unwrap();
        s.add_voice_due(&r, &u).unwrap();
        s.add_voice_due(&r, &u).unwrap();
        assert_eq!(s.voice_due(&r).unwrap(), vec![u.clone()]);
        s.remove_voice_due(&r, &u).unwrap();
        assert!(s.voice_due(&r).unwrap().is_empty());
    }

    #[test]
    fn passed_rooms_orders_by_recent_and_skips_corrupt_ids() {
        let s = Store::memory().unwrap();
        let u: OwnedUserId = "@u:example.org".try_into().unwrap();
        let other: OwnedUserId = "@other:example.org".try_into().unwrap();
        let r1: OwnedRoomId = "!r1:example.org".try_into().unwrap();
        let r2: OwnedRoomId = "!r2:example.org".try_into().unwrap();
        let r3: OwnedRoomId = "!r3:example.org".try_into().unwrap();
        s.add_passed(&r1, &u, 100).unwrap();
        s.add_passed(&r2, &u, 300).unwrap();
        s.add_passed(&r3, &other, 500).unwrap();
        s.exec("INSERT INTO passed(room_id, user_id, passed_at) VALUES ('not-a-room', '@u:example.org', 200);");
        assert_eq!(s.passed_rooms(&u).unwrap(), vec![r2, r1]);
        let sql: String = s
            .conn
            .query_row("SELECT sql FROM sqlite_master WHERE type = 'index' AND name = 'passed_by_user'", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert!(sql.contains("passed_at DESC"), "{sql}");
    }

    #[test]
    fn remove_watched_clears_watched_marker() {
        let s = Store::memory().unwrap();
        let r: OwnedRoomId = "!r:example.org".try_into().unwrap();
        let by: OwnedUserId = "@admin:example.org".try_into().unwrap();
        s.add_watched(&r, Some("r"), &by, 1).unwrap();
        s.mark_watched(&r, 10).unwrap();
        assert_eq!(s.first_stat_day(&r).unwrap(), Some(10));
        assert!(s.remove_watched(&r).unwrap());
        assert_eq!(s.first_stat_day(&r).unwrap(), None);
    }
}
