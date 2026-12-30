// SPDX-License-Identifier: AGPL-3.0-or-later
//! TOML configuration and the per-room policy merge.
//!
//! Precedence, lowest first: built-in defaults, `[defaults]`, the `[[room]]` table,
//! then the per-room overrides that `set` stores in the database.

use std::collections::HashSet;
use std::path::PathBuf;
use std::time::Duration;

use matrix_sdk::ruma::{OwnedRoomId, OwnedServerName, OwnedUserId, RoomId, UserId};
use serde::{Deserialize, Serialize};
use url::Url;

use crate::duration::Human;

/// Kick reason for overflow removals when `overflow_reason` is unset: those joiners
/// were never challenged, so the timeout text would be wrong.
pub const OVERFLOW_REASON: &str = "The room is busy; try again later";

// Bounds. Commands are reachable by room moderators, so every value is bounded.
pub const MIN_TIMEOUT: Duration = Duration::from_secs(10);
pub const MAX_TIMEOUT: Duration = Duration::from_secs(7 * 86_400);
pub const MAX_COUNT: u32 = 100;
pub const MAX_ATTEMPTS: u32 = 100;
pub const MAX_PHRASE_LEN: usize = 200;
pub const MAX_TEMPLATE_LEN: usize = 2000;
/// `{user}` uses in `notice_template` and `pass_template`. With 2000 bytes and IDs up to 255
/// bytes, one message for one user stays far under the 64 KiB event limit (`welcome_chunk_len`
/// and `notice_chunk_len` fit the rest).
pub const MAX_USER_USES: usize = 8;
pub const MAX_REASON_LEN: usize = 500;
/// The bot's display name in a room (`nick`).
pub const MAX_NICK_LEN: usize = 64;
pub const MAX_ALLOW_ENTRIES: usize = 1000;
/// The longest `enable`/`disable` with a time.
pub const MAX_TOGGLE_FOR: Duration = Duration::from_secs(30 * 86_400);
pub const MAX_BAN_WINDOW: Duration = Duration::from_secs(365 * 86_400);
pub const MAX_PENDING_PER_ROOM: usize = 1_000_000;
pub const MAX_BAN_AFTER: u32 = 1000;
pub const MAX_DEVICE_NAME: usize = 100;
pub const MAX_PREFIX_LEN: usize = 16;
pub const MAX_ROOM_NAME: usize = 32;
/// Watched rooms in all; `watch` refuses more. The config file is not bounded by it.
pub const MAX_ROOMS: usize = 100;
/// The largest integer Matrix allows for a power level.
pub const MAX_POWER: i64 = (1 << 53) - 1;

// Fixed values, not config keys.
/// After a restart, a deadline that passed while the bot was down gets this long.
pub const RESTART_GRACE: Duration = Duration::from_secs(120);
/// At most one live fix of the bot's name per room in this time, so a second client
/// that keeps renaming the bot costs one event a minute.
pub const NICK_FIX_COOLDOWN: Duration = Duration::from_secs(60);
/// Joins older than this when first seen (the bot was offline) are not checked.
pub const CATCHUP_MAX_AGE: Duration = Duration::from_secs(3600);
/// Concurrent requests to the homeserver.
pub const ACTION_CONCURRENCY: usize = 4;
/// Joins within this window share one challenge notice.
pub const CHALLENGE_BATCH_WINDOW: Duration = Duration::from_secs(2);
pub const AUDIT_FLUSH_INTERVAL: Duration = Duration::from_secs(5);
/// How long `stats` events are kept.
pub const STATS_RETENTION: Duration = Duration::from_secs(30 * 86_400);
/// How long daily stats rollups are kept (in days).
pub const DAILY_STATS_RETENTION_DAYS: i64 = 365;
/// Default window for `.hallpass report` when no window is specified.
pub const DEFAULT_REPORT_DAYS: u32 = 30;
/// Maximum window for `.hallpass report`.
pub const MAX_REPORT_DAYS: u32 = 365;
/// Event types that count as activity in modes `any` and `count`. An encrypted event
/// the bot cannot decrypt counts too.
pub const COUNTED_EVENT_TYPES: &[&str] = &["m.room.message", "m.sticker"];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    /// Any counted event passes.
    Any,
    /// `count` counted events pass.
    Count,
    /// A text message equal to `phrase` passes.
    Phrase,
    /// A text message equal to a random code issued to this user passes.
    Code,
    /// The emoji named to this user, as a reaction to their notice, passes.
    React,
}

impl Mode {
    pub fn as_str(self) -> &'static str {
        match self {
            Mode::Any => "any",
            Mode::Count => "count",
            Mode::Phrase => "phrase",
            Mode::Code => "code",
            Mode::React => "react",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "any" => Some(Mode::Any),
            "count" => Some(Mode::Count),
            "phrase" => Some(Mode::Phrase),
            "code" => Some(Mode::Code),
            "react" => Some(Mode::React),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CrossRoomPass {
    #[default]
    Off,
    All,
    Allow,
    Deny,
}

impl CrossRoomPass {
    pub fn as_str(self) -> &'static str {
        match self {
            CrossRoomPass::Off => "off",
            CrossRoomPass::All => "all",
            CrossRoomPass::Allow => "allow",
            CrossRoomPass::Deny => "deny",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "off" => Some(CrossRoomPass::Off),
            "all" => Some(CrossRoomPass::All),
            "allow" => Some(CrossRoomPass::Allow),
            "deny" => Some(CrossRoomPass::Deny),
            _ => None,
        }
    }
}

/// Calls `$m!` with every `PolicyLayer` field name, so per-key code lists them once.
macro_rules! policy_keys {
    ($m:ident) => {
        $m!(
            enabled,
            mode,
            timeout,
            count,
            phrase,
            emoji,
            max_attempts,
            notify,
            notice_template,
            group_notice_template,
            pass_template,
            redact_replies,
            redact_challenge,
            redact_on_removal,
            kick_reason,
            overflow_reason,
            ban_after,
            ban_window,
            ban_reason,
            exempt_power_above,
            remember_passed,
            cross_room_pass,
            cross_room_rooms,
            cross_room_pass_template,
            exempt_invited,
            allow_users,
            allow_servers,
            dry_run,
            nick
        )
    };
}
pub(crate) use policy_keys;

/// One layer of policy. Every field is optional, so layers merge. Per-room overrides are
/// stored as JSON, so it serializes too.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicyLayer {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<Mode>,
    #[serde(default, with = "crate::duration::serde_human::option", skip_serializing_if = "Option::is_none")]
    pub timeout: Option<Duration>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub count: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phrase: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub emoji: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_attempts: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notify: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notice_template: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_notice_template: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pass_template: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub redact_replies: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub redact_challenge: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub redact_on_removal: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kick_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overflow_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ban_after: Option<u32>,
    #[serde(default, with = "crate::duration::serde_human::option", skip_serializing_if = "Option::is_none")]
    pub ban_window: Option<Duration>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ban_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exempt_power_above: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remember_passed: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cross_room_pass: Option<CrossRoomPass>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cross_room_rooms: Option<Vec<OwnedRoomId>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cross_room_pass_template: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exempt_invited: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_users: Option<Vec<OwnedUserId>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_servers: Option<Vec<OwnedServerName>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dry_run: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nick: Option<String>,
}

/// The resolved policy of one room.
#[derive(Clone, Debug, PartialEq)]
pub struct Policy {
    pub enabled: bool,
    pub mode: Mode,
    pub timeout: Duration,
    pub count: u32,
    pub phrase: Option<String>,
    /// Mode `react`: a name or emoji in `text::EMOJI`; `None` = a random one per joiner.
    pub emoji: Option<String>,
    pub max_attempts: u32,
    pub notify: bool,
    pub notice_template: Option<String>,
    /// The notice for many joiners at once; `None` = built in.
    pub group_notice_template: Option<String>,
    /// Posted when a joiner answers; `None` = off.
    pub pass_template: Option<String>,
    pub redact_replies: bool,
    pub redact_challenge: bool,
    /// Redact a pending joiner's messages when someone else kicks or bans them.
    pub redact_on_removal: bool,
    pub kick_reason: String,
    /// The reason for removals while the room is over `max_pending_per_room`; `None` = `config::OVERFLOW_REASON`.
    pub overflow_reason: Option<String>,
    pub ban_after: u32,
    pub ban_window: Duration,
    pub ban_reason: String,
    pub exempt_power_above: i64,
    pub remember_passed: bool,
    pub cross_room_pass: CrossRoomPass,
    pub cross_room_rooms: HashSet<OwnedRoomId>,
    /// Posted when a joiner is exempted or auto-passed via another room; `None` = off.
    pub cross_room_pass_template: Option<String>,
    pub exempt_invited: bool,
    pub allow_users: HashSet<OwnedUserId>,
    pub allow_servers: HashSet<OwnedServerName>,
    pub dry_run: bool,
    /// The bot's display name in this room; `None` leaves the room's name alone.
    pub nick: Option<String>,
}

impl Default for Policy {
    fn default() -> Self {
        Policy {
            enabled: true,
            mode: Mode::Any,
            timeout: Duration::from_secs(600),
            count: 3,
            phrase: None,
            emoji: None,
            max_attempts: 0,
            notify: true,
            notice_template: None,
            group_notice_template: None,
            pass_template: None,
            redact_replies: false,
            redact_challenge: true,
            redact_on_removal: false,
            kick_reason: "Did not complete the room check in time".to_owned(),
            overflow_reason: None,
            ban_after: 0,
            ban_window: Duration::from_secs(86_400),
            ban_reason: "Repeatedly failed the room check".to_owned(),
            exempt_power_above: 0,
            remember_passed: true,
            cross_room_pass: CrossRoomPass::Off,
            cross_room_rooms: HashSet::new(),
            cross_room_pass_template: None,
            exempt_invited: true,
            allow_users: HashSet::new(),
            allow_servers: HashSet::new(),
            dry_run: false,
            nick: None,
        }
    }
}

impl Policy {
    /// Whether a key that `layer` sets changed from `old` to `new` (the file's values) while
    /// `self`, the policy in effect, has another value.
    pub fn hides_change(&self, old: &Policy, new: &Policy, layer: &PolicyLayer) -> bool {
        macro_rules! hides {
            ($($f:ident),*) => { false $(|| (layer.$f.is_some() && old.$f != new.$f && self.$f != new.$f))* };
        }
        policy_keys!(hides)
    }

    /// Apply a layer on top of this policy.
    pub fn apply(&mut self, l: &PolicyLayer) {
        macro_rules! set {
            ($($f:ident),*) => { $( if let Some(v) = &l.$f { self.$f = v.clone(); } )* };
        }
        set!(
            enabled,
            mode,
            timeout,
            count,
            max_attempts,
            notify,
            redact_replies,
            redact_challenge,
            redact_on_removal,
            kick_reason,
            ban_after,
            ban_window,
            ban_reason,
            exempt_power_above,
            remember_passed,
            cross_room_pass,
            exempt_invited,
            dry_run
        );
        if let Some(p) = &l.phrase {
            self.phrase = Some(p.clone()).filter(|p| !p.trim().is_empty());
        }
        // An empty text goes back to the built-in one (for `pass_template`, `cross_room_pass_template` and `nick`: off).
        for (dst, src) in [
            (&mut self.notice_template, &l.notice_template),
            (&mut self.group_notice_template, &l.group_notice_template),
            (&mut self.pass_template, &l.pass_template),
            (&mut self.cross_room_pass_template, &l.cross_room_pass_template),
            (&mut self.overflow_reason, &l.overflow_reason),
            (&mut self.nick, &l.nick),
            (&mut self.emoji, &l.emoji),
        ] {
            if let Some(t) = src {
                *dst = Some(t.clone()).filter(|t| !t.trim().is_empty());
            }
        }
        if let Some(v) = &l.cross_room_rooms {
            self.cross_room_rooms = v.iter().cloned().collect();
        }
        if let Some(v) = &l.allow_users {
            self.allow_users = v.iter().cloned().collect();
        }
        if let Some(v) = &l.allow_servers {
            self.allow_servers = v.iter().cloned().collect();
        }
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.timeout < MIN_TIMEOUT || self.timeout > MAX_TIMEOUT {
            return Err(format!("timeout must be between {} and {}", Human(MIN_TIMEOUT), Human(MAX_TIMEOUT)));
        }
        if self.count == 0 || self.count > MAX_COUNT {
            return Err(format!("count must be between 1 and {MAX_COUNT}"));
        }
        if self.max_attempts > MAX_ATTEMPTS {
            return Err(format!("max_attempts must be at most {MAX_ATTEMPTS} (0 means no limit)"));
        }
        match &self.phrase {
            None if self.mode == Mode::Phrase => {
                return Err("mode `phrase` needs a non-empty `phrase`".to_owned());
            }
            Some(p) if p.chars().count() > MAX_PHRASE_LEN => {
                return Err(format!("phrase is longer than {MAX_PHRASE_LEN} characters"));
            }
            Some(p) if crate::text::normalize(p).is_empty() => {
                return Err("phrase is empty after normalisation".to_owned());
            }
            _ => {}
        }
        if self.emoji.as_deref().is_some_and(|e| crate::text::emoji_name(e).is_none()) {
            let names: Vec<&str> = crate::text::EMOJI.iter().map(|(n, _)| *n).collect();
            return Err(format!("emoji must be one of: {} (empty: a random one)", names.join(", ")));
        }
        for (name, t) in [
            ("notice_template", &self.notice_template),
            ("group_notice_template", &self.group_notice_template),
            ("pass_template", &self.pass_template),
            ("cross_room_pass_template", &self.cross_room_pass_template),
        ] {
            if t.as_ref().is_some_and(|t| t.len() > MAX_TEMPLATE_LEN) {
                return Err(format!("{name} is longer than {MAX_TEMPLATE_LEN} bytes"));
            }
        }
        for (name, t) in [
            ("notice_template", &self.notice_template),
            ("pass_template", &self.pass_template),
            ("cross_room_pass_template", &self.cross_room_pass_template),
        ] {
            if t.as_ref().is_some_and(|t| t.matches("{user}").count() > MAX_USER_USES) {
                return Err(format!("{name} uses {{user}} more than {MAX_USER_USES} times"));
            }
        }
        if self.cross_room_pass_template.as_ref().is_some_and(|t| t.matches("{from_room}").count() > MAX_USER_USES) {
            return Err(format!("cross_room_pass_template uses {{from_room}} more than {MAX_USER_USES} times"));
        }
        let overflow_len = self.overflow_reason.as_ref().map_or(0, String::len);
        if self.kick_reason.len() > MAX_REASON_LEN
            || self.ban_reason.len() > MAX_REASON_LEN
            || overflow_len > MAX_REASON_LEN
        {
            return Err(format!("reasons must be at most {MAX_REASON_LEN} bytes"));
        }
        if let Some(n) = &self.nick
            && (n.len() > MAX_NICK_LEN || n.chars().any(char::is_control))
        {
            return Err(format!("nick must be at most {MAX_NICK_LEN} bytes, with no control characters"));
        }
        if self.ban_window > MAX_BAN_WINDOW {
            return Err(format!("ban_window must be at most {}", Human(MAX_BAN_WINDOW)));
        }
        if self.ban_after > MAX_BAN_AFTER {
            return Err(format!("ban_after must be at most {MAX_BAN_AFTER} (0 turns bans off)"));
        }
        // Below 0 everyone at the default power level 0 would be exempt.
        if !(0..=MAX_POWER).contains(&self.exempt_power_above) {
            return Err(format!("exempt_power_above must be between 0 and {MAX_POWER}"));
        }
        if self.allow_users.len() > MAX_ALLOW_ENTRIES || self.allow_servers.len() > MAX_ALLOW_ENTRIES {
            return Err(format!("allow lists hold at most {MAX_ALLOW_ENTRIES} entries"));
        }
        if self.cross_room_rooms.len() > MAX_ALLOW_ENTRIES {
            return Err(format!("cross_room_rooms holds at most {MAX_ALLOW_ENTRIES} entries"));
        }
        Ok(())
    }

    pub fn allowlisted(&self, user: &UserId) -> bool {
        self.allow_users.contains(user) || self.allow_servers.iter().any(|s| s == user.server_name())
    }

    /// Joiners and inviters above this level are trusted. Never below `VOICE_LEVEL`: the bot
    /// gives that level to everyone who passes in a muted room.
    pub fn exempt_above(&self) -> i64 {
        self.exempt_power_above.max(crate::levels::VOICE_LEVEL)
    }

    pub fn trusts_pass_from(&self, target_room: &RoomId, source_room: &RoomId) -> bool {
        if target_room == source_room {
            return false;
        }
        match self.cross_room_pass {
            CrossRoomPass::Off => false,
            CrossRoomPass::All => true,
            CrossRoomPass::Allow => self.cross_room_rooms.contains(source_room),
            CrossRoomPass::Deny => !self.cross_room_rooms.contains(source_room),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogFormat {
    #[default]
    Pretty,
    Json,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoggingConfig {
    #[serde(default)]
    pub format: LogFormat,
    #[serde(default = "default_level")]
    pub level: String,
}

impl Default for LoggingConfig {
    fn default() -> Self {
        LoggingConfig { format: LogFormat::default(), level: default_level() }
    }
}

fn default_level() -> String {
    "info".to_owned()
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MatrixConfig {
    pub homeserver: Url,
    pub user_id: OwnedUserId,
    #[serde(default = "default_device_name")]
    pub device_name: String,
    /// Only needed for the first login (and cross-signing setup). Default:
    /// `$CREDENTIALS_DIRECTORY/password` when that variable is set.
    #[serde(default)]
    pub password_file: Option<PathBuf>,
    /// Encrypts the SDK's state and crypto store. Default:
    /// `$CREDENTIALS_DIRECTORY/store_passphrase` if present, else `<state>/store-passphrase`,
    /// generated on the first start.
    #[serde(default)]
    pub store_passphrase_file: Option<PathBuf>,
    /// Recovery key of an account whose cross-signing already exists. Default:
    /// `$CREDENTIALS_DIRECTORY/recovery_key` if present.
    #[serde(default)]
    pub recovery_key_file: Option<PathBuf>,
    /// Allow an `http://` homeserver that is not localhost, such as `http://synapse:8008`
    /// on a container network. The password and tokens then cross that network unencrypted.
    #[serde(default)]
    pub allow_insecure_http: bool,
}

fn default_device_name() -> String {
    "matrix-hallpass".to_owned()
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BotConfig {
    /// Default: `$STATE_DIRECTORY` (systemd), else `./data`.
    #[serde(default)]
    pub state_dir: Option<PathBuf>,
    #[serde(default = "default_prefix")]
    pub command_prefix: String,
    #[serde(default)]
    pub control_room: Option<OwnedRoomId>,
    #[serde(default)]
    pub log_room: Option<OwnedRoomId>,
    #[serde(default = "default_admin_room_only")]
    pub admin_room_only: bool,
    #[serde(default)]
    pub admins: Vec<OwnedUserId>,
    #[serde(default = "default_command_pl")]
    pub command_power_level: i64,
    #[serde(default = "default_max_pending")]
    pub max_pending_per_room: usize,
    #[serde(default)]
    pub dry_run: bool,
    /// UTC time of day (`HH:MM`) for the log room's daily summary; `None` = off.
    #[serde(default)]
    pub daily_summary: Option<String>,
}

fn default_admin_room_only() -> bool {
    true
}

impl BotConfig {
    pub fn is_admin_room(&self, room: &RoomId) -> bool {
        self.control_room.as_deref() == Some(room) || self.log_room.as_deref() == Some(room)
    }

    pub fn has_control_room(&self) -> bool {
        self.control_room.is_some()
    }

    pub fn is_control_room(&self, room: &RoomId) -> bool {
        self.control_room.as_deref() == Some(room)
    }

    /// `daily_summary` as ms after midnight UTC; `None` when off or invalid.
    pub fn daily_summary_ms(&self) -> Option<i64> {
        parse_time_of_day(self.daily_summary.as_deref()?)
    }
}

/// Bot settings a command changed, stored in `meta` under `META_*`; they replace the file's.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BotOverrides {
    /// `HH:MM`, or `off`.
    pub daily_summary: Option<String>,
    pub max_pending_per_room: Option<usize>,
    pub dry_run: Option<bool>,
}

pub const META_DAILY_SUMMARY: &str = "bot.daily_summary";
pub const META_MAX_PENDING: &str = "bot.max_pending_per_room";
pub const META_DRY_RUN: &str = "bot.dry_run";

impl BotOverrides {
    /// Parse the stored values (`None`: not stored). A value that does not parse is left
    /// out; its key comes back in the second list, for a warning.
    pub fn parse(summary: Option<&str>, max_pending: Option<&str>, dry_run: Option<&str>) -> (Self, Vec<&'static str>) {
        let mut bad = Vec::new();
        let mut check = |key, ok: bool| {
            if !ok {
                bad.push(key);
            }
        };
        let daily_summary = summary.and_then(|v| {
            let parsed = (v == "off" || parse_time_of_day(v).is_some()).then(|| v.to_owned());
            check(META_DAILY_SUMMARY, parsed.is_some());
            parsed
        });
        let max_pending_per_room = max_pending.and_then(|v| {
            let parsed = v.parse().ok().filter(|n| (1..=MAX_PENDING_PER_ROOM).contains(n));
            check(META_MAX_PENDING, parsed.is_some());
            parsed
        });
        let dry_run = dry_run.and_then(|v| {
            let parsed = match v {
                "on" => Some(true),
                "off" => Some(false),
                _ => None,
            };
            check(META_DRY_RUN, parsed.is_some());
            parsed
        });
        (Self { daily_summary, max_pending_per_room, dry_run }, bad)
    }

    /// One line per stored value that replaces a different value in the file's `[bot]`.
    pub fn masked(&self, file: &BotConfig) -> Vec<String> {
        let mut out = Vec::new();
        let mut applied = file.clone();
        self.apply(&mut applied);
        let shown = |v: Option<&str>| v.map_or("off".to_owned(), |t| format!("\"{t}\""));
        if applied.daily_summary != file.daily_summary {
            out.push(format!(
                "daily_summary = {} set by command replaces {} in the config file (`summary default` restores it)",
                shown(applied.daily_summary.as_deref()),
                shown(file.daily_summary.as_deref())
            ));
        }
        if applied.max_pending_per_room != file.max_pending_per_room {
            out.push(format!(
                "max_pending_per_room = {} set by command replaces {} in the config file (`maxpending default` restores it)",
                applied.max_pending_per_room, file.max_pending_per_room
            ));
        }
        if applied.dry_run != file.dry_run {
            out.push(format!(
                "dry_run = {} set by command replaces {} in the config file (`dryrun all default` restores it)",
                applied.dry_run, file.dry_run
            ));
        }
        out
    }

    pub fn apply(&self, bot: &mut BotConfig) {
        if let Some(v) = &self.daily_summary {
            bot.daily_summary = (v != "off").then(|| v.clone());
        }
        if let Some(v) = self.max_pending_per_room {
            bot.max_pending_per_room = v;
        }
        if let Some(v) = self.dry_run {
            bot.dry_run = v;
        }
    }
}

/// `HH:MM` (24 h; one-digit hours too) as ms after midnight.
pub(crate) fn parse_time_of_day(s: &str) -> Option<i64> {
    let (h, m) = s.split_once(':')?;
    let digits = |t: &str, max: i64| {
        (!t.is_empty() && t.len() <= 2 && t.bytes().all(|b| b.is_ascii_digit()))
            .then(|| t.parse::<i64>().ok())
            .flatten()
            .filter(|v| *v <= max)
    };
    if m.len() != 2 {
        return None;
    }
    Some((digits(h, 23)? * 60 + digits(m, 59)?) * 60_000)
}

pub(crate) fn default_prefix() -> String {
    ".hallpass".to_owned()
}
fn default_command_pl() -> i64 {
    50
}
fn default_max_pending() -> usize {
    5000
}

/// A room name is one word that the command parser cannot read as anything else.
pub(crate) fn check_room_name(name: &str) -> Result<(), String> {
    let ok_chars = name.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_');
    if name.is_empty() || name.len() > MAX_ROOM_NAME || !ok_chars {
        return Err(format!("name must be 1-{MAX_ROOM_NAME} of a-z, 0-9, - and _"));
    }
    if crate::commands::is_reserved_word(name) {
        return Err(format!("name `{name}` is a command, setting, keyword, number or time; pick another"));
    }
    Ok(())
}

#[derive(Clone, Debug)]
pub struct RoomConfig {
    pub id: OwnedRoomId,
    /// Optional short name for commands (`set main timeout 15m`), lower case.
    pub name: Option<String>,
    pub policy: PolicyLayer,
    /// Added with `watch` and stored in the database, not listed in the file.
    pub from_command: bool,
}

fn layer_from_table(table: toml::Table) -> Result<PolicyLayer, String> {
    PolicyLayer::deserialize(toml::Value::Table(table)).map_err(|e| e.to_string())
}

fn defaults_layer<'de, D: serde::Deserializer<'de>>(d: D) -> Result<PolicyLayer, D::Error> {
    layer_from_table(toml::Table::deserialize(d)?).map_err(serde::de::Error::custom)
}

impl<'de> Deserialize<'de> for RoomConfig {
    // `#[serde(flatten)]` disables `deny_unknown_fields`, so split the table by hand.
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        use serde::de::Error;
        let mut table = toml::Table::deserialize(d)?;
        let id = table.remove("id").ok_or_else(|| D::Error::missing_field("id"))?;
        let id = OwnedRoomId::deserialize(id).map_err(D::Error::custom)?;
        let name = match table.remove("name") {
            Some(n) => Some(String::deserialize(n).map_err(D::Error::custom)?.to_ascii_lowercase()),
            None => None,
        };
        let policy = layer_from_table(table).map_err(D::Error::custom)?;
        Ok(RoomConfig { id, name, policy, from_command: false })
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub matrix: MatrixConfig,
    pub bot: BotConfig,
    #[serde(default)]
    pub logging: LoggingConfig,
    #[serde(default, deserialize_with = "defaults_layer")]
    pub defaults: PolicyLayer,
    #[serde(default, rename = "room")]
    pub rooms: Vec<RoomConfig>,
    /// Room names dropped by `drop_reserved_names`, for `warnings`.
    #[serde(skip)]
    pub dropped_names: Vec<String>,
}

impl Config {
    pub fn load(path: &std::path::Path) -> anyhow::Result<Self> {
        Self::parse(&std::fs::read_to_string(path)?)
    }

    /// Parse and validate a config file's text.
    pub fn parse(text: &str) -> anyhow::Result<Self> {
        let mut cfg: Config = toml::from_str(text)?;
        cfg.drop_reserved_names();
        cfg.validate()?;
        Ok(cfg)
    }

    /// A newer build can reserve a word that a file already uses as a room name (`short`,
    /// `nick`). The room is kept without its name, so an upgrade does not stop the bot.
    fn drop_reserved_names(&mut self) {
        for room in &mut self.rooms {
            if let Some(name) = room.name.take_if(|n| crate::commands::is_reserved_word(n)) {
                self.dropped_names.push(format!(
                    "room {}: name `{name}` is now a command, setting, keyword, number or time; using the room without a name",
                    room.id
                ));
            }
        }
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        use anyhow::bail;
        check_homeserver(&self.matrix.homeserver, self.matrix.allow_insecure_http)?;
        let p = &self.bot.command_prefix;
        if p.is_empty() || p.len() > MAX_PREFIX_LEN || p.chars().any(char::is_whitespace) {
            bail!("bot.command_prefix must be 1-{MAX_PREFIX_LEN} characters with no spaces");
        }
        if self.bot.max_pending_per_room == 0 || self.bot.max_pending_per_room > MAX_PENDING_PER_ROOM {
            bail!("bot.max_pending_per_room must be between 1 and {MAX_PENDING_PER_ROOM}");
        }
        // At 0, every member at the default power level could run commands.
        if !(1..=MAX_POWER).contains(&self.bot.command_power_level) {
            bail!("bot.command_power_level must be between 1 and {MAX_POWER}");
        }
        if self.bot.daily_summary.is_some() && self.bot.daily_summary_ms().is_none() {
            bail!("bot.daily_summary must be a UTC time like \"09:00\"");
        }
        if self.matrix.device_name.is_empty() || self.matrix.device_name.len() > MAX_DEVICE_NAME {
            bail!("matrix.device_name must be 1-{MAX_DEVICE_NAME} bytes");
        }
        if let Err(e) = tracing_subscriber::EnvFilter::try_new(&self.logging.level) {
            bail!("logging.level is not a valid log filter: {e}");
        }
        let mut defaults = Policy::default();
        defaults.apply(&self.defaults);
        // Each room may bring its own phrase.
        defaults.phrase.get_or_insert_with(|| "x".to_owned());
        defaults.validate().map_err(|e| anyhow::anyhow!("[defaults]: {e}"))?;
        let mut seen = HashSet::new();
        let mut names = HashSet::new();
        for room in &self.rooms {
            if !seen.insert(&room.id) {
                bail!("room {} is listed twice", room.id);
            }
            if let Some(name) = &room.name {
                check_room_name(name).map_err(|e| anyhow::anyhow!("room {}: {e}", room.id))?;
                if !names.insert(name) {
                    bail!("room name `{name}` is used twice");
                }
            }
            if Some(&room.id) == self.bot.log_room.as_ref() {
                bail!("room {} cannot be both watched and the log room", room.id);
            }
            if Some(&room.id) == self.bot.control_room.as_ref() {
                bail!("room {} cannot be both watched and the control room", room.id);
            }
            self.policy_for(&room.id, None).validate().map_err(|e| anyhow::anyhow!("room {}: {e}", room.id))?;
        }
        Ok(())
    }

    /// Append the rooms added with `watch` (room, name). The file wins: a room it lists is
    /// skipped, and a row naming the control or log room too. A name that is taken or no
    /// longer valid is dropped. Returns what was skipped or changed, for the log.
    pub fn add_watched(&mut self, rows: Vec<(OwnedRoomId, Option<String>)>) -> Vec<String> {
        let mut warnings = Vec::new();
        for (id, name) in rows {
            if self.room(&id).is_some() {
                continue;
            }
            if self.bot.is_admin_room(&id) {
                warnings.push(format!(
                    "room {id} was added with watch but is now the control or log room; not watching it"
                ));
                continue;
            }
            let name = name.map(|n| n.to_ascii_lowercase()).filter(|n| {
                let problem = check_room_name(n)
                    .err()
                    .or_else(|| self.room_by_name(n).map(|r| format!("name `{n}` is already used by {}", r.id)));
                if let Some(p) = &problem {
                    warnings.push(format!("room {id} (added with watch): {p}; watching it without a name"));
                }
                problem.is_none()
            });
            self.rooms.push(RoomConfig { id, name, policy: PolicyLayer::default(), from_command: true });
        }
        warnings
    }

    /// Apply the names `rename` stored for rooms in the file (`None`: no name). A stored name
    /// that is no longer valid, or that another room now uses, is dropped and the room keeps
    /// its file name if that is still free. Returns what was dropped, for the log.
    /// `taken` holds the names of rooms added with `watch`: a stored name kept on disk while
    /// its room was out of the file does not take one of them back when the room returns.
    /// Rows of rooms not in the file are ignored (and stay on disk).
    pub fn apply_room_names(&mut self, rows: Vec<(OwnedRoomId, Option<String>)>, taken: &[String]) -> Vec<String> {
        let mut warnings = Vec::new();
        // Clear the renamed rooms first, so two names that swapped do not clash.
        let mut file_names = Vec::new();
        for (id, name) in &rows {
            if let Some(r) = self.rooms.iter_mut().find(|r| r.id == *id && !r.from_command) {
                let stored = name.as_ref().map(|n| n.to_ascii_lowercase());
                file_names.push((id.clone(), std::mem::replace(&mut r.name, stored)));
            }
        }
        for (id, file_name) in file_names {
            let Some(name) = self.room(&id).and_then(|r| r.name.clone()) else { continue };
            let problem = check_room_name(&name).err().or_else(|| {
                let others = self.rooms.iter().filter(|r| r.id != id && r.name.as_deref() == Some(name.as_str()));
                let by_watch =
                    taken.contains(&name).then(|| format!("name `{name}` is used by a room added with watch"));
                others.map(|r| format!("name `{name}` is already used by {}", r.id)).next().or(by_watch)
            });
            if let Some(p) = problem {
                let free = file_name.filter(|f| self.room_by_name(f).is_none() && !taken.contains(f));
                warnings.push(format!(
                    "room {id} (renamed by command): {p}; using {}",
                    free.as_deref().map_or("no name".to_owned(), |f| format!("its config file name `{f}`"))
                ));
                if let Some(r) = self.rooms.iter_mut().find(|r| r.id == id) {
                    r.name = free;
                }
            }
        }
        warnings
    }

    /// Things worth a log line that do not stop the bot. Returned instead of logged inside
    /// `validate`, which runs before logging is set up.
    pub fn warnings(&self) -> Vec<String> {
        let mut out = self.dropped_names.clone();
        if self.rooms.is_empty() {
            out.push("no [[room]] is configured; the bot will only answer commands".to_owned());
        }
        if self.bot.admins.is_empty() {
            out.push("bot.admins is empty: only room moderators can run commands, and invites are refused".to_owned());
        }
        if check_homeserver(&self.matrix.homeserver, false).is_err() {
            out.push(format!(
                "matrix.homeserver {} is plain http (allow_insecure_http): the password and tokens are not encrypted",
                self.matrix.homeserver
            ));
        }
        for rc in &self.rooms {
            let p = self.policy_for(&rc.id, None);
            let label = rc.name.as_deref().unwrap_or(rc.id.as_str());
            if p.cross_room_pass == CrossRoomPass::Allow && p.cross_room_rooms.is_empty() {
                out.push(format!(
                    "room {label}: cross_room_pass is \"allow\" but cross_room_rooms is empty (behaves like \"off\")"
                ));
            }
            if p.cross_room_pass == CrossRoomPass::Off && p.cross_room_pass_template.is_some() {
                out.push(format!("room {label}: cross_room_pass_template is set while cross_room_pass is \"off\""));
            }
            for src in &p.cross_room_rooms {
                if self.room(src).is_none() {
                    out.push(format!(
                        "room {label}: cross_room_rooms lists {src}, which has no [[room]] here; it counts only if added with `watch`"
                    ));
                }
            }
        }
        out
    }

    pub fn log_warnings(&self) {
        for w in self.warnings() {
            tracing::warn!("{w}");
        }
    }

    pub fn room(&self, id: &matrix_sdk::ruma::RoomId) -> Option<&RoomConfig> {
        self.rooms.iter().find(|r| r.id == id)
    }

    /// The configured room names, for the command parser.
    pub fn room_names(&self) -> Vec<String> {
        self.rooms.iter().filter_map(|r| r.name.clone()).collect()
    }

    /// The room with this short name (case ignored).
    pub fn room_by_name(&self, name: &str) -> Option<&RoomConfig> {
        self.rooms.iter().find(|r| r.name.as_deref().is_some_and(|n| n.eq_ignore_ascii_case(name)))
    }

    /// Effective policy of a watched room, with optional runtime overrides.
    pub fn policy_for(&self, id: &matrix_sdk::ruma::RoomId, overrides: Option<&PolicyLayer>) -> Policy {
        let mut p = Policy::default();
        p.apply(&self.defaults);
        if let Some(r) = self.room(id) {
            p.apply(&r.policy);
        }
        if let Some(o) = overrides {
            p.apply(o);
        }
        p
    }

    pub fn state_dir(&self) -> PathBuf {
        self.bot.state_dir.clone().unwrap_or_else(default_state_dir)
    }

    /// Whether actions in a room are only logged: `--dry-run` or `bot.dry_run` for every
    /// room, or the room's own `dry_run`.
    pub fn dry(&self, policy: &Policy) -> bool {
        self.bot.dry_run || policy.dry_run
    }

    pub fn is_admin(&self, user: &UserId) -> bool {
        self.bot.admins.iter().any(|a| a == user)
    }
}

/// The homeserver must use https; http only for localhost, or anywhere with `insecure`
/// (`matrix.allow_insecure_http`).
pub fn check_homeserver(url: &Url, insecure: bool) -> anyhow::Result<()> {
    let host = url.host_str().unwrap_or_default();
    let loopback = matches!(host, "localhost" | "127.0.0.1" | "[::1]");
    if url.scheme() != "https" && !(url.scheme() == "http" && (loopback || insecure)) {
        anyhow::bail!(
            "matrix.homeserver must use https (http is allowed for localhost, or anywhere with \
             allow_insecure_http = true in [matrix])"
        );
    }
    Ok(())
}

/// `$STATE_DIRECTORY` (the first, if systemd passes several), else `./data`.
pub fn default_state_dir() -> PathBuf {
    std::env::var_os("STATE_DIRECTORY")
        .map(|s| {
            let s = s.to_string_lossy().into_owned();
            PathBuf::from(s.split(':').next().unwrap_or_default())
        })
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| PathBuf::from("./data"))
}

/// The config file used without `--config`: `/etc/matrix-hallpass/config.toml` if it
/// exists, else `config.toml` in the default state directory (where `setup` writes it,
/// and where the container keeps it).
pub fn default_config_path() -> PathBuf {
    let etc = PathBuf::from("/etc/matrix-hallpass/config.toml");
    if etc.exists() { etc } else { default_state_dir().join("config.toml") }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE: &str = r#"
[matrix]
homeserver = "https://matrix.example.org"
user_id = "@bot:example.org"

[bot]
admins = ["@admin:example.org"]
"#;

    #[test]
    fn minimal_config_parses() {
        let c: Config = toml::from_str(BASE).unwrap();
        c.validate().unwrap();
        assert_eq!(c.bot.command_prefix, ".hallpass");
    }

    #[test]
    fn room_layers_merge_and_unknown_keys_fail() {
        let text =
            format!("{BASE}\n[defaults]\ntimeout = \"5m\"\n\n[[room]]\nid = \"!a:example.org\"\nmode = \"code\"\n");
        let c: Config = toml::from_str(&text).unwrap();
        c.validate().unwrap();
        let p = c.policy_for(&c.rooms[0].id, None);
        assert_eq!(p.mode, Mode::Code);
        assert_eq!(p.timeout, Duration::from_secs(300));
        let o = PolicyLayer { timeout: Some(Duration::from_secs(60)), ..Default::default() };
        assert_eq!(c.policy_for(&c.rooms[0].id, Some(&o)).timeout, Duration::from_secs(60));

        let bad = format!("{BASE}\n[[room]]\nid = \"!a:example.org\"\ntimeot = \"5m\"\n");
        assert!(toml::from_str::<Config>(&bad).is_err());
    }

    #[test]
    fn room_names() {
        let room = |id: &str, name: &str| format!("[[room]]\nid = \"!{id}:example.org\"\nname = \"{name}\"\n");
        let ok = format!("{BASE}\n{}{}", room("a", "Main"), room("b", "side-2"));
        let c: Config = toml::from_str(&ok).unwrap();
        c.validate().unwrap();
        assert_eq!(c.room_by_name("MAIN").map(|r| r.id.as_str()), Some("!a:example.org"));
        assert_eq!(c.room_names(), vec!["main".to_owned(), "side-2".to_owned()]);
        for bad in [
            format!("{BASE}\n{}{}", room("a", "main"), room("b", "main")),
            format!("{BASE}\n{}", room("a", "timeout")),
            format!("{BASE}\n{}", room("a", "dryrun")),
            format!("{BASE}\n{}", room("a", "has space")),
            format!("{BASE}\n{}", room("a", "")),
        ] {
            assert!(toml::from_str::<Config>(&bad).unwrap().validate().is_err(), "{bad}");
        }
    }

    #[test]
    fn rejects_insecure_and_invalid() {
        let http = BASE.replace("https://matrix.example.org", "http://matrix.example.org");
        assert!(toml::from_str::<Config>(&http).unwrap().validate().is_err());
        let local = BASE.replace("https://matrix.example.org", "http://localhost:8008");
        toml::from_str::<Config>(&local).unwrap().validate().unwrap();
        let allowed = BASE.replace(
            "homeserver = \"https://matrix.example.org\"",
            "homeserver = \"http://synapse:8008\"\nallow_insecure_http = true",
        );
        let c = toml::from_str::<Config>(&allowed).unwrap();
        c.validate().unwrap();
        assert!(c.warnings().iter().any(|w| w.contains("plain http")), "{:?}", c.warnings());

        let phrase = format!("{BASE}\n[[room]]\nid = \"!a:example.org\"\nmode = \"phrase\"\n");
        assert!(toml::from_str::<Config>(&phrase).unwrap().validate().is_err());

        let short = format!("{BASE}\n[[room]]\nid = \"!a:example.org\"\ntimeout = \"1s\"\n");
        assert!(toml::from_str::<Config>(&short).unwrap().validate().is_err());

        let dup = format!("{BASE}\n[[room]]\nid = \"!a:example.org\"\n[[room]]\nid = \"!a:example.org\"\n");
        assert!(toml::from_str::<Config>(&dup).unwrap().validate().is_err());
    }

    #[test]
    fn templates_bound_user_uses() {
        let pass = |n: usize| Policy { pass_template: Some("{user} ".repeat(n)), ..Policy::default() };
        assert!(pass(MAX_USER_USES).validate().is_ok());
        let err = pass(MAX_USER_USES + 1).validate().unwrap_err();
        assert!(err.contains("pass_template"), "{err}");
        let notice = |n: usize| Policy { notice_template: Some("{user} ".repeat(n)), ..Policy::default() };
        assert!(notice(MAX_USER_USES).validate().is_ok());
        let err = notice(MAX_USER_USES + 1).validate().unwrap_err();
        assert!(err.contains("notice_template"), "{err}");
    }

    #[test]
    fn nick_is_bounded_and_layered() {
        let with = |n: &str| Policy { nick: Some(n.to_owned()), ..Policy::default() };
        assert!(with(&"a".repeat(MAX_NICK_LEN)).validate().is_ok());
        assert!(with(&"a".repeat(MAX_NICK_LEN + 1)).validate().unwrap_err().contains("nick"));
        assert!(with("two\nlines").validate().is_err());
        assert!(Policy::default().validate().is_ok(), "no nick is valid");

        let text = format!("{BASE}\n[defaults]\nnick = \"Hallpass\"\n\n[[room]]\nid = \"!a:example.org\"\n");
        let c: Config = toml::from_str(&text).unwrap();
        c.validate().unwrap();
        let id = &c.rooms[0].id;
        assert_eq!(c.policy_for(id, None).nick.as_deref(), Some("Hallpass"));
        let own = PolicyLayer { nick: Some("Lobby bot".into()), ..Default::default() };
        assert_eq!(c.policy_for(id, Some(&own)).nick.as_deref(), Some("Lobby bot"));
        // An empty value switches the nick off, like an empty template.
        let off = PolicyLayer { nick: Some(" ".into()), ..Default::default() };
        assert_eq!(c.policy_for(id, Some(&off)).nick, None);
    }

    #[test]
    fn daily_summary_is_a_utc_time_of_day() {
        let with =
            |v: &str| toml::from_str::<Config>(&BASE.replace("[bot]\n", &format!("[bot]\ndaily_summary = \"{v}\"\n")));
        for (v, ms) in [("09:00", 9 * 3_600_000), ("00:00", 0), ("23:59", 86_340_000), ("7:05", 25_500_000)] {
            let c = with(v).unwrap();
            c.validate().unwrap();
            assert_eq!(c.bot.daily_summary_ms(), Some(ms), "{v}");
        }
        for v in ["24:00", "12:60", "9", "09:00:00", "", "ab:cd", "-1:00", "09:5"] {
            let err = with(v).unwrap().validate().unwrap_err().to_string();
            assert!(err.contains("daily_summary"), "{v}: {err}");
        }
        assert_eq!(toml::from_str::<Config>(BASE).unwrap().bot.daily_summary_ms(), None);
    }

    #[test]
    fn bot_overrides_parse_and_apply() {
        let (o, bad) = BotOverrides::parse(Some("9:30"), Some("12"), Some("on"));
        assert!(bad.is_empty());
        let mut b = toml::from_str::<Config>(BASE).unwrap().bot;
        o.apply(&mut b);
        assert_eq!((b.daily_summary.as_deref(), b.max_pending_per_room, b.dry_run), (Some("9:30"), 12, true));
        let (o, _) = BotOverrides::parse(Some("off"), None, Some("off"));
        o.apply(&mut b);
        assert_eq!((b.daily_summary, b.max_pending_per_room, b.dry_run), (None, 12, false));
        let (o, bad) = BotOverrides::parse(Some("25:00"), Some("0"), Some("yes"));
        assert_eq!(o, BotOverrides::default());
        assert_eq!(bad, [META_DAILY_SUMMARY, META_MAX_PENDING, META_DRY_RUN]);
        assert_eq!(BotOverrides::parse(None, Some("1000001"), None).1, [META_MAX_PENDING]);
    }

    /// Stored names replace the file's; two rooms may swap names; a name that clashes or is
    /// no longer valid is dropped and the file's name returns if it is free.
    #[test]
    fn stored_room_names_replace_the_files() {
        let id = |s: &str| -> OwnedRoomId { s.try_into().unwrap() };
        let mut c = toml::from_str::<Config>(BASE).unwrap();
        for (r, n) in [("!a:x", "one"), ("!b:x", "two"), ("!c:x", "three")] {
            c.rooms.push(RoomConfig {
                id: id(r),
                name: Some(n.into()),
                policy: PolicyLayer::default(),
                from_command: false,
            });
        }
        let warnings = c.apply_room_names(
            vec![
                (id("!a:x"), Some("two".into())),
                (id("!b:x"), Some("one".into())),
                (id("!c:x"), None),
                (id("!gone:x"), Some("x".into())),
            ],
            &[],
        );
        assert!(warnings.is_empty(), "{warnings:?}");
        let names = |c: &Config| c.rooms.iter().map(|r| r.name.clone()).collect::<Vec<_>>();
        assert_eq!(names(&c), [Some("two".into()), Some("one".into()), None]);
        let mut c2 = toml::from_str::<Config>(BASE).unwrap();
        for (r, n) in [("!a:x", "one"), ("!b:x", "two"), ("!c:x", "three")] {
            c2.rooms.push(RoomConfig {
                id: id(r),
                name: Some(n.into()),
                policy: PolicyLayer::default(),
                from_command: false,
            });
        }
        // `two` is still the file's name of !b:x; `timeout` is a setting.
        let warnings =
            c2.apply_room_names(vec![(id("!a:x"), Some("two".into())), (id("!c:x"), Some("timeout".into()))], &[]);
        assert_eq!(warnings.len(), 2, "{warnings:?}");
        assert_eq!(names(&c2), [Some("one".into()), Some("two".into()), Some("three".into())]);
        // A name a watch-added room holds is not taken back; nor is the file's name.
        let warnings = c2.apply_room_names(vec![(id("!b:x"), Some("w".into()))], &["w".into(), "two".into()]);
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert_eq!(c2.room(&id("!b:x")).unwrap().name, None);
    }

    /// Rooms from `watch` come after the file's; the file wins a room, a name, and the
    /// control and log rooms.
    #[test]
    fn watched_rooms_join_the_config() {
        let text = format!(
            "{}\n[[room]]\nid = \"!a:example.org\"\nname = \"main\"\n",
            BASE.replace("[bot]\n", "[bot]\ncontrol_room = \"!c:example.org\"\n")
        );
        let mut c: Config = toml::from_str(&text).unwrap();
        let id = |s: &str| OwnedRoomId::try_from(s).unwrap();
        let warnings = c.add_watched(vec![
            (id("!a:example.org"), Some("other".into())),
            (id("!b:example.org"), Some("main".into())),
            (id("!c:example.org"), None),
            (id("!d:example.org"), Some("timeout".into())),
            (id("!e:example.org"), Some("e".into())),
        ]);
        let rooms: Vec<(&str, Option<&str>, bool)> =
            c.rooms.iter().map(|r| (r.id.as_str(), r.name.as_deref(), r.from_command)).collect();
        assert_eq!(
            rooms,
            [
                ("!a:example.org", Some("main"), false),
                ("!b:example.org", None, true),
                ("!d:example.org", None, true),
                ("!e:example.org", Some("e"), true),
            ]
        );
        assert_eq!(warnings.len(), 3, "{warnings:?}");
        assert_eq!(c.room_by_name("e").map(|r| r.id.as_str()), Some("!e:example.org"));
    }

    #[test]
    fn logging_level_must_be_a_valid_filter() {
        for ok in ["info", "debug", "warn,matrix_sdk=error"] {
            let text = format!("{BASE}\n[logging]\nlevel = \"{ok}\"\n");
            toml::from_str::<Config>(&text).unwrap().validate().unwrap();
        }
        for bad in ["matrix_sdk=loud", "info,=", "info[x"] {
            let text = format!("{BASE}\n[logging]\nlevel = \"{bad}\"\n");
            let err = toml::from_str::<Config>(&text).unwrap().validate().unwrap_err().to_string();
            assert!(err.contains("logging.level"), "{bad}: {err}");
        }
    }

    /// A room name that a newer build reserved is dropped with a warning; the bot still starts.
    #[test]
    fn a_reserved_room_name_in_the_file_is_dropped_not_fatal() {
        for word in ["short", "nick", "7d", "30"] {
            let text = format!("{BASE}\n[[room]]\nid = \"!a:example.org\"\nname = \"{word}\"\n");
            let c = Config::parse(&text).unwrap();
            assert_eq!(c.rooms[0].name, None);
            assert!(c.warnings().iter().any(|w| w.contains(&format!("`{word}`"))), "{:?}", c.warnings());
        }
        let bad = format!("{BASE}\n[[room]]\nid = \"!a:example.org\"\nname = \"Bad Name\"\n");
        assert!(Config::parse(&bad).is_err(), "other bad names still stop the bot");
    }

    #[test]
    fn warnings_are_returned_not_logged() {
        let c: Config = toml::from_str(BASE).unwrap();
        c.validate().unwrap();
        assert_eq!(c.warnings().len(), 1);
        let none = BASE.replace(r#"admins = ["@admin:example.org"]"#, "admins = []");
        let c: Config = toml::from_str(&none).unwrap();
        assert_eq!(c.warnings().len(), 2);
        let room = format!("{BASE}\n[[room]]\nid = \"!a:example.org\"\n");
        assert!(toml::from_str::<Config>(&room).unwrap().warnings().is_empty());
    }

    #[test]
    fn layer_round_trips_as_json() {
        let l = PolicyLayer { timeout: Some(Duration::from_secs(5400)), mode: Some(Mode::Count), ..Default::default() };
        let j = serde_json::to_string(&l).unwrap();
        assert_eq!(j, r#"{"mode":"count","timeout":"1h30m"}"#);
        assert_eq!(serde_json::from_str::<PolicyLayer>(&j).unwrap(), l);
    }

    #[test]
    fn allowlist_by_server() {
        let mut p = Policy::default();
        p.allow_servers.insert("example.org".try_into().unwrap());
        assert!(p.allowlisted(<&UserId>::try_from("@x:example.org").unwrap()));
        assert!(!p.allowlisted(<&UserId>::try_from("@x:example.net").unwrap()));
    }

    #[test]
    fn admin_room_only_and_control_room() {
        let text = r#"
[matrix]
homeserver = "https://matrix.example.org"
user_id = "@bot:example.org"

[bot]
control_room = "!admin:example.org"
log_room = "!admin:example.org"
admin_room_only = false
admins = ["@admin:example.org"]
"#;
        let c: Config = toml::from_str(text).unwrap();
        let admin = <&matrix_sdk::ruma::RoomId>::try_from("!admin:example.org").unwrap();
        assert!(!c.bot.admin_room_only);
        assert!(c.bot.has_control_room());
        assert!(c.bot.is_control_room(admin));
        assert!(c.bot.is_admin_room(admin));
    }

    #[test]
    fn removed_keys_are_rejected_by_name() {
        let bot_keys = [
            "admin_room = \"!a:example.org\"",
            "overflow_action = \"kick\"",
            "restart_grace = \"2m\"",
            "catchup_max_age = \"1h\"",
            "action_concurrency = 4",
            "challenge_batch_window = \"2s\"",
            "audit_flush_interval = \"5s\"",
            "stats_retention = \"30d\"",
        ];
        for line in bot_keys {
            let text = BASE.replace("[bot]\n", &format!("[bot]\n{line}\n"));
            let err = toml::from_str::<Config>(&text).unwrap_err().to_string();
            let key = line.split(' ').next().unwrap();
            assert!(err.contains(&format!("unknown field `{key}`")), "{key}: {err}");
        }
        for line in [
            "action = \"kick\"",
            "event_types = [\"m.room.message\"]",
            "count_undecryptable = true",
            "exempt_by_power = true",
        ] {
            let key = line.split(' ').next().unwrap();
            for table in ["[defaults]", "[[room]]\nid = \"!a:example.org\""] {
                let err = toml::from_str::<Config>(&format!("{BASE}\n{table}\n{line}\n")).unwrap_err().to_string();
                assert!(err.contains(&format!("unknown field `{key}`")), "{key}: {err}");
            }
        }
    }

    #[test]
    fn cross_room_pass_parsing_layering_and_bounds() {
        let rid = |s: &str| -> OwnedRoomId { s.try_into().unwrap() };
        assert_eq!(CrossRoomPass::parse("off"), Some(CrossRoomPass::Off));
        assert_eq!(CrossRoomPass::parse("all"), Some(CrossRoomPass::All));
        assert_eq!(CrossRoomPass::parse("allow"), Some(CrossRoomPass::Allow));
        assert_eq!(CrossRoomPass::parse("deny"), Some(CrossRoomPass::Deny));
        assert_eq!(CrossRoomPass::parse("invalid"), None);
        for v in [CrossRoomPass::Off, CrossRoomPass::All, CrossRoomPass::Allow, CrossRoomPass::Deny] {
            assert_eq!(CrossRoomPass::parse(v.as_str()), Some(v));
        }

        let text = format!(
            "{BASE}\n[defaults]\ncross_room_pass = \"all\"\ncross_room_pass_template = \"Welcome {{user}} from {{from_room}}\"\n\n[[room]]\nid = \"!target:example.org\"\ncross_room_pass = \"allow\"\ncross_room_rooms = [\"!a:example.org\"]\n"
        );
        let c: Config = toml::from_str(&text).unwrap();
        c.validate().unwrap();
        let p = c.policy_for(&rid("!target:example.org"), None);
        assert_eq!(p.cross_room_pass, CrossRoomPass::Allow);
        assert!(p.cross_room_rooms.contains(&rid("!a:example.org")));
        assert_eq!(p.cross_room_pass_template.as_deref(), Some("Welcome {user} from {from_room}"));

        let override_layer = PolicyLayer {
            cross_room_pass: Some(CrossRoomPass::Deny),
            cross_room_rooms: Some(vec![rid("!b:example.org")]),
            cross_room_pass_template: Some(" ".into()),
            ..Default::default()
        };
        let json = serde_json::to_string(&override_layer).unwrap();
        assert_eq!(serde_json::from_str::<PolicyLayer>(&json).unwrap(), override_layer);
        let overridden = c.policy_for(&rid("!target:example.org"), Some(&override_layer));
        assert_eq!(overridden.cross_room_pass, CrossRoomPass::Deny);
        assert_eq!(overridden.cross_room_pass_template, None);

        let target = rid("!target:example.org");
        let a = rid("!a:example.org");
        let b = rid("!b:example.org");
        assert!(!Policy::default().trusts_pass_from(&target, &a));
        let all = Policy { cross_room_pass: CrossRoomPass::All, ..Policy::default() };
        assert!(!all.trusts_pass_from(&target, &target));
        assert!(all.trusts_pass_from(&target, &a));
        assert!(p.trusts_pass_from(&target, &a));
        assert!(!p.trusts_pass_from(&target, &b));
        assert!(overridden.trusts_pass_from(&target, &a));
        assert!(!overridden.trusts_pass_from(&target, &b));

        let too_long = Policy { cross_room_pass_template: Some("x".repeat(MAX_TEMPLATE_LEN + 1)), ..Policy::default() };
        assert!(too_long.validate().unwrap_err().contains("cross_room_pass_template"));
        let too_many_users =
            Policy { cross_room_pass_template: Some("{user} ".repeat(MAX_USER_USES + 1)), ..Policy::default() };
        assert!(too_many_users.validate().unwrap_err().contains("cross_room_pass_template"));
        let too_many_rooms =
            Policy { cross_room_pass_template: Some("{from_room} ".repeat(MAX_USER_USES + 1)), ..Policy::default() };
        let err = too_many_rooms.validate().unwrap_err();
        assert!(err.contains("cross_room_pass_template") && err.contains("{from_room}"), "{err}");

        let many: HashSet<OwnedRoomId> = (0..=MAX_ALLOW_ENTRIES).map(|i| rid(&format!("!r{i}:example.org"))).collect();
        let too_many_list = Policy { cross_room_rooms: many, ..Policy::default() };
        assert!(too_many_list.validate().unwrap_err().contains("cross_room_rooms"));
    }

    #[test]
    fn cross_room_warnings_flag_footguns() {
        let text = format!(
            "{BASE}\n\
             [[room]]\nid = \"!a:example.org\"\nname = \"a\"\ncross_room_pass = \"allow\"\n\n\
             [[room]]\nid = \"!b:example.org\"\nname = \"b\"\ncross_room_pass = \"off\"\ncross_room_pass_template = \"hi {{user}}\"\n\n\
             [[room]]\nid = \"!c:example.org\"\nname = \"c\"\ncross_room_pass = \"allow\"\ncross_room_rooms = [\"!c:example.org\", \"!missing:example.org\"]\n"
        );
        let c: Config = toml::from_str(&text).unwrap();
        c.validate().unwrap();
        let w = c.warnings();
        assert!(w.iter().any(|s| s.contains("room a:") && s.contains("empty")), "{w:?}");
        assert!(w.iter().any(|s| s.contains("room b:") && s.contains("off")), "{w:?}");
        assert!(!w.iter().any(|s| s.contains("lists !c:example.org")), "a list shared by all rooms is fine: {w:?}");
        assert!(w.iter().any(|s| s.contains("room c:") && s.contains("!missing:example.org")), "{w:?}");
    }
}
