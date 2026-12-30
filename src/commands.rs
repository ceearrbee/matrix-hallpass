// SPDX-License-Identifier: AGPL-3.0-or-later
//! Command parsing and the runtime setting editor. Execution lives in the engine.

use std::time::Duration;

use matrix_sdk::ruma::{OwnedRoomAliasId, OwnedRoomId, OwnedServerName, OwnedUserId};

use crate::config::{Mode, PolicyLayer};
use crate::duration;

pub const MAX_COMMAND_LEN: usize = 2048;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RoomRef {
    Id(OwnedRoomId),
    Alias(OwnedRoomAliasId),
    /// A `name` from the room's `[[room]]` table, lower case.
    Name(String),
}

pub fn parse_room_ref(s: &str) -> Result<RoomRef, String> {
    let s = s.trim();
    if s.starts_with('#') {
        OwnedRoomAliasId::try_from(s).map(RoomRef::Alias).map_err(|_| "bad room alias".into())
    } else {
        OwnedRoomId::try_from(s)
            .map(RoomRef::Id)
            .map_err(|_| "expected a room ID (!abc:example.org) or alias (#room:example.org)".into())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Cmd {
    Help,
    Status,
    Stats {
        all: bool,
    },
    Report {
        all: bool,
        days: Option<u32>,
    },
    Pending,
    Pass(OwnedUserId),
    Kick(OwnedUserId),
    Ban {
        user: OwnedUserId,
    },
    Exempt(OwnedUserId),
    Unexempt(OwnedUserId),
    Exemptions,
    Forget(OwnedUserId),
    /// Keys and values, applied together (`mode count 3` sets two).
    Set(Vec<(String, String)>),
    /// Show one setting (`timeout` with no value).
    Get(String),
    /// Show a text setting filled in with sample values: the setting's key.
    Preview(String),
    Unset(String),
    /// Make newcomers unable to post until they pass (mode `react`), or undo it.
    Mute(bool),
    Reset,
    /// `bot`: the bot settings and defaults (admins) instead of a room's settings.
    Config {
        bot: bool,
    },
    /// `rooms [room] [short]`: one block per watched room, or one line with `short`.
    RoomList {
        short: bool,
    },
    /// Turn checks on; with a time, off again after it.
    Enable(Option<Duration>),
    /// Turn checks off; with a time, on again after it.
    Disable(Option<Duration>),
    /// Watch a room (an ID or alias), with an optional short name.
    Watch {
        room: RoomRef,
        name: Option<String>,
    },
    /// Stop watching a room added with `watch`.
    Unwatch(RoomRef),
    /// Give a watched room a command name, or none.
    Rename {
        room: RoomRef,
        name: Option<String>,
    },
    /// `[bot] daily_summary`: `Some` is `HH:MM`, `None` is off.
    Summary(Change<Option<String>>),
    /// Post the last 24 hours' summary now.
    SummaryNow,
    /// `[bot] max_pending_per_room`.
    MaxPending(Change<usize>),
    /// `[bot] dry_run`, for every room.
    DryRunAll(Change<bool>),
    Version,
}

/// What a command does to a bot setting stored over the config file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Change<T> {
    Show,
    Set(T),
    /// Drop the stored value: the config file's applies again.
    Default,
}

impl<T> Change<T> {
    pub fn map<U>(self, f: impl FnOnce(T) -> U) -> Change<U> {
        match self {
            Change::Show => Change::Show,
            Change::Set(v) => Change::Set(f(v)),
            Change::Default => Change::Default,
        }
    }
}

/// `matrix-hallpass <version> (<revision>, built <time>, <target>, <rustc>)`, from `build.rs`.
pub fn version_line() -> String {
    format!(
        "matrix-hallpass {} ({}, built {}, {}, {})",
        env!("CARGO_PKG_VERSION"),
        env!("HALLPASS_BUILD_REVISION"),
        env!("HALLPASS_BUILD_TIME"),
        env!("HALLPASS_BUILD_TARGET"),
        env!("HALLPASS_BUILD_RUSTC"),
    )
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Parsed {
    pub cmd: Cmd,
    pub room: Option<RoomRef>,
}

/// The `help` reply, with the configured prefix and room names in the examples. The
/// last line names the source, which AGPL-3.0 section 13 asks a network service to offer
/// its users; a fork that changes `repository` in `Cargo.toml` points at its own source.
pub fn help(prefix: &str, rooms: &[String]) -> String {
    let p = prefix;
    let room_note = if rooms.is_empty() {
        "In the control room, put the room ID after the command when more than one room is watched:\n  \
         {p} pending !abc:example.org"
            .replace("{p}", p)
    } else {
        format!(
            "In the control room, name the room after the command when more than one room is watched \
             (rooms: {}):\n  {p} pending {}",
            rooms.join(", "),
            rooms[0]
        )
    };
    format!(
        "\
Room settings (dry run, check type, timeout, messages):
  {p} dryrun on|off               only log, never kick (start here)
  {p} mode any|count|phrase|code|react
                                  the check: any message, N messages, a phrase, a code, an emoji reaction
  {p} mode count 3                mode with its value
  {p} mode phrase \"I agree\"
  {p} mode react rocket           the same emoji for everyone (unset emoji: random)
  {p} timeout 15m                 time to pass (30s, 15m, 2h, 1d)
  {p} welcome on|off              post the join message
  {p} message \"{{user}}: hi! say something within {{time}}\"
                                  join message; also {{code}} {{emoji}} {{phrase}} {{count}}
  {p} nick \"Name\"                 the bot's display name in the room (unset nick: profile name)
  {p} kickmsg \"Text\"              kick reason shown to the user
  {p} banmsg \"Text\"               ban reason
  {p} fullmsg \"Text\"              kick reason while the room is full (raid)
  {p} groupmsg \"Text\"             message for many joiners at once; {{time}} {{count}} {{phrase}}
  {p} passmsg \"Welcome, {{user}}!\"  message after someone answers (empty: off)
  {p} crosspass off|all|allow|deny  trust passes from other watched rooms
  {p} crossrooms +room / -room    whitelist/blacklist rooms for crosspass allow|deny
  {p} crossmsg \"Welcome, {{user}}!\"  greeting for cross-room passes ({{from_room}} optional)
  {p} unset message               back to the config file (or built-in) text
  {p} timeout                     show a setting's current value
  {p} config                      show all settings of the room
  {p} set <setting> <value> / unset <setting> / reset   any setting; reset clears all changes
  {p} enable / disable            turn checks on or off
  {p} disable 6h                  off for 6 hours, then on again (enable 6h: the reverse)

People:
  {p} pending [room]              who has not passed yet
  {p} pass [room] @user:server     let someone in now
  {p} kick [room] @user:server / ban [room] @user:server
  {p} exempt [room] @user:server / unexempt [room] @user:server / exemptions [room]
  {p} forget [room] @user:server  check them again on their next join

Overview:
  {p} status [room] / stats [room|all] / config [room|bot]
  {p} report [room|all] [days]    HTML stats report over time (default 30d, max 365d)
  {p} rooms [room] [short]        watched rooms: name, link, settings, powers, pending (bot admins)
  {p} preview [room] [message|groupmsg|passmsg|crossmsg|kickmsg|fullmsg|banmsg]   a text as it would be posted
  {p} version                     version and build

Rooms (bot admins):
  {p} watch <#room:server|!id:server> [name]   watch a room; the bot joins it
  {p} unwatch <room>              stop watching a room added with watch
  {p} rename <room> <newname|off> set or clear a room's command name
  {p} mute [room] on|off          newcomers cannot post until they react to their notice (sets mode react)

Bot settings (bot admins; stored, they override the config file):
  {p} summary [HH:MM|off|default] daily summary time (UTC) in the log room
  {p} summary now                 post the last 24 hours' summary now
  {p} maxpending [N|default]      most pending joiners per room
  {p} dryrun all [on|off|default] dry run in every room

{room_note}
Allowlists: `{p} set allow_users +@u:s` / `-@u:s` adds or removes without replacing the list (same for `allow_servers` and `cross_room_rooms`). The first one copies the file's list; `{p} unset allow_users` follows the file again.
Setting names: {keys}

matrix-hallpass {ver} ({rev}; AGPL-3.0-or-later). Source: {src}",
        keys = KEYS.join(", "),
        ver = env!("CARGO_PKG_VERSION"),
        rev = env!("HALLPASS_BUILD_REVISION"),
        src = env!("CARGO_PKG_REPOSITORY"),
    )
}

/// Words a short command can use for a setting.
const ALIASES: &[(&str, &str)] = &[
    ("dryrun", "dry_run"),
    ("dry-run", "dry_run"),
    ("welcome", "notify"),
    ("message", "notice_template"),
    ("kickmsg", "kick_reason"),
    ("groupmsg", "group_notice_template"),
    ("passmsg", "pass_template"),
    ("crosspass", "cross_room_pass"),
    ("crossrooms", "cross_room_rooms"),
    ("crossmsg", "cross_room_pass_template"),
    ("fullmsg", "overflow_reason"),
    ("banmsg", "ban_reason"),
    ("attempts", "max_attempts"),
];

/// Command words, so a room name cannot shadow one.
const VERBS: &[&str] = &[
    "help",
    "status",
    "stats",
    "report",
    "pending",
    "pass",
    "kick",
    "ban",
    "exempt",
    "unexempt",
    "exemptions",
    "forget",
    "enable",
    "disable",
    "mute",
    "reset",
    "config",
    "rooms",
    "short",
    "set",
    "unset",
    "all",
    "bot",
    "preview",
    "watch",
    "unwatch",
    "rename",
    "summary",
    "maxpending",
    "version",
    // `rename ROOM off` clears a name.
    "off",
];

/// Setting values that cannot be used as room names so `cmd value` is never parsed as `cmd room`.
const KEYWORDS: &[&str] = &["on", "any", "code", "react", "now", "default", "true", "false", "yes", "no", "1", "0"];

/// Settings `preview` can show: the texts the bot posts or gives as a reason.
const PREVIEWABLE: &[&str] = &[
    "notice_template",
    "group_notice_template",
    "pass_template",
    "cross_room_pass_template",
    "kick_reason",
    "overflow_reason",
    "ban_reason",
];

/// The short word for a setting (`message` for `notice_template`), else the key.
pub fn short_name(key: &str) -> &str {
    ALIASES.iter().find(|(a, k)| *k == key && !a.contains(['-', '_'])).map_or(key, |(a, _)| a)
}

/// The setting a word names: a key or one of its aliases.
pub fn setting_key(word: &str) -> Option<&'static str> {
    let w = word.to_ascii_lowercase();
    KEYS.iter().copied().find(|k| *k == w).or_else(|| ALIASES.iter().find(|(a, _)| *a == w).map(|(_, k)| *k))
}

/// Whether `word` is a command, setting, alias or keyword, or reads as a number or a time
/// like `7d` (`report 7d`, `enable 1h` take those as arguments); room names may not be.
pub fn is_reserved_word(word: &str) -> bool {
    let w = word.to_ascii_lowercase();
    VERBS.contains(&w.as_str())
        || KEYWORDS.contains(&w.as_str())
        || setting_key(&w).is_some()
        || w.parse::<u64>().is_ok()
        || crate::duration::parse(&w).is_ok()
}

/// `mode count 3`, `mode phrase TEXT` and `mode react EMOJI` set the mode and its value together.
/// `cross_room_pass allow|deny ROOMS` sets the scope and its room list together.
fn set_pairs(key: &str, value: &str) -> Vec<(String, String)> {
    if key == "mode"
        && let Some((m, rest)) = value.split_once(' ')
        && matches!(m.to_ascii_lowercase().as_str(), "count" | "phrase" | "react")
        && !rest.trim().is_empty()
    {
        let m = m.to_ascii_lowercase();
        let value_key = if m == "react" { "emoji".to_owned() } else { m.clone() };
        return vec![("mode".into(), m), (value_key, rest.trim().to_owned())];
    }
    if key == "cross_room_pass"
        && let Some((m, rest)) = value.split_once(' ')
        && matches!(m.to_ascii_lowercase().as_str(), "allow" | "deny")
        && !rest.trim().is_empty()
    {
        let m = m.to_ascii_lowercase();
        return vec![("cross_room_pass".into(), m), ("cross_room_rooms".into(), rest.trim().to_owned())];
    }
    vec![(key.to_owned(), value.to_owned())]
}

/// Split on whitespace; `"double quotes"` and `“curly quotes”` group, `\"` escapes inside quotes.
/// A quote ends with its own closing mark; any other quote mark inside is text, except that a
/// mismatched pair (`“text“`, `"text”`) ends on its last mark in the input.
/// A curly mark opens a quote at the start of a word, so `Read “the rules”` loses its marks.
/// `”text”` (Swedish, Finnish) groups too.
fn tokenize(s: &str) -> Result<Vec<String>, String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut closing: Option<char> = None;
    let mut have = false;
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        match c {
            c if closing == Some(c) => closing = None,
            c if closing.is_some_and(|e| c == if e == '"' { '\u{201d}' } else { '\u{201c}' })
                && chars.as_str().trim().is_empty() =>
            {
                closing = None;
            }
            '"' if closing.is_none() => {
                closing = Some('"');
                have = true;
            }
            '\u{201c}' | '\u{201d}' if closing.is_none() && !have => {
                closing = Some('\u{201d}');
                have = true;
            }
            '\\' if closing.is_some() => match chars.next() {
                Some(n) => cur.push(n),
                None => return Err("dangling backslash".into()),
            },
            c if c.is_whitespace() && closing.is_none() => {
                if have {
                    out.push(std::mem::take(&mut cur));
                    have = false;
                }
            }
            c => {
                cur.push(c);
                have = true;
            }
        }
    }
    if closing.is_some() {
        return Err("unclosed quote".into());
    }
    if have {
        out.push(cur);
    }
    Ok(out)
}

/// `None` when the body is not addressed to the bot. `Some(Err)` is a usage error
/// for an authorised sender. `rooms` holds the configured room names.
#[cfg(test)]
pub fn parse(body: &str, prefix: &str, rooms: &[String]) -> Option<Result<Parsed, String>> {
    parse_in(body, prefix, rooms, false)
}

/// Like [`parse`], but `in_watched` tells the parser the command was sent inside a watched
/// room (not the control room), where `crossrooms` values may be room names or IDs.
pub fn parse_in(body: &str, prefix: &str, rooms: &[String], in_watched: bool) -> Option<Result<Parsed, String>> {
    let rest = body.strip_prefix(prefix)?;
    if !(rest.is_empty() || rest.starts_with(char::is_whitespace)) {
        return None;
    }
    Some(parse_rest(rest, prefix, rooms, in_watched))
}

fn parse_rest(rest: &str, prefix: &str, rooms: &[String], in_watched: bool) -> Result<Parsed, String> {
    if rest.len() > MAX_COMMAND_LEN {
        return Err("command too long".into());
    }
    let tokens = tokenize(rest)?;
    let arg_count = tokens.len().saturating_sub(1);
    let mut it = tokens.into_iter().peekable();
    let verb = it.next().unwrap_or_else(|| "help".to_owned()).to_ascii_lowercase();
    // `watch`, `unwatch` and `rename` take a room as an argument, not a target; the bot
    // settings and `version` take none.
    let room = match it.peek() {
        _ if matches!(verb.as_str(), "watch" | "unwatch" | "rename" | "summary" | "maxpending" | "version") => None,
        _ if in_watched && setting_key(&verb) == Some("cross_room_rooms") => None,
        // `dryrun all`: the global setting. `all` cannot be a room name.
        Some(t) if setting_key(&verb) == Some("dry_run") && t.eq_ignore_ascii_case("all") => None,
        Some(t) if verb == "report" && arg_count == 1 && parse_report_days(t, true).is_ok() => None,
        Some(t) if t.starts_with('!') || t.starts_with('#') => Some(parse_room_ref(&it.next().unwrap_or_default())?),
        Some(t) if rooms.iter().any(|r| r.eq_ignore_ascii_case(t)) => {
            Some(RoomRef::Name(it.next().unwrap_or_default().to_ascii_lowercase()))
        }
        _ => None,
    };
    let args: Vec<String> = it.collect();
    let user = |args: &[String]| -> Result<OwnedUserId, String> {
        match args {
            [u] => OwnedUserId::try_from(u.as_str()).map_err(|_| format!("`{u}` is not a user ID (@name:server)")),
            _ => Err(format!("usage: {prefix} {verb} [room] <@user:server>")),
        }
    };
    let key_of = |k: &str| -> Result<String, String> {
        setting_key(k).map(str::to_owned).ok_or_else(|| format!("unknown setting `{k}`; settings: {}", KEYS.join(", ")))
    };
    let none = |args: &[String]| if args.is_empty() { Ok(()) } else { Err(format!("`{verb}` takes no arguments")) };
    let cmd = match verb.as_str() {
        "help" => Cmd::Help,
        "status" => none(&args).map(|()| Cmd::Status)?,
        "stats" => match args.as_slice() {
            [] => Cmd::Stats { all: false },
            [a] if a.eq_ignore_ascii_case("all") && room.is_none() => Cmd::Stats { all: true },
            _ => return Err(format!("usage: {prefix} stats [room|all]")),
        },
        "report" => match args.as_slice() {
            [] => Cmd::Report { all: false, days: None },
            [a] if a.eq_ignore_ascii_case("all") && room.is_none() => Cmd::Report { all: true, days: None },
            [a, d] if a.eq_ignore_ascii_case("all") && room.is_none() => {
                Cmd::Report { all: true, days: Some(parse_report_days(d, true)?) }
            }
            [d] => Cmd::Report { all: false, days: Some(parse_report_days(d, room.is_some())?) },
            _ => return Err(format!("usage: {prefix} report [room|all] [1d..{}d]", crate::config::MAX_REPORT_DAYS)),
        },
        "pending" => none(&args).map(|()| Cmd::Pending)?,
        "pass" => Cmd::Pass(user(&args)?),
        "kick" => Cmd::Kick(user(&args)?),
        "ban" => Cmd::Ban { user: user(&args)? },
        "exempt" => Cmd::Exempt(user(&args)?),
        "unexempt" => Cmd::Unexempt(user(&args)?),
        "exemptions" => none(&args).map(|()| Cmd::Exemptions)?,
        "forget" => Cmd::Forget(user(&args)?),
        "enable" | "disable" => {
            let d = match args.as_slice() {
                [] => None,
                [d] => Some(toggle_duration(d)?),
                _ => return Err(format!("usage: {prefix} {verb} [room] [time, e.g. 6h]")),
            };
            if verb == "enable" { Cmd::Enable(d) } else { Cmd::Disable(d) }
        }
        "mute" => match args.as_slice() {
            [v] => Cmd::Mute(parse_bool(v)?),
            _ => return Err(format!("usage: {prefix} mute [room] on|off")),
        },
        "reset" => none(&args).map(|()| Cmd::Reset)?,
        "config" => match args.as_slice() {
            [] => Cmd::Config { bot: false },
            [a] if a.eq_ignore_ascii_case("bot") && room.is_none() => Cmd::Config { bot: true },
            _ => return Err(format!("usage: {prefix} config [room|bot]")),
        },
        "rooms" => match args.as_slice() {
            [] => Cmd::RoomList { short: false },
            [a] if a.eq_ignore_ascii_case("short") => Cmd::RoomList { short: true },
            _ => return Err(format!("usage: {prefix} rooms [room] [short]")),
        },
        "watch" => {
            let usage = || format!("usage: {prefix} watch <#room:server|!id:server> [name]");
            let (r, name) = match args.as_slice() {
                [r] => (r, None),
                [r, n] => {
                    let n = n.to_ascii_lowercase();
                    crate::config::check_room_name(&n)?;
                    (r, Some(n))
                }
                _ => return Err(usage()),
            };
            if !(r.starts_with('!') || r.starts_with('#')) {
                return Err(usage());
            }
            Cmd::Watch { room: parse_room_ref(r)?, name }
        }
        "unwatch" => match args.as_slice() {
            [r] if r.starts_with('!') || r.starts_with('#') => Cmd::Unwatch(parse_room_ref(r)?),
            [r] if rooms.iter().any(|n| n.eq_ignore_ascii_case(r)) => {
                Cmd::Unwatch(RoomRef::Name(r.to_ascii_lowercase()))
            }
            _ => return Err(format!("usage: {prefix} unwatch <name|#room:server|!id:server>")),
        },
        "rename" => {
            let usage = || format!("usage: {prefix} rename <room> <newname|off>");
            let [r, n] = args.as_slice() else { return Err(usage()) };
            let room = if r.starts_with('!') || r.starts_with('#') {
                parse_room_ref(r)?
            } else if rooms.iter().any(|n| n.eq_ignore_ascii_case(r)) {
                RoomRef::Name(r.to_ascii_lowercase())
            } else {
                return Err(usage());
            };
            let name = if n.eq_ignore_ascii_case("off") {
                None
            } else {
                let n = n.to_ascii_lowercase();
                crate::config::check_room_name(&n)?;
                Some(n)
            };
            Cmd::Rename { room, name }
        }
        "summary" => match args.as_slice() {
            [] => Cmd::Summary(Change::Show),
            [a] if a.eq_ignore_ascii_case("now") => Cmd::SummaryNow,
            [a] if a.eq_ignore_ascii_case("off") => Cmd::Summary(Change::Set(None)),
            [a] if a.eq_ignore_ascii_case("default") => Cmd::Summary(Change::Default),
            [a] if crate::config::parse_time_of_day(a).is_some() => Cmd::Summary(Change::Set(Some(a.clone()))),
            _ => return Err(format!("usage: {prefix} summary [HH:MM|off|default|now] (UTC, e.g. 09:00)")),
        },
        "maxpending" => {
            let max = crate::config::MAX_PENDING_PER_ROOM;
            match args.as_slice() {
                [] => Cmd::MaxPending(Change::Show),
                [a] if a.eq_ignore_ascii_case("default") => Cmd::MaxPending(Change::Default),
                [a] => match a.parse::<usize>() {
                    Ok(n) if (1..=max).contains(&n) => Cmd::MaxPending(Change::Set(n)),
                    _ => return Err(format!("maxpending must be between 1 and {max}")),
                },
                _ => return Err(format!("usage: {prefix} maxpending [N|default]")),
            }
        }
        "version" => none(&args).map(|()| Cmd::Version)?,
        v if setting_key(v) == Some("dry_run") && args.first().is_some_and(|a| a.eq_ignore_ascii_case("all")) => {
            if room.is_some() {
                return Err(format!("usage: {prefix} dryrun all [on|off|default]"));
            }
            match &args[1..] {
                [] => Cmd::DryRunAll(Change::Show),
                [a] if a.eq_ignore_ascii_case("default") => Cmd::DryRunAll(Change::Default),
                [a] => Cmd::DryRunAll(Change::Set(parse_bool(a)?)),
                _ => return Err(format!("usage: {prefix} dryrun all [on|off|default]")),
            }
        }
        "preview" => {
            let usage =
                || format!("usage: {prefix} preview [room] [message|groupmsg|passmsg|crossmsg|kickmsg|fullmsg|banmsg]");
            match args.as_slice() {
                [] => Cmd::Preview("notice_template".into()),
                [w] => match setting_key(w).filter(|k| PREVIEWABLE.contains(k)) {
                    Some(k) => Cmd::Preview(k.to_owned()),
                    None => return Err(usage()),
                },
                _ => return Err(usage()),
            }
        }
        "set" => match args.as_slice() {
            [k, rest @ ..] if !rest.is_empty() => Cmd::Set(set_pairs(&key_of(k)?, &rest.join(" "))),
            _ => return Err(format!("usage: {prefix} set [room] <setting> <value>, e.g. `{prefix} set timeout 15m`")),
        },
        "unset" => match args.as_slice() {
            [k] => Cmd::Unset(key_of(k)?),
            _ => return Err(format!("usage: {prefix} unset [room] <setting>")),
        },
        v => match setting_key(v) {
            Some(k) if args.is_empty() => Cmd::Get(k.to_owned()),
            Some(k) => Cmd::Set(set_pairs(k, &args.join(" "))),
            None => return Err(format!("unknown command `{verb}`; `{prefix} help` lists the commands")),
        },
    };
    Ok(Parsed { cmd, room })
}

macro_rules! key_names {
    ($($f:ident),*) => { &[$(stringify!($f)),*] };
}
pub const KEYS: &[&str] = crate::config::policy_keys!(key_names);

pub fn parse_bool(v: &str) -> Result<bool, String> {
    match v.trim().to_ascii_lowercase().as_str() {
        "on" | "true" | "yes" | "1" => Ok(true),
        "off" | "false" | "no" | "0" => Ok(false),
        _ => Err(format!("`{v}` is not on/off")),
    }
}

fn number<T: std::str::FromStr>(v: &str) -> Result<T, String> {
    v.parse().map_err(|_| format!("`{v}` is not a number"))
}

/// The time of a timed `enable`/`disable`: 1 minute to `MAX_TOGGLE_FOR`.
fn toggle_duration(v: &str) -> Result<Duration, String> {
    let d = parse_duration(v)?;
    let max = crate::config::MAX_TOGGLE_FOR;
    if d < Duration::from_secs(60) || d > max {
        return Err(format!("the time must be between 1m and {}", duration::Human(max)));
    }
    Ok(d)
}

/// Number of days for `report`, accepted as `30d` or `30` within `1..=MAX_REPORT_DAYS`.
fn parse_report_days(v: &str, has_room: bool) -> Result<u32, String> {
    let digits = v.strip_suffix(['d', 'D']).unwrap_or(v);
    let invalid = || {
        if has_room {
            format!("`{v}` is not a valid report window (1d..{}d)", crate::config::MAX_REPORT_DAYS)
        } else {
            format!("`{v}` is not a watched room or report window (1d..{}d)", crate::config::MAX_REPORT_DAYS)
        }
    };
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid());
    }
    let n: u32 = digits.parse().map_err(|_| invalid())?;
    if n == 0 || n > crate::config::MAX_REPORT_DAYS {
        return Err(format!("report window must be between 1d and {}d", crate::config::MAX_REPORT_DAYS));
    }
    Ok(n)
}

fn parse_duration(v: &str) -> Result<Duration, String> {
    duration::parse(v).map_err(|e| e.to_string())
}

pub fn split_list(v: &str) -> Vec<String> {
    v.split([',', ' ']).map(str::trim).filter(|s| !s.is_empty()).map(str::to_owned).collect()
}

/// True when `value` is a non-empty list of `+item` / `-item` tokens for `allow_users` / `allow_servers`.
pub fn is_incremental_list(value: &str) -> bool {
    let items = split_list(value);
    !items.is_empty() && items.iter().all(|s| s.starts_with('+') || s.starts_with('-'))
}

/// Apply `+item` / `-item` edits to one list; `None` starts from `base`.
fn edit_list<T: PartialEq>(
    slot: &mut Option<Vec<T>>,
    base: impl IntoIterator<Item = T>,
    items: &[String],
    parse: impl Fn(&str) -> Result<T, String>,
) -> Result<(), String> {
    let mut list: Vec<T> = match slot.take() {
        Some(existing) => existing,
        None => base.into_iter().collect(),
    };
    for item in items {
        let (add, raw) = match item.chars().next() {
            Some('+') => (true, &item[1..]),
            Some('-') => (false, &item[1..]),
            _ => return Err(format!("expected + or - before `{item}`")),
        };
        let parsed = parse(raw)?;
        if add {
            if !list.contains(&parsed) {
                list.push(parsed);
            }
        } else {
            list.retain(|x| x != &parsed);
        }
    }
    *slot = Some(list);
    Ok(())
}

/// Apply `+item` / `-item` edits to a list setting. The first edit copies from `layer`
/// or `base` so existing entries are preserved.
pub fn apply_incremental_list(
    layer: &mut PolicyLayer,
    base: &crate::config::Policy,
    key: &str,
    value: &str,
) -> Result<(), String> {
    let items = split_list(value);
    match key {
        "allow_users" => edit_list(&mut layer.allow_users, base.allow_users.iter().cloned(), &items, |raw| {
            OwnedUserId::try_from(raw).map_err(|_| format!("`{raw}` is not a user ID"))
        }),
        "allow_servers" => edit_list(&mut layer.allow_servers, base.allow_servers.iter().cloned(), &items, |raw| {
            OwnedServerName::try_from(raw).map_err(|_| format!("`{raw}` is not a server name"))
        }),
        "cross_room_rooms" => {
            edit_list(&mut layer.cross_room_rooms, base.cross_room_rooms.iter().cloned(), &items, |raw| {
                OwnedRoomId::try_from(raw)
                    .map_err(|_| format!("`{raw}` is not a room ID or the name of a watched room"))
            })
        }
        _ => Err(format!("`{key}` does not support + / - incremental edits")),
    }
}

/// Set one key on a layer. The caller validates the merged policy afterwards.
pub fn set(layer: &mut PolicyLayer, key: &str, value: &str) -> Result<(), String> {
    let v = value.trim();
    match key {
        "enabled" => layer.enabled = Some(parse_bool(v)?),
        "mode" => {
            layer.mode = Some(Mode::parse(&v.to_ascii_lowercase()).ok_or("mode is any, count, phrase, code or react")?);
        }
        "timeout" => layer.timeout = Some(parse_duration(v)?),
        "count" => layer.count = Some(number(v)?),
        "phrase" => layer.phrase = Some(v.to_owned()),
        "emoji" => layer.emoji = Some(crate::text::emoji_name(v).unwrap_or(v).to_owned()),
        "max_attempts" => layer.max_attempts = Some(number(v)?),
        "notify" => layer.notify = Some(parse_bool(v)?),
        "notice_template" => layer.notice_template = Some(v.to_owned()),
        "group_notice_template" => layer.group_notice_template = Some(v.to_owned()),
        "pass_template" => layer.pass_template = Some(v.to_owned()),
        "overflow_reason" => layer.overflow_reason = Some(v.to_owned()),
        "redact_replies" => layer.redact_replies = Some(parse_bool(v)?),
        "redact_challenge" => layer.redact_challenge = Some(parse_bool(v)?),
        "redact_on_removal" => layer.redact_on_removal = Some(parse_bool(v)?),
        "kick_reason" => {
            if v.is_empty() {
                return Err("kick_reason cannot be empty; use `unset kick_reason` to reset".to_owned());
            }
            layer.kick_reason = Some(v.to_owned());
        }
        "nick" => layer.nick = Some(v.to_owned()),
        "ban_after" => layer.ban_after = Some(number(v)?),
        "ban_window" => layer.ban_window = Some(parse_duration(v)?),
        "ban_reason" => {
            if v.is_empty() {
                return Err("ban_reason cannot be empty; use `unset ban_reason` to reset".to_owned());
            }
            layer.ban_reason = Some(v.to_owned());
        }
        "exempt_power_above" => layer.exempt_power_above = Some(number(v)?),
        "remember_passed" => layer.remember_passed = Some(parse_bool(v)?),
        "cross_room_pass" => {
            layer.cross_room_pass = Some(
                crate::config::CrossRoomPass::parse(&v.to_ascii_lowercase())
                    .ok_or("cross_room_pass is off, all, allow or deny")?,
            );
        }
        "cross_room_rooms" => {
            layer.cross_room_rooms = Some(
                split_list(v)
                    .into_iter()
                    .map(|r| {
                        OwnedRoomId::try_from(r.as_str())
                            .map_err(|_| format!("`{r}` is not a room ID or the name of a watched room"))
                    })
                    .collect::<Result<_, _>>()?,
            );
        }
        "cross_room_pass_template" => layer.cross_room_pass_template = Some(v.to_owned()),
        "exempt_invited" => layer.exempt_invited = Some(parse_bool(v)?),
        "allow_users" => {
            layer.allow_users = Some(
                split_list(v)
                    .into_iter()
                    .map(|u| OwnedUserId::try_from(u.as_str()).map_err(|_| format!("`{u}` is not a user ID")))
                    .collect::<Result<_, _>>()?,
            );
        }
        "allow_servers" => {
            layer.allow_servers = Some(
                split_list(v)
                    .into_iter()
                    .map(|s| OwnedServerName::try_from(s.as_str()).map_err(|_| format!("`{s}` is not a server name")))
                    .collect::<Result<_, _>>()?,
            );
        }
        "dry_run" => layer.dry_run = Some(parse_bool(v)?),
        _ => return Err(format!("unknown setting `{key}`; settings: {}", KEYS.join(", "))),
    }
    Ok(())
}

pub fn unset(layer: &mut PolicyLayer, key: &str) -> Result<(), String> {
    macro_rules! clear {
        ($($f:ident),*) => {
            match key {
                $( stringify!($f) => layer.$f = None, )*
                _ => return Err(format!("unknown setting `{key}`")),
            }
        };
    }
    crate::config::policy_keys!(clear);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn help_names_version_and_source() {
        let h = help(".hallpass", &["main".into()]);
        assert!(h.contains(concat!("matrix-hallpass ", env!("CARGO_PKG_VERSION"))));
        assert!(h.contains(".hallpass timeout 15m") && h.contains("rooms: main"));
        let src = h.rsplit("Source: ").next().unwrap();
        assert!(src.starts_with("https://"), "help must end with the source URL, got {src:?}");
    }

    #[test]
    fn prefix_must_be_a_word() {
        assert!(parse(".hallpassx help", ".hallpass", &[]).is_none());
        assert!(parse("hello", ".hallpass", &[]).is_none());
        assert_eq!(parse(".hallpass", ".hallpass", &[]).unwrap().unwrap().cmd, Cmd::Help);
    }

    #[test]
    fn room_and_user_args() {
        let p = parse(".hallpass pass !r:x @u:x", ".hallpass", &[]).unwrap().unwrap();
        assert_eq!(p.cmd, Cmd::Pass("@u:x".try_into().unwrap()));
        assert_eq!(p.room, Some(RoomRef::Id("!r:x".try_into().unwrap())));
        let p = parse(".hallpass pending #room:x", ".hallpass", &[]).unwrap().unwrap();
        assert_eq!(p.room, Some(RoomRef::Alias("#room:x".try_into().unwrap())));
        assert!(parse(".hallpass pass notauser", ".hallpass", &[]).unwrap().is_err());
        assert!(parse(".hallpass pass @a:x @b:x", ".hallpass", &[]).unwrap().is_err());
        assert!(parse(".hallpass status extra", ".hallpass", &[]).unwrap().is_err());
        assert!(parse(".hallpass frobnicate", ".hallpass", &[]).unwrap().is_err());
    }

    #[test]
    fn set_with_quotes() {
        let p = parse(r#".hallpass set phrase "I agree \"to\" the rules""#, ".hallpass", &[]).unwrap().unwrap();
        assert_eq!(p.cmd, Cmd::Set(vec![("phrase".into(), r#"I agree "to" the rules"#.into())]));
        assert!(parse(r#".hallpass set phrase "open"#, ".hallpass", &[]).unwrap().is_err());
        let p = parse(".hallpass set !r:x Timeout 5m", ".hallpass", &[]).unwrap().unwrap();
        assert_eq!(p.cmd, Cmd::Set(vec![("timeout".into(), "5m".into())]));
    }

    #[test]
    fn setting_editor() {
        let mut l = PolicyLayer::default();
        set(&mut l, "timeout", "1h").unwrap();
        set(&mut l, "mode", "CODE").unwrap();
        set(&mut l, "notify", "off").unwrap();
        set(&mut l, "allow_servers", "example.org example.net").unwrap();
        assert_eq!(l.timeout, Some(Duration::from_secs(3600)));
        assert_eq!(l.mode, Some(Mode::Code));
        assert_eq!(l.notify, Some(false));
        assert_eq!(l.allow_servers.as_ref().unwrap().len(), 2);
        assert!(set(&mut l, "count", "-1").is_err());
        assert!(set(&mut l, "nope", "1").is_err());
        assert!(set(&mut l, "allow_users", "bad").is_err());

        unset(&mut l, "timeout").unwrap();
        assert_eq!(l.timeout, None);
        assert!(unset(&mut l, "nope").is_err());
        set(&mut l, "dry_run", "on").unwrap();
        assert_eq!(l.dry_run, Some(true));
        unset(&mut l, "dry_run").unwrap();
        assert_eq!(l.dry_run, None);
        for k in KEYS {
            unset(&mut l, k).unwrap();
        }
        assert_eq!(l, PolicyLayer::default());
    }

    #[test]
    fn mute_and_mode_react_parse() {
        let one = |s: &str| parse(s, ".hallpass", &["main".into()]).unwrap();
        let muted = one(".hallpass mute main on").unwrap();
        assert_eq!((muted.cmd, muted.room), (Cmd::Mute(true), Some(RoomRef::Name("main".into()))));
        assert!(one(".hallpass mute").is_err() && one(".hallpass mute maybe").is_err());
        assert_eq!(
            one(".hallpass mode react thumbs up").unwrap().cmd,
            Cmd::Set(vec![("mode".into(), "react".into()), ("emoji".into(), "thumbs up".into())])
        );
        let mut l = PolicyLayer::default();
        set(&mut l, "emoji", "\u{1F680}").unwrap();
        assert_eq!(l.emoji.as_deref(), Some("rocket"));
        set(&mut l, "emoji", "poop").unwrap();
        let mut p = crate::config::Policy::default();
        p.apply(&l);
        assert!(p.validate().unwrap_err().contains("rocket"));
    }

    #[test]
    fn nick_is_a_setting_with_a_room_and_a_multi_word_value() {
        let rooms = ["apple".to_owned()];
        let one = |body: &str| parse(body, ".hallpass", &rooms).unwrap().unwrap();
        let set = |v: &str| Cmd::Set(vec![("nick".into(), v.into())]);
        assert_eq!(one(".hallpass nick Hallpass").cmd, set("Hallpass"));
        let p = one(".hallpass nick Apple Hall Pass");
        assert_eq!((p.cmd, p.room), (set("Hall Pass"), Some(RoomRef::Name("apple".into()))));
        assert_eq!(one(".hallpass nick \"Bot 2\"").cmd, set("Bot 2"));
        let p = one(".hallpass nick apple");
        assert_eq!((p.cmd, p.room), (Cmd::Get("nick".into()), Some(RoomRef::Name("apple".into()))));
        assert_eq!(one(".hallpass set nick Bot").cmd, set("Bot"));
        assert_eq!(one(".hallpass unset nick").cmd, Cmd::Unset("nick".into()));
        assert!(KEYS.contains(&"nick") && is_reserved_word("nick"));

        let mut l = PolicyLayer::default();
        super::set(&mut l, "nick", " Bot ").unwrap();
        assert_eq!(l.nick.as_deref(), Some("Bot"));
    }

    #[test]
    fn parse_extended_commands() {
        let p = parse(".hallpass stats", ".hallpass", &[]).unwrap().unwrap();
        assert_eq!(p.cmd, Cmd::Stats { all: false });
        assert_eq!(p.room, None);

        let p = parse(".hallpass stats all", ".hallpass", &[]).unwrap().unwrap();
        assert_eq!(p.cmd, Cmd::Stats { all: true });

        let p = parse(".hallpass stats !r:x", ".hallpass", &[]).unwrap().unwrap();
        assert_eq!(p.cmd, Cmd::Stats { all: false });
        assert_eq!(p.room, Some(RoomRef::Id("!r:x".try_into().unwrap())));

        let p = parse(".hallpass report", ".hallpass", &[]).unwrap().unwrap();
        assert_eq!((p.cmd, p.room), (Cmd::Report { all: false, days: None }, None));

        let p = parse(".hallpass report all", ".hallpass", &[]).unwrap().unwrap();
        assert_eq!((p.cmd, p.room), (Cmd::Report { all: true, days: None }, None));

        let p = parse(".hallpass report all 365d", ".hallpass", &[]).unwrap().unwrap();
        assert_eq!((p.cmd, p.room), (Cmd::Report { all: true, days: Some(365) }, None));

        let p = parse(".hallpass report lobby 90d", ".hallpass", &["lobby".into()]).unwrap().unwrap();
        assert_eq!((p.cmd, p.room), (Cmd::Report { all: false, days: Some(90) }, Some(RoomRef::Name("lobby".into()))));

        let p = parse(".hallpass report 7", ".hallpass", &[]).unwrap().unwrap();
        assert_eq!((p.cmd, p.room), (Cmd::Report { all: false, days: Some(7) }, None));

        assert!(parse(".hallpass report 0d", ".hallpass", &[]).unwrap().is_err());
        assert!(parse(".hallpass report 400d", ".hallpass", &[]).unwrap().is_err());
        assert!(parse(".hallpass report +7", ".hallpass", &[]).unwrap().is_err());
        assert!(parse(".hallpass report +7d", ".hallpass", &[]).unwrap().is_err());
        let p = parse(".hallpass report 7d", ".hallpass", &["7d".into()]).unwrap().unwrap();
        assert_eq!((p.cmd, p.room), (Cmd::Report { all: false, days: Some(7) }, None));
        let p = parse(".hallpass report 7d 30d", ".hallpass", &["7d".into()]).unwrap().unwrap();
        assert_eq!((p.cmd, p.room), (Cmd::Report { all: false, days: Some(30) }, Some(RoomRef::Name("7d".into()))));
        let room_then_all = parse(".hallpass report lobby all", ".hallpass", &["lobby".into()]).unwrap().unwrap_err();
        assert!(room_then_all.contains("report window") && !room_then_all.contains("watched room"), "{room_then_all}");
        let bad_room = parse(".hallpass report loby", ".hallpass", &["lobby".into()]).unwrap().unwrap_err();
        assert!(bad_room.contains("watched room") && bad_room.contains("report window"), "{bad_room}");

        let p = parse(".hallpass ban @u:x", ".hallpass", &[]).unwrap().unwrap();
        assert_eq!(p.cmd, Cmd::Ban { user: "@u:x".try_into().unwrap() });
        assert_eq!(p.room, None);

        let p = parse(".hallpass ban !r:x @u:x", ".hallpass", &[]).unwrap().unwrap();
        assert_eq!(p.cmd, Cmd::Ban { user: "@u:x".try_into().unwrap() });
        assert_eq!(p.room, Some(RoomRef::Id("!r:x".try_into().unwrap())));

        let p = parse(".hallpass reset", ".hallpass", &[]).unwrap().unwrap();
        assert_eq!(p.cmd, Cmd::Reset);

        let p = parse(".hallpass config", ".hallpass", &[]).unwrap().unwrap();
        assert_eq!(p.cmd, Cmd::Config { bot: false });
        let p = parse(".hallpass config bot", ".hallpass", &[]).unwrap().unwrap();
        assert_eq!(p.cmd, Cmd::Config { bot: true });
        assert_eq!(p.room, None);

        let p = parse(".hallpass rooms", ".hallpass", &[]).unwrap().unwrap();
        assert_eq!(p.cmd, Cmd::RoomList { short: false });
        let p = parse(".hallpass rooms short", ".hallpass", &[]).unwrap().unwrap();
        assert_eq!((p.cmd, p.room), (Cmd::RoomList { short: true }, None));
        let p = parse(".hallpass rooms apple", ".hallpass", &["apple".into()]).unwrap().unwrap();
        assert_eq!((p.cmd, p.room), (Cmd::RoomList { short: false }, Some(RoomRef::Name("apple".into()))));
        assert!(parse(".hallpass rooms a b", ".hallpass", &[]).unwrap().is_err());
        assert!(is_reserved_word("short"), "a room cannot be named short");

        let p = parse(".hallpass unset !r:x phrase", ".hallpass", &[]).unwrap().unwrap();
        assert_eq!(p.cmd, Cmd::Unset("phrase".into()));
        assert_eq!(p.room, Some(RoomRef::Id("!r:x".try_into().unwrap())));
    }

    #[test]
    fn near_miss_spellings_are_usage_errors() {
        for body in [
            "room list",
            "room add !r:x",
            "room remove !r:x",
            "kick_time 5m",
            "defaults show",
            "unset defaults timeout",
            "reset defaults",
            "about",
            "defaults",
            "bot",
        ] {
            let body = format!(".hallpass {body}");
            assert!(parse(&body, ".hallpass", &[]).unwrap().is_err(), "{body}");
        }
    }

    #[test]
    fn shortcuts_and_room_names() {
        let rooms = vec!["main".to_owned()];
        let one = |body: &str| parse(body, ".hallpass", &rooms).unwrap().unwrap();
        let set = |pairs: &[(&str, &str)]| Cmd::Set(pairs.iter().map(|(k, v)| ((*k).into(), (*v).into())).collect());
        assert_eq!(one(".hallpass timeout 15m").cmd, set(&[("timeout", "15m")]));
        assert_eq!(one(".hallpass dryrun off").cmd, set(&[("dry_run", "off")]));
        assert_eq!(one(".hallpass welcome on").cmd, set(&[("notify", "on")]));
        assert_eq!(one(".hallpass kickmsg \"Bye now\"").cmd, set(&[("kick_reason", "Bye now")]));
        assert_eq!(one(".hallpass mode count 3").cmd, set(&[("mode", "count"), ("count", "3")]));
        assert_eq!(one(".hallpass set mode phrase I agree").cmd, set(&[("mode", "phrase"), ("phrase", "I agree")]));
        assert_eq!(one(".hallpass mode code").cmd, set(&[("mode", "code")]));
        assert_eq!(one(".hallpass timeout").cmd, Cmd::Get("timeout".into()));
        assert_eq!(one(".hallpass set kickmsg Bye").cmd, set(&[("kick_reason", "Bye")]));
        assert_eq!(one(".hallpass unset dryrun").cmd, Cmd::Unset("dry_run".into()));
        let p = one(".hallpass timeout MAIN 15m");
        assert_eq!((p.cmd, p.room), (set(&[("timeout", "15m")]), Some(RoomRef::Name("main".into()))));
        let p = one(".hallpass pending main");
        assert_eq!(p.room, Some(RoomRef::Name("main".into())));
        // Without the name configured, `main` is an argument.
        assert!(parse(".hallpass pending main", ".hallpass", &[]).unwrap().is_err());
        assert!(parse(".hallpass set nope 1", ".hallpass", &[]).unwrap().unwrap_err().contains("unknown setting"));
        assert!(is_reserved_word("timeout") && is_reserved_word("dryrun") && is_reserved_word("all"));
        assert!(!is_reserved_word("main"));
    }

    #[test]
    fn preview_takes_a_room_and_a_text() {
        let rooms = vec!["main".to_owned()];
        let one = |body: &str| parse(body, ".hallpass", &rooms).unwrap();
        assert_eq!(one(".hallpass preview").unwrap().cmd, Cmd::Preview("notice_template".into()));
        let p = one(".hallpass preview main kickmsg").unwrap();
        assert_eq!((p.cmd, p.room), (Cmd::Preview("kick_reason".into()), Some(RoomRef::Name("main".into()))));
        for (word, key) in [
            ("message", "notice_template"),
            ("groupmsg", "group_notice_template"),
            ("fullmsg", "overflow_reason"),
            ("BANMSG", "ban_reason"),
            ("passmsg", "pass_template"),
            ("kick_reason", "kick_reason"),
        ] {
            assert_eq!(one(&format!(".hallpass preview {word}")).unwrap().cmd, Cmd::Preview(key.into()), "{word}");
        }
        for bad in [".hallpass preview timeout", ".hallpass preview nope", ".hallpass preview message kickmsg"] {
            assert!(one(bad).is_err(), "{bad}");
        }
        assert!(is_reserved_word("preview"));
    }

    #[test]
    fn watch_and_unwatch_take_their_room_as_an_argument() {
        let rooms = vec!["main".to_owned()];
        let one = |body: &str| parse(body, ".hallpass", &rooms).unwrap();
        let p = one(".hallpass watch #test:x Test").unwrap();
        assert_eq!(
            (p.cmd, p.room),
            (Cmd::Watch { room: RoomRef::Alias("#test:x".try_into().unwrap()), name: Some("test".into()) }, None)
        );
        let p = one(".hallpass watch !r:x").unwrap();
        assert_eq!(p.cmd, Cmd::Watch { room: RoomRef::Id("!r:x".try_into().unwrap()), name: None });
        assert_eq!(one(".hallpass unwatch MAIN").unwrap().cmd, Cmd::Unwatch(RoomRef::Name("main".into())));
        assert_eq!(one(".hallpass unwatch !r:x").unwrap().cmd, Cmd::Unwatch(RoomRef::Id("!r:x".try_into().unwrap())));
        for bad in [
            ".hallpass watch",
            ".hallpass watch main",
            ".hallpass watch !r:x timeout",
            ".hallpass watch !r:x has-ünicode",
            ".hallpass watch !r:x a b",
            ".hallpass unwatch",
            ".hallpass unwatch other",
            ".hallpass unwatch !r:x extra",
        ] {
            assert!(one(bad).is_err(), "{bad}");
        }
        assert!(is_reserved_word("watch") && is_reserved_word("unwatch"));
    }

    #[test]
    fn bot_setting_commands_parse() {
        let rooms = vec!["main".to_owned(), "now".to_owned()];
        let one = |body: &str| parse(&format!(".hallpass {body}"), ".hallpass", &rooms).unwrap();
        let cmd = |body: &str| {
            let p = one(body).unwrap();
            assert_eq!(p.room, None, "{body}");
            p.cmd
        };
        assert_eq!(cmd("summary"), Cmd::Summary(Change::Show));
        assert_eq!(cmd("summary 9:05"), Cmd::Summary(Change::Set(Some("9:05".into()))));
        assert_eq!(cmd("summary OFF"), Cmd::Summary(Change::Set(None)));
        assert_eq!(cmd("summary default"), Cmd::Summary(Change::Default));
        // `now` is the subcommand even where a room has that name.
        assert_eq!(cmd("summary now"), Cmd::SummaryNow);
        assert_eq!(cmd("maxpending"), Cmd::MaxPending(Change::Show));
        assert_eq!(cmd("maxpending 1000000"), Cmd::MaxPending(Change::Set(1_000_000)));
        assert_eq!(cmd("maxpending default"), Cmd::MaxPending(Change::Default));
        assert_eq!(cmd("dryrun all"), Cmd::DryRunAll(Change::Show));
        assert_eq!(cmd("dry_run ALL on"), Cmd::DryRunAll(Change::Set(true)));
        assert_eq!(cmd("dryrun all off"), Cmd::DryRunAll(Change::Set(false)));
        assert_eq!(cmd("dryrun all default"), Cmd::DryRunAll(Change::Default));
        assert_eq!(cmd("version"), Cmd::Version);
        let p = one("dryrun main off").unwrap();
        assert_eq!(
            (p.cmd, p.room),
            (Cmd::Set(vec![("dry_run".into(), "off".into())]), Some(RoomRef::Name("main".into())))
        );
        assert_eq!(
            cmd("rename main Lobby"),
            Cmd::Rename { room: RoomRef::Name("main".into()), name: Some("lobby".into()) }
        );
        assert_eq!(cmd("rename !r:x off"), Cmd::Rename { room: RoomRef::Id("!r:x".try_into().unwrap()), name: None });
        for bad in [
            "summary 25:00",
            "summary 9",
            "summary 09:00 extra",
            "maxpending 0",
            "maxpending 1000001",
            "maxpending -1",
            "maxpending lots",
            "dryrun all maybe",
            "dryrun all on off",
            "dryrun main all on",
            "version extra",
            "rename",
            "rename main",
            "rename other x",
            "rename main timeout",
            "rename main has-ünicode",
            "rename main a b",
        ] {
            assert!(one(bad).is_err(), "{bad}");
        }
        for w in ["rename", "summary", "maxpending", "version", "off", "all"] {
            assert!(is_reserved_word(w), "{w}");
        }
    }

    #[test]
    fn version_line_names_the_build() {
        let v = version_line();
        let rest = v.strip_prefix(concat!("matrix-hallpass ", env!("CARGO_PKG_VERSION"), " (")).unwrap();
        let parts: Vec<&str> = rest.trim_end_matches(')').split(", ").collect();
        assert_eq!(parts.len(), 4, "{v}");
        assert!(parts.iter().all(|p| !p.is_empty()) && parts[3].starts_with("rustc "), "{v}");
        let time = parts[1].strip_prefix("built ").unwrap();
        assert!(time.len() == 20 && time.ends_with(" UTC") && time.as_bytes()[4] == b'-', "{v}");
        assert!(help(".hallpass", &[]).contains(&format!("({}; AGPL", env!("HALLPASS_BUILD_REVISION"))));
    }

    #[test]
    fn too_long() {
        let body = format!(".hallpass set phrase {}", "a".repeat(MAX_COMMAND_LEN));
        assert!(parse(&body, ".hallpass", &[]).unwrap().is_err());
    }

    #[test]
    fn parse_bool_values() {
        for v in ["on", "true", "yes", "1", "ON", "True", "  yes  "] {
            assert_eq!(parse_bool(v), Ok(true));
        }
        for v in ["off", "false", "no", "0", "OFF", "False", "  no  "] {
            assert_eq!(parse_bool(v), Ok(false));
        }
        assert!(parse_bool("").is_err());
        assert!(parse_bool("maybe").is_err());
        assert!(parse_bool("2").is_err());
    }

    #[test]
    fn enable_and_disable_take_a_time() {
        let rooms = ["kagi".to_owned()];
        let p = parse(".hallpass disable kagi 6h", ".hallpass", &rooms).unwrap().unwrap();
        assert_eq!(p.cmd, Cmd::Disable(Some(Duration::from_secs(6 * 3600))));
        assert_eq!(p.room, Some(RoomRef::Name("kagi".into())));
        let p = parse(".hallpass enable 30m", ".hallpass", &rooms).unwrap().unwrap();
        assert_eq!((p.cmd, p.room), (Cmd::Enable(Some(Duration::from_secs(1800))), None));
        assert_eq!(parse(".hallpass enable", ".hallpass", &rooms).unwrap().unwrap().cmd, Cmd::Enable(None));
        for bad in ["disable 30s", "disable 31d", "disable soon", "disable 1h 2h"] {
            assert!(parse(&format!(".hallpass {bad}"), ".hallpass", &rooms).unwrap().is_err(), "{bad}");
        }
    }

    #[test]
    fn reserved_words_include_setting_values_case_insensitively() {
        for w in ["on", "ON", "any", "code", "Code", "now", "default", "true", "false", "yes", "no", "1", "0"] {
            assert!(is_reserved_word(w), "{w} should be reserved");
        }
        assert!(!is_reserved_word("lobby"));
        for w in ["7d", "30", "1h30m", "007", "90S"] {
            assert!(is_reserved_word(w), "{w} reads as a number or a time");
        }
        for w in ["7days", "d7", "m", "room-7d"] {
            assert!(!is_reserved_word(w), "{w}");
        }
    }

    #[test]
    fn curly_quotes_and_usage_prefix_work() {
        let rooms = [];
        let p = parse(".hallpass kickmsg \u{201c}Slow down\u{201d}", ".hallpass", &rooms).unwrap().unwrap();
        assert_eq!(p.cmd, Cmd::Set(vec![("kick_reason".into(), "Slow down".into())]));
        let err = parse(".hallpass kick", ".hallpass", &rooms).unwrap().unwrap_err();
        assert!(err.starts_with("usage: .hallpass kick "), "{err}");
        let err = parse(".hallpass stats extra", ".hallpass", &rooms).unwrap().unwrap_err();
        assert!(err.starts_with("usage: .hallpass stats "), "{err}");
        assert!(set(&mut crate::config::PolicyLayer::default(), "kick_reason", "").is_err());
        assert!(set(&mut crate::config::PolicyLayer::default(), "ban_reason", "").is_err());
    }

    #[test]
    fn a_quote_ends_only_with_its_own_closing_mark() {
        let rooms = [];
        let msg = |body: &str| match parse(body, ".hallpass", &rooms).unwrap().unwrap().cmd {
            Cmd::Set(v) => v[0].1.clone(),
            other => panic!("{other:?}"),
        };
        assert_eq!(
            msg(".hallpass message \"Read \u{201c}the rules\u{201d} now\""),
            "Read \u{201c}the rules\u{201d} now"
        );
        assert_eq!(msg(".hallpass message \u{201c}Say \"hi\" now\u{201d}"), "Say \"hi\" now");
        assert_eq!(msg(".hallpass message a\u{201d}b"), "a\u{201d}b", "a stray closing mark is text");
        assert_eq!(msg(".hallpass message \u{201d}Read the rules\u{201d}"), "Read the rules", "Swedish quotes");
        assert!(parse(".hallpass message \u{201c}open\"", ".hallpass", &rooms).unwrap().is_err(), "unclosed");
    }

    #[test]
    fn mismatched_quote_pairs_and_inner_curly_marks() {
        let rooms = [];
        let msg = |body: &str| match parse(body, ".hallpass", &rooms).unwrap().unwrap().cmd {
            Cmd::Set(v) => v[0].1.clone(),
            other => panic!("{other:?}"),
        };
        assert_eq!(msg(".hallpass message \u{201c}text\u{201c}"), "text");
        assert_eq!(msg(".hallpass message \"text\u{201d}"), "text");
        assert_eq!(msg(".hallpass set message \u{201c}two  words\u{201d}"), "two  words", "one token");
        let rooms = ["lobby".to_owned()];
        let body = ".hallpass message lobby \u{201c}Slow down\u{201d}";
        match parse(body, ".hallpass", &rooms).unwrap().unwrap().cmd {
            Cmd::Set(v) => assert_eq!(v[0].1, "Slow down", "after a room name"),
            other => panic!("{other:?}"),
        }
        assert_eq!(msg(".hallpass message a\u{201c}b c\u{201d}"), "a\u{201c}b c\u{201d}", "mid-word is text");
    }

    #[test]
    fn cross_room_pass_commands_and_incremental_lists() {
        let rooms = ["lobby".to_owned()];
        let one = |b: &str| parse(b, ".hallpass", &rooms).unwrap().unwrap();
        assert_eq!(one(".hallpass crosspass all").cmd, Cmd::Set(vec![("cross_room_pass".into(), "all".into())]));
        assert_eq!(
            one(".hallpass crosspass allow !a:x !b:x").cmd,
            Cmd::Set(
                vec![("cross_room_pass".into(), "allow".into()), ("cross_room_rooms".into(), "!a:x !b:x".into()),]
            )
        );
        assert_eq!(one(".hallpass crossrooms +!a:x").cmd, Cmd::Set(vec![("cross_room_rooms".into(), "+!a:x".into())]));
        assert_eq!(
            one(".hallpass crossmsg \"hi {user}\"").cmd,
            Cmd::Set(vec![("cross_room_pass_template".into(), "hi {user}".into())])
        );
        assert_eq!(one(".hallpass preview crossmsg").cmd, Cmd::Preview("cross_room_pass_template".into()));
        let in_watched = |b: &str| parse_in(b, ".hallpass", &rooms, true).unwrap().unwrap();
        assert_eq!(
            in_watched(".hallpass crossrooms lobby"),
            Parsed { cmd: Cmd::Set(vec![("cross_room_rooms".into(), "lobby".into())]), room: None }
        );
        assert_eq!(
            in_watched(".hallpass crossrooms !a:x !b:x"),
            Parsed { cmd: Cmd::Set(vec![("cross_room_rooms".into(), "!a:x !b:x".into())]), room: None }
        );
        assert_eq!(
            in_watched(".hallpass crossrooms +lobby"),
            Parsed { cmd: Cmd::Set(vec![("cross_room_rooms".into(), "+lobby".into())]), room: None }
        );
        assert_eq!(in_watched(".hallpass crossrooms"), Parsed { cmd: Cmd::Get("cross_room_rooms".into()), room: None });
        let in_control = |b: &str| parse_in(b, ".hallpass", &rooms, false).unwrap().unwrap();
        assert_eq!(
            in_control(".hallpass crossrooms lobby +other"),
            Parsed {
                cmd: Cmd::Set(vec![("cross_room_rooms".into(), "+other".into())]),
                room: Some(RoomRef::Name("lobby".into())),
            }
        );
        assert_eq!(
            in_control(".hallpass crossrooms lobby"),
            Parsed { cmd: Cmd::Get("cross_room_rooms".into()), room: Some(RoomRef::Name("lobby".into())) }
        );
        assert!(
            parse(".hallpass stats lobby all", ".hallpass", &rooms)
                .unwrap()
                .unwrap_err()
                .starts_with("usage: .hallpass stats ")
        );
        assert!(
            parse(".hallpass config lobby bot", ".hallpass", &rooms)
                .unwrap()
                .unwrap_err()
                .starts_with("usage: .hallpass config ")
        );
        for w in ["crosspass", "crossrooms", "crossmsg"] {
            assert!(is_reserved_word(w), "{w}");
        }
        for w in ["cross-pass", "cross-rooms", "cross-msg", "daily_summary", "max_pending_per_room", "max-pending"] {
            assert!(!is_reserved_word(w), "{w} should not be reserved");
        }

        let mut layer = PolicyLayer::default();
        let base = crate::config::Policy::default();
        set(&mut layer, "cross_room_pass", "allow").unwrap();
        assert_eq!(layer.cross_room_pass, Some(crate::config::CrossRoomPass::Allow));
        assert!(set(&mut layer, "cross_room_pass", "maybe").is_err());

        let rid = |s: &str| -> OwnedRoomId { s.try_into().unwrap() };
        apply_incremental_list(&mut layer, &base, "cross_room_rooms", "+!a:x +!b:x").unwrap();
        assert_eq!(layer.cross_room_rooms.as_ref().unwrap(), &vec![rid("!a:x"), rid("!b:x")]);
        apply_incremental_list(&mut layer, &base, "cross_room_rooms", "-!a:x").unwrap();
        assert_eq!(layer.cross_room_rooms.as_ref().unwrap(), &vec![rid("!b:x")]);
        assert!(apply_incremental_list(&mut layer, &base, "cross_room_rooms", "+notaroom").is_err());
    }
}
