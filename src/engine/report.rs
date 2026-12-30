// SPDX-License-Identifier: AGPL-3.0-or-later

//! Text for settings and stats replies.

#[allow(clippy::wildcard_imports)] // part of the engine; shares its imports and types
use super::*;

pub(super) fn format_policy_lines(header: &str, p: &Policy, o: &PolicyLayer, global_dry: bool) -> String {
    let mark = |set: bool| if set { " *" } else { "" };
    let list = |v: &mut Vec<String>| {
        v.sort();
        if v.is_empty() { "(none)".to_owned() } else { v.join(", ") }
    };
    let mut users: Vec<String> = p.allow_users.iter().map(ToString::to_string).collect();
    let mut servers: Vec<String> = p.allow_servers.iter().map(ToString::to_string).collect();
    let mut cross_rooms: Vec<String> = p.cross_room_rooms.iter().map(ToString::to_string).collect();
    let lines = [
        format!("enabled = {}{}", p.enabled, mark(o.enabled.is_some())),
        format!("mode = {}{}", p.mode.as_str(), mark(o.mode.is_some())),
        format!("timeout = {}{}", Human(p.timeout), mark(o.timeout.is_some())),
        format!("count = {}{}", p.count, mark(o.count.is_some())),
        format!("phrase = {}{}", p.phrase.as_deref().unwrap_or("(none)"), mark(o.phrase.is_some())),
        format!("emoji = {}{}", p.emoji.as_deref().unwrap_or("(random)"), mark(o.emoji.is_some())),
        format!("max_attempts = {}{}", p.max_attempts, mark(o.max_attempts.is_some())),
        format!("notify = {}{}", p.notify, mark(o.notify.is_some())),
        format!(
            "notice_template = {}{}",
            p.notice_template.as_deref().unwrap_or("(default for mode)"),
            mark(o.notice_template.is_some())
        ),
        format!(
            "group_notice_template = {}{}",
            p.group_notice_template.as_deref().unwrap_or("(default for mode)"),
            mark(o.group_notice_template.is_some())
        ),
        format!("pass_template = {}{}", p.pass_template.as_deref().unwrap_or("(off)"), mark(o.pass_template.is_some())),
        format!(
            "overflow_reason = {}{}",
            p.overflow_reason.as_deref().unwrap_or(crate::config::OVERFLOW_REASON),
            mark(o.overflow_reason.is_some())
        ),
        format!("redact_replies = {}{}", p.redact_replies, mark(o.redact_replies.is_some())),
        format!("redact_challenge = {}{}", p.redact_challenge, mark(o.redact_challenge.is_some())),
        format!("redact_on_removal = {}{}", p.redact_on_removal, mark(o.redact_on_removal.is_some())),
        format!("kick_reason = {}{}", p.kick_reason, mark(o.kick_reason.is_some())),
        format!("ban_after = {}{}", p.ban_after, mark(o.ban_after.is_some())),
        format!("ban_window = {}{}", Human(p.ban_window), mark(o.ban_window.is_some())),
        format!("ban_reason = {}{}", p.ban_reason, mark(o.ban_reason.is_some())),
        format!("exempt_power_above = {}{}", p.exempt_power_above, mark(o.exempt_power_above.is_some())),
        format!("remember_passed = {}{}", p.remember_passed, mark(o.remember_passed.is_some())),
        format!("cross_room_pass = {}{}", p.cross_room_pass.as_str(), mark(o.cross_room_pass.is_some())),
        format!("cross_room_rooms = {}{}", list(&mut cross_rooms), mark(o.cross_room_rooms.is_some())),
        format!(
            "cross_room_pass_template = {}{}",
            p.cross_room_pass_template.as_deref().unwrap_or("(off)"),
            mark(o.cross_room_pass_template.is_some())
        ),
        format!("exempt_invited = {}{}", p.exempt_invited, mark(o.exempt_invited.is_some())),
        format!("allow_users = {}{}", list(&mut users), mark(o.allow_users.is_some())),
        format!("allow_servers = {}{}", list(&mut servers), mark(o.allow_servers.is_some())),
        format!(
            "dry_run = {}{}{}",
            p.dry_run,
            if !p.dry_run && global_dry { " (overridden by global dry_run)" } else { "" },
            mark(o.dry_run.is_some())
        ),
        format!("nick = {}{}", p.nick.as_deref().unwrap_or("(not set)"), mark(o.nick.is_some())),
    ];
    format!("{header}\n{}", lines.join("\n"))
}

/// One line of the `stats` reply: the counts of one room (or all rooms) and who is pending.
/// Overflow and dry-run counts show only when nonzero.
pub(super) fn format_stats_line(who: &str, pending: usize, counts: &HashMap<String, u64>) -> String {
    let n = |kind: &str| counts.get(kind).copied().unwrap_or(0);
    let mut line = format!(
        "{who}: {pending} pending, {} challenged, {} passed, {} timed out, {} wrong answers, {} left, {} kicked, {} banned, {} removed by others",
        n("challenged"),
        n("passed"),
        n("timed_out"),
        n("wrong_answers"),
        n("left"),
        n("kicked"),
        n("banned"),
        n("removed_by_other"),
    );
    for (kind, label) in [("overflow", "overflow"), ("would_kick", "would kick"), ("would_ban", "would ban")] {
        if n(kind) > 0 {
            let _ = write!(line, ", {} {label}", n(kind));
        }
    }
    line
}

/// What a joiner must do, for the join line in the log room: `must post any message within
/// 30m or be kicked; notice posted`. `left` is the time to the deadline.
pub(super) fn join_requirement(p: &Policy, left: Duration, dry: bool) -> String {
    let what = match p.mode {
        Mode::Any => "any message".to_owned(),
        Mode::Count if p.count == 1 => "1 message".to_owned(),
        Mode::Count => format!("{} messages", p.count),
        Mode::Phrase => "the phrase".to_owned(),
        Mode::Code => "their code".to_owned(),
        Mode::React => "their emoji as a reaction".to_owned(),
    };
    // The prior kicks are not read here, so with `ban_after` above 1 the line names the rule.
    let fate = match p.ban_after {
        0 => "kicked".to_owned(),
        1 => "banned".to_owned(),
        n => format!("kicked (ban at {n} kicks in {})", Human(p.ban_window)),
    };
    let tail = if dry {
        "dry run: no notice, no kick"
    } else if p.notify {
        "notice posted"
    } else {
        "no notice (notify off)"
    };
    format!("must post {what} within {} or be {fate}; {tail}", Human(left))
}

/// A text a room's moderators control, on one line and at most `max` bytes. Bidi overrides
/// and isolates are dropped so a name cannot reorder the text around it.
pub(super) fn one_line(s: &str, max: usize) -> String {
    let flat: String = s
        .chars()
        .filter(|c| !matches!(c, '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}'))
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let flat = flat.trim();
    let cut = text::truncate(flat, max);
    if cut.len() < flat.len() { format!("{cut}...") } else { cut.to_owned() }
}

pub(super) fn join_rule_name(rule: &JoinRule) -> &'static str {
    match rule {
        JoinRule::Public => "public",
        JoinRule::Invite => "invite",
        JoinRule::Knock => "knock",
        JoinRule::Restricted(_) => "restricted",
        JoinRule::KnockRestricted(_) => "knock restricted",
        _ => "other",
    }
}

/// What `rooms` shows of one watched room.
pub(super) struct RoomOverview {
    pub id: OwnedRoomId,
    /// The room's own name; `None` when it has none or the SDK does not know it.
    pub name: Option<String>,
    pub command_name: Option<String>,
    pub alias: Option<String>,
    pub bot_state: Option<&'static str>,
    pub members: Option<u64>,
    pub join_rule: Option<&'static str>,
    pub from_command: bool,
    /// Set once the room was upgraded: where it went, as text.
    pub upgraded: Option<String>,
    pub policy: Policy,
    /// Settings a command changed (shown with `*`).
    pub changed: PolicyLayer,
    /// Dry run in effect, from the room or from `dryrun all`.
    pub dry: bool,
    pub exemptions: Option<u64>,
    pub powers: String,
    pub pending: usize,
    /// Passed, left, kicked and banned in the last 7 days.
    pub week: Option<(u64, u64, u64, u64)>,
}

/// A matrix.to link: the alias, else the room ID with its server as `via`.
fn matrix_to(id: &RoomId, alias: Option<&str>) -> String {
    match (alias, id.server_name()) {
        (Some(a), _) => format!("https://matrix.to/#/{a}"),
        (None, Some(server)) => format!("https://matrix.to/#/{id}?via={server}"),
        (None, None) => format!("https://matrix.to/#/{id}"),
    }
}

/// One room of `rooms`: identity, connection, assigned settings (`*` = changed by command)
/// and health, in five lines.
pub(super) fn format_room_block(r: &RoomOverview) -> String {
    const MAX_NAME: usize = 80;
    let p = &r.policy;
    let star = |changed: bool| if changed { " *" } else { "" };
    let ch = &r.changed;
    // The alias is a room admin's text too (up to 255 bytes).
    let alias = r.alias.as_deref().map(|a| one_line(a, 255));
    let title = match (&r.name, &alias) {
        (Some(n), _) => one_line(n, MAX_NAME),
        (None, Some(a)) => a.clone(),
        (None, None) => "(no name)".to_owned(),
    };
    let title = match &r.command_name {
        Some(c) => format!("{title} [{c}]"),
        None => title,
    };
    let mut ids = r.id.to_string();
    if let Some(a) = &alias {
        let _ = write!(ids, ", {a}");
    }
    let mut bot = vec![r.bot_state.unwrap_or("unknown").to_owned()];
    bot.extend(r.members.map(|n| format!("{n} members")));
    bot.extend(r.join_rule.map(|j| format!("join rule {j}")));
    bot.push(if r.from_command { "added by watch" } else { "config file" }.to_owned());
    bot.extend(r.upgraded.clone());
    let mode = match p.mode {
        Mode::Count => format!("mode count {}", p.count),
        Mode::Phrase => "mode phrase (phrase set)".to_owned(),
        m => format!("mode {}", m.as_str()),
    };
    let mode_changed = ch.mode.is_some() || ch.count.is_some() || ch.phrase.is_some();
    let on = |b: bool| if b { "on" } else { "off" };
    let assigned = [
        format!("{}{}", if p.enabled { "enabled" } else { "DISABLED" }, star(ch.enabled.is_some())),
        format!("dry run {}{}", on(r.dry), star(ch.dry_run.is_some())),
        format!("{mode}{}", star(mode_changed)),
        format!("timeout {}{}", Human(p.timeout), star(ch.timeout.is_some())),
        format!("notify {}{}", on(p.notify), star(ch.notify.is_some())),
        match &p.nick {
            Some(n) => format!("nick \"{n}\"{}", star(ch.nick.is_some())),
            None => format!("no nick{}", star(ch.nick.is_some())),
        },
        format!("ban_after {}{}", p.ban_after, star(ch.ban_after.is_some())),
        format!("exemptions {}", r.exemptions.map_or("?".to_owned(), |n| n.to_string())),
    ];
    let week = match r.week {
        Some((passed, left, kicked, banned)) => {
            format!("7 days: {passed} passed, {left} left, {kicked} kicked, {banned} banned")
        }
        None => "7 days: unavailable".to_owned(),
    };
    let lines = [
        ("room", ids),
        ("link", matrix_to(&r.id, alias.as_deref())),
        ("bot", bot.join(", ")),
        ("assigned", assigned.join(", ")),
        ("health", format!("powers {}, {} pending, {week}", r.powers, r.pending)),
    ];
    let mut out = title;
    for (label, value) in lines {
        let _ = write!(out, "\n  {label:<9}{value}");
    }
    out
}
