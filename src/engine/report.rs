// SPDX-License-Identifier: AGPL-3.0-or-later

//! Text for settings and stats replies.

#[allow(clippy::wildcard_imports)] // part of the engine; shares its imports and types
use super::*;

pub(super) fn format_policy_lines(header: &str, p: &Policy, o: &PolicyLayer) -> String {
    let mark = |set: bool| if set { " *" } else { "" };
    let list = |v: &mut Vec<String>| {
        v.sort();
        if v.is_empty() { "(none)".to_owned() } else { v.join(", ") }
    };
    let mut users: Vec<String> = p.allow_users.iter().map(ToString::to_string).collect();
    let mut servers: Vec<String> = p.allow_servers.iter().map(ToString::to_string).collect();
    let lines = [
        format!("enabled = {}{}", p.enabled, mark(o.enabled.is_some())),
        format!("mode = {}{}", p.mode.as_str(), mark(o.mode.is_some())),
        format!("timeout = {}{}", Human(p.timeout), mark(o.timeout.is_some())),
        format!("count = {}{}", p.count, mark(o.count.is_some())),
        format!("phrase = {}{}", p.phrase.as_deref().unwrap_or("(none)"), mark(o.phrase.is_some())),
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
            p.overflow_reason.as_deref().unwrap_or("(same as kick_reason)"),
            mark(o.overflow_reason.is_some())
        ),
        format!("redact_replies = {}{}", p.redact_replies, mark(o.redact_replies.is_some())),
        format!("redact_challenge = {}{}", p.redact_challenge, mark(o.redact_challenge.is_some())),
        format!("kick_reason = {}{}", p.kick_reason, mark(o.kick_reason.is_some())),
        format!("ban_after = {}{}", p.ban_after, mark(o.ban_after.is_some())),
        format!("ban_window = {}{}", Human(p.ban_window), mark(o.ban_window.is_some())),
        format!("ban_reason = {}{}", p.ban_reason, mark(o.ban_reason.is_some())),
        format!("exempt_power_above = {}{}", p.exempt_power_above, mark(o.exempt_power_above.is_some())),
        format!("remember_passed = {}{}", p.remember_passed, mark(o.remember_passed.is_some())),
        format!("exempt_invited = {}{}", p.exempt_invited, mark(o.exempt_invited.is_some())),
        format!("allow_users = {}{}", list(&mut users), mark(o.allow_users.is_some())),
        format!("allow_servers = {}{}", list(&mut servers), mark(o.allow_servers.is_some())),
        format!("dry_run = {}{}", p.dry_run, mark(o.dry_run.is_some())),
    ];
    format!("{header}\n{}", lines.join("\n"))
}

/// One line of the `stats` reply: the counts of one room (or all rooms) and who is pending.
pub(super) fn format_stats_line(who: &str, pending: usize, counts: &HashMap<String, u64>) -> String {
    let n = |kind: &str| counts.get(kind).copied().unwrap_or(0);
    format!(
        "{who}: {pending} pending, {} challenged, {} passed, {} timed out, {} wrong answers, {} kicked, {} banned",
        n("challenged"),
        n("passed"),
        n("timed_out"),
        n("wrong_answers"),
        n("kicked"),
        n("banned"),
    )
}
