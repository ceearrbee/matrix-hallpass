// SPDX-License-Identifier: AGPL-3.0-or-later

//! Self-contained HTML+SVG statistics report over time. `report.js` (allowed by its hash)
//! draws the charts and tables; without scripts the page shows a short summary and the definitions.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use crate::audit::html_escape;
use crate::commands;

/// Per-day event counts for one room or across rooms.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct DayCounts {
    pub challenged: u64,
    pub passed: u64,
    pub timed_out: u64,
    pub wrong_answers: u64,
    pub left: u64,
    pub kicked: u64,
    pub banned: u64,
    pub removed_by_other: u64,
    pub overflow: u64,
    pub would_kick: u64,
    pub would_ban: u64,
    /// Room setting writes (`set`, `unset`, `reset`, `enable`, `disable`, timed toggles).
    pub settings_changed: u64,
    /// Answered passes by time from join, one count per `PASS_TIMES` bucket.
    pub pass_times: [u64; 8],
}

/// Upper bounds (ms) and stat kinds of the time-to-pass buckets; the last has no bound.
pub(super) const PASS_TIMES: [(i64, &str); 8] = [
    (30_000, "pass_30s"),
    (60_000, "pass_1m"),
    (120_000, "pass_2m"),
    (300_000, "pass_5m"),
    (600_000, "pass_10m"),
    (1_800_000, "pass_30m"),
    (3_600_000, "pass_1h"),
    (i64::MAX, "pass_more"),
];

/// Stat kind for an answered pass `ms` after the join.
pub(super) fn pass_time_kind(ms: i64) -> &'static str {
    PASS_TIMES.iter().find(|(max, _)| ms <= *max).map_or("pass_more", |(_, k)| k)
}

impl DayCounts {
    pub(super) fn add(&mut self, kind: &str, count: u64) {
        match kind {
            "challenged" => self.challenged = self.challenged.saturating_add(count),
            "passed" => self.passed = self.passed.saturating_add(count),
            "timed_out" => self.timed_out = self.timed_out.saturating_add(count),
            "wrong_answers" => self.wrong_answers = self.wrong_answers.saturating_add(count),
            "left" => self.left = self.left.saturating_add(count),
            "kicked" => self.kicked = self.kicked.saturating_add(count),
            "banned" => self.banned = self.banned.saturating_add(count),
            "removed_by_other" => self.removed_by_other = self.removed_by_other.saturating_add(count),
            "overflow" => self.overflow = self.overflow.saturating_add(count),
            "would_kick" => self.would_kick = self.would_kick.saturating_add(count),
            "would_ban" => self.would_ban = self.would_ban.saturating_add(count),
            "settings_changed" => self.settings_changed = self.settings_changed.saturating_add(count),
            other => {
                if let Some(i) = PASS_TIMES.iter().position(|(_, k)| *k == other) {
                    self.pass_times[i] = self.pass_times[i].saturating_add(count);
                }
            }
        }
    }

    pub(super) fn merge(&mut self, other: &DayCounts) {
        self.challenged = self.challenged.saturating_add(other.challenged);
        self.passed = self.passed.saturating_add(other.passed);
        self.timed_out = self.timed_out.saturating_add(other.timed_out);
        self.wrong_answers = self.wrong_answers.saturating_add(other.wrong_answers);
        self.left = self.left.saturating_add(other.left);
        self.kicked = self.kicked.saturating_add(other.kicked);
        self.banned = self.banned.saturating_add(other.banned);
        self.removed_by_other = self.removed_by_other.saturating_add(other.removed_by_other);
        self.overflow = self.overflow.saturating_add(other.overflow);
        self.would_kick = self.would_kick.saturating_add(other.would_kick);
        self.would_ban = self.would_ban.saturating_add(other.would_ban);
        self.settings_changed = self.settings_changed.saturating_add(other.settings_changed);
        for (a, b) in self.pass_times.iter_mut().zip(other.pass_times) {
            *a = a.saturating_add(b);
        }
    }

    /// Finalized joiner outcomes used for pass-rate calculation.
    pub(super) fn total_outcomes(&self) -> u64 {
        self.passed
            .saturating_add(self.left)
            .saturating_add(self.kicked)
            .saturating_add(self.banned)
            .saturating_add(self.removed_by_other)
            .saturating_add(self.would_kick)
            .saturating_add(self.would_ban)
    }

    /// Kicked or banned by the bot, or removed by someone else.
    pub(super) fn removed(&self) -> u64 {
        self.kicked.saturating_add(self.banned).saturating_add(self.removed_by_other)
    }

    /// Counts in `KINDS` order, for the report data.
    fn values(&self) -> [u64; 20] {
        let p = self.pass_times;
        [
            self.challenged,
            self.passed,
            self.timed_out,
            self.wrong_answers,
            self.left,
            self.kicked,
            self.banned,
            self.removed_by_other,
            self.overflow,
            self.would_kick,
            self.would_ban,
            self.settings_changed,
            p[0],
            p[1],
            p[2],
            p[3],
            p[4],
            p[5],
            p[6],
            p[7],
        ]
    }

    /// Any count at all, setting changes included.
    fn any(&self) -> bool {
        self.values().iter().any(|v| *v > 0)
    }

    pub(super) fn would_remove(&self) -> u64 {
        self.would_kick.saturating_add(self.would_ban)
    }

    /// Percentage of finalized outcomes that passed, if any finalized outcomes exist.
    #[allow(clippy::cast_precision_loss)]
    pub(super) fn pass_rate_pct(&self) -> Option<f64> {
        let total = self.total_outcomes();
        if total == 0 { None } else { Some(self.passed as f64 * 100.0 / total as f64) }
    }

    /// Total activity across all tracked kinds for sorting and active-day filtering.
    pub(super) fn total_activity(&self) -> u64 {
        self.challenged
            .saturating_add(self.total_outcomes())
            .saturating_add(self.timed_out)
            .saturating_add(self.wrong_answers)
            .saturating_add(self.overflow)
    }
}

pub(super) struct RoomReport {
    pub room_id: String,
    pub label: Option<String>,
    pub short_name: Option<String>,
    pub enabled: bool,
    pub dry_run: bool,
    pub mode: String,
    pub timeout: String,
    pub pending: usize,
    pub daily: BTreeMap<i64, DayCounts>,
    /// The room's first day with any recorded count, which may be before the window.
    pub first: Option<i64>,
    /// Joins over the last 30 days per UTC weekday and hour (168, Monday 00:00 first).
    pub hours: Vec<u64>,
    /// People the bot removed in the window (overflow not included): exactly 2 times, and 3 or more.
    pub repeats: [u64; 2],
}

impl RoomReport {
    fn display_title(&self) -> String {
        match (&self.label, &self.short_name) {
            (Some(l), Some(s)) => format!("{l} [{s}]"),
            (Some(l), None) => l.clone(),
            (None, Some(s)) => format!("[{s}] {}", self.room_id),
            (None, None) => self.room_id.clone(),
        }
    }
}

pub(super) struct ReportSpec {
    pub generated_at_ms: i64,
    pub end_day: i64,
    pub days: u32,
    pub scope_title: String,
    pub rooms: Vec<RoomReport>,
    /// Earliest day with any recorded count; counts before it are missing, not zero.
    pub data_start: Option<i64>,
    /// `repeats` over all rooms, a person removed in two rooms counted once.
    pub repeats: [u64; 2],
}

/// Howard Hinnant's civil-from-days algorithm: converts UTC days since 1970-01-01 to `(year, month, day)`.
pub(super) fn civil_from_days(days_since_epoch: i64) -> (i64, u32, u32) {
    let z = days_since_epoch + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = mp + if mp < 10 { 3 } else { -9 };
    let year = y + i64::from(m <= 2);
    let month = u32::try_from(m).unwrap_or(1);
    let day = u32::try_from(d).unwrap_or(1);
    (year, month, day)
}

pub(super) fn format_day(day: i64) -> String {
    let (y, m, d) = civil_from_days(day);
    format!("{y:04}-{m:02}-{d:02}")
}

pub(super) fn format_utc_timestamp(ms: i64) -> String {
    let day = ms.div_euclid(86_400_000);
    let rem_ms = ms.rem_euclid(86_400_000);
    let total_mins = rem_ms / 60_000;
    let hour = total_mins / 60;
    let min = total_mins % 60;
    format!("{} {hour:02}:{min:02} UTC", format_day(day))
}

/// Sanitized filename for the attachment, e.g. `hallpass-stats-lobby-2026-12-13.html`.
pub(super) fn filename(end_day: i64, single_room_slug: Option<&str>) -> String {
    let date = format_day(end_day);
    match single_room_slug {
        Some(raw) => {
            let mut slug = String::with_capacity(32);
            let mut last_dash = false;
            for ch in raw.chars() {
                if slug.len() >= 32 {
                    break;
                }
                if ch.is_ascii_alphanumeric() {
                    slug.push(ch.to_ascii_lowercase());
                    last_dash = false;
                } else if !last_dash && !slug.is_empty() {
                    slug.push('-');
                    last_dash = true;
                }
            }
            let slug = slug.trim_matches('-');
            if slug.is_empty() {
                format!("hallpass-stats-{date}.html")
            } else {
                format!("hallpass-stats-{slug}-{date}.html")
            }
        }
        None => format!("hallpass-stats-{date}.html"),
    }
}

/// Longest window compared with the period before it: daily rows last 365 days.
pub(super) const COMPARE_MAX_DAYS: i64 = crate::config::DAILY_STATS_RETENTION_DAYS / 2;

/// Stat kinds in the order of `DayCounts::values`.
const KINDS: [&str; 20] = [
    "challenged",
    "passed",
    "timed_out",
    "wrong_answers",
    "left",
    "kicked",
    "banned",
    "removed_by_other",
    "overflow",
    "would_kick",
    "would_ban",
    "settings_changed",
    "pass_30s",
    "pass_1m",
    "pass_2m",
    "pass_5m",
    "pass_10m",
    "pass_30m",
    "pass_1h",
    "pass_more",
];

const SCRIPT: &str = include_str!("report.js");
/// CSP hash of `SCRIPT`; `script_hash_matches` prints the new value after an edit.
const SCRIPT_HASH: &str = "sha256-vjyP7CSB5l1rNWo3BYfdzkKz/HW2tYpSeGQveRz5qyI=";

/// Controls and empty containers that `report.js` fills.
const EXPLORER: &str = r#"<div id="explore" hidden>
<div class="controls">
<label>Room <select id="x-room"></select></label>
<label>Group by <select id="x-group"><option value="day">Day</option><option value="week">Week</option><option value="month">Month</option></select></label>
<label>From <input type="date" id="x-from"></label>
<label>To <input type="date" id="x-to"></label>
<button type="button" id="x-back">Back</button>
<button type="button" id="x-reset">Reset</button>
</div>
<p class="meta" id="x-where"></p>
<p id="x-summary" aria-live="polite"></p>
<h2 id="x-chart-h">Outcomes</h2>
<div id="x-chart"></div>
<h3>Busy days</h3>
<div id="x-busy"></div>
<h2>Over time</h2>
<div id="x-periods"></div>
<h2 id="x-rooms-h">Rooms</h2>
<div id="x-rooms"></div>
<h2>Time to pass</h2>
<div id="x-times"></div>
<h2>Joins by weekday and hour</h2>
<div id="x-hours"></div>
</div>
"#;

const STYLE: &str = r#"
:root {
  color-scheme: light dark;
  --bg: #ffffff; --text: #1a1a1a; --muted: #595959; --rule: #d0d0d0;
  --pass: #1f5f99; --left: #757575; --removed: #b3261e;
}
@media screen and (prefers-color-scheme: dark) {
  :root {
    --bg: #161616; --text: #e6e6e6; --muted: #a6a6a6; --rule: #3d3d3d;
    --pass: #7fb3e0; --left: #9e9e9e; --removed: #f08080;
  }
}
body {
  margin: 0 auto; max-width: 56rem; padding: 2rem 1.25rem 3rem;
  font: 16px/1.5 system-ui, -apple-system, "Segoe UI", Roboto, "Helvetica Neue", Arial, sans-serif;
  background: var(--bg); color: var(--text);
}
h1 { font-size: 1.6rem; font-weight: 600; margin: 0 0 0.25rem; }
h2 { font-size: 1.2rem; font-weight: 600; margin: 2.25rem 0 0.75rem; padding-top: 1rem; border-top: 1px solid var(--rule); }
h3 { font-size: 1.05rem; font-weight: 600; margin: 1.75rem 0 0.25rem; }
p { margin: 0.5rem 0; max-width: 44rem; }
.meta, caption, footer { color: var(--muted); font-size: 0.9rem; }
table { border-collapse: collapse; width: 100%; font-size: 0.92rem; font-variant-numeric: tabular-nums; }
caption { text-align: left; padding-bottom: 0.4rem; }
th, td { text-align: left; vertical-align: top; padding: 0.35rem 0.6rem; border-bottom: 1px solid var(--rule); }
thead th { font-weight: 600; border-bottom: 2px solid var(--text); }
tbody th { font-weight: normal; }
.num { text-align: right; }
#x-periods tbody th { white-space: nowrap; }
.scroll { overflow-x: auto; }
.legend { list-style: none; display: flex; flex-wrap: wrap; gap: 0.25rem 1.25rem; margin: 0.25rem 0 0.5rem; padding: 0; font-size: 0.9rem; }
.legend li { display: flex; align-items: center; gap: 0.4rem; }
.chart { display: block; width: 100%; max-width: 720px; height: auto; }
.chart text { fill: var(--muted); font-size: 11px; }
.grid { stroke: var(--rule); stroke-width: 1; }
.b-pass { fill: var(--pass); }
.b-left { fill: url(#p-left); }
.b-removed { fill: url(#p-removed); }
.b-dry { fill: url(#p-dry); stroke: var(--removed); stroke-width: 1; }
.bar:not(.b-dry) { stroke: var(--bg); stroke-width: 0.75; }
.f-bg { fill: var(--bg); } .f-left { fill: var(--left); } .f-removed { fill: var(--removed); }
.defs { position: absolute; width: 0; height: 0; overflow: hidden; }
dt { font-weight: 600; margin-top: 0.6rem; }
dd { margin: 0; max-width: 44rem; }
footer { margin-top: 2.5rem; }
.controls { display: flex; flex-wrap: wrap; align-items: flex-end; gap: 0.75rem 1.25rem; margin: 1rem 0; }
.controls label { display: flex; flex-direction: column; font-size: 0.85rem; color: var(--muted); }
select, input, button { font: inherit; color: var(--text); background: var(--bg); border: 1px solid var(--rule); padding: 0.25rem 0.5rem; }
button { cursor: pointer; }
button:disabled { cursor: default; color: var(--muted); }
button.sort, button.link { border: 0; padding: 0; background: none; font-weight: inherit; text-align: inherit; }
button.link { text-decoration: underline; text-underline-offset: 2px; }
thead th.num button.sort { text-align: right; }
.hit { fill: transparent; }
.bar-g[role=button] { cursor: pointer; }
.bar-g[role=button]:hover .bar { opacity: 0.8; }
:focus-visible { outline: 2px solid var(--pass); outline-offset: 2px; }
.mark { fill: var(--text); }
.setting { stroke: var(--muted); stroke-width: 1.5; stroke-dasharray: 3 3; }
.trend { fill: none; stroke: var(--text); stroke-width: 1.5; }
.hours th, .hours td { padding: 0.2rem 0.25rem; text-align: center; font-size: 0.75rem; min-width: 1.6rem; }
.hours tbody th { text-align: left; }
.h1 { background: color-mix(in srgb, var(--pass) 15%, var(--bg)); }
.h2 { background: color-mix(in srgb, var(--pass) 30%, var(--bg)); }
.h3 { background: color-mix(in srgb, var(--pass) 50%, var(--bg)); }
.h4 { background: color-mix(in srgb, var(--pass) 85%, var(--bg)); color: var(--bg); }
.csv { margin: 0.5rem 0 0; }
tfoot th, tfoot td { font-weight: 600; border-top: 2px solid var(--text); }
[hidden] { display: none !important; }
@media print {
  body { max-width: none; padding: 0; }
  .controls { display: none; }
  table, .chart { break-inside: avoid; }
}
"#;

/// Fill patterns shared by every chart and legend: dots for left, stripes for removed.
const PATTERNS: &str = r#"<svg class="defs" aria-hidden="true" focusable="false"><defs>
<pattern id="p-left" width="5" height="5" patternUnits="userSpaceOnUse"><rect width="5" height="5" class="f-left"/><circle cx="2.5" cy="2.5" r="1" class="f-bg"/></pattern>
<pattern id="p-removed" width="6" height="6" patternUnits="userSpaceOnUse" patternTransform="rotate(45)"><rect width="6" height="6" class="f-removed"/><rect width="1.5" height="6" class="f-bg"/></pattern>
<pattern id="p-dry" width="6" height="6" patternUnits="userSpaceOnUse" patternTransform="rotate(45)"><rect width="6" height="6" class="f-bg"/><rect width="2" height="6" class="f-removed"/></pattern>
</defs></svg>
"#;

/// `1 day`, `30 days`.
fn day_count(n: u32) -> String {
    format!("{n} {}", if n == 1 { "day" } else { "days" })
}

fn people(n: u64) -> String {
    if n == 1 { "1 person".to_owned() } else { format!("{} people", num(n)) }
}

/// `1234567` as `1,234,567`.
fn num(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (i, ch) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(ch);
    }
    out
}

/// Half up, 100% only when exact (99.5 shows as 99%), above 100 as is.
fn pct(rate: f64) -> String {
    let r = if rate < 100.0 { (rate + 0.5).floor().min(99.0) } else { rate.round() };
    format!("{r:.0}%")
}

/// Plain sentences over the period's totals, shown when scripts are off.
fn summary(t: &DayCounts, pending: u64) -> String {
    if t.total_activity() == 0 && pending == 0 {
        return "Nothing was recorded in this period.".to_owned();
    }
    let mut s = vec![format!("{} joined.", people(t.challenged))];
    if t.total_outcomes() > 0 {
        let removed = t.removed();
        let verb = if removed == 1 { "was" } else { "were" };
        s.push(format!(
            "{} passed, {} {verb} removed and {} left before the deadline.",
            num(t.passed),
            num(removed),
            num(t.left)
        ));
    }
    if t.would_remove() > 0 {
        s.push(format!("In dry run, {} would have been removed.", people(t.would_remove())));
    }
    if let Some(rate) = t.pass_rate_pct() {
        s.push(format!("The pass rate is {}.", pct(rate)));
    }
    if t.overflow > 0 {
        s.push(format!("{} joined while the room was at its pending limit.", people(t.overflow)));
    }
    if pending > 0 {
        s.push(format!("{pending} {} waiting now.", if pending == 1 { "is" } else { "are" }));
    }
    s.join(" ")
}

fn status(r: &RoomReport) -> &'static str {
    match (r.enabled, r.dry_run) {
        (false, _) => "disabled",
        (true, true) => "dry run",
        (true, false) => "active",
    }
}

fn render_definitions(out: &mut String) {
    out.push_str("<h2>Definitions</h2>\n<dl>\n");
    let defs = [
        ("Joins", "People the bot started checking after they joined a watched room."),
        ("Passed", "People who met the room's check before their deadline."),
        ("Left before the deadline", "People who left the room before they passed or were removed."),
        (
            "Removed",
            "Kicked or banned by the bot, plus people removed by someone else. Dry-run removals are counted apart.",
        ),
        ("Waiting", "People inside their time limit when the report was made."),
        (
            "Pass rate",
            "Passed divided by everyone who passed, left or was removed (dry-run removals included). Someone who leaves, comes back and passes counts as both left and passed. A moderator's kick or ban command counts as a removal even if the person was not being checked.",
        ),
        ("Dates", "UTC days. Each outcome counts on the day it happened, which can be after the day of the join."),
    ];
    for (term, text) in defs {
        let _ = writeln!(out, "<dt>{term}</dt><dd>{text}</dd>");
    }
    out.push_str("</dl>\n");
}

pub(super) fn render(spec: &ReportSpec) -> String {
    let start_day = spec.end_day - i64::from(spec.days) + 1;
    let prev_start = start_day - i64::from(spec.days);

    let mut totals = DayCounts::default();
    let mut pending: u64 = 0;
    for r in &spec.rooms {
        pending = pending.saturating_add(u64::try_from(r.pending).unwrap_or(u64::MAX));
        for c in r.daily.range(start_day..=spec.end_day).map(|(_, c)| c) {
            totals.merge(c);
        }
    }
    let first = spec.data_start.unwrap_or(start_day);
    let scope = html_escape(&spec.scope_title);
    let room_count = if spec.rooms.len() == 1 { "1 room".to_owned() } else { format!("{} rooms", spec.rooms.len()) };

    let mut out = String::with_capacity(16_384);
    let _ = write!(
        out,
        "<!DOCTYPE html>
<html lang=\"en\">
<head>
<meta charset=\"utf-8\">
<meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">
<meta name=\"referrer\" content=\"no-referrer\">
<meta http-equiv=\"Content-Security-Policy\" content=\"default-src 'none'; style-src 'unsafe-inline'; script-src '{SCRIPT_HASH}'\">
<title>Hallpass report: {scope}</title>
<style>{STYLE}</style>
</head>
<body>
{PATTERNS}<main>
<h1>Hallpass report: {scope}</h1>
<p class=\"meta\">{} to {} ({}, UTC). {room_count}. Generated {}.</p>
",
        format_day(start_day),
        format_day(spec.end_day),
        day_count(spec.days),
        format_utc_timestamp(spec.generated_at_ms),
    );
    out.push_str(EXPLORER);
    out.push_str("<div id=\"static\">\n");
    let mut text = summary(&totals, pending);
    if first > start_day {
        let _ = write!(text, " Counts start {}.", format_day(first));
    }
    let _ = writeln!(out, "<p>{text}</p>");

    out.push_str("<p>Charts, tables and CSV downloads need JavaScript: open this file in a web browser with it on.</p>\n</div>\n");

    render_definitions(&mut out);
    let _ = write!(
        out,
        "<footer>{}</footer>\n</main>\n<script type=\"application/json\" id=\"report-data\">{}</script>\n<script>{SCRIPT}</script>\n</body>\n</html>\n",
        html_escape(&commands::version_line()),
        report_data(spec, if i64::from(spec.days) <= COMPARE_MAX_DAYS { prev_start } else { start_day }, start_day)
    );
    out
}

/// Data for `report.js`: per room, `[day - base, counts...]` for each active day, trailing zeros cut.
/// `<` becomes `\u003c`, so room text cannot close the script element.
fn report_data(spec: &ReportSpec, base: i64, start_day: i64) -> String {
    let rooms: Vec<serde_json::Value> = spec
        .rooms
        .iter()
        .map(|r| {
            let rows: Vec<Vec<i64>> = r
                .daily
                .range(base..=spec.end_day)
                .filter(|(_, c)| c.any())
                .map(|(&day, c)| {
                    let vals = c.values();
                    let used = vals.iter().rposition(|v| *v > 0).map_or(0, |i| i + 1);
                    let mut row = vec![day - base];
                    row.extend(vals[..used].iter().map(|v| i64::try_from(*v).unwrap_or(i64::MAX)));
                    row
                })
                .collect();
            serde_json::json!({
                "id": r.room_id,
                "title": r.display_title(),
                "status": status(r),
                "check": format!("{}, {}", r.mode, r.timeout),
                "pending": r.pending,
                "first": r.first,
                "d": rows,
                "h": r.hours,
                "rep": r.repeats,
            })
        })
        .collect();
    let data = serde_json::json!({
        "kinds": KINDS,
        "base": base,
        "start": start_day,
        "end": spec.end_day,
        "first": spec.data_start,
        "rep": spec.repeats,
        "scope": spec.scope_title,
        "rooms": rooms,
    });
    data.to_string().replace('<', "\\u003c")
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn room(id: &str, label: Option<&str>, daily: BTreeMap<i64, DayCounts>) -> RoomReport {
        RoomReport {
            room_id: id.into(),
            label: label.map(Into::into),
            short_name: None,
            enabled: true,
            dry_run: false,
            mode: "any".into(),
            timeout: "5m".into(),
            pending: 0,
            first: daily.keys().next().copied(),
            daily,
            hours: Vec::new(),
            repeats: [0, 0],
        }
    }

    fn day(kinds: &[(&str, u64)]) -> DayCounts {
        let mut c = DayCounts::default();
        for (k, n) in kinds {
            c.add(k, *n);
        }
        c
    }

    /// Counts start at the earliest row of any room; repeats are summed.
    fn spec(days: u32, rooms: Vec<RoomReport>) -> ReportSpec {
        let data_start = rooms.iter().filter_map(|r| r.daily.keys().next().copied()).min();
        let repeats = rooms.iter().fold([0, 0], |a, r| [a[0] + r.repeats[0], a[1] + r.repeats[1]]);
        ReportSpec {
            generated_at_ms: 20_800 * 86_400_000,
            end_day: 20_800,
            days,
            scope_title: "Scope".into(),
            rooms,
            data_start,
            repeats,
        }
    }

    /// The page without the trailing data and script elements.
    fn page(html: &str) -> &str {
        html.split("<script type=").next().unwrap()
    }

    #[test]
    fn civil_date_and_timestamp_formatting() {
        assert_eq!(format_day(0), "1970-01-01");
        assert_eq!(format_day(11_016), "2000-02-29");
        assert_eq!(format_day(19_782), "2024-02-29");
        assert_eq!(format_day(20_800), "2026-12-13");
        assert_eq!(format_utc_timestamp(20_800 * 86_400_000 + 3_660_000), "2026-12-13 01:01 UTC");
    }

    #[test]
    fn filename_sanitizes_room_slug() {
        assert_eq!(filename(20_800, None), "hallpass-stats-2026-12-13.html");
        assert_eq!(filename(20_800, Some("Lobby / General!")), "hallpass-stats-lobby-general-2026-12-13.html");
        assert_eq!(filename(20_800, Some("!!!")), "hallpass-stats-2026-12-13.html");
    }

    #[test]
    fn render_escapes_untrusted_room_text() {
        let mut r = room(
            "!abc:example.org",
            Some("<img src=x onerror=alert(1)> & \"quoted\""),
            BTreeMap::from([(20_800, day(&[("passed", 2)]))]),
        );
        r.short_name = Some("<b>bold</b>".into());
        let mut s = spec(7, vec![r]);
        s.scope_title = "<script>alert('xss')</script>".into();
        let full = render(&s);
        let html = page(&full);
        assert!(!html.contains("<script>"));
        assert!(!html.contains("<img src=x"));
        assert!(!html.contains("<b>bold</b>"));
        assert!(html.contains("&lt;script&gt;alert(&#39;xss&#39;)&lt;/script&gt;"));
    }

    #[test]
    fn page_without_scripts_has_a_summary_of_the_window_and_definitions() {
        let html = render(&spec(30, vec![]));
        assert!(html.contains("<p>Nothing was recorded in this period.</p>"), "{html}");

        let mut a = room(
            "!a:x",
            None,
            BTreeMap::from([
                (20_700, day(&[("kicked", 5)])),
                (20_799, day(&[("challenged", 5), ("passed", 4), ("kicked", 1), ("overflow", 1)])),
            ]),
        );
        a.pending = 2;
        let b = room("!b:x", None, BTreeMap::from([(20_800, day(&[("challenged", 2), ("would_kick", 1)]))]));
        let html = render(&spec(7, vec![a, b]));
        assert!(
            html.contains(
                "<p>7 people joined. 4 passed, 1 was removed and 0 left before the deadline. In dry run, 1 person would \
                 have been removed. The pass rate is 67%. 1 person joined while the room was at its pending limit. 2 are \
                 waiting now.</p>"
            ),
            "{html}"
        );
        let html = render(&spec(7, vec![room("!c:x", None, BTreeMap::from([(20_797, day(&[("passed", 1)]))]))]));
        assert!(html.contains(" Counts start 2026-12-10.</p>") && html.contains("<dt>Pass rate</dt>"), "{html}");
    }

    #[test]
    fn overflow_not_double_counted_in_total_outcomes() {
        let c = day(&[("overflow", 10), ("kicked", 10)]);
        assert_eq!(c.total_outcomes(), 10);
    }

    #[test]
    fn script_hash_matches() {
        use base64::Engine as _;
        use sha2::Digest as _;
        let hash = base64::engine::general_purpose::STANDARD.encode(sha2::Sha256::digest(SCRIPT.as_bytes()));
        assert_eq!(SCRIPT_HASH, format!("sha256-{hash}"), "update SCRIPT_HASH after editing report.js");
    }

    #[test]
    fn report_data_is_safe_inside_a_script_element() {
        let mut r =
            room("!a:x", Some("</script><script>alert(1)</script>"), BTreeMap::from([(20_800, day(&[("passed", 2)]))]));
        r.daily.insert(20_790, day(&[("challenged", 1)]));
        let html = render(&spec(7, vec![r]));
        let data = html.split("id=\"report-data\">").nth(1).unwrap().split("</script>").next().unwrap();
        assert!(!data.contains('<'), "{data}");
        let v: serde_json::Value = serde_json::from_str(data).unwrap();
        assert_eq!(v["rooms"][0]["title"], "</script><script>alert(1)</script>");
        // base = 20_800 - 13; rows are [offset, counts in KINDS order] with trailing zeros cut.
        assert_eq!(v["base"], 20_787);
        assert_eq!(v["rooms"][0]["d"], serde_json::json!([[3, 1], [13, 0, 2]]));
        assert_eq!(html.matches("<script>").count(), 1);
    }

    #[test]
    fn settings_only_day_is_kept_and_long_reports_start_data_at_the_window() {
        let daily = BTreeMap::from([(20_799, day(&[("passed", 1)])), (20_800, day(&[("settings_changed", 1)]))]);
        let data = |html: &str| -> serde_json::Value {
            let d = html.split("id=\"report-data\">").nth(1).unwrap().split("</script>").next().unwrap();
            serde_json::from_str(d).unwrap()
        };
        let html = render(&spec(7, vec![room("!a:x", None, daily.clone())]));
        assert_eq!(data(&html)["rooms"][0]["d"].as_array().unwrap().len(), 2, "the settings-only day stays");
        // Over COMPARE_MAX_DAYS the period before is not loaded, so the data starts at the window.
        let v = data(&render(&spec(365, vec![room("!a:x", None, daily)])));
        assert_eq!((v["base"].clone(), v["start"].clone()), (serde_json::json!(20_436), serde_json::json!(20_436)));
    }

    #[test]
    fn pass_times_and_setting_changes_are_counted() {
        assert_eq!(
            [0, 30_000, 30_001, 61_000, 3_600_000, 3_600_001].map(pass_time_kind),
            ["pass_30s", "pass_30s", "pass_1m", "pass_2m", "pass_1h", "pass_more"]
        );
        let c = day(&[("pass_1m", 2), ("pass_more", 1), ("settings_changed", 3)]);
        assert_eq!((c.pass_times, c.settings_changed), ([0, 2, 0, 0, 0, 0, 0, 1], 3));
        assert_eq!(c.total_activity(), 0, "neither counts as joiner activity");
    }

    /// Sample report for `tests/report_js.mjs` (`just report-js`): writes `$REPORT_SAMPLE`.
    #[test]
    #[ignore = "writes a file; run by just report-js"]
    fn write_report_sample() {
        let mk = |id: &str, label: &str, seed: u64, days: i64| {
            let mut daily = BTreeMap::new();
            for o in 0..days {
                let s = (seed * 7 + u64::try_from(o).unwrap() * 5) % 13;
                let mut c = day(&[
                    ("challenged", s + 2),
                    ("passed", s),
                    ("left", s % 3),
                    ("kicked", s % 4),
                    ("timed_out", s % 4),
                    ("wrong_answers", s % 5),
                    ("pass_30s", s / 2),
                    ("pass_2m", s - s / 2),
                ]);
                if o == 3 {
                    c.add("challenged", 60);
                    c.add("kicked", 46);
                    c.add("overflow", 6);
                }
                if o == 10 {
                    c.add("settings_changed", 1);
                }
                daily.insert(20_800 - o, c);
            }
            let mut r = room(id, Some(label), daily);
            r.hours = (0..168u64).map(|i| (i % 24 + seed) % 9 * (1 + i / 24 % 3)).collect();
            r.repeats = [seed, 1];
            r.pending = usize::try_from(seed).unwrap();
            r
        };
        let rooms = vec![mk("!a:example.org", "=cmd|' /C calc'!A0", 1, 120), mk("!b:example.org", "Offtopic", 3, 60)];
        let mut s = spec(90, rooms);
        s.scope_title = "All watched rooms".into();
        std::fs::write(std::env::var("REPORT_SAMPLE").unwrap(), render(&s)).unwrap();
    }

    #[test]
    fn numbers_get_thousands_separators() {
        assert_eq!([0, 999, 1_000, 2_396, 1_234_567].map(num), ["0", "999", "1,000", "2,396", "1,234,567"]);
        assert_eq!(people(2_396), "2,396 people");
    }

    #[test]
    fn removed_sums_bot_and_other_removals() {
        let c = day(&[("kicked", 2), ("banned", 3), ("removed_by_other", 4), ("would_kick", 5), ("overflow", 6)]);
        assert_eq!(c.removed(), 9);
        assert_eq!(c.would_remove(), 5);
    }

    #[test]
    fn percentages_round_half_up_and_show_100_only_when_exact() {
        assert_eq!([0.0, 0.5, 2.5, 49.4, 99.4, 99.5, 99.99].map(pct), ["0%", "1%", "3%", "49%", "99%", "99%", "99%"]);
        assert_eq!(pct(100.0), "100%");
    }

    #[test]
    fn large_multi_room_report_compacts_under_attachment_budget() {
        let end_day = 20_800;
        let rooms: Vec<RoomReport> = (0..100)
            .map(|i| {
                let daily =
                    (0..365).map(|o| (end_day - o, day(&[("challenged", 5), ("passed", 4), ("kicked", 1)]))).collect();
                room(&format!("!r{i}:example.org"), Some(&format!("Room {i}")), daily)
            })
            .collect();
        let html = render(&spec(365, rooms));
        assert!(html.len() < 2_500_000, "html len = {}", html.len());
        assert!(html.len() < crate::actions::MAX_ATTACHMENT_BYTES);
    }
}
