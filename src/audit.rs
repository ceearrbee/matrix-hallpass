// SPDX-License-Identifier: AGPL-3.0-or-later
//! The audit trail: every decision goes to `tracing` (target `audit`) and, if a log
//! room is set, to that room in batches, so a raid cannot flood it.

use std::time::Duration;

use matrix_sdk::ruma::{OwnedRoomId, RoomId, UserId};
use tokio::sync::{mpsc, oneshot};

use crate::actions::Actions;

const CHANNEL: usize = 10_000;
const MAX_BYTES: usize = 16_000;
/// Lines posted per flush; the rest are counted, and stay in the service log.
const MAX_LINES_PER_FLUSH: usize = 120;

pub fn html_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(c),
        }
    }
    out
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Level {
    Info,
    Warn,
    Error,
}

/// One log-room line, built by [`Audit::log`] and posted by [`Audit::post`].
pub struct Line {
    plain: String,
    html: String,
}

enum Msg {
    Line(Line),
    SetRoom(Option<OwnedRoomId>),
    /// Post what is buffered now, then answer.
    Flush(oneshot::Sender<()>),
}

#[derive(Clone)]
pub struct Audit {
    tx: Option<mpsc::Sender<Msg>>,
}

impl Audit {
    /// A no-op audit handler that writes to `tracing` only.
    pub fn noop() -> Self {
        Audit { tx: None }
    }

    /// Start the log-room writer. If `actions` is `Some`, spawns the writer task.
    /// `room` is optional; when `None`, audit lines remain in the service log
    /// until a room is dynamically configured with [`Audit::set_room`].
    pub fn start(actions: Option<Actions>, room: Option<OwnedRoomId>, every: Duration) -> Self {
        let Some(actions) = actions else {
            return Self::noop();
        };
        let (tx, rx) = mpsc::channel(CHANNEL);
        tokio::spawn(writer(rx, actions, room, every));
        Audit { tx: Some(tx) }
    }

    /// Update the audit log room dynamically.
    pub fn set_room(&self, room: Option<OwnedRoomId>) {
        if let Some(tx) = &self.tx
            && tx.try_send(Msg::SetRoom(room)).is_err()
        {
            tracing::warn!("audit queue full; failed to set log room");
        }
    }

    /// Hand every line recorded so far to [`Actions`] (at shutdown). The notices
    /// themselves are sent by `Actions` tasks; see [`Actions::drain`].
    pub async fn flush(&self) {
        let Some(tx) = &self.tx else { return };
        let (done, wait) = oneshot::channel();
        if tx.send(Msg::Flush(done)).await.is_ok() {
            let _ = wait.await;
        }
    }

    /// Record an action with optional room label. `detail` must not carry message bodies or secrets.
    pub fn record_with_label(
        &self,
        level: Level,
        action: &str,
        room: Option<(&RoomId, Option<&str>)>,
        user: Option<&UserId>,
        detail: &str,
    ) {
        if let Some(line) = self.log(level, action, room, user, detail) {
            self.post(line);
        }
    }

    /// Write the service-log line now. The log-room line is returned for [`Audit::post`], so
    /// a caller can hold it back; `None` for a no-op audit.
    pub fn log(
        &self,
        level: Level,
        action: &str,
        room: Option<(&RoomId, Option<&str>)>,
        user: Option<&UserId>,
        detail: &str,
    ) -> Option<Line> {
        let detail = crate::text::truncate(detail, 4096);
        let room_s = room.map_or("-", |(r, _)| r.as_str());
        let user_s = user.map_or("-", UserId::as_str);
        match level {
            Level::Info => tracing::info!(target: "audit", action, room = room_s, user = user_s, detail),
            Level::Warn => tracing::warn!(target: "audit", action, room = room_s, user = user_s, detail),
            Level::Error => tracing::error!(target: "audit", action, room = room_s, user = user_s, detail),
        }
        self.tx.as_ref()?;
        let tag = match level {
            Level::Info => "",
            Level::Warn => "[warn] ",
            Level::Error => "[error] ",
        };
        let mut plain = format!("{tag}{action}");
        if let Some(u) = user {
            plain.push(' ');
            plain.push_str(u.as_str());
        }
        if let Some((r, label)) = room {
            plain.push_str(" in ");
            plain.push_str(r.as_str());
            if let Some(lbl) = label.filter(|l| !l.is_empty()) {
                plain.push_str(" (");
                plain.push_str(lbl);
                plain.push(')');
            }
        }
        if !detail.is_empty() {
            plain.push_str(": ");
            plain.push_str(detail);
        }

        let mut html = String::new();
        match level {
            Level::Warn => {
                html.push_str("<b>[Warning]</b> ");
                html.push_str(&html_escape(action));
            }
            Level::Error => {
                html.push_str("<b>[Error]</b> ");
                html.push_str(&html_escape(action));
            }
            Level::Info => match action {
                "passed" => html.push_str("<b>[Passed]</b>"),
                "kicked" => html.push_str("<b>[Kicked]</b>"),
                "banned" => html.push_str("<b>[Banned]</b>"),
                "watching" => html.push_str("<b>[Watching]</b>"),
                "watching (dry run)" => html.push_str("<b>[Watching (dry run)]</b>"),
                "powers ok" => html.push_str("<b>[Powers OK]</b>"),
                "nick" => html.push_str("<b>[Nick]</b>"),
                "would kick" => html.push_str("<b>[Would kick]</b>"),
                "would ban" => html.push_str("<b>[Would ban]</b>"),
                _ => {
                    html.push_str("<b>[");
                    html.push_str(&html_escape(action));
                    html.push_str("]</b>");
                }
            },
        }
        if let Some(u) = user {
            html.push_str(" <code>");
            html.push_str(&html_escape(u.as_str()));
            html.push_str("</code>");
        }
        if let Some((r, label)) = room {
            html.push_str(" in ");
            if let Some(lbl) = label.filter(|l| !l.is_empty()) {
                html.push_str("<b>");
                html.push_str(&html_escape(lbl));
                html.push_str("</b> (<code>");
                html.push_str(&html_escape(r.as_str()));
                html.push_str("</code>)");
            } else {
                html.push_str("<code>");
                html.push_str(&html_escape(r.as_str()));
                html.push_str("</code>");
            }
        }
        if !detail.is_empty() {
            html.push_str(": ");
            html.push_str(&html_escape(detail));
        }

        Some(Line { plain, html })
    }

    /// Queue a line for the log room.
    pub fn post(&self, line: Line) {
        if let Some(tx) = &self.tx
            && tx.try_send(Msg::Line(line)).is_err()
        {
            tracing::warn!("audit queue full; a log-room line was dropped (the service log has it)");
        }
    }

    /// Record an action. `detail` must not carry message bodies or secrets.
    pub fn record(&self, level: Level, action: &str, room: Option<&RoomId>, user: Option<&UserId>, detail: &str) {
        self.record_with_label(level, action, room.map(|r| (r, None)), user, detail);
    }
}

async fn writer(mut rx: mpsc::Receiver<Msg>, actions: Actions, mut room: Option<OwnedRoomId>, every: Duration) {
    let mut buf: Vec<(String, String)> = Vec::new();
    let mut dropped = 0usize;
    let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + every, every);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            msg = rx.recv() => {
                match msg {
                    None => {
                        flush(&mut buf, &mut dropped, &actions, room.as_ref());
                        return;
                    }
                    Some(Msg::Flush(done)) => {
                        flush(&mut buf, &mut dropped, &actions, room.as_ref());
                        let _ = done.send(());
                    }
                    Some(Msg::SetRoom(new_room)) => {
                        if room != new_room {
                            flush(&mut buf, &mut dropped, &actions, room.as_ref());
                            room = new_room;
                            if room.is_none() {
                                buf.clear();
                                dropped = 0;
                            }
                        }
                    }
                    Some(Msg::Line(Line { plain, html })) => {
                        if room.is_some() {
                            if buf.len() < MAX_LINES_PER_FLUSH {
                                buf.push((plain, html));
                            } else {
                                dropped += 1;
                            }
                        }
                    }
                }
            }
            _ = tick.tick() => flush(&mut buf, &mut dropped, &actions, room.as_ref()),
        }
    }
}

fn flush(buf: &mut Vec<(String, String)>, dropped: &mut usize, actions: &Actions, room: Option<&OwnedRoomId>) {
    let Some(room) = room else {
        buf.clear();
        *dropped = 0;
        return;
    };
    if *dropped > 0 {
        let msg = format!("… and {dropped} more (see the service log)");
        buf.push((msg.clone(), msg));
        *dropped = 0;
    }
    if buf.is_empty() {
        return;
    }
    let mut plain_body = String::new();
    let mut html_body = String::new();
    for (plain, html) in buf.drain(..) {
        // A single oversized line goes out alone (well under the 64 KiB event limit).
        if !plain_body.is_empty()
            && (plain_body.len() + plain.len() + 1 > MAX_BYTES || html_body.len() + html.len() + 5 > MAX_BYTES)
        {
            actions.notice_html(room.clone(), std::mem::take(&mut plain_body), Some(std::mem::take(&mut html_body)));
        }
        if !plain_body.is_empty() {
            plain_body.push('\n');
        }
        plain_body.push_str(&plain);

        if !html_body.is_empty() {
            html_body.push_str("<br>\n");
        }
        html_body.push_str(&html);
    }
    if !plain_body.is_empty() {
        actions.notice_html(room.clone(), plain_body, Some(html_body));
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn test_html_escape() {
        assert_eq!(html_escape("a & b < c > d \" e ' f"), "a &amp; b &lt; c &gt; d &quot; e &#39; f");
    }

    #[tokio::test]
    async fn oversized_line_sends_no_empty_notice() {
        let (actions, rec) = Actions::recording("@bot:example.org".try_into().unwrap());
        let r: OwnedRoomId = "!r:example.org".try_into().unwrap();
        let mut buf = vec![("a".repeat(100), "<".repeat(MAX_BYTES))];
        flush(&mut buf, &mut 0, &actions, Some(&r));
        assert_eq!(rec.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn dynamic_set_room_flushes_to_old_room() {
        let (actions, rec) = Actions::recording("@bot:example.org".try_into().unwrap());
        let r1: OwnedRoomId = "!r1:example.org".try_into().unwrap();
        let r2: OwnedRoomId = "!r2:example.org".try_into().unwrap();

        let audit = Audit::start(Some(actions), Some(r1.clone()), Duration::from_secs(3600));
        audit.record(Level::Info, "test_action_1", None, None, "msg1");

        // Switching room flushes buffered records to r1
        audit.set_room(Some(r2.clone()));
        audit.flush().await;

        audit.record(Level::Info, "test_action_2", None, None, "msg2");
        audit.flush().await;

        // Switching to None flushes or drops
        audit.set_room(None);
        audit.flush().await;

        audit.record(Level::Info, "test_action_3", None, None, "msg3");
        audit.flush().await;

        let requests = rec.lock().unwrap().clone();
        assert_eq!(requests.len(), 2);
        match &requests[0] {
            crate::actions::Request::Notice { room, body, .. } => {
                assert_eq!(room, &r1);
                assert!(body.contains("test_action_1"));
            }
            other => panic!("expected notice request, got {other:?}"),
        }
        match &requests[1] {
            crate::actions::Request::Notice { room, body, .. } => {
                assert_eq!(room, &r2);
                assert!(body.contains("test_action_2"));
            }
            other => panic!("expected notice request, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn custom_action_label_html_formatting() {
        let (actions, rec) = Actions::recording("@bot:example.org".try_into().unwrap());
        let r: OwnedRoomId = "!r:example.org".try_into().unwrap();
        let audit = Audit::start(Some(actions), Some(r.clone()), Duration::from_secs(3600));

        audit.record_with_label(Level::Info, "raid over", Some((&r, Some("Lobby"))), None, "all calm");
        audit.flush().await;

        let requests = rec.lock().unwrap().clone();
        assert_eq!(requests.len(), 1);
        match &requests[0] {
            crate::actions::Request::Notice { room, body, html } => {
                assert_eq!(room, &r);
                assert_eq!(body, "raid over in !r:example.org (Lobby): all calm");
                assert_eq!(
                    html.as_deref(),
                    Some("<b>[raid over]</b> in <b>Lobby</b> (<code>!r:example.org</code>): all calm")
                );
            }
            other => panic!("expected Notice, got {other:?}"),
        }
    }

    /// The log room shows these actions under their own tags.
    #[tokio::test]
    async fn join_power_and_nick_lines_have_readable_tags() {
        let (actions, rec) = Actions::recording("@bot:example.org".try_into().unwrap());
        let r: OwnedRoomId = "!r:example.org".try_into().unwrap();
        let u: matrix_sdk::ruma::OwnedUserId = "@u:example.org".try_into().unwrap();
        let audit = Audit::start(Some(actions), Some(r.clone()), Duration::from_secs(3600));
        for (action, tag) in [
            ("watching", "[Watching]"),
            ("watching (dry run)", "[Watching (dry run)]"),
            ("powers ok", "[Powers OK]"),
            ("nick", "[Nick]"),
            ("would kick", "[Would kick]"),
            ("would ban", "[Would ban]"),
        ] {
            audit.record_with_label(Level::Info, action, Some((&r, Some("Apple"))), Some(&u), "detail");
            audit.flush().await;
            let requests = std::mem::take(&mut *rec.lock().unwrap());
            let [crate::actions::Request::Notice { body, html, .. }] = &requests[..] else {
                panic!("expected one notice, got {requests:?}");
            };
            assert_eq!(body, &format!("{action} @u:example.org in !r:example.org (Apple): detail"));
            let html = html.as_deref().unwrap();
            assert!(html.starts_with(&format!("<b>{tag}</b> <code>@u:example.org</code> in <b>Apple</b>")), "{html}");
        }
    }

    #[tokio::test]
    async fn queue_saturation_and_drop_count() {
        let (actions, rec) = Actions::recording("@bot:example.org".try_into().unwrap());
        let r: OwnedRoomId = "!r:example.org".try_into().unwrap();
        let audit = Audit::start(Some(actions), Some(r.clone()), Duration::from_secs(3600));

        for i in 0..(MAX_LINES_PER_FLUSH + 10) {
            audit.record(Level::Info, "passed", Some(&r), None, &format!("user_{i}"));
        }
        audit.flush().await;

        let requests = rec.lock().unwrap().clone();
        assert!(!requests.is_empty());
        let mut saw_drop_notice = false;
        let mut total_lines = 0;
        for req in &requests {
            if let crate::actions::Request::Notice { body, .. } = req {
                for line in body.lines() {
                    total_lines += 1;
                    if line.contains("… and 10 more (see the service log)") {
                        saw_drop_notice = true;
                    }
                }
            }
        }
        assert!(saw_drop_notice);
        assert_eq!(total_lines, MAX_LINES_PER_FLUSH + 1);
    }

    #[tokio::test]
    async fn oversized_detail_with_special_chars_truncates_cleanly() {
        let (actions, rec) = Actions::recording("@bot:example.org".try_into().unwrap());
        let r: OwnedRoomId = "!r:example.org".try_into().unwrap();
        let audit = Audit::start(Some(actions), Some(r.clone()), Duration::from_secs(3600));

        let chunk = "<&>🦀🎉";
        let detail = chunk.repeat(1000);
        audit.record(Level::Info, "kicked", Some(&r), None, &detail);
        audit.flush().await;

        let requests = rec.lock().unwrap().clone();
        assert_eq!(requests.len(), 1);
        let crate::actions::Request::Notice { html, .. } = &requests[0] else {
            panic!("expected Notice");
        };
        let html_str = html.as_ref().expect("html expected");

        assert!(!html_str.contains("<&>"));
        assert!(html_str.contains("&lt;&amp;&gt;🦀🎉"));
        for (i, _) in html_str.match_indices('&') {
            let slice = &html_str[i..];
            let end = slice.find(';').expect("unterminated entity");
            let entity = &slice[..=end];
            assert!(matches!(entity, "&amp;" | "&lt;" | "&gt;" | "&quot;" | "&#39;"), "unexpected entity: {entity}");
        }
    }
}
