// SPDX-License-Identifier: AGPL-3.0-or-later

//! Command handling: authorisation, rate limits and every `.hallpass` command.

use super::report::{
    RoomOverview, format_policy_lines, format_room_block, format_stats_line, join_rule_name, one_line,
};
#[allow(clippy::wildcard_imports)] // part of the engine; shares its imports and types
use super::*;

const MAX_BUCKETS: usize = 10_000;
/// Room names and aliases that remote users control are cut to this many bytes in replies.
const MAX_ROOM_TEXT: usize = 80;
const SAVE_FAILED: &str = "could not save the setting";

impl Engine {
    /// A command's database write; a failure becomes the `DB_FAILED` reply.
    fn write_cmd<T>(&mut self, f: impl FnOnce(&Store) -> Result<T, crate::store::StoreError>) -> Result<T, String> {
        self.try_write(f).ok_or_else(|| DB_FAILED.to_owned())
    }

    /// A command's database read; a failure becomes the `DB_FAILED` reply.
    fn read_cmd<T>(&mut self, r: Result<T, crate::store::StoreError>) -> Result<T, String> {
        r.map_err(|e| {
            self.record_db_err(&e);
            self.check_tx(&e);
            DB_FAILED.to_owned()
        })
    }

    pub(super) fn rate_ok(&mut self, user: &UserId) -> bool {
        const CAPACITY: f64 = 5.0;
        const PER_SEC: f64 = 0.5;
        let now = Instant::now();
        if self.buckets.len() >= MAX_BUCKETS {
            self.prune_buckets(now);
            if self.buckets.len() >= MAX_BUCKETS && !self.buckets.contains_key(user) {
                return false;
            }
        }
        let b = self.buckets.entry(user.to_owned()).or_insert(Bucket { tokens: CAPACITY, at: now });
        b.tokens = (b.tokens + now.duration_since(b.at).as_secs_f64() * PER_SEC).min(CAPACITY);
        b.at = now;
        if b.tokens >= 1.0 {
            b.tokens -= 1.0;
            true
        } else {
            false
        }
    }

    /// Forget users idle for a minute: their buckets are full again anyway.
    pub(super) fn prune_buckets(&mut self, now: Instant) {
        self.buckets.retain(|_, b| now.duration_since(b.at) < Duration::from_secs(60));
    }

    pub(super) fn resolve_room(&self, r: &RoomRef) -> Option<OwnedRoomId> {
        match r {
            RoomRef::Id(id) => self.is_watched(id).then(|| id.clone()),
            RoomRef::Name(name) => self.cfg.room_by_name(name).map(|r| r.id.clone()).filter(|id| self.is_watched(id)),
            RoomRef::Alias(alias) => self
                .watched_rooms()
                .into_iter()
                .find(|id| {
                    self.actions.client().and_then(|c| c.get_room(id)).is_some_and(|room| {
                        // Only the canonical alias: alt aliases are not verified.
                        room.canonical_alias().as_ref() == Some(alias)
                    })
                })
                .cloned(),
        }
    }

    pub(super) async fn authorised(&mut self, user: &UserId, room: Option<&RoomId>, target: Option<&RoomId>) -> bool {
        if self.cfg.is_admin(user) {
            return true;
        }
        let Some(room) = room else { return false };
        if self.cfg.bot.is_control_room(room) {
            let Some(target_room) = target else { return false };
            self.power_of(target_room, user).await.is_ok_and(|p| p.at_least(self.cfg.bot.command_power_level))
        } else if self.is_watched(room) {
            self.power_of(room, user).await.is_ok_and(|p| p.at_least(self.cfg.bot.command_power_level))
        } else {
            false
        }
    }

    pub(super) async fn on_command(&mut self, ev: &MessageEv, parsed: Result<Parsed, String>) {
        // The bucket is checked first, so floods of commands from anyone cost a hash
        // lookup, not a power-level read.
        // Admins skip it: a raid filling the bucket map must not lock them out.
        if !self.cfg.is_admin(&ev.sender) && !self.rate_ok(&ev.sender) {
            return;
        }
        self.refresh_room_label(&ev.room);
        let in_control = self.cfg.bot.is_control_room(&ev.room);
        let in_watched = self.is_watched(&ev.room);
        let here = in_watched.then(|| ev.room.clone());
        // `admin_room_only` keeps commands out of DMs and unwatched rooms. A watched
        // room still takes commands about itself; global ones are refused below.
        let allowed_here =
            in_control || in_watched || !self.cfg.bot.admin_room_only || !self.cfg.bot.has_control_room();

        let (parsed, target) = match parsed {
            Ok(p) => match p.room.as_ref().map(|r| self.resolve_room(r)) {
                Some(None) => (
                    Err(format!(
                        "that room is not watched by this bot; `{} rooms` lists the watched rooms",
                        self.cfg.bot.command_prefix
                    )),
                    here,
                ),
                Some(id) => (Ok(p), id),
                // In the control room with one watched room, commands are about that room.
                None if in_control && takes_room(&p.cmd) => {
                    let only = self.watched_rooms();
                    let target = if only.len() == 1 { Some(only[0].clone()) } else { here };
                    (Ok(p), target)
                }
                None => (Ok(p), here),
            },
            Err(msg) => (Err(msg), here),
        };
        if let Some(t) = target.as_deref() {
            self.refresh_room_label(t);
        }
        // Unauthorised senders get no reply at all, so the bot cannot be used to spam.
        let authed = self.authorised(&ev.sender, Some(&ev.room), target.as_deref()).await;
        // Only authorised commands enter the replay list, so strangers cannot fill it.
        if authed && !self.first_time_command(&ev.event_id) {
            return;
        }
        let parsed = match parsed {
            Ok(p) => p,
            Err(msg) => {
                if authed && allowed_here {
                    self.notice(ev.room.clone(), msg, None);
                }
                return;
            }
        };
        if !allowed_here {
            if authed {
                self.audit_record(
                    Level::Warn,
                    "command ignored",
                    Some(&ev.room),
                    Some(&ev.sender),
                    "admin_room_only is enabled; run commands in the control room",
                );
            }
            return;
        }
        let help_in_control = !authed
            && in_control
            && matches!(parsed.cmd, Cmd::Help)
            && self.power_of(&ev.room, &ev.sender).await.is_ok_and(|p| p.at_least(self.cfg.bot.command_power_level));
        if !authed && !help_in_control {
            tracing::debug!(user = %ev.sender, room = %ev.room, "ignored command from unauthorised user");
            return;
        }

        // From a watched room, act only on that room: a reply would show another
        // room's state to this room's members.
        let is_cross_or_global = target.as_ref().is_some_and(|t| *t != ev.room) || is_global(&parsed.cmd);
        if in_watched && !in_control && is_cross_or_global {
            self.notice(ev.room.clone(), "run commands for other rooms in the control room".into(), None);
            return;
        }

        let reply: Reply = match self.execute(&ev.sender, parsed.cmd, target, &ev.room).await {
            Ok(r) => r,
            Err(s) => Reply::plain(s),
        };
        if let Some(att) = reply.attachment {
            self.send(Outgoing::Attachment {
                room: ev.room.clone(),
                filename: att.filename,
                content_type: att.content_type,
                data: att.data,
            });
        }
        if !reply.plain.is_empty() {
            self.notice(ev.room.clone(), reply.plain, reply.html);
        }
        for more in reply.more {
            self.notice(ev.room.clone(), more.plain, more.html);
        }
    }

    pub(super) async fn moderate_user(
        &mut self,
        target: Option<&RoomId>,
        user: OwnedUserId,
        actor: &UserId,
        ban: bool,
        from: &RoomId,
    ) -> Result<Reply, String> {
        let room = self.need_room(target.map(ToOwned::to_owned))?;
        let key = (room, user);
        if key.1 == self.bot {
            return Err("cannot moderate the bot itself".to_owned());
        }
        if self.cfg.is_admin(&key.1) {
            return Err("cannot moderate a bot admin".to_owned());
        }
        self.check_mod_power(&key.0, actor, &key.1, ban).await?;
        let policy = self.policy(&key.0);
        let dry = self.cfg.dry(&policy);
        // Without the room's redact level the moderator cannot have the messages redacted through the bot.
        let withhold = policy.redact_on_removal && !self.may_redact(&key.0, actor).await;
        let prefix = if dry { "(dry-run) " } else { "" };
        let note = if withhold { " (their messages stay: you lack the room's redact level)" } else { "" };
        let (verb, past) = if ban { ("banning", "banned") } else { ("removing", "kicked") };
        let reason = format!("{past} by {actor}");
        if let Some(e) = self.entries.get_mut(&key).filter(|e| e.p.left_at.is_none()) {
            if e.phase == Phase::Removing && (!ban || e.p.extra.force_ban) {
                return Err(format!("removal of {} is already in progress", key.1));
            }
            e.p.extra.removal_redacted |= withhold;
            if e.phase == Phase::Removing {
                // A kick is in flight: its result issues the ban (or a not-member result does).
                e.p.extra.force_ban = true;
                e.p.extra.cannot_ban = false;
                e.p.extra.fail_reason = Some(reason);
                self.save(&key);
                self.audit_record(Level::Info, "ban requested", Some(&key.0), Some(&key.1), &format!("by {actor}"));
                return Ok(Reply::plain(format!("{prefix}{verb} {}{note}", key.1)));
            }
            if ban {
                e.p.extra.force_ban = true;
                e.p.extra.cannot_ban = false;
            }
            e.p.needs_verify = false;
            e.p.extra.utd.clear();
            e.p.extra.fail_reason = Some(reason);
            self.audit_record(
                Level::Info,
                if ban { "ban requested" } else { "kick requested" },
                Some(&key.0),
                Some(&key.1),
                &format!("by {actor}"),
            );
            self.reschedule(&key, now_ms());
            Ok(Reply::plain(format!("{prefix}{verb} {}{note}", key.1)))
        } else {
            let action = match (dry, ban) {
                (true, true) => "would ban",
                (false, true) => "manual ban",
                (true, false) => "would kick",
                (false, false) => "manual kick",
            };
            self.audit_record(Level::Info, action, Some(&key.0), Some(&key.1), &format!("by {actor}"));
            if !dry {
                self.send(Outgoing::Moderate {
                    room: key.0.clone(),
                    user: key.1.clone(),
                    ban,
                    reason,
                    reply_room: from.to_owned(),
                });
                // A ban of a user who left redacts like a client's ban does.
                if ban && !withhold {
                    self.redact_removed(&key).await;
                }
            }
            Ok(Reply::plain(format!("{prefix}{verb} {}{note}", key.1)))
        }
    }

    pub(super) async fn execute(
        &mut self,
        actor: &UserId,
        cmd: Cmd,
        target: Option<OwnedRoomId>,
        from: &RoomId,
    ) -> Result<Reply, String> {
        match cmd {
            Cmd::Help => Ok(Reply::preformatted(commands::help(&self.cfg.bot.command_prefix, &self.cfg.room_names()))),
            Cmd::Status => Ok(self.cmd_status(target.as_deref())),
            Cmd::Pending => Ok(self.cmd_pending(&self.need_room(target)?)),
            Cmd::Pass(user) => self.cmd_pass(actor, self.need_room(target)?, user),
            Cmd::Kick(user) => self.moderate_user(target.as_deref(), user, actor, false, from).await,
            Cmd::Ban { user } => self.moderate_user(target.as_deref(), user, actor, true, from).await,
            Cmd::Exempt(user) => self.cmd_exempt(actor, self.need_room(target)?, user),
            Cmd::Unexempt(user) => self.cmd_unexempt(actor, &self.need_room(target)?, &user),
            Cmd::Exemptions => self.cmd_exemptions(&self.need_room(target)?),
            Cmd::Forget(user) => self.cmd_forget(&self.need_room(target)?, &user),
            Cmd::Set(pairs) => self.cmd_set(actor, &self.need_room(target)?, &pairs),
            Cmd::Get(key) => Ok(self.cmd_get(&self.need_room(target)?, &key)),
            Cmd::Preview(key) => Ok(self.cmd_preview(actor, &self.need_room(target)?, &key)),
            Cmd::Unset(key) => self.cmd_unset(actor, &self.need_room(target)?, &key),
            Cmd::Mute(on) => self.cmd_mute(actor, &self.need_room(target)?, on, from),
            Cmd::Reset => self.cmd_reset_room(actor, &self.need_room(target)?),
            Cmd::Config { bot } => self.cmd_config(actor, if bot { None } else { target.as_deref() }),
            Cmd::Enable(d) => self.cmd_enable(actor, &self.need_room(target)?, true, d),
            Cmd::Disable(d) => self.cmd_enable(actor, &self.need_room(target)?, false, d),
            Cmd::Stats { all } => self.cmd_stats(actor, all, target.as_deref()),
            Cmd::Report { all, days } => self.cmd_report(actor, all, days, target.as_deref()),
            Cmd::RoomList { short } => self.cmd_room_list(actor, short, target.as_deref()).await,
            Cmd::Watch { room, name } => self.cmd_watch(actor, &room, name).await,
            Cmd::Unwatch(room) => self.cmd_unwatch(actor, &room),
            Cmd::Rename { room, name } => self.cmd_rename(actor, &room, name),
            Cmd::Summary(change) => self.cmd_summary(actor, change),
            Cmd::SummaryNow => self.cmd_summary_now(actor),
            Cmd::MaxPending(change) => {
                let value = change.map(|n| n.to_string());
                self.change_bot(actor, config::META_MAX_PENDING, "max_pending_per_room", value, |o, v| {
                    o.max_pending_per_room = v.and_then(|v| v.parse().ok());
                })
            }
            Cmd::DryRunAll(change) => self.cmd_dry_run_all(actor, change),
            Cmd::Version => Ok(Reply::plain(commands::version_line())),
        }
    }

    /// Show or change one bot setting stored in `meta` over the config file's value, then
    /// rebuild `[bot]` as a reload would (rooms that leave dry run are re-armed).
    fn change_bot(
        &mut self,
        actor: &UserId,
        meta: &str,
        key: &str,
        change: Change<String>,
        set: impl FnOnce(&mut BotOverrides, Option<&str>),
    ) -> Result<Reply, String> {
        self.admin_only(actor, "change bot settings")?;
        let value = match change {
            Change::Show => return Ok(Reply::plain(self.bot_line(key))),
            Change::Set(v) => {
                self.write_cmd(|s| s.set_meta(meta, &v))?;
                Some(v)
            }
            Change::Default => {
                self.write_cmd(|s| s.delete_meta(meta))?;
                None
            }
        };
        set(&mut self.bot_overrides, value.as_deref());
        self.apply_bot_overrides();
        let line = self.bot_line(key);
        self.audit_record(Level::Info, "setting changed", None, Some(actor), &line);
        Ok(Reply::plain(line))
    }

    /// `[bot]` from the file with the stored overrides and `--dry-run`.
    fn apply_bot_overrides(&mut self) {
        let was_dry = self.dry_rooms();
        let mut cfg = (*self.cfg).clone();
        cfg.bot = self.file_bot.clone();
        self.bot_overrides.apply(&mut cfg.bot);
        cfg.bot.dry_run |= self.cli_dry_run;
        self.cfg = Arc::new(cfg);
        self.leave_dry_rooms(was_dry);
        self.end_drained_raids();
    }

    fn cmd_summary(&mut self, actor: &UserId, change: Change<Option<String>>) -> Result<Reply, String> {
        let show = matches!(change, Change::Show);
        let value = change.map(|v| v.unwrap_or_else(|| "off".to_owned()));
        let mut reply = self.change_bot(actor, config::META_DAILY_SUMMARY, "daily_summary", value, |o, v| {
            o.daily_summary = v.map(str::to_owned);
        })?;
        let now = now_ms();
        // The next summary follows the new time, not the one saved for the old.
        if !show {
            self.rebase_summary(now).ok_or_else(|| DB_FAILED.to_owned())?;
        }
        if let Some(at) = self.cfg.bot.daily_summary_ms() {
            let next = self
                .summary_next
                .filter(|n| n.rem_euclid(DAY_MS) == at && *n > now)
                .unwrap_or_else(|| next_time_of_day(now, at));
            let left = Duration::from_secs(u64::try_from(next - now).unwrap_or(0).div_ceil(60_000) * 60);
            let _ = write!(reply.plain, "; next in {}", Human(left));
            if self.cfg.bot.log_room.is_none() {
                reply.plain.push_str(" (there is no log room: it goes to the service log only)");
            }
        }
        Ok(reply)
    }

    /// The last 24 hours' summary, posted to the log room, or here when there is none.
    fn cmd_summary_now(&mut self, actor: &UserId) -> Result<Reply, String> {
        self.admin_only(actor, "post the summary")?;
        let now = now_ms();
        if self.cfg.bot.log_room.is_some() {
            self.post_summary(now);
            return Ok(Reply::plain("summary posted to the log room"));
        }
        let text = self.summary_text(now);
        Ok(Reply::preformatted(format!("there is no log room; the summary:\n{text}")))
    }

    fn cmd_dry_run_all(&mut self, actor: &UserId, change: Change<bool>) -> Result<Reply, String> {
        let note = match change {
            Change::Set(false) => {
                " (stored; --dry-run on the command line keeps dry run on until a restart without it)"
            }
            Change::Default => {
                " (stored value dropped; --dry-run on the command line keeps dry run on until a restart without it)"
            }
            _ => "",
        };
        let show = matches!(change, Change::Show);
        let value = change.map(|on| if on { "on" } else { "off" }.to_owned());
        let voice_before = self.rooms_giving_voice();
        let mut reply = self.change_bot(actor, config::META_DRY_RUN, "dry_run", value, |o, v| {
            o.dry_run = v.map(|v| v == "on");
        })?;
        if self.cli_dry_run {
            reply.plain.push_str(note);
        }
        // `dry_run` in a room or in `[defaults]` (where `setup` writes it) is a separate setting.
        let dry = self.dry_rooms().len();
        if !show && !self.cfg.bot.dry_run && dry > 0 {
            let _ = write!(reply.plain, "; {dry} room(s) stay in dry run from their own settings or [defaults]");
        }
        if let Some(warning) = self.voice_lost(&voice_before) {
            let _ = write!(reply.plain, "; {warning}");
        }
        Ok(reply)
    }

    /// Whether a stored row of another room holds `name`: any `watched` row (one the file
    /// shadows would clash at the next start), and `room_names` rows of config-file rooms.
    /// Rows of rooms no longer in the config stay on disk; a returning room whose name was
    /// taken meanwhile loses it with a warning (`Config::apply_room_names`).
    fn name_stored(&mut self, name: &str, room: &RoomId) -> Result<bool, String> {
        let watched = self.read_cmd(self.store.watched())?;
        let named = self.read_cmd(self.store.room_names())?;
        let in_config = |id: &RoomId| self.cfg.room(id).is_some_and(|c| !c.from_command);
        Ok(watched.iter().any(|w| w.room != room && w.name.as_deref() == Some(name))
            || named.iter().any(|(id, m)| id != room && m.as_deref() == Some(name) && in_config(id)))
    }

    /// Give a watched room a command name, or none. A room added with `watch` keeps it in
    /// its `watched` row, a config-file room in `room_names`, which wins over the file.
    fn cmd_rename(&mut self, actor: &UserId, r: &RoomRef, name: Option<String>) -> Result<Reply, String> {
        self.admin_only(actor, "rename rooms")?;
        let Some(room) = self.resolve_room(r).filter(|id| self.is_watched(id)) else {
            return Err("that room is not watched".to_owned());
        };
        if let Some(n) = &name {
            config::check_room_name(n)?;
            // Stored rows count too: a shadowed or removed room's name would clash later.
            let in_db = self.name_stored(n, &room)?;
            if in_db || self.cfg.room_by_name(n).is_some_and(|c| c.id != room) {
                return Err(format!("the name `{n}` is already used; pick another"));
            }
        }
        let old = self.room_display(&room);
        if self.cfg.room(&room).is_some_and(|c| c.from_command) {
            self.write_cmd(|s| s.set_watched_name(&room, name.as_deref()))?;
        } else {
            self.write_cmd(|s| s.set_room_name(&room, name.as_deref()))?;
        }
        let mut cfg = (*self.cfg).clone();
        if let Some(c) = cfg.rooms.iter_mut().find(|c| c.id == room) {
            c.name.clone_from(&name);
        }
        self.cfg = Arc::new(cfg);
        let detail = name.as_ref().map_or_else(|| "name cleared".to_owned(), |n| format!("as {n}"));
        self.audit_record(Level::Info, "room renamed", Some(&room), Some(actor), &detail);
        Ok(Reply::plain(match name {
            Some(n) => format!("{old} ({room}) is now named {n}"),
            None => format!("{old} ({room}) has no command name now"),
        }))
    }

    /// A room ID and the servers to join it through: an alias is looked up on the
    /// homeserver (one request, bounded like the engine's other awaits).
    async fn lookup_room(&mut self, r: &RoomRef) -> Result<(OwnedRoomId, Vec<OwnedServerName>), String> {
        let alias = match r {
            RoomRef::Id(id) => return Ok((id.clone(), id.server_name().map(ToOwned::to_owned).into_iter().collect())),
            RoomRef::Name(n) => return Err(format!("`{n}` is not a room ID or alias")),
            RoomRef::Alias(a) => a,
        };
        #[cfg(test)]
        if let Some(id) = self.test.aliases.get(alias) {
            return Ok((id.clone(), Vec::new()));
        }
        self.ping_watchdog();
        let Some(client) = self.actions.client().cloned() else {
            return Err(format!("could not look up {alias}: no connection"));
        };
        match tokio::time::timeout(ENGINE_OP_TIMEOUT, client.resolve_room_alias(alias)).await {
            Ok(Ok(r)) => Ok((r.room_id, r.servers)),
            Ok(Err(e)) => {
                Err(format!("could not look up {alias}: {}", text::truncate(&e.to_string(), MAX_ERROR_REPLY)))
            }
            Err(_) => Err(format!("could not look up {alias}: timed out")),
        }
    }

    /// Watch a room from Matrix: the row is saved in the command's transaction, the room
    /// is added like one a reload brings, and the bot joins it after the commit.
    async fn cmd_watch(&mut self, actor: &UserId, r: &RoomRef, name: Option<String>) -> Result<Reply, String> {
        self.admin_only(actor, "watch rooms")?;
        let (room, via) = self.lookup_room(r).await?;
        if self.cfg.bot.is_admin_room(&room) {
            return Err(format!("{room} is the control or log room; it cannot be watched"));
        }
        if self.is_watched(&room) {
            return Err(format!("{} is already watched", self.room_display(&room)));
        }
        let watched = self.watched_rooms().len();
        if watched >= config::MAX_ROOMS {
            return Err(format!("{watched} rooms are watched, the most allowed is {}", config::MAX_ROOMS));
        }
        if let Some(n) = &name {
            // Stored rows count too: one shadowed by the file would clash at the next start.
            let in_db = self.name_stored(n, &room)?;
            if in_db || self.cfg.room_by_name(n).is_some() {
                return Err(format!("the name `{n}` is already used; pick another"));
            }
        }
        // Read before the write, so a failed read leaves nothing behind.
        let layer = self.stored_layer(&room)?;
        let mut cfg = (*self.cfg).clone();
        cfg.rooms.push(config::RoomConfig {
            id: room.clone(),
            name: name.clone(),
            policy: PolicyLayer::default(),
            from_command: true,
        });
        let layer = (layer != PolicyLayer::default()).then_some(layer);
        let conf = super::room_conf(&cfg, &room, layer);
        // The room has no table of its own: `[defaults]` alone must make a valid policy
        // (mode phrase needs a default phrase), or every joiner would be kicked.
        if let Err(e) = conf.policy.validate() {
            return Err(format!("cannot watch it with the settings in [defaults]: {e}"));
        }
        self.write_cmd(|s| s.add_watched(&room, name.as_deref(), actor, now_ms()))?;
        self.cfg = Arc::new(cfg);
        self.add_room(&room, conf, via).await;
        let shown = name.clone().unwrap_or_else(|| room.to_string());
        self.audit_record(Level::Info, "room watched", Some(&room), Some(actor), &format!("as {shown}"));
        let p = &self.cfg.bot.command_prefix;
        let dry = if self.cfg.dry(&self.policy(&room)) { " It is in dry run." } else { "" };
        Ok(Reply::plain(format!(
            "now watching {shown} ({room}).{dry} The bot joins it if it is not in yet; invite it if that fails. \
             Settings: `{p} config {shown}`."
        )))
    }

    /// Stop watching a room added with `watch`, like a reload that leaves it out: its
    /// pending users are let go (their rows stay), and the bot stays in the room.
    fn cmd_unwatch(&mut self, actor: &UserId, r: &RoomRef) -> Result<Reply, String> {
        self.admin_only(actor, "unwatch rooms")?;
        let Some(room) = self.resolve_room(r).filter(|id| self.is_watched(id)) else {
            return Err("that room is not watched".to_owned());
        };
        let shown = self.room_display(&room);
        let from_command = self.cfg.room(&room).is_some_and(|c| c.from_command);
        if !from_command {
            return Err(format!("{shown} is in the config file; remove its [[room]] there and reload"));
        }
        self.write_cmd(|s| s.remove_watched(&room))?;
        let pending = self.pending_count(Some(&room));
        let voice_before = self.rooms_giving_voice();
        self.drop_room(&room);
        let mut cfg = (*self.cfg).clone();
        cfg.rooms.retain(|c| c.id != room);
        self.cfg = Arc::new(cfg);
        self.audit_record(
            Level::Info,
            "room unwatched",
            Some(&room),
            Some(actor),
            &format!("{pending} pending let go"),
        );
        let mut reply = format!(
            "stopped watching {shown}; {pending} pending user(s) go unchecked while it is unwatched, and a watch \
             within {} days checks them again. The bot is still in the room.",
            config::STATS_RETENTION.as_secs() / 86_400
        );
        if let Some(warning) = self.voice_lost(&voice_before) {
            let _ = write!(reply, " Note: {warning}.");
        }
        Ok(Reply::plain(reply))
    }

    fn cmd_status(&self, target: Option<&RoomId>) -> Reply {
        match target {
            Some(room) => Reply::preformatted(self.room_status(room)),
            None => {
                let lines: Vec<String> = self.watched_rooms().into_iter().map(|r| self.room_status(r)).collect();
                Reply::preformatted(if lines.is_empty() { "no rooms are watched".into() } else { lines.join("\n") })
            }
        }
    }

    fn cmd_pending(&self, room: &RoomId) -> Reply {
        use std::fmt::Write;
        const SHOWN: usize = 30;
        let now = now_ms();
        let mut list: Vec<&Entry> = self.entries_in(room).map(|(_, e)| e).filter(|e| e.p.left_at.is_none()).collect();
        if list.is_empty() {
            return Reply::with_html("nobody is pending", "<i>nobody is pending</i>");
        }
        list.sort_by_key(|e| e.p.deadline);
        let mut plain = Vec::new();
        let mut html =
            format!("<b>Pending users in <code>{}</code>:</b><br>\n<ul>\n", crate::audit::html_escape(room.as_str()));
        for e in list.iter().take(SHOWN) {
            // Round up, so a 1m timeout reads "1m", not "59s".
            let left = Human(Duration::from_secs(u64::try_from(e.p.deadline - now).unwrap_or(0).div_ceil(1000)));
            let (user, mode, msgs, wrong) = (&e.p.user, e.p.mode.as_str(), e.p.msg_count, e.p.attempts);
            plain.push(format!("{user}: {left} left, mode {mode}, messages {msgs}, wrong answers {wrong}"));
            let _ = writeln!(
                html,
                "<li><code>{}</code>: <b>{left}</b> left, mode <code>{mode}</code>, messages {msgs}, wrong answers {wrong}</li>",
                crate::audit::html_escape(user.as_str()),
            );
        }
        if list.len() > SHOWN {
            let more = list.len() - SHOWN;
            plain.push(format!("… and {more} more"));
            let _ = writeln!(html, "<li>… and {more} more</li>");
        }
        html.push_str("</ul>");
        Reply::with_html(plain.join("\n"), html)
    }

    fn cmd_pass(&mut self, actor: &UserId, room: OwnedRoomId, user: OwnedUserId) -> Result<Reply, String> {
        let key = (room, user);
        if self.entries.get(&key).is_some_and(|e| e.p.left_at.is_none()) {
            self.finish(&key, Resolution::Passed(PassedBy::LetIn(actor.to_owned())));
            Ok(Reply::plain(format!("{} passed", key.1)))
        } else {
            Err(format!("{} is not pending", key.1))
        }
    }

    fn cmd_exempt(&mut self, actor: &UserId, room: OwnedRoomId, user: OwnedUserId) -> Result<Reply, String> {
        self.write_cmd(|s| s.add_exempt(&room, &user, actor, now_ms()))?;
        let key = (room, user);
        if self.entries.get(&key).is_some_and(|e| e.p.left_at.is_none()) {
            self.finish(&key, Resolution::Passed(PassedBy::Exempted(actor.to_owned())));
        }
        self.audit_record(Level::Info, "exempted", Some(&key.0), Some(&key.1), &format!("by {actor}"));
        Ok(Reply::plain(format!("{} is exempt", key.1)))
    }

    fn cmd_unexempt(&mut self, actor: &UserId, room: &RoomId, user: &UserId) -> Result<Reply, String> {
        let removed = self.write_cmd(|s| s.remove_exempt(room, user))?;
        if removed {
            self.audit_record(Level::Info, "unexempted", Some(room), Some(user), &format!("by {actor}"));
            Ok(Reply::plain(format!("{user} is no longer exempt")))
        } else {
            Err(format!("{user} was not exempt"))
        }
    }

    fn cmd_exemptions(&mut self, room: &RoomId) -> Result<Reply, String> {
        let mut list = self.read_cmd(self.store.list_exempt(room, 51))?;
        let total = self.read_cmd(self.store.count_exempt(room))?;
        let has_more = list.len() > 50;
        list.truncate(50);
        let more = total.saturating_sub(u64::try_from(list.len()).unwrap_or(u64::MAX));
        let policy = self.policy(room);
        let mut extras = Vec::new();
        if !policy.allow_users.is_empty() {
            extras.push(format!("allow_users: {}", policy.allow_users.len()));
        }
        if !policy.allow_servers.is_empty() {
            extras.push(format!("allow_servers: {}", policy.allow_servers.len()));
        }
        if policy.exempt_power_above > 0 {
            extras.push(format!("exempt_power_above: {}", policy.exempt_power_above));
        }
        let extra_note =
            if extras.is_empty() { String::new() } else { format!("\nconfig exemptions: {}", extras.join(", ")) };
        let plain = if list.is_empty() {
            format!("no manual exemptions{extra_note}")
        } else if has_more || more > 0 {
            format!("{}\n… and {more} more{extra_note}", list.join("\n"))
        } else {
            format!("{}{extra_note}", list.join("\n"))
        };
        let html = if list.is_empty() {
            format!(
                "<i>no manual exemptions</i>{}",
                if extras.is_empty() {
                    String::new()
                } else {
                    format!("<br>config exemptions: {}", crate::audit::html_escape(&extras.join(", ")))
                }
            )
        } else {
            let mut h = format!(
                "<b>Manual exemptions in <code>{}</code>:</b><br>\n<ul>\n",
                crate::audit::html_escape(room.as_str())
            );
            for u in &list {
                let _ = writeln!(h, "<li><code>{}</code></li>", crate::audit::html_escape(u.as_str()));
            }
            h.push_str("</ul>");
            if has_more || more > 0 {
                let _ = write!(h, "<br><i>… and {more} more</i>");
            }
            if !extras.is_empty() {
                let _ = write!(h, "<br>config exemptions: {}", crate::audit::html_escape(&extras.join(", ")));
            }
            h
        };
        Ok(Reply::with_html(plain, html))
    }

    fn cmd_forget(&mut self, room: &RoomId, user: &UserId) -> Result<Reply, String> {
        let removed = self.write_cmd(|s| s.remove_passed(room, user))?;
        let policy = self.policy(room);
        let other = if policy.cross_room_pass == config::CrossRoomPass::Off {
            None
        } else {
            let rooms = self.read_cmd(self.store.passed_rooms(user))?;
            rooms.into_iter().find(|src| self.is_watched(src) && policy.trusts_pass_from(room, src))
        };
        if removed {
            let msg = match other {
                Some(src) => {
                    let src = self.room_display(&src);
                    format!(
                        "{user}'s pass here is dropped, but they are still trusted via {src}; `forget` them there too"
                    )
                }
                None => format!("{user} will be checked on their next join"),
            };
            Ok(Reply::plain(msg))
        } else {
            match other {
                Some(src) => Err(format!("{user} had not passed here (note: passed in {})", self.room_display(&src))),
                None => Err(format!("{user} had not passed")),
            }
        }
    }

    /// Send the room's `nick` if a command changed it; with none left, the bot's name goes
    /// back to its profile name. `before` is the nick from before the change.
    fn send_nick_change(&mut self, room: &RoomId, before: Option<String>) {
        let now = self.policy(room).nick;
        if now != before {
            self.send(Outgoing::SetNick { room: room.to_owned(), nick: now });
        }
    }

    fn cmd_set(&mut self, actor: &UserId, room: &RoomId, pairs: &[(String, String)]) -> Result<Reply, String> {
        let before = self.stored_layer(room)?;
        let mut layer = before.clone();
        let base = self.policy(room);
        for (key, value) in pairs {
            let resolved_value =
                if key == "cross_room_rooms" { self.resolve_cross_room_list(value) } else { value.clone() };
            if matches!(key.as_str(), "allow_users" | "allow_servers" | "cross_room_rooms")
                && commands::is_incremental_list(&resolved_value)
            {
                commands::apply_incremental_list(&mut layer, &base, key, &resolved_value)?;
            } else {
                commands::set(&mut layer, key, &resolved_value)?;
            }
        }
        let nick_before = self.policy(room).nick;
        self.apply_layer(room, &before, layer)?;
        if pairs.iter().any(|(k, _)| k == "enabled") {
            self.cancel_toggle(room)?;
        }
        self.send_nick_change(room, nick_before);
        self.check_join_rule(room);
        let mut shown = Vec::new();
        for (key, _) in pairs {
            let line = self.setting_line(room, key);
            let audit_val = if key == "phrase" { format!("{key} = <redacted>") } else { line.clone() };
            self.audit_record(Level::Info, "setting changed", Some(room), Some(actor), &audit_val);
            shown.push(line);
        }
        let where_ = self.room_display(room);
        let mut done = format!("{} in {where_}", shown.join(", "));
        if pairs.iter().any(|(k, _)| k == "dry_run") && !self.policy(room).dry_run && self.cfg.bot.dry_run {
            done.push_str("; note: global dry_run is on, so this room stays in dry-run");
        }
        let p = self.policy(room);
        if p.cross_room_pass == config::CrossRoomPass::Off
            && pairs.iter().any(|(k, _)| k == "cross_room_rooms" || k == "cross_room_pass_template")
        {
            done.push_str("; note: cross_room_pass is off, so this has no effect yet");
        } else if p.cross_room_pass == config::CrossRoomPass::Allow
            && p.cross_room_rooms.is_empty()
            && pairs.iter().any(|(k, _)| k == "cross_room_pass" || k == "cross_room_rooms")
        {
            done.push_str("; note: cross_room_rooms is empty, so no room is trusted yet");
        }
        let pending = self.pending_count(Some(room));
        Ok(Reply::plain(if pending == 0 {
            done
        } else {
            format!(
                "{done}; applies to new joins. {pending} pending user(s) keep their challenge \
                 (they may also answer a new phrase; max_attempts applies to them now)"
            )
        }))
    }

    /// Mute newcomers of a room, or undo it. Admins only: it edits the room's permissions
    /// with the bot's power, which a moderator may not have.
    fn cmd_mute(&mut self, actor: &UserId, room: &RoomId, on: bool, from: &RoomId) -> Result<Reply, String> {
        self.admin_only(actor, "mute newcomers")?;
        let policy = self.policy(room);
        if self.cfg.dry(&policy) {
            return Err("this room is in dry run, where nothing is changed; turn it off first".to_owned());
        }
        if on {
            if !policy.enabled {
                return Err("checks are disabled here, so nobody could get voice; `enable` the room first".to_owned());
            }
            let others =
                self.entries_in(room).filter(|(_, e)| e.p.left_at.is_none() && e.p.mode != Mode::React).count();
            if others > 0 {
                return Err(format!(
                    "{others} pending user(s) must still post to pass and could not; try again once `pending` is empty"
                ));
            }
            // First the mode, so nobody joins a muted room with a check they cannot pass.
            if policy.mode != Mode::React {
                self.cmd_set(actor, room, &[("mode".to_owned(), "react".to_owned())])?;
            }
        }
        self.audit_record(
            Level::Info,
            "mute requested",
            Some(room),
            Some(actor),
            if on { "newcomers muted until they pass" } else { "newcomers not muted" },
        );
        self.send(Outgoing::SetMute { room: room.to_owned(), on, reply_room: from.to_owned() });
        Ok(Reply::plain("changing the room's power levels"))
    }

    /// Refuse a change that would leave newcomers of a muted room with no way to get voice.
    fn check_mute_kept(&self, room: &RoomId, new: &Policy) -> Result<(), String> {
        let gives_voice = |p: &Policy| p.mode == Mode::React && !self.cfg.dry(p);
        let muted = self.rooms.get(room).is_some_and(|st| st.muted);
        if muted && gives_voice(&self.policy(room)) && !gives_voice(new) {
            return Err(format!(
                "newcomers are muted here and could not get voice; a bot admin must run `{} mute off` for this room first",
                self.cfg.bot.command_prefix
            ));
        }
        Ok(())
    }

    /// The muted rooms where newcomers can get voice, with the name replies use.
    pub(super) fn rooms_giving_voice(&self) -> Vec<(OwnedRoomId, String)> {
        self.watched_rooms()
            .into_iter()
            .filter(|r| self.rooms.get(*r).is_some_and(|st| st.muted))
            .filter(|r| {
                let p = self.policy(r);
                p.enabled && p.mode == Mode::React && !self.cfg.dry(&p)
            })
            .map(|r| (r.clone(), self.room_display(r)))
            .collect()
    }

    /// A sentence naming the rooms of `before` (`rooms_giving_voice`) where nobody gives
    /// newcomers voice any more, if any.
    pub(super) fn voice_lost(&self, before: &[(OwnedRoomId, String)]) -> Option<String> {
        let now = self.rooms_giving_voice();
        let lost: Vec<&str> =
            before.iter().filter(|(r, _)| !now.iter().any(|(n, _)| n == r)).map(|(_, name)| name.as_str()).collect();
        (!lost.is_empty())
            .then(|| format!("newcomers stay muted in {} and the bot no longer gives them voice", lost.join(", ")))
    }

    /// One setting as `config` shows it, `key = value`, `*` when changed by command.
    fn setting_line(&self, room: &RoomId, key: &str) -> String {
        let all = self.describe(room);
        all.lines()
            .find(|l| l.split_once(" = ").is_some_and(|(k, _)| k.trim() == key))
            .map_or_else(|| key.to_owned(), |l| l.trim().to_owned())
    }

    /// A text setting as the bot would post or send it, with sample values: the sender as
    /// `{user}`, `SAMPLE_CODE`, the room's timeout, phrase and count.
    fn cmd_preview(&self, actor: &UserId, room: &RoomId, key: &str) -> Reply {
        use crate::audit::html_escape;
        let p = self.policy(room);
        let prefix = &self.cfg.bot.command_prefix;
        let left = Human(p.timeout).to_string();
        let phrase = p.phrase.as_deref().unwrap_or("");
        let plain_html = |t: &str| (t.to_owned(), html_escape(t));
        let mut notes: Vec<String> = Vec::new();
        let (plain, html) = match key {
            "notice_template" => {
                if !p.notify {
                    notes.push(format!("welcome is off, so it is not posted (`{prefix} welcome on`)"));
                }
                let builtin = self.builtin_notice(room, p.mode);
                let template = p.notice_template.as_deref().unwrap_or(builtin);
                let sample = match p.mode {
                    Mode::React => p.emoji.as_deref().unwrap_or("rocket"),
                    _ => SAMPLE_CODE,
                };
                let user = actor.as_str();
                (
                    text::render(template, user, sample, &left, phrase, p.count),
                    render_challenge_html(
                        p.notice_template.as_deref(),
                        builtin,
                        user,
                        Some(sample),
                        &left,
                        phrase,
                        p.count,
                    ),
                )
            }
            "group_notice_template" => {
                if p.mode == Mode::Code {
                    notes.push("never posted in mode code: each code goes to its user".to_owned());
                }
                if p.mode == Mode::React {
                    notes.push("never posted in mode react: each user gets a notice".to_owned());
                }
                group_notice(&p, p.mode, &left, p.count, p.phrase.as_deref())
            }
            "pass_template" => match p.pass_template.as_deref() {
                Some(t) => render_welcome(t, std::slice::from_ref(&actor.to_owned())),
                None => {
                    return Reply::plain(format!(
                        "passmsg is off; turn it on with `{prefix} passmsg \"Welcome, {{user}}!\"`"
                    ));
                }
            },
            "cross_room_pass_template" => match p.cross_room_pass_template.as_deref() {
                Some(t) => {
                    if p.cross_room_pass == config::CrossRoomPass::Off {
                        notes.push(format!("cross_room_pass is off (`{prefix} crosspass all`)"));
                    }
                    let sample_from = self
                        .watched_rooms()
                        .into_iter()
                        .find(|r| r.as_str() != room.as_str())
                        .map_or_else(|| "lobby".to_owned(), |r| report::one_line(&self.room_display(r), 80));
                    render_cross_welcome_batch(t, &sample_from, std::slice::from_ref(&actor.to_owned()))
                }
                None => {
                    return Reply::plain(format!(
                        "crossmsg is off; turn it on with `{prefix} crossmsg \"Welcome, {{user}}!\"`"
                    ));
                }
            },
            "overflow_reason" => match p.overflow_reason.as_deref() {
                Some(r) => plain_html(r),
                None => {
                    notes.push("not set, so the built-in text is used".to_owned());
                    plain_html(crate::config::OVERFLOW_REASON)
                }
            },
            "ban_reason" => {
                if p.ban_after == 0 {
                    notes.push(
                        "bans after repeated kicks are off (ban_after = 0); a moderator's ban uses it".to_owned(),
                    );
                }
                plain_html(&p.ban_reason)
            }
            _ => plain_html(&p.kick_reason),
        };
        let head = format!("preview of {} in {}:", commands::short_name(key), self.room_display(room));
        let mut out = format!("{head}\n{plain}");
        let mut out_html = format!("<i>{}</i><br>\n{html}", html_escape(&head));
        for n in &notes {
            let _ = write!(out, "\n({n})");
            let _ = write!(out_html, "<br>\n<i>({})</i>", html_escape(n));
        }
        Reply::with_html(out, out_html)
    }

    fn cmd_get(&self, room: &RoomId, key: &str) -> Reply {
        Reply::plain(format!("{} in {}", self.setting_line(room, key), self.room_display(room)))
    }

    /// A room for replies: its configured name, else its label, else its ID.
    pub(super) fn room_display(&self, room: &RoomId) -> String {
        self.cfg
            .room(room)
            .and_then(|r| r.name.clone())
            .or_else(|| self.label(room).map(str::to_owned))
            .unwrap_or_else(|| room.to_string())
    }

    fn resolve_cross_room_list(&self, value: &str) -> String {
        commands::split_list(value)
            .into_iter()
            .map(|item| {
                let (prefix, raw) = match item.chars().next() {
                    Some(c @ ('+' | '-')) => (c.to_string(), &item[1..]),
                    _ => (String::new(), item.as_str()),
                };
                if let Some(r) = self.cfg.room_by_name(raw) { format!("{prefix}{}", r.id) } else { item }
            })
            .collect::<Vec<_>>()
            .join(" ")
    }

    fn need_room(&self, target: Option<OwnedRoomId>) -> Result<OwnedRoomId, String> {
        let p = &self.cfg.bot.command_prefix;
        let example = self.cfg.room_names().into_iter().next().unwrap_or_else(|| "!room:server".to_owned());
        target.ok_or_else(|| format!("name a room, e.g. `{p} pending {example}`; `{p} rooms` lists them"))
    }

    fn cmd_unset(&mut self, actor: &UserId, room: &RoomId, key: &str) -> Result<Reply, String> {
        let before = self.stored_layer(room)?;
        let mut layer = before.clone();
        commands::unset(&mut layer, key)?;
        let nick_before = self.policy(room).nick;
        self.apply_layer(room, &before, layer)?;
        if key == "enabled" {
            self.cancel_toggle(room)?;
        }
        self.send_nick_change(room, nick_before);
        self.check_join_rule(room);
        self.audit_record(Level::Info, "setting reset", Some(room), Some(actor), key);
        let line = self.setting_line(room, key);
        Ok(Reply::plain(format!("{line} (reset) in {}", self.room_display(room))))
    }

    /// Turn checks in a room on or off now. Turning off works whatever else is stored; so
    /// does a timed `reversal`, so an invalid stored layer cannot keep the room off.
    pub(super) fn set_enabled(&mut self, room: &RoomId, on: bool, reversal: bool) -> Result<(), String> {
        let before = self.stored_layer(room)?;
        let mut layer = before.clone();
        layer.enabled = self.enabled_override(room, on, reversal);
        if (!on || reversal) && self.cfg.policy_for(room, Some(&layer)).validate().is_err() {
            // Save every key, apply only this one.
            self.save_layer(room, &before, &layer)?;
            let only = PolicyLayer { enabled: layer.enabled, ..PolicyLayer::default() };
            let policy = self.cfg.policy_for(room, Some(&only));
            self.set_conf(room, RoomConf { policy, overrides: Some(only) });
            Ok(())
        } else {
            self.apply_layer(room, &before, layer)
        }
    }

    /// Store `enabled` for a room that is not watched now, for when it returns.
    pub(super) fn store_enabled(&mut self, room: &RoomId, on: bool) -> Result<(), String> {
        let before = self.stored_layer(room)?;
        let mut layer = before.clone();
        layer.enabled = self.enabled_override(room, on, true);
        self.save_layer(room, &before, &layer)
    }

    /// The stored `enabled` for turning a room `on`: a timed reversal back to the file's value
    /// stores none, so a later edit of the file applies.
    fn enabled_override(&self, room: &RoomId, on: bool, reversal: bool) -> Option<bool> {
        (!reversal || self.cfg.policy_for(room, None).enabled != on).then_some(on)
    }

    /// `enable`/`disable`, with `for_` the time until the reverse. Without one, a timed
    /// reversal still waiting is cancelled.
    fn cmd_enable(&mut self, actor: &UserId, room: &RoomId, on: bool, for_: Option<Duration>) -> Result<Reply, String> {
        let word = if on { "enabled" } else { "disabled" };
        let back = if on { "disabled" } else { "enabled" };
        // A timer restores the state before the command: one that changes nothing sets none and
        // leaves a running timer as it is.
        if for_.is_some() && self.policy(room).enabled == on {
            let shown = self.room_display(room);
            let timer = if self.toggles.contains_key(room) { "the running timer stays" } else { "no timer set" };
            return Ok(Reply::plain(format!("checks are already {word} in {shown}; {timer}")));
        }
        let voice_before = self.rooms_giving_voice();
        self.set_enabled(room, on, false)?;
        let had = self.toggles.remove(room).is_some();
        if let Some(d) = for_ {
            let at = now_ms().saturating_add(ms(d));
            self.toggles.insert(room.to_owned(), Toggle { at, enabled: !on });
        }
        if (had || for_.is_some()) && self.save_toggles().is_none() {
            return Err(DB_FAILED.to_owned());
        }
        let detail = for_.map_or(String::new(), |d| format!("for {}", Human(d)));
        self.audit_record(Level::Info, word, Some(room), Some(actor), &detail);
        let shown = self.room_display(room);
        let mut reply = match for_ {
            Some(d) => format!("checks {word} in {shown} for {}; {back} again after that", Human(d)),
            None => format!("checks {word} in {shown}"),
        };
        if let Some(warning) = self.voice_lost(&voice_before) {
            let _ = write!(reply, "; {warning}");
        }
        Ok(Reply::plain(reply))
    }

    /// Delete the stored `enabled` of `room` (other stored keys stay, valid or not), so the
    /// file's value applies again. Returns the layer left.
    pub(super) fn clear_stored_enabled(&mut self, room: &RoomId) -> Result<Option<PolicyLayer>, String> {
        let before = self.stored_layer(room)?;
        let mut layer = before.clone();
        if layer.enabled.take().is_some() {
            self.save_layer(room, &before, &layer)?;
        }
        Ok((layer != PolicyLayer::default()).then_some(layer))
    }

    /// Drop a timed `enable`/`disable` of `room`: a setting change replaces it.
    pub(super) fn cancel_toggle(&mut self, room: &RoomId) -> Result<(), String> {
        if self.toggles.remove(room).is_some() {
            self.save_toggles().ok_or_else(|| DB_FAILED.to_owned())?;
        }
        Ok(())
    }

    /// `enabled` with the time left of a timed `enable`/`disable`, for `config` and `status`.
    fn toggle_note(&self, room: &RoomId) -> String {
        self.toggles.get(room).map_or(String::new(), |t| {
            let left = Duration::from_millis(u64::try_from(t.at - now_ms()).unwrap_or(0));
            format!(" ({} in {})", if t.enabled { "enabled" } else { "disabled" }, Human(left))
        })
    }

    fn cmd_reset_room(&mut self, actor: &UserId, room: &RoomId) -> Result<Reply, String> {
        // Read first: a read error must not cancel the timer.
        let before = self.stored_layer(room)?;
        let policy = self.cfg.policy_for(room, None);
        self.check_mute_kept(room, &policy)?;
        self.cancel_toggle(room)?;
        self.save_layer(room, &before, &PolicyLayer::default())?;
        let nick_before = self.policy(room).nick;
        self.set_conf(room, RoomConf { policy, overrides: None });
        self.send_nick_change(room, nick_before);
        self.audit_record(Level::Info, "room reset", Some(room), Some(actor), "");
        Ok(Reply::plain(format!("settings reset to config/defaults for {}", self.room_display(room))))
    }

    /// A room's effective settings, or without a room the bot settings and the defaults.
    fn cmd_config(&self, actor: &UserId, target: Option<&RoomId>) -> Result<Reply, String> {
        if let Some(room) = target {
            return Ok(Reply::preformatted(self.describe(room)));
        }
        self.admin_only(actor, "view the bot configuration")?;
        Ok(Reply::preformatted(format!(
            "{}\n\n{}\n\nValues marked * were set by command (summary, maxpending, dryrun all) and \
             override the config file; the rest come from the file: edit it and send SIGHUP.",
            self.describe_bot(),
            self.describe_defaults()
        )))
    }

    /// One line per watched room, and a first one for all rooms when none is named.
    fn cmd_stats(&mut self, actor: &UserId, all: bool, target: Option<&RoomId>) -> Result<Reply, String> {
        if all {
            self.admin_only(actor, "view global stats")?;
        }
        let room_target = if all { None } else { target };
        let mut lines = Vec::new();
        match room_target {
            Some(room) => {
                let counts = self.read_cmd(self.store.stats(Some(room)))?;
                lines.push(format_stats_line(room.as_str(), self.pending_count(Some(room)), &counts));
            }
            None => {
                let counts = self.read_cmd(self.store.stats(None))?;
                lines.push(format_stats_line("all rooms", self.pending_count(None), &counts));
                let rooms: Vec<OwnedRoomId> = self.watched_rooms().into_iter().cloned().collect();
                for room in rooms {
                    let counts = self.read_cmd(self.store.stats(Some(&room)))?;
                    let who = match self.label(&room) {
                        Some(label) => format!("{room} ({label})"),
                        None => room.to_string(),
                    };
                    lines.push(format_stats_line(&who, self.pending_count(Some(&room)), &counts));
                }
            }
        }
        Ok(Reply::preformatted(lines.join("\n")))
    }

    fn cmd_report(
        &mut self,
        actor: &UserId,
        all: bool,
        days: Option<u32>,
        target: Option<&RoomId>,
    ) -> Result<Reply, String> {
        if all || target.is_none() {
            self.admin_only(actor, "view global stats")?;
        }
        let room_target = if all { None } else { target };
        let days = days.unwrap_or(config::DEFAULT_REPORT_DAYS);
        let now = now_ms();
        let end_day = now.div_euclid(DAY_MS);
        // Windows up to COMPARE_MAX_DAYS also load the period before, for the comparison line.
        let span = if i64::from(days) <= super::html_report::COMPARE_MAX_DAYS { 2 } else { 1 };
        let since_day = end_day - span * i64::from(days) + 1;
        let room_ids: Vec<OwnedRoomId> = match room_target {
            Some(room) => vec![room.to_owned()],
            None => self.watched_rooms().into_iter().cloned().collect(),
        };

        // `kicks` outlasts the counts of an upgraded database: skip kicks from before them.
        let start_day = end_day - i64::from(days) + 1;
        let repeats_since = |first: Option<i64>| first.map_or(i64::MAX, |d| d.max(start_day).saturating_mul(DAY_MS));
        let mut rooms = Vec::with_capacity(room_ids.len());
        let mut data_start: Option<i64> = None;
        for room_id in &room_ids {
            // One query per watched room: rows of unwatched rooms are never loaded.
            let rows = self.read_cmd(self.store.daily_stats(room_id, since_day, end_day))?;
            let mut daily = std::collections::BTreeMap::<i64, super::html_report::DayCounts>::new();
            for row in rows {
                daily.entry(row.day).or_default().add(&row.kind, row.count);
            }
            let hours = self.read_cmd(self.store.join_hours(room_id, now - DAY_MS * 30))?;
            // A day after today was counted while the clock was ahead; the report would say "Counts start" then.
            let first = self.read_cmd(self.store.first_stat_day(room_id))?.filter(|d| *d <= end_day);
            let repeats = self.read_cmd(self.store.repeat_kicks(&[room_id], repeats_since(first)))?;
            data_start = data_start.into_iter().chain(first).min();
            self.refresh_room_label(room_id);
            let policy = self.policy(room_id);
            let short_name = self.cfg.room(room_id).and_then(|c| c.name.clone());
            let label = self.label(room_id).map(|l| one_line(l, MAX_ROOM_TEXT)).filter(|l| !l.is_empty());
            rooms.push(super::html_report::RoomReport {
                room_id: room_id.to_string(),
                label,
                short_name,
                enabled: policy.enabled,
                dry_run: self.cfg.dry(&policy),
                mode: policy.mode.as_str().to_owned(),
                timeout: Human(policy.timeout).to_string(),
                pending: self.pending_count(Some(room_id)),
                daily,
                first,
                hours,
                repeats,
            });
        }

        // A person removed in two rooms counts once in the report-wide figure.
        let all: Vec<&RoomId> = room_ids.iter().map(|r| &**r).collect();
        let repeats = self.read_cmd(self.store.repeat_kicks(&all, repeats_since(data_start)))?;
        let scope_title = match room_target {
            Some(r) => one_line(&self.room_display(r), MAX_ROOM_TEXT),
            None => "All watched rooms".to_owned(),
        };
        let slug = room_target.map(|r| {
            self.cfg.room(r).and_then(|c| c.name.as_deref()).or_else(|| self.label(r)).unwrap_or_else(|| r.as_str())
        });
        let filename = super::html_report::filename(end_day, slug);
        let html = super::html_report::render(&super::html_report::ReportSpec {
            generated_at_ms: now,
            end_day,
            days,
            scope_title,
            rooms,
            data_start,
            repeats,
        });
        let bytes = html.into_bytes();
        if bytes.len() > crate::actions::MAX_ATTACHMENT_BYTES {
            return Err("report is too large to upload; try a shorter window or a single room".to_owned());
        }
        Ok(Reply::attachment(filename, mime::TEXT_HTML_UTF_8, bytes))
    }

    /// `rooms`: the bot, then one block per watched room (`only` limits it to one room, and
    /// then there is no bot header). `short`: one line per room.
    async fn cmd_room_list(&mut self, actor: &UserId, short: bool, only: Option<&RoomId>) -> Result<Reply, String> {
        self.admin_only(actor, "list all watched rooms")?;
        let rooms: Vec<OwnedRoomId> = match only {
            Some(r) => vec![r.to_owned()],
            None => self.watched_rooms().into_iter().cloned().collect(),
        };
        if rooms.is_empty() {
            return Ok(Reply::preformatted("no rooms are watched".to_owned()));
        }
        if short {
            let lines: Vec<String> = rooms.iter().map(|r| self.room_line(r)).collect();
            return Ok(Reply::preformatted_blocks(&lines, "\n"));
        }
        let mut blocks = Vec::new();
        if only.is_none() {
            blocks.push(self.rooms_header(rooms.len()).await);
        }
        let now = now_ms();
        for room in &rooms {
            blocks.push(self.room_block(room, now));
        }
        if only.is_none() {
            blocks.push("* = changed by command".to_owned());
        }
        Ok(Reply::preformatted_blocks(&blocks, "\n\n"))
    }

    fn room_line(&self, room: &RoomId) -> String {
        let label = self.label(room).map(|l| format!(" ({})", one_line(l, MAX_ROOM_TEXT))).unwrap_or_default();
        let policy = self.policy(room);
        let status = if policy.enabled { "enabled" } else { "disabled" };
        let conf = self.cfg.room(room);
        let source = if conf.is_some_and(|c| c.from_command) { "added by watch" } else { "config file" };
        let name = conf.and_then(|c| c.name.as_deref()).map(|n| format!(" [{n}]")).unwrap_or_default();
        format!("{room}{name}{label}: {status}, mode {}, {source}", policy.mode.as_str())
    }

    /// The bot, its room count and its settings, for the top of `rooms`. One request (the
    /// profile name), bounded by `ENGINE_OP_TIMEOUT`.
    async fn rooms_header(&mut self, watched: usize) -> String {
        self.ping_watchdog();
        let profile = match tokio::time::timeout(ENGINE_OP_TIMEOUT, self.actions.profile_name()).await {
            Ok(Some(Some(n))) => format!("profile name \"{}\"", one_line(&n, MAX_ROOM_TEXT)),
            Ok(Some(None)) => "no profile name".to_owned(),
            _ => "profile name unknown".to_owned(),
        };
        let (b, o) = (&self.cfg.bot, &self.bot_overrides);
        let mark = |set: bool| if set { " *" } else { "" };
        let none = |r: &Option<OwnedRoomId>| r.as_ref().map_or("none".to_owned(), ToString::to_string);
        format!(
            "bot {}, {profile}\n\
             control room {}, log room {}\n\
             dry run all {}{}, max_pending_per_room {}{}, daily_summary {}{}\n\
             {watched} of {} rooms watched",
            self.bot,
            none(&b.control_room),
            none(&b.log_room),
            if b.dry_run { "on" } else { "off" },
            if self.cli_dry_run { " (--dry-run)" } else { mark(o.dry_run.is_some()) },
            b.max_pending_per_room,
            mark(o.max_pending_per_room.is_some()),
            b.daily_summary.as_deref().map_or("off".to_owned(), |t| format!("{t} UTC")),
            mark(o.daily_summary.is_some()),
            config::MAX_ROOMS,
        )
    }

    /// What the SDK store knows of a room; no request.
    fn room_facts(&self, room: &RoomId) -> RoomFacts {
        #[cfg(test)]
        if let Some(f) = self.test.facts.get(room) {
            return f.clone();
        }
        self.actions.room_facts(room)
    }

    /// One room of `rooms`. Everything comes from memory, the SDK store and SQLite.
    fn room_block(&mut self, room: &RoomId, now: i64) -> String {
        let policy = self.policy(room);
        let facts = self.room_facts(room);
        let detail = self.rooms.get(room).and_then(|r| r.power_detail.as_ref());
        let powers = match self.rooms.get(room).and_then(|r| r.powers) {
            None => "unknown".to_owned(),
            Some(p) => match p.missing(&policy) {
                m if m.is_empty() => "ok".to_owned(),
                m => {
                    let parts: Vec<String> = m
                        .into_iter()
                        .map(|w| match detail {
                            Some(d) => format!("{w} {}", d.note(w)),
                            None => w.to_owned(),
                        })
                        .collect();
                    format!("missing {}", parts.join(", "))
                }
            },
        };
        let upgraded =
            (self.rooms.get(room).is_some_and(|r| r.upgraded) || self.is_tombstoned(room)).then(|| {
                match self.replacement_of(room) {
                    Some(new) => format!("upgraded, replaced by {new}"),
                    None => "upgraded, no replacement named".to_owned(),
                }
            });
        let week = match self.store.stats_since(room, now - 7 * DAY_MS) {
            Ok(c) => {
                let n = |kind: &str| c.get(kind).copied().unwrap_or(0);
                Some((n("passed"), n("left"), n("kicked"), n("banned")))
            }
            Err(e) => {
                self.record_db_err(&e);
                self.check_tx(&e);
                None
            }
        };
        let exemptions = match self.store.count_exempt(room) {
            Ok(n) => Some(n),
            Err(e) => {
                self.record_db_err(&e);
                self.check_tx(&e);
                None
            }
        };
        format_room_block(&RoomOverview {
            id: room.to_owned(),
            name: facts.name,
            command_name: self.cfg.room(room).and_then(|c| c.name.clone()),
            alias: facts.alias,
            bot_state: facts.bot_state,
            members: facts.members,
            join_rule: self.join_rule(room).as_ref().map(join_rule_name),
            from_command: self.cfg.room(room).is_some_and(|c| c.from_command),
            upgraded,
            dry: self.cfg.dry(&policy),
            policy,
            changed: self.overrides_of(room),
            exemptions,
            powers,
            pending: self.pending_count(Some(room)),
            week,
        })
    }

    fn admin_only(&self, actor: &UserId, what: &str) -> Result<(), String> {
        if self.cfg.is_admin(actor) { Ok(()) } else { Err(format!("only bot admins can {what}")) }
    }

    /// The layer `set` stored for a room, read raw: one that no longer validates is not in
    /// memory, but a change must build on it and not drop it. A read error fails the
    /// command, since the change would overwrite what could not be read.
    fn stored_layer(&mut self, room: &RoomId) -> Result<PolicyLayer, String> {
        match skip_corrupt(self.store.overrides(room), room.as_str()) {
            Ok(layer) => Ok(layer.unwrap_or_default()),
            Err(e) => {
                self.record_db_err(&e);
                self.check_tx(&e);
                Err(DB_FAILED.to_owned())
            }
        }
    }

    /// Save `layer`; a change of the room's settings from `before`, the layer as stored,
    /// records a `settings_changed` stat (storing a value equal to the file's is no change).
    fn save_layer(&mut self, room: &RoomId, before: &PolicyLayer, layer: &PolicyLayer) -> Result<(), String> {
        let changed = self.cfg.policy_for(room, Some(before)) != self.cfg.policy_for(room, Some(layer));
        self.try_write(|s| {
            s.set_overrides(room, layer)?;
            if changed { s.record_stat(now_ms(), room, "settings_changed") } else { Ok(()) }
        })
        .ok_or(SAVE_FAILED)?;
        Ok(())
    }

    pub(super) fn apply_layer(
        &mut self,
        room: &RoomId,
        before: &PolicyLayer,
        layer: PolicyLayer,
    ) -> Result<(), String> {
        let policy = self.cfg.policy_for(room, Some(&layer));
        policy.validate()?;
        self.check_mute_kept(room, &policy)?;
        self.save_layer(room, before, &layer)?;
        let overrides = (layer != PolicyLayer::default()).then_some(layer);
        self.set_conf(room, RoomConf { policy, overrides });
        Ok(())
    }

    pub(super) fn room_status(&self, room: &RoomId) -> String {
        let policy = self.policy(room);
        let pending = self.pending_count(Some(room));
        let detail = self.rooms.get(room).and_then(|r| r.power_detail.as_ref());
        let powers = self.rooms.get(room).and_then(|r| r.powers).map_or("unknown".to_owned(), |p| {
            let mut v = Vec::new();
            for (ok, name) in [(p.kick, "kick"), (p.ban, "ban"), (p.redact, "redact"), (p.send, "send")] {
                if ok {
                    v.push(format!("{name} yes"));
                } else if let Some(d) = detail {
                    v.push(format!("{name} NO {}", d.note(name)));
                } else {
                    v.push(format!("{name} NO"));
                }
            }
            v.join(", ")
        });
        let members = self.actions.room_facts(room).members.map_or("?".into(), |n| n.to_string());
        let errors = self.db_errors;
        let nick = policy.nick.as_deref().map_or(String::new(), |n| format!(", nick {n}"));
        format!(
            "{room}: {}{}, mode {}, timeout {}, {pending} pending, {members} members{nick}, powers: {powers}{}",
            if policy.enabled { "enabled" } else { "DISABLED" },
            self.toggle_note(room),
            policy.mode.as_str(),
            Human(policy.timeout),
            if errors > 0 { format!(", {errors} DATABASE ERRORS since start") } else { String::new() }
        )
    }

    pub(super) fn describe(&self, room: &RoomId) -> String {
        let p = self.policy(room);
        let text = format_policy_lines(
            &format!("{room} (* = changed by command)"),
            &p,
            &self.overrides_of(room),
            self.cfg.bot.dry_run,
        );
        let note = self.toggle_note(room);
        if note.is_empty() {
            return text;
        }
        text.lines()
            .map(|l| if l.trim_start().starts_with("enabled = ") { format!("{l}{note}") } else { l.to_owned() })
            .collect::<Vec<_>>()
            .join("\n")
    }

    pub(super) fn describe_defaults(&self) -> String {
        let mut p = Policy::default();
        p.apply(&self.cfg.defaults);
        format_policy_lines("defaults (from the config file)", &p, &PolicyLayer::default(), self.cfg.bot.dry_run)
    }

    fn bot_line(&self, key: &str) -> String {
        let all = self.describe_bot();
        all.lines()
            .find(|l| l.split_once(" = ").is_some_and(|(k, _)| k == key))
            .map_or_else(|| key.to_owned(), str::to_owned)
    }

    pub(super) fn describe_bot(&self) -> String {
        let b = &self.cfg.bot;
        let o = &self.bot_overrides;
        let mark = |set: bool| if set { " *" } else { "" };
        let dry = if self.cli_dry_run { " (--dry-run)".to_owned() } else { mark(o.dry_run.is_some()).to_owned() };
        let lines = [
            format!("admin_room_only = {}", b.admin_room_only),
            format!("control_room = {}", b.control_room.as_ref().map_or("(none)", |r| r.as_str())),
            format!("log_room = {}", b.log_room.as_ref().map_or("(none)", |r| r.as_str())),
            format!("command_prefix = {}", b.command_prefix),
            format!("command_power_level = {}", b.command_power_level),
            format!("max_pending_per_room = {}{}", b.max_pending_per_room, mark(o.max_pending_per_room.is_some())),
            format!("dry_run = {}{dry}", b.dry_run),
            format!(
                "daily_summary = {}{}",
                b.daily_summary.as_deref().map_or("(off)".to_owned(), |t| format!("{t} UTC")),
                mark(o.daily_summary.is_some())
            ),
            format!(
                "admins = {}",
                if b.admins.is_empty() {
                    "(none)".into()
                } else {
                    b.admins.iter().map(|u| u.as_str()).collect::<Vec<_>>().join(", ")
                }
            ),
        ];
        format!("bot settings (* = changed by command)\n{}", lines.join("\n"))
    }
}

/// Commands about one room, which default to the only watched room in the control room.
fn takes_room(cmd: &Cmd) -> bool {
    !matches!(
        cmd,
        Cmd::Help
            | Cmd::Version
            | Cmd::RoomList { .. }
            | Cmd::Stats { all: true }
            | Cmd::Report { all: true, .. }
            | Cmd::Config { bot: true }
    ) && !is_global(cmd)
}

/// Commands about the bot or every room: refused from a watched room.
fn is_global(cmd: &Cmd) -> bool {
    matches!(
        cmd,
        Cmd::Stats { all: true }
            | Cmd::Report { all: true, .. }
            | Cmd::RoomList { .. }
            | Cmd::Config { bot: true }
            | Cmd::Watch { .. }
            | Cmd::Unwatch(_)
            | Cmd::Rename { .. }
            | Cmd::Summary(_)
            | Cmd::SummaryNow
            | Cmd::MaxPending(_)
            | Cmd::DryRunAll(_)
    )
}
