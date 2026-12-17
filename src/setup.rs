// SPDX-License-Identifier: AGPL-3.0-or-later
//! `matrix-hallpass setup`: an interactive first start. It logs in, sets up
//! cross-signing and recovery (a new recovery key is shown once and never stored),
//! and writes the config. Run it again to log in with a new device, for example
//! after exit status 3.

use std::io::{BufRead, Read, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, bail};
use matrix_sdk::Client;
use matrix_sdk::config::{RequestConfig, SyncSettings};
use matrix_sdk::ruma::api::client::filter::FilterDefinition;
use matrix_sdk::ruma::api::client::sync::sync_events::v3::Filter;
use matrix_sdk::ruma::{OwnedRoomId, OwnedUserId, UserId};
use url::Url;
use zeroize::Zeroizing;

use crate::commands::{RoomRef, parse_room_ref, split_list};
use crate::config::{self, Config};
use crate::matrix::{self, Paths, Recovery};
use crate::secrets;

/// Longest answer read from the terminal.
const MAX_LINE: u64 = 4096;
/// Tries for each answer that is checked against the homeserver.
const TRIES: usize = 3;
/// Rooms the wizard asks for; more can be added to the config by hand.
const MAX_ROOMS: usize = 20;

/// Questions and answers. Prompts go to `out`; secrets are read without echo when
/// `tty` is set, else as plain lines (piped input, used by the tests).
pub struct Io<R, W> {
    pub input: R,
    pub out: W,
    pub tty: bool,
}

impl<R: BufRead, W: Write> Io<R, W> {
    fn say(&mut self, s: &str) -> anyhow::Result<()> {
        writeln!(self.out, "{s}")?;
        Ok(())
    }

    fn line(&mut self) -> anyhow::Result<String> {
        let mut l = String::new();
        if (&mut self.input).take(MAX_LINE).read_line(&mut l)? == 0 {
            bail!("input ended before setup finished; nothing more was changed");
        }
        Ok(l.trim().to_owned())
    }

    fn ask_opt(&mut self, q: &str) -> anyhow::Result<String> {
        write!(self.out, "{q}: ")?;
        self.out.flush()?;
        self.line()
    }

    /// A non-empty answer, or `default` for an empty one.
    fn ask(&mut self, q: &str, default: Option<&str>) -> anyhow::Result<String> {
        loop {
            let a = match default {
                Some(d) => self.ask_opt(&format!("{q} [{d}]"))?,
                None => self.ask_opt(q)?,
            };
            match (a.is_empty(), default) {
                (false, _) => return Ok(a),
                (true, Some(d)) => return Ok(d.to_owned()),
                (true, None) => {}
            }
        }
    }

    fn yes(&mut self, q: &str, default: bool) -> anyhow::Result<bool> {
        loop {
            let a = self.ask_opt(&format!("{q} {}", if default { "[Y/n]" } else { "[y/N]" }))?;
            match a.to_lowercase().as_str() {
                "" => return Ok(default),
                "y" | "yes" => return Ok(true),
                "n" | "no" => return Ok(false),
                _ => self.say("Please answer y or n.")?,
            }
        }
    }

    fn secret(&mut self, q: &str) -> anyhow::Result<Zeroizing<String>> {
        if self.tty {
            write!(self.out, "{q} (not shown): ")?;
            self.out.flush()?;
            let s = Zeroizing::new(rpassword::read_password().context("reading from the terminal")?);
            return Ok(Zeroizing::new(s.trim().to_owned()));
        }
        write!(self.out, "{q}: ")?;
        self.out.flush()?;
        let mut l = Zeroizing::new(String::new());
        if (&mut self.input).take(MAX_LINE).read_line(&mut l)? == 0 {
            bail!("input ended before setup finished; nothing more was changed");
        }
        Ok(Zeroizing::new(l.trim().to_owned()))
    }
}

/// How joiners prove themselves, as asked by the wizard.
#[derive(Clone, Debug, PartialEq)]
enum Check {
    Any,
    Phrase(String),
    Code,
}

/// A watched room and its optional short name for commands.
#[derive(Clone, Debug, PartialEq)]
struct SetupRoom {
    id: OwnedRoomId,
    name: Option<String>,
}

/// Everything the config is written from.
#[derive(Clone, Debug)]
struct Answers {
    homeserver: Url,
    user: OwnedUserId,
    admins: Vec<OwnedUserId>,
    rooms: Vec<SetupRoom>,
    /// Written as `dry_run = true` in `[defaults]`, so rooms added later with `watch` start in
    /// dry run too; a room's `dryrun <room> off` wins over it.
    dry_run: bool,
    log_room: Option<OwnedRoomId>,
    check: Check,
    check_invited: bool,
    /// Written only when the bot would not find the state directory by itself.
    state_dir: Option<PathBuf>,
}

fn quote(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            c if c.is_control() => {
                use std::fmt::Write as _;
                let _ = write!(out, "\\u{:04X}", u32::from(c));
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn list(items: &[String]) -> String {
    format!("[{}]", items.iter().map(|s| quote(s)).collect::<Vec<_>>().join(", "))
}

fn render(a: &Answers) -> String {
    use std::fmt::Write as _;
    let mut t = String::from(
        "# SPDX-License-Identifier: AGPL-3.0-or-later\n\
         # Written by `matrix-hallpass setup`. Every key is described in config.example.toml\n\
         # and docs/configuration.org. Per-room settings can also be changed from Matrix:\n\
         # `.hallpass set <setting> <value>` (try `.hallpass help`).\n\n[matrix]\n",
    );
    let _ = write!(t, "homeserver = {}\nuser_id = {}\n", quote(a.homeserver.as_str()), quote(a.user.as_str()));
    if config::check_homeserver(&a.homeserver, false).is_err() {
        t.push_str("# Plain http, accepted during setup: only on a private network.\nallow_insecure_http = true\n");
    }
    t.push_str("\n[bot]\n");
    if let Some(dir) = &a.state_dir {
        let _ = writeln!(t, "state_dir = {}", quote(&dir.to_string_lossy()));
    }
    let admins: Vec<String> = a.admins.iter().map(ToString::to_string).collect();
    let _ = writeln!(t, "admins = {}", list(&admins));
    if let Some(r) = &a.log_room {
        let _ = writeln!(t, "control_room = {}", quote(r.as_str()));
        let _ = writeln!(t, "log_room = {}", quote(r.as_str()));
        let _ = writeln!(t, "admin_room_only = true");
    }
    t.push_str("\n[defaults]\ntimeout = \"10m\"\n");
    match &a.check {
        Check::Any => t.push_str("mode = \"any\"\n"),
        Check::Phrase(p) => {
            let _ = write!(t, "mode = \"phrase\"\nphrase = {}\n", quote(p));
        }
        Check::Code => t.push_str("mode = \"code\"\nmax_attempts = 3\n"),
    }
    if a.dry_run {
        t.push_str("# Only log what would happen; `dryrun <room> off` in Matrix starts kicking in that room.\ndry_run = true\n");
    }
    if a.check_invited {
        t.push_str("# Check joiners even when a moderator invited them (needed in invite-only rooms).\nexempt_invited = false\n");
    }
    for r in &a.rooms {
        let _ = write!(t, "\n[[room]]\nid = {}\n", quote(r.id.as_str()));
        if let Some(name) = &r.name {
            let _ = writeln!(t, "name = {}", quote(name));
        }
    }
    t
}

/// What to do after setup, with the first commands to try.
fn next_steps(a: &Answers) -> String {
    use std::fmt::Write as _;

    let p = config::default_prefix();
    let place = match &a.log_room {
        Some(r) => format!("in the control room {r}"),
        None if a.rooms.is_empty() => "in a DM with the bot".to_owned(),
        None => "in a watched room".to_owned(),
    };
    let (step2, cmds) = match a.rooms.as_slice() {
        [] => {
            let mut cmds = format!("  {p} help\n  {p} watch #room:example.org    start watching a room\n");
            if a.dry_run {
                let _ = writeln!(cmds, "  {p} dryrun <room> off     start removing people");
            }
            let step2 = format!(
                "  2. From {}, add a room with `{p} watch` or `[[room]]` in config.toml,\n     \
                 invite {} and make it a moderator\n     \
                 (it needs to kick and redact; to ban too if you turn bans on).\n",
                a.admins[0], a.user,
            );
            (step2, cmds)
        }
        [first, ..] => {
            // The control room needs the room named once there are several.
            let arg = match (&a.log_room, a.rooms.as_slice()) {
                (Some(_), [_, _, ..]) => {
                    format!(" {}", first.name.clone().unwrap_or_else(|| first.id.to_string()))
                }
                _ => String::new(),
            };
            let mut cmds = format!("  {p} help\n  {p} timeout{arg} 15m    time to pass\n");
            if a.dry_run {
                let _ = writeln!(cmds, "  {p} dryrun{arg} off     start removing people");
            }
            let step2 = format!(
                "  2. From {}, invite {} to each room and make it a moderator\n     \
                 (it needs to kick and redact; to ban too if you turn bans on).\n",
                a.admins[0], a.user,
            );
            (step2, cmds)
        }
    };
    format!(
        "\nNext:\n  1. Start the bot.\n{step2}  3. Join from a test account and watch it work{}.\n\
         \nCommands start with {p}; try these {place}:\n{cmds}",
        if a.dry_run { " (dry run: it only logs)" } else { "" },
    )
}

/// The rendered config, parsed and checked the way the bot checks it at start.
fn render_checked(a: &Answers) -> anyhow::Result<String> {
    let text = render(a);
    let cfg: Config = toml::from_str(&text).context("the generated config does not parse (a bug)")?;
    cfg.validate().context("the generated config is invalid")?;
    Ok(text)
}

fn parse_users(s: &str) -> Result<Vec<OwnedUserId>, String> {
    let users: Result<Vec<_>, _> = split_list(s)
        .into_iter()
        .map(|u| UserId::parse(u.as_str()).map_err(|_| format!("{u} is not a Matrix ID like @you:example.org")))
        .collect();
    let users = users?;
    if users.is_empty() {
        return Err("give at least one Matrix ID".into());
    }
    Ok(users)
}

fn parse_check(s: &str) -> Option<u8> {
    match s.trim() {
        "1" | "any" => Some(1),
        "2" | "phrase" => Some(2),
        "3" | "code" => Some(3),
        _ => None,
    }
}

/// What to do with a valid config that already exists.
enum Existing {
    Keep,
    New,
    Quit,
}

/// The config at `path`, if there is one. An invalid file is returned as `None` once
/// the user agrees to replace it.
fn load_existing<R: BufRead, W: Write>(path: &Path, io: &mut Io<R, W>) -> anyhow::Result<Option<Config>> {
    if !path.exists() {
        return Ok(None);
    }
    let text = std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    match Config::parse(&text) {
        Ok(c) => Ok(Some(c)),
        Err(e) => {
            io.say(&format!("{} exists but is not valid: {e:#}", path.display()))?;
            if !io.yes("Replace it?", false)? {
                bail!("stopped; {} was not changed", path.display());
            }
            Ok(None)
        }
    }
}

fn ask_existing<R: BufRead, W: Write>(path: &Path, c: &Config, io: &mut Io<R, W>) -> anyhow::Result<Existing> {
    io.say(&format!("Found {} for {} on {}.", path.display(), c.matrix.user_id, c.matrix.homeserver))?;
    loop {
        match io.ask("Keep it and only log in again (k), write a new one (n), or quit (q)?", Some("k"))?.as_str() {
            "k" => return Ok(Existing::Keep),
            "n" => return Ok(Existing::New),
            "q" => return Ok(Existing::Quit),
            _ => {}
        }
    }
}

/// The homeserver and bot account: from a kept config, else asked.
async fn ask_account<R: BufRead, W: Write>(
    kept: Option<&Config>,
    io: &mut Io<R, W>,
) -> anyhow::Result<(Url, OwnedUserId)> {
    if let Some(c) = kept {
        return Ok((c.matrix.homeserver.clone(), c.matrix.user_id.clone()));
    }
    let homeserver = ask_homeserver(io).await?;
    let user = loop {
        let a = io.ask("The bot's Matrix account (made beforehand, e.g. @hallpass:example.org)", None)?;
        match UserId::parse(a.as_str()) {
            Ok(u) => break u,
            Err(_) => io.say("That is not a Matrix ID like @hallpass:example.org.")?,
        }
    };
    Ok((homeserver, user))
}

/// Whether to log in (again): always without a session for `user`, else on request.
fn ask_login<R: BufRead, W: Write>(paths: &Paths, user: &UserId, io: &mut Io<R, W>) -> anyhow::Result<bool> {
    let Some(saved) = matrix::saved_session_user(&paths.session)? else {
        return Ok(true);
    };
    io.say(&format!("The bot is already logged in here as {saved}."))?;
    if saved == *user {
        io.yes("Log in again with a new device? (Do this after exit status 3, or if the device was removed.)", false)
    } else {
        io.say(&format!("That is not {user}, so setup must log in again."))?;
        Ok(true)
    }
}

fn ask_admins<R: BufRead, W: Write>(io: &mut Io<R, W>) -> anyhow::Result<Vec<OwnedUserId>> {
    loop {
        let a =
            io.ask("Your Matrix ID (admins can give the bot commands and invite it; several: comma-separated)", None)?;
        match parse_users(&a) {
            Ok(u) => return Ok(u),
            Err(e) => io.say(&e)?,
        }
    }
}

/// An optional short name for a room, checked like the config checks it and unique.
fn ask_room_name<R: BufRead, W: Write>(io: &mut Io<R, W>, taken: &[String]) -> anyhow::Result<Option<String>> {
    loop {
        let a = io.ask_opt("Short name for commands, like main (optional, empty to skip)")?.to_ascii_lowercase();
        if a.is_empty() {
            return Ok(None);
        }
        match config::check_room_name(&a) {
            Err(e) => io.say(&e)?,
            Ok(()) if taken.contains(&a) => io.say(&format!("`{a}` is already used for another room."))?,
            Ok(()) => return Ok(Some(a)),
        }
    }
}

async fn ask_rooms<R: BufRead, W: Write>(client: &Client, io: &mut Io<R, W>) -> anyhow::Result<Vec<SetupRoom>> {
    let mut rooms: Vec<SetupRoom> = Vec::new();
    while rooms.len() < MAX_ROOMS {
        let q = if rooms.is_empty() {
            "Room to watch (alias like #room:example.org, ID like !abc:example.org, or empty to skip)"
        } else {
            "Another room (empty to finish)"
        };
        let a = io.ask_opt(q)?;
        if a.is_empty() {
            break;
        }
        match resolve_room(client, &a).await {
            Ok(r) if rooms.iter().any(|x| x.id == r) => io.say("Already added.")?,
            Ok(id) => {
                let taken: Vec<String> = rooms.iter().filter_map(|r| r.name.clone()).collect();
                let name = ask_room_name(io, &taken)?;
                rooms.push(SetupRoom { id, name });
            }
            Err(e) => io.say(&e)?,
        }
    }
    if rooms.len() == MAX_ROOMS {
        io.say(&format!(
            "Reached the setup limit of {MAX_ROOMS} rooms (add more in config.toml or with .hallpass watch)."
        ))?;
    }
    Ok(rooms)
}

async fn ask_log_room<R: BufRead, W: Write>(
    client: &Client,
    rooms: &[SetupRoom],
    io: &mut Io<R, W>,
) -> anyhow::Result<Option<OwnedRoomId>> {
    loop {
        let a = io.ask_opt(
            "Admin/log room for logs and bot commands (sets both log_room and control_room with admin_room_only = true; empty to skip)",
        )?;
        if a.is_empty() {
            return Ok(None);
        }
        match resolve_room(client, &a).await {
            Ok(r) if rooms.iter().any(|x| x.id == r) => io.say("Log room cannot also be a watched room.")?,
            Ok(r) => return Ok(Some(r)),
            Err(e) => io.say(&e)?,
        }
    }
}

fn ask_check<R: BufRead, W: Write>(io: &mut Io<R, W>) -> anyhow::Result<Check> {
    io.say("\nHow do new joiners show they are real?\n  1) say anything\n  2) type a phrase you choose\n  3) type a code the bot gives them")?;
    loop {
        match parse_check(&io.ask("Choice", Some("1"))?) {
            Some(1) => return Ok(Check::Any),
            Some(2) => {
                let p = io.ask("The phrase", None)?;
                if crate::text::normalize(&p).is_empty() {
                    io.say("The phrase cannot be empty or only whitespace/punctuation.")?;
                    continue;
                }
                if p.chars().count() > config::MAX_PHRASE_LEN {
                    io.say(&format!("At most {} characters, please.", config::MAX_PHRASE_LEN))?;
                    continue;
                }
                return Ok(Check::Phrase(p));
            }
            Some(3) => return Ok(Check::Code),
            _ => io.say("Please answer 1, 2 or 3.")?,
        }
    }
}

/// A client for room alias lookups when `log_in` did not produce one.
async fn lookup_client(homeserver: &Url) -> anyhow::Result<Client> {
    Client::builder()
        .homeserver_url(homeserver.as_str())
        .request_config(RequestConfig::new().timeout(Duration::from_secs(15)))
        .build()
        .await
        .context("building a client")
}

/// Ask for everything the config needs. `client` is dropped before the last question.
async fn ask_answers<R: BufRead, W: Write>(
    client: Client,
    homeserver: Url,
    user: OwnedUserId,
    state: &Path,
    io: &mut Io<R, W>,
) -> anyhow::Result<Answers> {
    io.say("")?;
    let admins = ask_admins(io)?;
    let rooms = ask_rooms(&client, io).await?;
    let log_room = ask_log_room(&client, &rooms, io).await?;
    drop(client);
    let check = ask_check(io)?;
    let check_invited = io.yes(
        "Check people even when a moderator invited them? Say yes for invite-only rooms, or nobody will be checked there",
        false,
    )?;
    let dry_run = io.yes("Start in dry run? It only logs what it would do until you turn it off", true)?;
    Ok(Answers {
        homeserver,
        user,
        admins,
        rooms,
        dry_run,
        log_room,
        check,
        check_invited,
        state_dir: (std::env::var_os("STATE_DIRECTORY").is_none() && state != config::default_state_dir())
            .then(|| std::path::absolute(state).unwrap_or_else(|_| state.to_path_buf())),
    })
}

fn write_config<R: BufRead, W: Write>(path: &Path, a: &Answers, io: &mut Io<R, W>) -> anyhow::Result<()> {
    let text = render_checked(a)?;
    if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
        std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    }
    secrets::write_private(path, text.as_bytes()).with_context(|| format!("writing {}", path.display()))?;
    io.say(&format!("\nWrote {}.", path.display()))?;
    io.say(next_steps(a).trim_end())?;
    Ok(())
}

/// Run the wizard. `config_path` is where the config is (or will be) written.
pub async fn run<R: BufRead, W: Write>(config_path: &Path, io: &mut Io<R, W>) -> anyhow::Result<()> {
    io.say("matrix-hallpass setup\n")?;
    #[cfg(unix)]
    if std::fs::metadata("/proc/self").is_ok_and(|m| std::os::unix::fs::MetadataExt::uid(&m) == 0) {
        io.say(
            "Warning: running setup as root writes 0600 root-owned files; \
             if using systemd DynamicUser=yes, run setup as a regular user or use the StateDirectory path.",
        )?;
    }
    let existing = load_existing(config_path, io)?;
    let keep = match &existing {
        Some(c) => match ask_existing(config_path, c, io)? {
            Existing::Keep => true,
            Existing::New => false,
            Existing::Quit => return Ok(()),
        },
        None => false,
    };
    let kept = existing.filter(|_| keep);

    let state = kept.as_ref().map_or_else(config::default_state_dir, Config::state_dir);
    secrets::ensure_private_dir(&state).with_context(|| format!("state directory {}", state.display()))?;
    let _lock = secrets::lock_state(&state)?;
    let paths = Paths::new(&state);
    io.say(&format!("State directory: {}", state.display()))?;
    if std::env::var_os("STATE_DIRECTORY").is_none() && state == config::default_state_dir() {
        io.say(
            "Note: state_dir is relative (./data). Start the bot from the same working directory, \
             or set [bot] state_dir to an absolute path in config.toml.",
        )?;
    }

    let (homeserver, user) = ask_account(kept.as_ref(), io).await?;

    // Log in (again), unless there is a session the user wants to keep.
    let client = if ask_login(&paths, &user, io)? {
        let configured = kept.as_ref().and_then(|c| c.matrix.store_passphrase_file.clone());
        let device_name = kept.as_ref().map(|c| c.matrix.device_name.as_str());
        Some(log_in(io, &homeserver, &user, &paths, configured.as_deref(), device_name).await?)
    } else if kept.is_some() {
        io.say("Nothing to do: the config and the login are kept.")?;
        return Ok(());
    } else {
        None
    };
    if keep {
        io.say("\nDone. The config was kept. Start the bot again.")?;
        return Ok(());
    }

    let client = match client {
        Some(c) => c,
        None => lookup_client(&homeserver).await?,
    };
    let answers = ask_answers(client, homeserver, user, &state, io).await?;
    write_config(config_path, &answers, io)
}

async fn ask_homeserver<R: BufRead, W: Write>(io: &mut Io<R, W>) -> anyhow::Result<Url> {
    loop {
        let a = io.ask("Homeserver (server name like example.org, or a URL)", None)?;
        let found = Client::builder().server_name_or_homeserver_url(&a).build().await;
        match found {
            Ok(c) => {
                let url = c.homeserver();
                if config::check_homeserver(&url, false).is_err() {
                    let plain = url.scheme() == "http"
                        && io.yes(
                            &format!("{url} is plain http. Use it anyway (only on a private network, such as a container network)?"),
                            false,
                        )?;
                    if !plain {
                        io.say("The homeserver must use https.")?;
                        continue;
                    }
                }
                io.say(&format!("Homeserver: {url}"))?;
                return Ok(url);
            }
            Err(e) => io.say(&format!("Could not find a homeserver at {a}: {e}"))?,
        }
    }
}

async fn resolve_room(client: &Client, s: &str) -> Result<OwnedRoomId, String> {
    match parse_room_ref(s)? {
        RoomRef::Id(id) => Ok(id),
        RoomRef::Alias(alias) => client
            .resolve_room_alias(&alias)
            .await
            .map(|r| r.room_id)
            .map_err(|e| format!("could not look up {alias}: {e}")),
        RoomRef::Name(n) => Err(format!("`{n}` is not a room ID or alias")),
    }
}

/// Log in with a new device, then make it cross-signed and recoverable. The old
/// session and store are set aside first and put back if the login fails.
async fn log_in<R: BufRead, W: Write>(
    io: &mut Io<R, W>,
    homeserver: &Url,
    user: &UserId,
    paths: &Paths,
    configured_passphrase: Option<&Path>,
    device_name: Option<&str>,
) -> anyhow::Result<Client> {
    let aside = matrix::SetAside::new(paths)?;
    let result = async {
        let passphrase =
            matrix::store_passphrase_at(configured_passphrase, paths, true)?.context("no store passphrase")?;
        let client = matrix::build_client(homeserver.as_str(), paths, &passphrase).await?;
        drop(passphrase);
        let mut tries = 0;
        let pw = loop {
            let pw = io.secret(&format!("Password for {user}"))?;
            match matrix::password_login(&client, user, device_name.unwrap_or("matrix-hallpass"), &pw, &paths.session)
                .await
            {
                Ok(()) => break pw,
                Err(e) => {
                    tries += 1;
                    io.say(&format!("Login failed: {e:#}"))?;
                    if tries >= TRIES {
                        bail!("login failed {TRIES} times");
                    }
                }
            }
        };
        Ok::<_, anyhow::Error>((client, pw))
    }
    .await;
    let (client, pw) = match result {
        Ok(v) => v,
        Err(e) => {
            aside.restore();
            return Err(e);
        }
    };
    for old in aside.kept() {
        io.say(&format!("The old device's files were moved to {} (delete them once the bot works).", old.display()))?;
    }
    io.say("Logged in. Setting up encryption...")?;

    // Account data only: the recovery state depends on it, and rooms are not needed.
    let mut filter = FilterDefinition::default();
    filter.room.rooms = Some(Vec::new());
    client
        .sync_once(SyncSettings::default().filter(Filter::FilterDefinition(filter)).timeout(Duration::ZERO))
        .await
        .context("first sync")?;
    let pw_fn = || Ok(Zeroizing::new(pw.to_string()));
    let mut outcome = matrix::ensure_recovery(&client, user, &pw_fn, None, &|| Ok(())).await?;
    let mut tries = 0;
    while matches!(outcome, Recovery::NeedsKey) {
        io.say("This account already has cross-signing (it was set up before, here or in another client).")?;
        let key = io.secret("Its recovery key (or security key)")?;
        match matrix::ensure_recovery(&client, user, &pw_fn, Some(&key), &|| Ok(())).await {
            Ok(o) => outcome = o,
            Err(e) => {
                tries += 1;
                io.say(&format!("That did not work: {e:#}"))?;
                if tries >= TRIES {
                    bail!("the recovery key was refused {TRIES} times; the login was kept, run setup again to retry");
                }
            }
        }
    }
    if let Recovery::Created(key) = &outcome {
        io.say(&format!(
            "\n================ RECOVERY KEY ================\n\n  {}\n\n==============================================\n\
             Save it now, for example in a password manager. It is not stored anywhere,\n\
             and you need it to log the bot in again without losing its encryption keys.",
            key.as_str()
        ))?;
        if io.tty {
            io.ask_opt("Press Enter once it is saved")?;
        }
    }
    match matrix::is_cross_signed(&client).await {
        Some(true) => io.say("This device is cross-signed.")?,
        Some(false) => io.say("Warning: this device is not cross-signed; encrypted rooms may not decrypt.")?,
        None => {}
    }
    Ok(client)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn answers() -> Answers {
        Answers {
            homeserver: Url::parse("https://matrix.example.org").unwrap(),
            user: "@hallpass:example.org".try_into().unwrap(),
            admins: vec!["@you:example.org".try_into().unwrap()],
            rooms: vec![
                SetupRoom { id: "!a:example.org".try_into().unwrap(), name: Some("main".into()) },
                SetupRoom { id: "!b:example.org".try_into().unwrap(), name: None },
            ],
            dry_run: false,
            log_room: Some("!log:example.org".try_into().unwrap()),
            check: Check::Phrase("I \"agree\" \\ to\tthe rules".into()),
            check_invited: true,
            state_dir: Some("/srv/hallpass \"x\"".into()),
        }
    }

    #[test]
    fn rendered_config_round_trips_and_validates() {
        let a = answers();
        let text = render_checked(&a).unwrap();
        let cfg: Config = toml::from_str(&text).unwrap();
        assert_eq!(cfg.matrix.user_id, a.user);
        assert_eq!(cfg.bot.admins, a.admins);
        assert_eq!(cfg.bot.log_room, a.log_room);
        assert_eq!(cfg.bot.control_room, a.log_room);
        assert!(cfg.bot.admin_room_only);
        assert_eq!(cfg.state_dir(), PathBuf::from("/srv/hallpass \"x\""));
        let ids: Vec<OwnedRoomId> = a.rooms.iter().map(|r| r.id.clone()).collect();
        assert_eq!(cfg.rooms.iter().map(|r| r.id.clone()).collect::<Vec<_>>(), ids);
        assert_eq!(cfg.rooms.iter().map(|r| r.name.clone()).collect::<Vec<_>>(), vec![Some("main".into()), None]);
        let p = cfg.policy_for(&ids[0], None);
        assert_eq!(p.phrase.as_deref(), Some("I \"agree\" \\ to\tthe rules"));
        assert!(!p.exempt_invited);
        for check in [Check::Any, Check::Code] {
            let b = Answers { check, check_invited: false, state_dir: None, log_room: None, ..answers() };
            let cfg: Config = toml::from_str(&render_checked(&b).unwrap()).unwrap();
            assert!(cfg.policy_for(&b.rooms[0].id, None).exempt_invited);
            assert!(cfg.matrix.store_passphrase_file.is_none() && cfg.matrix.password_file.is_none());
        }
        assert!(!cfg.matrix.allow_insecure_http);
        let plain = Answers { homeserver: Url::parse("http://synapse:8008").unwrap(), ..answers() };
        let cfg: Config = toml::from_str(&render_checked(&plain).unwrap()).unwrap();
        assert!(cfg.matrix.allow_insecure_http, "a plain http server accepted in setup stays usable");
    }

    /// Dry run goes in `[defaults]`: rooms added later by `watch` start in it, and a room's
    /// `dryrun <room> off` still overrides it.
    #[test]
    fn dry_run_is_a_default() {
        let a = Answers { dry_run: true, ..answers() };
        let text = render_checked(&a).unwrap();
        assert_eq!(text.matches("dry_run").count(), 1, "{text}");
        let cfg: Config = toml::from_str(&text).unwrap();
        assert!(!cfg.bot.dry_run);
        let later: OwnedRoomId = "!new:example.org".try_into().unwrap();
        for id in a.rooms.iter().map(|r| &r.id).chain([&later]) {
            assert!(cfg.dry(&cfg.policy_for(id, None)), "{id}");
            let off = config::PolicyLayer { dry_run: Some(false), ..Default::default() };
            assert!(!cfg.dry(&cfg.policy_for(id, Some(&off))));
        }
        let none = Answers { dry_run: false, ..answers() };
        assert!(!render_checked(&none).unwrap().contains("dry_run"));
        let no_rooms = Answers { dry_run: true, rooms: vec![], ..answers() };
        assert!(render_checked(&no_rooms).unwrap().contains("dry_run = true"));
    }

    #[test]
    fn room_names_are_checked_and_unique() {
        let mut io = Io { input: b"Timeout\nhas space\nmain\nMain2\n" as &[u8], out: Vec::new(), tty: false };
        assert_eq!(ask_room_name(&mut io, &["main".to_owned()]).unwrap().as_deref(), Some("main2"));
        let out = String::from_utf8(io.out).unwrap();
        assert!(out.contains("is a command") && out.contains("a-z") && out.contains("already"), "{out}");
        let mut io = Io { input: b"\n" as &[u8], out: Vec::new(), tty: false };
        assert_eq!(ask_room_name(&mut io, &[]).unwrap(), None, "the name is optional");
    }

    #[test]
    fn next_steps_name_the_starter_commands() {
        let steps = next_steps(&Answers { dry_run: true, ..answers() });
        for want in [".hallpass help", ".hallpass timeout main 15m", ".hallpass dryrun main off", "@you:example.org"] {
            assert!(steps.contains(want), "{want}: {steps}");
        }
        let steps = next_steps(&Answers { rooms: vec![answers().rooms[1].clone()], ..answers() });
        assert!(steps.contains(".hallpass timeout 15m") && !steps.contains("dryrun"), "{steps}");
    }

    #[test]
    fn next_steps_handles_zero_rooms() {
        let with_log = next_steps(&Answers { rooms: vec![], ..answers() });
        assert!(with_log.contains("in the control room !log:example.org"), "{with_log}");
        assert!(with_log.contains(".hallpass watch #room:example.org"), "{with_log}");
        assert!(with_log.contains("@you:example.org"), "{with_log}");

        let no_log = next_steps(&Answers { rooms: vec![], log_room: None, ..answers() });
        assert!(no_log.contains("in a DM with the bot"), "{no_log}");
        assert!(no_log.contains(".hallpass watch #room:example.org"), "{no_log}");

        for dry_run in [true, false] {
            let steps = next_steps(&Answers { rooms: vec![], dry_run, ..answers() });
            assert_eq!(steps.contains(".hallpass dryrun <room> off"), dry_run, "{steps}");
        }
    }

    #[test]
    fn a_bad_phrase_is_refused_before_writing() {
        let a = Answers { check: Check::Phrase("x".repeat(config::MAX_PHRASE_LEN + 1)), ..answers() };
        assert!(render_checked(&a).is_err());
    }

    #[test]
    fn answers_are_parsed_strictly() {
        assert_eq!(parse_users("@a:x, @b:y").unwrap().len(), 2);
        assert!(parse_users("you").is_err());
        assert!(parse_users(" , ").is_err());
        assert!(matches!(parse_room_ref("!r:x"), Ok(RoomRef::Id(_))));
        assert!(matches!(parse_room_ref("#r:x"), Ok(RoomRef::Alias(_))));
        assert!(parse_room_ref("room").is_err());
        assert_eq!(parse_check(" 2 "), Some(2));
        assert_eq!(parse_check("4"), None);
    }

    #[test]
    fn prompts_reask_and_take_defaults() {
        let mut io = Io { input: b"\nmaybe\ny\n" as &[u8], out: Vec::new(), tty: false };
        assert!(!io.yes("ok?", false).unwrap(), "empty answer takes the default");
        assert!(io.yes("ok?", false).unwrap(), "junk is re-asked");
        let mut io = Io { input: b"\nx\n" as &[u8], out: Vec::new(), tty: false };
        assert_eq!(io.ask("q", None).unwrap(), "x", "an empty answer without a default is re-asked");
        let mut io = Io { input: b"" as &[u8], out: Vec::new(), tty: false };
        assert!(io.ask("q", Some("d")).is_err(), "end of input stops setup");
        let mut io = Io { input: b"  hunter2  \n" as &[u8], out: Vec::new(), tty: false };
        assert_eq!(io.secret("pw").unwrap().as_str(), "hunter2");
        let long = format!("{}\n", "a".repeat(10_000));
        let mut io = Io { input: long.as_bytes(), out: Vec::new(), tty: false };
        assert_eq!(io.ask_opt("q").unwrap().len(), usize::try_from(MAX_LINE).unwrap(), "answers are bounded");
    }
}
