// SPDX-License-Identifier: AGPL-3.0-or-later
//! matrix-hallpass: removes joiners who do not pass a per-room check in time.

// The SDK's sync future nests past the default limit of 128 (E0275 on `tokio::spawn`).
#![recursion_limit = "256"]

mod actions;
mod audit;
mod commands;
mod config;
mod duration;
mod engine;
mod events;
mod levels;
mod matrix;
mod policy;
mod sdnotify;
mod secrets;
mod setup;
mod store;
mod sync;

#[cfg(test)]
mod testutil;
mod text;

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};

use anyhow::Context;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::{Notify, mpsc, watch};
use tracing_subscriber::EnvFilter;

use crate::config::{Config, LogFormat};

const USAGE: &str = "\
usage: matrix-hallpass [setup] [--config PATH] [--check-config] [--dry-run] [--version] [-h|--help]

  setup            log in interactively, set up encryption and write the config;
                   run it again to log in with a new device
  --config PATH    config file (default: /etc/matrix-hallpass/config.toml if it
                   exists, else config.toml in $STATE_DIRECTORY or ./data)
  --check-config   validate the config, state dir and secrets, then exit
  --dry-run        log actions without kicking or banning users
  --version        print the version and build information
  -h, --help       print this help";

/// Exit code after a failed database write or a network or server failure in encryption
/// setup: systemd restarts the bot, which replays from the last saved sync token.
const EXIT_REPLAY: u8 = 1;
/// Exit code for what the operator must fix: a bad config, missing secrets, a wrong
/// recovery key or password, a second instance, a read-only or corrupt state database,
/// a store that does not open or a recovery key that cannot be saved.
const EXIT_CONFIG: u8 = 2;
/// Exit code for a revoked token or a locked, suspended or deactivated account:
/// systemd should not restart into a loop.
const EXIT_AUTH: u8 = 3;

#[derive(Debug)]
struct Args {
    config: PathBuf,
    check: bool,
    setup: bool,
    dry_run: bool,
}

fn args() -> Result<Args, String> {
    parse_args(std::env::args_os().skip(1))
}

fn parse_args<I>(it: I) -> Result<Args, String>
where
    I: IntoIterator,
    I::Item: Into<std::ffi::OsString>,
{
    let mut out = Args { config: PathBuf::new(), check: false, setup: false, dry_run: false };
    let mut it = it.into_iter();
    while let Some(a) = it.next() {
        let a = a.into();
        match a.to_str() {
            Some("setup") if !out.setup => out.setup = true,
            Some("--config") => out.config = it.next().ok_or("--config needs a path")?.into().into(),
            Some("--check-config") => out.check = true,
            Some("--dry-run") => out.dry_run = true,
            Some("--version") => {
                println!("{}", commands::version_line());
                std::process::exit(0);
            }
            Some("--help" | "-h") => {
                println!("{USAGE}");
                std::process::exit(0);
            }
            _ => return Err(format!("unknown argument {}\n{USAGE}", a.to_string_lossy())),
        }
    }
    if out.setup && out.check {
        return Err(format!("setup and --check-config do not go together\n{USAGE}"));
    }
    if out.setup && out.dry_run {
        return Err(format!("setup and --dry-run do not go together\n{USAGE}"));
    }
    if out.config.as_os_str().is_empty() {
        out.config = config::default_config_path();
    }
    Ok(out)
}

fn run_setup(config: &std::path::Path) -> ExitCode {
    use std::io::IsTerminal;
    // Only warnings from the SDK; the wizard talks to the user itself.
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("warn")))
        .with_writer(std::io::stderr)
        .init();
    let rt = match tokio::runtime::Builder::new_multi_thread().enable_all().build() {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("cannot start the runtime: {e}");
            return ExitCode::FAILURE;
        }
    };
    let stdin = std::io::stdin();
    let tty = stdin.is_terminal();
    let mut io = setup::Io { input: stdin.lock(), out: std::io::stdout(), tty };
    match rt.block_on(setup::run(config, &mut io)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("\nsetup failed: {e:#}");
            ExitCode::FAILURE
        }
    }
}

fn init_logging(cfg: &Config) {
    // The SDK is chatty at info and may include request details at debug. Its HTTP
    // layer logs every non-2xx (expected 404s included) at ERROR; each failure is
    // also returned to our code, which logs it with context.
    let default = format!(
        "{},matrix_sdk=warn,matrix_sdk::http_client=off,matrix_sdk_base=warn,matrix_sdk_crypto=warn,matrix_sdk_sqlite=warn",
        cfg.logging.level
    );
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(default));
    let builder = tracing_subscriber::fmt().with_env_filter(filter).with_writer(std::io::stderr);
    match cfg.logging.format {
        LogFormat::Json => builder.json().flatten_event(true).with_current_span(false).init(),
        LogFormat::Pretty => {
            use std::io::IsTerminal;
            // journald adds its own timestamps.
            let ansi = std::io::stderr().is_terminal();
            if std::env::var_os("JOURNAL_STREAM").is_some() {
                builder.with_ansi(false).without_time().init();
            } else {
                builder.with_ansi(ansi).init();
            }
        }
    }
}

fn main() -> ExitCode {
    let args = match args() {
        Ok(a) => a,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::from(EXIT_CONFIG);
        }
    };
    if args.setup {
        return run_setup(&args.config);
    }
    let mut cfg = match Config::load(&args.config) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("config {}: {e}", args.config.display());
            if !args.config.exists() {
                eprintln!("no config yet? run `matrix-hallpass setup`");
            }
            return ExitCode::from(EXIT_CONFIG);
        }
    };
    if args.dry_run {
        cfg.bot.dry_run = true;
    }
    init_logging(&cfg);
    cfg.log_warnings();
    let state = cfg.state_dir();
    let paths = matrix::Paths::new(&state);
    if args.check {
        if let Err(e) = matrix::check_secrets(&cfg, &paths) {
            let hint = if std::env::var_os("CREDENTIALS_DIRECTORY").is_none() {
                " (systemd credentials are only visible inside the unit; run the check there)"
            } else {
                ""
            };
            eprintln!("secrets: {e:#}{hint}");
            return ExitCode::from(EXIT_CONFIG);
        }
        if let Err(e) = check_state_dir(&state) {
            eprintln!("state_dir {}: {e}", state.display());
            return ExitCode::from(EXIT_CONFIG);
        }
        let db_note = if state.join("state.db").exists() { "; state.db present" } else { "" };
        println!("config OK: {} watched room(s); secrets readable{db_note}", cfg.rooms.len());
        return ExitCode::SUCCESS;
    }
    if let Err(e) = matrix::check_secrets(&cfg, &paths) {
        tracing::error!("{e:#}");
        return ExitCode::from(EXIT_CONFIG);
    }
    // One instance per state directory: two would both kick and notify, and fight
    // over the session's refresh token. Held until the process exits.
    let _lock = match secrets::lock_state(&state) {
        Ok(f) => f,
        Err(e) => {
            tracing::error!("{e:#}");
            return ExitCode::from(EXIT_CONFIG);
        }
    };
    let rt = match tokio::runtime::Builder::new_multi_thread().enable_all().build() {
        Ok(rt) => rt,
        Err(e) => {
            tracing::error!(error = %e, "cannot start the runtime");
            return ExitCode::FAILURE;
        }
    };
    match rt.block_on(run(Arc::new(cfg), paths, args.config, args.dry_run)) {
        Ok(code) => code,
        Err(e) => {
            tracing::error!("{e:#}");
            ExitCode::FAILURE
        }
    }
}

/// Handle SIGTERM and SIGINT (stop) and SIGHUP (reload). The returned channel holds at
/// most one pending reload; a signal that finds it full is dropped, so a stop never waits.
fn spawn_signals(shutdown: &watch::Sender<bool>) -> anyhow::Result<mpsc::Receiver<()>> {
    let (reload_tx, reload_rx) = mpsc::channel(1);
    let tx = shutdown.clone();
    let mut term = signal(SignalKind::terminate())?;
    let mut int = signal(SignalKind::interrupt())?;
    let mut hup = signal(SignalKind::hangup())?;
    tokio::spawn(async move {
        let stop = |name: &str| {
            tracing::info!("{name}");
            sdnotify::notify("STOPPING=1");
            let _ = tx.send(true);
        };
        loop {
            tokio::select! {
                _ = term.recv() => {
                    stop("SIGTERM");
                    break;
                }
                _ = int.recv() => {
                    stop("SIGINT");
                    break;
                }
                _ = hup.recv() => {
                    tracing::info!("SIGHUP");
                    let _ = reload_tx.try_send(());
                }
            }
        }
    });
    Ok(reload_rx)
}

/// A database failure that a restart cannot fix exits with `EXIT_CONFIG`, so systemd does
/// not loop; any other engine error replays.
fn engine_exit_code(e: &anyhow::Error) -> u8 {
    if e.downcast_ref::<engine::DbFailure>().is_some_and(|f| f.permanent) { EXIT_CONFIG } else { EXIT_REPLAY }
}

async fn run(
    cfg: Arc<Config>,
    paths: matrix::Paths,
    config_path: PathBuf,
    cli_dry_run: bool,
) -> anyhow::Result<ExitCode> {
    let state = cfg.state_dir();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    // Up before login, so SIGTERM stops a login in progress and SIGHUP does not kill us.
    let reload_rx = spawn_signals(&shutdown_tx)?;
    let store = match store::Store::open(&state.join("state.db")) {
        Ok(s) => s,
        Err(e) if e.is_permanent() => {
            tracing::error!("{e}");
            return Ok(ExitCode::from(EXIT_CONFIG));
        }
        Err(e) => return Err(e).context("opening state.db"),
    };

    // The exit code a background task asked for (0: none); the first one wins.
    let exit = Arc::new(AtomicU8::new(0));
    let saved_token = match store.meta("sync_token") {
        Ok(t) => t,
        Err(e) if e.is_permanent() => {
            tracing::error!("state.db: {e}");
            return Ok(ExitCode::from(EXIT_CONFIG));
        }
        Err(e) => return Err(e).context("reading the saved sync token"),
    };
    let client = match matrix::connect(&cfg, &paths, shutdown_rx.clone(), saved_token.as_deref()).await {
        Ok(c) => c,
        Err(_) if *shutdown_rx.borrow() => {
            tracing::info!("stopped during login");
            return Ok(ExitCode::SUCCESS);
        }
        Err(e) if matrix::is_unrecoverable(&e) => {
            tracing::error!("{e:#}");
            return Ok(ExitCode::from(EXIT_CONFIG));
        }
        Err(e) => return Err(e),
    };

    let (results_tx, results_rx) = mpsc::channel(1024);
    let actions = actions::Actions::new(
        client.clone(),
        cfg.matrix.user_id.clone(),
        config::ACTION_CONCURRENCY,
        results_tx,
        shutdown_rx.clone(),
    );
    let audit = audit::Audit::start(Some(actions.clone()), cfg.bot.log_room.clone(), config::AUDIT_FLUSH_INTERVAL);
    matrix::watch_session(&client, paths.session.clone(), audit.clone(), shutdown_tx.clone(), exit.clone());
    let mut engine = match engine::Engine::new(cfg.clone(), store, actions.clone(), audit.clone(), results_rx) {
        Ok(e) => e,
        Err(e)
            if e.downcast_ref::<store::StoreError>().is_some_and(store::StoreError::is_permanent)
                || engine_exit_code(&e) == EXIT_CONFIG =>
        {
            tracing::error!("state.db: {e:#}");
            return Ok(ExitCode::from(EXIT_CONFIG));
        }
        Err(e) => return Err(e),
    };
    engine.config_path = Some(config_path);
    engine.set_cli_dry_run(cli_dry_run);
    // The token read at start: a second read that failed would start a fresh sync.
    let token = saved_token;
    let next_deadline = engine.next_deadline();
    let health = engine.sync_health();

    let (sync_tx, sync_rx) = mpsc::channel(64);
    let first_sync = Arc::new(Notify::new());
    let sync_task = tokio::spawn(
        sync::SyncLoop {
            client: client.clone(),
            bot: cfg.matrix.user_id.clone(),
            token,
            tx: sync_tx,
            first_sync: first_sync.clone(),
            next_deadline,
            health,
        }
        .run(shutdown_rx.clone()),
    );

    let e2ee_task = {
        let cfg = cfg.clone();
        let audit = audit.clone();
        let client = client.clone();
        let exit = exit.clone();
        let shutdown = shutdown_tx.clone();
        let mut stop = shutdown_rx.clone();
        tokio::spawn(async move {
            tokio::select! {
                () = first_sync.notified() => {}
                _ = stop.wait_for(|s| *s) => return,
            }
            if let Err(e) = matrix::setup_e2ee(client, &cfg, &paths, &audit).await {
                audit.record(audit::Level::Error, "encryption setup failed", None, None, &format!("{e:#}"));
                let code = if matrix::has_account_failure(&e) {
                    EXIT_AUTH
                } else if matrix::is_unrecoverable(&e) {
                    EXIT_CONFIG
                } else {
                    EXIT_REPLAY
                };
                matrix::stop_with(&exit, &shutdown, code);
            }
        })
    };

    if let Err(e) = engine.run(sync_rx, shutdown_rx, reload_rx).await {
        tracing::error!("{e:#}");
        sdnotify::notify("STOPPING=1");
        matrix::stop_with(&exit, &shutdown_tx, engine_exit_code(&e));
    }
    let _ = shutdown_tx.send(true);
    // `panic = "abort"` and no task abort: the join cannot fail.
    let sync_result = sync_task.await.expect("sync task is never cancelled");
    // Let queued requests and a running E2EE setup finish, within systemd's 30 s stop
    // timeout. Cutting setup short between enabling recovery and saving the key loses it.
    let drain = async {
        let _ = tokio::join!(e2ee_task, engine.drain_results(&actions));
    };
    if tokio::time::timeout(std::time::Duration::from_secs(25), drain).await.is_err() {
        tracing::warn!("some requests were still running at shutdown");
    }
    if let Err(e) = sync_result {
        tracing::error!("{e:#}");
        return Ok(ExitCode::from(EXIT_AUTH));
    }
    Ok(ExitCode::from(exit.load(Ordering::SeqCst)))
}

/// Check the bot can write in `state`: create and delete a temp file there. A missing
/// directory is created at start (often by systemd `StateDirectory=` as another user), so
/// then only its nearest existing ancestor must be a directory.
fn check_state_dir(state: &std::path::Path) -> Result<(), String> {
    if state.symlink_metadata().is_ok() && !state.exists() {
        return Err(format!("directory {} is a broken symlink", state.display()));
    }
    let dir = state.ancestors().find(|p| !p.as_os_str().is_empty() && p.exists()).unwrap_or(std::path::Path::new("."));
    let what = if dir == state { "directory".to_owned() } else { format!("ancestor {}", dir.display()) };
    if !std::fs::metadata(dir).map_err(|e| e.to_string())?.is_dir() {
        return Err(format!("{what} is not a directory"));
    }
    if dir != state {
        return Ok(());
    }
    let probe = dir.join(format!(".hallpass-check.{}", std::process::id()));
    // A probe left by an earlier run with the same pid (every container start is pid 1) is reused.
    std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&probe)
        .and_then(|_| std::fs::remove_file(&probe))
        .map_err(|e| format!("cannot write in {what}: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The image tag in the docs, the Quadlet unit and the landing page, and the
    /// Containerfile's default version, follow Cargo.toml, so a version bump updates them.
    #[test]
    fn published_files_name_this_version() {
        let v = env!("CARGO_PKG_VERSION");
        let image = format!("ghcr.io/ceearrbee/matrix-hallpass:{v}");
        for (name, text) in [
            ("README.org", include_str!("../README.org")),
            ("docs/install.org", include_str!("../docs/install.org")),
            ("deploy/matrix-hallpass.container", include_str!("../deploy/matrix-hallpass.container")),
            ("site/index.html", include_str!("../site/index.html")),
            ("site/install.html", include_str!("../site/install.html")),
        ] {
            let tags: Vec<&str> =
                text.match_indices("ghcr.io/ceearrbee/matrix-hallpass:").map(|(i, _)| &text[i..]).collect();
            assert!(!tags.is_empty(), "{name} names no image");
            for t in tags {
                assert!(
                    t.starts_with(&image)
                        && !t[image.len()..].starts_with(|c: char| c.is_ascii_alphanumeric() || c == '.' || c == '-'),
                    "{name}: {}",
                    t.lines().next().unwrap_or("")
                );
            }
        }
        let hub_image = format!("docker.io/ceearrbee/matrix-hallpass:{v}");
        for (name, text) in
            [("README.org", include_str!("../README.org")), ("docs/install.org", include_str!("../docs/install.org"))]
        {
            let tags: Vec<&str> =
                text.match_indices("docker.io/ceearrbee/matrix-hallpass:").map(|(i, _)| &text[i..]).collect();
            assert!(!tags.is_empty(), "{name} names no Docker Hub image");
            for t in tags {
                assert!(
                    t.starts_with(&hub_image)
                        && !t[hub_image.len()..]
                            .starts_with(|c: char| c.is_ascii_alphanumeric() || c == '.' || c == '-'),
                    "{name}: {}",
                    t.lines().next().unwrap_or("")
                );
            }
        }
        let footer = format!("matrix-hallpass {v} ·");
        for (name, site) in [
            ("site/index.html", include_str!("../site/index.html")),
            ("site/install.html", include_str!("../site/install.html")),
            ("site/admins.html", include_str!("../site/admins.html")),
            ("site/moderators.html", include_str!("../site/moderators.html")),
            ("site/how-it-works.html", include_str!("../site/how-it-works.html")),
        ] {
            assert!(site.contains(&footer), "{name} footer version");
        }
        let containerfile = include_str!("../deploy/Containerfile");
        assert!(containerfile.contains(&format!("ARG VERSION={v}\n")), "deploy/Containerfile ARG VERSION");
    }

    #[test]
    fn state_dir_check_writes_a_probe_in_the_directory_or_its_nearest_ancestor() {
        use std::os::unix::fs::PermissionsExt;
        let d = crate::testutil::TempDir::new("statedir");
        std::fs::write(d.join(format!(".hallpass-check.{}", std::process::id())), "old").unwrap();
        check_state_dir(&d).unwrap();
        check_state_dir(&d.join("new").join("deeper")).unwrap();
        assert_eq!(std::fs::read_dir(&*d).unwrap().count(), 0, "the probe is deleted");
        let file = d.join("file");
        std::fs::write(&file, "").unwrap();
        assert!(check_state_dir(&file).unwrap_err().contains("not a directory"));
        assert!(check_state_dir(&file.join("sub")).unwrap_err().contains("not a directory"));
        let ro = d.join("ro");
        std::fs::create_dir(&ro).unwrap();
        std::fs::set_permissions(&ro, std::fs::Permissions::from_mode(0o500)).unwrap();
        // Root writes anyway; there is nothing to test then.
        if std::fs::File::create(ro.join("x")).is_err() {
            assert!(check_state_dir(&ro).unwrap_err().contains("cannot write"));
            // A missing directory is created at start, possibly by systemd as another user.
            assert!(check_state_dir(&ro.join("new")).is_ok());
        }
        std::fs::set_permissions(&ro, std::fs::Permissions::from_mode(0o700)).unwrap();
    }

    #[test]
    fn a_database_failure_exits_with_the_replay_or_the_config_code() {
        let failure = |permanent| anyhow::Error::new(engine::DbFailure { why: "x".into(), permanent });
        assert_eq!(engine_exit_code(&failure(false)), EXIT_REPLAY);
        assert_eq!(engine_exit_code(&failure(true)), EXIT_CONFIG);
        assert_eq!(engine_exit_code(&anyhow::anyhow!("other")), EXIT_REPLAY);
    }

    #[test]
    fn args_rejects_setup_and_check_config_in_any_order() {
        let err1 = parse_args(["setup", "--check-config"]).unwrap_err();
        assert!(err1.starts_with("setup and --check-config do not go together"));

        let err2 = parse_args(["--check-config", "setup"]).unwrap_err();
        assert!(err2.starts_with("setup and --check-config do not go together"));
    }

    #[test]
    fn args_rejects_setup_with_dry_run() {
        assert!(parse_args(["setup", "--dry-run"]).is_err());
        assert!(parse_args(["--dry-run", "setup"]).is_err());
    }
}
