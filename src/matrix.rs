// SPDX-License-Identifier: AGPL-3.0-or-later
//! Client setup: encrypted store, session persistence, login, cross-signing and
//! recovery.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

use anyhow::{Context, bail};
use futures_util::StreamExt;
use matrix_sdk::authentication::matrix::MatrixSession;
use matrix_sdk::config::RequestConfig;
use matrix_sdk::encryption::recovery::RecoveryState;
use matrix_sdk::encryption::{BackupDownloadStrategy, EncryptionSettings};
use matrix_sdk::ruma::UserId;
use matrix_sdk::ruma::api::client::uiaa::{self, MatrixUserIdentifier, UserIdentifier};
use matrix_sdk::ruma::api::error::ErrorKind;
use matrix_sdk::store::{RoomLoadSettings, StateStoreDataKey, StateStoreDataValue};
use matrix_sdk::{Client, ClientBuildError, RefreshTokenError, SessionChange};
use tokio::sync::{broadcast, watch};

use crate::audit::{Audit, Level};
use crate::config::Config;
use crate::secrets;

const MIN_PASSPHRASE_LEN: usize = 16;

pub struct Paths {
    pub sdk: PathBuf,
    pub session: PathBuf,
    pub recovery_key_out: PathBuf,
    /// The generated store passphrase, used when none is configured.
    pub passphrase: PathBuf,
}

impl Paths {
    pub fn new(state: &Path) -> Self {
        Paths {
            sdk: state.join("sdk"),
            session: state.join("session.json"),
            recovery_key_out: state.join("recovery-key"),
            passphrase: state.join("store-passphrase"),
        }
    }
}

/// An error a restart cannot fix. `main` exits with `EXIT_CONFIG` for it, so systemd
/// does not restart the bot in a loop.
#[derive(Debug)]
pub struct Unrecoverable(anyhow::Error);

impl std::fmt::Display for Unrecoverable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:#}", self.0)
    }
}

impl std::error::Error for Unrecoverable {}

pub fn unrecoverable(e: impl Into<anyhow::Error>) -> anyhow::Error {
    anyhow::Error::new(Unrecoverable(e.into()))
}

pub fn is_unrecoverable(e: &anyhow::Error) -> bool {
    e.downcast_ref::<Unrecoverable>().is_some()
}

/// Errors a retry cannot fix: a revoked token, an account the server has locked, suspended
/// or deactivated, or a refresh token the server rejected (the SDK nests that in `RefreshToken`).
pub fn is_account_failure(e: &matrix_sdk::Error) -> bool {
    if let matrix_sdk::Error::Http(http) = e
        && let matrix_sdk::HttpError::RefreshToken(refresh) = &**http
    {
        return refresh_rejected(refresh);
    }
    matches!(
        e.client_api_error_kind(),
        Some(
            ErrorKind::UnknownToken(_)
                | ErrorKind::MissingToken
                | ErrorKind::UserLocked
                | ErrorKind::UserSuspended
                | ErrorKind::UserDeactivated
        )
    )
}

/// Whether `e` holds an SDK error from `is_account_failure` (a revoked token mid-setup).
pub fn has_account_failure(e: &anyhow::Error) -> bool {
    use matrix_sdk::encryption::recovery::RecoveryError;
    e.chain().any(|c| {
        c.downcast_ref::<matrix_sdk::Error>().is_some_and(is_account_failure)
            || matches!(c.downcast_ref::<RecoveryError>(), Some(RecoveryError::Sdk(sdk)) if is_account_failure(sdk))
    })
}

/// Stop the bot with exit code `code`. The first code set wins.
pub fn stop_with(exit: &AtomicU8, shutdown: &watch::Sender<bool>, code: u8) {
    let _ = exit.compare_exchange(0, code, Ordering::SeqCst, Ordering::SeqCst);
    let _ = shutdown.send(true);
}

fn password(cfg: &Config) -> anyhow::Result<zeroize::Zeroizing<String>> {
    let path = secrets::locate(cfg.matrix.password_file.as_deref(), "password")
        .context("no password: set matrix.password_file or pass the `password` credential")?;
    secrets::read(&path)
}

fn read_passphrase(path: &Path) -> anyhow::Result<zeroize::Zeroizing<String>> {
    let passphrase = secrets::read(path)?;
    if passphrase.chars().count() < MIN_PASSPHRASE_LEN {
        bail!("the store passphrase in {} must be at least {MIN_PASSPHRASE_LEN} characters", path.display());
    }
    Ok(passphrase)
}

/// An unreadable directory counts as full, so nothing replaces or deletes it.
fn store_is_empty(sdk: &Path) -> bool {
    match std::fs::read_dir(sdk) {
        Ok(mut d) => d.next().is_none(),
        Err(e) => e.kind() == std::io::ErrorKind::NotFound,
    }
}

/// The store passphrase: the configured file, the `store_passphrase` credential, or
/// `<state>/store-passphrase`, generated (when `create`) only for an empty SDK store.
/// `Ok(None)`: it would be generated, and `create` is false.
pub fn store_passphrase(
    cfg: &Config,
    paths: &Paths,
    create: bool,
) -> anyhow::Result<Option<zeroize::Zeroizing<String>>> {
    store_passphrase_at(cfg.matrix.store_passphrase_file.as_deref(), paths, create)
}

/// `store_passphrase` with the configured file given directly.
pub fn store_passphrase_at(
    configured: Option<&Path>,
    paths: &Paths,
    create: bool,
) -> anyhow::Result<Option<zeroize::Zeroizing<String>>> {
    let explicit =
        configured.map(Path::to_path_buf).or_else(|| secrets::locate(None, "store_passphrase").filter(|p| p.exists()));
    if let Some(path) = explicit {
        let passphrase = read_passphrase(&path)?;
        if paths.passphrase.exists() && read_passphrase(&paths.passphrase)?.as_str() != passphrase.as_str() {
            bail!(
                "{} and {} hold different store passphrases, and only one opens the store; remove the wrong one",
                path.display(),
                paths.passphrase.display()
            );
        }
        return Ok(Some(passphrase));
    }
    if paths.passphrase.exists() {
        return read_passphrase(&paths.passphrase).map(Some);
    }
    if !store_is_empty(&paths.sdk) {
        bail!(
            "no store passphrase, but {} holds an encrypted store; give the passphrase it was made with \
             (matrix.store_passphrase_file or the `store_passphrase` credential)",
            paths.sdk.display()
        );
    }
    if !create {
        return Ok(None);
    }
    let mut raw = zeroize::Zeroizing::new([0u8; 32]);
    getrandom::fill(raw.as_mut_slice()).map_err(|e| anyhow::anyhow!("OS random source: {e}"))?;
    let mut hex = zeroize::Zeroizing::new(String::with_capacity(64));
    for b in raw.iter() {
        hex.push(char::from_digit(u32::from(b >> 4), 16).unwrap_or('0'));
        hex.push(char::from_digit(u32::from(b & 0xf), 16).unwrap_or('0'));
    }
    let mut bytes = zeroize::Zeroizing::new(Vec::with_capacity(hex.len() + 1));
    bytes.extend_from_slice(hex.as_bytes());
    bytes.push(b'\n');
    secrets::write_new_private(&paths.passphrase, &bytes)
        .with_context(|| format!("writing {}", paths.passphrase.display()))?;
    tracing::info!(path = %paths.passphrase.display(), "generated a store passphrase");
    Ok(Some(hex))
}

/// Check the secrets this start needs, without connecting: the store passphrase,
/// the password if there is no saved session yet, and a configured recovery key.
/// A failure here is a configuration error; restarting will not fix it.
pub fn check_secrets(cfg: &Config, paths: &Paths) -> anyhow::Result<()> {
    drop(store_passphrase(cfg, paths, false)?);
    if !paths.session.exists() {
        drop(
            password(cfg).context(
                "no saved session yet, so the first login needs the password (or run `matrix-hallpass setup`)",
            )?,
        );
    }
    if let Some(path) = secrets::locate(cfg.matrix.recovery_key_file.as_deref(), "recovery_key")
        .filter(|p| cfg.matrix.recovery_key_file.is_some() || p.exists())
    {
        drop(secrets::read(&path).context("matrix.recovery_key_file")?);
    }
    Ok(())
}

/// The user a saved session belongs to, if there is one.
pub fn saved_session_user(path: &Path) -> anyhow::Result<Option<matrix_sdk::ruma::OwnedUserId>> {
    if !path.exists() {
        return Ok(None);
    }
    let data = zeroize::Zeroizing::new(std::fs::read(path).with_context(|| format!("reading {}", path.display()))?);
    let session: MatrixSession =
        serde_json::from_slice(&data).with_context(|| format!("reading {}", path.display()))?;
    Ok(Some(session.meta.user_id))
}

/// The saved session and SDK store, moved aside (with one timestamp) before a new
/// login, so a failed login can put them back.
pub struct SetAside {
    moved: Vec<(PathBuf, PathBuf)>,
    sdk: PathBuf,
    session: PathBuf,
}

impl SetAside {
    pub fn new(paths: &Paths) -> anyhow::Result<Self> {
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or((0, 0), |d| (d.as_secs(), d.subsec_nanos()));
        let mut moved = Vec::new();
        let mut candidates = vec![paths.session.clone()];
        if !store_is_empty(&paths.sdk) {
            candidates.push(paths.sdk.clone());
        }
        for from in candidates.into_iter().filter(|p| p.exists()) {
            let name = from.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
            let to = from.with_file_name(format!("{name}.old-{}-{}", stamp.0, stamp.1));
            if let Err(e) = std::fs::rename(&from, &to) {
                Self { moved, sdk: paths.sdk.clone(), session: paths.session.clone() }.restore();
                return Err(e).with_context(|| format!("moving {} to {}", from.display(), to.display()));
            }
            moved.push((from, to));
        }
        Ok(Self { moved, sdk: paths.sdk.clone(), session: paths.session.clone() })
    }

    /// Undo: drop the new (empty or half-made) store and any session the new login saved,
    /// then move everything back. A new session must not pair with the old store.
    pub fn restore(self) {
        if let Err(e) = std::fs::remove_file(&self.session)
            && e.kind() != std::io::ErrorKind::NotFound
        {
            tracing::error!(error = %e, path = %self.session.display(), "could not remove the new session");
        }
        if self.moved.iter().any(|(from, _)| *from == self.sdk) || store_is_empty(&self.sdk) {
            let _ = std::fs::remove_dir_all(&self.sdk);
        }
        for (from, to) in self.moved.iter().rev() {
            if let Err(e) = std::fs::rename(to, from) {
                tracing::error!(error = %e, from = %to.display(), to = %from.display(), "could not move back");
            }
        }
    }

    /// Where the old files went (to tell the user).
    pub fn kept(&self) -> Vec<PathBuf> {
        self.moved.iter().map(|(_, to)| to.clone()).collect()
    }
}

/// Whether the SDK store holds a logged-in device (the crypto store has its account).
/// A store made by a login that then failed does not. When unsure, `true`: a store is
/// never treated as empty by mistake.
fn store_holds_device(sdk: &Path) -> bool {
    use rusqlite::{Connection, OpenFlags, OptionalExtension};
    let db = sdk.join("matrix-sdk-crypto.sqlite3");
    if !db.exists() {
        return false;
    }
    let Ok(conn) = Connection::open_with_flags(&db, OpenFlags::SQLITE_OPEN_READ_ONLY) else { return true };
    match conn.query_row("SELECT 1 FROM kv WHERE key = 'account'", [], |_| Ok(())).optional() {
        Ok(row) => row.is_some(),
        Err(e) => !e.to_string().contains("no such table"),
    }
}

/// A password login makes a new device, and the SDK refuses a store that belongs to
/// another one. Move a store that holds a device aside (it keeps the old device's
/// keys, so it is never deleted). A store left by a failed login stays where it is.
fn set_aside_old_device(paths: &Paths) -> anyhow::Result<Option<SetAside>> {
    if paths.session.exists() || !store_holds_device(&paths.sdk) {
        return Ok(None);
    }
    SetAside::new(paths).map(Some)
}

/// A saved session needs its device's keys in the SDK store. With the store empty, the
/// bot would sync but never decrypt anything, so refuse to start.
fn check_session_has_device(paths: &Paths) -> anyhow::Result<()> {
    if paths.session.exists() && !store_holds_device(&paths.sdk) {
        return Err(unrecoverable(anyhow::anyhow!(
            "{} exists but the SDK store {} holds no device, so encrypted messages cannot be read; \
             rerun `matrix-hallpass setup`",
            paths.session.display(),
            paths.sdk.display()
        )));
    }
    Ok(())
}

fn save_session(path: &Path, client: &Client) -> anyhow::Result<()> {
    let session = client.matrix_auth().session().context("client has no session to save")?;
    let json = zeroize::Zeroizing::new(serde_json::to_vec(&session)?);
    secrets::write_private(path, &json).with_context(|| format!("saving session to {}", path.display()))
}

/// Build the client on the encrypted store in `paths.sdk`.
pub async fn build_client(homeserver: &str, paths: &Paths, passphrase: &str) -> anyhow::Result<Client> {
    secrets::ensure_private_dir(&paths.sdk)?;
    let client = Client::builder()
        .homeserver_url(homeserver)
        .sqlite_store(&paths.sdk, Some(passphrase))
        .handle_refresh_tokens()
        // Unused here, and an error in it would fail the whole sync.
        .with_event_cache(false)
        .with_encryption_settings(EncryptionSettings {
            // Done by hand below, so a server that wants UIA gets the password.
            auto_enable_cross_signing: false,
            backup_download_strategy: BackupDownloadStrategy::AfterDecryptionFailure,
            auto_enable_backups: true,
        })
        // 60 s covers a large first sync (sync_once adds the long-poll time on top).
        // No SDK retries: a 429 reaches the caller, which honours retry_after.
        .request_config(RequestConfig::new().timeout(Duration::from_secs(60)).disable_retry())
        .build()
        .await
        .context("building the Matrix client")?;
    Ok(client)
}

/// Log in with the password (a new device) and save the session.
pub async fn password_login(
    client: &Client,
    user: &UserId,
    device_name: &str,
    pw: &str,
    session: &Path,
) -> anyhow::Result<()> {
    let resp = client
        .matrix_auth()
        .login_username(user, pw)
        .initial_device_display_name(device_name)
        .request_refresh_token()
        .send()
        .await
        .map_err(|e| {
            use matrix_sdk::ruma::api::error::ErrorKind;
            // A rejected password or account will not log in on a retry either.
            let refused = matches!(
                e.client_api_error_kind(),
                Some(ErrorKind::Forbidden | ErrorKind::UserDeactivated | ErrorKind::InvalidUsername)
            );
            let e = anyhow::Error::new(e).context("logging in");
            if refused { unrecoverable(e) } else { e }
        })?;
    check_login(&resp.user_id, user, || save_session(session, client))?;
    tracing::info!(user = %resp.user_id, device = %resp.device_id, "logged in with a new device");
    Ok(())
}

/// After a login: it must be the configured account, and the session must be saved. Both
/// failures are unrecoverable: the new device exists on the server, and a restart would
/// make another one each time.
fn check_login(logged_in: &UserId, wanted: &UserId, save: impl FnOnce() -> anyhow::Result<()>) -> anyhow::Result<()> {
    if logged_in != wanted {
        return Err(unrecoverable(anyhow::anyhow!("logged in as {logged_in}, but the config says {wanted}")));
    }
    save().map_err(unrecoverable)
}

/// Whether restoring the session failed on a busy SDK store, a failing disk or no memory: a restart can
/// pass. The SDK wraps the SQLite error where it cannot be downcast, so its `Debug` text is
/// matched. Anything else (another device's store, a bad passphrase, corruption) stays.
fn is_transient_store_error(e: &matrix_sdk::Error) -> bool {
    use std::io::ErrorKind::{NotFound, PermissionDenied, ReadOnlyFilesystem};
    const TRANSIENT: [&str; 8] = [
        "DatabaseBusy",
        "DatabaseLocked",
        "SystemIoFailure",
        "DiskFull",
        "OutOfMemory",
        "FileLockingProtocolFailed",
        "OperationInterrupted",
        "Pool(Timeout(",
    ];
    if let matrix_sdk::Error::Io(io) = e {
        return !matches!(io.kind(), NotFound | PermissionDenied | ReadOnlyFilesystem);
    }
    let text = format!("{e:?}");
    TRANSIENT.iter().any(|code| text.contains(code))
}

/// Restore a saved session into the client. A store that belongs to another device
/// stays wrong on restart; a busy store or a disk error may pass.
async fn restore(client: &Client, session: MatrixSession) -> anyhow::Result<()> {
    client.matrix_auth().restore_session(session, RoomLoadSettings::default()).await.map_err(|e| {
        let transient = is_transient_store_error(&e);
        let e = anyhow::Error::new(e).context("restoring the saved session");
        if transient { e } else { unrecoverable(e) }
    })
}

/// Whether `build_client` failed because the store does not open with this passphrase.
fn is_wrong_store_passphrase(e: &anyhow::Error) -> bool {
    e.chain()
        .filter_map(|c| c.downcast_ref::<ClientBuildError>())
        .any(|c| matches!(c, ClientBuildError::SqliteStore(s) if format!("{s:?}").starts_with("InitCipher")))
}

/// The saved session, for the configured user. A bad file stays bad on restart.
fn load_saved_session(path: &Path, user: &UserId) -> anyhow::Result<MatrixSession> {
    let meta = std::fs::metadata(path).with_context(|| format!("reading {}", path.display()))?;
    if std::os::unix::fs::PermissionsExt::mode(&meta.permissions()) & 0o077 != 0 {
        return Err(unrecoverable(anyhow::anyhow!("{} must be mode 0600", path.display())));
    }
    let data = zeroize::Zeroizing::new(std::fs::read(path).with_context(|| format!("reading {}", path.display()))?);
    let session: MatrixSession = serde_json::from_slice(&data).map_err(|e| {
        unrecoverable(
            anyhow::Error::new(e)
                .context(format!("{} is not a saved session; remove it to log in again", path.display())),
        )
    })?;
    if session.meta.user_id != user {
        return Err(unrecoverable(anyhow::anyhow!(
            "the saved session is for {}, not {user}; remove {} to log in again",
            session.meta.user_id,
            path.display()
        )));
    }
    Ok(session)
}

/// How often a failed session save is tried again.
const SESSION_SAVE_RETRY: Duration = Duration::from_secs(60);

/// Saves the session after a token refresh and tracks a streak of failed saves.
#[derive(Default)]
struct SessionSaver {
    failing: bool,
}

impl SessionSaver {
    /// Try to save. The first failure of a streak, and the recovery, go to the log room.
    fn save(&mut self, save: impl FnOnce() -> anyhow::Result<()>, audit: &Audit) {
        match save() {
            Ok(()) => {
                if std::mem::take(&mut self.failing) {
                    audit.record(Level::Info, "session saved", None, None, "the refreshed login is on disk again");
                }
            }
            Err(e) => {
                tracing::error!("could not save the refreshed session; retrying: {e:#}");
                if !std::mem::replace(&mut self.failing, true) {
                    let detail = format!("{e:#}; retrying every minute. Until it is saved, a restart cannot log in.");
                    audit.record(Level::Error, "session not saved", None, None, &detail);
                }
            }
        }
    }
}

/// First wait after a failed token refresh; it doubles up to `REFRESH_RETRY_MAX`.
const REFRESH_RETRY: Duration = Duration::from_secs(2);
const REFRESH_RETRY_MAX: Duration = Duration::from_secs(120);

/// Whether the homeserver itself refused the refresh token. A timeout, DNS failure or 5xx
/// is not a refusal: the sync loop retries, and the SDK refreshes again with it.
pub fn refresh_rejected(e: &RefreshTokenError) -> bool {
    match e {
        RefreshTokenError::RefreshTokenRequired | RefreshTokenError::OAuth(_) => true,
        RefreshTokenError::MatrixAuth(http) => matches!(
            http.client_api_error_kind(),
            Some(
                ErrorKind::UnknownToken(_)
                    | ErrorKind::Forbidden
                    | ErrorKind::MissingToken
                    | ErrorKind::UserLocked
                    | ErrorKind::UserSuspended
                    | ErrorKind::UserDeactivated
            )
        ),
    }
}

/// How `refresh_until_settled` ended.
enum Refresh {
    Done,
    Rejected(RefreshTokenError),
    Stopped,
}

/// Call `refresh` until it works, the server rejects the refresh token, or `stop` turns true.
/// Any other failure waits (`first`, doubling up to `cap`) and tries again. If `tokens`
/// changed while waiting, the SDK refreshed on its own, so another refresh would rotate them again.
async fn refresh_until_settled<F, Fut, T: PartialEq>(
    mut refresh: F,
    tokens: impl Fn() -> T,
    stop: &mut watch::Receiver<bool>,
    first: Duration,
    cap: Duration,
) -> Refresh
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<(), RefreshTokenError>>,
{
    let before = tokens();
    let mut wait = first;
    loop {
        let err = match refresh().await {
            Ok(()) => return Refresh::Done,
            Err(e) => e,
        };
        if refresh_rejected(&err) {
            return Refresh::Rejected(err);
        }
        tracing::warn!(error = %err, retry_in = ?wait, "token refresh failed; trying again");
        tokio::select! {
            _ = stop.wait_for(|s| *s) => return Refresh::Stopped,
            () = tokio::time::sleep(wait) => {}
        }
        if tokens() != before {
            return Refresh::Done;
        }
        wait = (wait * 2).min(cap);
    }
}

/// Drop the session changes queued so far.
fn drain(changes: &mut broadcast::Receiver<SessionChange>) {
    use broadcast::error::TryRecvError::{Closed, Empty};
    while !matches!(changes.try_recv(), Err(Empty | Closed)) {}
}

/// Keep the saved session current as tokens refresh. An unknown-token report means the
/// server rejected the SDK's refresh (or there is no refresh token); refresh once more, and
/// stop (exit 3) when that is rejected too. A failed save is retried every minute: the old
/// refresh token is dead once the new one is used.
pub fn watch_session(client: &Client, path: PathBuf, audit: Audit, shutdown: watch::Sender<bool>, exit: Arc<AtomicU8>) {
    let mut changes = client.subscribe_to_session_changes();
    let client = client.clone();
    let mut stop = shutdown.subscribe();
    tokio::spawn(async move {
        let mut saver = SessionSaver::default();
        loop {
            let change = tokio::select! {
                change = changes.recv() => change,
                () = tokio::time::sleep(SESSION_SAVE_RETRY), if saver.failing => {
                    saver.save(|| save_session(&path, &client), &audit);
                    continue;
                }
            };
            match change {
                Ok(SessionChange::TokensRefreshed) => saver.save(|| save_session(&path, &client), &audit),
                Ok(SessionChange::UnknownToken(info)) => {
                    tracing::warn!(soft_logout = info.soft_logout, "access token not accepted; refreshing it");
                    match refresh_until_settled(
                        || client.refresh_access_token(),
                        || client.session_tokens(),
                        &mut stop,
                        REFRESH_RETRY,
                        REFRESH_RETRY_MAX,
                    )
                    .await
                    {
                        Refresh::Done => {
                            tracing::info!("access token refreshed");
                            // Reports queued during the outage are answered by this refresh.
                            drain(&mut changes);
                            saver.save(|| save_session(&path, &client), &audit);
                        }
                        Refresh::Rejected(e) => {
                            tracing::error!("the homeserver rejected the refresh token; stopping: {e}");
                            stop_with(&exit, &shutdown, crate::EXIT_AUTH);
                            return;
                        }
                        Refresh::Stopped => {
                            // The SDK may have rotated the tokens before the stop.
                            saver.save(|| save_session(&path, &client), &audit);
                            return;
                        }
                    }
                }
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    tracing::warn!(skipped = n, "session change channel lagged; saving session");
                    saver.save(|| save_session(&path, &client), &audit);
                }
                Err(broadcast::error::RecvError::Closed) => return,
            }
        }
    });
}

/// Build the client and log in (or restore the saved session). A failure that a
/// restart cannot fix is marked `unrecoverable`. When `stop` turns true during the
/// login, this returns an error. A store set aside for a new device goes back on any error.
pub async fn connect(
    cfg: &Config,
    paths: &Paths,
    mut stop: watch::Receiver<bool>,
    sync_token: Option<&str>,
) -> anyhow::Result<Client> {
    let aside = set_aside_old_device(paths)?;
    if let Some(aside) = &aside {
        tracing::warn!(
            kept = ?aside.kept(),
            "no saved session, so this login makes a new device; the SDK store of the old device was moved aside (delete it once the new device works)"
        );
    }
    let result = tokio::select! {
        r = connect_inner(cfg, paths, sync_token) => r,
        _ = stop.wait_for(|s| *s) => Err(anyhow::anyhow!("stopped during login")),
    };
    if result.is_err()
        && let Some(aside) = aside
    {
        aside.restore();
    }
    result
}

async fn connect_inner(cfg: &Config, paths: &Paths, sync_token: Option<&str>) -> anyhow::Result<Client> {
    check_session_has_device(paths)?;
    let passphrase = store_passphrase(cfg, paths, true)?.context("no store passphrase")?;
    let client = build_client(cfg.matrix.homeserver.as_str(), paths, &passphrase).await.map_err(|e| {
        if is_wrong_store_passphrase(&e) {
            unrecoverable(e.context(format!("the store in {} does not open with this passphrase", paths.sdk.display())))
        } else {
            e
        }
    })?;
    drop(passphrase);

    if paths.session.exists() {
        let session = load_saved_session(&paths.session, &cfg.matrix.user_id)?;
        align_sdk_sync_token(&client, sync_token).await?;
        restore(&client, session).await?;
        tracing::info!(user = %cfg.matrix.user_id, device = ?client.device_id(), "session restored");
    } else {
        let pw = password(cfg).map_err(unrecoverable)?;
        password_login(&client, &cfg.matrix.user_id, &cfg.matrix.device_name, &pw, &paths.session).await?;
    }

    Ok(client)
}

/// Make the SDK's saved sync token the engine's. The SDK answers a response whose
/// `next_batch` equals its own token with an empty one, and after a stop it is ahead of the
/// engine: on a quiet server our replay would come back as that same token and the replayed
/// events would never reach the engine. Call before the session is restored (it loads the token).
async fn align_sdk_sync_token(client: &Client, token: Option<&str>) -> anyhow::Result<()> {
    let store = client.state_store();
    match token {
        Some(t) => store.set_kv_data(StateStoreDataKey::SyncToken, StateStoreDataValue::SyncToken(t.to_owned())).await,
        None => store.remove_kv_data(StateStoreDataKey::SyncToken).await,
    }
    .context("saving the sync token in the SDK store")
}

/// Where `ensure_recovery` left this device.
pub enum Recovery {
    /// Already set up and verified.
    Enabled,
    /// Verified with the given recovery key.
    Recovered,
    /// A fresh account: cross-signing and recovery were set up; this is the new key.
    Created(zeroize::Zeroizing<String>),
    /// The account has secret storage, and no recovery key was given.
    NeedsKey,
}

/// Make this device cross-signed and recoverable (needs a sync first). `password` is used
/// only if the homeserver asks for it; `before_enable` runs after cross-signing is set up,
/// just before a new recovery key is made.
pub async fn ensure_recovery(
    client: &Client,
    user: &UserId,
    password: &(dyn Fn() -> anyhow::Result<zeroize::Zeroizing<String>> + Sync),
    key: Option<&str>,
    before_enable: &(dyn Fn() -> anyhow::Result<()> + Sync),
) -> anyhow::Result<Recovery> {
    let enc = client.encryption();
    enc.wait_for_e2ee_initialization_tasks().await;
    let recovery = enc.recovery();

    let mut states = recovery.state_stream();
    let mut state = recovery.state();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while state == RecoveryState::Unknown {
        match tokio::time::timeout_at(deadline, states.next()).await {
            Ok(Some(s)) => state = s,
            _ => break,
        }
    }
    match state {
        RecoveryState::Enabled => Ok(Recovery::Enabled),
        RecoveryState::Incomplete | RecoveryState::Unknown => {
            let Some(key) = key else { return Ok(Recovery::NeedsKey) };
            recovery.recover(key).await.map_err(recovery_error)?;
            tracing::info!("device verified with the recovery key");
            Ok(Recovery::Recovered)
        }
        RecoveryState::Disabled => {
            // The marker goes down only once cross-signing worked, so a failure here
            // is not reported later as a lost key.
            bootstrap_cross_signing(client, user, password).await?;
            before_enable()?;
            let key =
                zeroize::Zeroizing::new(recovery.enable().await.map_err(|e| setup_error(e, "enabling recovery"))?);
            Ok(Recovery::Created(key))
        }
    }
}

/// A recovery key the account refuses (malformed, wrong, or no secret storage to open) fails
/// the same way on every restart. Network, server and other 4xx errors may pass.
fn recovery_error(e: matrix_sdk::encryption::recovery::RecoveryError) -> anyhow::Error {
    use matrix_sdk::encryption::recovery::RecoveryError;
    use matrix_sdk::encryption::secret_storage::SecretStorageError as S;
    let refused = matches!(
        &e,
        RecoveryError::SecretStorage(S::SecretStorageKey(_) | S::MissingKeyInfo { .. } | S::Decryption(_))
    );
    let e = anyhow::Error::new(e).context("recovering with the recovery key");
    if refused { unrecoverable(e) } else { e }
}

/// A setup error that is not about the recovery key, `unrecoverable` (exit 2) when a restart
/// would meet it again: a 4xx with a Matrix `errcode` (not a timeout, rate limit or account
/// failure; a proxy's 4xx page has none), a rejected UIA password, or a server backup that
/// exists. Network and 5xx errors may pass.
fn setup_error(e: impl Into<anyhow::Error>, context: &'static str) -> anyhow::Error {
    use matrix_sdk::encryption::recovery::RecoveryError as R;
    let rejected = |e: &matrix_sdk::Error| {
        !is_account_failure(e)
            && (e.as_uiaa_response().is_some_and(|info| info.auth_error.is_some())
                || e.as_client_api_error().is_some_and(|api| {
                    let status = api.status_code.as_u16();
                    api.error_kind().is_some() && (400..500).contains(&status) && status != 408 && status != 429
                }))
    };
    let e = e.into();
    let refused = e.chain().any(|c| {
        c.downcast_ref::<matrix_sdk::Error>().is_some_and(rejected)
            || match c.downcast_ref::<R>() {
                Some(R::BackupExistsOnServer) => true,
                Some(R::Sdk(sdk)) => rejected(sdk),
                _ => false,
            }
    });
    let e = e.context(context);
    if refused { unrecoverable(e) } else { e }
}

/// Whether this device is cross-signed by its owner (`None`: could not tell). Our own keys
/// are fetched again first; an unsigned device with the self-signing key signs itself.
pub async fn is_cross_signed(client: &Client) -> Option<bool> {
    let enc = client.encryption();
    let own = client.user_id()?.to_owned();
    if let Err(e) = enc.request_user_identity(&own).await {
        tracing::warn!(error = %e, "could not fetch our own keys");
    }
    let device = match enc.get_own_device().await {
        Ok(Some(d)) => d,
        Ok(None) => return Some(false),
        Err(e) => {
            tracing::warn!(error = %e, "could not read own device");
            return None;
        }
    };
    if device.is_cross_signed_by_owner() {
        return Some(true);
    }
    if let Err(e) = device.verify().await {
        tracing::warn!(error = %e, "could not sign this device");
        return Some(false);
    }
    if let Err(e) = enc.request_user_identity(&own).await {
        tracing::warn!(error = %e, "could not fetch our own keys");
    }
    Some(enc.get_own_device().await.ok().flatten().is_some_and(|d| d.is_cross_signed_by_owner()))
}

/// At start, after the first sync: `ensure_recovery`, with a new key written to
/// `<state>/recovery-key` and problems reported to the log room. If the key cannot be
/// saved, it goes to stderr once (the service log), recovery stays on, and the error is
/// `unrecoverable`.
pub async fn setup_e2ee(client: Client, cfg: &Config, paths: &Paths, audit: &Audit) -> anyhow::Result<()> {
    let key_path = secrets::locate(cfg.matrix.recovery_key_file.as_deref(), "recovery_key").filter(|p| p.exists());
    let key = key_path.as_deref().map(secrets::read).transpose().map_err(unrecoverable)?;
    let pw = || password(cfg);
    let dir = paths.recovery_key_out.parent().unwrap_or(Path::new("."));
    // Present from just before recovery is turned on until its key is saved. Found at
    // start, it means a stop in between: the key exists nowhere.
    let marker = dir.join("recovery-key.pending");
    let can_store_key = || {
        let _ = std::fs::remove_file(&marker);
        secrets::write_new_private(&marker, b"").map_err(|e| {
            unrecoverable(
                anyhow::Error::new(e)
                    .context(format!("cannot write to {}, so a new recovery key could not be saved", dir.display())),
            )
        })
    };
    let outcome = match ensure_recovery(
        &client,
        &cfg.matrix.user_id,
        &pw,
        key.as_ref().map(|k| k.as_str()),
        &can_store_key,
    )
    .await
    {
        Ok(outcome) => outcome,
        Err(e) => {
            // Still off (say, BackupExistsOnServer): no key was made, so none was lost.
            if client.encryption().recovery().state() == RecoveryState::Disabled {
                let _ = std::fs::remove_file(&marker);
            }
            return Err(e);
        }
    };
    if !matches!(outcome, Recovery::Created(_)) && marker.exists() {
        audit.record(
            Level::Error,
            "recovery key lost",
            None,
            None,
            &format!(
                "an earlier start turned on recovery and stopped before saving the key. Reset recovery from another client, then delete {}",
                marker.display()
            ),
        );
    }
    match outcome {
        Recovery::Enabled | Recovery::Recovered => {}
        Recovery::NeedsKey => {
            audit.record(
                Level::Error,
                "unverified device",
                None,
                None,
                "this account has secret storage but no recovery key was given; encrypted rooms may not decrypt. Run `matrix-hallpass setup` again, or set matrix.recovery_key_file.",
            );
            return Ok(());
        }
        Recovery::Created(key) => {
            let mut bytes = zeroize::Zeroizing::new(Vec::with_capacity(key.len() + 1));
            bytes.extend_from_slice(key.as_bytes());
            bytes.push(b'\n');
            let out = match write_recovery_key(&paths.recovery_key_out, &bytes) {
                Ok(out) => out,
                Err(e) => {
                    print_unsaved_key(&key);
                    let _ = std::fs::remove_file(&marker);
                    return Err(unrecoverable(
                        e.context("the new recovery key is in the service log; save it, then remove it from the log"),
                    ));
                }
            };
            let _ = std::fs::remove_file(&marker);
            audit.record(
                Level::Warn,
                "recovery key created",
                None,
                None,
                &format!("written to {}; move it to safe offline storage and delete the file", out.display()),
            );
        }
    }
    match is_cross_signed(&client).await {
        Some(true) => tracing::info!("this device is cross-signed"),
        Some(false) => audit.record(Level::Warn, "unverified device", None, None, "this device is not cross-signed"),
        None => {}
    }
    Ok(())
}

/// The new recovery key could not be saved. Recovery stays on (turning it off deletes the
/// server backup), so the key goes to stderr once for the operator to copy.
fn print_unsaved_key(key: &str) {
    eprintln!("matrix-hallpass: RECOVERY KEY (could not be written to disk, save it now): {key}");
}

/// Write a new recovery key to `path`, or next to it with a timestamp suffix if `path`
/// already holds an older key. The new key is never discarded.
fn write_recovery_key(path: &std::path::Path, bytes: &[u8]) -> anyhow::Result<std::path::PathBuf> {
    match secrets::write_new_private(path, bytes) {
        Ok(()) => Ok(path.to_owned()),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            let secs = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_secs());
            let mut name = path.file_name().unwrap_or_default().to_owned();
            name.push(format!(".{secs}"));
            let alt = path.with_file_name(name);
            secrets::write_new_private(&alt, bytes)
                .with_context(|| format!("writing the recovery key to {}", alt.display()))?;
            Ok(alt)
        }
        Err(e) => Err(e).with_context(|| format!("writing the recovery key to {}", path.display())),
    }
}

async fn bootstrap_cross_signing(
    client: &Client,
    user: &UserId,
    password: &(dyn Fn() -> anyhow::Result<zeroize::Zeroizing<String>> + Sync),
) -> anyhow::Result<()> {
    let enc = client.encryption();
    let Err(e) = enc.bootstrap_cross_signing_if_needed(None).await else {
        return Ok(());
    };
    let Some(info) = e.as_uiaa_response() else {
        return Err(setup_error(e, "setting up cross-signing"));
    };
    let pw = password()
        .map_err(|e| unrecoverable(e.context("the homeserver wants the password to set up cross-signing")))?;
    let mut auth =
        uiaa::Password::new(UserIdentifier::Matrix(MatrixUserIdentifier::new(user.to_string())), pw.to_string());
    auth.session = info.session.clone();
    enc.bootstrap_cross_signing(Some(uiaa::AuthData::Password(auth)))
        .await
        .map_err(|e| setup_error(e, "setting up cross-signing with the password"))?;
    tracing::info!("cross-signing set up");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::TempDir;

    async fn saved_token(client: &Client) -> Option<String> {
        let value = client.state_store().get_kv_data(StateStoreDataKey::SyncToken).await.unwrap();
        value.and_then(StateStoreDataValue::into_sync_token)
    }

    /// The SDK saves its own token with every response, so after a stop it is ahead of the
    /// engine's: the engine's token replaces it.
    #[tokio::test]
    async fn the_sdk_sync_token_is_set_to_the_engines() {
        let dir = TempDir::new("sdk-token");
        let paths = Paths::new(&dir);
        let client = build_client("https://hs.invalid", &paths, "a long enough passphrase").await.unwrap();
        align_sdk_sync_token(&client, Some("sdk-ahead")).await.unwrap();
        assert_eq!(saved_token(&client).await.as_deref(), Some("sdk-ahead"));
        drop(client);
        let client = build_client("https://hs.invalid", &paths, "a long enough passphrase").await.unwrap();
        align_sdk_sync_token(&client, Some("engine")).await.unwrap();
        assert_eq!(saved_token(&client).await.as_deref(), Some("engine"));
        align_sdk_sync_token(&client, None).await.unwrap();
        assert_eq!(saved_token(&client).await, None);
    }

    #[test]
    fn a_refused_recovery_key_is_unrecoverable() {
        use matrix_sdk::encryption::recovery::RecoveryError;
        use matrix_sdk::encryption::secret_storage::SecretStorageError;
        let no_key_info = RecoveryError::SecretStorage(SecretStorageError::MissingKeyInfo { key_id: None });
        assert!(is_unrecoverable(&recovery_error(no_key_info)));
        let server_down = RecoveryError::Sdk(crate::actions::test_sdk_error(502, ""));
        assert!(!is_unrecoverable(&recovery_error(server_down)));
    }

    /// `recover()` retries on any 4xx: only a key the account refuses is permanent there.
    #[test]
    fn a_4xx_while_recovering_with_the_key_is_not_permanent() {
        use crate::actions::test_sdk_error;
        use matrix_sdk::encryption::recovery::RecoveryError;
        let unrecognized = r#"{"errcode":"M_UNRECOGNIZED","error":"Unrecognized request"}"#;
        assert!(!is_unrecoverable(&recovery_error(RecoveryError::Sdk(test_sdk_error(404, unrecognized)))));
        let forbidden = r#"{"errcode":"M_FORBIDDEN","error":"nope"}"#;
        assert!(!is_unrecoverable(&recovery_error(RecoveryError::Sdk(test_sdk_error(403, forbidden)))));
    }

    #[test]
    fn a_rejected_cross_signing_password_is_unrecoverable() {
        use crate::actions::test_sdk_error;
        let flows = r#""flows":[{"stages":["m.login.password"]}],"session":"s""#;
        let wrong = format!(r#"{{"errcode":"M_FORBIDDEN","error":"Invalid password",{flows}}}"#);
        assert!(is_unrecoverable(&setup_error(test_sdk_error(401, &wrong), "x")));
        let forbidden = r#"{"errcode":"M_FORBIDDEN","error":"nope"}"#;
        assert!(is_unrecoverable(&setup_error(test_sdk_error(403, forbidden), "x")));
        assert!(!is_unrecoverable(&setup_error(test_sdk_error(503, "{}"), "x")));
        let limited = r#"{"errcode":"M_LIMIT_EXCEEDED","error":"slow down","retry_after_ms":1000}"#;
        assert!(!is_unrecoverable(&setup_error(test_sdk_error(429, limited), "x")));
    }

    #[test]
    fn enabling_recovery_fails_for_good_on_a_server_backup_or_a_4xx() {
        use crate::actions::test_sdk_error;
        use matrix_sdk::encryption::recovery::RecoveryError;
        assert!(is_unrecoverable(&setup_error(RecoveryError::BackupExistsOnServer, "x")));
        let forbidden = r#"{"errcode":"M_FORBIDDEN","error":"nope"}"#;
        assert!(is_unrecoverable(&setup_error(RecoveryError::Sdk(test_sdk_error(403, forbidden)), "x")));
        assert!(!is_unrecoverable(&setup_error(RecoveryError::Sdk(test_sdk_error(502, "")), "x")));
        let limited = r#"{"errcode":"M_LIMIT_EXCEEDED","error":"slow down"}"#;
        assert!(!is_unrecoverable(&setup_error(RecoveryError::Sdk(test_sdk_error(429, limited)), "x")));
    }

    #[test]
    fn a_4xx_from_cross_signing_setup_is_unrecoverable() {
        use crate::actions::test_sdk_error;
        let bad = r#"{"errcode":"M_INVALID_PARAM","error":"x"}"#;
        assert!(is_unrecoverable(&setup_error(test_sdk_error(400, bad), "x")));
        assert!(!is_unrecoverable(&setup_error(test_sdk_error(500, "{}"), "x")));
        let limited = r#"{"errcode":"M_LIMIT_EXCEEDED","error":"slow down"}"#;
        assert!(!is_unrecoverable(&setup_error(test_sdk_error(429, limited), "x")));
        assert!(!is_unrecoverable(&setup_error(test_sdk_error(408, "{}"), "x")));
        // A proxy's own 4xx page has no errcode; the homeserver did not refuse anything.
        assert!(!is_unrecoverable(&setup_error(test_sdk_error(404, "<html>not found</html>"), "x")));
        assert!(!is_unrecoverable(&setup_error(test_sdk_error(403, ""), "x")));
    }

    fn refresh_error(status: u16, body: &str) -> RefreshTokenError {
        match crate::actions::test_sdk_error(status, body) {
            matrix_sdk::Error::Http(e) => RefreshTokenError::MatrixAuth(Arc::new(*e)),
            e => panic!("not an HTTP error: {e}"),
        }
    }

    const UNKNOWN_TOKEN: &str = r#"{"errcode":"M_UNKNOWN_TOKEN","error":"Invalid refresh token"}"#;

    /// A token revoked during E2EE setup exits with the auth code (3), not 1 or 2.
    #[test]
    fn a_revoked_token_during_setup_is_an_account_failure() {
        use matrix_sdk::HttpError;
        use matrix_sdk::encryption::recovery::RecoveryError;
        let refresh =
            |status, body| matrix_sdk::Error::Http(Box::new(HttpError::RefreshToken(refresh_error(status, body))));
        let e = setup_error(RecoveryError::Sdk(refresh(401, UNKNOWN_TOKEN)), "x");
        assert!(has_account_failure(&e) && !is_unrecoverable(&e));
        let e = setup_error(crate::actions::test_sdk_error(401, UNKNOWN_TOKEN), "x");
        assert!(has_account_failure(&e) && !is_unrecoverable(&e));
        let e = setup_error(RecoveryError::Sdk(refresh(502, "")), "x");
        assert!(!has_account_failure(&e) && !is_unrecoverable(&e));
        let e = setup_error(crate::actions::test_sdk_error(403, r#"{"errcode":"M_FORBIDDEN","error":"x"}"#), "x");
        assert!(!has_account_failure(&e) && is_unrecoverable(&e));
    }

    #[test]
    fn only_a_refusal_by_the_server_rejects_the_refresh_token() {
        assert!(refresh_rejected(&refresh_error(401, UNKNOWN_TOKEN)));
        assert!(refresh_rejected(&refresh_error(403, r#"{"errcode":"M_FORBIDDEN","error":"x"}"#)));
        assert!(refresh_rejected(&RefreshTokenError::RefreshTokenRequired));
        assert!(!refresh_rejected(&refresh_error(502, "")));
        assert!(!refresh_rejected(&refresh_error(429, r#"{"errcode":"M_LIMIT_EXCEEDED","error":"x"}"#)));
    }

    const TICK: Duration = Duration::from_millis(1);

    #[tokio::test]
    async fn a_failing_refresh_is_retried_until_it_works() {
        let (_tx, mut stop) = watch::channel(false);
        let mut calls = 0;
        let out = refresh_until_settled(
            || {
                calls += 1;
                let r = if calls < 3 { Err(refresh_error(502, "")) } else { Ok(()) };
                async move { r }
            },
            || 0,
            &mut stop,
            TICK,
            TICK * 2,
        )
        .await;
        assert!(matches!(out, Refresh::Done));
        assert_eq!(calls, 3);
    }

    /// The SDK's own refresh (a sync request) may rotate the tokens while this loop waits;
    /// refreshing again would rotate them a second time.
    #[tokio::test]
    async fn rotated_tokens_end_the_retries_without_another_refresh() {
        use std::sync::atomic::AtomicU32;
        let (_tx, mut stop) = watch::channel(false);
        let tokens = AtomicU32::new(0);
        let mut calls = 0;
        let out = refresh_until_settled(
            || {
                calls += 1;
                tokens.fetch_add(1, Ordering::SeqCst);
                async { Err(refresh_error(502, "")) }
            },
            || tokens.load(Ordering::SeqCst),
            &mut stop,
            TICK,
            TICK,
        )
        .await;
        assert!(matches!(out, Refresh::Done));
        assert_eq!(calls, 1);
    }

    #[tokio::test]
    async fn a_rejected_refresh_token_ends_the_retries() {
        let (_tx, mut stop) = watch::channel(false);
        let mut calls = 0;
        let out = refresh_until_settled(
            || {
                calls += 1;
                let r = if calls < 2 { Err(refresh_error(503, "")) } else { Err(refresh_error(401, UNKNOWN_TOKEN)) };
                async move { r }
            },
            || 0,
            &mut stop,
            TICK,
            TICK,
        )
        .await;
        assert!(matches!(out, Refresh::Rejected(_)));
        assert_eq!(calls, 2);
    }

    #[tokio::test]
    async fn a_stop_ends_the_refresh_retries() {
        let (tx, mut stop) = watch::channel(false);
        tx.send(true).unwrap();
        let out = refresh_until_settled(
            || async { Err(refresh_error(502, "")) },
            || 0,
            &mut stop,
            Duration::from_secs(60),
            Duration::from_secs(60),
        )
        .await;
        assert!(matches!(out, Refresh::Stopped));
    }

    #[test]
    fn a_busy_or_failing_sdk_store_is_retried_on_restart() {
        use matrix_sdk::StoreError;
        use rusqlite::ffi;
        // The sqlite store's pool waited too long for a connection: `Debug` is `Pool(Timeout(Wait))`.
        struct PoolTimeout;
        impl std::fmt::Debug for PoolTimeout {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("Pool(Timeout(Wait))")
            }
        }
        impl std::fmt::Display for PoolTimeout {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("pool timeout")
            }
        }
        impl std::error::Error for PoolTimeout {}
        let sqlite = |code| {
            let e = rusqlite::Error::SqliteFailure(ffi::Error::new(code), Some("x".into()));
            matrix_sdk::Error::StateStore(Box::new(StoreError::backend(e)))
        };
        assert!(is_transient_store_error(&sqlite(ffi::SQLITE_BUSY)));
        assert!(is_transient_store_error(&sqlite(ffi::SQLITE_LOCKED)));
        assert!(is_transient_store_error(&sqlite(ffi::SQLITE_IOERR)));
        assert!(is_transient_store_error(&sqlite(ffi::SQLITE_FULL)));
        assert!(is_transient_store_error(&sqlite(ffi::SQLITE_NOMEM)));
        assert!(is_transient_store_error(&sqlite(ffi::SQLITE_PROTOCOL)));
        assert!(is_transient_store_error(&sqlite(ffi::SQLITE_INTERRUPT)));
        assert!(!is_transient_store_error(&sqlite(ffi::SQLITE_NOTADB)));
        assert!(!is_transient_store_error(&sqlite(ffi::SQLITE_CORRUPT)));
        assert!(!is_transient_store_error(&matrix_sdk::Error::StateStore(Box::new(StoreError::StoreLocked))));
        assert!(!is_transient_store_error(&matrix_sdk::Error::BadCryptoStoreState));
        let wrapped = matrix_sdk::Error::StateStore(Box::new(StoreError::backend(PoolTimeout)));
        assert!(is_transient_store_error(&wrapped));
        let io = |kind| matrix_sdk::Error::Io(std::io::Error::from(kind));
        assert!(is_transient_store_error(&io(std::io::ErrorKind::Other)));
        assert!(!is_transient_store_error(&io(std::io::ErrorKind::PermissionDenied)));
    }

    #[tokio::test]
    async fn an_unreadable_recovery_key_file_is_unrecoverable() {
        use std::os::unix::fs::PermissionsExt;
        let dir = TempDir::new("rk-unreadable");
        let (mut cfg, paths) = login_setup(&dir, "http://127.0.0.1:1");
        let key = dir.join("key-file");
        std::fs::write(&key, b"EsTc key\n").unwrap();
        std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o644)).unwrap();
        cfg.matrix.recovery_key_file = Some(key);
        let client = build_client("http://127.0.0.1:1", &paths, "a long enough passphrase").await.unwrap();
        let err = setup_e2ee(client, &cfg, &paths, &Audit::noop()).await.unwrap_err();
        assert!(is_unrecoverable(&err), "{err:#}");
    }

    #[test]
    fn recovery_key_never_overwrites_or_drops() {
        let dir = TempDir::new("rk");
        let path = dir.join("recovery-key");
        assert_eq!(write_recovery_key(&path, b"old\n").unwrap(), path);
        let alt = write_recovery_key(&path, b"new\n").unwrap();
        assert_ne!(alt, path);
        assert_eq!(std::fs::read(&path).unwrap(), b"old\n");
        assert_eq!(std::fs::read(&alt).unwrap(), b"new\n");
    }

    #[test]
    fn store_passphrase_is_generated_only_for_an_empty_store() {
        let dir = TempDir::new("pass");
        let paths = Paths::new(&dir);
        // A check never writes.
        assert!(store_passphrase_at(None, &paths, false).unwrap().is_none());
        assert!(!paths.passphrase.exists());
        let made = store_passphrase_at(None, &paths, true).unwrap().unwrap();
        assert_eq!(made.len(), 64);
        let file_mode =
            std::os::unix::fs::PermissionsExt::mode(&std::fs::metadata(&paths.passphrase).unwrap().permissions());
        assert_eq!(file_mode & 0o777, 0o600);
        assert_eq!(store_passphrase_at(None, &paths, true).unwrap().unwrap(), made);
        // A store without its passphrase is refused, not given a new one.
        std::fs::remove_file(&paths.passphrase).unwrap();
        std::fs::create_dir_all(&paths.sdk).unwrap();
        std::fs::write(paths.sdk.join("matrix-sdk-crypto.sqlite3"), b"x").unwrap();
        assert!(store_passphrase_at(None, &paths, true).is_err());
        assert!(store_passphrase_at(None, &paths, false).is_err());
        assert!(!paths.passphrase.exists());
        // A configured file wins, and a short one is refused.
        let own = dir.join("mine");
        secrets::write_private(&own, b"short\n").unwrap();
        assert!(store_passphrase_at(Some(&own), &paths, true).is_err());
        secrets::write_private(&own, b"a long enough passphrase\n").unwrap();
        assert_eq!(
            store_passphrase_at(Some(&own), &paths, true).unwrap().unwrap().as_str(),
            "a long enough passphrase"
        );
    }

    #[test]
    fn a_failed_login_puts_the_old_session_and_store_back() {
        let dir = TempDir::new("aside");
        let paths = Paths::new(&dir);
        std::fs::write(&paths.session, b"{}").unwrap();
        std::fs::create_dir_all(&paths.sdk).unwrap();
        std::fs::write(paths.sdk.join("db"), b"old").unwrap();
        let aside = SetAside::new(&paths).unwrap();
        assert!(!paths.session.exists() && store_is_empty(&paths.sdk));
        assert_eq!(aside.kept().len(), 2);
        // The new login made a fresh store, then failed.
        std::fs::create_dir_all(&paths.sdk).unwrap();
        std::fs::write(paths.sdk.join("db"), b"new").unwrap();
        aside.restore();
        assert_eq!(std::fs::read(&paths.session).unwrap(), b"{}");
        assert_eq!(std::fs::read(paths.sdk.join("db")).unwrap(), b"old");
        // Nothing to move: a fresh state directory.
        let fresh = TempDir::new("aside-fresh");
        let aside = SetAside::new(&Paths::new(&fresh)).unwrap();
        assert!(aside.kept().is_empty());
        aside.restore();
    }

    /// A crypto store the way the SDK lays it out: `kv` holds the account once logged in.
    fn make_store(sdk: &Path, account: bool) {
        std::fs::create_dir_all(sdk).unwrap();
        let conn = rusqlite::Connection::open(sdk.join("matrix-sdk-crypto.sqlite3")).unwrap();
        conn.execute("CREATE TABLE kv (key TEXT PRIMARY KEY, value BLOB)", []).unwrap();
        if account {
            conn.execute("INSERT INTO kv (key, value) VALUES ('account', x'00')", []).unwrap();
        }
    }

    fn old_siblings(dir: &Path) -> usize {
        std::fs::read_dir(dir)
            .unwrap()
            .filter(|e| e.as_ref().unwrap().file_name().to_string_lossy().contains(".old-"))
            .count()
    }

    #[test]
    fn a_store_from_a_failed_login_is_not_set_aside_again() {
        let dir = TempDir::new("sdk");
        let paths = Paths::new(&dir);
        // A fresh store, no session, no device: each restart leaves it alone.
        make_store(&paths.sdk, false);
        for _ in 0..3 {
            assert!(set_aside_old_device(&paths).unwrap().is_none());
        }
        assert!(paths.sdk.exists());
        assert_eq!(old_siblings(&dir), 0);
        // No store at all.
        let fresh = TempDir::new("sdk-none");
        assert!(set_aside_old_device(&Paths::new(&fresh)).unwrap().is_none());
    }

    /// A config whose homeserver is `url`, with a password and store passphrase on disk.
    fn login_setup(dir: &TempDir, url: &str) -> (Config, Paths) {
        let paths = Paths::new(dir);
        secrets::write_private(&paths.passphrase, b"a long enough passphrase\n").unwrap();
        let pw = dir.join("pw");
        secrets::write_private(&pw, b"hunter2\n").unwrap();
        let text = format!(
            "[matrix]\nhomeserver = \"{url}\"\nuser_id = \"@bot:example.org\"\npassword_file = \"{}\"\n\
             [bot]\nadmins = []\n",
            pw.display()
        );
        (toml::from_str(&text).unwrap(), paths)
    }

    #[tokio::test]
    async fn connect_puts_the_old_store_back_when_login_fails() {
        let dir = TempDir::new("connect-fail");
        // Nothing listens on port 1: the login fails at once.
        let (cfg, paths) = login_setup(&dir, "http://127.0.0.1:1");
        make_store(&paths.sdk, true);
        let (_stop_tx, stop_rx) = watch::channel(false);
        let err = connect(&cfg, &paths, stop_rx, None).await.map(drop).unwrap_err();
        assert!(!is_unrecoverable(&err), "{err:#}");
        assert!(store_holds_device(&paths.sdk));
        assert_eq!(old_siblings(&dir), 0);
        assert!(!paths.session.exists());
    }

    #[tokio::test]
    async fn connect_stops_during_login_and_puts_the_old_store_back() {
        let dir = TempDir::new("connect-stop");
        // A server that accepts and never answers.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (cfg, paths) = login_setup(&dir, &format!("http://{}", listener.local_addr().unwrap()));
        make_store(&paths.sdk, true);
        let (stop_tx, stop_rx) = watch::channel(false);
        tokio::spawn(async move {
            let _held = listener.accept().await;
            let _ = stop_tx.send(true);
            std::future::pending::<()>().await;
        });
        let result = tokio::time::timeout(Duration::from_secs(20), connect(&cfg, &paths, stop_rx, None)).await;
        let err = result.expect("connect did not stop").map(drop).unwrap_err();
        assert!(err.to_string().contains("stopped during login"), "{err:#}");
        assert!(store_holds_device(&paths.sdk));
        assert_eq!(old_siblings(&dir), 0);
    }

    /// A stop can land after the new login saved its session: restore drops that session,
    /// so the next start does not pair it with the old store.
    #[test]
    fn restore_removes_a_session_the_new_login_saved() {
        let dir = TempDir::new("aside-session");
        let paths = Paths::new(&dir);
        make_store(&paths.sdk, true);
        let aside = set_aside_old_device(&paths).unwrap().unwrap();
        make_store(&paths.sdk, true);
        std::fs::write(&paths.session, b"{}").unwrap();
        aside.restore();
        assert!(!paths.session.exists());
        assert!(store_holds_device(&paths.sdk));
        assert_eq!(old_siblings(&dir), 0);
        assert!(check_session_has_device(&paths).is_ok());
    }

    #[test]
    fn a_session_without_a_device_in_the_store_is_refused() {
        let dir = TempDir::new("sess-empty");
        let paths = Paths::new(&dir);
        // No session: a first login makes the device.
        assert!(check_session_has_device(&paths).is_ok());
        std::fs::write(&paths.session, b"{}").unwrap();
        let err = check_session_has_device(&paths).unwrap_err();
        assert!(is_unrecoverable(&err) && err.to_string().contains("matrix-hallpass setup"), "{err:#}");
        make_store(&paths.sdk, false);
        assert!(check_session_has_device(&paths).is_err());
        std::fs::remove_dir_all(&paths.sdk).unwrap();
        make_store(&paths.sdk, true);
        assert!(check_session_has_device(&paths).is_ok());
    }

    #[test]
    fn a_store_with_a_device_is_moved_aside_not_deleted() {
        let dir = TempDir::new("sdk-dev");
        let paths = Paths::new(&dir);
        make_store(&paths.sdk, true);
        let aside = set_aside_old_device(&paths).unwrap().unwrap();
        assert!(!paths.sdk.exists());
        let kept = aside.kept();
        assert_eq!(kept.len(), 1);
        assert!(kept[0].join("matrix-sdk-crypto.sqlite3").exists());
        // With a saved session the store belongs to it: nothing moves.
        let other = TempDir::new("sdk-sess");
        let paths = Paths::new(&other);
        make_store(&paths.sdk, true);
        std::fs::write(&paths.session, b"{}").unwrap();
        assert!(set_aside_old_device(&paths).unwrap().is_none());
        // Unreadable store: assume it holds a device.
        let bad = TempDir::new("sdk-bad");
        std::fs::write(bad.join("matrix-sdk-crypto.sqlite3"), b"not a database").unwrap();
        assert!(store_holds_device(&bad));
    }

    #[test]
    fn explicit_and_generated_passphrases_must_agree() {
        let dir = TempDir::new("pass-conflict");
        let paths = Paths::new(&dir);
        secrets::write_private(&paths.passphrase, b"generated passphrase 1\n").unwrap();
        let own = dir.join("mine");
        secrets::write_private(&own, b"another passphrase 22\n").unwrap();
        let err = store_passphrase_at(Some(&own), &paths, true).unwrap_err().to_string();
        assert!(
            err.contains(&own.display().to_string()) && err.contains(&paths.passphrase.display().to_string()),
            "{err}"
        );
        assert!(store_passphrase_at(Some(&own), &paths, false).is_err());
        secrets::write_private(&own, b"generated passphrase 1\n").unwrap();
        assert_eq!(store_passphrase_at(Some(&own), &paths, true).unwrap().unwrap().as_str(), "generated passphrase 1");
        std::fs::remove_file(&paths.passphrase).unwrap();
        secrets::write_private(&own, b"another passphrase 22\n").unwrap();
        assert!(store_passphrase_at(Some(&own), &paths, true).is_ok());
    }

    #[tokio::test]
    async fn a_wrong_store_passphrase_is_unrecoverable() {
        let dir = TempDir::new("pass-wrong");
        let paths = Paths::new(&dir);
        drop(build_client("https://hs.invalid", &paths, "the first passphrase").await.unwrap());
        let err = build_client("https://hs.invalid", &paths, "a different passphrase").await.map(drop).unwrap_err();
        assert!(is_wrong_store_passphrase(&err), "{err:?}");
        assert!(build_client("https://hs.invalid", &paths, "the first passphrase").await.is_ok());
        assert!(!is_wrong_store_passphrase(&anyhow::anyhow!("disk full")));
    }

    /// A store that belongs to another device does not open for this session on any restart.
    #[tokio::test]
    async fn a_session_for_another_devices_store_is_unrecoverable() {
        let session = |device: &str| -> MatrixSession {
            let json = format!(r#"{{"user_id":"@bot:x","device_id":"{device}","access_token":"t"}}"#);
            serde_json::from_str(&json).unwrap()
        };
        let dir = TempDir::new("restore");
        let paths = Paths::new(&dir);
        let client = build_client("https://hs.invalid", &paths, "a long enough passphrase").await.unwrap();
        restore(&client, session("FIRST")).await.unwrap();
        drop(client);
        let client = build_client("https://hs.invalid", &paths, "a long enough passphrase").await.unwrap();
        let err = restore(&client, session("SECOND")).await.unwrap_err();
        assert!(is_unrecoverable(&err), "{err:#}");
    }

    #[test]
    fn a_bad_saved_session_is_unrecoverable() {
        let dir = TempDir::new("session");
        let path = dir.join("session.json");
        let user: matrix_sdk::ruma::OwnedUserId = "@bot:example.org".try_into().unwrap();
        // Corrupt.
        secrets::write_private(&path, b"{not json").unwrap();
        assert!(is_unrecoverable(&load_saved_session(&path, &user).unwrap_err()));
        // Group-readable.
        std::fs::set_permissions(&path, std::os::unix::fs::PermissionsExt::from_mode(0o644)).unwrap();
        assert!(is_unrecoverable(&load_saved_session(&path, &user).unwrap_err()));
        // Another user's session.
        let session = r#"{"user_id":"@other:example.org","device_id":"D","access_token":"t"}"#;
        secrets::write_private(&path, session.as_bytes()).unwrap();
        let err = load_saved_session(&path, &user).unwrap_err();
        assert!(is_unrecoverable(&err) && err.to_string().contains("@other:example.org"), "{err:#}");
        // Matching user loads.
        let session = r#"{"user_id":"@bot:example.org","device_id":"D","access_token":"t"}"#;
        secrets::write_private(&path, session.as_bytes()).unwrap();
        assert_eq!(load_saved_session(&path, &user).unwrap().meta.user_id, user);
        // A missing file is an ordinary error: it may appear later.
        assert!(!is_unrecoverable(&load_saved_session(&dir.join("none"), &user).unwrap_err()));
    }

    /// A failed save does not stop the bot: it is reported once per streak, then the next
    /// try (every minute, or at the next refresh) that works says so.
    #[tokio::test]
    async fn a_failed_session_save_is_reported_once_and_retried() {
        let (actions, rec) = crate::actions::Actions::recording("@bot:x".try_into().unwrap());
        let audit = Audit::start(Some(actions), Some("!log:x".try_into().unwrap()), Duration::from_secs(3600));
        let mut saver = SessionSaver::default();
        saver.save(|| Ok(()), &audit);
        assert!(!saver.failing);
        saver.save(|| Err(anyhow::anyhow!("no space left on device")), &audit);
        saver.save(|| Err(anyhow::anyhow!("no space left on device")), &audit);
        assert!(saver.failing);
        saver.save(|| Ok(()), &audit);
        assert!(!saver.failing);
        saver.save(|| Ok(()), &audit);
        audit.flush().await;
        let bodies: Vec<String> = std::mem::take(&mut *rec.lock().unwrap())
            .into_iter()
            .filter_map(|r| match r {
                crate::actions::Request::Notice { body, .. } => Some(body),
                _ => None,
            })
            .collect();
        let text = bodies.join("\n");
        assert_eq!(text.matches("session not saved").count(), 1, "{text}");
        assert_eq!(text.matches("session saved").count(), 1, "{text}");
        assert!(text.contains("no space left on device"), "{text}");
    }

    /// A login that cannot be saved, or is for the wrong account, must not be retried by a
    /// restart: each retry would make another device.
    #[test]
    fn a_login_that_cannot_be_kept_is_unrecoverable() {
        let user: matrix_sdk::ruma::OwnedUserId = "@bot:x".try_into().unwrap();
        let other: matrix_sdk::ruma::OwnedUserId = "@other:x".try_into().unwrap();
        assert!(check_login(&user, &user, || Ok(())).is_ok());
        let wrong = check_login(&other, &user, || Ok(())).unwrap_err();
        assert!(is_unrecoverable(&wrong) && wrong.to_string().contains("@other:x"), "{wrong:#}");
        let unsaved = check_login(&user, &user, || Err(anyhow::anyhow!("disk full"))).unwrap_err();
        assert!(is_unrecoverable(&unsaved) && unsaved.to_string().contains("disk full"), "{unsaved:#}");
    }

    #[test]
    fn an_unsaved_recovery_key_leaves_no_file() {
        let dir = TempDir::new("rk-ro");
        if secrets::current_uid().is_ok_and(|u| u == 0) {
            return; // root ignores directory permissions
        }
        std::fs::set_permissions(&*dir, std::os::unix::fs::PermissionsExt::from_mode(0o500)).unwrap();
        assert!(write_recovery_key(&dir.join("recovery-key"), b"key\n").is_err());
        std::fs::set_permissions(&*dir, std::os::unix::fs::PermissionsExt::from_mode(0o700)).unwrap();
        assert_eq!(std::fs::read_dir(&*dir).unwrap().count(), 0);
    }
}
