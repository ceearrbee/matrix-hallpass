// SPDX-License-Identifier: AGPL-3.0-or-later
//! Dev-only Matrix client for `tests/e2e.py`: a real E2EE user that joins rooms,
//! sends encrypted messages and reads the bot's encrypted notices.
//!
//! One subcommand per run. Each user has its own SDK store and saved session under
//! `--dir`; every subcommand syncs first, so room keys and device lists are current.
//!
//! ```text
//! e2e_client --dir DIR --homeserver URL login USER PASSWORD
//! e2e_client --dir DIR --homeserver URL join ROOM
//! e2e_client --dir DIR --homeserver URL send ROOM TEXT
//! e2e_client --dir DIR --homeserver URL wait-notice ROOM FROM SUBSTRING [SECONDS]
//! e2e_client --dir DIR --homeserver URL device-trust USER
//! ```
//!
//! `wait-notice` prints the first decrypted message from FROM that contains
//! SUBSTRING and exits 0, or exits 1 after SECONDS (default 20). `device-trust`
//! prints one line per device of USER: `DEVICE_ID cross-signed` or
//! `DEVICE_ID not-cross-signed`.

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, bail};
use matrix_sdk::Client;
use matrix_sdk::authentication::matrix::MatrixSession;
use matrix_sdk::config::SyncSettings;
use matrix_sdk::deserialized_responses::TimelineEventKind;
use matrix_sdk::room::MessagesOptions;
use matrix_sdk::ruma::events::room::message::RoomMessageEventContent;
use matrix_sdk::ruma::{OwnedRoomId, OwnedUserId, UInt};
use matrix_sdk::store::RoomLoadSettings;

/// Test stores only; never a real secret.
const PASSPHRASE: &str = "e2e-client-test-store-passphrase";

struct Opts {
    dir: PathBuf,
    homeserver: String,
    cmd: Vec<String>,
}

fn opts() -> anyhow::Result<Opts> {
    let mut dir = None;
    let mut homeserver = None;
    let mut it = std::env::args().skip(1);
    let mut cmd = Vec::new();
    while let Some(a) = it.next() {
        match a.as_str() {
            "--dir" => dir = it.next(),
            "--homeserver" => homeserver = it.next(),
            _ => {
                cmd.push(a);
                cmd.extend(it.by_ref());
            }
        }
    }
    Ok(Opts {
        dir: dir.context("--dir is required")?.into(),
        homeserver: homeserver.context("--homeserver is required")?,
        cmd,
    })
}

async fn client(o: &Opts) -> anyhow::Result<Client> {
    std::fs::create_dir_all(&o.dir)?;
    Client::builder()
        .homeserver_url(&o.homeserver)
        .sqlite_store(o.dir.join("store"), Some(PASSPHRASE))
        .build()
        .await
        .context("building the client")
}

fn session_path(dir: &Path) -> PathBuf {
    dir.join("session.json")
}

async fn restore(o: &Opts) -> anyhow::Result<Client> {
    let c = client(o).await?;
    let data = std::fs::read(session_path(&o.dir)).context("no saved session: run login first")?;
    let session: MatrixSession = serde_json::from_slice(&data)?;
    c.matrix_auth().restore_session(session, RoomLoadSettings::default()).await?;
    Ok(c)
}

async fn sync(c: &Client) -> anyhow::Result<()> {
    c.sync_once(SyncSettings::new().timeout(Duration::ZERO)).await?;
    Ok(())
}

fn room(c: &Client, id: &str) -> anyhow::Result<matrix_sdk::Room> {
    let id: OwnedRoomId = id.try_into()?;
    c.get_room(&id).with_context(|| format!("not in room {id}"))
}

/// The first decrypted message from `from` in the last 50 events that contains `needle`.
async fn find_notice(r: &matrix_sdk::Room, from: &OwnedUserId, needle: &str) -> anyhow::Result<Option<String>> {
    let mut opts = MessagesOptions::backward();
    opts.limit = UInt::from(50u32);
    for ev in r.messages(opts).await?.chunk {
        if !matches!(ev.kind, TimelineEventKind::Decrypted(_)) {
            continue;
        }
        let raw = ev.raw();
        if raw.get_field::<OwnedUserId>("sender")?.as_ref() != Some(from) {
            continue;
        }
        let body = raw
            .get_field::<serde_json::Value>("content")?
            .and_then(|c| c.get("body").and_then(|b| b.as_str()).map(str::to_owned));
        if let Some(body) = body.filter(|b| b.contains(needle)) {
            return Ok(Some(body));
        }
    }
    Ok(None)
}

async fn run(o: Opts) -> anyhow::Result<u8> {
    let args: Vec<&str> = o.cmd.iter().map(String::as_str).collect();
    match args.as_slice() {
        ["login", user, password] => {
            let c = client(&o).await?;
            c.matrix_auth().login_username(*user, password).initial_device_display_name("e2e-client").send().await?;
            let session = c.matrix_auth().session().context("no session after login")?;
            std::fs::write(session_path(&o.dir), serde_json::to_vec(&session)?)?;
            // Uploads the device keys, so the bot can share room keys with us.
            sync(&c).await?;
        }
        ["join", room_id] => {
            let c = restore(&o).await?;
            sync(&c).await?;
            let id: OwnedRoomId = (*room_id).try_into()?;
            c.join_room_by_id(&id).await?;
            sync(&c).await?;
        }
        ["send", room_id, text] => {
            let c = restore(&o).await?;
            sync(&c).await?;
            let r = room(&c, room_id)?;
            if !r.latest_encryption_state().await?.is_encrypted() {
                bail!("room {room_id} is not encrypted");
            }
            let res = r.send(RoomMessageEventContent::text_plain(*text)).await?;
            println!("{}", res.response.event_id);
        }
        ["wait-notice", room_id, from, needle, rest @ ..] => {
            let secs: u64 = rest.first().map_or(Ok(20), |s| s.parse())?;
            let from: OwnedUserId = (*from).try_into()?;
            let c = restore(&o).await?;
            let end = tokio::time::Instant::now() + Duration::from_secs(secs);
            loop {
                sync(&c).await?;
                if let Some(body) = find_notice(&room(&c, room_id)?, &from, needle).await? {
                    println!("{body}");
                    return Ok(0);
                }
                if tokio::time::Instant::now() >= end {
                    eprintln!("no decrypted message from {from} containing {needle:?} in {secs}s");
                    return Ok(1);
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
        ["device-trust", user] => {
            let user: OwnedUserId = (*user).try_into()?;
            let c = restore(&o).await?;
            sync(&c).await?;
            let enc = c.encryption();
            enc.request_user_identity(&user).await?;
            for d in enc.get_user_devices(&user).await?.devices() {
                let state = if d.is_cross_signed_by_owner() { "cross-signed" } else { "not-cross-signed" };
                println!("{} {state}", d.device_id());
            }
        }
        _ => bail!("unknown command {:?}; see the comment at the top of examples/e2e_client.rs", o.cmd),
    }
    Ok(0)
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    let res = match opts() {
        Ok(o) => run(o).await,
        Err(e) => Err(e),
    };
    match res {
        Ok(code) => std::process::ExitCode::from(code),
        Err(e) => {
            eprintln!("e2e_client: {e:#}");
            std::process::ExitCode::from(2)
        }
    }
}
