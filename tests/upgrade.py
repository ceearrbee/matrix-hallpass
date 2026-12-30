# SPDX-License-Identifier: AGPL-3.0-or-later
"""Upgrade test: an older release makes a state.db, the new binary migrates it, then a rollback.

Run through `E2E_OLD_BIN=PATH tests/e2e.sh upgrade`. The old binary must have an older schema
than the new one. Standard library only.
"""

import glob
import os
import shutil
import sqlite3
import sys
import time

# -I leaves the script's directory off sys.path.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from harness import (args, bot_notices, check, finish, register, start_bot, synapse, wait_for, write_creds,
                     write_private)

# Tables whose rows must survive a migration unchanged.
KEPT = ("passed", "exempt", "overrides", "kicks", "pending", "stats_events", "watched", "room_names")
ROCKET = "\U0001F680"


def dump(path):
    """(schema version, rows per table, integrity check) of a database file."""
    db = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    try:
        tables = [r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type = 'table'")]
        rows = {t: set(map(repr, db.execute(f'SELECT * FROM "{t}"'))) for t in tables}
        return db.execute("PRAGMA user_version").fetchone()[0], rows, db.execute("PRAGMA integrity_check").fetchone()[0]
    finally:
        db.close()


def stop(proc):
    proc.terminate()
    return proc.wait(30)


def main():
    a = args(lambda ap: ap.add_argument("--old", required=True))
    hs = synapse(a)
    if not hs:
        return 1
    base, secret = hs
    admin, _ = register(base, secret, "admin", admin=True)
    bot_api, bot_pw = register(base, secret, "hallpass")
    bot = bot_api.user
    users = {n: register(base, secret, n)[0] for n in ("talker", "silent", "waiting", "voiced", "bot2", "bot3")}
    main_room, mute, control = (admin.create_room(n, invite=[bot], power={bot: 100}) for n in ("main", "mute", "control"))
    write_creds(a.work, bot_pw)
    state = os.path.join(a.work, "state")
    db = os.path.join(state, "state.db")
    write_private(os.path.join(a.work, "bot.toml"), f"""
[matrix]
homeserver = "http://localhost:{a.port}"
user_id = "{bot}"

[bot]
state_dir = "{state}"
admins = ["{admin.user}"]
control_room = "{control}"
log_room = "{control}"

[defaults]
timeout = "10s"

[[room]]
id = "{main_room}"
name = "main"

[[room]]
id = "{mute}"
name = "quiet"
timeout = "10m"
""")

    def said(text):
        return any(text in e["content"].get("body", "") for e in bot_notices(admin, control, bot))

    def levels():
        return admin.req("GET", f"/_matrix/client/v3/rooms/{admin.q(mute)}/state/m.room.power_levels/")[1]

    def voice(name):
        return levels()["users"].get(users[name].user)

    def notice_for(name):
        return next((e for e in bot_notices(admin, mute, bot)
                     if users[name].user in e["content"].get("body", "")), None)

    log = open(os.path.join(a.work, "bot.log"), "ab")
    proc = start_bot(a.old, a.work, log)
    try:
        ok = wait_for(lambda: all(admin.membership(r, bot) == "join" for r in (main_room, mute, control)), 40)
        check("old release starts", bool(ok))
        time.sleep(3)
        for n in ("talker", "silent"):
            users[n].join(main_room)
        users["talker"].send(main_room, "hi")
        admin.send(control, ".hallpass exempt main @ex:localhost")
        ok = wait_for(lambda: admin.membership(main_room, users["silent"].user) == "leave", 30)
        check("old release kicks the silent joiner", bool(ok))
        admin.send(control, ".hallpass timeout main 9m")
        wait_for(lambda: said("timeout = 9m"), 10)
        users["waiting"].join(main_room)
        time.sleep(3)
        check("old release stops cleanly", stop(proc) == 0)
        old_v, before, _ = dump(db)
        check("old database has a pending row", len(before["pending"]) == 1)

        proc = start_bot(a.bin, a.work, log)
        wait_for(lambda: glob.glob(db + ".pre-v*[0-9]"), 20)
        time.sleep(4)
        new_v, after, ok = dump(db)
        print(f"schema {old_v} -> {new_v}", flush=True)
        check("migrated to a newer schema, integrity ok", new_v > old_v and ok == "ok", f"{old_v} -> {new_v}, {ok}")
        backup = f"{db}.pre-v{new_v}"
        check("one backup is written, named after the new schema", glob.glob(db + ".pre-v*") == [backup])
        for t in KEPT:
            lost = before.get(t, set()) - after.get(t, set())
            check(f"no {t} row lost or changed", not lost, str(lost)[:300])
        back_v, rows, ok = dump(backup)
        check("the backup holds the old schema and rows",
              back_v == old_v and ok == "ok" and all(rows.get(t) == before.get(t) for t in KEPT))
        users["waiting"].send(main_room, "hello")
        ok = wait_for(lambda: said(f"passed {users['waiting'].user}") and not dump(db)[1]["pending"], 15)
        check("a joiner pending across the upgrade passes", bool(ok))

        # Voice must not let an inviter vouch for others.
        admin.send(control, ".hallpass mode quiet react rocket")
        admin.send(control, ".hallpass mute quiet on")
        check("mute lands", bool(wait_for(lambda: levels().get("events_default") == 1, 15)))
        users["voiced"].join(mute)
        notice = wait_for(lambda: notice_for("voiced"), 15)
        if notice:
            users["voiced"].send(mute, None, "m.reaction", {"m.relates_to": {
                "rel_type": "m.annotation", "event_id": notice["event_id"], "key": ROCKET}})
        check("a correct reaction gives voice", bool(wait_for(lambda: voice("voiced") == 1, 15)))
        admin.req("PUT", f"/_matrix/client/v3/rooms/{admin.q(mute)}/state/m.room.power_levels/", {**levels(), "invite": 0})
        time.sleep(1)
        users["voiced"].invite(mute, users["bot2"].user)
        users["bot2"].join(mute)
        check("invited by a voiced user: still challenged", bool(wait_for(lambda: notice_for("bot2"), 10)))
        check("... and has no voice", voice("bot2") is None)
        admin.invite(mute, users["bot3"].user)
        users["bot3"].join(mute)
        check("invited by an admin: exempt with voice", bool(wait_for(lambda: voice("bot3") == 1, 10)))
        admin.send(control, ".hallpass mode quiet any")
        check("mode any is refused while muted", bool(wait_for(lambda: said("newcomers are muted here"), 10)))
        stop(proc)

        # Rollback as docs/install.org describes.
        proc = start_bot(a.old, a.work, log)
        check("old release refuses the new schema with exit 2", proc.wait(30) == 2)
        for suffix in ("-wal", "-shm"):
            if os.path.exists(db + suffix):
                os.remove(db + suffix)
        shutil.move(backup, db)
        proc = start_bot(a.old, a.work, log)
        time.sleep(6)
        check("old release runs on the restored backup", proc.poll() is None and dump(db)[0] == old_v)
    finally:
        if proc.poll() is None:
            stop(proc)
        log.close()
    return finish(a.work)


if __name__ == "__main__":
    sys.exit(main())
