# SPDX-License-Identifier: AGPL-3.0-or-later
"""Fault tests of matrix-hallpass against a local Synapse. Standard library only.

Run through `tests/e2e.sh faults` (or `just faults`), which starts Synapse. Each
scenario has its own bot account, state directory, rooms and users:

  crash replay, second instance, homeserver outage, homeserver hang, revoked token,
  token refresh outage, bad secrets/config, state write failure, raid baseline (no rate
  limits), and the interactive `setup` wizard (driven through piped input).

With E2E_RATELIMITS=default, Synapse keeps its default message, join and redaction
limits and only the rate-limit scenarios run: a raid in mode react, then one without and
one with the admin override_ratelimit call from the README.

Each check prints PASS or FAIL; measurements print as `[name] ...`. The exit status
is the number of failures.
"""

import json
import os
import re
import shlex
import signal
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# -I leaves the script's directory off sys.path.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from harness import GRACE_S, Api, args, check, finish, register, start_bot, synapse, wait_for, write_creds, write_private

POOL = 8


class Bot:
    """One bot account with its own state directory, config and log."""

    def __init__(self, ctx, name, bot_extra=""):
        self.ctx, self.name = ctx, name
        api, self.pw = register(ctx.base, ctx.secret, "bot-" + name)
        self.user = api.user
        self.dir = os.path.join(ctx.work, "faults", name)
        os.makedirs(self.dir, exist_ok=True)
        self.creds = write_creds(self.dir, self.pw)
        self.state = os.path.join(self.dir, "state")
        self.log_path = os.path.join(self.dir, "bot.log")
        self.bot_extra = bot_extra
        self.proc = None

    def room(self, name, encrypted=False):
        return self.ctx.admin.create_room(f"{self.name}-{name}", encrypted, invite=[self.user], power={self.user: 100})

    def write_config(self, rooms_toml, path=None):
        write_private(path or os.path.join(self.dir, "bot.toml"), f"""
[matrix]
homeserver = "http://localhost:{self.ctx.port}"
user_id = "{self.user}"

[bot]
state_dir = "{self.state}"
admins = ["{self.ctx.admin.user}"]
{self.bot_extra}

[defaults]
{rooms_toml}
""")

    def start(self, config="bot.toml", extra_env=None):
        self.synced_before = self.log().count("first sync done") if os.path.exists(self.log_path) else 0
        self.logf = open(self.log_path, "ab")
        self.proc = start_bot(self.ctx.bin, self.dir, self.logf, config, extra_env)
        return self.proc

    def log(self):
        return open(self.log_path, errors="replace").read()

    def wait_synced(self, timeout=60):
        """Wait for this run's first sync (counts the lines, so restarts work)."""
        want = self.synced_before + 1
        return wait_for(lambda: self.log().count("first sync done") >= want or self.proc.poll() is not None, timeout) \
            and self.proc.poll() is None

    def stop(self, sig=signal.SIGTERM):
        if self.proc and self.proc.poll() is None:
            self.proc.send_signal(sig)
            try:
                self.proc.wait(timeout=30)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        if self.proc:
            self.logf.close()
        return self.proc.returncode if self.proc else None

    def kicks(self, room):
        """kicks rows per user in the bot's state.db."""
        db = sqlite3.connect(f"file:{os.path.join(self.state, 'state.db')}?mode=ro", uri=True)
        try:
            out = {}
            for (user,) in db.execute("SELECT user_id FROM kicks WHERE room_id = ?", (room,)):
                out[user] = out.get(user, 0) + 1
            return out
        finally:
            db.close()

    def passed(self, room):
        """Users with a `passed` row for the room in the bot's state.db."""
        db = sqlite3.connect(f"file:{os.path.join(self.state, 'state.db')}?mode=ro", uri=True)
        try:
            return {u for (u,) in db.execute("SELECT user_id FROM passed WHERE room_id = ?", (room,))}
        finally:
            db.close()


class Ctx:
    def __init__(self, a, base, secret):
        self.work, self.bin, self.port, self.base, self.secret = a.work, a.bin, a.port, base, secret
        self.podman, self.container = shlex.split(a.podman), a.container
        self.admin, _ = register(base, secret, "admin", admin=True)
        self.n = 0

    def users(self, prefix, n):
        with ThreadPoolExecutor(POOL) as ex:
            return list(ex.map(lambda i: register(self.base, self.secret, f"{prefix}{i}")[0], range(n)))

    def synapse(self, *cmd):
        subprocess.run([*self.podman, *cmd, self.container], check=True, capture_output=True, timeout=120)

    def synapse_up(self, timeout=90):
        return wait_for(lambda: Api(self.base).req("GET", "/_matrix/client/versions", timeout=3)[0] == 200, timeout, 1)


def room_toml(room, **kv):
    lines = [f'[[room]]\nid = "{room}"'] + [f"{k} = {json.dumps(v)}" for k, v in kv.items()]
    return "\n".join(lines) + "\n"


def bot_kicks(admin, room, bot):
    """Every kick by the bot: (user, server ts in s), oldest first."""
    return [(e["state_key"], e["origin_server_ts"] / 1000) for e in admin.timeline(room)
            if e["type"] == "m.room.member" and e["sender"] == bot and e["content"].get("membership") == "leave"
            and e["state_key"] != bot]


def notices(admin, room, bot):
    return [e for e in admin.timeline(room) if e.get("sender") == bot and e["type"] == "m.room.message"]


def bot_joined(ctx, bot, rooms, timeout=60):
    return wait_for(lambda: all(ctx.admin.membership(r, bot.user) == "join" for r in rooms), timeout)


def crash_replay(ctx):
    """kill -9 after the first kicks; the restart replays the unsaved sync batches."""
    n, timeout = 40, 15
    bot = Bot(ctx, "crash")
    room = bot.room("room")
    bot.write_config(f'timeout = "{timeout}s"\n' + room_toml(room, ban_after=2))
    users = ctx.users("crash", n)
    bot.start()
    check("[crash] bot joins", bool(bot_joined(ctx, bot, [room])) and bot.wait_synced())
    talkers = {u.user for i, u in enumerate(users) if i % 2 == 0}

    def join(i):
        users[i].join(room)
        if users[i].user in talkers:
            users[i].send(room, "hello")

    with ThreadPoolExecutor(POOL) as ex:
        list(ex.map(join, range(n)))
    first = wait_for(lambda: bot_kicks(ctx.admin, room, bot.user), timeout + 30, 0.2)
    bot.stop(signal.SIGKILL)
    check("[crash] killed with SIGKILL after the first kick", bool(first) and bot.proc.returncode == -9,
          f"rc {bot.proc.returncode}")
    time.sleep(2)
    bot.start()
    bot.wait_synced()

    # Second instance on the same state dir while this one runs.
    second_log = open(os.path.join(bot.dir, "second.log"), "wb")
    second = start_bot(ctx.bin, bot.dir, second_log)
    try:
        rc = second.wait(timeout=30)
    except subprocess.TimeoutExpired:
        second.kill()
        rc = "still running"
    second_log.close()
    second_text = open(os.path.join(bot.dir, "second.log"), errors="replace").read()
    check("[second instance] exits 2", rc == 2, f"rc {rc}")
    check("[second instance] says why", "another matrix-hallpass is running" in second_text, second_text[-300:])
    check("[second instance] first bot unaffected", bot.proc.poll() is None)

    silent = [u.user for u in users if u.user not in talkers]
    # Joiners whose deadline passed during the crash get the restart grace.
    wait_for(lambda: all(ctx.admin.membership(room, u) == "leave" for u in silent), GRACE_S + 60, 1)
    time.sleep(3)
    kicks = bot_kicks(ctx.admin, room, bot.user)
    per_user = {}
    for u, _ in kicks:
        per_user[u] = per_user.get(u, 0) + 1
    rc = bot.stop()
    rows = bot.kicks(room)
    nts = notices(ctx.admin, room, bot.user)
    print(f"[crash] {len(kicks)} kicks, {len(nts)} bot notices, {sum(rows.values())} kicks rows", flush=True)
    check("[crash] every silent joiner removed exactly once",
          sorted(per_user) == sorted(silent) and all(v == 1 for v in per_user.values()),
          f"{len(set(silent) - set(per_user))} missed, {sum(1 for v in per_user.values() if v > 1)} twice")
    check("[crash] talkers stay", all(ctx.admin.membership(room, u) == "join" for u in talkers))
    check("[crash] kicks rows match removals (none counted twice)", rows == per_user,
          f"rows {sum(rows.values())} vs kicks {len(kicks)}")
    check("[crash] nobody banned", not any(ctx.admin.membership(room, u) == "ban" for u in silent))
    check("[crash] notices bounded", len(nts) <= 12, f"{len(nts)} notices")
    check("[crash] clean exit afterwards", rc == 0, f"rc {rc}")


def outage(ctx, kind):
    """Synapse stopped (kind=stop) or frozen (kind=pause) past the joiners' deadlines."""
    timeout = 20
    # pause: longer than a sync request may take (15s poll + 60s HTTP timeout).
    down_for = 35 if kind == "stop" else 100
    bot = Bot(ctx, kind)
    room = bot.room("room")
    bot.write_config(f'timeout = "{timeout}s"\n' + room_toml(room))
    users = ctx.users(kind, 7)
    bot.start()
    check(f"[{kind}] bot joins", bool(bot_joined(ctx, bot, [room])) and bot.wait_synced())
    talker, silent = users[0], users[1:]
    for u in users:
        u.join(room)
    talker.send(room, "hi")
    # The talker's pass is handled before the outage.
    time.sleep(4)
    before = bot.log().count("sync failed")
    t_down = time.time()
    if kind == "stop":
        ctx.synapse("stop")
    else:
        ctx.synapse("pause")
    time.sleep(max(0, down_for - (time.time() - t_down)))
    ctx.synapse("start" if kind == "stop" else "unpause")
    up = ctx.synapse_up()
    t_up = time.time()
    check(f"[{kind}] synapse back", bool(up))
    restarts = 0
    for _ in range(3):
        gone = wait_for(lambda: all(ctx.admin.membership(room, u.user) == "leave" for u in silent)
                        or bot.proc.poll() is not None, 90, 1)
        if bot.proc.poll() is None or bot.proc.returncode != 1:
            break
        # Exit 1 is "restart me" (systemd Restart=on-failure).
        restarts += 1
        bot.logf.close()
        bot.start()
    alive = bot.proc.poll() is None
    retries = bot.log().count("sync failed") - before
    print(f"[{kind}] down {t_up - t_down:.0f}s; {retries} 'sync failed' lines; {restarts} restart(s); "
          f"exit {bot.proc.returncode}", flush=True)
    check(f"[{kind}] bot alive (or exit 1 and the restart recovered)", alive, f"rc {bot.proc.returncode}")
    kicks = bot_kicks(ctx.admin, room, bot.user)
    check(f"[{kind}] silent joiners removed", bool(gone) and {u for u, _ in kicks} == {u.user for u in silent},
          f"{len(kicks)} of {len(silent)}")
    check(f"[{kind}] removed only after recovery", all(ts >= t_up - 5 for _, ts in kicks),
          str([round(ts - t_up, 1) for _, ts in kicks]))
    check(f"[{kind}] talker stays", ctx.admin.membership(room, talker.user) == "join")
    # Backoff 1, 2, 4 ... 60s: about log2(down)+1 lines, plus requests that time out.
    check(f"[{kind}] retries bounded (backoff)", retries <= 12, f"{retries} lines")
    errors = [line for line in bot.log().splitlines() if " ERROR " in line]
    print(f"[{kind}] {len(errors)} ERROR lines", flush=True)
    bot.stop()


def revoked_token(ctx):
    bot = Bot(ctx, "revoked")
    room = bot.room("room")
    bot.write_config('timeout = "10s"\n' + room_toml(room))
    u = ctx.users("revoked", 1)[0]
    bot.start()
    check("[revoked] bot joins", bool(bot_joined(ctx, bot, [room])) and bot.wait_synced())
    # The recovery below reads recovery-key, written by E2EE setup after the first sync.
    wait_for(lambda: "this device is cross-signed" in bot.log(), 30)
    session = json.load(open(os.path.join(bot.state, "session.json")))
    token = session.get("access_token") or session["tokens"]["access_token"]
    Api(ctx.base, token).req("POST", "/_matrix/client/v3/logout", {})
    try:
        rc = bot.proc.wait(timeout=60)
    except subprocess.TimeoutExpired:
        rc = "still running"
    bot.logf.close()
    check("[revoked] exits 3", rc == 3, f"rc {rc}")
    # The documented recovery: delete session.json; give the recovery key, since
    # the account has cross-signing now.
    os.remove(os.path.join(bot.state, "session.json"))
    write_private(os.path.join(bot.creds, "recovery_key"), open(os.path.join(bot.state, "recovery-key")).read())
    bot.start()
    ok = bot.wait_synced(90)
    log = bot.log()
    check("[revoked] after deleting session.json, a restart logs in again",
          ok and log.count("logged in with a new device") >= 2, log[-600:] if not ok else "")
    check("[revoked] the old device's store is moved aside, not deleted",
          any(f.startswith("sdk.old-") for f in os.listdir(bot.state)))
    check("[revoked] the new device verifies itself with the recovery key",
          bool(wait_for(lambda: "device verified with the recovery key" in bot.log(), 30)))
    u.join(room)
    check("[revoked] and works: silent joiner kicked",
          bool(wait_for(lambda: ctx.admin.membership(room, u.user) == "leave", 40)))
    check("[revoked] clean exit", bot.stop() == 0)


class RefreshProxy:
    """HTTP proxy to Synapse that answers token refreshes with 503 while `failing` is set."""

    def __init__(self, upstream):
        self.failing, self.refused = False, 0
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def handle_one(self):
                body = self.rfile.read(int(self.headers.get("Content-Length") or 0)) or None
                if outer.failing and self.path.split("?")[0].endswith("/refresh"):
                    outer.refused += 1
                    return self.reply(503, b'{"errcode":"M_UNKNOWN","error":"test outage"}', "application/json")
                r = urllib.request.Request(upstream + self.path, data=body, method=self.command)
                for k in ("Authorization", "Content-Type"):
                    if self.headers.get(k):
                        r.add_header(k, self.headers[k])
                try:
                    with urllib.request.urlopen(r, timeout=120) as resp:
                        self.reply(resp.status, resp.read(), resp.headers.get("Content-Type"))
                except urllib.error.HTTPError as e:
                    self.reply(e.code, e.read(), e.headers.get("Content-Type"))

            def reply(self, code, data, ctype):
                self.send_response(code)
                self.send_header("Content-Type", ctype or "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            do_GET = do_POST = do_PUT = do_DELETE = handle_one

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()


def refresh_outage(ctx):
    """The access token expires (60s lifetime) while every refresh fails with 503: the bot
    keeps retrying (no exit 3) and works again once refreshes pass."""
    proxy = RefreshProxy(ctx.base)
    bot = Bot(ctx, "refresh")
    room = bot.room("room")
    bot.write_config('timeout = "10s"\n' + room_toml(room))
    cfg = os.path.join(bot.dir, "bot.toml")
    with open(cfg) as f:
        text = f.read().replace(f"http://localhost:{ctx.port}", f"http://127.0.0.1:{proxy.port}")
    write_private(cfg, text)
    bot.start()
    check("[refresh] bot joins", bool(bot_joined(ctx, bot, [room])) and bot.wait_synced())
    proxy.failing = True
    # Lifetime 60s: by 100s the token has expired and the retries have backed off a few times.
    time.sleep(100)
    check("[refresh] the bot retries the refused refresh", proxy.refused >= 2, f"{proxy.refused} refused")
    check("[refresh] still running during the outage (no exit 3)", bot.proc.poll() is None, f"rc {bot.proc.returncode}")
    session = os.path.join(bot.state, "session.json")
    with open(session) as f:
        before = f.read()
    proxy.failing = False
    check("[refresh] new tokens saved after the outage",
          bool(wait_for(lambda: open(session).read() != before, 120)) and bot.proc.poll() is None, bot.log()[-600:])
    u = ctx.users("refresh", 1)[0]
    u.join(room)
    check("[refresh] and works: silent joiner kicked",
          bool(wait_for(lambda: ctx.admin.membership(room, u.user) == "leave", 60)))
    check("[refresh] clean exit", bot.stop() == 0)
    proxy.close()


def bad_config(ctx):
    bot = Bot(ctx, "badcfg")
    room = "!nowhere:localhost"
    good = 'timeout = "1m"\n' + room_toml(room)
    cfg = os.path.join(bot.dir, "case.toml")

    def run(*extra, env_creds=None):
        env = dict(os.environ, CREDENTIALS_DIRECTORY=env_creds or bot.creds)
        p = subprocess.run([ctx.bin, "--config", cfg, *extra], capture_output=True, text=True, env=env, timeout=30)
        return p.returncode, p.stdout + p.stderr

    def case(name, want, setup, teardown=lambda: None):
        bot.write_config(good, cfg)
        setup()
        for extra in (("--check-config",), ()):
            rc, out = run(*extra)
            label = "--check-config" if extra else "start"
            check(f"[config] {name}: {label} exits 2 with a clear message", rc == 2 and want in out,
                  f"rc {rc}: {out.strip()[-300:]}")
        teardown()

    pp = os.path.join(bot.creds, "store_passphrase")
    pw = os.path.join(bot.creds, "password")
    case("other-readable secret", "accessible by other users", lambda: os.chmod(pp, 0o644), lambda: os.chmod(pp, 0o600))
    case("missing secret", "the first login needs the password", lambda: os.rename(pw, pw + ".x"), lambda: os.rename(pw + ".x", pw))
    case("bad TOML", "config", lambda: open(cfg, "a").write("\n[matrix\n"))
    case("out-of-bounds value", "timeout must be between",
         lambda: write_private(cfg, open(cfg).read().replace('timeout = "1m"', 'timeout = "1s"')))
    case("unknown key", "unknown field", lambda: write_private(cfg, open(cfg).read().replace("[defaults]", "[defaults]\ntimout = \"1m\"")))
    case("removed action key", "unknown field `action`",
         lambda: write_private(cfg, open(cfg).read().replace("[defaults]", "[defaults]\naction = \"kick_and_ban\"")))
    # Sanity: the good config passes the check.
    bot.write_config(good, cfg)
    rc, out = run("--check-config")
    check("[config] the unmodified config passes --check-config", rc == 0, out[-300:])


def state_unwritable(ctx):
    """A failed state write stops the bot with exit 1; after the fix, a restart replays.

    chmod alone does not stop SQLite writing through its open file, so a trigger makes
    the next write fail the way a read-only database would. The chmod is for the restart
    on a read-only state, which the bot refuses with exit 2.
    """
    bot = Bot(ctx, "rostate")
    room = bot.room("room")
    bot.write_config('timeout = "12s"\n' + room_toml(room))
    users = ctx.users("rostate", 4)
    bot.start()
    check("[read-only state] bot joins", bool(bot_joined(ctx, bot, [room])) and bot.wait_synced())
    # E2EE setup writes recovery-key after the first sync; chmod before it ends exits 2 there.
    wait_for(lambda: "this device is cross-signed" in bot.log(), 30)

    def state_db(sql):
        db = sqlite3.connect(os.path.join(bot.state, "state.db"), timeout=10)
        try:
            db.execute(sql)
            db.commit()
        finally:
            db.close()

    files = [os.path.join(bot.state, f) for f in os.listdir(bot.state) if f.startswith("state.db")]
    modes = {p: os.stat(p).st_mode & 0o777 for p in [bot.state, *files]}
    try:
        state_db("CREATE TRIGGER read_only_state BEFORE INSERT ON stats_events "
                 "BEGIN SELECT RAISE(ABORT, 'attempt to write a readonly database'); END")
        for p in files:
            os.chmod(p, 0o400)
        os.chmod(bot.state, 0o500)
        users[0].join(room)
        users[1].join(room)
        users[1].send(room, "hi")
        exited = wait_for(lambda: bot.proc.poll() is not None, 40)
        rc = bot.stop()
        print(f"[read-only state] mid-run: bot {'exited ' + str(rc) if exited else 'still running'}; "
              f"silent joiner {ctx.admin.membership(room, users[0].user)}", flush=True)
        check("[read-only state] mid-run: the failed write stops the bot with exit 1", bool(exited) and rc == 1, f"rc {rc}")
        check("[read-only state] and says why", "database write failed" in bot.log())
        bot.start()
        try:
            rc = bot.proc.wait(timeout=30)
        except subprocess.TimeoutExpired:
            rc = None
        tail = [line for line in bot.log().splitlines() if "ERROR" in line][-3:]
        print(f"[read-only state] restart on read-only state: {'running' if rc is None else 'exit ' + str(rc)}; "
              f"last errors: {tail}", flush=True)
        check("[read-only state] restart refuses to run: exit 2", rc == 2, f"rc {rc}")
        check("[read-only state] and says why", "is read-only" in bot.log())
        bot.stop()
    finally:
        for p, m in modes.items():
            os.chmod(p, m)
    state_db("DROP TRIGGER IF EXISTS read_only_state")
    bot.start()
    check("[read-only state] restart after the fix works", bool(bot.wait_synced()))
    check("[read-only state] and the replay removes the silent joiner",
          bool(wait_for(lambda: ctx.admin.membership(room, users[0].user) == "leave", GRACE_S + 40)))
    users[2].join(room)
    check("[read-only state] and still removes joiners",
          bool(wait_for(lambda: ctx.admin.membership(room, users[2].user) == "leave", 40)))
    check("[read-only state] the talker stays", ctx.admin.membership(room, users[1].user) == "join")
    bot.stop()
    check("[read-only state] each removal is recorded once",
          all(bot.kicks(room).get(users[i].user) == 1 for i in (0, 2)), str(bot.kicks(room)))


def profile_gap(ctx):
    """A member's profile change during downtime, outside the 100-event timeline, is not a join."""
    bot = Bot(ctx, "profile")
    room = bot.room("room")
    bot.write_config('timeout = "12s"\n' + room_toml(room))
    old, = ctx.users("profile", 1)
    bot.start()
    check("[profile] bot joins", bool(bot_joined(ctx, bot, [room])) and bot.wait_synced())
    old.join(room)
    old.send(room, "hello")
    time.sleep(5)
    bot.stop()
    # The change lands in the state block of the restart's limited sync.
    old.req("PUT", f"/_matrix/client/v3/rooms/{old.q(room)}/state/m.room.member/{old.q(old.user)}",
            {"membership": "join", "displayname": "renamed"})
    for i in range(120):
        ctx.admin.send(room, f"filler {i}")
    bot.start()
    check("[profile] restart syncs", bool(bot.wait_synced()))
    time.sleep(12 + 2 * 60 + 15)
    check("[profile] the renamed member is still in the room", ctx.admin.membership(room, old.user) == "join")
    check("[profile] and was not challenged", "watching" not in "\n".join(
        line for line in bot.log().split("SIGTERM")[-1].splitlines() if old.user in line))
    bot.stop()


def room_scan(ctx):
    """Joiners answer while the bot is down, behind a limited sync: one room scan finds them."""
    n, timeout = 5, 60
    bot = Bot(ctx, "roomscan")
    room = bot.room("room")
    bot.write_config(f'timeout = "{timeout}s"\n' + room_toml(room))
    users = ctx.users("roomscan", n)
    filler, = ctx.users("roomscan-filler", 1)
    bot.start()
    check("[roomscan] bot joins", bool(bot_joined(ctx, bot, [room])) and bot.wait_synced())
    filler.join(room)
    for u in users:
        u.join(room)
    watched = wait_for(lambda: all(f"{u.user}" in bot.log() for u in users), 20)
    check("[roomscan] joiners watched", bool(watched))
    bot.stop()
    t_answer = time.time()
    for u in users:
        u.send(room, "hi")
    # More than the 100-event timeline limit: the restart's sync is limited (a gap).
    for i in range(120):
        filler.send(room, f"filler {i}")
    # "room scan done" is a debug line: this run sets its own filter, so E2E_RUST_LOG="" cannot hide it.
    bot.start(extra_env={"RUST_LOG": "info,matrix_hallpass=debug"})
    check("[roomscan] restart syncs", bool(bot.wait_synced()))
    want = {u.user for u in users}
    wait_for(lambda: want <= bot.passed(room), timeout + 30)
    check("[roomscan] every joiner passed", want <= bot.passed(room), str(want - bot.passed(room)))
    time.sleep(max(0, timeout + 15 - (time.time() - t_answer)))
    check("[roomscan] every joiner stays", all(ctx.admin.membership(room, u.user) == "join" for u in users))
    check("[roomscan] no kick recorded", not bot.kicks(room), str(bot.kicks(room)))
    run = bot.log().split("SIGTERM")[-1]
    check("[roomscan] one room scan", run.count("room scan done") == 1, str(run.count("room scan done")))
    per_user = [line for line in run.splitlines() if "scan=true" in line and re.search(r"\bverify\b", line)]
    check("[roomscan] no per-user history scan", not per_user, str(per_user[:3]))
    check("[roomscan] no kicks", not bot_kicks(ctx.admin, room, bot.user))
    bot.stop()


def admin_features(ctx):
    """A DM invite from an admin, redact_on_removal on a moderator kick, and `disable 1m`."""
    bot = Bot(ctx, "features")
    r_redact = bot.room("redact")
    r_toggle = bot.room("toggle")
    bot.write_config('timeout = "20s"\n' + room_toml(r_redact, mode="count", count=5, redact_on_removal=True)
                     + room_toml(r_toggle))
    spammer, early, late = ctx.users("features", 3)
    bot.start()
    check("[features] bot joins", bool(bot_joined(ctx, bot, [r_redact, r_toggle])) and bot.wait_synced())

    # Admin DM: accepted (no control room), and `help` gets a reply there.
    body = {"preset": "trusted_private_chat", "is_direct": True, "invite": [bot.user]}
    dm = ctx.admin.req("POST", "/_matrix/client/v3/createRoom", body)[1]["room_id"]
    check("[features] DM invite accepted", bool(wait_for(lambda: ctx.admin.membership(dm, bot.user) == "join", 30)))
    ctx.admin.send(dm, ".hallpass help")
    check("[features] DM help answered", bool(wait_for(lambda: notices(ctx.admin, dm, bot.user), 30)))

    # A moderator's kick of a pending joiner redacts what they sent.
    spammer.join(r_redact)
    ids = [spammer.send(r_redact, f"spam {i}") for i in range(3)]
    time.sleep(3)
    ctx.admin.req("POST", f"/_matrix/client/v3/rooms/{ctx.admin.q(r_redact)}/kick",
                  {"user_id": spammer.user, "reason": "spam"})
    gone = lambda: all("redacted_because" in ctx.admin.event(r_redact, i).get("unsigned", {}) for i in ids)
    check("[features] redact_on_removal redacts the joiner's messages", bool(wait_for(gone, 30)))

    # `disable <room> 1m`: a joiner during the pause stays; one after it is kicked.
    ctx.admin.send(dm, f".hallpass disable {r_toggle} 1m")
    time.sleep(3)
    t_off = time.time()
    early.join(r_toggle)
    time.sleep(max(0, 60 + 5 - (time.time() - t_off)))
    late.join(r_toggle)
    kicked = wait_for(lambda: ctx.admin.membership(r_toggle, late.user) == "leave", 20 + 30)
    check("[features] checks back after disable 1m", bool(kicked))
    check("[features] joiner during the pause stays", ctx.admin.membership(r_toggle, early.user) == "join")
    check("[features] clean exit", bot.stop() == 0)


def raid(ctx, name, override=False, n=60, log_room=False, react=False):
    """n joiners at once, every third one talks. Returns kick lateness (s) past each deadline.

    log_room: the bot also posts its audit lines, which share the same rc_message budget.
    react: mode react; a talker reacts to the notice that names them instead of posting.
    """
    timeout = 30
    bot = Bot(ctx, name)
    log = bot.room("log") if log_room else None
    if log:
        bot.bot_extra = f'log_room = "{log}"'
    if override:
        ctx.admin.req("POST", f"/_synapse/admin/v1/users/{ctx.admin.q(bot.user)}/override_ratelimit",
                      {"messages_per_second": 0, "burst_count": 0})
    room = bot.room("room")
    bot.write_config(f'timeout = "{timeout}s"\n' + room_toml(room, **({"mode": "react", "emoji": "rocket"} if react else {})))
    users = ctx.users(name, n)
    bot.start()
    check(f"[{name}] bot joins", bool(bot_joined(ctx, bot, [room])) and bot.wait_synced())
    talkers = {u.user for i, u in enumerate(users) if i % 3 == 0}
    t0 = time.time()

    def join(u):
        u.join(room)
        if u.user in talkers and not react:
            u.send(room, "hello")

    told = {}  # user -> time of the notice naming them, collected while running: a deleted notice loses its text
    settled = threading.Event()

    def answer_notices():
        for e in notices(ctx.admin, room, bot.user):
            for u in users:
                if u.user not in told and u.user in e["content"].get("m.mentions", {}).get("user_ids", []):
                    told[u.user] = e["origin_server_ts"] / 1000
                    if u.user in talkers and ctx.admin.membership(room, u.user) == "join":
                        u.send(room, None, "m.reaction", {"m.relates_to": {
                            "rel_type": "m.annotation", "event_id": e["event_id"], "key": "\U0001F680"}})

    def answer_until_settled():
        while not settled.wait(1):
            answer_notices()

    answering = threading.Thread(target=answer_until_settled, daemon=True)
    if react:
        answering.start()
    with ThreadPoolExecutor(POOL) as ex:
        list(ex.map(join, users))
    t_joined = time.time() - t0
    silent = [u.user for u in users if u.user not in talkers]
    # Under Synapse's default limits every notice, kick and redaction shares the bot's
    # rc_message budget (0.2/s, burst 10): 40 kicks cannot finish much before ~150s.
    # A 429 is retried after the server's retry_after, so the budget is not left idle.
    patience = 1200 if os.environ.get("E2E_RATELIMITS") == "default" and not override else 300
    wait_for(lambda: all(ctx.admin.membership(room, u) == "leave" for u in silent) or bot.proc.poll() is not None,
             timeout + patience, 3)
    settled.set()
    if react:
        answering.join()
    evs = ctx.admin.timeline(room)
    joined_at = {}
    for e in evs:
        if e["type"] == "m.room.member" and e["content"].get("membership") == "join":
            joined_at.setdefault(e["state_key"], e["origin_server_ts"] / 1000)
    kicks = dict(bot_kicks(ctx.admin, room, bot.user))
    late = sorted(kicks[u] - (joined_at[u] + timeout) for u in kicks if u in joined_at)
    r429 = len(re.findall(r"429|M_LIMIT_EXCEEDED|rate.?limit", bot.log(), re.I))
    times = sorted(kicks.values())
    gap = max((b - a for a, b in zip(times, times[1:])), default=0.0)
    # Every event the bot sent (notices, redactions, kicks, log lines) shares one rc_message budget
    # (burst 10, then 0.2/s). Share of that allowance used from its first event to the last kick.
    sent = sorted(e["origin_server_ts"] / 1000 for e in evs + (ctx.admin.timeline(log) if log else [])
                  if e.get("sender") == bot.user
                  and not (e["type"] == "m.room.member" and e.get("state_key") == bot.user))
    used = [t for t in sent if times and t <= times[-1]]
    allowed = 10 + 0.2 * (used[-1] - used[0]) if len(used) > 1 else 1
    use = len(used) / allowed
    # Notices and redactions spend the same budget, so kicks alone may sit 20s apart.
    gap_any = max((b - a for a, b in zip(used, used[1:])), default=0.0)
    if late:
        print(f"[{name}] joins took {t_joined:.0f}s; {len(kicks)} kicks; past deadline p50 {late[len(late) // 2]:.1f}s "
              f"p95 {late[int(len(late) * 0.95)]:.1f}s max {late[-1]:.1f}s; largest gap between kicks {gap:.1f}s, between bot events {gap_any:.1f}s; {len(used)} bot events used {use:.0%} of the 0.2/s allowance; "
              f"{r429} rate-limit log lines", flush=True)
    if os.environ.get("E2E_RATELIMITS") == "default" and not override:
        # The server allows one event per 5s; gaps up to 16s were seen with 93% of it used.
        check(f"[{name}] rate-limited sends keep pace with the server (largest gap between bot events < 20s)",
              gap_any < 20, f"{gap_any:.1f}s")
        check(f"[{name}] the rate-limit allowance is not left idle (>= 80% used)", use >= 0.8, f"{use:.0%}")
    check(f"[{name}] every silent joiner removed", set(silent) <= set(kicks), f"{len(set(silent) - set(kicks))} still in")
    if react:
        unwarned = {u for u, at in kicks.items() if told.get(u, at) >= at}
        print(f"[{name}] {len(told)} of {n} named in a notice; {len(unwarned)} kicked without one", flush=True)
        check(f"[{name}] nobody is kicked without a notice", not unwarned, f"{len(unwarned)}")
    check(f"[{name}] talkers stay", not (talkers & set(kicks)))
    check(f"[{name}] no crash", bot.proc.poll() is None, f"rc {bot.proc.returncode}")
    bot.stop()
    return late


def setup_wizard(ctx):
    """`matrix-hallpass setup` end to end: first run, start without --config or secrets,
    re-login with the recovery key, a failed re-login rolled back, and the lock."""
    api, pw = register(ctx.base, ctx.secret, "bot-setup")
    bot = api.user
    d = os.path.join(ctx.work, "faults", "setup")
    state = os.path.join(d, "state")
    os.makedirs(d, exist_ok=True)
    pub = ctx.admin.create_room("setup-public", invite=[bot], power={bot: 100})
    priv = ctx.admin.create_room("setup-private", invite=[bot], power={bot: 100}, preset="private_chat")
    logr = ctx.admin.create_room("setup-log", invite=[bot], power={bot: 100})
    ctx.admin.req("PUT", f"/_matrix/client/v3/directory/room/{ctx.admin.q('#setup-pub:localhost')}", {"room_id": pub})
    env = {k: v for k, v in os.environ.items() if k not in ("CREDENTIALS_DIRECTORY", "RUST_LOG")}
    env["STATE_DIRECTORY"] = state

    def wizard(*answers):
        return subprocess.run([ctx.bin, "setup"], input="".join(a + "\n" for a in answers), capture_output=True,
                              text=True, env=dict(env, RUST_LOG="warn"), timeout=300)

    r = wizard(ctx.base, bot, "not-the-password", pw, ctx.admin.user, "#setup-pub:localhost", "", priv, "", "", logr, "1", "n", "n")
    check("[setup] first run exits 0", r.returncode == 0, (r.stdout + r.stderr)[-800:])
    check("[setup] a wrong password is asked again", "Login failed" in r.stdout)
    check("[setup] the wizard reports a cross-signed device", "This device is cross-signed." in r.stdout, r.stdout[-600:])
    m = re.search(r"RECOVERY KEY =+\s+(\S[^\n]*?)\s*\n", r.stdout)
    key = m.group(1).strip() if m else ""
    check("[setup] the recovery key is shown", bool(key), r.stdout[-800:])
    stored = []
    for root, _, files in os.walk(state):
        for f in files:
            if key and key.encode() in open(os.path.join(root, f), "rb").read():
                stored.append(f)
    check("[setup] the recovery key is not stored", key != "" and not stored and not os.path.exists(os.path.join(state, "recovery-key")),
          str(stored))
    modes = {f: os.stat(os.path.join(state, f)).st_mode & 0o777 for f in ("config.toml", "store-passphrase", "session.json")}
    check("[setup] config, generated passphrase and session are 0600", all(m == 0o600 for m in modes.values()), str(modes))
    cfg = open(os.path.join(state, "config.toml")).read()
    check("[setup] the alias was resolved to its room ID", f'id = "{pub}"' in cfg and f'id = "{priv}"' in cfg, cfg)
    rc = subprocess.run([ctx.bin, "--check-config"], env=env, capture_output=True, timeout=30).returncode
    check("[setup] --check-config accepts the result (no --config, no secrets)", rc == 0, f"exit {rc}")

    log_path = os.path.join(d, "bot.log")

    def start():
        logf = open(log_path, "ab")
        before = open(log_path, errors="replace").read().count("first sync done") if os.path.exists(log_path) else 0
        p = subprocess.Popen([ctx.bin], stdout=logf, stderr=logf, env=dict(env, RUST_LOG="info,matrix_hallpass=debug"))
        ok = wait_for(lambda: open(log_path, errors="replace").read().count("first sync done") > before or p.poll() is not None, 60)
        return p, logf, bool(ok) and p.poll() is None

    def stop(p, logf):
        p.send_signal(signal.SIGTERM)
        rc = p.wait(timeout=30)
        logf.close()
        return rc

    proc, logf, ok = start()
    check("[setup] the bot starts from the wizard's config", ok)
    check("[setup] it accepts the admin's invites",
          bool(wait_for(lambda: all(ctx.admin.membership(r, bot) == "join" for r in (pub, priv, logr)), 30)))
    check("[setup] its device is cross-signed", bool(wait_for(lambda: "this device is cross-signed" in open(log_path).read(), 30)))
    check("[setup] invite-only room warning reaches the log room",
          bool(wait_for(lambda: any("invite-only room" in e["content"].get("body", "") for e in notices(ctx.admin, logr, bot)), 20)))
    ctx.admin.send(pub, ".hallpass set timeout 10s")
    ctx.admin.send(logr, f".hallpass set {pub} timeout 10s")
    check("[setup] a setting changed from Matrix", bool(wait_for(lambda: any("timeout = 10s" in e["content"].get("body", "")
                                                                         for e in notices(ctx.admin, logr, bot)), 15)))
    check("[setup] a command about the watched room works there",
          bool(wait_for(lambda: any("timeout = 10s" in e["content"].get("body", "") for e in notices(ctx.admin, pub, bot)), 15)))
    ctx.admin.send(pub, ".hallpass rooms")
    check("[setup] a global command in the watched room is refused",
          bool(wait_for(lambda: any("control room" in e["content"].get("body", "") for e in notices(ctx.admin, pub, bot)), 15)))
    silent = ctx.users("setup-silent", 1)[0]
    silent.join(pub)
    check("[setup] a silent joiner is removed", bool(wait_for(lambda: ctx.admin.membership(pub, silent.user) == "leave", 40)))
    r = wizard("k")
    check("[setup] refuses to run while the bot runs", r.returncode != 0 and "another matrix-hallpass is running" in r.stderr,
          r.stderr[-300:])
    check("[setup] bot stops cleanly", stop(proc, logf) == 0)

    session = open(os.path.join(state, "session.json"), "rb").read()
    r = wizard("k", "y", "bad", "bad", "bad")
    check("[setup] a failed re-login exits non-zero", r.returncode != 0)
    check("[setup] ... and puts the old session back", open(os.path.join(state, "session.json"), "rb").read() == session
          and not any(f.startswith(("sdk.old-", "session.json.old-")) for f in os.listdir(state)), str(os.listdir(state)))

    r = wizard("k", "y", pw, key)
    check("[setup] re-login verifies the new device with the recovery key",
          r.returncode == 0 and "already has cross-signing" in r.stdout and "This device is cross-signed." in r.stdout,
          (r.stdout + r.stderr)[-800:])
    check("[setup] the old device's files are kept aside",
          {f.split(".old-")[0] for f in os.listdir(state) if ".old-" in f} == {"sdk", "session.json"}, str(os.listdir(state)))
    proc, logf, ok = start()
    check("[setup] the bot runs on the new device", ok and "logged in with a new device" not in open(log_path).read().split("SIGTERM")[-1])
    check("[setup] ... cross-signed",
          bool(wait_for(lambda: "this device is cross-signed" in open(log_path).read().split("SIGTERM")[-1], 30)))
    stop(proc, logf)


def main():
    a = args(lambda ap: (ap.add_argument("--container", required=True), ap.add_argument("--podman", default="podman")))
    hs = synapse(a)
    if not hs:
        return 1
    ctx = Ctx(a, *hs)
    only = set(filter(None, os.environ.get("FAULTS_ONLY", "").split(",")))

    def want(name):
        return not only or name in only

    if os.environ.get("E2E_RATELIMITS") == "default":
        # The default-limits raid posts audit lines to a log room, which share the rc_message budget.
        if want("react"):
            raid(ctx, "raid-react", react=True, log_room=True)
        base = raid(ctx, "raid-limited", log_room=True) if want("raid") else None
        over = raid(ctx, "raid-override", override=True) if want("raid") else None
        if base:
            print(f"[ratelimits] max past deadline with a log room: {max(base):.1f}s", flush=True)
            check("[ratelimits] with a log room every kick lands within 5 min of its deadline", max(base) < 300,
                  f"{max(base):.1f}s")
        if base and over:
            p95 = lambda xs: xs[int(len(xs) * 0.95)]
            print(f"[ratelimits] p95 past deadline: default limits {p95(base):.1f}s, with override {p95(over):.1f}s", flush=True)
            check("[ratelimits] override keeps p95 within 15s of the deadline", p95(over) < 15, f"{p95(over):.1f}s")
    else:
        for name, fn in (("crash", crash_replay), ("config", bad_config), ("revoked", revoked_token), ("refresh", refresh_outage),
                         ("rostate", state_unwritable), ("profile", profile_gap), ("stop", lambda c: outage(c, "stop")),
                         ("pause", lambda c: outage(c, "pause")), ("raid", lambda c: raid(c, "raid-nolimits")),
                         ("setup", setup_wizard), ("roomscan", room_scan), ("features", admin_features)):
            if want(name):
                try:
                    fn(ctx)
                except Exception as e:  # noqa: BLE001 - one broken scenario must not hide the rest
                    check(f"[{name}] scenario ran", False, repr(e))
    return finish(os.path.join(a.work, "faults", "*"))


if __name__ == "__main__":
    sys.exit(main())
