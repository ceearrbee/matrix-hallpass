# SPDX-License-Identifier: AGPL-3.0-or-later
"""Shared helpers for e2e.py, faults.py and load.py. Standard library only."""

import argparse
import hashlib
import hmac
import json
import os
import re
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request

FAILURES = []
# RESTART_GRACE in src/config.rs: a deadline that passed while the bot was down gets this long.
GRACE_S = 120


def check(name, ok, detail=""):
    print(("PASS " if ok else "FAIL ") + name + (f" ({detail})" if detail and not ok else ""), flush=True)
    if not ok:
        FAILURES.append(name)
    return ok


class ApiError(RuntimeError):
    def __init__(self, method, path, code, payload):
        super().__init__(f"{method} {path} -> {code} {payload}")
        self.method = method
        self.path = path
        self.code = code
        self.payload = payload


class Api:
    def __init__(self, base, token=None, user=None):
        self.base, self.token, self.user, self.txn = base, token, user, 0

    def req(self, method, path, body=None, ok=(200,), timeout=30):
        data = json.dumps(body).encode() if body is not None else None
        r = urllib.request.Request(self.base + path, data=data, method=method)
        r.add_header("Content-Type", "application/json")
        if self.token:
            r.add_header("Authorization", "Bearer " + self.token)
        # Test users obey 429s like a real client would (only seen with E2E_RATELIMITS=default).
        for _ in range(60):
            try:
                with urllib.request.urlopen(r, timeout=timeout) as resp:
                    return resp.status, json.loads(resp.read() or b"{}")
            except urllib.error.HTTPError as e:
                raw = e.read()
                try:
                    payload = json.loads(raw or b"{}")
                except json.JSONDecodeError:
                    payload = {"raw": raw.decode(errors="replace")} if raw else {}
                if e.code == 429 and 429 not in ok:
                    retry_after = payload.get("retry_after_ms", 1000) if isinstance(payload, dict) else 1000
                    time.sleep(min(retry_after, 10_000) / 1000 + 0.05)
                    continue
                if e.code in ok:
                    return e.code, payload
                raise ApiError(method, path, e.code, payload) from None
            except urllib.error.URLError:
                raise
        raise RuntimeError(f"{method} {path} -> still rate limited")

    def q(self, s):
        return urllib.parse.quote(s, safe="")

    def create_room(self, name, encrypted=False, invite=(), power=None, preset="public_chat"):
        body = {"name": name, "preset": preset, "invite": list(invite)}
        if power:
            body["power_level_content_override"] = {"users": power}
        if encrypted:
            body["initial_state"] = [
                {"type": "m.room.encryption", "state_key": "", "content": {"algorithm": "m.megolm.v1.aes-sha2"}}
            ]
        return self.req("POST", "/_matrix/client/v3/createRoom", body)[1]["room_id"]

    def join(self, room):
        self.req("POST", f"/_matrix/client/v3/join/{self.q(room)}", {})

    def leave(self, room):
        self.req("POST", f"/_matrix/client/v3/rooms/{self.q(room)}/leave", {})

    def invite(self, room, user):
        self.req("POST", f"/_matrix/client/v3/rooms/{self.q(room)}/invite", {"user_id": user})

    def send(self, room, body, etype="m.room.message", content=None):
        self.txn += 1
        content = content or {"msgtype": "m.text", "body": body}
        path = f"/_matrix/client/v3/rooms/{self.q(room)}/send/{etype}/t{time.time_ns()}{self.txn}"
        return self.req("PUT", path, content)[1]["event_id"]

    def membership(self, room, user):
        code, ev = self.req(
            "GET", f"/_matrix/client/v3/rooms/{self.q(room)}/state/m.room.member/{self.q(user)}", ok=(200, 404)
        )
        return ev.get("membership") if code == 200 else None

    def member_event(self, room, user):
        return self.req("GET", f"/_matrix/client/v3/rooms/{self.q(room)}/state/m.room.member/{self.q(user)}?format=event")[1]

    def messages(self, room, limit=50):
        path = f"/_matrix/client/v3/rooms/{self.q(room)}/messages?dir=b&limit={limit}"
        return self.req("GET", path)[1]["chunk"]

    def timeline(self, room):
        """Every event in the room, oldest first."""
        out, frm = [], None
        while True:
            path = f"/_matrix/client/v3/rooms/{self.q(room)}/messages?dir=b&limit=1000" + (f"&from={self.q(frm)}" if frm else "")
            res = self.req("GET", path)[1]
            out.extend(res.get("chunk", []))
            frm = res.get("end")
            if not res.get("chunk") or not frm:
                return list(reversed(out))

    def event(self, room, event_id):
        return self.req("GET", f"/_matrix/client/v3/rooms/{self.q(room)}/event/{self.q(event_id)}")[1]


def register(base, secret, name, admin=False):
    api = Api(base)
    nonce = api.req("GET", "/_synapse/admin/v1/register")[1]["nonce"]
    password = "pw-" + name + "-" + os.urandom(8).hex()
    kind = "admin" if admin else "notadmin"
    # The MAC covers the fields joined by NUL, without a trailing NUL.
    msg = b"\x00".join(p.encode() for p in (nonce, name, password, kind))
    mac = hmac.new(secret.encode(), msg, hashlib.sha1).hexdigest()
    body = {"nonce": nonce, "username": name, "password": password, "admin": admin, "mac": mac}
    res = api.req("POST", "/_synapse/admin/v1/register", body)[1]
    return Api(base, res["access_token"], res["user_id"]), password


def wait_for(pred, timeout, step=0.5):
    end = time.time() + timeout
    while time.time() < end:
        try:
            v = pred()
            if v:
                return v
        except (RuntimeError, OSError):
            pass
        time.sleep(step)
    return None


def bot_notices(api, room, bot):
    return [e for e in api.messages(room) if e.get("sender") == bot and e["type"] in ("m.room.message", "m.room.encrypted")]


def write_private(path, text):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        f.write(text)


def start_bot(binary, work, log, config="bot.toml", extra_env=None):
    env = dict(os.environ, CREDENTIALS_DIRECTORY=os.path.join(work, "creds"))
    # E2E_RUST_LOG="" runs with the shipped default log filter.
    rust_log = os.environ.get("E2E_RUST_LOG", "info,matrix_hallpass=debug")
    if rust_log:
        env["RUST_LOG"] = rust_log
    else:
        env.pop("RUST_LOG", None)
    env.update(extra_env or {})
    return subprocess.Popen(
        [binary, "--config", os.path.join(work, config)],
        stdout=log, stderr=log, env=env,
    )


def write_creds(work, bot_pw, name="creds"):
    d = os.path.join(work, name)
    os.makedirs(d, mode=0o700, exist_ok=True)
    write_private(os.path.join(d, "password"), bot_pw + "\n")
    write_private(os.path.join(d, "store_passphrase"), os.urandom(24).hex() + "\n")
    return d


def args(extra=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--work", required=True)
    ap.add_argument("--bin", required=True)
    ap.add_argument("--port", default="18008")
    if extra:
        extra(ap)
    return ap.parse_args()


def synapse(a):
    """Wait for Synapse; return (base URL, registration shared secret), or None."""
    base = f"http://127.0.0.1:{a.port}"
    if not wait_for(lambda: Api(base).req("GET", "/_matrix/client/versions")[0] == 200, 90, 1):
        print("synapse did not start")
        return None
    yaml = open(os.path.join(a.work, "synapse", "homeserver.yaml")).read()
    secret = re.search(r'registration_shared_secret: "?([^"\n]+)"?', yaml).group(1)
    return base, secret


def finish(work):
    print(f"\n{len(FAILURES)} failure(s); bot log: {os.path.join(work, 'bot.log')}")
    return len(FAILURES)


class Client:
    """A real E2EE user, through examples/e2e_client.rs. One process per call."""

    def __init__(self, binary, work, base, user, password):
        self.bin, self.base, self.user = binary, base, user
        self.dir = os.path.join(work, "clients", user.lstrip("@").split(":")[0])
        self.run("login", user, password)

    def run(self, *cmd, check=True, timeout=120):
        p = subprocess.run(
            [self.bin, "--dir", self.dir, "--homeserver", self.base, *cmd],
            capture_output=True, text=True, timeout=timeout,
        )
        if check and p.returncode != 0:
            raise RuntimeError(f"e2e_client {cmd[0]} for {self.user}: exit {p.returncode}: {p.stderr.strip()[-400:]}")
        return p

    def join(self, room):
        self.run("join", room)

    def send(self, room, text):
        return self.run("send", room, text).stdout.strip()

    def wait_notice(self, room, sender, needle, secs=20):
        """The decrypted body of the first message from `sender` containing `needle`, or None."""
        p = self.run("wait-notice", room, sender, needle, str(secs), check=False, timeout=secs + 60)
        return p.stdout.strip() if p.returncode == 0 else None

    def device_trust(self, user):
        p = self.run("device-trust", user)
        return dict(line.split() for line in p.stdout.splitlines() if line.strip())
