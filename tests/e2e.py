# SPDX-License-Identifier: AGPL-3.0-or-later
"""End-to-end test of matrix-hallpass against a local Synapse. Standard library only.

Run through tests/e2e.sh, which starts Synapse. Each check prints PASS or FAIL; the exit
status is the number of failures.
"""

import json
import os
import re
import signal
import sys
import time
import urllib.request

# -I leaves the script's directory off sys.path.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from harness import (GRACE_S, Client, args, bot_notices, check, finish, register, start_bot, synapse, wait_for,
                     write_creds, write_private)

TIMEOUT_S = 12
PHRASE = "I agree to the rules"


def main():
    a = args(lambda ap: ap.add_argument("--client", required=True, help="examples/e2e_client binary"))
    hs = synapse(a)
    if not hs:
        return 1
    base, secret = hs

    admin, _ = register(base, secret, "admin", admin=True)
    bot_api, bot_pw = register(base, secret, "hallpass")
    bot = bot_api.user
    users = {n: register(base, secret, n)[0] for n in ("silent", "talker", "invited", "coder", "wrong", "enc", "enc2", "restart", "rando")}
    # Real E2EE users (matrix-sdk, through examples/e2e_client.rs).
    clients = {}
    for n in ("ephrase", "ecode", "ewrong", "erestart"):
        api, pw = register(base, secret, n)
        clients[n] = Client(a.client, a.work, base, api.user, pw)

    # Room v12: the creator has infinite power and must not be listed.
    power = {bot: 100}
    r_any = admin.create_room("any", invite=[bot], power=power)
    r_code = admin.create_room("code", invite=[bot], power=power)
    r_enc = admin.create_room("enc", encrypted=True, invite=[bot], power=power)
    r_ephrase = admin.create_room("enc-phrase", encrypted=True, invite=[bot], power=power)
    r_ecode = admin.create_room("enc-code", encrypted=True, invite=[bot], power=power)
    control = admin.create_room("control", invite=[bot], power=power)
    # Not in the config: added with `watch`, joined by the bot (public room, no invite).
    r_watch = admin.create_room("watched", power=power)
    rooms = (r_any, r_code, r_enc, r_ephrase, r_ecode, control)

    write_creds(a.work, bot_pw)
    state = os.path.join(a.work, "state")
    bot_toml = f"""
[matrix]
homeserver = "http://localhost:{a.port}"
user_id = "{bot}"

[bot]
state_dir = "{state}"
admins = ["{admin.user}"]
control_room = "{control}"
log_room = "{control}"

[logging]
level = "debug"

[defaults]
timeout = "{TIMEOUT_S}s"

[[room]]
id = "{r_any}"
ban_after = 2

[[room]]
id = "{r_code}"
mode = "code"
max_attempts = 2
redact_replies = true

[[room]]
id = "{r_enc}"

# Long enough to span the restart below.
[[room]]
id = "{r_ephrase}"
mode = "phrase"
phrase = "{PHRASE}"
timeout = "90s"

[[room]]
id = "{r_ecode}"
mode = "code"
max_attempts = 2
timeout = "60s"
"""
    write_private(os.path.join(a.work, "bot.toml"), bot_toml)
    def audit_has(text):
        return any(text in e.get("content", {}).get("body", "") for e in admin.timeline(control)
                   if e.get("sender") == bot)

    log = open(os.path.join(a.work, "bot.log"), "ab")
    proc = start_bot(a.bin, a.work, log)
    try:
        joined = wait_for(lambda: all(admin.membership(r, bot) == "join" for r in rooms), 60)
        check("bot accepts admin invites to configured rooms", bool(joined))
        # Let the first sync settle so joins below are live.
        time.sleep(3)

        # Invited user (exempt), talker. The silent users join just before the restart below.
        admin.invite(r_any, users["invited"].user)
        for n in ("talker", "invited"):
            users[n].join(r_any)
        users["talker"].send(r_any, "hello")
        users["coder"].join(r_code)
        users["wrong"].join(r_code)
        users["enc"].join(r_enc)
        users["enc2"].join(r_enc)
        # An encrypted event the bot cannot decrypt still counts as activity.
        users["enc"].send(r_enc, None, "m.room.encrypted", {
            "algorithm": "m.megolm.v1.aes-sha2", "ciphertext": "AwgAEnAA", "sender_key": "x" * 43,
            "session_id": "y" * 43, "device_id": "FAKE",
        })

        # The challenge in the code room names the coder and carries a 6-character code.
        def find_code():
            for e in bot_notices(admin, r_code, bot):
                body = e.get("content", {}).get("body", "")
                for line in body.splitlines():
                    if line.startswith(users["coder"].user):
                        m = re.search(r"code ([A-Z2-9]{6})", line)
                        if m:
                            return m.group(1), e["event_id"]
            return None

        found = wait_for(find_code, 15)
        check("code challenge posted", bool(found))
        users["wrong"].send(r_code, "nope")
        users["wrong"].send(r_code, "still nope")
        if found:
            code, challenge_id = found
            # A reply quoting the challenge must not pass on its own.
            users["coder"].send(r_code, f"> <{bot}> {users['coder'].user}: ... code {code}\n\nwhat?")
            reply_id = users["coder"].send(r_code, code.lower())

        check("too many wrong answers: removed early",
              bool(wait_for(lambda: admin.membership(r_code, users["wrong"].user) == "leave", 8)))

        # Real E2EE: joiners read the encrypted challenge and answer encrypted.
        ep, ec, ew, er = (clients[n] for n in ("ephrase", "ecode", "ewrong", "erestart"))
        for c, r in ((ep, r_ephrase), (ec, r_ecode), (ew, r_ecode), (er, r_ephrase)):
            c.join(r)
        notice = ep.wait_notice(r_ephrase, bot, ep.user)
        check("[e2ee] joiner decrypts the bot's challenge", bool(notice))
        ep.send(r_ephrase, PHRASE.upper())
        check("[e2ee] correct encrypted phrase passes", bool(wait_for(lambda: audit_has(f"passed {ep.user} in {r_ephrase}"), 15)))
        notice = ec.wait_notice(r_ecode, bot, ec.user)
        m = re.search(re.escape(ec.user) + r".*code ([A-Z2-9]{6})", notice or "")
        if m:
            # One wrong code first (max_attempts = 2): the right one passes only if the
            # bot decrypted it, since an undecryptable body would count as a second
            # wrong answer and remove the joiner.
            ec.send(r_ecode, "ZZZZZZ" if m.group(1) != "ZZZZZZ" else "YYYYYY")
            ec.send(r_ecode, m.group(1).lower())
        check("[e2ee] wrong then right encrypted code passes (code read from the decrypted notice)",
              bool(m) and bool(wait_for(lambda: audit_has(f"passed {ec.user} in {r_ecode}"), 15))
              and admin.membership(r_ecode, ec.user) == "join", notice or "no notice")
        ew.send(r_ecode, "AAAAAA")
        ew.send(r_ecode, "BBBBBB")
        check("[e2ee] wrong encrypted codes count toward max_attempts",
              bool(wait_for(lambda: admin.membership(r_ecode, ew.user) == "leave", 15)))
        # Before the restart: a megolm session to the bot's device, and no answer yet.
        er.send(r_ephrase, "hello, what do I say?")

        # Restart while joiners are pending: they join now so the room's timeout has not
        # passed yet, and the bot has challenged them (so it has saved them).
        for n in ("silent", "restart"):
            users[n].join(r_any)
        challenged = wait_for(lambda: all(
            any(users[n].user in e.get("content", {}).get("body", "") for e in bot_notices(admin, r_any, bot))
            for n in ("silent", "restart")), 8)
        check("silent joiners challenged before the restart", bool(challenged))
        # Stop the bot, let the deadline pass, start again.
        proc.send_signal(signal.SIGTERM)
        rc = proc.wait(timeout=30)
        check("clean exit on SIGTERM", rc == 0, f"exit {rc}")
        time.sleep(TIMEOUT_S + 2)
        check("nobody removed while the bot is down", admin.membership(r_any, users["restart"].user) == "join")
        proc = start_bot(a.bin, a.work, log)
        wait_for(lambda: "first sync done" in open(os.path.join(a.work, "bot.log"), errors="replace").read().split("SIGTERM")[-1], 30)
        er.send(r_ephrase, PHRASE)
        check("[e2ee] bot still decrypts after a restart",
              bool(wait_for(lambda: audit_has(f"passed {er.user} in {r_ephrase}"), 20)))

        # Their deadlines passed while the bot was down, so they get the restart grace.
        kicked = wait_for(lambda: admin.membership(r_any, users["silent"].user) == "leave", GRACE_S + TIMEOUT_S + 15)
        check("silent joiner kicked", bool(kicked))
        if kicked:
            ev = admin.member_event(r_any, users["silent"].user)
            check("kick is by the bot with the reason", ev["sender"] == bot and "room check" in ev["content"].get("reason", ""),
                  json.dumps(ev["content"]))
        check("deadline passed during downtime: removed within the grace",
              bool(wait_for(lambda: admin.membership(r_any, users["restart"].user) == "leave", 20)))
        check("talker stays", admin.membership(r_any, users["talker"].user) == "join")
        check("invited user stays (exempt)", admin.membership(r_any, users["invited"].user) == "join")
        check("correct code passes", admin.membership(r_code, users["coder"].user) == "join")
        check("undecryptable message counts in the encrypted room", admin.membership(r_enc, users["enc"].user) == "join")
        check("silent joiner kicked in the encrypted room", admin.membership(r_enc, users["enc2"].user) == "leave")
        if found:
            ev = admin.event(r_code, challenge_id)
            check("challenge redacted after everyone resolved", not ev.get("content"), json.dumps(ev.get("content")))
            ev = admin.event(r_code, reply_id)
            check("captcha reply redacted", not ev.get("content"), json.dumps(ev.get("content")))
        enc_notices = bot_notices(admin, r_enc, bot)
        check("bot notices in the encrypted room are encrypted",
              bool(enc_notices) and all(e["type"] == "m.room.encrypted" for e in enc_notices))
        # A report in an encrypted room goes up as an encrypted file: no plaintext m.file, no failure notice.
        seen = {e["event_id"] for e in enc_notices}
        admin.send(r_enc, ".hallpass report")
        fresh = wait_for(lambda: [e for e in bot_notices(admin, r_enc, bot) if e["event_id"] not in seen], 30) or []
        bot_log = open(os.path.join(a.work, "bot.log"), errors="replace").read()
        check("report: sent encrypted in an encrypted room",
              bool(fresh) and all(e["type"] == "m.room.encrypted" for e in fresh)
              and "sending report attachment failed" not in bot_log, json.dumps([e["type"] for e in fresh]))
        check("recovery key written for a fresh account", os.path.exists(os.path.join(state, "recovery-key")))
        trust = ep.device_trust(bot)
        check("[e2ee] the bot's device is cross-signed", bool(trust) and all(v == "cross-signed" for v in trust.values()),
              json.dumps(trust))
        mode = os.stat(os.path.join(state, "session.json")).st_mode & 0o777
        check("session file is private", mode == 0o600, oct(mode))

        # Second removal within the window: ban.
        users["silent"].join(r_any)
        check("repeat offender banned", bool(wait_for(lambda: admin.membership(r_any, users["silent"].user) == "ban", TIMEOUT_S + 15)))

        # Commands.
        users["rando"].join(r_any)
        users["rando"].send(r_any, ".hallpass status")
        time.sleep(3)
        replies = [e for e in bot_notices(admin, r_any, bot) if "mode any" in e.get("content", {}).get("body", "")]
        check("unauthorised command gets no reply", not replies)
        admin.send(control, f".hallpass set {r_any} timeout 20s")
        ok = wait_for(lambda: any("timeout = 20s *" in e.get("content", {}).get("body", "") for e in bot_notices(admin, control, bot)), 10)
        check("admin can change a setting from the control room", bool(ok))
        admin.send(control, f".hallpass config {r_any}")
        ok = wait_for(lambda: any("timeout = 20s *" in b and "mode = " in b
                                  for b in (e.get("content", {}).get("body", "") for e in bot_notices(admin, control, bot))), 10)
        check("config shows the override", bool(ok))
        ok = wait_for(lambda: any("kicked " + users["silent"].user in e.get("content", {}).get("body", "")
                                  for e in bot_notices(admin, control, bot)), 10)
        check("audit lines reach the log room", bool(ok))
        admin.send(control, ".hallpass report all 365d")
        report = wait_for(lambda: next((e for e in bot_notices(admin, control, bot)
                                        if e["content"].get("msgtype") == "m.file"), None), 30)
        html = ""
        if report:
            server, media = report["content"]["url"].removeprefix("mxc://").split("/", 1)
            req = urllib.request.Request(f"{base}/_matrix/client/v1/media/download/{server}/{media}",
                                         headers={"Authorization": "Bearer " + admin.token})
            with urllib.request.urlopen(req, timeout=30) as resp:
                html = resp.read().decode()
        check("report: an HTML file with the kicks arrives in the control room",
              html.startswith("<!DOCTYPE html>") and "Hallpass report" in html and r_any in html,
              json.dumps(report.get("content") if report else None))
        # The report data holds per-day counts in `kinds` order; the room's kicks are in it.
        blob = re.search(r'<script type="application/json" id="report-data">(.*?)</script>', html, re.S)
        data = json.loads(blob.group(1)) if blob else {}
        k = 1 + data["kinds"].index("kicked") if blob else 0
        kicked = sum(row[k] for r in data.get("rooms", []) if r["id"] == r_any for row in r["d"] if len(row) > k)
        check("report: the data counts the kicks of the room", kicked >= 1, f"kicked {kicked}")

        # nick: the bot's display name in one room only, then back to its profile name.
        profile = admin.req("GET", f"/_matrix/client/v3/profile/{admin.q(bot)}")[1].get("displayname")
        shown = lambda room: admin.member_event(room, bot)["content"].get("displayname")
        admin.send(control, f".hallpass nick {r_any} Gatekeeper")
        ok = wait_for(lambda: shown(r_any) == "Gatekeeper", 15)
        check("nick: set nick changes the bot's display name in that room only",
              bool(ok) and shown(r_code) == profile, f"{shown(r_any)!r} / {shown(r_code)!r} / profile {profile!r}")
        admin.send(control, f".hallpass unset {r_any} nick")
        ok = wait_for(lambda: shown(r_any) == profile, 15)
        check("nick: unset nick puts the profile name back", bool(ok), f"{shown(r_any)!r} / profile {profile!r}")

        # A rename of the bot's profile (Synapse copies it into every room) is put back where a nick
        # is set, and left in the rooms with none.
        names = lambda room: [e["content"].get("displayname") for e in admin.timeline(room)
                              if e["type"] == "m.room.member" and e.get("state_key") == bot]
        set_profile = lambda n: bot_api.req("PUT", f"/_matrix/client/v3/profile/{bot_api.q(bot)}/displayname",
                                            {"displayname": n})
        admin.send(control, f".hallpass nick {r_any} Gatekeeper")
        wait_for(lambda: shown(r_any) == "Gatekeeper", 15)
        set_profile("Renamed")
        ok = wait_for(lambda: names(r_any)[-2:] == ["Renamed", "Gatekeeper"], 15)
        check("nick: a profile rename is undone at once in a room with a nick",
              bool(ok) and shown(r_any) == "Gatekeeper" and shown(r_code) == "Renamed",
              f"{names(r_any)[-3:]!r} / {shown(r_code)!r}")
        admin.send(control, f".hallpass unset {r_any} nick")
        ok = wait_for(lambda: shown(r_any) == "Renamed", 15)
        set_profile(profile)
        ok = ok and wait_for(lambda: shown(r_any) == profile and shown(r_code) == profile, 15)
        check("nick: with no nick a profile rename stays, and the profile name comes back", bool(ok),
              f"{shown(r_any)!r} / {shown(r_code)!r} / profile {profile!r}")

        # A nick in the file is applied on a reload; removing it undoes the name the bot set.
        file_nick = bot_toml.replace(f'id = "{r_any}"\n', f'id = "{r_any}"\nnick = "Filed"\n', 1)
        write_private(os.path.join(a.work, "bot.toml"), file_nick)
        proc.send_signal(signal.SIGHUP)
        ok = wait_for(lambda: shown(r_any) == "Filed" and audit_has('set to "Filed"'), 15)
        check("nick: a nick added to the file is applied on a reload", bool(ok), f"{shown(r_any)!r}")
        time.sleep(2)  # the echo of the change reaches the bot's store
        write_private(os.path.join(a.work, "bot.toml"), bot_toml)
        proc.send_signal(signal.SIGHUP)
        ok = wait_for(lambda: shown(r_any) == profile, 15)
        check("nick: a nick removed from the file is undone on a reload", bool(ok), f"{shown(r_any)!r} / profile {profile!r}")

        # Watch a room from Matrix: the bot joins it and challenges joiners; unwatch stops that.
        admin.send(control, f".hallpass watch {r_watch} wroom")
        ok = wait_for(lambda: admin.membership(r_watch, bot) == "join", 30)
        check("watch: the bot joins a room added by command", bool(ok))
        users["rando"].join(r_watch)
        ok = wait_for(lambda: any(users["rando"].user in e.get("content", {}).get("body", "")
                                  for e in bot_notices(admin, r_watch, bot)), 20)
        check("watch: a joiner of the added room is challenged", bool(ok))
        admin.send(control, ".hallpass unwatch wroom")
        ok = wait_for(lambda: any("stopped watching wroom" in e.get("content", {}).get("body", "")
                                  for e in bot_notices(admin, control, bot)), 10)
        check("unwatch: the room is dropped", bool(ok))
    finally:
        if proc.poll() is None:
            proc.send_signal(signal.SIGTERM)
            proc.wait(timeout=30)
        log.close()
    return finish(a.work)


if __name__ == "__main__":
    sys.exit(main())
