# SPDX-License-Identifier: AGPL-3.0-or-later
"""Load test of matrix-hallpass against a local Synapse. Standard library only.

Run through `tests/e2e.sh load`, which starts Synapse. Many users join two watched
rooms at once (mode any, mode code); every tenth one talks (or answers its code).
Prints measurements, then PASS/FAIL checks; the exit status is the number of failures.

LOAD_N sets the joiners per room (default 300). Synapse rate limits are off, so this
measures the bot, as a deployment with the bot exempt from rate limits would see it.
"""

import os
import re
import signal
import sys
import time
from concurrent.futures import ThreadPoolExecutor

# -I leaves the script's directory off sys.path.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from harness import args, check, finish, register, start_bot, synapse, wait_for, write_creds, write_private

N = int(os.environ.get("LOAD_N", "300"))
# Joins run at roughly 20 a second on a local Synapse; leave the code talkers time
# to join, read their code and answer.
TIMEOUT_S = 60 + N // 8
POOL = 24


def vm_hwm_kib(pid):
    try:
        for line in open(f"/proc/{pid}/status"):
            if line.startswith("VmHWM:"):
                return int(line.split()[1])
    except OSError:
        pass
    return None


def main():
    a = args()
    hs = synapse(a)
    if not hs:
        return 1
    base, secret = hs

    admin, _ = register(base, secret, "admin", admin=True)
    bot_api, bot_pw = register(base, secret, "hallpass")
    bot = bot_api.user
    t0 = time.time()
    with ThreadPoolExecutor(POOL) as ex:
        any_users = list(ex.map(lambda i: register(base, secret, f"a{i}")[0], range(N)))
        code_users = list(ex.map(lambda i: register(base, secret, f"c{i}")[0], range(N)))
    print(f"registered {2 * N} users in {time.time() - t0:.0f}s", flush=True)

    power = {bot: 100}
    r_any = admin.create_room("load-any", invite=[bot], power=power)
    r_code = admin.create_room("load-code", invite=[bot], power=power)
    write_creds(a.work, bot_pw)
    write_private(
        os.path.join(a.work, "bot.toml"),
        f"""
[matrix]
homeserver = "http://localhost:{a.port}"
user_id = "{bot}"

[bot]
state_dir = "{os.path.join(a.work, "state")}"
admins = ["{admin.user}"]
max_pending_per_room = {N + 10}

[defaults]
timeout = "{TIMEOUT_S}s"

[[room]]
id = "{r_any}"

[[room]]
id = "{r_code}"
mode = "code"
""",
    )
    log = open(os.path.join(a.work, "bot.log"), "ab")
    proc = start_bot(a.bin, a.work, log)
    try:
        ok = wait_for(lambda: all(admin.membership(r, bot) == "join" for r in (r_any, r_code)), 60)
        check("bot joined both rooms", bool(ok))
        time.sleep(3)

        talk_any = set(range(0, N, 10))
        talk_code = set(range(0, N, 10))
        t_join = time.time()
        def join_any(i):
            any_users[i].join(r_any)
            if i in talk_any:
                any_users[i].send(r_any, "hello")

        with ThreadPoolExecutor(POOL) as ex:
            list(ex.map(join_any, range(N)))
            list(ex.map(lambda u: u.join(r_code), code_users))
        print(f"{2 * N} joins in {time.time() - t_join:.0f}s (timeout {TIMEOUT_S}s)", flush=True)

        # Code room: each talker finds its line in a notice and answers.
        def find_codes():
            codes = {}
            for ev in admin.timeline(r_code):
                if ev.get("sender") != bot or ev["type"] != "m.room.message":
                    continue
                for line in ev.get("content", {}).get("body", "").splitlines():
                    m = re.match(r"(@\S+): .* code ([A-Z2-9]{6})", line)
                    if m:
                        codes[m.group(1)] = m.group(2)
            return codes

        want = {code_users[i].user for i in talk_code}
        codes = wait_for(lambda: (c := find_codes()) and want <= set(c) and c, 45 + N // 25, 2) or find_codes()
        check("every code talker got a code in time", want <= set(codes), f"{len(want - set(codes))} missing")
        with ThreadPoolExecutor(POOL) as ex:
            list(ex.map(lambda i: code_users[i].send(r_code, codes.get(code_users[i].user, "??????")), talk_code))

        # Wait for every silent joiner to be removed.
        silent = [(r_any, u) for i, u in enumerate(any_users) if i not in talk_any]
        silent += [(r_code, u) for i, u in enumerate(code_users) if i not in talk_code]

        def all_gone():
            return all(admin.membership(r, u.user) == "leave" for r, u in silent)

        wait_for(all_gone, TIMEOUT_S + 240 - (time.time() - t_join), 3)
        time.sleep(5)
        hwm = vm_hwm_kib(proc.pid)

        for room, users, talk, name in ((r_any, any_users, talk_any, "any"), (r_code, code_users, talk_code, "code")):
            evs = admin.timeline(room)
            joined_at, kicked_at = {}, {}
            for ev in evs:
                if ev["type"] != "m.room.member":
                    continue
                who, mem = ev["state_key"], ev["content"].get("membership")
                if mem == "join" and who not in joined_at:
                    joined_at[who] = ev["origin_server_ts"] / 1000
                elif mem == "leave" and ev["sender"] == bot:
                    kicked_at[who] = ev["origin_server_ts"] / 1000
            notices = [ev for ev in evs if ev.get("sender") == bot and ev["type"] == "m.room.message"]
            late = sorted(kicked_at[u] - (joined_at[u] + TIMEOUT_S) for u in kicked_at if u in joined_at)
            talkers = {users[i].user for i in talk}
            wrong = talkers & set(kicked_at)
            silent_users = {u.user for i, u in enumerate(users) if i not in talk}
            missed = silent_users - set(kicked_at)
            early = [x for x in late if x < -1]
            if late:
                p50, p95, worst = late[len(late) // 2], late[int(len(late) * 0.95)], late[-1]
                print(f"[{name}] {len(kicked_at)} kicks; past deadline p50 {p50:.1f}s p95 {p95:.1f}s max {worst:.1f}s; "
                      f"{len(notices)} bot notices", flush=True)
            check(f"[{name}] no talker kicked", not wrong, f"{len(wrong)} wrongly kicked")
            check(f"[{name}] every silent joiner kicked", not missed, f"{len(missed)} still in")
            check(f"[{name}] nobody kicked before their deadline", not early, f"{len(early)} early")
            check(f"[{name}] kicks within 60s of the deadline", bool(late) and late[-1] < 60, f"max {late[-1]:.0f}s" if late else "none")
        if hwm:
            print(f"bot peak RSS {hwm / 1024:.0f} MiB", flush=True)
        check("bot still running", proc.poll() is None)
    finally:
        if proc.poll() is None:
            proc.send_signal(signal.SIGTERM)
            proc.wait(timeout=30)
        log.close()
    return finish(a.work)

if __name__ == "__main__":
    sys.exit(main())
