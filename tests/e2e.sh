#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
# End-to-end test: a throwaway Synapse (127.0.0.1 only) and the release binary.
# Usage: tests/e2e.sh [load|faults|upgrade]   (needs podman and the network once, for the image;
# PODMAN sets the podman command)
#   load:   run tests/load.py instead (LOAD_N joiners per room, default 300).
#   faults: run tests/faults.py (crashes, outages, revoked token, rate limits).
#   upgrade: run tests/upgrade.py from the older release binary E2E_OLD_BIN, and back.
# E2E_RATELIMITS=default keeps Synapse's default message, join and redaction limits
# (registration and login stay relaxed, so setup is fast).
# E2E_BIN=PATH tests that binary instead of building one (e.g. an unpacked release).
# E2E_WORK=DIR (absolute) holds the run's files and bot.log; default target/e2e. It is deleted first.
# Runs side by side need their own E2E_NAME (container), E2E_PORT and E2E_WORK.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
WORK=${E2E_WORK:-$ROOT/target/e2e}
# Pinned to the tested release; SYNAPSE_IMAGE overrides (e.g. ...synapse:latest).
IMAGE=${SYNAPSE_IMAGE:-docker.io/matrixdotorg/synapse:v1.164.2@sha256:f0df87cff259872637b4b5e5174b9977e5e3046dd421505407803b5e45c5f842}
NAME=${E2E_NAME:-hallpass-e2e-synapse}
PORT=${E2E_PORT:-18008}

# PODMAN overrides the podman command; without podman on PATH, ask the host via host-spawn.
if [[ -n "${PODMAN:-}" ]]; then read -ra PODMAN <<<"$PODMAN"
elif command -v podman >/dev/null; then PODMAN=(podman); else PODMAN=(host-spawn podman); fi
# A /run/host prefix is a container's view of the host filesystem; podman needs the host path.
HOSTWORK="${WORK#/run/host}"

cleanup() {
    "${PODMAN[@]}" rm -f "$NAME" >/dev/null 2>&1 || true
}
trap cleanup EXIT

rm -rf "$WORK"
mkdir -p "$WORK/synapse"
cleanup
"${PODMAN[@]}" run --rm -v "$HOSTWORK/synapse:/data:Z" -e SYNAPSE_SERVER_NAME=localhost \
    -e SYNAPSE_REPORT_STATS=no -e UID=0 -e GID=0 "$IMAGE" generate >/dev/null
cat >> "$WORK/synapse/homeserver.yaml" <<'YAML'
# Test only: registration and login are not what is under test.
rc_login: {address: {per_second: 10000, burst_count: 10000}, account: {per_second: 10000, burst_count: 10000}, failed_attempts: {per_second: 10000, burst_count: 10000}}
rc_registration: {per_second: 10000, burst_count: 10000}
rc_room_creation: {per_second: 10000, burst_count: 10000}
# Fast password hashing, so registering hundreds of test users is quick.
bcrypt_rounds: 4
# Short-lived access tokens, so every run refreshes them (faults: refresh outage).
refreshable_access_token_lifetime: 60s
YAML
if [[ "${E2E_RATELIMITS:-off}" != default ]]; then
    cat >> "$WORK/synapse/homeserver.yaml" <<'YAML'
# Test only: no rate limits, so the test measures the bot, not the limiter.
rc_message: {per_second: 10000, burst_count: 10000}
rc_joins: {local: {per_second: 10000, burst_count: 10000}, remote: {per_second: 10000, burst_count: 10000}}
rc_joins_per_room: {per_second: 10000, burst_count: 10000}
rc_invites: {per_room: {per_second: 10000, burst_count: 10000}, per_user: {per_second: 10000, burst_count: 10000}, per_issuer: {per_second: 10000, burst_count: 10000}}
rc_admin_redaction: {per_second: 10000, burst_count: 10000}
YAML
fi
"${PODMAN[@]}" run -d --name "$NAME" -p "127.0.0.1:$PORT:8008" -v "$HOSTWORK/synapse:/data:Z" \
    -e UID=0 -e GID=0 "$IMAGE" >/dev/null

BIN=${E2E_BIN:-$ROOT/target/release/matrix-hallpass}
SCRIPT=e2e.py
EXTRA=(--client "$ROOT/target/release/examples/e2e_client")
BUILD=()
[[ -n "${E2E_BIN:-}" ]] || BUILD=(--bin matrix-hallpass)
case "${1:-}" in
    load) SCRIPT=load.py; EXTRA=() ;;
    faults) SCRIPT=faults.py; EXTRA=(--container "$NAME" --podman "${PODMAN[*]}") ;;
    upgrade) SCRIPT=upgrade.py; EXTRA=(--old "${E2E_OLD_BIN:?set E2E_OLD_BIN to an older release binary}") ;;
    "") BUILD+=(--example e2e_client) ;;
    *) echo "usage: $0 [load|faults|upgrade]" >&2; exit 2 ;;
esac
if ((${#BUILD[@]})); then cargo build --release --locked --quiet "${BUILD[@]}"; fi
python3 -I "$ROOT/tests/$SCRIPT" --work "$WORK" --bin "$BIN" --port "$PORT" "${EXTRA[@]}"
