# SPDX-License-Identifier: AGPL-3.0-or-later
# Development tasks.

# Personal recipes (gitignored), e.g. `deploy` for the VPS.
import? "local.just"

default: check

# Format check, lints, tests, dependency policy.
check:
    cargo fmt --check
    cargo clippy --all-targets --locked -- -D warnings
    cargo test --locked
    cargo deny check

build:
    cargo build --release --locked

# End-to-end test against a throwaway Synapse in podman (needs network for the image).
e2e:
    ./tests/e2e.sh

# Load test: LOAD_N joiners per room (default 300) against the same throwaway Synapse.
load:
    ./tests/e2e.sh load

# Browser test of the report script (needs Node 22+ and Chrome; CHROME sets the command).
report-js:
    node tests/report_js.mjs

container:
    podman build -f deploy/Containerfile --build-arg REVISION=$(git rev-parse HEAD 2>/dev/null || echo unknown) -t matrix-hallpass .

# Third-party licence notices (needs: cargo install --locked --features cli cargo-about@0.9.3).
licenses:
    cargo about generate --locked -c deploy/about.toml deploy/about.hbs -o target/THIRD-PARTY-LICENSES.txt

# Fault tests (crash, outage, hang, revoked token, bad config, read-only state, raid).
# E2E_RATELIMITS=default runs the rate-limit scenarios against Synapse's default limits.
faults:
    ./tests/e2e.sh faults
