#!/usr/bin/env bash
set -euo pipefail

# warmGitSync has checked out the target revision in this directory, /ws.
cargo fetch --locked
cargo test --no-run --locked
