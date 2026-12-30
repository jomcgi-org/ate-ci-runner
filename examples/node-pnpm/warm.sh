#!/usr/bin/env bash
set -euo pipefail

# warmGitSync has checked out the target revision in this directory, /ws.
pnpm install --frozen-lockfile
pnpm typecheck
pnpm build
