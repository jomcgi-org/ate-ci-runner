#!/usr/bin/env bash
set -euo pipefail

cd /ws
git init -q
git config remote.origin.url "${REPO_URL:?}"
git fetch --no-tags --depth=1 origin "${TARGET_REVISION:?}"
git checkout --force --detach FETCH_HEAD
git clean -fd

pnpm install --frozen-lockfile
pnpm typecheck
pnpm build
