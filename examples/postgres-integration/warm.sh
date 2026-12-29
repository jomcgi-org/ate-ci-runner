#!/usr/bin/env bash
set -euo pipefail

cd /ws
git init -q
git config remote.origin.url "${REPO_URL:?}"
git fetch --no-tags --depth=1 origin "${TARGET_REVISION:?}"
git checkout --force --detach FETCH_HEAD
git clean -fd

# Keep the socket and test data private to this sandbox. No TCP listener.
install -d -m 0700 -o postgres -g postgres /pgdata
pg=(runuser -u postgres -- /usr/lib/postgresql/16/bin/pg_ctl -D /pgdata/data)
if [[ ! -f /pgdata/data/PG_VERSION ]]; then
  runuser -u postgres -- /usr/lib/postgresql/16/bin/initdb -D /pgdata/data \
    --encoding=UTF8 --auth-local=trust --auth-host=reject
fi
if ! "${pg[@]}" status >/dev/null; then
  "${pg[@]}" -l /pgdata/server.log -o "-h '' -k /pgdata" -w start
fi

# A tag can already have a live server. Rebuild only the disposable test DB.
dropdb --if-exists --force hello
createdb hello
for sql in migrations/*.sql fixtures.sql; do
  psql -X -v ON_ERROR_STOP=1 -f "$sql"
done
uv sync --frozen
# Leave Postgres running for the memory snapshot.
