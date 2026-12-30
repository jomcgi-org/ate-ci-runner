# PostgreSQL + pytest

[Warmup](warm.sh) starts PostgreSQL 16, loads the `hello` test database, runs `uv sync --frozen` and exits **with the server running**. Substrate checkpoints the process memory, so each job or new session forks its own running database. The server's data and Unix socket (`PGHOST`) are in `/pgdata`, the Python environment in `/ws/.venv` and the uv cache in `/uv-cache`.

- **Commit the SQL files and `uv.lock`.** Warmup applies `migrations/*.sql` in name order, then `fixtures.sql`.
- **Ignore `.venv/` in Git.** Workspace sync deletes untracked files that Git does not ignore.
- **Apply new branch migrations before tests.** Snapshots hold `main`'s schema. `PGHOST`, `PGUSER`, and `PGDATABASE` are already set, so `psql -X -v ON_ERROR_STOP=1 -f migrations/<new>.sql` works.
- **Commands in the same session share database writes.** CI jobs each get a fresh fork.
- **Refreshes reuse the running PostgreSQL server** (Unix socket only, no TCP listener) and recreate the `hello` database.

To build and install, follow [Run a stack example](../../README.md#run-a-stack-example) with [values.yaml](values.yaml) and the image name `ghcr.io/example-org/hello/postgres-integration:main`.

## GitHub Actions

Test the event commit in the warm checkout:

```yaml
jobs:
  test:
    runs-on: ate-ci-runner   # the full name of the release
    permissions: {}
    steps:
      - working-directory: /ws
        run: |
          git fetch --depth=1 origin "$GITHUB_SHA"
          git checkout --detach FETCH_HEAD
          uv run --frozen pytest
```

## Remote session

[Add sessions to the release](../../docs/providers.md#add-sessions-to-a-release) and set the server and token. Then run this from the application worktree:

```bash
ate-ci-runner exec -- uv run pytest
```

To discard the session's writes, fork a new database from the snapshot:

```bash
ate-ci-runner exec --refresh -- uv run pytest
```
