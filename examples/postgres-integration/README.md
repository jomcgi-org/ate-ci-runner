# A running PostgreSQL database + pytest

Start a Python 3.12 project with `uv init --bare --python 3.12` and `uv add pytest 'psycopg[binary]'`.
Commit `uv.lock`, ignore `.venv/` and add these files:

```sql
-- migrations/001.sql
CREATE TABLE greetings (message text);

-- fixtures.sql
INSERT INTO greetings VALUES ('hello');
```

```python
# test_hello.py
import psycopg

def test_greeting():
    with psycopg.connect() as db:
        assert db.execute("SELECT message FROM greetings").fetchall() == [("hello",)]
```

[Warmup](warm.sh) starts PostgreSQL on a private Unix socket. Each refresh
reuses the server, recreates the disposable `hello` database, applies the SQL
files in name order, loads the fixtures and runs `uv sync --frozen`.

The script exits **with PostgreSQL running**. Substrate checkpoints process
memory along with `/pgdata`, `/ws` and `/uv-cache`. Each job or new session
forks its own running database. A compact restore can target about two seconds
without database startup or migrations. [Restore time varies](../../docs/performance.md)
with snapshot size and worker cache state.

[Build and install](../../README.md#run-a-stack-example) from this directory
with [values.yaml](values.yaml). Use `ghcr.io/example-org/hello/postgres-integration:main`
as the image name, replacing `example-org/hello` with your public repository.

## GitHub Actions

Test the event commit in the warm checkout:

```yaml
jobs:
  test:
    runs-on: postgres-integration
    permissions: {}
    steps:
      - working-directory: /ws
        run: |
          git fetch --depth=1 origin "$GITHUB_SHA"
          git checkout --detach FETCH_HEAD
          uv run --frozen pytest
```

## Remote session

With the [second release](../../README.md#run-a-stack-example) running, try
your local changes from the application worktree:

```bash
ate-ci-runner exec -- uv run pytest
```

Commands in one session share writes. Use `ate-ci-runner exec --refresh -- uv run pytest`
to fork a clean database. The snapshot has the schema of `main`. Apply any new
branch migrations before testing a schema change.
