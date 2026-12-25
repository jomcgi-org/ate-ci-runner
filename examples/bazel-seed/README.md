# Warm Bazel Seed Image (3-Layer Pipeline)

This example builds a compact (<1 GiB EROFS) warm Bazel seed OCI image for Agent Substrate golden snapshots using a **3-layer `crane append` pipeline**:

1. **Layer 1 (Base)** — OS packages + `ate-ci-runner` binary + pre-extracted Bazel `/bazel-install` + CI runner binary (e.g. GitHub Actions `Runner.Listener`). Rebuilt only when Bazel or runner versions change.
2. **Layer 2 (Repo cache)** — Pre-materialized `/bazel-out` (`repo-contents-cache` + pruned `repo-cache` + `MODULE.bazel.lock`), verified offline with `docker run --network=none --cap-drop=ALL --nofetch`. Rebuilt only when lockfiles change.
3. **Layer 3 (Workspace)** — Tracked repository + shallow `.git` + `/etc/ate-ci-seed-meta.json`. Appended directly onto Layer 2 in-registry in seconds whenever `main` advances.

When Agent Substrate creates a golden snapshot from the resulting digest-pinned `ActorTemplate`, `ate-ci-runner agent` executes `WARMUP_CMD` once to load the Bazel Skyframe JVM heap offline, then serves `GET /healthz`. Every subsequent ephemeral CI job restores that warm snapshot and only fetches the PR delta (see [docs/performance.md](../../docs/performance.md) for measured restore times by snapshot size).

## Usage

Run locally or in any CI system (GitHub Actions, GitLab CI, Buildkite):

```bash
IMAGE_REPO=ghcr.io/my-org/my-repo/bazel-seed \
WARM_TARGETS="//..." \
./examples/bazel-seed/build-seed.sh
```

See [workflow.yml](workflow.yml) for a scheduled GitHub Actions workflow that exits in ~5s when `main` has not changed.
