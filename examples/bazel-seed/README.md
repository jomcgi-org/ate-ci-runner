# Bazel seed image

[build-seed.sh](build-seed.sh) builds a warm Bazel seed image in three layers, with `docker build` and `crane append`. It rebuilds a layer only when that layer's inputs change:

| Layer | Contents | Rebuilt when |
|---|---|---|
| 1. Base | OS packages, `ate-ci-runner`, pre-extracted Bazel in `/bazel-install`, GitHub Actions `Runner.Listener` | The Bazel version or `BASE_SCHEMA_VERSION` changes |
| 2. Cache | `/bazel-out` with `repo-contents-cache` and a pruned `repo-cache` | A file in `LOCK_FILES`, the target lists or a schema version changes |
| 3. Workspace | The checkout except `.git/hooks`, and `/etc/ate-ci-seed-meta.json` | `HEAD` or `WARM_TARGETS` changes |

**Build from a fresh, credential-free checkout.** Layer 3 includes ignored files and `.git/config`, so every fork can read them.

`ATE_RUNNER_IMAGE` defaults to `v0.1.0`, which lacks `/warm` and `/exec`. For incremental tags or remote sessions, set it to a current release image. If the base tag already exists, also change `BASE_SCHEMA_VERSION` to pick up a new `ate-ci-runner` or GitHub Actions runner version.

Before publishing layer 2, the script runs `bazel build --nobuild --nofetch` on `WARM_TARGETS` with networking disabled; any missing external dependency fails the build.

When Substrate creates the golden snapshot, the agent runs `WARMUP_CMD` once to warm the Bazel server and analysis graph (configured via `seedRefresh.containerEnv` in [bazel-values.yaml](../bazel-values.yaml)).

## Usage

Run from your repository root (requires `docker`, `crane`, `jq`, and `sudo`):

```bash
IMAGE_REPO=ghcr.io/my-org/my-repo/bazel-seed \
ATE_RUNNER_IMAGE=ghcr.io/jomcgi-org/ate-ci-runner:v0.9.0 \
WARM_TARGETS="//..." \
./examples/bazel-seed/build-seed.sh
```

[workflow.yml](workflow.yml) runs it on a schedule in GitHub Actions. The script exits early if the published image already matches `HEAD` and `WARM_TARGETS`. `FORCE_REBUILD=true` bypasses that exit. It still reuses the existing base and cache tags unless their inputs change.
