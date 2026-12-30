# Bazel

There are two ways to give each job a warm Bazel server and its external repositories:

- **[Incremental tags](#incremental-tags-and-a-read-only-dependency-image)** (recommended): a small toolchain image, a read-only image with large repositories, and `tagRefresh`.
- **[Three-layer seed image](#three-layer-seed-image):** the checkout and the caches are in the seed image. Use it without `tagRefresh`.

## Incremental tags and a read-only dependency image

Use [incremental-tags-values.yaml](../incremental-tags-values.yaml). It refers to three parts:

1. **`ci-base`:** a seed image with only the toolchain. Start `FROM ghcr.io/jomcgi-org/ate-ci-runner-base` and add Bazel, or use the base image directly if `bazel` comes from your repository.
2. **`bazel-deps`:** the large, stable external repositories, such as SDKs and base images. An [`imageVolumes`](../../docs/cli.md#volumes) entry mounts it read-only at `/bazel-deps`. The actors on a node share one copy, and it adds no bytes to a snapshot.
3. **[warm.sh](warm.sh):** the warm command. Copy it to your repository.

Build `bazel-deps` from a checkout at `/ws` when the dependencies change. Use the paths and the client environment of the actor, because some repository markers hash them. Bazel fetches a repository again if its marker does not match.

```bash
cd /ws
export HOME=/bazel-out/.home TMPDIR=/bazel-out/.tmp && mkdir -p "$HOME" "$TMPDIR"
bazel --nohome_rc --output_user_root=/bazel-out vendor --vendor_dir=/tmp/bazel-deps \
  --repo=@@rules_go++go_sdk+main___download_0_linux_amd64   # repeat --repo for each large repository
# Links between repositories go through bazel-external, which is writable only in the actor.
ln -sfn /bazel-out/.vendor/bazel-external /tmp/bazel-deps/bazel-external
printf 'FROM scratch\nCOPY . /\n' |
  docker build -f - -t ghcr.io/example-org/example-repo/bazel-deps:main /tmp/bazel-deps
```

`warm.sh` also keeps the snapshots small:

- **Vendor directory:** Bazel must write the `bazel-external` link, so `--vendor_dir` is a directory of links to `/bazel-deps`. Use the same `--vendor_dir` in CI jobs, or Bazel drops the warm graph.
- **`prune_external`:** deletes repositories that the module graph no longer has. It needs a Bazel version with `mod show_repo --all_repos`.
- **JVM memory:** each snapshot keeps the server of the one before, so its RSS only grows. The script limits the heap and restarts the server above about 3.5 GB.
- **`tagRefresh.rebaseSchedule`:** starts a new chain at a quiet time, which removes all other leftovers.

## Thin remote workspaces (`cas-pull`)

With `--remote_download_outputs=minimal`, the outputs of a remote build stay in the remote cache, and the sandbox does not store them. [cas-pull](cas-pull/README.md) reads the build event file of an [`ate-ci-runner exec`](../../docs/providers.md#run-a-command) build and downloads the outputs from the cache to your machine:

```bash
ate-ci-runner exec --output .bep.json -- \
  bazel build --remote_download_outputs=minimal --build_event_json_file=.bep.json //app &&
  cas-pull --bep .bep.json --cas grpc://nativelink.example.com:50051
```

It skips files that did not change, and uses `ate-ci-runner pull` for outputs that are only in the sandbox.

## Three-layer seed image

[build-seed.sh](build-seed.sh) builds a warm Bazel seed image in three layers, with `docker build` and `crane append`. It rebuilds a layer only when that layer's inputs change:

| Layer | Contents | Rebuilt when |
|---|---|---|
| 1. Base | OS packages, `ate-ci-runner`, pre-extracted Bazel in `/bazel-install`, GitHub Actions `Runner.Listener` | The Bazel version or `BASE_SCHEMA_VERSION` changes |
| 2. Cache | `/bazel-out` with `repo-contents-cache` and a pruned `repo-cache` | A file in `LOCK_FILES`, the target lists or a schema version changes |
| 3. Workspace | The checkout except `.git/hooks`, and `/etc/ate-ci-seed-meta.json` | `HEAD` or `WARM_TARGETS` changes |

**Build from a fresh, credential-free checkout.** Layer 3 includes ignored files and `.git/config`, so every fork can read them.

`ATE_RUNNER_IMAGE` defaults to `v0.1.0`, which lacks `/warm` and `/exec`. For incremental tags or remote sessions, set it to a current release image. If the base tag already exists, also change `BASE_SCHEMA_VERSION` to pick up a new `ate-ci-runner` or GitHub Actions runner version.

Before publishing layer 2, the script runs `bazel build --nobuild --nofetch` on `WARM_TARGETS` with networking disabled; any missing external dependency fails the build.

With this image, keep `tagRefresh` off, or set `seedRefresh.durableDirs.workspace: ""`. Otherwise, an empty volume hides the checkout in `/ws`.

When Substrate creates the golden snapshot, the agent runs `WARMUP_CMD` once to warm the Bazel server and analysis graph (configured via `seedRefresh.containerEnv` in [bazel-values.yaml](../bazel-values.yaml)).

### Usage

Run from your repository root (requires `docker`, `crane`, `jq`, and `sudo`):

```bash
IMAGE_REPO=ghcr.io/my-org/my-repo/bazel-seed \
ATE_RUNNER_IMAGE=ghcr.io/jomcgi-org/ate-ci-runner:v0.9.0 \
WARM_TARGETS="//..." \
./examples/bazel-seed/build-seed.sh
```

[workflow.yml](workflow.yml) runs it on a schedule in GitHub Actions. The script exits early if the published image already matches `HEAD` and `WARM_TARGETS`. `FORCE_REBUILD=true` bypasses that exit. It still reuses the existing base and cache tags unless their inputs change.
