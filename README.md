# ate-ci-runner

**Fork a hot build environment for every CI job and remote `exec` session.**

Ephemeral CI runners usually throw away the expensive part of every build: cold workspaces, cold dependency caches, cold build daemons, and unmigrated databases. `ate-ci-runner` warms your repository once on `main` inside an [Agent Substrate](https://ate.dev) gVisor sandbox, checkpoints its filesystem and process memory, and forks isolated copies on demand:

- **Warm ephemeral CI:** every job starts from a snapshot that already holds compiled caches, a hot Bazel server, or a running database, runs only the PR delta, and deletes the sandbox on exit.
- **Hot remote execution:** developers and coding agents run `ate-ci-runner exec -- <cmd>` from a local git worktree in a sticky sandbox forked from the exact same CI snapshot, keeping build outputs and daemons alive across commands. `exec --output` and `pull` [copy files back](docs/providers.md#copy-files-back).

Originally built for a 14 GiB Bazel monorepo (replacing a ~29-minute cold warmup with an 11 to 18s spawn, or ~0s wait from a standby pool), it works with any stack you can warm from a shell script: Bazel, Cargo, pnpm, Go, or live databases.

Requires Agent Substrate `v1.0.1+` (default worker image `v1.1.0`).

| `provider.type` | Trigger | Sandbox lifetime | What stays warm |
|---|---|---|---|
| `github` | GitHub Actions Runner Scale Set | Single job | Snapshot files and processes |
| `webhook` | `POST /v1/jobs` | Single job | Snapshot files and processes |
| `remote` | `ate-ci-runner exec` from a local worktree | Persistent session | Snapshot, plus build outputs and daemons from earlier commands |

## What stays warm by build tool

Warm scripts run on `main`; CI jobs and `exec` sessions fork from the resulting snapshot.

| Stack | Warmed state | Git ignores and caveats |
|---|---|---|
| [Bazel](examples/bazel-values.yaml) | Running Bazel server + analysis graph, `/bazel-out`, `/bazel-install` | Match the startup flags in `WARMUP_CMD` to connect to the warm server. |
| [Rust + Cargo](examples/rust-cargo/) | `/cargo`, `/ws/target` (compiled deps and tests) | Ignore `target/`; commit `Cargo.lock`. |
| [Node.js + pnpm](examples/node-pnpm/) | `/pnpm-store`, `/ws/node_modules`, build outputs | Ignore `node_modules/` and `dist/`; reinstall after lockfile changes. |
| [Go](examples/go-test/) | `/go-cache/mod`, `/go-cache/build` | Package initializers and `TestMain` run during warmup. |
| [PostgreSQL + pytest](examples/postgres-integration/) | Running Postgres server, `/pgdata`, `/uv-cache`, `/ws/.venv` | Ignore `.venv/`. |

Warm scripts and `exec` sync run `git clean -fd`, so anything you want to keep in `/ws` must be in `.gitignore`. Put writable caches in `durableDirs` and shared read-only toolchains in [`imageVolumes`](docs/cli.md#volumes).

Other examples: [incremental tags for Bazel with remote sessions](examples/incremental-tags-values.yaml), [generated Bazel manifests with KEDA](examples/generated-bazel-values.yaml), [microVM workers](examples/microvm-values.yaml), [AWS ECR with pull-through cache](examples/aws-ecr-values.yaml).

## Install and verify

### Prerequisites

1. Kubernetes with `PodCertificate` and `ClusterTrustBundle` projected volumes.
2. Agent Substrate in `ate-system` with `GOLDEN_SNAPSHOT_MODE_ENABLED` and the `gvisor-default` sandbox class.
3. `atenet-router` SPIFFE allowlist (`ingressAllowedSPIFFEIDs`, empty by default). Add the controller ServiceAccount, plus `tagRefresh.serviceAccountName` (default `ate-client`) when `tagRefresh.enabled` is true:

   ```text
   spiffe://<cluster-trust-domain>/ns/ate-system/sa/<controller-sa>
   spiffe://<cluster-trust-domain>/ns/ate-system/sa/ate-client
   ```

   (`<controller-sa>` is `ate-ci-runner` when the release is named `ate-ci-runner`, otherwise `<release>-ate-ci-runner`.)
4. Atespace `editor` access for `<controller-sa>`. With `seedRefresh.enabled: true`, the refresh ServiceAccount (default `ate-client`, must be an atespace admin) creates the atespace and grants this automatically; otherwise create the `AccessPolicy` manually.
5. A ready `WorkerPool` and golden template: enable `workerPool.enabled` and `seedRefresh.enabled`, or point `substrate.atespace` and `substrate.templatePrefix` at existing ones.

### Install the chart

A GitHub repository needs only these values. The chart derives the scale set, atespace, prefixes and pool names from the release name, and the git URL from `registrationUrl`:

```yaml
provider:
  existingSecret: github-app-runner-secret
  github:
    registrationUrl: https://github.com/my-org/my-repo
workerPool:
  enabled: true
seedRefresh:
  enabled: true
  image: ghcr.io/my-org/my-repo/seed:main
  warmGitSync: true
  warmCmd: ./scripts/warm.sh        # runs in a checkout of the target revision
tagRefresh:
  enabled: true
remote:                             # optional: `ate-ci-runner exec` sessions
  enabled: true
  existingSecret: ci-remote-token   # not the GitHub App Secret
```

Jobs select the runners with `runs-on: ate-ci-runner`, the full name of the release.

Bazel example (from a checkout of this repo):

1. [Build and push a Bazel seed image](examples/bazel-seed/).
2. Create `github-app-runner-secret` in `ate-system` with GitHub App keys (`client-id`, `installation-id`, `private-key`) or a PAT (`token`).
3. Apply [Prometheus Adapter rules](examples/prometheus-adapter-rules.yaml) for the example's HPA.
4. Install the signed chart (each [release](https://github.com/jomcgi-org/ate-ci-runner/releases) pins its controller image by digest):

```bash
export CHART_VERSION=0.12.0
helm upgrade --install ate-ci-runner \
  oci://ghcr.io/jomcgi-org/charts/ate-ci-runner --version "${CHART_VERSION}" \
  --namespace ate-system \
  -f examples/bazel-values.yaml \
  --set seedRefresh.image=ghcr.io/my-org/my-repo/bazel-seed:main \
  --set provider.github.registrationUrl=https://github.com/my-org/my-repo \
  --set doctor.testHook.enabled=true
```

Once `seedRefresh` creates the template, run [`doctor`](docs/cli.md#doctor):

```bash
helm test ate-ci-runner --namespace ate-system
```

**Upgrade from v0.11 or earlier:** some defaults changed, so set the old values if you relied on them:

| Value | Old default | Effect of the new default |
|---|---|---|
| `provider.github.scaleSetName` | `ate-ci-runner` | Full name of the release: a new scale set for other release names |
| `workerPool.name`, `workerPool.workloadLabel` | `ci-runners` | Full name of the release: a new pool |
| `workerPool.namespace` | `substrate-ci-runners` | `substrate-<full name>` |
| `substrate.clusterDomain` | `""` | `cluster.local`, added to short `.svc` names |
| `seedRefresh.durableDirs.workspace` | None | `/ws` with `tagRefresh`. It hides files that the image has in `/ws`; `""` turns it off |
| `tagRefresh.egress.inherit` | None (`false`) | Maintenance actors also get `egress` |
| `workerPool.protectBusyPods` | `false` | On with `hpa` or `keda`, and adds a pod `Role` |

Without a GitHub App, use the [webhook provider](docs/providers.md#webhook-jobs) (still requires a seed image).

### Run a stack example

For the Rust, Node.js, Go, and PostgreSQL examples (public repo and seed image): create the `ci-runners-github-app` Secret, replace `example-org/hello` in `values.yaml`, set `CHART_VERSION`, and run from the example directory:

```bash
image="ghcr.io/example-org/hello/$(basename "$PWD"):main"   # must match seedRefresh.image
docker build -t "$image" .
docker push "$image"
helm upgrade --install ate-ci-runner \
  oci://ghcr.io/jomcgi-org/charts/ate-ci-runner --version "${CHART_VERSION}" \
  --namespace ate-system -f values.yaml
```

Wait for `tagRefresh` to publish its first verified tag before sending jobs: **the base template alone has an empty `/ws`.**

To run local worktree commands against the same snapshots, [add sessions to the release](docs/providers.md#add-sessions-to-a-release).

## Measured latency

Measured over 14 days on k3s with gVisor (`systrap`) workers and in-cluster Garage S3 ([full breakdown](docs/performance.md)):

- **Small snapshots:** 0.39s median spawn (23.4s p95).
- **14 GiB Bazel snapshots:** 17.5s median across 909 Prometheus spawns; 11.5s p50, 126s p95, and 259s p99 in exact controller logs.
- **Standby pool (`runners.min: 4`):** 105 of 105 jobs claimed a warm runner (~0s wait); background refills follow the on-demand curve.

## Trust boundaries

- **Warm from a protected branch only.** Every fork inherits what the warm script leaves in files and memory.
- **Jobs cannot change the snapshot.** The first `/dispatch` or `/exec` permanently locks `/warm` in that actor.
- **Split cache egress for untrusted PRs.** Warmup actors get `egress` plus `tagRefresh.egress`; runners get only `egress`. Share a writable cache on trusted repos, or give untrusted PRs read-only cache access and keep writes in `tagRefresh.egress`.
- **Keep credentials and production data out of snapshots, images, warm scripts and fixtures.** Every fork can read them.

## Reference

- [Architecture](ARCHITECTURE.md): system topology, trust boundaries, and snapshot lifecycles
- [CLI and operator features](docs/cli.md)
- [Providers](docs/providers.md): webhook jobs, remote sessions, HTTP API
- [Performance](docs/performance.md) and [scaling](docs/multi-repo.md)
- [Security](SECURITY.md): privileges and artifact verification
- [Rendered manifests](docs/rendered/), checked in CI
- Seed image sources: [Ubuntu 24.04](seed/base.Dockerfile) and [Wolfi](seed/apko.yaml)

## License

[Apache License 2.0](LICENSE)
