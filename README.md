# ate-ci-runner

Ephemeral, gVisor-sandboxed CI runners powered by **Agent Substrate** (`ate.dev`) golden snapshots.

Instead of cold-booting a Kubernetes Pod (and a cold JVM/toolchain/cache) per CI job, `ate-ci-runner` restores a pre-warmed **Agent Substrate** golden snapshot (sub-second p50 on compact base images, ~12–18s p50 on 14 GiB warm caches, or ~0s job-facing wait with a standby pool), attaches a default-deny per-actor `EgressPolicy`, runs exactly one CI job, and deletes the actor when the job finishes. See [Performance](#performance) and [docs/performance.md](docs/performance.md) for measured p50/p95/p99 numbers.

Works on **vanilla Agent Substrate** (`v1.0.1+`, default worker image pinned to `v1.1.0` Systrap gVisor with `GOLDEN_SNAPSHOT_MODE_ENABLED`) — no custom runtime fork and no `kubectl-ate` CLI image required.

## Architecture

```
  CI Queue (GitHub Actions scaleset OR neutral HTTP webhook API OR `ate-ci-runner exec`)
             │
             ▼
  ┌─────────────────────────┐    gRPC + mTLS router    ┌──────────────────────────────┐
  │   ate-ci-runner serve   │ ───────────────────────► │  Agent Substrate (ate-system)│
  │ (no K8s RBAC by default)│                          │  - Golden Snapshot Template  │
  └─────────────────────────┘                          │  - Per-actor EgressPolicy    │
             ▲                                         │  - Systrap gVisor WorkerPool │
             │ Prometheus HPA demand metric            └──────────────┬───────────────┘
             ▼                                                        │ snapshot restore
  ┌─────────────────────────┐                          ┌──────────────▼───────────────┐
  │ HorizontalPodAutoscaler │                          │ Single-use Runner Actor      │
  └─────────────────────────┘                          │ (ate-ci-runner agent)        │
                                                       │ - Warm JVM / toolchain cache │
                                                       │ - 1 job, then actor exits    │
                                                       └──────────────────────────────┘
```

## Single binary, eight subcommands

One static distroless Go binary covers the full lifecycle with **zero Docker daemon and zero CI-provider lock-in**:

- **`ate-ci-runner serve`** — Pluggable CI runner controller (`pkg/provider.Provider`) bridging CI job demand to Agent Substrate actors + Prometheus HPA/KEDA metrics. Supports optional `--tag-prefix` to spawn runners from the newest verified same-template Substrate `Tag` (falling back to the template's base golden snapshot). Ships with **GitHub Actions Runner Scale Sets** (`github`) and a neutral authenticated HTTP API (**`webhook`**) built in. The **`remote`** provider runs commands of developers and agents in sticky warm sessions instead of CI jobs. See [docs/providers.md](docs/providers.md). An opt-in loopback endpoint (`trigger.enabled`) runs the refresh CronJobs on demand; see [On-demand refresh](#on-demand-refresh).
- **`ate-ci-runner exec -- <command>`** — Thin client of the `remote` provider: sends the local commits and changes of a git worktree to a warm sandbox, streams the output, and exits with the code of the command. See [Remote sessions](docs/providers.md#remote-sessions).
- **`ate-ci-runner agent`** — In-sandbox actor entrypoint that runs an optional warmup command before snapshot capture, configures Substrate's egress-mitm CA trust bundle, serves `GET /healthz`, `POST /warm` (trusted incremental snapshot refresh, permanently locked out once a job or a remote command starts), `POST /dispatch`, `POST /exec` (remote sessions), and exits when the single-use runner finishes. `--warm-env KEY=VALUE` and `--sanitize-env` (Helm: `seedRefresh.warmEnv`, `seedRefresh.sanitizeEnv`) give the warm commands and the runner the same environment, so caches keyed on client environment survive the snapshot. As Linux PID 1, the agent reaps orphaned processes when they exit so clients can detect stopped daemons.
- **`ate-ci-runner refresh-tag`** — Incremental Substrate `Tag` chain reconciler on an immutable `ActorTemplate`: polls a Git ref via pure-Go Smart HTTP, optionally enforces fail-closed Prometheus disk/headroom pre-flight checks before starting an actor, optionally skips while CI runners are active (`--skip-when-busy`, Helm: `tagRefresh.coldQueue`), resumes an isolated maintenance actor from the newest ready tag, runs `POST /warm` with a dedicated maintenance `EgressPolicy`, asynchronously suspends (`SuspendActor`), verifies restore via `/healthz` on a staging tag before promoting the public `TagPrefix` tag, and safely prunes old tags without touching tags referenced by existing actors.
- **`ate-ci-runner seed-build`** — Pure-Go, Docker-free 3-layer OCI warm seed builder (`google/go-containerregistry`). Runs in Kubernetes across **3 credential-isolated containers** (`checkout` -> secret-free `warm` -> `publish`) so repository warmup code never sees git or registry push credentials.
- **`ate-ci-runner refresh`** — Native gRPC golden-snapshot reconciler: resolves a mutable seed image tag (e.g. `:main`) to its immutable `sha256` digest via `google/go-containerregistry` and performs blue/green `ActorTemplate` rollovers directly over `ate-api-server` (zero `kubectl-ate` binary and zero Kubernetes API RBAC).
- **`ate-ci-runner doctor`** — Read-only checks of the provider credentials, runner group and labels, egress config, `ate-api-server`, `atenet-router` mTLS, and optional pod RBAC. See [Check an installation](#check-an-installation).
- **`ate-ci-runner cleanup-scaleset`** — Deletes the GitHub runner scale set of a release. With `provider.github.deleteScaleSetOnUninstall: true`, a pre-delete hook runs it on `helm uninstall`.

## Performance

Restore latency scales with snapshot filesystem state and node cache warmth (measured on a live k3s + Agent Substrate gVisor cluster over 14 days of Prometheus telemetry and untruncated controller logs):

| Scenario | Sample | Job-facing wait | Spawn p50 | p95 | p99 |
|---|---:|---:|---:|---:|---:|
| **Cold Kubernetes pod** (no snapshot) | Live pool pods + warm log | Pod Ready (1–19s) + cold toolchain warm (minutes) | — | — | — |
| **Warm base image / small snapshot** (`min: 0`) | `n = 214` (14d Prom) | Same as restore | **0.39s** | **23.4s** | >30s* |
| **14 GiB Bazel `DurableDir` snapshot** (on-demand) | `n = 107` (exact pod logs) | Same as restore | **11.5s** | **125.9s** | **259.4s** |
| **Standby pool** (`min: 4`, `warmWorkers: 4`, 14 GiB) | `n = 105` jobs | **~0s** (up to `runners.min`) | 11.5s (background) | 125.9s (background) | 259.4s (background) |

\* 14d Prometheus buckets were capped at 30s before extending `ate_ci_runner_spawn_duration_seconds` to 300s; across the full 14d large-snapshot cohort (`n = 909`), p50 was 17.5s and mean was 31.7s.

See [docs/performance.md](docs/performance.md) for the `atelet` phase breakdown (`download` vs. `worker_restore`), why sub-second memory restores become 12–20s+ on multi-gigabyte filesystem state, and how standby pools, lazy tag recycling, and cache eviction interact.

## Prerequisites (vanilla Agent Substrate v1.0.1+)

1. **Kubernetes cluster** with `PodCertificate` and `ClusterTrustBundle` projected volumes enabled (required by Agent Substrate's `substrate-podcert` mTLS identity).
2. **Vanilla [Agent Substrate](https://ate.dev)** installed in `ate-system` with `GOLDEN_SNAPSHOT_MODE_ENABLED` and a `gvisor-default` sandbox class.
3. **Authorize the controller's SPIFFE identity on `atenet-router`**: vanilla Substrate defaults to `ingressAllowedSPIFFEIDs: []`. Add the controller's ServiceAccount SPIFFE ID to `atenet-router`'s allowed list:
   ```text
   spiffe://<cluster-trust-domain>/ns/ate-system/sa/<release-name>-ate-ci-runner
   ```
   (For example `spiffe://cluster.local/ns/ate-system/sa/ate-ci-runner` when installed with release name `ate-ci-runner` in `ate-system`.)
4. **Substrate AccessPolicy**: either enable `seedRefresh.enabled: true` (running as an atespace-admin ServiceAccount such as `ate-client`, which automatically grants `editor` on the release's atespace to the controller SA), or create the atespace + `AccessPolicy` manually granting `editor` to `user:system:serviceaccount:ate-system:<controller-sa>`.
5. **Ready WorkerPool & golden template**: enable `workerPool.enabled: true` + `seedRefresh.enabled: true` (or point `substrate.atespace` / `substrate.templatePrefix` at an existing ready golden template).

## Quickstart (Helm)

Create a Secret in `ate-system` with your GitHub App credentials (`client-id`, `installation-id`, `private-key`) or PAT (`token`), then install the signed, digest-pinned OCI Helm chart:

```bash
helm upgrade --install ate-ci-runner \
  oci://ghcr.io/jomcgi-org/charts/ate-ci-runner \
  --namespace ate-system \
  -f examples/bazel-values.yaml \
  --set provider.github.registrationUrl=https://github.com/my-org/my-repo
```

For a 2-minute smoke test without a GitHub App, install with `-f examples/webhook-values.yaml` and trigger a job via `POST /v1/jobs` (see [SECURITY.md](SECURITY.md) for the v1 HMAC signing format).

## Examples

The runner is build-system agnostic. A shell script warms the workspace on trusted `main`. GitHub Actions, a webhook job or a remote session can fork the same snapshot.

| Example | What it shows |
|---|---|
| [Rust + Cargo](examples/rust-cargo/) | Fetch crates and compile tests into `target/`. |
| [Node.js + pnpm](examples/node-pnpm/) | Keep the package store, installed modules and build outputs. |
| [Go](examples/go-test/) | Cache downloaded modules and compiled test packages. |
| [PostgreSQL + Python](examples/postgres-integration/) | Fork a running database with migrations and test data already loaded. |
| [Bazel](examples/bazel-values.yaml) | Use NativeLink RBE, HPA and blue/green seed refresh. |
| [Bazel seed](examples/bazel-seed/) | Build a three-layer seed with Docker and crane. |
| [Incremental tags](examples/incremental-tags-values.yaml) | Give only the trusted refresh job write access to the action cache. |
| [Generated Bazel manifests](examples/generated-bazel-values.yaml) | Scale with KEDA and use GitHub App checkout and registry authentication. |
| [Webhook CI](examples/webhook-values.yaml) | Accept authenticated HTTP jobs and build seeds in Kubernetes. |
| [Remote sessions](examples/remote-values.yaml) | Run local changes with `ate-ci-runner exec` on a shared pool. |
| [MicroVM](examples/microvm-values.yaml) | Use KVM workers and volume snapshots. |
| [Prometheus Adapter](examples/prometheus-adapter-rules.yaml) | Supply external metrics to the WorkerPool HPA. |

### Run a stack example

The first four examples use a public GitHub repository and a public seed image. Follow the [prerequisites](#prerequisites-vanilla-agent-substrate-v101). For GitHub Actions, name the [GitHub App Secret](#quickstart-helm) `ci-runners-github-app`.

From the example directory, replace `example-org/hello` in `values.yaml` and set `image` to match `seedRefresh.imageRepo`.

```bash
image="ghcr.io/example-org/hello/$(basename "$PWD"):main"
docker build -t "$image" .
docker push "$image"
chart=oci://ghcr.io/jomcgi-org/charts/ate-ci-runner
helm upgrade --install ate-ci-runner "$chart" -n ate-system -f values.yaml
```

Wait for `seedRefresh` to create the template and `tagRefresh` to publish the first verified tag. The base template alone has an empty `/ws`. Keep credentials and production data out of the image, warm script and fixtures. Every fork can read them.

For **webhook CI**, install the same values with `--set provider.type=webhook,provider.existingSecret=webhook-runner-secret`. For example, [authenticate](SECURITY.md#webhook-provider-authentication--tls) a `POST /v1/jobs` with this body to test the Rust snapshot at its warmed revision:

```json
{"command":["/bin/sh","-ec","cd /ws && cargo test"]}
```

For **remote sessions**, create a separate `ci-remote-token` Secret with a `token` key. Install a second release with the same values. It shares the first controller's ServiceAccount, pool and tags. The distinct actor prefix keeps their cleanup separate.

```bash
helm upgrade --install ate-ci-remote "$chart" -n ate-system -f values.yaml \
  --set provider.type=remote,provider.existingSecret=ci-remote-token,provider.remote.host=127.0.0.1 \
  --set serviceAccount.create=false,serviceAccount.name=ate-ci-runner,substrate.actorPrefix=remote- \
  --set workerPool.enabled=false,seedRefresh.enabled=false,tagRefresh.enabled=false
kubectl -n ate-system port-forward deploy/ate-ci-remote-ate-ci-runner 8080:8080
```

In another terminal, set `ATE_REMOTE_SERVER=http://127.0.0.1:8080` and `ATE_REMOTE_TOKEN` in the environment. Run the example's [exec command](docs/providers.md#run-a-command) from your application worktree.

### Reference

- [docs/performance.md](docs/performance.md) — Measured restore latency (cold pod vs. small base snapshot vs. 14 GiB cache snapshot vs. standby pool) and `atelet` phase breakdown.
- [docs/multi-repo.md](docs/multi-repo.md) — Runner sizing, autoscaling (HPA & KEDA), and multi-repo / GitHub Org topologies.
- [docs/providers.md](docs/providers.md) — Built-in `github`, `webhook`, and `remote` providers, and implementing additional CI/SCM providers.
- [docs/rendered/](docs/rendered/) — Rendered Kubernetes manifests (CI-checked) for direct security review.
- [seed/base.Dockerfile](seed/base.Dockerfile) — Published Ubuntu 24.04 seed base image; see [Seed base image](#seed-base-image).
- [seed/apko.yaml](seed/apko.yaml) — Reproducible Wolfi glibc Layer 1 seed base image definition.

## Seed base image

Each release publishes `ghcr.io/jomcgi-org/ate-ci-runner-base` for `linux/amd64` and `linux/arm64`: Ubuntu 24.04, the GitHub Actions runner, common CI tools (`git`, `curl`, `jq`, `zstd`), and the `ate-ci-runner` agent as the entrypoint. The `vX.Y.Z` tag names a release. `ubuntu-24.04` moves to each new stable release.

Use it as a seed as it is, for jobs that need no warm toolchain:

```yaml
seedRefresh:
  enabled: true
  registryHost: ghcr.io
  imageRepo: jomcgi-org/ate-ci-runner-base
  imageTag: ubuntu-24.04
```

For a warm toolchain, start your own seed from it (`FROM ghcr.io/jomcgi-org/ate-ci-runner-base:vX.Y.Z@sha256:<digest>`), or set it as `seedBuilder.baseImage`.

### Read-only image volumes

Use `seedRefresh.imageVolumes` for files that many actors read, such as a toolchain or test fixtures. Substrate shares the image on each node. Its contents add zero bytes to actor and tag snapshots. Use `durableDirs` for writable data that must survive a restore.

```yaml
seedRefresh:
  enabled: true
  imageRepo: example/seed
  imageVolumes:
    - name: tools
      mountPath: /opt/tools
      reference: ghcr.io/example/tools:stable
```

The equivalent CLI flag is `--image-volume=tools=/opt/tools=ghcr.io/example/tools:stable`. Repeat it for each mount. Give each volume a unique DNS label and a clean absolute path across both volume types. The agent reserves `egress-mitm-ca` and `/etc/substrate/ca`.

Each refresh resolves tags with the seed Docker config (`registryPullSecret` or `registryAuthInitContainer`). It uses matching registry credentials or anonymous access. A changed digest rolls the template. To skip the registry lookup for a volume, use `ghcr.io/example/tools@sha256:<digest>`. The worker must be able to pull the image. If you use a tag on another registry, allow the refresh job to reach it. The chart's Cilium policy allows only the seed registry by default.

## Egress presets

Runner sandboxes deny all egress that is not allowed. `egress.presets` enables named host lists such as `go-proxy` or `npm`. Define your own with `egress.extraPresets`, and use the same values file for many releases:

```yaml
egress:
  presets: [go-proxy, corp-artifacts]
  extraPresets:
    corp-artifacts: [artifacts.example.com, "*.cdn.example.com"]
```

A custom preset with a built-in name replaces the built-in one, for example to use an internal mirror. The controller refuses to start if a hostname is not valid. `tagRefresh.egress` has its own `extraPresets`.

## Check an installation

With `doctor.testHook.enabled: true`, `helm test` runs the checks as the controller's ServiceAccount, with its credentials and network access:

```bash
helm test ate-ci-runner --namespace ate-system
kubectl -n ate-system logs ate-ci-runner-doctor   # report of a failed run; Helm deletes the pod on success
```

Each check reports `pass`, `warn`, or `fail`; only `fail` makes the exit status non-zero. To always see the report, run the checks in the controller pod with the same flag values as the controller. Add `--format=json` for a machine-readable report:

```bash
kubectl -n ate-system exec deploy/ate-ci-runner -- /ko-app/ate-ci-runner doctor \
  --github-url=https://github.com/my-org/my-repo --github-name=ate-ci-runner \
  --atespace=<atespace> --template-prefix=<template-prefix> \
  --egress-config=/etc/ate-ci-runner/egress.yaml
```

## On-demand refresh

With `trigger.enabled: true`, the controller serves a loopback-only endpoint that starts a Job from the `tagRefresh` or `seedRefresh` CronJob, so operators need only `pods/portforward` rather than `batch/v1` write access:

```bash
kubectl -n ate-system port-forward deploy/ate-ci-runner 8080:8080 &
curl -X POST http://127.0.0.1:8080/trigger/tag-refresh   # or /trigger/seed-refresh
```

It returns `201` with the Job name, or `409` with the active Job name while an earlier run is unfinished. Requests take no parameters. A `coldQueue` or `preflight` skip still applies to the started Job.

## Supply chain transparency

- Built with **`ko`** onto digest-pinned distroless static images (`CGO_ENABLED=0`, `-trimpath`) and **`apko`** Wolfi configs validated in CI.
- Minimal `go.mod` — zero `k8s.io/client-go` dependency, and zero Kubernetes API RBAC on the controller, refresher, or seed-builder pods unless you enable `workerPool.protectBusyPods` or `trigger`.
- Tagged releases attach **SLSA Build Provenance**, **SPDX SBOM** (controller and seed base images), and **Sigstore `cosign` signatures** (both images and the OCI Helm chart), verified automatically before release completion. See [SECURITY.md](SECURITY.md).

## License

Apache License 2.0 — see [LICENSE](LICENSE).
