# ate-ci-runner

Ephemeral, gVisor-sandboxed CI runners powered by **Agent Substrate** (`ate.dev`) golden snapshots.

Instead of cold-booting a Kubernetes Pod (and a cold JVM/toolchain/cache) per CI job, `ate-ci-runner` restores a pre-warmed **Agent Substrate** golden memory snapshot in ~500ms, attaches a default-deny per-actor `EgressPolicy`, runs exactly one CI job, and deletes the actor when the job finishes.

Works on **vanilla Agent Substrate** (`v1.0.1+` Systrap gVisor with `GOLDEN_SNAPSHOT_MODE_ENABLED`) — no custom runtime fork and no `kubectl-ate` CLI image required.

## Architecture

```
  CI Queue (GitHub Actions scaleset OR neutral HTTP webhook API)
             │
             ▼
  ┌─────────────────────────┐    gRPC + mTLS router    ┌──────────────────────────────┐
  │   ate-ci-runner serve   │ ───────────────────────► │  Agent Substrate (ate-system)│
  │ (no K8s RBAC by default)│                          │  - Golden Snapshot Template  │
  └─────────────────────────┘                          │  - Per-actor EgressPolicy    │
             ▲                                         │  - Systrap gVisor WorkerPool │
             │ Prometheus HPA demand metric            └──────────────┬───────────────┘
             ▼                                                        │ ~500ms restore
  ┌─────────────────────────┐                          ┌──────────────▼───────────────┐
  │ HorizontalPodAutoscaler │                          │ Single-use Runner Actor      │
  └─────────────────────────┘                          │ (ate-ci-runner agent)        │
                                                       │ - Warm JVM / toolchain cache │
                                                       │ - 1 job, then actor exits    │
                                                       └──────────────────────────────┘
```

## Single binary, five subcommands

One static distroless Go binary covers the full lifecycle with **zero Docker daemon and zero CI-provider lock-in**:

- **`ate-ci-runner serve`** — Pluggable CI runner controller (`pkg/provider.Provider`) bridging CI job demand to Agent Substrate actors + Prometheus HPA/KEDA metrics. Supports optional `--tag-prefix` to spawn runners from the newest verified same-template Substrate `Tag` (falling back to the template's base golden snapshot). Ships with **GitHub Actions Runner Scale Sets** (`github`) and a neutral authenticated HTTP API (**`webhook`**) built in; see [docs/providers.md](docs/providers.md). An opt-in loopback endpoint (`trigger.enabled`) runs the refresh CronJobs on demand; see [On-demand refresh](#on-demand-refresh).
- **`ate-ci-runner agent`** — In-sandbox actor entrypoint that runs an optional warmup command before snapshot capture, configures Substrate's egress-mitm CA trust bundle, serves `GET /healthz`, `POST /warm` (trusted incremental snapshot refresh, permanently locked out once a job starts), `POST /dispatch` (and `/run-jit` for GitHub Actions compatibility), and exits when the single-use runner finishes. `--warm-env KEY=VALUE` and `--sanitize-env` (Helm: `seedRefresh.warmEnv`, `seedRefresh.sanitizeEnv`) give the warm commands and the runner the same environment, so caches keyed on client environment survive the snapshot.
- **`ate-ci-runner refresh-tag`** — Incremental Substrate `Tag` chain reconciler on an immutable `ActorTemplate`: polls a Git ref via pure-Go Smart HTTP, optionally enforces fail-closed Prometheus disk/headroom pre-flight checks before starting an actor, optionally skips while CI runners are active (`--skip-when-busy`, Helm: `tagRefresh.coldQueue`), resumes an isolated maintenance actor from the newest ready tag, runs `POST /warm` with a dedicated maintenance `EgressPolicy`, asynchronously suspends (`SuspendActor`) before `CreateTag` (splitting local checkpointing from remote object-store upload), verifies restore via `/healthz`, and safely prunes old tags without touching tags referenced by existing actors.
- **`ate-ci-runner seed-build`** — Pure-Go, Docker-free 3-layer OCI warm seed builder (`google/go-containerregistry`). Runs in Kubernetes across **3 credential-isolated containers** (`checkout` -> secret-free `warm` -> `publish`) so repository warmup code never sees git or registry push credentials.
- **`ate-ci-runner refresh`** — Native gRPC golden-snapshot reconciler: resolves a mutable seed image tag (e.g. `:main`) to its immutable `sha256` digest via `google/go-containerregistry` and performs blue/green `ActorTemplate` rollovers directly over `ate-api-server` (zero `kubectl-ate` binary and zero Kubernetes API RBAC).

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

See:
- [examples/bazel-values.yaml](examples/bazel-values.yaml) — Bazel + NativeLink RBE + HPA + blue/green seed-refresh Helm values.
- [examples/incremental-tags-values.yaml](examples/incremental-tags-values.yaml) — Immutable base runtime image + `tagRefresh` incremental Substrate Tag chain with read-only PR vs. trusted writable RBE Action Cache separation.
- [examples/generated-bazel-values.yaml](examples/generated-bazel-values.yaml) — Generated-manifest Bazel monorepo with KEDA (scale-to-zero + business-hours cron warmup), `ServiceMonitor`, `runners.extraEnv`, Substrate `actorJwt` egress injection, read-only GitHub App checkout, and cloud-agnostic `registryAuthInitContainer` (ECR/GAR/ACR).
- [examples/microvm-values.yaml](examples/microvm-values.yaml) — Agent Substrate `microvm` WorkerPool with `ate.dev/kvm` resource limits and volume-snapshot mode.
- [examples/webhook-values.yaml](examples/webhook-values.yaml) — Neutral HTTP `webhook` provider + credential-isolated Kubernetes `seedBuilder` CronJob.
- [examples/bazel-seed/](examples/bazel-seed/) — Optional external 3-layer warm Bazel seed builder (`docker` + `crane`).
- [examples/prometheus-adapter-rules.yaml](examples/prometheus-adapter-rules.yaml) — Prometheus Adapter external metric rules for WorkerPool HPA (when not using KEDA).
- [docs/multi-repo.md](docs/multi-repo.md) — Runner sizing, autoscaling (HPA & KEDA), and multi-repo / GitHub Org topologies.
- [docs/providers.md](docs/providers.md) — Built-in `github` & `webhook` providers and implementing additional CI/SCM providers.
- [docs/rendered/](docs/rendered/) — Rendered Kubernetes manifests (CI-checked) for direct security review.
- [seed/apko.yaml](seed/apko.yaml) — Reproducible Wolfi glibc Layer 1 seed base image definition.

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
- Tagged releases attach **SLSA Build Provenance**, **SPDX SBOM** (controller image), and **Sigstore `cosign` signatures** (both controller image and OCI Helm chart), verified automatically before release completion. See [SECURITY.md](SECURITY.md).

## License

Apache License 2.0 — see [LICENSE](LICENSE).
