# ate-ci-runner

Ephemeral, gVisor-sandboxed CI runners powered by **Agent Substrate** (`ate.dev`) golden snapshots.

Instead of cold-booting a Kubernetes Pod (and a cold JVM/toolchain/cache) per CI job, `ate-ci-runner` restores a pre-warmed **Agent Substrate** golden memory snapshot in ~500ms, attaches a default-deny per-actor `EgressPolicy`, runs exactly one CI job, and deletes the actor when the job finishes.

Works on **vanilla Agent Substrate** (`v1.0.1+` Systrap gVisor with `GOLDEN_SNAPSHOT_MODE_ENABLED`) — no custom runtime fork required.

## Architecture

```
  CI Queue (GitHub Actions scaleset, GitLab, Buildkite, ...)
             │
             ▼
  ┌─────────────────────────┐    gRPC + mTLS router    ┌──────────────────────────────┐
  │   ate-ci-runner serve   │ ───────────────────────► │  Agent Substrate (ate-system)│
  │  (zero K8s API RBAC)    │                          │  - Golden Snapshot Template  │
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

## Single binary, three subcommands

One static distroless Go binary covers the full lifecycle:

- **`ate-ci-runner serve`** — Pluggable CI runner controller (`pkg/provider.Provider`) bridging CI job demand to Agent Substrate actors + Prometheus HPA metrics. Ships with **GitHub Actions Runner Scale Sets** (`github.com/actions/scaleset`) built in; see [docs/providers.md](docs/providers.md) to add GitLab, Buildkite, or Forgejo.
- **`ate-ci-runner agent`** — In-sandbox actor entrypoint that runs an optional warmup command before snapshot capture, configures Substrate's egress-mitm CA trust bundle, serves `GET /healthz`, `POST /dispatch` (and `/run-jit` for GitHub Actions compatibility), and exits when the single-use runner finishes.
- **`ate-ci-runner refresh`** — Resolves a mutable seed image tag (e.g. `:main`) to its immutable `sha256` digest and performs blue/green golden-snapshot `ActorTemplate` rollovers while keeping one warm template live.

## Quickstart (Helm)

1. Install vanilla [Agent Substrate](https://ate.dev) (`ate-system`) with golden snapshots enabled.
2. Create a Secret in `ate-system` with your GitHub App credentials (`client-id`, `installation-id`, `private-key`) or PAT (`token`).
3. Install the signed, digest-pinned OCI Helm chart:

```bash
helm upgrade --install ate-ci-runner \
  oci://ghcr.io/jomcgi-org/charts/ate-ci-runner \
  --namespace ate-system \
  --set provider.existingSecret=github-app-runner-secret \
  --set provider.github.registrationUrl=https://github.com/my-org/my-repo \
  --set provider.github.scaleSetName=ate-ci-runner
```

See:
- [examples/bazel-values.yaml](examples/bazel-values.yaml) — Complete Bazel + NativeLink RBE + HPA + blue/green seed-refresh Helm values.
- [examples/bazel-seed/](examples/bazel-seed/) — Copy-pasteable 3-layer warm Bazel seed builder (`docker` + `crane`).
- [examples/prometheus-adapter-rules.yaml](examples/prometheus-adapter-rules.yaml) — Prometheus Adapter external metric rules for WorkerPool HPA.
- [docs/multi-repo.md](docs/multi-repo.md) — 3-tier actor/pool/HPA sizing guide and multi-repo / GitHub Org topologies.
- [docs/providers.md](docs/providers.md) — Implementing additional CI/SCM providers (GitLab, Buildkite, Forgejo).
- [docs/rendered/](docs/rendered/) — Rendered Kubernetes manifests (CI-checked) for direct security review.
- [seed/apko.yaml](seed/apko.yaml) — Reproducible Wolfi glibc Layer 1 seed base image definition.

## Supply chain transparency

- Built with **`ko`** onto distroless static images (`CGO_ENABLED=0`, `-trimpath`) and **`apko`** Wolfi lockfiles for reproducible seed bases.
- Minimal `go.mod` — zero `k8s.io/client-go` dependency and zero Kubernetes API RBAC on the controller pod.
- Every release attaches **SLSA Build Provenance**, **SPDX SBOMs**, and **Sigstore `cosign` signatures** to both the OCI image and the OCI Helm chart. See [SECURITY.md](SECURITY.md) for verification commands.

## License

Apache License 2.0 — see [LICENSE](LICENSE).
