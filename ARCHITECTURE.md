# ate-ci-runner architecture

Single Go binary and Helm chart that run ephemeral sandboxed CI jobs and persistent remote `exec` sessions on Agent Substrate golden snapshots. A trusted control plane warms a repository once on a protected branch, checkpoints memory and `DurableDir` state into verified tags, and forks isolated gVisor or microVM sandboxes per job or session. CI credentials, cluster tokens, and registry secrets stay in the control plane and never enter untrusted sandboxes.

```mermaid
flowchart LR
  CI["CI / Callers (untrusted)"] -- "scaleset / POST /v1/jobs" --> Ctrl["Controller (serve)"]
  Dev["CLI / Agent (untrusted)"] -- "POST /v1/sessions/{id}/exec" --> Rem["Remote server (serve --provider=remote)"]
  subgraph Control ["trusted: holds CI secrets, ate API token, router mTLS cert"]
    Ctrl -- "gRPC Control API" --> API["Agent Substrate API"]
    Rem -- "gRPC Control API" --> API
    Ref["refresh / refresh-tag CronJobs"] -- "gRPC Control API" --> API
    Trig["trigger (127.0.0.1)"] -- "K8s batch/v1" --> Ref
    Ctrl -- "POST /dispatch (mTLS)" --> Rtr["atenet-router"]
    Rem -- "POST /exec, GET /files (mTLS)" --> Rtr
    Ref -- "POST /warm (mTLS)" --> Rtr
  end
  API --> WP["WorkerPool (gVisor / microVM)"]
  Rtr -- "mTLS CONNECT :80" --> Maint["Maintenance actor (trusted branch)"]
  Maint -- "Suspend + verified Tag" --> Tag[("Golden Snapshot Tag")]
  Tag -- "fork" --> Job["Runner actor (untrusted)"]
  Tag -- "fork / resume" --> Sess["Session actor (untrusted)"]
  Rtr -- "mTLS CONNECT :80" --> Job
  Rtr -- "mTLS CONNECT :80" --> Sess
```

| Component | Role | Code | Pin | Untrusted input | Credentials held |
| --- | --- | --- | --- | --- | --- |
| `controller` | Reconciles demand, standby pool, actor spawns, stuck deletions, and worker `pod-deletion-cost` | [`pkg/controller`](pkg/controller) | Go 1.27.3 | Provider job events (`github`, `webhook`) | Provider secret, ate API token, router mTLS cert, K8s pod-patch SA |
| `providers` | Bridges CI triggers (`github` scale sets, `webhook` HTTP API) into `provider.Event` batches | [`pkg/provider`](pkg/provider) | `actions/scaleset` v0.5.0 | GitHub scale-set messages; `POST /v1/jobs` on `:8080` | GitHub App key or PAT; webhook Bearer or HMAC secret |
| `remote` | Manages sticky `exec` and file-read sessions on `:8080` with idle suspend and per-user isolation | [`pkg/remote`](pkg/remote) | `golang-jwt/jwt` v5.3.1 | `exec` payloads, git patches, file paths, caller tokens | ate API token, router mTLS cert, optional OIDC/HMAC/Bearer auth config |
| `agent` | Runs inside every sandbox on `:80`; serves `/healthz`, `/warm`, `/dispatch`, `/exec`, and `/files` | [`pkg/agent`](pkg/agent) | Static binary in seed image | Job code, repo files, `/dispatch` and `/exec` commands | Single-use runner bootstrap (JIT token) only; no cluster or App keys |
| `refresh` | Resolves seed OCI image and `imageVolumes` tags to digests and rolls blue/green `ActorTemplate` objects | [`pkg/refresh`](pkg/refresh) | `go-containerregistry` v0.22.1 | OCI registry manifests | Registry pull secret, `ate-client` API token |
| `tagrefresh` | Warms protected-branch deltas in a maintenance actor, verifies restore, promotes tags, and prunes old tags | [`pkg/tagrefresh`](pkg/tagrefresh) | Substrate v1.0.1+ | Protected branch code only; optional PromQL pre-flight | `ate-client` API token, router mTLS cert, optional read-only git secret |
| `seedbuild` | Builds 3-layer warm seed OCI images without Docker across isolated `checkout`, `warm`, and `publish` phases | [`pkg/seedbuild`](pkg/seedbuild) | `go-containerregistry` v0.22.1 | Protected branch warmup hooks (in zero-secret `warm` phase) | Isolated per container: git secret (`checkout`), registry push secret (`publish`) |
| `trigger` | Loopback-only HTTP server (`127.0.0.1`) that launches fixed refresh CronJobs via `kubectl port-forward` | [`pkg/trigger`](pkg/trigger) | Same binary | None (empty POST to fixed paths) | K8s SA (`get` on named CronJobs, `create` on `batch/jobs`) |
| `substrate` & `k8s` | Typed gRPC client for `ateapi.Control`, mTLS router client, per-actor `EgressPolicy`, and pod leases | [`pkg/substrate`](pkg/substrate), [`pkg/k8s`](pkg/k8s) | gRPC 1.86.0 / Protobuf 1.36.12 | None | ate API token, router SPIFFE mTLS cert, K8s SA token |
| `doctor` | Read-only pre-flight check of credentials, egress config, and Substrate connectivity (Helm test hook) | [`pkg/doctor`](pkg/doctor) | Same binary | None | Reads configured secrets and Substrate API |
| `charts/ate-ci-runner` | Helm chart for controller, optional remote and trigger pods, `WorkerPool`, HPA/KEDA, CronJobs, and `NetworkPolicy` | [`charts/ate-ci-runner`](charts/ate-ci-runner) | [Chart.yaml](charts/ate-ci-runner/Chart.yaml) | None (manifests) | References existing Secrets; creates least-privilege SAs |

## Controller and CI providers

`ate-ci-runner serve` pairs one provider (`github` or `webhook`) with the reconciliation loop in [`pkg/controller`](pkg/controller). The controller exposes Prometheus metrics and health probes on `:9090` (configurable via `metrics.port`) and keeps provider APIs on `:8080`.

- **Demand reconciliation:** `github` reports level-triggered `AssignedJobs` from GitHub Actions Runner Scale Sets (`github.com/actions/scaleset`). `webhook` accepts authenticated `POST /v1/jobs` requests (Bearer token or v1 HMAC-SHA256 with timestamp and `X-Delivery-Id` replay checks) and emits edge-triggered `SpawnRequests`.
- **Standby pool and capacity:** The controller maintains `runners.min` pre-forked idle runners (default `0`) up to `runners.max` (default `4`, `runners.perWorker: 2`), with at most 4 concurrent spawns in flight. When maintenance or session actors run on the same pool, the controller lowers its effective runner cap and evicts idle standbys so refreshes do not starve.
- **Spawn and dispatch:** For each runner, the controller selects the newest `COMPLETED` tag matching the configured prefix (or the active `ActorTemplate` when `tagRefresh` is off), creates an actor with its per-actor `EgressPolicy`, waits for `GET /healthz`, and sends `POST /dispatch` over mTLS through `atenet-router`.
- **Cleanup and pod protection:** Each 15-second sweep lists actors in Substrate, retries up to 8 concurrent `DeleteActor` calls for actors stuck in `DELETING` (tracking age across restarts in `DeletionTracker`), and patches `pod-deletion-cost` on busy `WorkerPool` pods so HPA or KEDA scale-downs evict idle workers first. `DeleteOnShutdown` defaults to `false` so controller upgrades do not abort running jobs.

**Why.** Keeping provider triggers separate from Substrate lifecycle management lets one controller serve GitHub Actions, neutral webhooks, and custom CI integrations without duplicating standby pools, deletion retries, or egress isolation.

## In-sandbox agent and taint guard

[`pkg/agent`](pkg/agent) runs as the entrypoint on `:80` inside every actor. It enforces a one-way taint boundary so untrusted code can never feed back into a golden snapshot.

```mermaid
stateDiagram-v2
  [*] --> Ready: startup / restore (GET /healthz)
  Ready --> Warming: POST /warm (maintenance only)
  Warming --> Ready: warm complete (SuspendActor + CreateTag)
  Ready --> Dispatched: POST /dispatch (locks /warm -> 409)
  Dispatched --> [*]: runner process exits
  Ready --> SessionIdle: POST /exec (locks /warm, /dispatch -> 409)
  SessionIdle --> SessionBusy: POST /exec or GET /files
  SessionBusy --> SessionIdle: command or file read ends
  SessionIdle --> [*]: idle delete or DELETE /v1/sessions/{id}
```

- **Operator-owned warm command:** `POST /warm` runs only the `--warm-cmd` (or `--warmup-cmd`) baked into the `ActorTemplate` and rejects reserved environment keys. Callers cannot supply an arbitrary warm command over HTTP.
- **One-way taint lock:** The first `POST /dispatch` permanently returns `409 Conflict` for any later `/warm`. The first `POST /exec` permanently locks out both `/warm` and `/dispatch`.
- **Serialized workspace reads:** `GET /files` and `GET /files/list` return `409` while a command, runner, or warm hook runs, and block new commands until the read finishes.

**Why.** Enforcing the taint lock inside the agent and checking `runner_started: false` and `exec_used: false` during tag verification guarantees that no job or remote session can pollute a shared snapshot tag.

## Remote execution sessions

[`pkg/remote`](pkg/remote) runs either as the sole provider (`provider.type: remote`) or as a separate pod alongside a CI controller (`remote.enabled: true`). The separate pod mounts `remote.existingSecret` and never mounts CI provider secrets such as the GitHub App key.

- **Client flow:** `ate-ci-runner exec` computes the local git delta from the worktree, uploads it to `POST /v1/sessions/{id}/exec`, and streams logs until exit. `ate-ci-runner pull` reads artifacts back through `GET /v1/sessions/{id}/files` and `/files/list`.
- **Session lifecycle:** Each session moves through `creating`, `running`, `executing`, `suspending`, and `suspended`. Idle sessions suspend after `idleSuspend` (default `3m`) to free their worker slot, resume on the next command, and delete after `idleDelete`. Sessions never create tags.
- **Authentication modes:** Defaults to fail-closed webhook auth (Bearer or v1 HMAC). Optional per-user isolation accepts either a verified OIDC JWT (`oidcIssuer`, `oidcAudience`, cached JWKS) or a trusted-proxy `identityHeader` (with optional `groupsHeader`), restricting each caller to its own sessions unless listed as an admin. Loopback-only `allowUnauthenticated` binds `127.0.0.1`, exposes no Service port, and rejects browser `Origin` headers.

**Why.** Forking developer and coding-agent `exec` sessions from the same verified CI tag gives warm build caches and daemons immediately while keeping session actors isolated from CI credentials and snapshot writes.

## Golden snapshot and tag refresh pipeline

Three CronJob subcommands keep snapshots current without running Docker inside the cluster.

```mermaid
flowchart LR
  Repo["Protected branch (main)"] --> SB["seed-build (checkout -> warm -> publish)"]
  SB -- "3-layer OCI image" --> Reg["OCI Registry"]
  Reg -- "resolve digest" --> Ref["refresh CronJob"]
  Ref -- "blue/green ActorTemplate" --> Tpl["Immutable ActorTemplate"]
  Tpl --> TR["refresh-tag CronJob"]
  TR -- "POST /warm + SuspendActor" --> Stage["Staging Tag"]
  Stage -- "restore + GET /healthz check" --> Ver["Verify Actor"]
  Ver -- "ok=true, untainted" --> Pub["Public Tag (keepTags)"]
```

- **Three-phase seed build (`seed-build`):** Splits OCI image creation into three containers. `checkout` mounts only the git secret and strips credentials from `.git/config`. `warm` mounts zero secrets and runs repository warmup hooks. `publish` mounts only registry push credentials, checks that `.git/config` holds no secrets, and appends OCI layers via `go-containerregistry`.
- **Blue/green template rollover (`refresh`):** Resolves the seed image and any read-only `imageVolumes` tags to immutable SHA-256 digests and creates a new `ActorTemplate` over the Substrate gRPC API. Old templates stay until active actors drain (and, with `tagRefresh`, until a new tag completes).
- **Incremental tag chain (`refresh-tag`):** Short-circuits in under a second when the newest ready tag already matches the target git revision and worker sandbox runtime. Optional PromQL pre-flight checks and the `coldQueue` busy gate defer refreshes under disk, I/O, or worker pressure unless the tag is stale (`maxTagAge`) or runtime-drifted.
- **Staged promotion and rebase:** `refresh-tag` suspends the maintenance actor asynchronously (`DURABILITY_MODE_ASYNCHRONOUS`), creates a staging tag whose name never matches `--tag-prefix`, spawns a temporary verify actor to confirm `GET /healthz` (`ok=true`, `runner_started=false`), and only then promotes the public tag. Pruning deletes tags beyond `keepTags` (default `2`) while skipping any tag referenced by a live actor. Periodic clean rebases reset the chain on `rebaseSchedule`, `maxChainDepth` (default `24`), or `maxBaseAge` (default `24h`).
- **On-demand trigger (`trigger`):** Optional loopback-only server (`127.0.0.1`) serving `POST /trigger/tag-refresh` and `POST /trigger/seed-refresh`. When `trigger.standalone` is enabled, it runs in its own pod so the main controller holds zero `batch/jobs: create` permissions.

**Why.** Separating immutable base templates (`refresh`) from fast incremental `Tag` chains (`refresh-tag`) avoids rebuilding multi-gigabyte toolchains on every commit, while staged restore verification prevents broken snapshots from reaching CI runners.

## Packaging and verification

The release workflow ([`.github/workflows/release.yml`](.github/workflows/release.yml)) builds the multi-arch distroless binary image with `ko`, packages [`charts/ate-ci-runner`](charts/ate-ci-runner) as an OCI Helm chart, signs both with keyless Cosign, and attaches SLSA build provenance attestations. Rendered manifests under [`docs/rendered/`](docs/rendered/) are checked in CI, and [`SECURITY.md`](SECURITY.md) details verification commands, RBAC scope, and privilege boundaries.

## Reference

- [README.md](README.md): quickstart, stack warmup examples, and trust-boundary summary
- [SECURITY.md](SECURITY.md): threat boundaries, HMAC signing, RBAC, and artifact verification
- [docs/cli.md](docs/cli.md): CLI flags, volumes, egress presets, and on-demand trigger
- [docs/providers.md](docs/providers.md): webhook API, remote sessions, and custom providers
- [docs/performance.md](docs/performance.md): measured restore latency and Prometheus queries
- [docs/multi-repo.md](docs/multi-repo.md): sizing and multi-organization topologies
