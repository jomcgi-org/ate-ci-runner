# Security & Trust Boundaries

`ate-ci-runner` is designed for running untrusted CI workloads (such as pull requests) inside strong per-job sandboxes with minimal cluster privileges and verifiable supply-chain provenance.

## Trust boundary architecture

```
┌───────────────────────────────────────────────────────────────────────┐
│  Controller Pod (ate-system)                                          │
│  - Holds long-lived CI credentials (GitHub App key or webhook secret) │
│  - Zero Kubernetes API RBAC by default (see Privilege inventory)      │
│  - Talks only to: CI API, ate-api-server (gRPC), atenet-router (mTLS) │
└───────────────────────────────┬───────────────────────────────────────┘
                                │ Single-use Bootstrap (e.g. JIT token)
                                │ over mTLS atenet-router (/dispatch)
                                ▼
┌───────────────────────────────────────────────────────────────────────┐
│  Ephemeral Runner Actor (gVisor Systrap sandbox, 1 job = 1 actor)     │
│  - Restored from immutable golden snapshot (sub-second to ~20s)       │
│  - Never sees GitHub App key or cluster API credentials               │
│  - Worker pod: automountServiceAccountToken: false                    │
│  - Default-deny per-actor Substrate EgressPolicy (explicit allowlist) │
│  - Deleted immediately on job completion or process exit              │
└───────────────────────────────────────────────────────────────────────┘
```

## Incremental snapshot tag isolation (`tagRefresh`)

When `tagRefresh.enabled=true` maintains incremental Substrate `Tag` snapshots on an immutable `ActorTemplate`:

1. **Operator-controlled warm hook** — `POST /warm` executes only the `--warm-cmd` configured at `ActorTemplate` creation time (never arbitrary commands from HTTP callers) and validates `revision` and non-reserved `env` keys.
2. **One-way taint guard** — once `POST /dispatch` starts a CI runner or `POST /exec` receives a remote command inside an actor, `POST /warm` permanently returns `409 Conflict`, and restore verification (`GET /healthz`) rejects any tag reporting `runner_started: true` or `exec_used: true` (deleting the broken tag before promotion).
3. **Separate maintenance egress** — Use `tagRefresh.egress` and `tagRefresh.extraEnv` for trusted warmups. Use `egress` and `runners.extraEnv` for PR runners. Allow access to writable caches only in the maintenance egress policy.
4. **Never tag failures; never prune active tags** — warm failures delete the maintenance actor immediately without calling `SuspendActor` or `CreateTag`, and tag pruning lists all live actors first so no tag referenced by an actor is deleted.

## Seed builder credential isolation (3-container CronJob)

Warmup hooks can execute repository code. The Kubernetes `seedBuilder` CronJob isolates credentials across three containers.

1. **`initContainer: checkout`** — mounts `gitTokenSecret` **only** (never registry push credentials). Passes git auth via `GIT_CONFIG_*` environment variables (never argv), rewrites a minimal credential-free `.git/config`, and executes no repo code.
2. **`initContainer: warm`** — mounts **zero Secrets**. Runs `preLayer2Cmd`, `warmCmd`, and `preLayer3Cmd` safely against `/work`. Even compromised repo code cannot read git tokens or registry push credentials.
3. **`container: publish`** — distroless `ate-ci-runner` image mounting `registryPushSecret` **only** and executing **zero repo code**. Verifies `.git/config` is credential-free before appending OCI layers.

Operators should still point `seedBuilder` only at protected, trusted branches (e.g. `main`) and use narrowly scoped registry push credentials.

## Webhook provider authentication & TLS

When using `provider.type: webhook`:

- **Terminate TLS** at an Ingress / Gateway / service mesh in front of the `ClusterIP` Service, and restrict `networkPolicy.webhookIngress` to trusted caller namespaces/pods.
- **v1 HMAC-SHA256 signing** (recommended over static Bearer tokens) binds every request to its method, canonical path, timestamp (±5 min window), unique `X-Delivery-Id` (replay-checked), and SHA-256 body digest:
  ```text
  canonical = "v1\n" + METHOD + "\n" + PATH + "\n" + X-Timestamp + "\n" + X-Delivery-Id + "\n" + sha256_hex(body)
  X-Signature-256: sha256=<hex(HMAC-SHA256(secret, canonical))>
  ```

## Remote provider

With `provider.type: remote`, a client runs any command in a sandbox. The sandbox, its default-deny `EgressPolicy`, and the credential-free snapshot stay the boundary:

- **Authentication** is the one of the webhook provider (Bearer or v1 HMAC) and fails closed without a Secret. `ate-ci-runner exec` uses the Bearer token, so terminate TLS in front of the API unless the network is trusted. Each client with the token can use, read, and delete every session.
- **`allowUnauthenticated: true`** makes network access the only control. A network policy of this chart then opens the port only for the clients in `networkPolicy.remoteIngress`. Set `host: 127.0.0.1` to allow only `kubectl port-forward`.
- **Browsers** get `403` for each request with an `Origin` or a cross-site `Sec-Fetch-Site` header, so a web page cannot use a port-forward.
- **Egress**: use the read-only policy of pull request runners. Do not add writable caches or credentials for one client, because `egress` applies to all sessions.
- **Isolation**: sessions fork from the snapshots of CI, but they never become a snapshot, and CI jobs never run in them. Commands of one session share a sandbox.
- **Uploads** are size-limited. The agent writes only below the workspace, never through a symlink, and never into `.git`.

## Privilege inventory

- **Controller (`ate-ci-runner serve`)**, **Refresher (`ate-ci-runner refresh`)**, **Tag Refresher (`ate-ci-runner refresh-tag`)**, and **Seed Builder (`ate-ci-runner seed-build`)**:
  - `runAsNonRoot: true`, `UID/GID 65532`, `readOnlyRootFilesystem: true`, `capabilities.drop: [ALL]`, `seccompProfile: RuntimeDefault`.
  - `automountServiceAccountToken: false` — requires **no Kubernetes `Role` or `ClusterRole`** by default.
  - `workerPool.protectBusyPods: true` grants the controller `pods: get, list, patch` in `workerPool.namespace`.
  - `trigger.enabled: true` grants the controller `get` on the configured refresh CronJobs and `jobs: get, list, create` in the release namespace. RBAC cannot restrict what a created Job runs, so a compromised controller could then run a pod as any ServiceAccount in that namespace. The controller only copies the CronJob's `jobTemplate`.
  - The trigger endpoint has no authentication of its own: it binds a loopback IP only (enforced at startup), no `Service` or network policy exposes it, it takes no parameters, and it rejects cross-origin browser requests. Anyone with `pods/portforward` on the controller pod can use it.
  - `serve` and `refresh` authenticate to `ate-api-server` via projected `serviceAccountToken` (`audience: api.ate-system.svc`) and rotating `clusterTrustBundle` (`servicedns.podcert.ate.dev/identity`). `serve` additionally presents a rotating `podCertificate` (`podidentity.podcert.ate.dev/identity`) to `atenet-router`.
- **Hook pods (`ate-ci-runner doctor`, `ate-ci-runner cleanup-scaleset`; optional)**:
  - Off by default, with the same pod hardening as the controller. They run as the controller's ServiceAccount, and the controller's network policy applies to them.
  - `doctor.testHook.enabled: true` mounts the provider Secret and the controller's Substrate identities during `helm test`. The checks are read-only and do not print credentials.
  - `provider.github.deleteScaleSetOnUninstall: true` mounts the provider Secret only and deletes the release's scale set on `helm uninstall`.
- **Worker pods (`WorkerPool`, optional)**:
  - `automountServiceAccountToken: false`.
  - Optional standard `NetworkPolicy` or `CiliumNetworkPolicy` restricts ingress to `atenet-router:8443` and egress to DNS + `atenet-egress:443,8443`.

## Verifying published artifacts

Every tagged `vX.Y.Z` release builds, signs, and attests from GitHub Actions:
- **Multi-arch controller OCI image**: Sigstore `cosign` signature + **SLSA Build Provenance** + **SPDX SBOM** OCI referrers.
- **Digest-pinned OCI Helm chart**: Sigstore `cosign` signature + **SLSA Build Provenance** OCI referrer.
- **Multi-arch seed base image (`ate-ci-runner-base`)**: Sigstore `cosign` signature + **SLSA Build Provenance** + **SPDX SBOM** OCI referrers. The Ubuntu base image is pinned by digest and the runner archives by SHA-256. Ubuntu packages come from the current archive at build time; the SBOM lists the versions of the `linux/amd64` image.

```bash
# Verify SLSA provenance and SPDX SBOM on the controller image
gh attestation verify oci://ghcr.io/jomcgi-org/ate-ci-runner@sha256:<digest> \
  --owner jomcgi-org

gh attestation verify oci://ghcr.io/jomcgi-org/ate-ci-runner@sha256:<digest> \
  --owner jomcgi-org \
  --predicate-type https://spdx.dev/Document

# Verify SLSA provenance on the OCI Helm chart
gh attestation verify oci://ghcr.io/jomcgi-org/charts/ate-ci-runner@sha256:<digest> \
  --owner jomcgi-org

# Verify the seed base image (add --predicate-type https://spdx.dev/Document for the SBOM)
gh attestation verify oci://ghcr.io/jomcgi-org/ate-ci-runner-base@sha256:<digest> \
  --owner jomcgi-org

# Verify Sigstore keyless signature via cosign
cosign verify \
  --certificate-identity-regexp='https://github.com/jomcgi-org/ate-ci-runner/.github/workflows/release.yml@refs/tags/v.*' \
  --certificate-oidc-issuer='https://token.actions.githubusercontent.com' \
  ghcr.io/jomcgi-org/ate-ci-runner@sha256:<digest>
```

## Reporting vulnerabilities

Please report security issues privately via GitHub Security Advisories on `jomcgi-org/ate-ci-runner`.
