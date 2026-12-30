# Security and trust boundaries

## Trust and taint boundaries

```mermaid
flowchart LR
  ctrl["Controller<br/>(holds CI credentials)"] -->|"dispatches one job"| job
  ctrl -->|"sends remote commands"| session
  subgraph untrusted["Untrusted actors"]
    job["Runner actor"]
    session["Session actor"]
  end
  refresh["refresh-tag"] -->|"warms, then suspends"| maint["Maintenance actor"]
  maint -->|"supplies snapshot for"| staging["Staging tag"]
  staging -->|"restores into"| verify["Temporary actor"]
  verify -->|"passes /healthz to promote"| public["Public tag"]
  public -->|"restores into"| untrusted
```

- **Lifetime:** the controller deletes a runner actor when its job completes or its process exits. [Remote sessions](#remote-provider) live longer.
- **Credentials:** a runner actor receives a single-use bootstrap, such as a GitHub JIT token. It never receives the GitHub App key or cluster API credentials.
- **Egress:** each actor has its own Substrate `EgressPolicy`, which denies every destination outside its allowlist.

## Snapshot tag isolation

Point `tagRefresh` at a protected branch.

1. **Operator-controlled warm hook:** `POST /warm` runs only the `--warm-cmd` set when the `ActorTemplate` was created, or `--warmup-cmd` if none is set. It validates `revision` and rejects reserved `env` keys. HTTP callers cannot supply a command.
2. **One-way taint guard:** after `POST /dispatch` starts a runner or `POST /exec` receives a command, `POST /warm` returns `409` until the actor ends. Restore verification rejects a staging tag whose actor reports `runner_started: true` or `exec_used: true`. `tagRefresh.skipVerify: true` skips this check.
3. **Separate maintenance egress:** `tagRefresh.egress` and `tagRefresh.extraEnv` apply to warmup actors, while `egress` and `runners.extraEnv` apply to runners. Share a writable cache across both on trusted repos, or restrict untrusted PRs to read-only cache access and keep writes in `tagRefresh.egress`.
4. **No tags from failures:** if a warmup fails, the maintenance actor is deleted without a `SuspendActor` or `CreateTag` call.
5. **No pruning of active tags:** pruning lists all actors first and keeps every tag that an actor references.

## Seed builder credential isolation

Warmup hooks can execute repository code, so the `seedBuilder` CronJob splits checkout, warmup, and publish into separate containers with isolated credentials.

| Phase | Secrets mounted | Runs repo code? | Role |
|---|---|---|---|
| `checkout` (init) | `gitTokenSecret` or `gitAppSecret` only | No | Clones the ref. Passes Git auth in `GIT_CONFIG_*` variables, never argv, and writes a minimal `.git/config` without credentials. |
| `warm` (init) | None | Yes | Runs `preLayer2Cmd`, `warmCmd` and `preLayer3Cmd` in `/work`. |
| `publish` | `registryPushSecret` only | No | Checks that `.git/config` holds no credentials, then appends and pushes the OCI layers. |

An optional `registryAuthInitContainer` replaces `registryPushSecret`. It runs after `warm` and writes short-lived registry credentials for `publish`.

Point `seedBuilder` only at protected branches such as `main`, and use narrowly scoped push credentials.

## Webhook provider authentication & TLS

With `provider.type: webhook`:

- **TLS:** terminate it at an Ingress, Gateway or service mesh in front of the `ClusterIP` Service. Restrict `networkPolicy.webhookIngress` to trusted caller namespaces and pods.
- **Signing:** prefer v1 HMAC-SHA256 over static Bearer tokens. A signature covers the method, canonical path, timestamp (±5 minute window), unique `X-Delivery-Id` (replay-checked) and SHA-256 body digest:

  ```text
  canonical = "v1\n" + METHOD + "\n" + PATH + "\n" + X-Timestamp + "\n" + X-Delivery-Id + "\n" + sha256_hex(body)
  X-Signature-256: sha256=<hex(HMAC-SHA256(secret, canonical))>
  ```

## Remote provider

With `provider.type: remote`, a client can run any command in a sandbox. The sandbox, its `EgressPolicy` and the credential-free snapshot form the boundary.

- **Authentication:** uses the webhook provider's authentication (Bearer or v1 HMAC) and fails closed without a Secret. `ate-ci-runner exec` sends the Bearer token, so terminate TLS in front of the API unless you trust the network. Each client with the token can use, read and delete every session.
- **`allowUnauthenticated: true`:** network access becomes the only control. With `networkPolicy.mode` set, the chart opens the port only to clients in `networkPolicy.remoteIngress`. Set `host: 127.0.0.1` to allow only `kubectl port-forward`.
- **Browsers:** a request with an `Origin` header or a cross-site `Sec-Fetch-Site` header gets `403`, so a web page cannot use a port-forward.
- **Egress:** `egress` applies to every session in the release, so avoid adding single-user credentials or broader cache write access than all session callers should share.
- **Isolation:** sessions never become snapshots, and CI jobs never run inside them. Commands in the same session share a sandbox.
- **Uploads:** they are size-limited. The agent writes only below the workspace, never through a symlink, and never into `.git`.

## Privilege inventory

### Controller, `refresh`, `refresh-tag` and `seed-build`

- **Pod hardening:** `runAsNonRoot: true`, UID/GID `65532`, `readOnlyRootFilesystem: true`, `capabilities.drop: [ALL]`, `seccompProfile: RuntimeDefault`.
- **Network peers:** the controller connects to the CI API, `ate-api-server` (gRPC) and `atenet-router` (mTLS). The two options below add the Kubernetes API.
- **Kubernetes API:** `automountServiceAccountToken: false`, and no `Role` or `ClusterRole` by default.
- **`workerPool.protectBusyPods: true`:** grants the controller `pods: get, list, patch` in `workerPool.namespace`.
- **`trigger.enabled: true`:** grants the controller `get` on the configured refresh CronJobs and `jobs: get, list, create` in the release namespace. RBAC cannot restrict what a created Job runs. A compromised controller could then run a pod as any ServiceAccount in that namespace.
- **Trigger endpoint:** unauthenticated, binds loopback only (enforced at startup), takes no parameters, and rejects cross-origin browser requests. Anyone with `pods/portforward` on the controller pod can call it.
- **Substrate identity:** `serve`, `refresh` and `refresh-tag` authenticate to `ate-api-server` with a projected `serviceAccountToken` (`audience: api.ate-system.svc`) and a rotating `clusterTrustBundle` (`servicedns.podcert.ate.dev/identity`). `serve` and `refresh-tag` also present a rotating `podCertificate` (`podidentity.podcert.ate.dev/identity`) to `atenet-router`.

### Hook pods (optional)

`doctor` and `cleanup-scaleset` are off by default. They use the controller's ServiceAccount, pod hardening and network policy.

- **`doctor.testHook.enabled: true`:** mounts the provider Secret and the controller's Substrate identities during `helm test`. The checks are read-only and do not print credentials.
- **`provider.github.deleteScaleSetOnUninstall: true`:** mounts only the provider Secret and deletes the release's scale set on `helm uninstall`.

### Worker pods (optional `WorkerPool`)

- `automountServiceAccountToken: false`.
- An optional `NetworkPolicy` or `CiliumNetworkPolicy` restricts ingress to `atenet-router:8443`, and egress to DNS and `atenet-egress:443,8443`.

## Verifying published artifacts

GitHub Actions builds, signs, attests and verifies every tagged `vX.Y.Z` release before it publishes the GitHub Release.

| Artifact | `cosign` signature | SLSA build provenance | SPDX SBOM |
|---|---|---|---|
| Controller image (multi-arch) | Yes | Yes | Yes |
| Helm chart, with the controller image pinned by digest | Yes | Yes | No |
| Seed base image `ate-ci-runner-base` (multi-arch) | Yes | Yes | Yes |

- **Controller image:** `ko` builds it with `CGO_ENABLED=0` and `-trimpath` on a distroless static base pinned by digest. The module does not depend on `k8s.io/client-go`.
- **Seed base image:** the Ubuntu base is pinned by digest and the runner archives by SHA-256. Ubuntu packages come from the current archive at build time; the SBOM lists package versions for the `linux/amd64` image.

```bash
# SLSA provenance, then SPDX SBOM
gh attestation verify oci://ghcr.io/jomcgi-org/ate-ci-runner@sha256:<digest> \
  --owner jomcgi-org

gh attestation verify oci://ghcr.io/jomcgi-org/ate-ci-runner@sha256:<digest> \
  --owner jomcgi-org \
  --predicate-type https://spdx.dev/Document

# Sigstore keyless signature
cosign verify \
  --certificate-identity-regexp='https://github.com/jomcgi-org/ate-ci-runner/.github/workflows/release.yml@refs/tags/v.*' \
  --certificate-oidc-issuer='https://token.actions.githubusercontent.com' \
  ghcr.io/jomcgi-org/ate-ci-runner@sha256:<digest>
```

The same commands verify `ghcr.io/jomcgi-org/charts/ate-ci-runner` (no SBOM) and `ghcr.io/jomcgi-org/ate-ci-runner-base`.

## Reporting vulnerabilities

Report security issues privately through GitHub Security Advisories on `jomcgi-org/ate-ci-runner`.
