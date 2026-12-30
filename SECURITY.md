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

1. **Operator-controlled warm hook:** `POST /warm` runs only the `--warm-cmd` set when the `ActorTemplate` was created, or `--warmup-cmd` if none is set. It validates `revision` and rejects reserved `env` keys. HTTP callers cannot supply a command. With `seedRefresh.warmGitSync: true`, a command that runs a repository script gets its code from the `revision` and `REPO_URL` of the caller, which is `refresh-tag`.
2. **One-way taint guard:** after `POST /dispatch` starts a runner or `POST /exec` receives a command, `POST /warm` returns `409` until the actor ends. Restore verification rejects a staging tag whose actor reports `runner_started: true` or `exec_used: true`. `tagRefresh.skipVerify: true` skips this check.
3. **Separate maintenance egress:** `tagRefresh.egress` and `tagRefresh.extraEnv` apply only to warmup actors, never to runners. By default, warmup actors also get `egress`; `tagRefresh.egress.inherit: false` stops that. Share a writable cache across both on trusted repos, or restrict untrusted PRs to read-only cache access and keep writes in `tagRefresh.egress`.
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

With `remote.enabled: true` or `provider.type: remote`, a client can run any command in a sandbox. The sandbox, its `EgressPolicy` and the credential-free snapshot form the boundary. The settings below have the same names in `remote` and `provider.remote`.

- **Separate pod:** with `remote.enabled`, the API runs in its own pod, which mounts `remote.existingSecret` but never `provider.existingSecret`. The GitHub App key stays in the CI controller. Both pods use the same ServiceAccount, so they have the same Substrate and Kubernetes API access.
- **Authentication:** by default, uses the webhook provider's authentication (Bearer or v1 HMAC) and fails closed without a Secret. `ate-ci-runner exec` sends the Bearer token, so terminate TLS in front of the API unless you trust the network. Each client with the shared token can use, read and delete every session. To separate users, turn on [authentication per user](#authentication-per-user).
- **`allowUnauthenticated: true`:** network access becomes the only control. With `networkPolicy.mode` set, the chart opens the port only to clients in `networkPolicy.remoteIngress`. Set `host: 127.0.0.1` to allow only `kubectl port-forward`, and `statefulSet: true` to give the pod a fixed name for `resourceNames` in that RBAC rule.
- **Browsers:** a request with an `Origin` header or a cross-site `Sec-Fetch-Site` header gets `403`, so a web page cannot use a port-forward.
- **Egress:** `egress` applies to every session in the release, so avoid adding single-user credentials or broader cache write access than all session callers should share.
- **Isolation:** sessions never become snapshots, and CI jobs never run inside them. Commands in the same session share a sandbox.
- **Uploads:** they are size-limited. The agent writes only below the workspace, never through a symlink, and never into `.git`.
- **Downloads:** the agent reads only regular files in the workspace and in `seedRefresh.allowFileRoots`. It opens these directories first, follows symlinks only inside them and between them, and refuses `.git` and every other target. A directory that a command replaces with a symlink is refused too. The allowlist prevents accidents; it does not limit the caller, whose commands can read the whole sandbox. The CLI does not trust the sandbox: it refuses files outside the requested path, absolute paths, `..`, `.git`, links and local symlinks in what it receives, and limits the number and the size of the files in an archive. Treat the content of a file as output of untrusted code.

### Authentication per user

`remote.auth` or `provider.remote.auth` gives each user separate sessions. Set `identityHeader` or `oidc`, not both.

| | `identityHeader` | `oidc` |
|---|---|---|
| Who verifies the user | A proxy in front of the API | The controller, from a JWT Bearer token |
| Credentials | The proxy sends the Bearer token or v1 HMAC of `existingSecret` | The signing keys of the issuer |
| Refused with `401` | A missing, repeated, blank or malformed header; more than 256 bytes | A wrong `iss`, `aud`, `exp`, `nbf` or signature; no `exp`; an HMAC or `none` algorithm |

- **Trusted header:** whoever has the proxy's credentials can act as any user, so give them only to the proxy. The proxy must remove `identityHeader` and `groupsHeader` from client requests. An HMAC signature does not cover these headers or the query, which holds the path of a download, so use TLS between the proxy and the API.
- **Trusted header with `allowUnauthenticated: true`:** network access is the only proof that a request comes from the proxy. Limit `networkPolicy.remoteIngress` to the proxy pods.
- **OIDC keys:** the controller caches them for 15 minutes, so a withdrawn key can stay valid that long. An unknown key ID causes at most one fetch every 30 seconds. If the keys expire while the issuer is down, requests get `503`.
- **OIDC audience:** use an audience of its own for this API. Otherwise, a token that another service receives also works here.
- **OIDC user claim:** the default is `sub`. Choose another claim only if the issuer never lets a user set it to the value of someone else. With `email` or `/email`, the controller refuses a token whose `email_verified` claim is not `true`.
- **Kubernetes pod names:** with `userClaim: /kubernetes.io/pod/name`, anyone who can create pods in a namespace of `allowedGroups` can choose the name of another user's pod after that pod is gone, or in another allowed namespace, and get its sessions. Anyone with `pods/exec` can read its token. Allow only namespaces where a controller such as Coder creates the pods with unique names, preferably one. Or use `/kubernetes.io/pod/uid`, which nobody can choose; each new pod then gets new sessions.
- **OIDC groups claim:** a token without the claim has no groups. An empty string, or a value that is not a string or a list of strings, gets `401`.
- **Substrate actor JWTs:** the same keys also sign `worker-for-actor` tokens. Set `groupsClaim: /actor.ate.dev/atespace` and `allowedGroups`: only the token of an actor has this claim, so other tokens get `403`. Do not also list the `worker-for-actor/...` users in `allowedUsers` or `adminUsers`.
- **Allowlists:** if `allowedUsers` or `allowedGroups` is set, any other caller gets `403`. If both are empty, every authenticated user may use the API. Names are case-sensitive.
- **Admins:** `adminUsers` and `adminGroups` can list, delete and read the state of the sessions of all users. They cannot run commands in them or read their files.
- **Shared by all users:** the egress policy, the snapshot and the workers. Authentication per user does not separate those.

## Privilege inventory

### Controller, `refresh`, `refresh-tag` and `seed-build`

- **Pod hardening:** `runAsNonRoot: true`, UID/GID `65532`, `readOnlyRootFilesystem: true`, `capabilities.drop: [ALL]`, `seccompProfile: RuntimeDefault`.
- **Network peers:** the controller connects to the CI API, `ate-api-server` (gRPC) and `atenet-router` (mTLS). The two options below add the Kubernetes API.
- **Kubernetes API:** `automountServiceAccountToken: false`, and no `Role` or `ClusterRole` without the options below.
- **`workerPool.protectBusyPods: true`:** grants the controller and the remote pod `pods: get, list, patch` in `workerPool.namespace`. It is on by default if the release has the pool and `hpa` or `keda` is enabled.
- **`trigger.enabled: true`:** grants the controller (and the remote pod, which shares its ServiceAccount) `get` on the configured refresh CronJobs and `jobs: get, list, create` in the release namespace. RBAC cannot restrict what a created Job runs. A compromised controller could then run a pod as any ServiceAccount in that namespace. With `remote.enabled`, use `trigger.standalone: true`, so that the pod of the remote API cannot do this either.
- **`trigger.standalone: true` (recommended with the trigger):** moves those grants to the ServiceAccount `<fullname>-trigger`. Its pod mounts only a Kubernetes API token: no CI credentials, Substrate token or router certificate. `networkPolicy.mode` denies all ingress to it. `cilium` limits its egress to the Kubernetes API server. `kubernetes` cannot select the API server, so it allows ports 443 and 6443 of `egressHttpsCIDRs`.
- **Trigger endpoint:** unauthenticated, binds loopback only (enforced at startup), takes no parameters, and rejects cross-origin browser requests. Anyone with `pods/portforward` on its pod can call it. A standalone trigger pod has a fixed name, so RBAC can grant `pods/portforward` for that pod only.
- **Substrate identity:** `serve`, `refresh` and `refresh-tag` authenticate to `ate-api-server` with a projected `serviceAccountToken` (`audience: api.ate-system.svc`) and a rotating `clusterTrustBundle` (`servicedns.podcert.ate.dev/identity`). `serve` and `refresh-tag` also present a rotating `podCertificate` (`podidentity.podcert.ate.dev/identity`) to `atenet-router`.

### Hook pods (optional)

`doctor` and `cleanup-scaleset` are off by default. They use the controller's ServiceAccount, pod hardening and network policy.

- **`doctor.testHook.enabled: true`:** mounts the provider Secret (if the provider uses one) and the controller's Substrate identities during `helm test`. The checks are read-only and do not print credentials.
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
