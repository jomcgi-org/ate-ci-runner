# Providers

The [README](../README.md) compares the `github`, `webhook` and `remote` modes.

## Webhook jobs

Create a Secret named `webhook-runner-secret` with a `token` key (Bearer), an `hmac-secret` key (v1 HMAC), or both. Then choose where the seed image comes from:

- **Stack example:** add these flags to the [install command](../README.md#run-a-stack-example). Only the `github` provider can infer `tagRefresh.git.url`, so set it to your repository:

  ```bash
  --set provider.type=webhook,provider.existingSecret=webhook-runner-secret \
  --set tagRefresh.git.url=https://github.com/example-org/hello.git
  ```

- **Seed built in the cluster:** [examples/webhook-values.yaml](../examples/webhook-values.yaml) builds a Bazel seed with `seedBuilder`. First replace its `my-org` base image, Git URL and image repositories, and create `registry-push-secret` with registry push credentials.

[Authenticate](../SECURITY.md#webhook-provider-authentication--tls) a `POST /v1/jobs` request. This body tests the Rust snapshot at its warmed revision:

```json
{"command":["/bin/sh","-ec","cd /ws && cargo test"]}
```

`command[0]` must be an absolute path.

| Status | Meaning |
|---|---|
| `202` | The runner started |
| `429` | The controller reached `runners.max` |
| `502` | The runner failed to start |
| `503` | The admission queue is full |

## Remote sessions

The first command forks a sticky sandbox from the newest snapshot tag; later commands reuse its build outputs and running daemons.

```mermaid
flowchart LR
  exec["ate-ci-runner exec<br/>(local worktree)"] -->|"calls POST /v1/sessions/{id}/exec"| serve["serve --provider=remote"]
  serve -->|"calls POST /exec, polls logs"| agent["Session sandbox (agent)"]
  agent -->|"fetches a missing base commit"| origin["Git origin"]
```

### Add sessions to a release

Set `remote.enabled: true` in the `github` or `webhook` release that makes the snapshots. The chart adds a second pod, `<fullname>-remote`. Sessions need:

- a seed image with `git` and an `ate-ci-runner` agent that serves `POST /exec`;
- a git repository in the workspace with an `origin` remote, and egress to that host for missing base commits;
- a WorkerPool with room for `runners.max` and `remote.max`.

For the [stack examples](../README.md#run-a-stack-example), create a `ci-remote-token` Secret with a `token` key. [Set `CHART_VERSION`](../README.md#install-the-chart), then run this from the example directory:

```bash
helm upgrade --install ate-ci-runner \
  oci://ghcr.io/jomcgi-org/charts/ate-ci-runner --version "${CHART_VERSION}" \
  --namespace ate-system -f values.yaml \
  --set remote.enabled=true,remote.existingSecret=ci-remote-token,remote.host=127.0.0.1 \
  --set runners.max=3,workerPool.replicas=2
kubectl -n ate-system port-forward deploy/ate-ci-runner-remote 8080:8080
```

- **Settings:** `remote` has the settings of `provider.remote`. The pod uses the `egress`, `substrate`, `workerPool`, `runners` and ServiceAccount settings of the release.
- **Credentials:** the pod mounts only `remote.existingSecret`, never `provider.existingSecret`. The chart fails if both name the same Secret, or if there is no Secret, `auth.oidc.issuer` or `allowUnauthenticated`.
- **Capacity:** `remote.max` limits the sessions that hold a worker. For each of them, the CI controller starts one runner fewer than `runners.max`.
- **Actor prefix:** sessions use `<substrate.actorPrefix>remote-`, and the CI controller leaves these actors alone. A custom `remote.actorPrefix` must not continue `substrate.actorPrefix` with a hex digit (`0-9`, `a-f`), because CI runners have a hex suffix.
- **Loopback:** `remote.host=127.0.0.1` disables the Service, so clients connect over port-forward at `http://127.0.0.1:8080`.

To let RBAC for `pods/portforward` name the pod in `resourceNames`, set `remote.statefulSet: true`. The pod is then always `<fullname>-remote-0`:

```bash
kubectl -n ate-system port-forward pod/ate-ci-runner-remote-0 8080:8080
```

With a loopback `host`, the chart adds a headless Service without ports, which a StatefulSet requires. A switch between the two kinds replaces the pod and deletes its sessions. `<fullname>-remote` can have at most 52 characters.

### Install a second release

Use a separate release with `provider.type: remote` only if sessions need other `egress` or `runners` settings than CI jobs. It cannot set `remote.enabled`. Give it its own `substrate.actorPrefix`, because each controller deletes unknown actors with its prefix. From the example directory, with the first release's `values.yaml`:

```bash
helm upgrade --install ate-ci-remote \
  oci://ghcr.io/jomcgi-org/charts/ate-ci-runner --version "${CHART_VERSION}" \
  --namespace ate-system -f values.yaml \
  --set provider.type=remote,provider.existingSecret=ci-remote-token,provider.remote.host=127.0.0.1 \
  --set serviceAccount.create=false,serviceAccount.name=ate-ci-runner \
  --set substrate.atespace=ate-ci-runner,substrate.templatePrefix=ate-ci-runner-gs- \
  --set substrate.tagPrefix=ate-ci-runner-t-,substrate.actorPrefix=remote- \
  --set workerPool.namespace=substrate-ate-ci-runner,workerPool.name=ate-ci-runner \
  --set workerPool.enabled=false,seedRefresh.enabled=false,tagRefresh.enabled=false
kubectl -n ate-system port-forward deploy/ate-ci-remote-ate-ci-runner 8080:8080
```

This release shares the first controller's ServiceAccount, pool, and tags. With `provider.remote.statefulSet: true`, its pod is always `<fullname>-0`.

For a values file with a Service, see [examples/remote-values.yaml](../examples/remote-values.yaml).

### Run a command

```bash
export ATE_REMOTE_SERVER=http://127.0.0.1:8080   # or http://ate-ci-runner-remote.ate-system.svc:8080
export ATE_REMOTE_TOKEN=...            # or ATE_REMOTE_TOKEN_FILE=<path>
ate-ci-runner exec -- make test
ate-ci-runner exec --exec-dir=web --env CI=1 -- npm test
```

`exec` sends the difference between the worktree and its merge base with `--base`:

- **Sent:** local commits as a git bundle, plus changed, staged and untracked files that git does not ignore.
- **Not sent:** ignored files, changes in submodules, and symlinks that leave the repository. `exec` prints a warning for the last two.
- **In the sandbox:** the agent checks out the commit, removes untracked files and applies the changes. Ignored files, such as build outputs, stay.
- **Returned:** the command's output, and the files that [`--output` or `pull`](#copy-files-back) names.

| Flag | Effect |
|---|---|
| `--session` | Session ID. The default derives from the host, user, remote URL, worktree path and branch. A session runs one command at a time, so use another ID to run commands in parallel. |
| `--base` | Ref whose merge base with `HEAD` the sandbox starts from (default `origin/main`). |
| `--no-sync` | Run in the sandbox as-is. Works outside a git repo or in a repo with no commits. |
| `--refresh` | Fork a new sandbox first. |
| `--output REMOTE[:LOCAL]` | [Copy a file, directory or glob back](#copy-files-back) after the command, repeatable. |
| `--timeout` | Limit for the whole exec, including the wait for a free worker and `--output` (default `30m`). |
| `--quiet` | No status messages. |
| `--token-file` | File with the Bearer token (or `ATE_REMOTE_TOKEN_FILE`). `exec` reads it again before each retry, and once more after a `401`, so it uses a token that was rotated during the wait for a worker. |
| `--token-cmd` | Shell command that prints the Bearer token (or `ATE_REMOTE_TOKEN_CMD`). It has 30 seconds. `exec` runs it again if the token expires during the wait for a worker. |
| `--auth-header` | Header for the Bearer token (or `ATE_REMOTE_AUTH_HEADER`; default `Authorization`). |
| `--header KEY=VALUE` | Extra request header for a proxy, repeatable. Other local users can see it. |

Set at most one of `--token`, `--token-file` and `--token-cmd`. Without them, `exec` uses the first variable that is set: `ATE_REMOTE_TOKEN`, `ATE_REMOTE_TOKEN_FILE`, then `ATE_REMOTE_TOKEN_CMD`.

`exec` exits with the command's exit code, or with one of these:

| Exit code | Meaning |
|---|---|
| `2` | Invalid `exec` flags or configuration |
| `124` | The timeout ended the command |
| `125` | The command could not run, its start is ambiguous, or it succeeded but an `--output` failed |
| `130`, `143` | SIGINT (Ctrl-C) or SIGTERM stopped the command |

A command never starts twice. If the start response is lost (for example, on a router `502`), `exec` warns that the command may have started, exits `125`, and the controller deletes that sandbox.

### Copy files back

```bash
ate-ci-runner exec --output bazel-bin/app/app_/app:./app -- bazel build //app
ate-ci-runner pull 'reports/**/*.xml'
```

`pull` copies from the workspace of the session, and resumes the session if it is suspended. It never creates one. `exec --output` does the same after the command, also if the command fails. A failed command keeps its exit code, even if an output is missing.

| Remote path | Default local path | With an explicit local path |
|---|---|---|
| File | The same path in the local repository, or below the current directory outside of one | This file, or a file in this directory if it exists or ends in `/` |
| Directory | The same | The content of the directory goes below this path |
| Glob (`*`, `?`, `[...]`, `**` for any number of directories) | The same | The files go below this path, without the directories before the first pattern |

- **Content:** `pull` checks the SHA-256 digest of a single file and the checksum of an archive, and replaces each local file in one step. It keeps the permission bits. An archive that fails midway can leave the files before the failure.
- **Not copied:** `.git`, empty directories, and anything that is not a regular file. The limits for each directory or glob are 10,000 files and 4 GiB.
- **Symlinks in the sandbox:** `pull` follows them in the workspace and in the directories of `seedRefresh.allowFileRoots`. For `bazel-bin`, set it to the volume of the output base, such as `[/bazel-out]`. A path that leads elsewhere gets `403`.
- **Local symlinks:** the default local path never passes through one. If `bazel-bin` is also a local symlink, give an explicit local path.
- **One at a time:** a download and a command of the same session exclude each other. The second one waits 15 seconds, then fails. `--output` also fails if another command ran in the session after its own.

`pull` has the connection flags of `exec`: `--server`, `--session`, `--token`, `--token-file`, `--token-cmd`, `--auth-header`, `--header`, `--timeout` and `--quiet`. It exits with `0`, `2`, `124`, `125`, `130` or `143`. The agent in the seed image must support file reads.

For Bazel with a remote cache, [`cas-pull`](../examples/bazel-seed/cas-pull/) downloads build outputs directly from the cache, so the sandbox does not have to store them.

### Separate the users

By default, all clients share one token and all sessions. `remote.auth` (`provider.remote.auth` in a separate release) identifies each user and gives them separate sessions, even for the same session ID. Read [the security notes](../SECURITY.md#authentication-per-user) first.

**OIDC:** the controller verifies the JWT of each request. No Secret is necessary.

```yaml
remote:
  enabled: true
  maxActivePerUser: 1
  auth:
    oidc:
      issuer: https://idp.example.com
      audience: ate-ci-runner
      groupsClaim: groups
    allowedGroups: [developers]
    adminGroups: [platform]
```

```bash
export ATE_REMOTE_TOKEN_CMD='my-idp-cli print-token --audience=ate-ci-runner'
ate-ci-runner exec -- make test
```

- **Claims:** `userClaim` and `groupsClaim` are names of top-level claims. A value that starts with `/` is a [JSON Pointer](https://www.rfc-editor.org/rfc/rfc6901) to a nested claim, such as `/realm_access/roles`. In a pointer, write `~1` for `/` and `~0` for `~`. The groups claim is a list of strings, or one string that names one group.
- **Private issuer:** put its CA bundle in a ConfigMap and set `oidc.caConfigMap`.
- **Network policy:** `cilium` mode opens only an external DNS hostname (not IP literals or `.svc` cluster hosts) on the port of `oidc.jwksUrl`, or else of `oidc.issuer`. If discovery returns another host or port for the keys, set `oidc.jwksUrl`. For an issuer on an IP literal, inside the cluster, or on a port other than 443 in `kubernetes` mode, add an `extraEgress` rule (and `cilium.dnsHostnames` if needed). `oidc.useSubstrateCA` adds the rules for `ate-idp-server`.

**Substrate actors as users:** the controller can verify the actor JWTs of Agent Substrate. `useSubstrateCA: true` trusts the CA of `ate-idp-server`, which the pods already mount. It cannot be combined with `caConfigMap`.

```yaml
remote:
  enabled: true
  auth:
    oidc:
      issuer: https://idp.ate-system.svc
      audience: ate-ci-runner
      groupsClaim: /actor.ate.dev/atespace
      useSubstrateCA: true
    allowedGroups: [my-atespace]
```

Set `allowedGroups`: without an allowlist, the actors of every atespace, and the workers that act for them, may use the API. The user is `actor/<atespace>/<name>`.

**Kubernetes / EKS projected tokens:** pods can authenticate with a projected ServiceAccount token, for example Coder workspaces in the namespace `coder`. All pods of a ServiceAccount have the same `sub`, so use the pod name as the user:

```yaml
remote:
  enabled: true
  maxActivePerUser: 1
  auth:
    oidc:
      # aws eks describe-cluster --name <cluster> --query cluster.identity.oidc.issuer
      issuer: https://oidc.eks.us-west-2.amazonaws.com/id/EXAMPLE
      audience: ate-ci-runner
      userClaim: /kubernetes.io/pod/name
      groupsClaim: /kubernetes.io/namespace
    allowedGroups: [coder]
networkPolicy:
  mode: cilium
  remoteIngress:
    namespaceSelector:
      matchLabels:
        kubernetes.io/metadata.name: coder
```

Mount a token with that audience in the client pod:

```yaml
spec:
  containers:
    - name: workspace
      env:
        - name: ATE_REMOTE_SERVER
          value: http://ate-ci-runner-remote.ate-system.svc:8080
      volumeMounts:
        - name: ate-ci-runner-token
          mountPath: /var/run/secrets/ate-ci-runner
          readOnly: true
  volumes:
    - name: ate-ci-runner-token
      projected:
        sources:
          - serviceAccountToken:
              audience: ate-ci-runner
              expirationSeconds: 3600
              path: token
```

```bash
ate-ci-runner exec --token-file=/var/run/secrets/ate-ci-runner/token -- make test
```

- **Rotation:** the kubelet replaces the token before it expires, and `exec` reads the file again.
- **Non-root clients:** set `fsGroup` in the pod's `securityContext` if the container user cannot read the token.
- **Egress:** `networkPolicy.mode: cilium` allows HTTPS to the issuer host (`oidc.eks.<region>.amazonaws.com:443`) automatically. `kubernetes` mode allows port 443 of `egressHttpsCIDRs`.
- **Trust:** read [who can choose a pod name](../SECURITY.md#authentication-per-user) first.

**Authenticating proxy:** the proxy sends the user in a header, and its own credentials from `existingSecret`.

```yaml
remote:
  enabled: true
  existingSecret: ci-remote-proxy-token
  auth:
    identityHeader: X-Forwarded-User
    groupsHeader: X-Forwarded-Groups   # comma-separated
```

Clients then authenticate to the proxy, for example with `--auth-header=X-Mesh-Authorization` or `--header=CF-Access-Client-Id=...`.

`maxActivePerUser` and `maxSuspendedPerUser` limit one user. At `maxActivePerUser`, the next session of a user suspends their own least recently used idle session, never one of another user. If all their sessions are running a command or a download, the server returns `429`.

### Session lifecycle

| State | Change |
|---|---|
| Running, idle for `idleSuspend` | Suspended: the worker is free, and the next command resumes the sandbox |
| Running, but another session needs its worker | The least recently used idle session is suspended |
| A newer snapshot tag exists | `invalidateOnNewTag` (`always`, `on-rebase` or `never`) decides whether the next command gets a new sandbox |
| Suspended, a newer tag exists, idle for `staleSuspendedTTL` | Deleted |
| Idle for `sessionTTL`, or more than `maxSuspended` (or `maxSuspendedPerUser`) suspended | Deleted |
| Suspended, but no worker is free for 10 seconds | The next command forks a new sandbox, because standby CI runners in the atespace yield only to new sandboxes. If the fork gets no worker either, the suspended sandbox is kept. A download never forks: it gets `503` |
| Controller stops | All commands are cancelled and all sessions are deleted |

If all `remote.max` sessions (`runners.max` in a separate release) are running a command or a download, the server returns `429`, and `exec` or `pull` waits for a free one until its timeout. A sandbox counts towards this limit until its deletion is confirmed.

### Metrics and scaling

Active sessions count in `ate_ci_runner_actors_active` with `scale_set="remote"`, so HPA and KEDA scale the pool for them. With the Prometheus Adapter, use Option B of [the example rules](../examples/prometheus-adapter-rules.yaml), because Option A counts the sessions twice.

With `remote.enabled`, the cold-queue gate counts sessions too (`tagRefresh.coldQueue.countAllActors`). For sessions of a separate release in the same atespace, set it to `true`.

`ate_ci_runner_remote_sessions` reports sessions by state. `ate_ci_runner_remote_exec_total` reports commands by result.

### HTTP API

| Request | Result |
|---|---|
| `POST /v1/sessions/{id}/exec` | Runs a command. The multipart body has the parts `meta` (JSON), `bundle`, and `dirty`; see [`pkg/execapi`](../pkg/execapi/execapi.go). The response is NDJSON with `status`, `out`, `err`, `ping`, and one final `exit` frame. |
| `GET /v1/sessions/{id}/files?path=<path>` | One file. `X-File-Size`, `X-File-Sha256` and `X-File-Mode` describe it. The body is zstd-compressed if the client accepts that. A directory gets `400` with `X-File-Type: directory`. |
| `GET /v1/sessions/{id}/files?path=<path>&format=tar.zst` | The files of a path or glob as an archive. `X-File-Count` is their number. |
| `GET /v1/sessions/{id}/files/list?path=<path>` | Path, size and mode of the same files as JSON |
| `&if_exec=<exec_id>` on the three requests above | `409` with `X-Stale-Exec: true` if another command ran since. `exec_id` is in the `exit` frame. |
| `GET /v1/sessions`, `GET /v1/sessions/{id}` | Session state |
| `DELETE /v1/sessions/{id}` | Deletes an idle session |

With [authentication per user](#separate-the-users), a request applies to the sessions of the caller. Admins list all sessions, and can add `?owner=<user>` to `GET` and `DELETE`. A command always runs in a session of the caller, and file requests read only that session. `403` means that the user or the owner is not allowed.

Without it, the API uses the webhook provider's authentication. See [SECURITY.md](../SECURITY.md#remote-provider) before you set `allowUnauthenticated`.

## Adding a CI provider

A CI provider implements [`provider.Provider`](../pkg/provider/provider.go). `remote` sessions bypass this interface.

- **`Run`** connects to the CI system and sends `provider.Event` batches to the handler. For demand, a queue-level provider sets `AssignedJobs` and a dispatch provider sets `SpawnRequests`. `Started` lists runners that claimed a job. `Completed` lists runners to delete.
- **`MintBootstrap`** returns single-use runner credentials as a `provider.Bootstrap`: `Command` (executable and arguments), `Env`, and `WorkDir` under `/tmp/`.
- **`DefaultEgressHosts`** returns only the TLS hostnames that the runner binary needs to reach the CI control plane.

To wire in a provider:

1. Implement `provider.Provider` in `pkg/provider/<name>/`, with unit tests.
2. Register the name in `cmd/ate-ci-runner/main.go` (`switch *providerName`).
3. Add a `provider.<name>` block to `charts/ate-ci-runner/values.yaml` and use it in `templates/deployment.yaml`.
