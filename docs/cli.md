# CLI and operator reference

| Subcommand | Runs in | Purpose |
|---|---|---|
| `serve` | Controller Deployment | Turns CI jobs or remote commands into Substrate actors and exports demand metrics |
| `exec` | Local git worktree | Runs a command in a [remote session](providers.md#remote-sessions) |
| `pull` | Local git worktree | Copies files from a [remote session](providers.md#copy-files-back) to this machine |
| `agent` | Sandbox (PID 1) | Warms the workspace, then starts one job or a series of remote commands |
| `refresh-tag` | `tagRefresh` CronJob | Publishes incremental snapshot tags for a Git ref |
| `refresh` | `seedRefresh` CronJob | Resolves a seed image tag to a digest and rolls the `ActorTemplate` |
| `seed-build` | `seedBuilder` CronJob | Builds a three-layer seed image without Docker |
| `doctor` | `helm test` hook or controller pod | Checks credentials, egress config and Substrate connections |
| `trigger` | `trigger.standalone` StatefulSet | Serves only the [on-demand refresh](#on-demand-refresh) endpoint |
| `cleanup-scaleset` | Helm pre-delete hook | Deletes the release's GitHub runner scale set |

Run `ate-ci-runner <subcommand> --help` for all flags.

## Tag selection

With `--tag-prefix` (Helm: `substrate.tagPrefix`), `serve` forks runners from the newest completed tag of a ready template. During a template rollover, it prefers the newest ready template that already has a completed matching tag, falling back to the newest template's base snapshot only if none exists.

## `agent`

- **Startup warmup:** `--warmup-cmd` (`WARMUP_CMD`) runs once before Substrate captures the golden snapshot.
- **Incremental warmup:** `--warm-cmd` (`AGENT_WARM_CMD`) runs on `POST /warm`. The first job or remote command [locks this endpoint](../SECURITY.md#snapshot-tag-isolation).
- **Git sync:** with `--warm-git-sync` (`AGENT_WARM_GIT_SYNC`), the agent checks out the target revision before each `POST /warm` command. See [warm from a script in the repository](#warm-from-a-script-in-the-repository).
- **File reads:** `GET /files` and `GET /files/list` read the workspace. `--allow-file-root` (repeatable; `AGENT_ALLOW_FILE_ROOTS` as a JSON array; Helm: `seedRefresh.allowFileRoots`) also allows a directory outside of it that a workspace symlink leads to. They return `409` during a warm command, a job or a remote command, and none of these starts during a read. The agent resolves the directories when it starts. If one becomes a symlink later, the agent refuses it.
- **Egress CA:** the agent adds Substrate's egress-mitm CA to the trust bundle of each process it starts.
- **Orphan reaping:** as Linux PID 1, the agent reaps orphaned processes, so clients can detect a stopped daemon.

[`pkg/agent`](../pkg/agent/agent.go) defines the HTTP endpoints.

### Warm from a script in the repository

With `seedRefresh.warmGitSync: true`, the warm command can be a script of the target revision, and the seed image needs no bootstrap script:

```yaml
seedRefresh:
  warmGitSync: true
  warmCmd: ./scripts/warm.sh   # runs in the workspace
tagRefresh:
  enabled: true
```

- **Defaults:** `tagRefresh.git.url` is the repository of `provider.github.registrationUrl`. For an organization URL or another provider, set it. An `https` URL adds its host to the egress of the maintenance actor.
- **Workspace volume:** `/ws` becomes a `durableDirs` volume named `workspace`, unless another volume uses that name or path. The volume hides what the image has in `/ws`. If the image holds the checkout, set `seedRefresh.durableDirs.workspace: ""`.
- **Repository:** `refresh-tag` sends `tagRefresh.git.url` as `REPO_URL`, unless `tagRefresh.extraEnv` sets it. The agent uses the first value of the request, `warmEnv`, the container environment, and the existing `origin` remote. For a git host inside the cluster with a short `.svc` name, set `tagRefresh.extraEnv.REPO_URL` to the full name.
- **Credentials:** `refresh-tag` removes credentials from the URL and does not send its git token. For a private repository, inject the header with a `tagRefresh.egress.httpsRules` rule. Every fork can read a token in `REPO_URL`.
- **Fetch:** up to three attempts, with 50 commits of history (`--warm-git-depth`, `AGENT_WARM_GIT_DEPTH`).
- **Workspace:** the agent restores tracked files and removes untracked files. Files that `.gitignore` names stay, so `target/` or `node_modules/` stay warm. The sync does not update submodules.
- **Requirements:** the seed image needs `git` and an agent that has the flag. An older agent ignores the setting.

`warmCmd` and `containerEnv.AGENT_WARM_CMD` together fail the chart rendering. A `--warm-cmd` in `containerCommand` overrides both.

### Warm environment

Some build tools key caches on client environment. `--warm-env KEY=VALUE` (Helm: `seedRefresh.warmEnv`) gives the warm commands and the runner the same variables. Per-request variables, such as `runners.extraEnv`, override them.

`--sanitize-env` (Helm: `seedRefresh.sanitizeEnv`) starts these processes from a minimal environment. Variables from `containerEnv` or the image then reach them only if you repeat them in `warmEnv`.

## `refresh-tag`

- **Verification:** each new snapshot must restore from a staging tag before `refresh-tag` publishes it. `tagRefresh.skipVerify: true` (`--skip-verify`) turns this check off.
- **Rebase:** a tag chain restarts from the base template at `maxChainDepth` generations or `maxBaseAge`. The tag name holds the start time of the chain, so `maxBaseAge` also works with `keepTags: 1`. A tag prefix over 29 characters can leave no room for it; the age then counts from the oldest tag that is left.
- **Scheduled rebase:** `tagRefresh.rebaseSchedule` (`--rebase-schedule`) is a five-field cron schedule in `tagRefresh.rebaseTimezone` (`--rebase-timezone`, default `UTC`). The first run at or after each slot rebases, even if the revision is unchanged. If a gate skips that run or it fails, the next run tries again. See [off-peak rebases](performance.md#tag-rotation-and-lazy-standby-recycling).
- **Gates:** `tagRefresh.coldQueue` skips a refresh while more than `maxIdleRunners` runners are active. `tagRefresh.preflight` queries Prometheus for headroom and fails closed. See [disk guardrails](performance.md#node-disk-pressure-and-cache-eviction).

## `refresh`

`refresh` replaces the `ActorTemplate` blue/green over the `ate-api-server` gRPC API when the seed tag's digest changes.

Name the seed with one reference, `--image` (Helm: `seedRefresh.image`). A reference with a digest pins the seed and skips the registry lookup. The separate flags `--registry`, `--image-repo` and `--image-tag` (Helm: `registryHost`, `imageRepo` and `imageTag`) still work, but not together with `--image`.

### Seed base image

Each release publishes `ghcr.io/jomcgi-org/ate-ci-runner-base` for `linux/amd64` and `linux/arm64` with Ubuntu 24.04, the GitHub Actions runner, `git`, `curl`, `jq`, `zstd`, and the agent as entrypoint. The `ubuntu-24.04` tag moves to each new stable release.

For jobs that need no warm toolchain, use it directly as the seed:

```yaml
seedRefresh:
  enabled: true
  image: ghcr.io/jomcgi-org/ate-ci-runner-base:ubuntu-24.04
```

For a warm toolchain, start your seed with `FROM ghcr.io/jomcgi-org/ate-ci-runner-base:vX.Y.Z@sha256:<digest>`, or set the image as `seedBuilder.baseImage`.

### Volumes

| Helm key | Access | In snapshots? | Use for |
|---|---|---|---|
| `seedRefresh.durableDirs` | Read-write | Yes | Checkouts, build outputs and package caches |
| `seedRefresh.imageVolumes` | Read-only, shared by the actors on a node | No | Toolchains and test fixtures |

```yaml
seedRefresh:
  imageVolumes:
    - name: tools
      mountPath: /opt/tools
      reference: ghcr.io/example/tools:stable
```

- **Names and paths:** give each volume a unique DNS label and a unique absolute path across both volume types. The agent reserves the name `egress-mitm-ca` and the path `/etc/substrate/ca`.
- **References:** each refresh resolves a tag to a digest, and a changed digest rolls the template. A `@sha256:<digest>` reference skips the lookup.
- **Registry access:** the lookup uses the seed Docker config (`registryPullSecret` or `registryAuthInitContainer`), or anonymous access if no credentials match. The worker must be able to pull the image. For a tag on another registry, let the refresh job reach that registry; the chart's Cilium policy allows only the seed registry by default. For AWS ECR and its pull-through cache, see [examples/aws-ecr-values.yaml](../examples/aws-ecr-values.yaml).

## `seed-build`

The CronJob runs its `checkout`, `warm` and `publish` phases in separate containers. See [seed builder credentials](../SECURITY.md#seed-builder-credential-isolation).

## `doctor`

With `doctor.testHook.enabled: true`, `helm test` runs these read-only checks with the controller's ServiceAccount, credentials and network access:

```bash
helm test ate-ci-runner --namespace ate-system
kubectl -n ate-system logs ate-ci-runner-doctor   # failed runs only; Helm deletes the pod on success
```

Each check reports `pass`, `warn` or `fail`. Only `fail` gives a non-zero exit status. If a tag prefix is configured, a missing warm tag is a `warn`.

For the `remote` provider with [OIDC](providers.md#separate-the-users), `doctor` fetches the issuer's signing keys instead of checking a Secret. If the API runs without credentials, the check is a `warn`.

To see the report of a passing run, use the controller pod with the controller's own flag values (`--format=json` for JSON):

```bash
kubectl -n ate-system exec deploy/ate-ci-runner -- /ko-app/ate-ci-runner doctor \
  --github-url=https://github.com/my-org/my-repo --github-name=ate-ci-runner \
  --atespace=<atespace> --template-prefix=<template-prefix> \
  --egress-config=/etc/ate-ci-runner/egress.yaml
```

## `cleanup-scaleset`

Set `provider.github.deleteScaleSetOnUninstall: true` to run this subcommand on `helm uninstall`. Jobs already queued for the scale set stay queued until another runner matches.

## Egress presets

`egress.presets` enables named host lists: `github-actions`, `bazel-bcr`, `oci-registries`, `go-proxy`, `pypi`, `npm`, `alpine` and `rust`. Define your own with `egress.extraPresets`:

```yaml
egress:
  presets: [go-proxy, corp-artifacts]
  extraPresets:
    corp-artifacts: [artifacts.example.com, "*.cdn.example.com"]
```

Defining a preset with a built-in name overrides it. The controller refuses to start if a hostname is invalid.
Maintenance actors get `egress` plus `tagRefresh.egress`, which takes precedence for the same preset name, or the same hostname and port. Runners never get `tagRefresh.egress`. For an independent policy, set `tagRefresh.egress.inherit: false`.

## On-demand refresh

With `trigger.enabled: true`, the controller serves a loopback-only endpoint that starts a Job from the `tagRefresh` or `seedRefresh` CronJob. Operators need only `pods/portforward`. Read the [RBAC consequences](../SECURITY.md#privilege-inventory) first.

```bash
kubectl -n ate-system port-forward deploy/ate-ci-runner 8080:8080 &
curl -X POST http://127.0.0.1:8080/trigger/tag-refresh   # or /trigger/seed-refresh
```

The endpoint returns `201` with the Job name, or `409` with the active Job name if an earlier run is unfinished. The started Job still applies the `coldQueue` and `preflight` gates.

The default `trigger.addr` port (`8080`) conflicts with the default `webhook` and `provider.type: remote` listeners, causing chart rendering to fail. With those providers, pick another port such as `trigger.addr: 127.0.0.1:8081`, or use a standalone trigger.

### Standalone trigger

With `trigger.standalone: true`, the endpoint runs in its own pod `<fullname>-trigger-0`. The controller, which holds the CI credentials, then cannot create Jobs. The fixed pod name also lets RBAC limit an operator to this pod:

```yaml
rules:
  - apiGroups: [""]
    resources: ["pods"]
    resourceNames: ["ate-ci-runner-trigger-0"]
    verbs: ["get"]
  - apiGroups: [""]
    resources: ["pods/portforward"]
    resourceNames: ["ate-ci-runner-trigger-0"]
    verbs: ["create"]
```

```bash
kubectl -n ate-system port-forward pod/ate-ci-runner-trigger-0 8080:8080
```

If `<fullname>-trigger` is longer than 52 characters, the chart shortens it and adds a hash.
