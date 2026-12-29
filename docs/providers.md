# CI / SCM Providers

`provider.type` selects one of three built-in providers:

| Provider | Work comes from | Sandbox lifetime |
|---|---|---|
| `github` | GitHub Actions Runner Scale Set | One job |
| `webhook` | `POST /v1/jobs` | One job |
| `remote` | `ate-ci-runner exec` in a local git worktree | One session with many commands |

## Remote sessions

`provider.type: remote` runs commands of developers and coding agents on the same warm snapshots as CI. A session is one sticky sandbox: the first command forks it from the newest snapshot tag, and later commands find the build outputs and daemons of the earlier ones.

```
ate-ci-runner exec ──── one HTTP request, NDJSON output ────► serve --provider=remote
 (local worktree)                                                      │
                                                                       │ POST /exec, then short
                                                                       │ long-polls for output
                                                                       ▼
                                                             session sandbox (agent)
                                                             git checkout + changed files
```

Install it as its own release, next to the release that makes the snapshots: [examples/remote-values.yaml](../examples/remote-values.yaml). It needs:

- a seed image whose `ate-ci-runner` agent has `POST /exec`, and `git` in that image;
- a git repository with an `origin` remote in the workspace, so that the sandbox can fetch a base commit that the snapshot does not have, and egress to that host;
- its own `substrate.actorPrefix`;
- a WorkerPool with room for `runners.max` of all releases that share it.

### Run a command

```bash
export ATE_REMOTE_SERVER=http://ate-ci-remote-ate-ci-runner.ate-system.svc:8080
export ATE_REMOTE_TOKEN=...            # or --token-file
ate-ci-runner exec -- make test
ate-ci-runner exec --exec-dir=web --env CI=1 -- npm test
```

`exec` sends the difference between the merge base with `--base` (default `origin/main`) and the worktree: local commits as a git bundle, and changed, staged, and untracked files that git does not ignore. The sandbox checks out the commit, removes untracked files, and applies the changes. Ignored files, such as build outputs, stay in the sandbox. Results do not come back; only the output does.

| Flag | Effect |
|---|---|
| `--session` | Session ID. The default depends on the host, user, remote URL, worktree path, and branch. A session runs one command at a time, so use another ID to run commands in parallel. |
| `--no-sync` | Run in the sandbox as it is. Works outside a git repository, and in one without a commit. |
| `--refresh` | Fork a new sandbox first. |
| `--timeout` | Limit for the whole exec (default `30m`). |
| `--quiet` | No status messages. |

The exit code is the one of the command. `125` means that the command could not run, `124` that the timeout ended it, and `130` or `143` that a signal did. Ctrl-C stops the remote command. Changes in submodules, and symlinks that leave the repository, are not sent; `exec` prints a warning.

### Session lifecycle

| State | Change |
|---|---|
| Running, idle for `idleSuspend` | Suspended: the worker is free, and the next command resumes the sandbox |
| Running, but another session needs its worker | The least recently used idle session is suspended |
| A newer snapshot tag exists | `invalidateOnNewTag` decides if the next command gets a new sandbox |
| Suspended, a newer tag exists, idle for `staleSuspendedTTL` | Deleted |
| Idle for `sessionTTL`, or more than `maxSuspended` suspended | Deleted |
| Suspended, but no worker is free for 10 seconds | The next command forks a new sandbox, because standby runners of a `github` release in the same atespace give way only to a new sandbox. If the fork gets no worker either, the suspended one stays |
| Controller stops | Commands are cancelled and all sessions are deleted |

If all `runners.max` sessions run a command, the server returns `429`, and `exec` waits for a free one until its timeout. A sandbox whose deletion is not confirmed keeps its place in `runners.max`.

A command never starts twice. If the answer to its start is lost, for example because the router returns `502`, `exec` reports that the command may have run and exits with `125`. The controller deletes that sandbox, so the next command gets a new one.

The active sessions count in `ate_ci_runner_actors_active` with `scale_set="remote"`, so HPA and KEDA scale the pool for them. If the release shares its atespace with the one that makes the snapshots, set `tagRefresh.coldQueue.countAllActors: true` in that other release, so that its cold-queue gate counts the sessions too. `ate_ci_runner_remote_sessions` and `ate_ci_runner_remote_exec_total` show the sessions by state and the commands by result.

### HTTP API

| Request | Result |
|---|---|
| `POST /v1/sessions/{id}/exec` | Runs a command. The multipart body has the parts `meta` (JSON), `bundle`, and `dirty`; see [`pkg/execapi`](../pkg/execapi/execapi.go). The response is NDJSON with `status`, `out`, `err`, `ping`, and one final `exit` frame. |
| `GET /v1/sessions`, `GET /v1/sessions/{id}` | Session state |
| `DELETE /v1/sessions/{id}` | Deletes an idle session |

Authentication is the one of the webhook provider. See [SECURITY.md](../SECURITY.md#remote-provider) before you set `allowUnauthenticated`.

## Adding a provider

`ate-ci-runner` separates the CI control plane from Agent Substrate's actor lifecycle via a small Go interface in [`pkg/provider/provider.go`](../pkg/provider/provider.go):

```go
type Provider interface {
    Name() string
    DefaultEgressHosts() []string
    Run(ctx context.Context, maxRunners int, handler Handler) error
    MintBootstrap(ctx context.Context, runnerName string) (Bootstrap, error)
}
```

### How a provider interacts with Substrate

1. **`Run(ctx, maxRunners, handler)`** connects to your CI system's queue or runner API and emits `provider.Event` batches:
   - `AssignedJobs`: target concurrency from queued/assigned jobs.
   - `Started`: runners that claimed a job.
   - `Completed`: runners whose single-use job finished (triggers immediate `DeleteActor`).
2. **`MintBootstrap(ctx, runnerName)`** mints single-use runner credentials and returns a `provider.Bootstrap`:
   - `Command`: executable and arguments to launch inside the sandbox (e.g. `["/usr/local/bin/gitlab-runner", "run-single", "--url", ..., "--token", ...]`).
   - `Env`: extra environment variables for the runner process.
   - `WorkDir`: working directory under `/tmp/`.
3. **`DefaultEgressHosts()`** returns only the minimal TLS hostnames the provider's runner binary needs to talk back to the CI control plane.
4. The controller handles everything else: choosing the newest ready golden-snapshot `ActorTemplate`, creating the actor with its default-deny `EgressPolicy`, resuming it from the snapshot, posting `Bootstrap` to `POST /dispatch` over mTLS `atenet-router`, reaping exited actors, and emitting Prometheus HPA metrics.

### Candidate providers

| Provider | Demand signal | Ephemeral bootstrap command |
|---|---|---|
| **GitHub Actions** (built-in) | `actions/scaleset` message session | `Runner.Listener run --jitconfig <encoded>` |
| **GitLab Runner** | GitLab Jobs API / fleeting autoscaler | `gitlab-runner run-single --url ... --token <ephemeral>` |
| **Buildkite** | Buildkite Agent Queue API / webhook | `buildkite-agent start --disconnect-after-job` |
| **Forgejo / Gitea** | Runner registration API | `forgejo-runner daemon --once` |

### Wiring a new provider

1. Create `pkg/provider/<name>/` implementing `provider.Provider` with unit tests.
2. Register the provider name in `cmd/ate-ci-runner/main.go` (`switch *providerName`).
3. Add the provider's configuration block under `provider.<name>` in `charts/ate-ci-runner/values.yaml` and `templates/deployment.yaml`.
