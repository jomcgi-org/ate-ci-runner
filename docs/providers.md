# Adding a CI / SCM Provider

`ate-ci-runner` separates the CI control plane from Agent Substrate's actor lifecycle via a small Go interface in [`pkg/provider/provider.go`](../pkg/provider/provider.go):

```go
type Provider interface {
    Name() string
    DefaultEgressHosts() []string
    Run(ctx context.Context, maxRunners int, handler Handler) error
    MintBootstrap(ctx context.Context, runnerName string) (Bootstrap, error)
}
```

## How a provider interacts with Substrate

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

## Candidate providers

| Provider | Demand signal | Ephemeral bootstrap command |
|---|---|---|
| **GitHub Actions** (built-in) | `actions/scaleset` message session | `Runner.Listener run --jitconfig <encoded>` |
| **GitLab Runner** | GitLab Jobs API / fleeting autoscaler | `gitlab-runner run-single --url ... --token <ephemeral>` |
| **Buildkite** | Buildkite Agent Queue API / webhook | `buildkite-agent start --disconnect-after-job` |
| **Forgejo / Gitea** | Runner registration API | `forgejo-runner daemon --once` |

## Wiring a new provider

1. Create `pkg/provider/<name>/` implementing `provider.Provider` with unit tests.
2. Register the provider name in `cmd/ate-ci-runner/main.go` (`switch *providerName`).
3. Add the provider's configuration block under `provider.<name>` in `charts/ate-ci-runner/values.yaml` and `templates/deployment.yaml`.
