# Scaling, Multiple Repositories & GitHub Organizations

## Simple 5-field sizing model

Configure per-job size and concurrency once under `runners:` using standard Kubernetes units — the chart auto-derives WorkerPool pod limits and HPA bounds for you:

```yaml
runners:
  cpu: "2"          # per-job sandbox CPU ("500m", "2", "4")
  memory: 4Gi       # per-job sandbox RAM ("512Mi", "4Gi", "8Gi")
  max: 8            # max concurrent CI jobs
  perWorker: 2      # jobs packed per gVisor worker pod
  warmWorkers: 1    # idle ~12MiB host pods kept warm for ~500ms restores (0 = scale to zero)
```

Auto-derived defaults:
- **WorkerPool pod limits**: `perWorker × runners.cpu + 1` CPU and `perWorker × runners.memory + 2Gi` headroom (e.g. `5` CPU / `10Gi` for 2 × `2 CPU / 4Gi`).
- **HPA bounds**: `minReplicas = runners.warmWorkers`, `maxReplicas = ceil(runners.max / runners.perWorker)` (e.g. `1..4`).
- Override `workerPool.resources.limits` or `hpa.minReplicas` / `hpa.maxReplicas` only when multiple releases share one pool or you have heterogeneous workloads.

---

## Managing multiple repositories or GitHub organizations

Every Helm release deploys one isolated controller (`Deployment`, `ServiceAccount`, `ConfigMap`, optional `CronJob`s, and optional `NetworkPolicy`), with release-scoped default `atespace` and actor/template prefixes so releases never collide.

### 1. Single GitHub Organization (all repos share one scale set)

Point `provider.github.registrationUrl` at your organization URL and scope access with `runnerGroup`:

```yaml
provider:
  type: github
  existingSecret: my-org-github-app
  github:
    registrationUrl: https://github.com/my-org
    scaleSetName: my-org-runners
    runnerGroup: default
    labels:
      - substrate-linux-x64
```

### 2. Multiple repos / orgs sharing one `WorkerPool` (best density)

Multiple repos or organizations can share a single Substrate `WorkerPool` and HPA while keeping **separate credentials, `atespace`s, golden snapshots, and `EgressPolicy` allowlists**:

- **Release 1** (e.g. `runner-repo-a`): sets `workerPool.enabled: true`, `hpa.enabled: true`, and sets `hpa.maxReplicas` to cover total concurrency across all releases sharing the pool.
- **Release 2** (e.g. `runner-repo-b`): sets `workerPool.enabled: false` and `hpa.enabled: false`, points `workerPool.namespace`, `workerPool.name`, and `workerPool.workloadLabel` at the shared pool, and uses its own `provider.existingSecret`, `egress`, and `seedRefresh.imageRepo`.

Both controllers emit `ate_ci_runner_actors_desired{pool_namespace, pool}` and `ate_ci_runner_worker_pool_demand{pool_namespace, pool, source}` (see [`examples/prometheus-adapter-rules.yaml`](../examples/prometheus-adapter-rules.yaml)).

### 3. Strictly isolated per-org / per-repo pools (highest isolation)

Give each Helm release its own `workerPool.namespace`, `workerPool.name`, `workerPool.workloadLabel`, and `networkPolicy.mode: kubernetes` (or `cilium`). Worker pods in each namespace cannot share host memory or network reachability with any other tenant's pool.
