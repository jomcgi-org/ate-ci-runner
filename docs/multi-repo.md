# Scaling, Multiple Repositories & GitHub Organizations

## 3-tier sizing model

Agent Substrate separates **sandbox size** from **worker pod capacity** and **HPA scaling**:

```
  actor.*           Size of ONE ephemeral runner sandbox
  (e.g. 2 CPU / 4GiB)
        │
        ▼  pack `scaling.runnersPerWorker` actors per pod (e.g. 2)
  workerPool.*      Size of ONE Substrate WorkerPool pod
  (e.g. 6 CPU / 10GiB = 2 × 4GiB + 2GiB headroom)
        │
        ▼  scale pods via HPA between `hpa.minReplicas` .. `hpa.maxReplicas`
  hpa.*             e.g. minReplicas=1 (one ~12MiB idle host pod for ~500ms restores),
                         maxReplicas=4 (fits up to 8 concurrent 4GiB runners)
```

Sizing formulas:

- `workerPool.resources.limits.memory >= (scaling.runnersPerWorker × actor.memoryBytes) + 2GiB`
- `hpa.maxReplicas >= ceil(sum(scaling.maxRunners sharing this pool) / scaling.runnersPerWorker)`
- Leave `scaling.minRunners: 0` — golden snapshots restore in ~500ms, so idle runner actors are unnecessary. Keep `hpa.minReplicas: 1` for instant restores and scheduled seed refreshes.

---

## Managing multiple repositories or GitHub organizations

Every Helm release deploys one isolated controller (`Deployment`, `ServiceAccount`, `ConfigMap`, optional `CronJob`, and optional `NetworkPolicy`), so multiple releases run side-by-side cleanly in `ate-system`.

### 1. Single GitHub Organization (all repos share one scale set)

Point `provider.github.registrationUrl` at your organization URL instead of a repository URL, and scope access with `runnerGroup`:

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

To offer multiple runner profiles inside the same organization (for example `bazel-runners` vs `rust-runners`), deploy one Helm release per profile with distinct `scaleSetName`, `substrate.atespace`, and `seedRefresh.imageRepo`.

### 2. Multiple repos / orgs sharing one `WorkerPool` (best density)

Multiple repos or organizations can share a single Substrate `WorkerPool` and HPA while keeping **separate credentials, `atespace`s, golden snapshots, and `EgressPolicy` allowlists**:

- **Release 1** (e.g. `runner-repo-a`): sets `workerPool.enabled: true` and `hpa.enabled: true` on `substrate-ci-runners/ci-runners`.
- **Release 2** (e.g. `runner-repo-b`): sets `workerPool.enabled: false` and `hpa.enabled: false`, points `workerPool.namespace`, `workerPool.name`, and `workerPool.workloadLabel` at the shared pool, and uses its own `substrate.atespace`, `provider.existingSecret`, `egress`, and `seedRefresh.imageRepo`.

Both controllers emit `ate_ci_runner_actors_desired{pool_namespace, pool}` and `ate_ci_runner_worker_pool_demand{pool_namespace, pool, source}`, so Prometheus Adapter aggregates demand across all releases targeting the same pool (see [`examples/prometheus-adapter-rules.yaml`](../examples/prometheus-adapter-rules.yaml)).

### 3. Strictly isolated per-org / per-repo pools (highest isolation)

For strict multi-tenant isolation, give each Helm release its own `workerPool.namespace`, `workerPool.name`, `workerPool.workloadLabel`, `substrate.atespace`, and `networkPolicy.mode: kubernetes` (or `cilium`). Worker pods in each namespace cannot share host memory or network reachability with any other tenant's pool.
