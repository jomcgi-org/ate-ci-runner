# Scaling, Multiple Repositories & GitHub Organizations

## Simple 5-field sizing model

Configure per-job size and concurrency once under `runners:` using standard Kubernetes units — the chart auto-derives WorkerPool pod limits and HPA bounds for you:

```yaml
runners:
  cpu: "2"          # per-job sandbox CPU ("500m", "2", "4")
  memory: 4Gi       # per-job sandbox RAM ("512Mi", "4Gi", "8Gi")
  max: 8            # max concurrent CI jobs
  perWorker: 2      # jobs packed per gVisor worker pod
  warmWorkers: 1    # idle ~12MiB host pods kept warm for fast restores (0 = scale to zero)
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

Every repository that the runner group permits can use these runners and their egress rules. The `default` group of an organization can permit all repositories. If `egress.httpRules` or `egress.httpsRules` reach internal services, create a runner group for trusted repositories only and set `runnerGroup` to it. The controller logs a warning at startup, and `doctor` reports `warn`, when an organization URL, the `default` group, and internal egress rules occur together.

### 2. Multiple repos / orgs sharing one `WorkerPool` (best density)

Multiple repos or organizations can share a single Substrate `WorkerPool` and HPA while keeping **separate credentials, `atespace`s, golden snapshots, and `EgressPolicy` allowlists**:

- **Release 1** (e.g. `runner-repo-a`): sets `workerPool.enabled: true`, `hpa.enabled: true`, and sets `hpa.maxReplicas` to cover total concurrency across all releases sharing the pool.
- **Release 2** (e.g. `runner-repo-b`): sets `workerPool.enabled: false` and `hpa.enabled: false`, points `workerPool.namespace`, `workerPool.name`, and `workerPool.workloadLabel` at the shared pool, and uses its own `provider.existingSecret`, `egress`, and `seedRefresh.imageRepo`.

**Scaling.** Each controller labels its metrics with `atespace` and `scale_set`. The default KEDA query and [`examples/prometheus-adapter-rules.yaml`](../examples/prometheus-adapter-rules.yaml) add the runners and `tagRefresh` maintenance actors of all releases, then divide by `runners.perWorker`. Releases that share an atespace report the actors of each other as external actors; the query counts those once. With `perWorker: 2`, two releases that need one runner each share one worker pod. Prometheus must scrape every release.

**Scale-down protection.** Set `workerPool.protectBusyPods: true` in **every** release that shares the pool. Each release holds its own expiring busy lease on a worker pod, so an idle release does not mark a pod as free while another release uses it. If a controller stops, its leases expire.

**Cold-queue gate.** Set `tagRefresh.coldQueue.prometheusUrl` (default: `tagRefresh.preflight.prometheusUrl`) to count the runners of all releases. `maxIdleRunners` must then include the `runners.min` standbys of all releases. If Prometheus is unavailable, the gate counts the runners of its own release. The Prometheus count leaves out the own atespace; if several releases share it, set `tagRefresh.coldQueue.countAllActors: true` to count all of their actors directly from Substrate. With `networkPolicy.mode` set, allow egress to Prometheus in `networkPolicy.kubernetes.tagRefreshExtraEgress` or `networkPolicy.cilium.tagRefreshExtraEgress`.

**Capacity.** `ate_ci_runner_capacity_exhausted_total{reason}` counts the times that jobs waited for a slot. `max_runners` means that the release reached `runners.max`. `worker_pool` means that the shared pool had no free worker, so raise the maximum pool size or lower the total demand.

**Upgrade to v0.6.0.** Upgrade all releases that share a pool together. Series from older controllers have no `atespace` and `scale_set` labels, so the query counts several older releases as one and the pool can be too small. Older controllers also overwrite the deletion cost that the busy leases protect.

### 3. Strictly isolated per-org / per-repo pools (highest isolation)

Give each Helm release its own `workerPool.namespace`, `workerPool.name`, `workerPool.workloadLabel`, and `networkPolicy.mode: kubernetes` (or `cilium`). Worker pods in each namespace cannot share host memory or network reachability with any other tenant's pool.
