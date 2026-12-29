# Scaling, multiple repositories and GitHub organizations

## Sizing

The chart derives the WorkerPool pod limits and HPA bounds from five `runners` fields:

```yaml
runners:
  cpu: "2"          # per-job sandbox CPU ("500m", "2", "4")
  memory: 4Gi       # per-job sandbox RAM ("512Mi", "4Gi", "8Gi")
  max: 8            # max concurrent CI jobs
  perWorker: 2      # jobs packed per gVisor worker pod
  warmWorkers: 1    # idle ~12MiB host pods kept warm for fast restores
```

| Derived value | Formula | With the values above |
|---|---|---|
| WorkerPool pod CPU limit | `perWorker × runners.cpu + 1` | `5` |
| WorkerPool pod memory limit | `perWorker × runners.memory + 2Gi` | `10Gi` |
| HPA `minReplicas` | `runners.warmWorkers` | `1` |
| HPA `maxReplicas` | `ceil(runners.max / runners.perWorker)`, at least `minReplicas` | `4` |

Without an autoscaler, the pool has `max(1, runners.warmWorkers)` replicas, unless you set `workerPool.replicas`. To scale to zero, use KEDA with `warmWorkers: 0`.

Override `workerPool.resources.limits`, `hpa.minReplicas` or `hpa.maxReplicas` only for a shared pool or mixed workloads.

## Topologies

Each Helm release deploys one controller. The default `atespace` and the actor and template prefixes include the release name.

### One GitHub organization

Set `provider.github.registrationUrl` to the organization URL and limit access with `runnerGroup`:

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

Every repository that the runner group permits can use these runners and their egress rules. An organization's `default` group can permit all repositories. If `egress.httpRules` or `egress.httpsRules` reach internal services, create a runner group for trusted repositories only and set `runnerGroup` to it.

The controller and `doctor` warn if an organization URL, the `default` group and internal egress rules occur together.

### Several repositories or organizations on one `WorkerPool`

Releases can share one `WorkerPool` and HPA, and keep separate credentials, atespaces, snapshots and egress policies.

- **The release that owns the pool** (for example `runner-repo-a`) sets `workerPool.enabled: true` and `hpa.enabled: true`. Its `hpa.maxReplicas` covers the total concurrency of all releases on the pool.
- **Each other release** (for example `runner-repo-b`) sets `workerPool.enabled: false` and `hpa.enabled: false`. It points `workerPool.namespace`, `workerPool.name` and `workerPool.workloadLabel` at the shared pool. It has its own `provider.existingSecret`, `egress` and `seedRefresh.imageRepo`.

Configure every release that shares the pool:

- **Version:** run `v0.6.0` or later everywhere, and upgrade together. Older releases lack the `atespace` and `scale_set` metric labels and overwrite the deletion cost of the busy leases.
- **Scaling metrics:** let Prometheus scrape every release. The default KEDA query adds the runners and `tagRefresh` maintenance actors of all releases, counts each once, and divides by `runners.perWorker`.
- **HPA rule:** the active rule in [`examples/prometheus-adapter-rules.yaml`](../examples/prometheus-adapter-rules.yaml) is Option A, for one release per pool. For a shared pool, switch to the commented Option B query. Set its divisor to `runners.perWorker`; the example uses `2`.
- **Scale-down protection:** set `workerPool.protectBusyPods: true`. Each atespace holds its own expiring busy lease on a worker pod. An idle release in another atespace cannot mark that pod as free.
- **Cold-queue gate:** set `tagRefresh.coldQueue.prometheusUrl` (default: `tagRefresh.preflight.prometheusUrl`) to count the runners of other atespaces. Without Prometheus, the gate counts only its own release.
- **Idle threshold:** include the `runners.min` standbys of all releases in `maxIdleRunners`.
- **Shared atespace:** set `tagRefresh.coldQueue.countAllActors: true`, because the Prometheus count excludes the gate's own atespace.
- **Prometheus egress:** with `networkPolicy.mode` set, allow Prometheus in `networkPolicy.kubernetes.tagRefreshExtraEgress` or `networkPolicy.cilium.tagRefreshExtraEgress`.

`ate_ci_runner_capacity_exhausted_total{reason}` counts the times that jobs waited for a slot. `max_runners` means that the release reached `runners.max`. `worker_pool` means that the pool had no free worker: raise the maximum pool size or lower the demand.

### One pool per organization or repository

Give each release its own `workerPool.namespace`, `workerPool.name` and `workerPool.workloadLabel`, and set `networkPolicy.mode` to `kubernetes` or `cilium`.

Worker pods of different tenants can still run on the same node and share its kernel and memory. To isolate hosts too, give each tenant a dedicated node pool, or use `workerPool.nodeSelector`, `workerPool.nodeAffinity` and `workerPool.tolerations` with node taints.
