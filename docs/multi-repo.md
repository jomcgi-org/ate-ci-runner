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
| HPA `maxReplicas` | `ceil(runners.max / runners.perWorker)`, at least `minReplicas`. `remote.enabled` adds `remote.max` to `runners.max` | `4` |

Without an autoscaler, the pool has `max(1, runners.warmWorkers)` replicas, unless you set `workerPool.replicas`. To scale to zero, use KEDA with `warmWorkers: 0`.

Override `workerPool.resources.limits`, `hpa.minReplicas` or `hpa.maxReplicas` only for a shared pool or mixed workloads.

## Topologies

Each Helm release deploys one controller. `remote.enabled` adds a second pod for sessions. The default scale set, `atespace`, WorkerPool, and actor and template prefixes include the release name.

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

### Shared `WorkerPool` across repos or orgs

Multiple releases can share a `WorkerPool` and HPA while keeping separate credentials, atespaces, snapshots, and egress policies.

- **Pool owner** (for example `runner-repo-a`): sets `workerPool.enabled: true` and `hpa.enabled: true`, with `hpa.maxReplicas` covering total concurrency across all releases on the pool.
- **Consumer releases** (for example `runner-repo-b`): set `workerPool.enabled: false` and `hpa.enabled: false`, point `workerPool.namespace`, `workerPool.name`, and `workerPool.workloadLabel` at the shared pool, and supply their own `provider.existingSecret`, `egress`, and `seedRefresh.image`.

Requirements for every release sharing the pool:

- **Version:** run `v0.6.0+` everywhere and upgrade together. Older releases lack `atespace` and `scale_set` metric labels and overwrite pod deletion-cost annotations set by busy leases.
- **Scaling metrics:** Prometheus must scrape every release. The default KEDA query sums runners and `tagRefresh` actors across all releases, counts each once, and divides by `runners.perWorker`.
- **HPA rule:** [`examples/prometheus-adapter-rules.yaml`](../examples/prometheus-adapter-rules.yaml) ships with Option A active (single release per pool, without `remote.enabled`). Switch to the commented Option B query and set its divisor to `runners.perWorker` (the example uses `2`).
- **Scale-down protection:** set `workerPool.protectBusyPods: true` in the consumer releases. The pool owner has it by default with HPA or KEDA. Each atespace holds its own expiring busy lease on a worker pod, so an idle release in another atespace cannot mark that pod free.
- **Cold-queue gate:** set `tagRefresh.coldQueue.prometheusUrl` (default: `tagRefresh.preflight.prometheusUrl`) to count runners in other atespaces. Without Prometheus, the gate counts only its own release.
- **Idle threshold:** include all releases' `runners.min` standbys in `maxIdleRunners`.
- **Shared atespace:** set `tagRefresh.coldQueue.countAllActors: true` (the default with `remote.enabled`), since the Prometheus query excludes the gate's own atespace.
- **Prometheus egress:** with `networkPolicy.mode` set, allow Prometheus in `networkPolicy.kubernetes.tagRefreshExtraEgress` or `networkPolicy.cilium.tagRefreshExtraEgress`.

`ate_ci_runner_capacity_exhausted_total{reason}` counts job slot waits: `max_runners` means the release hit `runners.max`, and `worker_pool` means the pool had no free worker.

### One pool per organization or repository

The defaults give each release its own pool and pool namespace. Set `networkPolicy.mode` to `kubernetes` or `cilium`.

Worker pods of different tenants can still run on the same node and share its kernel and memory. To isolate hosts too, give each tenant a dedicated node pool, or use `workerPool.nodeSelector`, `workerPool.nodeAffinity` and `workerPool.tolerations` with node taints.
