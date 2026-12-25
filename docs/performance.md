# Performance & Measured Restore Latency

`ate-ci-runner` restores ephemeral CI runners from **Agent Substrate** golden snapshots and incremental `Tag` snapshots. How fast a job starts depends heavily on **snapshot filesystem size**, **local node cache warmth**, and whether a **standby pool** (`runners.min > 0`) absorbs restore latency off the job critical path.

Sub-second restores (`~390ms` p50) are real for compact memory snapshots (base OS + runner + small workspace). Once a snapshot carries multi-gigabyte filesystem state on host-backed `DurableDir` volumes (for example a 14 GiB Bazel output base and repository cache), restore time moves into the **10–20s median** range on warm nodes and **1–4 minutes at p95/p99** on cold-node object-store downloads.

## Measured comparison

Measurements below come from a live multi-node Kubernetes (`k3s`) cluster running Agent Substrate gVisor (`systrap`) worker pools backed by in-cluster S3-compatible object storage (Garage), collected over 14 days of Prometheus histograms (`n = 1,123` spawns), untruncated controller logs (`n = 107` spawns on the active pod), and `atelet` phase counters (`n = 102` restores across two worker nodes).

| Scenario | Sample | Job-facing wait | Spawn / restore p50 | p95 | p99 | Mean | Notes |
|---|---:|---:|---:|---:|---:|---:|---|
| **Cold Kubernetes pod** (no snapshot) | Live pool pods + warm log | Pod start + full toolchain warm | 1–19s pod Ready + cold build warm | — | — | — | Pod `created -> Ready` takes 1–19s on warm nodes (longer on cold image pull or node scale-up), plus cold JVM/toolchain/repo warmup (~29 min for a full cold Bazel monorepo warm) |
| **Warm base image / small snapshot** (`runners.min: 0`) | `n = 214` (9 pods, 14d Prom) | Same as restore | **0.39s** | **23.4s** | >30s* | **3.4s** | 70% under 500ms, 78% under 1s; only 1.4% over 30s (cold-node fetch tail) |
| **14 GiB Bazel `DurableDir` snapshot** (on-demand, 14d Prom) | `n = 909` (22 pods, 14d Prom) | Same as restore | **17.5s** | >30s* | >30s* | **31.7s** | 0% under 2s; 28.6% over 30s (why histogram buckets now extend to 300s) |
| **14 GiB Bazel `DurableDir` snapshot** (exact controller logs) | `n = 107` (active pod) | Same as restore | **11.5s** | **125.9s** | **259.4s** | **31.5s** | Min 2.74s, p90 62.8s, max 266.3s across four tag generations |
| **Standby pool on 14 GiB snapshot** (`runners.min: 4`, `warmWorkers: 4`) | `n = 105` jobs | **~0s** (up to `runners.min`) | 11.5s (background refill) | 125.9s (background refill) | 259.4s (background refill) | 31.5s | 105 / 105 observed jobs claimed an already-warm standby runner; bursts above `runners.min` fall back to the on-demand curve |

\* Prior to extending `ate_ci_runner_spawn_duration_seconds` buckets to `300s`, Prometheus buckets stopped at `30s`, clipping p95/p99 on large snapshots.

## Why ~400ms becomes ~12–20s (and up to ~260s) on large filesystem state

Agent Substrate's `atelet` breaks each actor restore into six phases (`ate_actor_restore_duration_seconds`):

```mermaid
flowchart LR
  A["manifest_fetch<br/>(45–142 ms)"] --> B["download<br/>(0 s cache hit /<br/>5–91 s avg /<br/>up to ~250 s cold)"]
  B --> C["oci_unpack<br/>(6 ms warm /<br/>6.6 s cold)"]
  C --> D["sandbox_assets +<br/>volume_mount<br/>(1–6 ms)"]
  D --> E["worker_restore<br/>(6.7 s NVMe /<br/>33.2 s contended)"]
```

Measured phase averages on the same 14 GiB Bazel `ActorTemplate` (`bazel-rbe-gs-89f6da386399`) across two worker nodes:

| `atelet` restore phase | Warm NVMe node (`worker-2`, `n = 60`) | Cold-cache / I/O-contended node (`worker-1`, `n = 42`*) | What happens |
|---|---:|---:|---|
| `manifest_fetch` | 0.045s | 0.142s | Fetch snapshot manifest metadata |
| `download` | 5.15s | 90.95s | 0s on local `/var/lib/ate/snapshot-cache` hit; full object-store download on tag rotation or cache eviction |
| `oci_unpack` | 0.006s | 6.56s | Unpack base container rootfs layers when not cached on node |
| `sandbox_assets` | 0.001s | 0.006s | Link sandbox runtime assets |
| `volume_mount` | 0.000s | 0.000s | Bind-mount prepared directories |
| `worker_restore` | 6.66s | 33.20s (`n = 32`) | gVisor memory restore + hydrating the 14 GiB `DurableDir` filesystem state |
| **`total`** | **11.86s** | **117.85s** | End-to-end `atelet` restore time across all attempts |

\* On `worker-1`, 10 of 42 restore attempts aborted before entering `worker_restore`, so `worker_restore` is averaged over the 32 attempts that reached gVisor restore while `download` and `total` average all 42 attempts. Because of the different denominators, the conditional phase means sum to 130.86s while the unconditional `total` mean is 117.85s.

Two mechanics dominate once snapshots grow past a few hundred MiB:

1. **Filesystem hydration (`worker_restore`)** — Restoring memory pages alone takes hundreds of milliseconds. Hydrating a 14 GiB `DurableDir` tree with tens of thousands of files onto `/var/lib/ate` adds **6–15s** on quiet NVMe and **30s+** when multiple restores contend for disk I/O.
2. **Cold-node object-store fetch (`download`)** — Whenever `tagRefresh` promotes a new tag or a runner lands on a node whose local snapshot cache evicted that tag, `atelet` downloads the full 14 GiB artifact over the network before gVisor starts. Concurrent downloads and unpacks saturate disk I/O and drive the **126s p95 / 259s p99** tail.

## How standby pools, tag rotation, and eviction interact

### Standby pools (`runners.min`)

For large snapshots, set `runners.min` to cover typical concurrent job bursts while leaving headroom below `runners.max` for burst jobs and `tagRefresh` maintenance actors:

```yaml
runners:
  min: 4
  max: 7
  perWorker: 1
  warmWorkers: 4
  spawnTimeout: 300s

workerPool:
  protectBusyPods: true

tagRefresh:
  keepTags: 1
  coldQueue:
    enabled: true
    # Include the 4 standby runners plus 1 active burst runner so refreshes run
    # whenever >= 2 of 7 slots are free.
    maxIdleRunners: 5
    # Refresh anyway once the newest ready tag reaches 45m so sustained load
    # cannot starve cache freshness.
    maxTagAge: "45m"
```

- Pre-warmed actors are already restored, listening on the CI queue, and claim incoming jobs immediately (**~0s** restore wait on the critical path).
- When a standby claims a job, the controller reserves replacement slots atomically and spawns replacements concurrently in the background (bounded by `--max-concurrent-spawns`, default `4`).
- `workerPool.protectBusyPods: true` ensures HPA/KEDA scale-downs evict idle worker pods before pods hosting active jobs or warm standbys.

### Tag rotation and lazy standby recycling

When `tagRefresh` promotes a new verified tag, replacing every standby runner at once would trigger simultaneous multi-gigabyte downloads on every worker node. Instead:

- `tagRefresh` creates a staging tag, verifies `/healthz` on a temporary restore actor, and promotes the public `TagPrefix` tag only after verification passes.
- The controller's background reaper recycles **at most one** stale idle standby runner per `reapInterval` (skipping while any spawn or delete is in flight), letting the local node snapshot cache warm incrementally without stalling active PR bursts.
- When idle standbys fill every `runners.max` slot and a maintenance or verify actor needs one, the reaper deletes the oldest idle standby, at most one per `reapInterval`, and refills the slot after the actor exits. It never deletes busy runners.
- When an active actor runs under another sandbox runtime than the newest tag (for example after a gVisor upgrade), `tagRefresh` refreshes even if the revision is unchanged or the pool is busy. Until then, runners restore only the root filesystem, not memory. Verification rejects a staging tag whose restored actor reports a different sandbox runtime.

### Node disk pressure and cache eviction

Each active 14 GiB runner plus `/var/lib/ate/snapshot-cache` uses substantial node disk (66–73 GiB observed per worker node with two to four active runners). If disk pressure causes `atelet` to evict a still-active tag from its local cache, the next restore drops from a ~11s warm restore back to a 90–250s cold download.

Recommended guardrails for multi-gigabyte snapshots:

- **`runners.spawnTimeout: 300s`** (or above expected p99 cold-node download time) so slow cold-node restores finish instead of timing out, rolling back, and retrying in a thrashing loop.
- **`tagRefresh.keepTags: 1`** to bound object-store and local cache retention on large snapshots while still protecting any tag referenced by a live actor.
- **`tagRefresh.coldQueue`** with `maxIdleRunners >= runners.min` and a non-zero `maxTagAge` (see example above) so periodic refreshes avoid contending with peak CI concurrency without deadlocking behind standby runners or starving freshness under sustained load.
- **`tagRefresh.preflight`** checks on `ate_filesystem_available_bytes`, root filesystem free ratio, and I/O stall pressure (`container_pressure_io_stalled_seconds_total`) so maintenance checkpoints skip cleanly instead of pushing a node into disk thrashing.

## Observing spawn latency in Prometheus

`ate_ci_runner_spawn_duration_seconds` uses buckets `{0.1, 0.25, 0.5, 1, 2, 5, 10, 20, 30, 60, 120, 180, 300}` seconds:

```promql
# p50 / p95 / p99 end-to-end spawn duration over 24h
histogram_quantile(0.50, sum by (le) (increase(ate_ci_runner_spawn_duration_seconds_bucket[24h])))
histogram_quantile(0.95, sum by (le) (increase(ate_ci_runner_spawn_duration_seconds_bucket[24h])))
histogram_quantile(0.99, sum by (le) (increase(ate_ci_runner_spawn_duration_seconds_bucket[24h])))
```

Pair this with `ate_actor_restore_duration_seconds` from `atelet` to separate local `worker_restore` time from object-store `download` misses.
