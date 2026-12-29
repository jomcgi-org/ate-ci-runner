# Performance and measured restore latency

Job start time depends on snapshot size, the node's snapshot cache and standby runners.

## Measured comparison

The data covers 14 days ending in December 2026 on one k3s cluster with gVisor (`systrap`) workers and in-cluster object storage (Garage): Prometheus histograms, logs of the active controller pod, and `atelet` counters from two nodes.

| Cohort | Sample | Job wait for a sandbox | Spawn p50 | p95 | p99 | Mean | Distribution |
|---|---:|---|---:|---:|---:|---:|---|
| Base image or small snapshot (`runners.min: 0`), Prometheus | `n = 214` (9 pods) | Same as spawn | 0.39s | 23.4s | >30s* | 3.4s | 70% under 500ms, 78% under 1s, 1.4% over 30s (cold-node fetches) |
| 14 GiB Bazel `DurableDir` snapshot, Prometheus | `n = 909` (22 pods) | Same as spawn | 17.5s | >30s* | >30s* | 31.7s | None under 2s, 28.6% over 30s |
| 14 GiB Bazel `DurableDir` snapshot, controller logs | `n = 107` (1 pod) | Same as spawn | 11.5s | 125.9s | 259.4s | 31.5s | Min 2.74s, p90 62.8s, max 266.3s, across four tag generations |
| Standby pool on the 14 GiB snapshot (`runners.min: 4`, `warmWorkers: 4`) | `n = 105` jobs | ~0s (up to `runners.min`) | n/a | n/a | n/a | n/a | 105 of 105 jobs claimed a restored standby; refills follow the on-demand spawns above |

`ate_ci_runner_spawn_duration_seconds` measures from `CreateActor` until the agent accepts the dispatch.

\* The Prometheus buckets stopped at 30s during the measurement. They now go up to 300s.

Baseline without a snapshot: a pod took 1 to 19s from created to Ready on warm nodes, and a full cold Bazel monorepo warmup took about 29 minutes. Image pulls and node scale-ups add to the pod time.

## Where restore time goes

Agent Substrate's `atelet` reports each restore in six phases (`ate_actor_restore_duration_seconds`). These are the phase means for one 14 GiB Bazel `ActorTemplate` on two worker nodes:

| `atelet` restore phase | Warm NVMe node (`worker-2`, `n = 60`) | Cold-cache, I/O-contended node (`worker-1`, `n = 42`*) | What happens |
|---|---:|---:|---|
| `manifest_fetch` | 0.045s | 0.142s | Fetches snapshot manifest metadata |
| `download` | 5.15s | 90.95s | Fetches the snapshot from object storage; 0s on a local cache hit |
| `oci_unpack` | 0.006s | 6.56s | Unpacks base rootfs layers that the node has not cached |
| `sandbox_assets` | 0.001s | 0.006s | Links sandbox runtime assets |
| `volume_mount` | 0.000s | 0.000s | Bind-mounts prepared directories |
| `worker_restore` | 6.66s | 33.20s (`n = 32`) | Restores gVisor memory and hydrates the 14 GiB `DurableDir` |
| **`total`** | **11.86s** | **117.85s** | End to end, all attempts |

\* On `worker-1`, 10 of 42 attempts aborted before `worker_restore`. The `worker_restore` mean covers the other 32, and the `download` and `total` means cover all 42, so the phase means do not sum to `total`.

Two phases dominate for large snapshots:

- **`worker_restore`:** hydrating a 14 GiB `DurableDir` adds 6 to 15s on quiet NVMe, and more than 30s when several restores contend for disk I/O.
- **`download`:** a node without the tag in its cache fetches the full snapshot before gVisor starts. Concurrent downloads and unpacks saturate disk I/O and cause the 126s p95 and 259s p99.

## Standby pools, tag rotation and eviction

### Standby pools (`runners.min`)

Standbys follow GitHub queue demand, so `runners.min` applies only to `provider.type: github`. For large snapshots, set it to cover typical concurrent jobs. Jobs beyond the standbys wait for an on-demand restore. Leave room below `runners.max` for bursts and `tagRefresh` maintenance actors:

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
    # 4 standbys plus 1 burst runner: refresh while >= 2 of 7 slots are free.
    maxIdleRunners: 5
    maxTagAge: "45m"   # refresh anyway at this tag age
```

- **Refill:** when a job claims a standby, the controller reserves replacement slots atomically. It spawns the replacements concurrently in the background, up to `--max-concurrent-spawns` (default `4`).
- **Scale-down:** `workerPool.protectBusyPods: true` makes HPA and KEDA evict idle worker pods before pods that host active jobs or standbys.

### Tag rotation and lazy standby recycling

The controller avoids simultaneous multi-gigabyte downloads after a new tag:

- **Recycling:** the reaper recycles at most one stale idle standby per `reapInterval`, and none while a spawn or delete is in flight.
- **Yielding:** idle standbys can fill every `runners.max` slot while a maintenance or verify actor needs one. The reaper then deletes the oldest idle standby, at most one per `reapInterval`, and refills the slot after the actor exits. It spares busy runners.
- **Runtime drift:** an active actor can run under a different sandbox runtime from the newest tag, for example after a gVisor upgrade. `tagRefresh` then refreshes even if the revision is unchanged or the pool is busy. Until then, runners restore only the root filesystem, without memory. Verification rejects a staging tag whose restored actor reports a different sandbox runtime.

### Node disk pressure and cache eviction

Active 14 GiB runners and `/var/lib/ate/snapshot-cache` used 66 to 73 GiB per worker node with two to four active runners. Under disk pressure, `atelet` can evict a tag that is still in use from its local cache. The next restore then takes a 90 to 250s cold download, where a warm restore takes about 11s.

For multi-gigabyte snapshots, set:

- **`runners.spawnTimeout: 300s`**, or above your p99 cold-node download time. With a shorter timeout, slow restores time out, roll back and retry in a loop.
- **`tagRefresh.keepTags: 1`** limits object-store and local cache use. A tag that a live actor references is still kept.
- **`tagRefresh.coldQueue`** keeps refreshes away from peak CI load. Set `maxIdleRunners` to at least `runners.min`, or standby runners block every refresh. Set a non-zero `maxTagAge`, or sustained load can block refreshes indefinitely.
- **`tagRefresh.preflight`** skips a refresh if a Prometheus check finds too little headroom. Check `ate_filesystem_available_bytes`, the root filesystem free ratio and I/O stall pressure (`container_pressure_io_stalled_seconds_total`).

## Observing spawn latency in Prometheus

```promql
# p50 spawn duration over 24h; use 0.95 or 0.99 for the tail
histogram_quantile(0.50, sum by (le) (increase(ate_ci_runner_spawn_duration_seconds_bucket[24h])))
```

Use `ate_actor_restore_duration_seconds` from `atelet` to separate `worker_restore` time from `download` misses.
