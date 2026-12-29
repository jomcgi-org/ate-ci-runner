# ate-ci-runner

`ate-ci-runner` restores pre-warmed [Agent Substrate](https://ate.dev) gVisor snapshots for ephemeral CI jobs and sticky remote sessions. It runs on vanilla Agent Substrate `v1.0.1+`; the default worker image is `v1.1.0`.

| `provider.type` | Work comes from | Sandbox lifetime | What stays warm |
|---|---|---|---|
| `github` | GitHub Actions Runner Scale Set | One job | Files and processes in the snapshot |
| `webhook` | `POST /v1/jobs` | One job | Files and processes in the snapshot |
| `remote` | `ate-ci-runner exec` in a local git worktree | One session, many commands | The snapshot, plus outputs and daemons of earlier commands |

## What stays warm by build tool

A shell script warms the workspace at the head of `main`. All three modes can fork the resulting snapshot.

| Stack | Warmed state | Git ignores and caveats |
|---|---|---|
| [Bazel](examples/bazel-values.yaml) | Bazel server with its analysis graph, `/bazel-out`, `/bazel-install` | Reuse the startup flags in `WARMUP_CMD` to connect to the warm server. |
| [Rust + Cargo](examples/rust-cargo/) | `/cargo`, `/ws/target` with compiled tests | Ignore `target/`. Commit `Cargo.lock`. |
| [Node.js + pnpm](examples/node-pnpm/) | `/pnpm-store`, `/ws/node_modules`, build outputs | Ignore `node_modules/` and `dist/`. Reinstall after a lockfile change. |
| [Go](examples/go-test/) | `/go-cache/mod`, `/go-cache/build` | Package initializers and `TestMain` run at warmup. |
| [PostgreSQL + pytest](examples/postgres-integration/) | Running server, `/pgdata`, `/uv-cache`, `/ws/.venv` | Ignore `.venv/`. |

The stack examples' warm scripts and the `exec` sync run `git clean -fd`, which deletes build outputs that Git does not ignore. Put writable caches in `durableDirs` and shared read-only toolchains in [`imageVolumes`](docs/cli.md#volumes).

Other examples: [incremental tags](examples/incremental-tags-values.yaml), [generated Bazel manifests with KEDA](examples/generated-bazel-values.yaml), [microVM workers](examples/microvm-values.yaml).

## Install and verify

### Prerequisites

1. Kubernetes with `PodCertificate` and `ClusterTrustBundle` projected volumes.
2. Agent Substrate in `ate-system`, with `GOLDEN_SNAPSHOT_MODE_ENABLED` and the `gvisor-default` sandbox class.
3. SPIFFE IDs in `ingressAllowedSPIFFEIDs` of `atenet-router`, which is empty by default. Add the controller's ServiceAccount. If `tagRefresh.enabled` is true, also add `tagRefresh.serviceAccountName` (default `ate-client`):

   ```text
   spiffe://<cluster-trust-domain>/ns/ate-system/sa/<controller-sa>
   spiffe://<cluster-trust-domain>/ns/ate-system/sa/ate-client
   ```

   `<controller-sa>` is `ate-ci-runner` for a release of that name, and `<release>-ate-ci-runner` for most others.
4. Access to the atespace. `seedRefresh.enabled: true` creates the atespace and grants the controller `editor`, if its own ServiceAccount (default `ate-client`) is an atespace admin. Otherwise, create the atespace and an `AccessPolicy` that grants `editor` to `user:system:serviceaccount:ate-system:<controller-sa>`.
5. A ready `WorkerPool` and golden template. Set `workerPool.enabled` and `seedRefresh.enabled`, or point `substrate.atespace` and `substrate.templatePrefix` at existing ones.

### Install the chart

This example installs Bazel runners from a checkout of this repository:

1. [Build and push a Bazel seed image](examples/bazel-seed/).
2. Create the Secret `github-app-runner-secret` in `ate-system` with GitHub App credentials (`client-id`, `installation-id`, `private-key`) or a PAT (`token`).
3. Set up the [Prometheus Adapter rules](examples/prometheus-adapter-rules.yaml), which the example's HPA needs.
4. Install the signed chart. Each [release](https://github.com/jomcgi-org/ate-ci-runner/releases) pins its controller image by digest.

```bash
export CHART_VERSION=0.9.0
helm upgrade --install ate-ci-runner \
  oci://ghcr.io/jomcgi-org/charts/ate-ci-runner --version "${CHART_VERSION}" \
  --namespace ate-system \
  -f examples/bazel-values.yaml \
  --set seedRefresh.imageRepo=my-org/my-repo/bazel-seed \
  --set provider.github.registrationUrl=https://github.com/my-org/my-repo \
  --set doctor.testHook.enabled=true
```

After `seedRefresh` creates the template, run the [`doctor`](docs/cli.md#doctor) checks:

```bash
helm test ate-ci-runner --namespace ate-system
```

To run jobs without a GitHub App, use the [webhook provider](docs/providers.md#webhook-jobs). It also needs a seed image.

### Run a stack example

The Rust, Node.js, Go and PostgreSQL examples expect a public GitHub repository and a public seed image. Name the GitHub App Secret `ci-runners-github-app`. In the example's `values.yaml`, replace `example-org/hello`. Set `CHART_VERSION` as above, then run this from the example directory:

```bash
image="ghcr.io/example-org/hello/$(basename "$PWD"):main"   # must match seedRefresh.imageRepo
docker build -t "$image" .
docker push "$image"
helm upgrade --install ate-ci-runner \
  oci://ghcr.io/jomcgi-org/charts/ate-ci-runner --version "${CHART_VERSION}" \
  --namespace ate-system -f values.yaml
```

Before you send a job, wait for `tagRefresh` to publish its first verified tag. **The base template alone has an empty `/ws`.**

To use the same snapshots from a local worktree, [install a second release](docs/providers.md#install-a-second-release).

## Measured latency

On one k3s cluster, small snapshots had a spawn p50 of 0.39s. Snapshots of 14 GiB had a p50 of 17.5s in Prometheus. Controller logs from one pod gave a p50 of 11.5s, a p95 of 126s and a p99 of 259s. With four standby runners, 105 of 105 jobs claimed a restored standby with `~0s` wait, while refills took the on-demand time in the background. See [performance](docs/performance.md).

## Trust boundaries

- **Warm from a protected branch only.** Every fork inherits what the warm script leaves in files and memory.
- **Jobs cannot change the snapshot.** The first `/dispatch` or `/exec` permanently locks `/warm` in that actor.
- **Give PR runners read-only cache egress.** Allow writable caches only in `tagRefresh.egress`.
- **Keep credentials and production data out of snapshots, images, warm scripts and fixtures.** Every fork can read them.

## Reference

- [CLI and operator features](docs/cli.md)
- [Providers](docs/providers.md): webhook jobs, remote sessions, HTTP API
- [Performance](docs/performance.md) and [scaling](docs/multi-repo.md)
- [Security](SECURITY.md): privileges and artifact verification
- [Rendered manifests](docs/rendered/), checked in CI
- Seed image sources: [Ubuntu 24.04](seed/base.Dockerfile) and [Wolfi](seed/apko.yaml)

## License

[Apache License 2.0](LICENSE)
