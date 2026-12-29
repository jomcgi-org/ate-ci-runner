# Rust + Cargo

Start with a Rust library (`cargo new --lib hello --edition 2021`). Run
`cargo generate-lockfile`, commit `Cargo.lock` and ignore `target/`. The
[Dockerfile](Dockerfile) installs Rust and Cargo 1.85.

[Warmup](warm.sh) fetches locked crates into `/cargo` and compiles the tests
without running them. The snapshot keeps `/ws/target` alongside the checkout.

[Build and install](../../README.md#run-a-stack-example) from this directory
with [values.yaml](values.yaml). Use `ghcr.io/example-org/hello/rust-cargo:main`
as the image name, replacing `example-org/hello` with your public repository.

## GitHub Actions

Test the event commit in the warm checkout:

```yaml
jobs:
  test:
    runs-on: rust-cargo
    permissions: {}
    steps:
      - working-directory: /ws
        run: |
          git fetch --depth=1 origin "$GITHUB_SHA"
          git checkout --detach FETCH_HEAD
          cargo test --locked
```

## Remote session

With the [second release](../../README.md#run-a-stack-example) running, try
your local changes from the application worktree:

```bash
ate-ci-runner exec -- cargo test
```
