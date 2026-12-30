# Rust + Cargo

[Warmup](warm.sh) fetches crates to `/cargo` and compiles dependencies and tests into `/ws/target` with `cargo test --no-run --locked`.

- **Ignore `target/` in Git.** Workspace sync deletes untracked files that Git does not ignore.
- **Commit `Cargo.lock`.** Warmup fails if it is missing or out of date.
- **Toolchain:** the [Dockerfile](Dockerfile) installs Rust and Cargo 1.85.

To build and install, follow [Run a stack example](../../README.md#run-a-stack-example) with [values.yaml](values.yaml) and the image name `ghcr.io/example-org/hello/rust-cargo:main`.

## GitHub Actions

Test the event commit in the warm checkout:

```yaml
jobs:
  test:
    runs-on: ate-ci-runner   # the full name of the release
    permissions: {}
    steps:
      - working-directory: /ws
        run: |
          git fetch --depth=1 origin "$GITHUB_SHA"
          git checkout --detach FETCH_HEAD
          cargo test --locked
```

## Remote session

[Add sessions to the release](../../docs/providers.md#add-sessions-to-a-release) and set the server and token. Then run this from the application worktree:

```bash
ate-ci-runner exec -- cargo test
```
