# Go

[Warmup](warm.sh) downloads modules to `/go-cache/mod` and compiles packages and tests into `/go-cache/build` with `go test -run=^$ ./...` (compiles without running tests).

- **`TestMain` and package initializers run at warmup.** `-run=^$` still starts each test binary. If this code needs a service or a secret, warmup can fail.
- **Toolchain:** the [Dockerfile](Dockerfile) installs Ubuntu 24.04's `golang-go` package (Go 1.22).

To build and install, follow [Run a stack example](../../README.md#run-a-stack-example) with [values.yaml](values.yaml) and the image name `ghcr.io/example-org/hello/go-test:main`.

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
          go test ./...
```

## Remote session

[Add sessions to the release](../../docs/providers.md#add-sessions-to-a-release) and set the server and token. Then run this from the application worktree:

```bash
ate-ci-runner exec -- go test ./...
```
