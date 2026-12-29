# Go tests

Run `go mod init example.org/hello` with Go 1.22 and add `hello_test.go`:

```go
package hello

import "testing"

func TestHello(t *testing.T) { t.Log("hello") }
```

[Warmup](warm.sh) downloads modules into `/go-cache/mod`. `go test -run=^$ ./...`
compiles packages and tests into the build cache at `/go-cache/build` without
selecting any tests. Package initializers and `TestMain` can still run.

[Build and install](../../README.md#run-a-stack-example) from this directory
with [values.yaml](values.yaml). Use `ghcr.io/example-org/hello/go-test:main`
as the image name, replacing `example-org/hello` with your public repository.

## GitHub Actions

Test the event commit in the warm checkout:

```yaml
jobs:
  test:
    runs-on: go-test
    permissions: {}
    steps:
      - working-directory: /ws
        run: |
          git fetch --depth=1 origin "$GITHUB_SHA"
          git checkout --detach FETCH_HEAD
          go test ./...
```

## Remote session

With the [second release](../../README.md#run-a-stack-example) running, try
your local changes from the application worktree:

```bash
ate-ci-runner exec -- go test ./...
```
