# Node.js + pnpm

[Warmup](warm.sh) runs `pnpm install --frozen-lockfile`, `pnpm typecheck` and `pnpm build`. The snapshot keeps `/pnpm-store`, `/ws/node_modules` and the build outputs, such as `/ws/dist`.

- **Ignore `node_modules/` and `dist/` in Git.** Workspace sync deletes untracked files that Git does not ignore.
- **Commit `pnpm-lock.yaml`.** The project needs `typecheck`, `build` and `test` scripts. The [Dockerfile](Dockerfile) installs Node.js 22 and pnpm 10.
- **Reinstall after lockfile changes.** Snapshots hold `main`'s `node_modules`. The CI job below runs `pnpm install --frozen-lockfile`; in a remote session, run it manually.

To build and install, follow [Run a stack example](../../README.md#run-a-stack-example) with [values.yaml](values.yaml) and the image name `ghcr.io/example-org/hello/node-pnpm:main`.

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
          pnpm install --frozen-lockfile
          pnpm build
          pnpm test
```

## Remote session

[Add sessions to the release](../../docs/providers.md#add-sessions-to-a-release) and set the server and token. Then run this from the application worktree:

```bash
ate-ci-runner exec -- pnpm test
```

If your branch changes the lockfile, install first:

```bash
ate-ci-runner exec -- pnpm install --frozen-lockfile
```
