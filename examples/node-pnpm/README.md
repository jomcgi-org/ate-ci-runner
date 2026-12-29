# Node.js + pnpm

Use a pnpm 10 project with a committed `pnpm-lock.yaml` and `typecheck`,
`build` and `test` scripts. For example, start with this `package.json`, put
`console.log("hello")` in `hello.js` and run `pnpm install`:

```json
{
  "private": true,
  "scripts": {
    "typecheck": "tsc --noEmit --allowJs --checkJs hello.js",
    "build": "tsc --allowJs --outDir dist hello.js",
    "test": "node hello.js"
  },
  "devDependencies": { "typescript": "5.8.3" }
}
```

[Warmup](warm.sh) installs from the frozen lockfile, checks types and builds.
Ignore `node_modules/` and `dist/` in Git so they survive workspace sync.
The snapshot also keeps the pnpm store at `/pnpm-store`.

[Build and install](../../README.md#run-a-stack-example) from this directory
with [values.yaml](values.yaml). Use `ghcr.io/example-org/hello/node-pnpm:main`
as the image name, replacing `example-org/hello` with your public repository.

## GitHub Actions

Test the event commit in the warm checkout:

```yaml
jobs:
  test:
    runs-on: node-pnpm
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

With the [second release](../../README.md#run-a-stack-example) running, try
your local changes from the application worktree:

```bash
ate-ci-runner exec -- pnpm test
```

If the lockfile changed, run `ate-ci-runner exec -- pnpm install --frozen-lockfile` first.
