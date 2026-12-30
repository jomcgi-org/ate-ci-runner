# cas-pull

`cas-pull` copies the outputs of a remote Bazel build directly from the remote cache (CAS) to your machine. The sandbox does not download them first, so its workspace stays thin.

```text
              ate-ci-runner exec                  remote execution
 your machine ------------------> sandbox: Bazel ------------------> remote cache (CAS)
      ^  ^        .bep.json         |                                      |
      |  +--------------------------+                                      |
      +--------------------------------------------------------------------+
                        cas-pull: bazel-bin/, bazel-testlogs/
```

It is a separate example program. `ate-ci-runner` itself knows nothing about Bazel.

## Install

```bash
go install github.com/jomcgi-org/ate-ci-runner/examples/bazel-seed/cas-pull@<tag>
```

## Use

Your machine needs access to the CAS. Copy this wrapper to your repository, and run it from the root:

```bash
#!/usr/bin/env bash
# Usage: tools/remote-bazel.sh test //app/...
set -uo pipefail
rm -f .bep.json
ate-ci-runner exec --output .bep.json -- bazel "$1" \
  --remote_download_outputs=minimal --build_event_json_file=.bep.json "${@:2}"
code=$?
# Also after a failure, for the logs of failed tests.
if [[ -s .bep.json ]]; then
  cas-pull --bep .bep.json --cas "${BAZEL_CAS_ENDPOINT:?}" || code=$((code ? code : $?))
fi
exit "${code}"
```

- **Startup flags:** add the ones of your [warm script](../warm.sh) before the command, or Bazel restarts its server.
- **`.gitignore`:** add `/.bep.json` and `/bazel-*`, without a slash at the end. Otherwise, `exec` sends the pulled files to the sandbox as local changes.
- **Local Bazel:** if Bazel also runs in the same checkout, `bazel-bin` is a symlink, and `cas-pull` refuses to write through it. Set `--out-dir` to another directory.

A second run transfers nothing for unchanged files that have a digest in the BEP file: `cas-pull` compares their size and SHA-256 digest first.

## What it pulls

| Output in the build event (BEP) file | Local path below `--out-dir` |
|---|---|
| `bazel-out/<config>/bin/<path>` | `bazel-bin/<path>` |
| `bazel-out/<config>/testlogs/<path>`, and the outputs of the last attempt of each test | `bazel-testlogs/<path>` |
| Any other path, such as a source file | The same path. An existing source file with other content is kept, with a warning. |

The defaults are the `default` output group of all completed targets, and all test outputs. If two configurations build the same path with different content, `cas-pull` fails. Choose one target with `--target`.

The BEP file has no permissions. Files downloaded from the CAS get `0755` if they are ELF, Mach-O, or `#!` scripts, and `0644` otherwise (unchanged skipped executables gain execute bits if missing). Files copied by the `ate-ci-runner pull` fallback keep their remote permissions.

## Flags

| Flag | Effect |
|---|---|
| `--bep` | File from `--build_event_json_file`. Required. |
| `--out-dir` | Local directory (default `.`). |
| `--target` | Only this target label, repeatable. Patterns such as `//app/...` do not work. |
| `--output-group` | One more output group, repeatable. Bazel must build it (`--output_groups=+<name>`). |
| `--no-tests` | No test outputs. |
| `--cas` | `grpc://host:port` (plaintext), `grpcs://host:port`, or `host:port` (TLS, as in Bazel). The default is `BAZEL_CAS_ENDPOINT`, then the host of each `bytestream://` URI with TLS. |
| `--instance` | REAPI instance name, instead of the one in each URI. |
| `--ca-cert` | PEM bundle with the only CAs to trust. |
| `--header KEY=VALUE` | gRPC metadata, such as `Authorization=Bearer ...`, repeatable. It needs `--cas`. Errors never show the value, but other local users can see it in the process list. |
| `--zstd` | Download compressed blobs. The CAS must support `compressed-blobs/zstd`. |
| `--concurrency` | Parallel downloads (default `4`). |
| `--timeout` | Limit for the whole run (default `15m`). |
| `--quiet` | Only warnings and errors. |
| `--executable` | Ensure executable bits (`+x`) on every pulled or skipped generated file (`0755` for CAS downloads). |
| `--no-fallback` | Fail if an output is not in the CAS. |
| `--ate-bin` | The `ate-ci-runner` executable for the fallback (default `ate-ci-runner`). |
| `--session`, `--server`, `--token-file` | Passed to `ate-ci-runner pull`. It also reads the `ATE_REMOTE_*` variables. |
| `--remote-workspace` | Workspace in the sandbox (default `/ws/`). |

The exit code is `0`, `2` for invalid flags, `124` after `--timeout`, or `125` after another error.

## Outputs that are not in the CAS

The output of a local action can exist only in the sandbox. `cas-pull` then runs [`ate-ci-runner pull`](../../../docs/providers.md#copy-files-back) for it, one file at a time:

- **`file://` URI:** Bazel did not upload the file.
- **`bytestream://` URI, but the CAS returns `NOT_FOUND`:** the default `--remote_build_event_upload=minimal` writes such a URI also for a local output that Bazel did not upload. The CAS can also have evicted the blob.

`pull` reads the file through `bazel-bin` or `bazel-testlogs` in the workspace, so the agent must be allowed to follow these symlinks:

```yaml
seedRefresh:
  allowFileRoots: [/bazel-out]   # the volume of the output base
```

`cas-pull` checks the digest of the pulled file if the BEP file has it. This finds a file that a later build replaced.

## Security

The commands in the sandbox write the BEP file, so `cas-pull` does not trust it:

- It checks all paths before the first download, and refuses absolute paths, `..`, `.git` and local symlinks.
- It replaces a file only after the size and the SHA-256 digest are correct, and stops when a blob is longer than its size in the BEP file.
- Without `--cas`, the BEP file chooses the hosts that `cas-pull` connects to. Set `--cas` if you do not trust the build.

The digests prove only that the CAS returned what the build named. Treat the files as output of untrusted code.

## Limits

- Only SHA-256 (`--digest_function=sha256`, the default).
- Unresolved symlinks (`ctx.actions.declare_symlink`) are skipped with a warning.
