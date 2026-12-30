#!/usr/bin/env bash
# Warm command for examples/incremental-tags-values.yaml. Copy it to your repository, for example as
# tools/ci/bazel-warm.sh. warmGitSync has checked out the target revision in this directory, /ws.
set -euo pipefail

out=/bazel-out     # DurableDir
deps=/bazel-deps   # read-only image volume
vendor="${out}/.vendor"
mkdir -p "${HOME}" "${TMPDIR:?}" "${vendor}"

# Bazel must write the link bazel-external in its vendor directory, so give it a writable directory of
# links to the image. Keep correct links, because a new link can invalidate the warm graph.
for link in "${vendor}"/*; do
  name="${link##*/}"
  if [[ -L "${link}" && "${name}" != bazel-external && ! -e "${deps}/${name}" ]]; then
    rm -f -- "${link}"
  fi
done
for entry in "${deps}"/*; do
  name="${entry##*/}"
  if [[ "${name}" != bazel-external && ! "${vendor}/${name}" -ef "${entry}" ]]; then
    ln -sfn -- "${entry}" "${vendor}/${name}"
  fi
done

# CI jobs must use the same startup options and repository options.
bazel=(bazel --nohome_rc --max_idle_secs=0 --host_jvm_args=-Xmx3g "--output_user_root=${out}")
repo_flags=("--vendor_dir=${vendor}" --repository_cache= --repo_contents_cache=)

# Each snapshot keeps the Bazel server of the one before, so its memory only grows. A restart loads the
# graph from disk again.
for pid_file in "${out}"/*/server/server.pid.txt; do
  [[ -r "${pid_file}" ]] || continue
  rss_kb="$(awk '$1 == "VmRSS:" {print $2}' "/proc/$(<"${pid_file}")/status" 2>/dev/null || true)"
  if ((${rss_kb:-0} > 3500000)); then
    "${bazel[@]}" shutdown
  fi
done

# A dependency update leaves the old repository in external/. Delete what the module graph no longer
# has. Without a plausible list, delete nothing.
prune_external() {
  local active="${TMPDIR}/active-repos" external dir name
  "${bazel[@]}" mod show_repo --all_repos --output=streamed_jsonproto "${repo_flags[@]}" |
    jq -er .canonicalName >"${active}" || return
  (($(wc -l <"${active}") >= 10)) || return
  external="$("${bazel[@]}" info output_base)/external" || return
  for dir in "${external}"/*+*; do
    name="${dir##*/}"
    if [[ "${name}" != @* && -e "${dir}" ]] && ! grep -qxF -- "${name}" "${active}"; then
      # The marker goes first: Bazel trusts a marker without a directory.
      rm -f -- "${external}/@${name}.marker" && rm -rf -- "${dir}"
    fi
  done
}
prune_external || echo "WARNING: external repositories not pruned" >&2

# Last, so that the snapshot holds the graph of the command that CI jobs run. Exit status 3 means that
# only tests failed: the graph is warm.
"${bazel[@]}" test "${repo_flags[@]}" --remote_executor="${NATIVELINK_ENDPOINT:?}" \
  --build_tests_only -- //... || (($? == 3))
rm -rf -- "${out}"/*/sandbox
