#!/usr/bin/env bash
# Generic 3-layer warm Bazel seed OCI image builder using docker + crane.
# Works in GitHub Actions, GitLab CI, Buildkite, or locally.
#
# Required env:
#   IMAGE_REPO         Target OCI repo, e.g. ghcr.io/my-org/my-repo/bazel-seed
#
# Optional env:
#   ATE_RUNNER_IMAGE   ate-ci-runner OCI image (pinned by digest recommended)
#   UBUNTU_BASE        Base OS image for Layer 1
#   BAZEL_VERSION      Defaults to .bazelversion
#   ACTIONS_RUNNER_VERSION / ACTIONS_RUNNER_SHA256
#   WARM_TARGETS       Space-separated Bazel targets to pre-fetch & warm (default: //...)
#   PREFETCH_TARGETS   Extra Bazel targets to pre-fetch into Layer 2
#   LOCK_FILES         Space-separated lockfiles hashed for Layer 2 cache key
#   FORCE_REBUILD      Set to "true" to rebuild even if HEAD matches published :main
set -euo pipefail

: "${IMAGE_REPO:?IMAGE_REPO is required (e.g. ghcr.io/my-org/my-repo/bazel-seed)}"
ATE_RUNNER_IMAGE="${ATE_RUNNER_IMAGE:-ghcr.io/jomcgi-org/ate-ci-runner:v0.1.0}"
BASE_IMAGE_REPO="${BASE_IMAGE_REPO:-${IMAGE_REPO}-base}"
CACHE_IMAGE_REPO="${CACHE_IMAGE_REPO:-${IMAGE_REPO}-cache}"
UBUNTU_BASE="${UBUNTU_BASE:-ubuntu:24.04@sha256:2cdbdced2e493da98397988c0b9d4da21e8d4e4294a9bda51ee17d2df95e246a}"
ACTIONS_RUNNER_VERSION="${ACTIONS_RUNNER_VERSION:-2.339.1}"
ACTIONS_RUNNER_SHA256="${ACTIONS_RUNNER_SHA256:-54f810059f43463d2caf9d57fec2fc04fab8f57fd207c6d77be57ff7f07ba11f}"
WARM_TARGETS="${WARM_TARGETS:-//...}"
PREFETCH_TARGETS="${PREFETCH_TARGETS:-}"
LOCK_FILES="${LOCK_FILES:-.bazelversion MODULE.bazel MODULE.bazel.lock}"
BASE_SCHEMA_VERSION="${BASE_SCHEMA_VERSION:-v1}"
CACHE_SCHEMA_VERSION="${CACHE_SCHEMA_VERSION:-v1}"
FORCE_REBUILD="${FORCE_REBUILD:-false}"

head_sha="$(git rev-parse HEAD)"
bazel_version="${BAZEL_VERSION:-$(tail -n 1 .bazelversion | tr -d '[:space:]')}"

lock_hash="$({
  for f in ${LOCK_FILES}; do
    [[ -f "${f}" ]] && cat "${f}"
  done
  printf '\n%s\n%s\n%s\n%s\n' "${WARM_TARGETS}" "${PREFETCH_TARGETS}" "${BASE_SCHEMA_VERSION}" "${CACHE_SCHEMA_VERSION}"
} | sha256sum | awk '{print substr($1, 1, 12)}')"

if [[ "${FORCE_REBUILD}" != "true" ]] && cfg="$(crane config "${IMAGE_REPO}:main" 2>/dev/null)"; then
  pub_rev="$(echo "${cfg}" | jq -r '.config.Labels["org.opencontainers.image.revision"] // ""')"
  pub_targets="$(echo "${cfg}" | jq -r '.config.Labels["dev.ate-ci-runner.warm-targets"] // ""')"
  if [[ "${pub_rev}" == "${head_sha}" && "${pub_targets}" == "${WARM_TARGETS}" ]]; then
    echo "Seed already up to date at ${head_sha}; skipping."
    exit 0
  fi
fi

base_ref="${BASE_IMAGE_REPO}:${bazel_version}-${BASE_SCHEMA_VERSION}"
cache_ref="${CACHE_IMAGE_REPO}:${bazel_version}-${lock_hash}"

# Layer 1: OS tools + ate-ci-runner agent + pre-extracted Bazel + GitHub Actions runner
if ! crane manifest "${base_ref}" >/dev/null 2>&1; then
  ctx="$(mktemp -d)"
  trap 'rm -rf "${ctx}"' EXIT

  bazel_url="https://releases.bazel.build/${bazel_version}/release/bazel-${bazel_version}-linux-x86_64"
  curl -fsSL -o "${ctx}/bazel" "${bazel_url}"
  curl -fsSL -o "${ctx}/bazel.sha256" "${bazel_url}.sha256"
  echo "$(awk '{print $1}' "${ctx}/bazel.sha256")  ${ctx}/bazel" | sha256sum -c --quiet
  chmod 0755 "${ctx}/bazel"

  runner_url="https://github.com/actions/runner/releases/download/v${ACTIONS_RUNNER_VERSION}/actions-runner-linux-x64-${ACTIONS_RUNNER_VERSION}.tar.gz"
  curl -fsSL -o "${ctx}/actions-runner.tar.gz" "${runner_url}"
  echo "${ACTIONS_RUNNER_SHA256}  ${ctx}/actions-runner.tar.gz" | sha256sum -c --quiet

  cat > "${ctx}/Dockerfile" <<EOF
FROM ${ATE_RUNNER_IMAGE} AS runner-bin
FROM ${UBUNTU_BASE}
RUN apt-get update -qq && \
    DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends \
      bash ca-certificates curl git jq libicu74 libkrb5-3 libssl3t64 libstdc++6 unzip zlib1g && \
    rm -rf /var/lib/apt/lists/* && \
    git config --system --add safe.directory '*'
COPY --from=runner-bin /ko-app/ate-ci-runner /usr/local/bin/ate-ci-runner
COPY bazel /usr/local/bin/bazel
RUN HOME=/tmp /usr/local/bin/bazel --install_base=/bazel-install --output_user_root=/tmp/bazel-extract version && \
    rm -rf /tmp/bazel-extract && chmod -R a+rX /bazel-install
COPY actions-runner.tar.gz /tmp/actions-runner.tar.gz
RUN mkdir -p /opt/actions-runner && \
    tar -xzf /tmp/actions-runner.tar.gz -C /opt/actions-runner && \
    rm -f /tmp/actions-runner.tar.gz && \
    chmod -R u+rwX,go+rX /opt/actions-runner && \
    DOTNET_EnableDiagnostics=0 /opt/actions-runner/bin/Runner.Listener --version
WORKDIR /ws
EOF
  docker build --platform linux/amd64 -t "${base_ref}" "${ctx}"
  docker push "${base_ref}"
  rm -rf "${ctx}"
fi

# Layer 2: Pre-warmed Bazel output_user_root + offline verification
if ! crane manifest "${cache_ref}" >/dev/null 2>&1; then
  work="$(mktemp -d)"
  trap 'sudo rm -rf "${work}"' EXIT
  mkdir -p "${work}/bazel-out/repo-cache" "${work}/bazel-out/repo-contents-cache" "${work}/ws"
  tar -cf - --exclude='.git' . | tar -xf - -C "${work}/ws"
  chmod 0777 "${work}" "${work}/ws" "${work}/bazel-out"

  docker run --rm --platform linux/amd64 \
    -e HOME=/tmp -e USER=root \
    -e TARGETS="${PREFETCH_TARGETS} ${WARM_TARGETS}" \
    -v "${work}/ws:/ws" -v "${work}/bazel-out:/bazel-out" -w /ws \
    "${base_ref}" bash -euo pipefail -c '
      read -ra targets <<< "${TARGETS}"
      /usr/local/bin/bazel --install_base=/bazel-install --output_user_root=/bazel-out \
        build --nobuild --remote_executor= --remote_cache= \
        --noexperimental_repository_cache_hardlinks \
        --repository_cache=/bazel-out/repo-cache \
        --repo_contents_cache=/bazel-out/repo-contents-cache \
        -- "${targets[@]}"
      /usr/local/bin/bazel --install_base=/bazel-install --output_user_root=/bazel-out shutdown
    '

  # Deduplicate large archives in repo-cache while keeping repo-contents-cache and small BCR metadata
  # so the rootfs stays well under atelet's 1 GiB mkfs.erofs limit.
  sudo find "${work}/bazel-out/repo-cache" -type f -size +256k -delete
  sudo chown -R 0:0 "${work}/bazel-out"
  sudo chmod -R a+rX "${work}/bazel-out"

  # Verify 100% offline boot before publishing Layer 2.
  sudo cp -a "${work}/bazel-out" "${work}/bazel-out-verify"
  docker run --rm --platform linux/amd64 --network=none --cap-drop=ALL \
    -e HOME=/tmp -e USER=root -e TARGETS="${WARM_TARGETS}" \
    -v "${work}/ws:/ws:ro" -v "${work}/bazel-out-verify:/bazel-out" -w /ws \
    "${base_ref}" bash -euo pipefail -c '
      read -ra targets <<< "${TARGETS}"
      /usr/local/bin/bazel --install_base=/bazel-install --output_user_root=/bazel-out \
        build --nobuild --remote_executor= --remote_cache= --nofetch \
        --noexperimental_repository_cache_hardlinks \
        --repository_cache=/bazel-out/repo-cache \
        --repo_contents_cache=/bazel-out/repo-contents-cache \
        -- "${targets[@]}"
      /usr/local/bin/bazel --install_base=/bazel-install --output_user_root=/bazel-out shutdown
    '

  sudo tar -C "${work}" --numeric-owner -czf "${work}/layer2.tar.gz" bazel-out
  crane append --platform linux/amd64 --base "${base_ref}" -f "${work}/layer2.tar.gz" -t "${cache_ref}"
  sudo rm -rf "${work}"
fi

# Layer 3: Tracked workspace + shallow .git + metadata
work="$(mktemp -d)"
trap 'rm -rf "${work}"' EXIT
mkdir -p "${work}/root/ws" "${work}/root/etc"
tar -cf - --exclude='.git/hooks' . | tar -xf - -C "${work}/root/ws"
jq -n --arg rev "${head_sha}" --arg ver "${bazel_version}" --arg targets "${WARM_TARGETS}" \
  '{revision: $rev, bazel_version: $ver, warm_targets: ($targets | split(" "))}' \
  > "${work}/root/etc/ate-ci-seed-meta.json"

tar -C "${work}/root" --owner=0 --group=0 -czf "${work}/layer3.tar.gz" ws etc/ate-ci-seed-meta.json
sha_tag="${IMAGE_REPO}:sha-${head_sha:0:12}"
crane append --platform linux/amd64 --base "${cache_ref}" -f "${work}/layer3.tar.gz" -t "${sha_tag}"
crane mutate "${sha_tag}" \
  --entrypoint=/usr/local/bin/ate-ci-runner,agent \
  --label "org.opencontainers.image.revision=${head_sha}" \
  --label "dev.ate-ci-runner.bazel-version=${bazel_version}" \
  --label "dev.ate-ci-runner.warm-targets=${WARM_TARGETS}" \
  --tag "${IMAGE_REPO}:main"
