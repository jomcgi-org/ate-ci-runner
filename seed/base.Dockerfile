# Generic Ubuntu 24.04 Layer 1 seed base image: OS tools, the ate-ci-runner agent, and the GitHub
# Actions runner. Each release publishes it for linux/amd64 and linux/arm64 as
# ghcr.io/<owner>/ate-ci-runner-base. Use it as a seed as it is, or as the base of your own seed.
#
# Build it locally (the build context is not used):
#   docker build --build-arg ATE_CI_RUNNER_IMAGE=ghcr.io/jomcgi-org/ate-ci-runner:<tag> \
#     -f seed/base.Dockerfile seed

# The controller image that supplies the agent binary. Pin it by digest for a release.
ARG ATE_CI_RUNNER_IMAGE

FROM ${ATE_CI_RUNNER_IMAGE} AS agent

# Multi-arch index digest, not the digest of one platform.
FROM ubuntu:24.04@sha256:541f4bc68ba6724c7bbf055e3f8e9fd1be134f690a5521a22e7904249ed82f09 AS base

# Downloads, verifies, and unpacks the runner for TARGETARCH on the build platform (no emulation).
FROM --platform=$BUILDPLATFORM ubuntu:24.04@sha256:541f4bc68ba6724c7bbf055e3f8e9fd1be134f690a5521a22e7904249ed82f09 AS actions-runner
ARG TARGETARCH
# Renovate updates the version only. Copy the two checksums from the actions/runner release notes;
# the build fails until they match.
ARG ACTIONS_RUNNER_VERSION=2.339.1
ARG ACTIONS_RUNNER_SHA256_X64=54f810059f43463d2caf9d57fec2fc04fab8f57fd207c6d77be57ff7f07ba11f
ARG ACTIONS_RUNNER_SHA256_ARM64=e281e58381a03c67a5f4387b0323ac57c879e24872a46e14570b1ef0690f49d0
RUN set -eu; \
    case "${TARGETARCH}" in \
      amd64) arch=x64; sha256="${ACTIONS_RUNNER_SHA256_X64}" ;; \
      arm64) arch=arm64; sha256="${ACTIONS_RUNNER_SHA256_ARM64}" ;; \
      *) echo "unsupported TARGETARCH: ${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    apt-get update -qq; \
    DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends ca-certificates curl; \
    curl -fsSL --retry 3 -o /tmp/actions-runner.tar.gz \
      "https://github.com/actions/runner/releases/download/v${ACTIONS_RUNNER_VERSION}/actions-runner-linux-${arch}-${ACTIONS_RUNNER_VERSION}.tar.gz"; \
    echo "${sha256}  /tmp/actions-runner.tar.gz" | sha256sum -c -; \
    mkdir -p /opt/actions-runner; \
    tar -xzf /tmp/actions-runner.tar.gz --no-same-owner -C /opt/actions-runner; \
    chmod -R u+rwX,go+rX /opt/actions-runner

FROM base
RUN set -eu; \
    apt-get update -qq; \
    DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends \
      bash ca-certificates curl git jq libicu74 libkrb5-3 libssl3t64 libstdc++6 \
      tar unzip xz-utils zlib1g zstd; \
    rm -rf /var/lib/apt/lists/*; \
    git config --system --add safe.directory '*'; \
    mkdir -p /ws
COPY --from=agent /ko-app/ate-ci-runner /usr/local/bin/ate-ci-runner
COPY --from=actions-runner /opt/actions-runner /opt/actions-runner
# Fails the build if a shared library of the runner is missing. The runner writes logs to _diag.
RUN DOTNET_EnableDiagnostics=0 /opt/actions-runner/bin/Runner.Listener --version \
    && rm -rf /opt/actions-runner/_diag
WORKDIR /ws
ENTRYPOINT ["/usr/local/bin/ate-ci-runner", "agent", "--workspace=/ws"]
