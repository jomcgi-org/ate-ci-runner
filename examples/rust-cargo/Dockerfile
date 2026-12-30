# The base must be newer than v0.11.0, which has no warmGitSync. Pin the digest in your own image.
FROM ghcr.io/jomcgi-org/ate-ci-runner-base:ubuntu-24.04
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      cargo-1.85 rustc-1.85 gcc libc6-dev && rm -rf /var/lib/apt/lists/*
ENV PATH="/usr/lib/rust-1.85/bin:${PATH}"
COPY --chmod=0755 warm.sh /usr/local/bin/warm.sh
