# The base must be newer than v0.11.0, which has no warmGitSync. Pin the digest in your own image.
FROM ghcr.io/jomcgi-org/ate-ci-runner-base:ubuntu-24.04
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      golang-go && rm -rf /var/lib/apt/lists/*
COPY --chmod=0755 warm.sh /usr/local/bin/warm.sh
