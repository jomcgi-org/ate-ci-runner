FROM ghcr.io/astral-sh/uv:0.9.18@sha256:5713fa8217f92b80223bc83aac7db36ec80a84437dbc0d04bbc659cae030d8c9 AS uv

# The base must be newer than v0.11.0, which has no warmGitSync. Pin the digest in your own image.
FROM ghcr.io/jomcgi-org/ate-ci-runner-base:ubuntu-24.04
# Only warm.sh should initialize a cluster.
RUN export DEBIAN_FRONTEND=noninteractive && apt-get update && \
    apt-get install -y --no-install-recommends postgresql-common && \
    echo 'create_main_cluster = false' >> /etc/postgresql-common/createcluster.conf && \
    apt-get install -y --no-install-recommends postgresql-16 python3 util-linux && \
    rm -rf /var/lib/apt/lists/*
COPY --from=uv /uv /usr/local/bin/uv
COPY --chmod=0755 warm.sh /usr/local/bin/warm.sh
