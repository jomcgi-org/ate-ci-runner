FROM ghcr.io/jomcgi-org/ate-ci-runner-base:ubuntu-24.04@sha256:2e877920d02ce1fdebba55bcec6293006511de52a7d9d52f1cd89d2b0233dc0b
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      cargo-1.85 rustc-1.85 gcc libc6-dev && rm -rf /var/lib/apt/lists/*
ENV PATH="/usr/lib/rust-1.85/bin:${PATH}"
COPY --chmod=0755 warm.sh /usr/local/bin/warm.sh
