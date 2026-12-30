FROM node:22-bookworm-slim@sha256:c88745c2d38bc82ba20d2bdfdb18423b1d2b8968dbcfc6dbae140044ed14b31e AS node
RUN npm install -g --ignore-scripts pnpm@10.28.2

# The base must be newer than v0.11.0, which has no warmGitSync. Pin the digest in your own image.
FROM ghcr.io/jomcgi-org/ate-ci-runner-base:ubuntu-24.04
COPY --from=node /usr/local/bin/node /usr/local/bin/node
COPY --from=node /usr/local/lib/node_modules/pnpm /opt/pnpm
RUN ln -s /opt/pnpm/bin/pnpm.cjs /usr/local/bin/pnpm
COPY --chmod=0755 warm.sh /usr/local/bin/warm.sh
