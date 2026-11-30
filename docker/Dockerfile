# A skein node: the DuckDB binary with skein linked in, the license texts it carries and the entrypoint that starts it.
# docker/out is filled by build.sh, or in CI by .github/workflows/image.yml, which publishes ghcr.io/fastio/skein.
FROM ubuntu:24.04
LABEL org.opencontainers.image.source="https://github.com/fastio/duckdb-skein" \
      org.opencontainers.image.title="skein" \
      org.opencontainers.image.description="A skein node: DuckDB with skein, which runs each query across many machines" \
      org.opencontainers.image.licenses="MIT" \
      org.opencontainers.image.version="dev"
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        ca-certificates iproute2 procps \
    && rm -rf /var/lib/apt/lists/*
COPY out/licenses /usr/share/doc/skein
COPY out/duckdb /usr/local/bin/duckdb
COPY node.sh /usr/local/bin/skein-node
ENTRYPOINT ["/usr/local/bin/skein-node"]
