# A skein node: the DuckDB binary built by build.sh (docker/out/duckdb) and the entrypoint that starts it.
FROM ubuntu:24.04
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        ca-certificates iproute2 procps \
    && rm -rf /var/lib/apt/lists/*
COPY out/duckdb /usr/local/bin/duckdb
COPY node.sh /usr/local/bin/skein-node
ENTRYPOINT ["/usr/local/bin/skein-node"]
