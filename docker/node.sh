#!/bin/bash
# Entrypoint of a skein container.
#
#   skein-node serve     run a worker node: listens on $SKEIN_PORT until the container stops
#   skein-node sql       run SQL from stdin on this container as the initiator of $SKEIN_NODES
#   skein-node delay MS  add MS milliseconds of latency to this container's outgoing packets (0 removes it)
#   skein-node burn N    keep N cores busy until `skein-node burn 0` (benchmarks: an idle node would leave the
#                        machine's fastest cores to the others)
#
# Environment: S3_ENDPOINT, S3_KEY, S3_SECRET (object storage), SKEIN_THREADS, SKEIN_MEMORY (DuckDB limits),
# SKEIN_PORT, SKEIN_NODES (host:port,... of the workers a `sql` session uses), SKEIN_CLUSTER_SECRET (the secret the
# nodes and sessions share), SKEIN_INIT (SQL every node and session runs first, e.g.
# "SET GLOBAL skein_wire_compression = 'none';").
set -euo pipefail
init="SET GLOBAL threads = ${SKEIN_THREADS:-2}; SET GLOBAL memory_limit = '${SKEIN_MEMORY:-1GB}'; ${SKEIN_INIT:-}"
# Every node listens on an address the other containers reach it at, a `sql` session too: not a loopback address,
# which takes the cluster's secret.
address="$(hostname -i | awk '{print $1}')"
init="$init SET GLOBAL skein_cluster_secret = '${SKEIN_CLUSTER_SECRET:-}';"
if [ -n "${S3_ENDPOINT:-}" ]; then
	init="$init CREATE OR REPLACE SECRET lake (TYPE s3, KEY_ID '${S3_KEY}', SECRET '${S3_SECRET}', ENDPOINT '${S3_ENDPOINT}', URL_STYLE 'path', USE_SSL false);"
fi
case "${1:-serve}" in
serve)
	init="$init SET GLOBAL skein_listen_address = '$address'; SET GLOBAL skein_node_id = '$(hostname)'; SET GLOBAL skein_port = ${SKEIN_PORT:-47800};"
	# the shell stays alive as long as its stdin is open; the listener runs in the background of that process
	tail -f /dev/null | duckdb -no-agent -cmd "$init"
	;;
sql)
	init="$init SET GLOBAL skein_listen_address = '$address'; SET GLOBAL skein_port = 0; SET skein_cluster_nodes = '${SKEIN_NODES:-}';"
	exec duckdb -no-agent -csv -cmd "$init"
	;;
delay)
	tc qdisc del dev eth0 root 2> /dev/null || true
	[ "${2:-0}" = 0 ] || tc qdisc add dev eth0 root netem delay "${2}ms"
	;;
burn)
	pkill -x yes 2> /dev/null || true
	for _ in $(seq 1 "${2:-0}"); do
		nohup yes > /dev/null 2>&1 &
	done
	;;
*)
	exec "$@"
	;;
esac
