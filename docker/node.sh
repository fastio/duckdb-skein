#!/bin/bash
# Entrypoint of a skein container.
#
#   skein-node serve     run a worker node: listens on $SKEIN_PORT until the container stops
#   skein-node sql       run SQL from stdin on this container as the initiator of $SKEIN_NODES
#   skein-node delay MS  add MS milliseconds of latency to this container's outgoing packets (0 removes it)
#   skein-node burn N    keep N cores busy until `skein-node burn 0` (benchmarks: an idle node would leave the
#                        machine's fastest cores to the others)
#
#   skein-node seed      write TPC-H at scale factor $TPCH_SF (default 1) as Parquet files of $TPCH_FILE_SIZE (default
#                        32MB) to $TPCH_PREFIX (default s3://lake/tpch), a directory per table; does nothing when
#                        lineitem is there already
#
# Environment: S3_ENDPOINT, S3_KEY, S3_SECRET (object storage), SKEIN_THREADS, SKEIN_MEMORY (DuckDB limits),
# SKEIN_PORT, SKEIN_NODES (host:port,... of the workers a `sql` session uses; a node that serves Quack uses them for
# the statements its clients send), SKEIN_CLUSTER_SECRET (the secret the nodes and sessions share), SKEIN_INIT (SQL
# every node and session runs first, e.g. "SET GLOBAL skein_wire_compression = 'none';"), QUACK_TOKEN (set: the node
# serves Quack on QUACK_PORT, default 9494, and clients present this token; QUACK_DISABLE_SSL=1 serves plain HTTP
# instead of HTTPS with a self-signed certificate), SKEIN_STARTUP_SQL (SQL a node runs last, once it is set up, e.g.
# the views its clients query), SKEIN_ETCD (endpoints of an etcd, host:port,...: a node registers itself there and
# reads the other nodes from it, instead of SKEIN_NODES; a `sql` session reads them and does not register),
# SKEIN_ETCD_CONFIG (with SKEIN_ETCD: the prefix of the cluster's configuration in that etcd, which every node and
# session applies before it serves or runs anything; SKEIN_ETCD_CONFIG_CACHE: the file a node keeps it in, for a
# start while etcd is away),
# SKEIN_DRAIN_MS (how long a node that is stopped waits for the sub-queries it runs for others, default 5000;
# less than the time the container is given to stop).
set -euo pipefail
init="SET GLOBAL threads = ${SKEIN_THREADS:-2}; SET GLOBAL memory_limit = '${SKEIN_MEMORY:-1GB}'; ${SKEIN_INIT:-}"
# Every node listens on an address the other containers reach it at, a `sql` session too: not a loopback address,
# which takes the cluster's secret.
address="$(hostname -i | awk '{print $1}')"
init="$init SET GLOBAL skein_cluster_secret = '${SKEIN_CLUSTER_SECRET:-}';"
if [ -n "${S3_ENDPOINT:-}" ]; then
	init="$init CREATE OR REPLACE SECRET lake (TYPE s3, KEY_ID '${S3_KEY}', SECRET '${S3_SECRET}', ENDPOINT '${S3_ENDPOINT}', URL_STYLE 'path', USE_SSL false);"
fi
etcd_config=""
if [ -n "${SKEIN_ETCD_CONFIG:-}" ]; then
	etcd_config="SET GLOBAL skein_etcd_config_prefix = '${SKEIN_ETCD_CONFIG}';"
	if [ -n "${SKEIN_ETCD_CONFIG_CACHE:-}" ]; then
		etcd_config="$etcd_config SET GLOBAL skein_etcd_config_cache = '${SKEIN_ETCD_CONFIG_CACHE}';"
	fi
fi
case "${1:-serve}" in
serve)
	init="$init SET GLOBAL skein_listen_address = '$address'; SET GLOBAL skein_node_id = '$(hostname)';"
	if [ -n "${SKEIN_ETCD:-}" ]; then
		# (the configuration, when there is one, is applied before the node listens)
		init="$init $etcd_config SET GLOBAL skein_etcd_endpoints = '${SKEIN_ETCD}';"
	fi
	init="$init SET GLOBAL skein_port = ${SKEIN_PORT:-47800};"
	if [ -n "${SKEIN_NODES:-}" ]; then
		init="$init SET GLOBAL skein_cluster_nodes = '${SKEIN_NODES}';"
	fi
	if [ -n "${QUACK_TOKEN:-}" ]; then
		ssl=""
		[ "${QUACK_DISABLE_SSL:-0}" = 1 ] && ssl=", disable_ssl = true"
		init="$init CALL quack_serve('quack:0.0.0.0:${QUACK_PORT:-9494}', token = '${QUACK_TOKEN}', allow_other_hostname = true$ssl);"
	fi
	init="$init ${SKEIN_STARTUP_SQL:-}"
	# The shell stays alive as long as its stdin is open; the listener runs in the background of that process. When
	# the container is stopped its stdin is closed, so that it ends as a shell does: the database closes, the node
	# answers the calls it holds and takes itself out of etcd. (This script is the container's first process, which
	# a signal it does not handle does not end: the node would be killed ten seconds later.)
	# Stopped, the node first drains: it tells the others that it leaves and waits, for SKEIN_DRAIN_MS at most (which
	# is to be less than the time the container is given to stop), until what it runs for them has ended.
	stdin="$(mktemp -u)"
	mkfifo "$stdin"
	duckdb -no-agent -cmd "$init" < "$stdin" &
	node=$!
	exec 3> "$stdin"
	rm -f "$stdin"
	trap 'trap "" TERM INT; echo "CALL skein_drain(timeout_ms := ${SKEIN_DRAIN_MS:-5000});" >&3; exec 3>&-' TERM INT
	# (a signal ends a wait: the node is waited for until it is gone)
	while kill -0 "$node" 2> /dev/null; do
		wait "$node" || true
	done
	;;
sql)
	if [ -n "${SKEIN_ETCD:-}" ]; then
		init="$init SET GLOBAL skein_etcd_register = false; $etcd_config SET GLOBAL skein_etcd_endpoints = '${SKEIN_ETCD}';"
	fi
	init="$init SET GLOBAL skein_listen_address = '$address'; SET GLOBAL skein_port = 0; SET skein_cluster_nodes = '${SKEIN_NODES:-}';"
	exec duckdb -no-agent -csv -cmd "$init"
	;;
seed)
	prefix="${TPCH_PREFIX:-s3://lake/tpch}"
	# the store may still be starting: wait until it answers
	files=""
	for _ in $(seq 1 60); do
		if files="$(duckdb -no-agent -csv -noheader -cmd "$init" -c "SELECT count(*) FROM glob('$prefix/lineitem/*.parquet')" 2> /dev/null)"; then
			break
		fi
		files=""
		sleep 1
	done
	[ -n "$files" ] || { echo "cannot reach $prefix" >&2; exit 1; }
	if [ "$(echo "$files" | tail -1)" -gt 0 ]; then
		echo "TPC-H is in $prefix already"
		exit 0
	fi
	echo "writing TPC-H at scale factor ${TPCH_SF:-1} to $prefix"
	# a database file, so that generating can spill
	sql="CALL dbgen(sf = ${TPCH_SF:-1});"
	for t in lineitem orders customer part partsupp supplier nation region; do
		sql="$sql COPY $t TO '$prefix/$t' (FORMAT parquet, FILE_SIZE_BYTES '${TPCH_FILE_SIZE:-32MB}');"
	done
	rm -f /tmp/seed.duckdb*
	duckdb -no-agent /tmp/seed.duckdb -cmd "$init" -c "$sql" > /dev/null
	rm -f /tmp/seed.duckdb*
	echo "done"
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
