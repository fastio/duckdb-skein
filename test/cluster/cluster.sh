#!/usr/bin/env bash
# Starts and stops worker nodes on this machine: one duckdb process of the skein build per port, each listening
# on 127.0.0.1 for sub-queries.
#
#   cluster.sh start [port ...]     default ports: 47801 47802
#   cluster.sh stop  [port ...]     without ports: every node started from this directory
#   cluster.sh nodes [port ...]     the value for skein_cluster_nodes
#
# A node's pid and log are in $SKEIN_CLUSTER_DIR (default: test/cluster of the storage, see test/storage.sh). SKEIN_NODE_SQL is SQL a node runs
# before it listens (settings under test), e.g. "SET GLOBAL skein_wire_compression = 'none';".
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$HERE/../storage.sh"
DUCKDB="${DUCKDB:-$SKEIN_RELEASE}"
DIR="${SKEIN_CLUSTER_DIR:-$SKEIN_STORAGE/test/cluster}"
CMD="${1:-}"
shift || true
PORTS=("$@")

start_node() {
	local port="$1"
	mkdir -p "$DIR"
	if [ -f "$DIR/$port.pid" ] && kill -0 "$(cat "$DIR/$port.pid")" 2> /dev/null; then
		echo "node $port already runs (pid $(cat "$DIR/$port.pid"))"
		return 0
	fi
	# The shell stays alive as long as its stdin is open; the listener runs in the background of that process.
	rm -f "$DIR/$port.in"
	mkfifo "$DIR/$port.in"
	"$DUCKDB" -no-agent -cmd "${SKEIN_NODE_SQL:-}SET GLOBAL skein_port = $port" < "$DIR/$port.in" > "$DIR/$port.log" 2>&1 &
	echo $! > "$DIR/$port.pid"
	# hold the write end open without writing anything
	sleep 2147483647 > "$DIR/$port.in" &
	echo $! > "$DIR/$port.hold"
	for _ in $(seq 1 100); do
		if (exec 3<> "/dev/tcp/127.0.0.1/$port") 2> /dev/null; then
			echo "node $port listening (pid $(cat "$DIR/$port.pid"))"
			return 0
		fi
		sleep 0.05
	done
	echo "node $port did not start; see $DIR/$port.log" >&2
	return 1
}

stop_node() {
	local port="$1"
	for f in "$DIR/$port.pid" "$DIR/$port.hold"; do
		[ -f "$f" ] && kill "$(cat "$f")" 2> /dev/null
		rm -f "$f"
	done
	rm -f "$DIR/$port.in"
}

case "$CMD" in
start)
	[ ${#PORTS[@]} -gt 0 ] || PORTS=(47801 47802)
	for port in "${PORTS[@]}"; do start_node "$port" || exit 1; done
	;;
stop)
	if [ ${#PORTS[@]} -eq 0 ]; then
		for f in "$DIR"/*.pid; do
			[ -e "$f" ] && PORTS+=("$(basename "$f" .pid)")
		done
	fi
	for port in ${PORTS[@]+"${PORTS[@]}"}; do stop_node "$port"; done
	;;
nodes)
	[ ${#PORTS[@]} -gt 0 ] || PORTS=(47801 47802)
	(
		IFS=,
		echo "${PORTS[*]/#/127.0.0.1:}"
	)
	;;
*)
	echo "usage: cluster.sh start|stop|nodes [port ...]" >&2
	exit 2
	;;
esac
