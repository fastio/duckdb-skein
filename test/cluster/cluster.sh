#!/usr/bin/env bash
# Starts and stops worker nodes on this machine: one duckdb process of the skein build per port, each serving
# the calls of other nodes (brpc) on 127.0.0.1 and that port.
#
#   cluster.sh start [port ...]        default ports: 47801 47802
#   cluster.sh stop  [port ...]        without ports: every node started from this directory
#   cluster.sh nodes [port ...]        the value for skein_cluster_nodes
#   cluster.sh connections port ...    the established TCP connections each of the ports accepted, in that order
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
	local pid
	pid="$(cat "$DIR/$port.pid")"
	for _ in $(seq 1 100); do
		if gone "$pid"; then
			break
		fi
		if (exec 3<> "/dev/tcp/127.0.0.1/$port") 2> /dev/null; then
			echo "node $port listening (pid $(cat "$DIR/$port.pid"))"
			return 0
		fi
		sleep 0.05
	done
	echo "node $port did not start; see $DIR/$port.log" >&2
	return 1
}

# The process has exited (a zombie has closed its files, its port among them). Not while threads of it still end:
# Linux then shows a zombie with the l of a multi-threaded process, and its port still takes connections.
gone() {
	local stat
	stat="$(ps -o stat= -p "$1" 2> /dev/null)"
	[ -z "$stat" ] || [[ "$stat" == Z* && "$stat" != *l* ]]
}

# Stops the nodes of the ports and returns once they have exited: a killed process can take a while to end (Linux
# frees its memory before it closes its files, long for a build with ASan), and until then its port still takes
# connections, so a node started on it at once would seem to listen before it does.
stop_nodes() {
	local port f pids=()
	for port in "$@"; do
		for f in "$DIR/$port.pid" "$DIR/$port.hold"; do
			if [ -f "$f" ]; then
				pids+=("$(cat "$f")")
				kill "${pids[${#pids[@]} - 1]}" 2> /dev/null
			fi
			rm -f "$f"
		done
		rm -f "$DIR/$port.in"
	done
	local pid
	for pid in ${pids[@]+"${pids[@]}"}; do
		for _ in $(seq 1 200); do
			gone "$pid" && break
			sleep 0.05
		done
		if ! gone "$pid"; then
			kill -9 "$pid" 2> /dev/null
			for _ in $(seq 1 100); do
				gone "$pid" && break
				sleep 0.05
			done
		fi
	done
}

# Established TCP connections whose local end is the port: those the node listening on it accepted
accepted() {
	if command -v ss > /dev/null; then
		ss -Htn state established "( sport = :$1 )" | wc -l | tr -d ' '
	else
		lsof -nP -iTCP:"$1" -sTCP:ESTABLISHED 2> /dev/null | grep -c "[:.]$1->"
	fi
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
	stop_nodes ${PORTS[@]+"${PORTS[@]}"}
	;;
nodes)
	[ ${#PORTS[@]} -gt 0 ] || PORTS=(47801 47802)
	(
		IFS=,
		echo "${PORTS[*]/#/127.0.0.1:}"
	)
	;;
connections)
	counts=()
	for port in "${PORTS[@]}"; do counts+=("$(accepted "$port")"); done
	echo "${counts[*]}"
	;;
*)
	echo "usage: cluster.sh start|stop|nodes|connections [port ...]" >&2
	exit 2
	;;
esac
