#!/usr/bin/env bash
# The loadable extension in a host process that is not DuckDB's shell: builds test/host/host.c against the
# libduckdb of a build of the Makefile, starts a node (DuckDB's shell with the extension loaded) and runs the host
# against it. The host keeps its own SIGINT and SIGTERM handlers, loads the extension, queries the node and has to
# exit on its own within the time limit.
#
#   test/host/run.sh [build dir]     default: build/release of the sources (make release)
#
# Environment: SKEIN_HOST_PORT (default 47961), the port of the node.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
BUILD="${1:-$ROOT/build/release}"
EXT="$BUILD/extension/skein/skein.duckdb_extension"
PORT="${SKEIN_HOST_PORT:-47961}"
LIMIT_SECONDS=120

for f in "$EXT" "$BUILD/duckdb"; do
	[ -e "$f" ] || {
		echo "no $f: build it first (make release)" >&2
		exit 2
	}
done

WORK="$(mktemp -d)"
node=""
cleanup() {
	exec 3>&- 2> /dev/null
	if [ -n "$node" ]; then
		kill "$node" 2> /dev/null
		wait "$node" 2> /dev/null
	fi
	rm -rf "$WORK"
}
trap cleanup EXIT

limit() { perl -e 'alarm shift; exec @ARGV' "$@"; }

cc -std=c11 -O1 -I "$ROOT/duckdb/src/include" "$HERE/host.c" -L "$BUILD/src" -lduckdb \
	-Wl,-rpath,"$BUILD/src" -o "$WORK/host" || {
	echo "FAIL  the host does not build" >&2
	exit 1
}

# The shell stays alive as long as its stdin is open: fd 3 holds the write end of the fifo.
mkfifo "$WORK/node.in"
"$BUILD/duckdb" -unsigned -no-agent \
	-cmd "LOAD '$EXT'; SET GLOBAL skein_node_id = 'host-node'; SET GLOBAL skein_port = $PORT" \
	< "$WORK/node.in" > "$WORK/node.log" 2>&1 &
node=$!
exec 3> "$WORK/node.in"
for _ in $(seq 1 200); do
	if (exec 4<> "/dev/tcp/127.0.0.1/$PORT") 2> /dev/null; then
		break
	fi
	sleep 0.05
done

limit "$LIMIT_SECONDS" "$WORK/host" "$EXT" "$PORT" "$WORK"
rc=$?
if [ "$rc" = 0 ]; then
	echo "ok    host: a C API host loaded skein, ran a query on another node and exited"
	exit 0
fi
if [ "$rc" = 142 ]; then
	echo "FAIL  host: did not exit within ${LIMIT_SECONDS} s" >&2
else
	echo "FAIL  host: exit code $rc" >&2
fi
sed 's/^/      node: /' "$WORK/node.log" >&2
exit 1
