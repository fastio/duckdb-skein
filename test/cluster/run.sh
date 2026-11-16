#!/usr/bin/env bash
# Distribution over the network: one initiator process and two worker processes on this machine.
#
#   run.sh [suite|failures|wire|affinity|secrets|all]
#
# suite     test/local_cluster/run.sh against the two nodes (every check there, with remote workers)
# failures  what only exists with a network: nodes that cannot be reached, cancelling, a worker that dies, an
#           initiator that dies
#
# wire      how rows travel: chunks collected into frames, the compression settings, split read-ahead
# affinity  a file goes to the node its path hashes to, whichever initiator asks and however it lists the nodes
# secrets   the initiator's secrets reach nodes that have none of their own. Needs the MinIO of docker/compose.yml
#           (`docker compose -f docker/compose.yml up -d minio`) and test/bench/.venv; `all` runs it when MinIO
#           answers and says so when it does not.
#
# The long-running queries read the many_10k table (10,000 small files, in lake/warehouse_big; see test/harness/lake/gen_lake.sh).
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SKEIN="$(cd "$HERE/../.." && pwd)"
export DUCKDB="${DUCKDB:-$SKEIN/build/release/duckdb}"
export SKEIN_CLUSTER_DIR="${SKEIN_CLUSTER_DIR:-/tmp/skein-cluster}"
DB="$SKEIN/test/harness/lake/warehouse/db"
BIG="$SKEIN/test/harness/lake/warehouse_big/db"
P1=47801
P2=47802
NODES="127.0.0.1:$P1,127.0.0.1:$P2"
WHAT="${1:-all}"
checks=0
failures=0

sql() { # all output on one line
	"$DUCKDB" -no-agent -csv -noheader <<< "$1" 2>&1 | sed $'s/\x1b\[[0-9;]*m//g' | grep -v '^$' | paste -sd'|' -
}

check() { # name, actual, expected
	checks=$((checks + 1))
	if [ "$2" != "$3" ]; then
		failures=$((failures + 1))
		echo "FAIL $1: got [$2], expected [$3]"
	fi
}

check_contains() { # name, actual, text
	checks=$((checks + 1))
	if [[ "$2" != *"$3"* ]]; then
		failures=$((failures + 1))
		echo "FAIL $1: got [$2], expected it to contain [$3]"
	fi
}

status() { # column of skein_cluster_status for one node
	sql "SET skein_cluster_nodes = '127.0.0.1:$1'; SELECT $2 FROM skein_cluster_status();"
}

# Waits until no sub-query runs on the node; prints how long that took in ms, or "timeout"
wait_idle() {
	local start=$(($(date +%s) * 1000))
	for _ in $(seq 1 100); do
		if [ "$(status "$1" running)" = 0 ]; then
			echo "idle"
			return
		fi
		sleep 0.05
	done
	echo "timeout"
}

restart() {
	"$HERE/cluster.sh" stop > /dev/null 2>&1
	"$HERE/cluster.sh" start $P1 $P2 > /dev/null || exit 2
}

run_suite() {
	restart
	SKEIN_NODES="$NODES" "$SKEIN/test/local_cluster/run.sh" all | tail -6
	local rc=${PIPESTATUS[0]}
	checks=$((checks + 1))
	[ "$rc" = 0 ] || failures=$((failures + 1))
	# every sub-query of the suite ended
	check "suite: nothing left running" "$(status $P1 running),$(status $P2 running)" "0,0"
	check "suite: no sub-query failed that should not have" "$(status $P1 "failed <= 4"),$(status $P2 "failed <= 4")" "true,true"
}

run_failures() {
	[ -d "$BIG/many_10k" ] || { echo "no many_10k table; run WAREHOUSE_DIR=$SKEIN/test/harness/lake/warehouse_big test/harness/lake/gen_lake.sh many_10k" >&2; exit 2; }
	restart
	local slow="SELECT count(*) FROM iceberg_cluster('$BIG/many_10k') WHERE sleep_ms(1) IS NULL OR id >= 0"

	# 10,000 splits pulled by two nodes: every one handed out once, every row back
	got="$(sql "SET skein_cluster_nodes = '$NODES';
CREATE TEMP TABLE s AS FROM iceberg_scan('$BIG/many_10k');
CREATE TEMP TABLE c AS FROM iceberg_cluster('$BIG/many_10k');
SELECT (SELECT count(*) FROM c), (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)),
  (SELECT sum(splits)::BIGINT FROM skein_last_scans()), (SELECT min(splits) > 1000 FROM skein_last_scans());")"
	check "10,000 files over two nodes" "$got" "200000,0,0,10000,true"

	# a node that does not answer is left out; the query runs on the rest
	got="$(sql "SET skein_cluster_nodes = '127.0.0.1:$P1,127.0.0.1:47899';
SELECT count(*) = (SELECT count(*) FROM iceberg_scan('$DB/pos_part')) FROM iceberg_cluster('$DB/pos_part');
SELECT node_id, error IS NULL FROM skein_last_scans() ORDER BY 1;")"
	check "unreachable node is left out" "$got" "true|127.0.0.1:47899,false|node-$P1,true"

	# no node at all: the query fails, it does not silently run somewhere else
	got="$(sql "SET skein_cluster_nodes = '127.0.0.1:47898,127.0.0.1:47899';
SELECT count(*) FROM iceberg_cluster('$DB/pos_part');")"
	check_contains "no reachable node fails the query" "$got" "no worker is available"

	# a malformed list is refused when it is set
	check_contains "malformed node list" "$(sql "SET skein_cluster_nodes = '127.0.0.1:$P1 127.0.0.1:$P2';")" "is not host:port"

	# something that is not a skein node on the port: left out, with the reason
	(
		head -c 64 /dev/zero | tr '\0' 'x'
		sleep 3
	) | nc -l 127.0.0.1 47897 > /dev/null 2>&1 &
	local impostor=$!
	sleep 0.3
	got="$(sql "SET skein_cluster_nodes = '127.0.0.1:$P1,127.0.0.1:47897';
SELECT count(*) = (SELECT count(*) FROM iceberg_scan('$DB/pos_part')) FROM iceberg_cluster('$DB/pos_part');
SELECT error FROM skein_last_scans() WHERE error IS NOT NULL;")"
	kill "$impostor" 2> /dev/null
	check_contains "a non-node on the port is left out" "$got" "malformed frame header"

	# an error on a worker reaches the user with the worker's name; the other worker is cancelled
	got="$(sql "SET skein_cluster_nodes = '$NODES';
SELECT count(*) FROM iceberg_cluster('$BIG/many_10k') WHERE CASE WHEN id = 150000 THEN error('boom') ELSE true END;")"
	check_contains "worker error" "$got" "boom (on worker node-"
	check "worker error: nothing left running" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"

	# LIMIT above a scan of 10,000 files goes to the workers: each stops by itself after its own 3 rows
	restart
	got="$(sql "SET skein_cluster_nodes = '$NODES'; CREATE TEMP TABLE c AS FROM iceberg_cluster('$BIG/many_10k') LIMIT 3;
SELECT (SELECT count(*) FROM c), (SELECT string_agg(kind, '+') FROM skein_last_cuts()), (SELECT sum(splits) < 1000 FROM skein_last_scans());")"
	check "worker limit: result, cut, few splits handed out" "$got" "3,limit,true"
	check "worker limit: nothing left running" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"

	# The initiator ends a scan of 10,000 files early (this LIMIT has an OFFSET that is not a constant and stays on
	# the initiator): the sub-queries are cancelled, quickly
	restart
	got="$(sql "SET skein_cluster_nodes = '$NODES'; CREATE TEMP TABLE c AS FROM iceberg_cluster('$BIG/many_10k') LIMIT 3 OFFSET (SELECT 0); SELECT count(*) FROM c;" | sed 's/.*|//')"
	check "early end: result" "$got" "3"
	check "early end: nothing left running" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"
	check "early end: both sub-queries were cancelled" "$(status $P1 cancelled),$(status $P2 cancelled)" "1,1"
	c1="$(status $P1 max_cancel_us)"
	c2="$(status $P2 max_cancel_us)"
	echo "early end: sub-queries ended ${c1} us and ${c2} us after the cancel"
	check "early end: cancelled within 10 ms" "$([ "$c1" -lt 10000 ] && [ "$c2" -lt 10000 ] && echo yes)" "yes"

	# a worker is killed while it runs a sub-query: the query fails, the other worker stops
	restart
	"$DUCKDB" -no-agent -csv -noheader <<< "SET skein_cluster_nodes = '$NODES'; $slow;" > "$SKEIN_CLUSTER_DIR/kill_worker.out" 2>&1 &
	local initiator=$!
	sleep 1
	check "kill worker: the sub-queries were running" "$(status $P1 running)" "1"
	kill -9 "$(cat "$SKEIN_CLUSTER_DIR/$P2.pid")"
	wait "$initiator"
	check_contains "kill worker: the query fails" "$(tr '\n' ' ' < "$SKEIN_CLUSTER_DIR/kill_worker.out")" "lost the connection to worker node-$P2"
	check "kill worker: the surviving worker stops" "$(wait_idle $P1)" "idle"
	check "kill worker: the surviving worker was cancelled" "$(status $P1 cancelled)" "1"

	# the initiator is killed while its query runs: both workers notice and stop
	restart
	"$DUCKDB" -no-agent -csv -noheader <<< "SET skein_cluster_nodes = '$NODES'; $slow;" > /dev/null 2>&1 &
	initiator=$!
	sleep 1
	check "kill initiator: the sub-queries were running" "$(status $P1 running),$(status $P2 running)" "1,1"
	kill -9 "$initiator"
	wait "$initiator" 2> /dev/null
	check "kill initiator: the workers stop" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"
	check "kill initiator: the sub-queries were cancelled" "$(status $P1 cancelled),$(status $P2 cancelled)" "1,1"
	echo "kill initiator: sub-queries ended $(status $P1 max_cancel_us) us and $(status $P2 max_cancel_us) us after the connection closed"

	# the nodes still work after all of that
	got="$(sql "SET skein_cluster_nodes = '$NODES';
SELECT count(*) = (SELECT count(*) FROM iceberg_scan('$DB/dv_v3')) FROM iceberg_cluster('$DB/dv_v3');
SELECT count(*) FROM skein_last_scans() WHERE error IS NULL;")"
	check "nodes keep working" "$got" "true|2"
}

# The scan of many_10k is cut below an aggregate that cannot be split, so every row travels to the initiator:
# 10,000 chunks of 20 rows. Prints result|per node: frames, chunks, compressed frames, raw >= wire bytes.
wire_run() { # SQL the nodes start with
	"$HERE/cluster.sh" stop > /dev/null 2>&1
	SKEIN_NODE_SQL="$1" "$HERE/cluster.sh" start $P1 $P2 > /dev/null || exit 2
	sql "SET skein_cluster_nodes = '$NODES';
SELECT (SELECT (arg_max(id, amount, 1), count(*), sum(amount)) FROM iceberg_cluster('$BIG/many_10k'))
     = (SELECT (arg_max(id, amount, 1), count(*), sum(amount)) FROM iceberg_scan('$BIG/many_10k')),
  (SELECT count(*) FROM (FROM iceberg_cluster('$DB/pos_part') EXCEPT ALL FROM iceberg_scan('$DB/pos_part')));
SELECT string_agg(kind, '+') FROM skein_last_cuts();"
}

wire_counters() { # expression over the counters, true on both nodes
	echo "$(status $P1 "$1"),$(status $P2 "$1")"
}

run_wire() {
	[ -d "$BIG/many_10k" ] || { echo "no many_10k table" >&2; exit 2; }

	# defaults: many chunks per frame; a split request covers several splits once the scan has run dry
	check "wire defaults: result" "$(wire_run "")" "true,0|scan+no-agg-cut+scan"
	check "wire defaults: chunks are collected into frames" "$(wire_counters "data_chunks > 4000 AND data_frames * 10 < data_chunks")" "true,true"
	check "wire defaults: nothing left running" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"
	echo "wire defaults: node $P1 sent $(status $P1 "data_chunks || ' chunks in ' || data_frames || ' frames, asked ' || task_requests || ' times for splits'" | tr -d '"')"

	# a frame per chunk, always compressed
	check "wire lz4, unbatched: result" "$(wire_run "SET GLOBAL skein_wire_max_frame_bytes = 0; SET GLOBAL skein_wire_compression = 'lz4';")" "true,0|scan+no-agg-cut+scan"
	check "wire lz4, unbatched: a frame per chunk, compressed" "$(wire_counters "data_frames = data_chunks AND data_compressed_frames > 4000 AND data_wire_bytes < data_raw_bytes")" "true,true"

	# never compressed: the bytes on the wire are the rows plus a header per frame
	check "wire none: result" "$(wire_run "SET GLOBAL skein_wire_compression = 'none';")" "true,0|scan+no-agg-cut+scan"
	check "wire none: nothing compressed" "$(wire_counters "data_compressed_frames = 0 AND data_wire_bytes = data_raw_bytes + 24 * data_frames")" "true,true"

	# small frames: a chunk of 20 rows already fills one
	check "wire small frames: result" "$(wire_run "SET GLOBAL skein_wire_max_frame_bytes = 64;")" "true,0|scan+no-agg-cut+scan"
	check "wire small frames: a frame per chunk" "$(wire_counters "data_frames = data_chunks")" "true,true"

	# a worker LIMIT ends its sub-query with rows still collected: they are sent before the end of the stream
	"$HERE/cluster.sh" stop > /dev/null 2>&1
	"$HERE/cluster.sh" start $P1 $P2 > /dev/null || exit 2
	got="$(sql "SET skein_cluster_nodes = '$NODES'; CREATE TEMP TABLE c AS FROM iceberg_cluster('$BIG/many_10k') LIMIT 30;
SELECT (SELECT count(*) FROM c), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM iceberg_scan('$BIG/many_10k'))), (SELECT string_agg(kind, '+') FROM skein_last_cuts());")"
	check "wire limit: the collected rows arrive" "$got" "30,0,limit"
}

# For the last distributed query: per node, the files that hash to it (what it got, minus what it stole, plus what
# the other node stole from it), and the splits handed out in all. Two nodes.
owned() {
	echo "SELECT string_agg(node_id || '=' || (splits - stolen + (SELECT sum(stolen) FROM skein_last_scans() o WHERE o.node_id <> s.node_id))::BIGINT, ' ' ORDER BY node_id) || ' total=' || sum(splits)::BIGINT FROM skein_last_scans() s;"
}

run_affinity() {
	[ -d "$BIG/many_10k" ] || { echo "no many_10k table" >&2; exit 2; }
	restart
	local q="CREATE TEMP TABLE r AS SELECT count(*) FROM iceberg_cluster('$BIG/many_10k');"
	local first second
	first="$(sql "SET skein_cluster_nodes = '127.0.0.1:$P1,127.0.0.1:$P2'; $q $(owned)")"
	second="$(sql "SET skein_cluster_nodes = '127.0.0.1:$P2,127.0.0.1:$P1'; $q $(owned)")"
	check "affinity: the same files belong to the same node from another initiator: $first" "$second" "$first"
	check "affinity: every split handed out once, both nodes own a fair share" "$(sql "SELECT bool_and(CASE WHEN x ^@ 'total=' THEN x = 'total=10000' ELSE split_part(x, '=', 2)::INT > 3500 END), count(*) FROM (SELECT unnest(string_split('$first', ' ')) AS x);")" "true,3"
	check "affinity off: nothing is stolen, every split handed out" "$(sql "SET skein_cluster_nodes = '$NODES'; SET skein_split_affinity = false; $q SELECT sum(stolen)::BIGINT, sum(splits)::BIGINT FROM skein_last_scans();")" "0,10000"
	check "affinity: scheduler selftest" "$(sql "SELECT skein_scheduler_selftest();")" "ok: 13 scheduler checks"
	check "affinity: nothing left running" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"
}

minio_up() {
	(exec 3<> "/dev/tcp/127.0.0.1/9000") 2> /dev/null
}

run_secrets() {
	minio_up || { echo "no MinIO at 127.0.0.1:9000" >&2; exit 2; }
	[ -x "$SKEIN/test/bench/.venv/bin/python" ] || { echo "no test/bench/.venv" >&2; exit 2; }
	# two tables of four files each (16 MB together); the second one is read only by the query that must fail,
	# so that no node has its files cached
	local dir tables table other secret
	dir="$(mktemp -d)"
	"$DUCKDB" -no-agent -c "CALL dbgen(sf = 0.05); COPY lineitem TO '$dir/li.parquet' (FORMAT parquet, COMPRESSION zstd);" > /dev/null
	tables="$("$SKEIN/test/bench/.venv/bin/python" "$SKEIN/test/bench/gen_data.py" "$dir/li.parquet" secret_test=2 secret_test_b=2 | cut -f2)"
	rm -rf "$dir"
	table="$(echo "$tables" | sed -n 1p)"
	other="$(echo "$tables" | sed -n 2p)"
	[ -n "$table" ] && [ -n "$other" ] || { echo "could not write the tables to MinIO" >&2; exit 2; }
	secret="(TYPE s3, KEY_ID 'skein', SECRET 'skein-secret', ENDPOINT '127.0.0.1:9000', URL_STYLE 'path', USE_SSL false, REGION 'us-east-1'"
	local query="SELECT (SELECT (count(*), sum(l_quantity)) FROM iceberg_cluster('$table')) = (SELECT (count(*), sum(l_quantity)) FROM iceberg_scan('$table'));
SELECT count(*) FILTER (splits > 0), count(*) FILTER (error IS NOT NULL) FROM skein_last_scans();"

	# the nodes have no secret at all
	restart
	check "secrets: nodes read with the initiator's secret" "$(sql "SET skein_cluster_nodes = '$NODES'; CREATE SECRET lake $secret, SCOPE 's3://lake'); $query")" "true|true|2,0"
	check "secrets: in-process workers" "$(sql "SET skein_local_workers = 2; CREATE SECRET lake $secret, SCOPE 's3://lake'); $query")" "true|true|2,0"
	# nothing stays on the nodes: an initiator whose secret covers only the metadata cannot make them read the data
	check_contains "secrets: a secret does not outlive its sub-query, its scope is kept" "$(sql "SET skein_cluster_nodes = '$NODES'; CREATE SECRET meta $secret, SCOPE '${other%/*}'); SELECT count(*) FROM iceberg_cluster('$other');")" "403"
	check "secrets: nothing left running" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"
}

case "$WHAT" in
suite) run_suite ;;
failures) run_failures ;;
wire) run_wire ;;
affinity) run_affinity ;;
secrets) run_secrets ;;
all)
	run_suite
	run_failures
	run_wire
	run_affinity
	if minio_up; then
		run_secrets
	else
		echo "secrets: NOT RUN, no MinIO at 127.0.0.1:9000"
	fi
	;;
*)
	echo "unknown selection $WHAT" >&2
	exit 2
	;;
esac
"$HERE/cluster.sh" stop > /dev/null 2>&1
echo "cluster checks=$checks failures=$failures"
[ "$failures" = 0 ]
