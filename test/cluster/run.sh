#!/usr/bin/env bash
# Distribution over the network: one initiator process and two worker processes on this machine.
#
#   run.sh [suite|failures|extend|stages|limits|session|wire|affinity|nodes|connections|shutdown|quack|tls|secrets|catalog|etcd|all]
#
# suite     test/local_cluster/run.sh against the two nodes (every check there, with remote workers), and a shuffled
#           aggregate on the nodes only and on the nodes and a worker of this process
# failures  what only exists with a network: nodes that cannot be reached, answer garbage or refuse this one
#           (another skein_cluster_secret), no built-in pages of brpc, cancelling, a worker that dies (after
#           its first rows: the query fails; before them: another node runs its splits again), an initiator that
#           dies. The same for a shuffled aggregate, whose nodes push to each other (a lost node always fails it),
#           and a sub-query whose exchange cannot be prepared
# extend    what runs above a shuffled aggregate and joins its final stage on the nodes (an aggregate, a top-n, the
#           filter of a HAVING), on two and on four nodes: the result, what each node returns, a node that dies and
#           a statement that is cancelled while such a stage runs
# stages    a join of two scans too large to be read in full, whose sides four nodes push to each other, with an
#           aggregate above it in its last stage: the result, a node that dies (before a row was used: the scan
#           starts over; switched off: the statement fails and names the node), a statement that is cancelled, an
#           error in a stage, a LIMIT that is met early, an initiator that dies; no sub-query and no exchange is
#           left on the nodes. A join with a small side, which is broadcast: the result, a statement that
#           is cancelled, a node and an initiator that die. A top-n the nodes return in
#           order: the result in its order, a statement that is cancelled, a node and an initiator that die
# limits    what a statement may use: its time (skein_query_timeout_ms cancels the sub-queries), what it reads
#           (skein_max_rows_to_read, skein_max_bytes_to_read cancel them too) and the node's
#           places for sub-queries (skein_max_subqueries: further sub-queries wait, or leave when cancelled; those
#           of shuffled aggregates do not wait: their statement fails, the node is busy) and the memory of its
#           operators (skein_worker_memory_limit, capped by the node's skein_max_subquery_memory)
# session   what the initiator's session has and the nodes do not: an extension only it has loaded, a table at a
#           path only it can read. Both fail with what to do about it. (What stays on the initiator by itself,
#           such as temporary tables and functions a client registered, is in test/local_cluster/cases.sql.)
# wire      how rows travel: chunks collected into batches, the compression settings (also between the nodes of a
#           shuffled aggregate), split read-ahead
# affinity  a file goes to the node its path hashes to, whichever initiator asks and however it lists the nodes
# nodes     skein_max_nodes on four nodes: a scan uses that many, the same ones for a table each time, the next one
#           in the ranking when one of them is down; a shuffled aggregate runs on the same few
# connections
#           two connections from a session to a node (one for sub-queries and their rows, one for every other
#           call), whatever ran over them before (statements, scans at once, a pause, a failed or cancelled
#           sub-query), and one each way between the nodes of a shuffled aggregate, which only send rows; a
#           connection that went away is replaced, so a session goes on after its nodes were restarted
# shutdown  a node closes its database while it runs a sub-query (also a shuffled one), or while an initiator keeps
#           an idle connection to it, or while the initiator holds its request for more splits: the process exits
#           cleanly, the database closes and its port is free again
# quack     clients reach the nodes over Quack, as a deployed cluster is used: every node serves Quack and has
#           skein_cluster_nodes set globally, and a statement a client sends to any node is distributed by it, with
#           the answer of one DuckDB; a client with another token is refused
# tls       the nodes and the initiator use TLS (skein_tls_cert_file, skein_tls_key_file, skein_tls_ca_file): a
#           shuffled aggregate, whose nodes push rows to each other, returns what this node computes; an
#           initiator without TLS, one with a certificate of another CA, and a node without TLS are not served
# secrets   the initiator's secrets reach nodes that have none of their own, for what they read and for the files of
#           a COPY they write to the bucket. Needs the MinIO of docker/compose.yml
#           (`docker compose -f docker/compose.yml up -d minio`) and test/bench/.venv; `all` runs it when MinIO
#           answers and says so when it does not.
# catalog   tables of an Iceberg REST catalog: read through iceberg_cluster(catalog_table := ...) with the temporary
#           credentials the catalog issues, which are renewed through the catalog when a worker's are refused.
#           Needs the catalog of docker/compose.yml (`docker compose -f docker/compose.yml up -d catalog &&
#           docker/catalog.sh`); `all` runs it when the catalog answers and says so when it does not.
# etcd      the nodes register themselves in etcd (skein_etcd_endpoints) and a session with no skein_cluster_nodes
#           runs its statements on those it reads there: a node that is killed is gone when its lease runs out, one
#           that ends takes its key along, a key that was deleted is written again, skein_cluster_nodes still wins,
#           and an etcd that cannot be reached is reported and fails nothing. Needs an etcd at $SKEIN_ETCD (default
#           127.0.0.1:2379; `docker run -d -p 127.0.0.1:2379:2379 quay.io/coreos/etcd:v3.5.17 etcd
#           --listen-client-urls http://0.0.0.0:2379 --advertise-client-urls http://0.0.0.0:2379`); `all` runs it
#           when etcd answers and says so when it does not. Reads files it writes itself, not the lake. Then the
#           configuration in etcd (skein_etcd_config_prefix): a session follows its changes, a key that fails fails
#           alone, nodes apply it before they serve, and a start while etcd is away applies the cached one.
#
# The long-running queries read the many_10k table (10,000 small files, in warehouse_big; see test/harness/lake/gen_lake.sh).
set -uo pipefail
shopt -u patsub_replacement 2> /dev/null || true
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SKEIN="$(cd "$HERE/../.." && pwd)"
source "$SKEIN/test/storage.sh"
# Sending rows costs nothing here and an exchange little to start, so that the optimizer distributes whatever it
# can: at the default cost the small tables of the fixture are read on this node. Not nothing to start: then a
# plan that gathers, scatters and gathers again is as good as any, for the little its last step saves on two nodes.
SKEIN_TEST_SESSION+=(-cmd "SET skein_cascades_cost_config = '{\"exchange_fixed_overhead\": 50, \"network_weight\": 0, \"funnel_sequential_cost_per_row\": 0}'")
export DUCKDB="${DUCKDB:-$SKEIN_RELEASE}"
export SKEIN_CLUSTER_DIR="${SKEIN_CLUSTER_DIR:-$SKEIN_STORAGE/test/cluster}"
DB="$SKEIN_LAKE/warehouse/db"
BIG="$SKEIN_LAKE/warehouse_big/db"
P1=47801
P2=47802
NODES="127.0.0.1:$P1,127.0.0.1:$P2"
P3=47803
P4=47804
NODES4="$NODES,127.0.0.1:$P3,127.0.0.1:$P4"
WHAT="${1:-all}"
checks=0
failures=0
# however the script ends, it leaves no node behind
trap '"$HERE/cluster.sh" stop > /dev/null 2>&1' EXIT
trap 'exit 130' INT TERM

sql() { # all output on one line
	"$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader <<< "$1" 2>&1 | sed $'s/\x1b\[[0-9;]*m//g' | grep -v '^$' | paste -sd'|' -
}

# SKEIN_PROGRESS: a file each check appends a line to as it ends, "ok" or its FAIL line (test/regress.sh reads it
# while the suite runs)
# The single-node statement a check compares a heavy one with: over iceberg_scan, without the condition that is
# only there to make the nodes work (md5(...) <> '' holds for every row), so that it costs this node nothing
scan_of() { sed -E "s/ WHERE md5\(repeat\([a-z.]+::VARCHAR, [0-9]+\)\) <> ''//" <<< "${1//iceberg_cluster/iceberg_scan}"; }
progress() { [ -z "${SKEIN_PROGRESS:-}" ] || echo "$1" >> "$SKEIN_PROGRESS"; }

# The statement $1 with {T} replaced by $2. (Not "${q//\{T\}/iceberg_scan('$p')}": bash 4.3 and later take the
# single quotes of such a replacement for quoting, so $p is not expanded.)
with_table() {
	local q="$1" t="$2"
	printf '%s' "${q//\{T\}/$t}"
}

check() { # name, actual, expected
	checks=$((checks + 1))
	if [ "$2" != "$3" ]; then
		failures=$((failures + 1))
		echo "FAIL $1: got [$2], expected [$3]"
		progress "FAIL $1: got [$2], expected [$3]"
	else
		progress ok
	fi
}

check_contains() { # name, actual, text
	checks=$((checks + 1))
	if [[ "$2" != *"$3"* ]]; then
		failures=$((failures + 1))
		echo "FAIL $1: got [$2], expected it to contain [$3]"
		progress "FAIL $1: got [$2], expected it to contain [$3]"
	else
		progress ok
	fi
}

status() { # column of skein_cluster_status for one node
	sql "SET skein_cluster_nodes = '127.0.0.1:$1'; SELECT $2 FROM skein_cluster_status();"
}

# Waits until no sub-query runs on the node; prints "idle", or "timeout" after five seconds
wait_idle() {
	for _ in $(seq 1 100); do
		if [ "$(status "$1" running)" = 0 ]; then
			echo "idle"
			return
		fi
		sleep 0.05
	done
	echo "timeout"
}

# Waits until a sub-query runs on each of the nodes; prints "running", or "timeout" after ten seconds
wait_running() {
	for _ in $(seq 1 100); do
		local all=1 port
		for port in "$@"; do
			[ "$(status "$port" running)" = 1 ] || all=0
		done
		if [ "$all" = 1 ]; then
			echo "running"
			return
		fi
		sleep 0.1
	done
	echo "timeout"
}

restart() {
	"$HERE/cluster.sh" stop > /dev/null 2>&1
	"$HERE/cluster.sh" start $P1 $P2 > /dev/null || exit 2
}

run_suite() {
	restart
	# (the summaries of agg and stress say which shapes of shuffled aggregates ran)
	SKEIN_NODES="$NODES" "$SKEIN/test/local_cluster/run.sh" all | grep -E '^(FAIL|agg|stress|checks=)|NOT RUN'
	local rc=${PIPESTATUS[0]}
	checks=$((checks + 1))
	[ "$rc" = 0 ] || failures=$((failures + 1))
	# every sub-query of the suite ended
	check "suite: nothing left running" "$(status $P1 running),$(status $P2 running)" "0,0"
	check "suite: no sub-query failed that should not have" "$(status $P1 "failed <= 10"),$(status $P2 "failed <= 10")" "true,true"
	# The shuffled aggregates of the suite ran in both shapes: on the nodes only, each finishing a bucket, and on
	# the nodes and a worker of this process, which the nodes read at the address this process listens on.
	local q="SELECT id % 13 AS g, count(*) AS n, sum(amount) AS a FROM {T} GROUP BY ALL" p="$DB/pos_part"
	local shape="SET skein_force_shuffle_aggregation = true;
CREATE TEMP TABLE c AS $(with_table "$q" "iceberg_cluster('$p')");
CREATE TEMP TABLE cuts AS SELECT concat_ws('+', string_agg(kind, '+') FILTER (kind NOT LIKE 'cascades-%' AND kind NOT IN ('order-dependent', 'broadcast', 'broadcast-exchange', 'stage-start-after', 'inline')), CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'stages' END) AS kinds FROM skein_last_cuts();
CREATE TEMP TABLE scans AS FROM skein_last_scans();
SELECT (SELECT count(*) FROM (FROM c EXCEPT ALL $(with_table "$q" "iceberg_scan('$p')"))), (SELECT count(*) FROM c), (SELECT kinds FROM cuts),
  (SELECT count(DISTINCT node_id) FROM scans WHERE error IS NULL), (SELECT string_agg(node_id, ' ' ORDER BY node_id) FROM scans WHERE rows > 0);"
	check "suite: a shuffled aggregate on the nodes only" "$(sql "SET skein_cluster_nodes = '$NODES'; $shape")" "0,13,stages,2,node-$P1 node-$P2"
	check "suite: a shuffled aggregate on the nodes and a worker of this process" "$(sql "SET skein_cluster_nodes = '$NODES'; SET skein_local_workers = 1; $shape")" "0,13,stages,3,local-0 node-$P1 node-$P2"
	check "suite: nothing left running after the shuffled aggregates" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"
	# the nodes count what their stages sent into exchanges and read from them; none is open any more
	local exchanged="exchange_rows_out > 0 AND exchange_rows_in > 0 AND exchange_open = 0"
	check "suite: the nodes count the rows of their exchanges" "$(status $P1 "$exchanged"),$(status $P2 "$exchanged")" "true,true"
	# What the nodes read: every row of the table's files once (before deletes, as the manifests count them), each
	# node what it was handed; the same under a shuffled aggregate, whose producing stage reads the table.
	local read="CREATE TEMP TABLE scans AS FROM skein_last_scans();
CREATE TEMP TABLE report AS FROM skein_last_report();
SELECT (SELECT sum(read_rows) = (SELECT sum(split_rows) FROM report) AND sum(read_rows) >= (SELECT count(*) FROM c) FROM scans),
  (SELECT bool_and(read_rows > 0 AND read_bytes > 0) FROM scans WHERE splits > 0), (SELECT count(*) FROM scans WHERE splits > 0) > 0;"
	check "suite: the nodes report what they read of a full scan" "$(sql "SET skein_cluster_nodes = '$NODES'; CREATE TEMP TABLE c AS FROM iceberg_cluster('$p'); $read")" "true,true,true"
	check "suite: the nodes report what they read for a shuffled aggregate" "$(sql "SET skein_cluster_nodes = '$NODES'; SET skein_force_shuffle_aggregation = true; CREATE TEMP TABLE c AS $(with_table "$q" "iceberg_cluster('$p')"); $read")" "true,true,true"
}

run_failures() {
	[ -d "$BIG/many_10k" ] || { echo "no many_10k table; run WAREHOUSE_DIR=$SKEIN_LAKE/warehouse_big test/harness/lake/gen_lake.sh many_10k" >&2; exit 2; }
	restart
	# (the filter runs on the initiator: the nodes, held back by its one-byte buffer, are still busy when they are
	# stopped)
	local slow="SET skein_gather_buffer_bytes = 1; SELECT count(*) FROM iceberg_cluster('$BIG/many_10k') WHERE sleep_ms(20) IS NULL OR id >= 0"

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
	got="$(sql "SET skein_cluster_nodes = '127.0.0.1:$P1,127.0.0.1:47899';
CREATE TEMP TABLE c AS FROM iceberg_cluster('$DB/pos_part');
SELECT nodes, skipped_nodes LIKE '127.0.0.1:47899: %', returned_rows = (SELECT count(*) FROM c), returned_bytes > 0, total_us > 0 FROM skein_last_report();
SELECT bytes > 0, elapsed_us > 0 FROM skein_last_scans() WHERE error IS NULL;
SELECT bytes, elapsed_us IS NULL FROM skein_last_scans() WHERE error IS NOT NULL;")"
	check "execution report: the node that was left out, what the other returned and how long it took" "$got" "1,true,true,true,true|true,true|0,true"

	# something that is not a skein node on a node's port: left out, with the reason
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
	check "a non-node on the port is left out: the statement runs on the other node" "${got%%|*}" "true"
	check_contains "a non-node on the port is left out: the reason" "$got" "skein: call to node 127.0.0.1:47897 failed"

	# a node of another build (during an upgrade): left out with both versions, the query runs on the rest
	local P3=47803
	SKEIN_NODE_SQL="SET GLOBAL skein_test_version = '9.9.9';" "$HERE/cluster.sh" start $P3 > /dev/null
	got="$(sql "SET skein_cluster_nodes = '127.0.0.1:$P1,127.0.0.1:$P3';
SELECT count(*) = (SELECT count(*) FROM iceberg_scan('$DB/pos_part')) FROM iceberg_cluster('$DB/pos_part');
SELECT node_id, error FROM skein_last_scans() WHERE error IS NOT NULL;
SELECT nodes, skipped_nodes LIKE '127.0.0.1:$P3: %different build%' FROM skein_last_report();")"
	check_contains "a node of another build is left out" "$got" "true|127.0.0.1:$P3,\"skein: node 127.0.0.1:$P3 runs a different build and is not used: it runs skein 9.9.9, this node $(sql "SELECT skein_version()")."
	check_contains "a node of another build: the report" "$got" "|1,true"
	got="$(sql "SET skein_cluster_nodes = '127.0.0.1:$P1,127.0.0.1:$P3';
SELECT address, reachable, same_build, skein_version, duckdb_version = version(), error IS NULL FROM skein_cluster_status() ORDER BY 1;")"
	check "cluster status shows the build of every node" "$got" "127.0.0.1:$P1,true,true,$(sql "SELECT skein_version()"),true,true|127.0.0.1:$P3,true,false,9.9.9,true,false"
	got="$(sql "SET skein_cluster_nodes = '127.0.0.1:$P3';
SELECT count(*) FROM iceberg_cluster('$DB/pos_part');")"
	check_contains "only nodes of another build: the query fails and says why" "$got" "no worker is available for the distributed scan (skein: node 127.0.0.1:$P3 runs a different build"
	"$HERE/cluster.sh" stop $P3 > /dev/null

	# a node of another skein_cluster_secret refuses the credentials of this one: not reachable, and says why
	local P5=47805
	SKEIN_NODE_SQL="SET GLOBAL skein_cluster_secret = 'another-secret';" "$HERE/cluster.sh" start $P5 > /dev/null
	got="$(sql "SET skein_cluster_nodes = '127.0.0.1:$P1,127.0.0.1:$P5';
SELECT address, reachable, coalesce(error LIKE '%refused%', false) FROM skein_cluster_status() ORDER BY 1;")"
	check "a node of another secret is refused" "$got" "127.0.0.1:$P1,true,false|127.0.0.1:$P5,false,true"
	"$HERE/cluster.sh" stop $P5 > /dev/null
	# brpc's built-in pages, which would show the process's internals, are not served on a node's port
	local page code
	for page in status vars; do
		code="$(curl -s -m 5 -o /dev/null -w '%{http_code}' "http://127.0.0.1:$P1/$page")"
		check "no built-in page /$page on the node's port" "$([ "$code" != 200 ] && echo none || echo "$code")" "none"
	done

	# an error on a worker reaches the user with the worker's name; the other worker is cancelled
	got="$(sql "SET skein_cluster_nodes = '$NODES';
SELECT count(*) FROM iceberg_cluster('$BIG/many_10k') WHERE CASE WHEN id = 150000 THEN error('boom') ELSE true END;")"
	# (a stage that reads the failed one may be the first to say so: it names the producer before the worker)
	check "worker error" "$([[ "$got" == *"boom (on "*"worker node-"* ]] && echo named || echo "$got")" "named"
	check "worker error: nothing left running" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"

	# LIMIT above a scan of 10,000 files goes to the workers: each stops by itself after its own 30 rows, and the
	# rows it has collected for a batch by then are sent before the end of the stream. The statements after it run
	# without the stage graph: their plans cannot be copied, and its gate would note that over the cuts of the LIMIT.
	restart
	got="$(sql "SET skein_cluster_nodes = '$NODES'; CREATE TEMP TABLE c AS FROM iceberg_cluster('$BIG/many_10k') LIMIT 30;
CREATE TEMP TABLE scans AS FROM skein_last_scans();
SELECT (SELECT count(*) FROM c), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM iceberg_scan('$BIG/many_10k'))),
  (SELECT concat_ws('+', string_agg(kind, '+') FILTER (kind NOT LIKE 'cascades-%' AND kind NOT IN ('order-dependent', 'broadcast', 'broadcast-exchange', 'stage-start-after', 'inline')), CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'stages' END) FROM skein_last_cuts()), (SELECT sum(splits) < 1000 FROM scans);")"
	check "worker limit: result, cut, few splits handed out" "$got" "30,0,stages,true"
	check "worker limit: nothing left running" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"

	# The initiator ends a scan of 10,000 files early (this LIMIT has an OFFSET that is not a constant and stays on
	# the initiator): the sub-queries are cancelled, quickly. (An exchange costs enough to start that the nodes only
	# scan, in one stage; with the suite's costs the LIMIT is a stage of its own, which ends the scans below it.)
	restart
	got="$(sql "SET skein_cluster_nodes = '$NODES'; SET skein_cascades_cost_config = '{\"exchange_fixed_overhead\": 5000}'; CREATE TEMP TABLE c AS FROM iceberg_cluster('$BIG/many_10k') LIMIT 3 OFFSET (SELECT 0); SELECT count(*) FROM c;" | sed 's/.*|//')"
	check "early end: result" "$got" "3"
	check "early end: nothing left running" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"
	check "early end: both sub-queries were cancelled" "$(status $P1 cancelled),$(status $P2 cancelled)" "1,1"
	c1="$(status $P1 max_cancel_us)"
	c2="$(status $P2 max_cancel_us)"
	echo "early end: sub-queries ended ${c1} us and ${c2} us after the cancel"
	check "early end: cancelled within 10 ms" "$([ "$c1" -lt 10000 ] && [ "$c2" -lt 10000 ] && echo yes)" "yes"

	# a worker is killed while it runs a sub-query: the query fails, the other worker stops
	restart
	"$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader <<< "SET skein_cluster_nodes = '$NODES'; $slow;" > "$SKEIN_CLUSTER_DIR/kill_worker.out" 2>&1 &
	local initiator=$!
	check "kill worker: the sub-queries were running" "$(wait_running $P1 $P2)" "running"
	# (once rows of the node have reached the initiator: one that is lost before is replaced by the other node)
	for _ in $(seq 1 100); do [ "$(status $P2 "data_batches > 0")" = true ] && break; sleep 0.1; done
	sleep 0.5
	kill -9 "$(cat "$SKEIN_CLUSTER_DIR/$P2.pid")"
	wait "$initiator"
	check_contains "kill worker: the query fails" "$(tr '\n' ' ' < "$SKEIN_CLUSTER_DIR/kill_worker.out")" "lost the connection to worker node-$P2"
	check "kill worker: the surviving worker stops" "$(wait_idle $P1)" "idle"
	check "kill worker: the surviving worker was cancelled" "$(status $P1 cancelled)" "1"

	# a worker is killed while it aggregates, before it returned a row: what it was handed runs again on the other
	# node and the query completes
	local heavy="SELECT cat, count(*), sum(id) FROM iceberg_cluster('$BIG/many_10k') WHERE md5(repeat(id::VARCHAR, 6000)) <> '' GROUP BY cat"
	# the same with ten times the work per row, for the statements whose initiator is killed: they must not end by
	# themselves before that
	local long="${heavy/6000/60000}"
	# (with $single: each task reads all of pos_part and joins it with its splits, in one stage. Grouped by region,
	# the join would run on this node.)
	local heavy_join="SELECT count(*), sum(f.id), sum(d.region) FROM iceberg_cluster('$BIG/many_10k') f JOIN iceberg_cluster('$DB/pos_part') d ON f.id % 2000 = d.id WHERE md5(repeat(f.id::VARCHAR, 6000)) <> ''"
	# (an exchange that costs this much to start, and rows that cost what they cost to send: the nodes aggregate
	# what they scan and this node merges their groups, in one stage, which is what a lost node's splits can be
	# handed on in. With the suite's costs the rows would come here as they are, in use at once.)
	local single="SET skein_cascades_cost_config = '{\"exchange_fixed_overhead\": 50000}';"
	local same="SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s))"
	local taken="SELECT count(*) FILTER (error LIKE 'lost before%'), count(*) FILTER (node_id LIKE '%~1' AND error IS NULL), sum(splits) FILTER (error IS NULL) FROM skein_last_scans()"
	kill_during() { # statements of the session; kills the second node 1.5 s into them
		"$HERE/cluster.sh" stop > /dev/null 2>&1
		SKEIN_NODE_SQL="SET GLOBAL threads = 2; " "$HERE/cluster.sh" start $P1 $P2 > /dev/null || exit 2
		"$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader <<< "SET skein_cluster_nodes = '$NODES'; $1" > "$SKEIN_CLUSTER_DIR/lost_worker.out" 2>&1 &
		local session=$!
		sleep 1.5
		kill -9 "$(cat "$SKEIN_CLUSTER_DIR/$P2.pid")"
		[ "${2:-}" = both ] && kill -9 "$(cat "$SKEIN_CLUSTER_DIR/$P1.pid")"
		wait "$session"
		grep -v '^$' "$SKEIN_CLUSTER_DIR/lost_worker.out" | paste -sd'|' -
	}
	check "lost worker: an aggregate completes on the other node" "$(kill_during "$single CREATE TEMP TABLE c AS $heavy; CREATE TEMP TABLE s AS $(scan_of "$heavy"); $same; $taken;")" "0,0|1,1,10000"
	check "lost worker: the surviving node is idle afterwards" "$(wait_idle $P1)" "idle"
	check "lost worker: a join the workers run completes on the other node" "$(kill_during "$single CREATE TEMP TABLE c AS $heavy_join; CREATE TEMP TABLE s AS $(scan_of "$heavy_join"); $same; SELECT count(*) FILTER (error LIKE 'lost before%'), count(*) FILTER (node_id LIKE '%~1' AND error IS NULL) FROM skein_last_scans();")" "0,0|1,1"
	check_contains "lost worker: switched off, the query fails" "$(kill_during "$single SET skein_retry_lost_workers = false; $heavy;")" "lost the connection to worker node-$P2"
	check_contains "lost worker: no node left, the query fails" "$(kill_during "$single $heavy;" both)" "no node could run its splits again"

	# A shuffled aggregate: the nodes push their output to each other, so no node can run the splits of a lost one
	# again: the others have taken in what it produced, and the sub-query of the node that survives fails or is
	# cancelled (it waits for the lost one's rows). No row of the scan has reached the plan above by then, so the
	# scan starts over on the node that is left and the statement completes.
	local shuffle="SET skein_force_shuffle_aggregation = true;"
	local restarted="SELECT count(*) FILTER (node_id = 'restart' AND error LIKE '%the scan started over without a node that was lost%') FROM skein_last_scans()"
	got="$(kill_during "$shuffle CREATE TEMP TABLE c AS $heavy; CREATE TEMP TABLE s AS $(scan_of "$heavy"); $same; $restarted;")"
	check "shuffle: a node is killed: the scan starts over on the other node" "$got" "0,0|1"
	check "shuffle: a node is killed: the surviving node stops, its exchange closed" "$(wait_idle $P1),$(status $P1 running),$(status $P1 exchange_open)" "idle,0,0"
	# (it learns of the loss through the exchange as soon as the initiator does: its first sub-query ends cancelled
	# by the initiator, or failed by itself when that was quicker; the one of the scan that started over completes)
	check "shuffle: a node is killed: the sub-queries of the surviving node ended" "$(status $P1 "cancelled + failed"),$(status $P1 completed)" "1,1"
	echo "shuffle: a node is killed: the surviving node's first sub-query ended $(status $P1 "CASE WHEN cancelled = 1 THEN 'cancelled' ELSE 'failed' END")"
	check_contains "shuffle: a node is killed: switched off, the query fails" "$(kill_during "SET skein_retry_lost_workers = false; $shuffle $heavy;")" "lost the connection"
	check_contains "shuffle: both nodes are killed: the query fails" "$(kill_during "$shuffle $heavy;" both)" "the scan could not start over without the node"

	# Two shuffled aggregates and the join of them, merged into one stage graph: a node lost before a row reached
	# the plan above starts the whole graph over on the node that is left
	local merged="$shuffle"
	local heavy_merge="SELECT x.cat, x.n, x.s, y.m FROM (SELECT cat, count(*) AS n, sum(id) AS s FROM iceberg_cluster('$BIG/many_10k') WHERE md5(repeat(id::VARCHAR, 6000)) <> '' GROUP BY cat) x JOIN (SELECT cat, max(id) AS m FROM iceberg_cluster('$BIG/many_10k') GROUP BY cat) y ON x.cat = y.cat"
	got="$(kill_during "$merged CREATE TEMP TABLE c AS $heavy_merge; SELECT (SELECT count(*) FILTER (kind = 'cascades-stage') > 0 FROM skein_last_cuts()), ($restarted); CREATE TEMP TABLE s AS $(scan_of "$heavy_merge"); $same;")"
	check "merged join: a node is killed: the stage graph starts over on the other node" "$got" "true,1|0,0"
	check "merged join: a node is killed: the surviving node stops, its exchange closed" "$(wait_idle $P1),$(status $P1 running),$(status $P1 exchange_open)" "idle,0,0"

	# A node that stops answering closes no connection: it is given up once it has not answered for
	# skein_node_timeout_ms, and then counts as lost. Its process is held up, not ended.
	hold_during() { # statements of the session; holds the second node up 1.5 s into them
		"$HERE/cluster.sh" stop > /dev/null 2>&1
		SKEIN_NODE_SQL="SET GLOBAL threads = 2; " "$HERE/cluster.sh" start $P1 $P2 > /dev/null || exit 2
		"$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader <<< "SET skein_cluster_nodes = '$NODES'; SET skein_node_timeout_ms = 1500; $1" > "$SKEIN_CLUSTER_DIR/held_worker.out" 2>&1 &
		local session=$!
		sleep 1.5
		kill -STOP "$(cat "$SKEIN_CLUSTER_DIR/$P2.pid")"
		wait "$session"
		kill -9 "$(cat "$SKEIN_CLUSTER_DIR/$P2.pid")"
		grep -v '^$' "$SKEIN_CLUSTER_DIR/held_worker.out" | paste -sd'|' -
	}
	local started=$SECONDS
	check "held worker: an aggregate completes on the other node" "$(hold_during "$single CREATE TEMP TABLE c AS $heavy; CREATE TEMP TABLE s AS $(scan_of "$heavy"); $same; $taken;")" "0,0|1,1,10000"
	check "held worker: the surviving node is idle afterwards" "$(wait_idle $P1)" "idle"
	check "held worker: a shuffled aggregate starts over on the other node" "$(hold_during "$shuffle CREATE TEMP TABLE c AS $heavy; CREATE TEMP TABLE s AS $(scan_of "$heavy"); $same; $restarted;")" "0,0|1"
	got="$(hold_during "$slow;")"
	check_contains "held worker: rows of the scan are in use: the query fails" "$got" "has not answered for"
	check_contains "held worker: rows of the scan are in use: it says why it did not start over" "$got" "rows of the scan were already in use"
	check "held worker: the surviving node stops" "$(wait_idle $P1)" "idle"
	check "held worker: none of the statements waited for the node" "$([ $((SECONDS - started)) -lt 120 ] && echo soon)" "soon"
	check_contains "held worker: not asked, the statement waits until its time is up" "$(hold_during "$single SET skein_node_timeout_ms = 0; SET skein_query_timeout_ms = 4000; $heavy;")" "the statement ran longer than skein_query_timeout_ms (4000 ms)"

	# the statement of a shuffled aggregate is cancelled (its time is up) while both stages run on both nodes
	restart
	got="$(sql "SET skein_cluster_nodes = '$NODES'; $shuffle SET skein_query_timeout_ms = 500; $heavy;")"
	check_contains "shuffle: cancelled: the statement fails" "$got" "the statement ran longer than skein_query_timeout_ms (500 ms)"
	check "shuffle: cancelled: both nodes stop" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"
	check "shuffle: cancelled: no exchange is left open" "$(status $P1 exchange_open),$(status $P2 exchange_open)" "0,0"
	check "shuffle: cancelled: both sub-queries were cancelled" "$(status $P1 cancelled),$(status $P2 cancelled)" "1,1"

	# the initiator of a shuffled aggregate is killed: both nodes stop, the exchange between them with them
	restart
	"$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader <<< "SET skein_cluster_nodes = '$NODES'; $shuffle $long;" > /dev/null 2>&1 &
	initiator=$!
	check "shuffle: kill initiator: the sub-queries were running" "$(wait_running $P1 $P2)" "running"
	kill -9 "$initiator"
	wait "$initiator" 2> /dev/null
	check "shuffle: kill initiator: the nodes stop" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"
	check "shuffle: kill initiator: no exchange is left open" "$(status $P1 exchange_open),$(status $P2 exchange_open)" "0,0"
	check "shuffle: kill initiator: the sub-queries were cancelled" "$(status $P1 cancelled),$(status $P2 cancelled)" "1,1"

	# a node that cannot be reached is left out; the shuffled aggregate runs on the rest
	local grouped="SELECT id % 13 AS g, count(*) AS n, sum(amount) AS a FROM {T} GROUP BY ALL"
	got="$(sql "SET skein_cluster_nodes = '127.0.0.1:$P1,127.0.0.1:47899'; $shuffle
CREATE TEMP TABLE c AS $(with_table "$grouped" "iceberg_cluster('$DB/pos_part')");
CREATE TEMP TABLE cuts AS SELECT concat_ws('+', string_agg(kind, '+') FILTER (kind NOT LIKE 'cascades-%' AND kind NOT IN ('order-dependent', 'broadcast', 'broadcast-exchange', 'stage-start-after', 'inline')), CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'stages' END) AS kinds FROM skein_last_cuts();
SELECT (SELECT count(*) FROM (FROM c EXCEPT ALL $(with_table "$grouped" "iceberg_scan('$DB/pos_part')"))), (SELECT count(*) FROM c), (SELECT kinds FROM cuts);
SELECT DISTINCT node_id, error IS NULL FROM skein_last_scans() ORDER BY 1;")"
	check "shuffle: an unreachable node is left out" "$got" "0,13,stages|127.0.0.1:47899,false|node-$P1,true"

	# An error of one node's producing stage (the row with that id is in one file, and one node scans it) fails
	# both nodes: it ends the buckets it sends the other with the error, and it stops reading the other's, which
	# stops that node's producer. Whichever node reaches the initiator first, the user gets the error itself, never
	# only that the exchange was cancelled.
	restart
	local boom="SELECT id % 1000 AS g, sum(CASE WHEN id = 150000 THEN error('boom') ELSE 1 END) FROM iceberg_cluster('$BIG/many_10k') GROUP BY ALL"
	local errors=""
	for _ in 1 2 3 4 5 6 7 8; do
		got="$(sql "SET skein_cluster_nodes = '$NODES'; $shuffle $boom;")"
		if [[ "$got" == *"boom"* && "$got" != *"the exchange was cancelled"* ]]; then
			errors+="boom "
		else
			errors+="[$got] "
		fi
	done
	check "shuffle: an error on one node is what the user gets, every time" "$errors" "boom boom boom boom boom boom boom boom "
	check "shuffle: an error on one node: both nodes stop" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"
	check "shuffle: an error on one node: no exchange is left open" "$(status $P1 exchange_open),$(status $P2 exchange_open)" "0,0"

	# the initiator is killed while its query runs: both workers notice and stop
	restart
	"$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader <<< "SET skein_cluster_nodes = '$NODES'; $slow;" > /dev/null 2>&1 &
	initiator=$!
	check "kill initiator: the sub-queries were running" "$(wait_running $P1 $P2)" "running"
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

# What sits above a shuffled aggregate joins its final stage: the nodes run it on the
# groups they finish, and the initiator gathers what is left.
run_extend() {
	[ -d "$BIG/many_10k" ] || { echo "no many_10k table" >&2; exit 2; }
	local on="SET skein_force_shuffle_aggregation = true;" p="$DB/pos_part"
	local inner="SELECT id % 97 AS g, count(*) AS n, sum(id) AS s FROM {T} GROUP BY ALL"
	start4() { # SQL the nodes start with
		"$HERE/cluster.sh" stop > /dev/null 2>&1
		SKEIN_NODE_SQL="${1:-}" "$HERE/cluster.sh" start $P1 $P2 $P3 $P4 > /dev/null || exit 2
	}
	# rows only one side has (twice), rows, cuts, rows each node returned (those of its last stage), rows returned
	# in all = rows of the result, every row sent into the exchange was read from it
	extended() { # nodes, query over {T}, settings
		sql "SET skein_cluster_nodes = '$1'; $on ${3:-}
CREATE TEMP TABLE c AS $(with_table "$2" "iceberg_cluster('$p')");
CREATE TEMP TABLE cuts AS SELECT concat_ws('+', string_agg(kind, '+') FILTER (kind NOT LIKE 'cascades-%' AND kind NOT IN ('order-dependent', 'broadcast', 'broadcast-exchange', 'stage-start-after', 'inline')), CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'stages' END) AS kinds FROM skein_last_cuts();
CREATE TEMP TABLE scans AS FROM skein_last_scans();
CREATE TEMP TABLE s AS $(with_table "$2" "iceberg_scan('$p')");
SELECT (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)), (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM c),
  (SELECT kinds FROM cuts), (SELECT string_agg(rows::VARCHAR, ' ' ORDER BY node_id) FROM scans WHERE stage = 1),
  (SELECT sum(rows) = (SELECT count(*) FROM c) FROM scans), (SELECT sum(exchange_rows_out) = sum(exchange_rows_in) FROM scans);"
	}
	local kinds="stages"
	local outer="SELECT count(*) AS c, sum(n) AS n, sum(s) AS s FROM ($inner)"
	local topn="SELECT g, n FROM ($inner) ORDER BY n DESC, g LIMIT 7"
	local having="$inner HAVING count(*) > 22"

	start4
	# an aggregate without group keys: every node returns the one row of its states
	check "extend: an aggregate, 4 nodes" "$(extended "$NODES4" "$outer")" "0,0,1,$kinds,1 1 1 1,false,true"
	# a top-n: every node returns its own first 7
	check "extend: a top-n, 4 nodes" "$(extended "$NODES4" "$topn")" "0,0,7,$kinds,7 7 7 7,false,true"
	# HAVING: the nodes return the groups that pass, and no other
	check "extend: HAVING, 4 nodes" "$(extended "$NODES4" "$having" | cut -d, -f1-4,6-7)" "0,0,8,$kinds,true,true"
	check "extend: nothing left running" "$(wait_idle $P1),$(wait_idle $P2),$(wait_idle $P3),$(wait_idle $P4)" "idle,idle,idle,idle"
	# A LIMIT ends every final stage after its first row, while the exchanges below still hold the other groups:
	# one row comes back, a group of the aggregate, and the nodes are left with nothing running and nothing open.
	# (Which group is not defined without an ORDER BY, hence the order-dependent note.)
	local limit1="SELECT * FROM ($inner) LIMIT 1" got
	got="$(sql "SET skein_cluster_nodes = '$NODES4'; $on
CREATE TEMP TABLE c AS $(with_table "$limit1" "iceberg_cluster('$p')");
CREATE TEMP TABLE cuts AS SELECT concat_ws('+', string_agg(kind, '+') FILTER (kind NOT LIKE 'cascades-%' AND kind NOT IN ('order-dependent', 'broadcast', 'broadcast-exchange', 'stage-start-after', 'inline')), CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'stages' END) AS kinds FROM skein_last_cuts();
SELECT (SELECT count(*) FROM c), (SELECT count(*) FROM (FROM c EXCEPT ALL $(with_table "$inner" "iceberg_scan('$p')"))), (SELECT kinds FROM cuts);")"
	check "extend: LIMIT 1 returns one row" "$got" "1,0,$kinds"
	check "extend: LIMIT 1: the nodes stop" "$(wait_idle $P1),$(wait_idle $P2),$(wait_idle $P3),$(wait_idle $P4)" "idle,idle,idle,idle"
	check "extend: LIMIT 1: nothing runs, no exchange is left open" "$(status $P1 "running + exchange_open"),$(status $P2 "running + exchange_open"),$(status $P3 "running + exchange_open"),$(status $P4 "running + exchange_open")" "0,0,0,0"
	check "extend: LIMIT 1: the nodes run the next one" "$(extended "$NODES4" "$outer")" "0,0,1,$kinds,1 1 1 1,false,true"
	# The nodes and a worker of this process: the final stage, with what joined it, runs where the groups are
	# finished, whichever side that is.
	local here="SET skein_local_workers = 1;"
	check "extend: an aggregate, 2 nodes and a worker here" "$(extended "$NODES" "$outer" "$here" | cut -d, -f1-4)" "0,0,1,$kinds"
	check "extend: a top-n, 2 nodes and a worker here" "$(extended "$NODES" "$topn" "$here" | cut -d, -f1-4)" "0,0,7,$kinds"
	check "extend: HAVING, 2 nodes and a worker here" "$(extended "$NODES" "$having" "$here" | cut -d, -f1-4)" "0,0,8,$kinds"
	check "extend: nothing left running with a worker here" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"

	# (a node killed or the statement cancelled while stages run on four nodes: run_stages)
	local heavy="SELECT count(*), sum(n), sum(s) FROM (SELECT id % 1000 AS g, count(*) AS n, sum(id) AS s FROM iceberg_cluster('$BIG/many_10k') WHERE md5(repeat(id::VARCHAR, 12000)) <> '' GROUP BY ALL)"
	local result="1000,200000,19999900000" got
	start4 "SET GLOBAL threads = 2; "

	# the nodes run the next one
	got="$(sql "SET skein_cluster_nodes = '$NODES4'; $on $heavy; SELECT concat_ws('+', string_agg(kind, '+') FILTER (kind NOT LIKE 'cascades-%' AND kind NOT IN ('order-dependent', 'broadcast', 'broadcast-exchange', 'stage-start-after', 'inline')), CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'stages' END) FROM skein_last_cuts();
SELECT string_agg(rows::VARCHAR, ' ' ORDER BY node_id) FROM skein_last_scans() WHERE stage = 1;")"
	check "extend: the nodes run the next one" "$got" "$result|$kinds|1 1 1 1"
	check "extend: the next one is what this node computes" "$(sql "SELECT count(*), sum(n), sum(s) FROM (SELECT id % 1000 AS g, count(*) AS n, sum(id) AS s FROM iceberg_scan('$BIG/many_10k') GROUP BY ALL);")" "$result"
	check "extend: nothing left running afterwards" "$(wait_idle $P1),$(wait_idle $P2),$(wait_idle $P3),$(wait_idle $P4)" "idle,idle,idle,idle"
	"$HERE/cluster.sh" stop $P3 $P4 > /dev/null 2>&1
}

# A statement of several stages on four nodes: a join of many_10k with itself on its id, both sides too large to be
# read in full, so every node pushes the rows of both sides to whoever joins them. The aggregate above the join runs
# in the last stage. However such a statement ends, the nodes are left with nothing running and no exchange open.
run_stages() {
	[ -d "$BIG/many_10k" ] || { echo "no many_10k table" >&2; exit 2; }
	local big="iceberg_cluster('$BIG/many_10k')"
	local set="SET skein_cluster_nodes = '$NODES4';"
	local join="SELECT count(*), sum(a.id) FROM $big a JOIN $big b ON a.id = b.id"
	local result="200000,19999900000"
	# (the filter is the left side's: the stage that scans it is at work for seconds)
	local heavy="$join WHERE md5(repeat(a.id::VARCHAR, 12000)) <> ''"
	local long="${heavy/12000/120000}"
	local all=($P1 $P2 $P3 $P4) port got
	stages_start() { # SQL the nodes start with
		"$HERE/cluster.sh" stop > /dev/null 2>&1
		SKEIN_NODE_SQL="${1:-}" "$HERE/cluster.sh" start $P1 $P2 $P3 $P4 > /dev/null || exit 2
	}
	stages_idle() { # ports: "idle" for each node that runs nothing
		local line=""
		for port in "$@"; do
			line+="$(wait_idle "$port") "
		done
		echo "$line"
	}
	stages_left() { # ports: what each node still runs or holds open
		local line=""
		for port in "$@"; do
			line+="$(status "$port" "running + queued + exchange_open") "
		done
		echo "$line"
	}

	stages_start
	# the join, where it was cut, the nodes whose last stage returned a row, and every row of both sides pushed
	# into the exchanges and read from them
	got="$(sql "$set $join;
SELECT count(*) FILTER (kind = 'cascades-exchange' AND detail LIKE '% HASH by %') > 0, count(*) FILTER (kind LIKE 'no-%') FROM skein_last_cuts();
SELECT count(DISTINCT node_id), sum(rows), sum(exchange_rows_out), sum(exchange_rows_in) FROM skein_last_scans() WHERE error IS NULL;")"
	check "stages: a join of two large scans on four nodes" "$got" "$result|true,0|4,4,400000,400000"
	check "stages: it is what this node computes" "$(sql "${join//iceberg_cluster/iceberg_scan};")" "$result"
	check "stages: nothing left running" "$(stages_idle "${all[@]}")" "idle idle idle idle "
	check "stages: nothing runs, no exchange is left open" "$(stages_left "${all[@]}")" "0 0 0 0 "

	# A LIMIT above the join is met by the first rows of any node, while the stages below still hold the rest:
	# the nodes stop, and run the next statement.
	got="$(sql "$set SELECT count(*) FROM (SELECT a.id FROM $big a JOIN $big b ON a.id = b.id LIMIT 1);")"
	check "stages: LIMIT 1 returns one row" "$got" "1"
	check "stages: LIMIT 1: the nodes stop" "$(stages_idle "${all[@]}")" "idle idle idle idle "
	check "stages: LIMIT 1: nothing runs, no exchange is left open" "$(stages_left "${all[@]}")" "0 0 0 0 "
	check "stages: LIMIT 1: the nodes run the next one" "$(sql "$set $join;")" "$result"

	# An error of an expression in the last stage, on the one node that joins the rows it is about: the other nodes
	# only learn that their rows are no longer read. Whichever node reaches the initiator first, the user gets the
	# error itself, never only that the exchange was cancelled. (An error in a stage that scans: the shuffle above.)
	local boom errors
	for boom in "a.id + b.id = 300000"; do
		errors=""
		for _ in 1 2 3 4 5 6 7 8; do
			got="$(sql "$set $join WHERE CASE WHEN $boom THEN error('boom') ELSE true END;")"
			if [[ "$got" == *"boom"* && "$got" != *"the exchange was cancelled"* && "$got" != *"Interrupted"* ]]; then
				errors+="boom "
			else
				errors+="[$got] "
			fi
		done
		check "stages: an error where $boom is what the user gets, every time" "$errors" "boom boom boom boom boom boom boom boom "
		check "stages: an error where $boom: the nodes stop" "$(stages_idle "${all[@]}")" "idle idle idle idle "
		check "stages: an error where $boom: nothing runs, no exchange is left open" "$(stages_left "${all[@]}")" "0 0 0 0 "
	done

	# A node is killed while the four of them run the stages: no row of the scan has reached the plan above, so it
	# starts over on the three that are left and the statement returns what it returns on four. The sub-queries of
	# the first run stop and close their exchanges.
	stages_start "SET GLOBAL threads = 2; "
	local out="$SKEIN_CLUSTER_DIR/stages_lost.out" started=$SECONDS session
	"$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader <<< "$set $heavy;
SELECT count(*) FILTER (node_id = 'restart' AND error LIKE '%the scan started over without a node that was lost%') > 0 FROM skein_last_scans();" > "$out" 2>&1 &
	session=$!
	sleep 1.5
	check "stages: a node is killed: the sub-queries were running" "$(status $P1 running),$(status $P3 running),$(status $P4 running)" "1,1,1"
	kill -9 "$(cat "$SKEIN_CLUSTER_DIR/$P2.pid")"
	wait "$session"
	got="$(grep -v '^$' "$out" | paste -sd'|' -)"
	check "stages: a node is killed: the statement completes on the others, within 60 s" "$got,$([ $((SECONDS - started)) -lt 60 ] && echo "soon")" "$result|true,soon"
	check "stages: a node is killed: the other nodes stop" "$(stages_idle $P1 $P3 $P4)" "idle idle idle "
	check "stages: a node is killed: nothing runs, no exchange is left open" "$(stages_left $P1 $P3 $P4)" "0 0 0 "

	# switched off, the statement fails and says which node it lost
	stages_start "SET GLOBAL threads = 2; "
	"$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader <<< "$set SET skein_retry_lost_workers = false; $heavy;" > "$out" 2>&1 &
	session=$!
	sleep 1.5
	kill -9 "$(cat "$SKEIN_CLUSTER_DIR/$P2.pid")"
	wait "$session"
	got="$(grep -v '^$' "$out" | paste -sd'|' -)"
	check_contains "stages: a node is killed, switched off: the statement fails and names the node" "$got" "node-$P2"
	check "stages: a node is killed, switched off: no result" "$([[ "$got" == *"$result"* ]] && echo "result")" ""
	check "stages: a node is killed, switched off: the other nodes stop" "$(stages_idle $P1 $P3 $P4)" "idle idle idle "
	check "stages: a node is killed, switched off: nothing runs, no exchange is left open" "$(stages_left $P1 $P3 $P4)" "0 0 0 "

	# the statement is cancelled (its time is up) while the stages run on the four nodes
	stages_start "SET GLOBAL threads = 2; "
	got="$(sql "$set SET skein_query_timeout_ms = 500; $heavy;")"
	check_contains "stages: cancelled: the statement fails" "$got" "the statement ran longer than skein_query_timeout_ms (500 ms)"
	check "stages: cancelled: the nodes stop" "$(stages_idle "${all[@]}")" "idle idle idle idle "
	check "stages: cancelled: nothing runs, no exchange is left open" "$(stages_left "${all[@]}")" "0 0 0 0 "
	check "stages: cancelled: no sub-query completed" "$(status $P1 completed),$(status $P2 completed),$(status $P3 completed),$(status $P4 completed)" "0,0,0,0"

	# the initiator is killed while the stages run: every node notices and stops, the exchanges between them too
	stages_start "SET GLOBAL threads = 2; "
	"$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader <<< "$set $long;" > /dev/null 2>&1 &
	session=$!
	check "stages: kill initiator: the sub-queries were running" "$(wait_running "${all[@]}")" "running"
	kill -9 "$session"
	wait "$session" 2> /dev/null
	check "stages: kill initiator: the nodes stop" "$(stages_idle "${all[@]}")" "idle idle idle idle "
	check "stages: kill initiator: nothing runs, no exchange is left open" "$(stages_left "${all[@]}")" "0 0 0 0 "
	check "stages: kill initiator: no sub-query completed" "$(status $P1 completed),$(status $P2 completed),$(status $P3 completed),$(status $P4 completed)" "0,0,0,0"

	# the nodes run the next one
	got="$(sql "$set $join; SELECT count(DISTINCT node_id) FROM skein_last_scans() WHERE error IS NULL;")"
	check "stages: the nodes run the next one" "$got" "$result|4"
	check "stages: nothing left running afterwards" "$(stages_idle "${all[@]}")" "idle idle idle idle "

	# A broadcast exchange: the small side of a join is a stage of its own whose rows go to every node. However
	# such a statement ends, the nodes are left with nothing running and no exchange open. (Sending rows costs
	# what it costs: with the suite's free network both sides are shuffled.)
	local broadcast="SET skein_cluster_nodes = '$NODES4'; SET skein_cascades_cost_config = '{\"exchange_fixed_overhead\": 50}';"
	local small="iceberg_cluster('$DB/pos_part')"
	local bjoin="SELECT count(*), sum(f.id) FROM $big f JOIN $small d ON f.id % 2000 = d.id"
	local bheavy="$bjoin WHERE md5(repeat(f.id::VARCHAR, 12000)) <> ''"
	local bresult
	bresult="$(sql "${bjoin//iceberg_cluster/iceberg_scan};")"
	stages_start
	got="$(sql "$broadcast $bjoin; SELECT count(*) FILTER (kind = 'cascades-exchange' AND detail LIKE '% BROADCAST%') > 0 FROM skein_last_cuts();")"
	check "stages: broadcast exchange: a join with a small side on four nodes" "$got" "$bresult|true"
	check "stages: broadcast exchange: nothing runs, no exchange is left open" "$(stages_left "${all[@]}")" "0 0 0 0 "

	stages_start "SET GLOBAL threads = 2; "
	got="$(sql "$broadcast SET skein_query_timeout_ms = 500; $bheavy;")"
	check_contains "stages: broadcast exchange: cancelled: the statement fails" "$got" "the statement ran longer than skein_query_timeout_ms (500 ms)"
	check "stages: broadcast exchange: cancelled: the nodes stop" "$(stages_idle "${all[@]}")" "idle idle idle idle "
	check "stages: broadcast exchange: cancelled: nothing runs, no exchange is left open" "$(stages_left "${all[@]}")" "0 0 0 0 "

	stages_start "SET GLOBAL threads = 2; "
	"$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader <<< "$broadcast $bheavy;" > "$out" 2>&1 &
	session=$!
	sleep 1.5
	kill -9 "$(cat "$SKEIN_CLUSTER_DIR/$P2.pid")"
	wait "$session"
	check "stages: broadcast exchange: a node is killed: the other nodes stop" "$(stages_idle $P1 $P3 $P4)" "idle idle idle "
	check "stages: broadcast exchange: a node is killed: nothing runs, no exchange is left open" "$(stages_left $P1 $P3 $P4)" "0 0 0 "

	stages_start "SET GLOBAL threads = 2; "
	"$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader <<< "$broadcast ${bheavy/12000/120000};" > /dev/null 2>&1 &
	session=$!
	check "stages: broadcast exchange: kill initiator: the sub-queries were running" "$(wait_running "${all[@]}")" "running"
	kill -9 "$session"
	wait "$session" 2> /dev/null
	check "stages: broadcast exchange: kill initiator: the nodes stop" "$(stages_idle "${all[@]}")" "idle idle idle idle "
	check "stages: broadcast exchange: kill initiator: nothing runs, no exchange is left open" "$(stages_left "${all[@]}")" "0 0 0 0 "

	# A top-n on the nodes: each node returns its own top-n and the top-n here merges them (the gather below a
	# top-n does not keep an order: the top-n sorts what it reads). However such a statement ends, the nodes are left with nothing running and no exchange open.
	local ordered="SET skein_cluster_nodes = '$NODES4';"
	local otop="SELECT id, id % 7 AS k FROM $big ORDER BY id % 7, id DESC LIMIT 4000 OFFSET 100"
	local oheavy="SELECT id FROM $big WHERE md5(repeat(id::VARCHAR, 12000)) <> '' ORDER BY id DESC LIMIT 4000"
	local oresult
	oresult="$(sql "${otop//iceberg_cluster/iceberg_scan};")"
	stages_start
	got="$(sql "$ordered $otop; SELECT count(*) FILTER (kind = 'cascades-limit' AND detail LIKE 'TopN merge %') > 0 FROM skein_last_cuts();")"
	check "stages: ordered gather: a top-n on four nodes, in its order" "$got" "$oresult|true"
	check "stages: ordered gather: nothing runs, no exchange is left open" "$(stages_left "${all[@]}")" "0 0 0 0 "

	stages_start "SET GLOBAL threads = 2; "
	got="$(sql "$ordered SET skein_query_timeout_ms = 500; $oheavy;")"
	check_contains "stages: ordered gather: cancelled: the statement fails" "$got" "the statement ran longer than skein_query_timeout_ms (500 ms)"
	check "stages: ordered gather: cancelled: the nodes stop" "$(stages_idle "${all[@]}")" "idle idle idle idle "
	check "stages: ordered gather: cancelled: nothing runs, no exchange is left open" "$(stages_left "${all[@]}")" "0 0 0 0 "

	stages_start "SET GLOBAL threads = 2; "
	"$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader <<< "$ordered $oheavy;" > "$out" 2>&1 &
	session=$!
	sleep 1.5
	kill -9 "$(cat "$SKEIN_CLUSTER_DIR/$P2.pid")"
	wait "$session"
	check "stages: ordered gather: a node is killed: the other nodes stop" "$(stages_idle $P1 $P3 $P4)" "idle idle idle "
	check "stages: ordered gather: a node is killed: nothing runs, no exchange is left open" "$(stages_left $P1 $P3 $P4)" "0 0 0 "

	stages_start "SET GLOBAL threads = 2; "
	"$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader <<< "$ordered ${oheavy/12000/120000};" > /dev/null 2>&1 &
	session=$!
	check "stages: ordered gather: kill initiator: the sub-queries were running" "$(wait_running "${all[@]}")" "running"
	kill -9 "$session"
	wait "$session" 2> /dev/null
	check "stages: ordered gather: kill initiator: the nodes stop" "$(stages_idle "${all[@]}")" "idle idle idle idle "
	check "stages: ordered gather: kill initiator: nothing runs, no exchange is left open" "$(stages_left "${all[@]}")" "0 0 0 0 "
	"$HERE/cluster.sh" stop $P3 $P4 > /dev/null 2>&1
}

# The scan of many_10k is cut below an aggregate that cannot be split, so every row travels to the initiator:
# 10,000 chunks of 20 rows. Prints the result and the cuts. The statement also reads iceberg_scan, whose plan
# cannot be copied: the stage graph gate notes no-stage-graph and the cuts are those without it.
wire_run() { # SQL the nodes start with
	"$HERE/cluster.sh" stop > /dev/null 2>&1
	SKEIN_NODE_SQL="$1" "$HERE/cluster.sh" start $P1 $P2 > /dev/null || exit 2
	# (the rows of the table come to this node as they are: an aggregate over the scan would run on the nodes, which
	# then send a few groups)
	sql "SET skein_cluster_nodes = '$NODES';
CREATE TEMP TABLE w AS FROM iceberg_cluster('$BIG/many_10k');
SELECT (SELECT (arg_max(id, amount, 1), count(*), sum(amount)) FROM w)
     = (SELECT (arg_max(id, amount, 1), count(*), sum(amount)) FROM iceberg_scan('$BIG/many_10k')),
  (SELECT count(*) FROM (FROM iceberg_cluster('$DB/pos_part') EXCEPT ALL FROM iceberg_scan('$DB/pos_part')));
SELECT concat_ws('+', string_agg(kind, '+') FILTER (kind NOT LIKE 'cascades-%' AND kind NOT IN ('order-dependent', 'broadcast', 'broadcast-exchange', 'stage-start-after', 'inline')), CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'stages' END) FROM skein_last_cuts();"
}

run_session() {
	restart
	local remote="SET skein_cluster_nodes = '$NODES';"
	# an extension of DuckDB's tests, built next to the binary; the nodes never load it
	local demo="$(dirname "$DUCKDB")/test/extension/loadable_extension_demo.duckdb_extension"
	if [ -f "$demo" ]; then
		got="$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -unsigned -csv -noheader -c "$remote LOAD '$demo'; SELECT count(*) FROM iceberg_cluster('$DB/pos_part');" 2>&1 < /dev/null | paste -sd'|' -)"
		check_contains "session: an extension the nodes do not have" "$got" "the initiator has loaded the extension \"loadable_extension_demo\", which this node does not have and cannot load: install it on every node, or run the statement in a session that has not loaded it (on worker node-"
		got="$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -unsigned -csv -noheader -c "LOAD '$demo'; SET skein_local_workers = 2; SELECT count(*) = (SELECT count(*) FROM iceberg_scan('$DB/pos_part')) FROM iceberg_cluster('$DB/pos_part');" 2>&1 < /dev/null | paste -sd'|' -)"
		check "session: workers of this process have its extensions" "$got" "true"
	else
		echo "session: extension check NOT RUN, no $demo"
	fi
	# a table whose files a node cannot open: a copy of pos_part with one data file removed, read at its new place
	local moved="$TMPDIR/session_moved_part"
	rm -rf "$moved" && cp -R "$DB/pos_part" "$moved"
	local file
	file="$(sql "SELECT replace(file_path, 'file:', '') FROM iceberg_scan_plan('$DB/pos_part') ORDER BY 1 LIMIT 1;")"
	rm "$moved/${file#"$DB/pos_part/"}"
	got="$(sql "$remote SELECT sum(id) FROM iceberg_cluster('$moved', allow_moved_paths = true);")"
	check_contains "session: a file a node cannot open: the node's error" "$got" "No such file or directory (on worker node-"
	check_contains "session: a file a node cannot open: what to do" "$got" "\"$moved\" is a path of the initiator's file system: every node reads the files itself and needs them at the same path"
	got="$(sql "SET skein_local_workers = 2; SELECT sum(id) FROM iceberg_cluster('$moved', allow_moved_paths = true);")"
	check "session: workers of this process are not told about the path" "$([[ "$got" == *"No such file or directory (on worker local-"* && "$got" != *"initiator's file system"* ]] && echo plain)" "plain"
	rm -rf "$moved"
	check "session: nothing left running" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"
}

wire_counters() { # expression over the counters, true on both nodes
	echo "$(status $P1 "$1"),$(status $P2 "$1")"
}

run_wire() {
	[ -d "$BIG/many_10k" ] || { echo "no many_10k table" >&2; exit 2; }

	# defaults: several chunks per batch; a split request covers several splits once the scan has run dry.
	# Every execution thread collects its own batch, and a batch whose rows have waited more than 5 ms goes out
	# part full, so the number of chunks in a batch varies with how fast the rows are produced and with the
	# number of threads: only that there are fewer batches than chunks is checked.
	check "wire defaults: result" "$(wire_run "")" "true,0|stages"
	check "wire defaults: chunks are collected into batches" "$(wire_counters "data_chunks > 4000 AND data_batches < data_chunks")" "true,true"
	check "wire defaults: nothing left running" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"
	check "wire defaults: batches compressed" "$(wire_counters "data_compressed_batches > 0 AND data_wire_bytes < data_raw_bytes")" "true,true"
	echo "wire defaults: node $P1 sent $(status $P1 "data_chunks || ' chunks in ' || data_batches || ' batches, asked ' || task_requests || ' times for splits'" | tr -d '"')"

	# (auto, lz4 for every chunk, none and small batches: loopback_node.test)

	# a shuffled aggregate of 200,000 groups: the nodes send each other their buckets as they send rows to the
	# initiator, compressed or not
	local grouped="SELECT id, count(*), sum(amount), max(ts) FROM {T} GROUP BY id" setting
	for setting in lz4 none; do
		"$HERE/cluster.sh" stop > /dev/null 2>&1
		SKEIN_NODE_SQL="SET GLOBAL skein_wire_compression = '$setting';" "$HERE/cluster.sh" start $P1 $P2 > /dev/null || exit 2
		check "wire $setting: a shuffled aggregate" "$(sql "SET skein_cluster_nodes = '$NODES'; SET skein_force_shuffle_aggregation = true;
CREATE TEMP TABLE c AS $(with_table "$grouped" "iceberg_cluster('$BIG/many_10k')");
CREATE TEMP TABLE cuts AS SELECT concat_ws('+', string_agg(kind, '+') FILTER (kind NOT LIKE 'cascades-%' AND kind NOT IN ('order-dependent', 'broadcast', 'broadcast-exchange', 'stage-start-after', 'inline')), CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'stages' END) AS kinds FROM skein_last_cuts();
CREATE TEMP TABLE s AS $(with_table "$grouped" "iceberg_scan('$BIG/many_10k')");
SELECT (SELECT count(*) FROM c), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)), (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT kinds FROM cuts);")" "200000,0,0,stages"
		check "wire $setting: a shuffled aggregate: nothing left running" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"
	done
	check "wire none: the buckets were not compressed either" "$(wire_counters "data_compressed_batches = 0")" "true,true"
}

# For the last distributed query: per node, the files that hash to it (what it got, minus what it stole, plus what
# the other node stole from it), and the splits handed out in all. Two nodes.
owned() {
	echo "SELECT string_agg(node_id || '=' || (splits - stolen + (SELECT sum(stolen) FROM skein_last_scans() o WHERE o.node_id <> s.node_id))::BIGINT, ' ' ORDER BY node_id) || ' total=' || sum(splits)::BIGINT FROM skein_last_scans() s;"
}

run_affinity() {
	[ -d "$BIG/many_10k" ] || { echo "no many_10k table" >&2; exit 2; }
	restart
	# (count(id), not count(*): the number of rows alone comes from the manifests and reads no file)
	local q="CREATE TEMP TABLE r AS SELECT count(id) FROM iceberg_cluster('$BIG/many_10k');"
	local first second
	first="$(sql "SET skein_cluster_nodes = '127.0.0.1:$P1,127.0.0.1:$P2'; $q $(owned)")"
	second="$(sql "SET skein_cluster_nodes = '127.0.0.1:$P2,127.0.0.1:$P1'; $q $(owned)")"
	check "affinity: the same files belong to the same node from another initiator: $first" "$second" "$first"
	check "affinity: every split handed out once, both nodes own a fair share" "$(sql "SELECT bool_and(CASE WHEN x ^@ 'total=' THEN x = 'total=10000' ELSE split_part(x, '=', 2)::INT > 3500 END), count(*) FROM (SELECT unnest(string_split('$first', ' ')) AS x);")" "true,3"
	# two nodes that read as fast as each other: what one steals from the other is at most 5% of the splits
	check "affinity: little is stolen from a node that keeps up" "$(sql "SET skein_cluster_nodes = '127.0.0.1:$P1,127.0.0.1:$P2'; $q SELECT sum(stolen) * 20 <= sum(splits), sum(splits)::BIGINT FROM skein_last_scans();")" "true,10000"
	check "affinity off: nothing is stolen, every split handed out" "$(sql "SET skein_cluster_nodes = '$NODES'; SET skein_split_affinity = false; $q SELECT sum(stolen)::BIGINT, sum(splits)::BIGINT FROM skein_last_scans();")" "0,10000"
	check "affinity: nothing left running" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"
}

run_nodes() {
	[ -d "$BIG/many_10k" ] || { echo "no many_10k table" >&2; exit 2; }
	"$HERE/cluster.sh" stop > /dev/null 2>&1
	"$HERE/cluster.sh" start $P1 $P2 $P3 $P4 > /dev/null || exit 2
	# result, nodes listed, nodes with splits, those nodes; nodes that failed
	local q="CREATE TEMP TABLE r AS SELECT count(id) AS c FROM iceberg_cluster('$BIG/many_10k');
CREATE TEMP TABLE s AS FROM skein_last_scans();
SELECT (SELECT c FROM r), (SELECT count(*) FROM s), (SELECT count(*) FROM s WHERE splits > 0),
  (SELECT string_agg(node_id, ' ' ORDER BY node_id) FROM s WHERE splits > 0),
  (SELECT coalesce(string_agg(node_id, ' ' ORDER BY node_id), '-') FROM s WHERE error IS NOT NULL);"
	local first second
	first="$(sql "SET skein_cluster_nodes = '$NODES4'; SET skein_max_nodes = 2; $q")"
	check "nodes: a limit of 2 uses 2 of 4 nodes: $first" "$(echo "$first" | cut -d, -f1-3,5)" "200000,2,2,-"
	second="$(sql "SET skein_cluster_nodes = '127.0.0.1:$P4,127.0.0.1:$P3,127.0.0.1:$P2,127.0.0.1:$P1'; SET skein_max_nodes = 2; $q")"
	check "nodes: the same table uses the same nodes, however they are listed" "$second" "$first"
	# a chosen node that is down is replaced by the next one
	local chosen down
	chosen="$(echo "$first" | cut -d, -f4)"
	down="${chosen%% *}"
	down="${down#node-}"
	"$HERE/cluster.sh" stop "$down" > /dev/null 2>&1
	got="$(sql "SET skein_cluster_nodes = '$NODES4'; SET skein_max_nodes = 2; $q")"
	check "nodes: a node that is down is replaced by the next one: $got" "$(echo "$got" | cut -d, -f1,3,5)" "200000,2,127.0.0.1:$down"
	check_contains "nodes: the other chosen node stays" "$(echo "$got" | cut -d, -f4)" "${chosen#* }"
	"$HERE/cluster.sh" start "$down" > /dev/null || exit 2
	check "nodes: no limit uses every node" "$(sql "SET skein_cluster_nodes = '$NODES4'; SET skein_max_nodes = 0; $q" | cut -d, -f1-3,5)" "200000,4,4,-"
	# a shuffled aggregate: the right groups, exchanged between the two chosen nodes only
	local agg="SELECT id % 13 AS g, count(*) AS n, sum(amount) AS a FROM {T} GROUP BY ALL" p="$DB/pos_part"
	check "nodes: a shuffled aggregate on 2 of 4 nodes" "$(sql "SET skein_cluster_nodes = '$NODES4'; SET skein_max_nodes = 2; SET skein_force_shuffle_aggregation = true;
CREATE TEMP TABLE c AS $(with_table "$agg" "iceberg_cluster('$p')");
CREATE TEMP TABLE scans AS FROM skein_last_scans();
SELECT (SELECT count(*) FROM (FROM c EXCEPT ALL $(with_table "$agg" "iceberg_scan('$p')"))), (SELECT count(*) FROM c),
  (SELECT count(DISTINCT node_id) FROM scans), (SELECT count(*) FROM scans WHERE exchange_rows_out > 0);")" "0,13,2,2"
	check "nodes: nothing left running" "$(wait_idle $P1),$(wait_idle $P2),$(wait_idle $P3),$(wait_idle $P4)" "idle,idle,idle,idle"
}

# The established connections the nodes of the ports accepted, as a line of the session that asks: the session is
# one of the peers, and keeps its connections while it runs
accepted() {
	printf '\n.shell "%s" connections %s\n' "$HERE/cluster.sh" "$*"
}

run_connections() {
	[ -d "$BIG/many_10k" ] || { echo "no many_10k table" >&2; exit 2; }
	restart
	local one="SET skein_cluster_nodes = '127.0.0.1:$P1';"
	local same="SELECT (SELECT count(*) FROM (FROM c EXCEPT ALL FROM iceberg_scan('$DB/pos_part'))), (SELECT count(*) FROM (FROM iceberg_scan('$DB/pos_part') EXCEPT ALL FROM c));"

	# sub-queries go over one connection of brpc's to a node, status queries and the other small calls over a
	# second one; a process keeps the two per node, and the statements of a session share them
	check "connections: three statements of a session, two connections to each node" "$(sql "SET skein_cluster_nodes = '$NODES';
CREATE TEMP TABLE a AS FROM iceberg_cluster('$DB/dv_v3');
CREATE TEMP TABLE b AS SELECT region, count(*) FROM iceberg_cluster('$DB/part_evo') GROUP BY region;
CREATE TEMP TABLE c AS FROM iceberg_cluster('$DB/pos_part');
$same
SELECT count(*) FROM skein_last_scans() WHERE error IS NULL;
SELECT bool_and(reachable) FROM skein_cluster_status();
$(accepted $P1 $P2)")" "0,0|2|true|2 2"

	# scans that run at the same time share them too
	check "connections: two scans of a statement at once, two connections to each node" "$(sql "SET skein_cluster_nodes = '$NODES';
CREATE TEMP TABLE u AS SELECT id FROM iceberg_cluster('$DB/pos_part') UNION ALL SELECT id FROM iceberg_cluster('$DB/dv_v3');
CREATE TEMP TABLE w AS SELECT id FROM iceberg_cluster('$DB/pos_part') UNION ALL SELECT id FROM iceberg_cluster('$DB/dv_v3');
SELECT (SELECT count(*) FROM u) = (SELECT count(*) FROM iceberg_scan('$DB/pos_part')) + (SELECT count(*) FROM iceberg_scan('$DB/dv_v3')),
  (SELECT count(*) FROM u) = (SELECT count(*) FROM w);
$(accepted $P1 $P2)")" "true,true|2 2"

	# and after a pause: the connections stay open while nothing runs over them
	check "connections: after an idle time, the same connections to each node" "$(sql "SET skein_cluster_nodes = '$NODES';
CREATE TEMP TABLE a AS FROM iceberg_cluster('$DB/dv_v3');
$(accepted $P1 $P2)
CREATE TEMP TABLE wait AS SELECT sleep_ms(2500) AS slept;
CREATE TEMP TABLE c AS FROM iceberg_cluster('$DB/pos_part');
$same
$(accepted $P1 $P2)")" "2 2|0,0|2 2"

	# a sub-query that failed on the worker: the next one runs on the same connections
	check "connections: after a sub-query that failed on the worker, the next runs on the same connections" "$(sql "$one
SELECT count(id) FROM iceberg_cluster('$DB/pos_part') WHERE CASE WHEN id % 100 = 0 THEN error('boom') ELSE id > 0 END;
CREATE TEMP TABLE c AS FROM iceberg_cluster('$DB/pos_part');
$same
$(accepted $P1 $P2)" | sed 's/^.*boom[^|]*|//')" "0,0|2 0"

	# a sub-query the initiator cancelled (this LIMIT stays on the initiator): the same
	check "connections: after a cancelled sub-query, the next runs on the same connections" "$(sql "$one
CREATE TEMP TABLE l AS FROM iceberg_cluster('$BIG/many_10k') LIMIT 3 OFFSET (SELECT 0);
CREATE TEMP TABLE c AS FROM iceberg_cluster('$DB/pos_part');
$same
SELECT count(*) FROM l;
$(accepted $P1 $P2)" | sed 's/^WARNING:.*deterministic\.|//')" "0,0|3|2 0"
	check "connections: nothing left running" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"

	# a shuffled aggregate: each node pushes the bucket the other finishes over its one connection to the other,
	# kept for the next one (a node makes no other call to a node): a node has accepted two connections from the
	# session and one from the other node
	local grouped="SELECT id % 13 AS g, count(*) AS n FROM iceberg_cluster('$DB/pos_part') GROUP BY ALL"
	check "connections: the nodes of a shuffled aggregate push their buckets over one connection each way" "$(sql "SET skein_cluster_nodes = '$NODES'; SET skein_force_shuffle_aggregation = true;
CREATE TEMP TABLE a AS $grouped;
$(accepted $P1 $P2)
CREATE TEMP TABLE c AS $grouped;
SELECT (SELECT count(*) FROM (FROM a EXCEPT ALL FROM c)), (SELECT count(*) FROM c), (SELECT concat_ws('+', string_agg(kind, '+') FILTER (kind NOT LIKE 'cascades-%' AND kind NOT IN ('order-dependent', 'broadcast', 'broadcast-exchange', 'stage-start-after', 'inline')), CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'stages' END) FROM skein_last_cuts());
$(accepted $P1 $P2)")" "3 3|0,13,stages|3 3"
	check "connections: nothing left running after the shuffled aggregates" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"

	local fifo out reader
	# the nodes are restarted twice while the session holds its connections to them: a sub-query, an aggregate and
	# a status query that find a connection gone go on a new one
	fifo="$(mktemp -u)" && mkfifo "$fifo"
	out="$(mktemp)"
	"$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader < "$fifo" > "$out" 2>&1 &
	reader=$!
	exec 4> "$fifo"
	echo "SET skein_cluster_nodes = '$NODES'; CREATE TEMP TABLE a AS FROM iceberg_cluster('$DB/pos_part'); SELECT count(*) = (SELECT count(*) FROM iceberg_scan('$DB/pos_part')) FROM a;" >&4
	for _ in $(seq 1 100); do [ -s "$out" ] && break; sleep 0.1; done
	# (in a subshell that has closed the session's input: nodes that inherit it keep the session from seeing its end)
	(
		exec 4>&-
		restart
	)
	echo "CREATE TEMP TABLE b AS FROM iceberg_cluster('$DB/pos_part'); SELECT count(*) = (SELECT count(*) FROM a) FROM b; SELECT count(*) FROM skein_last_scans() WHERE error IS NULL;" >&4
	echo "CREATE TEMP TABLE c AS SELECT region, count(*) FROM iceberg_cluster('$DB/pos_part') GROUP BY region; SELECT 'done';" >&4
	for _ in $(seq 1 100); do grep -q '^done$' "$out" && break; sleep 0.1; done
	(
		exec 4>&-
		restart
	)
	echo "SELECT bool_and(reachable), count(*) FROM skein_cluster_status();" >&4
	exec 4>&-
	wait $reader
	check "connections: a connection found gone is replaced" "$(grep -v '^$' "$out" | paste -sd'|' -)" "true|true|2|done|true,2"
	rm -f "$fifo" "$out"
	check "connections: nothing left running after the replaced connections" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"

	# the same between the nodes of a shuffled aggregate: the second node is restarted between two of them, so the
	# first one's connection to it is gone; it is replaced when the first node pushes its next bucket to the second
	# (the iceberg_scan the result is compared with cannot be copied: the stage graph gate notes no-stage-graph)
	local shuffled="SET skein_cluster_nodes = '$NODES'; SET skein_force_shuffle_aggregation = true; SELECT (SELECT count(*) FROM ($grouped EXCEPT ALL SELECT id % 13 AS g, count(*) AS n FROM iceberg_scan('$DB/pos_part') GROUP BY ALL)), (SELECT concat_ws('+', string_agg(kind, '+') FILTER (kind NOT LIKE 'cascades-%' AND kind NOT IN ('order-dependent', 'broadcast', 'broadcast-exchange', 'stage-start-after', 'inline')), CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'stages' END) FROM skein_last_cuts());"
	got="$(sql "$shuffled")"
	"$HERE/cluster.sh" stop $P2 > /dev/null 2>&1
	"$HERE/cluster.sh" start $P2 > /dev/null || exit 2
	check "connections: a connection between the nodes found gone is replaced" "$got|$(sql "$shuffled")" "0,stages|0,stages"
	check "connections: nothing left running after the replaced connection between the nodes" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"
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
	"$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -c "CALL dbgen(sf = 0.05); COPY lineitem TO '$dir/li.parquet' (FORMAT parquet, COMPRESSION zstd);" > /dev/null
	tables="$("$SKEIN/test/bench/.venv/bin/python" "$SKEIN/test/bench/gen_data.py" "$dir/li.parquet" secret_test=2 secret_test_b=2 | cut -f2)"
	rm -rf "$dir"
	table="$(echo "$tables" | sed -n 1p)"
	other="$(echo "$tables" | sed -n 2p)"
	[ -n "$table" ] && [ -n "$other" ] || { echo "could not write the tables to MinIO" >&2; exit 2; }
	secret="(TYPE s3, KEY_ID 'skein', SECRET 'skein-secret', ENDPOINT '127.0.0.1:9000', URL_STYLE 'path', USE_SSL false, REGION 'us-east-1'"
	# (a node that has not asked for work yet keeps its files: on nodes just started, the first to ask could read
	# them all, and the checks ask that both read)
	local query="SET skein_steal_wait_ms = 5000; SELECT (SELECT (count(*), sum(l_quantity)) FROM iceberg_cluster('$table')) = (SELECT (count(*), sum(l_quantity)) FROM iceberg_scan('$table'));
SELECT count(*) FILTER (splits > 0), count(*) FILTER (error IS NOT NULL) FROM skein_last_scans();"
	# In-process workers start one after the other and take splits from one that has not asked yet: the first can
	# read them all. Their checks ask that some worker read and that none failed, not how many read.
	local some_read="count(*) FILTER (splits > 0) > 0, count(*) FILTER (error IS NOT NULL)"
	local query_some="${query%SELECT count*}SELECT $some_read FROM skein_last_scans();"

	# the nodes have no secret at all
	restart
	check "secrets: nodes read with the initiator's secret" "$(sql "SET skein_cluster_nodes = '$NODES'; CREATE SECRET lake $secret, SCOPE 's3://lake'); $query")" "true|true|2,0"
	check "secrets: in-process workers" "$(sql "SET skein_local_workers = 2; CREATE SECRET lake $secret, SCOPE 's3://lake'); $query_some")" "true|true|true,0"
	# nothing stays on the nodes: an initiator whose secret covers only the metadata cannot make them read the data
	check_contains "secrets: a secret does not outlive its sub-query, its scope is kept" "$(sql "SET skein_cluster_nodes = '$NODES'; CREATE SECRET meta $secret, SCOPE '${other%/*}'); SELECT sum(l_quantity) FROM iceberg_cluster('$other');")" "403"
	check "secrets: nothing left running" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"

	# COPY to the bucket: the workers write, each its own files, with the initiator's secret
	local target="s3://lake/copy_test" columns="l_orderkey, l_linenumber, l_quantity, l_shipmode" out dir
	local lake="CREATE SECRET lake $secret, SCOPE 's3://lake');"
	local copy_to="COPY (SELECT $columns FROM iceberg_cluster('$table')) TO '$target' (FORMAT parquet, PARTITION_BY (l_shipmode)"
	# (a file carries the name of the worker that wrote it)
	local writers="SELECT count(DISTINCT regexp_extract(file, 'data_(.*)_[0-9]+[.]parquet', 1)) FROM glob('$target/*/*.parquet')"
	local compare="CREATE TEMP TABLE cuts AS SELECT concat_ws('+', string_agg(kind, '+') FILTER (kind NOT LIKE 'cascades-%' AND kind NOT IN ('order-dependent', 'broadcast', 'broadcast-exchange', 'stage-start-after', 'inline')), CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'stages' END) AS kinds FROM skein_last_cuts();
CREATE TEMP TABLE ran AS SELECT count(*) FILTER (splits > 0) AS n, count(*) FILTER (error IS NOT NULL) AS e FROM skein_last_scans();
SELECT (SELECT (count(*), sum(l_quantity), sum(l_orderkey)) FROM read_parquet('$target/*/*.parquet')) = (SELECT (count(*), sum(l_quantity), sum(l_orderkey)) FROM iceberg_scan('$table'));
SELECT kinds FROM cuts;"
	local written="$compare SELECT n, e FROM ran;
$writers;"
	# every worker that read wrote files of its own, whichever of them read
	local written_some="$compare SELECT n > 0, e FROM ran;
SELECT ($writers) = (SELECT n FROM ran);"
	restart
	check "copy: the nodes write to the bucket with the initiator's secret" "$(sql "SET skein_cluster_nodes = '$NODES'; $lake $copy_to, OVERWRITE); $written")" "true|true|copy+stages|2,0|2"
	out="$(sql "SET skein_cluster_nodes = '$NODES'; $lake $copy_to); $written")"
	check "copy: a directory with files is refused, before a node writes" "$(grep -c 'is not empty! Enable OVERWRITE' <<< "$out"),$(grep -c '^true|' <<< "${out#*files|}")" "1,1"
	check "copy: in-process workers write to the bucket" "$(sql "SET skein_local_workers = 2; $lake $copy_to, OVERWRITE); $written_some")" "true|true|copy+stages|true,0|true"
	dir="$(mktemp -d)"
	check_contains "copy: a path of this machine is written by this node" "$(sql "SET skein_cluster_nodes = '$NODES'; $lake COPY (SELECT $columns FROM iceberg_cluster('$table')) TO '$dir/out' (FORMAT parquet, PER_THREAD_OUTPUT); SELECT detail FROM skein_last_cuts() WHERE kind = 'no-copy'; SELECT count(*) > 0 FROM read_parquet('$dir/out/*.parquet');")" "is a path of this machine, where the nodes of the cluster do not write\"|true"
	rm -rf "$dir"
	check "copy: nothing left running" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"
	# a node that is lost while it writes is not replaced: what it wrote of its splits would be written again
	"$HERE/cluster.sh" stop > /dev/null 2>&1
	SKEIN_NODE_SQL="SET GLOBAL threads = 2; " "$HERE/cluster.sh" start $P1 $P2 > /dev/null || exit 2
	"$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader <<< "SET skein_cluster_nodes = '$NODES'; $lake COPY (SELECT id, cat FROM iceberg_cluster('$BIG/many_10k') WHERE md5(repeat(id::VARCHAR, 6000)) <> '') TO 's3://lake/copy_lost' (FORMAT parquet, PER_THREAD_OUTPUT, OVERWRITE);" > "$SKEIN_CLUSTER_DIR/copy_lost.out" 2>&1 &
	local session=$!
	sleep 1.5
	kill -9 "$(cat "$SKEIN_CLUSTER_DIR/$P2.pid")"
	wait "$session"
	check_contains "copy: a node lost while it writes fails the statement" "$(tr '\n' ' ' < "$SKEIN_CLUSTER_DIR/copy_lost.out")" "lost the connection to worker node-$P2"
	check "copy: the surviving node stops" "$(wait_idle $P1)" "idle"
	check "copy: and nothing the statement wrote is left in the bucket" "$(sql "$lake SELECT count(*) FROM glob('s3://lake/copy_lost/**');")" "true|0"
	# A statement that fails removes its files from the bucket, those of the node that had finished too: one row
	# fails, after a while. What another statement wrote to the same place stays.
	restart
	local slow="list_sum(list_transform(range(40000000 + l_linenumber % 2), lambda x: x % 7))"
	local seed="COPY (SELECT $columns FROM iceberg_cluster('$table') WHERE l_orderkey < 100) TO 's3://lake/copy_fail' (FORMAT parquet, PARTITION_BY (l_shipmode), OVERWRITE);"
	local files="SELECT count(*) || ':' || count(DISTINCT regexp_extract(file, '_([0-9a-f]{16})_[^/]*\$', 1)) FROM glob('s3://lake/copy_fail/**')"
	local seeded
	seeded="$(sql "SET skein_cluster_nodes = '$NODES'; $lake $seed $files;")"
	out="$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader <<< "SET skein_cluster_nodes = '$NODES'; $lake COPY (SELECT $columns, CASE WHEN l_orderkey = 1 AND l_linenumber = 1 THEN (($slow + $slow)::VARCHAR || 'x')::INTEGER ELSE 0 END AS v FROM iceberg_cluster('$table')) TO 's3://lake/copy_fail' (FORMAT parquet, PARTITION_BY (l_shipmode), APPEND);
SELECT 'finished', count(*) FILTER (rows = 1) FROM skein_last_scans();
SELECT 'files', ($files) = '${seeded##*|}';" 2>&1)"
	check "copy: a failed statement removes its files from the bucket, and only its own" "$(grep -c 'Could not convert' <<< "$out"),$(grep -E '^(finished|files),' <<< "$out" | paste -sd' ' -),${seeded##*:}" "1,finished,1 files,true,1"
	check "copy: skein_copy_success_file" "$(sql "SET skein_cluster_nodes = '$NODES'; SET skein_copy_success_file = true; $lake $seed SELECT count(*) FROM glob('s3://lake/copy_fail/_SUCCESS'); SELECT count(*) FROM glob('s3://lake/copy_fail/*/*.parquet') WHERE contains(file, '_' || trim((SELECT content FROM read_text('s3://lake/copy_fail/_SUCCESS')), chr(10)) || '_');" | sed 's/|[1-9][0-9]*$/|some/')" "true|1|some"
	check "copy: nothing left running after the failed statements" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"

	# Credentials that expire while a query runs. skein_test_expire_worker_secrets hands the workers credentials
	# that storage refuses; they have to get valid ones from the initiator. The nodes are restarted before each
	# check: a node that has a file cached does not ask storage for it.
	local expire="SET skein_test_expire_worker_secrets = true;"
	local renewals="SELECT sum(secret_renewals) > 0 FROM skein_cluster_status();"
	local renewing=", REFRESH_INFO MAP {'key_id': 'skein', 'secret': 'skein-secret', 'endpoint': 'http://127.0.0.1:9000', 'url_style': 'path', 'region': 'us-east-1', 'kms_key_id': 'renewed'}"
	local broken=", REFRESH_INFO MAP {'key_id': 'skein', 'requester_pays': 'perhaps'}"
	# in one process the single-node read must come second: it fills the file cache the workers share, and a
	# worker that finds a file there never asks storage for it
	local query_first="CREATE TEMP TABLE c AS SELECT count(*) AS n, sum(l_quantity) AS q FROM iceberg_cluster('$table');
SELECT $some_read FROM skein_last_scans();
SELECT (SELECT (n, q) FROM c) = (SELECT (count(*), sum(l_quantity)) FROM iceberg_scan('$table'));"
	local renewed="SELECT secret_string LIKE '%kms_key_id=renewed%' FROM duckdb_secrets() WHERE name = 'lake';"
	restart
	check "renewal: without it the expired credentials are refused" "$(sql "SET GLOBAL httpfs_enable_credential_refresh = false; SET skein_local_workers = 2; $expire CREATE SECRET lake $secret, SCOPE 's3://lake'); SELECT sum(l_quantity) FROM iceberg_cluster('$table');" | grep -c -e 'HTTP 403' -e 'HTTP 400')" "1"
	# Every node that read splits renewed its credentials (each one's are refused before it reads anything). Which
	# nodes read is up to the scheduler: one that is slow to renew can have its splits taken by the other.
	check "renewal: nodes get the initiator's credentials again" "$(sql "SET skein_cluster_nodes = '$NODES'; $expire CREATE SECRET lake $secret, SCOPE 's3://lake');
SELECT (SELECT (count(*), sum(l_quantity)) FROM iceberg_cluster('$table')) = (SELECT (count(*), sum(l_quantity)) FROM iceberg_scan('$table'));
CREATE TEMP TABLE read AS FROM skein_last_scans();
SELECT count(*) FILTER (splits > 0) > 0, count(*) FILTER (splits > 0 AND coalesce(r.secret_renewals, 0) = 0), count(*) FILTER (error IS NOT NULL)
FROM read LEFT JOIN (SELECT node_id, secret_renewals FROM skein_cluster_status()) r USING (node_id);")" "true|true|true,0,0"
	check "renewal: in-process workers" "$(sql "SET skein_local_workers = 2; $expire CREATE SECRET lake $secret, SCOPE 's3://lake'); $query_first")" "true|true,0|true"
	# the initiator's secret can renew itself (as credentials issued by a catalog can): it is renewed once the
	# workers report that what they hold is refused, and only then
	restart
	check "renewal: the initiator renews its own secret for the workers" "$(sql "SET skein_cluster_nodes = '$NODES'; $expire CREATE SECRET lake $secret, SCOPE 's3://lake'$renewing); $query $renewals $renewed")" "true|true|2,0|true|true"
	check "renewal: in-process workers, the initiator renews" "$(sql "SET skein_local_workers = 2; $expire CREATE SECRET lake $secret, SCOPE 's3://lake'$renewing); $query_first $renewed")" "true|true,0|true|true"
	restart
	check "renewal: a secret that is not refused is left alone" "$(sql "SET skein_cluster_nodes = '$NODES'; CREATE SECRET lake $secret, SCOPE 's3://lake'$renewing); $query $renewals $renewed")" "true|true|2,0|false|false"
	# the initiator cannot renew (the renewal asks for an option of the wrong type): the query fails and says why
	restart
	check_contains "renewal: a failed renewal fails the query with the initiator's reason" "$(sql "SET skein_cluster_nodes = '$NODES'; $expire CREATE SECRET lake $secret, SCOPE 's3://lake'$broken); SELECT sum(l_quantity) FROM iceberg_cluster('$table');")" "the initiator could not renew the s3 secret"
	check "renewal: nothing left running" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"
}

catalog_up() {
	(exec 3<> "/dev/tcp/127.0.0.1/8181") 2> /dev/null
}

ATTACH="ATTACH 'skein' AS lk (TYPE ICEBERG, URI 'http://127.0.0.1:8181/catalog', AUTHORIZATION_TYPE 'none');"

# The catalog's own scan of a table named in a statement: what the statement gets without skein
LOCAL="SET skein_distribute_catalog_tables = false;"

# Rows only in the distributed result, rows only in the result of the catalog's own scan, workers that ran, nodes
# left out, splits handed out. The distributed query runs first: see query_first in run_secrets.
# {T} is the name of the table, or with `function` as the fourth argument iceberg_cluster(catalog_table := ...).
catalog_compare() { # settings, table, query with {T}, [function]
	local t="lk.skein_test.$2"
	local d="$t"
	[ "${4:-}" = function ] && d="iceberg_cluster(catalog_table := '$t')"
	sql "$ATTACH $1
CREATE TEMP TABLE c AS ${3//\{T\}/$d};
CREATE TEMP TABLE scans AS FROM skein_last_scans();
$LOCAL
CREATE TEMP TABLE s AS ${3//\{T\}/$t};
SELECT (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)), (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)),
  (SELECT count(*) FROM scans WHERE error IS NULL), (SELECT count(*) FROM scans WHERE error IS NOT NULL),
  (SELECT sum(splits) > 0 FROM scans);"
}

# Rows only in the result of a statement that names catalog tables, rows only in its result with the catalog's own
# scans, and where it was cut
catalog_same() { # settings, setup, query
	sql "$ATTACH $1 $2
CREATE TEMP TABLE c AS $3;
SET VARIABLE cuts = (SELECT concat_ws('+', string_agg(kind, '+') FILTER (kind NOT LIKE 'cascades-%' AND kind NOT IN ('order-dependent', 'broadcast', 'broadcast-exchange', 'stage-start-after', 'inline')), CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'stages' END) FROM skein_last_cuts());
$LOCAL
CREATE TEMP TABLE s AS $3;
SELECT (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)), (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), getvariable('cuts');"
}

# Requests for new credentials the initiator sent to the catalog while it ran the statements
credential_requests() { # statements
	"$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader <<< "$ATTACH CALL enable_logging('HTTP'); $1" 2>&1 | grep -c "/credentials'"
}

run_catalog() {
	catalog_up || { echo "no catalog at 127.0.0.1:8181" >&2; exit 2; }
	local remote="SET skein_cluster_nodes = '$NODES';" inprocess="SET skein_local_workers = 2;"
	# (the tables here have a few rows each: an exchange that costs the suite's 50 to start keeps the smallest on
	# this node)
	local cheap="SET skein_cascades_cost_config = '{\"exchange_fixed_overhead\": 1, \"network_weight\": 0, \"funnel_sequential_cost_per_row\": 0}';"
	remote+=" $cheap"
	inprocess+=" $cheap"
	local expire="SET skein_test_expire_worker_secrets = true;"
	# three tables written through the catalog: several files, partitions, deleted and updated rows
	local made
	made="$(sql "$ATTACH CREATE SCHEMA IF NOT EXISTS lk.skein_test;
DROP TABLE IF EXISTS lk.skein_test.plain; DROP TABLE IF EXISTS lk.skein_test.part; DROP TABLE IF EXISTS lk.skein_test.del;
DROP TABLE IF EXISTS lk.skein_test.pin; DROP TABLE IF EXISTS lk.skein_test.evo; DROP TABLE IF EXISTS lk.skein_test.\"Odd Name\";
CREATE TABLE lk.skein_test.plain AS SELECT range AS id, range % 4 AS region, 'n' || range AS name, range * 1.5 AS amount FROM range(1000);
INSERT INTO lk.skein_test.plain SELECT range, range % 4, 'n' || range, range * 1.5 FROM range(1000, 2000);
INSERT INTO lk.skein_test.plain SELECT range, range % 4, 'n' || range, range * 1.5 FROM range(2000, 3000);
CREATE TABLE lk.skein_test.part (id BIGINT, region INTEGER, name VARCHAR, amount DOUBLE) PARTITIONED BY (region);
INSERT INTO lk.skein_test.part SELECT range, range % 4, 'n' || range, range * 1.5 FROM range(2000);
INSERT INTO lk.skein_test.part SELECT range, range % 4, 'n' || range, range * 1.5 FROM range(2000, 3000);
CREATE TABLE lk.skein_test.del AS SELECT range AS id, range % 4 AS region, 'n' || range AS name, range * 1.5 AS amount FROM range(2000);
INSERT INTO lk.skein_test.del SELECT range, range % 4, 'x', 0.5 FROM range(2000, 2500);
DELETE FROM lk.skein_test.del WHERE id % 7 = 0;
UPDATE lk.skein_test.del SET name = 'u' WHERE id % 11 = 0;
CREATE TABLE lk.skein_test.pin AS SELECT range AS id FROM range(100);
CREATE TABLE lk.skein_test.evo AS SELECT range AS id, 'a' AS name FROM range(10);
ALTER TABLE lk.skein_test.evo ADD COLUMN extra INTEGER;
INSERT INTO lk.skein_test.evo SELECT range, 'b', 7 FROM range(10, 15);
ALTER TABLE lk.skein_test.evo DROP COLUMN name;
INSERT INTO lk.skein_test.evo SELECT range, 9 FROM range(15, 20);
CREATE TABLE lk.skein_test.\"Odd Name\" AS SELECT range AS id FROM range(10);
SELECT (SELECT count(*) FROM lk.skein_test.plain), (SELECT count(*) FROM lk.skein_test.part), (SELECT count(*) FROM lk.skein_test.del);")"
	check "catalog: the tables are written" "$made" "3000,3000,2142"

	# read: every table, in full and through an aggregate with a filter, on the nodes and on in-process workers.
	# Neither this process nor the nodes have an S3 secret: what reads the files is what the catalog issued.
	restart
	local t q
	for t in plain part del; do
		for q in "SELECT * FROM {T}" "SELECT region, count(*), sum(id), min(name), max(amount) FROM {T} WHERE id > 100 AND region <> 2 GROUP BY region"; do
			check "catalog: $t on the nodes: $q" "$(catalog_compare "$remote" "$t" "$q")" "0,0,2,0,true"
			# (the other ways in, on the table with deletes)
			[ "$t" = del ] || continue
			check "catalog: $t on in-process workers: $q" "$(catalog_compare "$inprocess" "$t" "$q")" "0,0,2,0,true"
			check "catalog: $t through iceberg_cluster: $q" "$(catalog_compare "$remote" "$t" "$q" function)" "0,0,2,0,true"
		done
	done
	# With SKEIN_ICEBERG_BACKEND=functions the catalog issues its credentials again whenever iceberg_scan_plan plans
	# the table, each time as one more secret of the transaction: the same ones, counted once here.
	local distinct=""
	if [ "${SKEIN_ICEBERG_BACKEND:-}" = "functions" ]; then
		distinct="DISTINCT"
	fi
	check "catalog: the session has no secret of its own, the catalog's is there while the transaction reads" "$(sql "$ATTACH $remote
SELECT count(*) FROM duckdb_secrets();
BEGIN; CREATE TEMP TABLE c AS SELECT count(*) FROM lk.skein_test.plain;
SELECT $distinct type, provider, secret_string LIKE '%session_token=%' FROM duckdb_secrets(); COMMIT;
SELECT count(*) FROM duckdb_secrets();")" "0|s3,iceberg,true|0"
	check "catalog: partitions are pruned on the initiator" "$(sql "$ATTACH $remote
CREATE TEMP TABLE c AS SELECT count(*) FROM lk.skein_test.part WHERE region = 1;
SELECT (SELECT sum(splits) FROM skein_last_scans()) < (SELECT count(*) FROM iceberg_scan_plan(lk.skein_test.part));" | tail -1 | sed 's/.*|//')" "true"

	# renewal: the workers' credentials are refused, the initiator asks the catalog again
	restart
	local read="CREATE TEMP TABLE c AS SELECT count(*) AS n, sum(id) AS q FROM lk.skein_test.plain;"
	local same="$LOCAL SELECT (SELECT (n, q) FROM c) = (SELECT (count(*), sum(id)) FROM lk.skein_test.plain);"
	check "catalog renewal: no request for credentials while they are accepted" "$(credential_requests "$remote $read")" "0"
	restart
	check "catalog renewal: the initiator asks the catalog when the nodes' credentials are refused" "$([ "$(credential_requests "$remote $expire $read")" -gt 0 ] && echo asked)" "asked"
	restart
	check "catalog renewal: the nodes read with the renewed credentials" "$(sql "$ATTACH $remote $expire $read $same SELECT sum(secret_renewals) > 0 FROM skein_cluster_status();")" "true|true"
	check "catalog renewal: in-process workers" "$(sql "$ATTACH $inprocess $expire $read $same")" "true"
	check "catalog renewal: in-process workers make the initiator ask the catalog" "$([ "$(credential_requests "$inprocess $expire $read")" -gt 0 ] && echo asked)" "asked"

	# the version a transaction reads is the one it saw first, whatever is committed meanwhile
	local fifo out
	fifo="$(mktemp -u)" && mkfifo "$fifo"
	out="$(mktemp)"
	"$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader < "$fifo" > "$out" 2>&1 &
	local reader=$!
	exec 4> "$fifo"
	echo "$ATTACH $remote BEGIN; SELECT count(id) FROM lk.skein_test.pin;" >&4
	for _ in $(seq 1 100); do [ -s "$out" ] && break; sleep 0.1; done
	sql "$ATTACH INSERT INTO lk.skein_test.pin SELECT range FROM range(100, 150);" > /dev/null
	echo "SELECT count(id) FROM lk.skein_test.pin; COMMIT; SELECT count(id) FROM lk.skein_test.pin;" >&4
	exec 4>&-
	wait $reader
	check "catalog: a transaction keeps reading the version it saw first" "$(grep -v '^$' "$out" | paste -sd'|' -)" "100|100|150"
	rm -f "$fifo" "$out"

	# an older snapshot, by id
	check "catalog: time travel by snapshot id" "$(sql "$ATTACH $remote
SET VARIABLE first = (SELECT snapshot_id FROM iceberg_snapshots('lk.skein_test.plain') ORDER BY sequence_number LIMIT 1);
CREATE TEMP TABLE c AS SELECT count(*) AS n, sum(id) AS q FROM lk.skein_test.plain AT (VERSION => getvariable('first'));
$LOCAL
SELECT n, q, (SELECT sum(splits) FROM skein_last_scans()), (SELECT count(*) FROM lk.skein_test.plain AT (VERSION => getvariable('first'))) FROM c;")" "1000,499500,1,1000"
	check "catalog: time travel by snapshot id through iceberg_cluster" "$(sql "$ATTACH $remote
SET VARIABLE first = (SELECT snapshot_id FROM iceberg_snapshots('lk.skein_test.plain') ORDER BY sequence_number LIMIT 1);
CREATE TEMP TABLE c AS SELECT count(*) AS n, sum(id) AS q FROM iceberg_cluster(catalog_table := 'lk.skein_test.plain', snapshot_from_id = getvariable('first'));
SELECT n, q, (SELECT sum(splits) FROM skein_last_scans()) FROM c;")" "1000,499500,1"

	# ... and by timestamp
	check "catalog: time travel by timestamp" "$(sql "$ATTACH $remote
SET VARIABLE snap_ts = (SELECT timestamp_ms FROM iceberg_snapshots('lk.skein_test.plain') ORDER BY sequence_number LIMIT 1 OFFSET 1);
CREATE TEMP TABLE c AS SELECT count(*) AS n, sum(id) AS q FROM lk.skein_test.plain AT (TIMESTAMP => getvariable('snap_ts'));
$LOCAL
SELECT n, q, (SELECT sum(splits) FROM skein_last_scans()), (SELECT count(*) FROM lk.skein_test.plain AT (TIMESTAMP => getvariable('snap_ts'))) FROM c;")" "2000,1999000,2,2000"

	# count(*) of a table without deletes comes from the manifests: no node is asked
	check "catalog: count(*) from the manifests starts no scan" "$(sql "$ATTACH $remote
CREATE TEMP TABLE c AS SELECT count(*) AS n FROM lk.skein_test.plain;
SELECT n, (SELECT count(*) FROM skein_last_scans()) FROM c;")" "3000,0"
	check "catalog: count(*) of a table with deletes is distributed" "$(sql "$ATTACH $remote
CREATE TEMP TABLE c AS SELECT count(*) AS n FROM lk.skein_test.del;
SELECT n, (SELECT count(*) FROM skein_last_scans() WHERE error IS NULL), (SELECT concat_ws('+', string_agg(kind, '+') FILTER (kind NOT LIKE 'cascades-%' AND kind NOT IN ('order-dependent', 'broadcast', 'broadcast-exchange', 'stage-start-after', 'inline')), CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'stages' END) FROM skein_last_cuts()) FROM c;")" "2142,2,catalog-scan+stages"

	# a statement that names the tables is cut like one that reads them through iceberg_cluster
	local shape first=1
	while IFS='|' read -r cuts setup shape; do
		check "catalog: $shape" "$(catalog_same "$remote" "$setup" "$shape")" "0,0,$cuts"
		# (in-process workers once: what they read of the catalog does not depend on the shape)
		[ "$first" = 1 ] && check "catalog: in-process workers: $shape" "$(catalog_same "$inprocess" "$setup" "$shape")" "0,0,$cuts"
		first=0
		# the plan is rebuilt from its serialized form: the scan binds again, as iceberg_cluster of the same snapshot
		check "catalog: plan verification: $shape" "$(catalog_same "$remote SET debug_verify_serializer = true; SET debug_verify_column_bindings = true;" "$setup" "$shape")" "0,0,$cuts"
	done <<'CASES'
catalog-scan+catalog-scan+stages||SELECT o.region, sum(o.amount), count(*) FROM lk.skein_test.plain o JOIN lk.skein_test.part c USING (id) GROUP BY 1
catalog-scan+catalog-scan+stages||SELECT a.region, count(*) FROM lk.skein_test.del a JOIN lk.skein_test.del b ON a.id = b.id + 1 GROUP BY 1
catalog-scan+catalog-scan+catalog-scan+stages|CREATE TEMP VIEW v AS SELECT * FROM lk.skein_test.plain WHERE region = 1;|WITH w AS (SELECT region, id FROM lk.skein_test.part) SELECT count(*), sum(v.id) FROM v JOIN w USING (id) WHERE v.id IN (SELECT id FROM lk.skein_test.del)
catalog-scan+stages||SELECT sum(id), min(id) FROM lk.skein_test."Odd Name" WHERE id > 2
catalog-scan+stages||SELECT count(*), sum(id), sum(extra) FROM lk.skein_test.evo
catalog-scan+stages|SET VARIABLE old = (SELECT snapshot_id FROM iceberg_snapshots('lk.skein_test.evo') ORDER BY sequence_number LIMIT 1);|SELECT * FROM lk.skein_test.evo AT (VERSION => getvariable('old')) ORDER BY id LIMIT 3
catalog-scan+stages|SET VARIABLE old = (SELECT snapshot_id FROM iceberg_snapshots('lk.skein_test.evo') ORDER BY sequence_number LIMIT 1 OFFSET 1);|SELECT * FROM lk.skein_test.evo AT (VERSION => getvariable('old')) ORDER BY id DESC LIMIT 3
CASES
	check "catalog: a prepared statement" "$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader -c "$ATTACH $remote
PREPARE p AS SELECT sum(id) FROM lk.skein_test.del WHERE region = \$1;
EXECUTE p(1);
SELECT concat_ws('+', string_agg(kind, '+') FILTER (kind NOT LIKE 'cascades-%' AND kind NOT IN ('order-dependent', 'broadcast', 'broadcast-exchange', 'stage-start-after', 'inline')), CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'stages' END) FROM skein_last_cuts();
$LOCAL
SELECT sum(id) FROM lk.skein_test.del WHERE region = 1;" 2>&1 < /dev/null | grep -v '^$' | paste -sd'|' -)" "669108|catalog-scan+stages|669108"
	check "catalog: COPY" "$(sql "$ATTACH $remote
COPY (SELECT region, sum(id) FROM lk.skein_test.plain GROUP BY 1) TO '/dev/null' (FORMAT csv);
SELECT concat_ws('+', string_agg(kind, '+') FILTER (kind NOT LIKE 'cascades-%' AND kind NOT IN ('order-dependent', 'broadcast', 'broadcast-exchange', 'stage-start-after', 'inline')), CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'stages' END) FROM skein_last_cuts();")" "catalog-scan+stages"
	check "catalog: the table an INSERT reads" "$(sql "$ATTACH $remote
INSERT INTO lk.skein_test.evo SELECT id, 1 FROM lk.skein_test.plain WHERE id < 0;
SELECT concat_ws('+', string_agg(kind, '+') FILTER (kind NOT LIKE 'cascades-%' AND kind NOT IN ('order-dependent', 'broadcast', 'broadcast-exchange', 'stage-start-after', 'inline')), CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'stages' END) FROM skein_last_cuts();")" "catalog-scan+stages"

	# what the workers cannot read stays with the catalog's own scan, and says why
	# (the shell prints the warning of the statement)
	check "catalog: stays local: a table this transaction wrote to" "$(sql "$ATTACH $remote
BEGIN; INSERT INTO lk.skein_test.evo VALUES (1000, 1);
CREATE TEMP TABLE c AS SELECT count(*) AS n, max(id) AS m FROM lk.skein_test.evo;
SELECT n, m, (SELECT string_agg(kind || ' ' || detail, '+') FROM skein_last_cuts()) FROM c;")" "WARNING:|skein: lk.skein_test.evo is read on this node: lk.skein_test.evo: has changes of the current transaction that are not committed|21,1000,no-catalog-scan lk.skein_test.evo: has changes of the current transaction that are not committed"
	check "catalog: stays local: the table of a DELETE" "$(sql "$ATTACH $remote
DELETE FROM lk.skein_test.evo WHERE id = -1;
SELECT string_agg(kind || ' ' || detail, '+') FROM skein_last_cuts();")" "no-catalog-scan lk.skein_test.evo: the statement changes the table"
	check "catalog: stays local: the table of an UPDATE" "$(sql "$ATTACH $remote
UPDATE lk.skein_test.evo SET extra = 1 WHERE id = -1;
SELECT string_agg(kind || ' ' || detail, '+') FROM skein_last_cuts();")" "no-catalog-scan lk.skein_test.evo: the statement changes the table"
	check "catalog: stays local: the table of a MERGE, not the one it reads" "$(sql "$ATTACH $remote
MERGE INTO lk.skein_test.evo t USING (SELECT id FROM lk.skein_test.plain WHERE id < 0) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET extra = 2;
SELECT concat_ws('+', string_agg(kind, '+') FILTER (kind NOT LIKE 'cascades-%'), CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'stages' END), count(*) FILTER (kind = 'no-catalog-scan' AND detail LIKE 'lk.skein_test.evo: the statement changes the table') FROM skein_last_cuts();")" "catalog-scan+no-catalog-scan+stages,1"
	check "catalog: stays local: a virtual column" "$(sql "$ATTACH $remote
CREATE TEMP TABLE c AS SELECT count(DISTINCT filename) AS files, max(file_row_number) AS r FROM lk.skein_test.plain;
SELECT files, r, (SELECT concat_ws('+', string_agg(kind, '+') FILTER (kind NOT LIKE 'cascades-%' AND kind NOT IN ('order-dependent', 'broadcast', 'broadcast-exchange', 'stage-start-after', 'inline')), CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'stages' END) FROM skein_last_cuts()) FROM c;")" "WARNING:|skein: lk.skein_test.plain is read on this node: lk.skein_test.plain: the statement reads a virtual column (filename, file_row_number, ...)|3,999,no-catalog-scan"
	check "catalog: stays local: skein_distribute_catalog_tables = false" "$(sql "$ATTACH $remote $LOCAL
CREATE TEMP TABLE c AS SELECT sum(id) AS q FROM lk.skein_test.plain;
SELECT q, (SELECT count(*) FROM skein_last_cuts()), (SELECT count(*) FROM skein_last_scans()) FROM c;")" "4498500,0,0"
	check "catalog: stays local: a session without workers" "$(sql "$ATTACH
CREATE TEMP TABLE c AS SELECT sum(id) AS q FROM lk.skein_test.plain;
SELECT q, (SELECT count(*) FROM skein_last_cuts()), (SELECT count(*) FROM skein_last_scans()) FROM c;")" "4498500,0,0"

	# a table that stays local is a row of the execution report and a warning in the log ...
	check_contains "catalog: a table read on this node next to a distributed scan is reported" "$(sql "$ATTACH $remote
CALL enable_logging(level = 'warning', storage = 'memory');
CREATE TEMP TABLE c AS SELECT a.id FROM lk.skein_test.plain a JOIN (SELECT id, filename FROM lk.skein_test.part) b USING (id) WHERE a.id < 2;
SELECT (SELECT string_agg(mode, '+' ORDER BY mode) FROM skein_last_report()),
  (SELECT table_location FROM skein_last_report() WHERE mode = 'local'),
  (SELECT message FROM duckdb_logs WHERE message LIKE 'skein:%');")" "|cascades+local,lk.skein_test.part,\"skein: lk.skein_test.part is read on this node, next to the distributed scans of the statement: lk.skein_test.part: the statement reads a virtual column (filename, file_row_number, ...)\""
	check_contains "catalog: no warning for a statement that is distributed, changes a table, or is kept here by a setting" "$(sql "$ATTACH $remote
CALL enable_logging(level = 'warning', storage = 'memory');
CREATE TEMP TABLE c AS SELECT sum(id) FROM lk.skein_test.plain;
DELETE FROM lk.skein_test.evo WHERE id = -1;
$LOCAL
CREATE TEMP TABLE s AS SELECT sum(id) FROM lk.skein_test.plain;
SELECT 'warnings', count(*) FROM duckdb_logs WHERE message LIKE 'skein:%';")" "|warnings,0"
	# ... and fails the statement when the session requires distribution
	local require="SET skein_require_distributed = true;"
	check "catalog: skein_require_distributed: statements the workers run, and those that change a table" "$(sql "$ATTACH $remote $require
CREATE TEMP TABLE c AS SELECT o.region, count(*) AS n FROM lk.skein_test.plain o JOIN lk.skein_test.part p USING (id) GROUP BY 1;
CREATE TEMP TABLE n AS SELECT count(*) AS n FROM lk.skein_test.plain;
DELETE FROM lk.skein_test.evo WHERE id = -1;
UPDATE lk.skein_test.evo SET extra = 1 WHERE id = -1;
SELECT (SELECT sum(n) FROM c), (SELECT n FROM n);")" "3000,3000"
	check_contains "catalog: skein_require_distributed: a virtual column" "$(sql "$ATTACH $remote $require SELECT count(DISTINCT filename) FROM lk.skein_test.plain;")" "skein_require_distributed: lk.skein_test.plain would be read on this node: lk.skein_test.plain: the statement reads a virtual column"
	check_contains "catalog: skein_require_distributed: a table this transaction wrote to" "$(sql "$ATTACH $remote $require BEGIN; INSERT INTO lk.skein_test.evo VALUES (1000, 1); SELECT sum(id) FROM lk.skein_test.evo;")" "lk.skein_test.evo would be read on this node: lk.skein_test.evo: has changes of the current transaction that are not committed"
	check_contains "catalog: skein_require_distributed: skein_distribute_catalog_tables = false" "$(sql "$ATTACH $remote $require $LOCAL SELECT sum(id) FROM lk.skein_test.plain;")" "lk.skein_test.plain would be read on this node: skein_distribute_catalog_tables = false"
	check_contains "catalog: skein_require_distributed: a session without workers" "$(sql "$ATTACH $require SELECT sum(id) FROM lk.skein_test.plain;")" "lk.skein_test.plain would be read on this node: the session has no workers"

	# what cannot be read this way says so
	check_contains "catalog: a table that does not exist" "$(sql "$ATTACH $remote SELECT count(*) FROM iceberg_cluster(catalog_table := 'lk.skein_test.nope');")" "does not exist"
	check_contains "catalog: a table of another kind of catalog" "$(sql "$ATTACH $remote CREATE TABLE x AS SELECT 1 AS a; SELECT count(*) FROM iceberg_cluster(catalog_table := 'memory.main.x');")" "is not a table of an attached Iceberg catalog"
	check_contains "catalog: a table this transaction wrote to" "$(sql "$ATTACH $remote BEGIN; INSERT INTO lk.skein_test.pin VALUES (1000); SELECT count(*) FROM iceberg_cluster(catalog_table := 'lk.skein_test.pin');")" "has changes of the current transaction that are not committed"
	check_contains "catalog: neither a location nor a table" "$(sql "$remote SELECT count(*) FROM iceberg_cluster();")" "expects a table location, or catalog_table"
	check "catalog: nothing left running" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"
}

listening() { # port
	(exec 3<> "/dev/tcp/127.0.0.1/$1") 2> /dev/null && echo listening || echo closed
}

# A node of this shell, fed through fd 6, so that it can close its database while the process lives on. Every
# process started while it runs closes fd 6 (6>&-): a copy of the write end would keep the node from its end.
shutdown_node() { # database file
	rm -f "$SKEIN_CLUSTER_DIR/shutdown.in" && mkfifo "$SKEIN_CLUSTER_DIR/shutdown.in"
	"$DUCKDB" "${SKEIN_TEST_NODE_SESSION[@]}" -no-agent -csv -noheader "$1" < "$SKEIN_CLUSTER_DIR/shutdown.in" > "$SKEIN_CLUSTER_DIR/shutdown.log" 2>&1 &
	NODE=$!
	exec 6> "$SKEIN_CLUSTER_DIR/shutdown.in"
	echo "SET GLOBAL threads = 2; SET GLOBAL skein_port = $P1;" >&6
	for _ in $(seq 1 100); do [ "$(listening $P1)" = listening ] && return; sleep 0.05; done
	echo "the node did not start" >&2
	exit 2
}

# Ends the node's shell; sets ENDED to its exit code, or "hangs". (Not in a subshell: that would keep fd 6 open.)
shutdown_end() {
	exec 6>&-
	for _ in $(seq 1 100); do
		if ! kill -0 $NODE 2> /dev/null; then
			wait $NODE
			ENDED="rc=$?"
			return
		fi
		sleep 0.1
	done
	kill -9 $NODE
	wait $NODE 2> /dev/null
	ENDED="hangs"
}

# Whether another process can open the database file, i.e. the node has closed it
unlocked() { # database file
	"$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader "$1" -c "SELECT 'unlocked'" 2>&1 6>&- | head -c 60
}

run_shutdown() {
	[ -d "$BIG/many_10k" ] || { echo "no many_10k table" >&2; exit 2; }
	"$HERE/cluster.sh" stop > /dev/null 2>&1
	local one="SET skein_cluster_nodes = '127.0.0.1:$P1';"
	# a few seconds on two threads, all of it on the node
	local slow="SELECT count(*) FROM iceberg_cluster('$BIG/many_10k') WHERE md5(repeat(id::VARCHAR, 12000)) <> ''"
	local a="$SKEIN_CLUSTER_DIR/shutdown_a.db" b="$SKEIN_CLUSTER_DIR/shutdown_b.db" qout="$SKEIN_CLUSTER_DIR/shutdown_q.out"
	local q fifo out reader during after

	# the node's process ends while it runs a sub-query: it exits at once, the query fails
	rm -f "$a"*
	shutdown_node "$a"
	"$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader -c "$one $slow;" > "$qout" 2>&1 6>&- &
	q=$!
	sleep 1.5
	shutdown_end
	wait $q
	check "shutdown: a node that exits during a sub-query exits cleanly" "$ENDED" "rc=0"
	check_contains "shutdown: the query fails" "$(tr '\n' ' ' < "$qout")" "lost the connection to worker node-$P1"

	# the node closes its database while an initiator keeps an idle connection to it: the database closes
	rm -f "$a"* "$b"*
	shutdown_node "$a"
	fifo="$(mktemp -u)" && mkfifo "$fifo"
	out="$(mktemp)"
	"$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader < "$fifo" > "$out" 2>&1 6>&- &
	reader=$!
	exec 4> "$fifo"
	echo "$one SELECT count(*) = (SELECT count(*) FROM iceberg_scan('$DB/pos_part')) FROM iceberg_cluster('$DB/pos_part');" >&4
	for _ in $(seq 1 100); do [ -s "$out" ] && break; sleep 0.1; done
	echo ".open $b" >&6
	sleep 0.5
	check "shutdown: a database closed with an idle connection to it is closed" "$(listening $P1),$(unlocked "$a")" "closed,unlocked"
	echo "SET GLOBAL skein_port = $P1; SELECT 'listens';" >&6
	for _ in $(seq 1 100); do [ "$(listening $P1)" = listening ] && break; sleep 0.05; done
	echo "SELECT count(*) = (SELECT count(*) FROM iceberg_scan('$DB/pos_part')) FROM iceberg_cluster('$DB/pos_part'); SELECT count(*) FROM skein_last_scans() WHERE error IS NULL;" >&4
	exec 4>&-
	wait $reader
	shutdown_end
	check "shutdown: the node listens again, the session uses it" "$(grep -v '^$' "$out" | paste -sd'|' -),$ENDED,$(grep -c listens "$SKEIN_CLUSTER_DIR/shutdown.log")" "true|true|1,rc=0,1"
	rm -f "$fifo" "$out"

	# the node closes its database while it runs a sub-query: the sub-query completes, then the database closes
	rm -f "$a"* "$b"*
	shutdown_node "$a"
	"$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader -c "$one $slow;" > "$qout" 2>&1 6>&- &
	q=$!
	sleep 1.5
	echo ".open $b" >&6
	sleep 0.3
	during="$(listening $P1)"
	wait $q
	sleep 0.5
	after="$(listening $P1),$(unlocked "$a")"
	shutdown_end
	check "shutdown: a database closed during a sub-query closes when it ends" "$during,$(tr '\n' ' ' < "$qout")$after,$ENDED" "listening,200000 closed,unlocked,rc=0"
	rm -f "$a"* "$b"* "$qout"

	# The same with a shuffled aggregate, whose two stages run on two connections of the node's database and read
	# each other through the receivers of the node. With a second node the two push each other's buckets over the
	# network.
	local shuffled="SET skein_force_shuffle_aggregation = true; SELECT sum(n) FROM (SELECT id % 7 AS g, count(*) AS n FROM iceberg_cluster('$BIG/many_10k') WHERE md5(repeat(id::VARCHAR, 12000)) <> '' GROUP BY ALL)"
	rm -f "$a"*
	shutdown_node "$a"
	"$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader -c "$one $shuffled;" > "$qout" 2>&1 6>&- &
	q=$!
	sleep 1.5
	shutdown_end
	wait $q
	check "shutdown: a node that exits during a shuffled sub-query exits cleanly" "$ENDED" "rc=0"
	check_contains "shutdown: the shuffled aggregate fails" "$(tr '\n' ' ' < "$qout")" "lost the connection to worker node-$P1"

	rm -f "$a"* "$b"*
	"$HERE/cluster.sh" start $P2 > /dev/null 6>&- || exit 2
	shutdown_node "$a"
	"$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader -c "SET skein_cluster_nodes = '$NODES'; $shuffled;" > "$qout" 2>&1 6>&- &
	q=$!
	sleep 1.5
	echo ".open $b" >&6
	sleep 0.3
	during="$(listening $P1)"
	wait $q
	sleep 0.5
	after="$(listening $P1),$(unlocked "$a")"
	shutdown_end
	"$HERE/cluster.sh" stop $P2 > /dev/null 2>&1
	check "shutdown: a database closed during a shuffled sub-query closes when it ends" "$during,$(tr '\n' ' ' < "$qout")$after,$ENDED" "listening,200000 closed,unlocked,rc=0"
	rm -f "$a"* "$b"* "$qout"

	# The node exits while its request for more splits waits at the initiator. The other node takes no split: its
	# one place (skein_max_subqueries) is taken by another statement, so its sub-query waits, and the initiator keeps
	# its files for it for 8 s (skein_steal_wait_ms). The node reads its own files and asks for more; the initiator
	# holds the request. The node exits at once and cleanly, and the statement completes on the other node once it gets its
	# place: what the lost node was handed is read again there.
	local owned="SELECT count(*) FILTER (WHERE splits > 0) FROM skein_last_scans()"
	local summed="SELECT sum(id), count(id) FROM iceberg_cluster('$DB/pos_part')"
	"$HERE/cluster.sh" start $P2 > /dev/null 6>&- || exit 2
	shutdown_node "$a"
	check "shutdown: both nodes own files of the table" "$(sql "SET skein_cluster_nodes = '$NODES'; CREATE TEMP TABLE c AS $summed; $owned;")" "2"
	shutdown_end
	"$HERE/cluster.sh" stop $P2 > /dev/null 2>&1
	SKEIN_NODE_SQL="SET GLOBAL skein_max_subqueries = 1; SET GLOBAL threads = 2; " "$HERE/cluster.sh" start $P2 > /dev/null 6>&- || exit 2
	"$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader -c "SET skein_cluster_nodes = '127.0.0.1:$P2'; ${slow/12000/60000};" > /dev/null 2>&1 6>&- &
	local blocker=$!
	check "shutdown: another statement takes the other node's place" "$(wait_running $P2)" "running"
	rm -f "$a"*
	shutdown_node "$a"
	"$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader -c "SET skein_cluster_nodes = '$NODES'; SET skein_steal_wait_ms = 8000; $summed;" > "$qout" 2>&1 6>&- &
	q=$!
	sleep 1.5
	during="$(status $P1 running),$(status $P2 queued)"
	shutdown_end
	check "shutdown: a node that exits while its split request is held exits cleanly" "$during,$ENDED" "1,1,rc=0"
	kill -9 "$blocker"
	wait "$blocker" 2> /dev/null
	wait $q
	check "shutdown: the statement completes on the other node" "$(tr '\n' ' ' < "$qout")" "$(sql "SELECT sum(id), count(id) FROM iceberg_scan('$DB/pos_part');") "
	check "shutdown: nothing left running on the other node" "$(wait_idle $P2)" "idle"
	"$HERE/cluster.sh" stop $P2 > /dev/null 2>&1
	rm -f "$a"* "$qout"
}

run_limits() {
	[ -d "$BIG/many_10k" ] || { echo "no many_10k table" >&2; exit 2; }
	local heavy="SELECT cat, count(*), sum(id) FROM iceberg_cluster('$BIG/many_10k') WHERE md5(repeat(id::VARCHAR, 6000)) <> '' GROUP BY cat"
	local same="SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s))"

	# the statement's time is up: it fails, and both nodes stop working on it
	restart
	got="$(sql "SET skein_cluster_nodes = '$NODES'; SET skein_query_timeout_ms = 300; $heavy;")"
	check_contains "timeout: the statement fails" "$got" "the statement ran longer than skein_query_timeout_ms (300 ms)"
	check "timeout: the nodes stop" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"
	check "timeout: the sub-queries were cancelled" "$(status $P1 cancelled),$(status $P2 cancelled)" "1,1"

	# the statement reads more than it may: it fails, and both nodes stop working on it
	restart
	got="$(sql "SET skein_cluster_nodes = '$NODES'; SET skein_max_rows_to_read = 1000; $heavy;")"
	check_contains "read limit: the statement fails" "$got" "Out of Range Error: skein: the statement read more than skein_max_rows_to_read (1000) rows"
	check "read limit: the nodes stop" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"
	check "read limit: the sub-queries were cancelled" "$(status $P1 cancelled),$(status $P2 cancelled)" "1,1"
	# (by bytes, and a statement below the limit: read_limits.test)

	# one place per node: of two statements at a time, the sub-queries of one wait on a node the other one uses.
	# Both complete (a node that waits has taken no splits yet, so the others read them).
	"$HERE/cluster.sh" stop > /dev/null 2>&1
	SKEIN_NODE_SQL="SET GLOBAL skein_max_subqueries = 1; SET GLOBAL threads = 2; " "$HERE/cluster.sh" start $P1 $P2 > /dev/null || exit 2
	local out="$SKEIN_CLUSTER_DIR/limits"
	for n in 1 2; do
		"$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader <<< "SET skein_cluster_nodes = '$NODES'; CREATE TEMP TABLE c AS $heavy; CREATE TEMP TABLE s AS $(scan_of "$heavy"); $same;" > "$out.$n" 2>&1 &
	done
	sleep 0.7
	check "queue: sub-queries wait for a place" "$(($(status $P1 queued) + $(status $P2 queued)))" "2"
	check "queue: a node runs one sub-query at a time" "$(status $P1 'running - queued'),$(status $P2 'running - queued')" "1,1"
	wait
	check "queue: both statements complete" "$(grep -v '^$' "$out.1" | tail -1)|$(grep -v '^$' "$out.2" | tail -1)" "0,0|0,0"
	check "queue: nothing waits afterwards" "$(status $P1 queued),$(status $P2 queued),$(status $P1 running),$(status $P2 running)" "0,0,0,0"
	check "queue: the wait is counted" "$(sql "SET skein_cluster_nodes = '$NODES'; SELECT sum(queued_total), sum(queue_wait_us) > 0 FROM skein_cluster_status();")" "2,true"

	# a statement that is cancelled while its sub-queries wait: they leave the queue without having run
	"$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader <<< "SET skein_cluster_nodes = '$NODES'; $heavy;" > /dev/null 2>&1 &
	local first=$!
	sleep 0.5
	"$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader <<< "SET skein_cluster_nodes = '$NODES'; $heavy;" > /dev/null 2>&1 &
	local second=$!
	sleep 0.5
	check "queue: the second statement waits on both nodes" "$(status $P1 queued),$(status $P2 queued)" "1,1"
	kill -9 "$second"
	wait "$second" 2> /dev/null
	sleep 0.3
	check "queue: its sub-queries left the queue" "$(status $P1 queued),$(status $P2 queued),$(status $P1 running),$(status $P2 running)" "0,0,1,1"
	kill -9 "$first"
	wait "$first" 2> /dev/null
	check "queue: the nodes are idle afterwards" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"
	rm -f "$out".*

	# a shuffled sub-query takes a place but never waits for one on a node: its producing stage is read by the other
	# node, and two statements each holding the place of one node while waiting for the other's would wait forever.
	# The statement that finds a node's place taken lets go of every node; without skein_admission_wait_ms it fails at
	# once, with it it asks again until the place is free. The one that holds the place is not disturbed.
	"$HERE/cluster.sh" stop > /dev/null 2>&1
	SKEIN_NODE_SQL="SET GLOBAL skein_max_subqueries = 1; SET GLOBAL threads = 2; " "$HERE/cluster.sh" start $P1 $P2 > /dev/null || exit 2
	"$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader <<< "SET skein_cluster_nodes = '$NODES'; SET skein_force_shuffle_aggregation = true; CREATE TEMP TABLE c AS $heavy; CREATE TEMP TABLE s AS $(scan_of "$heavy"); $same;" > "$out.1" 2>&1 &
	local holder=$!
	check "shuffle queue: a statement takes the place of each node" "$(wait_running $P1 $P2)" "running"
	got="$(sql "SET skein_cluster_nodes = '$NODES'; SET skein_force_shuffle_aggregation = true; SET skein_admission_wait_ms = 0; $heavy;")"
	check_contains "shuffle queue: a second statement fails, the node is busy" "$got" "is busy: its 1 places for sub-queries (skein_max_subqueries) are taken"
	got="$(sql "SET skein_cluster_nodes = '$NODES'; SET skein_force_shuffle_aggregation = true; SELECT count(*), sum(c) FROM ($heavy) t(cat, c, s);")"
	check "shuffle queue: a second statement that may wait runs once the place is free" "$got" "$(sql "SELECT count(DISTINCT cat), count(*) FROM iceberg_scan('$BIG/many_10k');")"
	wait "$holder"
	check "shuffle queue: the first statement completes" "$(grep -v '^$' "$out.1" | tail -1)" "0,0"
	check "shuffle queue: nothing ever waited" "$(status $P1 queued_total),$(status $P2 queued_total)" "0,0"
	check "shuffle queue: the nodes are idle afterwards" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"
	rm -f "$out".*

	# memory: a sub-query's operators get the lower of what its session asks for and what the node grants
	"$HERE/cluster.sh" stop > /dev/null 2>&1
	SKEIN_NODE_SQL="SET GLOBAL skein_max_subquery_memory = '48MB'; " "$HERE/cluster.sh" start $P1 $P2 > /dev/null || exit 2
	local limit="SELECT DISTINCT skein_test_operator_memory_limit() FROM iceberg_cluster('$DB/pos_part')"
	check "memory: the node's limit applies when the session asks for nothing" "$(sql "SET skein_cluster_nodes = '$NODES'; $limit;")" "48000000"
	check "memory: a session may ask for less" "$(sql "SET skein_cluster_nodes = '$NODES'; SET skein_worker_memory_limit = '16MB'; $limit;")" "16000000"
	check "memory: a session cannot get more than the node grants" "$(sql "SET skein_cluster_nodes = '$NODES'; SET skein_worker_memory_limit = '1GB'; $limit;")" "48000000"
	check "memory: the limit is the sub-query's, not the connection's" "$(sql "SET skein_cluster_nodes = '$NODES'; SET skein_worker_memory_limit = '16MB'; CREATE TEMP TABLE a AS $limit; RESET skein_worker_memory_limit; $limit;")" "48000000"
}

ETCD="${SKEIN_ETCD:-127.0.0.1:2379}"
etcd_up() {
	(exec 3<> "/dev/tcp/${ETCD%:*}/${ETCD##*:}") 2> /dev/null
}

# POSTs the JSON $2 to the path $1 of etcd's gateway; prints the answer's body
etcd_post() {
	exec 3<> "/dev/tcp/${ETCD%:*}/${ETCD##*:}" || return 1
	printf 'POST %s HTTP/1.0\r\nHost: etcd\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s' "$1" "${#2}" "$2" >&3
	sed '1,/^\r*$/d' <&3
	exec 3>&-
}

run_etcd() {
	etcd_up || { echo "no etcd at $ETCD" >&2; exit 2; }
	"$HERE/cluster.sh" stop > /dev/null 2>&1
	# a prefix of this run: what an earlier one left behind is none of its nodes
	local prefix="/skein-test/$$/" data="$SKEIN_CLUSTER_DIR/etcd_data"
	local etcd="SET GLOBAL skein_etcd_prefix = '$prefix'; SET GLOBAL skein_etcd_ttl = 2; SET GLOBAL skein_etcd_endpoints = '$ETCD';"
	# A session that reads the nodes and is none: it listens, as every session of the suite does, on a port of its
	# own that goes away with it
	local reader="SET GLOBAL skein_etcd_register = false; $etcd SET GLOBAL skein_port = 0; SET skein_distribute_files = true; SET skein_cascades_cost_config = '{\"exchange_fixed_overhead\": 50, \"network_weight\": 0, \"funnel_sequential_cost_per_row\": 0}';"
	etcd_sql() { # what the session starts with, the statements
		"$DUCKDB" "${SKEIN_TEST_NODE_SESSION[@]}" -cmd "$1" -no-agent -csv -noheader <<< "$2" 2>&1 | sed $'s/\x1b\\[[0-9;]*m//g' | grep -v '^$' | paste -sd'|' -
	}
	# Waits until a reader sees $1 nodes; prints how many it saw last, after ten seconds at most
	members() {
		local n
		for _ in $(seq 1 50); do
			n="$(etcd_sql "$reader" "SELECT count(*) FROM skein_cluster_members();")"
			[ "$n" = "$1" ] && break
			sleep 0.2
		done
		echo "$n"
	}
	rm -rf "$data"
	mkdir -p "$data"
	sql "COPY (SELECT i, i % 7 AS g FROM range(400000) t(i)) TO '$data' (FORMAT parquet, FILE_SIZE_BYTES '300KB', OVERWRITE);" > /dev/null
	local q="SELECT g, count(*) AS n, sum(i) AS s FROM read_parquet('$data/*.parquet') GROUP BY g"
	local ran="CREATE TEMP TABLE c AS $q; SELECT count(*) FROM (FROM c EXCEPT ALL (SELECT i % 7, count(*), sum(i) FROM range(400000) t(i) GROUP BY ALL)); SELECT nodes FROM skein_query_history() ORDER BY id DESC LIMIT 1;"

	check "etcd: no node yet" "$(etcd_sql "$reader" "SELECT count(*) FROM skein_cluster_members(); SELECT registered, members, error IS NULL FROM skein_etcd_status();")" "0|false,0,true"
	SKEIN_NODE_SQL="$etcd" "$HERE/cluster.sh" start $P1 $P2 > /dev/null || exit 2
	check "etcd: the nodes registered themselves" "$(etcd_sql "$reader" "SELECT address, node_id, skein_version = skein_version(), self FROM skein_cluster_members() ORDER BY 1;")" "127.0.0.1:$P1,node-$P1,true,false|127.0.0.1:$P2,node-$P2,true,false"
	check "etcd: a session without a list runs on the registered nodes" "$(etcd_sql "$reader" "$ran")" "0|2"
	check "etcd: skein_cluster_status asks the registered nodes" "$(etcd_sql "$reader" "SELECT address, reachable, same_build FROM skein_cluster_status() ORDER BY 1;")" "127.0.0.1:$P1,true,true|127.0.0.1:$P2,true,true"
	check "etcd: skein_cluster_nodes wins over etcd" "$(etcd_sql "$reader" "SET skein_cluster_nodes = '127.0.0.1:$P1'; $ran")" "0|1"
	check "etcd: a reader is not registered" "$(etcd_sql "$reader" "SELECT registered, address IS NOT NULL, members, error IS NULL FROM skein_etcd_status();")" "false,true,2,true"
	check "etcd: another prefix is another cluster" "$(etcd_sql "SET GLOBAL skein_etcd_register = false; SET GLOBAL skein_etcd_prefix = '$prefix-other'; SET GLOBAL skein_etcd_endpoints = '$ETCD';" "SELECT prefix, members FROM skein_etcd_status();")" "$prefix-other/,0"

	# a node sees itself among the others, whichever of the endpoints and the port was set first
	local self="SELECT address, self FROM skein_cluster_members() ORDER BY 1; SELECT registered, address, lease_id IS NOT NULL, members, error IS NULL FROM skein_etcd_status();"
	local three="127.0.0.1:$P1,false|127.0.0.1:$P2,false|127.0.0.1:$P3,true|true,127.0.0.1:$P3,true,3,true"
	check "etcd: a node that listens registers when the endpoints are set" "$(etcd_sql "SET GLOBAL skein_port = $P3; $etcd" "$self")" "$three"
	check "etcd: a node that ended took its key along" "$(members 2)" "2"
	check "etcd: a node registers when it starts to listen" "$(etcd_sql "$etcd SET GLOBAL skein_port = $P3;" "$self")" "$three"
	check "etcd: the other settings are set before the endpoints" "$(etcd_sql "$etcd" "SET GLOBAL skein_etcd_ttl = 30;")" "Invalid Input Error: skein_etcd_ttl has to be set before skein_etcd_endpoints: this process uses etcd already (RESET skein_etcd_endpoints, set it, and set the endpoints again)"
	# etcd tells of the nodes: a session that would ask for them once in twenty minutes hears of one that comes and
	# goes. (etcd_txn.sh writes a key "generation" next to it, which is no node.)
	local quiet="SET GLOBAL skein_etcd_register = false; SET GLOBAL skein_etcd_prefix = '$prefix'; SET GLOBAL skein_etcd_ttl = 3600; SET GLOBAL skein_etcd_endpoints = '$ETCD'; SET GLOBAL skein_port = 0;"
	check "etcd: a session hears of a node at once" "$(etcd_sql "$quiet" "SELECT members, watching FROM skein_etcd_status();
.shell $HERE/etcd_txn.sh $ETCD $prefix 1 put 127.0.0.1:1 '{\"node_id\": \"none\"}' && sleep 0.6
SELECT members, watching FROM skein_etcd_status();
.shell $HERE/etcd_txn.sh $ETCD $prefix 2 del 127.0.0.1:1 && sleep 0.6
SELECT members, watching, error IS NULL FROM skein_etcd_status();")" "2,true|3,true|2,true,true"
	check "etcd: without the endpoints a node leaves" "$(etcd_sql "$etcd SET GLOBAL skein_port = $P3;" "RESET skein_etcd_endpoints; SELECT count(*) FROM skein_etcd_status(); SELECT count(*) FROM skein_cluster_members();")|$(members 2)" "0|0|2"

	# a node that is killed says nothing: its lease runs out
	kill -9 "$(cat "$SKEIN_CLUSTER_DIR/$P2.pid")" 2> /dev/null
	"$HERE/cluster.sh" stop $P2 > /dev/null 2>&1
	check "etcd: a killed node is gone when its lease ran out" "$(members 1)" "1"
	check "etcd: the statements run on the node that is left" "$(etcd_sql "$reader" "$ran")" "0|1"
	SKEIN_NODE_SQL="$etcd" "$HERE/cluster.sh" start $P2 > /dev/null || exit 2
	check "etcd: a node that came back is used again" "$(etcd_sql "$reader" "$ran")" "0|2"

	# the keys are deleted under the nodes, which still hold their leases
	local from to
	from="$(printf '%s' "$prefix" | base64)"
	to="$(printf '%s' "${prefix%/}0" | base64)"
	# (what the deletion says it deleted: a node that watches its key has written it again before a count is read)
	check "etcd: the keys were deleted" "$(etcd_post /v3/kv/deleterange "{\"key\":\"$from\",\"range_end\":\"$to\"}" | grep -c '"deleted":"[1-9]')" "1"
	check "etcd: the nodes write their keys again" "$(members 2)" "2"

	# a node that drains is left out by the others at once, by those that read the nodes from etcd and by those
	# with a list, and is back when it says so
	local seen="$SKEIN_CLUSTER_DIR/etcd_drain.sql"
	cat > "$seen" <<- SQL
		SELECT address, draining FROM skein_cluster_members() ORDER BY 1;
		$ran
		SET skein_cluster_nodes = '127.0.0.1:$P1,127.0.0.1:$P2,127.0.0.1:$P3';
		${ran/CREATE TEMP TABLE/CREATE OR REPLACE TEMP TABLE}
		SELECT coalesce(skipped_nodes LIKE '%127.0.0.1:$P3 is draining%', false) FROM skein_query_history() ORDER BY id DESC LIMIT 1;
	SQL
	local others="$SKEIN_CLUSTER_DIR/etcd_drain.sh"
	{
		printf '%q ' "$DUCKDB" "${SKEIN_TEST_NODE_SESSION[@]}" -cmd "$reader" -no-agent -csv -noheader
		printf '< %q 2>&1\n' "$seen"
	} > "$others"
	got="$(etcd_sql "$etcd SET GLOBAL skein_port = $P3;" "SELECT draining, subqueries FROM skein_drain(timeout_ms := 5000);
.shell bash $others
SELECT draining FROM skein_undrain();
.shell bash $others")"
	check "etcd: a node that drains is left out, and taken back" "$got" "true,0|127.0.0.1:$P1,false|127.0.0.1:$P2,false|127.0.0.1:$P3,true|0|2|0|2|true|false|127.0.0.1:$P1,false|127.0.0.1:$P2,false|127.0.0.1:$P3,false|0|3|0|3|false"
	rm -f "$seen" "$others"

	# an etcd that is not there
	local nowhere="SET GLOBAL skein_etcd_register = false; SET GLOBAL skein_etcd_endpoints = '127.0.0.1:1'; SET GLOBAL skein_port = 0; SET skein_distribute_files = true;"
	check "etcd: one that cannot be reached is reported, and a statement runs here" "$(etcd_sql "$nowhere" "SELECT members, last_refresh IS NULL, error LIKE 'skein: cannot reach etcd http://127.0.0.1:1: %' FROM skein_etcd_status(); SELECT count(*) FROM ($q);")" "0,true,true|7"
	check "etcd: a second endpoint is used when the first is not there" "$(etcd_sql "SET GLOBAL skein_etcd_register = false; SET GLOBAL skein_etcd_prefix = '$prefix'; SET GLOBAL skein_etcd_endpoints = '127.0.0.1:1,http://$ETCD/';" "SELECT endpoint, members, error IS NULL FROM skein_etcd_status();")" "http://$ETCD,2,true"
	run_etcd_config "$prefix" "$data"
	"$HERE/cluster.sh" stop > /dev/null 2>&1
	rm -rf "$data"
}

# The configuration of the cluster in etcd (skein_etcd_config_prefix): a session that follows its changes, and nodes
# that apply it before they serve. $1: the prefix of the nodes of run_etcd, $2: its Parquet files (7 groups of g).
run_etcd_config() {
	local nodes_prefix="$1" data="$2" got generation=11
	local config="${nodes_prefix%/}-config/"
	local cfg="$HERE/etcd_txn.sh $ETCD $config"
	local etcd="SET GLOBAL skein_etcd_prefix = '$nodes_prefix'; SET GLOBAL skein_etcd_ttl = 2; SET GLOBAL skein_etcd_config_prefix = '$config'; SET GLOBAL skein_etcd_config_poll_ms = 100;"
	local reader="SET GLOBAL skein_etcd_register = false; $etcd SET GLOBAL skein_etcd_endpoints = '$ETCD'; SET GLOBAL skein_port = 0; SET skein_distribute_files = true;"

	$cfg 1 put settings/skein_max_statements '{"value": "7"}'
	$cfg 2 put objects/main.parts '{"sql": "CREATE VIEW parts AS SELECT g, count(*) AS n FROM read_parquet('"'$data/*.parquet'"') GROUP BY g"}'
	$cfg 3 put objects/main.bigger '{"sql": "CREATE VIEW bigger AS SELECT g FROM parts WHERE n > 57142"}'
	check "etcd: config: a session starts with it" "$(etcd_sql "$reader" "SELECT generation, source, failed FROM skein_config_status(); SELECT current_setting('skein_max_statements');")" "3,etcd,0|7"

	# a session that stays, while the configuration changes under it
	got="$(etcd_sql "$reader" "SELECT current_setting('skein_max_statements'), (SELECT count(*) FROM bigger);
.shell $cfg 4 put settings/skein_max_statements '{\"value\": \"11\"}' && $cfg 5 put objects/main.bigger '{\"sql\": \"CREATE VIEW bigger AS SELECT g FROM parts WHERE n > 0\"}' && $cfg 6 put settings/skein_split_wait_ms '{\"value\": 40}' && sleep 0.6
SELECT generation FROM skein_config_status();
SELECT current_setting('skein_max_statements'), (SELECT count(*) FROM bigger), current_setting('skein_split_wait_ms');
.shell $cfg 7 del settings/skein_split_wait_ms && $cfg 8 del objects/main.bigger && sleep 0.6
SELECT current_setting('skein_split_wait_ms'), (SELECT count(*) FROM duckdb_views() WHERE view_name = 'bigger'), (SELECT count(*) FROM skein_config_items());")"
	check "etcd: config: a session follows its changes" "$got" "7,6|6|11,7,40|100,0,2"

	# what one key breaks is reported, the rest is applied
	got="$(etcd_sql "$reader" ".shell $cfg 9 put objects/main.broken '{\"sql\": \"CREATE VIEW broken AS FROM no_such_table\"}' && $cfg 10 put settings/skein_max_statements '{\"value\": \"13\"}' && sleep 0.6
SELECT key, state, error LIKE '%no_such_table%' FROM skein_config_items() WHERE state <> 'applied';
SELECT current_setting('skein_max_statements'), failed FROM skein_config_status();
.shell $cfg 11 del objects/main.broken && sleep 0.6
SELECT failed, items FROM skein_config_status();")"
	check "etcd: config: a key that fails fails alone" "$got" "objects/main.broken,failed,true|13,1|0,2"

	# a secret whose credential is in the node's environment, used to write and read MinIO; one whose credential is
	# written in etcd is refused
	if minio_up; then
		local s3='"endpoint": "127.0.0.1:9000", "url_style": "path", "use_ssl": false, "region": "us-east-1", "scope": "s3://lake/skein-config-test"'
		$cfg 12 put secrets/cfg_minio '{"type": "s3", "options": {"key_id": "skein", "secret": "${env:SKEIN_TEST_S3_SECRET}", '"$s3"'}}'
		$cfg 13 put secrets/cfg_inline '{"type": "s3", "options": {"key_id": "skein", "secret": "skein-secret", '"$s3"'}}'
		got="$(SKEIN_TEST_S3_SECRET=skein-secret etcd_sql "$reader" "SELECT key, state FROM skein_config_items() WHERE key LIKE 'secrets/%' ORDER BY key;
COPY (SELECT 42 AS x) TO 's3://lake/skein-config-test/x.parquet'; SELECT x FROM 's3://lake/skein-config-test/x.parquet';
SELECT list(name ORDER BY name) FROM duckdb_secrets() WHERE name LIKE 'cfg_%';")"
		check "etcd: config: a secret from the node's environment" "$got" "secrets/cfg_inline,failed|secrets/cfg_minio,applied|42|[cfg_minio]"
		$cfg 14 del secrets/cfg_minio
		$cfg 15 del secrets/cfg_inline
		generation=15
	fi

	# nodes apply it before they serve: a reader's statement over a view of the configuration runs on them
	"$HERE/cluster.sh" stop > /dev/null 2>&1
	SKEIN_NODE_SQL="$etcd SET GLOBAL skein_etcd_endpoints = '$ETCD';" "$HERE/cluster.sh" start $P1 $P2 > /dev/null || exit 2
	got="$(etcd_sql "$reader" "SELECT count(*) FROM skein_cluster_members(); CREATE TEMP TABLE c AS FROM parts; SELECT count(*), sum(n) FROM c; SELECT nodes FROM skein_query_history() ORDER BY id DESC LIMIT 1;")"
	check "etcd: config: a view of the configuration on the registered nodes" "$got" "2|7,400000|2"

	# the nodes say in their keys what they applied
	check "etcd: config: every node tells its generation" "$(etcd_sql "$reader" "SELECT address, config_generation, config_failed, draining FROM skein_cluster_members() ORDER BY 1;")" "127.0.0.1:$P1,$generation,0,false|127.0.0.1:$P2,$generation,0,false"

	# ON CLUSTER writes the configuration and waits for the nodes; a setting is written by a function
	local on_cluster="node-$P1,127.0.0.1:$P1,applied,NULL,%s|node-$P2,127.0.0.1:$P2,applied,NULL,%s"
	got="$(etcd_sql "$reader" "CREATE OR REPLACE VIEW twice ON CLUSTER AS SELECT g, n * 2 AS n2 FROM parts;
SELECT count(*), sum(n2) FROM twice;
SELECT address FROM skein_cluster_members() WHERE config_generation = '$((generation + 1))' ORDER BY 1;")"
	# shellcheck disable=SC2059
	check "etcd: config: ON CLUSTER is applied on every node when it returns" "$got" "$(printf "$on_cluster" $((generation + 1)) $((generation + 1)))|7,800000|127.0.0.1:$P1|127.0.0.1:$P2"
	got="$(etcd_sql "$reader" "CALL skein_on_cluster('CREATE OR REPLACE MACRO cents(x) AS x * 100');
SELECT cents(3);
SELECT generation FROM skein_config_set('skein_split_wait_ms', '40');
SELECT generation FROM skein_config_set('skein_split_wait_ms', '41', expect := '1');
DROP VIEW twice ON CLUSTER;
DROP VIEW twice ON CLUSTER;
DROP MACRO IF EXISTS cents ON CLUSTER;
SELECT generation FROM skein_config_reset('skein_split_wait_ms');")"
	# shellcheck disable=SC2059
	check "etcd: config: a function, a setting, what is dropped, and a generation that is not the expected one" "$got" "$(printf "$on_cluster" $((generation + 2)) $((generation + 2)))|300|$((generation + 3))|Invalid Input Error: skein: the configuration is at generation $((generation + 3)), not 1: somebody changed it meanwhile|$(printf "$on_cluster" $((generation + 4)) $((generation + 4)))|Invalid Input Error: skein: the configuration of the cluster has no objects/main.twice|$(printf "$on_cluster" $((generation + 5)) $((generation + 5)))|$((generation + 6))"
	generation=$((generation + 6))
	# what does not work here is not written; what does not work on the nodes is written, and the statement says so
	check_contains "etcd: config: ON CLUSTER tries a view here before it writes it" "$(etcd_sql "$reader" "CREATE VIEW nothing ON CLUSTER AS FROM no_such_table;")" "Invalid Input Error: skein: it does not work on this node, and is not written: Catalog Error: Table with name no_such_table does not exist!"
	got="$(etcd_sql "$reader" "CREATE TABLE t ON CLUSTER (i INT);
SELECT generation FROM skein_config_status();
CREATE SECRET cfg_nowhere ON CLUSTER (TYPE s3, KEY_ID '\${env:SKEIN_TEST_NO_SUCH_VARIABLE}');
DROP SECRET cfg_nowhere ON CLUSTER;" | sed 's/skein: ON CLUSTER takes[^|]*/takes/; s/: this node has no environment variable[^;|]*//g')"
	check "etcd: config: ON CLUSTER refuses what is not of the configuration, and reports the nodes that failed" "$got" "Invalid Input Error: takes|$generation|Invalid Input Error: skein: ON CLUSTER: the change is written (generation $((generation + 1)) of the configuration), and not every node applied it: node-$P1 (127.0.0.1:$P1): failed: \${env:SKEIN_TEST_NO_SUCH_VARIABLE}; node-$P2 (127.0.0.1:$P2): failed: \${env:SKEIN_TEST_NO_SUCH_VARIABLE}|$(printf "$on_cluster" $((generation + 2)) $((generation + 2)))"
	generation=$((generation + 2))
	# the whole configuration, out and in again
	got="$(etcd_sql "$reader" "SET VARIABLE j = skein_config_export();
SELECT getvariable('j') LIKE '{\"generation\":\"$generation\",\"keys\":{%';
SELECT generation, keys = (SELECT count(*) FROM skein_config()) FROM skein_config_import(getvariable('j'), expect := '$generation');
SELECT generation FROM skein_config_import('{\"keys\": {}}', expect := '$generation');")"
	check "etcd: config: an export is imported, unless the configuration changed since" "$got" "true|$((generation + 1)),true|Invalid Input Error: skein: the configuration is at generation $((generation + 1)), not $generation: somebody changed it meanwhile"
	generation=$((generation + 1))
	"$HERE/cluster.sh" stop > /dev/null 2>&1

	# a node that starts while etcd is away applies what it kept the last time it read it
	local cache="$SKEIN_CLUSTER_DIR/etcd_config_cache.json"
	rm -f "$cache"
	etcd_sql "SET GLOBAL skein_etcd_register = false; $etcd SET GLOBAL skein_etcd_config_cache = '$cache'; SET GLOBAL skein_etcd_endpoints = '$ETCD';" "SELECT 1;" > /dev/null
	got="$(etcd_sql "SET GLOBAL skein_etcd_register = false; $etcd SET GLOBAL skein_etcd_config_cache = '$cache'; SET GLOBAL skein_etcd_endpoints = '127.0.0.1:1';" "SELECT source, generation, error IS NOT NULL FROM skein_config_status(); SELECT current_setting('skein_max_statements');")"
	check "etcd: config: a start without etcd applies the cached configuration" "$got" "cache,$generation,true|13"

	# etcd tells of a change: a session that would ask for the generation once in ten minutes follows it
	got="$(etcd_sql "${reader/poll_ms = 100/poll_ms = 600000}" "SELECT watching FROM skein_etcd_status();
.shell $cfg $((generation + 1)) put settings/skein_split_wait_ms '{\"value\": 40}' && sleep 0.6
SELECT generation, current_setting('skein_split_wait_ms') FROM skein_config_status();
.shell $cfg $((generation + 2)) del settings/skein_split_wait_ms && sleep 0.6
SELECT generation, current_setting('skein_split_wait_ms') FROM skein_config_status();")"
	check "etcd: config: a session hears of a change at once" "$got" "true|$((generation + 1)),40|$((generation + 2)),100"
	rm -f "$cache"
}

run_tls() {
	"$HERE/cluster.sh" stop > /dev/null 2>&1
	local dir="$SKEIN_CLUSTER_DIR/tls" got
	# (a session of the suite listens before its first statement: one with TLS sets the files before that)
	tls_sql() { # the files, the statements
		"$DUCKDB" "${SKEIN_TEST_NODE_SESSION[@]}" -cmd "$1" -cmd "SET GLOBAL skein_port = 0" -no-agent -csv -noheader <<< "$2" 2>&1 | sed $'s/\x1b\\[[0-9;]*m//g' | grep -v '^$' | paste -sd'|' -
	}
	rm -rf "$dir"
	check "tls: the certificates of the test" "$(sql "SELECT skein_test_tls_files('$dir') = '$dir';")" "true"
	local files="SET GLOBAL skein_tls_cert_file = '$dir/node.pem'; SET GLOBAL skein_tls_key_file = '$dir/node.key'; SET GLOBAL skein_tls_ca_file = '$dir/node_ca.pem';"
	local stranger="SET GLOBAL skein_tls_cert_file = '$dir/stranger.pem'; SET GLOBAL skein_tls_key_file = '$dir/stranger.key'; SET GLOBAL skein_tls_ca_file = '$dir/node_ca.pem';"
	SKEIN_NODE_SQL="$files" "$HERE/cluster.sh" start $P1 $P2 > /dev/null || exit 2
	local reach="SELECT address, reachable, coalesce(error LIKE '%TLS%', false) FROM skein_cluster_status() ORDER BY 1;"
	check_contains "tls: a session that listens already refuses the files" "$(sql "$files")" "has to be set before skein_port"
	check "tls: the nodes serve an initiator of their CA" "$(tls_sql "$files" "SET skein_cluster_nodes = '$NODES'; $reach")" "127.0.0.1:$P1,true,false|127.0.0.1:$P2,true,false"
	# rows from the nodes to this one, and between the nodes of a shuffled aggregate
	local q="SELECT id % 13 AS g, count(*) AS n, sum(amount) AS a FROM {T} GROUP BY ALL" p="$DB/pos_part"
	got="$(tls_sql "$files" "SET skein_cluster_nodes = '$NODES'; SET skein_force_shuffle_aggregation = true;
CREATE TEMP TABLE c AS $(with_table "$q" "iceberg_cluster('$p')");
CREATE TEMP TABLE scans AS FROM skein_last_scans();
SELECT (SELECT count(*) FROM (FROM c EXCEPT ALL $(with_table "$q" "iceberg_scan('$p')"))), (SELECT count(*) FROM c),
  (SELECT count(DISTINCT node_id) FROM scans WHERE error IS NULL), (SELECT sum(exchange_rows_in) > 0 FROM scans);")"
	check "tls: a shuffled aggregate on the nodes" "$got" "0,13,2,true"
	check "tls: nothing left running" "$(tls_sql "$files" "SET skein_cluster_nodes = '$NODES'; SELECT sum(running), sum(exchange_open) FROM skein_cluster_status();")" "0,0"
	# without TLS, or with a certificate their CA did not sign, the nodes serve nothing
	got="$(sql "SET skein_cluster_nodes = '$NODES'; SELECT address, reachable FROM skein_cluster_status() ORDER BY 1;")"
	check "tls: an initiator without TLS is not served" "$got" "127.0.0.1:$P1,false|127.0.0.1:$P2,false"
	check "tls: an initiator with a certificate of another CA is not served" "$(tls_sql "$stranger" "SET skein_cluster_nodes = '$NODES'; $reach")" "127.0.0.1:$P1,false,true|127.0.0.1:$P2,false,true"
	check_contains "tls: a statement of such an initiator fails" "$(tls_sql "$stranger" "SET skein_cluster_nodes = '$NODES'; SELECT count(*) FROM iceberg_cluster('$p');")" "no worker is available"
	# a node without TLS is left out, the statement runs on the others
	local P5=47805
	"$HERE/cluster.sh" start $P5 > /dev/null
	got="$(tls_sql "$files" "SET skein_cluster_nodes = '$NODES,127.0.0.1:$P5';
SELECT count(*) = (SELECT count(*) FROM iceberg_scan('$p')) FROM iceberg_cluster('$p');
SELECT count(DISTINCT node_id) FILTER (error IS NULL), count(*) FILTER (node_id LIKE '%$P5%' AND error IS NULL) FROM skein_last_scans();")"
	check "tls: a node without TLS is left out" "$got" "true|2,0"
	"$HERE/cluster.sh" stop > /dev/null 2>&1
	rm -rf "$dir"
}

run_quack() {
	# Every node serves Quack as well, the way clients reach a deployed cluster, and knows the cluster itself
	# (skein_cluster_nodes set globally): a statement a client sends over Quack is distributed by the node that
	# receives it, in a session Quack opens there.
	local token="skein-quack-test" q1=$((P1 + 1000)) q2=$((P2 + 1000))
	"$HERE/cluster.sh" stop > /dev/null 2>&1
	# (with the costs of this suite, which the session Quack opens on the node does not get from this one: at the
	# default cost the node reads the table itself)
	local node="SET GLOBAL skein_cluster_nodes = '$NODES'; SET GLOBAL skein_cascades_cost_config = '{\"exchange_fixed_overhead\": 50, \"network_weight\": 0, \"funnel_sequential_cost_per_row\": 0}'; CALL quack_serve('quack:127.0.0.1:%s', token = '$token'); "
	# shellcheck disable=SC2059
	SKEIN_NODE_SQL="$(printf "$node" $q1)" "$HERE/cluster.sh" start $P1 > /dev/null || exit 2
	# shellcheck disable=SC2059
	SKEIN_NODE_SQL="$(printf "$node" $q2)" "$HERE/cluster.sh" start $P2 > /dev/null || exit 2
	local p="$DB/pos_part"
	# the statement as the client sends it (its quotes doubled inside the string) and as this process runs it
	local q="SELECT id % 13 AS g, count(*) AS n, sum(amount) AS a FROM {T} GROUP BY ALL"
	local local_q remote_q
	local_q="$(with_table "$q" "iceberg_scan('$p')")"
	remote_q="$(with_table "$q" "iceberg_scan(''$p'')")"
	local client="CREATE SECRET (TYPE quack, TOKEN '$token');"
	local last="FROM q.query('SELECT modes LIKE ''cascades%'', nodes FROM skein_query_history() ORDER BY id DESC LIMIT 1')"
	check "quack: a statement sent over Quack runs on the nodes, with the answer of one DuckDB" "$(sql "$client
ATTACH 'quack:127.0.0.1:$q1' AS q (TYPE quack);
CREATE TEMP TABLE r AS FROM q.query('$remote_q');
SELECT (SELECT count(*) FROM r), (SELECT count(*) FROM (FROM r EXCEPT ALL $local_q));
$last;")" "true|13,0|true,2"
	check "quack: any node takes statements" "$(sql "$client
ATTACH 'quack:127.0.0.1:$q2' AS q (TYPE quack);
SELECT count(*) FROM q.query('$remote_q');
$last;")" "true|13|true,2"
	check_contains "quack: a client with another token is refused" "$(sql "CREATE SECRET (TYPE quack, TOKEN 'not-the-token');
ATTACH 'quack:127.0.0.1:$q1' AS q (TYPE quack);")" "Error"
	check "quack: nothing left running" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"

	# A statement of one client is among the running statements of its node for another client, which stops it:
	# the first client's statement fails as interrupted, and nothing of it is left on the nodes.
	local attach="$client ATTACH 'quack:127.0.0.1:$q1' AS q (TYPE quack);"
	local heavy="SELECT cat, count(*), sum(id) FROM iceberg_scan(''$BIG/many_10k'') WHERE md5(repeat(id::VARCHAR, 12000)) <> '''' GROUP BY cat"
	local listed="FROM q.query('SELECT statement_id FROM skein_running_statements() WHERE state = ''running'' AND scans_running > 0 AND query LIKE ''%many_10k%''')"
	sql "$attach FROM q.query('$heavy');" > "$SKEIN_CLUSTER_DIR/quack_cancel.out" 2>&1 &
	local runner=$! id=""
	for _ in $(seq 1 100); do
		# (the first line is the secret's)
		id="$(sql "$attach $listed;")"
		id="${id#true}"
		id="${id#|}"
		[ -z "$id" ] || break
		sleep 0.1
	done
	check "quack: a client sees the statement of another on its node" "$([ -n "$id" ] && echo listed)" "listed"
	check "quack: and stops it" "$(sql "$attach FROM q.query('SELECT skein_cancel_statement(''$id'')');")" "true|true"
	wait "$runner"
	check_contains "quack: the stopped statement fails as interrupted" "$(tr '\n' ' ' < "$SKEIN_CLUSTER_DIR/quack_cancel.out")" "nterrupt"
	check "quack: nothing of it is left on the nodes" "$(wait_idle $P1),$(wait_idle $P2)" "idle,idle"
	check "quack: it is no longer listed, and counted as failed" "$(sql "$attach FROM q.query('SELECT (SELECT count(*) FROM skein_running_statements()), (SELECT value >= 1 FROM skein_metrics() WHERE name = ''skein_initiator_statements_failed_total'')');")" "true|0,true"
}

case "$WHAT" in
suite) run_suite ;;
failures) run_failures ;;
extend) run_extend ;;
stages) run_stages ;;
limits) run_limits ;;
session) run_session ;;
wire) run_wire ;;
affinity) run_affinity ;;
nodes) run_nodes ;;
connections) run_connections ;;
shutdown) run_shutdown ;;
secrets) run_secrets ;;
catalog) run_catalog ;;
etcd) run_etcd ;;
quack) run_quack ;;
tls) run_tls ;;
all)
	run_suite
	run_failures
	run_extend
	run_stages
	run_limits
	run_session
	run_wire
	run_affinity
	run_nodes
	run_connections
	run_shutdown
	run_quack
	run_tls
	if minio_up; then
		run_secrets
	else
		echo "secrets: NOT RUN, no MinIO at 127.0.0.1:9000"
	fi
	if catalog_up; then
		run_catalog
	else
		echo "catalog: NOT RUN, no catalog at 127.0.0.1:8181"
	fi
	if etcd_up; then
		run_etcd
	else
		echo "etcd: NOT RUN, no etcd at $ETCD"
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
