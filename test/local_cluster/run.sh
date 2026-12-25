#!/usr/bin/env bash
# In-process distribution (skein_local_workers > 0): the planner cuts every iceberg_cluster scan chain out of the
# plan, N workers of the same process run the serialized sub-plan with the optimizer off, pull their splits from a
# shared FIFO scheduler and feed skein_gather. No network is involved. Every check compares with iceberg_scan.
#
#   run.sh [tables|splits|pushdown|cases|stress|agg|agg@<i>/<n>|joins|buckets|timetravel|count|ndv|planning|files|copy|all]
#
# With SKEIN_NODES=host:port,host:port the same checks run over the network: a check that asks for N workers uses
# the listed nodes first and in-process workers for the rest, so "3 workers" on two nodes is 2 remote + 1 local.
#
# tables    every table of the lake fixture, read in full, across workers x threads x read-ahead
# splits    large files handed out in pieces: every table of the lake fixture with a limit that cuts each file up,
#           and one file of 20 row groups (written with test/bench/.venv, skipped without it)
# pushdown  the projection / filter cases of pushdown_cases.txt
# cases     cases.sql: queries with several scans, early termination, errors, statements that must stay local
# agg       agg_cases.txt: aggregates, DISTINCT, top-n and LIMIT above a scan or a join; each case states whether the
#           workers run it. Runs with 1 and 3 workers, on one thread and with the plan verification settings on;
#           the cases of the big warehouse run with 3 workers only, those that run here with 3 and 1. A case with
#           something to group by also runs with skein_force_shuffle_aggregation (3 and 2 workers, one thread, the
#           plan verification settings), then the plan that setting makes and shuffled aggregates that are held
#           back, fail, end early or time out.
#           Over two nodes the shuffled aggregates of 2 and 1 workers run on the nodes only, those of 3 also on a
#           worker of this process, which the nodes read at the address this process listens on
# joins     join_cases.txt: runtime filters of joins reach the scans; each case states whether files are pruned and
#           rows filtered, or that the join is shuffled and runs on the workers
# buckets   bucket_cases.txt: tables whose files are in the same buckets of a column are joined and grouped by it
#           with no exchange by the key, each worker reading whole buckets; each case states whether the tables are read by their buckets
# timetravel every snapshot of five tables by id and by timestamp; cuts and runtime filters on an old snapshot
# count     count(*) is answered from the manifests exactly when iceberg_scan answers it so, and then starts no scan
# ndv       the distinct counts of a snapshot's statistics file reach the statistics of the Cascades optimizer's
#           reads, are read once, and let an aggregation go below a join
# planning  the first data file is read before the last manifest is: splits are handed out while the scan is
#           still being planned
# files     file_cases.txt: read_parquet or read_csv of several files is distributed (skein_distribute_files); each case states
#           where the planner must cut, or that the scan stays on this node. Compared with the same statement with
#           the setting off
# copy      COPY ... TO a directory is written by the workers: the options of COPY, what the statement returns, what
#           it does to its target and what it leaves when it fails, each as on one node
# stress    tables with position deletes and deletion vectors, 8 threads, many executors active at once, repeated;
#           a shuffled aggregate; statements of several stages (joins whose sides the workers push to each other)
#           that complete, are held back by buffers of one byte, end early, fail in a stage or run out of time
#
# agg@<i>/<n> is the i-th of n shards of agg (the cases whose position modulo n is i); the checks after the cases
# run in shard 0. all runs agg as shards.
#
# all runs the groups side by side, SKEIN_LOCAL_JOBS at a time (default: half the cores), each in a directory of its
# own and with its output kept until it ends; SKEIN_LOCAL_JOBS=1 runs them one after the other. With SKEIN_NODES the
# groups share the nodes and always run one after the other.
set -uo pipefail
shopt -u patsub_replacement 2> /dev/null || true
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SKEIN="$(cd "$HERE/.." && cd .. && pwd)"
source "$SKEIN/test/storage.sh"
# The cases are about what a distributed statement returns, so an exchange costs nothing here: the optimizer
# distributes whatever it can (at the default cost the small tables of the fixture are read on this node)
SKEIN_TEST_SESSION+=(-cmd "SET skein_cascades_cost_config = '{\"exchange_fixed_overhead\": 0, \"network_weight\": 0, \"funnel_sequential_cost_per_row\": 0}'")
DUCKDB="${DUCKDB:-$SKEIN_RELEASE}"
DB="$SKEIN_LAKE/warehouse/db"
WHAT="${1:-all}"
# Where the groups write their fixtures; one directory per group when they run side by side
WORK="${SKEIN_LOCAL_WORK:-$SKEIN_STORAGE/test/tmp}"
mkdir -p "$WORK"
checks=0
failures=0

[ -d "$DB" ] || { echo "no lake fixture at $DB; generate it with test/harness/lake/gen_lake.sh" >&2; exit 2; }

NODES="${SKEIN_NODES:-}"

# The settings that give a session N workers
workers() {
	if [ -z "$NODES" ]; then
		echo "SET skein_local_workers = $1;"
		return
	fi
	local all=() use
	while IFS= read -r node; do all+=("$node"); done < <(tr ',' '\n' <<< "$NODES")
	use="$(printf '%s\n' "${all[@]:0:$1}" | paste -sd, -)"
	local used=$(($1 < ${#all[@]} ? $1 : ${#all[@]}))
	echo "SET skein_cluster_nodes = '$use'; SET skein_local_workers = $(($1 - used));"
}

sql() { # stdin is closed: the callers read their case files from it
	"$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader -c "$1" 2>&1 < /dev/null | sed $'s/\x1b\[[0-9;]*m//g' | grep -v '^$' | tail -1
}

# SKEIN_PROGRESS: a file each check appends a line to as it ends, "ok" or its FAIL line (test/regress.sh reads it
# while the suite runs)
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

# rows of scan, rows of cluster, rows only in scan, rows only in cluster, splits handed out, splits planned,
# rows the workers reported, workers that ran the scan, nodes that were left out, whether the execution report
# adds up to what the workers reported. (A worker has a row per stage of the scan, one of them of stage 0.)
compare_query() { # setup, query with {T}, table
	local p="$DB/$3"
	local qs="$(with_table "$2" "iceberg_scan('$p')")"
	local qc="$(with_table "$2" "iceberg_cluster('$p')")"
	sql "$1
CREATE TEMP TABLE s AS $qs;
CREATE TEMP TABLE c AS $qc;
SELECT (SELECT count(*) FROM s), (SELECT count(*) FROM c),
  (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)),
  (SELECT coalesce(sum(splits), 0)::BIGINT FROM skein_last_scans()), (SELECT count(*) FROM iceberg_scan_plan('$p')),
  (SELECT coalesce(sum(rows), 0)::BIGINT FROM skein_last_scans()),
  (SELECT count(*) FROM skein_last_scans() WHERE error IS NULL AND stage = 0), (SELECT count(*) FROM skein_last_scans() WHERE error IS NOT NULL),
  (SELECT (sum(nodes), sum(splits), sum(returned_rows), sum(returned_bytes))::VARCHAR FROM skein_last_report())
    = (SELECT (count(*) FILTER (stage = 0), sum(splits), sum(rows), sum(bytes))::VARCHAR FROM skein_last_scans() WHERE error IS NULL);"
}

run_tables() {
	for workers in 1 3; do
		for threads in 1 8; do
			for readahead in 1 8; do
				for dir in "$DB"/*/; do
					t="$(basename "$dir")"
					row="$(compare_query "$(workers $workers) SET threads = $threads; SET skein_split_readahead = $readahead;" "FROM {T}" "$t")"
					IFS=, read -r srows crows only_s only_c splits planned wrows ran skipped report <<< "$row"
					check "table $t workers=$workers threads=$threads readahead=$readahead: $row" \
						"$crows,$only_s,$only_c,$splits,$wrows,$ran,$skipped,$report" "$srows,0,0,$planned,$srows,$workers,0,true"
				done
			done
		done
	done
	echo "tables: $(ls -d "$DB"/*/ | wc -l | tr -d " ") tables x workers {1,3} x threads {1,8} x read-ahead {1,8}"
}

# Large files are handed out in pieces (skein_split_max_bytes). With a limit of 1000 bytes every file of the lake
# fixture goes out as several ranges of its rows, deletes of every kind included; those files have one row group,
# which the first piece reads while the others find no row group that begins in their range. A table of one file
# with 20 row groups is written with test/bench/.venv when that is there: a piece reads the row groups that begin
# in its range, so that each row group is read once however the ranges fall.
run_splits() {
	for dir in "$DB"/*/; do
		t="$(basename "$dir")"
		for threads in 1 8; do
			row="$(compare_query "$(workers 3) SET threads = $threads; SET skein_split_max_bytes = 1000;" "FROM {T}" "$t")"
			IFS=, read -r srows crows only_s only_c splits planned wrows ran skipped report <<< "$row"
			check "splits $t threads=$threads: $row" \
				"$crows,$only_s,$only_c,$wrows,$ran,$skipped,$([ "$splits" -gt "$planned" ] && echo more)" "$srows,0,0,$srows,3,0,more"
		done
	done
	local cut="SET skein_split_max_bytes = 1000;"
	row="$(compare_query "$(workers 3) $cut" "SELECT region, count(*), sum(id), min(name) FROM {T} WHERE id % 3 = 0 GROUP BY region" pos_part)"
	check "splits: an aggregate over the pieces: $row" "$(cut -d, -f1-4 <<< "$row")" "4,4,0,0"
	row="$(compare_query "$(workers 3) $cut" "SELECT d.region, count(*), sum(f.id) FROM {T} f JOIN iceberg_cluster('$DB/dv_v3') d ON f.id = d.id GROUP BY d.region" pos_part)"
	check "splits: a join the workers run, both tables in pieces: $row" "$(cut -d, -f1-4 <<< "$row")" "4,4,0,0"
	row="$(compare_query "$(workers 3) SET skein_split_max_bytes = 0;" "FROM {T}" pos_part)"
	IFS=, read -r srows crows only_s only_c splits planned rest <<< "$row"
	check "splits: off, a file is one split: $row" "$crows,$only_s,$only_c,$splits" "$srows,0,0,$planned"

	local python="$SKEIN/test/bench/.venv/bin/python" wh="$WORK/splits_wh"
	if [ ! -x "$python" ]; then
		echo "splits: the table with several row groups NOT RUN, no test/bench/.venv"
		return
	fi
	rm -rf "$wh" && mkdir -p "$wh"
	"$python" - "$wh" <<'PY' || { echo "splits: cannot write the table" >&2; exit 2; }
import sys
import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog

wh = sys.argv[1]
catalog = SqlCatalog("c", uri=f"sqlite:///{wh}/cat.db", warehouse=f"file://{wh}")
catalog.create_namespace("db")
ids = list(range(400_000))
rows = pa.table({
    "id": pa.array(ids, pa.int64()),
    "g": pa.array([i % 97 for i in ids], pa.int32()),
    "s": pa.array([f"name_{i % 5000}" for i in ids]),
    "v": pa.array([i * 0.5 for i in ids], pa.float64()),
})
table = catalog.create_table("db.rg", schema=rows.schema, properties={
    "write.parquet.row-group-limit": "20000", "write.target-file-size-bytes": str(2 ** 40)})
table.append(rows)
PY
	local meta size
	meta="$(ls "$wh"/db/rg/metadata/*.metadata.json | sort | tail -1)"
	size="$(wc -c < "$(ls "$wh"/db/rg/data/*.parquet)" | tr -d ' ')"
	check "splits: the table is one file of 20 row groups" "$(sql "SELECT count(DISTINCT file_name), count(*) FROM parquet_metadata('$wh/db/rg/data/*.parquet') WHERE column_id = 0;")" "1,20"
	# pieces of whole row groups, pieces across row group borders, more pieces than row groups
	for pieces in 4 7 50; do
		row="$(sql "$(workers 3) SET skein_split_max_bytes = $((size / pieces + 1));
CREATE TEMP TABLE c AS FROM iceberg_cluster('$meta');
CREATE TEMP TABLE scans AS FROM skein_last_scans();
CREATE TEMP TABLE report AS FROM skein_last_report();
CREATE TEMP TABLE s AS FROM iceberg_scan('$meta');
CREATE TEMP TABLE ca AS SELECT g, count(*), sum(v), min(s) FROM iceberg_cluster('$meta') WHERE id % 3 = 0 GROUP BY g;
CREATE TEMP TABLE sa AS SELECT g, count(*), sum(v), min(s) FROM iceberg_scan('$meta') WHERE id % 3 = 0 GROUP BY g;
SELECT (SELECT count(*) FROM c), (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)),
  (SELECT sum(splits) FROM scans), (SELECT sum(rows) FROM scans), (SELECT sum(split_rows) FROM report),
  (SELECT count(*) FROM (FROM sa EXCEPT ALL FROM ca)), (SELECT count(*) FROM (FROM ca EXCEPT ALL FROM sa));")"
		check "splits: one file of 20 row groups in $pieces pieces" "$row" "400000,0,0,$pieces,400000,400000,0,0"
		# the reader logs every row group it reads; the log of other nodes is not visible from here
		if [ -z "$NODES" ]; then
			row="$(sql "$(workers 3) SET skein_split_max_bytes = $((size / pieces + 1));
CALL enable_logging('ParquetPrefetch', storage = 'memory');
CREATE TEMP TABLE c AS FROM iceberg_cluster('$meta');
SELECT count(*), count(DISTINCT message) FROM duckdb_logs WHERE type = 'ParquetPrefetch';")"
			check "splits: in $pieces pieces each row group is read once" "$row" "20,20"
		fi
	done
	rm -rf "$wh"
}

run_pushdown() {
	local n=0
	while IFS='|' read -r t q; do
		case "$t" in '#'* | '') continue ;; esac
		n=$((n + 1))
		row="$(compare_query "$(workers 3)" "$q" "$t")"
		IFS=, read -r srows crows only_s only_c splits planned wrows ran skipped report <<< "$row"
		check "pushdown $t | $q: $row" "$crows,$only_s,$only_c,$ran,$skipped" "$srows,0,0,3,0"
		# distributed, and never more splits than the table has
		checks=$((checks + 1))
		if [ -z "$splits" ] || [ "$splits" -gt "$planned" ] || { [ "$srows" != 0 ] && [ "$splits" = 0 ]; }; then
			failures=$((failures + 1))
			echo "FAIL pushdown $t | $q: $splits splits handed out of $planned"
		fi
	done < "$HERE/pushdown_cases.txt"
	check "pushdown: every case of the file ran" "$n" "$(grep -c -v -e '^#' -e '^$' "$HERE/pushdown_cases.txt")"
	echo "pushdown: $n cases"
}

run_cases() {
	local n=0 name="" body="" expects=()
	flush() {
		[ -n "$name" ] || return 0
		n=$((n + 1))
		# the whole output on one line, statements separated by " | "
		body="${body//\{DB\}/$DB}"
		while [[ "$body" =~ SET\ skein_local_workers\ =\ ([0-9]+)\; ]]; do
			body="${body/"${BASH_REMATCH[0]}"/$(workers "${BASH_REMATCH[1]}" | sed 's/skein_local_workers = /skein_local_workers =  /')}"
		done
		got="$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader <<< "$body" 2>&1 | sed $'s/\x1b\\[[0-9;]*m//g' | grep -v '^$' | paste -sd'|' -)"
		# a case without an expectation checks nothing: that is a mistake in the file
		[ ${#expects[@]} -gt 0 ] || expects=("no expectation")
		local expect
		for expect in "${expects[@]}"; do
			checks=$((checks + 1))
			local ok=1
			case "$expect" in
			contains:*) [[ "$got" == *"${expect#contains:}"* ]] || ok=0 ;;
			lacks:*) [[ "$got" != *"${expect#lacks:}"* ]] || ok=0 ;;
			*) [ "$got" = "$expect" ] || ok=0 ;;
			esac
			if [ "$ok" = 0 ]; then
				failures=$((failures + 1))
				echo "FAIL case $name: got [$got], expected [$expect]"
			fi
		done
	}
	while IFS= read -r line; do
		case "$line" in
		"-- case: "*)
			flush
			name="${line#-- case: }"
			expects=()
			body=""
			;;
		"-- expect: "*) expects+=("${line#-- expect: }") ;;
		*) body="$body$line"$'\n' ;;
		esac
	done < "$HERE/cases.sql"
	flush
	check "cases: every case of the file ran" "$n" "$(grep -c '^-- case: ' "$HERE/cases.sql")"
	echo "cases: $n"
}

AGG_SHARD=0
AGG_SHARDS=1
run_agg() {
	local n=0 runs=0 skipped_cases=0 big="$SKEIN_LAKE/warehouse_big/db" shuffle="SET skein_force_shuffle_aggregation = true;"
	local verify="SET debug_verify_serializer = true; SET debug_verify_column_bindings = true;" configs plain keyed
	plain=("3|" "1|" "3|SET threads = 1;" "3|$verify")
	# (the setting only changes a final aggregate with keys, and with one worker there is no node to shuffle to)
	keyed=("${plain[@]}" "3|$shuffle" "3|$shuffle $verify" "2|$shuffle" "3|$shuffle SET threads = 1;")
	while IFS='|' read -r t where mode setup q; do
		case "$t" in '#'* | '') continue ;; esac
		local p="$DB/$t"
		if [ ! -d "$p" ]; then
			p="$big/$t"
			[ -d "$p" ] || { skipped_cases=$((skipped_cases + 1)); continue; }
		fi
		n=$((n + 1))
		[ $(((n - 1) % AGG_SHARDS)) = "$AGG_SHARD" ] || continue
		local qs="$(with_table "$q" "iceberg_scan('$p')")"
		local qc="$(with_table "$q" "iceberg_cluster('$p')")"
		# {T:name}: another table of the lake fixture
		qs="$(sed -E "s#\{T:([a-z0-9_]+)\}#iceberg_scan('$DB/\1')#g" <<< "$qs")"
		qc="$(sed -E "s#\{T:([a-z0-9_]+)\}#iceberg_cluster('$DB/\1')#g" <<< "$qc")"
		# (a statement that runs here does so whatever the setting: only whether it has workers to run on matters)
		if [ "$where" = here ]; then
			configs=("3|" "1|")
		elif grep -qiE 'GROUP BY|DISTINCT|UNION|INTERSECT|EXCEPT' <<< "$q"; then
			configs=("${keyed[@]}")
		else
			configs=("${plain[@]}")
		fi
		for config in "${configs[@]}"; do
			local w="${config%%|*}" extra="${config#*|}"
			# the big table is there for its column types, which do not depend on the configuration
			[ "$p" = "$big/$t" ] && [ "$config" != "3|" ] && continue
			runs=$((runs + 1))
			row="$(sql "$(workers "$w") $extra $setup
CREATE MACRO r9(x) AS CASE WHEN x IS NULL OR x = 0 OR isinf(x) OR isnan(x) THEN x ELSE round(x, (8 - floor(log10(abs(x))))::INTEGER) END;
CREATE TEMP TABLE s AS $qs;
CREATE TEMP TABLE c AS $qc;
CREATE TEMP TABLE cuts AS SELECT CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'workers' ELSE 'here' END AS kinds FROM skein_last_cuts();
SELECT (SELECT count(*) FROM s), (SELECT count(*) FROM c),
  (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)),
  (SELECT kinds FROM cuts),
  (SELECT count(DISTINCT node_id) FROM skein_last_scans() WHERE error IS NULL), (SELECT count(*) FROM skein_last_scans() WHERE error IS NOT NULL);")"
			IFS=, read -r srows crows only_s only_c kinds ran skipped <<< "$row"
			if [ "$mode" = count ]; then
				only_s=0
				only_c=0
			fi
			local expected="$where" ran_expected="$w"
			[ "$expected" = workers ] || ran_expected=0
			check "agg $t workers=$w $extra$setup | $q: $row" "$crows,$only_s,$only_c,$kinds,$ran,$skipped" "$srows,0,0,$expected,$ran_expected,0"
		done
	done < "$HERE/agg_cases.txt"
	[ "$AGG_SHARD" = 0 ] || return 0
	check "agg: every case of the file ran" "$((n + skipped_cases))" "$(grep -c -v -e '^#' -e '^$' "$HERE/agg_cases.txt")"
	echo "agg: $n cases in $runs runs ($skipped_cases skipped: no big warehouse)"
	agg_shuffle_plans
	agg_shuffle_runs
}

explain() { # settings, statement: the whole output of EXPLAIN
	"$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -c "$1 EXPLAIN $2" 2>&1 < /dev/null | sed $'s/\x1b\[[0-9;]*m//g'
}

# A grouped aggregate the workers finish (skein_force_shuffle_aggregation), as the planner sees it
agg_shuffle_plans() {
	local on p="$DB/pos_part" out q
	on="$(workers 3) SET skein_force_shuffle_aggregation = true;"
	q="SELECT id % 7, count(*), sum(amount) FROM iceberg_cluster('$p') GROUP BY ALL"
	out="$(explain "$on" "$q")"
	# (the gather lists the stage the workers finish the groups in; the initiator has no group by of its own)
	check "agg shuffle plan: the workers merge and finalize, the initiator only gathers: $out" \
		"$(grep -c 'Distributed: cascades' <<< "$out"),$(grep -c 'Stage 1:' <<< "$out"),$(grep -c 'reads exchange 0 (HASH of ' <<< "$out"),$(grep -c 'SKEIN_EXCHANGE_SCAN' <<< "$out"),$(grep -c 'Group By' <<< "$out")" "1,1,1,1,0"
	check "agg shuffle plan: the exchanges" "$(sql "$on EXPLAIN $q; SELECT string_agg(regexp_extract(detail, '^scan-[0-9]+ (.*)$', 1), ' + ') FROM skein_last_cuts() WHERE kind = 'cascades-exchange';")" \
		"HASH by CAST((id % 7) AS TINYINT): stage 0 to stage 1 + GATHER: stage 1 to this node"
	out="$(explain "$on SET debug_verify_serializer = true; SET debug_verify_column_bindings = true;" "$q")"
	check "agg shuffle plan: with the plan verification settings" "$(grep -c -i 'error' <<< "$out"),$(grep -c 'Stage 1:' <<< "$out")" "0,1"
	local quoted=${q//"'"/"''"}
	out="$(sql "$on SELECT count(*) FROM skein_worker_plans('$quoted') WHERE cut = 'cascades final' AND plan LIKE '%SKEIN_EXCHANGE_SCAN%';")"
	check "agg shuffle plan: skein_worker_plans has the final stage" "$out" "1"
	echo "agg: the plan of a shuffled aggregate"
}

# A shuffled aggregate run by 3 workers (over two nodes: the nodes and a worker of this process, each finishing a
# bucket): held
# back by its buffers, failing, ended early, timed out
agg_shuffle_runs() {
	local on p="$DB/pos_part" big="$SKEIN_LAKE/warehouse_big/db/many_10k" row q
	on="$(workers 3) SET skein_force_shuffle_aggregation = true;"
	# What went through the exchange: every row a worker sent is read by one, and there are at least as many as
	# groups (a producer sends a row per group it saw). The reports name the cut and show the final stage.
	row="$(sql "$on
CREATE TEMP TABLE c AS SELECT id % 97 AS g, count(*) AS n FROM iceberg_cluster('$p') GROUP BY ALL;
CREATE TEMP TABLE scans AS FROM skein_last_scans();
CREATE TEMP TABLE report AS FROM skein_last_report();
SELECT (SELECT count(*) FROM c), (SELECT sum(exchange_rows_out) = sum(exchange_rows_in) FROM scans), (SELECT sum(exchange_rows_out) >= 97 FROM scans),
  (SELECT mode FROM report), (SELECT worker_plan LIKE 'Stage 0, SOURCE x3, writes exchange 0 (HASH of %) to stage 1:%Stage 1, FIXED x3, reads exchange 0 (HASH of %) from stage 0, writes exchange 1 (GATHER) to the initiator:%Skein Exchange Scan%' FROM report),
  (SELECT modes FROM skein_query_history() WHERE query LIKE 'CREATE TEMP TABLE c AS%');")"
	check "agg shuffle run: rows sent into the exchange and read from it, the reports" "$row" "97,true,true,cascades,true,cascades"
	# (the whole plan, a line of it per worker in Per Worker)
	explain_json() { "$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader -c "$on EXPLAIN (ANALYZE, FORMAT json) $1;" 2>&1 < /dev/null; }
	row="$(explain_json "SELECT id % 97 AS g, count(*) FROM iceberg_cluster('$p') GROUP BY ALL")"
	check "agg shuffle run: EXPLAIN ANALYZE says what each worker exchanged" "$(grep -oE 'shuffled stage 0 [0-9]+ out / 0 in, stage 1 0 out / [0-9]+ in' <<< "$row" | wc -l | tr -d ' ')" "3"
	# An aggregate without group keys: its states are merged in a stage of one task, and that is no reason the
	# statement was not distributed.
	row="$(sql "$on
CREATE TEMP TABLE c AS SELECT count(*), sum(id) FROM iceberg_cluster('$p');
SELECT (SELECT count(*) FROM skein_last_cuts() WHERE kind = 'no-cut'), (SELECT mode FROM skein_last_report()), (SELECT coalesce(reason, 'no reason') FROM skein_last_report()),
  (SELECT sum(exchange_rows_out) = sum(exchange_rows_in) FROM skein_last_scans());")"
	check "agg shuffle run: an aggregate without group keys" "$row" "0,cascades,no reason,true"
	row="$(explain_json "SELECT count(*), sum(id) FROM iceberg_cluster('$p')")"
	check "agg shuffle run: EXPLAIN ANALYZE of an aggregate without group keys" "$(grep -c 'Per Worker' <<< "$row")" "1"
	# A buffer of one byte: every chunk a producer offers waits until its consumers have taken the last one.
	q="SELECT id, count(*), sum(amount), min(name) FROM {T} GROUP BY id"
	row="$(compare_query "$on SET skein_exchange_buffer_bytes = 1;" "$q" pos_part)"
	IFS=, read -r srows crows only_s only_c rest <<< "$row"
	check "agg shuffle run: one byte of buffer, $srows groups: $row" "$crows,$only_s,$only_c" "$srows,0,0"
	if [ -d "$big" ]; then
		row="$(compare_query "$on SET skein_exchange_buffer_bytes = 1; SET threads = 8;" "SELECT id, count(*), sum(price), max(ts) FROM {T} GROUP BY id" ../../warehouse_big/db/many_10k)"
		IFS=, read -r srows crows only_s only_c rest <<< "$row"
		check "agg shuffle run: one byte of buffer, $srows groups of the big table: $row" "$crows,$only_s,$only_c,$([ "$srows" -ge 10000 ] && echo many)" "$srows,0,0,many"
	else
		echo "agg: the shuffled aggregate of the big table with one byte of buffer skipped: no big warehouse"
	fi
	# An error in the producing stage of one worker (id 501 is one row) fails the query, also on the workers that wait for it; the
	# session can run the next one.
	row="$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader 2>&1 <<< "$on
SELECT id % 7 AS g, sum(CASE WHEN id = 501 THEN error('boom') ELSE 1 END) FROM iceberg_cluster('$p') GROUP BY ALL;
SELECT count(*) FROM (SELECT id % 7 AS g, count(*) FROM iceberg_cluster('$p') GROUP BY ALL);" | grep -v '^$' | paste -sd'|' -)"
	check "agg shuffle run: an error of a producer: $row" "$([[ "$row" == *boom* ]] && echo boom),${row##*|}" "boom,7"
	# LIMIT ends the gather before the workers have finished: the exchange is cancelled, the next query runs. Also
	# with a window between the aggregate and the LIMIT.
	row="$(sql "$on SET threads = 8;
CREATE TEMP TABLE c AS SELECT * FROM (SELECT id % 97 AS g, count(*) AS n FROM iceberg_cluster('$p') GROUP BY ALL) LIMIT 1;
CREATE TEMP TABLE c_cuts AS SELECT count(*) FILTER (kind = 'cascades-stage') > 0 AS staged FROM skein_last_cuts();
CREATE TEMP TABLE d AS SELECT id % 97 AS g, count(*) AS n FROM iceberg_cluster('$p') GROUP BY ALL;
SELECT (SELECT count(*) FROM c), (SELECT count(*) FROM d), (SELECT staged FROM c_cuts), (SELECT count(*) FILTER (kind = 'cascades-stage') > 0 FROM skein_last_cuts());")"
	check "agg shuffle run: LIMIT 1 above it, then another" "$row" "1,97,true,true"
	row="$(sql "$on SET threads = 8;
CREATE TEMP TABLE c AS SELECT g, n, rn FROM (SELECT g, n, row_number() OVER () AS rn FROM (SELECT id % 97 AS g, count(*) AS n FROM iceberg_cluster('$p') GROUP BY ALL)) LIMIT 1;
CREATE TEMP TABLE c_cuts AS SELECT count(*) FILTER (kind = 'cascades-stage') > 0 AS staged FROM skein_last_cuts();
CREATE TEMP TABLE d AS SELECT id % 97 AS g, count(*) AS n FROM iceberg_cluster('$p') GROUP BY ALL;
SELECT (SELECT count(*) FROM c), (SELECT count(*) FROM d), (SELECT staged FROM c_cuts), (SELECT count(*) FILTER (kind = 'cascades-stage') > 0 FROM skein_last_cuts());")"
	check "agg shuffle run: LIMIT 1 above a window above it, then another" "$row" "1,97,true,true"
	# skein_query_timeout_ms cancels both stages of every worker
	row="$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader 2>&1 <<< "$on SET skein_worker_threads = 1; SET skein_query_timeout_ms = 1;
SELECT id % 7 AS g, count(*) FROM iceberg_cluster('$p') WHERE md5(repeat(id::VARCHAR, 60000)) <> '' GROUP BY ALL;
SET skein_query_timeout_ms = 0;
SELECT count(*) FROM (SELECT id % 7 AS g, count(*) FROM iceberg_cluster('$p') GROUP BY ALL);" | grep -v '^$' | paste -sd'|' -)"
	check "agg shuffle run: a statement over skein_query_timeout_ms, then another: $row" "$([[ "$row" == *"ran longer than skein_query_timeout_ms (1 ms)"* ]] && echo timeout),${row##*|}" "timeout,7"
	echo "agg: shuffled aggregates with one byte of buffer, an error, LIMIT, a timeout"
}

# The Parquet and CSV files of file_cases.txt
files_fixture() {
	local p="$1" k
	rm -rf "$p"
	mkdir -p "$p/flat" "$p/mixed" "$p/nested" "$p/dim" "$p/blobs" "$p/big" "$p/csv/flat" "$p/csv/dirty"
	local sql_text="COPY (SELECT i AS id, 'n' || i AS name, (i * 1.5)::DOUBLE AS amount, (i % 1000)::DECIMAL(18,3) AS price, TIMESTAMPTZ '2024-01-01 00:00:00+00' + to_minutes(i) AS ts, CASE WHEN i % 11 = 0 THEN NULL ELSE i % 13 END AS maybe, DATE '2024-01-01' + (i % 5)::INTEGER AS dt, (i % 7)::INTEGER AS region FROM range(50000) t(i)) TO '$p/hive' (FORMAT parquet, PARTITION_BY (dt, region));"
	for k in 0 1 2 3 4 5 6 7; do
		sql_text="$sql_text COPY (SELECT i AS id, i % 10 AS k, 'v' || (i % 100) AS v FROM range($((k * 5000)), $(((k + 1) * 5000))) t(i)) TO '$p/flat/part-$k.parquet' (FORMAT parquet);"
	done
	for k in 0 1 2 3; do
		sql_text="$sql_text COPY (SELECT {'a': i, 'b': 'b' || i} AS s, [i, i + 1] AS l, MAP {'k': i} AS m FROM range($((k * 100)), $(((k + 1) * 100))) t(i)) TO '$p/nested/part-$k.parquet' (FORMAT parquet);"
	done
	# the first file decides what the columns are read as: v is a DOUBLE, although the second file stores integers
	sql_text="$sql_text COPY (SELECT i AS id, (i + 0.4)::DOUBLE AS v, 's' || i AS s FROM range(0, 100) t(i)) TO '$p/mixed/f1.parquet' (FORMAT parquet);
COPY (SELECT 's' || i AS s, i::INTEGER AS id, i::INTEGER AS v FROM range(100, 200) t(i)) TO '$p/mixed/f2.parquet' (FORMAT parquet);
COPY (SELECT i AS id, (i + 0.4)::DOUBLE AS v, 's' || i AS s, i::INTEGER AS extra FROM range(200, 300) t(i)) TO '$p/mixed/f3.parquet' (FORMAT parquet);
COPY (SELECT i::INTEGER AS region, 'region ' || i AS region_name FROM range(0, 4) t(i)) TO '$p/dim/a.parquet' (FORMAT parquet);
COPY (SELECT i::INTEGER AS region, 'region ' || i AS region_name FROM range(4, 7) t(i)) TO '$p/dim/b.parquet' (FORMAT parquet);
COPY (SELECT i AS id, ('blob ' || i)::BLOB AS b FROM range(0, 50) t(i)) TO '$p/blobs/a.parquet' (FORMAT parquet);
COPY (SELECT i AS id, ('blob ' || i)::BLOB AS b FROM range(50, 100) t(i)) TO '$p/blobs/b.parquet' (FORMAT parquet);"
	# files of 15 row groups, to hand out in pieces
	for k in 0 1 2; do
		sql_text="$sql_text COPY (SELECT i AS id, i % 10 AS k, repeat('x', 40) || i AS v FROM range($((k * 60000)), $(((k + 1) * 60000))) t(i)) TO '$p/big/part-$k.parquet' (FORMAT parquet, ROW_GROUP_SIZE 4096);"
	done
	# CSV: the same rows as hive/; three files that each have a dialect of their own; values that do not convert
	sql_text="$sql_text COPY (SELECT i AS id, 'n' || i AS name, (i * 1.5)::DOUBLE AS amount, DATE '2024-01-01' + (i % 5)::INTEGER AS dt, (i % 7)::INTEGER AS region FROM range(50000) t(i)) TO '$p/csv/hive' (FORMAT csv, PARTITION_BY (dt, region));
COPY (SELECT i AS id, i % 10 AS k, 'v' || (i % 100) AS v FROM range(0, 5000) t(i)) TO '$p/csv/flat/a.csv';
COPY (SELECT i AS id, i % 10 AS k, 'v' || (i % 100) AS v FROM range(5000, 10000) t(i)) TO '$p/csv/flat/b.csv' (DELIMITER ';');
COPY (SELECT i AS id, i % 10 AS k, 'v' || (i % 100) AS v FROM range(10000, 15000) t(i)) TO '$p/csv/flat/c.csv' (QUOTE '''', FORCE_QUOTE (v));
COPY (SELECT i AS id, CASE WHEN i % 100 = 99 THEN 'bad' ELSE i::VARCHAR END AS v FROM range(0, 3000) t(i)) TO '$p/csv/dirty/a.csv';
COPY (SELECT i AS id, CASE WHEN i % 100 = 99 THEN 'bad' ELSE i::VARCHAR END AS v FROM range(3000, 6000) t(i)) TO '$p/csv/dirty/b.csv';"
	"$DUCKDB" -no-agent -c "$sql_text" > /dev/null || { echo "cannot write the Parquet fixture to $p" >&2; exit 2; }
}

# COPY ... TO a directory is written by the workers. Each check reads back what was written, on this node, and
# compares it with the rows the statement selects. With nodes (SKEIN_NODES) the target, a path of this machine, is
# written by this node: the checks then expect the same files' contents and a no-copy note.
run_copy() {
	local p="$WORK/files_fixture" o="$WORK/copy_out"
	[ -d "$p/big" ] || files_fixture "$p"
	rm -rf "$o"
	mkdir -p "$o"
	local hive="read_parquet('$p/hive/*/*/*.parquet')" dim="read_parquet('$p/dim/*.parquet')" on="SET skein_distribute_files = true;"
	local cols="id, name, amount, price, ts, maybe, dt, region" local_off="SET skein_distribute_files = false;"
	# what the notes of a statement the workers write must be, and what they are when this node writes
	local copy="file-scan+copy" tag="local-"
	if [ -n "$NODES" ]; then
		copy="file-scan+no-copy"
		tag=""
	fi
	# rows only in the source, rows only in the files, the notes. The workers that read splits, and so wrote
	# files, go to $o/writers: which of them get splits is up to the scheduler.
	written() { # settings, query, options, how to read the files back
		sql "$1 $on COPY ($2) TO '$o/t' ($3);
CREATE TEMP TABLE cuts AS SELECT coalesce(string_agg(kind, '+'), '') AS kinds FROM skein_last_cuts() WHERE kind NOT LIKE 'cascades-%' AND kind NOT IN ('order-dependent', 'broadcast', 'broadcast-exchange', 'stage-start-after');
CREATE TEMP TABLE writers AS SELECT coalesce(string_agg(DISTINCT node_id, ' ' ORDER BY node_id), '') AS names FROM skein_last_scans() WHERE splits > 0;
$local_off
COPY writers TO '$o/writers' (FORMAT csv, HEADER false);
CREATE TEMP TABLE src AS $2;
CREATE TEMP TABLE out AS $4;
SELECT (SELECT count(*) FROM (FROM src EXCEPT ALL FROM out)), (SELECT count(*) FROM (FROM out EXCEPT ALL FROM src)), (SELECT count(*) FROM out), (SELECT kinds FROM cuts);"
	}
	local w q back
	for w in 1 3; do
		rm -rf "$o/t"
		q="SELECT $cols FROM $hive WHERE id % 2 = 0"
		back="SELECT $cols FROM read_parquet('$o/t/*/*.parquet', hive_partitioning = true)"
		check "copy workers=$w: PARTITION_BY" "$(written "$(workers $w)" "$q" "FORMAT parquet, PARTITION_BY (region)" "$back")" "0,0,25000,$copy"
		[ -z "$tag" ] || check "copy workers=$w: every worker that wrote names its files" "$(find "$o/t" -name "data_${tag}*_0.parquet" | sed 's/.*data_\(.*\)_[0-9a-f]\{16\}_0.parquet/\1/' | sort -u | paste -sd' ' -)" "$(cat "$o/writers")"
		rm -rf "$o/t"
		check "copy workers=$w: two partition columns, CSV" "$(written "$(workers $w)" "$q" "FORMAT csv, PARTITION_BY (dt, region)" "SELECT $cols FROM read_csv('$o/t/*/*/*.csv', hive_partitioning = true)")" "0,0,25000,$copy"
		rm -rf "$o/t"
		q="SELECT id, name FROM $hive WHERE region = 3"
		check "copy workers=$w: PER_THREAD_OUTPUT" "$(written "$(workers $w)" "$q" "FORMAT parquet, PER_THREAD_OUTPUT" "SELECT id, name FROM read_parquet('$o/t/*.parquet')")" "0,0,7143,$copy"
		rm -rf "$o/t"
		check "copy workers=$w: FILE_SIZE_BYTES" "$(written "$(workers $w)" "SELECT $cols FROM $hive" "FORMAT parquet, FILE_SIZE_BYTES '100KB'" "SELECT $cols FROM read_parquet('$o/t/*.parquet')")" "0,0,50000,$copy"
		rm -rf "$o/t"
		check "copy workers=$w: FILENAME_PATTERN with a counter" "$(written "$(workers $w)" "$q" "FORMAT parquet, PER_THREAD_OUTPUT, FILENAME_PATTERN 'part_{i}_x'" "SELECT id, name FROM read_parquet('$o/t/part_${tag}*_x.parquet')")" "0,0,7143,$copy"
		rm -rf "$o/t"
		check "copy workers=$w: FILENAME_PATTERN with a UUID" "$(written "$(workers $w)" "$q" "FORMAT parquet, PER_THREAD_OUTPUT, FILENAME_PATTERN 'u_{uuid}'" "SELECT id, name FROM read_parquet('$o/t/u_${tag:+????????????????_}????????-*.parquet')")" "0,0,7143,$copy"
		# what the statement returns
		rm -rf "$o/t"
		check "copy workers=$w: RETURN_FILES returns the rows and the files" "$(sql "$(workers $w) $on COPY ($q) TO '$o/t' (FORMAT parquet, PER_THREAD_OUTPUT, RETURN_FILES);" | sed 's/^\([0-9]*\),.*/\1/'),$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader -c "$(workers $w) $on COPY ($q) TO '$o/t' (FORMAT parquet, PER_THREAD_OUTPUT, OVERWRITE, RETURN_FILES);" 2>&1 | grep -o "$o/t/[^,\"]*parquet" | sort -u | wc -l | tr -d ' ')" "7143,$(find "$o/t" -name '*.parquet' | wc -l | tr -d ' ')"
		rm -rf "$o/t"
		check "copy workers=$w: RETURN_STATS returns a row per file" "$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader -c "$(workers $w) $on COPY ($q) TO '$o/t' (FORMAT parquet, PER_THREAD_OUTPUT, RETURN_STATS);" 2>&1 | grep -c "^$o/t/")" "$(find "$o/t" -name '*.parquet' | wc -l | tr -d ' ')"
		# the target: checked and cleared once, before the workers write
		rm -rf "$o/t"
		q="SELECT $cols FROM $hive WHERE id < 1000"
		back="SELECT count(*) FROM read_parquet('$o/t/*/*.parquet')"
		sql "$(workers $w) $on COPY ($q) TO '$o/t' (FORMAT parquet, PARTITION_BY (region));" > /dev/null
		check "copy workers=$w: a directory with files is refused, and left as it is" "$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -c "$(workers $w) $on COPY ($q) TO '$o/t' (FORMAT parquet, PARTITION_BY (region));" 2>&1 | grep -c 'is not empty! Enable OVERWRITE'),$(sql "$local_off $back")" "1,1000"
		check "copy workers=$w: APPEND adds files" "$(sql "$(workers $w) $on COPY ($q) TO '$o/t' (FORMAT parquet, PARTITION_BY (region), APPEND); $local_off $back")" "2000"
		check "copy workers=$w: OVERWRITE removes what was there" "$(sql "$(workers $w) $on COPY (SELECT $cols FROM $hive WHERE id < 10) TO '$o/t' (FORMAT parquet, PARTITION_BY (region), OVERWRITE); $local_off $back")" "10"
		echo "not a table" > "$o/t/note.txt"
		check "copy workers=$w: OVERWRITE_OR_IGNORE leaves what was there" "$(sql "$(workers $w) $on COPY (SELECT $cols FROM $hive WHERE id >= 49990) TO '$o/t' (FORMAT parquet, PARTITION_BY (region), OVERWRITE_OR_IGNORE, FILENAME_PATTERN 'more_{i}'); $local_off $back"),$(cat "$o/t/note.txt")" "20,not a table"
		echo "a file" > "$o/f"
		check "copy workers=$w: a file where the directory goes is refused" "$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -c "$(workers $w) $on COPY ($q) TO '$o/f' (FORMAT parquet, PARTITION_BY (region));" 2>&1 | grep -c 'it exists and is a file, not a directory'),$(cat "$o/f")" "1,a file"
		rm -f "$o/f"
		# a statement that fails leaves what DuckDB's COPY leaves under a path of this machine: nothing it wrote
		local bad="SELECT id, region, (name || CASE WHEN id = 49999 THEN 'x' ELSE '' END)[2:]::INTEGER AS v FROM $hive"
		rm -rf "$o/t"
		check "copy workers=$w: a failed statement removes the directory it created" "$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -c "$(workers $w) $on COPY ($bad) TO '$o/t' (FORMAT parquet, PARTITION_BY (region));" 2>&1 | grep -c "Could not convert string '49999x'"),$([ -e "$o/t" ] && echo left || echo gone)" "1,gone"
		mkdir -p "$o/t/region=0"
		echo "old" > "$o/t/region=0/old.txt"
		check "copy workers=$w: a failed statement leaves what was there, and nothing else" "$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -c "$(workers $w) $on COPY ($bad) TO '$o/t' (FORMAT parquet, PARTITION_BY (region), OVERWRITE_OR_IGNORE);" 2>&1 | grep -c "Could not convert string '49999x'"),$(cd "$o/t" && find . | sort | paste -sd' ' -)" "1,. ./region=0 ./region=0/old.txt"
	done
	# the same when the other workers had finished and returned by the time one fails: the row that fails takes
	# its worker a while to get to, and what the others wrote is removed by this node
	local slow="list_sum(list_transform(range(40000000 + id % 2), lambda x: x % 7))"
	rm -rf "$o/t"
	mkdir -p "$o/t/region=0"
	echo "old" > "$o/t/region=0/old.txt"
	check "copy: a failed statement removes the files of the workers that had finished" "$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader <<< "$(workers 3) $on COPY (SELECT id, region, CASE WHEN id = 49999 THEN (($slow + $slow)::VARCHAR || 'x')::INTEGER ELSE 0 END AS v FROM $hive) TO '$o/t' (FORMAT parquet, PARTITION_BY (region), OVERWRITE_OR_IGNORE);
SELECT count(*) FILTER (rows = 1) FROM skein_last_scans();" 2>&1 | grep -v '^$' | grep -v 'Could not convert' | tail -1),$(cd "$o/t" && find . | sort | paste -sd' ' -)" "$([ -z "$NODES" ] && echo 2 || echo 0),. ./region=0 ./region=0/old.txt"
	if [ -z "$NODES" ]; then
		# The files of a statement carry its tag, one per statement: a statement that fails removes its own files and
		# keeps those of the statements before it, also in a directory they share
		rm -rf "$o/t"
		q="SELECT id, region FROM $hive WHERE id % 2 = 0"
		sql "$(workers 3) $on COPY ($q) TO '$o/t' (FORMAT parquet, PARTITION_BY (region)); COPY ($q) TO '$o/t' (FORMAT parquet, PARTITION_BY (region), APPEND);" > /dev/null
		check "copy: the files of a statement carry its tag" "$(find "$o/t" -name '*.parquet' | sed 's/.*[_/]\([0-9a-f]\{16\}\)_[^/]*$/\1/' | sort -u | wc -l | tr -d ' ')" "2"
		find "$o/t" -type f | sort > "$o/before"
		check "copy: a failed statement keeps the files of the statements before it" "$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader <<< "$(workers 3) $on COPY (SELECT id, region, CASE WHEN id = 49999 THEN (($slow + $slow)::VARCHAR || 'x')::INTEGER ELSE 0 END AS v FROM $hive) TO '$o/t' (FORMAT parquet, PARTITION_BY (region), APPEND);
SELECT count(*) FILTER (rows = 1) FROM skein_last_scans();" 2>&1 | grep -v '^$' | grep -v 'Could not convert' | tail -1),$(find "$o/t" -type f | sort | diff - "$o/before" > /dev/null && echo same || echo changed)" "2,same"
		# skein_copy_success_file: the statement that succeeded says so, last; one that fails does not, and takes
		# away what an earlier one said
		rm -rf "$o/t"
		check "copy: no _SUCCESS file unless asked for" "$(sql "$(workers 3) $on COPY ($q) TO '$o/t' (FORMAT parquet, PARTITION_BY (region));" > /dev/null; [ -e "$o/t/_SUCCESS" ] && echo written || echo none)" "none"
		sql "$(workers 3) $on SET skein_copy_success_file = true; COPY ($q) TO '$o/t' (FORMAT parquet, PARTITION_BY (region), OVERWRITE);" > /dev/null
		check "copy: _SUCCESS names the statement whose files are there" "$(find "$o/t" -name '*.parquet' | grep -c "_$(cat "$o/t/_SUCCESS" 2> /dev/null)_"),$(find "$o/t" -name '*.parquet' | grep -vc "_$(cat "$o/t/_SUCCESS" 2> /dev/null)_")" "$(find "$o/t" -name '*.parquet' | wc -l | tr -d ' '),0"
		check "copy: a failed statement leaves no _SUCCESS" "$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -c "$(workers 3) $on SET skein_copy_success_file = true; COPY ($bad) TO '$o/t' (FORMAT parquet, PARTITION_BY (region), APPEND);" 2>&1 | grep -c "Could not convert string '49999x'"),$([ -e "$o/t/_SUCCESS" ] && echo left || echo gone),$(find "$o/t" -name '*.parquet' | wc -l | tr -d ' ' | sed 's/^[1-9][0-9]*$/kept/')" "1,gone,kept"
	fi
	# the other scans, an aggregate, and a statement this node writes
	rm -rf "$o/t"
	check "copy: an Iceberg table" "$(sql "$(workers 3) COPY (SELECT id, region, amount FROM iceberg_cluster('$DB/pos_part')) TO '$o/t' (FORMAT parquet, PARTITION_BY (region));
CREATE TEMP TABLE cuts AS SELECT string_agg(kind, '+') AS kinds FROM skein_last_cuts() WHERE kind NOT LIKE 'cascades-%' AND kind NOT IN ('order-dependent', 'broadcast', 'broadcast-exchange', 'stage-start-after');
CREATE TEMP TABLE src AS SELECT id, region, amount FROM iceberg_scan('$DB/pos_part');
CREATE TEMP TABLE out AS SELECT id, region, amount FROM read_parquet('$o/t/*/*.parquet', hive_partitioning = true);
SELECT (SELECT count(*) FROM (FROM src EXCEPT ALL FROM out)), (SELECT count(*) FROM (FROM out EXCEPT ALL FROM src)), (SELECT count(*) > 0 FROM out), (SELECT kinds FROM cuts);")" "0,0,true,${copy#file-scan+}"
	rm -rf "$o/t"
	check "copy: a join the workers run" "$(written "$(workers 3)" "SELECT h.id, d.region_name FROM $hive h JOIN $dim d ON h.region = d.region WHERE h.id % 5 = 0" "FORMAT parquet, PARTITION_BY (region_name)" "SELECT id, region_name FROM read_parquet('$o/t/*/*.parquet', hive_partitioning = true)")" "0,0,10000,$([ -z "$NODES" ] && echo 'file-scan+file-scan+copy' || echo 'file-scan+file-scan+no-copy')"
	rm -rf "$o/t"
	check "copy: skein_fallback = local, the workers still write" "$(written "$(workers 3) SET skein_fallback = 'local';" "SELECT id, name FROM $hive WHERE region = 3" "FORMAT parquet, PER_THREAD_OUTPUT" "SELECT id, name FROM read_parquet('$o/t/*.parquet')")" "0,0,7143,$copy"
	check "copy: the workers' COPY in EXPLAIN" "$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -c "$(workers 3) $on EXPLAIN COPY (SELECT id FROM $hive) TO '$o/e' (FORMAT parquet, PER_THREAD_OUTPUT);" 2>&1 | grep -c "COPY_TO_FILE")" "$([ -z "$NODES" ] && echo 1 || echo 0)"
	check "copy: EXPLAIN writes nothing" "$([ -e "$o/e" ] && echo written || echo nothing)" "nothing"
	rm -rf "$o/t.parquet"
	check "copy: one file is written by this node" "$(sql "$(workers 3) $on COPY (SELECT id, name FROM $hive WHERE region = 3) TO '$o/t.parquet' (FORMAT parquet);
CREATE TEMP TABLE cuts AS SELECT string_agg(kind, '+') AS kinds FROM skein_last_cuts() WHERE kind NOT LIKE 'cascades-%' AND kind NOT IN ('order-dependent', 'broadcast', 'broadcast-exchange', 'stage-start-after');
$local_off SELECT (SELECT count(*) FROM read_parquet('$o/t.parquet')), (SELECT kinds FROM cuts);")" "7143,file-scan"
	rm -rf "$o/t"
	check "copy: the rows of an aggregate are written by the workers that finish its groups" "$(sql "$(workers 3) $on COPY (SELECT region, count(*) AS n FROM $hive GROUP BY region) TO '$o/t' (FORMAT parquet, PARTITION_BY (region));
CREATE TEMP TABLE cuts AS SELECT string_agg(kind, '+') AS kinds FROM skein_last_cuts() WHERE kind NOT LIKE 'cascades-%' AND kind NOT IN ('order-dependent', 'broadcast', 'broadcast-exchange', 'stage-start-after');
$local_off SELECT (SELECT sum(n) FROM read_parquet('$o/t/*/*.parquet')), (SELECT kinds FROM cuts);")" "50000,$copy"
	rm -rf "$o"
	echo "copy: workers {1,3} x the options of COPY, then other scans and a statement this node writes"
}

run_files() {
	local p="$WORK/files_fixture" n=0
	files_fixture "$p"
	while IFS='|' read -r where mode setup q; do
		case "$where" in '#'* | '') continue ;; esac
		n=$((n + 1))
		for token in "H|read_parquet('$p/hive/*/*/*.parquet')" "F|read_parquet('$p/flat/*.parquet')" "M|read_parquet('$p/mixed/*.parquet')" "N|read_parquet('$p/nested/*.parquet')" "D|read_parquet('$p/dim/*.parquet')" "CH|read_csv('$p/csv/hive/*/*/*.csv')" "CF|read_csv('$p/csv/flat/*.csv')" "P|$p"; do
			q="${q//\{${token%%|*}\}/${token#*|}}"
			setup="${setup//\{${token%%|*}\}/${token#*|}}"
		done
		for config in "3|" "1|" "3|SET threads = 1;" "3|SET debug_verify_serializer = true; SET debug_verify_column_bindings = true;"; do
			local w="${config%%|*}" extra="${config#*|}"
			# (the session starts with skein_distribute_files off: the first run is this node's)
			row="$(sql "$(workers "$w") $extra
CREATE MACRO r9(x) AS CASE WHEN x IS NULL OR x = 0 OR isinf(x) OR isnan(x) THEN x ELSE round(x, (8 - floor(log10(abs(x))))::INTEGER) END;
$setup
CREATE TEMP TABLE s AS $q;
SET skein_distribute_files = true;
CREATE TEMP TABLE c AS $q;
CREATE TEMP TABLE cuts AS SELECT CASE WHEN count(*) FILTER (kind = 'no-file-scan') > 0 THEN 'no-file-scan' WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'workers' WHEN count(*) = 0 THEN 'local' ELSE 'here' END AS kinds FROM skein_last_cuts();
SELECT (SELECT count(*) FROM s), (SELECT count(*) FROM c),
  (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)),
  (SELECT kinds FROM cuts),
  (SELECT count(DISTINCT node_id) FROM skein_last_scans() WHERE error IS NULL), (SELECT count(*) FROM skein_last_scans() WHERE error IS NOT NULL);")"
			IFS=, read -r srows crows only_s only_c kinds ran skipped <<< "$row"
			if [ "$mode" = count ]; then
				only_s=0
				only_c=0
			fi
			if [ "$where" = workers ]; then
				check "files workers=$w $extra$setup | $q: $row" "$crows,$only_s,$only_c,$kinds,$ran,$skipped" "$srows,0,0,workers,$w,0"
			else
				check "files workers=$w $extra$setup | $q: $row" "$crows,$only_s,$only_c,$kinds,$ran" "$srows,0,0,$where,0"
			fi
		done
	done < "$HERE/file_cases.txt"
	local hive="read_parquet('$p/hive/*/*/*.parquet')" on="SET skein_distribute_files = true;"
	# the files DuckDB prunes with the partition columns are not handed out: 7 of the 35 are of this day
	check "files: partition pruning decides the splits" "$(sql "$(workers 3) $on CREATE TEMP TABLE c AS SELECT region, count(*) AS n FROM $hive WHERE dt = DATE '2024-01-02' GROUP BY region; SELECT sum(splits), (SELECT sum(n) FROM c) FROM skein_last_scans();")" "7,10000"
	check "files: every file is one split" "$(sql "$(workers 3) $on CREATE TEMP TABLE c AS SELECT region, count(*) FROM $hive GROUP BY region; SELECT (SELECT sum(splits) FROM skein_last_scans()), (SELECT split_bytes > 0 FROM skein_last_report());")" "35,true"
	check "files: the workers' scan in EXPLAIN" "$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -c "$(workers 3) $on EXPLAIN SELECT region, count(*) FROM $hive GROUP BY region;" 2>&1 | grep -c "SKEIN_FILE_SCAN")" "1"
	check "files: a prepared statement" "$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader -c "$(workers 3) $on PREPARE q AS SELECT count(*) FROM $hive WHERE id < ?; EXECUTE q(100); EXECUTE q(1000); SELECT count(DISTINCT node_id) FROM skein_last_scans();" 2>&1 | paste -sd, -)" "100,1000,3"
	check "files: nothing is noted without the setting" "$(sql "$(workers 3) CREATE TEMP TABLE c AS SELECT region, count(*) FROM $hive GROUP BY region; SELECT (SELECT count(*) FROM skein_last_scans()), (SELECT count(*) FROM skein_last_cuts());")" "0,0"
	check "files: skein_require_distributed fails a scan that stays here, with the reason" "$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -c "$(workers 3) $on SET skein_require_distributed = true; SELECT count(*) FROM read_parquet('$p/mixed/*.parquet', union_by_name = true);" 2>&1 | grep -c "would be read on this node: read_parquet('$p/mixed/\*.parquet'): the schema is combined from all files")" "1"
	check "files: a scan that stays here is a warning" "$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -c "$(workers 3) $on SELECT count(*) FROM read_parquet('$p/mixed/*.parquet', union_by_name = true);" 2>&1 | grep -c "is read on this node: read_parquet('$p/mixed/\*.parquet'): the schema is combined from all files")" "1"
	check "files: a scan of one file is neither distributed nor a warning" "$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -c "$(workers 3) $on SET skein_require_distributed = true; SELECT count(*) FROM read_parquet('$p/flat/part-0.parquet') WHERE k = 1;" 2>&1 | grep -c -e "WARNING" -e "Error")" "0"
	# a join that runs here gives the scan a filter while the statement runs: of the 35 files, 10 are of these regions
	check "files: a runtime filter on a partition column decides the splits" "$(sql "$(workers 3) $on CREATE TEMP TABLE keys AS SELECT 3 AS region UNION ALL SELECT 5; CREATE TEMP TABLE c AS SELECT h.id FROM $hive h JOIN keys k ON h.region = k.region; SELECT (SELECT sum(splits) FROM skein_last_scans()), (SELECT min(runtime_filters) FROM skein_last_scans()), (SELECT count(*) FROM c);")" "10,1,14286"
	# large files go out in pieces, each a share of the row groups; every row is read once
	local big="read_parquet('$p/big/*.parquet')" bigq="SELECT k, count(*) AS n, sum(id) AS s, min(v) AS m FROM read_parquet('$p/big/*.parquet') GROUP BY k"
	for limit in 100000 300000 7; do
		check "files: large files in pieces (skein_split_max_bytes = $limit)" "$(sql "$(workers 3) CREATE TEMP TABLE s AS $bigq; $on SET skein_split_max_bytes = $limit; CREATE TEMP TABLE c AS $bigq; SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)), (SELECT sum(splits) > 3 FROM skein_last_scans()), (SELECT sum(n) FROM c);")" "0,0,true,180000"
	done
	check "files: a file in pieces, filtered and projected" "$(sql "$(workers 3) $on SET skein_split_max_bytes = 100000; CREATE TEMP TABLE c AS SELECT id FROM $big WHERE id BETWEEN 59990 AND 60009 AND k < 5; SELECT (SELECT sum(splits) > 3 FROM skein_last_scans()), (SELECT count(*) FROM c), (SELECT sum(id) FROM c);")" "true,10,599970"
	check "files: a file in pieces, no column read" "$(sql "$(workers 3) $on SET skein_split_max_bytes = 100000; CREATE TEMP TABLE c AS SELECT count(*) AS n FROM $big; SELECT (SELECT sum(splits) > 3 FROM skein_last_scans()), (SELECT n FROM c);")" "true,180000"
	check "files: a whole file is one split without the limit" "$(sql "$(workers 3) $on SET skein_split_max_bytes = 0; CREATE TEMP TABLE c AS $bigq; SELECT sum(splits) FROM skein_last_scans();")" "3"
	# CSV
	local csv="read_csv('$p/csv/hive/*/*/*.csv')"
	check "files: CSV, partition pruning decides the splits" "$(sql "$(workers 3) $on CREATE TEMP TABLE c AS SELECT region, count(*) AS n FROM $csv WHERE dt = DATE '2024-01-02' GROUP BY region; SELECT sum(splits), (SELECT sum(n) FROM c) FROM skein_last_scans();")" "7,10000"
	check "files: CSV, the workers' scan in EXPLAIN" "$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -c "$(workers 3) $on EXPLAIN SELECT region, count(*) FROM $csv GROUP BY region;" 2>&1 | grep -c "SKEIN_FILE_SCAN")" "1"
	check "files: CSV, a scan that stays here is a warning" "$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -c "$(workers 3) $on SELECT count(*) FROM read_csv('$p/csv/flat/*.csv', store_rejects = true);" 2>&1 | grep -c "is read on this node: read_csv('$p/csv/flat/\*.csv'): the rows that cannot be read are stored")" "1"
	# an Iceberg table and files in one statement
	check "files: joined with an Iceberg table" "$(sql "$(workers 3) CREATE TEMP TABLE s AS SELECT d.region_name, count(*) AS n FROM iceberg_scan('$DB/pos_part') t JOIN read_parquet('$p/dim/*.parquet') d ON t.region = d.region GROUP BY ALL; $on CREATE TEMP TABLE c AS SELECT d.region_name, count(*) AS n FROM iceberg_scan('$DB/pos_part') t JOIN read_parquet('$p/dim/*.parquet') d ON t.region = d.region GROUP BY ALL; SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)), (SELECT string_agg(kind, '+') FILTER (kind = 'file-scan') || '+' || count(*) FILTER (kind = 'cascades-stage' AND detail LIKE '%shares the splits of%') FROM skein_last_cuts());" | tr -d '"')" "0,0,file-scan+file-scan+2"
	check "files: every case of the file ran" "$n" "$(grep -c -v -e '^#' -e '^$' "$HERE/file_cases.txt")"
	echo "files: $n cases x 4 configurations"
}

run_joins() {
	local n=0 skipped_cases=0 big="$SKEIN_LAKE/warehouse_big/db"
	while IFS='|' read -r t expect setup q; do
		case "$t" in '#'* | '') continue ;; esac
		local p="$DB/$t"
		if [ ! -d "$p" ]; then
			p="$big/$t"
			[ -d "$p" ] || { skipped_cases=$((skipped_cases + 1)); continue; }
		fi
		n=$((n + 1))
		local scan="iceberg_scan('$p')" cluster="iceberg_cluster('$p')"
		setup="${setup//\{S\}/$scan}"
		for extra in "" "SET threads = 1;" "SET debug_verify_serializer = true; SET debug_verify_column_bindings = true;"; do
			# the distributed query first: the single-node one would fill the file cache in-process workers share
			row="$(sql "$(workers 3) $extra $setup
CREATE TEMP TABLE c AS ${q//\{T\}/$cluster};
CREATE TEMP TABLE scans AS FROM skein_last_scans();
CREATE TEMP TABLE cuts AS FROM skein_last_cuts();
CREATE TEMP TABLE s AS ${q//\{T\}/$scan};
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)),
  (SELECT count(DISTINCT node_id) FROM scans WHERE error IS NULL), (SELECT count(*) FROM scans WHERE error IS NOT NULL),
  (SELECT max(runtime_filters) > 0 FROM scans),
  (SELECT sum(splits) FROM scans) < (SELECT count(*) FROM iceberg_scan_plan('$p')),
  (SELECT sum(splits) FROM scans) = (SELECT count(*) FROM iceberg_scan_plan('$p')),
  (SELECT sum(rows) FROM scans) < (SELECT count(*) FROM $scan),
  (SELECT count(*) FROM cuts WHERE kind = 'cascades-exchange' AND detail LIKE '% HASH by %') > 0 AND (SELECT sum(exchange_rows_out) > 0 AND sum(exchange_rows_out) = sum(exchange_rows_in) FROM scans WHERE error IS NULL);")"
			IFS=, read -r only_s only_c ran skipped shipped fewer_splits all_splits fewer_rows shuffled <<< "$row"
			local got want kind="$expect"
			# (how a join is cut does not depend on the verification of the plan)
			case "$extra" in *debug_verify*) [ "$kind" = shuffled ] || kind=correct ;; esac
			case "$kind" in
			shuffled) got="$shuffled" want="true" ;;
			pruned) got="$shipped,$fewer_splits,$fewer_rows" want="true,true,true" ;;
			filtered) got="$shipped,$fewer_rows" want="true,true" ;;
			shipped) got="$shipped" want="true" ;;
			none) got="$shipped,$all_splits" want="false,true" ;;
			correct) got="" want="" ;;
			*) got="unknown expectation $expect" want="" ;;
			esac
			check "join $t ($expect) $extra$setup | $q: $row" "$only_s,$only_c,$ran,$skipped,$got" "0,0,3,0,$want"
		done
	done < "$HERE/join_cases.txt"
	check "joins: every case of the file ran" "$((n + skipped_cases))" "$(grep -c -v -e '^#' -e '^$' "$HERE/join_cases.txt")"
	echo "joins: $n cases x 3 configurations ($skipped_cases skipped: no big warehouse)"
}

# Buckets: tables whose files are in the same buckets of a column are joined and grouped by it where they are read
run_buckets() {
	local n=0 views="" scans="" name table
	for name in o:bkt_orders i:bkt_items i4:bkt_items4 ip:bkt_items_plain oreg:bkt_orders_region oevo:bkt_orders_evo c1:bkt_codes c2:bkt_codes2; do
		table="${name#*:}" name="${name%%:*}"
		[ -d "$DB/$table" ] || { echo "buckets: no table $table in the lake fixture; generate it with test/harness/lake/gen_lake.sh buckets" >&2; check "buckets: the fixture has $table" missing present; return; }
		views+="CREATE VIEW $name AS FROM iceberg_cluster('$DB/$table'); "
		scans+="CREATE VIEW single.$name AS FROM iceberg_scan('$DB/$table'); "
	done
	# (and a byte of a join's build costs what it did when the cases were written: at the default the two workers
	# of one run each read the whole of the other table)
	local free="SET skein_cascades_cost_config = '{\"exchange_fixed_overhead\":0, \"hash_table_build_cost_per_byte\":1}';"
	while IFS='|' read -r expect q; do
		case "$expect" in '#'* | '') continue ;; esac
		n=$((n + 1))
		for run in "3|" "2|" "16|" "3|SET threads = 1;" "3|SET debug_verify_serializer = true; SET debug_verify_column_bindings = true;" "3|SET skein_iceberg_bucket_distribution = false;"; do
			local w="${run%%|*}" extra="${run#*|}"
			row="$(sql "$views CREATE SCHEMA single; $scans $(workers "$w") $free $extra
CREATE TEMP TABLE c AS $q;
CREATE TEMP TABLE cuts AS FROM skein_last_cuts();
CREATE TEMP TABLE scans AS FROM skein_last_scans();
USE single;
CREATE TEMP TABLE s AS $q;
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)),
  (SELECT count(*) FROM scans WHERE error IS NOT NULL),
  (SELECT count(*) FROM cuts WHERE kind = 'cascades-read' AND detail LIKE '%by buckets%') > 0,
  (SELECT count(*) FROM cuts WHERE kind = 'cascades-exchange' AND detail LIKE '% HASH by %') > 0;")"
			IFS=, read -r only_s only_c errors buckets hashed <<< "$row"
			local got="" want="" kind="$expect"
			case "$extra" in *bucket_distribution*) [ "$kind" = correct ] || kind=off ;; esac
			case "$kind" in
			colocated) got="$buckets,$hashed" want="true,false" ;;
			sent) got="$buckets,$hashed" want="true,true" ;;
			apart | off) got="$buckets" want="false" ;;
			correct) ;;
			*) got="unknown expectation $expect" ;;
			esac
			check "buckets ($expect) workers=$w $extra | $q: $row" "$only_s,$only_c,$errors,$got" "0,0,0,$want"
		done
	done < "$HERE/bucket_cases.txt"
	check "buckets: every case of the file ran" "$n" "$(grep -c -v -e '^#' -e '^$' "$HERE/bucket_cases.txt")"
	# every worker reads buckets of both tables (that they are the same ones is what the results above depend on)
	check "buckets: every worker reads buckets of both tables" "$(sql "$views $(workers 3) $free
CREATE TEMP TABLE c AS SELECT count(*) FROM o JOIN i ON o.o_id = i.o_id;
SELECT count(DISTINCT node_id), count(*) FROM skein_last_scans() WHERE error IS NULL AND splits > 0;")" "3,6"
	echo "buckets: $n cases x 6 configurations"
}

# Time travel: a snapshot chosen by id or by timestamp is read like iceberg_scan reads it
run_timetravel() {
	local t id ts opt row n=0
	# every snapshot of tables with deletes, a changed schema, a changed partitioning and a format upgrade
	for t in pos_part schema_evo part_evo dv_upgrade eq_unpart; do
		while IFS=, read -r id ts; do
			for opt in "snapshot_from_id = $id" "snapshot_from_timestamp = TIMESTAMP '$ts'"; do
				n=$((n + 1))
				row="$(sql "$(workers 3)
CREATE TEMP TABLE c AS FROM iceberg_cluster('$DB/$t', $opt);
CREATE TEMP TABLE scans AS FROM skein_last_scans();
CREATE TEMP TABLE s AS FROM iceberg_scan('$DB/$t', $opt);
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)),
  (SELECT count(*) FROM c) = (SELECT count(*) FROM s),
  (SELECT list((column_name, column_type)) FROM (DESCRIBE c)) = (SELECT list((column_name, column_type)) FROM (DESCRIBE s)),
  (SELECT count(DISTINCT node_id) FROM scans WHERE error IS NULL), (SELECT count(*) FROM scans WHERE error IS NOT NULL);")"
				check "time travel $t $opt: $row" "$row" "0,0,true,true,3,0"
			done
		done < <("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader -c "SELECT snapshot_id, strftime(timestamp_ms, '%Y-%m-%d %H:%M:%S.%g') FROM iceberg_snapshots('$DB/$t') ORDER BY sequence_number")
	done
	check "time travel: snapshots were found" "$([ "$n" -ge 60 ] && echo enough)" "enough"

	local p="$DB/pos_part" first second third
	first="$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader -c "SELECT snapshot_id FROM iceberg_snapshots('$p') ORDER BY sequence_number LIMIT 1")"
	second="$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader -c "SELECT snapshot_id FROM iceberg_snapshots('$p') ORDER BY sequence_number LIMIT 1 OFFSET 1")"
	# a timestamp between two snapshots reads the earlier one
	local between
	between="$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader -c "SELECT strftime(max(timestamp_ms) + INTERVAL 1 MILLISECOND, '%Y-%m-%d %H:%M:%S.%g') FROM (SELECT timestamp_ms FROM iceberg_snapshots('$p') ORDER BY sequence_number LIMIT 2)")"
	check "time travel: a timestamp between two snapshots reads the earlier one" "$(sql "$(workers 3)
CREATE TEMP TABLE c AS FROM iceberg_cluster('$p', snapshot_from_timestamp = TIMESTAMP '$between');
CREATE TEMP TABLE s AS FROM iceberg_scan('$p', snapshot_from_id = $second);
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)), (SELECT count(*) FROM c) > 0;")" "0,0,true"

	# stages and runtime filters work on an old snapshot as on the current one
	local q kind
	while IFS='|' read -r kind q; do
		row="$(sql "$(workers 3) CREATE TEMP TABLE keys AS SELECT range AS id FROM range(100, 140);
CREATE TEMP TABLE c AS $(with_table "$q" "iceberg_cluster('$p', snapshot_from_id = $second)");
CREATE TEMP TABLE cuts AS SELECT CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'workers' ELSE 'here' END AS kinds FROM skein_last_cuts();
CREATE TEMP TABLE scans AS FROM skein_last_scans();
CREATE TEMP TABLE s AS $(with_table "$q" "iceberg_scan('$p', snapshot_from_id = $second)");
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)), (SELECT kinds FROM cuts),
  (SELECT max(runtime_filters) FROM scans);")"
		check "time travel, old snapshot: $q: $row" "$row" "0,0,$kind"
	done <<'CASES'
workers,0|SELECT region, count(*), sum(id), min(name), max(amount) FROM {T} WHERE id > 50 GROUP BY region
workers,0|SELECT id, name FROM {T} ORDER BY amount DESC, id LIMIT 7
workers,0|SELECT DISTINCT region FROM {T}
workers,1|SELECT t.* FROM {T} t JOIN keys USING (id)
CASES

	# two versions of a table in one query: each scan reads its own
	check "time travel: two versions of a table in one query" "$(sql "$(workers 3)
CREATE TEMP TABLE c AS SELECT (SELECT count(id) FROM iceberg_cluster('$p')) AS now, (SELECT count(id) FROM iceberg_cluster('$p', snapshot_from_id = $first)) AS before;
CREATE TEMP TABLE scans AS FROM skein_last_scans();
SELECT (SELECT (now, before) FROM c) = ((SELECT count(*) FROM iceberg_scan('$p')), (SELECT count(*) FROM iceberg_scan('$p', snapshot_from_id = $first))),
  (SELECT now <> before FROM c), (SELECT count(DISTINCT stage) > 1 FROM scans);")" "true,true,true"
	check "time travel: rows that an old version does not have" "$(sql "$(workers 3)
CREATE TEMP TABLE c AS SELECT id FROM iceberg_cluster('$p') EXCEPT SELECT id FROM iceberg_cluster('$p', snapshot_from_id = $first);
CREATE TEMP TABLE s AS SELECT id FROM iceberg_scan('$p') EXCEPT SELECT id FROM iceberg_scan('$p', snapshot_from_id = $first);
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)), (SELECT count(*) FROM c) > 0;")" "0,0,true"

	# the optimizer plans with the rows of the snapshot that is read
	check "time travel: the row estimate is that of the snapshot" "$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -c "EXPLAIN FROM iceberg_cluster('$p', snapshot_from_id = $first); EXPLAIN FROM iceberg_scan('$p', snapshot_from_id = $first); EXPLAIN FROM iceberg_cluster('$p');" 2>&1 | grep -o '~[0-9,]* rows' | paste -sd' ' -)" "~1,000 rows ~1,000 rows ~2,522 rows"

	# what cannot be read fails the way iceberg_scan fails
	local what err_c err_s
	for what in "snapshot_from_timestamp = TIMESTAMP '2020-01-01'" "snapshot_from_id = 42" "snapshot_from_id = $first, snapshot_from_timestamp = TIMESTAMP '$between'"; do
		err_c="$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -c "$(workers 3) SELECT count(*) FROM iceberg_cluster('$p', $what);" 2>&1 | sed $'s/\x1b\\[[0-9;]*m//g' | grep -m1 'Error')"
		err_s="$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -c "SELECT count(*) FROM iceberg_scan('$p', $what);" 2>&1 | sed $'s/\x1b\\[[0-9;]*m//g' | grep -m1 'Error')"
		check "time travel: $what fails like iceberg_scan: $err_c" "$([ -n "$err_c" ] && [ "$err_c" = "$err_s" ] && echo same)" "same"
	done
	echo "time travel: $n snapshot reads of 5 tables, cuts and runtime filters on an old snapshot, two versions in a query, errors"
}

# Whether the plan of a statement has a distributed scan / a single-node iceberg scan
has_gather() { "$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -c "$(workers 3) EXPLAIN $1" 2>&1 | grep -c "SKEIN_GATHER"; }
has_scan() { "$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -c "EXPLAIN $1" 2>&1 | grep -c "ICEBERG_SCAN"; }

# count(*) answered from the manifests: when the row counts there are exact (no delete file applies), nothing is
# read and nothing is distributed. iceberg decides when; the decision must be the one iceberg_scan gets.
# The distinct counts that a writer left with a snapshot (a statistics file of theta sketches) are what the Cascades
# optimizer knows of the columns of a read: they show in the statistics of the read in skein_cascades_last().
run_ndv() {
	local all="$DB/ndv_all" some="$DB/ndv_some" none="$DB/ndv_none" stale="$DB/ndv_stale"
	[ -d "$all" ] || { echo "no ndv tables in the lake fixture; generate them with test/harness/lake/gen_lake.sh ndv" >&2; failures=$((failures + 1)); return; }
	local q="SELECT k, count(*) AS n, min(s) AS s FROM {T} GROUP BY k"
	# what the read of the last statement says of its columns: the counts 50 (k) and 300 (s), and whether any
	local seen="SELECT coalesce(bool_or(memo LIKE '%distinct values: %: 50%'), false), coalesce(bool_or(memo LIKE '%distinct values: %: 300%'), false), coalesce(bool_or(memo LIKE '%distinct values: %'), false) FROM skein_cascades_last()"
	local differ="(SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)) + (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s))"

	check "ndv: every column has a count" "$(sql "$(workers 3) CREATE TEMP TABLE c AS $(with_table "$q" "iceberg_cluster('$all')"); CREATE TEMP TABLE m AS $seen; CREATE TEMP TABLE s AS $(with_table "$q" "iceberg_scan('$all')"); SELECT $differ, m.* FROM m;")" "0,true,true,true"
	check "ndv: none when they are turned off" "$(sql "$(workers 3) SET skein_iceberg_distinct_counts = false; CREATE TEMP TABLE c AS $(with_table "$q" "iceberg_cluster('$all')"); CREATE TEMP TABLE m AS $seen; SELECT m.*, skein_iceberg_ndv_cache() FROM m;")" "false,false,false,entries=0 hits=0 misses=0"
	check "ndv: only the column that has a sketch" "$(sql "$(workers 3) CREATE TEMP TABLE c AS $(with_table "$q" "iceberg_cluster('$some')"); $seen;")" "true,false,true"
	check "ndv: a table without a statistics file" "$(sql "$(workers 3) CREATE TEMP TABLE c AS $(with_table "$q" "iceberg_cluster('$none')"); $seen;")" "false,false,false"

	# The statistics are those of a snapshot: the one after it has none, and reading the older one finds them
	local first
	first="$(sql "SELECT snapshot_id FROM iceberg_snapshots('$stale') ORDER BY sequence_number LIMIT 1;")"
	check "ndv: the snapshot after the statistics has none" "$(sql "$(workers 3) CREATE TEMP TABLE c AS $(with_table "$q" "iceberg_cluster('$stale')"); $seen;")" "false,false,false"
	check "ndv: the snapshot of the statistics has them" "$(sql "$(workers 3) CREATE TEMP TABLE c AS $(with_table "$q" "iceberg_cluster('$stale', snapshot_from_id = $first)"); $seen;")" "true,true,true"

	# Planning a second statement reads nothing again; another snapshot is another entry
	check "ndv: the second statement finds the counts kept" "$(sql "$(workers 3) CREATE TEMP TABLE c AS $(with_table "$q" "iceberg_cluster('$all')"); CREATE TEMP TABLE d AS $(with_table "$q" "iceberg_cluster('$all')"); SELECT skein_iceberg_ndv_cache();")" "entries=1 hits=1 misses=1"
	check "ndv: a snapshot has an entry of its own" "$(sql "$(workers 3) CREATE TEMP TABLE c AS $(with_table "$q" "iceberg_cluster('$stale')"); CREATE TEMP TABLE d AS $(with_table "$q" "iceberg_cluster('$stale', snapshot_from_id = $first)"); CREATE TEMP TABLE e AS $(with_table "$q" "iceberg_cluster('$stale')"); SELECT skein_iceberg_ndv_cache();")" "entries=2 hits=1 misses=2"

	# What the counts change: an aggregation whose input shrinks for certain goes below a join
	local j="SELECT f.k, count(*) AS n, sum(f.id) AS t FROM {T} f JOIN (SELECT DISTINCT k FROM {T} WHERE k < 40) d ON f.k = d.k GROUP BY f.k"
	local pushed="SELECT count(*) FILTER (kind = 'cascades-aggregation-pushdown') FROM skein_last_cuts()"
	check "ndv: with counts an aggregation goes below the join" "$(sql "$(workers 3) CREATE TEMP TABLE c AS $(with_table "$j" "iceberg_cluster('$all')"); CREATE TEMP TABLE p AS $pushed; CREATE TEMP TABLE s AS $(with_table "$j" "iceberg_scan('$all')"); SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)) + (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)), (FROM p);")" "0,1"
	check "ndv: without them it stays above" "$(sql "$(workers 3) CREATE TEMP TABLE c AS $(with_table "$j" "iceberg_cluster('$none')"); $pushed;")" "0"
}

run_count() {
	local big="$SKEIN_LAKE/warehouse_big/db" dir t p n=0 answered=0
	for dir in "$DB"/*/ "$big/many_10k/"; do
		[ -d "$dir" ] || continue
		p="${dir%/}"
		t="$(basename "$p")"
		n=$((n + 1))
		local gather scan
		gather="$(has_gather "SELECT count(*) FROM iceberg_cluster('$p')")"
		scan="$(has_scan "SELECT count(*) FROM iceberg_scan('$p')")"
		[ "$gather" = 0 ] && answered=$((answered + 1))
		check "count $t: the same rows, and from the manifests exactly when iceberg_scan is" "$(sql "$(workers 3) SELECT (SELECT count(*) FROM iceberg_cluster('$p')) = (SELECT count(*) FROM iceberg_scan('$p'));"),$gather" "true,$scan"
	done
	check "count: some tables are answered from the manifests, some are not" "$([ "$answered" -gt 3 ] && [ "$answered" -lt "$n" ] && echo both)" "both"

	# answered from the manifests: no worker is asked
	local clean="$DB/stats_full" deleted="$DB/pos_part"
	check "count: a query answered from the manifests starts no scan" "$(sql "$(workers 3)
CREATE TEMP TABLE c AS SELECT count(*) AS n FROM iceberg_cluster('$clean');
SELECT (SELECT n FROM c) = (SELECT count(*) FROM iceberg_scan('$clean')), (SELECT count(*) FROM skein_last_scans());")" "true,0"

	# everything else is distributed as before
	local q cuts
	while IFS='|' read -r cuts t q; do
		p="$DB/$t"
		check "count, still distributed: $t | $q" "$(sql "$(workers 3)
CREATE TEMP TABLE c AS $(with_table "$q" "iceberg_cluster('$p')");
CREATE TEMP TABLE cuts AS SELECT CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'workers' ELSE 'here' END AS kinds FROM skein_last_cuts();
CREATE TEMP TABLE scans AS FROM skein_last_scans();
CREATE TEMP TABLE s AS $(with_table "$q" "iceberg_scan('$p')");
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)), (SELECT kinds FROM cuts),
  (SELECT count(DISTINCT node_id) FROM scans WHERE error IS NULL);")" "0,0,$cuts,3"
	done <<'CASES'
workers|pos_part|SELECT count(*) FROM {T}
workers|dv_v3|SELECT count(*) FROM {T}
workers|eq_part|SELECT count(*) FROM {T}
workers|addfiles_unpart|SELECT count(*) FROM {T}
workers|stats_full|SELECT count(*) FROM {T} WHERE id > 10
workers|stats_full|SELECT count(*), sum(id) FROM {T}
workers|stats_full|SELECT count(id) FROM {T}
workers|stats_full|SELECT id % 3 AS g, count(*) FROM {T} GROUP BY ALL
CASES

	# an old snapshot: the answer comes from that snapshot's manifests, or from a scan when it has deletes
	local first last
	first="$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader -c "SELECT snapshot_id FROM iceberg_snapshots('$deleted') ORDER BY sequence_number LIMIT 1")"
	check "count: an old snapshot without deletes is answered from its manifests" "$(sql "$(workers 3)
SELECT (SELECT count(*) FROM iceberg_cluster('$deleted', snapshot_from_id = $first)) = (SELECT count(*) FROM iceberg_scan('$deleted', snapshot_from_id = $first));"),$(has_gather "SELECT count(*) FROM iceberg_cluster('$deleted', snapshot_from_id = $first)"),$(has_gather "SELECT count(*) FROM iceberg_cluster('$deleted')")" "true,$(has_scan "SELECT count(*) FROM iceberg_scan('$deleted', snapshot_from_id = $first)"),1"

	# inside a larger query
	check "count: a scalar subquery and a branch of a union" "$(sql "$(workers 3)
CREATE TEMP TABLE c AS SELECT (SELECT count(*) FROM iceberg_cluster('$clean')) AS total, region, count(*) AS n FROM iceberg_cluster('$deleted') GROUP BY region
  UNION ALL SELECT count(*), -1, 0 FROM iceberg_cluster('$clean');
CREATE TEMP TABLE s AS SELECT (SELECT count(*) FROM iceberg_scan('$clean')) AS total, region, count(*) AS n FROM iceberg_scan('$deleted') GROUP BY region
  UNION ALL SELECT count(*), -1, 0 FROM iceberg_scan('$clean');
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)), (SELECT count(*) FROM c) > 1;")" "0,0,true"
	echo "count: $n tables ($answered answered from the manifests), 8 queries that stay distributed, an old snapshot, nested queries"
}

# Streaming planning: iceberg's planner returns the entries of a manifest as soon as it has read them, and a split
# is handed out as soon as the planner has it. Seen from the files this process opens: a data file is opened
# before the last manifest is. On one thread, where the manifests are read only as the planner is asked for more;
# with more threads they are read ahead in the background. And with one worker: each of two asks for splits of
# its own while the other reads, and the planner may be at its last manifest before either opens a file. Always
# an in-process worker: the files a node opens are not in this process' log.
#
# Not with SKEIN_ICEBERG_BACKEND=functions: iceberg_scan_plan returns the tasks a vector at a time, so every
# manifest of a table this small is read before the first task is there. The rest is checked all the same.
run_planning() {
	local p="$DB/addfiles_part" q streamed="true"
	if [ "${SKEIN_ICEBERG_BACKEND:-}" = "functions" ]; then
		streamed="false"
	fi
	while IFS= read -r q; do
		check "planning: a data file is read before the last manifest | $q" "$(sql "SET skein_local_workers = 1; SET threads = 1;
CALL enable_logging('FileSystem', storage = 'memory');
CREATE TEMP TABLE c AS $(with_table "$q" "iceberg_cluster('$p')");
CALL disable_logging();
CREATE TEMP TABLE opened AS SELECT timestamp AS ts, json_extract_string(message, '\$.path') AS path FROM duckdb_logs WHERE json_extract_string(message, '\$.op') = 'OPEN';
CREATE TEMP TABLE scans AS FROM skein_last_scans();
CREATE TEMP TABLE s AS $(with_table "$q" "iceberg_scan('$p')");
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)),
  (SELECT count(DISTINCT node_id) FROM scans WHERE error IS NULL),
  (SELECT count(DISTINCT path) FROM opened WHERE path LIKE '%/metadata/%.avro' AND path NOT LIKE '%/snap-%') > 1,
  (SELECT min(ts) FILTER (path LIKE '%/data/%') < max(ts) FILTER (path LIKE '%/metadata/%.avro' AND path NOT LIKE '%/snap-%') FROM opened);")" "0,0,1,true,$streamed"
	done <<'CASES'
FROM {T}
SELECT id, name FROM {T} WHERE id >= 0
CASES
	echo "planning: 2 scans whose first data file is read before the last manifest"
}

run_stress() {
	for round in 1 2 3 4 5 6 7 8 9 10; do
		for t in pos_part pos_part_file pos_unpart dv_v3 dv_v3_unpart dv_upgrade eq_unpart eq_part; do
			row="$(compare_query "$(workers 2) SET threads = 8; SET skein_split_readahead = 16;" "FROM {T}" "$t")"
			IFS=, read -r srows crows only_s only_c splits planned wrows ran skipped report <<< "$row"
			check "stress $t round $round: $row" "$crows,$only_s,$only_c,$splits,$ran,$skipped" "$srows,0,0,$planned,2,0"
		done
		# a shuffled aggregate: both stages of every worker at once, groups exchanged between them
		row="$(compare_query "$(workers 3) SET threads = 8; SET skein_force_shuffle_aggregation = true;" "SELECT id % 13 AS g, name[1:5] AS p, count(*), sum(id), min(amount) FROM {T} GROUP BY ALL" dv_v3)"
		IFS=, read -r srows crows only_s only_c splits planned wrows ran skipped report <<< "$row"
		check "stress shuffled aggregate round $round: $row" "$crows,$only_s,$only_c,$splits,$ran,$skipped" "$srows,0,0,$planned,3,0"
	done
	# a one-byte buffer: the workers are held back and resumed all the time
	for round in 1 2 3 4 5 6 7 8 9 10; do
		for t in dv_v3 pos_part part_evo; do
			row="$(compare_query "$(workers 3) SET threads = 8; SET skein_gather_buffer_bytes = 1;" "FROM {T}" "$t")"
			IFS=, read -r srows crows only_s only_c splits planned wrows ran skipped report <<< "$row"
			check "backpressure $t round $round: $row" "$crows,$only_s,$only_c,$splits,$ran,$skipped" "$srows,0,0,$planned,3,0"
		done
	done
	echo "stress: 8 tables with deletes x 10 rounds, 2 workers, 8 threads, read-ahead 16, and a shuffled aggregate with 3 workers; 3 tables x 10 rounds, buffer 1"
	stress_stages
}

# Statements of several stages, 3 workers and 8 threads, round after round: a join of two scans too large to be read
# in full, one whose right side is an aggregate, one of three scans, and joins whose right side has no rows, or one
# (the last stages that have nothing to join with end while the left side is still being pushed), each also with
# exchange buffers of one byte; a LIMIT that is met early; an error in the last stage and in a stage that scans; a statement whose time is up. After
# each of those that do not complete the session runs the next statement.
stress_stages() {
	local set p="$DB/pos_part" row q name round tiny srows crows only_s only_c splits planned wrows ran skipped report
	set="$(workers 3) SET threads = 8;"
	row="$(sql "$set
CREATE TEMP TABLE c AS SELECT a.id, b.amount FROM iceberg_cluster('$p') a JOIN iceberg_cluster('$p') b ON a.id = b.id;
SELECT (SELECT count(*) FILTER (kind = 'cascades-exchange' AND detail LIKE '% HASH by %') > 0 FROM skein_last_cuts()), (SELECT count(*) FILTER (kind LIKE 'no-%') FROM skein_last_cuts()),
  (SELECT count(DISTINCT node_id) FROM skein_last_scans() WHERE error IS NULL), (SELECT sum(exchange_rows_out) = sum(exchange_rows_in) AND sum(exchange_rows_out) > 0 FROM skein_last_scans());")"
	check "stress stages: the join is shuffled between 3 workers" "$row" "true,0,3,true"
	for round in 1 2 3 4 5; do
		for tiny in "" "SET skein_exchange_buffer_bytes = 1;"; do
			while IFS='|' read -r name q; do
				row="$(compare_query "$set $tiny" "$q" pos_part)"
				IFS=, read -r srows crows only_s only_c splits planned wrows ran skipped report <<< "$row"
				check "stress stages: $name round $round ${tiny:+with one byte of buffer}: $row" "$crows,$only_s,$only_c,$ran,$skipped" "$srows,0,0,3,0"
			done <<'CASES'
a join|SELECT a.id, a.name, b.amount FROM {T} a JOIN {T} b ON a.id = b.id
a join with an aggregate|SELECT a.id, a.name, g.n, g.total FROM {T} a JOIN (SELECT id, count(*) AS n, sum(amount) AS total FROM {T} GROUP BY id) g ON a.id = g.id
two joins|SELECT a.id, b.amount, c.name FROM {T} a JOIN {T} b ON a.id = b.id JOIN {T} c ON b.id + 1 = c.id
a join with nothing on its right side|SELECT a.id, a.name FROM {T} a JOIN {T} b ON a.id = b.id WHERE b.name LIKE '%no such name%'
a join with one row on its right side|SELECT a.id, a.name FROM {T} a JOIN {T} b ON a.id = b.id WHERE b.id + b.region * 0 = 501
CASES
		done
		row="$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -csv -noheader 2>&1 <<< "$set SET skein_exchange_buffer_bytes = 1;
SELECT count(*) FROM (SELECT a.id FROM iceberg_cluster('$p') a JOIN iceberg_cluster('$p') b ON a.id = b.id LIMIT 3);
SELECT count(*) FROM iceberg_cluster('$p') a JOIN iceberg_cluster('$p') b ON a.id = b.id WHERE CASE WHEN a.id + b.id = 1002 THEN error('boom-join') ELSE true END;
SELECT count(*) FROM iceberg_cluster('$p') a JOIN iceberg_cluster('$p') b ON a.id = b.id WHERE CASE WHEN a.id = 501 THEN error('boom-scan') ELSE true END;
SET skein_query_timeout_ms = 1;
SELECT count(*) FROM iceberg_cluster('$p') a JOIN iceberg_cluster('$p') b ON a.id = b.id WHERE md5(repeat(a.id::VARCHAR, 60000)) <> '';
SET skein_query_timeout_ms = 0;
SELECT count(*) = (SELECT count(*) FROM iceberg_scan('$p')) FROM iceberg_cluster('$p');" | sed $'s/\x1b\\[[0-9;]*m//g' | grep -v '^$' | paste -sd'|' -)"
		check "stress stages: a LIMIT, two errors, a timeout, then another, round $round: $row" "${row%%|*},$([[ "$row" == *boom-join* ]] && echo join),$([[ "$row" == *boom-scan* ]] && echo scan),$([[ "$row" == *"the exchange was cancelled"* || "$row" == *"Interrupted"* ]] && echo interrupted),$([[ "$row" == *"ran longer than skein_query_timeout_ms (1 ms)"* ]] && echo timeout),${row##*|}" "3,join,scan,,timeout,true"
	done
	echo "stress: 5 statements of several stages x 5 rounds x 2 buffers, 3 workers, 8 threads; a LIMIT, 2 errors and a timeout x 5 rounds"
}

case "$WHAT" in
tables) run_tables ;;
splits) run_splits ;;
pushdown) run_pushdown ;;
cases) run_cases ;;
stress) run_stress ;;
agg) run_agg ;;
agg@*/*)
	AGG_SHARD="${WHAT#agg@}" AGG_SHARD="${AGG_SHARD%/*}" AGG_SHARDS="${WHAT#*/}"
	run_agg
	;;
joins) run_joins ;;
buckets) run_buckets ;;
timetravel) run_timetravel ;;
count) run_count ;;
ndv) run_ndv ;;
planning) run_planning ;;
files) run_files ;;
copy) run_copy ;;
all)
	groups=(tables splits pushdown cases agg joins buckets timetravel count ndv planning files copy stress)
	jobs="${SKEIN_LOCAL_JOBS:-$((($(sysctl -n hw.ncpu 2> /dev/null || nproc) + 1) / 2))}"
	if [ -n "$NODES" ] || [ "$jobs" -le 1 ]; then
		for group in "${groups[@]}"; do "run_$group"; done
	else
		runs="$WORK/local-runs" shards=6 parts=() order=()
		rm -rf "$runs" && mkdir -p "$runs"
		for group in "${groups[@]}"; do
			if [ "$group" = agg ]; then
				for ((i = 0; i < shards; i++)); do parts+=("agg@$i/$shards"); done
			else
				parts+=("$group")
			fi
		done
		# The longest first, so that the short ones fill in beside them
		for group in agg files stress tables joins buckets cases copy splits timetravel count ndv pushdown planning; do
			for part in "${parts[@]}"; do [ "${part%@*}" = "$group" ] && order+=("$part"); done
		done
		printf '%s\n' "${order[@]}" | RUNS="$runs" SELF="$0" xargs -P "$jobs" -I{} bash -c '
			dir="$RUNS/${1//\//-}" && mkdir -p "$dir/tmp" && start=$SECONDS
			SKEIN_LOCAL_WORK="$dir" TMPDIR="$dir/tmp" "$SELF" "$1" > "$dir/log" 2>&1
			echo "$? $((SECONDS - start))" > "$dir/done"' _ {}
		for part in "${parts[@]}"; do
			dir="$runs/${part//\//-}"
			read -r rc took < "$dir/done" 2> /dev/null || { rc=1 took=?; }
			grep -v '^checks=' "$dir/log"
			IFS='= ' read -r _ c _ f <<< "$(grep '^checks=' "$dir/log" | tail -1)"
			checks=$((checks + ${c:-0}))
			failures=$((failures + ${f:-0}))
			if [ -z "${c:-}" ] || { [ "$rc" != 0 ] && [ "${f:-0}" = 0 ]; }; then
				failures=$((failures + 1))
				echo "FAIL $part: exited with $rc, see $dir/log"
			fi
			echo "  $part: ${c:-?} checks in ${took}s"
		done
	fi
	;;
*)
	echo "unknown selection $WHAT" >&2
	exit 2
	;;
esac
echo "checks=$checks failures=$failures"
[ "$failures" = 0 ]
