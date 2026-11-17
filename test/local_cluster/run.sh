#!/usr/bin/env bash
# In-process distribution (skein_local_workers > 0): the planner cuts every iceberg_cluster scan chain out of the
# plan, N workers of the same process run the serialized sub-plan with the optimizer off, pull their splits from a
# shared FIFO scheduler and feed skein_gather. No network is involved. Every check compares with iceberg_scan.
#
#   run.sh [tables|splits|pushdown|cases|stress|agg|joins|timetravel|count|planning|all]
#
# With SKEIN_NODES=host:port,host:port the same checks run over the network: a check that asks for N workers uses
# the listed nodes first and in-process workers for the rest, so "3 workers" on two nodes is 2 remote + 1 local.
#
# tables    every table of the lake fixture, read in full, across workers x threads x read-ahead
# splits    large files handed out in pieces: every table of the lake fixture with a limit that cuts each file up,
#           and one file of 20 row groups (written with test/bench/.venv, skipped without it)
# pushdown  the projection / filter cases of pushdown_cases.txt
# cases     cases.sql: queries with several scans, early termination, errors, statements that must stay local
# agg       agg_cases.txt: aggregates, DISTINCT, top-n and LIMIT above a scan; each case states where the planner
#           must cut. Runs with 1 and 3 workers, on one thread, with the plan verification settings on, and with
#           skein_fallback = local (the cases that are cut at a scan then run on this node, the others as before);
#           the cases of the big warehouse run with 3 workers only
# joins     join_cases.txt: runtime filters of joins reach the scans; each case states whether files are pruned and
#           rows filtered
# timetravel every snapshot of five tables by id and by timestamp; cuts and runtime filters on an old snapshot
# count     count(*) is answered from the manifests exactly when iceberg_scan answers it so, and then starts no scan
# planning  the first data file is read before the last manifest is: splits are handed out while the scan is
#           still being planned
# stress    tables with position deletes and deletion vectors, 8 threads, many executors active at once, repeated
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SKEIN="$(cd "$HERE/.." && cd .. && pwd)"
source "$SKEIN/test/storage.sh"
DUCKDB="${DUCKDB:-$SKEIN_RELEASE}"
DB="$SKEIN_LAKE/warehouse/db"
WHAT="${1:-all}"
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
	"$DUCKDB" -no-agent -csv -noheader -c "$1" 2>&1 < /dev/null | sed $'s/\x1b\[[0-9;]*m//g' | grep -v '^$' | tail -1
}

check() { # name, actual, expected
	checks=$((checks + 1))
	if [ "$2" != "$3" ]; then
		failures=$((failures + 1))
		echo "FAIL $1: got [$2], expected [$3]"
	fi
}

# rows of scan, rows of cluster, rows only in scan, rows only in cluster, splits handed out, splits planned,
# rows the workers reported, workers that ran the scan, nodes that were left out, whether the execution report
# adds up to what the workers reported
compare_query() { # setup, query with {T}, table
	local p="$DB/$3"
	local qs="${2//\{T\}/iceberg_scan('$p')}"
	local qc="${2//\{T\}/iceberg_cluster('$p')}"
	sql "$1
CREATE TEMP TABLE s AS $qs;
CREATE TEMP TABLE c AS $qc;
SELECT (SELECT count(*) FROM s), (SELECT count(*) FROM c),
  (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)),
  (SELECT coalesce(sum(splits), 0)::BIGINT FROM skein_last_scans()), (SELECT count(*) FROM iceberg_scan_plan('$p')),
  (SELECT coalesce(sum(rows), 0)::BIGINT FROM skein_last_scans()),
  (SELECT count(*) FROM skein_last_scans() WHERE error IS NULL), (SELECT count(*) FROM skein_last_scans() WHERE error IS NOT NULL),
  (SELECT (sum(nodes), sum(splits), sum(returned_rows), sum(returned_bytes))::VARCHAR FROM skein_last_report())
    = (SELECT (count(*), sum(splits), sum(rows), sum(bytes))::VARCHAR FROM skein_last_scans() WHERE error IS NULL);"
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

	local python="$SKEIN/test/bench/.venv/bin/python" wh="$SKEIN_STORAGE/test/tmp/splits_wh"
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
	local n=0 name="" expect="" body=""
	flush() {
		[ -n "$name" ] || return 0
		n=$((n + 1))
		# the whole output on one line, statements separated by " | "
		body="${body//\{DB\}/$DB}"
		while [[ "$body" =~ SET\ skein_local_workers\ =\ ([0-9]+)\; ]]; do
			body="${body/"${BASH_REMATCH[0]}"/$(workers "${BASH_REMATCH[1]}" | sed 's/skein_local_workers = /skein_local_workers =  /')}"
		done
		got="$("$DUCKDB" -no-agent -csv -noheader <<< "$body" 2>&1 | sed $'s/\x1b\\[[0-9;]*m//g' | grep -v '^$' | paste -sd'|' -)"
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
	}
	while IFS= read -r line; do
		case "$line" in
		"-- case: "*)
			flush
			name="${line#-- case: }"
			expect=""
			body=""
			;;
		"-- expect: "*) expect="${line#-- expect: }" ;;
		*) body="$body$line"$'\n' ;;
		esac
	done < "$HERE/cases.sql"
	flush
	check "cases: every case of the file ran" "$n" "$(grep -c '^-- case: ' "$HERE/cases.sql")"
	echo "cases: $n"
}

run_agg() {
	local n=0 skipped_cases=0 big="$SKEIN_LAKE/warehouse_big/db"
	while IFS='|' read -r t cuts mode setup q; do
		case "$t" in '#'* | '') continue ;; esac
		local p="$DB/$t"
		if [ ! -d "$p" ]; then
			p="$big/$t"
			[ -d "$p" ] || { skipped_cases=$((skipped_cases + 1)); continue; }
		fi
		n=$((n + 1))
		local qs="${q//\{T\}/iceberg_scan('$p')}"
		local qc="${q//\{T\}/iceberg_cluster('$p')}"
		# {T:name}: another table of the lake fixture
		qs="$(sed -E "s#\{T:([a-z0-9_]+)\}#iceberg_scan('$DB/\1')#g" <<< "$qs")"
		qc="$(sed -E "s#\{T:([a-z0-9_]+)\}#iceberg_cluster('$DB/\1')#g" <<< "$qc")"
		for config in "3|" "1|" "3|SET threads = 1;" "3|SET debug_verify_serializer = true; SET debug_verify_column_bindings = true;" "3|SET skein_fallback = 'local';"; do
			local w="${config%%|*}" extra="${config#*|}"
			# the big table is there for its column types, which do not depend on the configuration
			[ "$p" = "$big/$t" ] && [ "$config" != "3|" ] && continue
			row="$(sql "$(workers "$w") $extra $setup
CREATE MACRO r9(x) AS CASE WHEN x IS NULL OR x = 0 OR isinf(x) OR isnan(x) THEN x ELSE round(x, (8 - floor(log10(abs(x))))::INTEGER) END;
CREATE TEMP TABLE s AS $qs;
CREATE TEMP TABLE c AS $qc;
CREATE TEMP TABLE cuts AS SELECT coalesce(string_agg(kind, '+'), '') AS kinds FROM skein_last_cuts() WHERE kind <> 'order-dependent';
SELECT (SELECT count(*) FROM s), (SELECT count(*) FROM c),
  (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)),
  (SELECT kinds FROM cuts),
  (SELECT count(DISTINCT node_id) FROM skein_last_scans() WHERE error IS NULL), (SELECT count(*) FROM skein_last_scans() WHERE error IS NOT NULL);")"
			IFS=, read -r srows crows only_s only_c kinds ran skipped <<< "$row"
			if [ "$mode" = count ]; then
				only_s=0
				only_c=0
			fi
			# skein_fallback = local: a statement with a scan that is cut as a scan runs here, any other as before
			if [[ "$extra" == *skein_fallback* && "+$cuts+" == *"+scan+"* ]]; then
				check "agg $t $extra$setup | $q: $row" "$crows,$only_s,$only_c,${kinds##*+},$ran,$skipped" "$srows,0,0,no-cut,0,0"
				continue
			fi
			check "agg $t workers=$w $extra$setup | $q: $row" "$crows,$only_s,$only_c,$kinds,$ran,$skipped" "$srows,0,0,$cuts,$w,0"
		done
	done < "$HERE/agg_cases.txt"
	check "agg: every case of the file ran" "$((n + skipped_cases))" "$(grep -c -v -e '^#' -e '^$' "$HERE/agg_cases.txt")"
	echo "agg: $n cases x 5 configurations, those of the big warehouse x 1 ($skipped_cases skipped: no big warehouse)"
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
CREATE TEMP TABLE s AS ${q//\{T\}/$scan};
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)),
  (SELECT count(DISTINCT node_id) FROM scans WHERE error IS NULL), (SELECT count(*) FROM scans WHERE error IS NOT NULL),
  (SELECT max(runtime_filters) > 0 FROM scans),
  (SELECT sum(splits) FROM scans) < (SELECT count(*) FROM iceberg_scan_plan('$p')),
  (SELECT sum(splits) FROM scans) = (SELECT count(*) FROM iceberg_scan_plan('$p')),
  (SELECT sum(rows) FROM scans) < (SELECT count(*) FROM $scan);")"
			IFS=, read -r only_s only_c ran skipped shipped fewer_splits all_splits fewer_rows <<< "$row"
			local got want kind="$expect"
			case "$extra" in *debug_verify*) kind=correct ;; esac
			case "$kind" in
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
		done < <("$DUCKDB" -no-agent -csv -noheader -c "SELECT snapshot_id, strftime(timestamp_ms, '%Y-%m-%d %H:%M:%S.%g') FROM iceberg_snapshots('$DB/$t') ORDER BY sequence_number")
	done
	check "time travel: snapshots were found" "$([ "$n" -ge 60 ] && echo enough)" "enough"

	local p="$DB/pos_part" first second third
	first="$("$DUCKDB" -no-agent -csv -noheader -c "SELECT snapshot_id FROM iceberg_snapshots('$p') ORDER BY sequence_number LIMIT 1")"
	second="$("$DUCKDB" -no-agent -csv -noheader -c "SELECT snapshot_id FROM iceberg_snapshots('$p') ORDER BY sequence_number LIMIT 1 OFFSET 1")"
	# a timestamp between two snapshots reads the earlier one
	local between
	between="$("$DUCKDB" -no-agent -csv -noheader -c "SELECT strftime(max(timestamp_ms) + INTERVAL 1 MILLISECOND, '%Y-%m-%d %H:%M:%S.%g') FROM (SELECT timestamp_ms FROM iceberg_snapshots('$p') ORDER BY sequence_number LIMIT 2)")"
	check "time travel: a timestamp between two snapshots reads the earlier one" "$(sql "$(workers 3)
CREATE TEMP TABLE c AS FROM iceberg_cluster('$p', snapshot_from_timestamp = TIMESTAMP '$between');
CREATE TEMP TABLE s AS FROM iceberg_scan('$p', snapshot_from_id = $second);
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)), (SELECT count(*) FROM c) > 0;")" "0,0,true"

	# the cuts and the runtime filters work on an old snapshot as on the current one
	local q kind
	while IFS='|' read -r kind q; do
		row="$(sql "$(workers 3) CREATE TEMP TABLE keys AS SELECT range AS id FROM range(100, 140);
CREATE TEMP TABLE c AS ${q//\{T\}/iceberg_cluster('$p', snapshot_from_id = $second)};
CREATE TEMP TABLE cuts AS SELECT coalesce(string_agg(kind, '+'), '') AS kinds FROM skein_last_cuts() WHERE kind <> 'order-dependent';
CREATE TEMP TABLE scans AS FROM skein_last_scans();
CREATE TEMP TABLE s AS ${q//\{T\}/iceberg_scan('$p', snapshot_from_id = $second)};
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)), (SELECT kinds FROM cuts),
  (SELECT max(runtime_filters) FROM scans);")"
		check "time travel, old snapshot: $q: $row" "$row" "0,0,$kind"
	done <<'CASES'
aggregate,0|SELECT region, count(*), sum(id), min(name), max(amount) FROM {T} WHERE id > 50 GROUP BY region
topn,0|SELECT id, name FROM {T} ORDER BY amount DESC, id LIMIT 7
distinct,0|SELECT DISTINCT region FROM {T}
scan,1|SELECT t.* FROM {T} t JOIN keys USING (id)
CASES

	# two versions of a table in one query: each scan reads its own
	check "time travel: two versions of a table in one query" "$(sql "$(workers 3)
CREATE TEMP TABLE c AS SELECT (SELECT count(id) FROM iceberg_cluster('$p')) AS now, (SELECT count(id) FROM iceberg_cluster('$p', snapshot_from_id = $first)) AS before;
CREATE TEMP TABLE scans AS FROM skein_last_scans();
SELECT (SELECT (now, before) FROM c) = ((SELECT count(*) FROM iceberg_scan('$p')), (SELECT count(*) FROM iceberg_scan('$p', snapshot_from_id = $first))),
  (SELECT now <> before FROM c), (SELECT count(DISTINCT scan_id) FROM scans);")" "true,true,2"
	check "time travel: rows that an old version does not have" "$(sql "$(workers 3)
CREATE TEMP TABLE c AS SELECT id FROM iceberg_cluster('$p') EXCEPT SELECT id FROM iceberg_cluster('$p', snapshot_from_id = $first);
CREATE TEMP TABLE s AS SELECT id FROM iceberg_scan('$p') EXCEPT SELECT id FROM iceberg_scan('$p', snapshot_from_id = $first);
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)), (SELECT count(*) FROM c) > 0;")" "0,0,true"

	# the optimizer plans with the rows of the snapshot that is read
	check "time travel: the row estimate is that of the snapshot" "$("$DUCKDB" -no-agent -c "EXPLAIN FROM iceberg_cluster('$p', snapshot_from_id = $first); EXPLAIN FROM iceberg_scan('$p', snapshot_from_id = $first); EXPLAIN FROM iceberg_cluster('$p');" 2>&1 | grep -o '~[0-9,]* rows' | paste -sd' ' -)" "~1,000 rows ~1,000 rows ~2,522 rows"

	# what cannot be read fails the way iceberg_scan fails
	local what err_c err_s
	for what in "snapshot_from_timestamp = TIMESTAMP '2020-01-01'" "snapshot_from_id = 42" "snapshot_from_id = $first, snapshot_from_timestamp = TIMESTAMP '$between'"; do
		err_c="$("$DUCKDB" -no-agent -c "$(workers 3) SELECT count(*) FROM iceberg_cluster('$p', $what);" 2>&1 | sed $'s/\x1b\\[[0-9;]*m//g' | grep -m1 'Error')"
		err_s="$("$DUCKDB" -no-agent -c "SELECT count(*) FROM iceberg_scan('$p', $what);" 2>&1 | sed $'s/\x1b\\[[0-9;]*m//g' | grep -m1 'Error')"
		check "time travel: $what fails like iceberg_scan: $err_c" "$([ -n "$err_c" ] && [ "$err_c" = "$err_s" ] && echo same)" "same"
	done
	echo "time travel: $n snapshot reads of 5 tables, cuts and runtime filters on an old snapshot, two versions in a query, errors"
}

# Whether the plan of a statement has a distributed scan / a single-node iceberg scan
has_gather() { "$DUCKDB" -no-agent -c "$(workers 3) EXPLAIN $1" 2>&1 | grep -c "SKEIN_GATHER"; }
has_scan() { "$DUCKDB" -no-agent -c "EXPLAIN $1" 2>&1 | grep -c "ICEBERG_SCAN"; }

# count(*) answered from the manifests: when the row counts there are exact (no delete file applies), nothing is
# read and nothing is distributed. iceberg decides when; the decision must be the one iceberg_scan gets.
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
CREATE TEMP TABLE c AS ${q//\{T\}/iceberg_cluster('$p')};
CREATE TEMP TABLE cuts AS SELECT coalesce(string_agg(kind, '+'), '') AS kinds FROM skein_last_cuts() WHERE kind <> 'order-dependent';
CREATE TEMP TABLE scans AS FROM skein_last_scans();
CREATE TEMP TABLE s AS ${q//\{T\}/iceberg_scan('$p')};
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)), (SELECT kinds FROM cuts),
  (SELECT count(DISTINCT node_id) FROM scans WHERE error IS NULL);")" "0,0,$cuts,3"
	done <<'CASES'
aggregate|pos_part|SELECT count(*) FROM {T}
aggregate|dv_v3|SELECT count(*) FROM {T}
aggregate|eq_part|SELECT count(*) FROM {T}
aggregate|addfiles_unpart|SELECT count(*) FROM {T}
aggregate|stats_full|SELECT count(*) FROM {T} WHERE id > 10
aggregate|stats_full|SELECT count(*), sum(id) FROM {T}
aggregate|stats_full|SELECT count(id) FROM {T}
aggregate|stats_full|SELECT id % 3 AS g, count(*) FROM {T} GROUP BY ALL
CASES

	# an old snapshot: the answer comes from that snapshot's manifests, or from a scan when it has deletes
	local first last
	first="$("$DUCKDB" -no-agent -csv -noheader -c "SELECT snapshot_id FROM iceberg_snapshots('$deleted') ORDER BY sequence_number LIMIT 1")"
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
# with more threads they are read ahead in the background. Always with in-process workers: the files a node opens
# are not in this process' log.
run_planning() {
	local p="$DB/addfiles_part" q
	while IFS= read -r q; do
		check "planning: a data file is read before the last manifest | $q" "$(sql "SET skein_local_workers = 2; SET threads = 1;
CALL enable_logging('FileSystem', storage = 'memory');
CREATE TEMP TABLE c AS ${q//\{T\}/iceberg_cluster('$p')};
CALL disable_logging();
CREATE TEMP TABLE opened AS SELECT timestamp AS ts, json_extract_string(message, '\$.path') AS path FROM duckdb_logs WHERE json_extract_string(message, '\$.op') = 'OPEN';
CREATE TEMP TABLE scans AS FROM skein_last_scans();
CREATE TEMP TABLE s AS ${q//\{T\}/iceberg_scan('$p')};
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)),
  (SELECT count(DISTINCT node_id) FROM scans WHERE error IS NULL),
  (SELECT count(DISTINCT path) FROM opened WHERE path LIKE '%/metadata/%.avro' AND path NOT LIKE '%/snap-%') > 1,
  (SELECT min(ts) FILTER (path LIKE '%/data/%') < max(ts) FILTER (path LIKE '%/metadata/%.avro' AND path NOT LIKE '%/snap-%') FROM opened);")" "0,0,2,true,true"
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
	done
	# a one-chunk buffer: the workers are held back and resumed all the time
	for round in 1 2 3 4 5 6 7 8 9 10; do
		for t in dv_v3 pos_part part_evo; do
			row="$(compare_query "$(workers 3) SET threads = 8; SET skein_gather_buffer_chunks = 1;" "FROM {T}" "$t")"
			IFS=, read -r srows crows only_s only_c splits planned wrows ran skipped report <<< "$row"
			check "backpressure $t round $round: $row" "$crows,$only_s,$only_c,$splits,$ran,$skipped" "$srows,0,0,$planned,3,0"
		done
	done
	echo "stress: 8 tables with deletes x 10 rounds, 2 workers, 8 threads, read-ahead 16; 3 tables x 10 rounds, buffer 1"
}

case "$WHAT" in
tables) run_tables ;;
splits) run_splits ;;
pushdown) run_pushdown ;;
cases) run_cases ;;
stress) run_stress ;;
agg) run_agg ;;
joins) run_joins ;;
timetravel) run_timetravel ;;
count) run_count ;;
planning) run_planning ;;
all)
	run_tables
	run_splits
	run_pushdown
	run_cases
	run_agg
	run_joins
	run_timetravel
	run_count
	run_planning
	run_stress
	;;
*)
	echo "unknown selection $WHAT" >&2
	exit 2
	;;
esac
echo "checks=$checks failures=$failures"
[ "$failures" = 0 ]
