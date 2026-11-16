#!/usr/bin/env bash
# In-process distribution (skein_local_workers > 0): the planner cuts every iceberg_cluster scan chain out of the
# plan, N workers of the same process run the serialized sub-plan with the optimizer off, pull their splits from a
# shared FIFO scheduler and feed skein_gather. No network is involved. Every check compares with iceberg_scan.
#
#   run.sh [tables|pushdown|cases|stress|agg|all]
#
# With SKEIN_NODES=host:port,host:port the same checks run over the network: a check that asks for N workers uses
# the listed nodes first and in-process workers for the rest, so "3 workers" on two nodes is 2 remote + 1 local.
#
# tables    every table of the lake fixture, read in full, across workers x threads x read-ahead
# pushdown  the projection / filter cases of pushdown_cases.txt
# cases     cases.sql: queries with several scans, early termination, errors, statements that must stay local
# agg       agg_cases.txt: aggregates, DISTINCT, top-n and LIMIT above a scan; each case states where the planner
#           must cut. Runs with 1 and 3 workers, and once more with the plan verification settings on
# stress    tables with position deletes and deletion vectors, 8 threads, many executors active at once, repeated
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SKEIN="$(cd "$HERE/.." && cd .. && pwd)"
DUCKDB="${DUCKDB:-$SKEIN/build/release/duckdb}"
DB="$SKEIN/test/harness/lake/warehouse/db"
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
# rows the workers reported, workers that ran the scan, nodes that were left out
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
  (SELECT count(*) FROM skein_last_scans() WHERE error IS NULL), (SELECT count(*) FROM skein_last_scans() WHERE error IS NOT NULL);"
}

run_tables() {
	for workers in 1 3; do
		for threads in 1 8; do
			for readahead in 1 8; do
				for dir in "$DB"/*/; do
					t="$(basename "$dir")"
					row="$(compare_query "$(workers $workers) SET threads = $threads; SET skein_split_readahead = $readahead;" "FROM {T}" "$t")"
					IFS=, read -r srows crows only_s only_c splits planned wrows ran skipped <<< "$row"
					check "table $t workers=$workers threads=$threads readahead=$readahead: $row" \
						"$crows,$only_s,$only_c,$splits,$wrows,$ran,$skipped" "$srows,0,0,$planned,$srows,$workers,0"
				done
			done
		done
	done
	echo "tables: $(ls -d "$DB"/*/ | wc -l | tr -d " ") tables x workers {1,3} x threads {1,8} x read-ahead {1,8}"
}

run_pushdown() {
	local n=0
	while IFS='|' read -r t q; do
		case "$t" in '#'* | '') continue ;; esac
		n=$((n + 1))
		row="$(compare_query "$(workers 3)" "$q" "$t")"
		IFS=, read -r srows crows only_s only_c splits planned wrows ran skipped <<< "$row"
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
	local n=0 skipped_cases=0 big="$SKEIN/test/harness/lake/warehouse_big/db"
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
		for config in "1|" "3|" "3|SET threads = 1;" "3|SET debug_verify_serializer = true; SET debug_verify_column_bindings = true;"; do
			local w="${config%%|*}" extra="${config#*|}"
			row="$(sql "$(workers "$w") $extra $setup
CREATE MACRO r9(x) AS CASE WHEN x IS NULL OR x = 0 OR isinf(x) OR isnan(x) THEN x ELSE round(x, (8 - floor(log10(abs(x))))::INTEGER) END;
CREATE TEMP TABLE s AS $qs;
CREATE TEMP TABLE c AS $qc;
CREATE TEMP TABLE cuts AS SELECT coalesce(string_agg(kind, '+'), '') AS kinds FROM skein_last_cuts();
SELECT (SELECT count(*) FROM s), (SELECT count(*) FROM c),
  (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)),
  (SELECT kinds FROM cuts),
  (SELECT count(DISTINCT node_id) FROM skein_last_scans() WHERE error IS NULL), (SELECT count(*) FROM skein_last_scans() WHERE error IS NOT NULL);")"
			IFS=, read -r srows crows only_s only_c kinds ran skipped <<< "$row"
			if [ "$mode" = count ]; then
				only_s=0
				only_c=0
			fi
			check "agg $t workers=$w $extra$setup | $q: $row" "$crows,$only_s,$only_c,$kinds,$ran,$skipped" "$srows,0,0,$cuts,$w,0"
		done
	done < "$HERE/agg_cases.txt"
	check "agg: every case of the file ran" "$((n + skipped_cases))" "$(grep -c -v -e '^#' -e '^$' "$HERE/agg_cases.txt")"
	echo "agg: $n cases x 4 configurations ($skipped_cases skipped: no big warehouse)"
}

run_stress() {
	for round in 1 2 3 4 5 6 7 8 9 10; do
		for t in pos_part pos_part_file pos_unpart dv_v3 dv_v3_unpart dv_upgrade eq_unpart eq_part; do
			row="$(compare_query "$(workers 2) SET threads = 8; SET skein_split_readahead = 16;" "FROM {T}" "$t")"
			IFS=, read -r srows crows only_s only_c splits planned wrows ran skipped <<< "$row"
			check "stress $t round $round: $row" "$crows,$only_s,$only_c,$splits,$ran,$skipped" "$srows,0,0,$planned,2,0"
		done
	done
	# a one-chunk buffer: the workers are held back and resumed all the time
	for round in 1 2 3 4 5 6 7 8 9 10; do
		for t in dv_v3 pos_part part_evo; do
			row="$(compare_query "$(workers 3) SET threads = 8; SET skein_gather_buffer_chunks = 1;" "FROM {T}" "$t")"
			IFS=, read -r srows crows only_s only_c splits planned wrows ran skipped <<< "$row"
			check "backpressure $t round $round: $row" "$crows,$only_s,$only_c,$splits,$ran,$skipped" "$srows,0,0,$planned,3,0"
		done
	done
	echo "stress: 8 tables with deletes x 10 rounds, 2 workers, 8 threads, read-ahead 16; 3 tables x 10 rounds, buffer 1"
}

case "$WHAT" in
tables) run_tables ;;
pushdown) run_pushdown ;;
cases) run_cases ;;
stress) run_stress ;;
agg) run_agg ;;
all)
	run_tables
	run_pushdown
	run_cases
	run_agg
	run_stress
	;;
*)
	echo "unknown selection $WHAT" >&2
	exit 2
	;;
esac
echo "checks=$checks failures=$failures"
[ "$failures" = 0 ]
