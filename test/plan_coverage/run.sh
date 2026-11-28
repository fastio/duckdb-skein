#!/usr/bin/env bash
# Plan coverage on TPC-H / TPC-DS: where the planner cuts each query, why it does not split an aggregate, and
# whether the distributed result equals the single-node one. The tables are Iceberg tables behind views, so the
# benchmark queries run unchanged (generate them with test/harness/lake/gen_tpc.sh).
#
#   run.sh <tpch|tpcds>            print one line per query and a summary
#   run.sh <tpch|tpcds> --save     also store the per-query lines as baseline/<benchmark>.tsv
#   run.sh <tpch|tpcds> --check    fail when a line differs from the baseline or a result differs
#   run.sh <tpch|tpcds> [--save|--check] --shuffle
#                                  the same with no side of a join small enough to be read in full by every worker
#                                  (SET skein_broadcast_max_bytes = 1), so that every join the workers can shuffle
#                                  is shuffled; the baseline is baseline/<benchmark>_shuffle.tsv
#   run.sh --selftest-order        compare results put out of order on purpose: the order check must find them,
#                                  and must accept rows that only swap places with their ties
#
# The run sets skein_stage_graph, skein_stage_graph_gate, skein_exchange_elimination, skein_shuffle_aggregate and
# what drops rows before they are exchanged (skein_setop_local_distinct, skein_rank_prune, skein_union_all_pushdown)
# itself, to their defaults unless a variable below says otherwise. SKEIN_DEFAULTS=old starts from what they were
# before the stage graph was on by default (all off), against baseline/<benchmark>[_shuffle]_old.tsv and its metrics
# and variable files. From either start:
#   SKEIN_STAGE_GRAPH=off|on, SKEIN_STAGE_GRAPH_GATE=off|on, SKEIN_EXCHANGE_ELIMINATION=off|report|on,
#   SKEIN_SHUFFLE_AGGREGATE=off|on and SKEIN_REDUCE_ROWS=off|on (the three settings that drop rows) set one of them.
# With what drops rows and skein_shuffle_aggregate off, a run that is not one of the two starts has the baselines it
# had before: baseline/<benchmark>[_shuffle] followed by _stage_graph (and _nogate with the gate off) with the stage
# graph on, and by _elim with skein_exchange_elimination 'on'. 'report' cuts as 'off' does and is checked against
# the same baselines (its exchange-elidable notes are left out). Any other run has no baseline.
# SKEIN_BROADCAST_EXCHANGE=on runs either configuration with skein_broadcast_exchange on and SKEIN_ORDERED_GATHER=on
# with skein_ordered_gather on; neither has a baseline.
# A run without a baseline refuses --save, and --check only fails when a result or an order differs.
#
# Per query: number, rows, rows only in the single-node result, rows only in the distributed result, the cuts
# (kind x count), the reasons aggregates were not split, and the gathers: the distributed scans whose rows came back
# to this node (one when the statement ran as one graph). A baseline stored without that column, as those of the
# configurations other than the defaults are, is compared without it. A result is compared as a multiset of rows with DOUBLE
# values rounded to 9 significant digits; SKEIN_NODES=host:port,... runs the workers over the network.
#
# A query that ends in ORDER BY also has the order of its rows compared (order_check.sql): grouped by its sort
# keys, the groups must come in the same order with the same rows in each. Rows out of place are printed as
# "order: query <n>: ..." after the query's line, which stays as it is; such a query fails the run.
#
# What the workers did in the distributed run goes to a second table, baseline/<baseline>_metrics.tsv with --save,
# a line per query under a header: sums over the rows of skein_last_scans() (returned_rows and returned_bytes are
# its rows and bytes), and max_node_read_bytes, the most bytes one node read. --check fails when a column in
# DETERMINISTIC differs from the baseline, except for the queries listed in baseline/<baseline>_variable.txt (a
# number per line): their scans may stop early, and what such a scan read is not counted. A difference in another
# column, which changes with which worker took which split and where its chunks end, is printed only.
# SKEIN_METRICS_OUT=<file> keeps that table of the run, whatever the action.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SKEIN="$(cd "$HERE/../.." && pwd)"
source "$SKEIN/test/storage.sh"
DUCKDB="${DUCKDB:-$SKEIN_RELEASE}"

# order_session <query>: the SQL that sets what order_check.sql reads, but s and c
order_session() {
	local quote="'"
	local text="${1//$quote/$quote$quote}"
	cat <<SQL
CREATE MACRO r9(x) AS CASE WHEN x IS NULL OR x = 0 OR isinf(x) OR isnan(x) THEN x ELSE round(x, (8 - floor(log10(abs(x))))::INTEGER) END;
CREATE MACRO norm(x) AS CASE WHEN typeof(x) IN ('DOUBLE', 'FLOAT') THEN r9(TRY_CAST(x::VARCHAR AS DOUBLE))::VARCHAR ELSE x::VARCHAR END;
SET VARIABLE order_query = '$text';
SQL
}

# Each case is a query, the rows it is compared with (c, made from its own result s) and whether the check must
# find rows out of place. The table has more rows than a chunk and ties on k.
selftest_order() {
	local failed=0 name query reorder expected found
	while IFS='|' read -r name query reorder expected; do
		found="$("$DUCKDB" -no-agent -list -noheader <<SQL 2>&1 | tail -1
CREATE TABLE t AS SELECT i % 7 AS k, i AS v, CASE WHEN i % 5 = 0 THEN NULL ELSE i / 3 END AS d, 'w' || (i % 11) AS w
FROM range(5000) r(i);
$(order_session "$query")
CREATE TEMP TABLE s AS $query;
CREATE TEMP TABLE c AS $reorder;
.read $HERE/order_check.sql
SELECT out_of_place FROM order_check;
SQL
)"
		case "$expected:$found" in
		found:[1-9]* | none:0) echo "order: $name: $found rows out of place (expected: $expected)" ;;
		*)
			echo "order: $name: expected $expected, got: $found"
			failed=1
			;;
		esac
	done <<'CASES'
shuffled|SELECT k, v FROM t ORDER BY k|FROM s ORDER BY hash(rowid)|found
ties swapped|SELECT k, v FROM t ORDER BY k|FROM s ORDER BY k, hash(v)|none
reversed DESC|SELECT k, v FROM t ORDER BY k DESC, v|FROM s ORDER BY k, v DESC|found
NULLS FIRST as LAST|SELECT d, v FROM t ORDER BY d NULLS FIRST, v|FROM s ORDER BY d NULLS LAST, v|found
position and expression|SELECT k + 1, w, v FROM t ORDER BY k + 1, 2, v|FROM s ORDER BY 1, 2 DESC, 3|found
ties of a key not returned|SELECT w FROM t ORDER BY k, w|FROM s ORDER BY w|none
top-n|SELECT k, v FROM t ORDER BY v DESC LIMIT 3000 OFFSET 10|FROM s ORDER BY hash(v)|found
CASES
	return $failed
}

if [ "${1:-}" = --selftest-order ]; then
	selftest_order
	exit $?
fi

BENCH="${1:?usage: run.sh <tpch|tpcds> [--save|--check] [--shuffle] | --selftest-order}"
shift
ACTION=""
BASELINE="$BENCH"
settings=""
for arg in "$@"; do
	case "$arg" in
	--save | --check) ACTION="$arg" ;;
	--shuffle)
		BASELINE="${BENCH}_shuffle"
		settings="SET skein_broadcast_max_bytes = 1;"
		;;
	*) echo "unknown argument $arg" >&2; exit 2 ;;
	esac
done
has_baseline=1
no_baseline() { # the variable that leaves the run without a baseline
	[ "$ACTION" != --save ] || { echo "$1 has no baseline to save" >&2; exit 2; }
	has_baseline=0
}
case "${SKEIN_BROADCAST_EXCHANGE:-off}" in
off) ;;
on)
	no_baseline SKEIN_BROADCAST_EXCHANGE=on
	settings="$settings SET skein_broadcast_exchange = true;"
	;;
*) echo "SKEIN_BROADCAST_EXCHANGE is off or on" >&2; exit 2 ;;
esac
case "${SKEIN_ORDERED_GATHER:-off}" in
off) ;;
on)
	no_baseline SKEIN_ORDERED_GATHER=on
	settings="$settings SET skein_ordered_gather = true;"
	;;
*) echo "SKEIN_ORDERED_GATHER is off or on" >&2; exit 2 ;;
esac
case "${SKEIN_DEFAULTS:-new}" in
new) stage_graph=on elimination=on reduce_rows=on shuffle_aggregate=on ;;
old) stage_graph=off elimination=off reduce_rows=off shuffle_aggregate=off ;;
*) echo "SKEIN_DEFAULTS is new or old" >&2; exit 2 ;;
esac
stage_graph="${SKEIN_STAGE_GRAPH:-$stage_graph}"
gate="${SKEIN_STAGE_GRAPH_GATE:-on}"
elimination="${SKEIN_EXCHANGE_ELIMINATION:-$elimination}"
reduce_rows="${SKEIN_REDUCE_ROWS:-$reduce_rows}"
shuffle_aggregate="${SKEIN_SHUFFLE_AGGREGATE:-$shuffle_aggregate}"
case "$stage_graph" in
on) settings="$settings SET skein_stage_graph = true;" ;;
off) settings="$settings SET skein_stage_graph = false;" ;;
*) echo "SKEIN_STAGE_GRAPH is off or on" >&2; exit 2 ;;
esac
case "$gate" in
on) settings="$settings SET skein_stage_graph_gate = true;" ;;
off)
	[ "$stage_graph" = on ] || { echo "SKEIN_STAGE_GRAPH_GATE=off needs the stage graph on" >&2; exit 2; }
	settings="$settings SET skein_stage_graph_gate = false;"
	;;
*) echo "SKEIN_STAGE_GRAPH_GATE is on or off" >&2; exit 2 ;;
esac
case "$elimination" in
off | report | on) settings="$settings SET skein_exchange_elimination = '$elimination';" ;;
*) echo "SKEIN_EXCHANGE_ELIMINATION is off, report or on" >&2; exit 2 ;;
esac
case "$reduce_rows" in
on | off)
	value=true
	[ "$reduce_rows" = on ] || value=false
	settings="$settings SET skein_setop_local_distinct = $value; SET skein_rank_prune = $value;"
	settings="$settings SET skein_union_all_pushdown = $value;"
	;;
*) echo "SKEIN_REDUCE_ROWS is off or on" >&2; exit 2 ;;
esac
case "$shuffle_aggregate" in
off | on) settings="$settings SET skein_shuffle_aggregate = '$shuffle_aggregate';" ;;
*) echo "SKEIN_SHUFFLE_AGGREGATE is off or on" >&2; exit 2 ;;
esac
if [ "$stage_graph:$gate:$elimination:$reduce_rows:$shuffle_aggregate" = on:on:on:on:on ]; then
	:
elif [ "$stage_graph:$elimination:$reduce_rows:$shuffle_aggregate" = off:off:off:off ]; then
	BASELINE="${BASELINE}_old"
elif [ "$reduce_rows:$shuffle_aggregate" != off:off ]; then
	no_baseline "SKEIN_REDUCE_ROWS=$reduce_rows SKEIN_SHUFFLE_AGGREGATE=$shuffle_aggregate with these settings"
else
	[ "$stage_graph" = off ] || BASELINE="${BASELINE}_stage_graph"
	[ "$gate" = on ] || BASELINE="${BASELINE}_nogate"
	[ "$elimination" != on ] || BASELINE="${BASELINE}_elim"
fi
DB="$SKEIN_LAKE/warehouse_$BENCH/db"
[ -d "$DB" ] || { echo "no tables at $DB; generate them with test/harness/lake/gen_tpc.sh $BENCH" >&2; exit 2; }
case "$BENCH" in
tpch) count=22 ;;
tpcds) count=99 ;;
*) echo "unknown benchmark $BENCH" >&2; exit 2 ;;
esac
if [ -n "${SKEIN_NODES:-}" ]; then
	# (every node of a cluster listens, this one too)
	workers="SET GLOBAL skein_port = 0; SET skein_cluster_nodes = '$SKEIN_NODES';"
else
	workers="SET skein_local_workers = 3;"
fi

views() { # schema, scan function
	echo "CREATE SCHEMA $1; USE $1;"
	for dir in "$DB"/*/; do
		echo "CREATE VIEW $(basename "$dir") AS FROM $2('${dir%/}');"
	done
}

METRICS="query returned_rows returned_bytes read_rows read_bytes max_node_read_bytes scan_rows_out exchange_rows_out exchange_bytes_out"
DETERMINISTIC="read_rows read_bytes scan_rows_out exchange_rows_out"

out="$(mktemp)"
out_metrics="$(mktemp)"
out_order="$(mktemp)"
trap 'rm -f "$out" "$out_metrics" "$out_order"' EXIT
echo "$METRICS" | tr ' ' '\t' > "$out_metrics"
for nr in $(seq 1 "$count"); do
	query="$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -list -noheader -c "SELECT query FROM ${BENCH}_queries() WHERE query_nr = $nr" | sed 's/;[[:space:]]*$//')"
	row="$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -list -separator $'\t' -noheader <<SQL 2>&1 | sed $'s/\x1b\\[[0-9;]*m//g' | grep -v '^$' | tail -1
$workers
$settings
$(order_session "$query")
$(views ref iceberg_scan)
CREATE TEMP TABLE s AS $query;
$(views dist iceberg_cluster)
CREATE TEMP TABLE c AS $query;
CREATE TEMP TABLE m AS FROM skein_last_scans();
CREATE TEMP TABLE cuts AS FROM skein_last_cuts() WHERE kind NOT IN ('order-dependent', 'exchange-elidable');
CREATE TEMP TABLE sr AS SELECT norm(COLUMNS(*)) FROM s;
CREATE TEMP TABLE cr AS SELECT norm(COLUMNS(*)) FROM c;
.read $HERE/order_check.sql
SELECT (SELECT count(*) FROM s),
  (SELECT count(*) FROM (FROM sr EXCEPT ALL FROM cr)), (SELECT count(*) FROM (FROM cr EXCEPT ALL FROM sr)),
  coalesce((SELECT string_agg(kind || ' x' || n, ', ' ORDER BY kind) FROM (SELECT kind, count(*) AS n FROM cuts WHERE kind NOT LIKE 'no-%' GROUP BY kind)), '-'),
  coalesce((SELECT string_agg(detail || ' x' || n, '; ' ORDER BY detail) FROM (SELECT detail, count(*) AS n FROM cuts WHERE kind LIKE 'no-%' GROUP BY detail)), '-'),
  (SELECT coalesce(sum(rows), 0) FROM m), (SELECT coalesce(sum(bytes), 0) FROM m),
  (SELECT coalesce(sum(read_rows), 0) FROM m), (SELECT coalesce(sum(read_bytes), 0) FROM m),
  (SELECT coalesce(max(b), 0) FROM (SELECT sum(read_bytes) AS b FROM m GROUP BY node_id)),
  (SELECT coalesce(sum(scan_rows_out), 0) FROM m), (SELECT coalesce(sum(exchange_rows_out), 0) FROM m),
  (SELECT coalesce(sum(exchange_bytes_out), 0) FROM m),
  (SELECT count(DISTINCT scan_id) FROM m),
  (SELECT coalesce(out_of_place::VARCHAR, '-') || chr(9) || checked || chr(9) || keys FROM order_check);
SQL
)"
	if [ "$(printf '%s\n' "$row" | awk -F'\t' '{ print NF }')" = 17 ]; then
		printf '%s\t%s\n' "$nr" "$(printf '%s\n' "$row" | cut -f1-5,14)" | tee -a "$out"
		printf '%s\t%s\n' "$nr" "$(printf '%s\n' "$row" | cut -f6-13)" >> "$out_metrics"
		printf '%s\t%s\n' "$nr" "$(printf '%s\n' "$row" | cut -f15-)" >> "$out_order"
		order="$(printf '%s\n' "$row" | cut -f15-)"
		case "$order" in
		-* | 0$'\t'*) ;;
		*) printf 'order: query %s: %s rows out of place (sort keys checked: %s of %s)\n' "$nr" $order ;;
		esac
	else
		printf '%s\t%s\n' "$nr" "$row" | tee -a "$out"
		printf '%s\terror\n' "$nr" >> "$out_metrics"
	fi
done

echo
echo "queries: $count"
echo "results that differ: $(awk -F'\t' '$3 != 0 || $4 != 0 || NF < 6' "$out" | wc -l | tr -d ' ')"
awk -F'\t' '$2 != "-" { n++; if ($3 == $4) all++; else if ($3 > 0) some++; else none++ }
	END { printf "queries ending in ORDER BY: %d (sort keys checked: all %d, some %d, none %d)\n", n, all, some, none }' "$out_order"
echo "orders that differ: $(awk -F'\t' '$2 != "-" && $2 != 0' "$out_order" | wc -l | tr -d ' ')"
echo "cuts by kind:"
cut -f5 "$out" | tr ',' '\n' | sed 's/^ *//' | awk '$1 != "-" && NF == 2 { sub("x", "", $2); n[$1] += $2 } END { for (k in n) printf "  %-20s %d\n", k, n[k] }' | sort
echo "statements by gathers:"
awk -F'\t' 'NF >= 7 { n[$7]++ } END { for (g in n) printf "  %4d  %s\n", n[g], g }' "$out" | sort -k2 -n
echo "aggregates not split, by reason:"
cut -f6 "$out" | tr ';' '\n' | sed 's/^ *//' | awk '$0 != "-" && $0 != "" { c = $NF; sub("x", "", c); sub(/ x[0-9]+$/, ""); n[$0] += c } END { for (k in n) printf "  %4d  %s\n", n[k], k }' | sort -rn

[ -z "${SKEIN_METRICS_OUT:-}" ] || cp "$out_metrics" "$SKEIN_METRICS_OUT"

status=0
[ "$(awk -F'\t' '$3 != 0 || $4 != 0 || NF < 6' "$out" | wc -l | tr -d ' ')" = 0 ] || status=1
[ "$(awk -F'\t' '$2 != "-" && $2 != 0' "$out_order" | wc -l | tr -d ' ')" = 0 ] || status=1
# compare_metrics <baseline> <variable queries> <run>: prints every cell that differs, fails when one of
# DETERMINISTIC does in a query the second file does not list
compare_metrics() {
	awk -F'\t' -v deterministic="$DETERMINISTIC" '
		BEGIN { n = split(deterministic, d, " "); for (i = 1; i <= n; i++) checked[d[i]] = 1 }
		FILENAME == ARGV[2] { if ($1 != "") variable[$1] = 1; next }
		FILENAME == ARGV[1] && FNR == 1 { header = $0; for (i = 1; i <= NF; i++) name[i] = $i; next }
		FILENAME == ARGV[1] { base[FNR] = $0; lines = FNR; next }
		FNR == 1 { if ($0 != header) { print "metrics: the columns differ: " $0; failed = 1 } next }
		{
			if (!(FNR in base)) { print "metrics: line " FNR " is not in the baseline: " $0; failed = 1; next }
			nb = split(base[FNR], b, "\t")
			if (nb != NF || b[1] != $1) { print "metrics: query " $1 ": " base[FNR] " -> " $0; failed = 1; next }
			for (i = 2; i <= NF; i++) {
				if (b[i] == $i) continue
				compared = (name[i] in checked) && !($1 in variable)
				note = !(name[i] in checked) ? " (not compared)" : ($1 in variable) ? " (variable query)" : ""
				printf "metrics: query %s %s: %s -> %s%s\n", $1, name[i], b[i], $i, note
				if (compared) failed = 1
			}
		}
		END {
			if (FNR < lines) { print "metrics: the run has " FNR " lines, the baseline " lines; failed = 1 }
			exit failed
		}' "$1" "$2" "$3"
}

case "$ACTION" in
--save)
	cp "$out" "$HERE/baseline/$BASELINE.tsv"
	cp "$out_metrics" "$HERE/baseline/${BASELINE}_metrics.tsv"
	;;
--check)
	if [ "$has_baseline" = 1 ]; then
		# (a baseline stored before the gathers column is compared without it)
		columns="$(awk -F'\t' 'NR == 1 { print NF }' "$HERE/baseline/$BASELINE.tsv")"
		diff "$HERE/baseline/$BASELINE.tsv" <(cut -f1-"${columns:-7}" "$out") || status=1
		variable="$HERE/baseline/${BASELINE}_variable.txt"
		[ -f "$variable" ] || variable=/dev/null
		compare_metrics "$HERE/baseline/${BASELINE}_metrics.tsv" "$variable" "$out_metrics" || status=1
	fi
	;;
esac
exit $status
