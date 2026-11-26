#!/usr/bin/env bash
# What skein_exchange_elimination could save, before it changes any plan: each query runs with the setting 'report',
# which cuts as off and notes exchange-elidable for every exchange 'on' would not have (the scan and the stage that
# writes it). The rows those stages send (skein_last_scans().exchange_rows_out) are what 'on' would not move.
#
#   test/bench/stage4a_upper_bound.sh <tpcds|tpch> <sf> <data dir> [query number ...]
#
# Configurations, one line per query each:
#   default   the settings as they are (skein_shuffle_join on)
#   shuffle   no side of a join read in full by every worker (skein_broadcast_max_bytes = 1)
#   gate      skein_stage_graph on, its gate as it is
#   nogate    skein_stage_graph on, skein_stage_graph_gate off
# SKEIN_UB_CONFIGS picks some of them (default: all four).
#
# Appends to results/stage4a_upper_bound.tsv:
#   benchmark sf config query elidable elidable_rows exchange_rows error
# elidable: exchange-elidable notes; elidable_rows: the rows of their stages; exchange_rows: the rows of all stages.
# In-process workers (SKEIN_UB_WORKERS, default 3), threads 4, memory_limit 6GB: the session leaves the machine room.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$HERE/../storage.sh"
DUCKDB="${DUCKDB:-$SKEIN_RELEASE}"
BENCH="${1:?usage: stage4a_upper_bound.sh <tpcds|tpch> <sf> <data dir> [query number ...]}"
SF="${2:?scale factor}"
DATA="${3:?data dir}"
shift 3
case "$BENCH" in
tpcds) all="$(seq 1 99)" ;;
tpch) all="$(seq 1 22)" ;;
*) echo "unknown benchmark $BENCH" >&2; exit 2 ;;
esac
QUERIES="${*:-$all}"
CONFIGS="${SKEIN_UB_CONFIGS:-default shuffle gate nogate}"
WORKERS="${SKEIN_UB_WORKERS:-3}"
[ -x "$DUCKDB" ] || { echo "no build at $DUCKDB" >&2; exit 2; }
[ -d "$DATA" ] || { echo "no tables in $DATA" >&2; exit 2; }
RESULT="$HERE/results/stage4a_upper_bound.tsv"
mkdir -p "$HERE/results"
[ -f "$RESULT" ] || printf 'benchmark\tsf\tconfig\tquery\telidable\telidable_rows\texchange_rows\terror\n' > "$RESULT"
WORK="$(mktemp -d "$TMPDIR/stage4a_ub.XXXXXX")"
trap 'rm -rf "$WORK"' EXIT

views=""
for file in "$DATA"/*_0.parquet; do
	table="$(basename "$file" _0.parquet)"
	views+="CREATE VIEW $table AS FROM read_parquet('$DATA/${table}_[0-9]*.parquet');"
done
base="SET threads = 4; SET memory_limit = '6GB'; SET skein_local_workers = $WORKERS;
SET skein_distribute_files = true; SET skein_exchange_elimination = 'report';"

for nr in $QUERIES; do
	query="$("$DUCKDB" -no-agent -list -noheader -c "SELECT query FROM ${BENCH}_queries() WHERE query_nr = $nr" |
		sed 's/;[[:space:]]*$//')"
	for config in $CONFIGS; do
		case "$config" in
		default) extra="" ;;
		shuffle) extra="SET skein_broadcast_max_bytes = 1;" ;;
		gate) extra="SET skein_stage_graph = true;" ;;
		nogate) extra="SET skein_stage_graph = true; SET skein_stage_graph_gate = false;" ;;
		*) echo "unknown configuration $config" >&2; exit 2 ;;
		esac
		printf '%s\n' "$base $extra $views" ".mode trash" "$query;" ".mode list" "
WITH e AS (SELECT regexp_extract(detail, '^(\\S+) stage ([0-9]+):', 1) AS scan_id,
                  regexp_extract(detail, '^(\\S+) stage ([0-9]+):', 2)::BIGINT AS stage
           FROM skein_last_cuts() WHERE kind = 'exchange-elidable'),
     m AS (SELECT scan_id, stage, sum(exchange_rows_out) AS rows FROM skein_last_scans() GROUP BY ALL)
SELECT '@@' || (SELECT count(*) FROM e) || chr(9) ||
       (SELECT coalesce(sum(rows), 0) FROM m JOIN e USING (scan_id, stage)) || chr(9) ||
       (SELECT coalesce(sum(rows), 0) FROM m);" |
			"$DUCKDB" "${SKEIN_TEST_NODE_SESSION[@]}" -no-agent -noheader > "$WORK/out" 2>&1
		line="$(sed -n 's/^@@//p' "$WORK/out" | tail -1)"
		error="$(grep -m1 -E '(^|[^a-z])Error' "$WORK/out" | cut -c1-150)"
		[ -n "$line" ] || line=$'-\t-\t-'
		printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$BENCH" "$SF" "$config" "$nr" "$line" "${error:--}" | tee -a "$RESULT"
	done
done
