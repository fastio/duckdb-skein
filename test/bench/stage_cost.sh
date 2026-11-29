#!/usr/bin/env bash
# How long starting a stage on a worker takes, step by step (the start_*_us columns of skein_last_scans()), for a
# scan of one stage and a shuffled join of three, with in-process workers.
#
#   test/bench/stage_cost.sh [label]
#
# skein_local_workers = 3, threads = 2; each shape runs once to warm up and SKEIN_COST_REPS (20) times more, with
# skein_connection_pool_size at its default and at 0 (every stage gets a new connection). results/stage_cost.tsv gets
# a line per label, shape and pool size with the median over every stage of every worker of every run of
#   connect_us session_us plan_us join_filter_us physical_us exec_us
# Lines of an earlier run with the same label, shape and pool size are replaced.
#
# DUCKDB: the binary (default: the release build); SKEIN_LOAD: an extension file it loads first, for a build that does
# not link skein in.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
DUCKDB="${DUCKDB:-$ROOT/build/release/duckdb}"
REPS="${SKEIN_COST_REPS:-20}"
LABEL="${1:-$(git -C "$ROOT" rev-parse --short HEAD)}"
OUT="$HERE/results/stage_cost.tsv"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

load=""
if [ -n "${SKEIN_LOAD:-}" ]; then
	load="LOAD '$SKEIN_LOAD';"
fi

run() {
	local shape="$1" pool="$2" query="$3"
	{
		echo "$load LOAD parquet;"
		echo "SET threads = 2;"
		echo "COPY (SELECT i AS k, i * 3 AS v FROM range(200000) r(i)) TO '$WORK/p0.parquet';"
		echo "COPY (SELECT i AS k, i * 3 AS v FROM range(200000, 400000) r(i)) TO '$WORK/p1.parquet';"
		echo "COPY (SELECT i * 7 AS k FROM range(5000) r(i)) TO '$WORK/b0.parquet';"
		echo "COPY (SELECT i * 7 AS k FROM range(5000, 10000) r(i)) TO '$WORK/b1.parquet';"
		echo "CREATE VIEW probe AS FROM read_parquet('$WORK/p*.parquet');"
		echo "CREATE VIEW build AS FROM read_parquet('$WORK/b*.parquet');"
		echo "SET skein_local_workers = 3; SET skein_stage_graph = true; SET skein_stage_graph_gate = false;"
		echo "SET skein_broadcast_max_bytes = 0;"
		[ "$pool" = default ] || echo "SET GLOBAL skein_connection_pool_size = $pool;"
		echo "CREATE TEMP TABLE times AS SELECT * FROM (SELECT 0 AS run) WHERE false;"
		echo "$query;"
		for rep in $(seq 1 "$REPS"); do
			echo "$query;"
			echo "CREATE OR REPLACE TEMP TABLE times AS FROM times UNION ALL BY NAME"
			echo "  SELECT $rep AS run, start_connect_us, start_session_us, start_plan_us, start_join_filter_us,"
			echo "  start_physical_us, start_exec_us FROM skein_last_scans() WHERE start_connect_us IS NOT NULL;"
		done
		echo "COPY (SELECT '$LABEL', '$shape', '$pool', median(start_connect_us), median(start_session_us),"
		echo "  median(start_plan_us), median(start_join_filter_us), median(start_physical_us), median(start_exec_us)"
		echo "  FROM times) TO '$WORK/line.tsv' (HEADER false, DELIMITER '\t');"
	} | "$DUCKDB" -no-agent -unsigned >/dev/null
	cat "$WORK/line.tsv"
}

lines=""
for pool in default 0; do
	lines+="$(run scan1 "$pool" "SELECT count(*) FROM probe WHERE v % 2 = 0")"$'\n'
	lines+="$(run shuffle3 "$pool" "SELECT count(*) FROM probe p JOIN build b ON p.k = b.k")"$'\n'
done

header=$'label\tshape\tpool\tconnect_us\tsession_us\tplan_us\tjoin_filter_us\tphysical_us\texec_us'
{
	echo "$header"
	if [ -f "$OUT" ]; then
		tail -n +2 "$OUT" | awk -F'\t' -v label="$LABEL" '$1 != label'
	fi
	printf '%s' "$lines"
} >"$OUT.new"
mv "$OUT.new" "$OUT"
printf '%s\n%s' "$header" "$lines"
