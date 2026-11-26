#!/usr/bin/env bash
# The plans of the TPC-DS queries the exchanges of skein_stage_graph were measured on (stage-dag-issues.md): their
# EXPLAIN and what skein_last_cuts() says of them, per configuration. The planner only, no node is started.
#
#   test/bench/stage4a_plans.sh <out dir> [query number ...]
#
# Per query and configuration, <out dir>/q<n>.<config>.txt: the stages as the gather boxes of the EXPLAIN list them,
# then the notes. Configurations:
#   gate     skein_stage_graph on, its gate as it is by default
#   nogate   skein_stage_graph on, skein_stage_graph_gate off
# SKEIN_PLANS_SETTINGS is appended to the settings of both, e.g. "SET skein_exchange_elimination = 'on';".
#
# Environment:
#   SKEIN_PLANS_TPCDS    TPC-DS tables, default the SF1 ones of stage3_prereq.sh
#   SKEIN_PLANS_WORKERS  in-process workers, default 3
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$HERE/../storage.sh"
DUCKDB="${DUCKDB:-$SKEIN_RELEASE}"
OUT="${1:?usage: stage4a_plans.sh <out dir> [query number ...]}"
shift
QUERIES="${*:-2 5 14 51 54 58 70}"
DATA="${SKEIN_PLANS_TPCDS:-$SKEIN_STORAGE/test/bench/tpcds_sf1}"
WORKERS="${SKEIN_PLANS_WORKERS:-3}"
[ -x "$DUCKDB" ] || { echo "no build at $DUCKDB (make -f Makefile.static release)" >&2; exit 2; }
[ -d "$DATA" ] || { echo "no TPC-DS tables in $DATA" >&2; exit 2; }
mkdir -p "$OUT"
WORK="$(mktemp -d "$TMPDIR/stage4a_plans.XXXXXX")"
trap 'rm -rf "$WORK"' EXIT

views=""
for file in "$DATA"/*_0.parquet; do
	table="$(basename "$file" _0.parquet)"
	views+="CREATE VIEW $table AS FROM read_parquet('$DATA/${table}_[0-9]*.parquet');"
done
base="SET threads = 2; SET skein_local_workers = $WORKERS; SET skein_distribute_files = true;
SET skein_stage_graph = true; ${SKEIN_PLANS_SETTINGS:-}"

for nr in $QUERIES; do
	query="$("$DUCKDB" -no-agent -list -noheader -c "SELECT query FROM tpcds_queries() WHERE query_nr = $nr" |
		sed 's/;[[:space:]]*$//')"
	for config in gate nogate; do
		gate=""
		[ "$config" = nogate ] && gate="SET skein_stage_graph_gate = false;"
		printf '%s\n' "$base $gate $views" ".mode line" "EXPLAIN $query;" ".mode list" \
			"SELECT '@@' || kind || ': ' || detail FROM skein_last_cuts();" |
			"$DUCKDB" "${SKEIN_TEST_NODE_SESSION[@]}" -no-agent -noheader > "$WORK/explain" 2>&1
		{
			python3 -I "$HERE/explain_stages.py" "$WORK/explain"
			grep -E '(^|[^a-z])Error' "$WORK/explain" | head -3
			sed -n 's/^@@//p' "$WORK/explain" | grep -v -E '^(file-scan|broadcast): '
		} > "$OUT/q$nr.$config.txt"
		echo "q$nr $config: $(grep -c '^Stage [0-9]*:' "$OUT/q$nr.$config.txt") stages" >&2
	done
done
