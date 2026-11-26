#!/usr/bin/env bash
# What dropping rows before they are exchanged does to a query, on node processes of this machine: each query with
# skein_setop_local_distinct, skein_rank_prune and skein_union_all_pushdown all off and all on, on the same build,
# in the configuration exchange elimination was measured in (skein_stage_graph on, skein_exchange_elimination on).
#
#   test/bench/stage4b_effect.sh <tpcds|tpch|lineitem> <sf> <data dir> <config> [query ...]
#
# <data dir>: Parquet files <table>_<n>.parquet (stage3_prereq.sh, join_bench.sh). lineitem runs window_part,
# window_single, intersect and union of bench.py on the TPC-H tables of the data dir (its lineitem and orders);
# its queries are named, those of tpcds and tpch numbered. <config>:
#   gate      skein_stage_graph on, its gate as it is
#   nogate    skein_stage_graph on, skein_stage_graph_gate off
# Three nodes (SKEIN_EFF_THREADS threads, SKEIN_EFF_MEMORY each); the initiator is a session of its own process, not a
# node (as in the default setup), with as many threads and 1GB.
#
# Per query, the stages EXPLAIN lists are compared first: a query whose plan is the same with the settings on is not
# run (plan "same"). Otherwise each side runs the query once to warm up and SKEIN_EFF_REPS (3) times more:
# results/stage4b_effect.tsv gets a line with
#   off_s on_s on_over_off      the median seconds
#   off_mb on_mb                the initiator's peak resident set size
#   off_xrows on_xrows          the rows through exchanges between stages (exchange_rows_out), of the last run
#   distinct pruned pushdown    the notes setop-local-distinct, rank-pruned and union-all-pushdown with them on
#   off_stages on_stages        exchange_rows_out per stage that sends rows, "<graph>:<stage>=<rows>" (graph: the
#                               rank of the scan id), of the last run
# Lines of an earlier run for the same benchmark, scale factor, configuration and query are replaced.
#
# Environment: SKEIN_EFF_REPS, SKEIN_EFF_THREADS (2), SKEIN_EFF_MEMORY (2GB), SKEIN_EFF_PORT (47871 and the two after it).
# The nodes and the working directory go when the script ends, also when it fails or is interrupted.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$HERE/../storage.sh"
DUCKDB="${DUCKDB:-$SKEIN_RELEASE}"
BENCH="${1:?usage: stage4b_effect.sh <tpcds|tpch|lineitem> <sf> <data dir> <gate|nogate> [query ...]}"
SF="${2:?scale factor}"
DATA="$(cd "${3:?data dir}" && pwd)"
CONFIG="${4:?configuration}"
shift 4
case "$BENCH" in
tpcds) all="$(seq 1 99)" ;;
tpch) all="$(seq 1 22)" ;;
lineitem) all="window_part window_single intersect union" ;;
*) echo "unknown benchmark $BENCH" >&2; exit 2 ;;
esac
case "$CONFIG" in
gate) config_sql="SET skein_stage_graph = true;" ;;
nogate) config_sql="SET skein_stage_graph = true; SET skein_stage_graph_gate = false;" ;;
*) echo "unknown configuration $CONFIG" >&2; exit 2 ;;
esac
config_sql="$config_sql SET skein_exchange_elimination = 'on';"
QUERIES="${*:-$all}"
REPS="${SKEIN_EFF_REPS:-3}"
THREADS="${SKEIN_EFF_THREADS:-2}"
MEMORY="${SKEIN_EFF_MEMORY:-2GB}"
PORT="${SKEIN_EFF_PORT:-47871}"
NODES=3
[ -x "$DUCKDB" ] || { echo "no build at $DUCKDB" >&2; exit 2; }
if /usr/bin/time -l true > /dev/null 2>&1; then
	measure=(/usr/bin/time -l)
	rss_mb() { awk '/maximum resident set size/ { printf "%.0f", $1 / 1048576 }' "$1"; }
else
	measure=(/usr/bin/time -v)
	rss_mb() { awk -F': ' '/Maximum resident set size/ { printf "%.0f", $2 / 1024 }' "$1"; }
fi
ports=()
for i in $(seq 0 $((NODES - 1))); do ports+=($((PORT + i))); done
WORK="$SKEIN_STORAGE/test/bench/stage4b_effect_$$"
export SKEIN_CLUSTER_DIR="$WORK/nodes"
limits="SET threads = $THREADS; SET temp_directory = '$WORK/tmp';"
cleanup() {
	trap - EXIT INT TERM
	"$HERE/../cluster/cluster.sh" stop "${ports[@]}" > /dev/null 2>&1
	rm -rf "$WORK"
}
trap cleanup EXIT
trap 'echo "interrupted" >&2; exit 130' INT TERM
mkdir -p "$WORK/tmp" "$WORK/cells" "$HERE/results"

views=""
for file in "$DATA"/*_0.parquet; do
	table="$(basename "$file" _0.parquet)"
	views="$views CREATE VIEW $table AS FROM read_parquet('$DATA/${table}_[0-9]*.parquet');"
done
SKEIN_NODE_SQL="$limits SET memory_limit = '$MEMORY';" "$HERE/../cluster/cluster.sh" start "${ports[@]}" > /dev/null || exit 1
nodes="$("$HERE/../cluster/cluster.sh" nodes "${ports[@]}")"
session() { # <off|on>
	local value=false
	[ "$1" = off ] || value=true
	echo "$limits SET memory_limit = '1GB'; SET GLOBAL skein_port = 0; SET skein_cluster_nodes = '$nodes';"
	echo "SET skein_distribute_files = true; $config_sql SET skein_setop_local_distinct = $value;"
	echo "SET skein_rank_prune = $value; SET skein_union_all_pushdown = $value; $views"
}
query_text() {
	if [ "$BENCH" = lineitem ]; then
		python3 -I -c 'import sys; sys.path.insert(0, sys.argv[1]); import bench
print(" ".join(bench.STAGE_QUERIES[sys.argv[2]].format(T="lineitem", orders="orders").split()))' "$HERE" "$1"
		return
	fi
	"$DUCKDB" -no-agent -list -noheader -c "SELECT query FROM ${BENCH}_queries() WHERE query_nr = $1" |
		sed 's/;[[:space:]]*$//'
}
# stages <off|on> <query> <out>: the stages EXPLAIN lists
stages() {
	{ session "$1"; echo ".mode line"; echo "EXPLAIN $2;"; } |
		"$DUCKDB" "${SKEIN_TEST_NODE_SESSION[@]}" -no-agent -noheader > "$3.explain" 2>&1
	python3 -I "$HERE/explain_stages.py" "$3.explain" | grep -v -E '^~[0-9,]+ rows$'
}
# run <off|on> <query> <out>: "seconds mb xrows distinct pruned pushdown stages", or nothing when it failed
run() {
	{
		session "$1"
		echo ".mode trash"
		echo "$2;"
		echo ".timer on"
		for _ in $(seq 1 "$REPS"); do echo "$2;"; done
		echo ".timer off"
		echo ".mode list"
		echo "SELECT '@@x ' || coalesce(sum(exchange_rows_out), 0) FROM skein_last_scans();"
		echo "SELECT '@@notes ' || count(*) FILTER (kind = 'setop-local-distinct') || ' '
			|| count(*) FILTER (kind = 'rank-pruned') || ' ' || count(*) FILTER (kind = 'union-all-pushdown')
			FROM skein_last_cuts();"
		echo "SELECT '@@stages ' || coalesce(string_agg(graph || ':' || stage || '=' || out, ',' ORDER BY graph, stage), '-')
			FROM (SELECT dense_rank() OVER (ORDER BY scan_id) AS graph, stage, sum(exchange_rows_out) AS out
			FROM skein_last_scans() GROUP BY scan_id, stage HAVING sum(exchange_rows_out) > 0);"
	} > "$3.sql"
	"${measure[@]}" "$DUCKDB" "${SKEIN_TEST_NODE_SESSION[@]}" -no-agent -noheader < "$3.sql" > "$3.out" 2> "$3.err"
	if grep -qE '(^|[^a-z])Error:' "$3.out" "$3.err" || [ "$(grep -c 'Run Time (s)' "$3.out")" != "$REPS" ]; then
		grep -hE 'Error' "$3.out" "$3.err" | head -2 | cut -c1-300 | sed "s|^|$(basename "$3"): |" >&2
		return 1
	fi
	local seconds
	seconds="$(grep -oE 'Run Time \(s\): real [0-9.]+' "$3.out" | awk '{ print $5 }' | sort -g |
		awk '{ t[NR] = $1 } END { if (NR % 2) print t[(NR + 1) / 2]; else printf "%.3f\n", (t[NR / 2] + t[NR / 2 + 1]) / 2 }')"
	echo "$seconds $(rss_mb "$3.err") $(sed -n 's/^@@x //p' "$3.out") $(sed -n 's/^@@notes //p' "$3.out")" \
		"$(sed -n 's/^@@stages //p' "$3.out")"
}

result="$HERE/results/stage4b_effect.tsv"
header="benchmark	sf	config	query	plan	off_s	on_s	on_over_off	off_mb	on_mb	off_xrows	on_xrows	distinct	pruned	pushdown	off_stages	on_stages"
: > "$WORK/lines.tsv"
for name in $QUERIES; do
	query="$(query_text "$name")"
	label="$name"
	[ "$BENCH" = lineitem ] || label="q$name"
	cell="$WORK/cells/$label"
	if [ "$(stages off "$query" "$cell.off")" = "$(stages on "$query" "$cell.on")" ]; then
		printf '%s\t%s\t%s\t%s\tsame\t-\t-\t-\t-\t-\t-\t-\t0\t0\t0\t-\t-\n' "$BENCH" "$SF" "$CONFIG" "$label" |
			tee -a "$WORK/lines.tsv"
		continue
	fi
	off="$(run off "$query" "$cell.off")" || off="error error error 0 0 0 -"
	on="$(run on "$query" "$cell.on")" || on="error error error 0 0 0 -"
	read -r off_s off_mb off_x _ _ _ off_stages <<< "$off"
	read -r on_s on_mb on_x distinct pruned pushdown on_stages <<< "$on"
	ratio="$(awk -v a="$on_s" -v b="$off_s" 'BEGIN { if (b + 0 > 0) printf "%.3f", a / b; else print "-" }')"
	printf '%s\t%s\t%s\t%s\tdiff\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$BENCH" "$SF" "$CONFIG" "$label" \
		"$off_s" "$on_s" "$ratio" "$off_mb" "$on_mb" "$off_x" "$on_x" "$distinct" "$pruned" "$pushdown" \
		"$off_stages" "$on_stages" | tee -a "$WORK/lines.tsv"
done
{
	echo "$header"
	[ ! -f "$result" ] || awk -F'\t' 'NR == FNR { done[$1 FS $2 FS $3 FS $4] = 1; next }
		FNR > 1 && !(($1 FS $2 FS $3 FS $4) in done)' "$WORK/lines.tsv" "$result"
	cat "$WORK/lines.tsv"
} > "$WORK/all.tsv"
mv "$WORK/all.tsv" "$result"
