#!/usr/bin/env bash
# What runtime filters across stages do to a query, on node processes of this machine: each query in a list of
# configurations, one after the other, so that the configurations of a query run close in time.
#
#   test/bench/stage5_effect.sh <tpcds|tpch> <sf> <data dir> <config>[,<config> ...] [query ...]
#
# <data dir>: Parquet files <table>_<n>.parquet (stage3_prereq.sh, join_bench.sh). With SKEIN_EFF_ROW_GROUP_ROWS (e.g.
# 8192) the queries read a copy of it whose files have row groups of that many rows instead, so that a scan has
# row groups its filters can skip: <data dir>_rg<rows> next to it, written by the first run that asks for it and
# kept for the next. A configuration is a base and
# optionally "+w<ms>" (skein_runtime_filter_wait_ms) and "+b<rows>" (skein_runtime_filter_max_build_rows, 0 for
# whatever the size), e.g. g0r1+w100+b0. SKEIN_EFF_WAITS (e.g. 1000,200,50,20) runs each configuration once per
# wait of the list, as if "+w<ms>" were added to it. The bases:
#   off       skein_stage_graph off: the default configuration
#   g<G>r<R>  skein_stage_graph on with what 4a and 4b added (skein_exchange_elimination on, skein_rank_prune,
#             skein_setop_local_distinct and skein_union_all_pushdown on); its gate on (G = 1) or off (0),
#             skein_runtime_filters on (R = 1) or off (0)
#   sh<J>     g0r1 with skein_broadcast_max_bytes = 1 (every join the workers can shuffle is shuffled) and
#             skein_shuffle_join on (J = 1) or off (0, the joins stay on the initiator)
# A build without the two settings (SKEIN_EFF_BUILD names it, e.g. 4b) only runs configurations without them.
# Three nodes (SKEIN_EFF_THREADS threads, SKEIN_EFF_MEMORY each); the initiator is a session of its own process, not a
# node (as in the default setup), with as many threads and 1GB.
#
# Each query runs once to warm up and SKEIN_EFF_REPS (3) times more; results/stage5_effect.tsv gets a line with
#   s                      the median seconds
#   xrows returned_rows    the rows through exchanges between stages (exchange_rows_out) and those the scans
#                          returned to the initiator; moved_rows is their sum
#   read_rows scan_rows_out
#                          what the file scans read and returned after their filters
#   first_rows_us          the latest first_rows_us of skein_last_report() (the scan whose first rows came last)
#   filter_wait_us         the longest a stage waited for runtime filters
#   runtime_filters        per scan and stage the most runtime filters a node's scan had, summed
#   pruned_splits          filter_pruned_splits
#   late_pruned_splits     late_filter_pruned_splits: of pruned_splits, those the filters that came after the
#                          stage was let run without them (skein_runtime_filter_wait_ms) left out
#   late_splits            late_filter_splits: the splits the scans of such stages opened with those filters
#   start_after graph nograph
#                          the stage-start-after, stage-graph and no-stage-graph notes of skein_last_cuts()
# of the last run (the counters), and the error when it failed. Lines of an earlier run for the same benchmark,
# scale factor, build, configuration and query are replaced.
#
# Environment: SKEIN_EFF_REPS, SKEIN_EFF_THREADS (2), SKEIN_EFF_MEMORY (2GB), SKEIN_EFF_PORT (47981 and the two after
# it), SKEIN_EFF_BUILD (head), SKEIN_EFF_ROW_GROUP_ROWS, DUCKDB (the build under test), QUERY_DUCKDB (a build with the
# tpch and tpcds extensions, for the text of the queries; default: DUCKDB).
# The nodes and the working directory go when the script ends, also when it fails or is interrupted.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$HERE/../storage.sh"
DUCKDB="${DUCKDB:-$SKEIN_RELEASE}"
QUERY_DUCKDB="${QUERY_DUCKDB:-$DUCKDB}"
BENCH="${1:?usage: stage5_effect.sh <tpcds|tpch> <sf> <data dir> <config>[,<config> ...] [query ...]}"
SF="${2:?scale factor}"
DATA="$(cd "${3:?data dir}" && pwd)"
CONFIGS="${4:?configurations}"
shift 4
case "$BENCH" in
tpcds) all="$(seq 1 99)" ;;
tpch) all="$(seq 1 22)" ;;
*) echo "unknown benchmark $BENCH" >&2; exit 2 ;;
esac
QUERIES="${*:-$all}"
REPS="${SKEIN_EFF_REPS:-3}"
THREADS="${SKEIN_EFF_THREADS:-2}"
MEMORY="${SKEIN_EFF_MEMORY:-2GB}"
PORT="${SKEIN_EFF_PORT:-47981}"
BUILD="${SKEIN_EFF_BUILD:-head}"
NODES=3
[ -x "$DUCKDB" ] || { echo "no build at $DUCKDB" >&2; exit 2; }

has_filter_settings="$("$DUCKDB" -no-agent -list -noheader \
	-c "SELECT count(*) FROM duckdb_settings() WHERE name = 'skein_runtime_filter_wait_ms'")"
has_late_pruning="$("$DUCKDB" -no-agent -list -noheader \
	-c "SELECT count(*) FROM (DESCRIBE FROM skein_last_scans()) WHERE column_name = 'late_filter_pruned_splits'")"
has_late_splits="$("$DUCKDB" -no-agent -list -noheader \
	-c "SELECT count(*) FROM (DESCRIBE FROM skein_last_scans()) WHERE column_name = 'late_filter_splits'")"
# config_sql <config>: the settings of a configuration, or nothing when it is not one
config_sql() {
	local base="${1%%+*}" rest="" part sql
	[ "$base" = "$1" ] || rest="${1#*+}"
	local stages="SET skein_stage_graph = true; SET skein_exchange_elimination = 'on'; SET skein_rank_prune = true;
SET skein_setop_local_distinct = true; SET skein_union_all_pushdown = true;"
	case "$base" in
	off) sql="SET skein_stage_graph = false;" ;;
	g[01]r[01])
		sql="$stages SET skein_stage_graph_gate = $([ "${base:1:1}" = 1 ] && echo true || echo false);"
		sql="$sql SET skein_runtime_filters = $([ "${base:3:1}" = 1 ] && echo true || echo false);"
		;;
	sh[01])
		sql="$stages SET skein_stage_graph_gate = false; SET skein_runtime_filters = true;"
		sql="$sql SET skein_broadcast_max_bytes = 1;"
		sql="$sql SET skein_shuffle_join = $([ "${base:2:1}" = 1 ] && echo true || echo false);"
		;;
	*) return 1 ;;
	esac
	local IFS=+
	for part in $rest; do
		[ "$has_filter_settings" = 1 ] || return 1
		case "$part" in
		w[0-9]*) sql="$sql SET skein_runtime_filter_wait_ms = ${part#w};" ;;
		b[0-9]*) sql="$sql SET skein_runtime_filter_max_build_rows = ${part#b};" ;;
		*) return 1 ;;
		esac
	done
	echo "$sql"
}
IFS=, read -r -a configs <<< "$CONFIGS"
if [ -n "${SKEIN_EFF_WAITS:-}" ]; then
	IFS=, read -r -a waits <<< "$SKEIN_EFF_WAITS"
	waited_configs=()
	for config in "${configs[@]}"; do
		for wait in "${waits[@]}"; do waited_configs+=("$config+w$wait"); done
	done
	configs=("${waited_configs[@]}")
fi
for config in "${configs[@]}"; do
	config_sql "$config" > /dev/null || { echo "unknown configuration $config" >&2; exit 2; }
done

ports=()
for i in $(seq 0 $((NODES - 1))); do ports+=($((PORT + i))); done
WORK="$SKEIN_STORAGE/test/bench/stage5_effect_$$"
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

if [ -n "${SKEIN_EFF_ROW_GROUP_ROWS:-}" ]; then
	rows="$SKEIN_EFF_ROW_GROUP_ROWS"
	copy="${DATA}_rg$rows"
	if [ ! -f "$copy/done" ]; then
		rm -rf "$copy" && mkdir -p "$copy" || exit 1
		for file in "$DATA"/*.parquet; do
			"$DUCKDB" -no-agent -c "$limits SET memory_limit = '$MEMORY'; COPY (FROM read_parquet('$file'))
				TO '$copy/$(basename "$file")' (FORMAT parquet, ROW_GROUP_SIZE $rows)" > /dev/null || exit 1
		done
		touch "$copy/done"
	fi
	DATA="$copy"
fi
views=""
for file in "$DATA"/*_0.parquet; do
	table="$(basename "$file" _0.parquet)"
	views="$views CREATE VIEW $table AS FROM read_parquet('$DATA/${table}_[0-9]*.parquet');"
done
SKEIN_NODE_SQL="$limits SET memory_limit = '$MEMORY';" "$HERE/../cluster/cluster.sh" start "${ports[@]}" > /dev/null || exit 1
nodes="$("$HERE/../cluster/cluster.sh" nodes "${ports[@]}")"
query_text() {
	"$QUERY_DUCKDB" -no-agent -list -noheader -c "SELECT query FROM ${BENCH}_queries() WHERE query_nr = $1" |
		sed 's/;[[:space:]]*$//'
}
if [ "$has_filter_settings" = 1 ]; then
	waited="max(filter_wait_us)"
	pruned="sum(filter_pruned_splits)"
else
	waited="0"
	pruned="0"
fi
if [ "$has_late_pruning" = 1 ]; then
	late="sum(late_filter_pruned_splits)"
else
	late="0"
fi
if [ "$has_late_splits" = 1 ]; then
	late_splits="sum(late_filter_splits)"
else
	late_splits="0"
fi
# run <config> <query> <out>: the fields of a line from s on, without error
run() {
	{
		echo "$limits SET memory_limit = '1GB'; SET GLOBAL skein_port = 0; SET skein_cluster_nodes = '$nodes';"
		echo "SET skein_distribute_files = true; $(config_sql "$1") $views"
		echo ".mode trash"
		echo "$2;"
		echo ".timer on"
		for _ in $(seq 1 "$REPS"); do echo "$2;"; done
		echo ".timer off"
		echo ".mode list"
		echo "SELECT '@@s ' || coalesce(sum(exchange_rows_out), 0) || ' ' || coalesce(sum(rows), 0) || ' '
			|| coalesce(sum(exchange_rows_out) + sum(rows), 0) || ' ' || coalesce(sum(read_rows), 0) || ' '
			|| coalesce(sum(scan_rows_out), 0) FROM skein_last_scans();"
		echo "SELECT '@@r ' || coalesce(max(first_rows_us), -1) FROM skein_last_report();"
		echo "SELECT '@@f ' || coalesce($waited, 0) || ' ' || coalesce(sum(runtime_filters), 0) || ' '
			|| coalesce($pruned, 0) || ' ' || coalesce($late, 0) || ' ' || coalesce($late_splits, 0) FROM (SELECT
			scan_id, stage, max(runtime_filters) AS runtime_filters, $waited AS filter_wait_us,
			$pruned AS filter_pruned_splits, $late AS late_filter_pruned_splits,
			$late_splits AS late_filter_splits FROM skein_last_scans() GROUP BY scan_id, stage);"
		echo "SELECT '@@c ' || count(*) FILTER (kind = 'stage-start-after') || ' '
			|| count(*) FILTER (kind = 'stage-graph') || ' ' || count(*) FILTER (kind = 'no-stage-graph')
			FROM skein_last_cuts();"
	} > "$3.sql"
	"$DUCKDB" "${SKEIN_TEST_NODE_SESSION[@]}" -no-agent -noheader < "$3.sql" > "$3.out" 2>&1
	if grep -qE '(^|[^a-z])Error:' "$3.out" || [ "$(grep -c 'Run Time (s)' "$3.out")" != "$REPS" ]; then
		grep -hE 'Error' "$3.out" | head -1 | tr '\t' ' ' | cut -c1-200
		return 1
	fi
	local seconds
	seconds="$(grep -oE 'Run Time \(s\): real [0-9.]+' "$3.out" | awk '{ print $5 }' | sort -g |
		awk '{ t[NR] = $1 } END { if (NR % 2) print t[(NR + 1) / 2]; else printf "%.3f\n", (t[NR / 2] + t[NR / 2 + 1]) / 2 }')"
	echo "$seconds $(sed -n 's/^@@s //p' "$3.out") $(sed -n 's/^@@r //p' "$3.out")" \
		"$(sed -n 's/^@@f //p' "$3.out") $(sed -n 's/^@@c //p' "$3.out")" | tr ' ' '\t'
}

result="$HERE/results/stage5_effect.tsv"
header="benchmark	sf	build	config	query	s	xrows	returned_rows	moved_rows	read_rows	scan_rows_out	first_rows_us"
header="$header	filter_wait_us	runtime_filters	pruned_splits	late_pruned_splits	late_splits	start_after	graph	nograph"
header="$header	error"
: > "$WORK/lines.tsv"
for nr in $QUERIES; do
	query="$(query_text "$nr")"
	for config in "${configs[@]}"; do
		cell="$WORK/cells/q$nr.$config"
		if fields="$(run "$config" "$query" "$cell")"; then
			printf '%s\t%s\t%s\t%s\tq%s\t%s\t-\n' "$BENCH" "$SF" "$BUILD" "$config" "$nr" "$fields"
		else
			printf '%s\t%s\t%s\t%s\tq%s\terror\t-\t-\t-\t-\t-\t-\t-\t-\t-\t-\t-\t-\t-\t-\t%s\n' "$BENCH" "$SF" \
				"$BUILD" "$config" "$nr" "${fields:-failed}"
		fi
	done
done | tee -a "$WORK/lines.tsv"
{
	echo "$header"
	# (a line written before late_pruned_splits or late_splits gets "-" there)
	[ ! -f "$result" ] || awk -F'\t' -v OFS='\t' 'NR == FNR { done[$1 FS $2 FS $3 FS $4 FS $5] = 1; next }
		FNR > 1 && !(($1 FS $2 FS $3 FS $4 FS $5) in done) {
			if (NF == 19) { $15 = $15 OFS "-" OFS "-" } else if (NF == 20) { $16 = $16 OFS "-" }
			print
		}' "$WORK/lines.tsv" "$result"
	cat "$WORK/lines.tsv"
} > "$WORK/all.tsv"
mv "$WORK/all.tsv" "$result"
