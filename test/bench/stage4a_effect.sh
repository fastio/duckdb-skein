#!/usr/bin/env bash
# What skein_exchange_elimination does to the time of a query, on node processes of this machine: each query with the
# setting off and on, on the same build.
#
#   test/bench/stage4a_effect.sh <tpcds|tpch> <sf> <data dir> <config> [query number ...]
#
# <data dir>: Parquet files <table>_<n>.parquet (stage3_prereq.sh, join_bench.sh). <config>:
#   default   skein_stage_graph off (skein_shuffle_join on, as by default)
#   gate      skein_stage_graph on, its gate as it is
#   nogate    skein_stage_graph on, skein_stage_graph_gate off
# Three nodes (SKEIN_EFF_THREADS threads, SKEIN_EFF_MEMORY each); the initiator is a session of its own process, not a
# node (as in the default setup), with as many threads and 1GB.
#
# Per query, the stages EXPLAIN lists are compared first: a query whose plan is the same with the setting on is not
# run (plan "same"). Otherwise each setting runs the query once to warm up and SKEIN_EFF_REPS (3) times more:
# results/stage4a_effect.tsv gets a line with
#   off_s on_s on_over_off      the median seconds
#   off_mb on_mb                the initiator's peak resident set size
#   off_xrows on_xrows          the rows through exchanges between stages (exchange_rows_out), of the last run
#   off_skew on_skew            of the stages that read an exchange, the most that one node received over what they
#                               received on average (1: even; 3 nodes: at most 3)
#   elided aligned union        the notes exchange-elided, hash-aligned and union-all-broadcast with it on
# Lines of an earlier run for the same benchmark, scale factor, configuration and query are replaced.
#
# Environment: SKEIN_EFF_REPS, SKEIN_EFF_THREADS (2), SKEIN_EFF_MEMORY (2GB), SKEIN_EFF_PORT (47871 and the two after it).
# The nodes and the working directory go when the script ends, also when it fails or is interrupted.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$HERE/../storage.sh"
DUCKDB="${DUCKDB:-$SKEIN_RELEASE}"
BENCH="${1:?usage: stage4a_effect.sh <tpcds|tpch> <sf> <data dir> <default|gate|nogate> [query number ...]}"
SF="${2:?scale factor}"
DATA="$(cd "${3:?data dir}" && pwd)"
CONFIG="${4:?configuration}"
shift 4
case "$BENCH" in
tpcds) all="$(seq 1 99)" ;;
tpch) all="$(seq 1 22)" ;;
*) echo "unknown benchmark $BENCH" >&2; exit 2 ;;
esac
case "$CONFIG" in
default) config_sql="" ;;
gate) config_sql="SET skein_stage_graph = true;" ;;
nogate) config_sql="SET skein_stage_graph = true; SET skein_stage_graph_gate = false;" ;;
*) echo "unknown configuration $CONFIG" >&2; exit 2 ;;
esac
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
WORK="$SKEIN_STORAGE/test/bench/stage4a_effect_$$"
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
session() { # <setting>
	echo "$limits SET memory_limit = '1GB'; SET GLOBAL skein_port = 0; SET skein_cluster_nodes = '$nodes';"
	echo "SET skein_distribute_files = true; $config_sql SET skein_exchange_elimination = '$1'; $views"
}
query_text() {
	"$DUCKDB" -no-agent -list -noheader -c "SELECT query FROM ${BENCH}_queries() WHERE query_nr = $1" |
		sed 's/;[[:space:]]*$//'
}
# stages <setting> <query> <out>: the stages EXPLAIN lists
stages() {
	{ session "$1"; echo ".mode line"; echo "EXPLAIN $2;"; } |
		"$DUCKDB" "${SKEIN_TEST_NODE_SESSION[@]}" -no-agent -noheader > "$3.explain" 2>&1
	python3 -I "$HERE/explain_stages.py" "$3.explain" | grep -v -E '^~[0-9,]+ rows$'
}
# run <setting> <query> <out>: "seconds cpu mb xrows skew elided aligned union", or nothing when it failed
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
		echo "SELECT '@@skew ' || coalesce(round(max(most / avg_in), 2), 0) FROM (SELECT max(exchange_rows_in) AS most,
			avg(exchange_rows_in) AS avg_in FROM skein_last_scans() GROUP BY scan_id, stage HAVING sum(exchange_rows_in) > 0
			AND count(*) > 1);"
		echo "SELECT '@@notes ' || count(*) FILTER (kind = 'exchange-elided') || ' ' || count(*) FILTER (kind = 'hash-aligned')
			|| ' ' || count(*) FILTER (kind = 'union-all-broadcast') FROM skein_last_cuts();"
	} > "$3.sql"
	"${measure[@]}" "$DUCKDB" "${SKEIN_TEST_NODE_SESSION[@]}" -no-agent -noheader < "$3.sql" > "$3.out" 2> "$3.err"
	if grep -qE '(^|[^a-z])Error:' "$3.out" "$3.err" || [ "$(grep -c 'Run Time (s)' "$3.out")" != "$REPS" ]; then
		grep -hE 'Error' "$3.out" "$3.err" | head -2 | cut -c1-300 | sed "s|^|$(basename "$3"): |" >&2
		return 1
	fi
	local seconds
	seconds="$(grep -oE 'Run Time \(s\): real [0-9.]+' "$3.out" | awk '{ print $5 }' | sort -g |
		awk '{ t[NR] = $1 } END { if (NR % 2) print t[(NR + 1) / 2]; else printf "%.3f\n", (t[NR / 2] + t[NR / 2 + 1]) / 2 }')"
	echo "$seconds $(rss_mb "$3.err") $(sed -n 's/^@@x //p' "$3.out") $(sed -n 's/^@@skew //p' "$3.out") $(sed -n 's/^@@notes //p' "$3.out")"
}

result="$HERE/results/stage4a_effect.tsv"
header="benchmark	sf	config	query	plan	off_s	on_s	on_over_off	off_mb	on_mb	off_xrows	on_xrows	off_skew	on_skew	elided	aligned	union"
: > "$WORK/lines.tsv"
for nr in $QUERIES; do
	query="$(query_text "$nr")"
	cell="$WORK/cells/q$nr"
	if [ "$(stages off "$query" "$cell.off")" = "$(stages on "$query" "$cell.on")" ]; then
		printf '%s\t%s\t%s\tq%s\tsame\t-\t-\t-\t-\t-\t-\t-\t-\t-\t0\t0\t0\n' "$BENCH" "$SF" "$CONFIG" "$nr" |
			tee -a "$WORK/lines.tsv"
		continue
	fi
	off="$(run off "$query" "$cell.off")" || off="error error error error 0 0 0"
	on="$(run on "$query" "$cell.on")" || on="error error error error 0 0 0"
	read -r off_s off_mb off_x off_skew _ <<< "$off"
	read -r on_s on_mb on_x on_skew elided aligned union <<< "$on"
	ratio="$(awk -v a="$on_s" -v b="$off_s" 'BEGIN { if (b + 0 > 0) printf "%.3f", a / b; else print "-" }')"
	printf '%s\t%s\t%s\tq%s\tdiff\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$BENCH" "$SF" "$CONFIG" "$nr" \
		"$off_s" "$on_s" "$ratio" "$off_mb" "$on_mb" "$off_x" "$on_x" "$off_skew" "$on_skew" "$elided" "$aligned" \
		"$union" | tee -a "$WORK/lines.tsv"
done
{
	echo "$header"
	[ ! -f "$result" ] || awk -F'\t' 'NR == FNR { done[$1 FS $2 FS $3 FS $4] = 1; next }
		FNR > 1 && !(($1 FS $2 FS $3 FS $4) in done)' "$WORK/lines.tsv" "$result"
	cat "$WORK/lines.tsv"
} > "$WORK/all.tsv"
mv "$WORK/all.tsv" "$result"
