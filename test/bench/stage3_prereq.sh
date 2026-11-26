#!/usr/bin/env bash
# What the stages of skein_stage_graph cost the workers when statements run side by side, and where the SINGLE
# stage of a statement is better off, on node processes of this machine:
#
#   test/bench/stage3_prereq.sh [--sf N]       TPC-DS at scale factor N (default 1) as Parquet files, 8 per table
#
# For the measurements of stage3_prereq.tsv the initiator is a node too (a fourth one, of its own process), so that
# a SINGLE stage can run where the statement started, and every query runs with skein_stage_graph on.
#
# results/stage3_effect.tsv, lines `local tpcds`: every TPC-DS query with skein_stage_graph off and on, the
# initiator not a node (as in the default setup), each the median of SKEIN_PRE_REPS runs after one that warms up:
# seconds, the initiator's peak resident set size and CPU time per run (user + sys of ".timer on"), and the
# window-shuffle, setop-shuffle and single-stage notes with it on. They replace the lines of an earlier run at the
# same scale factor.
#
# results/stage3_prereq.tsv, a line per measurement:
#   concurrency  the 5 TPC-DS queries with the most stages (EXPLAIN's "Stage N:" over all the distributed scans of
#                the statement), each run by SKEIN_PRE_CLIENTS
#                (4) initiator processes at once, SKEIN_PRE_REPS times each, on nodes started for that query:
#                stages, seconds (the slowest client), stage_threads_peak (the most over the nodes, from
#                skein_cluster_status()) and the peak resident set size of the busiest worker node, sampled by ps
#                every 0.1 s
#   single       the TPC-DS queries with a SINGLE stage, with skein_test_single_node 'local' (on the initiator)
#                and 'remote' (on another node): the median of SKEIN_PRE_REPS runs after one that warms up, and
#                the initiator's peak resident set size
#
# Environment:
#   SKEIN_PRE_REPS      runs per client or cell, default 3
#   SKEIN_PRE_CLIENTS   initiators running a query at once, default 4
#   SKEIN_PRE_THREADS   threads of each node and of each initiator, default 2
#   SKEIN_PRE_MEMORY    memory_limit of each node, default 2GB; an initiator gets 1GB
#   SKEIN_PRE_PORT      port of the first node, default 47871; the others follow it, the initiator's is the last
#   SKEIN_PRE_DATA      a directory for the generated tables that is kept and used again
#   SKEIN_PRE_PARTS     what to measure, default "effect concurrency single"; stage3_prereq.tsv is written anew
#                       when it has concurrency or single
#   SKEIN_PRE_QUERIES   the TPC-DS queries of effect, default 1 to 99
#
# The nodes and the working directory go when the script ends, also when it fails or is interrupted.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$HERE/../storage.sh"
DUCKDB="${DUCKDB:-$SKEIN_RELEASE}"
SF=1
while [ $# -gt 0 ]; do
	case "$1" in
	--sf) SF="${2:?--sf needs a number}"; shift 2 ;;
	*) echo "unknown argument $1" >&2; exit 2 ;;
	esac
done
REPS="${SKEIN_PRE_REPS:-3}"
CLIENTS="${SKEIN_PRE_CLIENTS:-4}"
THREADS="${SKEIN_PRE_THREADS:-2}"
MEMORY="${SKEIN_PRE_MEMORY:-2GB}"
PORT="${SKEIN_PRE_PORT:-47871}"
PARTS="${SKEIN_PRE_PARTS:-effect concurrency single}"
QUERIES="${SKEIN_PRE_QUERIES:-$(seq 1 99 | tr '\n' ' ')}"
part() { [[ " $PARTS " == *" $1 "* ]]; }
NODES=3
FILES=8
[ -x "$DUCKDB" ] || { echo "no build at $DUCKDB (make -f Makefile.static release)" >&2; exit 2; }
if /usr/bin/time -l true > /dev/null 2>&1; then
	measure=(/usr/bin/time -l)
	rss_mb() { awk '/maximum resident set size/ { printf "%.0f", $1 / 1048576 }' "$1"; }
else
	measure=(/usr/bin/time -v)
	rss_mb() { awk -F': ' '/Maximum resident set size/ { printf "%.0f", $2 / 1024 }' "$1"; }
fi

ports=()
for i in $(seq 0 $((NODES - 1))); do ports+=($((PORT + i))); done
SELF_PORT=$((PORT + NODES))
WORK="$SKEIN_STORAGE/test/bench/stage3_prereq_$$"
export SKEIN_CLUSTER_DIR="$WORK/nodes"
limits="SET threads = $THREADS; SET temp_directory = '$WORK/tmp';"
sampler=""
cleanup() {
	trap - EXIT INT TERM
	[ -z "$sampler" ] || kill "$sampler" 2> /dev/null
	"$HERE/../cluster/cluster.sh" stop "${ports[@]}" > /dev/null 2>&1
	rm -rf "$WORK"
}
trap cleanup EXIT
trap 'echo "interrupted" >&2; exit 130' INT TERM
DATA="${SKEIN_PRE_DATA:-$WORK/data}"
mkdir -p "$WORK/tmp" "$WORK/cells" "$DATA" "$HERE/results"

if [ ! -f "$DATA/done_tpcds_sf$SF" ]; then
	echo "generating TPC-DS at scale factor $SF under $DATA" >&2
	"$DUCKDB" -no-agent -list -noheader "$WORK/gen.db" -c "$limits SET memory_limit = '$MEMORY';" \
		-c "CALL dsdgen(sf = $SF);" -c "SELECT table_name FROM duckdb_tables() ORDER BY 1" > "$WORK/tables.txt" \
		2> "$WORK/gen.log" || { tail -5 "$WORK/gen.log" >&2; exit 1; }
	{
		echo "$limits SET memory_limit = '$MEMORY'; SET preserve_insertion_order = false;"
		while read -r table; do
			for part in $(seq 0 $((FILES - 1))); do
				echo "COPY (SELECT * FROM $table WHERE rowid * $FILES // greatest((SELECT count(*) FROM $table), 1) = $part)" \
					"TO '$DATA/${table}_$part.parquet' (FORMAT parquet, COMPRESSION zstd);"
			done
		done < "$WORK/tables.txt"
	} | "$DUCKDB" -no-agent "$WORK/gen.db" > "$WORK/gen.log" 2>&1 || { tail -5 "$WORK/gen.log" >&2; exit 1; }
	rm -f "$WORK/gen.db" "$WORK/gen.db.wal"
	touch "$DATA/done_tpcds_sf$SF"
fi

views=""
for file in "$DATA"/*_0.parquet; do
	table="$(basename "$file" _0.parquet)"
	views="$views CREATE VIEW $table AS FROM read_parquet(["
	for part in $(seq 0 $((FILES - 1))); do views="$views'$DATA/${table}_$part.parquet',"; done
	views="$views]);"
done

start_nodes() {
	SKEIN_NODE_SQL="$limits SET memory_limit = '$MEMORY';" "$HERE/../cluster/cluster.sh" start "${ports[@]}" > /dev/null || exit 1
}
stop_nodes() {
	"$HERE/../cluster/cluster.sh" stop "${ports[@]}" > /dev/null 2>&1
}
nodes="$("$HERE/../cluster/cluster.sh" nodes "${ports[@]}")"
# initiator <port> <extra SQL>: the session of an initiator listening on <port>, a node of its own statements
# when that is SELF_PORT
initiator_sql() {
	local cluster="$nodes"
	[ "$1" != "$SELF_PORT" ] || cluster="$nodes,127.0.0.1:$SELF_PORT"
	echo "$limits SET memory_limit = '1GB'; SET GLOBAL skein_port = $1; SET skein_cluster_nodes = '$cluster';"
	echo "SET skein_distribute_files = true; SET skein_stage_graph = true; $views $2"
}
# timed <out> <runs>: median seconds, CPU seconds per run, peak MB and stage notes of a cell measured by
# /usr/bin/time into <out>.out / <out>.err; nothing when it failed
timed() {
	local seconds
	seconds="$(grep -oE 'Run Time \(s\): real [0-9.]+' "$1.out" | awk '{ print $5 }' | sort -g |
		awk '{ t[NR] = $1 } END { if (NR % 2) print t[(NR + 1) / 2]; else printf "%.3f\n", (t[NR / 2] + t[NR / 2 + 1]) / 2 }')"
	if grep -qE '(^|[^a-z])Error:' "$1.out" "$1.err" || [ "$(grep -c 'Run Time (s)' "$1.out")" != "$2" ]; then
		grep -hE 'Error' "$1.out" "$1.err" | head -2 | cut -c1-300 | sed "s|^|$(basename "$1"): |" >&2
		return 1
	fi
	echo "$seconds $(grep -oE 'user [0-9.]+ sys [0-9.]+' "$1.out" | awk -v n="$2" '{ s += $2 + $4 } END { printf "%.3f", s / n }') $(rss_mb "$1.err") $(sed -n 's/^@@notes //p' "$1.out" | tail -1)"
}
query_text() {
	"$DUCKDB" -no-agent -list -noheader -c "SELECT query FROM tpcds_queries() WHERE query_nr = $1" |
		sed 's/;[[:space:]]*$//'
}

start_nodes
failed=0
effect="$HERE/results/stage3_effect.tsv"
effect_header="env	benchmark	sf	nodes	config	query	off_s	on_s	on_over_off	off_initiator_mb	on_initiator_mb	off_initiator_cpu_s	on_initiator_cpu_s	on_stage_notes"
: > "$WORK/effect.tsv"
for nr in $QUERIES; do
	part effect || break
	query="$(query_text "$nr")"
	line=""
	for on in false true; do
		out="$WORK/cells/t_${nr}_$on"
		{
			initiator_sql 0 "SET skein_stage_graph = $on;"
			echo ".mode trash"
			echo "$query;"
			echo ".timer on"
			for _ in $(seq 1 "$REPS"); do echo "$query;"; done
			echo ".timer off"
			echo ".mode list"
			echo "SELECT '@@notes ' || count(*) FILTER (kind IN ('window-shuffle', 'setop-shuffle', 'single-stage')) FROM skein_last_cuts();"
		} > "$out.sql"
		"${measure[@]}" "$DUCKDB" "${SKEIN_TEST_NODE_SESSION[@]}" -no-agent -noheader < "$out.sql" > "$out.out" 2> "$out.err"
		measured="$(timed "$out" "$REPS")" || { failed=1; measured="error error error error"; }
		line="$line $measured"
	done
	read -r off_s off_cpu off_mb _ on_s on_cpu on_mb on_notes <<< "$line"
	ratio="$(awk -v a="$on_s" -v b="$off_s" 'BEGIN { if (b + 0 > 0) printf "%.3f", a / b; else print "-" }')"
	printf 'local\ttpcds\t%s\t%s\tdefault\tq%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$SF" "$NODES" "$nr" "$off_s" "$on_s" \
		"$ratio" "$off_mb" "$on_mb" "$off_cpu" "$on_cpu" "$on_notes" | tee -a "$WORK/effect.tsv"
done
if part effect; then
	{
		echo "$effect_header"
		[ ! -f "$effect" ] || awk -F'\t' -v sf="$SF" 'NR > 1 && !($1 == "local" && $2 == "tpcds" && $3 == sf)' "$effect"
		cat "$WORK/effect.tsv"
	} > "$WORK/effect_all.tsv"
	mv "$WORK/effect_all.tsv" "$effect"
fi
part concurrency || part single || exit $failed

# stages and SINGLE stages of every query
: > "$WORK/stages.tsv"
for nr in $(seq 1 99); do
	{
		initiator_sql 0 ""
		echo ".mode list"
		echo "EXPLAIN $(query_text "$nr");"
	} > "$WORK/explain.sql"
	"$DUCKDB" "${SKEIN_TEST_NODE_SESSION[@]}" -no-agent -noheader < "$WORK/explain.sql" > "$WORK/explain.out" 2>&1
	# (a stage's placement is on the line after its number)
	printf '%s\t%s\t%s\n' "$nr" "$(grep -cE 'Stage [0-9]+:' "$WORK/explain.out")" \
		"$(grep -cE '^[^A-Za-z]*SINGLE[ ,]' "$WORK/explain.out")" >> "$WORK/stages.tsv"
done
stop_nodes

result="$HERE/results/stage3_prereq.tsv"
printf 'measurement\tsf\tquery\tstages\tsetting\tseconds\tstage_threads_peak\tpeak_rss_mb\n' > "$result"

# node_rss: the largest resident set size of a node process now, in MB
node_rss() {
	local most=0 kb pid
	for port in "${ports[@]}"; do
		pid="$(cat "$SKEIN_CLUSTER_DIR/$port.pid")"
		kb="$(ps -o rss= -p "$pid" 2> /dev/null | tr -d ' ')"
		[ -z "$kb" ] || [ "$kb" -le "$most" ] || most="$kb"
	done
	echo $((most / 1024))
}

for line in $(sort -t$'\t' -k2,2nr -k1,1n "$WORK/stages.tsv" | head -5 | cut -f1,2 | tr '\t' ':'); do
	part concurrency || break
	nr="${line%%:*}"
	stages="${line##*:}"
	start_nodes
	query="$(query_text "$nr")"
	{
		initiator_sql 0 ""
		echo ".mode trash"
		echo ".timer on"
		for _ in $(seq 1 "$REPS"); do echo "$query;"; done
	} > "$WORK/cells/c_$nr.sql"
	(while :; do node_rss; sleep 0.1; done) > "$WORK/rss_$nr.txt" &
	sampler=$!
	pids=()
	for c in $(seq 1 "$CLIENTS"); do
		"$DUCKDB" "${SKEIN_TEST_NODE_SESSION[@]}" -no-agent -noheader < "$WORK/cells/c_$nr.sql" \
			> "$WORK/cells/c_${nr}_$c.out" 2>&1 &
		pids+=($!)
	done
	for pid in "${pids[@]}"; do wait "$pid" || failed=1; done
	kill "$sampler" 2> /dev/null
	wait "$sampler" 2> /dev/null
	sampler=""
	seconds="$(cat "$WORK"/cells/c_"${nr}"_*.out | grep -oE 'Run Time \(s\): real [0-9.]+' | awk '{ print $5 }' |
		sort -g | tail -1)"
	if grep -qE '(^|[^a-z])Error:' "$WORK"/cells/c_"${nr}"_*.out; then
		grep -hE 'Error' "$WORK"/cells/c_"${nr}"_*.out | head -2 | cut -c1-300 | sed "s/^/q$nr: /" >&2
		failed=1
		seconds=error
	fi
	peak="$("$DUCKDB" "${SKEIN_TEST_NODE_SESSION[@]}" -no-agent -list -noheader \
		-c "$(initiator_sql 0 "") SELECT max(stage_threads_peak) FROM skein_cluster_status() WHERE reachable" 2>&1 | tail -1)"
	printf 'concurrency\t%s\t%s\t%s\t%s clients\t%s\t%s\t%s\n' "$SF" "$nr" "$stages" "$CLIENTS" "$seconds" "$peak" \
		"$(sort -n "$WORK/rss_$nr.txt" | tail -1)" | tee -a "$result"
	stop_nodes
done

part single || exit $failed
start_nodes
for nr in $(awk -F'\t' '$3 > 0 { print $1 }' "$WORK/stages.tsv"); do
	query="$(query_text "$nr")"
	stages="$(awk -F'\t' -v q="$nr" '$1 == q { print $2 }' "$WORK/stages.tsv")"
	for where in local remote; do
		out="$WORK/cells/s_${nr}_$where"
		{
			initiator_sql "$SELF_PORT" "SET skein_test_single_node = '$where';"
			echo ".mode trash"
			echo "$query;"
			echo ".timer on"
			for _ in $(seq 1 "$REPS"); do echo "$query;"; done
		} > "$out.sql"
		"${measure[@]}" "$DUCKDB" "${SKEIN_TEST_NODE_SESSION[@]}" -no-agent -noheader < "$out.sql" > "$out.out" 2> "$out.err"
		measured="$(timed "$out" "$REPS")" || { failed=1; measured="error error error"; }
		read -r seconds _ mb _ <<< "$measured"
		printf 'single\t%s\t%s\t%s\t%s\t%s\t-\t%s\n' "$SF" "$nr" "$stages" "$where" "$seconds" "$mb" |
			tee -a "$result"
	done
done
echo "results: $result" >&2
exit $failed
