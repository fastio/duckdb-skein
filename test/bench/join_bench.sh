#!/usr/bin/env bash
# Joins with and without skein_shuffle_join (or another setting, SKEIN_BENCH_TOGGLE), on node processes of this machine: the 22 TPC-H queries over Parquet
# files and three sorts of a large result, each under four configurations, with its time and the most memory the
# initiator's process held.
#
#   test/bench/join_bench.sh                    scale factor 1 (about 0.3 GB of Parquet files)
#   SKEIN_BENCH_SF=10 test/bench/join_bench.sh  a larger scale, on request (about 3 GB, and as much again while
#                                               the tables are generated)
#
# The configurations, each with skein_shuffle_join (SKEIN_BENCH_TOGGLE) off and on:
#   default   skein_broadcast_max_bytes as it is: the workers run a join by reading its smaller side in full
#             wherever that side is small enough, so the setting only changes the joins of two large tables
#   small     skein_broadcast_max_bytes = SKEIN_BENCH_BROADCAST_MAX_BYTES (1 MiB by default): hardly any side is
#             small enough. Off, the rows of both sides of such a join come to the initiator, which joins them;
#             on, the workers shuffle and join them
#
# A cell is one process of the initiator, which runs the query SKEIN_BENCH_REPS times (2 by default). Its time is
# the fastest run by DuckDB's own timer (".timer on"), or the median of the runs with SKEIN_BENCH_STAT=median, so
# the start of the process is not in it; its memory is the peak resident set size of that process as
# /usr/bin/time reports it. One query runs at a time.
#
# The sorts return about 45% of orders (6.8 million rows at scale factor 10), with the result thrown away by the
# client: sort_num orders them by a number, sort_str by a string, sort_limit keeps the first million of them by a
# number (more than DuckDB turns into a top-n, so an ORDER BY under a LIMIT).
#
# Output: a line per query on stdout, and the same as results/join[_sf<SF>][_<BENCH_TAG>].tsv next to this script
# (the scale is in the name unless it is 1): the query, per configuration the seconds off and on, the initiator's
# peak memory in MB off and on, and with the setting on how many joins were shuffled, how many sides went through a
# broadcast exchange, whether the gather merged sorted rows and how many windows, set operations and SINGLE stages
# ran on the workers (skein_last_cuts(): join-shuffle, broadcast-exchange, ordered-gather, and window-shuffle,
# setop-shuffle and single-stage together). A cell that failed says
# `error`, and the script then exits with 1; the output of every cell is kept in $SKEIN_BENCH_LOG when that is set.
#
# Environment:
#   SKEIN_BENCH_SF                    scale factor, default 1
#   SKEIN_BENCH_NODES                 node processes, default 3
#   SKEIN_BENCH_THREADS               threads of each node and of the initiator, default 3
#   SKEIN_BENCH_MEMORY                memory_limit of each node and of the initiator, default 3GB
#   SKEIN_BENCH_BROADCAST_MAX_BYTES   skein_broadcast_max_bytes of the small configuration, default 1048576
#   SKEIN_BENCH_REPS                  runs of a query per cell, default 2
#   SKEIN_BENCH_STAT                  the time of a cell: min (default) or median of its runs
#   SKEIN_BENCH_QUERIES               the queries to run, default "1 2 ... 22 sort_num sort_str sort_limit"
#   SKEIN_BENCH_TOGGLE                the boolean setting each configuration runs off and on, default
#                                     skein_shuffle_join; another one is in the name of the result file
#   SKEIN_BENCH_SETTINGS              SQL every cell runs after the settings of its configuration, e.g.
#                                     "SET skein_ordered_gather = true;" (settings under test)
#   SKEIN_BENCH_DATA                  a directory for the tables that is kept: generated into when it has none,
#                                     used as it is when it has them (several runs on the same tables)
#   SKEIN_BENCH_PORT                  port of the first node, default 47821; the others follow it
#   BENCH_TAG                         names the variant in the result file
#
# The tables are generated into a directory of their own under test/bench of the storage (see test/storage.sh),
# each as 8 Parquet files so that its scan is distributed. When the script ends, also when it fails or is
# interrupted, it stops the nodes and removes that directory (the tables stay in SKEIN_BENCH_DATA when it is set).
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$HERE/../storage.sh"
DUCKDB="${DUCKDB:-$SKEIN_RELEASE}"
SF="${SKEIN_BENCH_SF:-1}"
NODES="${SKEIN_BENCH_NODES:-3}"
THREADS="${SKEIN_BENCH_THREADS:-3}"
MEMORY="${SKEIN_BENCH_MEMORY:-3GB}"
SMALL="${SKEIN_BENCH_BROADCAST_MAX_BYTES:-1048576}"
REPS="${SKEIN_BENCH_REPS:-2}"
STAT="${SKEIN_BENCH_STAT:-min}"
QUERIES="${SKEIN_BENCH_QUERIES:-$(seq 1 22 | tr '\n' ' ') sort_num sort_str sort_limit}"
SETTINGS="${SKEIN_BENCH_SETTINGS:-}"
TOGGLE="${SKEIN_BENCH_TOGGLE:-skein_shuffle_join}"
PORT="${SKEIN_BENCH_PORT:-47821}"
FILES=8
TABLES=(customer lineitem nation orders part partsupp region supplier)
case "$STAT" in
min | median) ;;
*) echo "SKEIN_BENCH_STAT is min or median" >&2; exit 2 ;;
esac
[ -x "$DUCKDB" ] || { echo "no build at $DUCKDB (make -f Makefile.static release)" >&2; exit 2; }

if /usr/bin/time -l true > /dev/null 2>&1; then
	# macOS: bytes
	measure=(/usr/bin/time -l)
	rss_mb() { awk '/maximum resident set size/ { printf "%.0f", $1 / 1048576 }' "$1"; }
elif /usr/bin/time -v true > /dev/null 2>&1; then
	# GNU time: kilobytes
	measure=(/usr/bin/time -v)
	rss_mb() { awk -F': ' '/Maximum resident set size/ { printf "%.0f", $2 / 1024 }' "$1"; }
else
	echo "no /usr/bin/time that reports the peak memory of a process (-l or -v)" >&2
	exit 2
fi

ports=()
for i in $(seq 0 $((NODES - 1))); do ports+=($((PORT + i))); done
WORK="$SKEIN_STORAGE/test/bench/join_$$"
export SKEIN_CLUSTER_DIR="$WORK/nodes"
limits="SET threads = $THREADS; SET memory_limit = '$MEMORY';"
cleanup() {
	trap - EXIT INT TERM
	"$HERE/../cluster/cluster.sh" stop "${ports[@]}" > /dev/null 2>&1
	rm -rf "$WORK"
}
trap cleanup EXIT
trap 'echo "interrupted" >&2; exit 130' INT TERM
DATA="${SKEIN_BENCH_DATA:-$WORK/data}"
mkdir -p "$DATA" "$WORK/tmp" "$WORK/cells"

# The tables, generated into a database file so that a larger scale does not have to fit in memory, then written
# as files of consecutive rows
generate() {
	echo "generating TPC-H at scale factor $SF under $DATA" >&2
	{
		echo "$limits SET temp_directory = '$WORK/tmp'; SET preserve_insertion_order = false;"
		echo "CALL dbgen(sf = $SF);"
		for table in "${TABLES[@]}"; do
			for part in $(seq 0 $((FILES - 1))); do
				echo "COPY (SELECT * FROM $table WHERE rowid * $FILES // (SELECT count(*) FROM $table) = $part)" \
					"TO '$DATA/${table}_$part.parquet' (FORMAT parquet, COMPRESSION zstd);"
			done
		done
	} | "$DUCKDB" -no-agent "$WORK/gen.db" > "$WORK/gen.log" 2>&1 || {
		echo "could not generate the tables:" >&2
		tail -5 "$WORK/gen.log" >&2
		return 1
	}
	rm -f "$WORK/gen.db" "$WORK/gen.db.wal"
	touch "$DATA/done_sf$SF"
}
if [ -f "$DATA/done_sf$SF" ]; then
	echo "tables of scale factor $SF in $DATA" >&2
else
	generate || exit 1
fi
echo "data: $(du -sh "$DATA" | cut -f1)" >&2

SKEIN_NODE_SQL="$limits SET temp_directory = '$WORK/tmp';" "$HERE/../cluster/cluster.sh" start "${ports[@]}" >&2 || exit 1
nodes="$("$HERE/../cluster/cluster.sh" nodes "${ports[@]}")"

views=""
for table in "${TABLES[@]}"; do
	views="$views CREATE VIEW $table AS FROM read_parquet([$(for part in $(seq 0 $((FILES - 1))); do
		printf "'%s'," "$DATA/${table}_$part.parquet"
	done)]);"
done

# the sorts of a large result: the columns of orders, about 45% of its rows
large_result="SELECT o_orderkey, o_custkey, o_totalprice, o_orderdate, o_comment FROM orders
	WHERE o_orderdate < DATE '1995-01-01'"
query_text() {
	case "$1" in
	sort_num) echo "$large_result ORDER BY o_totalprice, o_orderkey" ;;
	sort_str) echo "$large_result ORDER BY o_comment, o_orderkey" ;;
	sort_limit) echo "$large_result ORDER BY o_totalprice DESC, o_orderkey LIMIT 1000000" ;;
	*) "$DUCKDB" -no-agent -list -noheader -c "SELECT query FROM tpch_queries() WHERE query_nr = $1" | sed 's/;[[:space:]]*$//' ;;
	esac
}

# cell <query> <name> <settings>: prints the seconds, the initiator's peak MB, the joins that were shuffled, the
# broadcast exchanges and the ordered gathers
cell() {
	local nr="$1" out="$WORK/cells/$1_$2" query seconds
	query="$(query_text "$nr")"
	{
		echo "$limits SET temp_directory = '$WORK/tmp';"
		echo "SET GLOBAL skein_port = 0; SET skein_cluster_nodes = '$nodes';"
		echo "$views"
		echo "$3 $SETTINGS"
		echo ".mode trash"
		echo ".timer on"
		for _ in $(seq 1 "$REPS"); do echo "$query;"; done
		echo ".timer off"
		echo ".mode list"
		echo "SELECT 'cuts ' || count(*) FILTER (kind = 'join-shuffle') || ' ' ||
			count(*) FILTER (kind = 'broadcast-exchange') || ' ' || count(*) FILTER (kind = 'ordered-gather') || ' ' ||
			count(*) FILTER (kind IN ('window-shuffle', 'setop-shuffle', 'single-stage'))
			FROM skein_last_cuts();"
	} > "$out.sql"
	"${measure[@]}" "$DUCKDB" -no-agent -noheader < "$out.sql" > "$out.out" 2> "$out.err"
	local rc=$?
	[ -z "${SKEIN_BENCH_LOG:-}" ] || {
		mkdir -p "$SKEIN_BENCH_LOG"
		cat "$out.out" "$out.err" > "$SKEIN_BENCH_LOG/q$1_$2.log"
	}
	# (an even number of runs has the mean of the two middle ones as its median)
	seconds="$(grep -oE 'Run Time \(s\): real [0-9.]+' "$out.out" | awk '{ print $5 }' | sort -n | awk -v stat="$STAT" '
		{ t[NR] = $1 }
		END {
			if (NR == 0) exit
			if (stat == "min") print t[1]
			else if (NR % 2) print t[(NR + 1) / 2]
			else printf "%.3f\n", (t[NR / 2] + t[NR / 2 + 1]) / 2
		}')"
	if [ "$rc" != 0 ] || grep -qE '(^|[^a-z])Error:' "$out.out" "$out.err" || [ -z "$seconds" ] ||
		[ "$(grep -c 'Run Time (s)' "$out.out")" != "$REPS" ]; then
		grep -hE 'Error' "$out.out" "$out.err" | head -2 | cut -c1-300 | sed "s/^/q$nr $2: /" >&2
		echo "error error error error error error"
		return 1
	fi
	echo "$seconds $(rss_mb "$out.err") $(sed -n 's/^cuts //p' "$out.out" | tail -1)"
}

name="join"
[ "$SF" = 1 ] || name="${name}_sf$SF"
[ "$TOGGLE" = skein_shuffle_join ] || name="${name}_${TOGGLE#skein_}"
[ -z "${BENCH_TAG:-}" ] || name="${name}_$BENCH_TAG"
mkdir -p "$HERE/results"
result="$HERE/results/$name.tsv"
{
	printf 'query'
	for config in default small; do
		printf '\t%s' "${config}_off_s" "${config}_on_s" "${config}_off_rss_mb" "${config}_on_rss_mb" "${config}_on_shuffled_joins" \
			"${config}_on_broadcast_exchanges" "${config}_on_ordered_gathers" "${config}_on_stage_notes"
	done
	printf '\n'
	for nr in $QUERIES; do
		case "$nr" in
		[0-9]*) printf 'q%s' "$nr" ;;
		*) printf '%s' "$nr" ;;
		esac
		for config in default small; do
			threshold=""
			[ "$config" = default ] || threshold="SET skein_broadcast_max_bytes = $SMALL;"
			read -r off_s off_rss _ <<< "$(cell "$nr" "${config}_off" "$threshold SET $TOGGLE = false;")"
			read -r on_s on_rss on_shuffled on_exchanged on_ordered on_staged _ <<< "$(cell "$nr" "${config}_on" "$threshold SET $TOGGLE = true;")"
			printf '\t%s' "$off_s" "$on_s" "$off_rss" "$on_rss" "$on_shuffled" "$on_exchanged" "$on_ordered" "$on_staged"
		done
		printf '\n'
	done
} | tee "$result"
echo "results: $result" >&2
! grep -q error "$result"
