#!/usr/bin/env bash
# What a change to how the workers run a statement does to it, on node processes of this machine: the statements of
# a benchmark on two or more builds, each in its own default configuration (nothing is set but the limits below), one
# build after the other.
#
#   test/bench/mpp1_effect.sh <tpcds|tpch> <sf> <data dir> <name>=<duckdb>[,<name>=<duckdb> ...] [query ...]
#
# <data dir>: Parquet files <table>_<n>.parquet (stage3_prereq.sh, join_bench.sh). A build is a name and the path of
# its duckdb, e.g. base=<the build before the change>,after=<the build with it>. Three nodes of the build under test
# (SKEIN_MPP1_THREADS threads, SKEIN_MPP1_MEMORY each); the initiator is a session of its own process, not a node,
# with as many threads and 1GB. SKEIN_MPP1_SQL is run by every initiator session after the limits, the same for every
# build (e.g. "SET skein_shuffle_aggregate = 'off';" to measure a setting on one build).
#
# Each query runs once to warm up and SKEIN_MPP1_REPS (3) times more; results/mpp1_effect.tsv gets a line with
#   s                         the median seconds
#   initiator_rss             the most memory the initiator's process held (maximum resident set size, bytes)
#   returned_rows returned_bytes
#                             what the gathers returned to the initiator (skein_last_scans()), of the last run
#   gathers                   the distributed scans of the statement (1: it ran as one graph)
# and the error when it failed. Lines of an earlier run for the same benchmark, scale factor, build and query are
# replaced. With two builds or more, each query of the last two is compared: those slower by more than
# SKEIN_MPP1_SLOWER percent (10) are listed with what returned to the initiator in both, followed by the sums, the
# mean initiator RSS and the number of queries that ran as one graph.
#
# Environment: SKEIN_MPP1_REPS, SKEIN_MPP1_THREADS (2), SKEIN_MPP1_MEMORY (2GB), SKEIN_MPP1_PORT (47991 and the two
# after it), SKEIN_MPP1_SLOWER, SKEIN_MPP1_SQL, QUERY_DUCKDB (a build with the tpch and tpcds extensions, for the
# text of the queries; default: the first build). The nodes and the working directory go when the script ends, also
# when it fails or is interrupted.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$HERE/../storage.sh"
usage="usage: mpp1_effect.sh <tpcds|tpch> <sf> <data dir> <name>=<duckdb>[,<name>=<duckdb> ...] [query ...]"
BENCH="${1:?$usage}"
SF="${2:?$usage}"
DATA="$(cd "${3:?$usage}" && pwd)"
BUILDS="${4:?$usage}"
shift 4
case "$BENCH" in
tpcds) all="$(seq 1 99)" ;;
tpch) all="$(seq 1 22)" ;;
*) echo "unknown benchmark $BENCH" >&2; exit 2 ;;
esac
QUERIES="${*:-$all}"
REPS="${SKEIN_MPP1_REPS:-3}"
THREADS="${SKEIN_MPP1_THREADS:-2}"
MEMORY="${SKEIN_MPP1_MEMORY:-2GB}"
PORT="${SKEIN_MPP1_PORT:-47991}"
SLOWER="${SKEIN_MPP1_SLOWER:-10}"
EXTRA="${SKEIN_MPP1_SQL:-}"
NODES=3

names=()
paths=()
IFS=, read -r -a entries <<< "$BUILDS"
for entry in "${entries[@]}"; do
	name="${entry%%=*}"
	path="${entry#*=}"
	[ -n "$name" ] && [ "$name" != "$entry" ] || { echo "a build is <name>=<duckdb>: $entry" >&2; exit 2; }
	[ -x "$path" ] || { echo "no build at $path" >&2; exit 2; }
	names+=("$name")
	paths+=("$(cd "$(dirname "$path")" && pwd)/$(basename "$path")")
done
QUERY_DUCKDB="${QUERY_DUCKDB:-${paths[0]}}"
# (the maximum resident set size of a process: BSD time says it in bytes, GNU time in kilobytes)
if /usr/bin/time -l true > /dev/null 2>&1; then
	time_flag=-l
	rss_scale=1
else
	time_flag=-v
	rss_scale=1024
fi

ports=()
for i in $(seq 0 $((NODES - 1))); do ports+=($((PORT + i))); done
WORK="$SKEIN_STORAGE/test/bench/mpp1_effect_$$"
export SKEIN_CLUSTER_DIR="$WORK/nodes"
limits="SET threads = $THREADS; SET temp_directory = '$WORK/tmp';"
stop_nodes() {
	DUCKDB="$1" "$HERE/../cluster/cluster.sh" stop "${ports[@]}" > /dev/null 2>&1
}
current=""
cleanup() {
	trap - EXIT INT TERM
	[ -z "$current" ] || stop_nodes "$current"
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
query_text() {
	"$QUERY_DUCKDB" -no-agent -list -noheader -c "SELECT query FROM ${BENCH}_queries() WHERE query_nr = $1" |
		sed 's/;[[:space:]]*$//'
}
# run <duckdb> <nodes> <query> <out>: the fields of a line from s on, without error
run() {
	{
		echo "$limits SET memory_limit = '1GB'; SET GLOBAL skein_port = 0; SET skein_cluster_nodes = '$2';"
		echo "SET skein_distribute_files = true; $EXTRA $views"
		echo ".mode trash"
		echo "$3;"
		echo ".timer on"
		for _ in $(seq 1 "$REPS"); do echo "$3;"; done
		echo ".timer off"
		echo ".mode list"
		echo "SELECT '@@s ' || coalesce(sum(rows), 0) || ' ' || coalesce(sum(bytes), 0) || ' '
			|| count(DISTINCT scan_id) FROM skein_last_scans();"
	} > "$4.sql"
	/usr/bin/time "$time_flag" "$1" "${SKEIN_TEST_NODE_SESSION[@]}" -no-agent -noheader < "$4.sql" > "$4.out" 2> "$4.err"
	if grep -qE '(^|[^a-z])Error:' "$4.out" "$4.err" || [ "$(grep -c 'Run Time (s)' "$4.out")" != "$REPS" ]; then
		grep -hE 'Error' "$4.out" "$4.err" | head -1 | tr '\t' ' ' | cut -c1-200
		return 1
	fi
	local seconds rss
	seconds="$(grep -oE 'Run Time \(s\): real [0-9.]+' "$4.out" | awk '{ print $5 }' | sort -g |
		awk '{ t[NR] = $1 } END { if (NR % 2) print t[(NR + 1) / 2]; else printf "%.3f\n", (t[NR / 2] + t[NR / 2 + 1]) / 2 }')"
	rss="$(grep -iE 'maximum resident set size' "$4.err" | grep -oE '[0-9]+' | head -1)"
	rss="$((${rss:-0} * rss_scale))"
	echo "$seconds $rss $(sed -n 's/^@@s //p' "$4.out")" | tr ' ' '\t'
}

result="$HERE/results/mpp1_effect.tsv"
header="benchmark	sf	build	query	s	initiator_rss	returned_rows	returned_bytes	gathers	error"
: > "$WORK/lines.tsv"
for b in "${!names[@]}"; do
	build="${names[$b]}"
	duckdb="${paths[$b]}"
	current="$duckdb"
	DUCKDB="$duckdb" SKEIN_NODE_SQL="$limits SET memory_limit = '$MEMORY';" "$HERE/../cluster/cluster.sh" start \
		"${ports[@]}" > /dev/null || exit 1
	nodes="$(DUCKDB="$duckdb" "$HERE/../cluster/cluster.sh" nodes "${ports[@]}")"
	for nr in $QUERIES; do
		cell="$WORK/cells/q$nr.$build"
		if fields="$(run "$duckdb" "$nodes" "$(query_text "$nr")" "$cell")"; then
			printf '%s\t%s\t%s\tq%s\t%s\t-\n' "$BENCH" "$SF" "$build" "$nr" "$fields"
		else
			printf '%s\t%s\t%s\tq%s\terror\t-\t-\t-\t-\t%s\n' "$BENCH" "$SF" "$build" "$nr" "${fields:-failed}"
		fi
	done | tee -a "$WORK/lines.tsv"
	stop_nodes "$duckdb"
	current=""
done
{
	echo "$header"
	[ ! -f "$result" ] || awk -F'\t' 'NR == FNR { done[$1 FS $2 FS $3 FS $4] = 1; next }
		FNR > 1 && !(($1 FS $2 FS $3 FS $4) in done)' "$WORK/lines.tsv" "$result"
	cat "$WORK/lines.tsv"
} > "$WORK/all.tsv"
mv "$WORK/all.tsv" "$result"

# The last two builds side by side: what is slower than SLOWER percent, and the sums
if [ "${#names[@]}" -ge 2 ]; then
	before="${names[${#names[@]} - 2]}"
	after="${names[${#names[@]} - 1]}"
	awk -F'\t' -v before="$before" -v after="$after" -v slower="$SLOWER" '
		$3 == before && $5 != "error" { b[$4] = $5; brss[$4] = $6; brows[$4] = $7; bbytes[$4] = $8; bg[$4] = $9 }
		$3 == after && $5 != "error" {
			a[$4] = $5; arss[$4] = $6; arows[$4] = $7; abytes[$4] = $8; ag[$4] = $9; order[++n] = $4
		}
		END {
			for (i = 1; i <= n; i++) {
				q = order[i]
				if (!(q in b)) { continue }
				tb += b[q]; ta += a[q]; rb += brss[q]; ra += arss[q]; yb += bbytes[q]; ya += abytes[q]; m++
				ob += bg[q] == 1; oa += ag[q] == 1
				if (b[q] > 0 && a[q] > b[q] * (1 + slower / 100)) {
					printf "slower: %s %.3f s -> %.3f s (%+.1f%%), returned rows %s -> %s, bytes %s -> %s\n", q,
						b[q], a[q], (a[q] / b[q] - 1) * 100, brows[q], arows[q], bbytes[q], abytes[q]
					count++
				}
			}
			printf "%s: %.3f s, %s: %.3f s, %d of the queries slower by more than %s%%\n", before, tb, after, ta,
				count, slower
			if (m) {
				printf "initiator RSS, mean: %.0f MB -> %.0f MB; returned bytes, sum: %d -> %d\n", rb / m / 1048576,
					ra / m / 1048576, yb, ya
				printf "queries with one gather: %d -> %d of %d\n", ob, oa, m
			}
		}' "$WORK/lines.tsv"
fi
