#!/usr/bin/env bash
# What moving windows, set operations, aggregates without group keys, grouping sets, joins without an equality,
# cross products and MARK / SINGLE joins off the initiator could gain at most, with the planner as it is:
#
#   test/bench/stage3_upper_bound.sh [--fixture tpcds|tpch] [--sf N]
#
# --fixture picks one benchmark (both by default). Without --sf the queries read the tables of the plan coverage
# (test/plan_coverage, Iceberg tables at scale factor 0.01), the tables its baselines were taken on. With --sf the
# benchmark's tables are generated at that scale factor as Parquet files, 8 per table, and read with read_parquet;
# the returned bytes of the baselines then do not belong to these tables, the columns run_returned_* do.
#
# Each benchmark is looked at in the two configurations of its baselines: the tables as they are (baseline
# <benchmark>) and every join shuffled that can be (<benchmark>_shuffle, skein_broadcast_max_bytes = 1). Three node
# processes of this machine are the workers; the initiator is a process of its own.
#
# results/stage3_upper_bound.tsv: a line per query of a baseline that has a `scan` or a `join` cut, the queries
# whose operators above that cut bring rows of a scan or of a join to the initiator:
#   returned_rows, returned_bytes   from baseline/<baseline>_metrics.tsv (what the workers sent to the initiator)
#   run_returned_rows / _bytes      sums of rows and bytes of skein_last_scans() after the last run here. Node
#                                   processes count them otherwise than the in-process workers of the baselines
#                                   (bytes of the chunks they receive), so they only compare between such runs
#   affected                        whether an operator of the list above runs on the initiator above a gather
#   seconds                         the median of SKEIN_UB_REPS runs, after one that warms up
#   initiator_cpu_s                 user + sys of the initiator's process per run (".timer on" reports both)
#   workers_cpu_s                   the CPU time the three node processes gained over those runs (ps), per run
#   initiator_cpu_share             initiator_cpu_s / (initiator_cpu_s + workers_cpu_s)
#   initiator_rss_mb                the peak resident set size of the initiator's process (/usr/bin/time)
#
# results/stage3_affected.tsv: a line per query of a baseline and operator of the list above that runs on the
# initiator above a gather (EXPLAIN (FORMAT JSON), every query of the benchmark):
#   count       how many such operators the plan has
#   layers      the fewest operators from one of them down to a gather, the gather counted (a CTE scan leads to
#               the plan of its CTE)
#   gathers     the kinds of cut (skein_gather's "Distributed") below them
#   right_*     for MARK and SINGLE joins, the right side with the most estimated rows: its shape (`constant`: a
#               list of values; `scan`: one gathered scan, with filters and projections over it; `complex`: more),
#               its estimated rows and the bytes of the files of its scans after pruning (each scan read on its own
#               with its static filters, the sum of read_bytes of skein_last_scans()). The bytes are left empty
#               when a gather below it is not a scan: EXPLAIN only names the first table of a gather of a join.
#               `(unpruned)` after the shape: a filter could not be applied on its own, the whole table counts.
#
# How the physical plan names the operators: WINDOW and STREAMING_WINDOW; UNION; INTERSECT and EXCEPT as SEMI and
# ANTI hash joins whose conditions are all "#i IS NOT DISTINCT FROM #i"; grouping sets as the UNION DuckDB's
# GroupingSetsOptimizer turns them into, of aggregates over CTE scans and of CTE scans (a grouping set others are
# computed from is a CTE; the aggregates of such a union count as part of it); UNGROUPED_AGGREGATE, `aggregate without keys (merge)` when it only merges the states a gather of an aggregate
# returns (no work for the workers, not counted as affected); CROSS_PRODUCT; joins of the types MARK and SINGLE;
# NESTED_LOOP_JOIN, PIECEWISE_MERGE_JOIN, IE_JOIN and BLOCKWISE_NL_JOIN of other types (no equality).
#
# The lines of a benchmark replace those of it in the two files. After them, per baseline: the queries with a cut
# of a scan or a join, how many are affected, the share of their returned_bytes in that of every query of the
# baseline, and the median and the largest initiator_cpu_share of the affected ones.
#
# Environment:
#   SKEIN_UB_REPS      measured runs per query, default 10 on the tables of the plan coverage (a run there takes
#                      milliseconds and ps counts the nodes' CPU time in hundredths of a second), 3 with --sf
#   SKEIN_UB_THREADS   threads of each node and of the initiator, default 2
#   SKEIN_UB_MEMORY    memory_limit of each node and of the initiator, default 2GB
#   SKEIN_UB_PORT      port of the first node, default 47851; the others follow it
#   SKEIN_UB_DATA      with --sf: a directory for the generated tables that is kept and used again
#
# When the script ends, also when it fails or is interrupted, it stops the nodes and removes its work directory
# under test/bench of the storage (see test/storage.sh).
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SKEIN="$(cd "$HERE/../.." && pwd)"
source "$HERE/../storage.sh"
DUCKDB="${DUCKDB:-$SKEIN_RELEASE}"
REPS="${SKEIN_UB_REPS:-}"
THREADS="${SKEIN_UB_THREADS:-2}"
MEMORY="${SKEIN_UB_MEMORY:-2GB}"
PORT="${SKEIN_UB_PORT:-47851}"
NODES=3
FILES=8
BENCHES=()
SF=""
while [ $# -gt 0 ]; do
	case "$1" in
	--fixture)
		[ $# -ge 2 ] || { echo "--fixture needs tpcds or tpch" >&2; exit 2; }
		BENCHES+=("$2")
		shift 2
		;;
	--sf)
		[ $# -ge 2 ] || { echo "--sf needs a scale factor" >&2; exit 2; }
		SF="$2"
		shift 2
		;;
	*) echo "usage: stage3_upper_bound.sh [--fixture tpcds|tpch] [--sf N]" >&2; exit 2 ;;
	esac
done
[ ${#BENCHES[@]} -gt 0 ] || BENCHES=(tpch tpcds)
if [ -z "$REPS" ]; then
	REPS=10
	[ -z "$SF" ] || REPS=3
fi
[ -x "$DUCKDB" ] || { echo "no build at $DUCKDB (make -f Makefile.static release)" >&2; exit 2; }
for bench in "${BENCHES[@]}"; do
	case "$bench" in
	tpch | tpcds) ;;
	*) echo "unknown benchmark $bench" >&2; exit 2 ;;
	esac
	[ -n "$SF" ] || [ -d "$SKEIN_LAKE/warehouse_$bench/db" ] ||
		{ echo "no tables for $bench; generate them with test/harness/lake/gen_tpc.sh $bench" >&2; exit 2; }
done
case "$SF" in
"" | [0-9]* ) ;;
*) echo "--sf needs a number" >&2; exit 2 ;;
esac

if /usr/bin/time -l true > /dev/null 2>&1; then
	measure=(/usr/bin/time -l)
	rss_mb() { awk '/maximum resident set size/ { printf "%.0f", $1 / 1048576 }' "$1"; }
elif /usr/bin/time -v true > /dev/null 2>&1; then
	measure=(/usr/bin/time -v)
	rss_mb() { awk -F': ' '/Maximum resident set size/ { printf "%.0f", $2 / 1024 }' "$1"; }
else
	echo "no /usr/bin/time that reports the peak memory of a process (-l or -v)" >&2
	exit 2
fi

ports=()
for i in $(seq 0 $((NODES - 1))); do ports+=($((PORT + i))); done
WORK="$SKEIN_STORAGE/test/bench/stage3_$$"
export SKEIN_CLUSTER_DIR="$WORK/nodes"
limits="SET threads = $THREADS; SET memory_limit = '$MEMORY'; SET temp_directory = '$WORK/tmp';"
cleanup() {
	trap - EXIT INT TERM
	"$HERE/../cluster/cluster.sh" stop "${ports[@]}" > /dev/null 2>&1
	rm -rf "$WORK"
}
trap cleanup EXIT
trap 'echo "interrupted" >&2; exit 130' INT TERM
mkdir -p "$WORK/tmp" "$WORK/cells" "$HERE/results"

# generate <benchmark> <dir>: the tables at scale factor SF, as files of consecutive rows
generate() {
	local gen="CALL dbgen(sf = $SF);"
	[ "$1" = tpch ] || gen="CALL dsdgen(sf = $SF);"
	echo "generating $1 at scale factor $SF under $2" >&2
	mkdir -p "$2"
	"$DUCKDB" -no-agent -list -noheader "$WORK/gen.db" -c "$limits SET preserve_insertion_order = false;" -c "$gen" \
		-c "SELECT table_name FROM duckdb_tables() ORDER BY 1" > "$WORK/tables.txt" 2> "$WORK/gen.log" || {
		tail -5 "$WORK/gen.log" >&2
		return 1
	}
	{
		echo "$limits SET preserve_insertion_order = false;"
		while read -r table; do
			for part in $(seq 0 $((FILES - 1))); do
				echo "COPY (SELECT * FROM $table WHERE rowid * $FILES // greatest((SELECT count(*) FROM $table), 1) = $part)" \
					"TO '$2/${table}_$part.parquet' (FORMAT parquet, COMPRESSION zstd);"
			done
		done < "$WORK/tables.txt"
	} | "$DUCKDB" -no-agent "$WORK/gen.db" > "$WORK/gen.log" 2>&1 || {
		tail -5 "$WORK/gen.log" >&2
		return 1
	}
	rm -f "$WORK/gen.db" "$WORK/gen.db.wal"
	touch "$2/done_${1}_sf$SF"
}

# views <benchmark> <data dir>: a view per table under the name the queries use
views() {
	if [ -z "$SF" ]; then
		for dir in "$SKEIN_LAKE/warehouse_$1/db"/*/; do
			echo "CREATE VIEW $(basename "$dir") AS FROM iceberg_cluster('${dir%/}');"
		done
		return
	fi
	for file in "$2"/*_0.parquet; do
		local table
		table="$(basename "$file" _0.parquet)"
		printf "CREATE VIEW %s AS FROM read_parquet([" "$table"
		for part in $(seq 0 $((FILES - 1))); do printf "'%s'," "$2/${table}_$part.parquet"; done
		echo "]);"
	done
}

SKEIN_NODE_SQL="$limits" "$HERE/../cluster/cluster.sh" start "${ports[@]}" >&2 || exit 1
nodes="$("$HERE/../cluster/cluster.sh" nodes "${ports[@]}")"
node_pids=()
for port in "${ports[@]}"; do node_pids+=("$(cat "$SKEIN_CLUSTER_DIR/$port.pid")"); done
# the CPU time of the nodes, in the form ps gives it, for .system
cpu_probe="echo @@cpu"
for pid in "${node_pids[@]}"; do cpu_probe="$cpu_probe \$(ps -o time= -p $pid)"; done

files_setting=""
[ -z "$SF" ] || files_setting="SET skein_distribute_files = true;"
# session: the initiator, as a client of the nodes
session() {
	"$DUCKDB" "${SKEIN_TEST_NODE_SESSION[@]}" -no-agent -list -noheader -separator $'\t' \
		-cmd "$limits SET GLOBAL skein_port = 0; SET skein_cluster_nodes = '$nodes'; $files_setting" "$@"
}

cat > "$WORK/analyze.py" <<'PY'
import json, re, sys

benchmark, baseline, parquet = sys.argv[1], sys.argv[2], sys.argv[3] == "1"
text = sys.stdin.read()
decoder = json.JSONDecoder()
WINDOWS = {"WINDOW", "STREAMING_WINDOW"}
AGGREGATES = {"HASH_GROUP_BY", "PERFECT_HASH_GROUP_BY", "UNGROUPED_AGGREGATE"}
NO_EQUALITY = {"NESTED_LOOP_JOIN", "PIECEWISE_MERGE_JOIN", "IE_JOIN", "BLOCKWISE_NL_JOIN"}
PASS = {"PROJECTION", "FILTER"}
MERGED = {"aggregate", "aggregate-exported", "inline"}
SETOP = re.compile(r"^#(\d+) IS NOT DISTINCT FROM #\1$")


def info(node):
    return node.get("extra_info") or {}


def through(node):
    while node["name"] in PASS and len(node["children"]) == 1:
        node = node["children"][0]
    return node


def table_of(location):
    name = location.rstrip("/").split("/")[-1]
    return re.sub(r"_[0-9]+\.parquet$", "", name) if parquet else name


def analyze(nr, plans):
    ctes = {}

    def register(node):
        if node["name"] == "CTE":
            ctes[info(node).get("Table Index")] = node["children"][0]
        for child in node["children"]:
            register(child)

    for root in plans:
        register(root)

    def children(node):
        if node["name"] == "CTE_SCAN":
            definition = ctes.get(info(node).get("CTE Index"))
            return [definition] if definition is not None else []
        return node["children"]

    depth_memo = {}

    def gather_depth(node):
        # fewest operators down to a gather, and the kinds of cut below
        key = id(node)
        if key in depth_memo:
            return depth_memo[key]
        depth_memo[key] = (None, set())
        if node["name"] == "SKEIN_GATHER":
            result = (0, {info(node).get("Distributed", "?")})
        else:
            best, kinds = None, set()
            for child in children(node):
                depth, below = gather_depth(child)
                kinds |= below
                if depth is not None and (best is None or depth + 1 < best):
                    best = depth + 1
            result = (best, kinds)
        depth_memo[key] = result
        return result

    def gathers(node, seen):
        if id(node) in seen:
            return []
        seen.add(id(node))
        if node["name"] == "SKEIN_GATHER":
            return [node]
        found = []
        for child in children(node):
            found += gathers(child, seen)
        return found

    levels = set()

    def grouping_set_levels(union):
        # the aggregates of a union of aggregates over CTE scans and of CTE scans, or None: a level of grouping
        # sets that others are computed from is a CTE
        found, ctes_read = [], set()
        for child in union["children"]:
            child = through(child)
            if child["name"] == "UNION":
                inner = grouping_set_levels(child)
                if inner is None:
                    return None
                found += inner[0]
                ctes_read |= inner[1]
                continue
            if child["name"] == "CTE_SCAN":
                # the finest grouping set, the CTE itself
                ctes_read.add(info(child).get("CTE Index"))
                continue
            if child["name"] not in AGGREGATES or len(child["children"]) != 1:
                return None
            source = through(child["children"][0])
            if source["name"] != "CTE_SCAN":
                return None
            found.append(child)
            ctes_read.add(info(source).get("CTE Index"))
        return (found, ctes_read) if found else None

    def category(node):
        name, extra = node["name"], info(node)
        join_type = extra.get("Join Type")
        if name in WINDOWS:
            return "window"
        if name == "UNION":
            grouping = grouping_set_levels(node)
            if grouping is not None:
                levels.update(id(level) for level in grouping[0])
                return "grouping sets"
            return "union"
        if join_type in ("MARK", "SINGLE"):
            return join_type + " join"
        if join_type in ("SEMI", "ANTI"):
            conditions = extra.get("Conditions")
            conditions = conditions if isinstance(conditions, list) else [conditions]
            if conditions and all(isinstance(c, str) and SETOP.match(c) for c in conditions):
                return "intersect" if join_type == "SEMI" else "except"
        if name == "CROSS_PRODUCT":
            return "cross product"
        if name in NO_EQUALITY:
            return "no-equality join"
        if name == "UNGROUPED_AGGREGATE" and id(node) not in levels:
            source = through(node["children"][0]) if node["children"] else None
            if source is not None and source["name"] == "SKEIN_GATHER" and info(source).get("Distributed") in MERGED:
                return "aggregate without keys (merge)"
            return "aggregate without keys"
        return None

    def right_side(join):
        right = join["children"][1]
        rows = int(info(right).get("Estimated Cardinality", "0") or 0)
        bottom = through(right)
        below = gathers(right, set())
        if bottom["name"] == "COLUMN_DATA_SCAN":
            shape = "constant"
        elif bottom["name"] == "SKEIN_GATHER" and info(bottom).get("Distributed") == "scan":
            shape = "scan"
        else:
            shape = "complex"
        scans = []
        for gather in below:
            extra = info(gather)
            if extra.get("Distributed") != "scan":
                scans = None
                break
            filters = []
            for key, value in extra.items():
                if "SKEIN_SPLIT_SCAN" not in key:
                    continue
                for text in value if isinstance(value, list) else [value]:
                    if text != "-" and not text.startswith("optional:"):
                        filters.append(text)
            scans.append((table_of(extra.get("Table", "")), " AND ".join(filters)))
        return shape, rows, scans

    found = {}
    order = []

    def walk(node, seen):
        if id(node) in seen:
            return
        seen.add(id(node))
        kind = category(node)
        if kind is not None:
            depth, kinds = gather_depth(node)
            if depth is not None:
                if kind not in found:
                    found[kind] = {"count": 0, "layers": depth, "gathers": set(), "right": None}
                    order.append(kind)
                entry = found[kind]
                entry["count"] += 1
                entry["layers"] = min(entry["layers"], depth)
                entry["gathers"] |= kinds
                if kind in ("MARK join", "SINGLE join"):
                    side = right_side(node)
                    if entry["right"] is None or side[1] > entry["right"][1]:
                        entry["right"] = side
        for child in node["children"]:
            walk(child, seen)

    seen = set()
    for root in plans:
        walk(root, seen)
    for kind in order:
        entry = found[kind]
        shape, rows, scans = entry["right"] if entry["right"] else ("", "", None)
        spec = "" if scans is None else json.dumps(scans)
        print("\t".join(str(x) for x in (benchmark, baseline, nr, kind, entry["count"], entry["layers"],
                                         ",".join(sorted(entry["gathers"])), shape, rows, spec)))


for part in text.split("@@query ")[1:]:
    nr, _, rest = part.partition("\n")
    start = rest.find("[")
    if start < 0:
        print("query %s: no plan: %s" % (nr, rest.strip()[:300]), file=sys.stderr)
        continue
    try:
        plans, _ = decoder.raw_decode(rest, start)
    except ValueError as error:
        print("query %s: %s" % (nr, error), file=sys.stderr)
        continue
    analyze(nr.strip(), plans)
PY

# right_bytes <benchmark> <data dir> <json of [table, filter] pairs>: the bytes of their files after pruning, and
# "unpruned" when a filter had to be left out
right_bytes() {
	local total=0 unpruned="" table filter bytes output
	while IFS=$'\t' read -r table filter; do
		bytes=""
		if [ -n "$filter" ]; then
			output="$(session -c "$(views "$1" "$2")" \
				-c "CREATE TEMP TABLE x AS SELECT max(COLUMNS(*)) FROM (SELECT * FROM $table WHERE $filter)" \
				-c "SELECT '@@bytes', coalesce(sum(read_bytes), 0) FROM skein_last_scans()" 2>&1)"
			# after an error skein_last_scans() is that of no statement
			grep -qi 'error' <<< "$output" || bytes="$(sed -n $'s/^@@bytes\t//p' <<< "$output")"
		fi
		if [ -z "$bytes" ]; then
			[ -z "$filter" ] || unpruned=" (unpruned)"
			output="$(session -c "$(views "$1" "$2")" \
				-c "CREATE TEMP TABLE x AS SELECT max(COLUMNS(*)) FROM (SELECT * FROM $table)" \
				-c "SELECT '@@bytes', coalesce(sum(read_bytes), 0) FROM skein_last_scans()" 2>&1)"
			grep -qi 'error' <<< "$output" || bytes="$(sed -n $'s/^@@bytes\t//p' <<< "$output")"
		fi
		[ -n "$bytes" ] || { echo "error"; return; }
		total=$((total + bytes))
	done < <(python3 -I -c 'import json, sys
for table, condition in json.loads(sys.argv[1]):
    print(table + "\t" + condition)' "$3")
	echo "$total$unpruned"
}

# cpu_seconds <ps time>...: their sum in seconds ([[H:]M:]S[.ss] each)
cpu_seconds() {
	printf '%s\n' "$@" | awk -F: '{ s = 0; for (i = 1; i <= NF; i++) s = s * 60 + $i; total += s } END { printf "%.3f", total }'
}

# cell <benchmark> <data dir> <query file> <settings> <name>: prints seconds, initiator CPU, workers' CPU, peak MB,
# returned rows and bytes of the last run
cell() {
	local out="$WORK/cells/$5"
	{
		views "$1" "$2"
		echo "$4"
		echo ".mode trash"
		echo "$(cat "$3");"
		echo ".mode tabs"
		echo ".system $cpu_probe"
		echo ".mode trash"
		echo ".timer on"
		for _ in $(seq 1 "$REPS"); do echo "$(cat "$3");"; done
		echo ".timer off"
		echo ".mode tabs"
		echo ".system $cpu_probe"
		echo "SELECT '@@scans', coalesce(sum(rows), 0), coalesce(sum(bytes), 0) FROM skein_last_scans();"
	} > "$out.sql"
	"${measure[@]}" "$DUCKDB" "${SKEIN_TEST_NODE_SESSION[@]}" -no-agent -list -noheader -separator $'\t' \
		-cmd "$limits SET GLOBAL skein_port = 0; SET skein_cluster_nodes = '$nodes'; $files_setting" \
		< "$out.sql" > "$out.out" 2> "$out.err"
	local rc=$?
	if [ "$rc" != 0 ] || grep -qE '(^|[^a-z])Error:' "$out.out" "$out.err" ||
		[ "$(grep -c 'Run Time (s)' "$out.out")" != "$REPS" ] || [ "$(grep -c '^@@cpu' "$out.out")" != 2 ]; then
		grep -hE 'Error' "$out.out" "$out.err" | head -2 | cut -c1-300 | sed "s/^/$5: /" >&2
		echo "error"
		return 1
	fi
	local seconds initiator before after workers
	seconds="$(grep -oE 'Run Time \(s\): real [0-9.]+' "$out.out" | awk '{ print $5 }' | sort -g |
		awk '{ t[NR] = $1 } END { if (NR % 2) print t[(NR + 1) / 2]; else printf "%.6f\n", (t[NR / 2] + t[NR / 2 + 1]) / 2 }')"
	initiator="$(grep -oE 'user [0-9.]+ sys [0-9.]+' "$out.out" |
		awk -v reps="$REPS" '{ s += $2 + $4 } END { printf "%.4f", s / reps }')"
	# shellcheck disable=SC2046
	before="$(cpu_seconds $(grep '^@@cpu' "$out.out" | head -1 | cut -d' ' -f2-))"
	# shellcheck disable=SC2046
	after="$(cpu_seconds $(grep '^@@cpu' "$out.out" | tail -1 | cut -d' ' -f2-))"
	workers="$(awk -v a="$after" -v b="$before" -v reps="$REPS" 'BEGIN { printf "%.4f", (a - b) / reps }')"
	echo "$seconds $initiator $workers $(rss_mb "$out.err") $(sed -n $'s/^@@scans\t//p' "$out.out" | tail -1 | tr '\t' ' ')"
}

upper="$HERE/results/stage3_upper_bound.tsv"
affected="$HERE/results/stage3_affected.tsv"
upper_header="benchmark	sf	baseline	query	cuts	affected	returned_rows	returned_bytes	run_returned_rows	run_returned_bytes	seconds	initiator_cpu_s	workers_cpu_s	initiator_cpu_share	initiator_rss_mb"
affected_header="benchmark	sf	baseline	query	operator	count	layers	gathers	right_side	right_rows	right_file_bytes"
new_upper="$WORK/upper.tsv"
new_affected="$WORK/affected.tsv"
: > "$new_upper"
: > "$new_affected"
sf_name="${SF:-fixture}"
failed=0

for bench in "${BENCHES[@]}"; do
	data=""
	if [ -n "$SF" ]; then
		data="${SKEIN_UB_DATA:-$WORK/data}/${bench}_sf$SF"
		if [ -f "$data/done_${bench}_sf$SF" ]; then
			echo "tables of $bench at scale factor $SF in $data" >&2
		else
			generate "$bench" "$data" || exit 1
		fi
	fi
	count=22
	[ "$bench" = tpch ] || count=99
	mkdir -p "$WORK/q_$bench"
	for nr in $(seq 1 "$count"); do
		"$DUCKDB" -no-agent -list -noheader -c "SELECT query FROM ${bench}_queries() WHERE query_nr = $nr" |
			sed 's/;[[:space:]]*$//' > "$WORK/q_$bench/$nr.sql"
	done
	for config in default shuffle; do
		baseline="$bench"
		settings=""
		if [ "$config" = shuffle ]; then
			baseline="${bench}_shuffle"
			settings="SET skein_broadcast_max_bytes = 1;"
		fi
		echo "$baseline: plans" >&2
		{
			views "$bench" "$data"
			echo "$settings"
			for nr in $(seq 1 "$count"); do
				echo "SELECT '@@query $nr';"
				echo "EXPLAIN (FORMAT JSON) $(cat "$WORK/q_$bench/$nr.sql");"
			done
		} | session 2>&1 | sed $'s/\x1b\\[[0-9;]*m//g' > "$WORK/explain_$baseline.txt"
		parquet=0
		[ -z "$SF" ] || parquet=1
		python3 -I "$WORK/analyze.py" "$bench" "$baseline" "$parquet" < "$WORK/explain_$baseline.txt" > "$WORK/ops_$baseline.tsv" ||
			failed=1
		while IFS=$'\t' read -r b base nr op n layers kinds shape rows spec; do
			bytes=""
			[ -z "$spec" ] || bytes="$(right_bytes "$bench" "$data" "$spec")"
			case "$bytes" in
			*" (unpruned)")
				shape="$shape (unpruned)"
				bytes="${bytes% (unpruned)}"
				;;
			error) failed=1 ;;
			esac
			printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$b" "$sf_name" "$base" "$nr" "$op" "$n" "$layers" \
				"$kinds" "$shape" "$rows" "$bytes" >> "$new_affected"
		done < "$WORK/ops_$baseline.tsv"

		base_file="$SKEIN/test/plan_coverage/baseline/$baseline.tsv"
		metrics_file="$SKEIN/test/plan_coverage/baseline/${baseline}_metrics.tsv"
		scope="$(awk -F'\t' '{
			n = split($5, cut, ", ")
			for (i = 1; i <= n; i++) { split(cut[i], kind, " "); if (kind[1] == "scan" || kind[1] == "join") { print $1; break } }
		}' "$base_file")"
		for nr in $scope; do
			cuts="$(awk -F'\t' -v q="$nr" '$1 == q { print $5 }' "$base_file")"
			returned="$(awk -F'\t' -v q="$nr" 'NR > 1 && $1 == q { print $2 "\t" $3 }' "$metrics_file")"
			is_affected=no
			awk -F'\t' -v q="$nr" '$3 == q && $4 != "aggregate without keys (merge)" { found = 1 } END { exit !found }' \
				"$WORK/ops_$baseline.tsv" && is_affected=yes
			echo "$baseline: query $nr" >&2
			measured="$(cell "$bench" "$data" "$WORK/q_$bench/$nr.sql" "$settings" "${baseline}_$nr")" || failed=1
			if [ "$measured" = error ]; then
				line="error	error	error	error	error	error	error	error"
			else
				read -r seconds initiator workers rss run_rows run_bytes <<< "$measured"
				share="$(awk -v i="$initiator" -v w="$workers" 'BEGIN { if (i + w > 0) printf "%.4f", i / (i + w) }')"
				line="$run_rows	$run_bytes	$seconds	$initiator	$workers	$share	$rss"
			fi
			printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$bench" "$sf_name" "$baseline" "$nr" "$cuts" "$is_affected" \
				"$returned" "$line" >> "$new_upper"
		done
	done
done

# merge <file> <header> <new lines>: the lines of the benchmarks and scale run here replace theirs
merge() {
	local kept="$WORK/kept"
	{
		[ -f "$1" ] && tail -n +2 "$1" | awk -F'\t' -v benches="${BENCHES[*]}" -v sf="$sf_name" '
			BEGIN { n = split(benches, b, " "); for (i = 1; i <= n; i++) run[b[i]] = 1 }
			!($1 in run && $2 == sf)'
		cat "$3"
	} | sort -t$'\t' -k1,1 -k2,2 -k3,3 -k4,4n > "$kept"
	{
		echo "$2"
		cat "$kept"
	} > "$1"
}
merge "$upper" "$upper_header" "$new_upper"
merge "$affected" "$affected_header" "$new_affected"

column -t -s $'\t' "$new_upper"
echo
column -t -s $'\t' "$new_affected"
echo
for bench in "${BENCHES[@]}"; do
	for baseline in "$bench" "${bench}_shuffle"; do
		all="$(awk -F'\t' 'NR > 1 && $3 ~ /^[0-9]+$/ { s += $3 } END { print s + 0 }' \
			"$SKEIN/test/plan_coverage/baseline/${baseline}_metrics.tsv")"
		awk -F'\t' -v base="$baseline" -v all="$all" '
			$3 == base { scoped++; if ($6 == "yes") { hit++; bytes += $8; if ($14 != "" && $14 != "error") share[++n] = $14 } }
			END {
				for (i = 1; i <= n; i++) for (j = i + 1; j <= n; j++) if (share[j] < share[i]) { t = share[i]; share[i] = share[j]; share[j] = t }
				median = n == 0 ? 0 : (n % 2 ? share[(n + 1) / 2] : (share[n / 2] + share[n / 2 + 1]) / 2)
				printf "%-14s scan/join cuts %3d  affected %3d  returned_bytes %d of %d (%.2f%%)  initiator CPU share median %.4f  max %.4f\n",
					base, scoped, hit, bytes, all, (all > 0 ? 100 * bytes / all : 0), median, (n == 0 ? 0 : share[n])
			}' "$new_upper"
	done
done
exit $failed
