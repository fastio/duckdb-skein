#!/usr/bin/env bash
# What sending the small side of a join once and merging sorted results on the initiator could gain at most, with
# the planner as it is, on the tables of the plan coverage (test/plan_coverage, three in-process workers):
#
#   test/bench/upper_bound.sh [tpch] [tpcds]    both by default; writes results/stage2_upper_bound.tsv
#
# A line per measured item, under a header: block, benchmark, item, part, whole and ratio (part / whole).
#
#   broadcast-read   a query in which every worker reads a table in full (a `broadcast` cut). part: the bytes the
#                    workers read beyond what one worker reads, the sum of read_bytes of skein_last_scans() with three
#                    workers less the same with one; whole: that sum with three workers. A table every worker reads
#                    in full is read once with one worker, the other scans as much as with three.
#   initiator-sort   a query that ends in ORDER BY (with or without LIMIT). part: the seconds of the initiator's
#                    topmost ORDER_BY or TOP_N operator in EXPLAIN ANALYZE, which adds the time of its threads up;
#                    whole: the query's latency there. The median of SKEIN_UB_REPS runs after one that warms up.
#   decode-factor    a table some query reads in full on every worker, all its columns and rows. part: the bytes of
#                    the rows the workers returned, as the allocation size of their chunks (`bytes` of
#                    skein_last_scans(), the measure of exchange_bytes_out); whole: the bytes of its files
#                    (read_bytes), what the planner compares with skein_broadcast_max_bytes.
#
# After the lines, per block: how many items, the median and the largest ratio, and sum(part) / sum(whole).
#
# Environment:
#   SKEIN_UB_REPS      EXPLAIN ANALYZE runs per ordered query, default 3
#   SKEIN_UB_THREADS   threads of the session (the workers run in it), default 4
#   SKEIN_UB_MEMORY    memory_limit of the session, default 4GB
#   SKEIN_UB_OUT       the result file, default results/stage2_upper_bound.tsv next to this script
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$HERE/../storage.sh"
DUCKDB="${DUCKDB:-$SKEIN_RELEASE}"
REPS="${SKEIN_UB_REPS:-3}"
THREADS="${SKEIN_UB_THREADS:-4}"
MEMORY="${SKEIN_UB_MEMORY:-4GB}"
OUT="${SKEIN_UB_OUT:-$HERE/results/stage2_upper_bound.tsv}"
BENCHES=("$@")
[ ${#BENCHES[@]} -gt 0 ] || BENCHES=(tpch tpcds)
[ -x "$DUCKDB" ] || { echo "no build at $DUCKDB (make -f Makefile.static release)" >&2; exit 2; }
for bench in "${BENCHES[@]}"; do
	case "$bench" in
	tpch | tpcds) ;;
	*) echo "unknown benchmark $bench" >&2; exit 2 ;;
	esac
	[ -d "$SKEIN_LAKE/warehouse_$bench/db" ] ||
		{ echo "no tables for $bench; generate them with test/harness/lake/gen_tpc.sh $bench" >&2; exit 2; }
done

views() { # benchmark
	for dir in "$SKEIN_LAKE/warehouse_$1/db"/*/; do
		echo "CREATE VIEW $(basename "$dir") AS FROM iceberg_cluster('${dir%/}');"
	done
}

# session <workers>: runs stdin after the settings of a measurement, the last line of its output is what it says
session() {
	"$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -list -separator $'\t' -noheader \
		-cmd "SET threads = $THREADS" -cmd "SET memory_limit = '$MEMORY'" -cmd "SET skein_local_workers = $1" 2>&1 |
		sed $'s/\x1b\\[[0-9;]*m//g'
}

# the topmost ORDER_BY or TOP_N of each profile on stdin, and the latency, as "<seconds>\t<latency>"
sort_times() {
	python3 -I -c '
import json, sys
text = sys.stdin.read()
decoder = json.JSONDecoder()
i = text.find("{")
while i >= 0:
    profile, end = decoder.raw_decode(text, i)
    def find(node):
        if node.get("type") in ("ORDER_BY", "TOP_N"):
            return node.get("timing", 0.0)
        for child in node.get("children", []):
            found = find(child)
            if found is not None:
                return found
        return None
    seconds = None
    for root in profile.get("operator", []):
        seconds = find(root)
        if seconds is not None:
            break
    print("%s\t%.6f" % ("%.6f" % seconds if seconds is not None else "", profile["query"]["total_time"]))
    i = text.find("{", end)
'
}

lines="$(mktemp)"
tables="$(mktemp)"
trap 'rm -f "$lines" "$tables"' EXIT
for bench in "${BENCHES[@]}"; do
	count=22
	[ "$bench" = tpch ] || count=99
	for nr in $(seq 1 "$count"); do
		query="$("$DUCKDB" -no-agent -list -noheader -c "SELECT query FROM ${bench}_queries() WHERE query_nr = $nr" | sed 's/;[[:space:]]*$//')"
		quote="'"
		text="${query//$quote/$quote$quote}"
		explains=""
		for _ in $(seq 1 "$REPS"); do
			explains="$explains
EXPLAIN (ANALYZE, FORMAT JSON) $query;"
		done
		row="$(session 3 <<SQL | tail -1
$(views "$bench")
CREATE TEMP TABLE c AS $query;
CREATE TEMP TABLE m AS FROM skein_last_scans();
CREATE TEMP TABLE cuts AS FROM skein_last_cuts();
SELECT (SELECT coalesce(sum(read_bytes), 0) FROM m),
  coalesce(list_contains(json_extract_string(json_serialize_sql('$text')::JSON,
                                             '\$.statements[0].node.modifiers[*].type'), 'ORDER_MODIFIER'), false),
  (SELECT coalesce(string_agg(DISTINCT detail, ',' ORDER BY detail), '-') FROM cuts WHERE kind = 'broadcast');
SQL
)"
		if [ "$(printf '%s\n' "$row" | awk -F'\t' '{ print NF }')" != 3 ]; then
			echo "$bench $nr: $row" >&2
			continue
		fi
		read_bytes="$(cut -f1 <<<"$row")"
		ordered="$(cut -f2 <<<"$row")"
		broadcasts="$(cut -f3 <<<"$row")"
		if [ "$broadcasts" != - ]; then
			tr ',' '\n' <<<"$broadcasts" >> "$tables"
			one="$(session 1 <<SQL | tail -1
$(views "$bench")
CREATE TEMP TABLE c AS $query;
SELECT coalesce(sum(read_bytes), 0) FROM skein_last_scans();
SQL
)"
			printf 'broadcast-read\t%s\t%s\t%s\t%s\n' "$bench" "$nr" "$((read_bytes - one))" "$read_bytes" >> "$lines"
		fi
		if [ "$ordered" = true ]; then
			times="$(session 3 <<SQL | sort_times
$(views "$bench")
CREATE TEMP TABLE warm AS $query;
$explains
SQL
)"
			median="$(printf '%s\n' "$times" | awk -F'\t' '$1 != "" { print $1 / $2 "\t" $1 "\t" $2 }' | sort -g |
				awk -v reps="$REPS" '{ line[NR] = $0 } END { if (NR == reps) print line[int((NR + 1) / 2)] }')"
			if [ -n "$median" ]; then
				printf 'initiator-sort\t%s\t%s\t%s\t%s\n' "$bench" "$nr" "$(cut -f2 <<<"$median")" \
					"$(cut -f3 <<<"$median")" >> "$lines"
			else
				echo "$bench $nr: no ORDER_BY or TOP_N on the initiator in $REPS runs" >&2
			fi
		fi
	done
done

for location in $(sort -u "$tables"); do
	row="$(session 3 <<SQL | tail -1
CREATE TEMP TABLE x AS FROM iceberg_cluster('$location');
SELECT coalesce(sum(bytes), 0), coalesce(sum(read_bytes), 0) FROM skein_last_scans();
SQL
)"
	warehouse="$(basename "$(dirname "$(dirname "$location")")")"
	printf 'decode-factor\t%s\t%s\t%s\t%s\n' "${warehouse#warehouse_}" "$(basename "$location")" "$(cut -f1 <<<"$row")" \
		"$(cut -f2 <<<"$row")" >> "$lines"
done

{
	printf 'block\tbenchmark\titem\tpart\twhole\tratio\n'
	awk -F'\t' 'BEGIN { OFS = "\t" } { print $0, ($5 > 0 ? sprintf("%.4f", $4 / $5) : "") }' "$lines"
} > "$OUT"
column -t -s $'\t' "$OUT"
echo
awk -F'\t' 'NR > 1 && $6 != "" { print $1 "\t" $6 }' "$OUT" | sort -k1,1 -k2,2g |
	awk -F'\t' '{ r[$1, ++n[$1]] = $2; blocks[$1] = 1 } END {
		for (b in blocks) {
			m = n[b] % 2 ? r[b, (n[b] + 1) / 2] : (r[b, n[b] / 2] + r[b, n[b] / 2 + 1]) / 2
			printf "%-16s items %3d  median %.4f  max %.4f\n", b, n[b], m, r[b, n[b]]
		}
	}' | sort
awk -F'\t' 'NR > 1 { part[$1] += $4; whole[$1] += $5 } END {
	for (b in part) printf "%-16s sum(part) / sum(whole) %.4f\n", b, (whole[b] > 0 ? part[b] / whole[b] : 0)
}' "$OUT" | sort
