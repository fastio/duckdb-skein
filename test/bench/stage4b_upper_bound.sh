#!/usr/bin/env bash
# How many rows three rules could keep from being exchanged, measured before any of them exists:
#   (a) setop      the inputs of TPC-DS q14's INTERSECTs deduplicated on each worker before the exchange
#   (b) rank       a ranking window under "<= N" computed on each worker first, keeping N rows per partition
#                  (window_part of bench.py, and the TPC-DS queries whose EXPLAIN has such a filter over a window)
#   (c) single     window_single of bench.py: each worker sends its first 100 rows to the SINGLE stage
#   (d) union      an aggregate above UNION ALL computed in each branch first (q2, q5, q54), and the queries
#                  with a LIMIT or top-n right above a UNION ALL
#
#   test/bench/stage4b_upper_bound.sh <sf> <TPC-DS data dir> <TPC-H data dir>
#
# The data dirs hold Parquet files <table>_<n>.parquet (stage3_prereq.sh, join_bench.sh). Three nodes on this
# machine, SKEIN_UB_THREADS (2) threads and SKEIN_UB_MEMORY (2GB) each; the initiator is a session of its own
# process with as many threads and 1GB. Counts that need no cluster run in a process of their own, 4 threads, 3GB.
#
# results/stage4b_upper_bound.tsv gets one line per number: section query part metric value note
#   count            rows of an input or branch (one process)
#   distinct         its distinct rows, or distinct grouping keys (one process)
#   worker_distinct  the same summed over the workers: the groups each worker returns for a GROUP BY of the input,
#                    distributed as by default (skein_last_scans().rows); what deduplicating on each worker leaves
#   exchange_rows_out  the rows a stage sends, with skein_stage_graph on, its gate off and skein_exchange_elimination
#                    on (the configuration exchange elimination was measured in); part is "stage<from>-><to>", note
#                    the first operator of the sending stage and the operators of the receiving one
#   window_input, passed, partitions, n, bound_pnw (partitions x N x workers), bound_wp (workers x passed)
#   limit_over_union, agg_over_union  how many queries have such an operator; note lists them
# SKEIN_UB_SECTIONS picks some of the sections (default: all four); lines of an earlier run of the same scale
# factor and section are replaced.
#
# Environment: SKEIN_UB_THREADS, SKEIN_UB_MEMORY, SKEIN_UB_PORT (47891 and the two after it).
# The nodes and the working directory go when the script ends, also when it fails or is interrupted.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$HERE/../storage.sh"
DUCKDB="${DUCKDB:-$SKEIN_RELEASE}"
SF="${1:?usage: stage4b_upper_bound.sh <sf> <TPC-DS data dir> <TPC-H data dir>}"
DS="$(cd "${2:?TPC-DS data dir}" && pwd)"
H="$(cd "${3:?TPC-H data dir}" && pwd)"
THREADS="${SKEIN_UB_THREADS:-2}"
MEMORY="${SKEIN_UB_MEMORY:-2GB}"
PORT="${SKEIN_UB_PORT:-47891}"
NODES=3
[ -x "$DUCKDB" ] || { echo "no build at $DUCKDB" >&2; exit 2; }
ports=()
for i in $(seq 0 $((NODES - 1))); do ports+=($((PORT + i))); done
WORK="$SKEIN_STORAGE/test/bench/stage4b_ub_$$"
export SKEIN_CLUSTER_DIR="$WORK/nodes"
cleanup() {
	trap - EXIT INT TERM
	"$HERE/../cluster/cluster.sh" stop "${ports[@]}" > /dev/null 2>&1
	rm -rf "$WORK"
}
trap cleanup EXIT
trap 'echo "interrupted" >&2; exit 130' INT TERM
mkdir -p "$WORK/tmp" "$HERE/results"

views() { # <data dir>
	local file table
	for file in "$1"/*_0.parquet; do
		table="$(basename "$file" _0.parquet)"
		printf "CREATE VIEW %s AS FROM read_parquet('%s/%s_[0-9]*.parquet');" "$table" "$1" "$table"
	done
}
DS_VIEWS="$(views "$DS")"
H_VIEWS="$(views "$H")"
SKEIN_NODE_SQL="SET threads = $THREADS; SET memory_limit = '$MEMORY'; SET temp_directory = '$WORK/tmp';" \
	"$HERE/../cluster/cluster.sh" start "${ports[@]}" > /dev/null || exit 1
nodes="$("$HERE/../cluster/cluster.sh" nodes "${ports[@]}")"
CLUSTER="SET threads = $THREADS; SET memory_limit = '1GB'; SET temp_directory = '$WORK/tmp'; SET GLOBAL skein_port = 0;
SET skein_cluster_nodes = '$nodes'; SET skein_distribute_files = true;"
STAGES="SET skein_stage_graph = true; SET skein_stage_graph_gate = false; SET skein_exchange_elimination = 'on';"
LOCAL="SET threads = 4; SET memory_limit = '3GB'; SET temp_directory = '$WORK/tmp';"

LINES="$WORK/lines.tsv"
: > "$LINES"
emit() { # <section> <query> <part> <metric> <value> [note]
	printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$SF" "$1" "$2" "$3" "$4" "${5:--}" "${6:--}" | tee -a "$LINES"
}
duck() { # <session sql> <out>, the statements on stdin
	{ echo "$1"; cat; } | "$DUCKDB" "${SKEIN_TEST_NODE_SESSION[@]}" -no-agent -noheader > "$2" 2>&1
	if grep -qE '(^|[^a-z])Error:' "$2"; then
		grep -m2 -E 'Error' "$2" | cut -c1-300 >&2
		return 1
	fi
}
query_text() { # <tpcds|tpch> <number>
	"$DUCKDB" -no-agent -list -noheader -c "SELECT query FROM ${1}_queries() WHERE query_nr = $2" |
		sed 's/;[[:space:]]*$//'
}
# local_value <views> <sql>: the one value the query returns, in a process without nodes
local_value() {
	printf '%s\n' ".mode list" "$2;" | duck "$LOCAL $1" "$WORK/local.out" && tail -1 "$WORK/local.out"
}
# worker_groups <views> <sql of the keys>: the groups the workers return for GROUP BY ALL of the keys, summed
worker_groups() {
	printf '%s\n' ".mode trash" "SELECT *, count(*) FROM ($2) GROUP BY ALL;" ".mode list" \
		"SELECT CASE WHEN (SELECT count(*) FROM skein_last_cuts() WHERE kind = 'aggregate') = 1
		THEN (SELECT sum(rows) FROM skein_last_scans() WHERE stage = 0) END;" |
		duck "$CLUSTER $1" "$WORK/groups.out" && tail -1 "$WORK/groups.out"
}
# input <section> <query> <part> <views> <sql of the keys>: count, distinct and worker_distinct of an input
input() {
	emit "$1" "$2" "$3" count "$(local_value "$4" "SELECT count(*) FROM ($5)")"
	emit "$1" "$2" "$3" distinct "$(local_value "$4" "SELECT count(*) FROM (SELECT DISTINCT * FROM ($5))")"
	local groups
	groups="$(worker_groups "$4" "$5")"
	emit "$1" "$2" "$3" worker_distinct "${groups:--}" "$([ -n "$groups" ] || echo 'not a distributed aggregate')"
}

STAGE_PY='
import re, sys
explain, scans = sys.argv[1], sys.argv[2]
boxes, box, stage = [], None, None
for line in open(explain, encoding="utf-8").read().split("\n"):
    if line == "----":
        box = None
        continue
    m = re.match(r"Stage (\d+):", line)
    if m:
        if box is None:
            box = {}
            boxes.append(box)
        stage = box.setdefault(int(m.group(1)), {"head": "", "ops": []})
        continue
    if box is None:
        continue
    if line.startswith("↳ "):
        stage["ops"].append(line[2:])
    elif not stage["ops"]:
        stage["head"] += " " + line
rows = {}
for line in open(scans, encoding="utf-8"):
    scan_id, number, out = line.rstrip("\n").split("\t")
    rows.setdefault(scan_id, {})[int(number)] = int(out)
used = set()
for box in boxes:
    candidates = [s for s in rows if s not in used and max(rows[s]) == max(box)]
    if not candidates:
        continue
    used.add(candidates[0])
    out = rows[candidates[0]]
    for number, stage in sorted(box.items()):
        to = re.search(r"writes exchange \d+ \(([^)]*)\) to (stage (\d+)|the initiator)", stage["head"])
        if not to or to.group(3) is None:
            continue
        target = box[int(to.group(3))]
        names = [re.split(r"[ :]", op)[0] for op in target["ops"]]
        kept = [n for n in names if n not in ("PROJECTION", "SKEIN_EXCHANGE_SCAN", "COMPARISON_JOIN", "FILTER")]
        note = "%s (%s) | to %s" % (stage["ops"][0].split(":")[0], to.group(1), ",".join(dict.fromkeys(kept)) or "-")
        print("stage%d->%s\t%d\t%s" % (number, to.group(3), out.get(number, 0), note))
'
# exchanges <section> <query> <views> <sql>: the rows each stage sends, in the stage graph configuration
exchanges() {
	printf '%s\n' ".mode line" "EXPLAIN $4;" | duck "$CLUSTER $STAGES $3" "$WORK/explain.out" || return
	python3 -I "$HERE/explain_stages.py" "$WORK/explain.out" > "$WORK/stages.txt"
	printf '%s\n' ".mode trash" "$4;" ".mode list" \
		"SELECT '@@' || scan_id || chr(9) || stage || chr(9) || sum(exchange_rows_out) FROM skein_last_scans()
		WHERE scan_id IN (SELECT scan_id FROM skein_last_scans() WHERE stage > 0) GROUP BY scan_id, stage;" |
		duck "$CLUSTER $STAGES $3" "$WORK/run.out" || return
	sed -n 's/^@@//p' "$WORK/run.out" > "$WORK/scans.tsv"
	local total=0 part rows note
	while IFS=$'\t' read -r part rows note; do
		emit "$1" "$2" "$part" exchange_rows_out "$rows" "$note"
		total=$((total + rows))
	done < <(python3 -I -c "$STAGE_PY" "$WORK/stages.txt" "$WORK/scans.tsv")
	emit "$1" "$2" all exchange_rows_out "$total" "$([ -s "$WORK/stages.txt" ] || echo 'no stages')"
}

PLAN_PY='
import json, re, sys
mode, path, query = sys.argv[1], sys.argv[2], sys.argv[3]
data = json.load(open(path, encoding="utf-8"))
roots = data["operator"] if isinstance(data, dict) else data
name = lambda n: n.get("name") or n.get("type")
kids = lambda n: n.get("children", [])
info = lambda n: n.get("extra_info", {})
text = lambda v: " ".join(v) if isinstance(v, list) else str(v)
ctes = {}
def index(n):
    if name(n) == "CTE":
        ctes[info(n).get("Table Index")] = info(n).get("CTE Name", "")
    for c in kids(n):
        index(c)
def grouping_sets(n):
    if name(n) == "CTE_SCAN" and ctes.get(info(n).get("CTE Index"), "").startswith("__grouping_sets"):
        return True
    return any(grouping_sets(c) for c in kids(n))
def below(n, through):
    """the operators under n past those of through (and the query part of a CTE); both sides of a join"""
    if name(n) == "CTE":
        return below(kids(n)[-1], through)
    if name(n) in through and kids(n):
        if name(n) == "HASH_JOIN":
            return [u for c in kids(n) for u in below(c, through)]
        return below(kids(n)[0], through)
    return [n]
def rows(n):
    """what n returns; a profile counts no rows for a CTE or a UNION, which pass on those of their inputs"""
    if name(n) == "CTE" and kids(n):
        return rows(kids(n)[-1])
    if name(n) == "UNION":
        return sum(rows(c) for c in kids(n))
    return n.get("intermediate_rows", -1)
found = []
def walk(n):
    op = name(n)
    if mode == "plan" and op in ("LIMIT", "STREAMING_LIMIT", "TOP_N", "LIMIT_PERCENT"):
        for u in below(kids(n)[0], ("PROJECTION",)):
            if name(u) == "UNION":
                found.append("limit_over_union\t%s\t%s" % (op, "rollup" if grouping_sets(u) else "union_all"))
    if mode == "plan" and op in ("HASH_GROUP_BY", "PERFECT_HASH_GROUP_BY"):
        kind = "distinct" if not info(n).get("Aggregates") else "aggregate"
        for through, how in ((("PROJECTION", "FILTER"), "direct"), (("PROJECTION", "FILTER", "HASH_JOIN"), "join")):
            unions = [u for u in below(kids(n)[0], through) if name(u) == "UNION" and not grouping_sets(u)]
            if unions:
                found.append("agg_over_union\t%s_%s\tunion_all" % (kind, how))
                break
    if mode == "rank" and op == "FILTER":
        windows, u = [], kids(n)[0] if kids(n) else None
        while u is not None and name(u) in ("PROJECTION", "WINDOW", "STREAMING_WINDOW"):
            if name(u) != "PROJECTION":
                windows.append(u)
            u = kids(u)[0] if kids(u) else None
        calls = [text(info(w).get("Projections", "")) for w in windows]
        if windows and any(re.search(r"\b(rank|dense_rank|row_number)\(", c) for c in calls):
            expression = text(info(n).get("Expression", ""))
            n_rows = 0
            for op_, k in re.findall(r"(<=|<|=)\s*(\d+)\)", expression):
                n_rows += int(k) - 1 if op_ == "<" else int(k)
            partitioned = any("PARTITION BY" in c for c in calls)
            source = rows(kids(windows[-1])[0]) if kids(windows[-1]) else -1
            print("%s\t%s\t%s\t%s\t%s\t%s" % (expression, source, n.get("intermediate_rows", -1), n_rows,
                  "partitioned" if partitioned else "whole", calls[-1][:200]))
    for c in kids(n):
        walk(c)
for r in roots:
    index(r)
for r in roots:
    walk(r)
for f in dict.fromkeys(found):
    print(f)
'

# (a) q14: the inputs of its two INTERSECTs. The second one reads what the first returns, which is distinct.
setop() {
	q14_input() { # <sales table prefix> <sales table> <item alias>
		echo "SELECT $3.i_brand_id, $3.i_class_id, $3.i_category_id FROM $2, item $3, date_dim d
			WHERE ${1}_item_sk = $3.i_item_sk AND ${1}_sold_date_sk = d.d_date_sk AND d.d_year BETWEEN 1999 AND 1999 + 2"
	}
	input setop q14 store_sales "$DS_VIEWS" "$(q14_input ss store_sales iss)"
	input setop q14 catalog_sales "$DS_VIEWS" "$(q14_input cs catalog_sales ics)"
	first="$(local_value "$DS_VIEWS" "SELECT count(*) FROM ($(q14_input ss store_sales iss) INTERSECT
		$(q14_input cs catalog_sales ics))")"
	emit setop q14 store_intersect_catalog count "$first" "the output of the first INTERSECT, distinct already"
	input setop q14 web_sales "$DS_VIEWS" "$(q14_input ws web_sales iws)"
	exchanges setop q14 "$DS_VIEWS" "$(query_text tpcds 14)"
}

# (b) ranking windows under "<= N"
rank() {
	rank_window() { # <query> <views> <sql> <partitions sql or ->
		local out="$WORK/profile.json" expression input passed n_rows shape call partitions
		printf '%s\n' ".mode trash" "SET enable_profiling = 'json'; SET profiling_output = '$out';" "$3;" |
			duck "$LOCAL $2" "$WORK/rank.out" || return
		while IFS=$'\t' read -r expression input passed n_rows shape call; do
			partitions=1
			if [ "$shape" = partitioned ]; then
				partitions="-"
				[ "$4" = "-" ] || partitions="$(local_value "$2" "$4")"
			fi
			emit rank "$1" "$expression" window_input "$input" "$call"
			emit rank "$1" "$expression" passed "$passed"
			emit rank "$1" "$expression" partitions "$partitions" "$shape"
			emit rank "$1" "$expression" n "$n_rows"
			emit rank "$1" "$expression" bound_pnw "$(awk -v p="$partitions" -v n="$n_rows" -v w="$NODES" -v i="$input" \
				'BEGIN { if (p == "-") print "-"; else { b = p * n * w; print (b < i ? b : i) } }')"
			emit rank "$1" "$expression" bound_wp "$(awk -v p="$passed" -v w="$NODES" -v i="$input" \
				'BEGIN { b = p * w; print (b < i ? b : i) }')"
		done < <(python3 -I -c "$PLAN_PY" rank "$out" "$1")
	}
	WINDOW_PART="SELECT count(*), sum(r) FROM (SELECT rank() OVER (PARTITION BY l_suppkey
		ORDER BY l_extendedprice, l_orderkey, l_linenumber) AS r FROM lineitem) WHERE r <= 3"
	rank_window window_part "$H_VIEWS" "$WINDOW_PART" "SELECT count(DISTINCT l_suppkey) FROM lineitem"
	exchanges rank window_part "$H_VIEWS" "$WINDOW_PART"
	ranked=""
	for nr in $("$DUCKDB" -no-agent -list -noheader -c "SELECT query_nr FROM tpcds_queries()
		WHERE regexp_matches(lower(query), '(rank|row_number)\s*\(')"); do
		printf '%s\n' ".mode list" "EXPLAIN (FORMAT json) $(query_text tpcds "$nr");" |
			duck "$LOCAL $DS_VIEWS" "$WORK/plan.json" || continue
		[ -n "$(python3 -I -c "$PLAN_PY" rank "$WORK/plan.json" "q$nr")" ] && ranked="$ranked $nr"
	done
	emit rank tpcds ranked queries "$(echo $ranked | wc -w | tr -d ' ')" "$(echo $ranked | sed 's/\([0-9]*\)/q\1/g')"
	for nr in $ranked; do
		partitions="-"
		[ "$nr" != 67 ] || partitions="SELECT count(*) FROM (SELECT DISTINCT i_category FROM item UNION SELECT NULL)"
		rank_window "q$nr" "$DS_VIEWS" "$(query_text tpcds "$nr")" "$partitions"
		exchanges rank "q$nr" "$DS_VIEWS" "$(query_text tpcds "$nr")"
	done
}

# (c) window_single
single() {
	WINDOW_SINGLE="SELECT l_orderkey, l_linenumber, rn FROM (SELECT l_orderkey, l_linenumber,
		row_number() OVER (ORDER BY l_extendedprice DESC, l_orderkey, l_linenumber) AS rn FROM lineitem
		WHERE l_shipdate >= DATE '1998-01-01') WHERE rn <= 100 ORDER BY rn"
	emit single window_single input window_input \
		"$(local_value "$H_VIEWS" "SELECT count(*) FROM lineitem WHERE l_shipdate >= DATE '1998-01-01'")"
	emit single window_single input bound "$((NODES * 100))" "workers x 100"
	exchanges single window_single "$H_VIEWS" "$WINDOW_SINGLE"
}

# (d) aggregates above UNION ALL: each branch with the joins between it and the aggregate, grouped by its keys
union() {
	D_RANGE="d_date BETWEEN DATE '2000-08-23' AND DATE '2000-09-06'"
	input union q2 web_sales "$DS_VIEWS" "SELECT d_week_seq FROM web_sales, date_dim WHERE d_date_sk = ws_sold_date_sk"
	input union q2 catalog_sales "$DS_VIEWS" "SELECT d_week_seq FROM catalog_sales, date_dim WHERE d_date_sk = cs_sold_date_sk"
	exchanges union q2 "$DS_VIEWS" "$(query_text tpcds 2)"
	input union q5 store_sales "$DS_VIEWS" "SELECT s_store_id FROM store_sales, date_dim, store
		WHERE ss_sold_date_sk = d_date_sk AND $D_RANGE AND ss_store_sk = s_store_sk"
	input union q5 store_returns "$DS_VIEWS" "SELECT s_store_id FROM store_returns, date_dim, store
		WHERE sr_returned_date_sk = d_date_sk AND $D_RANGE AND sr_store_sk = s_store_sk"
	input union q5 catalog_sales "$DS_VIEWS" "SELECT cp_catalog_page_id FROM catalog_sales, date_dim, catalog_page
		WHERE cs_sold_date_sk = d_date_sk AND $D_RANGE AND cs_catalog_page_sk = cp_catalog_page_sk"
	input union q5 catalog_returns "$DS_VIEWS" "SELECT cp_catalog_page_id FROM catalog_returns, date_dim, catalog_page
		WHERE cr_returned_date_sk = d_date_sk AND $D_RANGE AND cr_catalog_page_sk = cp_catalog_page_sk"
	input union q5 web_sales "$DS_VIEWS" "SELECT web_site_id FROM web_sales, date_dim, web_site
		WHERE ws_sold_date_sk = d_date_sk AND $D_RANGE AND ws_web_site_sk = web_site_sk"
	input union q5 web_returns "$DS_VIEWS" "SELECT web_site_id FROM web_returns LEFT JOIN web_sales
		ON wr_item_sk = ws_item_sk AND wr_order_number = ws_order_number, date_dim, web_site
		WHERE wr_returned_date_sk = d_date_sk AND $D_RANGE AND ws_web_site_sk = web_site_sk"
	exchanges union q5 "$DS_VIEWS" "$(query_text tpcds 5)"
	q54_branch() { # <prefix> <table>
		echo "SELECT c_customer_sk, c_current_addr_sk FROM $2, item, date_dim, customer
			WHERE ${1}_sold_date_sk = d_date_sk AND ${1}_item_sk = i_item_sk AND i_category = 'Women'
			AND i_class = 'maternity' AND c_customer_sk = ${1}_bill_customer_sk AND d_moy = 12 AND d_year = 1998"
	}
	input union q54 catalog_sales "$DS_VIEWS" "$(q54_branch cs catalog_sales)"
	input union q54 web_sales "$DS_VIEWS" "$(q54_branch ws web_sales)"
	exchanges union q54 "$DS_VIEWS" "$(query_text tpcds 54)"
	# which queries have a LIMIT or top-n, or an aggregate, above a UNION ALL (DuckDB's plan on one node)
	for bench in tpcds tpch; do
		case "$bench" in tpcds) all="$(seq 1 99)" bench_views="$DS_VIEWS" ;; tpch) all="$(seq 1 22)" bench_views="$H_VIEWS" ;; esac
		: > "$WORK/found.tsv"
		for nr in $all; do
			printf '%s\n' ".mode list" "EXPLAIN (FORMAT json) $(query_text "$bench" "$nr");" |
				duck "$LOCAL $bench_views" "$WORK/plan.json" || continue
			python3 -I -c "$PLAN_PY" plan "$WORK/plan.json" "q$nr" | sed "s/^/q$nr	/" >> "$WORK/found.tsv"
		done
		for key in "limit_over_union union_all" "limit_over_union rollup" "agg_over_union union_all"; do
			read -r metric shape <<< "$key"
			awk -F'\t' -v m="$metric" -v s="$shape" '$2 == m && $4 == s { print $1 " " $3 }' "$WORK/found.tsv" |
				sort -u -t' ' -k2,2 -k1,1V > "$WORK/hits"
			for kind in $(cut -d' ' -f2 "$WORK/hits" | sort -u); do
				list="$(awk -v k="$kind" '$2 == k { print $1 }' "$WORK/hits" | sort -u -V | tr '\n' ' ' | sed 's/ $//')"
				emit union "$bench" "$shape:$kind" "$metric" "$(echo $list | wc -w | tr -d ' ')" "$list"
			done
			[ -s "$WORK/hits" ] || emit union "$bench" "$shape" "$metric" 0
		done
	done
}

for section in ${SKEIN_UB_SECTIONS:-setop rank single union}; do
	"$section"
done
result="$HERE/results/stage4b_upper_bound.tsv"
{
	printf 'sf\tsection\tquery\tpart\tmetric\tvalue\tnote\n'
	[ ! -f "$result" ] || awk -F'\t' 'NR == FNR { done[$1 FS $2] = 1; next }
		FNR > 1 && !(($1 FS $2) in done)' "$LINES" "$result"
	cat "$LINES"
} > "$WORK/all.tsv"
mv "$WORK/all.tsv" "$result"
