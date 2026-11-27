#!/usr/bin/env bash
# How many rows the probe side of a join scans, and the stages send, when the join runs in a stage, against the
# same scan when the join stays on the initiator, where its build side filters the scan (skein_runtime_filters):
# what giving the stages those filters could save at most.
#
#   test/bench/stage5_upper_bound.sh <sf> <TPC-DS data dir> <TPC-H data dir>
#
# The data dirs hold Parquet files <table>_<n>.parquet (stage3_prereq.sh, join_bench.sh). Three nodes on this
# machine, SKEIN_UB_THREADS (2) threads and SKEIN_UB_MEMORY (2GB) each; the initiator is a session of its own
# process with as many threads and 1GB. Each query runs once per configuration.
#
# The stage graph configuration ("on") is skein_stage_graph on, its gate off, skein_exchange_elimination on,
# skein_rank_prune, skein_setop_local_distinct and skein_union_all_pushdown on. "off" is skein_stage_graph off.
#
# results/stage5_upper_bound.tsv gets one line per number: section query scan metric value note
#   ds       TPC-DS q5, q54 and q58, off and on. scan "off/<table>" (a distributed scan; "#2" for the second scan of a
#            table) or "on/stage<n>" (a stage; "g<k>." before it when a query has several stage graphs), with
#            read_rows, scan_rows_out, splits, exchange_rows_out and returned_rows (sums of skein_last_scans()); the
#            note of a stage: its kind, the table of the scan it hands splits of and every table its plan names. Then a
#            line per table and metric <metric>_off / _on (scan "<table>"), and the totals (scan "all"), moved_rows
#            being exchange_rows_out + returned_rows. scan_rows_out_excess: the sum over the tables of what "on"
#            scans more than "off".
#   tpch     the 22 TPC-H queries with skein_broadcast_max_bytes = 1, in the stage graph configuration, with
#            skein_shuffle_join false (the joins stay on the initiator: "initiator") and true ("shuffle"):
#            scan_rows_out of each table and in all, and shuffle_over_initiator; join_shuffle counts the join-shuffle
#            notes of skein_last_cuts() with skein_shuffle_join true, runtime_filters_initiator the runtime filters of
#            the scans with it false.
#   prune    the three TPC-DS queries off, skein_runtime_filters on and off: splits, read_rows and scan_rows_out of
#            each scan with the filters ("_rf") and without ("_norf"); "all" has the differences (pruned_splits,
#            pruned_read_rows, filtered_rows).
#   instage  the stages of "on" in which a file scan is the probe side of a join of the same stage (scan
#            "stage<n>/<table>"): the rows that scan reads and returns (every task's, when every task reads it in
#            full), and scan_rows_out_off, what the scans of its table return off; "all": their share of the
#            scan_rows_out of the query, and what the file scans every task reads in full read and return.
#
# skein_last_scans() counts what a file scan reads that no stage hands splits of (a side every task reads in full:
# a broadcast join in a stage) on the first stage of its graph. That stage's own scan is taken to read what the
# scan of its table reads off without runtime filters ("prune"); the rest is "(read in full)" in the table lines.
# Which tables a stage reads is found from the column names of its plan in EXPLAIN (the TPC prefixes). The scan
# it hands splits of: for its first stage the table skein_last_report() names, for another the one of its tables
# whose scans read as many rows off without runtime filters, else the first file scan of its plan.
#
# Lines of an earlier run of the same section and query are replaced.
#
# Environment: SKEIN_UB_THREADS, SKEIN_UB_MEMORY, SKEIN_UB_PORT (47941 and the two after it), SKEIN_UB_SECTIONS
# (default: ds tpch; ds writes ds, prune and instage).
# The nodes and the working directory go when the script ends, also when it fails or is interrupted.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$HERE/../storage.sh"
DUCKDB="${DUCKDB:-$SKEIN_RELEASE}"
SF="${1:?usage: stage5_upper_bound.sh <sf> <TPC-DS data dir> <TPC-H data dir>}"
DS="$(cd "${2:?TPC-DS data dir}" && pwd)"
H="$(cd "${3:?TPC-H data dir}" && pwd)"
THREADS="${SKEIN_UB_THREADS:-2}"
MEMORY="${SKEIN_UB_MEMORY:-2GB}"
PORT="${SKEIN_UB_PORT:-47941}"
NODES=3
[ -x "$DUCKDB" ] || { echo "no build at $DUCKDB" >&2; exit 2; }
ports=()
for i in $(seq 0 $((NODES - 1))); do ports+=($((PORT + i))); done
WORK="$SKEIN_STORAGE/test/bench/stage5_ub_$$"
export SKEIN_CLUSTER_DIR="$WORK/nodes"
cleanup() {
	trap - EXIT INT TERM
	"$HERE/../cluster/cluster.sh" stop "${ports[@]}" > /dev/null 2>&1
	rm -rf "$WORK"
}
trap cleanup EXIT
trap 'echo "interrupted" >&2; exit 130' INT TERM
mkdir -p "$WORK/tmp" "$WORK/runs" "$HERE/results"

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
OFF="SET skein_stage_graph = false;"
ON="SET skein_stage_graph = true; SET skein_stage_graph_gate = false; SET skein_exchange_elimination = 'on';
SET skein_rank_prune = true; SET skein_setop_local_distinct = true; SET skein_union_all_pushdown = true;"
NOFILTER="$OFF SET skein_runtime_filters = false;"
SHUFFLE="$ON SET skein_broadcast_max_bytes = 1;"

LINES="$WORK/lines.tsv"
: > "$LINES"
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
# run <dir> <session sql> <views> <sql>: the stages EXPLAIN lists, then one run and what skein_last_scans(),
# skein_last_report() and skein_last_cuts() have of it
run() {
	mkdir -p "$1"
	printf '%s\n' ".mode line" "EXPLAIN $4;" | duck "$CLUSTER $2 $3" "$1/explain.out" || return 1
	python3 -I "$HERE/explain_stages.py" "$1/explain.out" > "$1/stages.txt"
	printf '%s\n' ".mode trash" "$4;" ".mode list" \
		"SELECT '@@s' || chr(9) || scan_id || chr(9) || stage || chr(9) || sum(splits) || chr(9) || sum(read_rows)
		|| chr(9) || sum(scan_rows_out) || chr(9) || sum(exchange_rows_out) || chr(9) || sum(rows) || chr(9)
		|| max(runtime_filters) FROM skein_last_scans() GROUP BY scan_id, stage;" \
		"SELECT '@@r' || chr(9) || scan_id || chr(9) || table_location FROM skein_last_report();" \
		"SELECT '@@c' || chr(9) || kind || chr(9) || replace(detail, chr(10), ' ') FROM skein_last_cuts();" |
		duck "$CLUSTER $2 $3" "$1/run.out" || return 1
	sed -n 's/^@@s	//p' "$1/run.out" > "$1/scans.tsv"
	sed -n 's/^@@r	//p' "$1/run.out" > "$1/report.tsv"
	sed -n 's/^@@c	//p' "$1/run.out" > "$1/cuts.tsv"
}

ANALYZE_PY='
import os, re, sys

DS = {"cs": "catalog_sales", "cr": "catalog_returns", "cc": "call_center", "cp": "catalog_page",
      "cd": "customer_demographics", "ca": "customer_address", "c": "customer", "ss": "store_sales",
      "sr": "store_returns", "sm": "ship_mode", "s": "store", "ws": "web_sales", "wr": "web_returns",
      "wp": "web_page", "web": "web_site", "w": "warehouse", "inv": "inventory", "i": "item", "ib": "income_band",
      "hd": "household_demographics", "d": "date_dim", "t": "time_dim", "p": "promotion", "r": "reason"}
H = {"l": "lineitem", "o": "orders", "c": "customer", "ps": "partsupp", "p": "part", "s": "supplier",
     "n": "nation", "r": "region"}
METRICS = ("splits", "read_rows", "scan_rows_out", "exchange_rows_out", "rows", "runtime_filters")
IN_FULL = "(read in full)"


def emit(section, query, scan, metric, value, note="-"):
    print("%s\t%s\t%s\t%s\t%s\t%s" % (section, query, scan, metric, value, note or "-"))


def ratio(a, b):
    return "%.3f" % (a / b) if b else "-"


def tables_in(text, prefixes):
    found = []
    for prefix in re.findall(r"\b([a-z]+)_[a-z0-9]", text):
        table = prefixes.get(prefix)
        if table and table not in found:
            found.append(table)
    return found


def parse_boxes(path):
    boxes, box, stage = [], None, None
    if not os.path.exists(path):
        return boxes
    for line in open(path, encoding="utf-8").read().split("\n"):
        if line == "----":
            box = None
            continue
        m = re.match(r"Stage (\d+):$", line)
        if m:
            if box is None:
                box = {}
                boxes.append(box)
            stage = box.setdefault(int(m.group(1)), {"head": "", "ops": []})
            continue
        if box is None:
            continue
        if line.startswith("↳ "):
            name, _, rest = line[2:].partition(":")
            stage["ops"].append({"name": name.split(" #")[0].strip(), "text": rest.strip()})
        elif not stage["ops"]:
            stage["head"] += " " + line
        else:
            stage["ops"][-1]["text"] += " " + line
    return boxes


def scan_table(stage, i, prefixes):
    """the table of the file scan ops[i]: its filters, else the nearest line above it, else the stage head"""
    ops = stage["ops"]
    for k in range(i, -1, -1):
        found = tables_in(ops[k]["text"], prefixes)
        if found:
            return found[0]
    found = tables_in(stage["head"], prefixes)
    return found[0] if found else "?"


def describe(stage, prefixes):
    ops = stage["ops"]
    head = stage["head"].strip()
    kind = head.split(" ")[0].rstrip(",") if head else "?"
    tasks = re.match(r"\w+ x(\d+)", head)
    files = [i for i, op in enumerate(ops) if op["name"] == "SKEIN_FILE_SCAN"]
    first = scan_table(stage, files[0], prefixes) if files else None
    probe = None
    joins = [i for i, op in enumerate(ops) if "JOIN" in op["name"]]
    if joins:
        leaf = next((k for k in range(joins[0] + 1, len(ops)) if ops[k]["name"].endswith("_SCAN")), None)
        if leaf is not None and ops[leaf]["name"] == "SKEIN_FILE_SCAN":
            probe = scan_table(stage, leaf, prefixes)
    names = tables_in(head + " " + " ".join(op["text"] for op in ops), prefixes)
    return {"kind": kind, "tasks": int(tasks.group(1)) if tasks else 1, "first": first, "probe": probe,
            "files": len(files), "tables": names}


def table_of(location):
    m = re.search(r"([A-Za-z_]+?)_\d+\.parquet", os.path.basename(location))
    return m.group(1) if m else os.path.basename(location) or "?"


def load(path, prefixes):
    run = {"ok": os.path.exists(os.path.join(path, "scans.tsv")), "scans": {}, "tables": {}, "cuts": []}
    if not run["ok"]:
        return run
    for line in open(os.path.join(path, "scans.tsv"), encoding="utf-8"):
        f = line.rstrip("\n").split("\t")
        run["scans"].setdefault(f[0], {})[int(f[1])] = dict(zip(METRICS, (int(v or 0) for v in f[2:])))
    for line in open(os.path.join(path, "report.tsv"), encoding="utf-8"):
        f = line.rstrip("\n").split("\t")
        run["tables"][f[0]] = table_of(f[1] if len(f) > 1 else "")
    run["cuts"] = [line.rstrip("\n").split("\t") for line in open(os.path.join(path, "cuts.tsv"), encoding="utf-8")]
    boxes = parse_boxes(os.path.join(path, "stages.txt"))
    order = sorted(run["scans"], key=lambda s: int(re.sub(r"\D", "", s) or 0))
    graphs = [s for s in order if max(run["scans"][s]) > 0]
    used = set()
    run["graphs"] = {}
    for k, scan_id in enumerate(graphs):
        count = max(run["scans"][scan_id]) + 1
        match = next((b for b, box in enumerate(boxes) if b not in used and len(box) == count), None)
        if match is not None:
            used.add(match)
        stages = {s: describe(boxes[match][s], prefixes) if match is not None else
                  {"kind": "?", "tasks": 1, "first": None, "probe": None, "files": 0, "tables": []}
                  for s in range(count)}
        run["graphs"][scan_id] = {"label": "g%d." % (k + 1) if len(graphs) > 1 else "", "stages": stages}
    run["plain"] = []
    seen = {}
    for scan_id in order:
        if scan_id in run["graphs"]:
            continue
        table = run["tables"].get(scan_id, "?")
        seen[table] = seen.get(table, 0) + 1
        run["plain"].append((scan_id, table + ("#%d" % seen[table] if seen[table] > 1 else ""), table))
    return run


def add(into, key, metrics):
    entry = into.setdefault(key, dict.fromkeys(METRICS, 0))
    for m in METRICS:
        entry[m] += metrics.get(m, 0)


def assign(run, nofilter):
    """the table of the scan each stage hands splits of: the table of the graph for its first stage, else a table of
    the stage that reads as many rows off without runtime filters, else its first file scan"""
    reads = {}
    for scan_id, _, table in nofilter["plain"] if nofilter and nofilter["ok"] else []:
        reads.setdefault(table, set()).add(nofilter["scans"][scan_id][0]["read_rows"])
    for scan_id, graph in run["graphs"].items():
        for s, d in graph["stages"].items():
            metrics = run["scans"][scan_id].get(s, {})
            d["own"] = None
            if not metrics.get("splits"):
                continue
            if s == 0 and run["tables"].get(scan_id):
                d["own"] = run["tables"][scan_id]
                continue
            match = [t for t in d["tables"] if metrics["read_rows"] in reads.get(t, ())]
            d["own"] = match[0] if len(match) == 1 else d["first"]


def static_reads(nofilter):
    """per table: what its scans read off without runtime filters, when they all read the same"""
    found = {}
    for scan_id, _, table in nofilter["plain"] if nofilter["ok"] else []:
        found.setdefault(table, []).append(nofilter["scans"][scan_id][0])
    return {t: v[0] for t, v in found.items() if all(x["read_rows"] == v[0]["read_rows"] for x in v)}


def per_table(run, static):
    """sums per table; the reads a graph counts on its first stage that are not its own go to IN_FULL"""
    tables, own = {}, {}
    for scan_id, _, table in run["plain"]:
        add(tables, table, run["scans"][scan_id][0])
    for scan_id, graph in run["graphs"].items():
        for s, metrics in sorted(run["scans"][scan_id].items()):
            first = graph["stages"][s].get("own")
            if not first or metrics["splits"] == 0:
                continue
            metrics = dict(metrics)
            if s == 0 and first in static:
                lump = {m: metrics[m] - static[first].get(m, 0) for m in ("read_rows", "scan_rows_out")}
                if min(lump.values()) >= 0 and max(lump.values()) > 0:
                    add(tables, IN_FULL, lump)
                    for m in lump:
                        metrics[m] -= lump[m]
            own[(scan_id, s)] = metrics
            add(tables, first, metrics)
    return tables, own


def totals(run):
    total = dict.fromkeys(METRICS, 0)
    for stages in run["scans"].values():
        for metrics in stages.values():
            for m in METRICS:
                total[m] += metrics[m]
    return total


def raw_lines(query, config, run):
    for scan_id, label, _ in run["plain"]:
        m = run["scans"][scan_id][0]
        for metric in ("read_rows", "scan_rows_out", "splits", "exchange_rows_out"):
            emit("ds", query, "%s/%s" % (config, label), metric, m[metric])
        emit("ds", query, "%s/%s" % (config, label), "returned_rows", m["rows"],
             "runtime_filters %d" % m["runtime_filters"])
    for scan_id, graph in run["graphs"].items():
        for s, m in sorted(run["scans"][scan_id].items()):
            d = graph["stages"][s]
            scan = "%s/%sstage%d" % (config, graph["label"], s)
            note = "%s x%d, distributed scan %s, tables %s" % (d["kind"], d["tasks"], d.get("own") or "-",
                                                              ",".join(d["tables"]) or "-")
            if s == 0:
                note += "; with the reads of the file scans every task reads in full"
            metrics = ("read_rows", "scan_rows_out", "splits", "exchange_rows_out") if m["splits"] or \
                m["read_rows"] else ("exchange_rows_out",)
            for metric in metrics:
                emit("ds", query, scan, metric, m[metric], note)
            if m["rows"]:
                emit("ds", query, scan, "returned_rows", m["rows"], note)


def ds(query, off_dir, on_dir, nofilter_dir):
    off, on, nofilter = load(off_dir, DS), load(on_dir, DS), load(nofilter_dir, DS)
    static = static_reads(nofilter)
    assign(off, nofilter)
    assign(on, nofilter)
    for config, run in (("off", off), ("on", on)):
        if run["ok"]:
            raw_lines(query, config, run)
        else:
            emit("ds", query, config, "error", "-", "the run failed")
    if not (off["ok"] and on["ok"]):
        return
    off_tables, _ = per_table(off, static)
    on_tables, on_own = per_table(on, static)
    excess = 0
    for table in sorted(set(off_tables) | set(on_tables)):
        a, b = off_tables.get(table, dict.fromkeys(METRICS, 0)), on_tables.get(table, dict.fromkeys(METRICS, 0))
        for metric in ("read_rows", "scan_rows_out", "splits"):
            emit("ds", query, table, metric + "_off", a[metric])
            emit("ds", query, table, metric + "_on", b[metric])
        emit("ds", query, table, "scan_rows_out_on_over_off", ratio(b["scan_rows_out"], a["scan_rows_out"]))
        if table != IN_FULL:
            excess += max(0, b["scan_rows_out"] - a["scan_rows_out"])
    t_off, t_on = totals(off), totals(on)
    for metric in ("read_rows", "scan_rows_out", "splits", "exchange_rows_out", "rows"):
        name = "returned_rows" if metric == "rows" else metric
        emit("ds", query, "all", name + "_off", t_off[metric])
        emit("ds", query, "all", name + "_on", t_on[metric])
    moved_off = t_off["exchange_rows_out"] + t_off["rows"]
    moved_on = t_on["exchange_rows_out"] + t_on["rows"]
    emit("ds", query, "all", "moved_rows_off", moved_off)
    emit("ds", query, "all", "moved_rows_on", moved_on)
    emit("ds", query, "all", "moved_rows_on_over_off", ratio(moved_on, moved_off))
    emit("ds", query, "all", "read_rows_on_over_off", ratio(t_on["read_rows"], t_off["read_rows"]))
    emit("ds", query, "all", "scan_rows_out_on_over_off", ratio(t_on["scan_rows_out"], t_off["scan_rows_out"]))
    emit("ds", query, "all", "scan_rows_out_excess", excess,
         "what on scans more than off, summed over the tables (not counting what every task reads in full)")
    prune(query, off, nofilter)
    instage(query, on, on_own, off_tables, on_tables, static, t_on)


def prune(query, rf, norf):
    if not norf["ok"]:
        emit("prune", query, "norf", "error", "-", "the run failed")
        return
    labels = {label: scan_id for scan_id, label, _ in norf["plain"]}
    sums = {k: 0 for k in ("splits_rf", "splits_norf", "read_rows_rf", "read_rows_norf", "scan_rows_out_rf",
                           "scan_rows_out_norf")}
    for scan_id, label, _ in rf["plain"]:
        if label not in labels:
            emit("prune", query, label, "error", "-", "no such scan without runtime filters")
            continue
        a, b = rf["scans"][scan_id][0], norf["scans"][labels[label]][0]
        for metric in ("splits", "read_rows", "scan_rows_out"):
            emit("prune", query, label, metric + "_rf", a[metric], "runtime_filters %d" % a["runtime_filters"])
            emit("prune", query, label, metric + "_norf", b[metric])
            sums[metric + "_rf"] += a[metric]
            sums[metric + "_norf"] += b[metric]
    for key, value in sums.items():
        emit("prune", query, "all", key, value)
    emit("prune", query, "all", "pruned_splits", sums["splits_norf"] - sums["splits_rf"])
    emit("prune", query, "all", "pruned_read_rows", sums["read_rows_norf"] - sums["read_rows_rf"])
    emit("prune", query, "all", "filtered_rows", sums["scan_rows_out_norf"] - sums["scan_rows_out_rf"])


def instage(query, on, own, off_tables, on_tables, static, t_on):
    probe_rows = 0
    for scan_id, graph in on["graphs"].items():
        for s, d in sorted(graph["stages"].items()):
            if not d["probe"]:
                continue
            scan = "%sstage%d/%s" % (graph["label"], s, d["probe"])
            if (scan_id, s) in own and d["probe"] == d.get("own"):
                metrics, note = own[(scan_id, s)], "%s x%d, its own scan" % (d["kind"], d["tasks"])
            elif d["probe"] in static:
                metrics = {m: d["tasks"] * static[d["probe"]][m] for m in ("read_rows", "scan_rows_out")}
                note = "%s x%d, every task reads it in full: %d x what it reads off without runtime filters" % (
                    d["kind"], d["tasks"], d["tasks"])
            else:
                emit("instage", query, scan, "error", "-", "its rows are not known")
                continue
            emit("instage", query, scan, "read_rows", metrics["read_rows"], note)
            emit("instage", query, scan, "scan_rows_out", metrics["scan_rows_out"], note)
            emit("instage", query, scan, "scan_rows_out_off", off_tables.get(d["probe"], {}).get("scan_rows_out", 0),
                 "all scans of the table off, with runtime filters")
            probe_rows += metrics["scan_rows_out"]
    emit("instage", query, "all", "probe_scan_rows_out", probe_rows)
    emit("instage", query, "all", "scan_rows_out_on", t_on["scan_rows_out"])
    emit("instage", query, "all", "probe_share", ratio(probe_rows, t_on["scan_rows_out"]))
    full = on_tables.get(IN_FULL, dict.fromkeys(METRICS, 0))
    emit("instage", query, "all", "in_full_read_rows", full["read_rows"],
         "what the file scans every task reads in full read, all tasks")
    emit("instage", query, "all", "in_full_scan_rows_out", full["scan_rows_out"])


def tpch(query, initiator_dir, shuffle_dir):
    a, b = load(initiator_dir, H), load(shuffle_dir, H)
    if not (a["ok"] and b["ok"]):
        emit("tpch", query, "all", "error", "-", "the run failed")
        return
    assign(a, None)
    assign(b, None)
    ta, _ = per_table(a, {})
    tb, _ = per_table(b, {})
    for table in sorted(set(ta) | set(tb)):
        x = ta.get(table, {}).get("scan_rows_out", 0)
        y = tb.get(table, {}).get("scan_rows_out", 0)
        emit("tpch", query, table, "scan_rows_out_initiator", x)
        emit("tpch", query, table, "scan_rows_out_shuffle", y)
        emit("tpch", query, table, "shuffle_over_initiator", ratio(y, x))
    x, y = totals(a)["scan_rows_out"], totals(b)["scan_rows_out"]
    emit("tpch", query, "all", "scan_rows_out_initiator", x)
    emit("tpch", query, "all", "scan_rows_out_shuffle", y)
    emit("tpch", query, "all", "shuffle_over_initiator", ratio(y, x))
    emit("tpch", query, "all", "runtime_filters_initiator", totals(a)["runtime_filters"],
         "the runtime filters of the scans, skein_shuffle_join false")
    shuffles = [c[1] for c in b["cuts"] if c[0] == "join-shuffle"]
    emit("tpch", query, "all", "join_shuffle", len(shuffles), "; ".join(shuffles)[:300])
    kept = [c[1] for c in a["cuts"] if c[0] == "join-shuffle"]
    if kept:
        emit("tpch", query, "all", "join_shuffle_initiator", len(kept), "joins shuffled with skein_shuffle_join false")


if sys.argv[1] == "ds":
    ds(*sys.argv[2:6])
else:
    tpch(*sys.argv[2:5])
'

ds_section() {
	local nr dir query
	for nr in 5 54 58; do
		dir="$WORK/runs/ds_q$nr"
		query="$(query_text tpcds "$nr")"
		run "$dir/off" "$OFF" "$DS_VIEWS" "$query"
		run "$dir/on" "$ON" "$DS_VIEWS" "$query"
		run "$dir/norf" "$NOFILTER" "$DS_VIEWS" "$query"
		python3 -I -c "$ANALYZE_PY" ds "q$nr" "$dir/off" "$dir/on" "$dir/norf" | tee -a "$LINES"
	done
}

tpch_section() {
	local nr dir query
	for nr in $(seq 1 22); do
		dir="$WORK/runs/h_q$nr"
		query="$(query_text tpch "$nr")"
		run "$dir/initiator" "$SHUFFLE SET skein_shuffle_join = false;" "$H_VIEWS" "$query"
		run "$dir/shuffle" "$SHUFFLE SET skein_shuffle_join = true;" "$H_VIEWS" "$query"
		python3 -I -c "$ANALYZE_PY" tpch "q$nr" "$dir/initiator" "$dir/shuffle" | tee -a "$LINES"
	done
}

for section in ${SKEIN_UB_SECTIONS:-ds tpch}; do
	"${section}_section"
done
result="$HERE/results/stage5_upper_bound.tsv"
{
	printf 'section\tquery\tscan\tmetric\tvalue\tnote\n'
	[ ! -f "$result" ] || awk -F'\t' 'NR == FNR { done[$1 FS $2] = 1; next }
		FNR > 1 && !(($1 FS $2) in done)' "$LINES" "$result"
	cat "$LINES"
} > "$WORK/all.tsv"
mv "$WORK/all.tsv" "$result"
