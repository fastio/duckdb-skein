#!/usr/bin/env python3
"""Scaling baseline on the docker cluster (docker/compose.yml): MinIO, an initiator and 1 / 2 / 4 worker nodes,
every container limited to 2 cores.

    bench.py check                    every query: the cluster's result equals the single-node result
    bench.py scale                    every query on single / local / 1 / 2 / 4 nodes, both file layouts
    bench.py delay                    the row-returning queries on 4 nodes with 0 / 1 / 5 ms added latency
    bench.py wire                     the row-returning queries on single / 1 / 4 nodes: what a batch of rows costs
    bench.py stats                    aggregates with derived group statistics on single / 1 node
    bench.py agg                      the grouped aggregates on single / 1 / 4 nodes, large table, with the time of
                                      the initiator's gather, merge and finalize from EXPLAIN ANALYZE
    bench.py footprint                a shuffled aggregate on 2 and 4 nodes, sampled from outside while it runs:
                                      threads, TCP connections and resident memory of each node's process
    bench.py broadcast                the joins on 4 nodes with 0 / 1 / 5 ms added latency, cold and warm, with
                                      skein_broadcast_exchange off and on
    bench.py ordered                  the sorts of many rows and a top-n on 4 nodes with 0 / 1 / 5 ms added latency,
                                      with skein_ordered_gather off and on
    bench.py stage                    windows, set operations, a MARK join and a comparison with an aggregate
                                      without keys on 1 / 2 / 4 nodes, with skein_stage_graph off and on
    bench.py reduce                   window_single, window_part, intersect and union on 1 / 4 nodes: skein_stage_graph
                                      off, and on without its gate, with skein_exchange_elimination on and the settings
                                      that drop rows before an exchange all off, then all on; with the time on 4 nodes
                                      over 1
    bench.py run <target> <table> <query> [reps]     one cell; target is single, local or a node count
    bench.py down                     stop the node containers (MinIO keeps running)

Targets:
  single   iceberg_scan in the initiator container (2 cores), no skein involved
  local    iceberg_cluster in the initiator container without nodes: skein's scan, not distributed
  N        iceberg_cluster with N worker nodes; the initiator only plans, hands out splits and merges

A cell runs the query once to warm up and then `reps` times in one session; the time is DuckDB's own timer
(".timer on"), so process start and the connection to the container are not in it. Per cell the script also
records the CPU time each node container used (cgroup cpu.stat) and the nodes' split request counters.

All four node containers are always up and busy: the nodes a cell does not use burn their 2 cores, and for the
single and local targets all four do. The machine's cores differ in speed, and an idle node would leave the fast
ones to the nodes under test, so a configuration with fewer nodes would look better than it is.

BENCH_SF selects the tables of another scale (gen_data.sh with SF=...). SKEIN_INIT is SQL every node runs when it
starts and every initiator session runs first (settings under test; docker/node.sh); it must end with a semicolon,
as more statements are appended to it. BENCH_TAG names the variant. Results go to
results/<mode>[_sf<SF>][_<tag>].tsv. Shuffled aggregates (the default) against groups merged on the initiator:

    bench.py agg
    BENCH_TAG=merged SKEIN_INIT="SET skein_shuffle_aggregate='off';" bench.py agg

broadcast, ordered, stage and reduce compare a setting off and on in the same cell (a line per setting) and add the initiator's
peak memory (cgroup memory.peak of its container, which is created anew for the cell) and what the workers read and
sent on (skein_last_scans(): read_bytes, exchange_bytes_out of the last run). Their result is thrown away by the
client (".mode trash"), the sorts return millions of rows. A warm cell is as above: one run to warm up and `reps`
runs in one session. A cold cell restarts the node containers before each of its `reps` runs, which then is the
first of its session, and turns off DuckDB's cache of file blocks (enable_external_file_cache) on the nodes, so
that every run reads the files from MinIO. stage also has the initiator's CPU time per run (cgroup cpu.stat of its
container, which includes its start, over the warm-up run and the measured ones).

Needs the tables of gen_data.sh and the image of docker/build.sh.
"""
import os
import re
import statistics
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
# tables.tsv of gen_data.sh, in test/bench of the storage (test/storage.sh)
DATA = os.path.join(HERE, "..", "..", ".storage", "skein", "test", "bench")
COMPOSE = ["docker", "compose", "-f", os.path.join(HERE, "..", "..", "docker", "compose.yml")]
PORT = 47800
ALL_NODES = ["node1", "node2", "node3", "node4"]

# {T} is the scan of the table. Every query returns a handful of rows, so the client does not matter.
QUERIES = {
    # TPC-H Q1: 4 groups, the workers do nearly all the work
    "q1_low": """SELECT l_returnflag, l_linestatus, sum(l_quantity), sum(l_extendedprice),
        sum(l_extendedprice * (1 - l_discount)), sum(l_extendedprice * (1 - l_discount) * (1 + l_tax)),
        round(avg(l_quantity), 6), round(avg(l_extendedprice), 4), round(avg(l_discount), 8), count(*)
        FROM {T} WHERE l_shipdate <= DATE '1998-09-02' GROUP BY ALL ORDER BY ALL""",
    # 400,000 groups, every one of them in every file: each worker returns a state per group and file share
    "partkey_high": """SELECT count(*), sum(s), sum(c) FROM (SELECT l_partkey, sum(l_extendedprice) AS s,
        count(*) AS c FROM {T} GROUP BY l_partkey)""",
    # 3,000,000 groups, clustered: a group lives in one or two files
    "orderkey_high": """SELECT count(*), sum(s), sum(c) FROM (SELECT l_orderkey, sum(l_extendedprice) AS s,
        count(*) AS c FROM {T} GROUP BY l_orderkey)""",
    # CPU-heavy per row, one group: the upper bound of what more nodes can give
    "regex_cpu": """SELECT sum(length(regexp_replace(l_comment, '[aeiou]', '', 'g'))), count(*) FROM {T}""",
    # the aggregate cannot be exported (arg_max with a count), so the scan is cut: nearly all rows, two columns,
    # travel to the initiator, which aggregates them
    "rows_wide": """SELECT arg_max(l_orderkey, l_extendedprice, 1), count(*) FROM {T}
        WHERE l_shipdate > DATE '1992-03-01'""",
    # the same with a filter that keeps about 1 row in 7
    "rows_narrow": """SELECT arg_max(l_orderkey, l_extendedprice, 1), count(*) FROM {T}
        WHERE l_shipdate > DATE '1998-01-01'""",
}
# group keys whose value range the optimizer derives from the expression: with the statistics the aggregate is a
# perfect hash aggregate
QUERIES[
    "stats_one"
] = """SELECT l_linenumber % 8 AS k, sum(l_extendedprice), count(*) FROM {T} GROUP BY ALL
        ORDER BY ALL"""
QUERIES[
    "stats_two"
] = """SELECT l_linenumber % 8 AS k, l_suppkey % 16 AS j, sum(l_extendedprice), count(*) FROM {T}
        GROUP BY ALL ORDER BY ALL"""
QUERIES["noop"] = """SELECT count(*) FROM {T} WHERE l_shipdate > DATE '2100-01-01'"""
# Joins of lineitem ({T}) with the other tables ({orders} and so on, gen_data.sh). A side small enough
# (skein_broadcast_max_bytes) is read in full by every worker, or with skein_broadcast_exchange read once and sent
# to every worker.
JOIN_QUERIES = {
    # TPC-H Q14 grouped: the side is a filtered scan of part
    "join_part": """SELECT p_brand, sum(l_extendedprice * (1 - l_discount)) AS revenue, count(*) FROM {T}
        JOIN {part} ON l_partkey = p_partkey WHERE p_size <= 10 GROUP BY p_brand ORDER BY ALL""",
    # the side is a join: supplier with its nation
    "join_supplier": """SELECT n_name, sum(l_extendedprice), count(*) FROM {T} JOIN ({supplier} JOIN {nation}
        ON s_nationkey = n_nationkey) ON l_suppkey = s_suppkey GROUP BY n_name ORDER BY ALL""",
    # the side is the largest table but orders: a filter keeps a quarter of its rows
    "join_orders": """SELECT o_orderpriority, sum(l_extendedprice), count(*) FROM {T} JOIN {orders}
        ON l_orderkey = o_orderkey WHERE o_orderdate >= DATE '1995-01-01' AND o_orderdate < DATE '1995-04-01'
        GROUP BY o_orderpriority ORDER BY ALL""",
    # the side holds an aggregate: the parts priced above the average of their brand
    "join_aggregate": """SELECT count(*), sum(l_extendedprice) FROM {T} JOIN (SELECT p.p_partkey FROM {part} p
        JOIN (SELECT p_brand, avg(p_retailprice) AS price FROM {part} GROUP BY p_brand) b
        ON p.p_brand = b.p_brand WHERE p.p_retailprice > b.price) ON l_partkey = p_partkey""",
}
# What skein_stage_graph moves off the initiator: windows, set operations, a MARK join and a comparison with an
# aggregate without group keys
STAGE_QUERIES = {
    # a window by the supplier: off, every row of lineitem comes to the initiator
    "window_part": """SELECT count(*), sum(r) FROM (SELECT rank() OVER (PARTITION BY l_suppkey
        ORDER BY l_extendedprice, l_orderkey, l_linenumber) AS r FROM {T}) WHERE r <= 3""",
    # a window over all rows of the last year: on, the one task of a SINGLE stage numbers them
    "window_single": """SELECT l_orderkey, l_linenumber, rn FROM (SELECT l_orderkey, l_linenumber,
        row_number() OVER (ORDER BY l_extendedprice DESC, l_orderkey, l_linenumber) AS rn FROM {T}
        WHERE l_shipdate >= DATE '1998-01-01') WHERE rn <= 100 ORDER BY rn""",
    "intersect": """SELECT count(*) FROM (SELECT l_orderkey FROM {T} WHERE l_quantity > 45
        INTERSECT SELECT o_orderkey FROM {orders} WHERE o_orderpriority = '1-URGENT')""",
    "union": """SELECT count(*) FROM (SELECT l_suppkey, l_partkey FROM {T} WHERE l_quantity < 5
        UNION SELECT l_suppkey, l_partkey FROM {T} WHERE l_discount = 0.1)""",
    # NOT IN is a MARK join, which is not shuffled: on, its right side is broadcast
    "not_in": """SELECT count(*), sum(l_extendedprice) FROM {T} WHERE l_orderkey NOT IN
        (SELECT o_orderkey FROM {orders} WHERE o_orderdate >= DATE '1995-01-01')""",
    # a cross product with the average: on, its states are merged in a SINGLE stage and the result broadcast
    "above_avg": """SELECT count(*), sum(l_quantity) FROM {T}
        WHERE l_extendedprice > (SELECT avg(l_extendedprice) * 1.5 FROM {T})""",
}
# Statements that end in ORDER BY: millions of rows ordered and returned, and a top-n
SORT_QUERIES = {
    # 3.4 million rows at SF 2, ordered by a number
    "sort_num": """SELECT l_orderkey, l_linenumber, l_extendedprice, l_shipdate FROM {T}
        WHERE l_shipdate >= DATE '1997-01-01' ORDER BY l_extendedprice, l_orderkey, l_linenumber""",
    # the same ordered by a string
    "sort_str": """SELECT l_orderkey, l_linenumber, l_extendedprice, l_comment FROM {T}
        WHERE l_shipdate >= DATE '1997-01-01' ORDER BY l_comment, l_orderkey, l_linenumber""",
    # the first 100,000 of them: more than DuckDB turns into a top-n, so an ORDER BY under a LIMIT
    "sort_limit": """SELECT l_orderkey, l_linenumber, l_extendedprice, l_shipdate FROM {T}
        WHERE l_shipdate >= DATE '1997-01-01' ORDER BY l_extendedprice DESC, l_orderkey, l_linenumber
        LIMIT 100000""",
    "topn": """SELECT l_orderkey, l_linenumber, l_extendedprice FROM {T}
        ORDER BY l_extendedprice DESC, l_orderkey, l_linenumber LIMIT 100""",
}
ROW_QUERIES = ["rows_wide", "rows_narrow", "q1_low"]
SF = os.environ.get("BENCH_SF", "2")
SUFFIX = "" if SF == "2" else f"_sf{SF}"
TAG = os.environ.get("BENCH_TAG", "")


def sh(args, stdin=None, check=True):
    p = subprocess.run(args, input=stdin, capture_output=True, text=True)
    if check and p.returncode != 0:
        raise RuntimeError(f"{' '.join(args)}\n{p.stdout}\n{p.stderr}")
    return p.stdout


def tables():
    result = {}
    for line in open(os.path.join(DATA, f"tables{SUFFIX}.tsv")):
        name, metadata = line.split("\t")[:2]
        result[name.replace("lineitem_", "").replace(SUFFIX, "")] = metadata
    return result


def dims():
    """The tables other than lineitem (dims.tsv of gen_data.sh): name -> metadata file"""
    result = {}
    path = os.path.join(DATA, f"dims{SUFFIX}.tsv")
    if os.path.exists(path):
        for line in open(path):
            name, metadata = line.split("\t")[:2]
            result[name[: -len(SUFFIX)] if SUFFIX else name] = metadata
    return result


def node_list(n):
    return ",".join(f"{node}:{PORT}" for node in ALL_NODES[:n])


def sql(script, n=0):
    """Runs a script in the initiator container as the initiator of n nodes."""
    out = sh(
        COMPOSE + ["exec", "-T", "-e", f"SKEIN_NODES={node_list(n)}", "initiator", "skein-node", "sql"], stdin=script
    )
    if re.search(r"\bError\b", out):
        raise RuntimeError(out)
    return out


def up(n):
    """All four node containers freshly started (their counters start at zero); the first n serve the queries,
    the others keep their cores busy."""
    sh(COMPOSE + ["up", "-d", "minio", "initiator"])
    sh(COMPOSE + ["rm", "-sf"] + ALL_NODES)
    sh(COMPOSE + ["up", "-d"] + ALL_NODES)
    for node in ALL_NODES[n:]:
        sh(COMPOSE + ["exec", "-T", node, "skein-node", "burn", "2"])
    for _ in range(100):
        try:
            out = sql("SELECT count(*) FROM skein_cluster_status() WHERE reachable;", n)
            if out.strip().splitlines()[-1] == str(n):
                return
        except RuntimeError:
            pass
        time.sleep(0.2)
    raise RuntimeError(f"{n} nodes did not come up")


def set_delay(n, ms):
    for node in ALL_NODES[:n]:
        sh(COMPOSE + ["exec", "-T", "--user", "0", node, "skein-node", "delay", str(ms)])


def cpu_seconds(container):
    out = sh(COMPOSE + ["exec", "-T", container, "cat", "/sys/fs/cgroup/cpu.stat"])
    return int(re.search(r"usage_usec (\d+)", out).group(1)) / 1e6


# counters of skein_cluster_status() that are summed over the nodes of a cell
NODE_COUNTERS = [
    "task_requests",
    "task_wait_us",
    "scan_idle_us",
    "data_batches",
    "data_compressed_batches",
    "data_raw_bytes",
    "data_wire_bytes",
    "data_serialize_us",
    "data_compress_us",
]


def node_counters(n):
    counters = {name: 0 for name in NODE_COUNTERS + ["max_task_wait_us"]}
    if n:
        select = ", ".join([f"sum({name})" for name in NODE_COUNTERS] + ["max(max_task_wait_us)"])
        out = sql(f"SELECT {select} FROM skein_cluster_status();", n)
        counters = dict(zip(counters, (int(v) for v in out.strip().splitlines()[-1].split(","))))
    return counters


def render(query, target, table):
    scan = "iceberg_scan" if target == "single" else "iceberg_cluster"
    text = {**QUERIES, **JOIN_QUERIES, **SORT_QUERIES, **STAGE_QUERIES}[query].replace(
        "{T}", f"{scan}('{tables()[table]}')"
    )
    for name, metadata in dims().items() if "{" in text else ():
        text = text.replace("{" + name + "}", f"{scan}('{metadata}')")
    if "{" in text:
        raise RuntimeError(f"{query} reads a table gen_data.sh has not written (WHAT=dims gen_data.sh)")
    return text


def run_cell(target, table, query, reps=5):
    n = int(target) if target.isdigit() else 0
    statement = " ".join(render(query, target, table).split()) + ";\n"
    containers = ["initiator"] + ALL_NODES[:n]
    cpu_before = {c: cpu_seconds(c) for c in containers}
    before = node_counters(n)
    out = sql(
        ".timer on\n" + statement * (reps + 1) + ".timer off\nSELECT string_agg(kind, '+') FROM skein_last_cuts();\n", n
    )
    cpu_after = {c: cpu_seconds(c) for c in containers}
    after = node_counters(n)
    runs = reps + 1

    def per_query(name, unit=1):
        return round((after[name] - before[name]) / runs / unit, 2)

    times = [float(t) for t in re.findall(r"Run Time \(s\): real ([0-9.]+)", out)]
    if len(times) != reps + 1:
        raise RuntimeError(f"expected {reps + 1} timings, got {len(times)}:\n{out}")
    measured, wall = times[1:], sum(times)
    cuts = out.strip().splitlines()[-1] if target != "single" else "-"
    requests = after["task_requests"] - before["task_requests"]
    wait_us = after["task_wait_us"] - before["task_wait_us"]
    node_cpu = [cpu_after[c] - cpu_before[c] for c in ALL_NODES[:n]]
    return {
        "target": target,
        "table": table,
        "query": query,
        "cuts": cuts,
        "median_s": statistics.median(measured),
        "min_s": min(measured),
        "max_s": max(measured),
        # share of the node's 2 cores that was busy while the session's queries ran
        "node_util": [round(c / (2 * wall), 2) for c in node_cpu],
        "initiator_cpu_s": round((cpu_after["initiator"] - cpu_before["initiator"]) / runs, 3),
        "node_cpu_s": round(sum(node_cpu) / runs, 3),
        "task_requests": requests // runs,
        "task_wait_ms_avg": round(wait_us / requests / 1000, 3) if requests else 0,
        "task_wait_ms_max": round(after["max_task_wait_us"] / 1000, 3),
        # per query, summed over the nodes and their threads
        "scan_idle_ms": per_query("scan_idle_us", 1000),
        "batches": per_query("data_batches"),
        "compressed_batches": per_query("data_compressed_batches"),
        "raw_mb": per_query("data_raw_bytes", 1e6),
        "wire_mb": per_query("data_wire_bytes", 1e6),
        "serialize_ms": per_query("data_serialize_us", 1000),
        "compress_ms": per_query("data_compress_us", 1000),
    }


COLUMNS = [
    "target",
    "table",
    "query",
    "cuts",
    "median_s",
    "min_s",
    "max_s",
    "node_util",
    "initiator_cpu_s",
    "node_cpu_s",
    "task_requests",
    "task_wait_ms_avg",
    "task_wait_ms_max",
    "scan_idle_ms",
    "batches",
    "compressed_batches",
    "raw_mb",
    "wire_mb",
    "serialize_ms",
    "compress_ms",
]


def try_cell(target, table, query, reps):
    """A failing cell is a result too (a node running out of memory, say): it is recorded and the run goes on."""
    try:
        return run_cell(target, table, query, reps)
    except RuntimeError as error:
        message = " ".join(str(error).split())
        found = re.search(r"\w[\w ]*Error:.{0,160}", message)
        row = {c: "-" for c in COLUMNS}
        row.update(
            {
                "target": target,
                "table": table,
                "query": query,
                "cuts": "ERROR " + (found.group(0) if found else message[-200:]),
            }
        )
        return row


def emit(row, out, extra=(), columns=COLUMNS):
    line = "\t".join([str(e) for e in extra] + [str(row[c]) for c in columns])
    print(line, flush=True)
    out.write(line + "\n")
    out.flush()


def open_results(name, extra=(), columns=COLUMNS):
    os.makedirs(os.path.join(HERE, "results"), exist_ok=True)
    out = open(os.path.join(HERE, "results", name + SUFFIX + (f"_{TAG}" if TAG else "") + ".tsv"), "w")
    header = "\t".join(list(extra) + columns)
    print(header)
    out.write(header + "\n")
    return out


def mode_check():
    up(2)
    failures = 0
    for table in tables():
        for query in QUERIES:
            expected = sql(render(query, "single", table) + ";")
            actual = sql(render(query, "2", table) + ";", 2)
            ok = expected == actual
            failures += not ok
            print(f"{'ok  ' if ok else 'FAIL'} {table} {query}")
            if not ok:
                print(f"  single: {expected.strip()}\n  2 nodes: {actual.strip()}")
    print(f"{failures} differences")
    return failures


def mode_scale(reps):
    out = open_results("scale")
    for target in ["single", "local", "1", "2", "4"]:
        up(int(target) if target.isdigit() else 0)
        for table in tables():
            for query in QUERIES:
                emit(try_cell(target, table, query, reps), out)


def mode_cells(name, targets, queries, reps):
    """A small matrix: the given queries on the given targets, both file layouts."""
    out = open_results(name)
    for target in targets:
        up(int(target) if target.isdigit() else 0)
        for table in tables():
            for query in queries:
                emit(try_cell(target, table, query, reps), out)


# the initiator's share of a cut aggregate: the gather of the workers' states, the aggregate that merges them and
# the projection that finalizes them
AGG_COLUMNS = ["gather_ms", "merge_ms", "finalize_ms"]
ANSI = re.compile(r"\x1b\[[0-9;]*m")
BOX_TIME = re.compile(r"([0-9]+(?:\.[0-9]+)?)\s*(ns|µs|us|ms|s)$")
TIME_UNIT_MS = {"ns": 1e-6, "µs": 1e-3, "us": 1e-3, "ms": 1.0, "s": 1000.0}


def plan_boxes(text):
    """The operator boxes of EXPLAIN ANALYZE's rendering, top to bottom: (name, body lines, first column, time in
    ms or None). Boxes side by side (a join's children) are told apart by their columns."""
    lines = [ANSI.sub("", line) for line in text.splitlines()]
    boxes, open_boxes = [], []
    for row, line in enumerate(lines):
        for box in list(open_boxes):
            start, end = box["cols"]
            part = line[start : end + 1]
            if part.startswith("╰") or not part.startswith("│"):
                open_boxes.remove(box)
                boxes.append(box)
            else:
                box["body"].append(part[1:-1].strip())
        for found in re.finditer(r"╭─([^╮]*)╮", line):
            name = re.split(r"[─┴┸┚┖┘└┬┰┒┎]", found.group(1).strip(), maxsplit=1)[0].strip()
            open_boxes.append({"name": name, "body": [], "cols": (found.start(), found.end() - 1), "row": row})
    boxes += open_boxes
    result = []
    for box in sorted(boxes, key=lambda b: (b["row"], b["cols"][0])):
        time = None
        found = BOX_TIME.search(box["body"][-1]) if box["body"] else None
        if found:
            time = float(found.group(1)) * TIME_UNIT_MS[found.group(2)]
        result.append((box["name"], box["body"], box["cols"][0], time))
    return result


def agg_timings(text):
    """gather_ms, merge_ms and finalize_ms of the plan an EXPLAIN ANALYZE in the initiator printed: the box whose
    function is SKEIN_GATHER, the nearest (Perfect) Hash Group By above it and the nearest Projection above it that
    calls finalize. The query's own outer aggregate sits higher and is not the merge. "-" for what is not found."""
    timings = {c: "-" for c in AGG_COLUMNS}
    try:
        boxes = plan_boxes(text)
        gathers = [
            i
            for i, (_, body, _, _) in enumerate(boxes)
            if any(re.match(r"Function:\s*SKEIN_GATHER\b", line) for line in body)
        ]
        if not gathers:
            return timings

        def ms(time):
            return "-" if time is None else round(time, 3)

        gather = gathers[0]
        timings["gather_ms"] = ms(boxes[gather][3])
        column = boxes[gather][2]
        above = [box for box in reversed(boxes[:gather]) if box[2] == column]
        for name, body, _, time in above:
            if name in ("Hash Group By", "Perfect Hash Group By"):
                timings["merge_ms"] = ms(time)
                break
        for name, body, _, time in above:
            if name == "Projection" and "finalize(" in "".join("".join(body).split()):
                timings["finalize_ms"] = ms(time)
                break
    except Exception:  # a rendering this parser does not know: the cell keeps its other numbers
        pass
    return timings


def agg_cell(target, table, query, reps):
    """A cell of `agg`: the cell's numbers, then the statement once more under EXPLAIN ANALYZE for the initiator's
    share. That run comes after the cell's CPU time and counters are taken, so it does not change them."""
    row = try_cell(target, table, query, reps)
    if str(row["cuts"]).startswith("ERROR"):
        row.update({c: "-" for c in AGG_COLUMNS})
    elif target == "single":
        row.update({c: 0 for c in AGG_COLUMNS})
    else:
        statement = " ".join(render(query, target, table).split())
        try:
            row.update(agg_timings(sql(f"EXPLAIN ANALYZE {statement};\n", int(target))))
        except RuntimeError:
            row.update({c: "-" for c in AGG_COLUMNS})
    return row


def mode_agg(reps):
    columns = COLUMNS + AGG_COLUMNS
    out = open_results("agg", columns=columns)
    for target in ["single", "1", "4"]:
        up(int(target) if target.isdigit() else 0)
        for query in ["q1_low", "partkey_high", "orderkey_high"]:
            emit(agg_cell(target, "large", query, reps), out, columns=columns)


def mode_delay(reps):
    out = open_results("delay", ["delay_ms"])
    for ms in [0, 1, 5]:
        for query in ROW_QUERIES:
            for table in tables():
                up(4)  # fresh counters: the maximum wait belongs to this cell
                set_delay(4, ms)
                emit(try_cell("4", table, query, reps), out, [ms])
    set_delay(4, 0)


# What footprint reads in a node container: the threads and resident memory of the DuckDB process, and the TCP
# sockets of the container's network namespace (only the node's process has any) as "state remote-port" lines
FOOTPRINT_PROBE = r"""pid=$(pgrep -xo duckdb)
echo "threads $(ls /proc/$pid/task | wc -l)"
echo "rss_kb $(awk '/^VmRSS:/ {print $2}' /proc/$pid/status)"
for f in /proc/net/tcp /proc/net/tcp6; do
    [ -r "$f" ] && awk 'NR > 1 {split($3, r, ":"); print "tcp " $4 " " r[2]}' "$f"
done
"""
# The port of MinIO, whose connections are the node's storage, not its peers
STORAGE_PORT = 9000
FOOTPRINT_COLUMNS = [
    "nodes",
    "node",
    "samples",
    "threads_min",
    "threads_max",
    "peer_conns_min",
    "peer_conns_max",
    "storage_conns_max",
    "rss_mb_max",
    "query_s",
]


def footprint_sample(container):
    """threads, established connections to peers (nodes and initiators), to storage, and RSS in MB"""
    out = sh(COMPOSE + ["exec", "-T", container, "sh", "-c", FOOTPRINT_PROBE])
    threads = rss_kb = peers = storage = 0
    for line in out.splitlines():
        parts = line.split()
        if parts[:1] == ["threads"]:
            threads = int(parts[1])
        elif parts[:1] == ["rss_kb"]:
            rss_kb = int(parts[1])
        elif parts[:1] == ["tcp"] and len(parts) == 3 and parts[1] == "01":  # 01: ESTABLISHED
            if int(parts[2], 16) == STORAGE_PORT:
                storage += 1
            else:
                peers += 1
    return threads, peers, storage, rss_kb / 1024


def mode_footprint(reps):
    """While a session runs a shuffled aggregate `reps` times on n nodes, every node container is sampled about
    every half second from outside (docker exec, /proc): nothing of skein reports these numbers, so they can be
    compared between builds that count differently, or not at all."""
    out = open_results("footprint", columns=FOOTPRINT_COLUMNS)
    statement = " ".join(QUERIES["partkey_high"].replace("{T}", f"iceberg_cluster('{tables()['large']}')").split())
    for n in [2, 4]:
        up(n)
        nodes = ALL_NODES[:n]
        script = "SET skein_shuffle_aggregate = 'on';\n" + (statement + ";\n") * reps
        started = time.time()
        session = subprocess.Popen(
            COMPOSE + ["exec", "-T", "-e", f"SKEIN_NODES={node_list(n)}", "initiator", "skein-node", "sql"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        session.stdin.write(script)
        session.stdin.close()
        samples = {node: [] for node in nodes}
        while session.poll() is None:
            for node in nodes:
                try:
                    samples[node].append(footprint_sample(node))
                except RuntimeError:
                    pass
            time.sleep(0.5)
        result = session.stdout.read()
        elapsed = round(time.time() - started, 1)
        if re.search(r"\bError\b", result):
            raise RuntimeError(result)
        for node in nodes:
            taken = samples[node]
            if not taken:
                continue
            threads, peers, storage, rss = zip(*taken)
            row = {
                "nodes": n,
                "node": node,
                "samples": len(taken),
                "threads_min": min(threads),
                "threads_max": max(threads),
                "peer_conns_min": min(peers),
                "peer_conns_max": max(peers),
                "storage_conns_max": max(storage),
                "rss_mb_max": round(max(rss), 1),
                "query_s": elapsed,
            }
            emit(row, out, columns=FOOTPRINT_COLUMNS)


SETTING_COLUMNS = [
    "delay_ms",
    "cache",
    "setting",
    "query",
    "cuts",
    "median_s",
    "min_s",
    "max_s",
    "initiator_peak_mb",
    "read_mb",
    "exchange_mb",
]


def restart(n, init):
    """The initiator and the four node containers created anew with SKEIN_INIT extended by init (the setting under
    test, which the initiator's sessions run too), the first n serving, the others burning their cores"""
    env = dict(os.environ, SKEIN_INIT=os.environ.get("SKEIN_INIT", "") + init)
    subprocess.run(COMPOSE + ["up", "-d", "minio"], capture_output=True, check=True)
    subprocess.run(COMPOSE + ["rm", "-sf", "initiator"] + ALL_NODES, capture_output=True, check=True)
    p = subprocess.run(COMPOSE + ["up", "-d", "initiator"] + ALL_NODES, capture_output=True, text=True, env=env)
    if p.returncode != 0:
        raise RuntimeError(p.stderr)
    for node in ALL_NODES[n:]:
        sh(COMPOSE + ["exec", "-T", node, "skein-node", "burn", "2"])
    for _ in range(100):
        try:
            out = sql("SELECT count(*) FROM skein_cluster_status() WHERE reachable;", n)
            if out.strip().splitlines()[-1] == str(n):
                return
        except RuntimeError:
            pass
        time.sleep(0.2)
    raise RuntimeError(f"{n} nodes did not come up")


def initiator_peak_mb():
    out = sh(COMPOSE + ["exec", "-T", "initiator", "cat", "/sys/fs/cgroup/memory.peak"])
    return round(int(out.strip()) / 1048576)


def setting_runs(n, query, runs):
    """times of the runs of one session, its cuts, and what the workers read and sent on in its last run (MB)"""
    statement = " ".join(render(query, str(n), "large").split()) + ";\n"
    out = sql(
        ".mode trash\n.timer on\n"
        + statement * runs
        + ".timer off\n.mode csv\n.headers off\n"
        + "SELECT coalesce(string_agg(kind, '+'), '-') FROM skein_last_cuts();\n"
        + "SELECT round(sum(read_bytes) / 1e6, 1), round(sum(exchange_bytes_out) / 1e6, 1) FROM skein_last_scans();\n",
        n,
    )
    times = [float(t) for t in re.findall(r"Run Time \(s\): real ([0-9.]+)", out)]
    if len(times) != runs:
        raise RuntimeError(f"expected {runs} timings, got {len(times)}:\n{out}")
    lines = out.strip().splitlines()
    read_mb, exchange_mb = (v or "0" for v in lines[-1].split(","))
    return times, lines[-2], read_mb, exchange_mb


def setting_cell(n, query, setting, on, cold, ms, reps, init=None):
    """A line of broadcast or ordered: the query with the setting off or on, cold or warm, at ms of latency. With init
    the setting is only the label of what init sets."""
    if init is None:
        init = f"SET GLOBAL {setting} = {'true' if on else 'false'};"
    if cold:
        init += " SET GLOBAL enable_external_file_cache = false;"
    row = {"delay_ms": ms, "cache": "cold" if cold else "warm", "setting": f"{setting}={'on' if on else 'off'}"}
    row["query"] = query
    try:
        if cold:
            times, peak = [], 0
            for _ in range(reps):
                restart(n, init)
                set_delay(n, ms)
                taken, cuts, read_mb, exchange_mb = setting_runs(n, query, 1)
                times += taken
                peak = max(peak, initiator_peak_mb())
        else:
            restart(n, init)
            set_delay(n, ms)
            times, cuts, read_mb, exchange_mb = setting_runs(n, query, reps + 1)
            times = times[1:]
            peak = initiator_peak_mb()
        row.update(
            {
                "cuts": cuts,
                "median_s": statistics.median(times),
                "min_s": min(times),
                "max_s": max(times),
                "initiator_peak_mb": peak,
                "read_mb": read_mb,
                "exchange_mb": exchange_mb,
            }
        )
    except RuntimeError as error:
        message = " ".join(str(error).split())
        found = re.search(r"\w[\w ]*Error:.{0,160}", message)
        row.update({c: "-" for c in SETTING_COLUMNS if c not in row})
        row["cuts"] = "ERROR " + (found.group(0) if found else message[-200:])
    return row


def mode_setting(name, setting, queries, caches, reps):
    """Each query on 4 nodes at 0 / 1 / 5 ms of latency, per cache the setting off and then on"""
    out = open_results(name, columns=SETTING_COLUMNS)
    for ms in [0, 1, 5]:
        for query in queries:
            for cold in caches:
                for on in [False, True]:
                    emit(setting_cell(4, query, setting, on, cold, ms, reps), out, columns=SETTING_COLUMNS)


def mode_stage(reps):
    """Each query on 1 / 2 / 4 nodes, warm, skein_stage_graph off and then on"""
    columns = ["nodes"] + SETTING_COLUMNS + ["initiator_cpu_s"]
    out = open_results("stage", columns=columns)
    for n in [1, 2, 4]:
        for query in STAGE_QUERIES:
            for on in [False, True]:
                row = setting_cell(n, query, "skein_stage_graph", on, False, 0, reps)
                row["nodes"] = n
                try:
                    row["initiator_cpu_s"] = round(cpu_seconds("initiator") / (reps + 1), 3)
                except RuntimeError:
                    row["initiator_cpu_s"] = "-"
                emit(row, out, columns=columns)


REDUCE_SETTINGS = ["skein_setop_local_distinct", "skein_rank_prune", "skein_union_all_pushdown"]
REDUCE_QUERIES = ["window_single", "window_part", "intersect", "union"]


def mode_reduce(reps):
    """Each query on 1 / 4 nodes, warm: skein_stage_graph off; on without its gate, with skein_exchange_elimination
    on and the REDUCE_SETTINGS off; the same with them on. over_1_node is the median on 4 nodes over the one on 1."""
    columns = ["nodes"] + SETTING_COLUMNS + ["initiator_cpu_s", "over_1_node"]
    out = open_results("stage4b_docker", columns=columns)
    # the gate keeps these queries out of the stage graph at this scale
    stages = "SET GLOBAL skein_stage_graph = true; SET GLOBAL skein_stage_graph_gate = false;"
    stages += " SET GLOBAL skein_exchange_elimination = 'on';"
    variants = [
        ("skein_stage_graph", False, "SET GLOBAL skein_stage_graph = false;"),
        ("reduce_rows", False, stages + "".join(f" SET GLOBAL {s} = false;" for s in REDUCE_SETTINGS)),
        ("reduce_rows", True, stages + "".join(f" SET GLOBAL {s} = true;" for s in REDUCE_SETTINGS)),
    ]
    one = {}
    for n in [1, 4]:
        for query in REDUCE_QUERIES:
            for setting, on, init in variants:
                row = setting_cell(n, query, setting, on, False, 0, reps, init=init)
                row["nodes"] = n
                try:
                    row["initiator_cpu_s"] = round(cpu_seconds("initiator") / (reps + 1), 3)
                except RuntimeError:
                    row["initiator_cpu_s"] = "-"
                key = (query, row["setting"])
                if n == 1:
                    one[key] = row["median_s"]
                base = one.get(key, "-")
                ratio = isinstance(base, float) and isinstance(row["median_s"], float) and base > 0
                row["over_1_node"] = round(row["median_s"] / base, 3) if n > 1 and ratio else "-"
                emit(row, out, columns=columns)


def down():
    sh(COMPOSE + ["rm", "-sf"] + ALL_NODES + ["initiator"])


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else ""
    if mode == "down":
        down()
        return 0
    if mode == "check":
        failures = mode_check()
        down()
        return 1 if failures else 0
    reps = int(sys.argv[2]) if len(sys.argv) > 2 and sys.argv[2].isdigit() else 5
    if mode == "scale":
        mode_scale(reps)
    elif mode == "wire":
        mode_cells("wire", ["single", "1", "4"], ["rows_wide", "rows_narrow"], reps)
    elif mode == "stats":
        mode_cells("stats", ["single", "1"], ["stats_one", "stats_two", "q1_low"], reps)
    elif mode == "agg":
        mode_agg(reps)
    elif mode == "delay":
        mode_delay(reps)
    elif mode == "footprint":
        mode_footprint(reps)
    elif mode == "broadcast":
        mode_setting("broadcast", "skein_broadcast_exchange", list(JOIN_QUERIES), [True, False], reps)
    elif mode == "ordered":
        mode_setting("ordered", "skein_ordered_gather", list(SORT_QUERIES), [False], reps)
    elif mode == "stage":
        mode_stage(reps)
    elif mode == "reduce":
        mode_reduce(reps)
    elif mode == "run":
        target, table, query = sys.argv[2:5]
        up(int(target) if target.isdigit() else 0)
        row = run_cell(target, table, query, int(sys.argv[5]) if len(sys.argv) > 5 else 5)
        print("\n".join(f"{c}\t{row[c]}" for c in COLUMNS))
    else:
        print(__doc__)
        return 2
    down()
    return 0


if __name__ == "__main__":
    sys.exit(main())
