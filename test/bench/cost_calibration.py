#!/usr/bin/env python3
"""Times the TPC-H or TPC-DS queries on worker nodes of this machine under several cost configurations of the
Cascades optimizer (skein_cascades_cost_config), for choosing the defaults of CostConfig.

    cost_calibration.py <duckdb> <skein extension> <data dir> <tpch|tpcds> --out FILE [options]
      --nodes N          worker node processes to start (default 3); 0: skein_local_workers of --workers
      --workers N        with --nodes 0: workers in the process of the session (default 3)
      --threads N        threads of every node and of the session (default 4)
      --config NAME=JSON a cost configuration, as skein_cascades_cost_config takes it ({} is the default); several
      --single           also time the query without skein, on one node of --threads threads (config "single")
      --reps N           timed runs after one that is not timed (default 3)
      --timeout S        a session that takes longer is stopped and the cell says "timeout" (default 600)
      --only N[,N...]    only these queries
      --set SQL          a statement more for every session; several
      --tag TEXT         first column of every line (the scale of the data, the machine)
      --plans            do not run the queries: plan each (EXPLAIN, with --workers workers in the session) and write
                         tag, benchmark, query, config, the md5 of its plans without their numbers, and its cost.
                         For finding the queries whose plan a configuration changes: only those need timing.
      --distinct FILE    FILE is what --plans wrote for the same configurations: a query is timed once for each
                         plan it has, under the first configuration that gives it. cost_calibration_summary.py
                         puts the times back to the configurations.
      --check            do not time the queries: run each on the nodes and on this node alone (skein_distribute_files
                         off) and write tag, benchmark, query, config, its rows, and the rows only one of the two
                         has (DOUBLE values compared to 9 significant digits). Exits 1 when a query differs or fails.
      --ndv              give the optimizer the distinct counts of every column (skein_cascades_stat_hints), as the
                         statistics files of Iceberg tables do; counted once (approx_count_distinct) and kept in
                         <data dir>/<benchmark>/distinct_counts.json. Parquet files have none, and a join is
                         estimated without them otherwise. With hints a scan is priced by its rows and their
                         width, not by the bytes of its files.

The data is that of test/cascades/tools/gen_tpc_parquet.py or gen_tpc_large.py. A line per query and configuration is
appended to FILE: tag, benchmark, query, config, median / min / max milliseconds of the timed runs (DuckDB's clock,
from the start of the statement to the start of the next), stages, exchanges and local joins of the plan, and its
estimated cost. Nothing checks the rows: test/cascades/tools/tpc_run.py does.
"""
import argparse
import json
import os
import socket
import statistics
import subprocess
import sys
import time


def quote(text):
    return "'" + text.replace("'", "''") + "'"


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def start_nodes(args):
    nodes = []
    for _ in range(args.nodes):
        port = free_port()
        process = subprocess.Popen(
            [args.duckdb, "-no-agent", "-unsigned", "-cmd", "LOAD %s" % quote(args.extension), "-cmd",
             "SET GLOBAL threads = %d" % args.threads, "-cmd", "SET GLOBAL skein_port = %d" % port],
            stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        nodes.append((port, process))
    for port, _ in nodes:
        for _ in range(200):
            try:
                socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
                break
            except OSError:
                time.sleep(0.05)
        else:
            sys.exit("node %d did not start" % port)
    return nodes


def stop_nodes(nodes):
    for _, process in nodes:
        process.kill()
        process.wait()


def distinct_counts(args, root, views):
    path = os.path.join(root, "distinct_counts.json")
    if os.path.exists(path):
        return open(path).read().strip()
    tables = [line.split()[4] for line in views.splitlines() if line.startswith("CREATE OR REPLACE VIEW ")]
    sql = views + ".mode list\n.headers off\nSET threads = 8;\n"
    for table in tables:
        sql += ("SELECT json_object(%s, json_object('distinct_keys', (SELECT to_json(c) FROM "
                "(SELECT approx_count_distinct(COLUMNS(*)) FROM %s) c)));\n" % (quote(table), table))
    done = subprocess.run([args.duckdb, "-no-agent"], input=sql, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          text=True)
    hints = {}
    for line in done.stdout.splitlines():
        if line.startswith("{"):
            hints.update(json.loads(line))
    if sorted(hints) != sorted(tables):
        sys.exit("distinct counts: " + done.stdout[-400:])
    with open(path, "w") as f:
        f.write(json.dumps(hints) + "\n")
    return json.dumps(hints)


def session(args, views, nodes, config):
    sql = "LOAD %s;\n" % quote(args.extension) + views
    sql += "SET threads = %d;\n" % args.threads
    if config is None:
        return sql
    if nodes:
        sql += "SET GLOBAL skein_port = 0;\nSET skein_cluster_nodes = %s;\n" % quote(
            ",".join("127.0.0.1:%d" % port for port, _ in nodes))
    else:
        sql += "SET skein_local_workers = %d;\n" % args.workers
    if config != "{}":
        sql += "SET skein_cascades_cost_config = %s;\n" % quote(config)
    if args.hints:
        sql += "SET skein_cascades_stat_hints = %s;\n" % quote(args.hints)
    for statement in args.set or []:
        sql += statement.rstrip(";") + ";\n"
    return sql


def plan_query(args, base, query):
    sql = base + ".mode tabs\n.headers off\n.output /dev/null\nEXPLAIN %s;\n.output\n" % query.strip().rstrip(";")
    sql += """SELECT 'plan', md5(string_agg(name || regexp_replace(plan, '(rows|cost|keeps)=[0-9.e+-]+', '', 'g'), '|' ORDER BY name)),
  max(regexp_extract(plan, 'cost=([0-9.e+]+)', 1)) FILTER (name = 'main') FROM skein_cascades_last();
"""
    done = subprocess.run([args.duckdb, "-no-agent", "-unsigned"], input=sql, stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT, text=True)
    for line in done.stdout.splitlines():
        cells = line.split("\t")
        if cells[0] == "plan" and len(cells) == 3:
            return cells[1:]
    return ["error: " + " ".join(done.stdout.split())[-200:], "-"]


MACROS = """
CREATE MACRO r9(x) AS CASE WHEN x IS NULL OR x = 0 OR isinf(x) OR isnan(x) THEN x ELSE round(x, (8 - floor(log10(abs(x))))::INTEGER) END;
CREATE MACRO norm(x) AS CASE WHEN typeof(x) IN ('DOUBLE', 'FLOAT') THEN r9(TRY_CAST(x::VARCHAR AS DOUBLE))::VARCHAR ELSE x::VARCHAR END;
"""


def check_query(args, base, query):
    text = query.strip().rstrip(";")
    sql = base + MACROS + ".mode tabs\n.headers off\n"
    sql += "SET skein_distribute_files = false;\nCREATE TEMP TABLE s AS %s;\n" % text
    sql += "SET skein_distribute_files = true;\nCREATE TEMP TABLE c AS %s;\n" % text
    sql += "CREATE TEMP TABLE stages AS SELECT count(*) AS n FROM skein_last_cuts() WHERE kind = 'cascades-stage';\n"
    sql += "CREATE TEMP TABLE sr AS SELECT norm(COLUMNS(*)) FROM s;\nCREATE TEMP TABLE cr AS SELECT norm(COLUMNS(*)) FROM c;\n"
    sql += ("SELECT 'check', (SELECT count(*) FROM s), (SELECT count(*) FROM (FROM sr EXCEPT ALL FROM cr)), "
            "(SELECT count(*) FROM (FROM cr EXCEPT ALL FROM sr)), (SELECT n FROM stages);\n")
    try:
        done = subprocess.run([args.duckdb, "-no-agent", "-unsigned"], input=sql, stdout=subprocess.PIPE,
                              stderr=subprocess.STDOUT, text=True, timeout=args.timeout)
    except subprocess.TimeoutExpired:
        return ["timeout", "-", "-", "-"]
    for line in done.stdout.splitlines():
        cells = line.split("\t")
        if cells[0] == "check" and len(cells) == 5:
            return cells[1:]
    return ["error: " + " ".join(done.stdout.split())[-200:], "-", "-", "-"]


def time_query(args, base, query, distributed):
    text = query.strip().rstrip(";")
    sql = base + ".mode tabs\n.headers off\n"
    sql += "CREATE OR REPLACE TEMP TABLE c AS %s;\n" % text
    for _ in range(args.reps):
        sql += "SET VARIABLE t1 = epoch_us(now());\n"
        sql += "CREATE OR REPLACE TEMP TABLE c AS %s;\n" % text
        sql += "SET VARIABLE t2 = epoch_us(now());\n"
        sql += "SELECT 'time', (getvariable('t2') - getvariable('t1')) // 1000;\n"
    if distributed:
        sql += """SELECT 'plan', count(*) FILTER (kind = 'cascades-stage'), count(*) FILTER (kind = 'cascades-exchange'),
  count(*) FILTER (kind = 'cascades-join' AND detail LIKE 'Local %'),
  (SELECT coalesce(max(regexp_extract(plan, 'cost=([0-9.e+]+)', 1)), '-') FROM skein_cascades_last() WHERE name = 'main')
FROM skein_last_cuts();
"""
    try:
        done = subprocess.run([args.duckdb, "-no-agent", "-unsigned"], input=sql, stdout=subprocess.PIPE,
                              stderr=subprocess.STDOUT, text=True, timeout=args.timeout)
    except subprocess.TimeoutExpired:
        return ["timeout", "-", "-", "-", "-", "-", "-"]
    times, plan = [], ["-", "-", "-", "-"]
    for line in done.stdout.splitlines():
        cells = line.split("\t")
        if cells[0] == "time" and len(cells) == 2:
            times.append(int(cells[1]))
        elif cells[0] == "plan" and len(cells) == 5:
            plan = cells[1:]
    if len(times) != args.reps:
        return ["error: " + " ".join(done.stdout.split())[-200:], "-", "-"] + plan
    return [str(int(statistics.median(times))), str(min(times)), str(max(times))] + plan


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("duckdb")
    parser.add_argument("extension")
    parser.add_argument("data")
    parser.add_argument("benchmark")
    parser.add_argument("--out", required=True)
    parser.add_argument("--nodes", type=int, default=3)
    parser.add_argument("--workers", type=int, default=3)
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--config", action="append")
    parser.add_argument("--single", action="store_true")
    parser.add_argument("--reps", type=int, default=3)
    parser.add_argument("--timeout", type=int, default=600)
    parser.add_argument("--only")
    parser.add_argument("--set", action="append")
    parser.add_argument("--tag", default="-")
    parser.add_argument("--ndv", action="store_true")
    parser.add_argument("--plans", action="store_true")
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--distinct")
    args = parser.parse_args()
    root = os.path.join(args.data, args.benchmark)
    views = open(os.path.join(root, "views.sql")).read()
    args.hints = distinct_counts(args, root, views) if args.ndv else None
    only = set(int(n) for n in args.only.split(",")) if args.only else None
    configs = [entry.split("=", 1) for entry in args.config or ["default={}"]]
    first_with_plan = {}
    if args.distinct:
        seen = set()
        for line in open(args.distinct).read().splitlines()[1:]:
            cells = line.split("\t")
            if cells[1] == args.benchmark and (cells[2], cells[4]) not in seen:
                seen.add((cells[2], cells[4]))
                first_with_plan.setdefault(int(cells[2]), set()).add(cells[3])
    new = not os.path.exists(args.out)
    failed = []
    with open(args.out, "a") as out:
        if new and args.check:
            out.write("tag\tbenchmark\tquery\tconfig\trows\tmissing\textra\tstages\n")
        elif new and args.plans:
            out.write("tag\tbenchmark\tquery\tconfig\tplan_md5\tcost\n")
        elif new:
            out.write("tag\tbenchmark\tquery\tconfig\tmedian_ms\tmin_ms\tmax_ms\tstages\texchanges\tlocal_joins\tcost\n")
        for name in sorted(os.listdir(os.path.join(root, "queries"))):
            number = int(name.split(".")[0])
            if only and number not in only:
                continue
            query = open(os.path.join(root, "queries", name)).read()
            cells = []
            if args.plans:
                for config_name, config in configs:
                    cells.append((config_name, plan_query(args, session(args, views, [], config), query)))
                for config_name, cell in cells:
                    out.write("\t".join([args.tag, args.benchmark, str(number), config_name] + cell) + "\n")
                continue
            if args.check:
                for config_name, config in configs:
                    nodes = start_nodes(args)
                    try:
                        cell = check_query(args, session(args, views, nodes, config), query)
                    finally:
                        stop_nodes(nodes)
                    out.write("\t".join([args.tag, args.benchmark, str(number), config_name] + cell) + "\n")
                    out.flush()
                    if cell[1:3] != ["0", "0"]:
                        failed.append(number)
                        print("%s %d: %s" % (args.benchmark, number, " ".join(cell)), flush=True)
                continue
            if args.single:
                cells.append(("single", time_query(args, session(args, views, [], None), query, False)))
            for config_name, config in configs:
                if args.distinct and config_name not in first_with_plan.get(number, ()):
                    continue
                # (nodes of their own for every cell: one that a stopped session left busy would slow the next)
                nodes = start_nodes(args)
                try:
                    cells.append((config_name, time_query(args, session(args, views, nodes, config), query, True)))
                finally:
                    stop_nodes(nodes)
            for config_name, cell in cells:
                out.write("\t".join([args.tag, args.benchmark, str(number), config_name] + cell) + "\n")
                out.flush()
            print("%s %d: %s" % (args.benchmark, number, "  ".join("%s=%s" % (n, c[0]) for n, c in cells)), flush=True)
    if failed:
        sys.exit("differ or failed: %s" % failed)


if __name__ == "__main__":
    main()
