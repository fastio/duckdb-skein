#!/usr/bin/env python3
"""Runs every query of a benchmark and compares its rows with those of the same
query over tables of this database, as test/plan_coverage/run.sh does (rows as a multiset, DOUBLE values rounded to
9 significant digits, and the order of a query that ends in ORDER BY by test/plan_coverage/order_check.sql).

    tpc_run.py <duckdb> <skein extension> <data dir of gen_tpc_parquet.py> <tpch|tpcds> [options]
      --workers N      skein_local_workers (default 3)
      --nodes H:P,...  the workers are these nodes (skein_cluster_nodes) and not in this process
      --scale K        plan as if every table had K times its rows (skein_cascades_stat_hints): with the small
                       tables of the data nearly every plan stays on one node otherwise
      --set SQL        a statement more for the session that runs the queries (may be given several times)
      --only N[,N...]  only these queries
      --times FILE     write a line per query there: its milliseconds, from the start of the statement to the
                       start of the next, after one run that is not timed

A line per query: number, rows, rows only in the reference, rows only in the result, rows out of place, the stages
and exchanges of the statement, whether it was searched twice, and why it ran on this node when it did.
Exits 1 when a result or an order differs or a statement fails; a statement that ran on this node fails nothing
and is listed at the end.
"""
import argparse
import json
import os
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
ORDER_CHECK = os.path.join(HERE, "..", "..", "plan_coverage", "order_check.sql")

MACROS = """
CREATE MACRO r9(x) AS CASE WHEN x IS NULL OR x = 0 OR isinf(x) OR isnan(x) THEN x ELSE round(x, (8 - floor(log10(abs(x))))::INTEGER) END;
CREATE MACRO norm(x) AS CASE WHEN typeof(x) IN ('DOUBLE', 'FLOAT') THEN r9(TRY_CAST(x::VARCHAR AS DOUBLE))::VARCHAR ELSE x::VARCHAR END;
"""


def quote(text):
    return "'" + text.replace("'", "''") + "'"


def run(args, sql):
    done = subprocess.run([args.duckdb, "-unsigned", "-no-agent", "-list", "-noheader", "-separator", "\t"], input=sql,
                          capture_output=True, text=True)
    return done.returncode, (done.stdout + done.stderr).strip()


def tables_of(views):
    names = []
    for line in views.splitlines():
        words = line.split()
        if len(words) > 4 and words[3] == "VIEW":
            names.append(words[4])
    return names


def make_reference(args, views, path):
    """The tables of the benchmark as tables of a database file, and the rows each has"""
    sql = "LOAD %s;\nSET skein_distribute_files = false;\n%s" % (quote(args.extension), views)
    sql += "ATTACH %s AS ref;\n" % quote(path)
    names = tables_of(views)
    for name in names:
        sql += "CREATE TABLE ref.%s AS FROM %s;\n" % (name, name)
    for name in names:
        sql += "SELECT %s, count(*) FROM ref.%s;\n" % (quote(name), name)
    code, output = run(args, sql)
    if code != 0:
        sys.exit("reference: " + output)
    rows = {}
    for line in output.splitlines():
        cells = line.split("\t")
        if len(cells) == 2 and cells[0] in names:
            rows[cells[0]] = int(cells[1])
    return rows


def session(args, views, reference, hints):
    sql = "LOAD %s;\n" % quote(args.extension)
    sql += "ATTACH %s AS ref (READ_ONLY);\n" % quote(reference)
    sql += views + MACROS
    if args.nodes:
        sql += "SET GLOBAL skein_port = 0;\nSET skein_cluster_nodes = %s;\n" % quote(args.nodes)
    else:
        sql += "SET skein_local_workers = %d;\n" % args.workers
    if hints:
        sql += "SET skein_cascades_stat_hints = %s;\n" % quote(hints)
    for statement in args.set or []:
        sql += statement.rstrip(";") + ";\n"
    return sql


def run_query(args, base, query):
    text = query.strip().rstrip(";")
    sql = base
    sql += "SET VARIABLE order_query = %s;\n" % quote(text)
    sql += "USE ref;\nCREATE TEMP TABLE s AS %s;\nUSE memory;\n" % text
    if args.times:
        # (once before the one that is timed: the first run of a statement opens the files and starts the workers)
        sql += "CREATE TEMP TABLE warm AS %s;\n" % text
    sql += "SET VARIABLE t1 = epoch_us(now());\n"
    sql += "CREATE TEMP TABLE c AS %s;\n" % text
    sql += "SET VARIABLE t2 = epoch_us(now());\n"
    sql += "CREATE TEMP TABLE last AS SELECT name, fallback, researched FROM skein_cascades_last();\n"
    sql += "CREATE TEMP TABLE cuts AS FROM skein_last_cuts();\n"
    sql += "CREATE TEMP TABLE sr AS SELECT norm(COLUMNS(*)) FROM s;\n"
    sql += "CREATE TEMP TABLE cr AS SELECT norm(COLUMNS(*)) FROM c;\n"
    sql += ".read %s\n" % ORDER_CHECK
    sql += """SELECT 'row', (SELECT count(*) FROM s),
  (SELECT count(*) FROM (FROM sr EXCEPT ALL FROM cr)), (SELECT count(*) FROM (FROM cr EXCEPT ALL FROM sr)),
  (SELECT coalesce(out_of_place::VARCHAR, '-') FROM order_check),
  (SELECT count(*) FROM cuts WHERE kind = 'cascades-stage'),
  (SELECT coalesce(string_agg(k || ' x' || n, ', ' ORDER BY k), '-') FROM (SELECT split_part(split_part(detail, ' ', 2), ':', 1) AS k, count(*) AS n FROM cuts WHERE kind = 'cascades-exchange' GROUP BY 1)),
  (SELECT coalesce(bool_or(researched), false) FROM last),
  (SELECT coalesce(max(fallback), '-') FROM last),
  (getvariable('t2') - getvariable('t1')) // 1000;
"""
    code, output = run(args, sql)
    for line in output.splitlines():
        cells = line.split("\t")
        if cells[0] == "row" and len(cells) == 10:
            return cells[1:], ""
    return None, " ".join(output.split())[-600:]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("duckdb")
    parser.add_argument("extension")
    parser.add_argument("data")
    parser.add_argument("benchmark")
    parser.add_argument("--workers", type=int, default=3)
    parser.add_argument("--nodes")
    parser.add_argument("--scale", type=float)
    parser.add_argument("--set", action="append")
    parser.add_argument("--only")
    parser.add_argument("--times")
    args = parser.parse_args()
    root = os.path.join(args.data, args.benchmark)
    views = open(os.path.join(root, "views.sql")).read()
    only = set(int(n) for n in args.only.split(",")) if args.only else None
    failed = []
    local = []
    times = []
    with tempfile.TemporaryDirectory() as tmp:
        reference = os.path.join(tmp, "ref.db")
        rows = make_reference(args, views, reference)
        hints = ""
        if args.scale:
            hints = json.dumps({name: {"cardinality": int(count * args.scale)} for name, count in rows.items()})
        base = session(args, views, reference, hints)
        print("query\trows\tmissing\textra\tout_of_place\tstages\texchanges\tresearched\tfallback")
        directory = os.path.join(root, "queries")
        for name in sorted(os.listdir(directory)):
            number = int(name.split(".")[0])
            if only and number not in only:
                continue
            cells, problem = run_query(args, base, open(os.path.join(directory, name)).read())
            if cells is None:
                failed.append(number)
                print("%d\terror\t%s" % (number, problem))
                continue
            print("%d\t%s" % (number, "\t".join(cells[:8])))
            sys.stdout.flush()
            if cells[1] != "0" or cells[2] != "0" or cells[3] not in ("-", "0"):
                failed.append(number)
            if cells[7] != "-":
                local.append("%d: %s" % (number, cells[7]))
            times.append((number, cells[8]))
    if args.times:
        with open(args.times, "w") as f:
            f.write("query\tms\n")
            for line in times:
                f.write("%d\t%s\n" % line)
    print("\nran on this node: %d" % len(local))
    for line in local:
        print("  " + line)
    print("failed: %d%s" % (len(failed), (" (" + ", ".join(str(n) for n in failed) + ")") if failed else ""))
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
