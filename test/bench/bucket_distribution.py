#!/usr/bin/env python3
"""Times joins and aggregations by the bucket column of two Iceberg tables in the same buckets, with and without
skein_iceberg_bucket_distribution: the same files, read by whole buckets and joined where they are read, or read in
any split and shuffled by the key.

    bucket_distribution.py <duckdb> <warehouse> --out FILE [--nodes 3] [--threads 4] [--reps 3] [--tag TEXT]

<duckdb> is a build with skein and iceberg linked in (Makefile.static). <warehouse> has the tables of
test/harness/lake/gen_tpc_buckets.py under db/ (lineitem and orders; orders8, orders_plain and lineitem_day for the
queries that name them: --only selects queries). A line per query and setting is appended to FILE: tag, query,
setting, median / min / max milliseconds of the timed runs (from the start of the statement to the start of the
next), the stages and the hash exchanges of its plan, and the md5 of its rows, which the two settings must agree on
(exits 1 when they do not).
"""
import argparse
import os
import socket
import statistics
import subprocess
import sys
import time

QUERIES = {
    # every order with its lines: the join of the two tables in full
    "join_all": """SELECT count(*), sum(l_extendedprice), sum(o_totalprice)
        FROM lineitem JOIN orders ON l_orderkey = o_orderkey""",
    # TPC-H Q3 without customer
    "join_group_key": """SELECT l_orderkey, sum(l_extendedprice * (1 - l_discount)) AS revenue, o_orderdate
        FROM orders JOIN lineitem ON l_orderkey = o_orderkey
        WHERE o_orderdate < DATE '1995-03-15' AND l_shipdate > DATE '1995-03-15'
        GROUP BY l_orderkey, o_orderdate ORDER BY revenue DESC, o_orderdate, l_orderkey LIMIT 10""",
    # TPC-H Q4
    "semi_join": """SELECT o_orderpriority, count(*) FROM orders
        WHERE o_orderdate >= DATE '1993-07-01' AND o_orderdate < DATE '1993-10-01'
          AND EXISTS (SELECT * FROM lineitem WHERE l_orderkey = o_orderkey AND l_commitdate < l_receiptdate)
        GROUP BY o_orderpriority ORDER BY o_orderpriority""",
    # TPC-H Q12
    "join_group_other": """SELECT l_shipmode, count(*) FILTER (o_orderpriority IN ('1-URGENT', '2-HIGH')),
          count(*) FILTER (o_orderpriority NOT IN ('1-URGENT', '2-HIGH'))
        FROM orders JOIN lineitem ON o_orderkey = l_orderkey
        WHERE l_shipmode IN ('MAIL', 'SHIP') AND l_commitdate < l_receiptdate AND l_shipdate < l_commitdate
          AND l_receiptdate >= DATE '1994-01-01' AND l_receiptdate < DATE '1995-01-01'
        GROUP BY l_shipmode ORDER BY l_shipmode""",
    # the inner aggregation of TPC-H Q18: as many groups as orders
    "group_key": """SELECT count(*), sum(q) FROM (SELECT l_orderkey, sum(l_quantity) AS q FROM lineitem
        GROUP BY l_orderkey HAVING sum(l_quantity) > 300)""",
    # TPC-H Q18 without customer
    "group_then_join": """SELECT o_orderkey, o_orderdate, o_totalprice, sum(l_quantity)
        FROM orders JOIN lineitem ON o_orderkey = l_orderkey
        WHERE o_orderkey IN (SELECT l_orderkey FROM lineitem GROUP BY l_orderkey HAVING sum(l_quantity) > 300)
        GROUP BY o_orderkey, o_orderdate, o_totalprice ORDER BY o_totalprice DESC, o_orderdate, o_orderkey LIMIT 100""",
    # --- orders8: orders in half as many buckets as lineitem
    "join_all_8x16": """SELECT count(*), sum(l_extendedprice), sum(o_totalprice)
        FROM lineitem JOIN orders8 ON l_orderkey = o_orderkey""",
    "join_group_key_8x16": """SELECT l_orderkey, sum(l_extendedprice * (1 - l_discount)) AS revenue, o_orderdate
        FROM orders8 JOIN lineitem ON l_orderkey = o_orderkey
        WHERE o_orderdate < DATE '1995-03-15' AND l_shipdate > DATE '1995-03-15'
        GROUP BY l_orderkey, o_orderdate ORDER BY revenue DESC, o_orderdate, l_orderkey LIMIT 10""",
    "semi_join_8x16": """SELECT o_orderpriority, count(*) FROM orders8
        WHERE o_orderdate >= DATE '1993-07-01' AND o_orderdate < DATE '1993-10-01'
          AND EXISTS (SELECT * FROM lineitem WHERE l_orderkey = o_orderkey AND l_commitdate < l_receiptdate)
        GROUP BY o_orderpriority ORDER BY o_orderpriority""",
    # --- orders_plain: orders in no buckets, sent to the buckets of lineitem by an exchange
    "join_all_plain": """SELECT count(*), sum(l_extendedprice), sum(o_totalprice)
        FROM lineitem JOIN orders_plain ON l_orderkey = o_orderkey""",
    "join_group_key_plain": """SELECT l_orderkey, sum(l_extendedprice * (1 - l_discount)) AS revenue, o_orderdate
        FROM orders_plain JOIN lineitem ON l_orderkey = o_orderkey
        WHERE o_orderdate < DATE '1995-03-15' AND l_shipdate > DATE '1995-03-15'
        GROUP BY l_orderkey, o_orderdate ORDER BY revenue DESC, o_orderdate, l_orderkey LIMIT 10""",
    "semi_join_plain": """SELECT o_orderpriority, count(*) FROM orders_plain
        WHERE o_orderdate >= DATE '1993-07-01' AND o_orderdate < DATE '1993-10-01'
          AND EXISTS (SELECT * FROM lineitem WHERE l_orderkey = o_orderkey AND l_commitdate < l_receiptdate)
        GROUP BY o_orderpriority ORDER BY o_orderpriority""",
    "join_group_other_plain": """SELECT l_shipmode, count(*) FILTER (o_orderpriority IN ('1-URGENT', '2-HIGH')),
          count(*) FILTER (o_orderpriority NOT IN ('1-URGENT', '2-HIGH'))
        FROM orders_plain JOIN lineitem ON o_orderkey = l_orderkey
        WHERE l_shipmode IN ('MAIL', 'SHIP') AND l_commitdate < l_receiptdate AND l_shipdate < l_commitdate
          AND l_receiptdate >= DATE '1994-01-01' AND l_receiptdate < DATE '1995-01-01'
        GROUP BY l_shipmode ORDER BY l_shipmode""",
    # --- lineitem_day: a partition per l_shipdate
    # as many groups as partitions
    "day_group": """SELECT l_shipdate, count(*), sum(l_extendedprice) FROM lineitem_day
        GROUP BY l_shipdate ORDER BY l_shipdate""",
    # nearly as many groups as rows
    "day_part_group": """SELECT count(*), sum(q) FROM (SELECT l_shipdate, l_partkey, sum(l_quantity) AS q
        FROM lineitem_day GROUP BY l_shipdate, l_partkey)""",
    "day_order_group": """SELECT count(*), sum(q) FROM (SELECT l_shipdate, l_orderkey, sum(l_quantity) AS q
        FROM lineitem_day GROUP BY l_shipdate, l_orderkey HAVING count(*) > 1)""",
    "day_distinct": """SELECT l_shipdate, count(DISTINCT l_partkey) FROM lineitem_day
        GROUP BY l_shipdate ORDER BY l_shipdate""",
    # a year of the partitions, a month, a week
    "day_part_group_year": """SELECT count(*), sum(q) FROM (SELECT l_shipdate, l_partkey, sum(l_quantity) AS q
        FROM lineitem_day WHERE l_shipdate >= DATE '1995-01-01' AND l_shipdate < DATE '1996-01-01'
        GROUP BY l_shipdate, l_partkey)""",
    "day_part_group_month": """SELECT count(*), sum(q) FROM (SELECT l_shipdate, l_partkey, sum(l_quantity) AS q
        FROM lineitem_day WHERE l_shipdate >= DATE '1995-03-01' AND l_shipdate < DATE '1995-04-01'
        GROUP BY l_shipdate, l_partkey)""",
    "day_part_group_week": """SELECT count(*), sum(q) FROM (SELECT l_shipdate, l_partkey, sum(l_quantity) AS q
        FROM lineitem_day WHERE l_shipdate >= DATE '1995-03-13' AND l_shipdate < DATE '1995-03-20'
        GROUP BY l_shipdate, l_partkey)""",
    # --- lineitem_flag: three partitions of l_returnflag, fewer than a node needs to have its share
    "flag_order_group": """SELECT count(*), sum(q) FROM (SELECT l_returnflag, l_orderkey, sum(l_quantity) AS q
        FROM lineitem_flag GROUP BY l_returnflag, l_orderkey HAVING count(*) > 1)""",
    "flag_order_group_one": """SELECT count(*), sum(q) FROM (SELECT l_returnflag, l_orderkey, sum(l_quantity) AS q
        FROM lineitem_flag WHERE l_returnflag = 'N' GROUP BY l_returnflag, l_orderkey HAVING count(*) > 1)""",
}
TABLES = ("lineitem", "orders", "orders8", "orders_plain", "lineitem_day", "lineitem_flag")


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
            [args.duckdb, "-no-agent", "-cmd", "SET GLOBAL threads = %d" % args.threads, "-cmd",
             "SET GLOBAL skein_port = %d" % port],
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


def run(args, nodes, name, query, setting):
    sql = ".mode tabs\n.headers off\nSET threads = %d;\nSET GLOBAL skein_port = 0;\n" % args.threads
    sql += "SET skein_cluster_nodes = %s;\n" % quote(",".join("127.0.0.1:%d" % port for port, _ in nodes))
    sql += "SET skein_iceberg_bucket_distribution = %s;\n" % setting
    for extra in args.set or []:
        sql += extra.rstrip(";") + ";\n"
    for table in TABLES:
        if os.path.isdir(os.path.join(args.warehouse, "db", table)):
            sql += "CREATE VIEW %s AS FROM iceberg_cluster(%s);\n" % (table, quote(args.warehouse + "/db/" + table))
    mark = "SELECT 'mark', epoch_us(now());\n"
    sql += "SELECT 'rows', md5(string_agg(r::VARCHAR, '|' ORDER BY r::VARCHAR)) FROM (%s) r;\n" % query
    for _ in range(args.reps + 1):
        sql += mark + ".output /dev/null\n" + query + ";\n.output\n"
    sql += mark
    # (of the query as it was timed, not of the one that hashes its rows)
    sql += ("SELECT 'plan', count(*) FILTER (kind = 'cascades-stage'), count(*) FILTER (kind = 'cascades-exchange' "
            "AND detail LIKE '%HASH%') FROM skein_last_cuts();\n")
    sql += "SELECT 'cuts', kind, detail FROM skein_last_cuts();\n"
    done = subprocess.run([args.duckdb, "-no-agent"], input=sql, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          text=True, timeout=args.timeout)
    marks, rows, plan, cuts = [], "-", ["-", "-"], []
    for line in done.stdout.splitlines():
        cells = line.split("\t")
        if cells[0] == "mark":
            marks.append(int(cells[1]))
        elif cells[0] == "rows":
            rows = cells[1]
        elif cells[0] == "plan":
            plan = cells[1:3]
        elif cells[0] == "cuts":
            cuts.append(" ".join(cells[1:]))
    if len(marks) != args.reps + 2 or rows == "-":
        sys.exit("%s (%s): %s" % (name, setting, done.stdout[-1500:]))
    times = [(marks[i + 1] - marks[i]) / 1000.0 for i in range(1, args.reps + 1)]
    if args.verbose:
        print("\n".join("    " + cut for cut in cuts), flush=True)
    return times, plan, rows


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("duckdb")
    parser.add_argument("warehouse")
    parser.add_argument("--out", required=True)
    parser.add_argument("--nodes", type=int, default=3)
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--reps", type=int, default=3)
    parser.add_argument("--timeout", type=int, default=900)
    parser.add_argument("--only")
    parser.add_argument("--set", action="append")
    parser.add_argument("--tag", default="-")
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args()
    nodes = start_nodes(args)
    differ = False
    try:
        with open(args.out, "a") as out:
            for name, query in QUERIES.items():
                if args.only and name not in args.only.split(","):
                    continue
                results = {}
                for setting in ("false", "true"):
                    times, plan, rows = run(args, nodes, name, " ".join(query.split()), setting)
                    results[setting] = rows
                    line = [args.tag, name, setting, "%.0f" % statistics.median(times), "%.0f" % min(times),
                            "%.0f" % max(times)] + plan + [rows]
                    out.write("\t".join(line) + "\n")
                    out.flush()
                    print("\t".join(line), flush=True)
                differ = differ or results["false"] != results["true"]
    finally:
        for _, process in nodes:
            process.kill()
            process.wait()
    sys.exit(1 if differ else 0)


if __name__ == "__main__":
    main()
