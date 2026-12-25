#!/usr/bin/env python3
"""Times the build of a hash join by the width of its rows, and its probe, in DuckDB alone: what
hash_table_build_factor and hash_table_build_cost_per_byte of CostConfig stand for.

    hash_build_width.py <duckdb> [--rows N] [--threads N] [--reps N]

A build of N rows (default 20 million) and of half of them, of a BIGINT key and 0 to 24 BIGINT columns more, and
one with a short VARCHAR, each probed by 1000 rows; then N and 2N rows that probe a table of 100 thousand and of
5 million keys. The optimizers that would swap the sides or filter one by the other are switched off. A line per
join: what it is, the bytes of a build row, the rows, the seconds of the join (the least of --reps runs after one
that is not timed) and those of reading the same rows without it.
"""
import argparse
import re
import subprocess

SETTINGS = (
    "SET threads={threads}; SET preserve_insertion_order=false; "
    "SET disabled_optimizers='join_order,build_side_probe_side,statistics_propagation,join_filter_pushdown';\n"
)


def timed(args, setup, query):
    sql = SETTINGS.format(threads=args.threads) + setup + "\n.timer on\n" + (query + ";\n") * (args.reps + 1)
    out = subprocess.run([args.duckdb, "-no-agent"], input=sql, capture_output=True, text=True).stdout
    times = [float(x) for x in re.findall(r"real ([0-9.]+)", out)]
    return min(times[-args.reps:])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("duckdb")
    parser.add_argument("--rows", type=int, default=20_000_000)
    parser.add_argument("--threads", type=int, default=2)
    parser.add_argument("--reps", type=int, default=3)
    args = parser.parse_args()
    n = args.rows

    probe = f"CREATE TABLE p AS SELECT (i*{n // 1000})::BIGINT AS k FROM range(1000) t(i);"
    for columns in (0, 2, 6, 12, 24):
        more = "".join(f", (i*{c + 3})::BIGINT AS p{c}" for c in range(columns))
        setup = (
            f"CREATE TABLE b AS SELECT (i*7919)%{n} AS k{more} FROM range({n}) t(i); "
            f"CREATE TABLE b2 AS FROM b LIMIT {n // 2};" + probe
        )
        aggregates = ", ".join(["count(*)"] + [f"max(b.p{c})" for c in range(columns)])
        for rows, table in ((n // 2, "b2"), (n, "b")):
            join = timed(args, setup, f"SELECT {aggregates} FROM p JOIN {table} b ON p.k=b.k")
            read = timed(args, setup, f"SELECT {aggregates} FROM {table} b")
            print("build", 8 + 8 * columns, rows, join, read, sep="\t", flush=True)

    setup = (
        f"CREATE TABLE b AS SELECT (i*7919)%{n} AS k, CASE i%5 WHEN 0 THEN '1-URGENT' WHEN 1 THEN '2-HIGH' "
        f"WHEN 2 THEN '3-MEDIUM' WHEN 3 THEN '4-NOT SPECIFIED' ELSE '5-LOW' END AS s FROM range({n}) t(i);" + probe
    )
    join = timed(args, setup, "SELECT count(*), max(b.s) FROM p JOIN b ON p.k=b.k")
    read = timed(args, setup, "SELECT count(*), max(s) FROM b")
    print("build-varchar", 24, n, join, read, sep="\t", flush=True)

    for keys in (100_000, 5_000_000):
        setup = (
            f"CREATE TABLE b AS SELECT i AS k FROM range({keys}) t(i); "
            f"CREATE TABLE p AS SELECT (i*7919)%{keys} AS k FROM range({2 * n}) t(i); "
            f"CREATE TABLE p2 AS FROM p LIMIT {n};"
        )
        for rows, table in ((n, "p2"), (2 * n, "p")):
            join = timed(args, setup, f"SELECT count(*) FROM {table} p JOIN b ON p.k=b.k")
            read = timed(args, setup, f"SELECT count(*) FROM {table} p")
            print(f"probe-{keys}", 8, rows, join, read, sep="\t", flush=True)


if __name__ == "__main__":
    main()
