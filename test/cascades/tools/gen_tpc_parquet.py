#!/usr/bin/env python3
"""The TPC-H and TPC-DS tables as Parquet files, two per table, and the queries, for tools/tpc_plan.py and
tools/tpc_run.py.

    gen_tpc_parquet.py <out dir> [scale factor, default 0.01]

Needs the duckdb package with its tpch and tpcds extensions (pip install duckdb). Writes
<out>/<tpch|tpcds>/<table>_<1|2>.parquet, <out>/<benchmark>/views.sql (a view per table over its files) and
<out>/<benchmark>/queries/<nn>.sql.
"""
import os
import sys

import duckdb


def generate(out, benchmark, call, queries, scale):
    root = os.path.join(out, benchmark)
    os.makedirs(os.path.join(root, "queries"), exist_ok=True)
    con = duckdb.connect()
    con.execute("INSTALL %s; LOAD %s" % (benchmark, benchmark))
    con.execute("CALL %s(sf = %s)" % (call, scale))
    views = []
    for (table,) in con.execute("SELECT table_name FROM duckdb_tables() ORDER BY 1").fetchall():
        files = []
        for part in (1, 2):
            path = os.path.join(root, "%s_%d.parquet" % (table, part))
            # (the rows alternate, so that both files have rows of a table of any size)
            con.execute(
                "COPY (SELECT * EXCLUDE (n) FROM (SELECT *, row_number() OVER () AS n FROM %s) WHERE n %% 2 = %d) "
                "TO '%s' (FORMAT parquet)" % (table, part - 1, path)
            )
            files.append("'%s'" % path)
        views.append("CREATE OR REPLACE VIEW %s AS SELECT * FROM read_parquet([%s]);" % (table, ", ".join(files)))
    with open(os.path.join(root, "views.sql"), "w") as f:
        f.write("\n".join(views) + "\n")
    for number, query in con.execute("SELECT query_nr, query FROM %s() ORDER BY 1" % queries).fetchall():
        with open(os.path.join(root, "queries", "%02d.sql" % number), "w") as f:
            f.write(query.strip().rstrip(";") + ";\n")


def main():
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    scale = sys.argv[2] if len(sys.argv) > 2 else "0.01"
    generate(sys.argv[1], "tpch", "dbgen", "tpch_queries", scale)
    generate(sys.argv[1], "tpcds", "dsdgen", "tpcds_queries", scale)


if __name__ == "__main__":
    main()
