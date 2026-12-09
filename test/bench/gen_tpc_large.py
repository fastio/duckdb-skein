#!/usr/bin/env python3
"""The TPC-H or TPC-DS tables at a scale factor that does not fit memory, in the layout of
test/cascades/tools/gen_tpc_parquet.py (which generates in memory, for the small scales of the tests): the tables are
generated into a database file next to the output, written out and the file removed.

    gen_tpc_large.py <out dir> <tpch|tpcds> <scale factor> [files per table, default 6]

Writes <out>/<benchmark>/<table>_<n>.parquet, views.sql and queries/<nn>.sql. A table of fewer than 100000 rows is
one row group in each of two files; the rows of the others go to the files in turn. Needs the duckdb package with
its tpch and tpcds extensions.
"""
import os
import sys

import duckdb


def main():
    if len(sys.argv) < 4:
        sys.exit(__doc__)
    out, benchmark, scale = sys.argv[1], sys.argv[2], sys.argv[3]
    files_per_table = int(sys.argv[4]) if len(sys.argv) > 4 else 6
    call, queries = {"tpch": ("dbgen", "tpch_queries"), "tpcds": ("dsdgen", "tpcds_queries")}[benchmark]
    root = os.path.join(out, benchmark)
    os.makedirs(os.path.join(root, "queries"), exist_ok=True)
    database = os.path.join(out, benchmark + "_gen.duckdb")
    for leftover in (database, database + ".wal"):
        if os.path.exists(leftover):
            os.remove(leftover)
    con = duckdb.connect(database)
    con.execute("SET threads = %d" % int(os.environ.get("GEN_THREADS", "4")))
    con.execute("SET memory_limit = '%s'" % os.environ.get("GEN_MEMORY", "6GB"))
    con.execute("SET preserve_insertion_order = false")
    con.execute("INSTALL %s; LOAD %s" % (benchmark, benchmark))
    con.execute("CALL %s(sf = %s)" % (call, scale))
    views = []
    for (table,) in con.execute("SELECT table_name FROM duckdb_tables() ORDER BY 1").fetchall():
        rows = con.execute("SELECT count(*) FROM %s" % table).fetchone()[0]
        parts = files_per_table if rows >= 100000 else 2
        files = []
        for part in range(parts):
            path = os.path.join(root, "%s_%d.parquet" % (table, part + 1))
            con.execute(
                "COPY (SELECT * FROM %s WHERE rowid %% %d = %d) TO '%s' (FORMAT parquet, COMPRESSION zstd)"
                % (table, parts, part, path)
            )
            files.append("'%s'" % path)
        views.append("CREATE OR REPLACE VIEW %s AS SELECT * FROM read_parquet([%s]);" % (table, ", ".join(files)))
        print("%s: %d rows, %d files" % (table, rows, parts), flush=True)
    with open(os.path.join(root, "views.sql"), "w") as f:
        f.write("\n".join(views) + "\n")
    for number, query in con.execute("SELECT query_nr, query FROM %s() ORDER BY 1" % queries).fetchall():
        with open(os.path.join(root, "queries", "%02d.sql" % number), "w") as f:
            f.write(query.strip().rstrip(";") + ";\n")
    con.close()
    os.remove(database)


if __name__ == "__main__":
    main()
