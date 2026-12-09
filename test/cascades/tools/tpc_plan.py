#!/usr/bin/env python3
"""Plans every query of a benchmark with the Cascades optimizer and reports what
came of it, a line per search: tasks, groups, times, the error if there is no plan, the leaves only the initiator
can run that the chosen plan has an exchange above, and whether the memo that skein_cascades_ingest writes, searched
by skein_cascades_replay, is the search the statement had.

    tpc_plan.py <duckdb> <skein extension> <data dir of gen_tpc_parquet.py> <tpch|tpcds> [options]
      --nodes N        nodes to plan for (default 4)
      --hints FILE     statistics hints (skein_cascades_stat_hints)
      --plans DIR      keep <query>.<search>.plan.txt and .result.json there
      --slow MS        list the searches that took longer (default 200)
      --only N[,N...]  only these queries

Exits 1 when a search has an error, a round trip differs or a statement fails.
"""
import argparse
import csv
import json
import os
import subprocess
import sys
import tempfile

csv.field_size_limit(1 << 30)


def quote(text):
    return "'" + text.replace("'", "''") + "'"


def run(args, sql):
    done = subprocess.run([args.duckdb, "-unsigned", "-no-agent", "-bail"], input=sql, capture_output=True, text=True)
    return done.returncode, (done.stdout + done.stderr).strip()


def read_rows(path):
    if not os.path.exists(path):
        return []
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def session(args):
    sql = "LOAD %s;\n" % quote(args.extension)
    sql += open(os.path.join(args.data, args.benchmark, "views.sql")).read()
    sql += "SET skein_local_workers = 3;\nSET skein_cascades_node_count = %d;\n" % args.nodes
    if args.hints:
        sql += "SET skein_cascades_stat_hints = %s;\n" % quote(open(args.hints).read())
    return sql


def without_trace(text):
    value = json.loads(text)
    value.pop("task_trace", None)
    return value


def plan_query(args, number, query, tmp):
    last = os.path.join(tmp, "last.csv")
    cases = os.path.join(tmp, "cases.csv")
    for path in (last, cases):
        if os.path.exists(path):
            os.remove(path)
    sql = session(args)
    sql += "EXPLAIN " + query + "\n"
    sql += "COPY (SELECT * FROM skein_cascades_last()) TO %s (FORMAT csv, HEADER);\n" % quote(last)
    sql += "COPY (SELECT * FROM skein_cascades_ingest(%s)) TO %s (FORMAT csv, HEADER);\n" % (
        quote(query.strip().rstrip(";")),
        quote(cases),
    )
    code, output = run(args, sql)
    if code != 0:
        return None, output
    searches = read_rows(last)
    ingested = read_rows(cases)
    # The memos that ingestion wrote, searched as cases
    sql = "LOAD %s;\n" % quote(args.extension)
    replayed = []
    for index, row in enumerate(ingested):
        out = os.path.join(tmp, "replay%d.csv" % index)
        replayed.append(out)
        sql += "COPY (SELECT result FROM skein_cascades_replay(%s, stats = 'derive')) TO %s (FORMAT csv, HEADER);\n" % (
            quote(row["case_file"]),
            quote(out),
        )
    code, output = run(args, sql)
    if code != 0:
        return None, "replay: " + output
    for index, search in enumerate(searches):
        search["round_trip"] = "missing"
        if index < len(ingested) and ingested[index]["name"] == search["name"]:
            rows = read_rows(replayed[index])
            if rows and search["result"]:
                same = without_trace(rows[0]["result"]) == without_trace(search["result"])
                search["round_trip"] = "same" if same else "different"
        if args.plans:
            base = os.path.join(args.plans, "%02d.%s" % (number, search["name"].replace(" ", "_")))
            with open(base + ".plan.txt", "w") as f:
                f.write(search["plan"])
            with open(base + ".result.json", "w") as f:
                f.write(search["result"])
            if index < len(ingested):
                with open(base + ".case.json", "w") as f:
                    f.write(ingested[index]["case_file"])
    if len(ingested) != len(searches):
        return searches, "ingest wrote %d plans, the statement had %d" % (len(ingested), len(searches))
    return searches, ""


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("duckdb")
    parser.add_argument("extension")
    parser.add_argument("data")
    parser.add_argument("benchmark")
    parser.add_argument("--nodes", type=int, default=4)
    parser.add_argument("--hints")
    parser.add_argument("--plans")
    parser.add_argument("--slow", type=float, default=200)
    parser.add_argument("--only")
    args = parser.parse_args()
    if args.plans:
        os.makedirs(args.plans, exist_ok=True)
    directory = os.path.join(args.data, args.benchmark, "queries")
    only = set(int(n) for n in args.only.split(",")) if args.only else None
    failed = 0
    slow = []
    violations = []
    print("query\tsearch\ttasks\tgroups\tingest_ms\tsearch_ms\tround_trip\terror")
    with tempfile.TemporaryDirectory() as tmp:
        for name in sorted(os.listdir(directory)):
            number = int(name.split(".")[0])
            if only and number not in only:
                continue
            searches, problem = plan_query(args, number, open(os.path.join(directory, name)).read(), tmp)
            if searches is None:
                failed += 1
                print("%d\t-\t-\t-\t-\t-\t-\t%s" % (number, problem.replace("\n", " ")[:400]))
                continue
            if problem:
                failed += 1
                print("%d\t-\t-\t-\t-\t-\t-\t%s" % (number, problem))
            total = 0.0
            for search in searches:
                ingest_ms = int(search["ingest_micros"]) / 1000.0
                search_ms = int(search["micros"]) / 1000.0
                total += search_ms
                if search["error"] or search["round_trip"] != "same":
                    failed += 1
                if search["initiator_violations"] not in ("", "[]"):
                    violations.append("%d %s: %s" % (number, search["name"], search["initiator_violations"]))
                print(
                    "%d\t%s\t%s\t%s\t%.2f\t%.2f\t%s\t%s"
                    % (
                        number,
                        search["name"],
                        search["tasks"],
                        search["groups"],
                        ingest_ms,
                        search_ms,
                        search["round_trip"],
                        search["error"].replace("\n", " "),
                    )
                )
            if searches:
                total += int(searches[0]["ingest_micros"]) / 1000.0
            if total > args.slow:
                slow.append("%d: %.1f ms" % (number, total))
            sys.stdout.flush()
    print("\nplanned in more than %g ms: %s" % (args.slow, ", ".join(slow) if slow else "none"))
    print("exchange above a leaf only the initiator runs: %d" % len(violations))
    for line in violations:
        print("  " + line)
    print("failed: %d" % failed)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
