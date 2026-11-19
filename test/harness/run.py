#!/usr/bin/env python3
"""Runs comparison cases on two targets and checks that the results agree.

    run.py [--expected local] [--actual local_threads1] [--warehouse DIR] cases/*.cases

Targets (see TARGETS below):
  local           single-node DuckDB (release build + iceberg extension), iceberg_scan(), default threads
  local_threads1  the same with threads = 1; checks that a case is not sensitive to parallelism by itself
  skein_single    the skein build, iceberg_cluster() read locally (no workers)
  skein_workers3  the skein build, iceberg_cluster() distributed over 3 in-process workers (no network)
  cluster         the skein build as initiator of the worker nodes listed in SKEIN_NODES

Case file format:

  -- case: <name>
  -- mode: multiset | ordered | order_dependent keys=0,1 exact=2
  SELECT ... FROM {t:pos_part} ...;

{t:<table>} is replaced by the target's scan of that table of the lake fixture (<warehouse>/db/<table>; by default the
warehouse is test/lake/warehouse of the storage, see test/storage.sh).
A case ends at the next "-- case:" line or the end of the file. Lines starting with "#" are comments.
"""
import argparse
import os
import re
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from compare import Mode, compare  # noqa: E402

# test/storage.sh: $EXTERNAL_STORAGE_BASE/skein, or .storage/skein in the repository
STORAGE = os.path.join(os.environ.get("EXTERNAL_STORAGE_BASE") or os.path.join(HERE, "..", "..", ".storage"), "skein")
DEFAULT_WAREHOUSE = os.path.join(STORAGE, "test", "lake", "warehouse")


class LocalTarget:
    """Single-node reference: DuckDB release with the iceberg extension."""

    def __init__(self, warehouse, threads=None):
        import duckdb

        self.warehouse = warehouse
        self.con = duckdb.connect()
        for ext in ("iceberg", "avro"):
            self.con.execute(f"INSTALL {ext}")
            self.con.execute(f"LOAD {ext}")
        if threads:
            self.con.execute(f"SET threads = {int(threads)}")
        self.name = "local" + (f"_threads{threads}" if threads else "")

    def scan(self, table):
        return f"iceberg_scan('{os.path.join(self.warehouse, 'db', table)}')"

    def run(self, sql):
        return [tuple(r) for r in self.con.execute(sql).fetchall()]


class SkeinTarget:
    """The skein build (build/release/duckdb of the storage), one process per query. With workers > 0 a scan is distributed over
    that many in-process workers: planner cut, serialized sub-plan, dynamic split pulling and gather, no network."""

    def __init__(self, warehouse, workers=0, threads=None):
        self.warehouse = warehouse
        self.binary = os.environ.get("SKEIN_DUCKDB", os.path.join(STORAGE, "build", "release", "duckdb"))
        if not os.path.exists(self.binary):
            raise SystemExit(f"no skein build at {self.binary}; run `make release` in skein/")
        self.setup = f"SET skein_local_workers = {int(workers)};"
        if threads:
            self.setup += f" SET threads = {int(threads)};"
        self.name = f"skein_workers{workers}" + (f"_threads{threads}" if threads else "")

    def scan(self, table):
        return f"iceberg_cluster('{os.path.join(self.warehouse, 'db', table)}')"

    def run(self, sql):
        import json
        import subprocess

        # DESCRIBE first: the shell prints 128-bit integers as JSON strings, the column types tell which ones.
        p = subprocess.run(
            [self.binary, "-no-agent", "-json", "-c", self.setup, "-c", f"DESCRIBE {sql}", "-c", sql],
            capture_output=True,
            text=True,
            timeout=300,
        )
        if p.returncode != 0 or p.stderr.strip():
            raise RuntimeError((p.stderr or p.stdout).strip())
        decoder, out, docs = json.JSONDecoder(parse_constant=float), p.stdout.strip(), []
        while out:
            doc, end = decoder.raw_decode(out)
            docs.append(doc)
            out = out[end:].lstrip()
        wide = [c["column_type"] in ("HUGEINT", "UHUGEINT") for c in docs[0]]
        rows = docs[1] if len(docs) > 1 else []
        return [tuple(int(v) if w and v is not None else _plain(v) for v, w in zip(row.values(), wide)) for row in rows]


def _plain(value):
    """The shell prints nested values as text; the reference engine returns them as Python objects."""
    if isinstance(value, str) and value[:1] in "[{":
        import json

        try:
            return json.loads(value)
        except ValueError:
            return value
    return value


class ClusterTarget(SkeinTarget):
    """The skein build as initiator, with the worker nodes of SKEIN_NODES (host:port,...) and no in-process worker.
    Start the nodes with test/cluster/cluster.sh."""

    def __init__(self, warehouse):
        nodes = os.environ.get("SKEIN_NODES")
        if not nodes:
            raise SystemExit("the cluster target needs SKEIN_NODES=host:port,...; see test/cluster/cluster.sh")
        super().__init__(warehouse)
        # (every node of a cluster listens, this one too)
        self.setup = f"SET GLOBAL skein_port = 0; SET skein_cluster_nodes = '{nodes}';"
        self.name = f"cluster({nodes})"


TARGETS = {
    "local": lambda wh: LocalTarget(wh),
    "local_threads1": lambda wh: LocalTarget(wh, threads=1),
    "skein_single": lambda wh: SkeinTarget(wh),
    "skein_workers3": lambda wh: SkeinTarget(wh, workers=3),
    "skein_workers3_threads1": lambda wh: SkeinTarget(wh, workers=3, threads=1),
    "cluster": lambda wh: ClusterTarget(wh),
}


def parse_cases(path):
    cases, cur = [], None
    for lineno, line in enumerate(open(path), 1):
        s = line.rstrip("\n")
        if s.startswith("#") or (not s.strip() and cur is None):
            continue
        m = re.match(r"--\s*case:\s*(.+)", s)
        if m:
            cur = {"name": m.group(1).strip(), "mode": Mode(), "sql": [], "line": lineno, "file": path}
            cases.append(cur)
            continue
        if cur is None:
            raise SystemExit(f"{path}:{lineno}: text before the first '-- case:'")
        m = re.match(r"--\s*mode:\s*(.+)", s)
        if m:
            cur["mode"] = Mode.parse(m.group(1))
            continue
        cur["sql"].append(s)
    for c in cases:
        c["sql"] = "\n".join(c["sql"]).strip().rstrip(";")
        if not c["sql"]:
            raise SystemExit(f"{c['file']}:{c['line']}: case {c['name']!r} has no SQL")
    return cases


def render(sql, target):
    return re.sub(r"\{t:([A-Za-z0-9_]+)\}", lambda m: target.scan(m.group(1)), sql)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--expected", default="local", choices=TARGETS)
    ap.add_argument("--actual", default="local_threads1", choices=TARGETS)
    ap.add_argument("--warehouse", default=DEFAULT_WAREHOUSE)
    ap.add_argument("files", nargs="+")
    args = ap.parse_args()

    if not os.path.isdir(os.path.join(args.warehouse, "db")):
        raise SystemExit(f"no lake fixture at {args.warehouse}; generate it with lake/gen_lake.sh")
    expected, actual = TARGETS[args.expected](args.warehouse), TARGETS[args.actual](args.warehouse)
    failures = total = 0
    for path in args.files:
        for case in parse_cases(path):
            total += 1
            t0 = time.time()
            try:
                e = expected.run(render(case["sql"], expected))
                a = actual.run(render(case["sql"], actual))
                outcome = compare(e, a, case["mode"])
                ok, detail = outcome.ok, outcome.detail
            except Exception as ex:  # a failing query is a failed case, not a crash of the runner
                ok, detail = False, f"error: {ex}"
            failures += not ok
            print(
                f"[{'PASS' if ok else 'FAIL'}] {os.path.basename(path)}:{case['line']} {case['name']} "
                f"({time.time() - t0:.2f}s) -- {detail}"
            )
    print(f"\n{expected.name} vs {actual.name}: {total} cases, {failures} failed")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
