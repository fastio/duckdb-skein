"""Commits written by hand on tables of the lake fixture, for what Spark cannot produce: equality deletes
(global and partition scoped, on one and on two columns, with NULL keys), deletes and data sharing a sequence
number, and rows re-inserted after a delete.

    handcraft.py <warehouse> [eq_unpart] [eq_part]

The base tables come from gen_tables.py. Manifests are written with fastavro; their Avro schema and header are
copied from a manifest Spark wrote for the same table, so the files look like what the Java writer produces.
Running it again starts over from the version Spark left behind.
"""

import copy
import json
import os
import random
import shutil
import struct
import sys
import time
import uuid

import fastavro
import pyarrow as pa
import pyarrow.parquet as pq

WAREHOUSE = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(os.path.abspath(__file__)), "warehouse")


def tbl(name):
    return os.path.join(WAREHOUSE, "db", name)


def strip(p):
    return p[len("file:") :] if p.startswith("file:") else p


random.seed(42)


def ser(v):
    """Iceberg single-value binary serialization for the few types used here."""
    if isinstance(v, bool):
        return bytes([1 if v else 0])
    if isinstance(v, int):
        return struct.pack("<q", v)
    if isinstance(v, float):
        return struct.pack("<d", v)
    if isinstance(v, str):
        return v.encode()
    raise TypeError(type(v))


class Table:
    def __init__(self, name):
        self.name = name
        self.path = tbl(name)
        self.mdir = os.path.join(self.path, "metadata")
        self.reset_to_base()
        self.reload()

    # --- re-runnable: remember the version Spark left behind and drop everything after it
    def reset_to_base(self):
        hint = os.path.join(self.mdir, "version-hint.text")
        base_file = os.path.join(self.mdir, "base-version.txt")
        if not os.path.exists(base_file):
            shutil.copy(hint, base_file)
        base = int(open(base_file).read().strip())
        cur = int(open(hint).read().strip())
        for v in range(base + 1, cur + 1):
            p = os.path.join(self.mdir, f"v{v}.metadata.json")
            if os.path.exists(p):
                os.remove(p)
        with open(hint, "w") as f:
            f.write(str(base))
        hc = os.path.join(self.path, "data", "handcraft")
        shutil.rmtree(hc, ignore_errors=True)
        for f in os.listdir(self.mdir):
            if f.startswith("hc-"):
                os.remove(os.path.join(self.mdir, f))

    def reload(self):
        self.version = int(open(os.path.join(self.mdir, "version-hint.text")).read().strip())
        with open(os.path.join(self.mdir, f"v{self.version}.metadata.json")) as f:
            self.md = json.load(f)

    def uri(self, p):
        return "file:" + p

    def current_snapshot(self):
        sid = self.md.get("current-snapshot-id")
        return next(s for s in self.md["snapshots"] if s["snapshot-id"] == sid)

    def manifest_list(self):
        with open(strip(self.current_snapshot()["manifest-list"]), "rb") as f:
            r = fastavro.reader(f)
            return json.loads(r.metadata["avro.schema"]), dict(r.metadata), list(r)

    def manifest_template(self, spec_id):
        """(avro schema, header) of a Spark-written manifest with this spec id; for a spec that
        has no manifest yet only the empty (unpartitioned) spec is supported."""
        _, _, entries = self.manifest_list()
        fallback = None
        for e in entries:
            with open(strip(e["manifest_path"]), "rb") as f:
                r = fastavro.reader(f)
                schema, header = json.loads(r.metadata["avro.schema"]), dict(r.metadata)
            if e["partition_spec_id"] == spec_id:
                return schema, header
            fallback = (schema, header)
        spec = next(s for s in self.md["partition-specs"] if s["spec-id"] == spec_id)
        assert spec["fields"] == [], "no template manifest for a partitioned spec"
        schema, header = copy.deepcopy(fallback)
        df = next(f for f in schema["fields"] if f["name"] == "data_file")["type"]
        next(f for f in df["fields"] if f["name"] == "partition")["type"]["fields"] = []
        header["partition-spec"] = "[]"
        header["partition-spec-id"] = str(spec_id)
        return schema, header

    def data_path(self, name):
        d = os.path.join(self.path, "data", "handcraft")
        os.makedirs(d, exist_ok=True)
        return os.path.join(d, name)

    def schema_fields(self):
        sch = next(s for s in self.md["schemas"] if s["schema-id"] == self.md["current-schema-id"])
        return {f["name"]: f for f in sch["fields"]}

    # --- file writers -------------------------------------------------------------------------
    def write_data(
        self,
        name,
        rows,
        columns=("id", "region", "name", "amount"),
        partition=None,
        spec_id=0,
        content=0,
        equality_ids=None,
    ):
        """rows: list of dicts. Parquet fields carry the table's field ids."""
        fields = self.schema_fields()
        arrow_types = {"long": pa.int64(), "int": pa.int32(), "string": pa.string(), "double": pa.float64()}
        pa_fields = [
            pa.field(c, arrow_types[fields[c]["type"]], metadata={"PARQUET:field_id": str(fields[c]["id"])})
            for c in columns
        ]
        t = pa.Table.from_pylist([{c: r.get(c) for c in columns} for r in rows], schema=pa.schema(pa_fields))
        path = self.data_path(name)
        pq.write_table(t, path)
        lower, upper, nulls, counts = [], [], [], []
        for c in columns:
            fid = fields[c]["id"]
            vals = [r.get(c) for r in rows if r.get(c) is not None]
            counts.append({"key": fid, "value": len(rows)})
            nulls.append({"key": fid, "value": len(rows) - len(vals)})
            if vals:
                lower.append(
                    {
                        "key": fid,
                        "value": ser(min(vals)) if fields[c]["type"] != "int" else struct.pack("<i", min(vals)),
                    }
                )
                upper.append(
                    {
                        "key": fid,
                        "value": ser(max(vals)) if fields[c]["type"] != "int" else struct.pack("<i", max(vals)),
                    }
                )
        return {
            "content": content,
            "file_path": self.uri(path),
            "file_format": "PARQUET",
            "partition": partition or {},
            "spec_id": spec_id,
            "record_count": len(rows),
            "file_size_in_bytes": os.path.getsize(path),
            "value_counts": counts,
            "null_value_counts": nulls,
            "lower_bounds": lower,
            "upper_bounds": upper,
            "equality_ids": equality_ids,
        }

    def write_eq_delete(self, name, rows, columns, partition=None, spec_id=0):
        fields = self.schema_fields()
        return self.write_data(
            name,
            rows,
            columns=columns,
            partition=partition,
            spec_id=spec_id,
            content=2,
            equality_ids=[fields[c]["id"] for c in columns],
        )

    def write_pos_delete(self, name, positions, partition=None, spec_id=0, referenced_data_file=None, with_bounds=True):
        """positions: list of (data file uri, row position)."""
        positions = sorted(positions)
        schema = pa.schema(
            [
                pa.field("file_path", pa.string(), nullable=False, metadata={"PARQUET:field_id": "2147483546"}),
                pa.field("pos", pa.int64(), nullable=False, metadata={"PARQUET:field_id": "2147483545"}),
            ]
        )
        t = pa.Table.from_arrays(
            [pa.array([p for p, _ in positions]), pa.array([r for _, r in positions], pa.int64())], schema=schema
        )
        path = self.data_path(name)
        pq.write_table(t, path)
        d = {
            "content": 1,
            "file_path": self.uri(path),
            "file_format": "PARQUET",
            "partition": partition or {},
            "spec_id": spec_id,
            "record_count": len(positions),
            "file_size_in_bytes": os.path.getsize(path),
        }
        if with_bounds:
            d["lower_bounds"] = [{"key": 2147483546, "value": positions[0][0].encode()}]
            d["upper_bounds"] = [{"key": 2147483546, "value": positions[-1][0].encode()}]
        if referenced_data_file:
            d["referenced_data_file"] = referenced_data_file
        return d

    # --- commit -------------------------------------------------------------------------------
    def commit(self, files, operation="overwrite", mutate=None):
        md = self.md
        seq = md["last-sequence-number"] + 1
        snap_id = random.getrandbits(62)
        now = int(time.time() * 1000)
        ml_schema, ml_header, ml_entries = self.manifest_list()
        groups = {}
        for f in files:
            groups.setdefault((0 if f["content"] == 0 else 1, f["spec_id"]), []).append(f)
        for (mcontent, spec_id), fs in sorted(groups.items()):
            schema, header = self.manifest_template(spec_id)
            df_schema = next(f for f in schema["fields"] if f["name"] == "data_file")["type"]
            df_names = [f["name"] for f in df_schema["fields"]]
            records = []
            for f in fs:
                df = {n: f.get(n) for n in df_names}
                df["partition"] = f["partition"]
                records.append(
                    {
                        "status": 1,
                        "snapshot_id": snap_id,
                        "sequence_number": None,
                        "file_sequence_number": None,
                        "data_file": df,
                    }
                )
            header = {k: v for k, v in header.items() if not k.startswith("avro.")}
            header["content"] = "data" if mcontent == 0 else "deletes"
            mpath = os.path.join(self.mdir, f"hc-{uuid.uuid4()}-m{mcontent}.avro")
            with open(mpath, "wb") as out:
                fastavro.writer(out, schema, records, codec="deflate", metadata=header)
            spec = next(s for s in md["partition-specs"] if s["spec-id"] == spec_id)
            summaries = []
            for pf in spec["fields"]:
                vals = [f["partition"][pf["name"]] for f in fs if f["partition"].get(pf["name"]) is not None]
                summaries.append(
                    {
                        "contains_null": len(vals) < len(fs),
                        "contains_nan": False,
                        "lower_bound": struct.pack("<i", min(vals)) if vals else None,
                        "upper_bound": struct.pack("<i", max(vals)) if vals else None,
                    }
                )
            e = {
                "manifest_path": self.uri(mpath),
                "manifest_length": os.path.getsize(mpath),
                "partition_spec_id": spec_id,
                "content": mcontent,
                "sequence_number": seq,
                "min_sequence_number": seq,
                "added_snapshot_id": snap_id,
                "added_files_count": len(fs),
                "existing_files_count": 0,
                "deleted_files_count": 0,
                "added_rows_count": sum(f["record_count"] for f in fs),
                "existing_rows_count": 0,
                "deleted_rows_count": 0,
                "partitions": summaries,
                "key_metadata": None,
            }
            ml_entries.append({f["name"]: e.get(f["name"]) for f in ml_schema["fields"]})
        ml_header = {k: v for k, v in ml_header.items() if not k.startswith("avro.")}
        parent = md.get("current-snapshot-id")
        ml_header.update({"snapshot-id": str(snap_id), "sequence-number": str(seq), "parent-snapshot-id": str(parent)})
        ml_path = os.path.join(self.mdir, f"hc-snap-{snap_id}-1-{uuid.uuid4()}.avro")
        with open(ml_path, "wb") as out:
            fastavro.writer(out, ml_schema, ml_entries, codec="deflate", metadata=ml_header)
        prev = self.current_snapshot()["summary"]
        tot = lambda k: int(prev.get(k, "0"))
        n_data = [f for f in files if f["content"] == 0]
        n_pos = [f for f in files if f["content"] == 1]
        n_eq = [f for f in files if f["content"] == 2]
        summary = {
            "operation": operation,
            "added-data-files": str(len(n_data)),
            "added-records": str(sum(f["record_count"] for f in n_data)),
            "added-delete-files": str(len(n_pos) + len(n_eq)),
            "total-records": str(tot("total-records") + sum(f["record_count"] for f in n_data)),
            "total-data-files": str(tot("total-data-files") + len(n_data)),
            "total-delete-files": str(tot("total-delete-files") + len(n_pos) + len(n_eq)),
            "total-files-size": str(tot("total-files-size") + sum(f["file_size_in_bytes"] for f in files)),
            "total-position-deletes": str(tot("total-position-deletes") + sum(f["record_count"] for f in n_pos)),
            "total-equality-deletes": str(tot("total-equality-deletes") + sum(f["record_count"] for f in n_eq)),
        }
        snap = {
            "sequence-number": seq,
            "snapshot-id": snap_id,
            "parent-snapshot-id": parent,
            "timestamp-ms": now,
            "summary": summary,
            "manifest-list": self.uri(ml_path),
            "schema-id": md["current-schema-id"],
        }
        md["snapshots"].append(snap)
        md["current-snapshot-id"] = snap_id
        md["refs"] = {"main": {"snapshot-id": snap_id, "type": "branch"}}
        md["last-sequence-number"] = seq
        md["snapshot-log"].append({"timestamp-ms": now, "snapshot-id": snap_id})
        self.write_metadata(now)
        return seq

    def write_metadata(self, now=None):
        md = self.md
        now = now or int(time.time() * 1000)
        md.setdefault("metadata-log", []).append(
            {
                "timestamp-ms": md["last-updated-ms"],
                "metadata-file": self.uri(os.path.join(self.mdir, f"v{self.version}.metadata.json")),
            }
        )
        md["last-updated-ms"] = now
        self.version += 1
        with open(os.path.join(self.mdir, f"v{self.version}.metadata.json"), "w") as f:
            json.dump(md, f, indent=1)
        with open(os.path.join(self.mdir, "version-hint.text"), "w") as f:
            f.write(str(self.version))


def row(i, name=..., region=None):
    return {
        "id": i,
        "region": i % 4 if region is None else region,
        "name": f"name-{i:08d}" if name is ... else name,
        "amount": i * 1.5,
    }


def do_eq_unpart():
    t = Table("eq_unpart")  # Spark: A = ids 0..999 (seq 1), B = ids 1000..1999 (seq 2, name NULL when id % 50 = 0)
    log = []
    # seq 3: equality delete on id
    s = t.commit(
        [t.write_eq_delete("eq-id-1.parquet", [{"id": i} for i in list(range(0, 2000, 13)) + [5, 7, 1005]], ("id",))]
    )
    log.append((s, "eq delete on (id): every 13th id, 5, 7, 1005"))
    # seq 4: re-insert id 5 and 13 (older equality delete must NOT remove them), plus rows with NULL names
    s = t.commit(
        [t.write_data("data-c.parquet", [row(5), row(13), row(3000, name=None), row(3001, name=None), row(3002)])],
        "append",
    )
    log.append((s, "append C: ids 5, 13, 3000(name NULL), 3001(name NULL), 3002"))
    # seq 5: upsert in one commit: equality delete id=8 and id=3002 together with the new versions of those rows.
    #        The delete has the same sequence number as the new data file and must not touch it.
    s = t.commit(
        [
            t.write_eq_delete("eq-id-2.parquet", [{"id": 8}, {"id": 3002}], ("id",)),
            t.write_data("data-d.parquet", [dict(row(8), amount=-8.0), dict(row(3002), amount=-3002.0)]),
        ]
    )
    log.append((s, "upsert: eq delete id in (8, 3002) + data D with new id 8 and 3002 (same sequence number)"))
    # seq 6: equality delete on two columns, with a NULL key: (region, name) = (0, NULL) and (1, 'name-00000017')
    s = t.commit(
        [
            t.write_eq_delete(
                "eq-region-name.parquet",
                [
                    {"region": 0, "name": None},
                    {"region": 1, "name": "name-00000017"},
                    {"region": 2, "name": "name-00000017"},
                ],
                ("region", "name"),
            )
        ]
    )
    log.append(
        (
            s,
            "eq delete on (region, name): (0, NULL), (1, 'name-00000017'), (2, 'name-00000017') [last one matches nothing]",
        )
    )
    # seq 7: data file E and a position delete for E in the same commit (equal sequence numbers: must apply)
    e = t.write_data("data-e.parquet", [row(i) for i in range(4000, 4010)])
    s = t.commit([e, t.write_pos_delete("pos-e.parquet", [(e["file_path"], 0), (e["file_path"], 9)])])
    log.append((s, "data E (ids 4000..4009) + position delete of rows 0 and 9 of E in the same commit"))
    # seq 8: append F: id 7 again (deleted by seq 3, re-added later -> stays)
    s = t.commit([t.write_data("data-f.parquet", [row(7), row(3000, name=None)])], "append")
    log.append((s, "append F: ids 7, 3000(name NULL) -> both stay, no later delete"))
    return log


def do_eq_part():
    t = Table(
        "eq_part"
    )  # spec 0 unpartitioned: A ids 0..999 (seq 1); spec 1 identity(region): B ids 1000..1999 (seq 3)
    log = []
    p = lambda r: {"region": r}
    # partition-scoped equality delete in region=1; it also lists ids living in other partitions/specs
    s = t.commit(
        [t.write_eq_delete("eq-r1.parquet", [{"id": i} for i in (1001, 1005, 1002, 1003, 1, 5)], ("id",), p(1), 1)]
    )
    log.append(
        (
            s,
            "eq delete (id) in spec 1 / region=1: ids 1001, 1005 are in region 1; 1002, 1003 other regions; 1, 5 in spec 0 files",
        )
    )
    # global equality delete: unpartitioned spec 0
    s = t.commit(
        [t.write_eq_delete("eq-global.parquet", [{"id": i} for i in (2, 6, 1002, 1006, 1010)], ("id",), {}, 0)]
    )
    log.append(
        (
            s,
            "global eq delete (id) in unpartitioned spec 0: ids 2, 6 (spec 0 files), 1002, 1006, 1010 (spec 1 files, regions 2, 2, 2)",
        )
    )
    # new data after the deletes, in region=2: ids 1002 (re-insert) and 5000
    s = t.commit(
        [t.write_data("data-r2.parquet", [row(1002), row(5000, region=2)], partition=p(2), spec_id=1)], "append"
    )
    log.append((s, "append in region=2: ids 1002, 5000 (not hit by older deletes)"))
    # partition-scoped equality delete in region=2 at a later sequence number: removes id 5000 only in region 2
    s = t.commit(
        [
            t.write_eq_delete("eq-r2.parquet", [{"id": 5000}, {"id": 1001}], ("id",), p(2), 1),
            t.write_data("data-r3.parquet", [row(5000, region=3)], partition=p(3), spec_id=1),
        ]
    )
    log.append(
        (s, "eq delete (id) region=2: 5000, 1001 + data in region=3 with id 5000 (other partition, same commit)")
    )
    return log


if __name__ == "__main__":
    for name in sys.argv[2:] or ["eq_unpart", "eq_part"]:
        print("===", name)
        for seq, what in globals()["do_" + name]():
            print(f"  seq {seq}: {what}")
