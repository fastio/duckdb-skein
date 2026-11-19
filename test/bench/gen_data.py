"""Writes TPC-H lineitem into the cluster's MinIO as Iceberg tables, the same rows in several file layouts.

    gen_data.py <lineitem part.parquet>,... <name>=<target file MB> ...

Every table lands at s3://lake/bench/<name>. pyiceberg sizes data files by the uncompressed size of their rows, so
the target is scaled by the compression ratio measured on the first file; the sizes reported at the end are the
real ones. The metadata file to pass to iceberg_scan / iceberg_cluster is printed per table.
"""

import os
import sys

import pyarrow.parquet as pq
from pyiceberg.catalog.sql import SqlCatalog

ENDPOINT = os.environ.get("S3_ENDPOINT", "http://127.0.0.1:9000")
HERE = os.path.dirname(os.path.abspath(__file__))
# the catalog lives in test/bench of the storage (test/storage.sh)
DATA = os.path.join(
    os.environ.get("EXTERNAL_STORAGE_BASE") or os.path.join(HERE, "..", "..", ".storage"), "skein", "test", "bench"
)


def main():
    sources, layouts = sys.argv[1].split(","), [a.split("=") for a in sys.argv[2:]]
    os.makedirs(DATA, exist_ok=True)
    catalog_db = os.path.join(DATA, "catalog.db")
    catalog = SqlCatalog(
        "bench",
        uri=f"sqlite:///{catalog_db}",
        warehouse="s3://lake/bench",
        **{
            "s3.endpoint": ENDPOINT,
            "s3.access-key-id": os.environ.get("S3_KEY", "skein"),
            "s3.secret-access-key": os.environ.get("S3_SECRET", "skein-secret"),
            "s3.region": "us-east-1",
            "s3.path-style-access": "true",
        },
    )
    catalog.create_namespace_if_not_exists("bench")
    data = pq.read_table(sources[0])
    # compressed bytes per uncompressed byte, from the first source file
    ratio = os.path.getsize(sources[0]) / data.nbytes
    for name, target_mb in layouts:
        target = int(float(target_mb) * 1024 * 1024 / ratio)
        if catalog.table_exists(f"bench.{name}"):
            catalog.drop_table(f"bench.{name}")
        table = catalog.create_table(
            f"bench.{name}",
            schema=data.schema,
            location=f"s3://lake/bench/{name}",
            properties={"write.target-file-size-bytes": str(target), "write.parquet.compression-codec": "zstd"},
        )
        # one append per part keeps the memory use at one part
        for source in sources:
            table.append(data if source == sources[0] else pq.read_table(source))
        files = [task.file for task in table.scan().plan_files()]
        sizes = sorted(f.file_size_in_bytes for f in files)
        print(
            f"{name}\t{table.metadata_location}\t{len(files)} files\t{sum(sizes) / 1e6:.0f} MB\t"
            f"median {sizes[len(sizes) // 2] / 1e6:.1f} MB\t{sum(f.record_count for f in files)} rows",
            flush=True,
        )


if __name__ == "__main__":
    main()
