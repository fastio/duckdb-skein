# skein

English | [简体中文](README.zh-CN.md)

**Scale DuckDB out, not just up.**

DuckDB is the fastest way to get an answer out of a data lake, as long as one machine is enough. It has no way
to use a second one. When an Iceberg table outgrows the cores you have, queries slow down, and the only way out
has been to leave: move to Trino, Spark or StarRocks, rewrite the SQL for another dialect, run another cluster
and reconcile results that differ in small ways.

skein closes that gap. It is distributed query execution for DuckDB, shipped as an extension: start DuckDB on
more machines and a query spreads across all of them. There is no new engine, SQL dialect, coordinator or JVM.
The SQL, the functions and the answers stay DuckDB's.

<p align="center">
  <img src="docs/images/architecture.svg" alt="skein architecture: a client sends SQL to any node, which becomes the initiator; workers pull splits, read Iceberg data files directly from object storage and return partial states that the initiator merges" width="860">
</p>

## Why skein

- **Compute that grows with the cluster.** The expensive part of a lake query, reading, decoding, filtering and
  aggregating files, runs on every node at once. Need more throughput? Add a node. It is one line of
  configuration.
- **Still DuckDB.** Workers execute the plan DuckDB's own optimizer produced, serialized and run by the same
  binary. Every function, type and setting behaves as it does on your laptop, and no query needs rewriting.
- **The same answer as one machine.** Every distributed result is compared with single-node DuckDB, over TPC-H,
  TPC-DS and an Iceberg lake written by Spark. A node running a different build is rejected when it connects.
- **Any aggregate, not a hand-picked list.** Workers return DuckDB's own aggregate states, so `median`,
  `stddev`, approximate distinct counts and ordered aggregates distribute like `sum` and `count`. What travels
  back depends on the number of groups, not the rows scanned.
- **No new infrastructure.** A node is a DuckDB process with `skein_port` set. There is no coordinator and no
  metadata service: any node can take a query, and workers keep no state between queries.
- **All of Iceberg.** Position and equality deletes, deletion vectors, schema and partition evolution, time
  travel and REST catalogs, all read through DuckDB's own iceberg extension.
- **Built for real storage.** Your session's secrets and catalog credentials reach the workers, expired
  credentials are renewed while the query runs, and cancellation reaches every node within milliseconds.
- **It explains itself.** `skein_last_report()` shows where the plan was cut and why, which node read what, how
  many bytes came back and where the time went.

## Where skein is today, and where it is going

skein's goal is a complete distributed execution layer for DuckDB: any query, over any lake table, on as many
machines as it takes. Scans and aggregation, where most of the time of a lake query goes, are distributed
today, and so are joins with tables small enough for every node to read. Joins of large tables with each other
are next.

| Distributed today                                                  | On the roadmap                                        |
| ------------------------------------------------------------------ | ----------------------------------------------------- |
| Scans, filters and projections of Iceberg tables, by location or named in an attached REST catalog (`FROM lake.sales.orders`, nothing to change in the statement) | Shuffle joins of large tables with each other |
| Parquet and CSV files read with `read_parquet` or `read_csv` (a glob or a list of files, hive partitioning included), and `iceberg_scan('<location>')`: nothing to change in the statement either | Delta tables; JSON files |
| Two-phase aggregation, `DISTINCT`, top-N and `LIMIT`; with `skein_shuffle_aggregate = 'on'` the groups of an aggregate are also merged and finalized on the workers, which then also run the filters, the outer aggregate, the top-N, `LIMIT` or `DISTINCT` above it | Workers that write the rows of an aggregate or of a join of large tables in a `COPY ... TO` (today the initiator writes them) |
| `COPY ... TO` a directory (`PARTITION_BY`, `PER_THREAD_OUTPUT`, `FILE_SIZE_BYTES`) of scanned, filtered and projected rows: every worker writes files of its own | Writes to Iceberg tables |
| Joins of a large table with small ones (broadcast joins), together with the aggregate, `DISTINCT`, top-N or `LIMIT` above them | Retry after a worker fails once its rows have started to arrive (today the query fails) |
| Join keys pushed into the distributed scans as runtime filters, pruning files and rows | Broadcast joins with a small side that is not a scan of lake tables (a local table, an aggregated subquery) |
| Position and equality deletes, deletion vectors, schema evolution, name mapping, time travel | A registry of nodes with heartbeats in place of the static node list |
| File-to-node cache affinity, work stealing, large files read by several nodes in pieces, cancellation, unreachable nodes skipped when a query starts, the work of a node lost before it returned rows run again on another (not in a shuffled aggregate) | TLS and authentication between nodes (today: run on a trusted network) |
| Build check: nodes running a different build are rejected          | DuckLake, writes                                      |

Other joins, window functions and whatever else must see all rows currently run on the node that received the
query, as plain DuckDB, on top of the distributed scans.

## Compared with the alternatives

|                                  | Trino / StarRocks              | ClickHouse `icebergCluster`    | skein                                 |
| -------------------------------- | ------------------------------ | ------------------------------ | ------------------------------------- |
| Engine and SQL                   | a different engine and dialect | a different engine and dialect | DuckDB, unchanged                     |
| Results compared to DuckDB's     | reconcile by hand              | reconcile by hand              | the same plan, checked by the tests   |
| Coordinator / FE node            | yes                            | no                             | no, any node can take a query         |
| Iceberg reader                   | the engine's own               | the engine's own               | DuckDB's iceberg extension            |
| Deployment                       | a separate cluster             | a separate cluster             | the DuckDB binary you already run     |
| Shuffle joins of large tables    | yes                            | no                             | on the roadmap; today a join of two large tables runs on the initiator |

### When to wait

- Most of your queries join large tables with other large tables. skein runs a join on the workers when one side
  is small enough for each of them to read (`skein_broadcast_max_bytes`); otherwise it distributes the scans, and
  the join itself runs on one node until shuffle joins land.
- Your data fits on one machine. A single DuckDB process avoids network overhead entirely.
- You need writes, DuckLake, or fault tolerance within a query now.

## How a query runs

1. A client sends SQL to any node, which becomes the initiator. It pins the Iceberg snapshot and lets DuckDB
   optimize the query as usual.
2. The planner makes one cut in the optimized plan. Scans, filters, projections and the first phase of
   aggregates, `DISTINCT`, top-N and `LIMIT` go below the cut. What must see all rows stays above it.
   `skein_last_cuts()` says why each operator landed where it did.
3. The initiator sends the sub-plan, the table binding and its session to each worker, then hands out
   file-level splits as the workers ask for them.
4. Workers read their files straight from object storage, through the iceberg extension. They return filtered
   rows or aggregate states.
5. The initiator merges what comes back and runs the rest of the plan. Once a `LIMIT` has enough rows, it stops
   handing out splits and cancels the workers.

## Quick start

Build DuckDB with skein linked in. skein builds on internals of DuckDB and the iceberg extension, so it is linked
statically into a pinned DuckDB release build, and every node of a cluster must run the same build.

```bash
git submodule update --init               # once
make -f Makefile.static release            # produces $EXTERNAL_STORAGE_BASE/skein/build/release/duckdb
```

Builds and the data the tests generate go to `$EXTERNAL_STORAGE_BASE/skein`, or to `.storage/skein` in the repository
when `EXTERNAL_STORAGE_BASE` is not set; the layout is in [test/storage.sh](test/storage.sh).

Start two worker processes on this machine and query them:

```bash
test/cluster/cluster.sh start 47801 47802

"$EXTERNAL_STORAGE_BASE/skein/build/release/duckdb" -c "
  SET skein_cluster_nodes = '127.0.0.1:47801,127.0.0.1:47802';
  SELECT * FROM skein_cluster_status();
  SELECT count(*) FROM iceberg_cluster('path/to/iceberg/table');
  SELECT * FROM skein_last_scans();   -- splits and rows each worker handled
"

test/cluster/cluster.sh stop
```

To try the distributed plan without any network, set `skein_local_workers` to run in-process workers instead.

A table of an attached Iceberg REST catalog is distributed when a statement names it; the statement does not
change. The initiator reads the table at the version its transaction sees, `AT (VERSION => ...)` and
`AT (TIMESTAMP => ...)` included, and the workers read with the temporary credentials the catalog issued:

```sql
ATTACH 'warehouse' AS lake (TYPE ICEBERG, URI 'https://catalog.example.com', SECRET 'catalog_secret');
SELECT o.region, sum(o.amount)
FROM lake.sales.orders o JOIN lake.sales.customers c USING (cid)
GROUP BY 1;
```

A scan the workers cannot run stays on this node, as it is without skein, and `skein_last_cuts()` says why: a
table the current transaction wrote to, the table an `UPDATE`, `DELETE` or `MERGE` changes, a statement that
reads `filename`, `file_row_number` or another virtual column. `SET skein_distribute_catalog_tables = false`
keeps every such scan here; `iceberg_cluster(catalog_table := 'lake.sales.orders')` then distributes the one
table it names, and fails where the scan would have stayed local.

Files a statement names by where they are need no change either. `read_parquet` or `read_csv` of several files
(a glob, a list, a table name such as `FROM 's3://bucket/events/*/*.parquet'`) is distributed with one file per
split, a large Parquet file as several, and so is `iceberg_scan('<location>')`:

```sql
SELECT dt, count(*), sum(amount)
FROM read_parquet('s3://bucket/events/dt=*/*.parquet', hive_partitioning = true)
WHERE dt >= DATE '2026-01-01'
GROUP BY dt;
```

The initiator lists the files once and prunes them with the partition columns as DuckDB does, also with the
keys of a join once they are known; the workers read the files they are handed with DuckDB's Parquet or CSV
reader, under the schema the statement was bound to. A scan of a single file stays on this node, and so does a
scan workers cannot run (`union_by_name`, a `schema` by field id, encrypted files, a virtual column such as
`filename` without the `filename` option, `store_rejects`); `skein_last_cuts()` says which (`file-scan`,
`no-file-scan`). `SET skein_distribute_files = false` keeps all of them here.

A `COPY` that writes a directory of files is written by the workers, so that the rows do not pass through this
node:

```sql
COPY (SELECT * FROM lake.sales.orders WHERE order_date >= DATE '2026-01-01')
TO 's3://bucket/export/orders' (FORMAT parquet, PARTITION_BY (order_date));
```

Each worker writes the rows of the files it scans to files of its own (`data_<node>_0.parquet`, or the names of
`FILENAME_PATTERN`), and the statement returns what it returns on one node: the rows written, and the files with
`RETURN_FILES` or `RETURN_STATS`. The target is checked, and cleared with `OVERWRITE`, once, before the workers
start. A `COPY` to a single file, or of rows an aggregate computes, is written by this node as before; see
[Writing with COPY](docs/configuration.md#writing-with-copy).

## Configuration

A worker node sets `skein_port`, and `skein_listen_address` when other machines must reach it (it listens on
`127.0.0.1` by default). The session that runs the query sets `skein_cluster_nodes`. With
`skein_shuffle_aggregate = 'on'` the nodes also connect to each other, at the addresses of `skein_cluster_nodes`,
so every node must reach every other one at those addresses.
[docs/configuration.md](docs/configuration.md) lists all settings and the introspection functions
(`skein_cluster_status()`, `skein_last_report()`, ...).

## Development

See [docs/development.md](docs/development.md) for the source layout, the tests and the conventions.

## License

skein is released under the [MIT License](LICENSE), the same license as DuckDB.
