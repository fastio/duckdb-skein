# skein

English | [简体中文](README.zh-CN.md)

**Distributed DuckDB over Iceberg: peer nodes, no coordinator, the same SQL.**

skein is a DuckDB extension that turns a set of stateless DuckDB processes into a cluster. The node that receives
a query pins an Iceberg snapshot, breaks the scan into file-level splits, and hands them out to its peers as they
ask for work. The workers read straight from object storage and send back filtered rows or partial aggregate
states, which the initiator merges. Results match single-node DuckDB because every node runs the same binary and
reads files with the same code.

<p align="center">
  <img src="docs/images/architecture.svg" alt="skein architecture: a client sends SQL to any node, which becomes the initiator; workers pull splits, read Iceberg data files directly from object storage and return partial states that the initiator merges" width="860">
</p>

Swap `iceberg_scan` for `iceberg_cluster` and the scan runs across the cluster. Everything else in the query stays
plain DuckDB SQL.

## Why skein

DuckDB parallelizes within one process, so a query is limited by one machine's CPU, memory and network. When the
data already sits in object storage, the usual way past that limit is to move the workload to a second engine.
skein keeps it on DuckDB.

### Outgrowing one machine without changing engines

Moving to Trino, StarRocks or ClickHouse means a new SQL dialect, different function semantics and a second set of
results to reconcile with what DuckDB returned yesterday. With skein the workers run the same DuckDB build,
execute the same serialized plan and read Iceberg through the same iceberg extension as a single-node
`iceberg_scan`. Queries keep DuckDB's dialect, and the test suite compares every distributed result with the
single-node one. A node running a different build is rejected at connection time, so a mixed-version cluster
cannot quietly return different answers.

### No extra infrastructure to run

There is no coordinator, metadata service or JVM cluster to deploy. A node is a DuckDB process with `skein_port`
set. Any node can take a query and act as its initiator, and the node list is static configuration that queries
do not depend on while they run. Workers keep no state between queries, so adding or replacing one is a
configuration change.

### Aggregates that do not flood the network

Workers read data files directly from object storage, so the initiator is never on the path of raw data. For
`GROUP BY`, `DISTINCT`, top-N and `LIMIT`, the workers aggregate first and return DuckDB aggregate states, whose
size depends on the number of groups rather than the number of rows scanned. Once a `LIMIT` has enough rows, the
initiator stops handing out splits and cancels the workers.

### Uneven files and slow nodes do not stall the query

Splits are not assigned up front. Each worker asks for more when it runs low, so a node that gets large files or
runs slowly simply takes fewer splits, and the query ends when the last split is done, not when the slowest
node's fixed share is done.

### Iceberg deletes and schema evolution handled as on a single node

Position and equality deletes, deletion vectors, partition and schema evolution, and name mapping go through the iceberg
extension's own planner and readers on every worker. skein forwards each task as the extension encoded it and
does not reimplement delete matching or column mapping, the parts of an Iceberg reader that are easiest to get
subtly wrong.

### A lean node-to-node protocol

Results and plans travel in DuckDB's own binary serialization, so no type is converted to Arrow and back, and
there is no gRPC, protobuf or Arrow C++ dependency. In measurements a single uncompressed connection carried
about 3 GB/s of results end to end, and a cancellation reached the workers in under 7 ms.

### Compared with the alternatives

|                       | Trino / StarRocks                 | ClickHouse `icebergCluster`    | skein                             |
| --------------------- | --------------------------------- | ------------------------------ | --------------------------------- |
| Engine and SQL        | a different engine and dialect    | a different engine and dialect | DuckDB, unchanged                 |
| Coordinator / FE node | yes                               | no                             | no, any node can take a query     |
| Deployment            | a separate cluster                | a separate cluster             | the DuckDB binary you already run |

### When not to use skein

- Most of your queries join large tables with other large tables. skein distributes the scans of a join, but the
  join itself runs on the initiator. An MPP engine with shuffle joins fits better.
- Your data fits on one machine. A single DuckDB process avoids network overhead entirely.
- You need writes, DuckLake, or fault tolerance within a query today (see [Status](#status)).

## How it works

- **Peer nodes.** All nodes run the same build. The node that receives a query coordinates it, and the others act
  as its workers. The node list is static configuration that is not needed while a query runs, so it is not a
  single point of failure.
- **Pull-based splits.** Workers ask for the next split when they finish one. Fast nodes do more work and slow
  nodes do not hold up the query. A file goes to the node its path hashes to, whichever node is the initiator,
  so the nodes' file caches stay warm across queries; a node that runs out takes work from the others.
- **One cut in the optimized plan.** Below the cut runs on the workers and above it runs on the initiator.
  Aggregates are split in two phases on DuckDB's aggregate-state API (`EXPORT_STATE` / `combine_aggr` /
  `finalize`), so workers return small intermediate states rather than rows. Window functions and joins run on
  the initiator over the distributed scans.
- **Fixed snapshot, stateless workers.** Only the initiator talks to the catalog. Workers receive the table
  metadata and their file tasks, so they all read the same version and keep no state between queries.
- **Iceberg handled by DuckDB's own iceberg extension.** Planning, delete files, deletion vectors and schema
  evolution go through the same code as a single-node `iceberg_scan`.

## Status

What skein supports today, and what it does not.

| Supported now                                                      | Not yet                                               |
| ------------------------------------------------------------------ | ----------------------------------------------------- |
| `iceberg_cluster(...)` scans over a static node list, of a table location or a table of an attached REST catalog | Transparent distribution of catalog tables (`FROM lake.sales.orders`) |
| Two-phase aggregation, `DISTINCT`, top-N and `LIMIT` pushdown; join keys pushed into the scans as runtime filters | Row-group splits                                      |
| Position and equality deletes, deletion vectors, schema evolution, name mapping | Broadcast joins, shuffle joins of large tables        |
| File-to-node cache affinity and work stealing                      | Retry after a worker fails mid-query (the query fails) |
| Cancellation, unreachable nodes skipped when a query starts        | TLS and authentication between nodes; run on a trusted network |
| Build check: nodes running a different build are rejected          | DuckLake, writes                                      |

## Quick start

Build DuckDB with skein linked in. skein builds on internals of DuckDB and the iceberg extension, so it is linked
statically into a pinned DuckDB release build, and every node of a cluster must run the same build.

```bash
git submodule update --init               # once
make release                               # produces $EXTERNAL_STORAGE_BASE/skein/build/release/duckdb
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

A table of an attached Iceberg REST catalog is read by name. The initiator resolves it in the catalog, at the
version its transaction sees, and the workers read with the temporary credentials the catalog issued:

```sql
ATTACH 'warehouse' AS lake (TYPE ICEBERG, URI 'https://catalog.example.com', SECRET 'catalog_secret');
SELECT count(*) FROM iceberg_cluster(catalog_table := 'lake.sales.orders');
```

## Configuration

| Setting                      | Default     | Meaning                                                                   |
| ---------------------------- | ----------- | ------------------------------------------------------------------------- |
| `skein_cluster_nodes`        | `''`        | Worker nodes of distributed scans, as a comma-separated list of `host:port` |
| `skein_port`                 | unset       | Port this node serves sub-queries on; setting it starts the listener      |
| `skein_listen_address`       | `127.0.0.1` | Address the listener binds to                                             |
| `skein_node_id`              | `node-<port>` | Name of this node in the cluster                                        |
| `skein_local_workers`        | `0`         | Additional in-process workers; `0` with no nodes keeps scans local        |
| `skein_split_readahead`      | `2`         | Splits a worker scan keeps buffered ahead of its threads; it grows by itself when the round trip to the initiator is slow |
| `skein_wire_compression`     | `auto`      | Compression of the data frames a node sends: `auto` (lz4 when that gets the rows across faster), `lz4`, `none`. Set on the worker node |
| `skein_wire_max_frame_bytes` | `262144`    | Size up to which a node collects rows into one data frame (at most 1 MB); `0` sends every chunk by itself. Set on the worker node |
| `skein_split_affinity`       | `true`      | Hand a file to the node its path hashes to, so that the nodes' file caches are hit from every initiator; `false` hands splits to whoever asks first |
| `skein_steal_wait_ms`        | `0`         | How long the splits of a node that has not asked for work yet are kept for it before other nodes take them |
| `skein_gather_buffer_chunks` | `16`        | Chunks per worker the initiator buffers before it holds workers back      |
| `skein_allow_approx`         | `false`     | Pre-aggregate approximate aggregates whose merged result can differ from a single-node run (`approx_quantile`) |
| `skein_runtime_filters`      | `true`      | Use what a join knows about its keys once its build side is complete (their range, or the keys of a small build side) to prune the files of a distributed scan on its probe side and to filter rows on the workers |
| `skein_order_dependent`      | `allow`     | A statement whose result depends on the order rows are processed in (`first()` without `ORDER BY`, `LIMIT` without `ORDER BY`, ...): `allow` distributes it and returns any result SQL allows, `local` runs it on this node |
| `skein_fallback`             | `scan`      | A statement of which workers can run no aggregate, `DISTINCT`, top-n or `LIMIT`: `scan` lets them scan and filter and return the rows, `local` runs the statement on this node |
| `skein_pool_idle_seconds`    | `60`        | How long a connection to a node is kept for the next sub-query after one has ended on it; `0` opens a connection per sub-query |

Introspection: `skein_cluster_status()` reports reachability and counters per node (sub-queries, split requests
and how long they waited, credentials renewed through the initiator, time scan threads had no split, data frames with their bytes and where the sending
time went, connections accepted), `skein_last_scans()` reports what each worker did in the session's last distributed query,
`skein_last_cuts()` reports where the planner cut the last statement, why it kept an operator on the initiator
and which order-dependent constructs it found, and `skein_session_settings()` lists the settings of this session
that workers take over.

`skein_last_report()` is the execution report of the last statement, a row per distributed scan: what the workers
ran (`mode`: `aggregate`, `distinct`, `topn`, `limit` or `scan`) and their sub-plan, why an operator stayed on
the initiator, the nodes that took part and those that were left out, the splits handed out with the rows and
bytes their files hold, the rows and bytes the workers returned (`returned_ratio` near 1 on a `scan` means the
filters remove little and the initiator does most of the work; see `skein_fallback`), and the time spent planning,
starting the sub-queries, until the first rows and in all. A statement that a setting kept on this node is one row
with `mode = 'local'` and the reason.

## Correctness

Every distributed result is checked against single-node DuckDB:

- `count`, `sum`, `avg`, `stddev`, `median`, approximate distinct counts and ordered aggregates merged across
  nodes match single-node results group by group.
- All TPC-H and TPC-DS optimized plans survive the plan serialization round trip with identical results.
- `count(*)` of a table is answered from its manifests when they give the exact number (no delete file
  applies), as single-node DuckDB does; no worker is asked then.
- Credentials that expire while a query runs are renewed: a worker whose request storage refuses asks the
  initiator, which renews its secret the way a single node would (credentials issued by a catalog are requested
  again) and hands the new credentials to the workers.
- A sub-plan is evaluated as the initiator would evaluate it: workers run in the session's settings (time zone,
  calendar, ...), values of the query such as `now()` and `current_setting()` travel as constants, and functions
  that read the initiator's session stay there. `random()` and `uuid()` run on workers only where the workers
  aggregate the values themselves.
- Constructs that SQL leaves open (`first()` or `list()` without `ORDER BY`, `arg_max` on ties, `LIMIT` without
  `ORDER BY`, `row_number() OVER ()`) return one of the allowed results, which can differ from run to run. They
  are reported in `skein_last_cuts()`; `SET skein_order_dependent = 'local'` keeps such statements on one node.
- The test lake (tables written by Spark with position deletes, deletion vectors and v2-to-v3 upgrades, plus
  hand-committed equality deletes) reads the same through `iceberg_cluster` as through `iceberg_scan`, across worker counts, thread counts and read-ahead.

The node-to-node protocol moves about 3 GB/s of results over a single uncompressed connection.

## Development

See [docs/development.md](docs/development.md) for the source layout, the tests and the conventions.

## License

skein is released under the [MIT License](LICENSE), the same license as DuckDB.
