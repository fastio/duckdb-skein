# Configuring skein

English | [简体中文](configuration.zh-CN.md)

The settings of skein and the functions that report what a cluster and a query did. Settings are ordinary
DuckDB settings: `SET skein_cluster_nodes = '...'`.

## Settings

| Setting                      | Default     | Meaning                                                                   |
| ---------------------------- | ----------- | ------------------------------------------------------------------------- |
| `skein_cluster_nodes`        | `''`        | Worker nodes of distributed scans, as a comma-separated list of `host:port` |
| `skein_port`                 | unset       | Port this node serves sub-queries on; setting it starts the listener      |
| `skein_listen_address`       | `127.0.0.1` | Address the listener binds to                                             |
| `skein_node_id`              | `node-<port>` | Name of this node in the cluster                                        |
| `skein_local_workers`        | `0`         | Additional in-process workers; `0` with no nodes keeps scans local        |
| `skein_split_readahead`      | `2`         | Splits a worker scan keeps buffered ahead of its threads; it grows by itself when the round trip to the initiator is slow |
| `skein_split_max_bytes`      | `268435456` | A data file larger than this is handed out in pieces of about this size, so that several nodes can read one large file; a piece is a range of the rows of the file and reads the row groups that begin in it, so a file of one row group is still read by one node (the pieces stay with the node the file belongs to until another node has nothing else to do); `0` hands out every file whole |
| `skein_wire_compression`     | `auto`      | Compression of the data frames a node sends: `auto` (lz4 when that gets the rows across faster), `lz4`, `none`. Set on the worker node |
| `skein_wire_max_frame_bytes` | `262144`    | Size up to which a node collects rows into one data frame (at most 1 MB); `0` sends every chunk by itself. Set on the worker node |
| `skein_split_affinity`       | `true`      | Hand a file to the node its path hashes to, so that the nodes' file caches are hit from every initiator; `false` hands splits to whoever asks first |
| `skein_steal_wait_ms`        | `0`         | How long the splits of a node that has not asked for work yet are kept for it before other nodes take them |
| `skein_gather_buffer_chunks` | `16`        | Chunks per worker the initiator buffers before it holds workers back      |
| `skein_allow_approx`         | `false`     | Pre-aggregate approximate aggregates whose merged result can differ from a single-node run (`approx_quantile`) |
| `skein_runtime_filters`      | `true`      | Use what a join knows about its keys once its build side is complete (their range, or the keys of a small build side) to prune the files of a distributed scan on its probe side and to filter rows on the workers |
| `skein_broadcast_max_bytes`  | `536870912` | Up to this size of its files (after pruning with its filters), the smaller side of a join is read in full by every worker, which then runs the join and the aggregate, `DISTINCT`, top-n or `LIMIT` above it; `0` keeps every join on this node |
| `skein_retry_lost_workers`   | `true`      | When a node is lost before any rows of its sub-query arrived (aggregates, `DISTINCT` and top-n return at the end), hand what it was given to the other nodes and run the sub-query again on one of them; `false` fails the query. A node lost after its first rows fails the query either way |
| `skein_inline_shared_scans`  | `true`      | Scan a table once per aggregate when DuckDB computes several aggregates from one copy of the scan (`count(DISTINCT a)` next to `sum(b)`), so that each of them runs on the workers; `false` reads the table once and aggregates on this node |
| `skein_distribute_catalog_tables` | `true` | Distribute the scan of a table of an attached Iceberg catalog that a statement names (`FROM lake.sales.orders`), as `iceberg_cluster(catalog_table := ...)` does; a scan workers cannot run (a table the transaction wrote to, the table an `UPDATE`, `DELETE` or `MERGE` changes, a virtual column such as `filename`) stays on this node. `false` leaves every such scan to this node |
| `skein_require_distributed`  | `false`     | Fail a statement that would read an Iceberg table on this node instead of on the workers, with the reason: a table named in an attached catalog, `iceberg_cluster` or `iceberg_scan`, when the session has no workers, a setting keeps the statement here or workers cannot run the scan. The table an `UPDATE`, `DELETE` or `MERGE` changes, and a `count(*)` answered from the manifests, are not concerned. For production and CI, where a statement that silently runs on one node is a defect |
| `skein_order_dependent`      | `allow`     | A statement whose result depends on the order rows are processed in (`first()` without `ORDER BY`, `LIMIT` without `ORDER BY`, ...): `allow` distributes it and returns any result SQL allows, `local` runs it on this node |
| `skein_fallback`             | `scan`      | A statement of which workers can run no aggregate, `DISTINCT`, top-n or `LIMIT`: `scan` lets them scan and filter and return the rows, `local` runs the statement on this node |
| `skein_pool_idle_seconds`    | `60`        | How long a connection to a node is kept for the next sub-query after one has ended on it; `0` opens a connection per sub-query |
| `skein_worker_threads`       | `0`         | Threads each sub-query of this session's statements scans with on a worker; `0`: all the threads of the worker. See [Limits](#limits) |
| `skein_worker_memory_limit`  | (empty)     | Memory the operators of each sub-query of this session's statements may hold on a worker before they spill, e.g. `4GB`; empty: what the worker allows |
| `skein_max_subquery_memory`  | (empty)     | Set on a node: the most memory the operators of one sub-query may hold there; empty: no limit of its own |
| `skein_query_timeout_ms`     | `0`         | A statement whose distributed scans still run this long after it started fails, and its sub-queries are cancelled; `0`: no limit |
| `skein_max_subqueries`       | `0`         | Set on a node: sub-queries it runs at a time, further ones wait their turn; `0`: no limit |
| `skein_query_history_size`  | `100`       | Distributed statements of this process that `skein_query_history()` keeps; `0` keeps none |

## What a session has that workers do not

A worker is another DuckDB process of the same build. It takes over the settings, secrets and loaded extensions
of the initiator's session with every sub-query, and nothing else. What a statement uses beyond that is handled
as follows; `skein_last_cuts()` shows the reason whenever an operator stays on the initiator.

| The statement uses | What happens |
| --- | --- |
| A temporary table, a table of the local database or of another attached database, a file read with `read_csv` / `read_parquet` | It is read on the initiator. A join with it runs there too, on the rows the workers scan, and its keys still reach the distributed scan as a runtime filter |
| A macro (`CREATE MACRO`), scalar or table | Expanded when the statement is bound; workers run what it expands to |
| A type of the session (`CREATE TYPE ... AS ENUM`) | Travels inside the sub-plan |
| `getvariable(...)`, `current_setting(...)`, a prepared statement parameter, `now()` | Replaced by its value in this query before the sub-plan leaves; the sub-plan of a parameter that cannot be replaced stays on the initiator |
| A sequence (`nextval`) and other functions that read the state of the session | Evaluated on the initiator; workers scan and filter |
| A function a client registered (a Python or C UDF) | Evaluated on the initiator; the operator that calls it and everything above it stay there, with the note `... (a function registered in this session, which workers do not have)`. Register nothing on the nodes: a node cannot tell whether its function of that name is the same one |
| An extension the session loaded | Every node loads it for the sub-query. A node that does not have it fails the statement: install the extension on every node, or run the statement in a session that has not loaded it |
| A setting (`SET ...`) | Sent to the workers, except those that describe the node itself (threads, memory, paths, `skein_*`); `skein_session_settings()` lists what is sent |
| A table at a path of the initiator's file system | Every node opens the files itself, so the path must exist on every node (a shared mount). Otherwise the statement fails with the node's error and a hint that says so. Workers of this process (`skein_local_workers`) read what the session reads |

## Introspection

`EXPLAIN` shows where a statement is distributed: a `SKEIN_GATHER` stands where a part of the plan was cut out,
and says what the workers run in its place (`Distributed`: `aggregate`, `distinct`, `topn`, `limit` or `scan`),
on how many workers, on which table, and the workers' sub-plan, an operator per line under a `↳` indented by
its depth. Everything above the gather runs on the initiator. `EXPLAIN ANALYZE` adds the splits handed out and,
per worker, its splits with their bytes, the rows and bytes it returned and how long it ran. The functions below
give the same as tables, and the reasons behind the plan.

DuckDB's progress bar (`enable_progress_bar`, and `query_progress()` of the clients that have it) follows a
distributed scan by the rows of the splits the workers are through with, out of the rows of all its splits. Until
every split is listed, the total is the number of rows of the snapshot, so a scan that prunes most files moves
slowly at first and jumps when the listing ends.

`skein_cluster_status()` reports reachability, the build (`skein_version`, `duckdb_version`, `duckdb_build`, and
`same_build`: whether it is the build of this node) and counters per node (sub-queries, split requests
and how long they waited, credentials renewed through the initiator, time scan threads had no split, data frames with their bytes and where the sending
time went, connections accepted), `skein_last_scans()` reports what each worker did in the session's last distributed query,
`skein_last_cuts()` reports where the planner cut the last statement, why it kept an operator on the initiator,
which order-dependent constructs it found and which tables of an attached catalog it distributed (`catalog-scan`)
or left to this node (`no-catalog-scan`, with the reason), and `skein_session_settings()` lists the settings of this session
that workers take over.

`skein_last_report()` is the execution report of the last statement, a row per distributed scan: what the workers
ran (`mode`: `aggregate`, `distinct`, `topn`, `limit` or `scan`) and their sub-plan, why an operator stayed on
the initiator, the nodes that took part and those that were left out, the splits handed out with the rows and
bytes their files hold, the rows and bytes the workers returned (`returned_ratio` near 1 on a `scan` means the
filters remove little and the initiator does most of the work; see `skein_fallback`), and the time spent planning,
starting the sub-queries, until the first rows and in all. The tables a statement read on this node are one row
with `mode = 'local'`, their names in `table_location` and the reason: the only row when nothing of the statement
was distributed, a row after those of its distributed scans otherwise.

A statement that reads a table on this node without the session having asked for that (`skein_fallback`,
`skein_order_dependent`, `skein_distribute_catalog_tables`) also writes a warning to DuckDB's log, which the
DuckDB shell prints: `skein: lake.sales.orders is read on this node: ...`. Other clients read it from
`duckdb_logs` after `CALL enable_logging(level = 'warning')`. `skein_require_distributed` turns it into an
error.

## Query history and log

`skein_query_history()` lists the distributed statements this process ran last, across its sessions, oldest
first: `id`, `connection_id`, when it `started`, `elapsed_us`, `status` (`ok` or `error`) and `error`, the `query`
text, where its plan was cut (`modes`, one per distributed scan), the number of `scans`, the most `nodes` a scan
ran on and the `skipped_nodes`, and what its scans read and returned in all (`splits`, `split_bytes`,
`returned_rows`, `returned_bytes`). A statement is listed once it has ended; one that was not distributed is not
listed. `skein_query_history_size` (default `100`) is how many are kept, in memory only; `0` keeps none.

Each of these statements is also written to DuckDB's log at level `info`, as `skein query ` followed by one line
of JSON with the same fields. `CALL enable_logging(level = 'info', storage = 'file', storage_path = '...')`
sends the log to a file a log collector can read; `duckdb_logs` reads it back.

## Limits

- `skein_worker_threads` (session of the initiator): the threads each of its sub-queries scans with on a worker.
  The value travels with the sub-query; `0` uses all the threads of the worker (`threads` there). In-process
  workers follow it too.
- `skein_query_timeout_ms` (session of the initiator): a statement whose distributed scans still run this long
  after it started fails with `the statement ran longer than skein_query_timeout_ms`, and every worker's
  sub-query is cancelled. The time counts from the start of the statement, but only a distributed scan notices
  that it is up; DuckDB's `max_execution_time` covers the rest of a statement.
- `skein_max_subqueries` (set on a node, `SET GLOBAL`): how many sub-queries the node runs at a time. A further
  sub-query waits its turn on the node; while it waits it has taken no splits, so the nodes that are running read
  them, and it leaves the queue when its statement ends or is cancelled. `skein_cluster_status()` shows per node
  how many wait now (`queued`, part of `running`), how many ever waited (`queued_total`) and for how long
  together (`queue_wait_us`).

- `skein_worker_memory_limit` (session of the initiator, e.g. `'4GB'`): the memory the operators of each of its
  sub-queries (the hash tables of aggregates and joins, sorts) may hold on a worker before they spill to the
  worker's `temp_directory`. The value travels with the sub-query. Empty: what the worker allows.
- `skein_max_subquery_memory` (set on a node, `SET GLOBAL`): the most the operators of one sub-query may hold on
  this node. A sub-query gets the lower of the two limits, so a session can ask for less than the node grants but
  not for more.

Both are DuckDB's `operator_memory_limit`, set for the connection the sub-query runs on: they bound what the
operators hold, which is where the memory of a sub-query goes (mostly the first phase of an aggregate with many
groups), not the buffers of the scan itself. `memory_limit` on a node still bounds the node as a whole.

## Upgrading a cluster

A sub-plan is a serialized DuckDB plan, so the nodes of a query all run the build of its initiator: the same
skein version on the same DuckDB build. An initiator leaves out a node of another build the way it leaves out one
it cannot reach: the query runs on the rest, `skein_last_report()` names the node under `skipped_nodes` with both
versions, and `skein_cluster_status()` shows `same_build = false` for it. A query fails only when no node of its
initiator's build is left. Old and new nodes can therefore run side by side:

1. Start nodes of the new build next to the old ones (other ports or machines), or replace the old nodes one at a
   time. A node that is stopped while it runs a sub-query fails that query; one that is stopped idle is not missed.
2. Move the clients to the new build one by one. Each lists all nodes in `skein_cluster_nodes`, old and new, and
   uses those of its own build.
3. When no client of the old build is left, stop the old nodes and take them out of `skein_cluster_nodes`.

`SELECT address, same_build, skein_version, duckdb_version FROM skein_cluster_status()` shows how far the
upgrade is from any client.
