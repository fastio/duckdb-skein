# Configuring skein

English | [简体中文](configuration.zh-CN.md)

The settings of skein and the functions that report what a cluster and a query did. Settings are ordinary
DuckDB settings: `SET skein_cluster_nodes = '...'`.

## Settings

| Setting                      | Default     | Meaning                                                                   |
| ---------------------------- | ----------- | ------------------------------------------------------------------------- |
| `skein_cluster_nodes`        | `''`        | Worker nodes of distributed scans, as a comma-separated list of `host:port`. Empty: the nodes registered in etcd when `skein_etcd_endpoints` is set, see [Nodes from etcd](#nodes-from-etcd) |
| `skein_max_nodes`            | `0`         | Nodes of `skein_cluster_nodes` a distributed scan uses at most; `0` uses every node. The nodes are ranked by a hash of their address and the table, so the scans of a table keep using the same nodes (and their file caches) and different tables spread over the cluster; a node that cannot be reached is replaced by the next one in the ranking, and the nodes after them are not connected to |
| `skein_etcd_endpoints`       | `''`        | Client addresses of an etcd (v3.4 or later), as a comma-separated list of `[http://\|https://]host:port`, tried in that order. Setting it makes this process read the nodes of the cluster from etcd, for the statements of sessions whose `skein_cluster_nodes` is empty, and register itself there while it listens. Set globally only, and after the other `skein_etcd_*` settings; `RESET` ends it and takes this node out of etcd. Not passed to the workers with the session's settings, as none of the `skein_etcd_*` settings is. See [Nodes from etcd](#nodes-from-etcd) |
| `skein_etcd_prefix`          | `/skein/nodes/` | The key of a node in etcd is this and its address. Clusters that share an etcd take different prefixes |
| `skein_etcd_ttl`             | `10`        | Seconds after which a node that went away without a word is gone from etcd: the time of the lease of its key, between 2 and 3600. A node keeps its lease alive three times in it; a process that etcd does not tell of changes reads the nodes as often |
| `skein_etcd_register`        | `true`      | Whether this process registers itself once it listens. `false` for a session that only starts statements and listens on a port of its own for the time it lives (`skein_port = 0`): registered, it would be handed sub-queries of other sessions' statements, which fail when it ends |
| `skein_etcd_user`            | `''`        | User this process authenticates to etcd as, with `skein_etcd_password`; empty: etcd is used without authentication. It needs to read and write the keys under the prefix and to grant leases |
| `skein_etcd_password`        | `''`        | Password of `skein_etcd_user`. Without an `https` endpoint it crosses the network in clear text |
| `skein_etcd_ca_file`         | `''`        | PEM file of the CA the certificate of an `https` endpoint must be signed by; empty: the connection is encrypted and the certificate is not checked. The name in the certificate is not compared with the endpoint's |
| `skein_etcd_config_prefix`  | `''`        | Where in etcd the configuration of the cluster is: settings, extensions, secrets, catalogs, views and macros every node applies, and keeps applying as they change. Empty: none is read. It must not contain `skein_etcd_prefix`, nor be contained in it. Set before `skein_etcd_endpoints`. See [Configuration from etcd](#configuration-from-etcd) |
| `skein_etcd_config_cache`   | `''`        | File this process keeps the last configuration it read from etcd in, and applies when it starts while etcd cannot be reached; empty: none. Holds what etcd holds, so `${env:...}` references and not the credentials they resolve to |
| `skein_etcd_config_poll_ms` | `2000`      | How often this process looks at the configuration, at least 100: it applies again what failed and checks its settings for drift, and while etcd does not tell it of changes it asks etcd whether the configuration changed (every 2 seconds at least). Set before `skein_etcd_endpoints` |
| `skein_on_cluster_timeout_ms` | `180000`  | How long a statement with `ON CLUSTER` waits for the nodes to apply what it wrote, before it fails and says which of them did not |
| `skein_config_drift`        | `report`    | What a node does with a setting of the configuration that was changed on it (`SET GLOBAL`): `report` it in `skein_config_items()`, or `correct` it back at the next poll |
| `skein_config_inline_secrets` | `false`   | Whether this node takes a secret of the configuration whose credentials are written in etcd as they are, rather than as `${env:NAME}` or `${file:/path}` |
| `skein_port`                 | unset       | Port this node serves sub-queries on; setting it starts the listener, a brpc server that takes every call of the other nodes on this one port (`0` picks a free port) |
| `skein_listen_address`       | `127.0.0.1` | Address the listener binds to, and the address other nodes connect to this node at; not `0.0.0.0`. Set it before `skein_port`. Any address but a loopback one (`127.x.x.x`, `localhost`, `::1`) needs `skein_cluster_secret` |
| `skein_cluster_secret`       | `''`        | Secret every node and client of a cluster shares, set globally only and before `skein_port`. A connection between nodes presents a credential made from it (an HMAC-SHA256 of the time and the node's name), which the other node checks; a node with another secret is refused and shows in `skein_cluster_status()` as not reachable, with `refused` in its `error`. Without TLS (the three settings below) the credential and everything else between the nodes cross the network in clear text: whoever reads the network reads the rows and the secrets of the sessions, and can present a credential it saw for five minutes. A change applies to new connections. Not passed to the workers with the session's settings |
| `skein_tls_cert_file`        | `''`        | PEM file with the certificate this node presents to other nodes, followed by the certificates between it and the CA. Together with the next two settings it turns on TLS between nodes, with certificates on both ends: this node's listener takes TLS connections only (TLS 1.2 or later) and only from a peer that presents a certificate the CA signed, and its calls to other nodes present its certificate and only go to a node whose certificate the CA signed. The names in the certificates are not compared with the addresses of the nodes. Set globally only and before `skein_port`; a node with only some of the three, or with a file OpenSSL does not take, does not start to listen and says which. A change applies to new connections. A node and a client must agree: one with TLS and one without do not reach each other (`skein_cluster_status()` shows the node as not reachable, with `TLS` in its `error` on the side that uses it). Not passed to the workers with the session's settings. See [TLS between nodes](#tls-between-nodes) |
| `skein_tls_key_file`         | `''`        | PEM file with the private key of the certificate in `skein_tls_cert_file`, not encrypted with a passphrase |
| `skein_tls_ca_file`          | `''`        | PEM file with the CA certificate that signed the certificates of the nodes. Use a CA that signs nothing but the nodes and clients of this cluster: any certificate of it is taken for one of them |
| `skein_node_id`              | `node-<port>` | Name of this node in the cluster; unique: a statement whose nodes share a name fails |
| `skein_local_workers`        | `0`         | Additional in-process workers; `0` with no nodes keeps scans local        |
| `skein_split_readahead`      | `2`         | Splits a worker scan keeps buffered ahead of its threads; it grows by itself when the round trip to the initiator is slow |
| `skein_split_max_bytes`      | `268435456` | A data file larger than this is handed out in pieces of about this size, so that several nodes can read one large file; a piece is a range of the rows of the file and reads the row groups that begin in it, so a file of one row group is still read by one node (the pieces stay with the node the file belongs to until another node has nothing else to do). Applies to the data files of Iceberg tables and to the Parquet files of `read_parquet`, not to CSV files; `0` hands out every file whole |
| `skein_wire_compression`     | `lz4`       | Compression of the batches of rows a node sends, to the initiator and to the workers it exchanges rows with: `none`, `lz4`, or `auto`, which tries lz4 on a sample of batches and keeps it while they shrink to 85 % or less at 300 MB/s or more (it cannot tell how fast the network is: on a fast one, compressing costs more than it saves). Set on the worker node |
| `skein_wire_max_frame_bytes` | `262144`    | Size up to which a node collects rows into one batch (at most 1 MB); `0` sends every chunk by itself. Set on the worker node |
| `skein_split_affinity`       | `true`      | Hand a file to the node its path hashes to, so that the nodes' file caches are hit from every initiator; `false` hands splits to whoever asks first. A node that has read its own files takes those of another node only when that node has ended, was lost, has not asked for work within `skein_steal_wait_ms`, reads so much slower that it would get to them later than the idle node, or has kept the idle node waiting for `skein_split_wait_ms`; a node that keeps up keeps its files until then |
| `skein_copy_success_file`    | `false`     | A `COPY` whose files the workers write puts a `_SUCCESS` file with the statement's tag into its target once every worker has finished, see [Writing with COPY](#writing-with-copy) |
| `skein_steal_wait_ms`        | `0`         | How long the splits of a node that has not asked for work yet are kept for it before other nodes take them |
| `skein_split_wait_ms`        | `100`       | How long a node that has read its own files waits for the splits of a node that keeps up with its own before it takes one of them; `0`: it takes them at once |
| `skein_gather_buffer_bytes`  | `33554432`  | Bytes of rows a distributed scan buffers on the initiator, all its workers together, before it holds them back: a worker's call that brings more is answered only once the initiator has read what came before |
| `skein_allow_approx`         | `false`     | Pre-aggregate approximate aggregates whose merged result can differ from a single-node run (`approx_quantile`) |
| `skein_exchange_buffer_bytes` | `33554432` | Bytes of rows a worker has under way to each worker it sends to before it waits: to the initiator and to each worker it sends rows to through an exchange, which also takes in at most this much from each stage it reads before it holds the senders back |
| `skein_exchange_total_buffer_bytes` | `1073741824` | Bytes of rows a worker has under way to all the workers it sends to together: with many of them each gets its share of this instead of `skein_exchange_buffer_bytes`, at least one batch |
| `skein_runtime_filters`      | `true`      | Use what a join knows about its keys once its build side is complete (their range, or the keys of a small build side) to prune the files of a distributed scan on its probe side and to filter rows on the workers |
| `skein_runtime_filter_wait_ms` | `200` | With `skein_runtime_filters`: a stage whose scan a join of another stage can filter (the join's build side reaches it through an exchange) starts only once every task of the stage that sends the build side has produced its rows, or after this many milliseconds, then without the filter (which still prunes the splits not handed out yet once it is complete, and filters the splits the running scan opens after). `skein_last_cuts()` notes `stage-start-after` for each stage that waits, and `skein_last_scans()` says how long it did (`filter_wait_us`). A stage also waits for a join in its own plan whose build side every worker gets through an exchange (a BROADCAST it reads itself): while it waits it takes in all of that side, up to 2 GiB (of a larger side the rest is sent once the wait is over), so the stage that sends it can end. A stage does not wait when the stage it would wait for could not produce its rows meanwhile: when that stage reads the waiting stage's rows, or when the stage that reads the build side is the waiting one (but for such a BROADCAST) or waits for something that does. A stage that sends its rows through several exchanges, the build side one of them, reports its filter once it has produced its rows: what the readers of its other exchanges do not take yet is kept for them (`spill_bytes` in `skein_last_scans()` once beyond `skein_multicast_memory_bytes`) and delivered after, so a stage may wait for its filter even when it reads one of those exchanges itself. The build side may also be the distinct keys of what the exchange brings (an aggregate of its groups only, or a `DISTINCT`, through projections of columns), as an `IN` or `EXISTS` sub-query is: the filter is the same. |
| `skein_runtime_filter_max_build_rows` | `0` | With `skein_runtime_filter_wait_ms`: a stage waits for the filter of a join only when the optimizer estimates the join's build side at no more rows than this; `0`: whatever its size |
| `skein_runtime_filter_bloom_max_bytes` | `1048576` | With `skein_runtime_filter_wait_ms`: the tasks that send the build side of such a filter also collect a bloom filter of each key, of 12 bits per row the optimizer estimates the build side at (rounded up to a power of two, at least 64 bytes), this size without an estimate; when the estimate wants a larger one, none is collected and `skein_last_scans().filter_degraded` says `bloom-over-limit`. It is used when a key has more distinct values than `dynamic_or_filter_threshold`: the scan then keeps a row only when its key is in the range and may be in the bloom filter. A bloom filter left out says why in `skein_last_scans().filter_degraded`: `bloom-over-limit` when the estimate wants one above this size or the build side has more than two rows per bit, `bloom-fpp` when it would take more than 30 % of the other keys for present. Below `64` collects none |
| `skein_late_runtime_filters` | `true` | With `skein_runtime_filter_wait_ms`: a filter that is complete only after the stage that waited for it ran without it prunes the splits of that stage not handed out yet (`late_filter_pruned_splits` in `skein_last_scans()`) and goes to the workers that run it, whose scans read the splits they open from then on with it (`late_filter_splits`); `false` drops it, as before such filters were used |
| `skein_rank_prune` | `true` | A window of one `rank()`, `dense_rank()` or `row_number()` (with or without `PARTITION BY`) whose rows a filter above keeps up to a rank (`rk <= N`, `rk < N`, `rk = 1`) or a top-n above keeps by that rank (`ORDER BY rk LIMIT n OFFSET m`, up to `n + m`) is first computed over the rows of each task of the stage below, which keeps the rows up to that rank before they are exchanged; the window above computes the ranks again over the rows it gets, and the result does not change. Fewer rows go through the exchange. A `LIMIT` without `ORDER BY`, a window of more than one expression, other window functions and a bound on the lower side are not pruned. `skein_last_cuts()` notes `cascades-rank-pruned` with the window and its bound |
| `skein_retry_lost_workers`   | `true`      | When a node is lost before any rows of its sub-query arrived (aggregates, `DISTINCT` and top-n return at the end), hand what it was given to the other nodes and run the sub-query again on one of them; `false` fails the query. Never for a sub-query that writes the files of a `COPY` or whose workers exchange rows. A node lost after its first rows fails the query either way |
| `skein_inline_shared_scans`  | `true`      | Scan a table once per aggregate when DuckDB computes several aggregates from one copy of the scan (`count(DISTINCT a)` next to `sum(b)`), so that each of them runs on the workers; `false` reads the table once and aggregates on this node |
| `skein_distribute_catalog_tables` | `true` | Distribute the scan of a table of an attached Iceberg catalog that a statement names (`FROM lake.sales.orders`), as `iceberg_cluster(catalog_table := ...)` does; a scan workers cannot run (a table the transaction wrote to, the table an `UPDATE`, `DELETE` or `MERGE` changes, a virtual column such as `filename`) stays on this node. `false` leaves every such scan to this node |
| `skein_distribute_files`     | `true`      | Distribute the scans of files a statement names by where they are: `read_parquet` or `read_csv` of several files, and `iceberg_scan('<location>')` as `iceberg_cluster('<location>')` does. A scan workers cannot run stays on this node; see [Files read by location](#files-read-by-location). `false` leaves every such scan to this node |
| `skein_require_distributed`  | `false`     | Fail a statement that would read an Iceberg table or several Parquet or CSV files on this node instead of on the workers, with the reason: a table named in an attached catalog, `iceberg_cluster`, `iceberg_scan`, `read_parquet` or `read_csv` of several files, when the session has no workers, a setting keeps the statement here or workers cannot run the scan. The table an `UPDATE`, `DELETE` or `MERGE` changes, and a `count(*)` answered from the manifests, are not concerned. For production and CI, where a statement that silently runs on one node is a defect |
| `skein_order_dependent`      | `allow`     | A statement whose result depends on the order rows are processed in (`first()` without `ORDER BY`, `LIMIT` without `ORDER BY`, ...): `allow` distributes it and returns any result SQL allows, `local` runs it on this node |
| `skein_fallback`             | `scan`      | A statement of which the workers would only scan and filter, and run no join, aggregate, `DISTINCT`, top-n or `LIMIT`: `scan` lets them return the rows, `local` runs the statement on this node |
| `skein_worker_threads`       | `0`         | Threads each sub-query of this session's statements scans with on a worker; `0`: all the threads of the worker. See [Limits](#limits) |
| `skein_worker_memory_limit`  | (empty)     | Memory the operators of each sub-query of this session's statements may hold on a worker before they spill, e.g. `4GB`; empty: what the worker allows |
| `skein_max_subquery_memory`  | (empty)     | Set on a node: the most memory the operators of one sub-query may hold there; empty: no limit of its own |
| `skein_statement_memory_limit` | `80%` | Set on a node: the most memory one statement may hold there that cannot be evicted, all its stages together; a size or a share of `memory_limit`. Its stages spill at their share of it, and a statement still over it fails; empty: no limit |
| `skein_multicast_memory_bytes` | `67108864` | Set on a node: bytes a stage that writes several exchanges keeps in memory for each of them while its readers are slower than those of the others; what it keeps beyond that goes to the buffer manager, which writes it to `temp_directory` when memory runs short |
| `skein_query_timeout_ms`     | `3600000`   | A statement whose distributed scans still run this long after it started fails, and its sub-queries are cancelled; `0`: no limit |
| `skein_node_timeout_ms`      | `15000`     | A node that has not answered for this long while a sub-query of this session's statements runs on it is given up: the sub-query is run again elsewhere when that is still possible (`skein_retry_lost_workers`), otherwise the statement fails. `0`: nodes are not asked, and a statement waits for a node that is held up for as long as `skein_query_timeout_ms` lets it |
| `skein_max_rows_to_read`     | `0`         | A statement whose distributed scans read more rows than this, all scans and nodes together, fails and its sub-queries are cancelled; `0`: no limit |
| `skein_max_bytes_to_read`    | `0`         | The same for the bytes they read; `0`: no limit |
| `skein_max_statements`       | `256`       | Set on a node (`SET GLOBAL`): distributed statements its sessions run at a time. A statement takes a place before its first distributed scan starts and keeps it, for all its scans, until it has ended; further statements wait in the order they came (`skein_statement_queue_wait_ms`) without holding a thread. `skein_cluster_status()` shows `statements_running`, `statements_queued` and `statements_queued_total`; `0`: no limit |
| `skein_statement_queue_wait_ms` | `60000`  | How long a distributed statement waits for one of the `skein_max_statements` places of its node, at most until its `skein_query_timeout_ms` is up; then it fails with `this node runs N distributed statements at a time (skein_max_statements) ...; waited N ms`. `0`: it fails at once |
| `skein_max_subqueries`       | `0`         | Set on a node: sub-queries it runs at a time, further ones wait their turn (those whose workers exchange rows do not wait on the node: their statement asks all the nodes of the scan again, see `skein_admission_wait_ms`); `0`: no limit |
| `skein_max_stages`           | `0`         | Set on a node: stages of sub-queries whose workers exchange rows it runs at a time. A sub-query takes a place for each stage the node runs of it when it is prepared; a node without enough places left has its statement ask all the nodes of the scan again (`skein_admission_wait_ms`). `skein_cluster_status()` shows the places taken as `stages_running`; `0`: no limit |
| `skein_admission_wait_ms`    | `10000`     | How long a statement keeps asking the nodes of a scan again when one of them has no place for its sub-query (`skein_max_stages`, `skein_max_subqueries`), at most until its `skein_query_timeout_ms` is up; then it fails with `node ... is busy: ...; waited N ms`. `0`: it fails at once |
| `skein_connection_pool_size` | `64`        | Set on a node: the connections its sub-queries ran on that it keeps for the stages that start later, each reset to the node's own settings when it comes back; a node keeps none while it has no other connection open. `0` keeps none |
| `skein_stage_drivers`        | `2`         | Set on a node: the threads that drive the stages of the sub-queries it runs, however many sub-queries and stages there are. They start the plan of each stage, follow it while the database's threads run it (and run its tasks themselves where the database has no thread of its own), and deliver the end of its rows; a stage that waits for rows, for room or for runtime filters holds no thread. `skein_cluster_status()` shows them as `stage_driver_threads`; `0`: half of `threads`, at least one |
| `skein_query_history_size`  | `100`       | Distributed statements of this process that `skein_query_history()` keeps; `0` keeps none |
| `skein_wire_window_bytes`    | `8388608`   | Bytes of batches a sender on this node keeps in calls to one receiver that are not answered yet; a batch larger than this is sent by itself. Set on the node that sends |
| `skein_cascades_node_count`  | `0`         | Nodes the Cascades optimizer plans for, at most 256; `0`: the workers of the session |
| `skein_cascades_cost_config` | (empty)     | Cost coefficients of the Cascades optimizer as JSON (`network_weight`, `sequential_weight`, `exchange_fixed_overhead`, ...); a coefficient that is not given keeps its default (`exchange_fixed_overhead` is 3000: an exchange costs what reading about 100 KB does; see [Cost calibration](#cost-calibration)). With `exchange_fixed_overhead` at `0` an exchange costs nothing to start, and small statements run in stages too; the tests use that |
| `skein_cascades_task_limit`  | `0`         | Tasks one search of the Cascades optimizer may run before it gives up; `0`: the default |
| `skein_cascades_stat_hints`  | (empty)     | Table statistics the Cascades optimizer plans with, as JSON by table name: `cardinality`, `avg_row_bytes`, `column_bytes`, `distinct_keys`. For tests and for comparing plans; empty: what the scans report |
| `skein_force_shuffle_aggregation` | `false` | The Cascades optimizer only considers aggregations whose rows are spread over the nodes by the group keys |
| `skein_partial_aggregation_before_shuffle` | `true` | The Cascades optimizer considers aggregating on each node before the rows are shuffled |
| `skein_aggregation_pushdown` | `true`      | The Cascades optimizer considers a first stage of an aggregation below a join |
| `skein_broadcast_row_limit` | `15000000` | The Cascades optimizer shuffles a join with equality keys instead of broadcasting it when the side every node would keep is estimated at more rows than this, unless the other side is more than ten times what all nodes together would keep of it (in estimated bytes); `0`: no limit. It acts on estimates: a side that turns out larger than estimated is still broadcast, and spills |
| `skein_iceberg_distinct_counts` | `true`   | The Cascades optimizer plans with the distinct counts that the statistics file of an Iceberg snapshot has for its columns |
| `skein_iceberg_bucket_distribution` | `true` | Iceberg tables whose files are in the same buckets of a column (`bucket[N]` partition fields) are joined and grouped by that column without an exchange: a node reads whole buckets |
| `skein_iceberg_bucket_exchange` | `true` | With `skein_iceberg_bucket_distribution`: a table whose files are in buckets of a column is joined by that column with an input that is not in them, whose rows an exchange sends to the node that reads the files of their bucket |
| `skein_runtime_filter_cost`  | `false`     | The Cascades optimizer prices a join whose keys filter a scan below its probe side (`skein_runtime_filters`) with the rows the filter is estimated to drop: the share of the probe side's distinct keys that the build side does not have, taken off what those rows cost from the scan up to the join. `EXPLAIN` and `skein_cascades_last()` show `filter keeps=<share>` on such a join. An estimate that chooses between plans; it changes nothing about which filters run |
| `skein_parquet_value_spans`  | `true`      | Without counted distinct values, the Cascades optimizer takes a column of whole numbers or dates of Parquet files to have no more of them than lie between its least and largest value in the first file of the scan, see [The Cascades optimizer](#the-cascades-optimizer) |
| `skein_cte_stages`           | `true`      | The body of a materialized CTE runs in stages of the distributed scan that reads it, when all its readers are in one; `false`: its result is always gathered by this node, where its readers run |

## Nodes from etcd

`skein_cluster_nodes` is a list somebody keeps up to date on every node that starts statements. With
`skein_etcd_endpoints` the nodes keep it themselves: each registers in an etcd when it starts to listen, and each
reads from it which nodes there are.

```sql
SET GLOBAL skein_cluster_secret = '<shared by every node>';
SET GLOBAL skein_listen_address = '10.0.0.11';
SET GLOBAL skein_etcd_endpoints = 'etcd-1:2379,etcd-2:2379,etcd-3:2379';   -- after the other skein_etcd_* settings
SET GLOBAL skein_port = 47800;                                             -- registers 10.0.0.11:47800
```

- **What is written.** One key per node, `<skein_etcd_prefix><host:port>`, with the node's name and skein version
  as JSON, bound to a lease of `skein_etcd_ttl` seconds that the node keeps alive. A node whose database is closed
  revokes the lease, and its key is gone at once; one that is killed, or cut off from etcd, is gone when the lease
  runs out. The address is the one the node listens on, so `skein_listen_address` has to be one the other nodes
  reach: a node that listens on `0.0.0.0` is not registered, and its status says so.
- **What is read.** Every process with the endpoints set reads the keys under the prefix, keeps the result, and
  watches them: etcd tells it when a key is written or goes away, and it reads them again at once. A statement
  of a session whose `skein_cluster_nodes` is empty runs on those nodes; a session that sets
  `skein_cluster_nodes` uses its list, as before. A node that joins is used by the statements that start after
  that read, one that left is no longer asked.
- **When the watch is down.** A watch that breaks (etcd restarted, the connection is gone) is opened again
  within two seconds, after the keys were read, so nothing that changed meanwhile is missed. Until it is back
  the process reads the keys as it would without a watch: three times in `skein_etcd_ttl` seconds, every two
  seconds at least. A watch that heard nothing for a minute is opened again in the same way, which is what
  finds a connection that died without a word. `watching` of `skein_etcd_status()` says which of the two it is.
- **etcd is not asked when a statement runs.** While etcd cannot be reached the nodes stay as they were last read
  and statements go on; a node of that list that is gone meanwhile is left out as any node that does not answer
  is. A node keeps trying, and registers again once etcd is back, also when etcd lost its lease or its key
  meanwhile. A process that has not reached etcd since it started knows no node, and its statements run on it
  alone (`skein_require_distributed` makes them fail instead).
- **Being registered is not being used.** A statement still asks each node before it starts and leaves out the
  ones that do not answer or run another build, and nodes still prove themselves to each other with
  `skein_cluster_secret` and, when set, their certificates. Whoever can write under the prefix can make
  statements try an address, not make them trust it. Without TLS between the nodes that is not enough, see
  [TLS between nodes](#tls-between-nodes); give the etcd user rights to the prefix only.
- **Order of the settings.** `skein_etcd_endpoints` reads the other `skein_etcd_*` settings when it is set, and
  they refuse to change while it is (`... has to be set before skein_etcd_endpoints`). The endpoints may be set
  before or after `skein_port`. Setting them does not fail when etcd cannot be reached, so that a node starts
  while etcd is away.

`skein_etcd_status()` is one row while the endpoints are set: the `endpoint` that answered last, the `prefix`,
the `address` this process registers as (NULL while it does not listen), whether its key is in etcd
(`registered`), its `lease_id`, the number of `members` it knows, when it last read them (`last_refresh`, NULL
before the first time; while etcd is watched that is when they last changed, or a minute ago at most), whether
etcd tells it of changes (`watching`, of the nodes and of the configuration when it has one) and the `error` of
its last round with etcd, or why etcd is not watched (NULL when all is well).
`skein_cluster_members()` lists the nodes as they were last read: `address`, `node_id`, `skein_version`, `self`
for this process, whether the node is `draining`, and what it says of the configuration it applied:
`config_generation` and the number of keys that failed on it, `config_failed` (both NULL for a node that reads
none). Every node writes that into its key, so any of them shows whether a change is applied everywhere.
`skein_cluster_status()` asks each of them, as it asks the nodes of a list.

```sql
SELECT registered, members, watching, last_refresh, error FROM skein_etcd_status();
FROM skein_cluster_members();
```

### Taking a node out

`CALL skein_drain()` on a node makes it say that it takes no new statements of the other nodes, and waits until
the sub-queries it runs for them have ended (`timeout_ms`, 60000 by default). The others hear of it at once: those
that read the nodes from etcd by its key, which they watch, and those with a `skein_cluster_nodes` list when they
ask the node before a statement, where it shows in `skipped_nodes`. What the node runs goes on, and so do the
statements of its own clients; the row that comes back says how many `subqueries` and `statements` were left when
it returned. Stop the node after that: nothing fails because it went. `CALL skein_undrain()` takes it back.
`skein_cluster_members()` shows `draining` for every node, and the counter `draining` of `skein_cluster_status()`
is 1 for one that is. The container's entrypoint drains before it stops, for `SKEIN_DRAIN_MS` (5000) at most.

## Configuration from etcd

With `skein_etcd_config_prefix` set before the endpoints, every node takes the configuration of the cluster from
etcd: what a statement sees, whichever node starts it, is the same.

```sql
SET GLOBAL skein_node_id = 'node-11';                        -- picks this node's overrides
SET GLOBAL skein_etcd_config_prefix = '/skein/config/';
SET GLOBAL skein_etcd_config_cache = '/var/lib/skein/config.json';
SET GLOBAL skein_etcd_endpoints = 'etcd-1:2379,etcd-2:2379';  -- reads and applies it before it returns
SET GLOBAL skein_port = 47800;                                -- serves once it is configured
```

Each key under the prefix says what one thing is to be, as JSON:

| Key | Value | What the node does |
| --- | --- | --- |
| `settings/<name>` | `{"value": "128"}` (a string, number or boolean) | `SET GLOBAL`; removed: `RESET GLOBAL` |
| `node/<skein_node_id>/settings/<name>` | the same | the same, on that node only, instead of `settings/<name>` |
| `extensions/<name>` | `{}` | `LOAD` (it is not installed: put it in the node's image). Removed: stays loaded until the node restarts |
| `secrets/<name>` | `{"type": "s3", "options": {"key_id": "${env:S3_KEY}", "secret": "${file:/run/secrets/s3}", "endpoint": "minio:9000"}}` | `CREATE OR REPLACE SECRET`; removed: `DROP SECRET` |
| `catalogs/<name>` | `{"path": "warehouse", "options": {"type": "iceberg", "endpoint": "http://rest:8181"}}` | `ATTACH`; changed: `DETACH` and `ATTACH`; removed: `DETACH` |
| `objects/<schema>.<name>` | `{"sql": "CREATE VIEW orders AS FROM lake.sales.orders"}` | the `CREATE VIEW` or `CREATE MACRO` as `CREATE OR REPLACE`; removed: `DROP` |
| `generation` | any text, written with every change | what the nodes watch |

- **A change is one transaction that also writes `generation`.** Nodes watch `generation`: etcd tells them
  when it was written, and they read the whole prefix at that revision, so that they never see half of a change
  and follow one at once. While the watch is down (see [above](#nodes-from-etcd)) they read `generation` every
  `skein_etcd_config_poll_ms` instead. A key written without `generation` is seen at the next change. The statements
  and functions [below](#writing-the-configuration) write that transaction; with `etcdctl`:
  `etcdctl txn` with the key's `put` and a `put /skein/config/generation <n>` in its success branch.
- **Only what differs is done.** A node keeps what it applied, and at each change applies the keys that are new or
  changed and undoes those that were removed: the views and macros first, then catalogs, secrets, settings. A
  node that starts goes the same way. A view that reads another is created after it, whatever the order of their
  keys. In-flight statements are not affected: a statement keeps the definitions and settings it was planned
  with, and `DETACH` does not stop a statement that reads the catalog. Between the `DETACH` and `ATTACH` of a
  changed catalog, a statement that starts fails because the catalog is not there.
- **A key that fails fails alone.** It is reported in `skein_config_items()` and tried again after 1, 2, 4 ... up
  to 60 seconds, or at once when it changes; every other key is applied. A view over a catalog that cannot be
  reached is created once it can be.
- **What etcd cannot set.** What a node needs to reach etcd and the other nodes, and what limits what etcd may do
  to it, is set where the node starts: `skein_port`, `skein_listen_address`, `skein_node_id`,
  `skein_cluster_secret`, `skein_tls_*`, `skein_etcd_*` and `skein_config_*`. Such a key fails. Objects are views
  and macros of the default database, not temporary; any other statement under `objects/` fails.
- **Credentials stay on the nodes.** A value of a secret's or a catalog's option of the form `${env:NAME}` or
  `${file:/path}` is resolved on each node (a file's trailing newline is dropped). A secret whose option that
  DuckDB redacts (a key, a token) is written in etcd as it is fails and is dropped, unless the node sets
  `skein_config_inline_secrets`. `skein_config()` shows `***` for every option of a secret that is not a reference.
  Whoever can write under the prefix runs SQL on every node: give the nodes' etcd user read access to it only.
- **Settings changed on a node.** `SET GLOBAL` of a setting of the configuration on one node is reported as
  `drift` (or set back, with `skein_config_drift = 'correct'`). A session's own `SET` is that session's, as
  always.
- **etcd away.** A node keeps what it applied and goes on asking. One that starts while etcd cannot be reached applies
  `skein_etcd_config_cache`, which every read from etcd rewrites; without one it starts with nothing of the
  configuration and applies it once etcd answers.

`skein_config()` lists the configuration last read, a row per key. `skein_config_status()` is one row: the
`prefix`, the `source` of what was applied (`etcd` or `cache`), its `generation`, `last_poll`, `last_change`, the
number of `items` and of those `failed`, `pending_restart` and in `drift`, and the `error` of the last poll.
`last_poll` is when etcd was last asked for the generation, which while it is watched is when it last changed.
`skein_config_items()` has a row per key: its `state` (`applied`, `failed`, `overridden` by this node's own key,
`pending_restart`, `drift`), the `generation` it was last applied at, `applied_at` and `error`.

```sql
SELECT generation, failed, error FROM skein_config_status();
SELECT key, state, error FROM skein_config_items() WHERE state <> 'applied';
```

### Writing the configuration

A statement with `ON CLUSTER` after the name of what it creates or drops is not run on this node: it becomes the
key of the configuration that says so, written with the next `generation` in one transaction, and the statement
returns when every node applied it.

```sql
CREATE OR REPLACE VIEW orders ON CLUSTER AS FROM lake.sales.orders;
CREATE OR REPLACE MACRO cents(x) ON CLUSTER AS x * 100;
CREATE OR REPLACE SECRET lake ON CLUSTER (TYPE s3, KEY_ID '${env:S3_KEY}', SECRET '${env:S3_SECRET}');
ATTACH 'warehouse' AS lake ON CLUSTER (TYPE iceberg, ENDPOINT 'http://rest:8181');
LOAD spatial ON CLUSTER;
DROP VIEW orders ON CLUSTER;      -- also DROP MACRO, DROP SECRET, DETACH
CALL skein_on_cluster('CREATE OR REPLACE VIEW orders AS FROM lake.sales.orders');   -- the same, as a function

CALL skein_config_set('skein_max_statements', '128');              -- a setting, for every node
CALL skein_config_set('memory_limit', '48GB', node := 'node-3');   -- for one node
CALL skein_config_reset('skein_max_statements');

SELECT skein_config_export();                                      -- the whole configuration as JSON
CALL skein_config_import('<json>', expect := '41');                -- replaces all of it, in one transaction
```

- **What `ON CLUSTER` takes.** `CREATE` and `DROP` of a view, a macro and a secret, `ATTACH`, `DETACH` and `LOAD`:
  what every node keeps for itself. A table of a catalog is created once, without it, and is there for every
  node. A setting is written with `skein_config_set`. Options are written as they are (a string, a number, a
  boolean, a list of strings), not computed.
- **What comes back.** A row per registered node: `node`, `address`, `status`, `error` and the `generation` that
  was written. A node tells in its key in etcd which generation it applied, so the statement hears of it at
  once. It fails, naming the nodes, when one of them could not apply the change (`failed`), did not get to it
  within `skein_on_cluster_timeout_ms` (`timeout`) or reads no configuration (`unconfigured`). The change is
  written all the same: a node applies it when it can, and a node that joins later starts with it. Take it back
  with the `DROP`.
- **What is checked first.** A view or a macro is created on this node in a transaction that is rolled back; when
  that fails, nothing is written. A setting has to be one this node knows and take the value. Whether a secret
  or a catalog works is what the nodes say.
- **`expect`.** `skein_config_set`, `skein_config_reset` and `skein_config_import` return the generation they
  wrote. With `expect := '<generation>'` they write only when that is still the current one, so that of two
  people who change the configuration at once the second is told. An import deletes every key that is not in
  it; `skein_config_export()` shows `***` for an option of a secret that DuckDB holds to be secret and that is no
  reference, and an import refuses that.
- **Who may write.** etcd is written as the user of the session's secret of type `skein_etcd`
  (`CREATE SECRET (TYPE skein_etcd, USER '...', PASSWORD '...')`), so that reaching a node is not being allowed
  to change the cluster: give the nodes' own etcd user read access to the prefix only. A node that reaches etcd
  without a user writes without one too.

## TLS between nodes

Without the three `skein_tls_*` settings the nodes talk to each other in clear text and know each other by
`skein_cluster_secret` alone. That is enough on a network nobody else can read. On any other network turn TLS on:
a node that listens on an address other than a loopback one without it writes a warning to DuckDB's log.

Every node, and every client that sends statements to the cluster from a process of its own, needs a certificate
of one CA that is the cluster's own:

```bash
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -pkeyopt ec_param_enc:named_curve -nodes -days 3650 -subj "/CN=skein cluster CA" \
  -addext "basicConstraints=critical,CA:TRUE" -keyout ca.key -out ca.pem
# for each node (the name is not checked; it tells the certificates apart)
openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -pkeyopt ec_param_enc:named_curve -nodes -subj "/CN=node1" -keyout node1.key -out node1.csr
openssl x509 -req -sha256 -in node1.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 365 -out node1.pem
```

```sql
SET GLOBAL skein_tls_cert_file = '/etc/skein/node1.pem';
SET GLOBAL skein_tls_key_file = '/etc/skein/node1.key';
SET GLOBAL skein_tls_ca_file = '/etc/skein/ca.pem';
SET GLOBAL skein_cluster_secret = '...';
SET GLOBAL skein_port = 47800;
```

- A session that reaches the cluster through Quack needs none of this: the node it is attached to is the initiator,
  and that node has the files.
- `skein_cluster_secret` stays in use: a peer needs a certificate of the CA and the secret.
- A certificate that expires stops new connections to and from its node, not the ones that are open. To replace
  it, write the new files and set the settings again (or restart the node): the listener of a running node keeps
  the certificate it started with, its calls to other nodes use the new one from the next connection on.
- The three settings go before `skein_port`. A node that listens without TLS already refuses them
  (`... has to be set before skein_port: this node listens without TLS already`): it would call the other nodes
  with TLS and still be called without, and the calls back to it would fail.
- To turn TLS on in a running cluster, restart every node with the settings: a node with TLS and one without do
  not reach each other, so a statement uses the nodes that are like its initiator and leaves the others out, as
  it does with nodes of another build.
- There is no list of revoked certificates. To shut a node out, replace the CA, or the secret.

## What a session has that workers do not

A worker is another DuckDB process of the same build. It takes over the settings, secrets and loaded extensions
of the initiator's session with every sub-query, and nothing else. What a statement uses beyond that is handled
as follows; `skein_last_cuts()` shows the reason whenever a statement runs on the initiator.

| The statement uses | What happens |
| --- | --- |
| A temporary table, a table of the local database or of another attached database, a single file read with `read_csv` / `read_parquet` | It is read on the initiator, and what is between it and the top of the plan runs there too. A join with it runs on the rows the workers return, and its keys still reach the distributed scan as a runtime filter |
| A macro (`CREATE MACRO`), scalar or table | Expanded when the statement is bound; workers run what it expands to |
| A type of the session (`CREATE TYPE ... AS ENUM`) | Travels inside the sub-plan |
| `getvariable(...)`, `current_setting(...)`, a prepared statement parameter, `now()` | Replaced by its value in this query before the sub-plan leaves; a statement with a parameter that cannot be replaced runs on the initiator |
| A sequence (`nextval`) and other functions that read the state of the session | The statement runs on the initiator |
| A function a client registered (a Python or C UDF) | The statement runs on the initiator, with the note `... (a function registered in this session, which workers do not have)`. Register nothing on the nodes: a node cannot tell whether its function of that name is the same one |
| An extension the session loaded | Every node loads it for the sub-query. A node that does not have it fails the statement: install the extension on every node, or run the statement in a session that has not loaded it |
| A setting (`SET ...`) | Sent to the workers, except those that describe the node itself (threads, memory, paths, `skein_*`); `skein_session_settings()` lists what is sent |
| A table at a path of the initiator's file system | Every node opens the files itself, so the path must exist on every node (a shared mount). Otherwise the statement fails with the node's error and a hint that says so. Workers of this process (`skein_local_workers`) read what the session reads |

## Introspection

`EXPLAIN` shows where a statement is distributed: a `SKEIN_GATHER` stands where the workers' part of the plan was,
and says on how many workers it runs, on which table, and the workers' sub-plan, an operator per line under a `↳`
indented by its depth. When the workers exchange rows, the sub-plan is shown stage by stage: a line `Stage <n>`
says where the stage runs (`SOURCE`: a stage that scans, its tasks reading splits; `FIXED`: a stage that only
reads other stages; `SINGLE on <node>`: one task on one node) and in how many tasks (`FIXED x3`, `tasks=3`: a task
on each worker, the `skein_local_workers` and the nodes of `skein_cluster_nodes`, at most `skein_max_nodes` of
them; the scan runs in fewer when a node does not answer, `skein_last_report()` has what it ran in), the
exchanges it reads (`reads exchange <e> (HASH of <keys>) from stage <i>`: of the rows stage `i` writes, those whose
keys hash to the task) and those it writes (`writes exchange <e> (HASH of <keys>) to stage <m>`, or
`writes exchange <e> (GATHER) to the initiator` for the last stage), and the operators of the stage follow.
Everything above the gather runs on the initiator. `EXPLAIN` also returns the plan the optimizer chose, see
[The Cascades optimizer](#the-cascades-optimizer). `EXPLAIN ANALYZE`
adds the splits handed out and, per worker, its splits with their bytes, the rows and bytes it returned and how
long it ran, and when the workers exchange rows, for each stage the rows the worker sent on and the rows it read
(`shuffled stage 0 <out> out / <in> in, stage 1 <out> out / <in> in`). The functions below give the same as tables,
and the reasons behind the plan.

DuckDB's progress bar (`enable_progress_bar`, and `query_progress()` of the clients that have it) follows a
distributed scan by the rows the workers have read, out of the rows of all its splits. A worker counts a split once
it has read it to its end, and reports what it read at most every 100 ms. Until every split is listed, the total is
the number of rows of the snapshot, so a scan that prunes most files moves slowly at first and jumps when the
listing ends. The splits of `read_parquet` and `read_csv` do not say how many rows they have: their progress goes by
the bytes of the files read, out of those of all files listed so far. What a worker reads of the small side of a
join it runs counts for the worker, not for the progress of the scan.

`skein_cluster_status()` reports reachability, the build (`skein_version`, `duckdb_version`, `duckdb_build`, and
`same_build`: whether it is the build of this node) and counters per node (sub-queries, split requests
and how long they waited, credentials renewed through the initiator, time scan threads waited for a split (from when one had nothing to read until it ran again, so the wait for a free thread once a split arrived is in it), the batches of rows it sent with their chunks and bytes
(`data_batches`, `data_chunks`, `data_compressed_batches`, `data_raw_bytes`, `data_wire_bytes`) and the time spent
serializing and compressing them (`data_serialize_us`, `data_compress_us`), and for sub-queries whose workers exchange rows the
rows sent and read since the node started (`exchange_rows_out`, `exchange_rows_in`), the most stages of such
sub-queries the node drove at once (`stage_threads_peak`), and the threads that drive them (`stage_driver_threads`,
see `skein_stage_drivers`), the places for stages its sub-queries hold now (`stages_running`, see `skein_max_stages`)
and how often its statements asked the nodes of a scan again for places (`admission_retries`)), `skein_last_scans()` reports
what each worker did in the session's last distributed query, a row per worker and stage (`stage`, as `EXPLAIN`
numbers them; a scan whose workers exchange nothing has one stage, `0`, and a node that was left out has one row).
What is not of a stage is said once per worker: the splits and what was read of them with the stage that scans
them, `rows` and `bytes` with the last stage, which returns them; `elapsed_us` is that of the worker's sub-query
in each of its rows. `exchange_rows_out` and `exchange_rows_in`: the rows the stage sent to the stage that reads
it and the rows it read from the stages before it, on that worker; 0 for a scan without an exchange and for a
worker that did not end in order. `exchange_bytes_out`: the bytes of the rows the stage sent on, as the
in-memory size of their chunks (the same measure as `bytes`); 0 for the last stage. A stage that writes several
exchanges counts a row once per exchange. `spill_bytes`: of such a stage, what of its rows waited for a slow reader
in the buffer manager (past `skein_multicast_memory_bytes`), which writes it to `temp_directory` when memory runs
short; of every stage, with what its operators wrote to `temp_directory` on the worker (0 for a worker that did not
end in order). `peak_memory_bytes`: the most the statement held on the worker's node until the worker's sub-query
ended, the same on each of its rows: the buffers of the operators of every stage the node ran for it, of all its
scans together, and the rows skein held for it there (received from other workers, or held for slow readers);
sampled every few milliseconds while the stages run, so a peak shorter than that can be missed. 0 for a worker that
did not end in order. `read_rows` and `read_bytes`:
what it read of the splits it read to their end, including those of the small side of a join it runs. The rows
are those of the files before deletes and filters: as the manifest counts them for an Iceberg table, as the row
groups of the Parquet files hold them, and as the reader returned them for a CSV file. The bytes are the sizes of
the splits. `scan_rows_out`: the rows the scans returned of those splits, after deletes and the filters pushed
into the scan; below `read_rows` when a filter drops rows. A split the worker was stopped in, by a `LIMIT` or a
cancel, does not count. `filter_wait_us`: of a stage that starts after the runtime filters of another
(`skein_runtime_filter_wait_ms`), how long it waited from the start of the workers until the initiator let it run,
the same on every worker; 0 for the other stages. Such a stage is let run with what the stage that sends the
build side collected of its keys, all its tasks together: their range and, up to `dynamic_or_filter_threshold`
distinct values, the values themselves. The initiator lists the splits of the stage's scan with them, leaving out
the files they exclude (by their partition or name; an Iceberg table by its manifests), and the workers filter the
rows of the scan with them; a build side without rows leaves the scan no split. `runtime_filters` counts the
columns so filtered too, and `filter_pruned_splits` is the splits of a scan of files they left out, the same on
every worker of the stage. A stage let run without its filters, because the wait was over first, still gets them
once the build side has ended: the initiator lists the splits again with them and no longer hands out those of the
files they exclude that it has not handed out yet. `late_filter_pruned_splits` is the splits so left out;
`filter_pruned_splits` counts them too. The workers that run the stage get the filters as well, and so does a
stage a worker started by itself because its own wait for the initiator (twice `skein_runtime_filter_wait_ms`)
was over first, from the release that comes after: every split the scan opens from then on is read with them. The
row groups of a Parquet file their statistics rule out (the minimum and maximum of integer and date columns) are
not read and do not count in `read_rows`, and the rows of the others are filtered. `late_filter_splits` is the
splits a worker opened so. `filter_degraded` says why a filter of such a stage was used with less than its tasks
collected, one reason per filter, joined with `,` (NULL when none was): `in-overflow`, the keys had more distinct
values than `dynamic_or_filter_threshold` and only their range was used; `task-unreadable`, what a task collected
could not be read and the filter let every row through. `start_connect_us`, `start_session_us`, `start_plan_us`,
`start_join_filter_us`, `start_physical_us` and `start_exec_us` are how long starting the stage on the worker took,
step by step: getting its connection (see `skein_connection_pool_size`), applying the initiator's settings, decoding
its plan, adding the filters of its own joins, planning it physically, and setting up its executor; NULL for a
stage the worker did not run and for a worker that did not end in order. `stopped` is true for a stage that ended
before it was through because no reader needed its rows any more: every task of the stages that read it ended
before it had read all of its inputs (a `LIMIT` of it was full), or the initiator's reader stopped early, which
stops every stage that has not ended; such a stage is no failure, and what it sent is only part of its rows.
`topn_filter_splits` is for a stage whose `ORDER BY ... LIMIT` runs in the stage that scans the table and orders
first by a column of that scan (a join with a small side between them, say): each task reports
the bound of the rows it holds (its n-th row) to the initiator as it gets tighter, the initiator sends the tightest
bound of any task back to all of them, and their scan filters the splits it opens from then on by it; Parquet row
groups the bound rules out by their statistics (integer and date columns) are not read. It counts the splits of the
worker opened with such a bound; 0 for any other stage, among them a scan with `ORDER BY ... LIMIT` by itself.
`skein_last_cuts()` reports what the planner made of the last statement: the plan it chose, in rows whose `kind`
begins with `cascades-` (see [The Cascades optimizer](#the-cascades-optimizer)), why the statement runs on this
node when it does (`no-cut`), which order-dependent constructs it found (`order-dependent`), which tables of an
attached catalog it distributed (`catalog-scan`)
or left to this node (`no-catalog-scan`, with the reason), the same for scans by location (`file-scan`,
`no-file-scan`) and whether the workers write the files of a `COPY` (`copy`, or `no-copy` with the reason), and `skein_session_settings()` lists the settings of this session
that workers take over.

`skein_last_report()` is the execution report of the last statement, a row per distributed scan: the workers'
sub-plan
(stage by stage when the workers exchange rows, each under a line `Stage <n>, ...:` that says where it ran, in how many tasks (`FIXED x3`), and the exchanges it read and wrote, as in `EXPLAIN`), the nodes that took part and those that were left out, the splits handed out with the rows and
bytes their files hold, the rows and bytes the workers returned (`returned_ratio` near 1 means the workers return
most of what they read and the initiator does most of the work; see `skein_fallback`), and the time spent planning,
starting the sub-queries, until the first rows and in all, and what the workers read (`read_rows`, `read_bytes`,
as in `skein_last_scans()`), and the splits the runtime filters of its stages left out (`filter_pruned_splits`,
of which `late_filter_pruned_splits` once their stage ran without them, as in `skein_last_scans()`). The tables a statement read on this node are one row
with `mode = 'local'`, their names in `table_location` and the reason: the only row when nothing of the statement
was distributed, a row after those of its distributed scans otherwise.

A statement that reads a table on this node without the session having asked for that (`skein_fallback`,
`skein_order_dependent`, `skein_distribute_catalog_tables`, `skein_distribute_files`) also writes a warning to DuckDB's log, which the
DuckDB shell prints: `skein: lake.sales.orders is read on this node: ...`. Other clients read it from
`duckdb_logs` after `CALL enable_logging(level = 'warning')`. `skein_require_distributed` turns it into an
error.

## Running statements and metrics

`skein_running_statements()` lists the distributed statements of this process that have not ended, across its
sessions, oldest first: `statement_id` (the id its sub-queries carry on the nodes), `connection_id`, `started`,
`elapsed_us`, `state` (`queued` while it waits for one of the node's `skein_max_statements` places, `running` from
then on), `query`, the scans of it that started (`scans`) and of those the ones that have not ended
(`scans_running`), and what its workers read to the end so far (`read_rows`, `read_bytes`, as in
`skein_last_scans()`). A statement is listed from the moment it sets up its first distributed scan until it ends;
statements that distribute nothing are not listed. The list is the process's own: ask the node the statement was
sent to. Through Quack that is `FROM skein.query('FROM skein_running_statements()')`.

`skein_cancel_statement(statement_id)` stops such a statement the way its own client would: the statement fails
with `INTERRUPT Error`, its sub-queries on the nodes are cancelled, and its session goes on. It returns `true`
when the statement was told to stop and `false` when no statement of that id runs here (any more). Any session of
the node may call it, for any statement: whoever can send statements to a node can stop the others'.

```sql
SELECT statement_id, elapsed_us / 1e6 AS seconds, read_bytes, query FROM skein_running_statements();
SELECT skein_cancel_statement('<statement_id>');
```

`skein_metrics()` is what this process counts, a row per number: `name`, `kind` (`counter`: only grows while the
process lives; `gauge`: a state), `value` and `description`. The names are those a Prometheus exporter that runs
SQL can use as they are:

- `skein_initiator_*`: the statements this process ran as their initiator. How many run and wait now and how long
  the oldest has been there, how many ended and how many of them failed, and the sums of their time, of what their
  workers read and returned, and of what they spilled. These count every statement, also the ones
  `skein_query_history()` no longer keeps.
- `skein_node_listening`, and when it is 1 (`skein_port` is set) `skein_node_*`: the counters of this node in
  `skein_cluster_status()`, under the same names (`skein_node_running`, `skein_node_completed_total`, ...).

It reads memory of the process only and calls no other node, so it answers while the node is busy; it still needs
a thread of the node to run. An exporter asks every node for its own.

## Query history and log

`skein_query_history()` lists the distributed statements this process ran last, across its sessions, oldest
first: `id`, `connection_id`, when it `started`, `elapsed_us`, `status` (`ok` or `error`) and `error`, the `query`
text, `modes` (one per distributed scan), the number of `scans`, the most `nodes` a scan
ran on and the `skipped_nodes`, and what its scans read and returned in all (`splits`, `split_bytes`,
`returned_rows`, `returned_bytes`, and `read_rows`, `read_bytes` as in `skein_last_scans()`), the most it held on one node
(`peak_memory_bytes`) and what its stages wrote to `temp_directory` on all of them (`spill_bytes`), as in
`skein_last_scans()`. A statement is listed once it has ended; one that was not distributed is not
listed. `skein_query_history_size` (default `100`) is how many are kept, in memory only; `0` keeps none.

Each of these statements is also written to DuckDB's log at level `info`, as `skein query ` followed by one line
of JSON with the same fields. `CALL enable_logging(level = 'info', storage = 'file', storage_path = '...')`
sends the log to a file a log collector can read; `duckdb_logs` reads it back.

## Files read by location

With `skein_distribute_files`, `read_parquet` or `read_csv` of several files (`parquet_scan`, `read_csv_auto`,
or the files written as a table name) is a distributed scan with one split per file. The scan stays in the plan
as DuckDB bound it, so the files are listed once, on the initiator, and pruned with the partition columns as they
are without skein; what is left when the statement is planned is handed out.

How the files are pruned and split:

- **Partition columns.** The filters of the statement on hive partition columns remove files before the plan is
  cut. The keys of a join that runs on the initiator do the same once they are known (a runtime filter on a
  partition column), as they do in DuckDB's own scan; `skein_last_scans()` then shows fewer splits than the scan
  has files. DuckDB gives a CSV scan no such filter, with or without skein.
- **Statistics of the files.** The initiator does not open the files, so none is left out by the minimum and
  maximum of its columns. The worker that gets a Parquet file reads its footer and skips the row groups the
  filters exclude, which for a file they exclude altogether is every one of them.
- **Large Parquet files.** A file larger than `skein_split_max_bytes` goes out as several splits, each a share
  of its rows; the worker reads the row groups that begin in that share, so each row group is read once,
  whichever nodes the pieces go to. The size of a file is what listing the files told; a file whose size is not
  known is one split. A CSV file is always one split, read by the threads of one worker.

A worker reads a Parquet file with DuckDB's Parquet reader and the options of the statement, under the columns
and types the scan was bound to on the initiator (the reader's `bound_schema`), so a file whose columns differ
from those of the first file is read as it is on one node.

A CSV scan gets its columns and its dialect from the first files of the list (`files_to_sniff`, 10 by default).
Each worker reads those files the same way once per statement, and then reads each file it is handed as DuckDB
reads the other files of the scan: with the dialect found for the scan where the file fits it, with the file's
own otherwise. The files the scan sampled must still be there when the workers start. A cast DuckDB moves into
the CSV reader (`SELECT v::INTEGER FROM read_csv(..., ignore_errors = true)`) is applied by the workers' readers
too.

These scans stay on this node, with a `no-file-scan` note in `skein_last_cuts()`:

- `union_by_name`, or `maximum_sample_files` of `read_parquet`: the schema is combined from several files;
- `read_csv` whose schema was read from more than 100 files (`files_to_sniff`), or with `store_rejects`,
  `rejects_table` or `rejects_scan`: the rejected rows go to tables of this session;
- `schema` (columns by field id) and `encryption_config` (the keys are in this session);
- a virtual column (`filename` without the `filename` option, `file_row_number` without `file_row_number`,
  `file_index`), `WITH ORDINALITY`, a sampled scan;
- files in several buckets, or a file opened with a secret it names.

A scan of a single file is left alone, without a note: one worker would read it. `iceberg_scan('<location>')` becomes
`iceberg_cluster('<location>')` and stays on this node when it reads a virtual column or uses an option other than
the snapshot and version options.

## The Cascades optimizer

skein plans each statement that reads something of the cluster with a cost-based search over the plan DuckDB
optimized (a Cascades optimizer, `src/cascades/`), and the statement runs as the plan the
search chose: what is between two exchanges of that plan is a stage, run by a task on every worker or by one task
as the plan has it, and what is above the last gather runs on this node. The search decides by cost where the
exchanges go, and whether the statement is distributed at all: a statement over little data runs on this node,
because an exchange costs more to start than it saves. No setting turns a kind of exchange on or off.

- A shuffle is a `HASH` exchange (a key that is computed, or compared as another type, is a column that the
  stage below adds), a broadcast `BROADCAST`, a gather `GATHER`, a scatter without keys `ROUND_ROBIN`: each task
  hands its chunks to the tasks above in turn. Rows with equal keys of a `HASH` exchange meet in one task, which
  joins them or finishes their groups. A stage that reads two tables whose splits the workers share, or
  one and what a shuffle brings, gets each table from a stage of its own through a `FORWARD` exchange.
- A task that reads a `BROADCAST` keeps all of it, whatever its size: the join that builds on it spills to
  `temp_directory` under the node's memory limits, so a side the optimizer took for smaller makes the statement
  slower and does not fail it. A task that waits for a runtime filter of that side takes up to 2 GiB of it meanwhile
  (`EXPLAIN` shows it with the exchange: `BROADCAST, 2147483648 bytes held by a task that waits`); of a larger
  side the rest is sent once the task runs, which is when `skein_runtime_filter_wait_ms` has passed.
- `INTERSECT` and `EXCEPT`, with `ALL` or without, run on the workers with every input hashed on all its columns:
  equal rows of all inputs, NULLs and copies too, are with one task, whose set operation over its share is its
  share of the result (`cascades-intersectorexcept` in `skein_last_cuts()`, with `{N nodes, ...}`). The result of
  one is hashed as the next one needs it, so `a INTERSECT b EXCEPT c` shuffles each input once. Not when a column
  compares by a collation (equal values may differ in their bytes and hash to two tasks) or is of another type
  in one input than in the result: the set operation then runs on one node. The inputs are not deduplicated
  before the shuffle.
- The joins DuckDB makes of sub-queries. A `MARK` join (`IN`, `NOT IN`, `EXISTS` where its value is needed; an
  `IN` list of constants is one over a table of constants) and a `SINGLE` join (a scalar sub-query) keep every
  left row, so the left side may be split while every node has the whole right side (`Broadcast HashJoin MARK`).
  They are shuffled by their keys (`Shuffle HashJoin MARK`, `Shuffle HashJoin SINGLE`) when all that decides
  about a left row has its keys: a `SINGLE` join by its `=` and `IS NOT DISTINCT FROM` conditions (the second
  match that makes the statement fail is with the task of the first), a `MARK` join only when every condition
  is `IS NOT DISTINCT FROM`, as for the columns of a correlated sub-query. With `=`, whether a left row without
  a match is FALSE or NULL depends on whether any row of the sub-query has a NULL, wherever it is: such a join
  (`IN`, `NOT IN`) is never shuffled. DuckDB plans no DELIM join any more: a correlated sub-query reads the
  outer rows from a materialized CTE (`__duckdb_delim_N`) through ordinary joins, which are planned like any
  other, the CTE as below.
- Runtime filters are given to the plan once it is chosen, so the search prices a scan as if it returned all its
  rows. With `skein_runtime_filter_cost` a join that DuckDB linked to a scan below its probe side is priced with
  the filter: it keeps `distinct keys of the build side / distinct keys of the probe side` of the rows, and what
  the others would have cost on the way from the scan to the join (the scan, the steps and exchanges between, the
  probes), less putting the build side's keys into the filter, comes off the cost of the join's subtree. Two
  joins that filter one scan take their shares one after the other. No filter is priced for a join whose inputs
  the search swapped, when the scan is not below the probe side in the plan (a CTE or an aggregate of computed
  keys is between), when the build side is neither brought by an exchange nor read whole by every task, or when
  an exchange brings more rows than a bloom filter of `skein_runtime_filter_bloom_max_bytes` holds (or than
  `skein_runtime_filter_max_build_rows`). Off by default: the estimate takes the whole cost of the scan for the
  rows it drops, which is right when files are pruned and too much when only rows are.
- A table of this database or another table function can only be read by this node. When the first plan has
  such a leaf in a stage, the statement is searched once more with no exchange allowed above it (`researched`
  and `researched_for` in `skein_cascades_last()`), and what is on the way from it to the root runs here.
- The body of a materialized CTE (one that DuckDB materializes: written `MATERIALIZED` or read more than once, the CTE it makes
  of the outer rows of a correlated sub-query, that of grouping sets) is planned on its own, before its readers,
  which are planned with its rows where its plan leaves them: on as many nodes, hashed by the same columns. The
  body is searched for its result on one node and for its result left on the nodes, and the cheaper of the two is
  the one its readers see (the first pays for a gather of all its rows, which a body in stages never does). When
  the chosen plan has every reader in one distributed scan, the body runs in stages of that scan, and its last
  stage writes an exchange for each reader (`cascades-cte` in `skein_last_cuts()`): a `FORWARD`, a task to the
  task of its node, for a reader that takes the rows as they are, or the exchange the plan has above the reader
  (a shuffle by its join keys, a broadcast, a gather into a stage of one task). Nothing of the CTE comes to this
  node then. A stage with several readers is stopped early only when all of them have ended. When the readers
  are not in one scan (two scalar sub-queries, each gathered on its own; a reader in a stage and another on this
  node), the statement is searched again with the result of that CTE on this node (`researched_for`: `the
  readers of a CTE were not in one distributed scan`), as with `skein_cte_stages = false`: the body's stages
  are gathered here, and the readers and what is above them run here. A CTE that all its readers read on this
  node is gathered once, without a second search.
  The cost of a body is counted in its own search and not in that of its readers, each of which pays for the
  exchange above it as if it were the only one; a reader that one node runs pays for a gather of the whole CTE,
  where the result on this node is gathered once for all of them. A plan with many readers on one node is so
  costed higher than it runs, and the search leans towards readers in stages.
- A gather that keeps the order of its rows: every task of the stage below sorts, and what reads the gather
  merges what they return instead of sorting again. That is this node (`cascades-sorting`: `... by every task of
  a stage, merged on this node`; in `EXPLAIN` the gather lists its `Order`, and its `Limit` and `Offset` when it
  applies them) or the one task of a stage (`..., merged by the task of a stage`); either way the exchange has
  `, merged by <order>`. A top-n right above such a gather sorts what it reads itself, so the order is not made
  for it. `researched_for` in `skein_cascades_last()` says why a statement was searched again.
- A statement that cannot run as planned runs on this node as DuckDB planned it: when the search ran out of
  `skein_cascades_task_limit`, when a stage has what the workers cannot run (a function that cannot be serialized
  or that was registered in this session, `nextval`, an `UNNEST`), or when it has a prepared statement parameter
  that cannot be replaced. `skein_last_cuts()` says why (`no-cut`: `<reason>; the statement runs on this node`),
  `skein_cascades_last()` has it as `fallback`, and with `skein_require_distributed` the statement fails instead.
  With `skein_require_distributed`, a table that the plan reads on this node is read by a stage of its own.
- `skein_last_cuts()` has the plan as it runs: a line per operator of the search (`cascades-join`,
  `cascades-aggregating`, `cascades-read`, ...: strategy, description and distribution), per stage
  (`cascades-stage`: `scan-0 stage 1: a task per node, shares the splits of ...`), per exchange
  (`cascades-exchange`: `scan-0 HASH by k: stage 0 to stage 1`) and per ORDER BY that was added for an order the
  search asked for (`cascades-sorting`).
- The stages of the chosen plan get the filters a join gives the scans of its other side
  (`skein_runtime_filters`, with the bloom and top-n filters), they stop at a LIMIT, and a stage below a shuffle
  or a gather keeps only the first ranks when a filter above only reads the first of each partition
  (`skein_rank_prune`, `cascades-rank-pruned`). A COPY into a directory is written by the tasks of the last stage,
  see [Writing with COPY](#writing-with-copy).

What changes the choice:

- `skein_cascades_cost_config` sets the cost coefficients. `SET skein_cascades_cost_config =
  '{"exchange_fixed_overhead": 0}'` makes an exchange free to start, so that a statement over small tables runs
  in stages as one over large tables does.
- `skein_cascades_stat_hints` gives the search statistics of the tables, and `skein_cascades_node_count` the
  number of nodes it plans for.
- `skein_force_shuffle_aggregation`, `skein_partial_aggregation_before_shuffle` and `skein_aggregation_pushdown`
  say which ways of aggregating it considers.
- `skein_distribute_files = false` and `skein_distribute_catalog_tables = false` leave the scans to this node, and
  with them the statement.

What the search chose is shown:

- `EXPLAIN` returns one row more, `cascades_plan`: a line per step with its strategy, the distribution of its
  rows (`{4 nodes, not replicated, {"l_orderkey"}}`), the rows it is expected to return and the cost of all below
  it. The body of a materialized CTE is searched on its own and printed under `cte <name>:`. A line
  `only this node can run: ...` names a leaf that only the initiator can run (a table of this database, another
  table function, the result of a CTE whose body does not run in stages) and that the chosen plan has an
  exchange above. A reader of a CTE whose body may run in stages is a line `Read (... CTE <name>)`.
- `skein_cascades_last()` has a row per search of the last statement that read something of the cluster: `name`
  (`main` or `cte <name>`), `node_count`, `tasks`, `groups`, `micros` (the search), `ingest_micros` (turning the
  plan into steps, all searches together), `error` (why there is no plan: the search ran out of
  `skein_cascades_task_limit`, or the statement cannot be planned), `fallback` (in the row `main`: why the
  statement ran on this node), `researched` (the search ran twice), `researched_for` (why), `plan`,
  `initiator_violations`, `memo` (every group with its alternatives and their costs), `result` (the plan as
  JSON, as `test/cascades/FORMAT.md` describes the expected output of a case) and `columns` (the names the steps
  have for the columns, `t<table index>.c<column index>`, with the column or expression each stands for).

The rows of a scan are what DuckDB expects it to return, the bytes it reads those of its files after pruning, and
the widths of the columns those of their types.

DuckDB sees no statistics of a scan of several Parquet files and expects any filter to keep a fifth of the rows.
Two cases are put right from what the first file states of the column, which was read when the scan was bound:
a filter that keeps every row (`IS NOT NULL` of a column without nulls) keeps them all, and a range of a column of
whole numbers, dates or timestamps (`l_shipdate >= DATE '1995-09-01' AND l_shipdate < DATE '1995-10-01'`) keeps
the part of the values between the least and the largest that lies in it, as if every value had as many rows.
One file says where the values of the others lie only when the files are alike: a range that is open to one
side, or that reaches beyond the values of the first file, keeps no less than DuckDB expected. Ranges of
decimals and floating point numbers are left alone, amounts being spread too unevenly, and so is a scan with any
other filter. On 4 nodes of 2 threads at TPC-H SF10 the month of `lineitem` of query 14 is 712 thousand rows
(750 thousand are read) where it was 12 million, and queries 12 and 14 go from 206 and 194 ms to 144 and 164.

The distinct counts of the columns of an Iceberg table are those of the statistics file of the snapshot that is
read: the theta sketches (`apache-datasketches-theta-v1`) that Spark's `compute_table_stats` or Trino's `ANALYZE`
write, one per column. The estimate a writer states with a sketch (`ndv`) is taken as it is; the sketch itself is
read from the file only when none is stated and the blob is not compressed. Statistics are those of one snapshot:
a snapshot written after them has none until they are computed again. What was read is kept by metadata file and
snapshot for the life of the process, so that planning reads no statistics file twice
(`skein_iceberg_ndv_cache()` shows the entries, hits and misses). The counts show with the statistics of a read
in the `memo` of `skein_cascades_last()`, as `distinct values: <column>: <count>, ...`. They are used by the
Cascades optimizer only, and DuckDB's own optimizer is told nothing of them; `skein_iceberg_distinct_counts = false`
plans without them, and `skein_cascades_stat_hints` goes before them.

No other table has counted distinct values unless the hints give them. What stands in for them:

- A column of whole numbers or dates read from Parquet files is taken to have no more distinct values than lie
  between the least and the largest value the first file of the scan states for it, and no more than the table
  has rows (`skein_parquet_value_spans`, on by default; not with `skein_cascades_stat_hints`). For keys that
  number rows this is the count. The file was opened when the scan was bound, so nothing more is read. It is one
  file's range: when the files hold different ranges of the column (a table written in the order of that column),
  the count is too low by up to the number of files.
- A join key that still has no count is taken to have a value per row of its side. Two such sides join to as
  many rows as the smaller one has, or to what DuckDB's own optimizer expected of the join when that is more:
  right when the larger side refers to every row of the smaller one, too few when the smaller side was filtered
  and neither a range nor DuckDB says so. Before, such a join was taken for a cross product.
- A grouping key without a count is taken to have a tenth of the rows as groups.

An Iceberg table partitioned by `bucket(N, column)` has every row with a given value of the column in the files of
one bucket, and so has any other table with as many buckets of a column of the same type. A join of two such
tables by those columns, or an aggregation whose keys include one, then needs no exchange by the key: every node
reads whole buckets (bucket `b` is read by node `b` modulo the number of nodes, in both tables), and joins or groups
what it read. In `skein_last_cuts()` such a read is `ParallelRead by buckets <table>` and the join
`... (buckets of <column>)`; each read is a stage that hands its rows to the join on the same node (`FORWARD`). It
applies when every partition spec of the table has the bucket field (a table that got its buckets after its first
files is read as any other), the columns are compared as they are (no cast), and the tables are read through the
backend that sees the partition of a file (not `SKEIN_ICEBERG_BACKEND=functions`). The files of a bucket are read
by its node only: no other node takes them when that node is slow, and a statement with such a read is not
retried on another node when one is lost (`skein_retry_lost_workers`). With far fewer buckets than nodes times
threads, or buckets of very different sizes, the nodes get unequal shares; `skein_iceberg_bucket_distribution =
false` reads the tables as any other. Measured at TPC-H SF10 on three nodes, `lineitem` and `orders` in 16
buckets of their order key: the join and the aggregations by that key take 30 to 45% less time
(`test/bench/results/bucket_distribution_sf10.tsv`, written by `test/bench/bucket_distribution.py`).

The same holds for more tables than those with equal buckets:

- Two tables with different numbers of buckets of the column are both read by the buckets of the largest number
  that divides both (8 and 12 buckets: by 4), when that is more than one: a bucket of a table goes to the node
  its number modulo that divisor gives. In the measurement above with `orders` in 8 buckets: 31 to 44% less.
- A partition field that is a column itself (`PARTITIONED BY (day)`; not of a floating point type) keeps the
  rows with a value of the column in the files of one partition. An aggregation whose keys include the column, and
  a join of two such tables by it, read every partition on one node, which a hash of the value chooses. With few
  partitions left after the filters the nodes get unequal shares, down to one node that reads everything.
  `lineitem` in a partition per ship date, grouped by the date and another column of many values: 40 to 48% less;
  by the date alone, 5% less.
- A join of a table in buckets of the key with an input that is not (another table, a subquery) reads the table
  by its buckets and sends the rows of the other input to the node that reads their bucket, through an exchange
  by Iceberg's bucket of the key (`HASH by <key>` from that input only, in `skein_last_cuts()`); for keys of the
  types INTEGER, BIGINT, VARCHAR and DATE. `skein_iceberg_bucket_exchange = false` leaves such joins to an
  exchange of both inputs. `lineitem` in 16 buckets with `orders` in none: 21 to 44% less.

### Cost calibration

The nine coefficients of the cost (`CostConfig`; `skein_cascades_cost_config` overrides them) were timed on TPC-H and TPC-DS at scale factor 10 (Parquet files, six per large table), on three
worker node processes of four threads each on one machine (12 cores, 16 GB), twice: with the distinct counts of
every column given to the optimizer, as the statistics files of Iceberg tables give them, and without any, as plain
Parquet files are read. `test/bench/cost_calibration.py` plans every query under each variant, times each distinct
plan (the median of three runs after one that is not timed; two for the first TPC-DS round) and checks the rows
against the same query on one node; `test/bench/results/cost_calibration_sf10*.tsv` has the plans, the times, the
sums below and a line per query (`xfo_262144` there is the default of before, and each `xfo_<n>` an
`exchange_fixed_overhead` of n).

Seconds for all queries of a benchmark, three nodes; `single` is DuckDB alone with four threads:

| `exchange_fixed_overhead` | TPC-H, distinct counts | TPC-H, none | TPC-DS, distinct counts | TPC-DS, none |
|---------------------------|-----------------------:|------------:|------------------------:|-------------:|
| 262144 (before)           | 7.2                    | 10.1        | 18.8                    | 38.7         |
| 32768                     | 6.9                    | 10.1        | 18.5                    | 39.2         |
| 8192                      | 7.0                    | 10.1        | 18.1                    | 34.0         |
| 3000 (now)                | 7.0                    | 10.1        | 18.2                    | 34.0         |
| 1000                      | 7.0                    | 10.1        | 18.1                    | 34.1         |
| `single`                  | 7.0                    | 7.1         | 19.8                    | 19.9         |

- `exchange_fixed_overhead` went from 262144, which the planner before this one had measured for starting a
  stage, to 3000: every value from 1000 to 8192 runs TPC-DS 3% faster with distinct counts and 12%
  faster without, and TPC-H 3% faster or the same; 2097152 is 1% to 5% slower everywhere.
- What it costs: tables of a few megabytes. At scale factor 0.01 every query runs in stages now (before: 7 of
  the 22 of TPC-H, 44 of the 99 of TPC-DS), and the 22 take 119 ms together where they took 77 ms, the 99 take
  1229 ms where they took 916 ms: about 3 ms a statement for starting stages that save nothing at that size
  (`cost_calibration_sf0.01_times.tsv`; DuckDB alone takes 35 ms and 423 ms). At 32768 they take 101 ms and
  1148 ms, and TPC-DS at scale factor 10 without distinct counts keeps the 39 s of before.
- The other eight stay. `sequential_weight` at 8, with the exchange at 3000, runs TPC-DS in 17.8 s and 32.3 s
  (against 18.2 and 34.0 at 32) and TPC-H in 7.3 s and 11.0 s (against 7.0 and 10.1): better on one benchmark,
  worse on the other. At 128 it is slower on three of the four, and so is `network_weight` at 0 (TPC-DS with
  distinct counts takes 57% longer) and at 4; what either gains on the fourth, TPC-H without distinct counts, is
  mostly the swing of query 21 (below). `funnel_sequential_cost_per_row` and `merge_sequential_cost_per_row` at 0
  or 4 are within 1% or up to 5% slower, never faster by more than 0.4%. `expression_cost_per_row` (0.02, 0.5)
  and `hash_table_build_factor` (1, 8) change few plans and no sum by more than 1%. `unknown_leaf_cost` prices
  no leaf of these queries.
- A tenth coefficient came later and is not in these runs: `hash_table_build_cost_per_byte`, 0.03. A join's
  build used to cost `hash_table_build_factor` and one more for every byte of the row; timed alone
  (`test/bench/hash_build_width.py`: 20 million rows of 8 to 200 bytes, 2 threads), an insert takes 7 ns and
  0.1 ns for every byte, a byte a hundredth and a half of the insert. At 1 the join of TPC-H 4 built its table
  from the 38 million narrow rows of `lineitem` and not from the 570 thousand of `orders`. On 4 nodes of 2
  threads at SF10 with distinct counts, query 4 goes from 285 ms to 194 and the 22 queries from 7.06 s to 6.92;
  queries 14 and 15 lose 20 to 30 ms each, a table read on every node where they shuffled before.
- What this does not show. All nodes were on one machine: sending rows cost no network, and the nodes shared its
  cores, so `network_weight` in particular is not measured, and a shuffle looks worse than on machines of their
  own. No run on several machines and none above scale factor 10 was made (the machine has neither the disk nor
  the memory). One query, TPC-H 21, ran between 1.2 s and 5.7 s under one plan; the first round's sums for TPC-H
  moved by that much, and the table above is the second round.
- Still slower on three nodes than on one, by more than half and 100 ms, with distinct counts: TPC-H 4 (372 ms
  against 150) and 18 (1109 against 673), TPC-DS 8, 18 and 35. They shuffle most of a large table between the
  processes (60 million rows of `lineitem` by `l_orderkey` for query 18) where one process aggregates in place,
  and the cores are the same either way. Without distinct counts a join was taken for a cross product when
  these numbers were measured, and 26 queries were that much slower (TPC-DS 72 took 9.4 s against 0.26 s). No
  timing of the planner before this one exists to compare with: none was recorded when it was removed.
- Since then a key nobody counted has a stand-in for its count (the span of its values in the Parquet file, or
  a value per row; [The Cascades optimizer](#the-cascades-optimizer)). The columns "none" of the table above are
  from before. With the defaults, on the same data and machine, 2 timed runs (2026-12-15): TPC-H without distinct
  counts takes 7.0 s (one node: 7.1 s), TPC-DS 17.4 s (one node: 19.7 s), and the rows of all 121 queries are
  those of one node. Only TPC-H 4 is still slower than on one node by more than half and 100 ms (351 ms against
  153, as it is with distinct counts); TPC-DS 16, 17, 25, 38 and 72, which took more than three times as long,
  take 48, 112, 119, 198 and 217 ms against 41, 174, 129, 245 and 258 ms on one node.

## Exchanges between workers

What holds for every statement whose workers exchange rows:

- **The nodes connect to each other.** Before any of them starts, the initiator prepares every node, which then
  takes in the rows of the exchanges it reads; each node then pushes rows to the others, at the address the
  initiator lists that node under in `skein_cluster_nodes`. Every node must therefore reach every
  other one at those addresses (`skein_listen_address` set accordingly), not only the initiator; `127.0.0.1`
  works only when all nodes run on one machine.
- **Workers of this process.** With workers of this process (`skein_local_workers`) next to nodes, each of them
  runs a task of a stage like a node does, and the nodes push to them at the address this process listens on.
- **A lost node** starts the whole scan over on the nodes that are left, exchanges and all, as long as no row of
  the scan has reached the plan above it (`skein_retry_lost_workers`; twice at most). The statement fails when
  rows were already handed on, since those cannot be taken back, when no node is left, and when the scan writes
  the files of a `COPY`. An error on a node that is not about a lost node fails the statement with that error.
- **`skein_max_subqueries` and `skein_max_stages`** do not make such sub-queries wait on a
  node: each takes a place on its node when the node is prepared, and a place for each stage the node runs of it.
  The other nodes read from them while they run, and two such statements waiting for places on each other's nodes
  would wait forever. A node with no place left answers that it is busy; the initiator then drops what every node
  of the scan prepared and, after a pause that grows to 200 ms, asks them all again, for
  `skein_admission_wait_ms` at most (and no longer than `skein_query_timeout_ms` leaves). After that the
  statement fails with `node ... is busy: ...; waited N ms`.
- **Buffers and the start.** A worker has up to `skein_exchange_buffer_bytes` of rows under way to each worker
  it sends to; when that is full it waits until they are read, without holding a thread. A node that was
  prepared but is never told to run (the initiator went away) drops what it prepared after 30 seconds. The
  setting comes from the initiator's session, which sends it with the sub-query.
- **What it reports.** `skein_last_scans()` has a row per worker and stage with the rows the stage sent on
  (`exchange_rows_out`) and read (`exchange_rows_in`), `EXPLAIN ANALYZE` the same per worker, `skein_last_report()`
  every stage, and `skein_cluster_status()` per node the exchanges open now (`exchange_open`; 0 when no such
  statement runs) and the rows sent and read since it started. A stage that needs no more rows (a join with an
  empty side, a `LIMIT` that is full) stops reading, and what was on its way to it is dropped, so the rows sent
  can be more than the rows read.

## Writing with COPY

`COPY (SELECT ...) TO '<directory>'` is run by the workers when it writes a directory of files and the rows it
writes are what the last stage of a distributed scan returns, as they are. Each task of that stage writes its
rows and returns what DuckDB's `COPY` returns; the initiator adds
that up, so the statement returns the same columns as on one node: `Count`, `Count` and `Files` with
`RETURN_FILES`, a row per file with `RETURN_STATS`. `skein_last_cuts()` notes `copy`, and `EXPLAIN` shows
`COPY_TO_FILE` in the workers' sub-plan.

- **Which statements.** Those that write a directory: `PARTITION_BY`, `PER_THREAD_OUTPUT`, `FILE_SIZE_BYTES`.
  A `COPY` to one file is written by one node, this one, from the rows the workers return. So is a
  `COPY` of rows the initiator still has to sort, limit or compute, or of rows one task returns: the workers run
  their part, and the initiator writes the result (`no-copy`).
- **File names.** Every file carries the tag of its statement, the first 16 hex digits of the statement's id
  (`statement_id` in `skein_running_statements()`), in front of the counter or UUID of its name. With the default
  pattern or a `FILENAME_PATTERN` with `{i}`, every worker counts from 0, so the name of the node goes there too:
  `data_node-9411_3f2a9c1e5b7d4a10_0.parquet`, `data_local-0_3f2a9c1e5b7d4a10_0.parquet` for a worker inside this
  process. A pattern with `{uuid}` or `{uuidv7}` (the default with `APPEND`) gets the tag only:
  `3f2a9c1e5b7d4a10_<uuid>.parquet`. All the files of one statement have one tag, and no other statement has it.
- **The target.** What `COPY` does to its target once is done by the initiator before any worker starts: it
  fails when the directory has files and neither `OVERWRITE`, `OVERWRITE_OR_IGNORE` nor `APPEND` is given, and
  removes them with `OVERWRITE`. The workers then write without looking at what is there.
- **Failure.** When the statement fails, the initiator removes the files with the statement's tag from the
  target, under a path of this machine and under a remote one such as `s3://` alike, and under a path of this
  machine the directories the statement created. Files of other statements in the same directory stay, those
  written before and those written meanwhile. A file that cannot be removed is left, and DuckDB's log says why.
  This is a cleanup, not a transaction:
  - A reader of the directory sees the files of a statement that still runs or is being cleaned up.
    `SET skein_copy_success_file = true` makes a statement that succeeded write `_SUCCESS` into the target as
    its last step, with its tag in it; the statement removes a `_SUCCESS` that is there when it starts. Readers
    that wait for the file read whole results only.
  - `OVERWRITE` removes what was there before the workers start. A statement that then fails leaves the target
    empty, not as it was.
  - If the initiator's process dies, nobody cleans up. What is left has the tag in its name; remove it by hand
    (`glob('<target>/**')`, the tag is the same in every file of the statement).
  - A node the initiator cannot reach any more (`skein_node_timeout_ms`) may finish a file after the cleanup.
  - Storage that keeps unfinished multipart uploads charges for them until its lifecycle rule aborts them.

  The splits of a node that is lost are not run again on another node (`skein_retry_lost_workers` does not
  apply): what the lost node wrote of them would be written twice. The statement fails.
- **Where the workers write.** A remote target is written by every worker with the secrets of the initiator's
  session that apply to it. A path of this machine is written by the workers inside this process
  (`skein_local_workers`); with nodes in `skein_cluster_nodes` such a statement is written by this node
  (`no-copy`), because the nodes would write to their own disks.

## Limits

- `skein_worker_threads` (session of the initiator): the threads each of its sub-queries scans with on a worker.
  The value travels with the sub-query; `0` uses all the threads of the worker (`threads` there). In-process
  workers follow it too.
- `threads` of a node: once `skein_port` is set, all of them are the scheduler's own threads (`external_threads`
  becomes 0 unless it was set): the thread that runs a sub-query only waits for its tasks. A statement run on the
  node itself still runs tasks on its own thread as well.
- `skein_query_timeout_ms` (session of the initiator): a statement whose distributed scans still run this long
  after it started fails with `the statement ran longer than skein_query_timeout_ms`, and every worker's
  sub-query is cancelled. The time counts from the start of the statement, but only a distributed scan notices
  that it is up; DuckDB's `max_execution_time` covers the rest of a statement. When workers were waiting for
  splits at that moment, the error ends with `Split requests held:` and says which nodes waited, for which scan and
  how long, and which nodes' queues still had splits of those scans: a statement that was stuck, not slow. The
  same goes to DuckDB's log as a warning (`split requests are held and nothing changes`) once such requests have
  been held for 30 seconds in which no node took or read anything.
- `skein_max_rows_to_read`, `skein_max_bytes_to_read` (session of the initiator): what the distributed scans of a
  statement may read, all its scans (the sides of a join, the parts of a `UNION`) and all nodes together. A
  statement that reads more fails with an `Out of Range Error` (`the statement read more than
  skein_max_rows_to_read (N) rows`), and every worker's sub-query is cancelled. What counts is what the workers
  read to its end: the rows of a split before deletes and filters, and its bytes, as `read_rows` and `read_bytes`
  show them; a split is counted once it is read, so a statement may read up to the splits its workers were
  reading at that moment beyond the limit. The count starts at 0 with every statement.
- `skein_max_subqueries` (set on a node, `SET GLOBAL`): how many sub-queries the node runs at a time. A further
  sub-query waits its turn on the node; while it waits it has taken no splits, so the nodes that are running read
  them, and it leaves the queue when its statement ends or is cancelled. `skein_cluster_status()` shows per node
  how many wait now (`queued`, part of `running`), how many ever waited (`queued_total`) and for how long
  together (`queue_wait_us`). A sub-query whose workers exchange rows does not wait on the node: it takes
  its place when the node is prepared, and when a node has none left the statement asks all the nodes of the scan
  again for `skein_admission_wait_ms`, then fails with `node ... is busy: its N places for sub-queries
  (skein_max_subqueries) are taken; waited N ms` (see [Exchanges between workers](#exchanges-between-workers)).
- `skein_max_stages` (set on a node, `SET GLOBAL`): how many stages of such sub-queries the node runs
  at a time. A sub-query takes a place for each stage the node runs of it when it is prepared, and gives them back
  when it has ended; one that does not find them all is handled as above, and fails with `node ... is busy: its N
  places for stages (skein_max_stages) are taken; waited N ms`. `skein_cluster_status()` shows per node the places
  taken now (`stages_running`) and how often the statements of that node as initiator asked again
  (`admission_retries`).

- `skein_worker_memory_limit` (session of the initiator, e.g. `'4GB'`): the memory the operators of each of its
  sub-queries (the hash tables of aggregates and joins, sorts) may hold on a worker before they spill to the
  worker's `temp_directory`. The value travels with the sub-query. Empty: what the worker allows.
- `skein_max_subquery_memory` (set on a node, `SET GLOBAL`): the most the operators of one sub-query may hold on
  this node. A sub-query gets the lower of the two limits, so a session can ask for less than the node grants but
  not for more.

- `skein_statement_memory_limit` (set on a node, `SET GLOBAL`; default `80%`): the most one statement may hold on
  this node, all its stages there together, as a size (`'4GB'`) or a share of the node's `memory_limit` (`'80%'`;
  empty: no limit). A stage gets the K-th part of it as its operators' limit, K being the stages of all the
  statement's scans running on the node when it starts (or those of its own scan there, when more), or less when one
  of the two settings above asks for less. The stages sample what the statement
  holds that the buffer manager cannot evict: pinned blocks, what operators allocate outside blocks (the states of
  `list` or `string_agg`, which cannot spill) and the rows skein buffers for it. A statement over the limit fails,
  and only that one: its sub-queries on the node are cancelled, and the error is an `Out of Memory Error`
  `skein: statement <id> used <n> of memory on node <node>, over skein_statement_memory_limit (<limit>)`. Workers of
  one process (`skein_local_workers`) count as nodes of their own. A window function keeps its partitions pinned
  whatever `operator_memory_limit` says and spills only when the node's `memory_limit` runs short, so a statement
  with one fails once they pass the limit, even on a node with memory to spare.

The first two, and the share of the third, are DuckDB's `operator_memory_limit`, set for the connection the
sub-query runs on: they bound what the operators hold, which is where the memory of a sub-query goes (mostly the
first phase of an aggregate with many groups), not the buffers of the scan itself. `memory_limit` on a node still
bounds the node as a whole.

Two limits of the connections between nodes are fixed, not settings:

- A batch of rows travels in one call, and a call carries at most 2147483648 bytes (brpc's `max_body_size`, which
  skein raises from 64 MiB). Batches are collected up to `skein_wire_max_frame_bytes`, so only a single chunk of
  very wide rows gets there; the node that sends it fails the statement with `a batch of N bytes for node ... is
  larger than a call between nodes carries`.
- At most 1073741824 bytes wait to be written to the connection to one node (brpc's
  `socket_max_unwritten_bytes`, raised from 64 MiB). Calls that would add to them fail with `the connection to
  node ... is overcrowded`. `skein_exchange_buffer_bytes` keeps what a statement has under way to a node far
  below that; many statements at once on a slow network can reach it.

A connection to a node that no statement used for an hour is closed, and opened again when one needs it.

## Upgrading a cluster

A sub-plan is a serialized DuckDB plan, so the nodes of a query all run the build of its initiator: the same
skein version on the same DuckDB build. An initiator leaves out a node of another build the way it leaves out one
it cannot reach: the query runs on the rest, `skein_last_report()` names the node under `skipped_nodes` with both
versions, and `skein_cluster_status()` shows `same_build = false` for it. A query fails only when no node of its
initiator's build is left. The calls between nodes have a protocol version of their own (now 8), which every
sub-query is checked against as well. Old and new nodes can therefore run side by side:

1. Start nodes of the new build next to the old ones (other ports or machines), or replace the old nodes one at a
   time. A node that is stopped while it runs a sub-query fails that query; one that is stopped idle is not missed.
2. Move the clients to the new build one by one. Each lists all nodes in `skein_cluster_nodes`, old and new, and
   uses those of its own build.
3. When no client of the old build is left, stop the old nodes and take them out of `skein_cluster_nodes`.

`SELECT address, same_build, skein_version, duckdb_version FROM skein_cluster_status()` shows how far the
upgrade is from any client.

Builds before protocol version 5 spoke a protocol of their own over plain TCP; from version 5 on, the nodes talk
brpc. The two do not understand each other at all: to a client of one, a node of the other is not reachable
rather than of another build (`reachable = false` with the error of the failed call, and in `skipped_nodes`).
The steps above still apply, as each client uses the nodes it can reach; settings that no longer exist
(`skein_pool_idle_seconds`, `skein_exchange_open_timeout_ms`, `skein_gather_buffer_chunks`) have to be taken out
of the scripts that set them, which fail otherwise.

Protocol version 8 came with stages: a sub-query now carries the stages its worker runs and their
exchanges, where it carried one plan. Nodes of
version 8 and nodes of versions 5 to 7 reach each other but run nothing for each other: to a client of one, a
node of the other is of another build (`same_build = false`, and in `skipped_nodes` with both versions), so the
steps above apply as they are. The workers of a statement connect to
each other at the addresses of `skein_cluster_nodes`, see [Exchanges between workers](#exchanges-between-workers).
`skein_last_scans()` has a column more (`stage`) and a row per worker and stage; a script that counted its rows
as nodes counts those `WHERE stage = 0`.

Settings that chose how a statement is distributed no longer exist: the optimizer decides by cost. A script that sets one
of them fails until the setting is taken out.
