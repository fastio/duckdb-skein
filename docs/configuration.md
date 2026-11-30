# Configuring skein

English | [简体中文](configuration.zh-CN.md)

The settings of skein and the functions that report what a cluster and a query did. Settings are ordinary
DuckDB settings: `SET skein_cluster_nodes = '...'`.

## Settings

| Setting                      | Default     | Meaning                                                                   |
| ---------------------------- | ----------- | ------------------------------------------------------------------------- |
| `skein_cluster_nodes`        | `''`        | Worker nodes of distributed scans, as a comma-separated list of `host:port` |
| `skein_max_nodes`            | `0`         | Nodes of `skein_cluster_nodes` a distributed scan uses at most; `0` uses every node. The nodes are ranked by a hash of their address and the table, so the scans of a table keep using the same nodes (and their file caches) and different tables spread over the cluster; a node that cannot be reached is replaced by the next one in the ranking, and the nodes after them are not connected to |
| `skein_port`                 | unset       | Port this node serves sub-queries on; setting it starts the listener, a brpc server that takes every call of the other nodes on this one port (`0` picks a free port) |
| `skein_listen_address`       | `127.0.0.1` | Address the listener binds to, and the address other nodes connect to this node at; not `0.0.0.0`. Set it before `skein_port`. Any address but a loopback one (`127.x.x.x`, `localhost`, `::1`) needs `skein_cluster_secret` |
| `skein_cluster_secret`       | `''`        | Secret every node and client of a cluster shares, set globally only and before `skein_port`. A connection between nodes presents a credential made from it (an HMAC-SHA256 of the time and the node's name), which the other node checks; a node with another secret is refused and shows in `skein_cluster_status()` as not reachable, with `refused` in its `error`. There is no TLS: the credential and everything else between the nodes cross the network in clear text, so keep the nodes on a network you trust. A change applies to new connections. Not passed to the workers with the session's settings |
| `skein_node_id`              | `node-<port>` | Name of this node in the cluster; unique: a statement whose nodes share a name fails |
| `skein_local_workers`        | `0`         | Additional in-process workers; `0` with no nodes keeps scans local        |
| `skein_split_readahead`      | `2`         | Splits a worker scan keeps buffered ahead of its threads; it grows by itself when the round trip to the initiator is slow |
| `skein_split_max_bytes`      | `268435456` | A data file larger than this is handed out in pieces of about this size, so that several nodes can read one large file; a piece is a range of the rows of the file and reads the row groups that begin in it, so a file of one row group is still read by one node (the pieces stay with the node the file belongs to until another node has nothing else to do). Applies to the data files of Iceberg tables and to the Parquet files of `read_parquet`, not to CSV files; `0` hands out every file whole |
| `skein_wire_compression`     | `lz4`       | Compression of the batches of rows a node sends, to the initiator and to the other workers of a shuffled join or aggregate: `none`, `lz4`, or `auto`, which tries lz4 on a sample of batches and keeps it while they shrink to 85 % or less at 300 MB/s or more (it cannot tell how fast the network is: on a fast one, compressing costs more than it saves). Set on the worker node |
| `skein_wire_max_frame_bytes` | `262144`    | Size up to which a node collects rows into one batch (at most 1 MB); `0` sends every chunk by itself. Set on the worker node |
| `skein_split_affinity`       | `true`      | Hand a file to the node its path hashes to, so that the nodes' file caches are hit from every initiator; `false` hands splits to whoever asks first. A node that has read its own files takes those of another node only when that node has ended, was lost, has not asked for work within `skein_steal_wait_ms`, reads so much slower that it would get to them later than the idle node, or has kept the idle node waiting for `skein_split_wait_ms`; a node that keeps up keeps its files until then |
| `skein_steal_wait_ms`        | `0`         | How long the splits of a node that has not asked for work yet are kept for it before other nodes take them |
| `skein_split_wait_ms`        | `100`       | How long a node that has read its own files waits for the splits of a node that keeps up with its own before it takes one of them; `0`: it takes them at once |
| `skein_gather_buffer_bytes`  | `33554432`  | Bytes of rows a distributed scan buffers on the initiator, all its workers together, before it holds them back: a worker's call that brings more is answered only once the initiator has read what came before |
| `skein_allow_approx`         | `false`     | Pre-aggregate approximate aggregates whose merged result can differ from a single-node run (`approx_quantile`) |
| `skein_shuffle_aggregate`    | `on`        | `on`: the workers also merge and finalize the groups of a grouped aggregate, each the groups the hash of their keys sends it, and the initiator only gathers the result; filters, an aggregate, a top-n, a `LIMIT` or a `DISTINCT` directly above it run on the workers as well. `off` merges every group on the initiator. See [Shuffled aggregates](#shuffled-aggregates) |
| `skein_exchange_buffer_bytes` | `33554432` | Bytes of rows a worker has under way to each worker it sends to before it waits: to the initiator, and for shuffled joins and aggregates to each worker it sends rows to by their keys, which also takes in at most this much from each stage it reads before it holds the senders back |
| `skein_runtime_filters`      | `true`      | Use what a join knows about its keys once its build side is complete (their range, or the keys of a small build side) to prune the files of a distributed scan on its probe side and to filter rows on the workers |
| `skein_runtime_filter_wait_ms` | `200` | With `skein_stage_graph` and `skein_runtime_filters`: a stage whose scan a join of another stage can filter (the join's build side reaches it through an exchange) starts only once every task of the stage that sends the build side has produced its rows, or after this many milliseconds, then without the filter (which still prunes the splits not handed out yet once it is complete, and filters the splits the running scan opens after). `skein_last_cuts()` notes `stage-start-after` for each stage that waits, and `skein_last_scans()` says how long it did (`filter_wait_us`). A stage also waits for a join in its own plan whose build side every worker gets through an exchange (a BROADCAST it reads itself): while it waits it takes in all of that side, up to the limit of the broadcast (four times `skein_broadcast_max_bytes`, past which the statement fails as without the wait), so the stage that sends it can end. A stage does not wait when the stage it would wait for could not produce its rows meanwhile: when that stage reads the waiting stage's rows, or when the stage that reads the build side is the waiting one (but for such a BROADCAST) or waits for something that does. A stage that sends its rows through several exchanges, the build side one of them, reports its filter once it has produced its rows: what the readers of its other exchanges do not take yet is kept for them (`spill_bytes` in `skein_last_scans()` once beyond `skein_multicast_memory_bytes`) and delivered after, so a stage may wait for its filter even when it reads one of those exchanges itself. The build side may also be the distinct keys of what the exchange brings (an aggregate of its groups only, or a `DISTINCT`, through projections of columns), as an `IN` or `EXISTS` sub-query is: the filter is the same. A side every worker would read in full itself that DuckDB found a filter in, of a join whose filtered scan runs in another stage, is read once in a stage of its own instead and sent to every worker (as with `skein_broadcast_exchange`, within the same limits), so that the scan's stage can wait for its filter; `skein_last_cuts()` notes `filter-broadcast` with the join |
| `skein_runtime_filter_max_build_rows` | `0` | With `skein_runtime_filter_wait_ms`: a stage waits for the filter of a join only when the optimizer estimates the join's build side at no more rows than this; `0`: whatever its size |
| `skein_runtime_filter_bloom_max_bytes` | `1048576` | With `skein_runtime_filter_wait_ms`: the tasks that send the build side of such a filter also collect a bloom filter of each key, of 12 bits per row the optimizer estimates the build side at (rounded up to a power of two, at least 64 bytes), this size without an estimate; when the estimate wants a larger one, none is collected and `skein_last_scans().filter_degraded` says `bloom-over-limit`. It is used when a key has more distinct values than `dynamic_or_filter_threshold`: the scan then keeps a row only when its key is in the range and may be in the bloom filter. A bloom filter left out says why in `skein_last_scans().filter_degraded`: `bloom-over-limit` when the estimate wants one above this size or the build side has more than two rows per bit, `bloom-fpp` when it would take more than 30 % of the other keys for present. Below `64` collects none |
| `skein_late_runtime_filters` | `true` | With `skein_runtime_filter_wait_ms`: a filter that is complete only after the stage that waited for it ran without it prunes the splits of that stage not handed out yet (`late_filter_pruned_splits` in `skein_last_scans()`) and goes to the workers that run it, whose scans read the splits they open from then on with it (`late_filter_splits`); `false` drops it, as before such filters were used |
| `skein_broadcast_max_bytes`  | `536870912` | Up to this size of its files (after pruning with its filters), the smaller side of a join is read in full by every worker, which then runs the join and the aggregate, `DISTINCT`, top-n or `LIMIT` above it; `0` has no worker read a side of a join in full, which leaves a join to `skein_shuffle_join` |
| `skein_broadcast_exchange`   | `false`     | For a side of a join every worker needs in full, choose by the time each is expected to take between having every worker read its files (within `skein_broadcast_max_bytes`), reading it once in a stage of its own that sends its rows to every worker through a `BROADCAST` exchange, and shuffling the join. A side sent that way counts 4 times its files against `skein_broadcast_max_bytes` (what they take once decoded), and a worker that receives more than 4 times `skein_broadcast_max_bytes` of it fails the statement. See [Broadcast exchange](#broadcast-exchange) |
| `skein_ordered_gather`       | `true`      | A statement that ends in a top-n (`ORDER BY ... LIMIT`), with only projections and filters above it, has each worker return its rows of the top-n in order, and the initiator merges them and applies the limit and the offset instead of sorting them again. `skein_last_cuts()` notes `ordered-gather`. See [Ordered gather](#ordered-gather) |
| `skein_shuffle_join`         | `true`      | A join the workers cannot run by reading one side in full runs on the workers all the same: one of which no side is within `skein_broadcast_max_bytes`, and one whose type rules it out whatever the sizes (a `FULL JOIN` of two small tables, a `LEFT JOIN` whose small table is the side that keeps all its rows). A join that can have a side read in full still does. Each worker sends the rows of both sides to the worker the hash of their join keys picks, and that worker joins the rows it gets and returns the result. For joins with an equality between the two sides: inner, left, right, full, semi and anti. A side of such a join may be such a join itself (several large tables joined one after the other), or an aggregate with group keys, which the workers then finish by its group keys whatever `skein_shuffle_aggregate` says; every join and every such aggregate has its own exchange. `skein_last_cuts()` notes `join-shuffle` with the type and the keys, or `no-join-shuffle` with what keeps a join on the initiator. `false`: both sides return their rows to the initiator, which joins them |
| `skein_stage_graph`          | `true`      | A window runs on the workers too. When all its expressions have `PARTITION BY` columns in common, the rows of its input go to the worker the hash of those columns picks, in a stage of its own, and that worker computes the window over the partitions it gets; filters, projections, a top-n, a `LIMIT` or an aggregate above it run in that stage as well. Otherwise (no `PARTITION BY`, or no column all of them share) the window runs as the one task of a SINGLE stage on one worker, which gets every row of its input; `skein_last_cuts()` notes `single` when that stage is the last one, and `single-stage` with the reason. Its input may be scans, joins the workers run, an aggregate or another such window, and the window may be a side of a shuffled join. An aggregate without group keys that is a side of a join or the input of a window is merged in a SINGLE stage from the states the workers export (from all the rows of its input when its states cannot be merged, as with `DISTINCT`), noted `single-stage`. A join the workers can neither shuffle nor broadcast a side of (a join without an equality between its sides, a cross product, a `MARK` or `SINGLE` join whose other side is too large to broadcast) runs in a SINGLE stage that gets every row of both sides, noted `single-stage` with the reason (and `single` when it is the last stage); a cross product of which a side can be broadcast is broadcast like a join, its side with fewer rows. `skein_last_cuts()` notes `window` and `window-shuffle` with the columns, or `no-stage-graph` with what keeps the window on the initiator. `UNION`, `INTERSECT` and `EXCEPT` (with or without `ALL`) run in a stage that gets the rows of each input by the hash of all its columns, noted `setop` when that stage is the last one and `setop-shuffle` per set operation; a `UNION ALL` below an aggregate with group keys, a window, a shuffled join or such a set operation stays in the stage that reads it, and each of its inputs sends its rows there by the hash of the columns that stage needs (a `UNION ALL` anywhere else is gathered input by input as before). A set operation with an input the workers cannot run (a table of this node), inputs of different types or a collated string column stays on the initiator, noted `no-stage-graph`. A join that the cuts leave on the initiator although both its sides come from the workers (nothing above it is split and a side could be read in full, or a side became a distributed scan of its own) runs on the workers too: the stages of both sides become one distributed scan. The join runs in the stage of one side, which gets every row of the other when that side is estimated within `skein_broadcast_max_bytes` and the join returns the rows of the first only matched or by themselves (BROADCAST); otherwise, with `skein_shuffle_join`, in a stage that gets both sides hashed on the join keys, or, without such keys, in a SINGLE stage. This goes on bottom up, so a chain of such joins becomes one distributed scan, and the join's runtime filters reach the scans of the other stages as between any stages. `skein_last_cuts()` notes `merge` with the join, how it is spread and the number of stages, or `no-merge` with what keeps the join on the initiator (a side of this node, a side that runs on the initiator, `skein_shuffle_join` off). A `UNION`, `INTERSECT` or `EXCEPT` (with or without `ALL`) left on the initiator whose inputs all come from the workers is merged likewise: a `UNION ALL` runs in one stage together with the last stages of its inputs (`LOCAL`; not when the last stage of an input scans a table or runs on one worker), any other in a stage that gets each input hashed on all its columns (`HASH`), with a `DISTINCT` above it. A side or an input of such a join or set operation that is an aggregate of one grouping set or a `DISTINCT` the initiator finishes over rows of the workers (a `DISTINCT`, or merging the states they export), through filters and projections, goes first into a stage of its own, with the filters and projections above it, that gets the rows hashed on its group keys (on one worker without keys), whatever `skein_shuffle_aggregate` says (not with `skein_shuffle_join` off); `skein_last_cuts()` notes `merge` for it too. A statement whose distributed scans became one this way notes `single-graph`, and its `EXPLAIN` shows one gather with `Stage root` on the initiator, which runs the plan above it; one that is left with several notes `no-single-graph` with the lowest operator that reads two of them and why it stays on the initiator (what it has notes `no-merge`, one that cannot be serialized for the workers among them). `false`: the window runs on the initiator over the rows the workers return |
| `skein_stage_graph_gate`     | `true`      | With `skein_stage_graph`, a statement keeps the cuts it has without that setting when the stages would not pay off: when one worker would run it, when its stages would exchange fewer rows than `skein_stage_graph_min_rows` by the optimizer's estimate, when it would have more than `skein_stage_graph_max_stages` stages, or when a join that stays on the initiator without the setting, and that prunes the files and filters the rows of a distributed scan with what its build side holds (`skein_runtime_filters`), would move into a stage where those filters do not reach the scan, and the scan would exchange all its rows. With `skein_stage_graph` the filters of such a join still reach a scan that runs in the join's own stage or that each of its tasks reads in full, or one whose stage waits for them (the join's build side estimated at no more than `skein_runtime_filter_max_build_rows`): such a join does not hold the statement back. The planner finds out by trying the cuts on copies of the plan before it cuts the plan itself. `skein_last_cuts()` notes `no-stage-graph` with the reason, or `stage-graph` with the number of stages and the estimated rows through their exchanges; nothing when the setting puts nothing in stages. `false`: every statement is cut with `skein_stage_graph` as it is |
| `skein_stage_graph_min_rows` | `1000000`   | With `skein_stage_graph_gate`: the fewest rows, by the optimizer's estimate, that the stages of a statement have to exchange (a broadcast counted once per worker) for `skein_stage_graph` to apply to it; `0`: any number. A statement of which a stage has no estimate is not held back by it |
| `skein_stage_graph_max_stages` | `16`      | With `skein_stage_graph_gate`: the most stages, over all its distributed scans, a statement may have for `skein_stage_graph` to apply to it (every stage takes a connection on each worker it runs on); `0`: any number |
| `skein_stage_graph_cte` | `true` | With `skein_stage_graph` and `skein_shuffle_join`: the body of a materialized CTE (one a statement writes, or one DuckDB makes of `GROUPING SETS`, of an aggregate computed twice or of a correlated subquery) whose references are all read by joins, set operations, aggregates and top-n in one distributed scan runs once, in stages of that scan, and its last stage sends its rows to each reader through an exchange of its own, hashed as that reader needs them. `skein_stage_graph_gate` judges a statement with such a CTE as any other it puts in stages. `skein_last_cuts()` notes `cte` with the readers, or `no-cte` with why the CTE stays as it is. `false`: every CTE is read as it is without the setting |
| `skein_forward_exchange` | `true` | With `skein_stage_graph_cte`: a reader of a CTE in a stage that needs its rows by no key (an aggregate without groups, a top-n, the side of a join every worker shares) reads what the CTE wrote on its own node (`FORWARD`), not through the network. `false`: such a reader gets the rows hashed on all their columns, and a CTE an aggregate without groups or a top-n reads stays as it is |
| `skein_stage_rows_per_task` | `0` | With `skein_stage_graph`: a `FIXED` stage, one that only reads other stages, runs in a task per this many rows of the optimizer's estimate of what it returns (rounded up), at least one and at most one per worker, on the first that many workers; `EXPLAIN` says `tasks=N` for each stage. Without an estimate it runs a task on every worker. Stages linked by a `FORWARD` run in as many tasks, the most of any of them. A stage whose only output is a `FORWARD` is merged at planning into the stage that reads it (its plan in place of the reader's exchange scan) when both would run in as many tasks by this setting; `skein_last_cuts()` notes `forward-merged`. `0`: a task on every worker |
| `skein_merge_aggregates` | `true` | With `skein_stage_graph` and `skein_shuffle_join`: when a join or set operation merges distributed scans into one (see `skein_stage_graph`), an aggregate or `DISTINCT` the initiator would finish between one of them and the join goes into a stage of its own first, hashed on its group keys, and a side that reads a part of the columns of its distributed scan does not keep the join on the initiator. When the join or set operation still stays on the initiator, the stages made for it are put back. `false`: such a join or set operation stays on the initiator |
| `skein_exchange_elimination` | `on`      | Where the rows of a stage are spread already by the keys an operator above them needs, that operator runs in the same stage instead of reading them through an exchange of its own: a window whose input is hashed on some of its partition keys, an aggregate on some of its group keys (it then runs in one phase), a side of a join on some of its keys (the other side is hashed on the same keys, in the same order), an input of a set operation on the columns the others are hashed on. After a join, the key of a side holds for the rows that side returns (both after an `INNER` join, neither after a `FULL` one), and `COALESCE` of the two keys, or the same `CASE`, holds for every row. An aggregate, a window or a join that has to be hashed is hashed on those of its keys the operator above asks for. With `skein_stage_graph`, a join of a `UNION ALL` with a side `skein_broadcast_max_bytes` lets every worker get in full is pushed into each input of the `UNION ALL` (at most 8), which joins a copy of that side where it is scanned, when that join or one right above it is an `INNER` or `SEMI` join with a filtered side, which drops the rows that do not match (a join that keeps every row would only send them wider). `skein_last_cuts()` notes `exchange-elided`, `hash-aligned` and `union-all-broadcast`. An aggregate at the top of the distributed part runs in one phase only with `skein_shuffle_aggregate`. `report` cuts as `off` and notes `exchange-elidable` (the scan and the stage whose exchange `on` would not have) |
| `skein_setop_local_distinct` | `true` | With `skein_stage_graph`, each input of a `UNION`, `INTERSECT` or `EXCEPT` (not `ALL`) whose rows go through an exchange drops its duplicate rows in its own stage first, so each worker sends one of the equal rows it has and fewer rows are exchanged; the result does not change. `INTERSECT ALL`, `EXCEPT ALL` and `UNION ALL` keep every row, and an input that is not exchanged (`skein_exchange_elimination = 'on'` kept it in place) is not deduplicated on its own. `skein_last_cuts()` notes `setop-local-distinct` for each such input |
| `skein_rank_prune` | `true` | With `skein_stage_graph`, a window of one `rank()`, `dense_rank()` or `row_number()` (with or without `PARTITION BY`) whose rows a filter above keeps up to a rank (`rk <= N`, `rk < N`, `rk = 1`) or a top-n above keeps by that rank (`ORDER BY rk LIMIT n OFFSET m`, up to `n + m`) is first computed over the rows of each worker in its input stage, which keeps the rows up to that rank before they are exchanged; the window above computes the ranks again over the rows it gets, and the result does not change. Fewer rows go through the exchange, and a window without `PARTITION BY` gets at most that many rows of `row_number()` from each worker. A `LIMIT` without `ORDER BY`, a window of more than one expression, other window functions and a bound on the lower side are not pruned. `skein_last_cuts()` notes `rank-pruned` with the window and its bound, and `no-rank-prune` when a window with a bound is not pruned because its input is not exchanged (`skein_exchange_elimination = 'on'` kept it in place) or is a `UNION ALL` whose inputs are exchanged; that note keeps nothing on this node |
| `skein_union_all_pushdown` | `true` | With `skein_stage_graph`, a `LIMIT n OFFSET m` of constants or a top-n (`ORDER BY ... LIMIT n OFFSET m`) above a `UNION ALL` of distributed scans, through projections, is copied into each input of the `UNION ALL` as a `LIMIT` or top-n of `n + m` rows with no offset; the operator above still applies the offset and the limit to what it gets, so the result does not change. Each input sends at most `n + m` rows from each worker. A nested `UNION ALL` gets the copy at each level. `skein_last_cuts()` notes `union-all-pushdown` with the limit and the number of inputs, and `no-union-all-pushdown` when a `LIMIT` is a percentage or not a constant, or the order of a top-n is volatile. An aggregate with group keys above such a `UNION ALL`, through filters and projections, is first computed in the stage of each input, which exports the states of its groups and sends them, hashed on the group keys, to the stage that merges them: each input sends a row per group from each worker. `skein_last_cuts()` notes `union-all-pushdown` with the number of inputs; an aggregate that cannot be split in two (a `DISTINCT` aggregate), that has several grouping sets or that exports its states (`EXPORT_STATE`) stays as it was and notes `no-union-all-pushdown` with the reason; one without group keys stays as it was. No such note keeps anything on this node |
| `skein_retry_lost_workers`   | `true`      | When a node is lost before any rows of its sub-query arrived (aggregates, `DISTINCT` and top-n return at the end), hand what it was given to the other nodes and run the sub-query again on one of them; `false` fails the query. Never for a sub-query that writes the files of a `COPY` or for a shuffled join or aggregate. A node lost after its first rows fails the query either way |
| `skein_inline_shared_scans`  | `true`      | Scan a table once per aggregate when DuckDB computes several aggregates from one copy of the scan (`count(DISTINCT a)` next to `sum(b)`), so that each of them runs on the workers; `false` reads the table once and aggregates on this node |
| `skein_distribute_catalog_tables` | `true` | Distribute the scan of a table of an attached Iceberg catalog that a statement names (`FROM lake.sales.orders`), as `iceberg_cluster(catalog_table := ...)` does; a scan workers cannot run (a table the transaction wrote to, the table an `UPDATE`, `DELETE` or `MERGE` changes, a virtual column such as `filename`) stays on this node. `false` leaves every such scan to this node |
| `skein_distribute_files`     | `true`      | Distribute the scans of files a statement names by where they are: `read_parquet` or `read_csv` of several files, and `iceberg_scan('<location>')` as `iceberg_cluster('<location>')` does. A scan workers cannot run stays on this node; see [Files read by location](#files-read-by-location). `false` leaves every such scan to this node |
| `skein_require_distributed`  | `false`     | Fail a statement that would read an Iceberg table or several Parquet or CSV files on this node instead of on the workers, with the reason: a table named in an attached catalog, `iceberg_cluster`, `iceberg_scan`, `read_parquet` or `read_csv` of several files, when the session has no workers, a setting keeps the statement here or workers cannot run the scan. The table an `UPDATE`, `DELETE` or `MERGE` changes, and a `count(*)` answered from the manifests, are not concerned. For production and CI, where a statement that silently runs on one node is a defect |
| `skein_order_dependent`      | `allow`     | A statement whose result depends on the order rows are processed in (`first()` without `ORDER BY`, `LIMIT` without `ORDER BY`, ...): `allow` distributes it and returns any result SQL allows, `local` runs it on this node |
| `skein_fallback`             | `scan`      | A statement of which workers can run no aggregate, `DISTINCT`, top-n or `LIMIT`: `scan` lets them scan and filter and return the rows, `local` runs the statement on this node |
| `skein_worker_threads`       | `0`         | Threads each sub-query of this session's statements scans with on a worker; `0`: all the threads of the worker. See [Limits](#limits) |
| `skein_worker_memory_limit`  | (empty)     | Memory the operators of each sub-query of this session's statements may hold on a worker before they spill, e.g. `4GB`; empty: what the worker allows |
| `skein_max_subquery_memory`  | (empty)     | Set on a node: the most memory the operators of one sub-query may hold there; empty: no limit of its own |
| `skein_statement_memory_limit` | `80%` | Set on a node: the most memory one statement may hold there that cannot be evicted, all its stages together; a size or a share of `memory_limit`. Its stages spill at their share of it, and a statement still over it fails; empty: no limit |
| `skein_multicast_memory_bytes` | `67108864` | Set on a node: bytes a stage that writes several exchanges keeps in memory for each of them while its readers are slower than those of the others; what it keeps beyond that goes to the buffer manager, which writes it to `temp_directory` when memory runs short |
| `skein_query_timeout_ms`     | `0`         | A statement whose distributed scans still run this long after it started fails, and its sub-queries are cancelled; `0`: no limit |
| `skein_max_rows_to_read`     | `0`         | A statement whose distributed scans read more rows than this, all scans and nodes together, fails and its sub-queries are cancelled; `0`: no limit |
| `skein_max_bytes_to_read`    | `0`         | The same for the bytes they read; `0`: no limit |
| `skein_max_statements`       | `256`       | Set on a node (`SET GLOBAL`): distributed statements its sessions run at a time. A statement takes a place before its first distributed scan starts and keeps it, for all its scans, until it has ended; further statements wait in the order they came (`skein_statement_queue_wait_ms`) without holding a thread. `skein_cluster_status()` shows `statements_running`, `statements_queued` and `statements_queued_total`; `0`: no limit |
| `skein_statement_queue_wait_ms` | `60000`  | How long a distributed statement waits for one of the `skein_max_statements` places of its node, at most until its `skein_query_timeout_ms` is up; then it fails with `this node runs N distributed statements at a time (skein_max_statements) ...; waited N ms`. `0`: it fails at once |
| `skein_max_subqueries`       | `0`         | Set on a node: sub-queries it runs at a time, further ones wait their turn (those of shuffled joins and aggregates do not wait on the node: their statement asks all the nodes of the scan again, see `skein_admission_wait_ms`); `0`: no limit |
| `skein_max_stages`           | `0`         | Set on a node: stages of shuffled joins and aggregates it runs at a time. A sub-query takes a place for each stage the node runs of it when it is prepared; a node without enough places left has its statement ask all the nodes of the scan again (`skein_admission_wait_ms`). `skein_cluster_status()` shows the places taken as `stages_running`; `0`: no limit |
| `skein_admission_wait_ms`    | `10000`     | How long a statement keeps asking the nodes of a scan again when one of them has no place for its sub-query (`skein_max_stages`, `skein_max_subqueries`), at most until its `skein_query_timeout_ms` is up; then it fails with `node ... is busy: ...; waited N ms`. `0`: it fails at once |
| `skein_connection_pool_size` | `64`        | Set on a node: the connections its sub-queries ran on that it keeps for the stages that start later, each reset to the node's own settings when it comes back; a node keeps none while it has no other connection open. `0` keeps none |
| `skein_stage_drivers`        | `2`         | Set on a node: the threads that drive the stages of the sub-queries it runs, however many sub-queries and stages there are. They start the plan of each stage, follow it while the database's threads run it (and run its tasks themselves where the database has no thread of its own), and deliver the end of its rows; a stage that waits for rows, for room or for runtime filters holds no thread. `skein_cluster_status()` shows them as `stage_driver_threads`; `0`: half of `threads`, at least one |
| `skein_query_history_size`  | `100`       | Distributed statements of this process that `skein_query_history()` keeps; `0` keeps none |

## What a session has that workers do not

A worker is another DuckDB process of the same build. It takes over the settings, secrets and loaded extensions
of the initiator's session with every sub-query, and nothing else. What a statement uses beyond that is handled
as follows; `skein_last_cuts()` shows the reason whenever an operator stays on the initiator.

| The statement uses | What happens |
| --- | --- |
| A temporary table, a table of the local database or of another attached database, a single file read with `read_csv` / `read_parquet` | It is read on the initiator. A join with it runs there too, on the rows the workers scan, and its keys still reach the distributed scan as a runtime filter |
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
and says what the workers run in its place (`Distributed`: `aggregate`, `aggregate-shuffle`, `distinct`, `topn`,
`limit`, `join` or `scan`), on how many workers, on which table, and the workers' sub-plan, an operator per line under a
`↳` indented by its depth. When the workers exchange rows (`aggregate-shuffle`, and whatever runs above a shuffled
join), the sub-plan is shown stage by stage: a line `Stage <n>` says where the stage runs (`SOURCE`: a stage that
scans, its tasks reading splits; `FIXED`: a stage that only reads other stages, a task on each worker) and in how
many tasks (`FIXED x3`: the `skein_local_workers` and the nodes of `skein_cluster_nodes`, at most `skein_max_nodes`
of them; the scan runs in fewer when a node does not answer, `skein_last_report()` has what it ran in), the
exchanges it reads (`reads exchange <e> (HASH of <keys>) from stage <i>`: of the rows stage `i` writes, those whose
keys hash to the task; the keys are the join keys or the groups, as expressions: `k`, `(k + 1)`) and the one it
writes (`writes exchange <e> (HASH of <keys>) to stage <m>`, or `writes exchange <e> (GATHER) to the initiator` for
the last stage), and the operators of the stage follow (see
[Shuffled joins](#shuffled-joins) and [Shuffled aggregates](#shuffled-aggregates)). Everything above the gather runs on the initiator. `EXPLAIN ANALYZE`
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
serializing and compressing them (`data_serialize_us`, `data_compress_us`), and for shuffled joins and aggregates the
exchanges open now (`exchange_open`, prepared or running) and the
rows sent and read since the node started (`exchange_rows_out`, `exchange_rows_in`), the most stages of shuffled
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
first by a column of that scan (a join with the `BROADCAST` of a small side between them, say): each task reports
the bound of the rows it holds (its n-th row) to the initiator as it gets tighter, the initiator sends the tightest
bound of any task back to all of them, and their scan filters the splits it opens from then on by it; Parquet row
groups the bound rules out by their statistics (integer and date columns) are not read. It counts the splits of the
worker opened with such a bound; 0 for any other stage, among them a scan with `ORDER BY ... LIMIT` by itself.
`skein_last_cuts()` reports where the planner cut the last statement, why it kept an operator on the initiator,
which order-dependent constructs it found, which tables of an attached catalog it distributed (`catalog-scan`)
or left to this node (`no-catalog-scan`, with the reason), the same for scans by location (`file-scan`,
`no-file-scan`) and whether the workers write the files of a `COPY` (`copy`, or `no-copy` with the reason), and `skein_session_settings()` lists the settings of this session
that workers take over.

`skein_last_report()` is the execution report of the last statement, a row per distributed scan: what the workers
ran (`mode`: `aggregate`, `aggregate-shuffle`, `distinct`, `topn`, `limit`, `join`, `copy` or `scan`) and their sub-plan
(stage by stage when the workers exchange rows, each under a line `Stage <n>, ...:` that says where it ran, in how many tasks (`FIXED x3`), and the exchanges it read and wrote, as in `EXPLAIN`), why an operator stayed on the initiator, the nodes that took part and those that were left out, the splits handed out with the rows and
bytes their files hold, the rows and bytes the workers returned (`returned_ratio` near 1 on a `scan` means the
filters remove little and the initiator does most of the work; see `skein_fallback`), and the time spent planning,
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

## Query history and log

`skein_query_history()` lists the distributed statements this process ran last, across its sessions, oldest
first: `id`, `connection_id`, when it `started`, `elapsed_us`, `status` (`ok` or `error`) and `error`, the `query`
text, where its plan was cut (`modes`, one per distributed scan), the number of `scans`, the most `nodes` a scan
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
are without skein; what is left when the plan is cut is handed out.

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

A scan of a single file is left alone, without a note: one worker would read it. A plan with `read_csv` in it
cannot be copied, which two settings need to try their cuts: with `skein_fallback = local` an aggregate over CSV
files stays on this node, and aggregates that share one scan of CSV files (`count(DISTINCT a)` next to `sum(b)`)
are computed here from the rows the workers scan. `iceberg_scan('<location>')` becomes
`iceberg_cluster('<location>')` and stays on this node when it reads a virtual column or uses an option other than
the snapshot and version options.

## Shuffled joins

Workers run a join by reading its smaller side in full, each of them, when that side is within
`skein_broadcast_max_bytes` (a broadcast join). A join of two large tables cannot run that way, and neither can a
join whose type keeps the rows of the side that would be read in full (a `FULL JOIN`, a `LEFT JOIN` whose small
table is on the left): every worker would return those rows. With `skein_shuffle_join` (on by default) the
workers run such a join all the same: each sends the rows it reads of either side to the worker the hash of their
join keys picks, and that worker joins what it gets from all workers. Rows with equal keys meet on one worker,
so each worker joins a share of the keys with DuckDB's own join.

```sql
SET skein_broadcast_max_bytes = 1;     -- for the example: no table is small enough to be read in full
SELECT o.k, count(*), sum(l.w) FROM orders o JOIN lineitem l ON o.k = l.k GROUP BY o.k;
SELECT kind, detail FROM skein_last_cuts();
-- join-shuffle   INNER join on k = k
-- aggregate-shuffle
```

What the two settings make of that statement (the cuts of `skein_last_cuts()`, next to the `file-scan` of each
table):

| `skein_broadcast_max_bytes` | `skein_shuffle_join` | Cuts | Who joins |
| --- | --- | --- | --- |
| a table fits (the default, for tables up to 512 MiB) | `true` or `false` | `broadcast`, `aggregate-shuffle` | every worker, which reads the small table in full |
| no table fits (`1` here), or `0` | `true` | `join-shuffle`, `aggregate-shuffle` (`aggregate` with `skein_shuffle_aggregate = 'off'`) | the workers, each the rows whose keys hash to it |
| no table fits, or `0` | `false` | `scan`, `scan` | the initiator, over the rows of both tables |

Without the `GROUP BY` the first row reads `scan`, `scan` as well (a join that only reads a small table in full
is cut where an operator above it is split), and the second `join-shuffle`, `join`: the workers return the
joined rows.

- **Which joins.** Joins with at least one equality (`=` or `IS NOT DISTINCT FROM`) between expressions of the
  two sides: inner, left, right, full, semi and anti. A key may be an expression (`a.k + 1 = b.k`), and the two
  keys of an equality may have different types, which DuckDB casts to a common one before they are hashed. Other
  conditions of the join are evaluated by the worker that joins. Broadcast comes first: a join that can have a
  side read in full is not shuffled.
- **Which joins not.** `skein_last_cuts()` notes `no-join-shuffle` with the reason, and the join runs on the
  initiator over the rows the workers return: a join without an equality between its sides
  (`INNER join: no equality between its sides to spread the rows by`), the join DuckDB makes of
  `NOT IN (SELECT ...)` (`MARK join: what it returns for a row depends on all rows of the other side, of which a
  worker only has those with the keys that hash to it`), and a join with a side that is more than scans, filters,
  projections, joins the workers run and an aggregate of these, such as a window (`INNER join: its right
  side: ...`). Like `no-shuffle`, it is a note: the scans below the join are still distributed, and
  `skein_last_report()` does not show it.
- **Several joins, and aggregates below a join.** A side of a shuffled join may be a shuffled join itself, so
  several large tables joined one after the other all run on the workers, and a join the workers run by reading
  a small table in full may sit anywhere between them. A side may also be an aggregate with group keys; the
  workers then finish its groups, each those whose keys hash to it, whatever `skein_shuffle_aggregate` says,
  because the join reads finished groups. Every shuffled join and every such aggregate is an exchange of its own.
- **What is above the join.** The filters and projections above the topmost shuffled join run in the stage that
  joins, and so does the workers' part of the operator on top of them: an aggregate (in two phases, the initiator
  merging; with `skein_shuffle_aggregate` on and group keys the workers finish the groups in one more stage,
  and `skein_last_cuts()` notes `aggregate-shuffle`), a top-n, a `LIMIT` whose count and offset are constants, or
  a `DISTINCT`. With none of these on top the cut is `join`: the workers return the joined rows.
- **Stages.** What the workers run is a list of stages, as `EXPLAIN` shows it: a stage per side that scans
  (`Stage 0`, `Stage 1`, `SOURCE`), each of which `writes exchange <s> (HASH of k) to stage 2`, and the stage that
  joins (`FIXED`), which `reads exchange 0 (HASH of k) from stage 0` and `reads exchange 1 (HASH of k) from stage 1`
  and writes its rows on to the next join or `(GATHER) to the initiator`. Every worker runs a task of every `SOURCE` stage; a `FIXED` stage runs in as many tasks as its estimated rows call for (`skein_stage_rows_per_task`), which may be fewer than the workers, on the first of them, and `EXPLAIN` says `tasks=N` for each stage. `skein_last_scans()` has a row per worker and stage with the
  rows the stage sent on (`exchange_rows_out`) and read (`exchange_rows_in`), `EXPLAIN ANALYZE` the same per
  worker, and `skein_cluster_status()` per node the exchanges open now (`exchange_open`; 0 when no such statement
  runs) and the rows sent and read since it started. A stage that needs no more rows (a join with an empty side, a
  `LIMIT` that is full) stops reading, and what was on its way to it is dropped, so the rows sent can be more
  than the rows read.
- **Runtime filters between the sides.** Without `skein_stage_graph`, the keys of one side of a shuffled join do not
  filter the other: `skein_runtime_filters` is about joins whose build side is complete on one node. With it, the
  stage that scans the probe side waits for the stage that sends the build side to produce its rows (up to
  `skein_runtime_filter_wait_ms`) and starts with a filter of the keys collected; one that started without it
  still gets the filter once it is complete, while its scan runs (see `skein_late_runtime_filters`).
- **When to turn it off.** `SET skein_shuffle_join = false` brings back the plans of builds without it: the rows
  of both sides of such a join travel to the initiator, which joins them. Use it where the nodes cannot connect
  to each other, or to compare the two plans of a statement.
- **Nodes, failures and limits** are those of shuffled aggregates, described [below](#shuffled-aggregates): the
  nodes connect to each other, a lost node fails the statement, a node with no place left under
  `skein_max_subqueries` or `skein_max_stages` has the statement ask all the nodes again rather than wait on the
  node, and `skein_exchange_buffer_bytes` bounds what is under
  way between two workers.

## Broadcast exchange

A broadcast join has every worker read the files of the small side itself: with N workers it is read N times.
`SET skein_broadcast_exchange = true` can read it once instead. The side becomes a stage of its own, whose workers
share its files as they share those of the large side, and every row it produces goes to every worker through a
`BROADCAST` exchange; the stage that joins reads it there. That is not always faster, so with the setting on the
planner chooses, side by side, what it expects to take the least time on a worker.

```sql
SET skein_broadcast_exchange = true;
SELECT o.k, count(*), sum(l.w) FROM orders o JOIN lineitem l ON o.k = l.k GROUP BY o.k;
SELECT kind, detail FROM skein_last_cuts();
-- broadcast-exchange   <the first file of orders>
-- aggregate-shuffle
```

- **Which sides.** Those a broadcast join reads in full: scans, filters and projections, and joins of such. A side
  that is not one of them (a `FULL JOIN` of two small tables) is still read by every worker, and noted
  `broadcast`.
- **Which way.** Every worker reading the side reads all its files and handles all its rows; sending it reads the
  files once in all, but every row crosses to every worker, and the stage and its exchange take a round trip of
  their own; shuffling the join reads a share of the side and moves a share of the rows of both sides. The planner
  weighs the files of the side after pruning, its rows decoded (the optimizer's estimate) and the other side's,
  and whether the hash join builds on the side or probes with it (`COST_*` in `src/include/skein/planner/cutter.hpp`).
  A small side is read by every worker, a side whose filters or aggregate keep few of the rows its files hold is
  sent, and a side every worker would build a large hash table of while the other side is small (TPC-H Q13) is
  shuffled; a shuffle has to be expected to take a third less, since the estimate of the other side is often far
  off. `skein_last_cuts()` notes `broadcast`, `broadcast-exchange` or `join-shuffle`.
- **Size.** A side every worker reads fits when its files, after pruning, are within `skein_broadcast_max_bytes`,
  as with the setting off. What a side takes once decoded is more than its files: one that is sent fits when 4
  times its files are within it (or the optimizer's estimate of its rows, for a join). A worker that receives more
  than 4 times `skein_broadcast_max_bytes` of a side, decoded, fails the statement (`the broadcast side of exchange
  N sent more than M bytes ...`) instead of holding it: lower `skein_broadcast_max_bytes`, or set it to `0` to
  shuffle the join.
- **What it reports.** `EXPLAIN` shows the stage of the side, which `writes exchange 0 (BROADCAST, at most M bytes
  per task)`, and the stage that `reads` it; `skein_last_scans()` has the bytes each worker read of the side on the
  row of that stage. As with shuffled joins, a lost node fails the statement.
- **Measured.** In `test/bench/results/stage2_effect.tsv`. With three node processes on one machine (TPC-H at
  scale factor 10), the rows `skein_broadcast_exchange(cost)`: no query is slower beyond the noise of a run (Q4,
  whose plan does not change, 7%), the 10 queries whose plan changes are 23% faster in their geometric mean, Q13
  (shuffled) takes half the time and Q17 (an aggregate sent) 41% less. The earlier rows `skein_broadcast_exchange` are of the
  build that sent every side that fit and counted the files of every side at 4 times their size: Q9 and Q12 were
  shuffled there and took 81% and 16% longer. On the docker cluster (four nodes of 2 cores, MinIO) the joins of
  `bench.py broadcast` whose small side is a scan keep being read by every worker, and the one with an aggregate
  is sent, 46% to 49% faster with 0 to 5 ms of added latency.
- **Why it is off by default.** It changes plans beyond the joins it was measured on, and the choice rests on the
  optimizer's estimates of the rows of both sides.

## Ordered gather

Without it, a top-n that the workers can run is run twice: each worker keeps the first `limit + offset` rows of its
part, and the initiator sorts what they return and keeps the first rows of that. `skein_ordered_gather` (on by
default) leaves the second sort out when the top-n is what the statement returns (only projections and filters
above it): each worker
returns its rows in order, with the sort key of each row (`create_sort_key` of the `ORDER BY` with its directions,
`NULLS` placements and collations) as a last column, and the gather on the initiator merges them by that key,
skips the offset, stops at the limit and leaves the key out.

```sql
SELECT o.k, o.total FROM orders o ORDER BY o.total DESC LIMIT 10 OFFSET 5;
SELECT kind, detail FROM skein_last_cuts();
-- topn             worker limit 15
-- ordered-gather   total DESC NULLS LAST; limit 10, offset 5
```

- **What it reports.** `EXPLAIN` has no `TOP_N` on the initiator; the gather lists its `Order`, `Limit` and
  `Offset`, and in a scan with stages, the last one `writes exchange N (GATHER, ordered by ..., limit 10, offset 5)`.
- **Threads.** A worker hands its rows to the gather from one thread, in order; the initiator merges them on one
  thread too.
- **What stays as it was.** A top-n below a join or an aggregate, or any other operator than a projection or a
  filter, is run twice as before. So is a top-n the workers cannot run.
- **Failures.** A node lost before any of its rows reached the merge is replaced as in other scans; once the merge
  has rows of it, the statement fails.
- **What it costs.** Measured in `test/bench/results/stage2_effect.tsv`: for a sort of many rows, the initiator
  holds the rows of one batch per worker instead of all of them (6.8 million rows at scale factor 10: 120 to 133 MB
  instead of 1 GB), and an `ORDER BY` under a large `LIMIT` stops reading once it has its rows (22% to 31% faster).
  But the merge runs on one thread where the initiator's sort used all of them: ordered by a number, those rows
  take 54% longer (three node processes on one machine) and 18% to 33% longer on the docker cluster; ordered by a
  string, from 2% less to 13% more. It is on by default for the memory it saves the initiator;
  `SET skein_ordered_gather = false` sorts on the initiator again, which is faster for a large sort by a number
  when the initiator has the memory for it.

## Shuffled aggregates

The workers of a grouped aggregate return a state per group they saw. Were the initiator to merge the states of
all workers and finalize every group, with many groups that merge would be most of what the initiator does, and it
would grow with the number of workers. So by default (`skein_shuffle_aggregate = 'on'`) the workers finish the
groups too: each worker sends every group it aggregated to the worker the hash of the group keys picks, that worker
merges and finalizes the groups it gets from all workers, and the initiator only gathers the finished rows.
`skein_last_cuts()` notes `aggregate-shuffle`, and `EXPLAIN` shows the stage the workers finish with as the last
stage (`Stage 1` above a scan).

- **Which aggregates.** `on` applies to every aggregate with group keys, one grouping set and no `GROUPING()`,
  however many groups it has. Other aggregates are merged on the initiator as with `off`, and `skein_last_cuts()`
  says why (`no-shuffle`); that is a note, not a reason the statement was not distributed, and
  `skein_last_report()` does not show it.
- **What is above the aggregate.** The filters and projections directly above a shuffled aggregate, and the
  operator on top of them, join the stage that finishes the groups: each worker runs them over the groups it
  finishes, and the initiator gathers what is left.
  - An aggregate that can run in two phases, as it would above a scan: the workers aggregate their groups and
    return states, which the initiator combines and finalizes. Without group keys every worker returns one row.
  - A top-n, a `LIMIT` whose count and offset are constants, or a `DISTINCT` (not `DISTINCT ON`): each worker
    runs its own, and the initiator runs the operator once more over what they return.
  - With none of these on top (a `HAVING` whose rows are returned, joined or go into a window): the filters, with
    the projections below the topmost of them, so only the groups that pass travel to the initiator.

  `skein_last_cuts()` then notes `shuffle-extended` next to `aggregate-shuffle`, with the operators that joined
  the stage in `detail` (`filter, projection, topn worker limit 7`), and `EXPLAIN` shows them at the top of
  the last stage. When such operators cannot join it, the note is `no-shuffle-extend` with the reason, and they run on
  the initiator over the finished groups: an expression the workers cannot evaluate (`random()`, a function
  registered in this session), or an aggregate whose states the optimizer has exported already (`ROLLUP`). When
  the operator on top cannot join the stage, the filters below it still do, and the statement then notes both
  `no-shuffle-extend` and `shuffle-extended`. Like `no-shuffle`, `no-shuffle-extend` is a note, and
  `skein_last_report()` does not show it. Whatever else is above the aggregate (a
  join, a window, an `ORDER BY` without `LIMIT`, a projection with no filter above it) runs on the initiator
  without a note.
- **Why it is on.** Measured with `test/bench/bench.py agg` on TPC-H `lineitem` at scale factor 2, with 4
  nodes of 2 cores each:

  | Groups | Time, off → on | CPU of the initiator, off → on | CPU of the nodes, off → on |
  | --- | --- | --- | --- |
  | 3,000,000 (`l_orderkey`) | 0.194 → 0.143 s | 0.322 → 0.015 s | 0.566 → 0.983 s |
  | 400,000 (`l_partkey`) | 0.163 → 0.156 s | 0.128 → 0.015 s | 0.866 → 1.093 s |
  | 4 (TPC-H Q1) | 0.078 → 0.076 s | 0.016 → 0.015 s | 0.422 → 0.426 s |

  The two statements with many groups count and sum the groups in an outer aggregate, which the workers run as
  well (see above), so each returns one row. With hundreds of thousands of groups and more, the initiator spends
  an eighth of the CPU or less and the statement is as fast or faster; on one node instead of four the two took
  about as long as without (0.464 → 0.449 s and 0.292 → 0.289 s). The nodes pay for it: they send every group
  across the network once more and merge it, 26 % and 74 % more CPU in these runs. With few groups it changes nothing. Turn it off when the nodes cannot connect to
  each other, or when they, not the initiator, are what holds the statements back.
- **The nodes connect to each other.** This and the points after it hold for shuffled joins as well, with the
  rows of a join's sides in place of the groups. Before any of them starts, the initiator prepares every node,
  which then takes in the groups it finishes; each node then pushes the groups the others finish to them, at the
  address the initiator lists that node under in `skein_cluster_nodes`. Every node must therefore reach every
  other one at those addresses (`skein_listen_address` set accordingly), not only the initiator; `127.0.0.1`
  works only when all nodes run on one machine.
- **Workers of this process.** With workers of this process (`skein_local_workers`) next to nodes, each of them
  finishes a share of the groups like a node does, and the nodes push to them at the address this process
  listens on.
- **A lost node fails the statement**, also with `skein_retry_lost_workers`: the other workers have taken in what
  it produced and cannot get it again. An error on one node fails the statement with that error.
- **`skein_max_subqueries` and `skein_max_stages`** do not make the sub-queries of shuffled aggregates wait on a
  node: each takes a place on its node when the node is prepared, and a place for each stage the node runs of it.
  The other nodes read from them while they run, and two such statements waiting for places on each other's nodes
  would wait forever. A node with no place left answers that it is busy; the initiator then drops what every node
  of the scan prepared and, after a pause that grows to 200 ms, asks them all again, for
  `skein_admission_wait_ms` at most (and no longer than `skein_query_timeout_ms` leaves). After that the
  statement fails with `node ... is busy: ...; waited N ms`.
- **Buffers and the start.** A worker has up to `skein_exchange_buffer_bytes` of groups under way to each worker
  that finishes groups; when that is full it waits until they are read, without holding a thread. A node that was
  prepared but is never told to run (the initiator went away) drops what it prepared after 30 seconds. The
  setting comes from the initiator's session, which sends it with the sub-query.
- **What it reports.** `skein_last_scans()` has the rows each worker sent into the exchange and read from it
  (`exchange_rows_out`, `exchange_rows_in`, a row per worker and stage), `EXPLAIN ANALYZE` the same per worker,
  `skein_last_report()` the mode `aggregate-shuffle` and every stage, and `skein_cluster_status()` per node the exchanges open now
  (`exchange_open`; 0 when no shuffled join or aggregate runs) and the rows sent and read since it started.

## Writing with COPY

`COPY (SELECT ...) TO '<directory>'` is run by the workers when it writes a directory of files and the rows it
writes are those of a distributed scan, filtered and projected (joins with small tables the workers run
included). Each worker writes the rows of its splits and returns what DuckDB's `COPY` returns; the initiator adds
that up, so the statement returns the same columns as on one node: `Count`, `Count` and `Files` with
`RETURN_FILES`, a row per file with `RETURN_STATS`. `skein_last_cuts()` notes `copy`, and `EXPLAIN` shows
`COPY_TO_FILE` in the workers' sub-plan.

- **Which statements.** Those that write a directory: `PARTITION_BY`, `PER_THREAD_OUTPUT`, `FILE_SIZE_BYTES`.
  A `COPY` to one file is written by one node, this one, from the rows the workers scan. So is a
  `COPY` of rows an aggregate, a `DISTINCT`, a `LIMIT` or a join of large tables produces: the workers run their
  part of those, and the initiator writes the result (`no-copy`).
- **File names.** With the default pattern or a `FILENAME_PATTERN` with `{i}`, every worker counts from 0, so the
  name of the node goes in front of the counter: `data_node-9411_0.parquet`, `data_local-0_0.parquet` for a
  worker inside this process. A pattern with `{uuid}` or `{uuidv7}` is used as it is.
- **The target.** What `COPY` does to its target once is done by the initiator before any worker starts: it
  fails when the directory has files and neither `OVERWRITE`, `OVERWRITE_OR_IGNORE` nor `APPEND` is given, and
  removes them with `OVERWRITE`. The workers then write without looking at what is there.
- **Failure.** As with DuckDB's own `COPY`: when the statement fails, what it wrote under a path of this machine
  is removed (files, and the directories it created), and what it wrote under a remote path such as `s3://`
  stays. The splits of a node that is lost are not run again on another node (`skein_retry_lost_workers` does not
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
  together (`queue_wait_us`). The sub-queries of shuffled joins and aggregates do not wait on the node: each takes
  its place when the node is prepared, and when a node has none left the statement asks all the nodes of the scan
  again for `skein_admission_wait_ms`, then fails with `node ... is busy: its N places for sub-queries
  (skein_max_subqueries) are taken; waited N ms` (see [Shuffled aggregates](#shuffled-aggregates)).
- `skein_max_stages` (set on a node, `SET GLOBAL`): how many stages of shuffled joins and aggregates the node runs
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

Protocol version 8 came with shuffled joins: a sub-query now carries the stages its worker runs and their
exchanges, where it carried one plan and, for a shuffled aggregate, the stage that finishes the groups. Nodes of
version 8 and nodes of versions 5 to 7 reach each other but run nothing for each other: to a client of one, a
node of the other is of another build (`same_build = false`, and in `skipped_nodes` with both versions), so the
steps above apply as they are. The plans change with the upgrade: `skein_shuffle_join` is on by default, so a
join of two large tables that the initiator ran before is shuffled by the workers, which then connect to each
other at the addresses of `skein_cluster_nodes` as they do for shuffled aggregates. Set
`skein_shuffle_join = false` where the nodes cannot reach each other, or to keep the plans of the old build.
`skein_last_scans()` has a column more (`stage`) and a row per worker and stage; a script that counted its rows
as nodes counts those `WHERE stage = 0`.
