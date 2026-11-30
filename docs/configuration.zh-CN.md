# skein 的配置

[English](configuration.md) | 简体中文

skein 的配置项，以及查看集群和查询运行情况的函数。配置项就是普通的 DuckDB 设置：`SET skein_cluster_nodes = '...'`。

## 配置项

| 配置项                       | 默认值        | 含义                                                         |
| ---------------------------- | ------------- | ------------------------------------------------------------ |
| `skein_cluster_nodes`        | `''`          | 分布式扫描使用的 worker 节点，逗号分隔的 `host:port` 列表    |
| `skein_max_nodes`            | `0`           | 一个分布式扫描最多使用 `skein_cluster_nodes` 中的几个节点；`0` 表示全部使用。节点按地址和表的哈希排名，同一张表的扫描总是用同一批节点（命中它们的文件缓存），不同的表分散到整个集群；连不上的节点由排名下一位补上，排在更后面的节点不会被连接 |
| `skein_port`                 | 未设置        | 本节点接收子查询的端口，设置后即启动监听：一个 brpc 服务端，在这一个端口上接收其他节点的全部调用（`0` 表示取一个空闲端口） |
| `skein_listen_address`       | `127.0.0.1`   | 监听绑定的地址，也是其他节点连接本节点用的地址；不能是 `0.0.0.0`。要在 `skein_port` 之前设置。回环地址（`127.x.x.x`、`localhost`、`::1`）以外的地址都要求设置 `skein_cluster_secret` |
| `skein_cluster_secret`       | `''`          | 集群中所有节点和客户端共用的密钥，只能全局设置，要在 `skein_port` 之前设置。节点之间的连接出示用它生成的凭据（对时间和节点名的 HMAC-SHA256），由对端校验；密钥不同的节点会被拒绝，在 `skein_cluster_status()` 里显示为不可达，`error` 中含 `refused`。没有 TLS：凭据以及节点之间的其他数据都以明文在网络上传输，节点应放在可信的网络里。修改只对新连接生效。不随会话设置下发给 worker |
| `skein_node_id`              | `node-<port>` | 本节点在集群中的名称，须唯一：节点重名时语句直接报错         |
| `skein_local_workers`        | `0`           | 额外的进程内 worker 数；为 `0` 且没有配置节点时扫描在本地执行 |
| `skein_split_readahead`      | `2`           | worker 的扫描在线程之外预先缓冲的 split 数；到 initiator 的往返较慢时会自动调高 |
| `skein_split_max_bytes`      | `268435456`   | 大于这个大小的数据文件按行号范围切成若干份分发，每份约这么大，让多个节点能同时读一个大文件；每份读起始行落在自己范围内的 row group，所以只有一个 row group 的文件仍由一个节点读（各份先归文件所属的节点，其他节点没有别的活时再来取）。适用于 Iceberg 表的数据文件和 `read_parquet` 的 Parquet 文件，不适用于 CSV 文件；`0` 表示每个文件整个分发 |
| `skein_wire_compression`     | `lz4`         | 节点发出的行批次（发给 initiator，以及 shuffle join、shuffle 聚合中发给其他 worker）的压缩方式：`none`、`lz4`，或 `auto`：对一部分批次试用 lz4，压缩后不超过原大小的 85% 且速度不低于 300 MB/s 时才继续使用（它判断不了网络快慢：网络快时压缩的开销比省下的还多）。在 worker 节点上设置 |
| `skein_wire_max_frame_bytes` | `262144`      | 节点把多少字节的行攒成一个批次（最大 1 MB）；`0` 表示每个 chunk 单独发送。在 worker 节点上设置 |
| `skein_split_affinity`       | `true`        | 把文件交给按路径哈希选出的节点，让各节点的文件缓存对任何 initiator 都有效；`false` 表示谁先要就给谁。节点读完自己的文件后，只在另一个节点已结束、已丢失、超过 `skein_steal_wait_ms` 仍未领任务，读得慢到会比空闲节点更晚读到那些文件，或已经让空闲节点等了 `skein_split_wait_ms` 时，才取走它的文件；在那之前，跟得上的节点保留自己的文件 |
| `skein_steal_wait_ms`        | `0`           | 还没领过任务的节点，它名下的 split 保留多久之后才允许其他节点取走 |
| `skein_split_wait_ms`        | `100`         | 节点读完自己的文件后，等“跟得上的节点”名下 split 的最长时间，到时间就取走一个；`0` 表示不等，直接取 |
| `skein_gather_buffer_bytes`  | `33554432`    | 一次分布式扫描在 initiator 上为所有 worker 一共缓冲多少字节的行，超过后让 worker 暂停：带来更多行的调用要等 initiator 读走之前的行才得到应答 |
| `skein_allow_approx`         | `false`       | 允许 worker 预聚合合并结果可能与单机不同的近似聚合（`approx_quantile`） |
| `skein_shuffle_aggregate`    | `on`          | `on`：分组聚合的合并和 finalize 也在 worker 上做，每个 worker 负责按分组键哈希分给它的那些组，initiator 只收集结果，紧挨在它上面的过滤、聚合、top-n、`LIMIT`、`DISTINCT` 也在 worker 上先做一遍；`off` 表示所有组都在 initiator 上合并。见[shuffle 聚合](#shuffle-聚合) |
| `skein_exchange_buffer_bytes` | `33554432`   | worker 发往每个接收方的在途行最多多少字节，超过后等待：发给 initiator 的，以及 shuffle join、shuffle 聚合中按键发给每个 worker 的；接收的 worker 从它读的每个 stage 收下的行也不超过这么多，超过后让发送方暂停 |
| `skein_runtime_filters`      | `true`        | JOIN 的 build 侧做完后，用它的键的范围（build 侧较小时是键本身）裁剪 probe 侧分布式扫描的文件，并在 worker 上过滤行 |
| `skein_runtime_filter_wait_ms` | `200` | 开启 `skein_stage_graph` 和 `skein_runtime_filters` 时：一个 stage 的扫描能被另一个 stage 里的 JOIN 过滤（JOIN 的 build 侧经交换到达）时，这个 stage 等发送 build 侧的 stage 的所有任务生产完它们的行后才开始执行，最多等这么多毫秒，超时后不带过滤器执行（过滤器收齐后仍会裁剪尚未分出的 split，并过滤正在执行的扫描此后打开的 split）。`skein_last_cuts()` 对每个等待的 stage 记 `stage-start-after`，`skein_last_scans()` 给出等了多久（`filter_wait_us`）。这个 stage 自己计划里的 JOIN、build 侧是每个 worker 经交换拿到全部行的一侧（它自己读的 BROADCAST）时也等：等待期间它把这一侧全部收下，上限是 broadcast 的上限（`skein_broadcast_max_bytes` 的 4 倍，超过时语句照常报错），发送这一侧的 stage 因此能结束。如果被等的 stage 在等待期间生产不完它的行（它读这个 stage 的行，或者读 build 侧的 stage 就是这个 stage（上述 BROADCAST 除外）或在等读它的行的东西），就不等。被等的 stage 经多条交换发送它的行、build 侧是其中一条时，它在生产完时就上报过滤器：其他交换的读者还没收下的行先暂存（超过 `skein_multicast_memory_bytes` 的部分计入 `skein_last_scans()` 的 `spill_bytes`），之后再送出，所以即使这个 stage 自己读其中一条交换，也可以等它的过滤器。build 侧也可以是交换送来的行去重后的键（只有分组键的聚合或 `DISTINCT`，可隔着只取列的投影），`IN`、`EXISTS` 子查询就是这样：过滤器是同一个。每个 worker 本要自己读全量、DuckDB 认为带过滤的一侧，如果它所在 JOIN 过滤的扫描在另一个 stage，就改为在单独的 stage 里读一次、发给每个 worker（同 `skein_broadcast_exchange`，上限相同），扫描所在的 stage 因此能等它的过滤器；`skein_last_cuts()` 记 `filter-broadcast` 和这个 JOIN |
| `skein_runtime_filter_max_build_rows` | `0` | 配合 `skein_runtime_filter_wait_ms`：只有优化器估计 JOIN 的 build 侧不超过这么多行时才等它的过滤器；`0` 表示不限 |
| `skein_runtime_filter_bloom_max_bytes` | `1048576` | 配合 `skein_runtime_filter_wait_ms`：发送这类过滤器 build 侧的任务同时为每个键收集一个 bloom filter，大小按优化器估计的 build 侧行数每行 12 位（向上取 2 的幂，至少 64 字节），估计不到行数时就取这个值；按估计超过这个值时不收集，并在 `skein_last_scans().filter_degraded` 中写 `bloom-over-limit`。某个键的去重值多于 `dynamic_or_filter_threshold` 时使用它：扫描只保留键在范围内且可能在 bloom filter 中的行。没有用上的 bloom filter 在 `skein_last_scans().filter_degraded` 中写明原因：按估计超过上限，或 build 侧行数超过位数的一半为 `bloom-over-limit`，会把超过 30% 的其他键误判为存在为 `bloom-fpp`。小于 `64` 时不收集 |
| `skein_late_runtime_filters` | `true` | 配合 `skein_runtime_filter_wait_ms`：stage 没等到就先开始执行之后才收齐的 filter，仍用来裁剪这个 stage 尚未分出的 split（`skein_last_scans()` 的 `late_filter_pruned_splits`），并送到正在执行的 worker，过滤它们此后打开的 split（`late_filter_splits`）；`false` 表示丢弃这样的 filter |
| `skein_broadcast_max_bytes`  | `536870912`   | JOIN 较小一侧的文件（按过滤条件裁剪后）不超过这个大小时，每个 worker 把它读全，并在 worker 上执行 JOIN 和它上面的聚合、`DISTINCT`、top-n 或 `LIMIT`；`0` 表示没有 worker 把 JOIN 的一侧读全，这时 JOIN 由 `skein_shuffle_join` 决定 |
| `skein_shuffle_join`         | `true`        | worker 不能靠把一侧读全来执行的 JOIN，仍在 worker 上执行：两侧都超过 `skein_broadcast_max_bytes` 的 JOIN，以及无论大小、JOIN 类型都不允许读全的 JOIN（两张小表的 `FULL JOIN`、小表在保留全部行那一侧的 `LEFT JOIN`）。能把一侧读全的 JOIN 仍按读全的方式执行。执行方式：每个 worker 把两侧的行发给按 JOIN 键哈希选出的那个 worker，那个 worker 对收到的行做 JOIN 并返回结果。适用于两侧之间有等值条件的 inner、left、right、full、semi、anti JOIN。这种 JOIN 的一侧可以又是这样一个 JOIN（多张大表连续 JOIN），也可以是带分组键的聚合，这时聚合由 worker 按分组键交换后做完，不看 `skein_shuffle_aggregate`；每个 JOIN 和每个这样的聚合各有自己的一次交换。`skein_last_cuts()` 里记为 `join-shuffle`（JOIN 类型和键），JOIN 留在 initiator 上时记 `no-join-shuffle` 和原因。`false`：两侧各自把行返回 initiator，由 initiator 做 JOIN |
| `skein_setop_local_distinct` | `true`      | 打开 `skein_stage_graph` 时，`UNION`、`INTERSECT`、`EXCEPT`（非 `ALL`）每个要经交换的输入先在自己的 stage 里去重，每个 worker 对相等的行只发一行，交换的行数减少，结果不变。`INTERSECT ALL`、`EXCEPT ALL`、`UNION ALL` 保留每一行；不经交换的输入（`skein_exchange_elimination = 'on'` 让它留在原 stage）不单独去重。每个这样的输入在 `skein_last_cuts()` 中记一条 `setop-local-distinct` |
| `skein_rank_prune` | `true` | 打开 `skein_stage_graph` 时，只有一个 `rank()`、`dense_rank()` 或 `row_number()` 的窗口（有无 `PARTITION BY` 均可），若上面的过滤只保留不超过某个名次的行（`rk <= N`、`rk < N`、`rk = 1`），或上面的 top-n 按这个名次取行（`ORDER BY rk LIMIT n OFFSET m`，名次上界为 `n + m`），则先在输入 stage 里按每个 worker 的行算一遍这个窗口，只留名次不超过上界的行再交换；上面的窗口对收到的行重新算名次，结果不变。交换的行数减少，没有 `PARTITION BY` 的 `row_number()` 每个 worker 最多发上界那么多行。没有 `ORDER BY` 的 `LIMIT`、有多个表达式的窗口、其他窗口函数、只有下界的条件不裁剪。`skein_last_cuts()` 记 `rank-pruned`（窗口和上界）；有上界却不裁剪时记 `no-rank-prune`：窗口的输入不经交换（`skein_exchange_elimination = 'on'` 让它留在原 stage），或是各输入经交换的 `UNION ALL`。这条记录不会让任何算子留在本节点 |
| `skein_union_all_pushdown` | `true` | 打开 `skein_stage_graph` 时，`UNION ALL`（其下有分发的扫描）之上（可隔着投影）的常量 `LIMIT n OFFSET m` 或 top-n（`ORDER BY ... LIMIT n OFFSET m`）复制到 `UNION ALL` 的每个输入上，成为取 `n + m` 行、不带偏移的 `LIMIT` 或 top-n；上面的算子仍对收到的行做偏移和限制，结果不变。每个输入每个 worker 最多发 `n + m` 行。嵌套的 `UNION ALL` 每层各复制一次。`skein_last_cuts()` 记 `union-all-pushdown`（限制行数和输入个数）；百分比或非常量的 `LIMIT`、排序为 volatile 的 top-n 不复制，记 `no-union-all-pushdown`。这种 `UNION ALL` 之上（可隔着过滤和投影）有分组键的聚合，先在每个输入所在的 stage 做局部聚合、导出各组的状态，按分组键哈希发给合并它们的 stage：每个输入每个 worker 每组只发一行。`skein_last_cuts()` 记 `union-all-pushdown`（输入个数）；不能拆成两段的聚合（`DISTINCT` 聚合）、有多个 grouping set 的聚合、已导出状态的聚合（`EXPORT_STATE`）保持原样，记 `no-union-all-pushdown` 并写明原因；没有分组键的聚合保持原样。这些记录不会让任何算子留在本节点 |
| `skein_stage_graph_cte` | `true` | 打开 `skein_stage_graph` 和 `skein_shuffle_join` 时，物化 CTE（语句写的，或 DuckDB 为 `GROUPING SETS`、重复计算的聚合、关联子查询生成的）的所有引用都被同一个分布式扫描里的 join、集合运算、聚合或 top-n 读取时，CTE 体在这个扫描的 stage 里只执行一次，末尾 stage 按每个读者需要的分区方式给它单独发一条 exchange。含这种 CTE 的语句同样要经过 `skein_stage_graph_gate` 的判断。`skein_last_cuts()` 记 `cte` 和读者，或 `no-cte` 和原因。`false` 表示 CTE 照旧执行 |
| `skein_forward_exchange` | `true` | 配合 `skein_stage_graph_cte`：不需要按键读取 CTE 的读者（无分组聚合、top-n、每个 worker 都要读全量的 join 一侧）直接读本节点上 CTE 写出的行（`FORWARD`），不经过网络。`false` 表示这样的读者收到按全部列哈希分布的行，被无分组聚合或 top-n 读取的 CTE 照旧执行 |
| `skein_stage_rows_per_task` | `0` | 打开 `skein_stage_graph` 时：只读其他 stage 的 `FIXED` stage 按优化器估计的行数，每这么多行（向上取整）一个任务，最少 1 个，最多每个 worker 一个，只在前面这么多个 worker 上执行，`EXPLAIN` 写出每个 stage 的 `tasks=N`。没有估计时每个 worker 一个任务。经 `FORWARD` 相连的 stage 任务数相同，取其中最多的。另外，一个 stage 唯一的输出是一个 `FORWARD`、两端按这个设置任务数相同时，规划时把它并进读它的 stage（它的计划代替读者里的 exchange 扫描），`skein_last_cuts()` 记 `forward-merged`。`0`：每个 worker 一个任务 |
| `skein_merge_aggregates` | `true` | 打开 `skein_stage_graph` 和 `skein_shuffle_join` 时，join 或集合运算把多个分布式扫描合成一个之前，夹在其中一个扫描和它之间、原本由 initiator 完成的聚合或 `DISTINCT` 先按分组键放进一个 stage；只读了分布式扫描部分列的一侧也不再让 join 留在 initiator。join 或集合运算最终仍留在 initiator 时，为它切出的 stage 会被撤回。`false` 表示这样的 join 或集合运算留在 initiator |
| `skein_retry_lost_workers`   | `true`        | 节点在它的子查询回传任何一行之前丢失时（聚合、`DISTINCT`、top-n 都在最后才回传），把它领过的 split 交给其他节点，并在其中一个节点上重跑子查询；`false` 表示查询直接失败。写 `COPY` 文件的子查询、shuffle join 和 shuffle 聚合从不重跑。节点在开始回传之后丢失，查询总是失败 |
| `skein_distribute_catalog_tables` | `true`   | 语句里直接写已 attach 的 Iceberg catalog 的表名（`FROM lake.sales.orders`）时分布式执行这张表的扫描，效果与 `iceberg_cluster(catalog_table := ...)` 相同；worker 跑不了的扫描（当前事务写过的表，`UPDATE`、`DELETE`、`MERGE` 要改的表，读了 `filename` 等虚拟列）留在本节点。`false` 表示这类扫描全部留在本节点 |
| `skein_distribute_files`     | `true`        | 分布式执行语句里按路径给出的文件的扫描：多个文件的 `read_parquet` 或 `read_csv`，以及 `iceberg_scan('<路径>')`（效果与 `iceberg_cluster('<路径>')` 相同）。worker 跑不了的扫描留在本节点，见[按路径读的文件](#按路径读的文件)。`false` 让这类扫描全部留在本节点 |
| `skein_require_distributed`  | `false`       | 语句会在本节点而不是 worker 上读 Iceberg 表或多个 Parquet、CSV 文件时直接报错，并给出原因：表可以是 attach 的 catalog 里的表名、`iceberg_cluster`、`iceberg_scan`，或多个文件的 `read_parquet`、`read_csv`；原因可以是会话没有 worker、某个设置把语句留在本节点、worker 跑不了这个扫描。`UPDATE`、`DELETE`、`MERGE` 要改的表，以及直接由 manifest 回答的 `count(*)` 不算。适合生产环境和 CI：语句悄悄退回单节点执行在那里就是缺陷 |
| `skein_inline_shared_scans`  | `true`        | DuckDB 用同一份扫描结果计算多个聚合时（`count(DISTINCT a)` 与 `sum(b)` 并列），让每个聚合各扫一次表、各自在 worker 上执行；`false` 表示只扫一次，聚合在本节点做 |
| `skein_order_dependent`      | `allow`       | 结果依赖行处理顺序的语句（不带 `ORDER BY` 的 `first()`、不带 `ORDER BY` 的 `LIMIT` 等）：`allow` 照常分布式执行，返回 SQL 允许的任意一个结果；`local` 在本节点执行 |
| `skein_fallback`             | `scan`        | worker 上跑不了聚合、`DISTINCT`、top-n 或 `LIMIT` 的语句：`scan` 让 worker 扫描、过滤并返回行；`local` 整条语句在本节点执行 |
| `skein_worker_threads`       | `0`           | 本会话语句的每条子查询在 worker 上扫描用的线程数；`0` 表示用 worker 的全部线程。见[资源限制](#资源限制) |
| `skein_worker_memory_limit`  | （空）        | 本会话语句的每条子查询的算子在 worker 上最多占用的内存，超出后溢写，例如 `4GB`；空表示以 worker 允许的为准 |
| `skein_max_subquery_memory`  | （空）        | 在节点上设置：一条子查询的算子在本节点最多占用的内存；空表示节点不另设上限 |
| `skein_statement_memory_limit` | `80%` | 在节点上设置：一条语句在本节点上（所有 stage 合计）最多占用的不可淘汰内存，大小或 `memory_limit` 的百分比；各 stage 按分到的份额溢写，仍超出的语句失败；空表示不限 |
| `skein_multicast_memory_bytes` | `67108864` | 在节点上设置：写多条 exchange 的 stage，在某一条的读者比其他读者慢时，为它在内存里最多保留多少字节；超出的部分交给 buffer manager，内存不够时由它写到 `temp_directory` |
| `skein_query_timeout_ms`     | `0`           | 语句开始后经过这么久分布式扫描仍在执行，语句失败并取消它的子查询；`0` 表示不限制 |
| `skein_max_rows_to_read`     | `0`           | 一条语句的分布式扫描（所有扫描、所有节点合计）读取的行数超过这个值时，语句失败并取消它的子查询；`0` 表示不限制 |
| `skein_max_bytes_to_read`    | `0`           | 同上，按读取的字节数计；`0` 表示不限制 |
| `skein_max_statements`       | `256`         | 在节点上设置（`SET GLOBAL`）：该节点的会话同时执行的分布式语句数。语句在第一个分布式扫描启动前占一个名额，它的所有扫描共用这个名额，直到语句结束；超出的语句按到达顺序排队（`skein_statement_queue_wait_ms`），排队时不占线程。`skein_cluster_status()` 中为 `statements_running`、`statements_queued`、`statements_queued_total`；`0` 表示不限制 |
| `skein_statement_queue_wait_ms` | `60000`    | 分布式语句等待本节点 `skein_max_statements` 名额的最长时间，不超过 `skein_query_timeout_ms` 剩下的时间；之后以 `this node runs N distributed statements at a time (skein_max_statements) ...; waited N ms` 失败。`0` 表示立即失败 |
| `skein_max_subqueries`       | `0`           | 在节点上设置：节点同时执行的子查询数，超出的排队等待（shuffle join 和 shuffle 聚合的子查询不在节点上排队：语句重新询问扫描的所有节点，见 `skein_admission_wait_ms`）；`0` 表示不限制 |
| `skein_max_stages`           | `0`           | 在节点上设置：节点同时执行的 shuffle join 和 shuffle 聚合的 stage 数。子查询在准备时按节点要执行的 stage 数占名额；名额不够时语句重新询问扫描的所有节点（`skein_admission_wait_ms`）。`skein_cluster_status()` 中当前占用的名额为 `stages_running`；`0` 表示不限制 |
| `skein_admission_wait_ms`    | `10000`       | 扫描的某个节点没有名额（`skein_max_stages`、`skein_max_subqueries`）时，语句重新询问各节点的最长时间，不超过 `skein_query_timeout_ms` 剩下的时间；之后以 `node ... is busy: ...; waited N ms` 失败。`0` 表示立即失败 |
| `skein_connection_pool_size` | `64`          | 在节点上设置：节点保留多少个子查询用过的连接给之后启动的 stage，连接放回时重置为节点自己的设置；节点上没有其他打开的连接时不保留。`0` 表示不保留 |
| `skein_stage_drivers`        | `2`           | 在节点上设置：驱动节点上子查询各 stage 的线程数，与同时执行的子查询数和 stage 数无关。它们启动每个 stage 的计划，在数据库线程执行期间跟进（数据库没有自己的线程时自己执行它的任务），并发出它的行的结束；等行、等空间或等 runtime filter 的 stage 不占线程。`skein_cluster_status()` 中为 `stage_driver_threads`；`0` 表示 `threads` 的一半，至少一个 |
| `skein_query_history_size`  | `100`         | `skein_query_history()` 保留本进程最近多少条分布式语句；`0` 表示不保留 |

## 会话里有而 worker 没有的东西

worker 是同一个构建的另一个 DuckDB 进程。每条子查询会带上 initiator 会话的设置、secret 和已加载的扩展，除此之外什么都不带。语句用到其他东西时按下表处理；只要有算子留在 initiator 上，`skein_last_cuts()` 都会给出原因。

| 语句用到 | 结果 |
| --- | --- |
| 临时表、本地库或其他 attach 的库里的表、用 `read_csv` / `read_parquet` 读的单个文件 | 在 initiator 上读。与它的 JOIN 也在 initiator 上做，输入是 worker 扫描出来的行；JOIN 的键仍会作为运行时过滤下推到分布式扫描 |
| 宏（`CREATE MACRO`），标量宏和表宏 | 绑定语句时展开，worker 执行的是展开后的内容 |
| 会话里定义的类型（`CREATE TYPE ... AS ENUM`） | 随子计划一起下发 |
| `getvariable(...)`、`current_setting(...)`、预编译语句的参数、`now()` | 子计划下发之前替换成本次查询里的值；替换不了的参数所在的子计划留在 initiator 上 |
| 序列（`nextval`）等读取会话状态的函数 | 在 initiator 上计算，worker 负责扫描和过滤 |
| 客户端注册的函数（Python 或 C 写的 UDF） | 在 initiator 上计算；调用它的算子及其上面的部分都留在 initiator 上，原因是 `... (a function registered in this session, which workers do not have)`。不要在节点上注册同名函数：节点无法判断那是不是同一个函数 |
| 会话加载的扩展 | 每个节点在执行子查询时加载它。节点上没有这个扩展时语句失败：在每个节点上安装它，或者换一个没有加载它的会话执行 |
| 设置（`SET ...`） | 下发给 worker，描述节点自身的除外（线程数、内存、路径、`skein_*`）；`skein_session_settings()` 列出会下发的设置 |
| 位于 initiator 本机文件系统路径上的表 | 每个节点自己打开文件，所以这个路径必须在每个节点上都存在（共享挂载）。否则语句失败，报的是节点的错误，并附一句说明原因的提示。本进程内的 worker（`skein_local_workers`）读到的和会话读到的一样 |

## 查看运行状态

`EXPLAIN` 会显示语句在哪里被分布式执行：计划里被切走的部分由一个 `SKEIN_GATHER` 代替，它的框里写着 worker 执行的是什么（`Distributed`：`aggregate`、`aggregate-shuffle`、`distinct`、`topn`、`limit`、`join` 或 `scan`）、用了几个 worker、读的是哪张表，以及 worker 的子计划（每个算子一行，`↳` 前的缩进表示层级）。worker 之间交换行时（`aggregate-shuffle`，以及 shuffle join 之上的各种切法），子计划按 stage 逐段显示：`Stage <n>` 一行写明这个 stage 在哪里运行（`SOURCE`：含扫描的 stage，任务读 split；`FIXED`：只读其他 stage 的 stage，每个 worker 一个任务）、分成几个任务（`FIXED x3`：`skein_local_workers` 加上 `skein_cluster_nodes` 中的节点，节点最多取 `skein_max_nodes` 个；有节点没有应答时实际任务更少，以 `skein_last_report()` 为准）、读哪些 exchange（`reads exchange <e> (HASH of <keys>) from stage <i>`：stage `i` 写出的行中键哈希到本任务的那些；键是 JOIN 键或分组键的表达式文本，如 `k`、`(k + 1)`）以及写哪个 exchange（`writes exchange <e> (HASH of <keys>) to stage <m>`，最后一个 stage 是 `writes exchange <e> (GATHER) to the initiator`），后面是这个 stage 的算子（见 [shuffle join](#shuffle-join) 和 [shuffle 聚合](#shuffle-聚合)）。gather 以上的算子都在 initiator 上执行。`EXPLAIN ANALYZE` 还会给出发出的 split 总数，以及每个 worker 领到的 split 数和字节数、返回的行数和字节数、运行时间；worker 之间交换行时，还有它在每个 stage 发出和读到的行数（`shuffled stage 0 <out> out / <in> in, stage 1 <out> out / <in> in`）。下面这些函数以表的形式给出同样的信息，以及计划为什么这样切。

DuckDB 的进度条（`enable_progress_bar`，以及部分客户端的 `query_progress()`）能反映分布式扫描的进度：worker 已经读的行数，除以全部 split 的行数。worker 把一个 split 读完才计入，读取量最多每 100 毫秒上报一次。split 还没有全部列出时，总数用快照的总行数代替，所以裁剪掉大部分文件的扫描一开始走得慢，列完之后会跳一下。`read_parquet` 和 `read_csv` 的 split 不带行数，它们的进度按已读文件的字节数除以已列出文件的总字节数计算。worker 读 join 小表的部分计入这个 worker 的读取量，不计入扫描的进度。

`skein_cluster_status()` 返回每个节点的可达性、构建信息（`skein_version`、`duckdb_version`、`duckdb_build`，以及 `same_build`：是否与本节点的构建相同）和计数（子查询数、领取 split 的次数和等待时间、向 initiator 续期凭证的次数、扫描线程等 split 的时间（从没有 split 可读到它再次运行为止，包含 split 到达后等空闲线程的时间）、发出的行批次及其 chunk 数和字节数（`data_batches`、`data_chunks`、`data_compressed_batches`、`data_raw_bytes`、`data_wire_bytes`）和序列化、压缩所用的时间（`data_serialize_us`、`data_compress_us`），以及 shuffle join、shuffle 聚合当前打开（已准备或在执行）的交换数 `exchange_open` 和节点启动以来发出、读到的行数 `exchange_rows_out`、`exchange_rows_in`，以及节点同时驱动的 shuffle 子查询 stage 数的峰值 `stage_threads_peak` 和驱动它们的线程数 `stage_driver_threads`（见 `skein_stage_drivers`），子查询当前占用的 stage 名额 `stages_running`（见 `skein_max_stages`），以及本节点的语句为名额重新询问各节点的次数 `admission_retries`），`skein_last_scans()` 返回本会话上一条分布式查询中每个 worker 的执行情况，每个 worker 的每个 stage 一行（`stage`，编号与 `EXPLAIN` 相同；worker 之间不交换行的扫描只有一个 stage `0`，被跳过的节点只有一行）。不属于某个 stage 的数只在一行里给出：split 及其读取情况记在扫描它们的那个 stage 上，`rows` 和 `bytes` 记在返回它们的最后一个 stage 上；`elapsed_us` 是该 worker 的子查询的时间，它的每一行都相同。`exchange_rows_out` 和 `exchange_rows_in` 是该 worker 上这个 stage 发给下一个 stage 的行数和它从前面的 stage 读到的行数；没有交换的扫描、以及没有正常结束的 worker 为 0。`exchange_bytes_out` 是这个 stage 发出的行的字节数，按它们的 chunk 在内存中的大小计（与 `bytes` 同口径），最后一个 stage 为 0。写多条 exchange 的 stage，每条 exchange 各计一次行数。`spill_bytes`：写多条 exchange 的 stage 的行中因读者慢而交给 buffer manager 的字节数（超出 `skein_multicast_memory_bytes` 的部分，内存不够时写到 `temp_directory`），加上每个 stage 的算子在该 worker 上写到 `temp_directory` 的字节数；没有正常结束的 worker 为 0。`peak_memory_bytes` 是这条语句在该 worker 所在节点上、到该 worker 的子查询结束为止占用内存的峰值，它的每一行都相同：节点为这条语句的所有扫描运行的每个 stage 的算子缓冲区，加上 skein 在节点上为它暂存的行（从其他 worker 收到的、为慢读者保留的）；stage 运行时每隔几毫秒采样一次，比这更短的峰值可能漏掉。没有正常结束的 worker 为 0。`read_rows`、`read_bytes` 是它读完的 split 的行数和字节数，包括它在 join 中读的小表。行数是删除和过滤之前的：Iceberg 表按 manifest 的记录数，Parquet 文件按 row group 的行数，CSV 文件按读出的行数；字节数是 split 的大小。`scan_rows_out` 是扫描从这些 split 返回的行数，即删除和下推到扫描里的过滤之后的行数；有过滤筛掉行时小于 `read_rows`。被 `LIMIT` 或取消打断、没有读完的 split 不计。`filter_wait_us` 是等另一个 stage 的 runtime filter 的 stage（`skein_runtime_filter_wait_ms`）从 worker 启动到 initiator 放行等了多久，每个 worker 相同；其他 stage 为 0。这样的 stage 放行时带上发送 build 侧的 stage 的全部任务收集到的键：它们的范围，以及去重后不超过 `dynamic_or_filter_threshold` 个时的这些值本身。initiator 用它们枚举这个 stage 的扫描的 split，跳过被排除的文件（按分区或文件名；Iceberg 表按 manifest），worker 用它们过滤扫描的行；build 侧没有行时，扫描不分配任何 split。`runtime_filters` 也计入这样过滤的列数，`filter_pruned_splits` 是它们从文件扫描中裁掉的 split 数，该 stage 的每个 worker 相同。等待超时、不带过滤器放行的 stage，在 build 侧结束后仍会收到过滤器：initiator 用它们重新枚举 split，尚未分出的 split 中属于被排除文件的不再分出；`late_filter_pruned_splits` 是这样裁掉的 split 数，也计入 `filter_pruned_splits`。正在执行的 worker 也收到这些过滤器（worker 自己等 initiator 放行的时间（`skein_runtime_filter_wait_ms` 的两倍）先到、自行开始的 stage，同样收到之后到达的放行带的过滤器）：扫描此后打开的每个 split 都带上它们，Parquet 文件中按 row group 统计（整数和日期列的最小、最大值）被排除的 row group 不读，也不计入 `read_rows`，其余的行逐行过滤；`late_filter_splits` 是该 worker 上这样打开的 split 数。`filter_degraded` 说明这样的 stage 的 filter 为什么没有用上各任务收集到的全部内容，每个 filter 一个原因，以 `,` 连接（都完整时为 NULL）：`in-overflow` 表示键的不同值超过 `dynamic_or_filter_threshold`，只用了它们的范围；`task-unreadable` 表示某个任务收集到的内容无法读取，这个 filter 让所有行通过。`start_connect_us`、`start_session_us`、`start_plan_us`、`start_join_filter_us`、`start_physical_us`、`start_exec_us` 是这个 stage 在该 worker 上启动的各步耗时：取得连接（见 `skein_connection_pool_size`）、应用 initiator 的设置、解码计划、加上它自己的 join 的过滤器、生成物理计划、建立执行器；worker 没有运行的 stage 以及没有正常结束的 worker 为 NULL。`stopped` 为 true 表示这个 stage 没有执行完就结束了，因为已没有读者需要它的行：读它的各个 stage 的全部任务都在读完输入之前结束（例如其中的 `LIMIT` 已满），或者 initiator 上的读者提前结束，这时尚未结束的 stage 全部停下；这样的 stage 不算失败，它发出的只是一部分行。`topn_filter_splits` 只用于 `ORDER BY ... LIMIT` 与扫描表的扫描在同一个 stage 里、且第一个排序键是这个扫描的列的 stage（例如两者之间是与小表 `BROADCAST` 的 join）：每个任务把它所持有的行的边界（第 n 行的值）在变紧时报给 initiator，initiator 把所有任务中最紧的边界发回给它们，扫描此后打开的 split 都用它过滤，Parquet 文件中按 row group 统计（整数和日期列）被它排除的 row group 不读；它是该 worker 上这样打开的 split 数。其他 stage 为 0，包括单独一个扫描上的 `ORDER BY ... LIMIT`。`skein_last_cuts()` 返回上一条语句的计划切在哪里、哪些算子为什么留在 initiator 上、识别出哪些顺序相关的构造，以及 catalog 里的哪些表被分布式执行（`catalog-scan`）、哪些留在本节点（`no-catalog-scan`，带原因），按路径读的扫描同样有 `file-scan` 和 `no-file-scan`，`COPY` 的文件是否由 worker 写出（`copy`，或带原因的 `no-copy`），`skein_session_settings()` 返回本会话会下发给 worker 的设置。

`skein_last_report()` 是上一条语句的执行报告，每个分布式扫描一行：worker 执行了什么（`mode`：`aggregate`、`aggregate-shuffle`、`distinct`、`topn`、`limit`、`join`、`copy` 或 `scan`）及其子计划（worker 之间交换行时按 stage 逐段给出，每段以一行 `Stage <n>, ...:` 开头，写明它在哪里运行、分成几个任务（`FIXED x3`）以及读写的 exchange，与 `EXPLAIN` 相同），算子为什么留在 initiator 上，参与的节点和被跳过的节点，发出的 split 数以及这些文件的行数和字节数，worker 返回的行数和字节数（`scan` 档位下 `returned_ratio` 接近 1 说明过滤筛不掉多少行，大部分工作落在 initiator 上，见 `skein_fallback`），以及规划、启动子查询、到第一批行、全程的耗时，还有 worker 的读取量（`read_rows`、`read_bytes`，含义同 `skein_last_scans()`），以及各 stage 的 runtime filter 裁掉的 split 数（`filter_pruned_splits`，其中放行之后才到达的部分为 `late_filter_pruned_splits`，含义同 `skein_last_scans()`）。语句在本节点读的表是一行 `mode = 'local'`，`table_location` 是表名，带原因：整条语句都没有分布式执行时只有这一行，否则排在各个分布式扫描的行之后。

语句在本节点读了表，而会话并没有这样要求（`skein_fallback`、`skein_order_dependent`、`skein_distribute_catalog_tables`、`skein_distribute_files`）时，还会往 DuckDB 的日志里写一条 warning，DuckDB 的命令行会直接打印出来：`skein: lake.sales.orders is read on this node: ...`。其他客户端在 `CALL enable_logging(level = 'warning')` 之后从 `duckdb_logs` 里读。`skein_require_distributed` 把它变成报错。

## 查询历史与查询日志

`skein_query_history()` 列出本进程最近执行的分布式语句（跨会话，最早的在前）：`id`、`connection_id`、开始时间 `started`、耗时 `elapsed_us`、状态 `status`（`ok` 或 `error`）和 `error`、语句文本 `query`、计划切在哪里（`modes`，每个分布式扫描一项）、分布式扫描数 `scans`、单个扫描用到的最多节点数 `nodes` 和被跳过的节点 `skipped_nodes`，以及所有扫描合计读取和返回的量（`splits`、`split_bytes`、`returned_rows`、`returned_bytes`，以及含义同 `skein_last_scans()` 的 `read_rows`、`read_bytes`），以及它在单个节点上占用内存的最大峰值 `peak_memory_bytes` 和它的各 stage 在所有节点上写到 `temp_directory` 的字节数 `spill_bytes`（含义同 `skein_last_scans()`）。语句结束后才会出现在列表里；没有分布式执行的语句不记录。`skein_query_history_size`（默认 `100`）是保留的条数，只存在内存里；设为 `0` 则不保留。

每条这样的语句还会以 `info` 级别写进 DuckDB 的日志：`skein query ` 后面跟一行 JSON，字段与上面相同。`CALL enable_logging(level = 'info', storage = 'file', storage_path = '...')` 可以把日志写到文件供日志平台采集；也可以从 `duckdb_logs` 里读回来。

## 按路径读的文件

开启 `skein_distribute_files` 时，多个文件的 `read_parquet` 或 `read_csv`（`parquet_scan`、`read_csv_auto`，或者把文件直接当表名写）是一个分布式扫描，每个文件一个 split。计划里保留的仍是 DuckDB 绑定出来的扫描，所以文件只在 initiator 上列一次，分区列上的裁剪也和没有 skein 时一样；切分计划时剩下的文件就是要分发的 split。

文件的裁剪和切分：

- **分区列。** 语句里 hive 分区列上的过滤在切分计划之前就去掉了文件。在 initiator 上执行的 JOIN，它的键确定之后（分区列上的运行时过滤）也会去掉文件，与 DuckDB 自己的扫描一样；这时 `skein_last_scans()` 里的 split 数少于扫描的文件数。DuckDB 不给 CSV 扫描这种过滤，有没有 skein 都一样。
- **文件的统计信息。** initiator 不打开文件，所以不会按列的最小值、最大值去掉文件。拿到 Parquet 文件的 worker 读它的 footer，跳过被过滤排除的 row group；整个文件都被排除时就是跳过全部 row group。
- **大的 Parquet 文件。** 大于 `skein_split_max_bytes` 的文件分成几个 split，每个是文件的一部分行；worker 读起点落在这部分里的 row group，所以不管各份分给哪个节点，每个 row group 只读一次。文件大小取自列文件时得到的信息；大小未知的文件是一个 split。CSV 文件总是一个 split，由一个 worker 的多个线程读。

worker 用 DuckDB 的 Parquet reader 和语句里的选项读 Parquet 文件，列和类型以 initiator 上绑定的为准（reader 的 `bound_schema`），所以列与第一个文件不同的文件，读出来的结果与单机一致。

CSV 扫描的列和方言来自列表里的前几个文件（`files_to_sniff`，默认 10 个）。每个 worker 每条语句把这几个文件按同样的方式读一次，然后像 DuckDB 读扫描里的其他文件那样读分到的文件：文件符合扫描的方言就用它，否则用文件自己的。worker 开始时，扫描采样过的那几个文件必须还在。DuckDB 下推到 CSV reader 里的类型转换（`SELECT v::INTEGER FROM read_csv(..., ignore_errors = true)`）在 worker 的 reader 里同样生效。

以下扫描留在本节点，`skein_last_cuts()` 里记为 `no-file-scan`：

- `union_by_name`，或 `read_parquet` 的 `maximum_sample_files`：schema 由多个文件合并得到；
- schema 读自 100 个以上文件的 `read_csv`（`files_to_sniff`），或带 `store_rejects`、`rejects_table`、`rejects_scan` 的 `read_csv`：被拒绝的行要写进本会话的表；
- `schema`（按 field id 给列）和 `encryption_config`（密钥在本会话里）；
- 虚拟列（没有用 `filename` 选项却读 `filename`，没有用 `file_row_number` 选项却读 `file_row_number`，`file_index`）、`WITH ORDINALITY`、带采样的扫描；
- 文件分布在多个桶里，或者某个文件指定了打开它的 secret。

只有一个文件的扫描不处理，也不记录：它只会交给一个 worker 读。含 `read_csv` 的计划无法复制，而有两个设置要在计划的副本上试切：`skein_fallback = local` 时 CSV 文件上的聚合留在本节点；共用一次 CSV 扫描的几个聚合（`count(DISTINCT a)` 和 `sum(b)` 并列）在本节点上用 worker 扫描出来的行计算。`iceberg_scan('<路径>')` 改写成 `iceberg_cluster('<路径>')`，读了虚拟列或用了快照和版本以外的选项时留在本节点。

## shuffle join

JOIN 较小的一侧不超过 `skein_broadcast_max_bytes` 时，每个 worker 都把这一侧读全，然后在 worker 上执行 JOIN（broadcast join）。两张大表的 JOIN 不能这样做；JOIN 类型要保留“被读全的那一侧”的行时也不能（`FULL JOIN`、小表在左边的 `LEFT JOIN`）：每个 worker 都会把这些行返回一遍。`skein_shuffle_join`（默认打开）让这样的 JOIN 仍在 worker 上执行：每个 worker 把它读到的两侧的行发给按 JOIN 键哈希选出的那个 worker，那个 worker 对从所有 worker 收到的行做 JOIN。键相等的行落在同一个 worker 上，所以每个 worker 用 DuckDB 自己的 JOIN 处理一部分键。

```sql
SET skein_broadcast_max_bytes = 1;     -- 仅为演示：没有哪张表小到可以读全
SELECT o.k, count(*), sum(l.w) FROM orders o JOIN lineitem l ON o.k = l.k GROUP BY o.k;
SELECT kind, detail FROM skein_last_cuts();
-- join-shuffle   INNER join on k = k
-- aggregate-shuffle
```

这条语句在两个设置的不同取值下的切法（`skein_last_cuts()` 里除每张表的 `file-scan` 之外的记录）：

| `skein_broadcast_max_bytes` | `skein_shuffle_join` | 切法 | JOIN 在哪里做 |
| --- | --- | --- | --- |
| 有一张表放得下（默认值下是 512 MiB 以内的表） | `true` 或 `false` | `broadcast`、`aggregate-shuffle` | 每个 worker，各自把小表读全 |
| 没有表放得下（这里是 `1`），或 `0` | `true` | `join-shuffle`、`aggregate-shuffle`（`skein_shuffle_aggregate = 'off'` 时是 `aggregate`） | worker，各自处理键哈希到自己的行 |
| 没有表放得下，或 `0` | `false` | `scan`、`scan` | initiator，两张表的行都回到它那里 |

去掉 `GROUP BY` 后，第一行也是 `scan`、`scan`（只靠读全小表执行的 JOIN，要在它上面有算子被拆分时才切给 worker），第二行是 `join-shuffle`、`join`：worker 返回 JOIN 之后的行。

- **哪些 JOIN。** 两侧的表达式之间至少有一个等值条件（`=` 或 `IS NOT DISTINCT FROM`）的 inner、left、right、full、semi、anti JOIN。键可以是表达式（`a.k + 1 = b.k`）；等值两边的类型可以不同，DuckDB 先把它们转成同一类型再算哈希。JOIN 的其他条件由做 JOIN 的 worker 计算。broadcast 优先：能把一侧读全的 JOIN 不 shuffle。
- **哪些不行。** `skein_last_cuts()` 记 `no-join-shuffle` 和原因，JOIN 在 initiator 上对 worker 返回的行执行：两侧之间没有等值条件的 JOIN（`INNER join: no equality between its sides to spread the rows by`）；DuckDB 为 `NOT IN (SELECT ...)` 生成的 JOIN（`MARK join: what it returns for a row depends on all rows of the other side, of which a worker only has those with the keys that hash to it`）；某一侧不只是扫描、filter、projection、worker 能执行的 JOIN 以及它们之上的聚合，例如窗口函数（`INNER join: its right side: ...`）。它和 `no-shuffle` 一样只是说明：JOIN 下面的扫描照常分布式执行，`skein_last_report()` 不显示它。
- **多个 JOIN，以及 JOIN 下面的聚合。** shuffle join 的一侧可以又是一个 shuffle join，所以多张大表连续 JOIN 都在 worker 上执行，中间可以夹着靠读全小表执行的 JOIN。一侧也可以是带分组键的聚合，这时聚合的组由 worker 按分组键哈希分工做完，不看 `skein_shuffle_aggregate`，因为 JOIN 读的是做完的组。每个 shuffle join 和每个这样的聚合各有自己的一次交换。
- **JOIN 上面的算子。** 最上面那个 shuffle join 之上的 filter 和 projection 在做 JOIN 的那个 stage 里执行，它们顶上那个算子的 worker 部分也是：聚合（两阶段，由 initiator 合并；`skein_shuffle_aggregate` 为 `on`（默认）且有分组键时，worker 再用一个 stage 把组做完，`skein_last_cuts()` 记 `aggregate-shuffle`）、top-n、行数和偏移都是常量的 `LIMIT`，或 `DISTINCT`。顶上没有这些算子时切法是 `join`：worker 返回 JOIN 之后的行。
- **stage。** worker 执行的是一列 stage，`EXPLAIN` 里能看到：扫描的每一侧各一个 stage（`Stage 0`、`Stage 1`，`SOURCE`），各自 `writes exchange <s> (HASH of k) to stage 2`；做 JOIN 的 stage（`FIXED`）`reads exchange 0 (HASH of k) from stage 0`、`reads exchange 1 (HASH of k) from stage 1`，行写给下一个 JOIN 或 `(GATHER) to the initiator`。每个 worker 都执行每个 `SOURCE` stage 的一个任务；`FIXED` stage 的任务数按优化器估计的行数定（`skein_stage_rows_per_task`），可以少于 worker 数，这时只有前面几个 worker 执行它，`EXPLAIN` 在每个 stage 后写出 `tasks=N`。`skein_last_scans()` 里每个 worker 的每个 stage 一行，给出这个 stage 发出（`exchange_rows_out`）和读到（`exchange_rows_in`）的行数，`EXPLAIN ANALYZE` 按 worker 给出同样的数，`skein_cluster_status()` 按节点给出当前打开的交换数（`exchange_open`；没有这类语句在执行时为 0）和启动以来发出、读到的行数。不再需要行的 stage（一侧为空的 JOIN、已经满足的 `LIMIT`）会停止读取，发给它的在途行被丢弃，所以发出的行数可以大于读到的行数。
- **两侧之间的 runtime filter。** 关闭 `skein_stage_graph` 时，shuffle join 一侧的键不会用来过滤另一侧：`skein_runtime_filters` 针对的是 build 侧在一个节点上完整可见的 JOIN。开启时，扫描 probe 侧的 stage 先等发送 build 侧的 stage 生产完它的行（最多 `skein_runtime_filter_wait_ms`），带着收集到的键的过滤器开始执行；没等到就先开始的，过滤器收齐后仍会送到正在执行的扫描（见 `skein_late_runtime_filters`）。
- **什么时候关掉。** `SET skein_shuffle_join = false` 回到没有这个功能时的计划：这类 JOIN 两侧的行都回到 initiator，由它做 JOIN。节点之间连不通时用它，或者用来对比一条语句的两种计划。
- **节点、失败和限制**与 shuffle 聚合相同，见[下文](#shuffle-聚合)：节点之间要互相连接；节点丢失时语句失败；`skein_max_subqueries` 或 `skein_max_stages` 没有名额的节点让语句重新询问所有节点，而不是在节点上排队；`skein_exchange_buffer_bytes` 限制两个 worker 之间的在途数据。

## shuffle 聚合

分组聚合的 worker 为它见到的每个组返回一个中间状态。如果由 initiator 合并所有 worker 的状态并对每个组做 finalize，组很多时这次合并就是 initiator 的主要工作，而且随 worker 数增长。所以默认（`skein_shuffle_aggregate = 'on'`）组也由 worker 完成：每个 worker 把它聚合出的每个组发给按分组键哈希选出的那个 worker，那个 worker 合并从所有 worker 收到的组并做 finalize，initiator 只收集完成的行。`skein_last_cuts()` 里记为 `aggregate-shuffle`，`EXPLAIN` 把 worker 完成各组时执行的那一段列为最后一个 stage（聚合在扫描之上时是 `Stage 1`）。

- **适用的聚合。** `on` 对所有有分组键、只有一个 grouping set、没有 `GROUPING()` 的聚合生效，不管组有多少。其他聚合照 `off` 在 initiator 上合并，`skein_last_cuts()` 里记下原因（`no-shuffle`）；这只是说明，不是语句没有分布式执行的原因，`skein_last_report()` 不显示它。
- **聚合上面的算子。** 紧挨在 shuffle 聚合上面的 filter 和 projection，以及它们顶上的那个算子，会接进完成各组的那一段：每个 worker 在它完成的组上先执行一遍，initiator 只收集剩下的行。
  - 能拆成两阶段的聚合（与扫描之上的聚合拆法相同）：worker 对自己的组做聚合并返回中间状态，initiator 合并并 finalize。没有分组键时每个 worker 只返回一行。
  - top-n、行数和 offset 都是常量的 `LIMIT`、`DISTINCT`（不含 `DISTINCT ON`）：每个 worker 各做一遍，initiator 在它们返回的行上再做一遍。
  - 顶上没有上述算子时（`HAVING` 的结果直接返回、参与 JOIN 或进入窗口函数）：filter 以及最高的 filter 之下的 projection，这样只有通过过滤的组才传给 initiator。

  这时 `skein_last_cuts()` 在 `aggregate-shuffle` 之外多记一条 `shuffle-extended`，`detail` 列出接进去的算子（如 `filter, projection, topn worker limit 7`），`EXPLAIN` 里最后一个 stage 的顶部能看到它们。这些算子接不进去时记 `no-shuffle-extend` 和原因，它们留在 initiator 上对完成的组执行：表达式 worker 算不了（`random()`、会话里注册的函数），或者聚合的状态已经被优化器导出（`ROLLUP`）。链顶的算子接不进去时，它下面的 filter 仍然会接进 final 段，这时同一条语句同时记 `no-shuffle-extend` 和 `shuffle-extended`。`no-shuffle-extend` 和 `no-shuffle` 一样只是说明，`skein_last_report()` 不显示。聚合上面的其他部分（JOIN、窗口函数、不带 `LIMIT` 的 `ORDER BY`、上面没有 filter 的 projection）在 initiator 上执行，不留记录。
- **为什么默认打开。** 用 `test/bench/bench.py agg` 在 TPC-H scale factor 2 的 `lineitem` 上实测，4 个节点，每个 2 核：

  | 组数 | 耗时 关 → 开 | initiator CPU 关 → 开 | 节点 CPU 关 → 开 |
  | --- | --- | --- | --- |
  | 3,000,000（`l_orderkey`） | 0.194 → 0.143 s | 0.322 → 0.015 s | 0.566 → 0.983 s |
  | 400,000（`l_partkey`） | 0.163 → 0.156 s | 0.128 → 0.015 s | 0.866 → 1.093 s |
  | 4（TPC-H Q1） | 0.078 → 0.076 s | 0.016 → 0.015 s | 0.422 → 0.426 s |

  组多的两条语句在外层用一个聚合对各组计数、求和，这个聚合也由 worker 执行（见上一条），每个 worker 只返回一行。组数在几十万以上时，initiator 的 CPU 降到原来的八分之一以下，语句一样快或更快；只用 1 个节点时两条查询的耗时与关闭时相当（0.464 → 0.449 s、0.292 → 0.289 s）。代价在节点上：每个组要多经过一次网络、多合并一次，这几次测量里节点 CPU 多了 26% 和 74%。组很少时没有变化。节点之间连不通，或者瓶颈在节点而不在 initiator 时，把它关掉。
- **节点之间要互相连接。** 这一条和后面几条对 shuffle join 同样成立，只是交换的是 JOIN 两侧的行而不是组。initiator 先让每个节点做好准备，接收它负责的组，然后各节点才开始执行，把其他节点负责的组推给它们，用的是 initiator 在 `skein_cluster_nodes` 里写的那个节点的地址。所以每个节点都必须能用这些地址连到其他每个节点（相应地设置 `skein_listen_address`），而不只是 initiator 能连到它们；`127.0.0.1` 只在所有节点都在同一台机器上时可用。
- **进程内 worker。** 进程内 worker（`skein_local_workers`）与节点混用时，每个进程内 worker 和节点一样负责一部分组，节点通过本进程监听的地址把组推给它们。
- **节点丢失时语句失败**，`skein_retry_lost_workers` 打开也一样：其他 worker 已经收下了它产出的组，无法再取一次。一个节点上的错误让语句以这个错误失败。
- **`skein_max_subqueries` 和 `skein_max_stages`** 不让 shuffle 聚合的子查询在节点上排队：节点做准备时就占一个名额，并按它在本节点要执行的 stage 数占 stage 名额。其他节点在它们执行期间从它们读数据，两条这样的语句如果各自在对方节点上等名额，会永远等下去。没有名额的节点回答 busy；initiator 让扫描的所有节点放弃已准备的部分，停顿一会儿（逐次加倍，最多 200 ms）后整体重新询问，最多 `skein_admission_wait_ms`（且不超过 `skein_query_timeout_ms` 剩下的时间），之后语句以 `node ... is busy: ...; waited N ms` 失败。
- **缓冲和启动。** worker 发往每个负责合并的 worker 的在途组最多 `skein_exchange_buffer_bytes` 字节，满了就等对方读走，等待时不占线程。节点做好准备后如果一直没有被要求执行（initiator 已经不在了），30 秒后丢弃准备好的状态。这个设置取 initiator 会话的值，随子查询下发。
- **运行情况。** `skein_last_scans()` 给出每个 worker 发进交换和从交换读到的行数（`exchange_rows_out`、`exchange_rows_in`，每个 worker 的每个 stage 一行），`EXPLAIN ANALYZE` 按 worker 给出同样的数，`skein_last_report()` 的 `mode` 是 `aggregate-shuffle` 并给出每个 stage 的计划，`skein_cluster_status()` 按节点给出当前打开的交换数（`exchange_open`；没有 shuffle join 或 shuffle 聚合在执行时为 0）和启动以来发出、读到的行数。

## 用 COPY 写出

`COPY (SELECT ...) TO '<目录>'` 写的是一个目录的文件、写出的行又是分布式扫描过滤和投影之后的行（包括 worker 执行的与小表的 JOIN）时，由 worker 执行。每个 worker 写自己那些 split 的行，返回 DuckDB 的 `COPY` 返回的内容；initiator 把它们合起来，所以语句返回的列与单机相同：`Count`，带 `RETURN_FILES` 时是 `Count` 和 `Files`，带 `RETURN_STATS` 时每个文件一行。`skein_last_cuts()` 里记为 `copy`，`EXPLAIN` 里 worker 的子计划有 `COPY_TO_FILE`。

- **哪些语句。** 写目录的：`PARTITION_BY`、`PER_THREAD_OUTPUT`、`FILE_SIZE_BYTES`。写单个文件的 `COPY` 只能由一个节点写，也就是本节点，输入是 worker 扫描出来的行。写出的行由聚合、`DISTINCT`、`LIMIT` 或大表之间的 JOIN 产生时也一样：worker 执行其中它们能做的部分，结果由 initiator 写（记为 `no-copy`）。
- **文件名。** 默认的命名或带 `{i}` 的 `FILENAME_PATTERN` 下，每个 worker 都从 0 开始计数，所以计数前面加上节点名：`data_node-9411_0.parquet`，进程内 worker 是 `data_local-0_0.parquet`。带 `{uuid}` 或 `{uuidv7}` 的命名原样使用。
- **目标目录。** `COPY` 对目标只做一次的事由 initiator 在 worker 开始之前做：目录里有文件、又没有给 `OVERWRITE`、`OVERWRITE_OR_IGNORE` 或 `APPEND` 时报错；给了 `OVERWRITE` 时把文件删掉。之后 worker 不再检查目录里已有什么，直接写。
- **失败。** 与 DuckDB 自己的 `COPY` 相同：语句失败时，写在本机路径下的东西会被删掉（文件，以及语句创建的目录）；写在 `s3://` 这类远程路径下的保留。丢失的节点领过的 split 不会交给其他节点重跑（`skein_retry_lost_workers` 不适用）：丢失的节点已经写出的那部分会被再写一遍。语句直接失败。
- **worker 往哪里写。** 远程目标由每个 worker 用 initiator 会话里适用于它的 secret 写。本机路径由进程内的 worker（`skein_local_workers`）写；`skein_cluster_nodes` 里配了节点时这样的语句由本节点写（`no-copy`），因为节点会写到它们各自的磁盘上。

## 资源限制

- `skein_worker_threads`（在 initiator 的会话里设置）：它的每条子查询在 worker 上扫描时使用的线程数。这个值随子查询下发；`0` 表示用 worker 的全部线程（worker 上的 `threads`）。进程内 worker 同样遵守。
- `skein_query_timeout_ms`（在 initiator 的会话里设置）：语句开始后经过这么长时间，分布式扫描仍在执行，语句就以 `the statement ran longer than skein_query_timeout_ms` 失败，所有 worker 上的子查询都被取消。时间从语句开始算起，但只有分布式扫描会检查是否超时；语句的其余部分由 DuckDB 的 `max_execution_time` 负责。如果超时那一刻有 worker 正在等 split，报错末尾会带 `Split requests held:`，列出哪些节点在等哪个扫描、等了多久，以及这些扫描还有哪些节点的队列里有 split：这说明语句是卡住了，不是慢。被扣住的请求连续 30 秒没有任何节点取走或读完 split 时，同样的内容也会作为一条 warning（`split requests are held and nothing changes`）写进 DuckDB 的日志。
- `skein_max_rows_to_read`、`skein_max_bytes_to_read`（在 initiator 的会话里设置）：一条语句的分布式扫描最多读取的行数和字节数，按语句的所有扫描（JOIN 的两侧、`UNION` 的各部分）和所有节点合计。读取超过上限的语句以 `Out of Range Error` 失败（`the statement read more than skein_max_rows_to_read (N) rows`），所有 worker 上的子查询都被取消。计入的是 worker 读完的 split：删除和过滤之前的行数，以及它的字节数，与 `read_rows`、`read_bytes` 一致；split 读完才计入，所以语句最多会超出上限时各 worker 正在读的那些 split。每条语句从 0 开始计数。
- `skein_max_subqueries`（在节点上用 `SET GLOBAL` 设置）：节点同时执行的子查询数。超出的子查询在节点上排队；排队期间它没有领任何 split，所以这些 split 会被正在执行的节点读走；语句结束或被取消时它会离开队列。`skein_cluster_status()` 按节点显示当前排队的数量（`queued`，包含在 `running` 里）、累计排过队的数量（`queued_total`）和累计等待时间（`queue_wait_us`）。shuffle join 和 shuffle 聚合的子查询不在节点上排队：节点做准备时就占一个名额，没有名额时语句在 `skein_admission_wait_ms` 内重新询问扫描的所有节点，之后以 `node ... is busy: its N places for sub-queries (skein_max_subqueries) are taken; waited N ms` 失败（见[shuffle 聚合](#shuffle-聚合)）。
- `skein_max_stages`（在节点上用 `SET GLOBAL` 设置）：节点同时执行的 shuffle join 和 shuffle 聚合的 stage 数。子查询准备时按节点要执行的 stage 数占名额，结束时归还；占不全的按上面的方式处理，最终以 `node ... is busy: its N places for stages (skein_max_stages) are taken; waited N ms` 失败。`skein_cluster_status()` 按节点显示当前占用的名额（`stages_running`）和该节点作为 initiator 时语句重新询问的次数（`admission_retries`）。

- `skein_worker_memory_limit`（在 initiator 的会话里设置，例如 `'4GB'`）：它的每条子查询的算子（聚合和 JOIN 的哈希表、排序）在 worker 上最多占用的内存，超出后溢写到 worker 的 `temp_directory`。这个值随子查询下发；空表示以 worker 允许的为准。
- `skein_max_subquery_memory`（在节点上用 `SET GLOBAL` 设置）：一条子查询的算子在本节点最多占用的内存。子查询取两者中较小的值，所以会话可以要得比节点允许的少，但不能更多。

- `skein_statement_memory_limit`（在节点上用 `SET GLOBAL` 设置，默认 `80%`）：一条语句在本节点上所有 stage 合计最多占用的内存，可以写大小（`'4GB'`）或节点 `memory_limit` 的百分比（`'80%'`）；空表示不限。每个 stage 的算子上限是它的 K 分之一，K 为该 stage 启动时这条语句所有 scan 在本节点上正在执行的 stage 数（本 scan 在本节点上的 stage 数更多时取后者），上面两个设置要得更少时取更少的。stage 执行时采样语句占用的、buffer manager 无法淘汰的内存：被 pin 住的块、算子在块之外分配的内存（`list`、`string_agg` 的状态，不能溢写）和 skein 为它缓冲的行。超出上限的语句失败，并且只有它失败：它在本节点上的子查询被取消，报错为 `Out of Memory Error`：`skein: statement <id> used <n> of memory on node <node>, over skein_statement_memory_limit (<limit>)`。同一进程内的 worker（`skein_local_workers`）各算一个节点。窗口函数不管 `operator_memory_limit`，一直 pin 住它的分区，只在节点 `memory_limit` 不够时才溢写；所以带窗口函数的语句超过上限就会失败，即使节点内存还很充裕。

前两个设置和第三个分给 stage 的份额，都是给执行子查询的连接设置 DuckDB 的 `operator_memory_limit`：限制的是算子占用的内存，也就是子查询主要的内存开销（分组很多的第一阶段聚合），不包括扫描本身的缓冲。节点整体的内存仍由节点上的 `memory_limit` 限制。

节点间连接有两个固定的上限，不是配置项：

- 一批行数据由一次调用携带，一次调用最多 2147483648 字节（brpc 的 `max_body_size`，skein 把它从 64 MiB 调大）。数据按 `skein_wire_max_frame_bytes` 攒批，所以只有单个 chunk 的行特别宽时才会达到这个上限；这时发送的节点让语句失败，报错为 `a batch of N bytes for node ... is larger than a call between nodes carries`。
- 发往同一个节点的连接上，等待写出的数据最多 1073741824 字节（brpc 的 `socket_max_unwritten_bytes`，从 64 MiB 调大）。超过后新的调用以 `the connection to node ... is overcrowded` 失败。`skein_exchange_buffer_bytes` 让单条语句发往一个节点的在途数据远低于这个值；慢网络上同时跑很多语句时才可能达到。

一小时内没有语句使用的节点连接会被关闭，下次需要时重新建立。

## 升级集群

子计划是序列化后的 DuckDB 计划，所以一条查询用到的节点必须和它的 initiator 是同一个构建：skein 版本相同，DuckDB 构建也相同。initiator 遇到构建不同的节点时，处理方式和连不上的节点一样：跳过它，查询在其余节点上执行；`skein_last_report()` 的 `skipped_nodes` 会列出这个节点和双方的版本，`skein_cluster_status()` 里它的 `same_build` 是 `false`。只有当与 initiator 构建相同的节点一个都不剩时，查询才会失败。节点之间的调用有自己的协议版本号（目前是 8），每条子查询也按它检查。因此新旧节点可以并存：

1. 在旧节点旁边启动新构建的节点（换端口或换机器），或者逐个替换旧节点。节点在执行子查询时被停掉，那条查询会失败；空闲时停掉则没有影响。
2. 把客户端逐个切换到新构建。每个客户端的 `skein_cluster_nodes` 里同时列出新旧全部节点，它只会使用与自己构建相同的那些。
3. 旧构建的客户端全部切换完之后，停掉旧节点，并把它们从 `skein_cluster_nodes` 里去掉。

在任意客户端上执行 `SELECT address, same_build, skein_version, duckdb_version FROM skein_cluster_status()` 可以看到升级进行到哪一步。

协议版本 5 之前的构建在普通 TCP 上使用自己的协议；从版本 5 起节点之间使用 brpc。两者完全不互通：在一方的客户端看来，另一方的节点是不可达，而不是构建不同（`reachable = false`，`error` 是调用失败的原因，并出现在 `skipped_nodes` 里）。上面的步骤仍然适用，因为每个客户端只用它连得上的节点；已经删除的设置（`skein_pool_idle_seconds`、`skein_exchange_open_timeout_ms`、`skein_gather_buffer_chunks`）要从设置它们的脚本里去掉，否则脚本会报错。

协议版本 8 随 shuffle join 一起引入：子查询里带的是 worker 要执行的各个 stage 和它们之间的交换，之前是一个计划，shuffle 聚合再加上完成各组的那一段。版本 8 的节点与版本 5 到 7 的节点互相连得上，但不为对方执行任何东西：在一方的客户端看来，另一方的节点是构建不同（`same_build = false`，并带着双方的版本出现在 `skipped_nodes` 里），所以上面的步骤照常适用。升级后计划会变：`skein_shuffle_join` 默认打开，以前由 initiator 执行的两张大表的 JOIN 改由 worker shuffle 后执行，这时节点之间要用 `skein_cluster_nodes` 里的地址互相连接，和 shuffle 聚合一样。节点之间连不通，或者想保留旧构建的计划时，设置 `skein_shuffle_join = false`。`skein_last_scans()` 多了一列 `stage`，每个 worker 的每个 stage 一行；把它的行数当节点数的脚本要加上 `WHERE stage = 0`。
