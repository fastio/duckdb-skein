# skein 的配置

[English](configuration.md) | 简体中文

skein 的配置项，以及查看集群和查询运行情况的函数。配置项就是普通的 DuckDB 设置：`SET skein_cluster_nodes = '...'`。

## 配置项

| 配置项                       | 默认值        | 含义                                                         |
| ---------------------------- | ------------- | ------------------------------------------------------------ |
| `skein_cluster_nodes`        | `''`          | 分布式扫描使用的 worker 节点，逗号分隔的 `host:port` 列表    |
| `skein_port`                 | 未设置        | 本节点接收子查询的端口，设置后即启动监听                     |
| `skein_listen_address`       | `127.0.0.1`   | 监听绑定的地址                                               |
| `skein_node_id`              | `node-<port>` | 本节点在集群中的名称                                         |
| `skein_local_workers`        | `0`           | 额外的进程内 worker 数；为 `0` 且没有配置节点时扫描在本地执行 |
| `skein_split_readahead`      | `2`           | worker 的扫描在线程之外预先缓冲的 split 数；到 initiator 的往返较慢时会自动调高 |
| `skein_split_max_bytes`      | `268435456`   | 大于这个大小的数据文件按行号范围切成若干份分发，每份约这么大，让多个节点能同时读一个大文件；每份读起始行落在自己范围内的 row group，所以只有一个 row group 的文件仍由一个节点读（各份先归文件所属的节点，其他节点没有别的活时再来取）；`0` 表示每个文件整个分发 |
| `skein_wire_compression`     | `auto`        | 节点发出的数据帧的压缩方式：`auto`（lz4 能让数据更快送达时才压缩）、`lz4`、`none`。在 worker 节点上设置 |
| `skein_wire_max_frame_bytes` | `262144`      | 节点把多少字节的行攒成一个数据帧（最大 1 MB）；`0` 表示每个 chunk 单独发送。在 worker 节点上设置 |
| `skein_split_affinity`       | `true`        | 把文件交给按路径哈希选出的节点，让各节点的文件缓存对任何 initiator 都有效；`false` 表示谁先要就给谁 |
| `skein_steal_wait_ms`        | `0`           | 还没领过任务的节点，它名下的 split 保留多久之后才允许其他节点取走 |
| `skein_gather_buffer_chunks` | `16`          | initiator 为每个 worker 缓冲的 chunk 数，超过后让 worker 暂停 |
| `skein_allow_approx`         | `false`       | 允许 worker 预聚合合并结果可能与单机不同的近似聚合（`approx_quantile`） |
| `skein_runtime_filters`      | `true`        | JOIN 的 build 侧做完后，用它的键的范围（build 侧较小时是键本身）裁剪 probe 侧分布式扫描的文件，并在 worker 上过滤行 |
| `skein_broadcast_max_bytes`  | `536870912`   | JOIN 较小一侧的文件（按过滤条件裁剪后）不超过这个大小时，每个 worker 把它读全，并在 worker 上执行 JOIN 和它上面的聚合、`DISTINCT`、top-n 或 `LIMIT`；`0` 表示所有 JOIN 都在本节点做 |
| `skein_retry_lost_workers`   | `true`        | 节点在它的子查询回传任何一行之前丢失时（聚合、`DISTINCT`、top-n 都在最后才回传），把它领过的 split 交给其他节点，并在其中一个节点上重跑子查询；`false` 表示查询直接失败。节点在开始回传之后丢失，查询总是失败 |
| `skein_distribute_catalog_tables` | `true`   | 语句里直接写已 attach 的 Iceberg catalog 的表名（`FROM lake.sales.orders`）时分布式执行这张表的扫描，效果与 `iceberg_cluster(catalog_table := ...)` 相同；worker 跑不了的扫描（当前事务写过的表，`UPDATE`、`DELETE`、`MERGE` 要改的表，读了 `filename` 等虚拟列）留在本节点。`false` 表示这类扫描全部留在本节点 |
| `skein_require_distributed`  | `false`       | 语句会在本节点而不是 worker 上读 Iceberg 表时直接报错，并给出原因：表可以是 attach 的 catalog 里的表名、`iceberg_cluster` 或 `iceberg_scan`；原因可以是会话没有 worker、某个设置把语句留在本节点、worker 跑不了这个扫描。`UPDATE`、`DELETE`、`MERGE` 要改的表，以及直接由 manifest 回答的 `count(*)` 不算。适合生产环境和 CI：语句悄悄退回单节点执行在那里就是缺陷 |
| `skein_inline_shared_scans`  | `true`        | DuckDB 用同一份扫描结果计算多个聚合时（`count(DISTINCT a)` 与 `sum(b)` 并列），让每个聚合各扫一次表、各自在 worker 上执行；`false` 表示只扫一次，聚合在本节点做 |
| `skein_order_dependent`      | `allow`       | 结果依赖行处理顺序的语句（不带 `ORDER BY` 的 `first()`、不带 `ORDER BY` 的 `LIMIT` 等）：`allow` 照常分布式执行，返回 SQL 允许的任意一个结果；`local` 在本节点执行 |
| `skein_fallback`             | `scan`        | worker 上跑不了聚合、`DISTINCT`、top-n 或 `LIMIT` 的语句：`scan` 让 worker 扫描、过滤并返回行；`local` 整条语句在本节点执行 |
| `skein_pool_idle_seconds`    | `60`          | 一条子查询结束后，到节点的连接留给下一条子查询用多久；`0` 表示每条子查询新建连接 |

## 查看运行状态

`skein_cluster_status()` 返回每个节点的可达性和计数（子查询数、领取 split 的次数和等待时间、向 initiator 续期凭证的次数、扫描线程没有 split 可读的时间、数据帧的数量和字节数以及发送耗时的构成、接受的连接数），`skein_last_scans()` 返回本会话上一条分布式查询中每个 worker 的执行情况，`skein_last_cuts()` 返回上一条语句的计划切在哪里、哪些算子为什么留在 initiator 上、识别出哪些顺序相关的构造，以及 catalog 里的哪些表被分布式执行（`catalog-scan`）、哪些留在本节点（`no-catalog-scan`，带原因），`skein_session_settings()` 返回本会话会下发给 worker 的设置。

`skein_last_report()` 是上一条语句的执行报告，每个分布式扫描一行：worker 执行了什么（`mode`：`aggregate`、`distinct`、`topn`、`limit` 或 `scan`）及其子计划，算子为什么留在 initiator 上，参与的节点和被跳过的节点，发出的 split 数以及这些文件的行数和字节数，worker 返回的行数和字节数（`scan` 档位下 `returned_ratio` 接近 1 说明过滤筛不掉多少行，大部分工作落在 initiator 上，见 `skein_fallback`），以及规划、启动子查询、到第一批行、全程的耗时。语句在本节点读的表是一行 `mode = 'local'`，`table_location` 是表名，带原因：整条语句都没有分布式执行时只有这一行，否则排在各个分布式扫描的行之后。

语句在本节点读了表，而会话并没有这样要求（`skein_fallback`、`skein_order_dependent`、`skein_distribute_catalog_tables`）时，还会往 DuckDB 的日志里写一条 warning，DuckDB 的命令行会直接打印出来：`skein: lake.sales.orders is read on this node: ...`。其他客户端在 `CALL enable_logging(level = 'warning')` 之后从 `duckdb_logs` 里读。`skein_require_distributed` 把它变成报错。
