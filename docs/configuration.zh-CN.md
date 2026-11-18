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
| `skein_worker_threads`       | `0`           | 本会话语句的每条子查询在 worker 上扫描用的线程数；`0` 表示用 worker 的全部线程。见[资源限制](#资源限制) |
| `skein_worker_memory_limit`  | （空）        | 本会话语句的每条子查询的算子在 worker 上最多占用的内存，超出后溢写，例如 `4GB`；空表示以 worker 允许的为准 |
| `skein_max_subquery_memory`  | （空）        | 在节点上设置：一条子查询的算子在本节点最多占用的内存；空表示节点不另设上限 |
| `skein_query_timeout_ms`     | `0`           | 语句开始后经过这么久分布式扫描仍在执行，语句失败并取消它的子查询；`0` 表示不限制 |
| `skein_max_subqueries`       | `0`           | 在节点上设置：节点同时执行的子查询数，超出的排队等待；`0` 表示不限制 |
| `skein_query_history_size`  | `100`         | `skein_query_history()` 保留本进程最近多少条分布式语句；`0` 表示不保留 |

## 会话里有而 worker 没有的东西

worker 是同一个构建的另一个 DuckDB 进程。每条子查询会带上 initiator 会话的设置、secret 和已加载的扩展，除此之外什么都不带。语句用到其他东西时按下表处理；只要有算子留在 initiator 上，`skein_last_cuts()` 都会给出原因。

| 语句用到 | 结果 |
| --- | --- |
| 临时表、本地库或其他 attach 的库里的表、用 `read_csv` / `read_parquet` 读的文件 | 在 initiator 上读。与它的 JOIN 也在 initiator 上做，输入是 worker 扫描出来的行；JOIN 的键仍会作为运行时过滤下推到分布式扫描 |
| 宏（`CREATE MACRO`），标量宏和表宏 | 绑定语句时展开，worker 执行的是展开后的内容 |
| 会话里定义的类型（`CREATE TYPE ... AS ENUM`） | 随子计划一起下发 |
| `getvariable(...)`、`current_setting(...)`、预编译语句的参数、`now()` | 子计划下发之前替换成本次查询里的值；替换不了的参数所在的子计划留在 initiator 上 |
| 序列（`nextval`）等读取会话状态的函数 | 在 initiator 上计算，worker 负责扫描和过滤 |
| 客户端注册的函数（Python 或 C 写的 UDF） | 在 initiator 上计算；调用它的算子及其上面的部分都留在 initiator 上，原因是 `... (a function registered in this session, which workers do not have)`。不要在节点上注册同名函数：节点无法判断那是不是同一个函数 |
| 会话加载的扩展 | 每个节点在执行子查询时加载它。节点上没有这个扩展时语句失败：在每个节点上安装它，或者换一个没有加载它的会话执行 |
| 设置（`SET ...`） | 下发给 worker，描述节点自身的除外（线程数、内存、路径、`skein_*`）；`skein_session_settings()` 列出会下发的设置 |
| 位于 initiator 本机文件系统路径上的表 | 每个节点自己打开文件，所以这个路径必须在每个节点上都存在（共享挂载）。否则语句失败，报的是节点的错误，并附一句说明原因的提示。本进程内的 worker（`skein_local_workers`）读到的和会话读到的一样 |

## 查看运行状态

`EXPLAIN` 会显示语句在哪里被分布式执行：计划里被切走的部分由一个 `SKEIN_GATHER` 代替，它的框里写着 worker 执行的是什么（`Distributed`：`aggregate`、`distinct`、`topn`、`limit` 或 `scan`）、用了几个 worker、读的是哪张表，以及 worker 的子计划（每个算子一行，`↳` 前的缩进表示层级）。gather 以上的算子都在 initiator 上执行。`EXPLAIN ANALYZE` 还会给出发出的 split 总数，以及每个 worker 领到的 split 数和字节数、返回的行数和字节数、运行时间。下面这些函数以表的形式给出同样的信息，以及计划为什么这样切。

DuckDB 的进度条（`enable_progress_bar`，以及部分客户端的 `query_progress()`）能反映分布式扫描的进度：worker 已经读完的 split 的行数，除以全部 split 的行数。split 还没有全部列出时，总数用快照的总行数代替，所以裁剪掉大部分文件的扫描一开始走得慢，列完之后会跳一下。

`skein_cluster_status()` 返回每个节点的可达性、构建信息（`skein_version`、`duckdb_version`、`duckdb_build`，以及 `same_build`：是否与本节点的构建相同）和计数（子查询数、领取 split 的次数和等待时间、向 initiator 续期凭证的次数、扫描线程没有 split 可读的时间、数据帧的数量和字节数以及发送耗时的构成、接受的连接数），`skein_last_scans()` 返回本会话上一条分布式查询中每个 worker 的执行情况，`skein_last_cuts()` 返回上一条语句的计划切在哪里、哪些算子为什么留在 initiator 上、识别出哪些顺序相关的构造，以及 catalog 里的哪些表被分布式执行（`catalog-scan`）、哪些留在本节点（`no-catalog-scan`，带原因），`skein_session_settings()` 返回本会话会下发给 worker 的设置。

`skein_last_report()` 是上一条语句的执行报告，每个分布式扫描一行：worker 执行了什么（`mode`：`aggregate`、`distinct`、`topn`、`limit` 或 `scan`）及其子计划，算子为什么留在 initiator 上，参与的节点和被跳过的节点，发出的 split 数以及这些文件的行数和字节数，worker 返回的行数和字节数（`scan` 档位下 `returned_ratio` 接近 1 说明过滤筛不掉多少行，大部分工作落在 initiator 上，见 `skein_fallback`），以及规划、启动子查询、到第一批行、全程的耗时。语句在本节点读的表是一行 `mode = 'local'`，`table_location` 是表名，带原因：整条语句都没有分布式执行时只有这一行，否则排在各个分布式扫描的行之后。

语句在本节点读了表，而会话并没有这样要求（`skein_fallback`、`skein_order_dependent`、`skein_distribute_catalog_tables`）时，还会往 DuckDB 的日志里写一条 warning，DuckDB 的命令行会直接打印出来：`skein: lake.sales.orders is read on this node: ...`。其他客户端在 `CALL enable_logging(level = 'warning')` 之后从 `duckdb_logs` 里读。`skein_require_distributed` 把它变成报错。

## 查询历史与查询日志

`skein_query_history()` 列出本进程最近执行的分布式语句（跨会话，最早的在前）：`id`、`connection_id`、开始时间 `started`、耗时 `elapsed_us`、状态 `status`（`ok` 或 `error`）和 `error`、语句文本 `query`、计划切在哪里（`modes`，每个分布式扫描一项）、分布式扫描数 `scans`、单个扫描用到的最多节点数 `nodes` 和被跳过的节点 `skipped_nodes`，以及所有扫描合计读取和返回的量（`splits`、`split_bytes`、`returned_rows`、`returned_bytes`）。语句结束后才会出现在列表里；没有分布式执行的语句不记录。`skein_query_history_size`（默认 `100`）是保留的条数，只存在内存里；设为 `0` 则不保留。

每条这样的语句还会以 `info` 级别写进 DuckDB 的日志：`skein query ` 后面跟一行 JSON，字段与上面相同。`CALL enable_logging(level = 'info', storage = 'file', storage_path = '...')` 可以把日志写到文件供日志平台采集；也可以从 `duckdb_logs` 里读回来。

## 资源限制

- `skein_worker_threads`（在 initiator 的会话里设置）：它的每条子查询在 worker 上扫描时使用的线程数。这个值随子查询下发；`0` 表示用 worker 的全部线程（worker 上的 `threads`）。进程内 worker 同样遵守。
- `skein_query_timeout_ms`（在 initiator 的会话里设置）：语句开始后经过这么长时间，分布式扫描仍在执行，语句就以 `the statement ran longer than skein_query_timeout_ms` 失败，所有 worker 上的子查询都被取消。时间从语句开始算起，但只有分布式扫描会检查是否超时；语句的其余部分由 DuckDB 的 `max_execution_time` 负责。
- `skein_max_subqueries`（在节点上用 `SET GLOBAL` 设置）：节点同时执行的子查询数。超出的子查询在节点上排队；排队期间它没有领任何 split，所以这些 split 会被正在执行的节点读走；语句结束或被取消时它会离开队列。`skein_cluster_status()` 按节点显示当前排队的数量（`queued`，包含在 `running` 里）、累计排过队的数量（`queued_total`）和累计等待时间（`queue_wait_us`）。

- `skein_worker_memory_limit`（在 initiator 的会话里设置，例如 `'4GB'`）：它的每条子查询的算子（聚合和 JOIN 的哈希表、排序）在 worker 上最多占用的内存，超出后溢写到 worker 的 `temp_directory`。这个值随子查询下发；空表示以 worker 允许的为准。
- `skein_max_subquery_memory`（在节点上用 `SET GLOBAL` 设置）：一条子查询的算子在本节点最多占用的内存。子查询取两者中较小的值，所以会话可以要得比节点允许的少，但不能更多。

两者都是给执行子查询的连接设置 DuckDB 的 `operator_memory_limit`：限制的是算子占用的内存，也就是子查询主要的内存开销（分组很多的第一阶段聚合），不包括扫描本身的缓冲。节点整体的内存仍由节点上的 `memory_limit` 限制。

## 升级集群

子计划是序列化后的 DuckDB 计划，所以一条查询用到的节点必须和它的 initiator 是同一个构建：skein 版本相同，DuckDB 构建也相同。initiator 遇到构建不同的节点时，处理方式和连不上的节点一样：跳过它，查询在其余节点上执行；`skein_last_report()` 的 `skipped_nodes` 会列出这个节点和双方的版本，`skein_cluster_status()` 里它的 `same_build` 是 `false`。只有当与 initiator 构建相同的节点一个都不剩时，查询才会失败。因此新旧节点可以并存：

1. 在旧节点旁边启动新构建的节点（换端口或换机器），或者逐个替换旧节点。节点在执行子查询时被停掉，那条查询会失败；空闲时停掉则没有影响。
2. 把客户端逐个切换到新构建。每个客户端的 `skein_cluster_nodes` 里同时列出新旧全部节点，它只会使用与自己构建相同的那些。
3. 旧构建的客户端全部切换完之后，停掉旧节点，并把它们从 `skein_cluster_nodes` 里去掉。

在任意客户端上执行 `SELECT address, same_build, skein_version, duckdb_version FROM skein_cluster_status()` 可以看到升级进行到哪一步。
