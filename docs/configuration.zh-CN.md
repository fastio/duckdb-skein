# skein 的配置

[English](configuration.md) | 简体中文

skein 的配置项，以及查看集群和查询运行情况的函数。配置项就是普通的 DuckDB 设置：`SET skein_cluster_nodes = '...'`。

## 配置项

| 配置项                       | 默认值        | 含义                                                         |
| ---------------------------- | ------------- | ------------------------------------------------------------ |
| `skein_cluster_nodes`        | `''`          | 分布式扫描使用的 worker 节点，逗号分隔的 `host:port` 列表。为空时：如果设置了 `skein_etcd_endpoints`，使用注册在 etcd 里的节点，见 [从 etcd 获取节点](#从-etcd-获取节点) |
| `skein_max_nodes`            | `0`           | 一个分布式扫描最多使用 `skein_cluster_nodes` 中的几个节点；`0` 表示全部使用。节点按地址和表的哈希排名，同一张表的扫描总是用同一批节点（命中它们的文件缓存），不同的表分散到整个集群；连不上的节点由排名下一位补上，排在更后面的节点不会被连接 |
| `skein_etcd_endpoints`       | `''`          | etcd（v3.4 及以上）的客户端地址，逗号分隔的 `[http://\|https://]host:port` 列表，按顺序尝试。设置后，本进程从 etcd 读取集群的节点，供 `skein_cluster_nodes` 为空的会话的语句使用，并在监听期间把自己注册进去。只能全局设置，并且要在其他 `skein_etcd_*` 设置之后；`RESET` 会停止这一切并把本节点从 etcd 里去掉。所有 `skein_etcd_*` 设置都不会随会话设置传给 worker。见 [从 etcd 获取节点](#从-etcd-获取节点) |
| `skein_etcd_prefix`          | `/skein/nodes/` | 节点在 etcd 里的 key 是它加上节点地址。共用一个 etcd 的多个集群要用不同的前缀 |
| `skein_etcd_ttl`             | `10`          | 节点无声消失后多少秒从 etcd 里消失：它的 key 所绑定租约的时长，2 到 3600。节点在这段时间里续三次租约；etcd 没有把变更通知给它的进程，也按这个频率读节点 |
| `skein_etcd_register`        | `true`        | 本进程开始监听后是否注册自己。只发起语句、临时监听一个端口（`skein_port = 0`）的会话应设为 `false`：注册之后别的会话的语句会把子查询发给它，它一退出这些语句就失败 |
| `skein_etcd_user`            | `''`          | 本进程访问 etcd 用的用户，配合 `skein_etcd_password`；为空表示不认证。它需要能读写前缀下的 key，并能申请租约 |
| `skein_etcd_password`        | `''`          | `skein_etcd_user` 的密码。端点不是 `https` 时它以明文在网络上传输 |
| `skein_etcd_ca_file`         | `''`          | PEM 文件，`https` 端点的证书必须由其中的 CA 签发；为空时连接加密但不校验证书。不比较证书里的名字和端点地址 |
| `skein_etcd_config_prefix`  | `''`          | 集群配置在 etcd 里的位置：每个节点应用其中的设置、扩展、secret、catalog、视图和宏，并在它们变化时跟着改。为空表示不读。不能包含 `skein_etcd_prefix`，也不能被它包含。要在 `skein_etcd_endpoints` 之前设置。见[从 etcd 获取配置](#从-etcd-获取配置) |
| `skein_etcd_config_cache`   | `''`          | 本进程把最后一次从 etcd 读到的配置存在这个文件里，启动时连不上 etcd 就应用它；为空表示不存。存的就是 etcd 里的内容，所以是 `${env:...}` 这样的引用，不是解析出来的凭证 |
| `skein_etcd_config_poll_ms` | `2000`        | 本进程多久检查一次配置，至少 100：重试失败的项、检查设置有没有漂移；etcd 没有把变更通知给它时，还按这个间隔（最长 2 秒）问 etcd 配置有没有变。要在 `skein_etcd_endpoints` 之前设置 |
| `skein_on_cluster_timeout_ms` | `180000`    | 带 `ON CLUSTER` 的语句等各节点应用所写内容的最长时间，超时则报错并指出哪些节点没有应用 |
| `skein_config_drift`        | `report`      | 配置里的设置在本节点上被改了（`SET GLOBAL`）时怎么办：`report` 在 `skein_config_items()` 里报告，`correct` 在下一次轮询时改回去 |
| `skein_config_inline_secrets` | `false`     | 本节点是否接受凭证直接写在 etcd 里的 secret，而不是写成 `${env:NAME}` 或 `${file:/path}` |
| `skein_port`                 | 未设置        | 本节点接收子查询的端口，设置后即启动监听：一个 brpc 服务端，在这一个端口上接收其他节点的全部调用（`0` 表示取一个空闲端口） |
| `skein_listen_address`       | `127.0.0.1`   | 监听绑定的地址，也是其他节点连接本节点用的地址；不能是 `0.0.0.0`。要在 `skein_port` 之前设置。回环地址（`127.x.x.x`、`localhost`、`::1`）以外的地址都要求设置 `skein_cluster_secret` |
| `skein_cluster_secret`       | `''`          | 集群中所有节点和客户端共用的密钥，只能全局设置，要在 `skein_port` 之前设置。节点之间的连接出示用它生成的凭据（对时间和节点名的 HMAC-SHA256），由对端校验；密钥不同的节点会被拒绝，在 `skein_cluster_status()` 里显示为不可达，`error` 中含 `refused`。不开 TLS（下面三个设置）时，凭据以及节点之间的其他数据都以明文在网络上传输：能读到网络的人能读到数据行和会话的 secret，并且可以在五分钟内重放它看到的凭据。修改只对新连接生效。不随会话设置下发给 worker |
| `skein_tls_cert_file`        | `''`          | PEM 文件：本节点出示给其他节点的证书，后面跟着它到 CA 之间的各级证书。与下面两个设置一起打开节点之间的 TLS，连接两端都有证书：本节点的监听只接受 TLS 连接（TLS 1.2 及以上），且对端必须出示该 CA 签发的证书；本节点调用其他节点时出示自己的证书，也只连证书由该 CA 签发的节点。不比较证书里的名字和节点地址。只能全局设置，要在 `skein_port` 之前设置；三个里只设了一部分，或者某个文件 OpenSSL 读不了，节点不会开始监听，并指出是哪一个。修改只对新连接生效。节点和客户端必须一致：一方开了 TLS、一方没开，互相连不上（`skein_cluster_status()` 里节点显示为不可达，开了 TLS 的一方 `error` 中含 `TLS`）。不随会话设置下发给 worker。见[节点之间的 TLS](#节点之间的-tls) |
| `skein_tls_key_file`         | `''`          | PEM 文件：`skein_tls_cert_file` 里那张证书的私钥，不能带口令加密 |
| `skein_tls_ca_file`          | `''`          | PEM 文件：签发各节点证书的 CA 证书。请用一个只给本集群的节点和客户端签证书的 CA：它签的任何证书都会被当作集群成员 |
| `skein_node_id`              | `node-<port>` | 本节点在集群中的名称，须唯一：节点重名时语句直接报错         |
| `skein_local_workers`        | `0`           | 额外的进程内 worker 数；为 `0` 且没有配置节点时扫描在本地执行 |
| `skein_split_readahead`      | `2`           | worker 的扫描在线程之外预先缓冲的 split 数；到 initiator 的往返较慢时会自动调高 |
| `skein_split_max_bytes`      | `268435456`   | 大于这个大小的数据文件按行号范围切成若干份分发，每份约这么大，让多个节点能同时读一个大文件；每份读起始行落在自己范围内的 row group，所以只有一个 row group 的文件仍由一个节点读（各份先归文件所属的节点，其他节点没有别的活时再来取）。适用于 Iceberg 表的数据文件和 `read_parquet` 的 Parquet 文件，不适用于 CSV 文件；`0` 表示每个文件整个分发 |
| `skein_wire_compression`     | `lz4`         | 节点发出的行批次（发给 initiator，以及发给与它交换行的其他 worker）的压缩方式：`none`、`lz4`，或 `auto`：对一部分批次试用 lz4，压缩后不超过原大小的 85% 且速度不低于 300 MB/s 时才继续使用（它判断不了网络快慢：网络快时压缩的开销比省下的还多）。在 worker 节点上设置 |
| `skein_wire_max_frame_bytes` | `262144`      | 节点把多少字节的行攒成一个批次（最大 1 MB）；`0` 表示每个 chunk 单独发送。在 worker 节点上设置 |
| `skein_split_affinity`       | `true`        | 把文件交给按路径哈希选出的节点，让各节点的文件缓存对任何 initiator 都有效；`false` 表示谁先要就给谁。节点读完自己的文件后，只在另一个节点已结束、已丢失、超过 `skein_steal_wait_ms` 仍未领任务，读得慢到会比空闲节点更晚读到那些文件，或已经让空闲节点等了 `skein_split_wait_ms` 时，才取走它的文件；在那之前，跟得上的节点保留自己的文件 |
| `skein_copy_success_file`    | `false`       | 由 worker 写文件的 `COPY` 在所有 worker 结束后往目标里写一个带语句标记的 `_SUCCESS` 文件，见[用 COPY 写出](#用-copy-写出) |
| `skein_steal_wait_ms`        | `0`           | 还没领过任务的节点，它名下的 split 保留多久之后才允许其他节点取走 |
| `skein_split_wait_ms`        | `100`         | 节点读完自己的文件后，等“跟得上的节点”名下 split 的最长时间，到时间就取走一个；`0` 表示不等，直接取 |
| `skein_gather_buffer_bytes`  | `33554432`    | 一次分布式扫描在 initiator 上为所有 worker 一共缓冲多少字节的行，超过后让 worker 暂停：带来更多行的调用要等 initiator 读走之前的行才得到应答 |
| `skein_allow_approx`         | `false`       | 允许 worker 预聚合合并结果可能与单机不同的近似聚合（`approx_quantile`） |
| `skein_exchange_buffer_bytes` | `33554432`   | worker 发往每个接收方的在途行最多多少字节，超过后等待：发给 initiator 的，以及经交换发给每个 worker 的；接收的 worker 从它读的每个 stage 收下的行也不超过这么多，超过后让发送方暂停 |
| `skein_exchange_total_buffer_bytes` | `1073741824` | worker 发往所有接收方的在途行合计最多多少字节：接收方很多时，每个接收方分到其中一份，取代 `skein_exchange_buffer_bytes`，至少一个批次 |
| `skein_runtime_filters`      | `true`        | JOIN 的 build 侧做完后，用它的键的范围（build 侧较小时是键本身）裁剪 probe 侧分布式扫描的文件，并在 worker 上过滤行 |
| `skein_runtime_filter_wait_ms` | `200` | 开启 `skein_runtime_filters` 时：一个 stage 的扫描能被另一个 stage 里的 JOIN 过滤（JOIN 的 build 侧经交换到达）时，这个 stage 等发送 build 侧的 stage 的所有任务生产完它们的行后才开始执行，最多等这么多毫秒，超时后不带过滤器执行（过滤器收齐后仍会裁剪尚未分出的 split，并过滤正在执行的扫描此后打开的 split）。`skein_last_cuts()` 对每个等待的 stage 记 `stage-start-after`，`skein_last_scans()` 给出等了多久（`filter_wait_us`）。这个 stage 自己计划里的 JOIN、build 侧是每个 worker 经交换拿到全部行的一侧（它自己读的 BROADCAST）时也等：等待期间它把这一侧全部收下，最多 2 GiB（更大的一侧，剩下的部分等待结束后再发送），发送这一侧的 stage 因此能结束。如果被等的 stage 在等待期间生产不完它的行（它读这个 stage 的行，或者读 build 侧的 stage 就是这个 stage（上述 BROADCAST 除外）或在等读它的行的东西），就不等。被等的 stage 经多条交换发送它的行、build 侧是其中一条时，它在生产完时就上报过滤器：其他交换的读者还没收下的行先暂存（超过 `skein_multicast_memory_bytes` 的部分计入 `skein_last_scans()` 的 `spill_bytes`），之后再送出，所以即使这个 stage 自己读其中一条交换，也可以等它的过滤器。build 侧也可以是交换送来的行去重后的键（只有分组键的聚合或 `DISTINCT`，可隔着只取列的投影），`IN`、`EXISTS` 子查询就是这样：过滤器是同一个 |
| `skein_runtime_filter_max_build_rows` | `0` | 配合 `skein_runtime_filter_wait_ms`：只有优化器估计 JOIN 的 build 侧不超过这么多行时才等它的过滤器；`0` 表示不限 |
| `skein_runtime_filter_bloom_max_bytes` | `1048576` | 配合 `skein_runtime_filter_wait_ms`：发送这类过滤器 build 侧的任务同时为每个键收集一个 bloom filter，大小按优化器估计的 build 侧行数每行 12 位（向上取 2 的幂，至少 64 字节），估计不到行数时就取这个值；按估计超过这个值时不收集，并在 `skein_last_scans().filter_degraded` 中写 `bloom-over-limit`。某个键的去重值多于 `dynamic_or_filter_threshold` 时使用它：扫描只保留键在范围内且可能在 bloom filter 中的行。没有用上的 bloom filter 在 `skein_last_scans().filter_degraded` 中写明原因：按估计超过上限，或 build 侧行数超过位数的一半为 `bloom-over-limit`，会把超过 30% 的其他键误判为存在为 `bloom-fpp`。小于 `64` 时不收集 |
| `skein_late_runtime_filters` | `true` | 配合 `skein_runtime_filter_wait_ms`：stage 没等到就先开始执行之后才收齐的 filter，仍用来裁剪这个 stage 尚未分出的 split（`skein_last_scans()` 的 `late_filter_pruned_splits`），并送到正在执行的 worker，过滤它们此后打开的 split（`late_filter_splits`）；`false` 表示丢弃这样的 filter |
| `skein_rank_prune` | `true` | 只有一个 `rank()`、`dense_rank()` 或 `row_number()` 的窗口（有无 `PARTITION BY` 均可），若上面的过滤只保留不超过某个名次的行（`rk <= N`、`rk < N`、`rk = 1`），或上面的 top-n 按这个名次取行（`ORDER BY rk LIMIT n OFFSET m`，名次上界为 `n + m`），则下面那个 stage 的每个任务先按自己的行算一遍这个窗口，只留名次不超过上界的行再交换；上面的窗口对收到的行重新算名次，结果不变。交换的行数减少。没有 `ORDER BY` 的 `LIMIT`、有多个表达式的窗口、其他窗口函数、只有下界的条件不裁剪。`skein_last_cuts()` 记 `cascades-rank-pruned`（窗口和上界） |
| `skein_retry_lost_workers`   | `true`        | 节点在它的子查询回传任何一行之前丢失时（聚合、`DISTINCT`、top-n 都在最后才回传），把它领过的 split 交给其他节点，并在其中一个节点上重跑子查询；`false` 表示查询直接失败。写 `COPY` 文件的子查询、worker 之间交换行的子查询从不重跑。节点在开始回传之后丢失，查询总是失败 |
| `skein_distribute_catalog_tables` | `true`   | 语句里直接写已 attach 的 Iceberg catalog 的表名（`FROM lake.sales.orders`）时分布式执行这张表的扫描，效果与 `iceberg_cluster(catalog_table := ...)` 相同；worker 跑不了的扫描（当前事务写过的表，`UPDATE`、`DELETE`、`MERGE` 要改的表，读了 `filename` 等虚拟列）留在本节点。`false` 表示这类扫描全部留在本节点 |
| `skein_distribute_files`     | `true`        | 分布式执行语句里按路径给出的文件的扫描：多个文件的 `read_parquet` 或 `read_csv`，以及 `iceberg_scan('<路径>')`（效果与 `iceberg_cluster('<路径>')` 相同）。worker 跑不了的扫描留在本节点，见[按路径读的文件](#按路径读的文件)。`false` 让这类扫描全部留在本节点 |
| `skein_require_distributed`  | `false`       | 语句会在本节点而不是 worker 上读 Iceberg 表或多个 Parquet、CSV 文件时直接报错，并给出原因：表可以是 attach 的 catalog 里的表名、`iceberg_cluster`、`iceberg_scan`，或多个文件的 `read_parquet`、`read_csv`；原因可以是会话没有 worker、某个设置把语句留在本节点、worker 跑不了这个扫描。`UPDATE`、`DELETE`、`MERGE` 要改的表，以及直接由 manifest 回答的 `count(*)` 不算。适合生产环境和 CI：语句悄悄退回单节点执行在那里就是缺陷 |
| `skein_inline_shared_scans`  | `true`        | DuckDB 用同一份扫描结果计算多个聚合时（`count(DISTINCT a)` 与 `sum(b)` 并列），让每个聚合各扫一次表、各自在 worker 上执行；`false` 表示只扫一次，聚合在本节点做 |
| `skein_order_dependent`      | `allow`       | 结果依赖行处理顺序的语句（不带 `ORDER BY` 的 `first()`、不带 `ORDER BY` 的 `LIMIT` 等）：`allow` 照常分布式执行，返回 SQL 允许的任意一个结果；`local` 在本节点执行 |
| `skein_fallback`             | `scan`        | worker 只能扫描和过滤、做不了 JOIN、聚合、`DISTINCT`、top-n 或 `LIMIT` 的语句：`scan` 让 worker 把行返回；`local` 整条语句在本节点执行 |
| `skein_worker_threads`       | `0`           | 本会话语句的每条子查询在 worker 上扫描用的线程数；`0` 表示用 worker 的全部线程。见[资源限制](#资源限制) |
| `skein_worker_memory_limit`  | （空）        | 本会话语句的每条子查询的算子在 worker 上最多占用的内存，超出后溢写，例如 `4GB`；空表示以 worker 允许的为准 |
| `skein_max_subquery_memory`  | （空）        | 在节点上设置：一条子查询的算子在本节点最多占用的内存；空表示节点不另设上限 |
| `skein_statement_memory_limit` | `80%` | 在节点上设置：一条语句在本节点上（所有 stage 合计）最多占用的不可淘汰内存，大小或 `memory_limit` 的百分比；各 stage 按分到的份额溢写，仍超出的语句失败；空表示不限 |
| `skein_multicast_memory_bytes` | `67108864` | 在节点上设置：写多条 exchange 的 stage，在某一条的读者比其他读者慢时，为它在内存里最多保留多少字节；超出的部分交给 buffer manager，内存不够时由它写到 `temp_directory` |
| `skein_query_timeout_ms`     | `3600000`     | 语句开始后经过这么久分布式扫描仍在执行，语句失败并取消它的子查询；`0` 表示不限制 |
| `skein_node_timeout_ms`      | `15000`       | 本会话语句的子查询在某个节点上执行期间，节点这么久没有应答就放弃它：还能重跑时把子查询交给别的节点重跑（`skein_retry_lost_workers`），否则语句失败。`0` 表示不探测节点，节点卡住时语句一直等到 `skein_query_timeout_ms` |
| `skein_max_rows_to_read`     | `0`           | 一条语句的分布式扫描（所有扫描、所有节点合计）读取的行数超过这个值时，语句失败并取消它的子查询；`0` 表示不限制 |
| `skein_max_bytes_to_read`    | `0`           | 同上，按读取的字节数计；`0` 表示不限制 |
| `skein_max_statements`       | `256`         | 在节点上设置（`SET GLOBAL`）：该节点的会话同时执行的分布式语句数。语句在第一个分布式扫描启动前占一个名额，它的所有扫描共用这个名额，直到语句结束；超出的语句按到达顺序排队（`skein_statement_queue_wait_ms`），排队时不占线程。`skein_cluster_status()` 中为 `statements_running`、`statements_queued`、`statements_queued_total`；`0` 表示不限制 |
| `skein_statement_queue_wait_ms` | `60000`    | 分布式语句等待本节点 `skein_max_statements` 名额的最长时间，不超过 `skein_query_timeout_ms` 剩下的时间；之后以 `this node runs N distributed statements at a time (skein_max_statements) ...; waited N ms` 失败。`0` 表示立即失败 |
| `skein_max_subqueries`       | `0`           | 在节点上设置：节点同时执行的子查询数，超出的排队等待（worker 之间交换行的子查询不在节点上排队：语句重新询问扫描的所有节点，见 `skein_admission_wait_ms`）；`0` 表示不限制 |
| `skein_max_stages`           | `0`           | 在节点上设置：节点同时执行的、worker 之间交换行的子查询的 stage 数。子查询在准备时按节点要执行的 stage 数占名额；名额不够时语句重新询问扫描的所有节点（`skein_admission_wait_ms`）。`skein_cluster_status()` 中当前占用的名额为 `stages_running`；`0` 表示不限制 |
| `skein_admission_wait_ms`    | `10000`       | 扫描的某个节点没有名额（`skein_max_stages`、`skein_max_subqueries`）时，语句重新询问各节点的最长时间，不超过 `skein_query_timeout_ms` 剩下的时间；之后以 `node ... is busy: ...; waited N ms` 失败。`0` 表示立即失败 |
| `skein_connection_pool_size` | `64`          | 在节点上设置：节点保留多少个子查询用过的连接给之后启动的 stage，连接放回时重置为节点自己的设置；节点上没有其他打开的连接时不保留。`0` 表示不保留 |
| `skein_stage_drivers`        | `2`           | 在节点上设置：驱动节点上子查询各 stage 的线程数，与同时执行的子查询数和 stage 数无关。它们启动每个 stage 的计划，在数据库线程执行期间跟进（数据库没有自己的线程时自己执行它的任务），并发出它的行的结束；等行、等空间或等 runtime filter 的 stage 不占线程。`skein_cluster_status()` 中为 `stage_driver_threads`；`0` 表示 `threads` 的一半，至少一个 |
| `skein_query_history_size`  | `100`         | `skein_query_history()` 保留本进程最近多少条分布式语句；`0` 表示不保留 |
| `skein_wire_window_bytes`    | `8388608`     | 本节点的发送方发给同一个接收方、尚未得到应答的调用里最多有多少字节的批次；比它大的批次单独发送。在发送的节点上设置 |
| `skein_cascades_node_count`  | `0`           | Cascades 优化器按几个节点规划，最多 256；`0` 表示取会话的 worker 数 |
| `skein_cascades_cost_config` | （空）        | Cascades 优化器的代价系数，JSON 格式（`network_weight`、`sequential_weight`、`exchange_fixed_overhead` 等）；没有给出的系数取默认值（`exchange_fixed_overhead` 为 3000：一次交换的固定开销相当于读约 100 KB，见[代价标定](#代价标定)）。`exchange_fixed_overhead` 设为 `0` 时交换没有启动开销，小语句也分成 stage 执行，测试就是这样用的 |
| `skein_cascades_task_limit`  | `0`           | Cascades 优化器一次搜索最多执行多少个任务，超过就放弃；`0` 表示取默认值 |
| `skein_cascades_stat_hints`  | （空）        | Cascades 优化器规划时使用的表统计信息，JSON 格式，按表名给出：`cardinality`、`avg_row_bytes`、`column_bytes`、`distinct_keys`。用于测试和对比计划；空表示用扫描报告的统计信息 |
| `skein_force_shuffle_aggregation` | `false`  | Cascades 优化器只考虑按分组键把行分布到各节点的聚合 |
| `skein_partial_aggregation_before_shuffle` | `true` | Cascades 优化器考虑在 shuffle 之前先在每个节点上聚合 |
| `skein_aggregation_pushdown` | `true`        | Cascades 优化器考虑把聚合的第一阶段下推到 JOIN 之下 |
| `skein_broadcast_row_limit` | `15000000` | 有等值键的 JOIN，每个节点都要保留的那一侧估计行数超过这个值时，Cascades 优化器改用 shuffle 而不是 broadcast；另一侧（按估计字节数）超过所有节点合计要保留量的十倍时除外。`0` 表示不限制。它只看估计值：实际比估计大的一侧仍然会被 broadcast，靠溢写完成 |
| `skein_iceberg_distinct_counts` | `true`     | Cascades 优化器规划时使用 Iceberg 快照的统计文件里各列的去重值个数 |
| `skein_iceberg_bucket_exchange` | `true` | 配合 `skein_iceberg_bucket_distribution`：按某列分桶的表与没有按它分桶的输入按该列连接时，后者的行经 exchange 发到读对应桶文件的节点 |
| `skein_iceberg_bucket_distribution` | `true` | 文件按同一列分在相同桶里的 Iceberg 表（`bucket[N]` 分区字段），按该列连接和分组时不做 exchange：每个节点读整桶 |
| `skein_runtime_filter_cost`  | `false`     | Cascades 优化器给"键能过滤 probe 侧某个扫描"的 join（`skein_runtime_filters`）计价时，算上过滤器预计丢掉的行：probe 侧的不同键中 build 侧没有的那一部分，这些行从扫描到 join 一路上的代价从 join 子树的代价里扣掉。`EXPLAIN` 和 `skein_cascades_last()` 在这样的 join 上显示 `filter keeps=<比例>`。它只是在计划之间做选择时用的估计，不改变实际运行哪些过滤器 |
| `skein_parquet_value_spans`  | `true`      | 没有数过的去重值个数时，Cascades 优化器认为 Parquet 文件的整数列和日期列的去重值不超过扫描的第一个文件里该列最小值到最大值之间的取值个数 |
| `skein_cte_stages`           | `true`      | 物化 CTE 的所有读者都在同一个分布式扫描里时，它的体作为该扫描的 stage 执行；`false`：结果总是先汇集到本节点，读者在本节点执行 |

## 从 etcd 获取节点

`skein_cluster_nodes` 是一份要有人在每个发起语句的节点上维护的列表。设置 `skein_etcd_endpoints` 之后，节点自己维护它：每个节点开始监听时把自己注册到 etcd，并从 etcd 读取有哪些节点。

```sql
SET GLOBAL skein_cluster_secret = '<所有节点共用的密钥>';
SET GLOBAL skein_listen_address = '10.0.0.11';
SET GLOBAL skein_etcd_endpoints = 'etcd-1:2379,etcd-2:2379,etcd-3:2379';   -- 在其他 skein_etcd_* 设置之后
SET GLOBAL skein_port = 47800;                                             -- 注册 10.0.0.11:47800
```

- **写入什么。** 每个节点一个 key：`<skein_etcd_prefix><host:port>`，值是 JSON，包含节点名和 skein 版本；key 绑定在一个 `skein_etcd_ttl` 秒的租约上，由节点续约。节点的数据库正常关闭时撤销租约，key 立即消失；节点被杀掉或连不上 etcd 时，租约到期后消失。注册的地址就是节点监听的地址，所以 `skein_listen_address` 必须是其他节点能连到的地址：监听 `0.0.0.0` 的节点不会被注册，状态里会说明。
- **读取什么。** 设置了端点的每个进程读取前缀下的 key 并保留结果，然后 watch 它们：有 key 写入或消失时 etcd 通知它，它立即重读。`skein_cluster_nodes` 为空的会话，它的语句在这些节点上执行；设置了 `skein_cluster_nodes` 的会话照旧用自己的列表。新加入的节点从这次读取之后开始的语句起被使用，离开的节点不再被询问。
- **watch 断了的时候。** watch 中断（etcd 重启、连接断开）后两秒内重新建立，建立之前先读一遍 key，所以中断期间的变更不会漏掉。恢复之前，进程像没有 watch 时那样读 key：`skein_etcd_ttl` 秒内读三次，最长两秒一次。一分钟没有任何消息的 watch 也按同样的方式重建，无声断掉的连接就是这样被发现的。`skein_etcd_status()` 的 `watching` 说明当前是哪一种。
- **语句执行时不访问 etcd。** etcd 连不上期间，节点列表保持最后一次读到的样子，语句照常执行；列表里这期间消失的节点，和任何不应答的节点一样被跳过。节点会一直重试，etcd 恢复后自动重新注册，etcd 在此期间丢了它的租约或 key 时也一样。启动以来从未连上 etcd 的进程不知道任何节点，它的语句只在本进程执行（`skein_require_distributed` 可以让它们改为失败）。
- **注册了不等于被使用。** 语句开始前仍然询问每个节点，不应答或构建不同的节点被跳过；节点之间仍然用 `skein_cluster_secret` 互相认证，配置了证书时还要出示证书。能写这个前缀的人可以让语句去尝试某个地址，但不能让语句信任它。不开节点间 TLS 时这还不够，见 [节点之间的 TLS](#节点之间的-tls)；etcd 用户只授予这个前缀的权限。
- **设置的顺序。** `skein_etcd_endpoints` 在被设置时读取其他 `skein_etcd_*` 设置，之后它们拒绝修改（`... has to be set before skein_etcd_endpoints`）。端点可以在 `skein_port` 之前或之后设置。etcd 连不上时设置端点不会失败，所以 etcd 不在的时候节点也能启动。

设置了端点时 `skein_etcd_status()` 返回一行：最后应答的端点 `endpoint`、前缀 `prefix`、本进程注册用的地址 `address`（没有监听时为 NULL）、它的 key 是否在 etcd 里（`registered`）、租约 `lease_id`、已知的节点数 `members`、最后一次读取的时间 `last_refresh`（第一次读到之前为 NULL；watch 着 etcd 时，它是节点最后一次变化的时间，最久不超过一分钟前）、etcd 是否把变更通知给它 `watching`（节点的变更，有配置时还包括配置的变更），以及最近一轮访问 etcd 的错误或没有 watch 的原因 `error`（正常时为 NULL）。`skein_cluster_members()` 列出最后一次读到的节点：`address`、`node_id`、`skein_version`、标出本进程的 `self`、节点是否在排空 `draining`，以及它自己报告的配置应用情况：`config_generation` 和应用失败的 key 数 `config_failed`（不读配置的节点两列为 NULL）。每个节点都把这些写在自己的 key 里，所以在任何一个节点上都能看出一次变更是否已在全集群生效。`skein_cluster_status()` 会逐个询问这些节点，和询问列表里的节点一样。

```sql
SELECT registered, members, watching, last_refresh, error FROM skein_etcd_status();
FROM skein_cluster_members();
```

### 让节点下线

在节点上执行 `CALL skein_drain()`，它就宣布不再接其他节点的新语句，并等它替别人跑的子查询结束（`timeout_ms`，默认 60000）。其他节点立刻知道：从 etcd 读节点的，通过它们 watch 着的那个 key；用 `skein_cluster_nodes` 列表的，在语句开始前询问节点时得知，并记在 `skipped_nodes` 里。节点上正在跑的东西继续跑，它自己的客户端的语句也照常；返回的那一行说明返回时还剩多少 `subqueries` 和 `statements`。之后再停节点，就不会有语句因为它离开而失败。`CALL skein_undrain()` 让它回来。`skein_cluster_members()` 的 `draining` 列显示每个节点的状态，排空中的节点在 `skein_cluster_status()` 里的计数器 `draining` 为 1。容器的入口脚本在停止前会先排空，最长 `SKEIN_DRAIN_MS`（5000）毫秒。

## 从 etcd 获取配置

在设置端点之前设置 `skein_etcd_config_prefix`，每个节点就从 etcd 获取集群的配置：一条语句不管由哪个节点发起，看到的都一样。

```sql
SET GLOBAL skein_node_id = 'node-11';                        -- 决定哪些覆盖是本节点的
SET GLOBAL skein_etcd_config_prefix = '/skein/config/';
SET GLOBAL skein_etcd_config_cache = '/var/lib/skein/config.json';
SET GLOBAL skein_etcd_endpoints = 'etcd-1:2379,etcd-2:2379';  -- 读取并应用配置之后才返回
SET GLOBAL skein_port = 47800;                                -- 配置好了才开始服务
```

前缀下的每个 key 用 JSON 说明一样东西应该是什么样：

| key | 值 | 节点做什么 |
| --- | --- | --- |
| `settings/<名字>` | `{"value": "128"}`（字符串、数字或布尔值） | `SET GLOBAL`；删除后 `RESET GLOBAL` |
| `node/<skein_node_id>/settings/<名字>` | 同上 | 同上，只在那个节点上，取代 `settings/<名字>` |
| `extensions/<名字>` | `{}` | `LOAD`（不负责安装，要放进节点的镜像）。删除后仍然加载着，直到节点重启 |
| `secrets/<名字>` | `{"type": "s3", "options": {"key_id": "${env:S3_KEY}", "secret": "${file:/run/secrets/s3}", "endpoint": "minio:9000"}}` | `CREATE OR REPLACE SECRET`；删除后 `DROP SECRET` |
| `catalogs/<名字>` | `{"path": "warehouse", "options": {"type": "iceberg", "endpoint": "http://rest:8181"}}` | `ATTACH`；修改后先 `DETACH` 再 `ATTACH`；删除后 `DETACH` |
| `objects/<schema>.<名字>` | `{"sql": "CREATE VIEW orders AS FROM lake.sales.orders"}` | 按 `CREATE OR REPLACE` 执行其中的 `CREATE VIEW` 或 `CREATE MACRO`；删除后 `DROP` |
| `generation` | 任意文本，每次变更都写 | 节点 watch 的就是它 |

- **一次变更是一个事务，同时写 `generation`。** 节点 watch `generation`：它被写入时 etcd 通知节点，节点按那个 revision 读整个前缀，所以不会看到改了一半的配置，变更也立即生效。watch 断开期间（见[上文](#从-etcd-获取节点)），节点改为每 `skein_etcd_config_poll_ms` 读一次 `generation`。没有同时写 `generation` 的 key，要到下一次变更时才会被看到。[下文](#写配置)的语句和函数写的就是这个事务；用 `etcdctl` 时：`etcdctl txn`，在成功分支里同时放这个 key 的 `put` 和 `put /skein/config/generation <n>`。
- **只做有差异的部分。** 节点记住自己应用过什么，每次变更只应用新增或改过的 key，撤销被删掉的 key：先视图和宏，再 catalog、secret、设置。节点启动时走的是同一条路。读另一个视图的视图，会在被读的那个之后创建，与 key 的顺序无关。在途的语句不受影响：语句用的是规划时的定义和设置，`DETACH` 也不会打断正在读这个 catalog 的语句。修改 catalog 时，在 `DETACH` 和 `ATTACH` 之间开始的语句会因为 catalog 不存在而失败。
- **某个 key 失败只影响它自己。** 它在 `skein_config_items()` 里报告，间隔 1、2、4 …… 最多 60 秒重试，改了就立即重试；其余 key 照常应用。引用连不上的 catalog 的视图，等 catalog 连得上时再建。
- **etcd 不能设置的。** 节点连接 etcd 和其他节点所需的，以及限制 etcd 能对节点做什么的，在节点启动时设置：`skein_port`、`skein_listen_address`、`skein_node_id`、`skein_cluster_secret`、`skein_tls_*`、`skein_etcd_*` 和 `skein_config_*`。这类 key 会失败。对象只能是默认数据库里的视图和宏，不能是临时的；`objects/` 下的其他语句会失败。
- **凭证留在节点上。** secret 或 catalog 的选项值写成 `${env:NAME}` 或 `${file:/path}` 时，在每个节点上解析（文件末尾的换行会去掉）。DuckDB 会打码的选项（key、token）如果直接写在 etcd 里，这个 secret 会失败并被删掉，除非节点设置了 `skein_config_inline_secrets`。`skein_config()` 里 secret 的选项只要不是引用，都显示成 `***`。能写这个前缀的人就能在每个节点上执行 SQL：节点用的 etcd 账号对它只给读权限。
- **在节点上改了配置里的设置。** 在某个节点上对配置里的设置执行 `SET GLOBAL`，会被报告为 `drift`（`skein_config_drift = 'correct'` 时改回去）。会话自己的 `SET` 照旧只属于那个会话。
- **etcd 不在时。** 节点保持已经应用的配置，继续询问。etcd 连不上时启动的节点应用 `skein_etcd_config_cache`，每次从 etcd 读取都会重写它；没有缓存就不带任何配置启动，等 etcd 应答后再应用。

`skein_config()` 列出最后读到的配置，每个 key 一行。`skein_config_status()` 一行：`prefix`、已应用配置的来源 `source`（`etcd` 或 `cache`）、`generation`、`last_poll`、`last_change`、项数 `items` 以及其中 `failed`、`pending_restart`、`drift` 的个数，和最后一次轮询的 `error`。`last_poll` 是最后一次向 etcd 询问 generation 的时间，watch 着 etcd 时就是它最后一次变化的时间。`skein_config_items()` 每个 key 一行：状态 `state`（`applied`、`failed`、`overridden`（被本节点自己的 key 取代）、`pending_restart`、`drift`）、最后应用时的 `generation`、`applied_at` 和 `error`。

```sql
SELECT generation, failed, error FROM skein_config_status();
SELECT key, state, error FROM skein_config_items() WHERE state <> 'applied';
```

### 写配置

对象名后面带 `ON CLUSTER` 的语句不在本节点执行：它变成配置里对应的 key，和下一个 `generation` 在同一个事务里写入 etcd，等所有节点都应用之后语句才返回。

```sql
CREATE OR REPLACE VIEW orders ON CLUSTER AS FROM lake.sales.orders;
CREATE OR REPLACE MACRO cents(x) ON CLUSTER AS x * 100;
CREATE OR REPLACE SECRET lake ON CLUSTER (TYPE s3, KEY_ID '${env:S3_KEY}', SECRET '${env:S3_SECRET}');
ATTACH 'warehouse' AS lake ON CLUSTER (TYPE iceberg, ENDPOINT 'http://rest:8181');
LOAD spatial ON CLUSTER;
DROP VIEW orders ON CLUSTER;      -- DROP MACRO、DROP SECRET、DETACH 同理
CALL skein_on_cluster('CREATE OR REPLACE VIEW orders AS FROM lake.sales.orders');   -- 等价的函数形式

CALL skein_config_set('skein_max_statements', '128');              -- 设置，对所有节点
CALL skein_config_set('memory_limit', '48GB', node := 'node-3');   -- 只对一个节点
CALL skein_config_reset('skein_max_statements');

SELECT skein_config_export();                                      -- 整份配置，JSON
CALL skein_config_import('<json>', expect := '41');                -- 整份替换，一个事务
```

- **`ON CLUSTER` 接受什么。** 视图、宏、secret 的 `CREATE` 和 `DROP`，以及 `ATTACH`、`DETACH`、`LOAD`，也就是每个节点各自要有一份的东西。catalog 里的表不用它：建一次，所有节点都能看到。设置用 `skein_config_set` 写。选项按字面写入（字符串、数字、布尔值、字符串列表），不做计算。
- **返回什么。** 每个已注册的节点一行：`node`、`address`、`status`、`error`，以及写入的 `generation`。节点把自己应用到哪一代写在它在 etcd 的 key 里，所以语句能立刻知道。有节点应用失败（`failed`）、在 `skein_on_cluster_timeout_ms` 内没有跟上（`timeout`）或者不读配置（`unconfigured`）时，语句报错并列出这些节点。但变更已经写入：节点能应用时就会应用，之后加入的节点启动时也带着它。要撤回请用对应的 `DROP`。
- **先检查什么。** 视图和宏先在本节点的一个事务里创建再回滚，失败就什么都不写。设置必须是本节点认识的，并且值能转换成它的类型。secret 和 catalog 是否可用，由各节点应用后报告。
- **`expect`。** `skein_config_set`、`skein_config_reset`、`skein_config_import` 返回它们写入的 generation。带上 `expect := '<generation>'` 时，只有当前仍是这一代才写入，两个人同时改配置时后写的会被告知。导入会删掉不在其中的所有 key。`skein_config_export()` 把 secret 里 DuckDB 视为机密、又不是引用的选项显示为 `***`，带着 `***` 的内容导入时会被拒绝。
- **谁可以写。** 写 etcd 用的是会话里类型为 `skein_etcd` 的 secret 的账号（`CREATE SECRET (TYPE skein_etcd, USER '...', PASSWORD '...')`），所以能连上节点不等于能改集群：节点自己的 etcd 账号只给这个前缀的读权限。节点不带账号访问 etcd 时，写入也不带账号。

## 节点之间的 TLS

不设置三个 `skein_tls_*` 时，节点之间明文通信，只靠 `skein_cluster_secret` 互相认证。网络上没有别人能读时这就够了；否则请打开 TLS。节点在回环地址以外的地址上监听而没有开 TLS 时，会往 DuckDB 的日志里写一条 warning。

每个节点，以及每个在自己的进程里向集群发语句的客户端，都需要同一个 CA 签发的证书，这个 CA 应当是集群专用的：

```bash
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -pkeyopt ec_param_enc:named_curve -nodes -days 3650 -subj "/CN=skein cluster CA" \
  -addext "basicConstraints=critical,CA:TRUE" -keyout ca.key -out ca.pem
# 每个节点一份（名字不参与校验，只用来区分证书）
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

- 经 Quack 连接集群的会话不需要这些：它 attach 的那个节点才是 initiator，文件在那个节点上。
- `skein_cluster_secret` 仍然有效：对端既要有 CA 签发的证书，也要有密钥。
- 这三个设置要在 `skein_port` 之前设。已经在不带 TLS 监听的节点会拒绝它们（`... has to be set before skein_port: this node listens without TLS already`）：否则它调用其他节点用 TLS，别人调用它却不用，回调它的调用都会失败。
- 证书过期后，它所在节点的新连接建立不了，已经建立的连接不受影响。更换证书时写好新文件，再把设置重新设一遍（或者重启节点）：运行中的节点的监听一直用启动时的证书，它调用其他节点时从下一条新连接起用新证书。
- 给运行中的集群打开 TLS，要带着这些设置把每个节点重启一遍：开了 TLS 的节点和没开的互相连不上，所以语句只用和它的 initiator 一致的节点，其余的被跳过，和构建不同的节点一样。
- 没有证书吊销列表。要把某个节点挡在外面，请更换 CA 或者密钥。

## 会话里有而 worker 没有的东西

worker 是同一个构建的另一个 DuckDB 进程。每条子查询会带上 initiator 会话的设置、secret 和已加载的扩展，除此之外什么都不带。语句用到其他东西时按下表处理；只要语句在 initiator 上执行，`skein_last_cuts()` 都会给出原因。

| 语句用到 | 结果 |
| --- | --- |
| 临时表、本地库或其他 attach 的库里的表、用 `read_csv` / `read_parquet` 读的单个文件 | 在 initiator 上读，从它到计划顶部之间的算子也在 initiator 上执行。与它的 JOIN 以 worker 返回的行为输入；JOIN 的键仍会作为运行时过滤下推到分布式扫描 |
| 宏（`CREATE MACRO`），标量宏和表宏 | 绑定语句时展开，worker 执行的是展开后的内容 |
| 会话里定义的类型（`CREATE TYPE ... AS ENUM`） | 随子计划一起下发 |
| `getvariable(...)`、`current_setting(...)`、预编译语句的参数、`now()` | 子计划下发之前替换成本次查询里的值；参数替换不了的语句在 initiator 上执行 |
| 序列（`nextval`）等读取会话状态的函数 | 语句在 initiator 上执行 |
| 客户端注册的函数（Python 或 C 写的 UDF） | 语句在 initiator 上执行，原因是 `... (a function registered in this session, which workers do not have)`。不要在节点上注册同名函数：节点无法判断那是不是同一个函数 |
| 会话加载的扩展 | 每个节点在执行子查询时加载它。节点上没有这个扩展时语句失败：在每个节点上安装它，或者换一个没有加载它的会话执行 |
| 设置（`SET ...`） | 下发给 worker，描述节点自身的除外（线程数、内存、路径、`skein_*`）；`skein_session_settings()` 列出会下发的设置 |
| 位于 initiator 本机文件系统路径上的表 | 每个节点自己打开文件，所以这个路径必须在每个节点上都存在（共享挂载）。否则语句失败，报的是节点的错误，并附一句说明原因的提示。本进程内的 worker（`skein_local_workers`）读到的和会话读到的一样 |

## 查看运行状态

`EXPLAIN` 会显示语句在哪里被分布式执行：计划里由 worker 执行的部分由一个 `SKEIN_GATHER` 代替，它的框里写着用了几个 worker、读的是哪张表，以及 worker 的子计划（每个算子一行，`↳` 前的缩进表示层级）。worker 之间交换行时，子计划按 stage 逐段显示：`Stage <n>` 一行写明这个 stage 在哪里运行（`SOURCE`：含扫描的 stage，任务读 split；`FIXED`：只读其他 stage 的 stage；`SINGLE on <节点>`：只在一个节点上有一个任务）、分成几个任务（`FIXED x3`、`tasks=3`：每个 worker 一个任务，worker 是 `skein_local_workers` 加上 `skein_cluster_nodes` 中的节点，节点最多取 `skein_max_nodes` 个；有节点没有应答时实际任务更少，以 `skein_last_report()` 为准）、读哪些 exchange（`reads exchange <e> (HASH of <keys>) from stage <i>`：stage `i` 写出的行中键哈希到本任务的那些）以及写哪些 exchange（`writes exchange <e> (HASH of <keys>) to stage <m>`，最后一个 stage 是 `writes exchange <e> (GATHER) to the initiator`），后面是这个 stage 的算子。gather 以上的算子都在 initiator 上执行。`EXPLAIN` 还会返回优化器选中的计划，见 [Cascades 优化器](#cascades-优化器)。`EXPLAIN ANALYZE` 还会给出发出的 split 总数，以及每个 worker 领到的 split 数和字节数、返回的行数和字节数、运行时间；worker 之间交换行时，还有它在每个 stage 发出和读到的行数（`shuffled stage 0 <out> out / <in> in, stage 1 <out> out / <in> in`）。下面这些函数以表的形式给出同样的信息，以及计划为什么是这样。

DuckDB 的进度条（`enable_progress_bar`，以及部分客户端的 `query_progress()`）能反映分布式扫描的进度：worker 已经读的行数，除以全部 split 的行数。worker 把一个 split 读完才计入，读取量最多每 100 毫秒上报一次。split 还没有全部列出时，总数用快照的总行数代替，所以裁剪掉大部分文件的扫描一开始走得慢，列完之后会跳一下。`read_parquet` 和 `read_csv` 的 split 不带行数，它们的进度按已读文件的字节数除以已列出文件的总字节数计算。worker 读 join 小表的部分计入这个 worker 的读取量，不计入扫描的进度。

`skein_cluster_status()` 返回每个节点的可达性、构建信息（`skein_version`、`duckdb_version`、`duckdb_build`，以及 `same_build`：是否与本节点的构建相同）和计数（子查询数、领取 split 的次数和等待时间、向 initiator 续期凭证的次数、扫描线程等 split 的时间（从没有 split 可读到它再次运行为止，包含 split 到达后等空闲线程的时间）、发出的行批次及其 chunk 数和字节数（`data_batches`、`data_chunks`、`data_compressed_batches`、`data_raw_bytes`、`data_wire_bytes`）和序列化、压缩所用的时间（`data_serialize_us`、`data_compress_us`），以及 worker 之间交换行的子查询当前打开（已准备或在执行）的交换数 `exchange_open` 和节点启动以来发出、读到的行数 `exchange_rows_out`、`exchange_rows_in`，以及节点同时驱动的这类子查询 stage 数的峰值 `stage_threads_peak` 和驱动它们的线程数 `stage_driver_threads`（见 `skein_stage_drivers`），子查询当前占用的 stage 名额 `stages_running`（见 `skein_max_stages`），以及本节点的语句为名额重新询问各节点的次数 `admission_retries`），`skein_last_scans()` 返回本会话上一条分布式查询中每个 worker 的执行情况，每个 worker 的每个 stage 一行（`stage`，编号与 `EXPLAIN` 相同；worker 之间不交换行的扫描只有一个 stage `0`，被跳过的节点只有一行）。不属于某个 stage 的数只在一行里给出：split 及其读取情况记在扫描它们的那个 stage 上，`rows` 和 `bytes` 记在返回它们的最后一个 stage 上；`elapsed_us` 是该 worker 的子查询的时间，它的每一行都相同。`exchange_rows_out` 和 `exchange_rows_in` 是该 worker 上这个 stage 发给下一个 stage 的行数和它从前面的 stage 读到的行数；没有交换的扫描、以及没有正常结束的 worker 为 0。`exchange_bytes_out` 是这个 stage 发出的行的字节数，按它们的 chunk 在内存中的大小计（与 `bytes` 同口径），最后一个 stage 为 0。写多条 exchange 的 stage，每条 exchange 各计一次行数。`spill_bytes`：写多条 exchange 的 stage 的行中因读者慢而交给 buffer manager 的字节数（超出 `skein_multicast_memory_bytes` 的部分，内存不够时写到 `temp_directory`），加上每个 stage 的算子在该 worker 上写到 `temp_directory` 的字节数；没有正常结束的 worker 为 0。`peak_memory_bytes` 是这条语句在该 worker 所在节点上、到该 worker 的子查询结束为止占用内存的峰值，它的每一行都相同：节点为这条语句的所有扫描运行的每个 stage 的算子缓冲区，加上 skein 在节点上为它暂存的行（从其他 worker 收到的、为慢读者保留的）；stage 运行时每隔几毫秒采样一次，比这更短的峰值可能漏掉。没有正常结束的 worker 为 0。`read_rows`、`read_bytes` 是它读完的 split 的行数和字节数，包括它在 join 中读的小表。行数是删除和过滤之前的：Iceberg 表按 manifest 的记录数，Parquet 文件按 row group 的行数，CSV 文件按读出的行数；字节数是 split 的大小。`scan_rows_out` 是扫描从这些 split 返回的行数，即删除和下推到扫描里的过滤之后的行数；有过滤筛掉行时小于 `read_rows`。被 `LIMIT` 或取消打断、没有读完的 split 不计。`filter_wait_us` 是等另一个 stage 的 runtime filter 的 stage（`skein_runtime_filter_wait_ms`）从 worker 启动到 initiator 放行等了多久，每个 worker 相同；其他 stage 为 0。这样的 stage 放行时带上发送 build 侧的 stage 的全部任务收集到的键：它们的范围，以及去重后不超过 `dynamic_or_filter_threshold` 个时的这些值本身。initiator 用它们枚举这个 stage 的扫描的 split，跳过被排除的文件（按分区或文件名；Iceberg 表按 manifest），worker 用它们过滤扫描的行；build 侧没有行时，扫描不分配任何 split。`runtime_filters` 也计入这样过滤的列数，`filter_pruned_splits` 是它们从文件扫描中裁掉的 split 数，该 stage 的每个 worker 相同。等待超时、不带过滤器放行的 stage，在 build 侧结束后仍会收到过滤器：initiator 用它们重新枚举 split，尚未分出的 split 中属于被排除文件的不再分出；`late_filter_pruned_splits` 是这样裁掉的 split 数，也计入 `filter_pruned_splits`。正在执行的 worker 也收到这些过滤器（worker 自己等 initiator 放行的时间（`skein_runtime_filter_wait_ms` 的两倍）先到、自行开始的 stage，同样收到之后到达的放行带的过滤器）：扫描此后打开的每个 split 都带上它们，Parquet 文件中按 row group 统计（整数和日期列的最小、最大值）被排除的 row group 不读，也不计入 `read_rows`，其余的行逐行过滤；`late_filter_splits` 是该 worker 上这样打开的 split 数。`filter_degraded` 说明这样的 stage 的 filter 为什么没有用上各任务收集到的全部内容，每个 filter 一个原因，以 `,` 连接（都完整时为 NULL）：`in-overflow` 表示键的不同值超过 `dynamic_or_filter_threshold`，只用了它们的范围；`task-unreadable` 表示某个任务收集到的内容无法读取，这个 filter 让所有行通过。`start_connect_us`、`start_session_us`、`start_plan_us`、`start_join_filter_us`、`start_physical_us`、`start_exec_us` 是这个 stage 在该 worker 上启动的各步耗时：取得连接（见 `skein_connection_pool_size`）、应用 initiator 的设置、解码计划、加上它自己的 join 的过滤器、生成物理计划、建立执行器；worker 没有运行的 stage 以及没有正常结束的 worker 为 NULL。`stopped` 为 true 表示这个 stage 没有执行完就结束了，因为已没有读者需要它的行：读它的各个 stage 的全部任务都在读完输入之前结束（例如其中的 `LIMIT` 已满），或者 initiator 上的读者提前结束，这时尚未结束的 stage 全部停下；这样的 stage 不算失败，它发出的只是一部分行。`topn_filter_splits` 只用于 `ORDER BY ... LIMIT` 与扫描表的扫描在同一个 stage 里、且第一个排序键是这个扫描的列的 stage（例如两者之间是与小表的 join）：每个任务把它所持有的行的边界（第 n 行的值）在变紧时报给 initiator，initiator 把所有任务中最紧的边界发回给它们，扫描此后打开的 split 都用它过滤，Parquet 文件中按 row group 统计（整数和日期列）被它排除的 row group 不读；它是该 worker 上这样打开的 split 数。其他 stage 为 0，包括单独一个扫描上的 `ORDER BY ... LIMIT`。`skein_last_cuts()` 返回规划器对上一条语句的处理：它选中的计划（`kind` 以 `cascades-` 开头的行，见 [Cascades 优化器](#cascades-优化器)）、语句在本节点执行时的原因（`no-cut`）、识别出哪些顺序相关的构造（`order-dependent`），以及 catalog 里的哪些表被分布式执行（`catalog-scan`）、哪些留在本节点（`no-catalog-scan`，带原因），按路径读的扫描同样有 `file-scan` 和 `no-file-scan`，`COPY` 的文件是否由 worker 写出（`copy`，或带原因的 `no-copy`），`skein_session_settings()` 返回本会话会下发给 worker 的设置。

`skein_last_report()` 是上一条语句的执行报告，每个分布式扫描一行：worker 的子计划（worker 之间交换行时按 stage 逐段给出，每段以一行 `Stage <n>, ...:` 开头，写明它在哪里运行、分成几个任务（`FIXED x3`）以及读写的 exchange，与 `EXPLAIN` 相同），参与的节点和被跳过的节点，发出的 split 数以及这些文件的行数和字节数，worker 返回的行数和字节数（`returned_ratio` 接近 1 说明 worker 把读到的行大部分都返回了，大部分工作落在 initiator 上，见 `skein_fallback`），以及规划、启动子查询、到第一批行、全程的耗时，还有 worker 的读取量（`read_rows`、`read_bytes`，含义同 `skein_last_scans()`），以及各 stage 的 runtime filter 裁掉的 split 数（`filter_pruned_splits`，其中放行之后才到达的部分为 `late_filter_pruned_splits`，含义同 `skein_last_scans()`）。语句在本节点读的表是一行 `mode = 'local'`，`table_location` 是表名，带原因：整条语句都没有分布式执行时只有这一行，否则排在各个分布式扫描的行之后。

语句在本节点读了表，而会话并没有这样要求（`skein_fallback`、`skein_order_dependent`、`skein_distribute_catalog_tables`、`skein_distribute_files`）时，还会往 DuckDB 的日志里写一条 warning，DuckDB 的命令行会直接打印出来：`skein: lake.sales.orders is read on this node: ...`。其他客户端在 `CALL enable_logging(level = 'warning')` 之后从 `duckdb_logs` 里读。`skein_require_distributed` 把它变成报错。

## 运行中的语句与指标

`skein_running_statements()` 列出本进程里还没有结束的分布式语句（跨会话，最早的在前）：`statement_id`（它的子查询在各节点上带的 id）、`connection_id`、`started`、`elapsed_us`、`state`（在等本节点 `skein_max_statements` 名额时为 `queued`，之后为 `running`）、`query`、已经启动的扫描数 `scans` 和其中还没结束的 `scans_running`，以及 worker 到目前为止读完的量（`read_rows`、`read_bytes`，含义同 `skein_last_scans()`）。语句从建立第一个分布式扫描起出现，到结束为止；没有分布式执行的语句不列出。列表是进程自己的：要问接收语句的那个节点，经 Quack 就是 `FROM skein.query('FROM skein_running_statements()')`。

`skein_cancel_statement(statement_id)` 像语句自己的客户端那样停掉它：语句以 `INTERRUPT Error` 失败，它在各节点上的子查询被取消，它的会话可以继续使用。语句被通知停止时返回 `true`，本进程里没有（或已经没有）这个 id 的语句时返回 `false`。节点上的任何会话都可以对任何语句调用它：能向节点发语句的人就能停掉别人的语句。

```sql
SELECT statement_id, elapsed_us / 1e6 AS seconds, read_bytes, query FROM skein_running_statements();
SELECT skein_cancel_statement('<statement_id>');
```

`skein_metrics()` 是本进程的各项计数，每个数一行：`name`、`kind`（`counter`：进程存活期间只增；`gauge`：当前状态）、`value` 和 `description`。名字可以直接被执行 SQL 的 Prometheus exporter 使用：

- `skein_initiator_*`：本进程作为 initiator 执行的语句。当前在执行和在排队的数量、最早一条已经存在了多久，已结束的数量和其中失败的数量，以及它们的耗时、worker 读取和返回的量、溢写量的累计。这些数包含所有语句，包括 `skein_query_history()` 已经不再保留的。
- `skein_node_listening`，以及它为 1（设置了 `skein_port`）时的 `skein_node_*`：本节点在 `skein_cluster_status()` 里的各个计数，名字相同（`skein_node_running`、`skein_node_completed_total` 等）。

它只读本进程的内存，不调用其他节点，所以节点繁忙时也能回答；但仍然需要节点的一个线程来执行。exporter 要逐个节点去问。

## 查询历史与查询日志

`skein_query_history()` 列出本进程最近执行的分布式语句（跨会话，最早的在前）：`id`、`connection_id`、开始时间 `started`、耗时 `elapsed_us`、状态 `status`（`ok` 或 `error`）和 `error`、语句文本 `query`、`modes`（每个分布式扫描一项）、分布式扫描数 `scans`、单个扫描用到的最多节点数 `nodes` 和被跳过的节点 `skipped_nodes`，以及所有扫描合计读取和返回的量（`splits`、`split_bytes`、`returned_rows`、`returned_bytes`，以及含义同 `skein_last_scans()` 的 `read_rows`、`read_bytes`），以及它在单个节点上占用内存的最大峰值 `peak_memory_bytes` 和它的各 stage 在所有节点上写到 `temp_directory` 的字节数 `spill_bytes`（含义同 `skein_last_scans()`）。语句结束后才会出现在列表里；没有分布式执行的语句不记录。`skein_query_history_size`（默认 `100`）是保留的条数，只存在内存里；设为 `0` 则不保留。

每条这样的语句还会以 `info` 级别写进 DuckDB 的日志：`skein query ` 后面跟一行 JSON，字段与上面相同。`CALL enable_logging(level = 'info', storage = 'file', storage_path = '...')` 可以把日志写到文件供日志平台采集；也可以从 `duckdb_logs` 里读回来。

## 按路径读的文件

开启 `skein_distribute_files` 时，多个文件的 `read_parquet` 或 `read_csv`（`parquet_scan`、`read_csv_auto`，或者把文件直接当表名写）是一个分布式扫描，每个文件一个 split。计划里保留的仍是 DuckDB 绑定出来的扫描，所以文件只在 initiator 上列一次，分区列上的裁剪也和没有 skein 时一样；规划语句时剩下的文件就是要分发的 split。

文件的裁剪和切分：

- **分区列。** 语句里 hive 分区列上的过滤在规划语句之前就去掉了文件。在 initiator 上执行的 JOIN，它的键确定之后（分区列上的运行时过滤）也会去掉文件，与 DuckDB 自己的扫描一样；这时 `skein_last_scans()` 里的 split 数少于扫描的文件数。DuckDB 不给 CSV 扫描这种过滤，有没有 skein 都一样。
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

只有一个文件的扫描不处理，也不记录：它只会交给一个 worker 读。`iceberg_scan('<路径>')` 改写成 `iceberg_cluster('<路径>')`，读了虚拟列或用了快照和版本以外的选项时留在本节点。

## Cascades 优化器

凡是读了集群数据的语句，skein 都在 DuckDB 优化后的计划上做一次基于代价的搜索（Cascades 优化器，`src/cascades/`），语句按搜索选中的计划执行：计划里两个交换之间的部分是一个 stage，按计划由每个 worker 各一个任务执行，或只由一个任务执行；最后一个 gather 以上的部分在本节点执行。交换放在哪里、语句要不要分布式执行，都由搜索按代价决定：数据量很小的语句在本节点执行，因为启动一次交换的开销比它省下的还多。没有哪个设置能单独打开或关闭某一种交换。

- shuffle 是 `HASH` 交换（键是计算出来的，或要按另一种类型比较时，由下面的 stage 多算一列作为键），broadcast 是 `BROADCAST`，gather 是 `GATHER`，不带键的分发是 `ROUND_ROBIN`：每个任务把自己的 chunk 轮流交给上面的各个任务。`HASH` 交换中键相等的行落到同一个任务，由它做 JOIN 或把这些组聚合完。一个 stage 要读两张由 worker 分摊 split 的表，或者一张这样的表加上 shuffle 送来的行时，每张表各在自己的 stage 里读，经 `FORWARD` 交换送过来。
- 读 `BROADCAST` 的任务保留这一侧的全部行，大小不限：在它上面建表的 JOIN 按节点的内存限制溢写到 `temp_directory`，所以优化器低估了这一侧时语句只会变慢，不会失败。任务在等这一侧的运行时过滤器时，最多先收下 2 GiB（`EXPLAIN` 在交换上写出：`BROADCAST, 2147483648 bytes held by a task that waits`）；更大的一侧，剩下的部分等任务开始执行后再发送，也就是 `skein_runtime_filter_wait_ms` 到时之后。
- `INTERSECT` 和 `EXCEPT`（带不带 `ALL` 都一样）在 worker 上执行，每个输入按全部列散列：各输入中相等的行（包括 NULL 和重复行）落到同一个任务，它对自己这一份做集合运算，得到结果中属于它的那一份（`skein_last_cuts()` 的 `cascades-intersectorexcept`，带 `{N nodes, ...}`）。一个集合运算的结果已经按下一个所需的方式散列，所以 `a INTERSECT b EXCEPT c` 每个输入只 shuffle 一次。某一列按排序规则（collation）比较时不这样做（相等的值字节可能不同，会散列到两个任务），某个输入的列类型与结果不同时也不做：集合运算在单节点执行。shuffle 之前不对输入做本地去重。
- DuckDB 为子查询生成的 join。`MARK` join（`IN`、`NOT IN`、需要取值的 `EXISTS`；常量 `IN` 列表是对一张常量表的 MARK join）和 `SINGLE` join（标量子查询）每个左行恰好返回一次，所以可以拆分左侧、把右侧整份放到每个节点（`Broadcast HashJoin MARK`）。只有当决定一个左行结果的所有右行都与它的键相同时才按键 shuffle（`Shuffle HashJoin MARK`、`Shuffle HashJoin SINGLE`）：`SINGLE` join 按它的 `=` 和 `IS NOT DISTINCT FROM` 条件（让语句报错的第二个匹配与第一个在同一个任务里）；`MARK` join 仅当所有条件都是 `IS NOT DISTINCT FROM` 时（相关子查询的关联列就是这样）。条件是 `=` 时，没有匹配的左行是 FALSE 还是 NULL 取决于子查询里有没有任何一行是 NULL，不管它在哪个节点：这样的 join（`IN`、`NOT IN`）从不 shuffle。DuckDB 已不再生成 DELIM join：相关子查询通过普通 join 从一个物化 CTE（`__duckdb_delim_N`）读外层行，这些 join 和其他 join 一样规划，CTE 见下文。
- runtime filter 是计划选定之后才分配的，所以搜索给扫描计价时当它返回全部行。打开 `skein_runtime_filter_cost` 后，DuckDB 关联到 probe 侧某个扫描的 join 按有过滤器计价：保留的行占 `build 侧不同键数 / probe 侧不同键数`，其余的行从扫描到 join 一路上的代价（扫描、中间的步骤和交换、探测），减去把 build 侧的键放进过滤器的代价，从 join 子树的代价里扣掉。两个 join 过滤同一个扫描时依次各扣各的份额。下列情形不计过滤器：搜索交换了 join 的两个输入；计划里这个扫描不在 probe 侧之下（中间隔着 CTE 或按计算键的聚合）；build 侧既不是经交换送来的，也不是每个任务各自整份读的；交换送来的行数超过 `skein_runtime_filter_bloom_max_bytes` 大小的 bloom filter 能装下的行数（或超过 `skein_runtime_filter_max_build_rows`）。默认关闭：这个估计把被丢掉的行对应的扫描代价全部扣掉，文件被裁剪时是对的，只过滤行时偏多。
- 本库的表、其他表函数只能由本节点读。第一次搜索出的计划把这样的叶子放进了 stage 时，语句会再搜索一次，这次不允许它上面有交换（`skein_cascades_last()` 的 `researched` 和 `researched_for`），从它到计划顶部之间的部分在本节点执行。
- 物化 CTE（写了 `MATERIALIZED` 或被读多次的 CTE、DuckDB 为相关子查询的外层行生成的 CTE、grouping sets 的 CTE）的体先于读者单独规划，读者规划时看到的是体的计划留下的行：在多少个节点上、按哪些列散列。体按"结果在单节点"和"结果留在各节点"各搜索一次，读者看到的是两者中代价低的那个（前者要为汇集全部行付代价，而分 stage 执行的体从不汇集）。选中的计划里所有读者都在同一个分布式扫描中时，体作为该扫描的 stage 执行，最后一个 stage 为每个读者写一个交换（`skein_last_cuts()` 的 `cascades-cte`）：原样读取的读者用 `FORWARD`（各任务读本节点上对应任务写出的行），否则就是计划里读者上面的那个交换（按 join 键 shuffle、广播、汇集到单任务 stage）。这时 CTE 的行不经过本节点。有多个读者的 stage 只有在所有读者都结束后才会被提前停止。读者不在同一个扫描里时（两个各自汇集的标量子查询；一个读者在 stage 里、另一个在本节点），语句会再搜索一次，这个 CTE 的结果放在本节点（`researched_for` 为 `the readers of a CTE were not in one distributed scan`），与 `skein_cte_stages = false` 相同：体的 stage 汇集到本节点，读者及其上面的部分在本节点执行。所有读者都在本节点读的 CTE 只汇集一次，不会再搜索。
  体的代价算在它自己的搜索里，不算进读者的搜索；每个读者都按自己是唯一读者来为它上面的交换付代价，由单个节点执行的读者要付一次汇集整个 CTE 的代价，而结果放在本节点时所有读者共用一次汇集。因此多个读者在同一节点的计划估得比实际贵，搜索会偏向把读者放进 stage。
- 保持行顺序的 gather：下面那个 stage 的每个任务各自排序，读这个 gather 的一方把它们返回的行归并起来，不再重新排序。读它的可以是本节点（`cascades-sorting`：`... by every task of a stage, merged on this node`；`EXPLAIN` 里 gather 列出 `Order`，由它做限制和偏移时还有 `Limit`、`Offset`），也可以是某个 stage 的那一个任务（`..., merged by the task of a stage`）；两种情形交换上都带 `, merged by <order>`。紧挨在这种 gather 上面的 top-n 自己会排序，这时不再为它排序。`skein_cascades_last()` 的 `researched_for` 说明为什么再搜索了一次。
- 不能按计划执行的语句按 DuckDB 的计划在本节点执行：搜索用完了 `skein_cascades_task_limit`；某个 stage 里有 worker 执行不了的东西（无法序列化的函数、本会话注册的函数、`nextval`、`UNNEST`）；或者语句带有替换不了的预编译参数。`skein_last_cuts()` 给出原因（`no-cut`：`<原因>; the statement runs on this node`），`skein_cascades_last()` 的 `fallback` 也是它；打开 `skein_require_distributed` 时语句直接报错。打开 `skein_require_distributed` 时，计划里在本节点读的表改由一个单独的 stage 读。
- `skein_last_cuts()` 给出实际执行的计划：搜索的每个算子一行（`cascades-join`、`cascades-aggregating`、`cascades-read` 等：策略、描述和分布），每个 stage 一行（`cascades-stage`：`scan-0 stage 1: a task per node, shares the splits of ...`），每个交换一行（`cascades-exchange`：`scan-0 HASH by k: stage 0 to stage 1`），为满足搜索要求的顺序而加的每个 ORDER BY 一行（`cascades-sorting`）。
- 选中的计划的各个 stage 还会用上：JOIN 给另一侧扫描的过滤器（`skein_runtime_filters`，包括 bloom filter 和 top-n 过滤）；`LIMIT` 满了就停下；上面的过滤只读每个分区的前几名时，shuffle 或 gather 之下的 stage 只保留前几名（`skein_rank_prune`，`cascades-rank-pruned`）。写目录的 COPY 由最后一个 stage 的任务写出，见[用 COPY 写出](#用-copy-写出)。

影响选择的设置：

- `skein_cascades_cost_config` 设置代价系数。`SET skein_cascades_cost_config = '{"exchange_fixed_overhead": 0}'` 让交换没有启动开销，小表上的语句也像大表上的那样分成 stage 执行。
- `skein_cascades_stat_hints` 给搜索提供表的统计信息，`skein_cascades_node_count` 是它按几个节点规划。
- `skein_force_shuffle_aggregation`、`skein_partial_aggregation_before_shuffle`、`skein_aggregation_pushdown` 决定它考虑哪些聚合方式。
- `skein_distribute_files = false` 和 `skein_distribute_catalog_tables = false` 把扫描留在本节点，语句也就在本节点执行。

查看搜索选了什么：

- `EXPLAIN` 多返回一行 `cascades_plan`：每一步一行，写明它的策略、行的分布（`{4 nodes, not replicated, {"l_orderkey"}}`）、预计返回的行数和它以下全部的代价。物化 CTE 的体单独搜索，打印在 `cte <name>:` 之下。`only this node can run: ...` 一行指出一个只有 initiator 能执行的叶子（本库的表、其他表函数、体不分 stage 执行的 CTE 的结果），而选中的计划在它上面放了交换。体可以分 stage 执行的 CTE，它的读者是一行 `Read (... CTE <name>)`。
- `skein_cascades_last()` 对上一条读了集群数据的语句的每次搜索返回一行：`name`（`main` 或 `cte <name>`）、`node_count`、`tasks`、`groups`、`micros`（搜索耗时）、`ingest_micros`（把计划转成搜索的步骤的耗时，所有搜索合计）、`error`（为什么没有计划：搜索用完了 `skein_cascades_task_limit`，或语句无法规划）、`fallback`（在 `main` 一行：语句为什么在本节点执行）、`researched`（搜索了两次）、`researched_for`（原因）、`plan`、`initiator_violations`、`memo`（每个 group 的各个候选及其代价）、`result`（JSON 格式的计划，格式见 `test/cascades/FORMAT.md` 对用例期望输出的描述）和 `columns`（各步骤里列的名字 `t<表序号>.c<列序号>`，以及它对应的列或表达式）。

扫描的行数取 DuckDB 的估计，读取的字节数取裁剪后文件的大小，列宽取类型的宽度。

扫描多个 Parquet 文件时 DuckDB 看不到统计信息，任何过滤条件都按保留五分之一的行算。有两种情况用扫描的第一个文件对该列给出的信息纠正（这个文件在扫描绑定时已经读过）：保留所有行的过滤条件（没有空值的列上的 `IS NOT NULL`）按全部行算；整数列、日期列、时间戳列上的范围（`l_shipdate >= DATE '1995-09-01' AND l_shipdate < DATE '1995-10-01'`）按范围在该列最小值到最大值之间所占的比例算，即假设每个取值的行数相同。只有各文件相似时，一个文件才能说明其他文件里的值在哪：只有一侧有界的范围，或者超出第一个文件取值的范围，保留的比例不低于 DuckDB 的估计。小数和浮点数列上的范围不处理（金额类的值分布太不均匀），扫描上还有其他过滤条件时也不处理。TPC-H SF10、4 节点各 2 线程时，第 14 条里 `lineitem` 的一个月估计为 71.2 万行（实际读到 75 万行），原来是 1200 万行；第 12、14 条从 206、194 ms 降到 144、164 ms。

Iceberg 表各列的去重值个数取自所读快照的统计文件：Spark 的 `compute_table_stats` 或 Trino 的 `ANALYZE` 写下的 theta sketch（`apache-datasketches-theta-v1`），每列一个。写入方随 sketch 给出的估计值（`ndv`）直接采用；只有没给出且 blob 未压缩时才从文件里读 sketch 本身。统计信息属于某一个快照：在它之后写入的快照没有统计信息，要重新计算才有。读到的结果按元数据文件和快照缓存，进程存活期间一直保留，规划时不会把同一个统计文件读两遍（`skein_iceberg_ndv_cache()` 显示条目数、命中和未命中次数）。这些个数显示在 `skein_cascades_last()` 的 `memo` 里读表步骤的统计信息中，形如 `distinct values: <列>: <个数>, ...`。它们只给 Cascades 优化器用，不会告诉 DuckDB 自己的优化器；`skein_iceberg_distinct_counts = false` 时规划不使用它们，`skein_cascades_stat_hints` 优先于它们。

其他表除非 hints 给出，否则没有数过的去重值个数。替代的办法：

- 从 Parquet 文件读的整数列和日期列，去重值个数不超过扫描的第一个文件给出的最小值到最大值之间的取值个数，也不超过表的行数（`skein_parquet_value_spans`，默认开；给了 `skein_cascades_stat_hints` 时不用）。给行编号的那类键，这就是真实个数。这个文件在扫描绑定时已经打开，不会多读任何东西。它只是一个文件的范围：各文件里这一列的范围不同（表是按这一列的顺序写的）时，个数会偏低，最多低到文件数分之一。
- 仍然没有个数的 JOIN 键，按它那一侧每行一个值算。两侧都这样时，JOIN 的行数等于较小一侧的行数，DuckDB 自己的优化器对这个 JOIN 的估计更大时取它的：较大一侧引用较小一侧的每一行时是对的；较小一侧被过滤过、范围和 DuckDB 都没反映出来时偏少。在此之前，这样的 JOIN 被当成笛卡尔积。
- 没有个数的分组键，按行数的十分之一算组数。

按 `bucket(N, 列)` 分区的 Iceberg 表，该列取值相同的行都在同一个桶的文件里；另一张桶数相同、列类型相同的表也是如此。两张这样的表按这些列连接，或者分组键里包含这样的列时，不需要按键做 exchange：每个节点读整桶（两张表的桶 `b` 都由第 `b` 模节点数个节点读），就地连接或分组。在 `skein_last_cuts()` 里，这样的读是 `ParallelRead by buckets <表>`，连接是 `... (buckets of <列>)`；每个读是一个 stage，把行交给同一节点上的连接（`FORWARD`）。生效的条件：表的每个分区规范都有这个桶字段（先写了文件、后来才加分桶的表按普通表读），比较的是列本身（没有类型转换），并且用的是能看到文件分区的后端（不是 `SKEIN_ICEBERG_BACKEND=functions`）。一个桶的文件只由它的节点读：该节点慢时别的节点不会接手，带这种读的语句在节点丢失时也不会换节点重试（`skein_retry_lost_workers`）。桶数远少于节点数乘线程数，或者各桶大小悬殊时，各节点分到的量不均；`skein_iceberg_bucket_distribution = false` 时按普通表读。在 TPC-H SF10、三个节点上实测，`lineitem` 和 `orders` 按订单键分 16 桶：按该键的连接和聚合用时减少 30% 到 45%（`test/bench/results/bucket_distribution_sf10.tsv`，由 `test/bench/bucket_distribution.py` 写出）。

桶数相同之外，下面几种情况也适用：

- 两张表该列的桶数不同时，都按两个桶数的最大公约数来读（8 桶和 12 桶：按 4），公约数要大于 1：表的一个桶交给"桶号模公约数"对应的节点。上面的测量里把 `orders` 换成 8 桶：耗时少 31% 到 44%。
- 分区字段就是列本身（`PARTITIONED BY (day)`，浮点类型除外）时，该列取值相同的行都在同一个分区的文件里。分组键包含这一列的聚合，以及两张这样的表按它连接，都把一个分区整个交给一个节点读，节点由取值的哈希决定。过滤后剩下的分区很少时各节点分到的不均匀，极端情况是一个节点读全部。`lineitem` 按发货日期一天一个分区，按日期加另一个高基数列分组：少 40% 到 48%；只按日期分组：少 5%。
- 按键分桶的表与没有分桶的输入（另一张表、子查询）连接时，表按桶读，另一边的行经 exchange 按 Iceberg 的桶号发到读对应桶的节点（`skein_last_cuts()` 里只有这一边有 `HASH by <键>`）；键的类型限于 INTEGER、BIGINT、VARCHAR、DATE。`skein_iceberg_bucket_exchange = false` 时这类连接两边都做 exchange。`lineitem` 16 桶、`orders` 不分桶：少 21% 到 44%。

### 代价标定

代价的九个系数（`CostConfig`，可用 `skein_cascades_cost_config` 覆盖）的默认值用 TPC-H 和 TPC-DS 标定，SF10（Parquet 文件，大表各 6 个），一台机器（12 核、16 GB）上 3 个 worker 节点进程、每个 4 线程，各跑两遍：一遍把每列的 distinct 数交给优化器（相当于 Iceberg 表的统计文件），一遍什么都不给（直接读 Parquet 就是这样）。`test/bench/cost_calibration.py` 在每个变体下规划所有查询，对每个不同的计划计时（先跑一次不计时，再取 3 次的中位数；TPC-DS 第一轮取 2 次），并把结果与同一查询在单节点上的结果对比；计划、耗时、下面的合计和逐查询的数据在 `test/bench/results/cost_calibration_sf10*.tsv`（其中 `xfo_262144` 是之前的默认值，`xfo_<n>` 表示 `exchange_fixed_overhead` 取 n）。

一个 benchmark 全部查询的总秒数，3 节点；`single` 是单独的 DuckDB、4 线程：

| `exchange_fixed_overhead` | TPC-H，有 distinct 数 | TPC-H，无 | TPC-DS，有 distinct 数 | TPC-DS，无 |
|---------------------------|----------------------:|----------:|-----------------------:|-----------:|
| 262144（之前）            | 7.2                   | 10.1      | 18.8                   | 38.7       |
| 32768                     | 6.9                   | 10.1      | 18.5                   | 39.2       |
| 8192                      | 7.0                   | 10.1      | 18.1                   | 34.0       |
| 3000（现在）              | 7.0                   | 10.1      | 18.2                   | 34.0       |
| 1000                      | 7.0                   | 10.1      | 18.1                   | 34.1       |
| `single`                  | 7.0                   | 7.1       | 19.8                   | 19.9       |

- `exchange_fixed_overhead` 从 262144（旧规划器实测的启动一个 stage 的开销）改为 3000：1000 到 8192 之间的值都让 TPC-DS 在有 distinct 数时快 3%、没有时快 12%，TPC-H 快 3% 或持平；2097152 则处处慢 1% 到 5%。
- 代价在只有几 MB 的表上。SF0.01 时现在每条查询都分 stage 执行（之前 TPC-H 22 条里有 7 条，TPC-DS 99 条里有 44 条），22 条合计从 77 ms 变成 119 ms，99 条合计从 916 ms 变成 1229 ms：每条语句多出约 3 ms，花在启动这个规模下什么也省不了的 stage 上（`cost_calibration_sf0.01_times.tsv`；单独的 DuckDB 是 35 ms 和 423 ms）。取 32768 时是 101 ms 和 1148 ms，但没有 distinct 数的 TPC-DS SF10 仍是之前的 39 秒。
- 其余八个不变。交换取 3000 时，`sequential_weight` 取 8：TPC-DS 用 17.8 秒和 32.3 秒（取 32 时是 18.2 和 34.0），TPC-H 用 7.3 秒和 11.0 秒（取 32 时是 7.0 和 10.1）——一个 benchmark 变好，另一个变差。取 128 时四组里三组变慢；`network_weight` 取 0（有 distinct 数的 TPC-DS 慢 57%）和取 4 也是如此；它们在第四组（没有 distinct 数的 TPC-H）上的收益主要来自第 21 条的摆动（见下）。`funnel_sequential_cost_per_row` 和 `merge_sequential_cost_per_row` 取 0 或 4 时，要么变化在 1% 以内，要么慢到 5%，快也不超过 0.4%。`expression_cost_per_row`（0.02、0.5）和 `hash_table_build_factor`（1、8）只改变很少的计划，合计的变化都不到 1%。这些查询里没有按 `unknown_leaf_cost` 计价的叶子。
- 第十个系数是后来加的，不在这几轮里：`hash_table_build_cost_per_byte`，取 0.03。之前 join 建表每行算 `hash_table_build_factor`，行里每个字节再算 1；单独计时（`test/bench/hash_build_width.py`：2000 万行、行宽 8 到 200 字节、2 线程）每次插入 7 ns，每字节 0.1 ns，一个字节只有一次插入的百分之一点五。取 1 时 TPC-H 第 4 条在 `lineitem` 的 3800 万窄行上建表，而不是在 `orders` 的 57 万行上。SF10、4 节点各 2 线程、有 distinct 数时，第 4 条从 285 ms 降到 194，22 条合计从 7.06 秒降到 6.92；第 14、15 条各慢 20 到 30 ms，原来 shuffle 的 join 改成了每个节点各读一遍表。
- 这次标定说明不了的事。所有节点在同一台机器上：传行不花网络，节点之间共用同样的核，所以 `network_weight` 尤其没有被测到，shuffle 看起来也比各占一台机器时更差。没有做真实多机的一轮，也没有做 SF10 以上的一轮（这台机器的磁盘和内存都放不下）。TPC-H 第 21 条在同一个计划下耗时在 1.2 秒到 5.7 秒之间摆动，第一轮 TPC-H 的合计因此偏了这么多，上表是第二轮。
- 有 distinct 数时，3 节点仍比单节点慢一半以上且多 100 ms 的查询：TPC-H 4（372 ms 对 150）和 18（1109 对 673），TPC-DS 8、18、35。它们要把一张大表的大部分行在进程之间 shuffle（第 18 条按 `l_orderkey` shuffle `lineitem` 的 6000 万行），而单进程原地聚合，两边用的又是同一批核。测这些数的时候，没有 distinct 数的 join 被当成笛卡尔积，这样慢的查询有 26 条（TPC-DS 72 用 9.4 秒，单节点 0.26 秒）。没有旧规划器的耗时可比：移除它时没有留下记录。
- 在那之后，没人数过的键有了替代的个数（Parquet 文件里取值的跨度，或者每行一个值，见上文）。上表"无"的几列是之前测的。用默认值、同样的数据和机器、计时 2 次（2026-12-15）：没有 distinct 数时 TPC-H 用 7.0 秒（单节点 7.1 秒），TPC-DS 用 17.4 秒（单节点 19.7 秒），121 条查询的结果都与单节点一致。仍比单节点慢一半以上且多 100 ms 的只剩 TPC-H 4（351 ms 对 153，有 distinct 数时也是这样）；原来慢 3 倍以上的 TPC-DS 16、17、25、38、72 现在是 48、112、119、198、217 ms，单节点是 41、174、129、245、258 ms。

## worker 之间的交换

worker 之间交换行的语句都有以下几点：

- **节点之间要互相连接。** initiator 先让每个节点做好准备，接收它要读的交换的行，然后各节点才开始执行，把行推给其他节点，用的是 initiator 在 `skein_cluster_nodes` 里写的那个节点的地址。所以每个节点都必须能用这些地址连到其他每个节点（相应地设置 `skein_listen_address`），而不只是 initiator 能连到它们；`127.0.0.1` 只在所有节点都在同一台机器上时可用。
- **进程内 worker。** 进程内 worker（`skein_local_workers`）与节点混用时，每个进程内 worker 和节点一样执行 stage 的一个任务，节点通过本进程监听的地址把行推给它们。
- **节点丢失**时，只要扫描还没有任何一行交给它上面的计划，整个扫描（连同其中的交换）在剩下的节点上从头再来（`skein_retry_lost_workers`，最多两次）。已经有行交出去了（无法收回）、没有节点可用了，或者扫描在写 `COPY` 的文件时，语句失败。节点上与丢节点无关的错误让语句以这个错误失败。
- **`skein_max_subqueries` 和 `skein_max_stages`** 不让这类子查询在节点上排队：节点做准备时就占一个名额，并按它在本节点要执行的 stage 数占 stage 名额。其他节点在它们执行期间从它们读数据，两条这样的语句如果各自在对方节点上等名额，会永远等下去。没有名额的节点回答 busy；initiator 让扫描的所有节点放弃已准备的部分，停顿一会儿（逐次加倍，最多 200 ms）后整体重新询问，最多 `skein_admission_wait_ms`（且不超过 `skein_query_timeout_ms` 剩下的时间），之后语句以 `node ... is busy: ...; waited N ms` 失败。
- **缓冲和启动。** worker 发往每个接收方的在途行最多 `skein_exchange_buffer_bytes` 字节，满了就等对方读走，等待时不占线程。节点做好准备后如果一直没有被要求执行（initiator 已经不在了），30 秒后丢弃准备好的状态。这个设置取 initiator 会话的值，随子查询下发。
- **运行情况。** `skein_last_scans()` 里每个 worker 的每个 stage 一行，给出这个 stage 发出（`exchange_rows_out`）和读到（`exchange_rows_in`）的行数，`EXPLAIN ANALYZE` 按 worker 给出同样的数，`skein_last_report()` 给出每个 stage 的计划，`skein_cluster_status()` 按节点给出当前打开的交换数（`exchange_open`；没有这类语句在执行时为 0）和启动以来发出、读到的行数。不再需要行的 stage（一侧为空的 JOIN、已经满足的 `LIMIT`）会停止读取，发给它的在途行被丢弃，所以发出的行数可以大于读到的行数。

## 用 COPY 写出

`COPY (SELECT ...) TO '<目录>'` 写的是一个目录的文件、写出的行又正好是分布式扫描最后一个 stage 返回的行时，由 worker 执行。这个 stage 的每个任务写自己的行，返回 DuckDB 的 `COPY` 返回的内容；initiator 把它们合起来，所以语句返回的列与单机相同：`Count`，带 `RETURN_FILES` 时是 `Count` 和 `Files`，带 `RETURN_STATS` 时每个文件一行。`skein_last_cuts()` 里记为 `copy`，`EXPLAIN` 里 worker 的子计划有 `COPY_TO_FILE`。

- **哪些语句。** 写目录的：`PARTITION_BY`、`PER_THREAD_OUTPUT`、`FILE_SIZE_BYTES`。写单个文件的 `COPY` 只能由一个节点写，也就是本节点，输入是 worker 返回的行。写出的行还要由 initiator 排序、限制或计算，或者只由一个任务返回时也一样：worker 执行它们的部分，结果由 initiator 写（记为 `no-copy`）。
- **文件名。** 每个文件的名字里都带所属语句的标记，即语句 id（`skein_running_statements()` 的 `statement_id`）的前 16 个十六进制字符，放在计数或 UUID 之前。默认的命名或带 `{i}` 的 `FILENAME_PATTERN` 下，每个 worker 都从 0 开始计数，所以那里还要加上节点名：`data_node-9411_3f2a9c1e5b7d4a10_0.parquet`，进程内 worker 是 `data_local-0_3f2a9c1e5b7d4a10_0.parquet`。带 `{uuid}` 或 `{uuidv7}` 的命名（`APPEND` 的默认命名）只加标记：`3f2a9c1e5b7d4a10_<uuid>.parquet`。同一条语句的文件标记相同，别的语句不会有这个标记。
- **目标目录。** `COPY` 对目标只做一次的事由 initiator 在 worker 开始之前做：目录里有文件、又没有给 `OVERWRITE`、`OVERWRITE_OR_IGNORE` 或 `APPEND` 时报错；给了 `OVERWRITE` 时把文件删掉。之后 worker 不再检查目录里已有什么，直接写。
- **失败。** 语句失败时，initiator 把目标下带这条语句标记的文件删掉，本机路径和 `s3://` 这类远程路径都一样；本机路径下还会删掉语句创建的目录。同一目录里其他语句的文件保留，不管是之前写的还是同时在写的。删不掉的文件会留下，原因写在 DuckDB 的日志里。这是清理，不是事务：
  - 读这个目录的人会看到还在执行、或正在清理的语句的文件。`SET skein_copy_success_file = true` 让成功的语句在最后一步往目标里写一个 `_SUCCESS` 文件，内容是语句的标记；语句开始时会先删掉已有的 `_SUCCESS`。等这个文件出现再读，读到的就只有完整的结果。
  - `OVERWRITE` 在 worker 开始之前就把原有的文件删了。之后语句失败，目标是空的，不会回到原来的样子。
  - initiator 进程自己崩溃时没有人清理。残留的文件名里有标记，需要手工删（`glob('<目标>/**')`，同一条语句的文件标记相同）。
  - initiator 已经联系不上的节点（`skein_node_timeout_ms`）可能在清理之后才写完一个文件。
  - 保留未完成分段上传的存储会一直为它们计费，直到生命周期规则把它们中止。

  丢失的节点领过的 split 不会交给其他节点重跑（`skein_retry_lost_workers` 不适用）：丢失的节点已经写出的那部分会被再写一遍。语句直接失败。
- **worker 往哪里写。** 远程目标由每个 worker 用 initiator 会话里适用于它的 secret 写。本机路径由进程内的 worker（`skein_local_workers`）写；`skein_cluster_nodes` 里配了节点时这样的语句由本节点写（`no-copy`），因为节点会写到它们各自的磁盘上。

## 资源限制

- `skein_worker_threads`（在 initiator 的会话里设置）：它的每条子查询在 worker 上扫描时使用的线程数。这个值随子查询下发；`0` 表示用 worker 的全部线程（worker 上的 `threads`）。进程内 worker 同样遵守。
- `skein_query_timeout_ms`（在 initiator 的会话里设置）：语句开始后经过这么长时间，分布式扫描仍在执行，语句就以 `the statement ran longer than skein_query_timeout_ms` 失败，所有 worker 上的子查询都被取消。时间从语句开始算起，但只有分布式扫描会检查是否超时；语句的其余部分由 DuckDB 的 `max_execution_time` 负责。如果超时那一刻有 worker 正在等 split，报错末尾会带 `Split requests held:`，列出哪些节点在等哪个扫描、等了多久，以及这些扫描还有哪些节点的队列里有 split：这说明语句是卡住了，不是慢。被扣住的请求连续 30 秒没有任何节点取走或读完 split 时，同样的内容也会作为一条 warning（`split requests are held and nothing changes`）写进 DuckDB 的日志。
- `skein_max_rows_to_read`、`skein_max_bytes_to_read`（在 initiator 的会话里设置）：一条语句的分布式扫描最多读取的行数和字节数，按语句的所有扫描（JOIN 的两侧、`UNION` 的各部分）和所有节点合计。读取超过上限的语句以 `Out of Range Error` 失败（`the statement read more than skein_max_rows_to_read (N) rows`），所有 worker 上的子查询都被取消。计入的是 worker 读完的 split：删除和过滤之前的行数，以及它的字节数，与 `read_rows`、`read_bytes` 一致；split 读完才计入，所以语句最多会超出上限时各 worker 正在读的那些 split。每条语句从 0 开始计数。
- `skein_max_subqueries`（在节点上用 `SET GLOBAL` 设置）：节点同时执行的子查询数。超出的子查询在节点上排队；排队期间它没有领任何 split，所以这些 split 会被正在执行的节点读走；语句结束或被取消时它会离开队列。`skein_cluster_status()` 按节点显示当前排队的数量（`queued`，包含在 `running` 里）、累计排过队的数量（`queued_total`）和累计等待时间（`queue_wait_us`）。worker 之间交换行的子查询不在节点上排队：节点做准备时就占一个名额，没有名额时语句在 `skein_admission_wait_ms` 内重新询问扫描的所有节点，之后以 `node ... is busy: its N places for sub-queries (skein_max_subqueries) are taken; waited N ms` 失败（见 [worker 之间的交换](#worker-之间的交换)）。
- `skein_max_stages`（在节点上用 `SET GLOBAL` 设置）：节点同时执行的这类子查询的 stage 数。子查询准备时按节点要执行的 stage 数占名额，结束时归还；占不全的按上面的方式处理，最终以 `node ... is busy: its N places for stages (skein_max_stages) are taken; waited N ms` 失败。`skein_cluster_status()` 按节点显示当前占用的名额（`stages_running`）和该节点作为 initiator 时语句重新询问的次数（`admission_retries`）。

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

协议版本 8 随 stage 一起引入：子查询里带的是 worker 要执行的各个 stage 和它们之间的交换，之前是一个计划。版本 8 的节点与版本 5 到 7 的节点互相连得上，但不为对方执行任何东西：在一方的客户端看来，另一方的节点是构建不同（`same_build = false`，并带着双方的版本出现在 `skipped_nodes` 里），所以上面的步骤照常适用。一条语句的各个 worker 要用 `skein_cluster_nodes` 里的地址互相连接，见 [worker 之间的交换](#worker-之间的交换)。`skein_last_scans()` 多了一列 `stage`，每个 worker 的每个 stage 一行；把它的行数当节点数的脚本要加上 `WHERE stage = 0`。

原来用来选择语句怎么分布式执行的设置已经删除，现在由优化器按代价决定。脚本里还在设置它们的话会报错，要先去掉。
