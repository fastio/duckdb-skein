# skein

[English](README.md) | 简体中文

**基于 Iceberg 的分布式 DuckDB：节点对等，没有协调节点，SQL 不变。**

skein 是一个 DuckDB 扩展，把一组无状态的 DuckDB 进程组成集群。收到查询的节点固定一个 Iceberg snapshot，把扫描按文件拆成 split，在其他节点来要任务时分发给它们。worker 直接从对象存储读数据，回传过滤后的行或聚合中间态，由 initiator 合并。每个节点运行同一个二进制、用同一套代码读文件，所以结果与单机 DuckDB 一致。

<p align="center">
  <img src="docs/images/architecture.svg" alt="skein 架构：客户端把 SQL 发给任意节点，该节点成为 initiator；worker 领取 split，直接从对象存储读取 Iceberg 数据文件，回传中间态，由 initiator 合并" width="860">
</p>

把 `iceberg_scan` 换成 `iceberg_cluster`，扫描就会在集群上执行，查询的其余部分仍是普通的 DuckDB SQL。

## 为什么选择 skein

DuckDB 只在单个进程内并行，一条查询的上限就是一台机器的 CPU、内存和网络。数据已经放在对象存储上时，突破这个上限的常见做法是把负载迁到另一个引擎上，skein 则让它继续留在 DuckDB。

### 单机不够用，也不必换引擎

迁到 Trino、StarRocks 或 ClickHouse，意味着换一套 SQL 方言、接受不同的函数语义，还要和 DuckDB 之前的结果逐一核对。用 skein 时，worker 运行同一个 DuckDB 构建，执行同一份序列化后的计划，并且和单机 `iceberg_scan` 一样通过 iceberg 扩展读取 Iceberg。查询保持 DuckDB 的方言，测试会把每个分布式结果和单机结果比对。构建不一致的节点在建连时就被拒绝，混合版本的集群不会悄悄返回不同的答案。

### 不需要额外的基础设施

不用部署协调节点、元数据服务或 JVM 集群。一个节点就是设置了 `skein_port` 的 DuckDB 进程。任何节点都可以接收查询并担任这条查询的 initiator；节点列表是静态配置，查询执行期间不依赖它。worker 在查询之间不保存状态，增加或替换节点只是改一下配置。

### 聚合不会占满网络

worker 直接从对象存储读数据文件，原始数据不经过 initiator。对于 `GROUP BY`、`DISTINCT`、top-N 和 `LIMIT`，worker 先做局部聚合，只回传 DuckDB 的聚合中间态，体积取决于分组数，而不是扫描的行数。`LIMIT` 收够行后，initiator 立即停止分发 split 并取消 worker。

### 文件大小不均、节点快慢不一，都不会拖住查询

split 不预先分配。每个 worker 在手头的任务快做完时再去领，分到大文件或运行较慢的节点自然少领一些。查询在最后一个 split 完成时结束，而不是等最慢的节点做完它的固定份额。

### Iceberg 的删除和 schema 演进与单机处理方式相同

位置删除、equality delete、deletion vector、分区和 schema 演进、name mapping，在每个 worker 上都由 iceberg 扩展自己的规划器和读取器处理。skein 原样转发扩展编码好的任务，不重新实现删除匹配和列映射，这两部分正是 Iceberg 读取中最容易出现细微错误的地方。

### 精简的节点间协议

结果和计划都用 DuckDB 自己的二进制序列化传输，不需要和 Arrow 互相转换类型，也不依赖 gRPC、protobuf 或 Arrow C++。实测单条不压缩的连接端到端传输结果约 3 GB/s，取消在 7 ms 内送达 worker。

### 与其他方案对比

|                  | Trino / StarRocks  | ClickHouse `icebergCluster` | skein                       |
| ---------------- | ------------------ | --------------------------- | --------------------------- |
| 引擎与 SQL       | 另一个引擎和方言   | 另一个引擎和方言            | DuckDB，不变                |
| 协调节点 / FE    | 有                 | 无                          | 无，任何节点都能接收查询    |
| 部署             | 单独的集群         | 单独的集群                  | 就是你已经在用的 DuckDB 二进制 |

### 不适合 skein 的场景

- 大部分查询是大表与大表的 JOIN。skein 会把 JOIN 两侧的扫描分布式执行，但 JOIN 本身在 initiator 上做，有 shuffle JOIN 的 MPP 引擎更合适。
- 数据一台机器就放得下。单个 DuckDB 进程完全没有网络开销。
- 现在就需要写入、DuckLake 或查询中途的容错（见[现状](#现状)）。

## 工作原理

- **对等节点。** 所有节点运行同一个构建。收到查询的节点负责协调这条查询，其他节点做它的 worker。节点列表是静态配置，查询执行时用不到，因此不是单点。
- **按需领取 split。** worker 做完一个 split 再领下一个，快的节点多干，慢的节点不拖累整条查询。文件按路径哈希固定归属一个节点，与哪个节点做 initiator 无关，各节点的文件缓存跨查询保持有效；先做完的节点会从其他节点手里接活。
- **在优化后的计划上切一刀。** 切点以下在 worker 上执行，以上在 initiator 上执行。聚合基于 DuckDB 的聚合中间态接口（`EXPORT_STATE` / `combine_aggr` / `finalize`）拆成两阶段，worker 回传的是小体积的中间态而不是行。窗口函数和 JOIN 在 initiator 上基于分布式扫描的结果执行。
- **固定 snapshot，worker 无状态。** 只有 initiator 访问 catalog。worker 收到表元数据和各自的文件任务，因此读的都是同一个版本，查询之间也不保存状态。
- **Iceberg 交给 DuckDB 自带的 iceberg 扩展处理。** 规划、删除文件、deletion vector 和 schema 演进，走的都是和单机 `iceberg_scan` 相同的代码。

## 现状

skein 目前支持和尚不支持的功能：

| 已支持                                              | 尚不支持                                     |
| --------------------------------------------------- | -------------------------------------------- |
| 基于静态节点列表的 `iceberg_cluster(...)` 扫描，表可以按路径给出，也可以是已 attach 的 REST catalog 里的表 | catalog 表的透明分布式执行（`FROM lake.sales.orders`） |
| 两阶段聚合，`DISTINCT`、top-N 和 `LIMIT` 下推；JOIN 的键作为运行时过滤下发给扫描 | 按 row group 切分 split                      |
| 位置删除、equality delete、deletion vector、schema 演进、name mapping | 广播 JOIN、大表与大表的 shuffle JOIN         |
| 文件到节点的缓存亲和与 work stealing                | worker 中途失败后重试（目前整条查询失败）    |
| 取消查询；查询开始时跳过不可达的节点                | 节点间的 TLS 和鉴权；请在可信网络中使用      |
| 构建校验：拒绝运行不同构建的节点                    | DuckLake、写入                               |

## 快速开始

编译链接了 skein 的 DuckDB。skein 依赖 DuckDB 和 iceberg 扩展的内部接口，所以静态链接进一个固定版本的 DuckDB 发布构建，集群中所有节点必须运行同一个构建。

```bash
git submodule update --init               # 只需一次
make release                               # 生成 $EXTERNAL_STORAGE_BASE/skein/build/release/duckdb
```

编译产物和测试生成的数据放在 `$EXTERNAL_STORAGE_BASE/skein` 下；未设置 `EXTERNAL_STORAGE_BASE` 时放在仓库内的
`.storage/skein`。目录结构见 [test/storage.sh](test/storage.sh)。

在本机启动两个 worker 进程并查询：

```bash
test/cluster/cluster.sh start 47801 47802

"$EXTERNAL_STORAGE_BASE/skein/build/release/duckdb" -c "
  SET skein_cluster_nodes = '127.0.0.1:47801,127.0.0.1:47802';
  SELECT * FROM skein_cluster_status();
  SELECT count(*) FROM iceberg_cluster('path/to/iceberg/table');
  SELECT * FROM skein_last_scans();   -- 每个 worker 处理的 split 数和行数
"

test/cluster/cluster.sh stop
```

不想走网络、只想试试分布式计划，可以设置 `skein_local_workers`，在进程内启动 worker。

已 attach 的 Iceberg REST catalog 里的表按名字读取。initiator 在 catalog 里解析这张表，取它的事务看到的版本；worker 用 catalog 下发的临时凭证读数据：

```sql
ATTACH 'warehouse' AS lake (TYPE ICEBERG, URI 'https://catalog.example.com', SECRET 'catalog_secret');
SELECT count(*) FROM iceberg_cluster(catalog_table := 'lake.sales.orders');
```

## 配置

| 配置项                       | 默认值        | 含义                                                         |
| ---------------------------- | ------------- | ------------------------------------------------------------ |
| `skein_cluster_nodes`        | `''`          | 分布式扫描使用的 worker 节点，逗号分隔的 `host:port` 列表    |
| `skein_port`                 | 未设置        | 本节点接收子查询的端口，设置后即启动监听                     |
| `skein_listen_address`       | `127.0.0.1`   | 监听绑定的地址                                               |
| `skein_node_id`              | `node-<port>` | 本节点在集群中的名称                                         |
| `skein_local_workers`        | `0`           | 额外的进程内 worker 数；为 `0` 且没有配置节点时扫描在本地执行 |
| `skein_split_readahead`      | `2`           | worker 的扫描在线程之外预先缓冲的 split 数；到 initiator 的往返较慢时会自动调高 |
| `skein_wire_compression`     | `auto`        | 节点发出的数据帧的压缩方式：`auto`（lz4 能让数据更快送达时才压缩）、`lz4`、`none`。在 worker 节点上设置 |
| `skein_wire_max_frame_bytes` | `262144`      | 节点把多少字节的行攒成一个数据帧（最大 1 MB）；`0` 表示每个 chunk 单独发送。在 worker 节点上设置 |
| `skein_split_affinity`       | `true`        | 把文件交给按路径哈希选出的节点，让各节点的文件缓存对任何 initiator 都有效；`false` 表示谁先要就给谁 |
| `skein_steal_wait_ms`        | `0`           | 还没领过任务的节点，它名下的 split 保留多久之后才允许其他节点取走 |
| `skein_gather_buffer_chunks` | `16`          | initiator 为每个 worker 缓冲的 chunk 数，超过后让 worker 暂停 |
| `skein_allow_approx`         | `false`       | 允许 worker 预聚合合并结果可能与单机不同的近似聚合（`approx_quantile`） |
| `skein_runtime_filters`      | `true`        | JOIN 的 build 侧做完后，用它的键的范围（build 侧较小时是键本身）裁剪 probe 侧分布式扫描的文件，并在 worker 上过滤行 |
| `skein_order_dependent`      | `allow`       | 结果依赖行处理顺序的语句（不带 `ORDER BY` 的 `first()`、不带 `ORDER BY` 的 `LIMIT` 等）：`allow` 照常分布式执行，返回 SQL 允许的任意一个结果；`local` 在本节点执行 |
| `skein_fallback`             | `scan`        | worker 上跑不了聚合、`DISTINCT`、top-n 或 `LIMIT` 的语句：`scan` 让 worker 扫描、过滤并返回行；`local` 整条语句在本节点执行 |
| `skein_pool_idle_seconds`    | `60`          | 一条子查询结束后，到节点的连接留给下一条子查询用多久；`0` 表示每条子查询新建连接 |

查看运行状态：`skein_cluster_status()` 返回每个节点的可达性和计数（子查询数、领取 split 的次数和等待时间、向 initiator 续期凭证的次数、扫描线程没有 split 可读的时间、数据帧的数量和字节数以及发送耗时的构成、接受的连接数），`skein_last_scans()` 返回本会话上一条分布式查询中每个 worker 的执行情况，`skein_last_cuts()` 返回上一条语句的计划切在哪里、哪些算子为什么留在 initiator 上、识别出哪些顺序相关的构造，`skein_session_settings()` 返回本会话会下发给 worker 的设置。

`skein_last_report()` 是上一条语句的执行报告，每个分布式扫描一行：worker 执行了什么（`mode`：`aggregate`、`distinct`、`topn`、`limit` 或 `scan`）及其子计划，算子为什么留在 initiator 上，参与的节点和被跳过的节点，发出的 split 数以及这些文件的行数和字节数，worker 返回的行数和字节数（`scan` 档位下 `returned_ratio` 接近 1 说明过滤筛不掉多少行，大部分工作落在 initiator 上，见 `skein_fallback`），以及规划、启动子查询、到第一批行、全程的耗时。被设置留在本节点执行的语句是一行 `mode = 'local'`，带原因。

## 正确性

每个分布式结果都与单机 DuckDB 比对：

- `count`、`sum`、`avg`、`stddev`、`median`、近似去重计数和有序聚合跨节点合并后，结果与单机逐组一致。
- TPC-H 和 TPC-DS 的全部优化后计划经序列化往返后，结果不变。
- manifest 给得出准确行数时（没有适用的删除文件），表的 `count(*)` 直接由 manifest 回答，与单机 DuckDB 相同，这时不会向任何 worker 发子查询。
- 查询运行中过期的凭证会被续期：worker 的请求被对象存储拒绝时向 initiator 要新凭证，initiator 按单机同样的方式续期自己的 secret（catalog 下发的凭证重新申请），再发给 worker。
- 子计划在 worker 上的求值与在 initiator 上相同：worker 使用会话的设置（时区、日历等），`now()`、`current_setting()` 这类属于本条查询的值以常量下发，读取 initiator 会话状态的函数留在 initiator 上。`random()`、`uuid()` 只在 worker 自己聚合这些值时才在 worker 上求值。
- SQL 本身没有规定结果的构造（不带 `ORDER BY` 的 `first()`、`list()`，`arg_max` 遇到并列，不带 `ORDER BY` 的 `LIMIT`，`row_number() OVER ()`）返回允许的结果之一，每次运行可能不同。`skein_last_cuts()` 会列出它们；`SET skein_order_dependent = 'local'` 让这类语句只在一个节点上执行。
- 测试湖中的表（由 Spark 写入，含位置删除、deletion vector、从 v2 升级到 v3 的表，以及手工提交的 equality delete）通过 `iceberg_cluster` 和 `iceberg_scan` 读出的结果相同，覆盖不同的 worker 数、线程数和预读数。

节点间协议在单条不压缩的连接上传输结果约 3 GB/s。

## 开发

源码结构、测试和开发约定见 [docs/development.md](docs/development.md)。

## 许可证

skein 采用 [MIT 许可证](LICENSE)，与 DuckDB 相同。
