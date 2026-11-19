# skein

[English](README.md) | 简体中文

**让 DuckDB 横向扩展，而不只是换更大的机器。**

只要一台机器够用，DuckDB 就是从数据湖里拿到答案最快的方式。但它用不上第二台机器。Iceberg 表大到手头的 CPU 核数扫不动时，查询只会越来越慢，出路只有离开 DuckDB：迁到 Trino、Spark 或 StarRocks，按另一种方言改写 SQL，多运维一套集群，再去核对那些细微不同的结果。

skein 补上的就是这个缺口。它是 DuckDB 的分布式查询执行能力，以扩展的形式提供：在更多机器上启动 DuckDB，查询就会分布到所有节点上执行。不引入新引擎、新 SQL 方言、协调节点或 JVM，SQL、函数和结果都还是 DuckDB 的。

<p align="center">
  <img src="docs/images/architecture.svg" alt="skein 架构：客户端把 SQL 发给任意节点，该节点成为 initiator；worker 领取 split，直接从对象存储读取 Iceberg 数据文件，回传中间态，由 initiator 合并" width="860">
</p>

## 为什么选择 skein

- **算力随集群增长。** 湖上查询最耗时的部分，即读取、解码、过滤和聚合数据文件，在所有节点上同时进行。吞吐不够就加节点，只需改一行配置。
- **仍然是 DuckDB。** worker 执行的是 DuckDB 自己的优化器生成的计划，序列化后由同一个二进制运行。每个函数、类型和设置的行为都和你笔记本上的一样，查询不需要改写。
- **结果与单机相同。** 每个分布式结果都在 TPC-H、TPC-DS 和一个由 Spark 写入的 Iceberg 湖上与单机 DuckDB 比对。构建不一致的节点在建连时就被拒绝。
- **任意聚合都能分布式执行，不靠手写清单。** worker 回传的是 DuckDB 自己的聚合中间态，`median`、`stddev`、近似去重计数和有序聚合都像 `sum`、`count` 一样分布式执行。回传的数据量取决于分组数，而不是扫描的行数。
- **不需要新的基础设施。** 一个节点就是设置了 `skein_port` 的 DuckDB 进程。没有协调节点，也没有元数据服务：任何节点都能接收查询，worker 在查询之间不保存状态。
- **完整的 Iceberg 支持。** 位置删除和 equality delete、deletion vector、schema 和分区演进、time travel 以及 REST catalog，全部通过 DuckDB 自己的 iceberg 扩展读取。
- **适配真实的存储环境。** 会话中的 secret 和 catalog 下发的凭证会送到 worker，查询运行中过期的凭证会被续期，取消在毫秒级送达每个节点。
- **执行过程可解释。** `skein_last_report()` 告诉你计划切在哪里、为什么这样切，每个节点读了什么，回传了多少字节，时间花在哪里。

## 现状与方向

skein 的目标是成为 DuckDB 完整的分布式执行层：任意查询，任意湖表，需要多少台机器就用多少台。湖上查询的大部分时间花在扫描和聚合上，这两者现在已经分布式执行，大表与小表（每个节点都读得下）的 JOIN 也是。下一步是大表与大表的 JOIN。

| 现在已分布式执行                                    | 路线图                                       |
| --------------------------------------------------- | -------------------------------------------- |
| Iceberg 表的扫描、过滤和投影，表可以按路径给出，也可以直接写已 attach 的 REST catalog 里的表名（`FROM lake.sales.orders`，语句不用改） | 大表与大表的 shuffle JOIN |
| `read_parquet`、`read_csv` 读的 Parquet 和 CSV 文件（glob 或文件列表，包括 hive 分区）和 `iceberg_scan('<路径>')`，语句同样不用改 | Delta 表；JSON 文件 |
| 两阶段聚合，`DISTINCT`、top-N 和 `LIMIT`；`skein_shuffle_aggregate = 'on'` 时聚合的各组也在 worker 上合并和 finalize，它上面的过滤、外层聚合、top-N、`LIMIT` 或 `DISTINCT` 也由 worker 先做一遍 | `COPY ... TO` 里聚合或大表 JOIN 的结果由 worker 写出（现在由 initiator 写） |
| `COPY ... TO` 写目录（`PARTITION_BY`、`PER_THREAD_OUTPUT`、`FILE_SIZE_BYTES`）、写的是扫描、过滤、投影出来的行时，每个 worker 各写各的文件 | 写入 Iceberg 表 |
| 大表与小表的 JOIN（广播 JOIN），连同它上面的聚合、`DISTINCT`、top-N 或 `LIMIT` | worker 开始回传之后失败时的重试（目前整条查询失败） |
| JOIN 的键作为运行时过滤下发给分布式扫描，裁剪文件和行 | 小表一侧不是湖表扫描的广播 JOIN（本地表、带聚合的子查询） |
| 位置删除、equality delete、deletion vector、schema 演进、name mapping、time travel | 成员注册表和心跳，取代静态节点列表 |
| 文件到节点的缓存亲和、work stealing、大文件切成几份由多个节点读、取消查询、查询开始时跳过不可达的节点、节点在回传之前丢失时由其他节点重跑它的工作（shuffle 聚合除外） | 节点间的 TLS 和鉴权（目前请在可信网络中使用） |
| 构建校验：拒绝运行不同构建的节点                    | DuckLake、写入                               |

其他 JOIN、窗口函数和其他必须看到全部行的部分，目前在接收查询的节点上以普通 DuckDB 的方式执行，输入来自分布式扫描。

## 与其他方案对比

|                      | Trino / StarRocks  | ClickHouse `icebergCluster` | skein                          |
| -------------------- | ------------------ | --------------------------- | ------------------------------ |
| 引擎与 SQL           | 另一个引擎和方言   | 另一个引擎和方言            | DuckDB，不变                   |
| 与 DuckDB 结果的一致性 | 需要人工核对     | 需要人工核对                | 同一份计划，由测试比对         |
| 协调节点 / FE        | 有                 | 无                          | 无，任何节点都能接收查询       |
| Iceberg 读取器       | 引擎自己实现       | 引擎自己实现                | DuckDB 的 iceberg 扩展         |
| 部署                 | 单独的集群         | 单独的集群                  | 就是你已经在用的 DuckDB 二进制 |
| 大表 shuffle JOIN    | 支持               | 不支持                      | 在路线图中；目前两张大表的 JOIN 在 initiator 上执行 |

### 暂时还不适合的场景

- 大部分查询是大表与大表的 JOIN。JOIN 的一侧小到每个 worker 都读得下时（`skein_broadcast_max_bytes`），skein 在 worker 上执行 JOIN；否则只把两侧的扫描分布式执行，在 shuffle JOIN 落地之前，JOIN 本身在一个节点上做。
- 数据一台机器就放得下。单个 DuckDB 进程完全没有网络开销。
- 现在就需要写入、DuckLake 或查询中途的容错。

## 一条查询的执行过程

1. 客户端把 SQL 发给任意节点，该节点成为 initiator。它固定 Iceberg snapshot，让 DuckDB 照常优化查询。
2. 规划器在优化后的计划上切一刀：扫描、过滤、投影，以及聚合、`DISTINCT`、top-N 和 `LIMIT` 的第一阶段放在切点以下；必须看到全部行的部分留在切点以上。`skein_last_cuts()` 说明每个算子为什么落在那一侧。
3. initiator 把子计划、表的绑定信息和自己的会话发给每个 worker，再在 worker 来要任务时分发文件级的 split。
4. worker 通过 iceberg 扩展直接从对象存储读取各自的文件，回传过滤后的行或聚合中间态。
5. initiator 合并回传的结果，执行计划的其余部分。`LIMIT` 收够行后，立即停止分发 split 并取消 worker。

## 快速开始

编译链接了 skein 的 DuckDB。skein 依赖 DuckDB 和 iceberg 扩展的内部接口，所以静态链接进一个固定版本的 DuckDB 发布构建，集群中所有节点必须运行同一个构建。

```bash
git submodule update --init               # 只需一次
make -f Makefile.static release            # 生成 $EXTERNAL_STORAGE_BASE/skein/build/release/duckdb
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

已 attach 的 Iceberg REST catalog 里的表，语句里直接写表名就会分布式执行，语句不用改。initiator 读的是它的事务看到的版本，`AT (VERSION => ...)` 和 `AT (TIMESTAMP => ...)` 同样支持；worker 用 catalog 下发的临时凭证读数据：

```sql
ATTACH 'warehouse' AS lake (TYPE ICEBERG, URI 'https://catalog.example.com', SECRET 'catalog_secret');
SELECT o.region, sum(o.amount)
FROM lake.sales.orders o JOIN lake.sales.customers c USING (cid)
GROUP BY 1;
```

worker 跑不了的扫描留在本节点执行，与没有 skein 时一样，原因见 `skein_last_cuts()`：当前事务写过的表，`UPDATE`、`DELETE`、`MERGE` 要改的那张表，读了 `filename`、`file_row_number` 等虚拟列的语句。`SET skein_distribute_catalog_tables = false` 让这类扫描全部留在本节点；这时可以用 `iceberg_cluster(catalog_table := 'lake.sales.orders')` 指定某一张表分布式执行，遇到上面那些情况它会报错而不是回退。

按路径读的文件同样不用改语句。多个文件的 `read_parquet` 或 `read_csv`（glob、文件列表，或者 `FROM 's3://bucket/events/*/*.parquet'` 这样直接当表名写）会分布式执行，每个文件一个 split，大的 Parquet 文件切成几个；`iceberg_scan('<路径>')` 也一样：

```sql
SELECT dt, count(*), sum(amount)
FROM read_parquet('s3://bucket/events/dt=*/*.parquet', hive_partitioning = true)
WHERE dt >= DATE '2026-01-01'
GROUP BY dt;
```

initiator 只列一次文件，并像 DuckDB 一样用分区列裁剪，JOIN 的键确定之后也用它们裁剪；worker 用 DuckDB 自己的 Parquet 或 CSV reader 读分到的文件，schema 以语句绑定时的为准。只有一个文件的扫描留在本节点，worker 跑不了的扫描也留在本节点（`union_by_name`、按 field id 给的 `schema`、加密文件、没有用 `filename` 选项却读了 `filename` 这类虚拟列、`store_rejects`），`skein_last_cuts()` 里有记录（`file-scan`、`no-file-scan`）。`SET skein_distribute_files = false` 让它们全部留在本节点。

写目录的 `COPY` 由 worker 写出，行不经过本节点：

```sql
COPY (SELECT * FROM lake.sales.orders WHERE order_date >= DATE '2026-01-01')
TO 's3://bucket/export/orders' (FORMAT parquet, PARTITION_BY (order_date));
```

每个 worker 把自己扫描的那些文件的行写进自己的文件（`data_<节点>_0.parquet`，或按 `FILENAME_PATTERN` 命名），语句返回的内容与单机相同：写出的行数，带 `RETURN_FILES` 或 `RETURN_STATS` 时还有文件。目标目录的检查（以及 `OVERWRITE` 的清空）在 worker 开始之前只做一次。写单个文件的 `COPY`，或者写聚合结果的 `COPY`，仍由本节点写，见[用 COPY 写出](docs/configuration.zh-CN.md#用-copy-写出)。

## 配置

worker 节点设置 `skein_port`；需要被其他机器访问时再设置 `skein_listen_address`（默认只监听 `127.0.0.1`）。执行查询的会话设置 `skein_cluster_nodes`。`skein_shuffle_aggregate = 'on'` 时节点之间也要互相连接，用的是 `skein_cluster_nodes` 里的地址，所以每个节点都必须能用这些地址连到其他每个节点。全部配置项和查看运行状态的函数（`skein_cluster_status()`、`skein_last_report()` 等）见 [docs/configuration.zh-CN.md](docs/configuration.zh-CN.md)。

## 开发

源码结构、测试和开发约定见 [docs/development.md](docs/development.md)。

## 许可证

skein 采用 [MIT 许可证](LICENSE)，与 DuckDB 相同。
