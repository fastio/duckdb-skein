# skein

[English](README.md) | 简体中文

**让 DuckDB 横向扩展：一条查询，多台机器同时执行。**

只要一台机器够用，DuckDB 就是从数据湖里拿到答案最快的方式。但它用不上第二台机器。表大到手头的 CPU 核数扫不动时，查询只会越来越慢，出路只有离开 DuckDB：迁到 Trino、Spark 或 StarRocks，按另一种方言改写 SQL，多运维一套集群，再去核对那些细微不同的结果。

skein 让 DuckDB 本身成为分布式引擎。它拿到 DuckDB 优化器生成的计划，切成若干阶段，在一组 DuckDB 进程上执行：每个节点扫描、过滤、JOIN 和聚合自己那一份数据，节点之间交换中间结果，最终结果回到接收查询的节点。skein 以扩展的形式提供，不引入新引擎、新 SQL 方言、协调节点或 JVM，SQL、函数和结果都还是 DuckDB 的。

<p align="center">
  <img src="docs/images/architecture.svg" alt="skein 架构：客户端把 SQL 发给任意节点，该节点成为 initiator；worker 领取 split，直接从对象存储读取 Iceberg 数据文件，回传中间态，由 initiator 合并" width="860">
</p>

## 为什么选择 skein

- **分布式执行，而不只是分布式读取。** 分布到各节点的是计划，而不只是扫描。聚合分两阶段计算，或者按分组键在节点间 shuffle；与小表的 JOIN 在读数据的节点上就地执行，大表之间的 JOIN 按 JOIN 键在节点间 shuffle，JOIN 键在每个节点上裁剪文件；`COPY` 由所有节点同时写出。节点间交换的是 DuckDB 自己的聚合中间态，`median`、`stddev` 和有序聚合都像 `sum` 一样分布式执行。吞吐不够就加节点。
- **仍然是 DuckDB，结果也相同。** worker 运行的是 DuckDB 优化器生成的计划，用的是同一个二进制，每个函数、类型和设置的行为都和你笔记本上的一样，查询不需要改写。每个分布式结果都在 TPC-H、TPC-DS 和一个由 Spark 写入的 Iceberg 湖上与单机 DuckDB 比对。
- **没有新东西要运维。** 一个节点就是设置了 `skein_port` 的 DuckDB 进程。没有协调节点，也没有元数据服务：任何节点都能接收查询，worker 在查询之间不保存状态。数据通过 DuckDB 自己的读取器直接从对象存储读取（Iceberg 表、Parquet 和 CSV 文件）。

## 快速开始

skein 依赖 `duckdb/` 子模块固定的 DuckDB 版本：`v2.0-cyanoptera` 发布分支上的提交 `cb567368`（v2.0.0-1041），不是正式发布的版本。可加载的 skein 只能加载到这个构建的 DuckDB 中。

编译静态链接了 skein 的 DuckDB（集群中所有节点必须运行同一个构建）：

```bash
git submodule update --init                # 只需一次
make -f Makefile.static release            # 生成 .storage/skein/build/release/duckdb
```

在本机启动两个 worker 并查询：

```bash
test/cluster/cluster.sh start 47801 47802

".storage/skein/build/release/duckdb" -c "
  SET skein_cluster_nodes = '127.0.0.1:47801,127.0.0.1:47802';
  SELECT count(*) FROM read_parquet('s3://bucket/events/*/*.parquet');
  SELECT * FROM skein_last_scans();   -- 每个 worker 处理的 split 数和行数
"

test/cluster/cluster.sh stop
```

语句不用改：已 attach 的 Iceberg catalog 里的表、多文件的 `read_parquet` / `read_csv`、写目录的 `COPY ... TO`
都会直接分布式执行。worker 跑不了的扫描留在本节点，原因见 `skein_last_cuts()`。详见
[docs/configuration.zh-CN.md](docs/configuration.zh-CN.md)。

## 配置

集群里的每个节点都要监听，执行语句的节点也一样：先把 `skein_listen_address` 设成本节点的一个其他节点都能连到的地址（默认 `127.0.0.1`，只在所有节点都在同一台机器上时可用；`0.0.0.0` 会被拒绝），再设置 `skein_port`（`0` 表示挑一个空闲端口）。没有监听器的节点上，使用 `skein_cluster_nodes` 的语句会失败。执行查询的会话设置 `skein_cluster_nodes`。两张大表做 JOIN 时（`skein_shuffle_join`，默认打开）以及 `skein_shuffle_aggregate = 'on'` 时，节点之间也要互相连接，用的是 `skein_cluster_nodes` 里的地址，所以每个节点都必须能用这些地址连到其他每个节点。节点之间在 `skein_port` 上使用 brpc，每对进程之间每个方向一条连接。监听回环地址以外的地址时必须设置 `skein_cluster_secret`，所有节点和客户端都相同；没有 TLS，用它生成的凭据以及节点之间的其他数据都以明文在网络上传输。节点只为构建和协议版本（目前是 8）与自己相同的节点执行子查询，其余节点会被跳过；协议版本 5 之前的构建在 TCP 上使用自己的协议，与本构建完全连不通（见[升级集群](docs/configuration.zh-CN.md#升级集群)）。全部配置项和查看运行状态的函数（`skein_cluster_status()`、`skein_last_report()` 等）见 [docs/configuration.zh-CN.md](docs/configuration.zh-CN.md)。

## 开发

源码结构、测试和开发约定见 [docs/development.md](docs/development.md)。

## 许可证

skein 采用 [MIT 许可证](LICENSE)，与 DuckDB 相同。第三方组件及其许可证见 [NOTICE](NOTICE)。

skein 是独立项目，与 DuckDB Labs 和 DuckDB Foundation 没有关联，也未获其背书。
