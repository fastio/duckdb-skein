# skein

[English](README.md) | 简体中文

**让 DuckDB 横向扩展：一条查询，多台机器。**

> [!WARNING]
> skein 仍在积极开发中，不能用于生产环境。配置项、节点间协议和它新增的 SQL 函数在不同版本之间都可能变化。

只要一台机器够用，DuckDB 就是从数据湖里拿到答案最快的方式。但它没法用上第二台机器。表的规模超过手头的
核数后，查询就会变慢，而唯一的出路一直是离开：迁到 Trino、Spark 或 StarRocks，把 SQL 改写成另一种方言，
再运维一套集群，还要核对那些在细节上不一致的结果。

skein 让 DuckDB 本身成为分布式引擎。它拿到 DuckDB 优化器生成的计划，切成多个 stage，在一组 DuckDB 进程上
执行：每个节点扫描、过滤、连接、聚合自己那一份数据，节点之间交换中间结果，答案回到接收查询的那个节点。
没有新引擎、新 SQL 方言、协调节点或 JVM：SQL、函数和结果都还是 DuckDB 的。

<p align="center">
  <img src="docs/images/architecture.svg" alt="skein 架构：客户端经 Quack 连接任意节点；每个节点都是同样的 DuckDB + skein 进程，包含 Quack 服务、规划器、stage 执行器和交换层；节点之间互相 shuffle 数据行和聚合状态，并直接从对象存储读取 Iceberg、Parquet 和 CSV 数据" width="860">
</p>

## 为什么用 skein

- **整条查询在每个节点上执行，不只是扫描。** 大表的连接和聚合按键分散到各节点，小表在读数据的地方就地连接，
  窗口函数和集合运算也在节点上执行，`COPY` 由所有节点同时写出。节点之间交换的是 DuckDB 自己的聚合状态，
  所以 `median`、`stddev` 和有序聚合与 `sum` 一样可以分布式计算。吞吐不够？加节点。
- **同样的 SQL，同样的结果。** 每个节点执行的都是 DuckDB 优化器生成的计划，用的是同一个二进制，所以函数、
  类型和设置的行为都和在你笔记本上一样，查询不需要改写。分布式结果在 TPC-H、TPC-DS 和一个由 Spark 写入的
  Iceberg 数据湖上逐一与单机 DuckDB 对比校验。
- **没有新东西要运维。** 节点就是一个 DuckDB 进程。没有协调节点，也没有元数据服务：任何节点都能接收查询，
  节点在查询之间不保存状态，客户端用 DuckDB 自己的 [Quack](https://duckdb.org/docs/current/quack/overview)
  协议连接。数据通过 DuckDB 自己的读取器直接从对象存储读取（Iceberg 表、Parquet 和 CSV 文件）。
- **它会告诉你做了什么。** `EXPLAIN` 显示各个 stage 及其执行位置。`skein_query_history()` 和
  `skein_last_report()` 显示每个节点读了什么、返回了什么；查询有一部分留在单个节点上时，
  `skein_last_cuts()` 会说明原因。

<p align="center">
  <img src="docs/images/query-stages.svg" alt="TPC-H Q3 在三个节点上的执行：stage 0 在每个节点上扫描 lineitem 文件、连接 orders 和 customer 并计算部分和，按分组键 shuffle 到 stage 1；stage 1 合并状态，每个节点保留前 10 行；node 1 把 30 行合并成最终答案" width="860">
</p>

## 快速上手

需要 Docker 和本仓库。下面会启动三个节点（每个 2 核、2 GB）、一个供节点互相发现的 etcd，以及一个兼容 S3 的
对象存储（SeaweedFS），里面是 Parquet 格式、规模因子为 1 的 TPC-H 数据：

```bash
git clone https://github.com/fastio/duckdb-skein.git && cd duckdb-skein
docker compose up -d                       # 对象存储、TPC-H 数据、etcd、三个节点
docker compose run --rm client             # 一个经 Quack 连到第一个节点的 DuckDB shell
```

节点运行的镜像是 `ghcr.io/fastio/skein:main`，由 main 分支构建，支持 linux/amd64 和 linux/arm64。想改用某个发布
版本，或用本地代码构建的镜像，见 [compose.yaml](compose.yaml) 开头的说明。

在这个 shell 里用 `skein.query(...)` 把语句发给集群。第一个节点接收语句并在所有节点上执行；TPC-H 的表是节点上
的视图：

```sql
FROM skein.query('
  SELECT l_returnflag, l_linestatus, sum(l_quantity) AS qty, avg(l_extendedprice) AS price, count(*) AS n
  FROM lineitem
  WHERE l_shipdate <= DATE ''1998-09-02''
  GROUP BY ALL ORDER BY ALL');

-- 上一条语句是怎么执行的：用了几个节点，读了多少
FROM skein.query('
  SELECT modes, nodes, splits, read_rows, elapsed_us
  FROM skein_query_history() ORDER BY id DESC LIMIT 1');
```

可以再试试其他 TPC-H 查询（上图就是这样执行的 Q3），在前面加上 `EXPLAIN` 能看到节点执行的各个 stage。
`docker compose down -v` 停止所有服务并删除数据。

节点数是一个参数，集群运行时也可以改。没有哪个节点被告知有哪些其他节点：每个节点把自己注册到 etcd，并从中读取
其他节点，所以数量变化之后开始的语句就在当时存在的节点上执行。

```bash
SKEIN_NODE_COUNT=5 docker compose up -d    # 一开始就起五个节点
docker compose up -d --scale node=5        # 或者给正在运行的三节点集群再加两个
```

```sql
FROM skein.query('SELECT address, node_id FROM skein_cluster_members()');   -- 现在有哪些节点
```

## 用 Quack 部署

每个节点是一个常驻的 DuckDB 进程，使用 skein 的构建，其中已经内置 Quack。客户端经 Quack 连接任意节点；
接收语句的节点负责规划，并在集群上执行。节点之间通过 `skein_port` 通信。节点启动时执行下面的 SQL
（上面的容器由 [docker/node.sh](docker/node.sh) 完成这一步）：

```sql
SET GLOBAL skein_cluster_secret = '<所有节点共用的密钥>';            -- 要在 skein_port 之前设置
SET GLOBAL skein_listen_address = '10.0.0.11';                     -- 本节点被其他节点访问的地址
SET GLOBAL skein_port = 47800;
SET GLOBAL skein_cluster_nodes = '10.0.0.11:47800,10.0.0.12:47800,10.0.0.13:47800';
CREATE SECRET lake (TYPE s3, ...);                                 -- 数据的访问凭证
CALL quack_serve('quack:0.0.0.0:9494', token = '<客户端 token>', allow_other_hostname = true);
```

也可以不在每个节点上用 `skein_cluster_nodes` 列出节点，而是让节点把自己注册到 etcd 并从中读取彼此：
`SET GLOBAL skein_etcd_endpoints = 'etcd-1:2379,...'`，见
[docs/configuration.zh-CN.md](docs/configuration.zh-CN.md#从-etcd-获取节点)。

客户端 ATTACH 一个节点，然后向它发送语句：

```sql
CREATE SECRET (TYPE quack, TOKEN '<客户端 token>', SSL_FINGERPRINT '<节点证书指纹>');
ATTACH 'quack:10.0.0.11' AS skein (TYPE quack);
FROM skein.query('SELECT ... FROM lake.sales.orders JOIN ...');
```

语句要通过 `skein.query(...)` 发送：直接读 `skein.lineitem` 会把整张表的行拉到客户端。目前只测试过同一构建的
DuckDB 作为客户端。

**安全。** Quack 用自签名证书提供 HTTPS，客户端按指纹固定证书，服务端校验客户端的 token（快速上手里关掉了
HTTPS）。节点之间用 `skein_cluster_secret` 互相认证。除非打开节点之间的 TLS
（`skein_tls_cert_file`、`skein_tls_key_file`、`skein_tls_ca_file`：每条连接两端都出示同一个 CA 签发的证书，见
[docs/configuration.zh-CN.md](docs/configuration.zh-CN.md#节点之间的-tls)），数据行和凭证都以明文在网络上传输：
请打开它，或者把节点部署在私有网络中。

## 哪些会分布式执行

挂载的 Iceberg catalog 中的表、`iceberg_scan`、多文件的 `read_parquet` 和 `read_csv`，以及
`COPY ... TO` 目录，都按原样分布式执行，其上的连接、聚合、窗口、集合运算、`ORDER BY` 和 `LIMIT` 也一样。
节点无法执行的部分（例如接收节点自己数据库文件里的表）留在该节点上，`skein_last_cuts()` 会说明原因。
[docs/configuration.zh-CN.md](docs/configuration.zh-CN.md) 列出了所有配置项、自省函数和限制。

## 项目状态

- 不能用于生产环境，仍在积极开发中。
- 基于 DuckDB v2.0.1 构建，由 `duckdb/` 子模块固定。集群中所有节点必须运行同一个构建。
- 节点之间的 TLS 默认关闭，需要配置才启用（见上面的「安全」）。

## 从源码构建

```bash
git submodule update --init
make -f Makefile.static release            # .storage/skein/build/release/duckdb，已静态链接 skein
test/cluster/cluster.sh start 47801 47802  # 两个本地节点
```

源码结构、测试、基准和约定见 [docs/development.md](docs/development.md)。

## 许可证

skein 以 [MIT 许可证](LICENSE) 发布，与 DuckDB 相同。第三方组件及其许可证列在 [NOTICE](NOTICE) 中。

skein 是独立项目，与 DuckDB Labs 或 DuckDB Foundation 无关联，也未获其背书。
