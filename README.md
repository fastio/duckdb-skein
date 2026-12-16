# skein

English | [简体中文](README.zh-CN.md)

**Scale DuckDB out: one query, many machines.**

> [!WARNING]
> skein is under active development and not ready for production. Settings, the protocol between nodes and the
> SQL functions it adds can change from one version to the next.

DuckDB is the fastest way to get an answer out of a data lake, as long as one machine is enough. It has no way
to use a second one. When a table outgrows the cores you have, queries slow down, and the only way out has been
to leave: move to Trino, Spark or StarRocks, rewrite the SQL for another dialect, run another cluster and
reconcile results that differ in small ways.

skein makes DuckDB itself a distributed engine. It takes the plan DuckDB's optimizer produced, cuts it into
stages and runs them across a cluster of DuckDB processes: every node scans, filters, joins and aggregates its
share of the data, nodes exchange partial results with each other, and the answer comes back to the node that
received the query. There is no new engine, SQL dialect, coordinator or JVM: the SQL, the functions and the
answers stay DuckDB's.

<p align="center">
  <img src="docs/images/architecture.svg" alt="skein architecture: clients connect over Quack to any node; every node is the same DuckDB + skein process with a Quack server, a planner, a stage executor and an exchange; nodes shuffle rows and aggregate states with each other and read Iceberg, Parquet and CSV data straight from object storage" width="860">
</p>

## Why skein

- **The whole query runs on every node, not only the scan.** Large joins and aggregates are spread over the
  nodes by key, small tables are joined where the data is read, windows and set operations run on the nodes too,
  and a `COPY` is written by all nodes at once. Nodes exchange DuckDB's own aggregate states, so `median`,
  `stddev` and ordered aggregates distribute like `sum`. Need more throughput? Add a node.
- **Same SQL, same answers.** Every node runs the plan DuckDB's optimizer produced, in the same binary, so every
  function, type and setting behaves as it does on your laptop and no query needs rewriting. Distributed results
  are checked against single-node DuckDB over TPC-H, TPC-DS and an Iceberg lake written by Spark.
- **Nothing new to operate.** A node is a DuckDB process. There is no coordinator and no metadata service: any
  node can take a query, nodes keep no state between queries, and clients connect with DuckDB's own
  [Quack](https://duckdb.org/docs/current/quack/overview) protocol. Data is read straight from object storage
  (Iceberg tables, Parquet and CSV files) through DuckDB's own readers.
- **It tells you what it did.** `EXPLAIN` shows the stages and where they run. `skein_query_history()` and
  `skein_last_report()` show what each node read and returned, and when part of a query stays on one node,
  `skein_last_cuts()` says why.

<p align="center">
  <img src="docs/images/query-stages.svg" alt="TPC-H Q3 on three nodes: stage 0 scans lineitem files on every node, joins orders and customer and computes partial sums, shuffled by the group keys to stage 1, which combines them and keeps a top 10 per node; node 1 merges the 30 rows into the answer" width="860">
</p>

## Quick start

You need Docker and the repository. This starts three nodes, each with 2 cores and 2 GB, an etcd they find each
other through, and S3-compatible object storage (SeaweedFS) with TPC-H at scale factor 1 as Parquet files:

```bash
git clone https://github.com/fastio/duckdb-skein.git && cd duckdb-skein
docker compose up -d                       # storage, the TPC-H data, etcd, three nodes
docker compose run --rm client             # a DuckDB shell connected to the first node over Quack
```

The nodes run `ghcr.io/fastio/skein:main`, built from the main branch for linux/amd64 and linux/arm64. To run a
release instead, or an image built from your checkout, see the top of [compose.yaml](compose.yaml).

In that shell, send a statement to the cluster with `skein.query(...)`. The first node receives it and runs it on
all the nodes; the TPC-H tables are views on the nodes:

```sql
FROM skein.query('
  SELECT l_returnflag, l_linestatus, sum(l_quantity) AS qty, avg(l_extendedprice) AS price, count(*) AS n
  FROM lineitem
  WHERE l_shipdate <= DATE ''1998-09-02''
  GROUP BY ALL ORDER BY ALL');

-- where the last statement ran, on how many nodes, and what they read
FROM skein.query('
  SELECT modes, nodes, splits, read_rows, elapsed_us
  FROM skein_query_history() ORDER BY id DESC LIMIT 1');
```

Try other TPC-H queries (the figure above is Q3 run this way), and put `EXPLAIN` in front of one to see the
stages the nodes run.
`docker compose down -v` stops everything and removes the data.

The number of nodes is a parameter, and can change while the cluster runs. No node is told which others there are:
each registers itself in the etcd and reads the others from it, so a statement that starts after the change runs on
the nodes there are then.

```bash
SKEIN_NODE_COUNT=5 docker compose up -d    # five nodes from the start
docker compose up -d --scale node=5        # or two more for a running cluster of three
```

```sql
FROM skein.query('SELECT address, node_id FROM skein_cluster_members()');   -- the nodes there are now
```

## Deploying with Quack

Every node is a long-running DuckDB process of the skein build, which has Quack built in. Clients connect to
any node over Quack; the node that receives a statement plans it and runs it on the cluster. Nodes talk to each
other on `skein_port`. A node runs this at startup ([docker/node.sh](docker/node.sh) does it for the containers
above):

```sql
SET GLOBAL skein_cluster_secret = '<secret shared by all nodes>';   -- before skein_port
SET GLOBAL skein_listen_address = '10.0.0.11';                     -- this node, as the others reach it
SET GLOBAL skein_port = 47800;
SET GLOBAL skein_cluster_nodes = '10.0.0.11:47800,10.0.0.12:47800,10.0.0.13:47800';
CREATE SECRET lake (TYPE s3, ...);                                 -- access to the data
CALL quack_serve('quack:0.0.0.0:9494', token = '<client token>', allow_other_hostname = true);
```

Instead of listing the nodes in `skein_cluster_nodes` on each of them, the nodes can register themselves in an etcd
and read each other from it: `SET GLOBAL skein_etcd_endpoints = 'etcd-1:2379,...'`, see
[docs/configuration.md](docs/configuration.md#nodes-from-etcd).

A client attaches a node and sends it statements:

```sql
CREATE SECRET (TYPE quack, TOKEN '<client token>', SSL_FINGERPRINT '<the node certificate fingerprint>');
ATTACH 'quack:10.0.0.11' AS skein (TYPE quack);
FROM skein.query('SELECT ... FROM lake.sales.orders JOIN ...');
```

Send statements through `skein.query(...)`: reading `skein.lineitem` directly would bring the rows of the table
to the client. Clients have been tested with the DuckDB of the same build only.

**Security.** Quack serves HTTPS with a self-signed certificate that clients pin by its fingerprint, and checks the
client's token (the quick start turns HTTPS off). Nodes authenticate each other with `skein_cluster_secret`. Unless
TLS between them is turned on (`skein_tls_cert_file`, `skein_tls_key_file`, `skein_tls_ca_file`: certificates of
one CA on both ends of every connection, see [docs/configuration.md](docs/configuration.md#tls-between-nodes)),
rows and credentials cross the network in clear text: turn it on, or run the nodes in a private network.

## What gets distributed

Tables of an attached Iceberg catalog, `iceberg_scan`, multi-file `read_parquet` and `read_csv`, and
`COPY ... TO` a directory are distributed as written, along with the joins, aggregates, windows, set operations,
`ORDER BY` and `LIMIT` above them. What the nodes cannot run, such as a table in the receiving node's own
database file, stays on that node, and `skein_last_cuts()` says why. [docs/configuration.md](docs/configuration.md)
lists the settings, the introspection functions and the limits.

## Status

- Not ready for production; under active development.
- Built against DuckDB v2.0.1, pinned by the `duckdb/` submodule. Every node of a cluster must run the same build.
- TLS between nodes is off unless it is configured (see Security above).

## Building from source

```bash
git submodule update --init
make -f Makefile.static release            # .storage/skein/build/release/duckdb, skein linked in
test/cluster/cluster.sh start 47801 47802  # two local nodes
```

See [docs/development.md](docs/development.md) for the source layout, the tests, the benchmarks and the
conventions.

## License

skein is released under the [MIT License](LICENSE), the same license as DuckDB. Third-party components and their
licenses are listed in [NOTICE](NOTICE).

skein is an independent project, not affiliated with or endorsed by DuckDB Labs or the DuckDB Foundation.
