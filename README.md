# skein

English | [简体中文](README.zh-CN.md)

**Scale DuckDB out: one query, many machines.**

DuckDB is the fastest way to get an answer out of a data lake, as long as one machine is enough. It has no way
to use a second one. When a table outgrows the cores you have, queries slow down, and the only way out has been
to leave: move to Trino, Spark or StarRocks, rewrite the SQL for another dialect, run another cluster and
reconcile results that differ in small ways.

skein makes DuckDB itself a distributed engine. It takes the plan DuckDB's optimizer produced, cuts it into
stages and runs them across a cluster of DuckDB processes: every node scans, filters, joins and aggregates its
share of the data, nodes exchange partial results with each other, and the answer comes back to the node that
received the query. It ships as an extension. There is no new engine, SQL dialect, coordinator or JVM: the SQL,
the functions and the answers stay DuckDB's.

<p align="center">
  <img src="docs/images/architecture.svg" alt="skein architecture: a client sends SQL to any node, which becomes the initiator; workers pull splits, read Iceberg data files directly from object storage and return partial states that the initiator merges" width="860">
</p>

## Why skein

- **Distributed execution, not just distributed reads.** The plan runs on every node, not only the scan.
  Aggregates are computed in two phases or shuffled by group key between nodes, joins with small tables run
  where the data is read, joins of large tables are shuffled by join key between nodes, join keys prune files on
  every node, and a `COPY` is written by all nodes at once.
  Workers exchange DuckDB's own aggregate states, so `median`, `stddev` and ordered aggregates distribute like
  `sum`. Need more throughput? Add a node.
- **Still DuckDB, with the same answers.** Workers run the plan DuckDB's optimizer produced, in the same binary,
  so every function, type and setting behaves as it does on your laptop and no query needs rewriting. Every
  distributed result is checked against single-node DuckDB over TPC-H, TPC-DS and an Iceberg lake written by
  Spark.
- **Nothing new to operate.** A node is a DuckDB process with `skein_port` set. There is no coordinator and no
  metadata service: any node can take a query, and workers keep no state between queries. Data is read straight
  from object storage (Iceberg tables, Parquet and CSV files) through DuckDB's own readers.

## Quick start

skein is built against the DuckDB pinned by the `duckdb/` submodule: commit `cb567368` on the `v2.0-cyanoptera`
release branch (v2.0.0-1041), not a tagged release. A loadable skein only loads into a DuckDB of that exact build.

Build DuckDB with skein statically linked in (every node of a cluster must run the same build):

```bash
git submodule update --init                # once
make -f Makefile.static release            # builds .storage/skein/build/release/duckdb
```

Start two local workers and run a query on them:

```bash
test/cluster/cluster.sh start 47801 47802

".storage/skein/build/release/duckdb" -c "
  SET skein_cluster_nodes = '127.0.0.1:47801,127.0.0.1:47802';
  SELECT count(*) FROM read_parquet('s3://bucket/events/*/*.parquet');
  SELECT * FROM skein_last_scans();   -- splits and rows each worker handled
"

test/cluster/cluster.sh stop
```

No statement needs rewriting: tables of an attached Iceberg catalog, multi-file `read_parquet` / `read_csv` and
`COPY ... TO` a directory are distributed as written. A scan the workers cannot run stays on this node, and
`skein_last_cuts()` says why. See [docs/configuration.md](docs/configuration.md) for details.

## Configuration

Every node of a cluster listens, the one a statement is run on too: each sets `skein_listen_address` to an
address of its own that every other node can connect to (`127.0.0.1` by default, which only works when all nodes
run on one machine; `0.0.0.0` is refused) and then `skein_port` (`0` picks a free port). A statement that uses
`skein_cluster_nodes` fails on a node without a listener. The session that runs the query sets
`skein_cluster_nodes`. For a join of two large tables (`skein_shuffle_join`, on by default) and with
`skein_shuffle_aggregate = 'on'` the nodes also connect to each other, at the addresses of `skein_cluster_nodes`,
so every node must reach every other one at those addresses. Nodes talk brpc on `skein_port`, one connection in
each direction between two processes. A node that listens on any address but a loopback one needs
`skein_cluster_secret`, the same on every node and client; there is no TLS, so the credential made from it and
everything else between the nodes cross the network in clear text. A node runs sub-queries only for nodes of its
own build and protocol version (now 8), and leaves the others out; builds before protocol version 5 spoke their
own protocol over TCP and cannot be reached at all (see
[Upgrading a cluster](docs/configuration.md#upgrading-a-cluster)).
[docs/configuration.md](docs/configuration.md) lists all settings and the introspection functions
(`skein_cluster_status()`, `skein_last_report()`, ...).

## Development

See [docs/development.md](docs/development.md) for the source layout, the tests and the conventions.

## License

skein is released under the [MIT License](LICENSE), the same license as DuckDB. Third-party components and their
licenses are listed in [NOTICE](NOTICE).

skein is an independent project, not affiliated with or endorsed by DuckDB Labs or the DuckDB Foundation.
