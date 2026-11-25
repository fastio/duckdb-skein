# Developing skein

## Layout

| Path | Content |
| --- | --- |
| `duckdb/` | DuckDB submodule, pinned to `cb567368` on the `v2.0-cyanoptera` release branch (v2.0.0-1041). The out-of-tree extensions skein builds on (httpfs, avro, iceberg) come from this branch's `.github/config/extensions`, at the revisions DuckDB tests them with. Every node of a cluster runs the same build. |
| `src/include/skein/contracts/`, `src/contracts/` | Shared contracts: the types and interfaces the modules exchange, and their serialization. No logic. |
| `src/rpc/` | Node-to-node calls over brpc: the service (`skein_rpc.proto`), the server of a node, the channels to other nodes, credentials, the protocol version, the table of nodes that failed lately, `skein_cluster_status()` |
| `src/membership/` | Node list and the candidate set of a query |
| `src/iceberg/` | `iceberg_cluster(...)` and the Iceberg backend (`backend.hpp`), the one interface skein reaches the iceberg extension through; `internal/` implements it over that extension's planner, task codec and task executor, and is the only code that includes its headers; `functions/` implements it over the table functions that extension registers (`iceberg_scan_plan`, `iceberg_scan_tasks`) and is used when the environment variable `SKEIN_ICEBERG_BACKEND` is `functions` (every node of a cluster then needs it; `SKEIN_ICEBERG_BACKEND=functions test/regress.sh` runs the regression that way) |
| `src/split/` | split-source (enumerates the splits of a scan on the initiator) and split-scan (reads splits on a worker) |
| `src/planner/` | Optimizer hook: finds the cut, rewrites aggregates into two phases, cuts joins and aggregates the workers shuffle into stages (`stages.cpp`), serializes worker sub-plans; what a sub-plan may contain and the session it runs in (`normalize.cpp`, `session.cpp`) |
| `src/exec/` | Coordinator, scheduler, gather, in-process and remote workers, the stream of batches between nodes (send buffers, receive queues) and the exchanges between the stages of a sub-query (shuffled joins and aggregates) |
| `src/skein_extension.cpp` | Extension entry point: functions, settings, optimizer hook |
| `test/sql/` | sqllogictests run by DuckDB's `unittest` |
| `test/local_cluster/` | Distribution checks with in-process workers, every result compared with `iceberg_scan`: tables, large files in pieces, pushdown, aggregates and the other cuts, joins the workers run, runtime filters of joins; Parquet and CSV files read with `read_parquet` and `read_csv`, compared with the same statement read on this node; `COPY ... TO` a directory written by the workers, read back and compared with the rows the statement selects |
| `test/cluster/` | The same checks over the network, plus failure cases (unreachable nodes, cancellation, killed processes, nodes that close their database, connections that are gone, one connection in each direction between two processes) |
| `test/plan_coverage/` | Where the planner cuts each TPC-H / TPC-DS query, compared with a stored baseline, as the tables are and with every join shuffled that can be (`--shuffle`) |
| `test/harness/` | Lake fixture generation and single-node vs. cluster comparison |

## Build

```bash
git submodule update --init                # once
make -f Makefile.static release            # .storage/skein/build/release/duckdb, skein linked in statically
".storage/skein/build/release/duckdb" -c "SELECT skein_version(), skein_contracts_selftest()"
```

Builds, vcpkg and the data the tests generate (lake fixtures, node logs, temp dirs, MinIO) live under
`.storage/skein` in the repository; the layout is in [test/storage.sh](../test/storage.sh). To keep the build on
another disk, make `build` and `vcpkg` there symbolic links (`ln -s /Volumes/Disk/skein/build .storage/skein/build`);
the data of the tests stays in the repository, docker mounts it. The `reldebug` / `debug` targets build into
`build/reldebug` / `build/debug` there.

There are two builds:

| | `Makefile.static` | `Makefile` |
|---|---|---|
| Layout | DuckDB with skein, iceberg, httpfs, avro linked in (`extension_config_static.cmake`) | DuckDB's extension template (`extension-ci-tools`, `extension_config.cmake`): `skein.duckdb_extension` |
| Iceberg backend | the iceberg extension's internal C++ API (`-DSKEIN_ICEBERG_INTERNAL=1`); `SKEIN_ICEBERG_BACKEND=functions` switches | the table functions of whichever iceberg extension is installed |
| Used by | `test/regress.sh`, `docker/build.sh` | the community extension CI (`.github/workflows`), `test/regress.sh loadable` |

The loadable extension is not built for Windows and WebAssembly: brpc, which carries the calls between nodes, does not build there.
lz4, which compresses batches of rows, comes from vcpkg in both builds (`vcpkg.json`); DuckDB's bundled copy is only
compiled into the parquet extension. So does brpc 1.18.0, which carries the calls between nodes, from the overlay
port in `vcpkg_ports/brpc`: built without glog and thrift (it brings protobuf, gflags, leveldb and openssl along)
and without brpc's hooks of `pthread_mutex_lock`, which would otherwise take over every mutex of the process. Both
builds link it statically; the loadable extension exports none of its symbols and grows by about 23 MB. A node's
brpc server listens on `skein_port`.

`test/host/run.sh [build dir]` (part of `test/regress.sh loadable`) loads the loadable extension into a host
process of DuckDB's C API that is not DuckDB's shell (`test/host/host.c`): the host installs its own SIGINT and
SIGTERM handlers, runs a query on a node of another process and has to exit on its own with its handlers in
place. After `make release` it runs on macOS as it is.

## Tests

```bash
test/regress.sh unit                       # sqllogictests under test/
```

`test/sql/skein.test` also runs the self-tests of the parts that need no cluster: `skein_contracts_selftest()`
(the contracts round-trip), `skein_transport_selftest()` (the credentials of `skein_cluster_secret`, the table of
nodes that failed lately, Status calls on a brpc server of this process, one of them under another secret,
batches of rows over TransmitChunks with their compression, limits and ends, the calls of sub-queries and their
split requests, and a server that stops while it holds calls), `skein_scheduler_selftest()` (the split
distributor with scripted workers) and `skein_exchange_selftest()` (the exchange of shuffled aggregates: buckets,
where they go here and behind a server, their limits and ends, the input of the consuming stage, and sub-queries
of several stages on two workers: one that fails in a stage, one whose last stage ends early, one that is
cancelled).

The distribution tests read a lake fixture of Iceberg tables written by Spark (with position deletes, deletion
vectors, partition and schema evolution). Generate it once; it needs Docker:

```bash
cd test/harness
./setup.sh                 # .venv with Python 3.12 and the single-node reference (duckdb 2.0.0 + iceberg)
./lake/gen_lake.sh         # tables under test/lake/warehouse of the storage (Spark 4.0.1 + Iceberg 1.10.0)
./lake/gen_tpc.sh          # TPC-H / TPC-DS as Iceberg tables for plan coverage (SF=0.01 by default)
```

Then, from the project root:

```bash
test/local_cluster/run.sh all              # in-process workers
test/cluster/run.sh all                    # one initiator and two worker processes on this machine
test/plan_coverage/run.sh tpch --check     # cuts and results against baseline/tpch.tsv
test/plan_coverage/run.sh tpcds --check
test/plan_coverage/run.sh tpch --check --shuffle    # the same with every join shuffled that can be
test/plan_coverage/run.sh tpcds --check --shuffle   # (baseline/<benchmark>_shuffle.tsv)
```

The tables of the plan coverage are small, so as they are nearly every join has a side every worker reads in
full. `--shuffle` sets `skein_broadcast_max_bytes = 1`: no side is small enough, and every join that can be
shuffled is. `SKEIN_SHUFFLE_AGGREGATE=on` runs either configuration with `skein_shuffle_aggregate` on and compares
the results only (there is no baseline of those cuts). A baseline changes when the planner cuts a query
differently: read the difference, and store it with `--save` when it is what the change intends. A result that
differs from the single-node one (a number other than 0 in the third or fourth column) is never a matter of the
baseline.

Before a commit, run all of the above through one script, which builds first and passes each suite the arguments
it needs:

```bash
test/regress.sh                            # release build, every suite
test/regress.sh --both                     # also the build with assertions; for changes that rewrite plans
test/regress.sh local:cases cluster:catalog   # only some suites, while iterating
```

The script builds and runs everything in a docker compose project of its own (`docker/regress.yml`, project
`skein-regress`): a Linux runner built with clang, next to the MinIO (holding nothing but what the tests write) and
the catalog the cluster suite needs. It removes the project before it starts and again when it ends, also when it
fails or is interrupted; the builds stay in the volume `skein-regress-build`, so later runs build incrementally
(`--purge` removes it). It prints each suite as it ends and every failed check at once; the logs are in
`test/regress` of the storage. `JOBS` (default 10) and `LINK_JOBS` (default 1, an ASan link takes about 4 GB) set
the build's concurrency. The ASan runtime runs with the defaults of macOS. `test/local_cluster/run.sh all` runs its
groups side by side (`SKEIN_LOCAL_JOBS`, half the cores by default).

`test/cluster/run.sh extend` starts four nodes instead of two: it runs what joins the final stage of a shuffled
aggregate (an outer aggregate, a top-n, a `HAVING`) on two and on four of them, kills one and cancels a statement
while such a stage runs. Add a shape there when a new operator learns to join that stage.

`test/cluster/run.sh stages` runs a shuffled join with an aggregate above it on four nodes, and what can go wrong
while its stages run: a node that dies, a cancelled statement, an error in a stage, a `LIMIT` that is met early,
an initiator that dies. After each, no sub-query and no exchange may be left on a node.

`test/cluster/run.sh all` includes two groups that need services from `docker/compose.yml` and says so when it
skips them: `secrets` needs MinIO (`docker compose -f docker/compose.yml up -d minio`), and `catalog` needs the
Iceberg REST catalog as well (`docker compose -f docker/compose.yml up -d catalog && docker/catalog.sh`).

The aggregate cases of `test/local_cluster/agg_cases.txt` run with `skein_shuffle_aggregate` off and on. A case
whose cuts column says `aggregate~shuffle` expects `aggregate` with the setting off and `aggregate-shuffle` with it
on; mark a new case that way when its aggregate has group keys, one grouping set and no `GROUPING()`. `~extended`
at the end of the column expects one more cut, `shuffle-extended`, with the setting on and nothing with it off: add
it, once per gather, when a top-n, a constant `LIMIT`, a `DISTINCT` or an aggregate that can be split in two phases
sits on such an aggregate with only filters and projections in between. That includes the aggregates the optimizer
puts above a shuffled one itself, as it does for `count(DISTINCT x)`. Add it as well when only a filter sits on
such an aggregate, as that of `HAVING` does, whatever is above the filter: the filter then joins the final stage by
itself. The other cases expect the same cuts either way.

`test/sql/shuffle_extend.test` (top-n, `LIMIT`, `DISTINCT`), `test/sql/shuffle_extend_aggregate.test` (aggregates)
and `test/sql/shuffle_extend_filter.test` (filters with none of these on top)
run such statements with in-process workers over Parquet files they write themselves, so they need no lake fixture.
So do the tests of shuffled joins: `test/sql/shuffle_join.test` (the join types, keys and what keeps a join on the
initiator), `test/sql/shuffle_join_aggregate.test` (what runs above the join in its stage),
`test/sql/shuffle_join_nested.test` (joins of several large tables, aggregates below a join) and
`test/sql/shuffle_stages.test` (what `EXPLAIN` and `skein_last_scans()` say about the stages).
`test/sql/shuffle_join_settings.test` runs the statements and the table of settings of
[Shuffled joins](configuration.md#shuffled-joins) in `docs/configuration.md`: change the two together.

The sqllogictests are all the community extension CI runs, so what must not break there is tested without the lake
fixture as well: `test/sql/distribute_files.test` has one statement per cut (scan, aggregate, top-n, `DISTINCT`,
`LIMIT`, shared scans, a join the workers run, a runtime filter) and per setting that keeps a statement on this node,
over Parquet files and in-process workers. `test/sql/loopback_node.test` makes the session a node (`skein_port`) and
its own worker (`skein_cluster_nodes`), so that sub-queries, batches of rows and an exchange go over brpc:
compression and batch sizes, a node that cannot be reached, `skein_max_nodes`. Add a statement to one of the two when a
new cut or a new setting of the initiator can be shown that way; the shapes and the fixture tables stay in
`test/local_cluster/`.

`test/sql/skein.test` lists every setting with its default. A setting that is added or changed fails there until
the list, and `docs/configuration.md`, say the same.

Both ways of running an aggregate in two phases, above a scan and above a shuffled aggregate, take the two halves
from `Cutter::SplitAggregate` (`src/planner/agg.cpp`): change how states are exported or merged there, not at one
of its callers.

`test/local_cluster/run.sh` and `test/plan_coverage/run.sh` also run against real nodes with
`SKEIN_NODES=host:port,...`. `test/cluster/cluster.sh start|stop|nodes` starts and stops local worker processes
by hand.

The harness compares results in three modes (`test/harness/compare.py`): `multiset` (order-independent results,
floats with a relative tolerance of 1e-9), `ordered` (total `ORDER BY`), and `order_dependent keys=... exact=...`
(order-dependent constructs: only the key and exact columns are compared).

```bash
cd test/harness
.venv/bin/python compare.py                          # checks of the comparison rules
.venv/bin/python run.py cases/selftest.cases         # local vs local_threads1
```

## Benchmarks

`test/bench/bench.py` measures on the docker cluster of `docker/compose.yml` (the image of `docker/build.sh`, the
tables of `test/bench/gen_data.sh`); its docstring lists the modes. `bench.py agg` runs the grouped aggregates on
one node, four nodes and without skein, and adds the time of the initiator's gather, merge and finalize from
`EXPLAIN ANALYZE`. `SKEIN_INIT` is SQL every node and every initiator session runs first, and it must end with a
semicolon (more statements are appended to it); `BENCH_TAG` names the result file. To compare shuffled
aggregates with the default:

```bash
test/bench/bench.py agg                                                              # results/agg.tsv
BENCH_TAG=shuffle SKEIN_INIT="SET skein_shuffle_aggregate='on';" test/bench/bench.py agg   # results/agg_shuffle.tsv
```

`test/bench/join_bench.sh` needs no docker: it starts three node processes on this machine (3 threads and 3 GB
each, the initiator the same), generates TPC-H as Parquet files and runs the 22 queries with `skein_shuffle_join`
off and on, once with `skein_broadcast_max_bytes` as it is and once with it small, so that the joins of the
larger tables are shuffled. Per query it reports the time and the peak memory of the initiator's process, as a
table on stdout and in `results/join[_sf<SF>][_<BENCH_TAG>].tsv`. It stops the nodes and removes the data when it
ends. Its header lists the environment variables.

```bash
test/bench/join_bench.sh                       # scale factor 1, about 0.3 GB of data: results/join.tsv
SKEIN_BENCH_SF=10 test/bench/join_bench.sh     # on request: results/join_sf10.tsv
```

## Transport between nodes

`InitRpcRuntime` (`src/rpc/rpc_channels.cpp`) sets what skein changes of brpc for the whole process, and
`ChannelCache` keeps one channel, and so one connection, per node this process calls. Two limits follow the
defaults of StarRocks, whose nodes exchange batches of rows over brpc the same way:

- `max_body_size` is 2147483648 (brpc: 64 MiB). A node closes the connection a larger message arrives on, which
  fails every call on it, so a send buffer refuses a batch over the limit itself and says so.
- `socket_max_unwritten_bytes` is 1073741824 (brpc: 64 MiB). Past it, calls on the connection fail with
  `EOVERCROWDED`, which reaches the statement as `skein: the connection to node ... is overcrowded`.
- A channel that nobody holds and nobody asked for in 3600 seconds is dropped the next time any channel is asked
  for (StarRocks: `brpc_stub_expire_s`), so the nodes a process once called do not each leave a connection behind.

The rest differs from StarRocks on purpose:

- `max_retry` stays 0. brpc sends a call again by itself when it failed with one of `EFAILEDSOCKET`, `EEOF`,
  `EHOSTDOWN`, `ELOGOFF`, `ETIMEDOUT` (of the connection, not of the call), `ELIMIT`, `ENOENT`, `EPIPE`,
  `ECONNREFUSED`, `ECONNRESET`, `ENODATA`, `EOVERCROWDED` or `EH2RUNOUTSTREAMS`, and after several of these the
  node may already have read the call. `ExecSubquery` and `TransmitChunks` are not idempotent: sent twice, a
  sub-query runs twice or rows arrive twice. A lost node is the business of the table of failed nodes and of
  `skein_retry_lost_workers`.
- Connecting times out after 2 seconds, so that a node that cannot be reached is found, and its work handed on,
  quickly.
- TCP keepalive stays on: a call that waits without a timeout learns from it that the other node is gone.
- `TransmitChunks` and the other calls that wait for a node have no timeout. A receiver answers late on purpose
  while its reader is behind, and DuckDB has no timeout of a statement to borrow. Keepalive finds a node that is
  gone, the statement can be interrupted, and cancelling is a call of its own (`CancelSubquery`).
- A send buffer has at most 4 calls in flight. Its bytes are bounded by `skein_exchange_buffer_bytes` already;
  the number comes from the `wire` benchmark.
- `skein_wire_compression` defaults to `none`.
- Locks are `std::mutex`. brpc is built without its hooks of `pthread_mutex_lock`, and nothing decodes, does IO
  or waits while it holds one, so a brpc thread is never parked on a lock for long.

## Conventions

- Generated test data stays under 1 GB by default (lake fixture, harness data, benchmarks). Larger scales are
  opt-in through an environment variable, and transient data is deleted when a run ends.
- Build DataChunks with `SetChildCardinality`; the deprecated `DataChunk::SetCardinality` leaves the vectors at
  size 0 and they serialize as empty.
- Bump `SKEIN_PROTOCOL_VERSION` on any incompatible payload change.
- Modules talk to each other only through the shared contracts in `src/include/skein/contracts/`, so each can be
  tested with stubs of the others.
