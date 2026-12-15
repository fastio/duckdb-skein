# Developing skein

## Layout

| Path | Content |
| --- | --- |
| `duckdb/` | DuckDB submodule, pinned to the v2.0.1 release (`8d78114e`). The out-of-tree extensions skein builds on (httpfs, avro, iceberg, quack) come from its `.github/config/extensions`, at the revisions DuckDB tests them with. Every node of a cluster runs the same build. |
| `src/include/skein/contracts/`, `src/contracts/` | Shared contracts: the types and interfaces the modules exchange, and their serialization. No logic. |
| `src/rpc/` | Node-to-node calls over brpc: the service (`skein_rpc.proto`), the server of a node, the channels to other nodes, credentials, the protocol version, the table of nodes that failed lately, `skein_cluster_status()` |
| `src/membership/` | Node list and the candidate set of a query |
| `src/iceberg/` | `iceberg_cluster(...)` and the Iceberg backend (`backend.hpp`), the one interface skein reaches the iceberg extension through; `internal/` implements it over that extension's planner, task codec and task executor, and is the only code that includes its headers; `functions/` implements it over the table functions that extension registers (`iceberg_scan_plan`, `iceberg_scan_tasks`) and is used when the environment variable `SKEIN_ICEBERG_BACKEND` is `functions` (every node of a cluster then needs it; `SKEIN_ICEBERG_BACKEND=functions test/regress.sh` runs the regression that way) |
| `src/split/` | split-source (enumerates the splits of a scan on the initiator) and split-scan (reads splits on a worker) |
| `src/cascades/`, `src/include/skein/cascades/` | The Cascades optimizer: memo, rules, statistics, cost and the search. A library without DuckDB |
| `src/planner/` | Optimizer hook (`planner.cpp`). Turns DuckDB's plan into the steps the optimizer searches (`ingest.cpp`, `leaf_stats.cpp`), runs the search (`search.cpp`), puts the operators together as the chosen plan has them, in stages with their exchanges (`lower.cpp`), and prints the plan (`explain.cpp`); the two phases of an aggregate (`agg.cpp`), runtime filters between stages (`stage_filters.cpp`), serialized worker sub-plans (`plan_codec.cpp`); what a sub-plan may contain and the session it runs in (`normalize.cpp`, `session.cpp`) |
| `src/exec/` | Coordinator, scheduler, gather, in-process and remote workers, the stream of batches between nodes (send buffers, receive queues) and the exchanges between the stages of a sub-query |
| `src/skein_extension.cpp` | Extension entry point: functions, settings, optimizer hook |
| `test/sql/` | sqllogictests run by DuckDB's `unittest` |
| `test/local_cluster/` | Distribution checks with in-process workers, every result compared with `iceberg_scan`: tables, large files in pieces, pushdown, aggregates, joins the workers run, runtime filters of joins, joins and aggregations by the buckets of Iceberg tables; Parquet and CSV files read with `read_parquet` and `read_csv`, compared with the same statement read on this node; `COPY ... TO` a directory written by the workers, read back and compared with the rows the statement selects |
| `test/cluster/` | The same checks over the network, plus failure cases (unreachable nodes, cancellation, killed processes, nodes that close their database, connections that are gone, one connection in each direction between two processes) |
| `test/plan_coverage/` | What the planner makes of each TPC-H / TPC-DS query, compared with a stored baseline and with the single-node result, with the default costs and with an exchange that costs nothing to start (`--distributed`) |
| `test/cascades/` | The Cascades optimizer: `FORMAT.md` describes its case files and expected outputs (what `skein_cascades_ingest` writes and `skein_cascades_replay` searches); `replay/` builds the library alone and runs its selftest. With DuckDB's plans: `tools/gen_tpc_parquet.py <data>` writes the TPC-H and TPC-DS tables as Parquet files (it needs the `duckdb` Python package), `tools/tpc_plan.py` plans every query of a benchmark and checks that each has a plan and that what `skein_cascades_ingest` writes replays to the same search. `tools/tpc_run.py` runs every query of a benchmark over those Parquet files and compares rows and order with the same query over tables (`--workers`, `--nodes` for worker processes, `--scale` to plan as if the tables were larger, `--times` for the time of each query: `m5_times_*.tsv`) |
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
distributor with scripted workers) and `skein_exchange_selftest()` (the exchanges between stages: buckets,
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
test/plan_coverage/run.sh tpch --check     # decisions and results against baseline/tpch.tsv
test/plan_coverage/run.sh tpcds --check
test/plan_coverage/run.sh tpch --check --distributed    # the same with an exchange that costs nothing to start
test/plan_coverage/run.sh tpcds --check --distributed   # (baseline/<benchmark>_distributed.tsv)
test/plan_coverage/run.sh --selftest-order          # the order check finds rows put out of order on purpose
```

The tables of the plan coverage are small, so with the default costs the optimizer keeps some of the queries on
this node for their size. `--distributed` sets `exchange_fixed_overhead` of `skein_cascades_cost_config` to 0: an exchange costs
nothing to start, and those queries run in stages too. A line of the baseline is what the planner decided for a
query (the stages, the exchanges by kind, the other notes of `skein_last_cuts()`) and why the statement or a scan
stayed on this node. A baseline changes when the planner decides differently: read the difference, and store it
with `--save` when it is what the change intends. A result that
differs from the single-node one (a number other than 0 in the third or fourth column) is never a matter of the
baseline. The plan depends on the number of nodes: a run with `SKEIN_LOCAL_WORKERS` or `SKEIN_NODES` set has no
baseline and compares results and their order only.

A query that ends in `ORDER BY` (with or without `LIMIT`) also has the order of its rows compared, by
`test/plan_coverage/order_check.sql`. Its sort keys come from the parsed query (`json_serialize_sql`); a key is
checked when it names a column of the result, by position, as an item of the select list or by an unqualified
name, and the keys checked are those before the first that does not. The rows of each result fall into groups of
equal values of those keys, in the order they come; the two results are in the same order when their groups come
in the same order with the same multiset of rows in each, so ties may come in any order. Rows out of place print
as `order: query <n>: ...` after the query's line, which does not change, and fail the run. 18 of the 22 TPC-H
queries and 90 of the 99 TPC-DS queries end in `ORDER BY`; in TPC-DS 6 of them have
only some of their keys checked and 3 none (a key that is an expression the result does not return).
`--selftest-order` runs the check on results reordered on purpose, without a cluster: it must find a shuffled
result, a wrong direction, NULLs on the wrong end and a reordered top-n, and must accept ties that swap places.

The seventh column is the number of gathers of the query, the distributed scans whose rows came back to the
initiator (`skein_last_scans()`). The summary counts the queries per number of gathers.

What the workers did is a second baseline, `baseline/<baseline>_metrics.tsv`, a line per query of sums
over `skein_last_scans()` of the distributed run: `returned_rows` and `returned_bytes` (what came back to the
initiator), `read_rows` and `read_bytes` (the files the scans read), `max_node_read_bytes` (the most one node
read), `scan_rows_out` (the rows the scans kept after their filters), `exchange_rows_out` and
`exchange_bytes_out` (what the stages sent on). `--check` fails when `read_rows`, `read_bytes`, `scan_rows_out`
or `exchange_rows_out` differs, except in the queries of `baseline/<baseline>_variable.txt`; the other
four columns change with which worker took which split and where its chunks end, and their differences are only
printed. The listed queries differ in those columns between runs of one build, for two reasons:

- A scan counts what a task read when the task reaches its end. A hash join whose build side is empty on a
  worker ends its probe early, and when that happens before or after a task of the probe side's scan finishes
  depends on timing: `read_rows`, `read_bytes` and `scan_rows_out` of the query vary.
- A stage that pre-aggregates before an exchange sends one row per group it saw, and how many groups a worker
  sees depends on which splits it took: `exchange_rows_out` varies.

To renew a list, run the configuration at least five times on one build without changing the code (more runs find
the rare ones) and list every query a `--check` reports a difference in one of the four columns for.

Before a commit, run all of the above through one script, which builds first and passes each suite the arguments
it needs:

```bash
test/regress.sh                            # release build, the suites of the default run
test/regress.sh --both                     # also the build with assertions; for changes that rewrite plans
test/regress.sh local:cases cluster:catalog   # only some suites, while iterating
```

The suites are `unit` (the sqllogictests), `local` and `cluster`
(`test/local_cluster/run.sh all`, `test/cluster/run.sh all`; `local:<group>` and `cluster:<group>` run one group),
`tpch` and `tpcds` (the plan coverage with `--check`), and `tpch-distributed` and `tpcds-distributed` (the same
with `--distributed`). Not part of the default run: `tpch-workers` and `tpcds-workers` (the distributed plan
coverage with 1 and with 8 in-process workers, results and order only) and `loadable`. The header of the script
lists the options.

The script builds and runs everything in a docker compose project of its own (`docker/regress.yml`, project
`skein-regress`): a Linux runner built with clang, next to the MinIO (holding nothing but what the tests write) and
the catalog the cluster suite needs. It removes the project before it starts and again when it ends, also when it
fails or is interrupted; the builds stay in the volume `skein-regress-build`, so later runs build incrementally
(`--purge` removes it). It prints each suite as it ends and every failed check at once; the logs are in
`test/regress` of the storage. `JOBS` (default 10) and `LINK_JOBS` (default 1, an ASan link takes about 4 GB) set
the build's concurrency. The ASan runtime runs with the defaults of macOS. `test/local_cluster/run.sh all` runs its
groups side by side (`SKEIN_LOCAL_JOBS`, half the cores by default).

`test/regress.sh --tsan` builds under ThreadSanitizer instead (`make -f Makefile.static tsan`, into `build/tsan` of
the storage) and `--assert --leaks` turns on the leak check of the relassert build's ASan. A process of those runs
writes what the sanitizer reports to a file of its own under `test/regress/<build>/sanitizer/<suite>` of the storage
and exits as it would have without it, so the checks of a suite still say what a statement returned; a suite with a
report fails and prints each distinct `SUMMARY` line. The libraries of vcpkg are not instrumented: what is theirs
and not skein's to fix is named in `test/tsan.supp` and `test/lsan.supp`, each entry with its reason.

The ThreadSanitizer build is not part of any scheduled run yet, because its reports cannot be trusted as they
are. brpc runs its calls on bthreads, which move between its worker threads on stacks of their own, and brpc 1.18
does not tell ThreadSanitizer when it switches (it has no `__tsan_switch_to_fiber` calls): the sanitizer takes a
bthread's work for that of whichever thread runs it. The first run of `--tsan unit` (2026-12-15) wrote 1833
reports before `exchange_elimination.test` stopped making progress and the run was stopped after 600 s: 1310 data
races, every one but 7 with a `brpc_wkr` thread in it, and 516 lock order inversions. Before the build can gate
anything, brpc has to be built with the sanitizer and taught to announce its switches (a patch of the overlay port
in `vcpkg_ports`), or the reports have to be cut down to those between threads that are not brpc's.

`.github/workflows/regress.yml` runs the same script on GitHub's runners. A push to main and a pull request run
`unit` and `local` on the release build. Every night (and when the workflow is started by hand) every suite runs on
the release and on the relassert build, and `unit local cluster` again with the leak check;
a night that fails opens an issue or comments on the open one, and the logs of a failed run are its artifact. The
runs keep the compiler cache (`SKEIN_REGRESS_CCACHE=1`), vcpkg's packages and the lake fixture between them; the
fixture is generated there when `test/harness/lake` changes, with the DuckDB of the harness environment for the
TPC data since no build exists yet.

A statement that hangs does not hold the regression for the hour `skein_query_timeout_ms` is by default. The
sessions of the shell suites run with `skein_query_timeout_ms` at five minutes (`SKEIN_TEST_QUERY_TIMEOUT_MS`,
`test/storage.sh`), so a stuck statement fails with what its scans waited for. A suite that writes nothing for ten
minutes (`SKEIN_REGRESS_STALL`, in seconds; `0`: no limit) is stopped and fails, and the regression ends there:
that is what ends a sqllogictest that hangs, since those reset the setting.

`test/cluster/run.sh extend` starts four nodes instead of two: it runs what runs above a shuffled
aggregate (an outer aggregate, a top-n, a `HAVING`) on two and on four of them, kills one and cancels a statement
while such a stage runs.

`test/cluster/run.sh stages` runs a shuffled join with an aggregate above it on four nodes, and what can go wrong
while its stages run: a node that dies, a cancelled statement, an error in a stage, a `LIMIT` that is met early,
an initiator that dies. After each, no sub-query and no exchange may be left on a node.

`test/cluster/run.sh all` includes two groups that need services from `docker/compose.yml` and says so when it
skips them: `secrets` needs MinIO (`docker compose -f docker/compose.yml up -d minio`), and `catalog` needs the
Iceberg REST catalog as well (`docker compose -f docker/compose.yml up -d catalog && docker/catalog.sh`).

The sqllogictests of the stages (`test/sql/shuffle_*.test`, `test/sql/stage_graph_*.test` and the others that
exchange rows) run with in-process workers over Parquet files they write themselves, so they need no lake fixture.
Their tables are small, so they set `exchange_fixed_overhead` to 0 in `skein_cascades_cost_config` where a
statement has to run in stages. `test/sql/cascades_lower.test` runs the chosen plans, a case per physical shape:
the shape in `skein_last_cuts()` and the rows against tables of the database.

The sqllogictests are all the community extension CI runs, so what must not break there is tested without the lake
fixture as well: `test/sql/distribute_files.test` has what the workers run of a statement over Parquet files, what
they return and what stays on this node, with in-process workers. `test/sql/loopback_node.test` makes the session a
node (`skein_port`) and
its own worker (`skein_cluster_nodes`), so that sub-queries, batches of rows and an exchange go over brpc:
compression and batch sizes, a node that cannot be reached, `skein_max_nodes`. Add a statement to one of the two when a
new shape or a new setting of the initiator can be shown that way; the fixture tables stay in
`test/local_cluster/`.

`test/sql/skein.test` lists every setting with its default. A setting that is added or changed fails there until
the list, and `docs/configuration.md`, say the same.

The two halves of an aggregate that runs in two phases come from `SplitAggregate` (`src/planner/agg.cpp`): change
how states are exported or merged there, not at its caller.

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
semicolon (more statements are appended to it); `BENCH_TAG` names the result file:

```bash
test/bench/bench.py agg                                                               # results/agg.tsv
```

The defaults of the optimizer's cost coefficients are timed with `test/bench/cost_calibration.py`, which needs
no docker cluster: it starts worker node processes of a loadable build on this machine and reads the Parquet files
of `test/bench/gen_tpc_large.py` (TPC-H or TPC-DS at a scale factor that does not fit memory). A calibration plans
every query under each variant, times each distinct plan once, sums up, and checks the rows of the chosen defaults
against one node; [Cost calibration](configuration.md#cost-calibration) has what the last one found:

```bash
python=test/harness/.venv/bin/python; duckdb=build/release/duckdb; ext=build/release/extension/skein/skein.duckdb_extension
$python test/bench/gen_tpc_large.py .storage/skein/bench/sf10 tpch 10
$python test/bench/cost_calibration.py $duckdb $ext .storage/skein/bench/sf10 tpch --ndv --plans --out plans.tsv \
  --config 'default={}' --config 'seq_8={"sequential_weight": 8}'
$python test/bench/cost_calibration.py $duckdb $ext .storage/skein/bench/sf10 tpch --ndv --distinct plans.tsv \
  --single --out times.tsv --config 'default={}' --config 'seq_8={"sequential_weight": 8}'
$python test/bench/cost_calibration_summary.py plans.tsv times.tsv
$python test/bench/cost_calibration.py $duckdb $ext .storage/skein/bench/sf10 tpch --ndv --check --out check.tsv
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
