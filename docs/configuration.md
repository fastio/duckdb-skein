# Configuring skein

English | [简体中文](configuration.zh-CN.md)

The settings of skein and the functions that report what a cluster and a query did. Settings are ordinary
DuckDB settings: `SET skein_cluster_nodes = '...'`.

## Settings

| Setting                      | Default     | Meaning                                                                   |
| ---------------------------- | ----------- | ------------------------------------------------------------------------- |
| `skein_cluster_nodes`        | `''`        | Worker nodes of distributed scans, as a comma-separated list of `host:port` |
| `skein_port`                 | unset       | Port this node serves sub-queries on; setting it starts the listener      |
| `skein_listen_address`       | `127.0.0.1` | Address the listener binds to                                             |
| `skein_node_id`              | `node-<port>` | Name of this node in the cluster                                        |
| `skein_local_workers`        | `0`         | Additional in-process workers; `0` with no nodes keeps scans local        |
| `skein_split_readahead`      | `2`         | Splits a worker scan keeps buffered ahead of its threads; it grows by itself when the round trip to the initiator is slow |
| `skein_wire_compression`     | `auto`      | Compression of the data frames a node sends: `auto` (lz4 when that gets the rows across faster), `lz4`, `none`. Set on the worker node |
| `skein_wire_max_frame_bytes` | `262144`    | Size up to which a node collects rows into one data frame (at most 1 MB); `0` sends every chunk by itself. Set on the worker node |
| `skein_split_affinity`       | `true`      | Hand a file to the node its path hashes to, so that the nodes' file caches are hit from every initiator; `false` hands splits to whoever asks first |
| `skein_steal_wait_ms`        | `0`         | How long the splits of a node that has not asked for work yet are kept for it before other nodes take them |
| `skein_gather_buffer_chunks` | `16`        | Chunks per worker the initiator buffers before it holds workers back      |
| `skein_allow_approx`         | `false`     | Pre-aggregate approximate aggregates whose merged result can differ from a single-node run (`approx_quantile`) |
| `skein_runtime_filters`      | `true`      | Use what a join knows about its keys once its build side is complete (their range, or the keys of a small build side) to prune the files of a distributed scan on its probe side and to filter rows on the workers |
| `skein_order_dependent`      | `allow`     | A statement whose result depends on the order rows are processed in (`first()` without `ORDER BY`, `LIMIT` without `ORDER BY`, ...): `allow` distributes it and returns any result SQL allows, `local` runs it on this node |
| `skein_fallback`             | `scan`      | A statement of which workers can run no aggregate, `DISTINCT`, top-n or `LIMIT`: `scan` lets them scan and filter and return the rows, `local` runs the statement on this node |
| `skein_pool_idle_seconds`    | `60`        | How long a connection to a node is kept for the next sub-query after one has ended on it; `0` opens a connection per sub-query |

## Introspection

`skein_cluster_status()` reports reachability and counters per node (sub-queries, split requests
and how long they waited, credentials renewed through the initiator, time scan threads had no split, data frames with their bytes and where the sending
time went, connections accepted), `skein_last_scans()` reports what each worker did in the session's last distributed query,
`skein_last_cuts()` reports where the planner cut the last statement, why it kept an operator on the initiator
and which order-dependent constructs it found, and `skein_session_settings()` lists the settings of this session
that workers take over.

`skein_last_report()` is the execution report of the last statement, a row per distributed scan: what the workers
ran (`mode`: `aggregate`, `distinct`, `topn`, `limit` or `scan`) and their sub-plan, why an operator stayed on
the initiator, the nodes that took part and those that were left out, the splits handed out with the rows and
bytes their files hold, the rows and bytes the workers returned (`returned_ratio` near 1 on a `scan` means the
filters remove little and the initiator does most of the work; see `skein_fallback`), and the time spent planning,
starting the sub-queries, until the first rows and in all. A statement that a setting kept on this node is one row
with `mode = 'local'` and the reason.
