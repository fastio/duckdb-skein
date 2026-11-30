//===----------------------------------------------------------------------===//
// stage-graph: the stages of a distributed scan and the exchanges between them, as the workers are told
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/optional_idx.hpp"
#include "skein/contracts/plan.hpp"
#include "skein/contracts/subquery.hpp"

namespace skein {

//! The tasks of a FIXED stage of about `rows` rows on `nodes` nodes: ceil(rows / rows_per_task), within 1..nodes;
//! `nodes` when the rows are not known or rows_per_task is 0
idx_t FixedTaskCount(duckdb::optional_idx rows, idx_t nodes, idx_t rows_per_task);
//! The threads of a stage of about `rows` rows: ceil(rows / rows_per_thread), within 1..threads; 0 (no limit) when
//! the rows are not known or rows_per_thread is 0
idx_t StageMaxThreads(duckdb::optional_idx rows, idx_t threads, idx_t rows_per_thread);

//! The graph of `scan` on `worker_count` workers: stage s runs plans[s], on SOURCE in a task per worker when it
//! scans, in one task (SINGLE) when it is single, and on FIXED otherwise, in FixedTaskCount of its estimated rows
//! tasks; the stages a FORWARD links run in as many tasks as the one of them with the most. A task of a stage runs
//! with StageMaxThreads of its share of the most rows an operator of the stage handles, or of what the stages it
//! reads return when that is more, on nodes of `threads` threads. Exchange e is
//! scan.exchanges[e], and the GATHER to the initiator keeps the gather's order and limit; the runtime filters and
//! the stages that wait for them are those of `scan`. graph_id, worker_id, task, nodes, filter_wait_ms and the node
//! of each SINGLE stage (PlaceSingleStages) are left for the caller.
StageGraph BuildStageGraph(const DistributedScan &scan, const vector<string> &plans, idx_t worker_count,
                           idx_t rows_per_task, idx_t threads, idx_t rows_per_thread);

//! The node of `nodes` the SINGLE stage `stage` of graph `graph_id` runs on: rendezvous hashing
idx_t SingleStageNode(const string &graph_id, idx_t stage, const vector<ExchangeProducer> &nodes);
//! Sets the node of every SINGLE stage of `graph`, whose graph_id and nodes are set: `node` when it is valid,
//! otherwise SingleStageNode
void PlaceSingleStages(StageGraph &graph, duckdb::optional_idx node = duckdb::optional_idx());

//! Whether the worker at entry `node` of the nodes of `graph` (whose task is graph.task) runs stage `stage`: every
//! SOURCE stage, a SINGLE stage on its node only, a FIXED stage when it has a task the stage has
bool RunsStage(const StageGraph &graph, idx_t stage, idx_t node);
//! The stages of `graph` the node of task `task` runs (RunsStage); with task -1, the node graph.worker_id names
idx_t StagesRunBy(const StageGraph &graph, int64_t task);

//! Throws InvalidInputException when a worker of this build cannot run its part of `graph`: what it does not
//! know how to run, or what does not hold together
void CheckStageGraph(const StageGraph &graph);

//! What stage `stage` of `graph` (built from `scan`) is, for EXPLAIN and skein_last_report(), from the top:
//! "FIXED x3" (where it runs and in how many tasks, which may be fewer than the nodes; "FIXED" when task_count is 0;
//! "SINGLE on <worker>", or
//! "SINGLE" when the graph has no nodes yet),
//! "reads exchange 0 (HASH of k) from stage 0", "starts after the runtime filters of stage 1" when it waits for
//! some, then "writes exchange 2 (HASH of m) to stage 3" or "writes exchange 2 (GATHER) to the initiator". The
//! keys are named as the statement has them.
vector<string> DescribeStage(const DistributedScan &scan, const StageGraph &graph, idx_t stage);
//! The root of the graph, for EXPLAIN: what the initiator runs above the gather, "on the initiator", and the
//! exchange it reads, "reads exchange 2 (GATHER) from stage 1"
vector<string> DescribeRoot(const DistributedScan &scan, const StageGraph &graph);

} // namespace skein
