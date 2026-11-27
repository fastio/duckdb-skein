//===----------------------------------------------------------------------===//
// stage-graph: the stages of a distributed scan and the exchanges between them, as the workers are told
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/optional_idx.hpp"
#include "skein/contracts/plan.hpp"
#include "skein/contracts/subquery.hpp"

namespace skein {

//! The graph of `scan`: stage s runs plans[s] in `task_count` tasks, on SOURCE when it scans and FIXED otherwise,
//! or in one task (SINGLE) when it is single; it writes exchange s to the stage that reads it, a BROADCAST (with
//! its max_bytes) when the stage's rows go to every task, a GATHER when that stage is SINGLE and a HASH otherwise,
//! or, of the last stage, the GATHER to the initiator; the runtime filters and the stages that wait for them are
//! those of `scan`. graph_id, worker_id, task, nodes, filter_wait_ms and the node of each SINGLE stage
//! (PlaceSingleStages) are left for the caller.
StageGraph BuildStageGraph(const DistributedScan &scan, const vector<string> &plans, idx_t task_count);

//! The node of `nodes` the SINGLE stage `stage` of graph `graph_id` runs on: rendezvous hashing
idx_t SingleStageNode(const string &graph_id, idx_t stage, const vector<ExchangeProducer> &nodes);
//! Sets the node of every SINGLE stage of `graph`, whose graph_id and nodes are set: `node` when it is valid,
//! otherwise SingleStageNode
void PlaceSingleStages(StageGraph &graph, duckdb::optional_idx node = duckdb::optional_idx());

//! Whether the worker at entry `node` of the nodes of `graph` (whose task is graph.task) runs stage `stage`: every
//! SOURCE stage, a SINGLE stage on its node only, the other stages when it has a task
bool RunsStage(const StageGraph &graph, idx_t stage, idx_t node);
//! The stages of `graph` the node of task `task` runs (RunsStage); with task -1, the node graph.worker_id names
idx_t StagesRunBy(const StageGraph &graph, int64_t task);

//! Throws InvalidInputException when a worker of this build cannot run its part of `graph`: what it does not
//! know how to run, or what does not hold together
void CheckStageGraph(const StageGraph &graph);

//! What stage `stage` of `graph` (built from `scan`) is, for EXPLAIN and skein_last_report(), from the top:
//! "FIXED x3" (where it runs and in how many tasks; "FIXED" when task_count is 0; "SINGLE on <worker>", or
//! "SINGLE" when the graph has no nodes yet),
//! "reads exchange 0 (HASH of k) from stage 0", "starts after the runtime filters of stage 1" when it waits for
//! some, then "writes exchange 2 (HASH of m) to stage 3" or "writes exchange 2 (GATHER) to the initiator". The
//! keys are named as the statement has them.
vector<string> DescribeStage(const DistributedScan &scan, const StageGraph &graph, idx_t stage);

} // namespace skein
