//===----------------------------------------------------------------------===//
// stage-graph: the stages of a distributed scan and the exchanges between them, as the workers are told
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/plan.hpp"
#include "skein/contracts/subquery.hpp"

namespace skein {

//! The graph of `scan`: stage s runs plans[s] in `task_count` tasks, on SOURCE when it scans and FIXED otherwise,
//! and writes exchange s to the stage that reads it, a BROADCAST (with its max_bytes) when the stage's rows go to
//! every task and a HASH otherwise, or, of the last stage, the GATHER to the initiator. graph_id, worker_id, task
//! and nodes are left for the caller.
StageGraph BuildStageGraph(const DistributedScan &scan, const vector<string> &plans, idx_t task_count);

//! Throws InvalidInputException when a worker of this build cannot run its part of `graph`: what it does not
//! know how to run, or what does not hold together
void CheckStageGraph(const StageGraph &graph);

//! What stage `stage` of `graph` (built from `scan`) is, for EXPLAIN and skein_last_report(), from the top:
//! "FIXED x3" (where it runs and in how many tasks; "FIXED" when task_count is 0),
//! "reads exchange 0 (HASH of k) from stage 0", then "writes exchange 2 (HASH of m) to stage 3" or
//! "writes exchange 2 (GATHER) to the initiator". The keys are named as the statement has them.
vector<string> DescribeStage(const DistributedScan &scan, const StageGraph &graph, idx_t stage);

} // namespace skein
