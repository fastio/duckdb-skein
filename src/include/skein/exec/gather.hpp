// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// gather: the initiator-side stand-in for a distributed scan
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/plan.hpp"

#include "duckdb/function/table_function.hpp"

namespace duckdb {
class LogicalGet;
} // namespace duckdb

namespace skein {

//! skein_gather: placed by the planner where a sub-plan was cut out; returns what the workers produce, unordered.
duckdb::TableFunction GetGatherFunction();
unique_ptr<duckdb::FunctionData> MakeGatherBindData(duckdb::ClientContext &context,
                                                    duckdb::shared_ptr<DistributedScan> scan);

//! Throws NotImplementedException for a table function call that cannot park its task (BLOCKED) to wait
void RequireParking(duckdb::TableFunctionInput &data);

//! The next event of `stream` for the table function call `data` belongs to. PENDING: the task was parked
//! (async_result is BLOCKED), the function returns and is called again once there is something to read. Throws
//! NotImplementedException for a call that cannot park.
StreamPoll NextStreamEvent(duckdb::ClientContext &context, duckdb::TableFunctionInput &data, WorkerStream &stream,
                           WorkerEvent &event);

//! The distributed scan behind `get` when it is a skein_gather, null otherwise
duckdb::shared_ptr<DistributedScan> GatherScan(const duckdb::LogicalGet &get);

//! The distributed scans behind the gathers of an initiator plan, in plan order
void CollectDistributedScans(duckdb::LogicalOperator &plan, vector<duckdb::shared_ptr<DistributedScan>> &result);

//! skein_last_scans(): per worker, what it did for each distributed scan of the session's last distributed query.
duckdb::TableFunction GetLastScansFunction();

//! skein_last_cuts(): where the planner cut the session's last statement with an iceberg_cluster scan, and why it
//! did not split an operator it looked at.
duckdb::TableFunction GetLastCutsFunction();
//! skein_last_report(): the execution report of the session's last statement with distributed scans, a row per
//! scan; or one row with mode = local when a setting kept the statement on this node
duckdb::TableFunction GetLastReportFunction();

//! The number of in-process workers a distributed scan of this session uses
idx_t LocalWorkerCount(duckdb::ClientContext &context);
//! Whether this session distributes scans: it has in-process workers or a list of nodes
bool DistributionEnabled(duckdb::ClientContext &context);

} // namespace skein
