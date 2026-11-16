//===----------------------------------------------------------------------===//
// plan-codec: worker sub-plans as bytes
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/planner/logical_operator.hpp"

namespace duckdb {
class Connection;
} // namespace duckdb

namespace skein {

duckdb::string SerializePlan(const duckdb::LogicalOperator &plan);

//! Deserializes a sub-plan in `context` (inside a transaction) and resolves its types.
duckdb::unique_ptr<duckdb::LogicalOperator> DeserializePlan(duckdb::ClientContext &context,
                                                            const duckdb::string &bytes);

//! The session a sub-plan runs in: the plan is executed as received, so the optimizer is off.
void ConfigureWorkerSession(duckdb::Connection &connection);

} // namespace skein
