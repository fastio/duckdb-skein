// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// plan-codec: worker sub-plans as bytes
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/planner/logical_operator.hpp"

namespace duckdb {
class Connection;
} // namespace duckdb

namespace skein {

//! Writes the plan with what DuckDB does not serialize: the statistics of the aggregates' groups and the estimated
//! cardinality of each operator.
duckdb::string SerializePlan(const duckdb::LogicalOperator &plan);

//! Deserializes a sub-plan in `context` (inside a transaction) and resolves its types. With `estimates` the
//! operators get back the estimated cardinalities they were serialized with.
duckdb::unique_ptr<duckdb::LogicalOperator> DeserializePlan(duckdb::ClientContext &context, const duckdb::string &bytes,
                                                            bool estimates = false);

//! Throws InvalidInputException unless every operator of `plan` is one the planner puts into a sub-plan, and every
//! table function it calls one of those workers read with. A worker does not trust the plans it is sent.
void CheckWorkerPlan(const duckdb::LogicalOperator &plan, const duckdb::string &node_id);

//! The session a sub-plan runs in: the plan is executed as received, so the optimizer is off.
void ConfigureWorkerSession(duckdb::Connection &connection);

} // namespace skein
