// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// planner-normalize: what a sub-plan may contain so that a worker computes what the initiator would
//
// A worker evaluates the sub-plan in another session and another transaction. Values that belong to the
// initiator's query (now(), current_setting(), ...) are computed here and travel as constants; functions that
// give a new value per call stay on the initiator unless a worker aggregates what they produce. The session
// settings themselves are in session.hpp.
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/set.hpp"

#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/logical_operator.hpp"

#include "skein/contracts/split.hpp"

#include <functional>

namespace skein {

//! Where the expressions of an operator may be evaluated
enum class Reach : uint8_t {
	//! On any node: the result depends on the input and on session settings the workers take over
	WORKER = 0,
	//! A new value per row (random(), uuid()): on a worker only below an aggregate cut, where the workers consume
	//! the values themselves
	WORKER_BELOW_AGGREGATE = 1,
	//! Only here: reads state of the initiator's session or transaction that cannot be sent as a constant
	INITIATOR = 2,
};

//! Prepares the expressions of `op` (for a scan: its pushed-down filters) for another node: every part that has no
//! input and a value of its own in this query is replaced by that value, and age(x) is pinned to this
//! transaction's date. Returns where what is left may run; `what` names the function that restricts it.
//! The rewrite keeps the meaning of the plan, so it is safe on operators that end up staying here.
Reach NormalizeOperator(duckdb::Optimizer &optimizer, duckdb::LogicalOperator &op, string &what);

//! The constructs of `plan` whose result depends on the order rows are processed in (dist.md 5.1), one
//! description each. Only operators that read from a scan `is_distributed` accepts are looked at: what never sees
//! distributed rows keeps its single-node order.
//! `guarded_firsts`: aggregates whose first sees at most one row (FindGuardedFirsts), by aggregate index.
vector<string> FindOrderDependent(duckdb::LogicalOperator &plan,
                                  const std::function<bool(const duckdb::LogicalOperator &)> &is_distributed,
                                  const duckdb::set<idx_t> &guarded_firsts);

//! The aggregate indexes of the ungrouped first(x), count_star() aggregates whose first is only read under
//! CASE WHEN count > 1 THEN error(...) ELSE first END: an uncorrelated scalar subquery as the binder plans it
//! (scalar_subquery_error_on_multiple_rows), or the same written by hand. Their first sees at most one row. Run
//! on the plan before the optimizer as well, which may move the guard away from the aggregate (common subplans
//! become CTEs); the aggregate keeps its index.
duckdb::set<idx_t> FindGuardedFirsts(duckdb::LogicalOperator &plan);

} // namespace skein
