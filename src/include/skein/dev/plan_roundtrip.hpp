// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#pragma once

#include "duckdb/function/scalar_function.hpp"
#include "duckdb/function/table_function.hpp"

namespace skein {

//! skein_plan_export(sql): the optimized plan of sql serialized with BinarySerializer, plus its column names.
//! Development aid for plan round-trip checks; plan-codec replaces it.
duckdb::TableFunction GetPlanExportFunction();

//! skein_plan_execute(plan): deserializes a plan from skein_plan_export and runs it the way a worker runs a
//! sub-plan: a fresh connection with the optimizer off, as a LogicalPlanStatement.
duckdb::TableFunction GetPlanExecuteFunction();

//! skein_worker_plans(sql): for every distributed scan of sql, the physical plan a worker builds from the
//! sub-plan it receives (deserialized in a worker session, not executed).
duckdb::TableFunction GetWorkerPlansFunction();

//! skein_dev_unshippable(x): returns x, and refuses to be serialized. Stands in for a function that exists on the
//! initiator only, to test that the planner then cuts below it.
duckdb::ScalarFunction GetDevUnshippableFunction();

} // namespace skein
