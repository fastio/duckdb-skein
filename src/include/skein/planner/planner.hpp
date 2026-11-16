//===----------------------------------------------------------------------===//
// planner-cut
//
// Runs after DuckDB's optimizers. Finds the parts of the optimized plan that workers can run, replaces each by a
// skein_gather and keeps the cut-out sub-plan, serialized, for the workers.
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/optimizer/optimizer_extension.hpp"

namespace skein {

duckdb::OptimizerExtension GetPlannerExtension();

} // namespace skein
