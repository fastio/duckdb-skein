// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// planner-cut
//
// Two passes of an optimizer extension. Before DuckDB's optimizers (pre_optimize_function) the scans of catalog tables
// become iceberg_cluster scans and scans of files are prepared, so that the optimizers plan them as the cutter will
// see them. After them (optimize_function) the parts of the optimized plan that workers can run are found, each is
// replaced by a skein_gather, and the cut-out sub-plan is kept, serialized, for the workers.
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/optimizer/optimizer_extension.hpp"

namespace skein {

duckdb::OptimizerExtension GetPlannerExtension();

} // namespace skein
