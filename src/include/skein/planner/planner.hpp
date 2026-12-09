// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// planner
//
// Two passes of an optimizer extension. Before DuckDB's optimizers (pre_optimize_function) the scans of catalog tables
// become iceberg_cluster scans and scans of files are prepared, so that the optimizers plan them as the search will
// see them. After them (optimize_function) the Cascades optimizer searches the optimized plan (cascades.hpp); the
// parts of the plan it chose that workers run become the stages of a distributed scan, serialized for them, and a
// skein_gather takes the place of each.
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/optimizer/optimizer_extension.hpp"

namespace skein {

duckdb::OptimizerExtension GetPlannerExtension();

} // namespace skein
