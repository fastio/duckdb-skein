// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// cluster-status: what the nodes of a session say about themselves
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/function/table_function.hpp"

namespace skein {

//! skein_cluster_status(): one row per node of skein_cluster_nodes: reachable or why not, and its counters.
duckdb::TableFunction GetClusterStatusFunction();

} // namespace skein
