// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// Rank pruning: the rows a window of one rank keeps up to a bound, found on each worker first
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/planner/operator/logical_window.hpp"
#include "skein/planner/planning.hpp"

namespace skein {

//! With rank_prune, before the cuts: fills rank_bounds from the filters (a rank `<=`, `<` a positive constant, or
//! `=` 1) and the top-ns (ordered by the rank first, ascending) above a window through projections of columns
void FindRankBounds(Planning &planning, duckdb::LogicalOperator &plan);
//! The rows of `child` whose rank among them, as `window` (one of rank_bounds) computes it, is `bound` at most:
//! a copy of the window above `child` and a filter above that, which returns the columns of `child`. The copy
//! refers to the columns the window does.
unique_ptr<duckdb::LogicalOperator> MakeRankPrune(Planning &planning, const duckdb::LogicalWindow &window, idx_t bound,
                                                  unique_ptr<duckdb::LogicalOperator> child);

} // namespace skein
