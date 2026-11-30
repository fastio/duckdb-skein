// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// skein shared contracts: CutNote
//
// What the planner says of each decision it made, which the reports of the session show (skein_last_cuts()).
// Made by the planner, kept by the initiator's session.
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/common.hpp"

namespace skein {

using duckdb::string;

//! One decision of the planner: a cut (kind = scan, aggregate, ...) or why an operator was not split (no-agg-cut,
//! no-cut)
struct CutNote {
	string kind;
	string detail;
};

//! A `no-` note that says how the workers finish an operator they run, or why a join stayed on this node while
//! its scans are still distributed, not why a scan stayed here: no-shuffle, no-shuffle-extend, no-join,
//! no-join-shuffle, no-stage-graph, no-rank-prune, no-union-all-pushdown, no-merge, no-cte, no-single-graph. Used
//! by skein_last_report(), InlineSharedScans and OnlyScanPushdown.
bool IsSoftNote(const string &kind);

} // namespace skein
