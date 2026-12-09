// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// The state of planning one statement
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/planner/operator/logical_window.hpp"
#include "skein/contracts/cut_note.hpp"
#include "skein/contracts/plan.hpp"

namespace skein {

//! What planning a statement keeps from one step to the next: the notes of skein_last_cuts(), what the session
//! asked for, and what was found out about the scans of the plan
struct Planning {
	explicit Planning(duckdb::OptimizerExtensionInput &input);

	duckdb::OptimizerExtensionInput &input;
	duckdb::ClientContext &context;
	//! The distributed scans the plan got
	idx_t cuts = 0;
	//! What was planned where, and why a statement stays on this node
	vector<CutNote> notes;
	//! skein_allow_approx
	bool allow_approx = false;
	//! skein_runtime_filters
	bool runtime_filters = true;
	//! skein_rank_prune: a window of one rank(), dense_rank() or row_number() whose rows a filter or a top-n above
	//! keeps up to a rank first computes the same window over the rows of each worker, and keeps those up to it
	bool rank_prune = false;
	//! The workers a scan is expected to run on (ConfiguredWorkerCount), at least 1
	idx_t worker_count = 1;
	//! What the files of the scan with this table index add up to after pruning; invalid when that is not known
	//! (ScanFileBytes)
	duckdb::unordered_map<idx_t, duckdb::optional_idx> scan_file_bytes;
	//! Per window of one rank(), dense_rank() or row_number(): the highest rank a filter or a top-n above keeps
	//! (FindRankBounds)
	duckdb::unordered_map<const duckdb::LogicalWindow *, idx_t> rank_bounds;

	void Note(string kind, string detail);
};

} // namespace skein
