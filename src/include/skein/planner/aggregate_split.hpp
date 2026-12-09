// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// An aggregate in two phases: the part that exports states, and the part that merges them
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "skein/planner/planning.hpp"
#include <functional>

namespace duckdb {
class BoundAggregateExpression;
} // namespace duckdb

namespace skein {

//! The two halves of a two-phase aggregate (SplitAggregate)
struct AggregateSplit {
	//! The aggregate with every function exporting its state, without a child
	unique_ptr<duckdb::LogicalAggregate> worker;
	//! What `worker` returns once it has crossed the wire (the state columns as their layout types), and the table
	//! index of the leaf that reads it
	vector<duckdb::LogicalType> gather_types;
	duckdb::TableIndex gather_index;
	//! What referred to the aggregate: its groups, its aggregates, its GROUPING() columns; the output of `merge`
	//! has them in this order
	vector<duckdb::ColumnBinding> old_bindings;
	//! Columns of the worker part's output the shuffle hashes on: the group keys, and with several grouping sets the
	//! grouping id column SplitAggregate appends
	vector<idx_t> shuffle_keys;
	//! What EXPLAIN calls each of shuffle_keys
	vector<string> shuffle_key_names;
	//! What the note of the cut says: per aggregate, the layout of its state
	string detail;
	//! combine_aggr per state and a projection that finalizes them, above `leaf`, which returns gather_types under
	//! gather_index. Valid as long as the Planning it was made with.
	std::function<unique_ptr<duckdb::LogicalOperator>(unique_ptr<duckdb::LogicalOperator> leaf)> merge;
};

//! Whether the state of `aggr` can be exported by workers and merged: false with why not for a DISTINCT aggregate,
//! one without a combine or a state type, and one that merges approximately unless `allow_approx`
bool CanExportAggregate(const duckdb::BoundAggregateExpression &aggr, bool allow_approx, string &reason);
//! `types` with each aggregate state as its layout type: what a column of a state is declared as where it is read
//! from another stage or from the workers
vector<duckdb::LogicalType> StateLayouts(const vector<duckdb::LogicalType> &types);
//! Splits `aggr`, whose child is left where it is, into the part that exports states and the part that merges
//! them. Notes no-agg-cut and returns false when an aggregate of it cannot be exported or merged.
bool SplitAggregate(Planning &planning, duckdb::LogicalAggregate &aggr, AggregateSplit &split);
//! combine_aggr per state and a projection that finalizes them, above `input`: for the states that came through
//! other operators as columns, and not from a leaf made for them. `groups` are computed from the columns of
//! `input`, `states` are its columns that hold states. Returns the groups, then the results in the order of
//! `states`.
unique_ptr<duckdb::LogicalOperator> MergeStates(Planning &planning, unique_ptr<duckdb::LogicalOperator> input,
                                                vector<unique_ptr<duckdb::Expression>> groups,
                                                vector<unique_ptr<duckdb::Expression>> states);
//! A projection that returns `types` from a leaf `leaf_index` that returns StateLayouts(types), and maybe more
//! columns behind them: each state restored from its layout. Null when no column is a state, unless `always`.
//! Throws when a state cannot be restored.
unique_ptr<duckdb::LogicalProjection> StateRestorer(Planning &planning, const vector<duckdb::LogicalType> &types,
                                                    duckdb::TableIndex leaf_index, bool always);

} // namespace skein
