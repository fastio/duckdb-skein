//===----------------------------------------------------------------------===//
// The cutter behind planner-cut and planner-agg
//
// Walks the optimized plan from the top. At the first operator above an iceberg_cluster scan chain that workers
// can run in part (aggregate, DISTINCT, top-n, LIMIT) it splits that operator; otherwise it cuts right above the
// scan chain. What is cut out becomes a DistributedScan, a skein_gather takes its place.
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/optimizer/column_binding_replacer.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

#include "skein/contracts/plan.hpp"
#include "skein/exec/coordinator.hpp"

namespace skein {

//! A filter / projection chain that ends in an iceberg_cluster scan
bool IsPushableChain(const duckdb::LogicalOperator &op);

struct Cutter {
	explicit Cutter(duckdb::OptimizerExtensionInput &input);

	duckdb::OptimizerExtensionInput &input;
	duckdb::ClientContext &context;
	//! Redirects what the plan above a cut refers to; applied once, after the walk
	duckdb::ColumnBindingReplacer replacer;
	idx_t cuts = 0;
	//! What was cut where, and why an operator was not split
	vector<CutNote> notes;
	//! skein_allow_approx
	bool allow_approx = false;

	void Visit(unique_ptr<duckdb::LogicalOperator> &op);
	void Note(string kind, string detail);

	//! Turns `subtree` into the sub-plan of a distributed scan: swaps its iceberg_cluster scan for a
	//! skein_split_scan, serializes it and checks that it survives the round trip. On success `subtree` is taken.
	//! Otherwise it is left as it was and nullptr is returned.
	duckdb::shared_ptr<DistributedScan> Ship(unique_ptr<duckdb::LogicalOperator> &subtree, const string &kind);
	unique_ptr<duckdb::LogicalGet> MakeGather(duckdb::shared_ptr<DistributedScan> scan,
	                                          vector<duckdb::LogicalType> types, duckdb::TableIndex table_index);
	//! Replaces `op` by a gather that returns the same columns
	bool CutWhole(unique_ptr<duckdb::LogicalOperator> &op, const string &kind, const string &detail);
	//! Puts `worker` between `op` and its child, ships it and leaves a gather as the child of `op`
	bool CutBelow(unique_ptr<duckdb::LogicalOperator> &op, unique_ptr<duckdb::LogicalOperator> worker,
	              const string &kind, const string &detail);

	// planner-agg
	bool TryCutAggregate(unique_ptr<duckdb::LogicalOperator> &op);
	bool TryCutExportedAggregate(unique_ptr<duckdb::LogicalOperator> &op);
};

} // namespace skein
