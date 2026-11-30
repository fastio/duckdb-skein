// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// planner-cte: a materialized CTE whose body runs once, in stages of the distributed scan that reads it
//
// The body of the CTE becomes the stages of a distributed scan: its last stage writes one exchange per reference,
// to the stage that reads it. A reference is a leaf the stages above it read until then (MakeCteExchangeScan).
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/optional_idx.hpp"
#include "duckdb/planner/column_binding.hpp"
#include "duckdb/planner/logical_operator.hpp"

namespace skein {

//! A materialized CTE that is being cut (Cutter::TryCutCte)
struct CteCut {
	//! Its table index, which its references and their leaves carry
	idx_t cte_index = 0;
	//! As the statement names it
	string name;
	//! Its body: what the stage that reads the CTE first puts in stages of its distributed scan. With the readers'
	//! filters, when every reader has one right above its reference, OR-ed on top.
	unique_ptr<duckdb::LogicalOperator> body;
	//! What a reference returns, and the names of its columns
	vector<duckdb::LogicalType> types;
	vector<string> names;

	//! The stages of a distributed scan hold the body (PlaceCte took it): no other may read it
	bool Placed() const {
		return !body;
	}
};

//! Whether `op` is the leaf that stands for a reference to a CTE the planner cuts (MakeCteExchangeScan)
bool IsCteLeaf(const duckdb::LogicalOperator &op);
//! The CTE the leaf `op` stands for; invalid when `op` is none
duckdb::optional_idx CteLeafIndex(const duckdb::LogicalOperator &op);
//! The columns of the CTE that `columns`, columns of the CTE leaf `leaf`, are, each once and none a state; empty
//! when one of them is no such column, or none is given
vector<idx_t> CteLeafColumns(duckdb::LogicalOperator &leaf, const vector<duckdb::ColumnBinding> &columns);
//! Whether a leaf for a reference to `cte_index` (any CTE, when invalid) is in `op`
bool HasCteLeaf(const duckdb::LogicalOperator &op, duckdb::optional_idx cte_index = duckdb::optional_idx());

} // namespace skein
