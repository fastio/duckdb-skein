// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// Joins the workers run on rows they exchange
//
// A join of which no side is small enough for every worker to read in full is cut into stages: each side is a stage
// whose rows go to the worker their join keys hash to, and the stage that joins reads both through an exchange.
// Rows with equal keys meet on one worker, so each worker's join of its share is a part of the whole join. A side
// may be such a join itself, or an aggregate the workers finish the same way, by its group keys.
//===----------------------------------------------------------------------===//
#include "skein/planner/stages.hpp"

#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "skein/errors.hpp"
#include "skein/planner/plan_helpers.hpp"

#include "skein/exec/exchange.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"
#include "duckdb/planner/operator/logical_top_n.hpp"

#include <algorithm>

namespace skein {

using namespace duckdb;

namespace {

//! The top-n of `op` nearest to its root
optional_ptr<LogicalTopN> FindTopN(LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_TOP_N) {
		return &op.Cast<LogicalTopN>();
	}
	for (auto &child : op.children) {
		auto found = FindTopN(*child);
		if (found) {
			return found;
		}
	}
	return nullptr;
}

bool HasBinding(LogicalOperator &op, const ColumnBinding &binding) {
	auto bindings = op.GetColumnBindings();
	return std::find(bindings.begin(), bindings.end(), binding) != bindings.end();
}

} // namespace

optional<TopNFilterSpec> TopNFilterOf(LogicalOperator &plan) {
	auto top = FindTopN(plan);
	if (!top || top->orders.empty() || top->children.size() != 1) {
		return nullopt;
	}
	auto &order = top->orders[0];
	if (order.expression->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
		return nullopt;
	}
	const auto type = order.expression->GetReturnType();
	// (the types DuckDB keeps the bound of a top-n for)
	if (!TypeIsNumeric(type.InternalType()) && type.id() != LogicalTypeId::VARCHAR) {
		return nullopt;
	}
	// Down to the scan whose column it is, through what passes its rows on as they are or drops some
	auto binding = order.expression->Cast<BoundColumnRefExpression>().Binding();
	auto op = top->children[0].get();
	while (op->type != LogicalOperatorType::LOGICAL_GET) {
		switch (op->type) {
		case LogicalOperatorType::LOGICAL_PROJECTION: {
			auto &projection = op->Cast<LogicalProjection>();
			if (binding.table_index != projection.table_index ||
			    binding.column_index.GetIndex() >= projection.expressions.size()) {
				return nullopt;
			}
			auto &expression = *projection.expressions[binding.column_index.GetIndex()];
			if (expression.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
				return nullopt;
			}
			binding = expression.Cast<BoundColumnRefExpression>().Binding();
			break;
		}
		case LogicalOperatorType::LOGICAL_FILTER:
			break;
		case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
			// Rows of the left side that cannot reach the top n make none of its rows: no row of the right side
			// then goes without a match that would have been NULL in that column
			auto join_type = op->Cast<LogicalComparisonJoin>().join_type;
			if (join_type != JoinType::INNER && join_type != JoinType::LEFT && join_type != JoinType::SEMI &&
			    join_type != JoinType::ANTI) {
				return nullopt;
			}
			if (!HasBinding(*op->children[0], binding)) {
				return nullopt;
			}
			break;
		}
		default:
			return nullopt;
		}
		if (op->children.empty()) {
			return nullopt;
		}
		op = op->children[0].get();
	}
	auto &get = op->Cast<LogicalGet>();
	auto name = get.function.GetName().GetIdentifierName();
	if ((name != "skein_split_scan" && name != "skein_file_scan") || binding.table_index != get.table_index) {
		return nullopt;
	}
	auto &columns = get.GetColumnIds();
	const auto position = binding.column_index.GetIndex();
	if (position >= columns.size() || columns[position].IsVirtualColumn() || columns[position].HasChildren() ||
	    get.GetColumnType(columns[position]) != type) {
		return nullopt;
	}
	TopNFilterSpec spec;
	spec.scan_table_index = get.table_index.index;
	spec.scan_position = position;
	spec.type = type;
	spec.descending = order.type == OrderType::DESCENDING;
	spec.nulls_first = order.null_order == OrderByNullType::NULLS_FIRST;
	spec.single_key = top->orders.size() == 1;
	return spec;
}

namespace {} // namespace

namespace {} // namespace

namespace {} // namespace

namespace {} // namespace

} // namespace skein
