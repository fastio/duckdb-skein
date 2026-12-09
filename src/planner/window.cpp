// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// Windows the workers run on rows they exchange
//
// A window computes each of its partitions from the rows of that partition only. When every expression of it is
// partitioned by some of the same columns, the rows with equal values in those columns are of the same partition of
// every expression: sent to the worker those columns hash to, they meet there, and each worker's window over its
// share is a part of the whole window. Otherwise all rows go to one worker, which runs the whole window.
//===----------------------------------------------------------------------===//
#include "skein/planner/planning.hpp"
#include "skein/planner/rank_prune.hpp"

#include "duckdb/planner/operator/logical_projection.hpp"
#include "skein/planner/plan_helpers.hpp"

#include "skein/exec/exchange.hpp"
#include "skein/exec/gather.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_top_n.hpp"

#include <algorithm>

namespace skein {

using namespace duckdb;

namespace {

//! Whether the rank `window` computes is one PruneRanks may compute over a part of its rows first: one rank(),
//! dense_rank() or row_number(), without FILTER, IGNORE NULLS, DISTINCT or an ORDER BY of its arguments
bool IsRankWindow(const LogicalWindow &window) {
	if (window.expressions.size() != 1 || window.children.size() != 1 ||
	    window.expressions[0]->GetExpressionClass() != ExpressionClass::BOUND_WINDOW) {
		return false;
	}
	auto &expr = window.expressions[0]->Cast<BoundWindowExpression>();
	switch (expr.GetExpressionType()) {
	case ExpressionType::WINDOW_ROW_NUMBER:
	case ExpressionType::WINDOW_RANK:
	case ExpressionType::WINDOW_RANK_DENSE:
		break;
	default:
		return false;
	}
	return !expr.Filter() && !expr.IgnoreNulls() && !expr.Distinct() && expr.ArgOrders().empty();
}

//! The rank window `binding`, a column of `op`, is the rank of, through projections of columns; null otherwise
optional_ptr<LogicalWindow> RankWindow(LogicalOperator &op, ColumnBinding binding) {
	reference<LogicalOperator> current = op;
	while (current.get().type == LogicalOperatorType::LOGICAL_PROJECTION && current.get().children.size() == 1) {
		auto &projection = current.get().Cast<LogicalProjection>();
		if (binding.table_index != projection.table_index ||
		    binding.column_index.GetIndex() >= projection.expressions.size()) {
			return nullptr;
		}
		auto &expr = *projection.expressions[binding.column_index.GetIndex()];
		if (expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
			return nullptr;
		}
		binding = expr.Cast<BoundColumnRefExpression>().Binding();
		current = *current.get().children[0];
	}
	if (current.get().type != LogicalOperatorType::LOGICAL_WINDOW) {
		return nullptr;
	}
	auto &window = current.get().Cast<LogicalWindow>();
	if (!IsRankWindow(window) || binding != ColumnBinding(window.window_index, ProjectionIndex(0))) {
		return nullptr;
	}
	return &window;
}

//! A positive integer constant; invalid otherwise
optional_idx PositiveConstant(const Expression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
		return optional_idx();
	}
	auto &value = expr.Cast<BoundConstantExpression>().GetValue();
	if (value.IsNull() || !value.type().IsIntegral()) {
		return optional_idx();
	}
	auto bigint = value.DefaultTryCastAs(LogicalType::BIGINT);
	if (!bigint || bigint->GetValue<int64_t>() < 1) {
		return optional_idx();
	}
	return optional_idx(NumericCast<idx_t>(bigint->GetValue<int64_t>()));
}

//! The rank window `filter` keeps up to a rank with `conjunct`, and that rank; null otherwise
optional_ptr<LogicalWindow> FilterBound(LogicalFilter &filter, const Expression &conjunct, idx_t &bound) {
	if (!BoundComparisonExpression::IsComparison(conjunct) ||
	    conjunct.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return nullptr;
	}
	auto &comparison = conjunct.Cast<BoundFunctionExpression>();
	reference<const Expression> column = BoundComparisonExpression::Left(comparison);
	reference<const Expression> constant = BoundComparisonExpression::Right(comparison);
	auto type = conjunct.GetExpressionType();
	if (column.get().GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
		std::swap(column, constant);
		type = FlipComparisonExpression(type);
	}
	if (column.get().GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
		return nullptr;
	}
	auto value = PositiveConstant(constant.get());
	if (!value.IsValid()) {
		return nullptr;
	}
	switch (type) {
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		bound = value.GetIndex();
		break;
	case ExpressionType::COMPARE_LESSTHAN:
		bound = value.GetIndex() - 1;
		break;
	case ExpressionType::COMPARE_EQUAL:
		if (value.GetIndex() != 1) {
			return nullptr;
		}
		bound = 1;
		break;
	default:
		return nullptr;
	}
	if (bound == 0) {
		return nullptr;
	}
	return RankWindow(*filter.children[0], column.get().Cast<BoundColumnRefExpression>().Binding());
}

} // namespace

void FindRankBounds(Planning &planning, LogicalOperator &plan) {
	for (auto &child : plan.children) {
		FindRankBounds(planning, *child);
	}
	if (plan.children.size() != 1) {
		return;
	}
	auto keep = [&](LogicalWindow &window, idx_t bound) {
		// (a rank fits a BIGINT: a bound beyond that keeps every row)
		if (bound > idx_t(NumericLimits<int64_t>::Maximum())) {
			return;
		}
		auto entry = planning.rank_bounds.find(&window);
		if (entry == planning.rank_bounds.end() || bound < entry->second) {
			planning.rank_bounds[&window] = bound;
		}
	};
	if (plan.type == LogicalOperatorType::LOGICAL_FILTER) {
		auto &filter = plan.Cast<LogicalFilter>();
		for (auto &conjunct : filter.expressions) {
			idx_t bound = 0;
			auto window = FilterBound(filter, *conjunct, bound);
			if (window) {
				keep(*window, bound);
			}
		}
		return;
	}
	if (plan.type == LogicalOperatorType::LOGICAL_TOP_N) {
		auto &top = plan.Cast<LogicalTopN>();
		if (top.orders.empty() || top.orders[0].type != OrderType::ASCENDING ||
		    top.orders[0].expression->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF || top.limit == 0 ||
		    top.limit > NumericLimits<idx_t>::Maximum() - top.offset) {
			return;
		}
		// (a row of a higher rank has as many rows of lower ranks before it in its partition)
		auto window =
		    RankWindow(*top.children[0], top.orders[0].expression->Cast<BoundColumnRefExpression>().Binding());
		if (window) {
			keep(*window, top.limit + top.offset);
		}
	}
}

unique_ptr<LogicalOperator> MakeRankPrune(Planning &planning, const LogicalWindow &window, idx_t bound,
                                          unique_ptr<LogicalOperator> child) {
	child->ResolveOperatorTypes();
	const idx_t columns = child->types.size();
	const bool has_cardinality = child->has_estimated_cardinality;
	const idx_t cardinality = child->estimated_cardinality;
	auto &expr = window.expressions[0]->Cast<BoundWindowExpression>();
	auto local = make_uniq<LogicalWindow>(planning.input.optimizer.binder.GenerateTableIndex());
	local->expressions.push_back(expr.Copy());
	local->children.push_back(std::move(child));
	auto rank = make_uniq<BoundColumnRefExpression>(expr.GetReturnType(),
	                                                ColumnBinding(local->window_index, ProjectionIndex(0)));
	auto limit = BoundComparisonExpression::Create(
	    ExpressionType::COMPARE_LESSTHANOREQUALTO, std::move(rank),
	    make_uniq<BoundConstantExpression>(Value::BIGINT(NumericCast<int64_t>(bound))));
	auto filter = make_uniq<LogicalFilter>(std::move(limit));
	// (what is exchanged is the columns of the input as they were)
	for (idx_t i = 0; i < columns; i++) {
		filter->projection_map.push_back(ProjectionIndex(i));
	}
	// (the estimate stays that of the input: the stages are chosen as without it)
	if (has_cardinality) {
		local->SetEstimatedCardinality(cardinality);
		filter->SetEstimatedCardinality(cardinality);
	}
	filter->children.push_back(std::move(local));
	return std::move(filter);
}

} // namespace skein
