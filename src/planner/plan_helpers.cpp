// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/planner/plan_helpers.hpp"

#include "skein/planner/cutter.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"

namespace skein {

using namespace duckdb;

bool IsEquality(const JoinCondition &condition) {
	return condition.IsComparison() && (condition.GetComparisonType() == ExpressionType::COMPARE_EQUAL ||
	                                    condition.GetComparisonType() == ExpressionType::COMPARE_NOT_DISTINCT_FROM);
}

bool IsChainLink(const LogicalOperator &op) {
	return (op.type == LogicalOperatorType::LOGICAL_FILTER || op.type == LogicalOperatorType::LOGICAL_PROJECTION) &&
	       op.children.size() == 1;
}

unique_ptr<LogicalOperator> CopyLink(const LogicalOperator &link) {
	vector<unique_ptr<Expression>> expressions;
	for (auto &expr : link.expressions) {
		expressions.push_back(expr->Copy());
	}
	unique_ptr<LogicalOperator> copy;
	if (link.type == LogicalOperatorType::LOGICAL_PROJECTION) {
		copy = make_uniq<LogicalProjection>(link.Cast<LogicalProjection>().table_index, std::move(expressions));
	} else {
		D_ASSERT(link.type == LogicalOperatorType::LOGICAL_FILTER);
		auto filter = make_uniq<LogicalFilter>();
		filter->expressions = std::move(expressions);
		filter->projection_map = link.Cast<LogicalFilter>().projection_map;
		copy = std::move(filter);
	}
	if (link.has_estimated_cardinality) {
		copy->SetEstimatedCardinality(link.estimated_cardinality);
	}
	return copy;
}

bool IsUnionAll(const LogicalOperator &op) {
	return op.type == LogicalOperatorType::LOGICAL_UNION && op.Cast<LogicalSetOperation>().setop_all;
}

bool HasClusterScan(const LogicalOperator &op) {
	if (IsClusterScan(op)) {
		return true;
	}
	for (auto &child : op.children) {
		if (HasClusterScan(*child)) {
			return true;
		}
	}
	return false;
}

bool ReadsDistributed(const LogicalOperator &op) {
	if (IsClusterScan(op) || IsCteLeaf(op)) {
		return true;
	}
	for (auto &child : op.children) {
		if (ReadsDistributed(*child)) {
			return true;
		}
	}
	return false;
}

void CollectScanSlots(unique_ptr<LogicalOperator> &op, vector<reference<unique_ptr<LogicalOperator>>> &slots) {
	if (op->type == LogicalOperatorType::LOGICAL_GET) {
		slots.push_back(op);
		return;
	}
	for (auto &child : op->children) {
		CollectScanSlots(child, slots);
	}
}

string DescribeJoin(const LogicalComparisonJoin &join, bool equalities, optional_ptr<const vector<idx_t>> chosen) {
	vector<idx_t> all;
	if (!chosen) {
		for (idx_t c = 0; c < join.conditions.size(); c++) {
			auto &condition = join.conditions[c];
			if (equalities ? IsEquality(condition) : condition.IsComparison()) {
				all.push_back(c);
			}
		}
		chosen = &all;
	}
	string keys;
	for (auto c : *chosen) {
		auto &condition = join.conditions[c];
		keys += keys.empty() ? "" : " AND ";
		keys += condition.GetLHS().ToString() + " " + ExpressionTypeToOperator(condition.GetComparisonType()) + " " +
		        condition.GetRHS().ToString();
	}
	return EnumUtil::ToString(join.join_type) + " join on " + keys;
}

} // namespace skein
