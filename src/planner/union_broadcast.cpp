// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// Joins with a UNION ALL, pushed into each of its inputs (skein_exchange_elimination, with skein_stage_graph)
//
// A UNION ALL of scans cannot be the side of a join the workers share: the inputs are scans of their own, each a
// stage of its own, and a join over them would have both sides hashed on its keys. When the other side is small
// enough for every worker to get in full, the join is the same as the UNION ALL of that join with each input:
//   (A UNION ALL B) JOIN D  =  (A JOIN D) UNION ALL (B JOIN D)
// for a join that returns the rows of the UNION ALL's side only by themselves or matched (INNER, LEFT, SEMI, ANTI,
// MARK, SINGLE with the UNION ALL on the left; INNER, RIGHT, RIGHT_SEMI, RIGHT_ANTI with it on the right): the
// sides a broadcast join may share (SharedSides). Each input then joins a copy of D where it is scanned, and its
// rows cross no exchange for the join.
//
// A LIMIT or a top-n above a UNION ALL keeps no more rows of an input than it keeps of all of them: a copy in each
// input that keeps limit + offset rows (of the same order) changes nothing above, and has the workers of the input
// return those only (skein_union_all_pushdown).
//===----------------------------------------------------------------------===//
#include "skein/planner/cutter.hpp"
#include "skein/planner/plan_helpers.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/execution/operator/join/join_filter_pushdown.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/logical_operator_deep_copy.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"
#include "duckdb/planner/operator/logical_top_n.hpp"

namespace skein {

using namespace duckdb;

namespace {

void CollectDynamicFilters(const LogicalOperator &op, duckdb::unordered_set<const DynamicTableFilterSet *> &result) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = op.Cast<LogicalGet>();
		if (get.dynamic_filters) {
			result.insert(get.dynamic_filters.get());
		}
	}
	for (auto &child : op.children) {
		CollectDynamicFilters(*child, result);
	}
}

//! Whether `op` keeps only some of the rows of what it reads: a filter in it, or one pushed into a scan of it
bool IsFiltered(const LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_FILTER) {
		return true;
	}
	if (op.type == LogicalOperatorType::LOGICAL_GET && op.Cast<LogicalGet>().table_filters.HasFilters()) {
		return true;
	}
	for (auto &child : op.children) {
		if (IsFiltered(*child)) {
			return true;
		}
	}
	return false;
}

//! `expr`, on the columns of `projection`, on the columns of its child: each column replaced by what it computes.
//! False: one of them is volatile.
bool ThroughProjection(unique_ptr<Expression> &expr, const LogicalProjection &projection) {
	if (expr->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		auto &column = expr->Cast<BoundColumnRefExpression>();
		if (column.Binding().table_index == projection.table_index) {
			auto &computed = *projection.expressions[column.Binding().column_index.GetIndex()];
			if (computed.IsVolatile()) {
				return false;
			}
			expr = computed.Copy();
			return true;
		}
	}
	bool result = true;
	ExpressionIterator::EnumerateChildren(
	    *expr, [&](unique_ptr<Expression> &child) { result = result && ThroughProjection(child, projection); });
	return result;
}

} // namespace

bool Cutter::PushIntoUnion(LogicalOperator &op) {
	if (op.children.size() != 1) {
		return false;
	}
	vector<reference<LogicalProjection>> projections;
	reference<LogicalOperator> below = *op.children[0];
	while (below.get().type == LogicalOperatorType::LOGICAL_PROJECTION && below.get().children.size() == 1) {
		projections.push_back(below.get().Cast<LogicalProjection>());
		below = *below.get().children[0];
	}
	if (!IsUnionAll(below.get()) || !HasClusterScan(below.get())) {
		return false;
	}
	auto &union_all = below.get().Cast<LogicalSetOperation>();
	const bool is_top_n = op.type == LogicalOperatorType::LOGICAL_TOP_N;
	const string kind = is_top_n ? "topn" : "limit";
	idx_t count;
	vector<BoundOrderByNode> orders;
	if (is_top_n) {
		auto &top_n = op.Cast<LogicalTopN>();
		if (top_n.limit == 0 || top_n.limit > NumericLimits<idx_t>::Maximum() - top_n.offset) {
			return false;
		}
		count = top_n.limit + top_n.offset;
		// (the order on the columns of the UNION ALL)
		for (auto &order : top_n.orders) {
			auto expr = order.expression->Copy();
			if (expr->IsVolatile()) {
				Note("no-union-all-pushdown", "topn: its order is volatile");
				return false;
			}
			for (auto &projection : projections) {
				if (!ThroughProjection(expr, projection.get())) {
					Note("no-union-all-pushdown", "topn: its order is of a volatile column");
					return false;
				}
			}
			orders.emplace_back(order.type, order.null_order, std::move(expr));
		}
	} else {
		auto &limit = op.Cast<LogicalLimit>();
		const auto limit_type = limit.limit_val.Type();
		const auto offset_type = limit.offset_val.Type();
		if (limit_type == LimitNodeType::CONSTANT_PERCENTAGE || limit_type == LimitNodeType::EXPRESSION_PERCENTAGE) {
			Note("no-union-all-pushdown", "limit: a percentage of the rows");
			return false;
		}
		if (limit_type == LimitNodeType::EXPRESSION_VALUE || offset_type == LimitNodeType::EXPRESSION_VALUE ||
		    offset_type == LimitNodeType::EXPRESSION_PERCENTAGE) {
			Note("no-union-all-pushdown", "limit: its value is not a constant");
			return false;
		}
		if (limit_type != LimitNodeType::CONSTANT_VALUE) {
			return false;
		}
		const idx_t offset = offset_type == LimitNodeType::CONSTANT_VALUE ? limit.offset_val.GetConstantValue() : 0;
		count = limit.limit_val.GetConstantValue();
		if (count > idx_t(NumericLimits<int64_t>::Maximum()) - offset) {
			return false;
		}
		count += offset;
	}
	const auto union_bindings = union_all.GetColumnBindings();
	for (auto &input_op : union_all.children) {
		if (input_op->GetColumnBindings().size() != union_bindings.size()) {
			return false;
		}
	}
	for (auto &input_op : union_all.children) {
		unique_ptr<LogicalOperator> copy;
		if (is_top_n) {
			// (each input has the columns of the UNION ALL, position by position)
			ColumnBindingReplacer replacer;
			replacer.AddReplacements(union_bindings, input_op->GetColumnBindings());
			vector<BoundOrderByNode> input_orders;
			for (auto &order : orders) {
				input_orders.push_back(order.Copy());
				replacer.VisitExpression(&input_orders.back().expression);
			}
			copy = make_uniq<LogicalTopN>(std::move(input_orders), count, 0);
		} else {
			copy =
			    make_uniq<LogicalLimit>(BoundLimitNode::ConstantValue(NumericCast<int64_t>(count)), BoundLimitNode());
		}
		if (input_op->has_estimated_cardinality) {
			copy->SetEstimatedCardinality(MinValue(input_op->estimated_cardinality, count));
		}
		copy->children.push_back(std::move(input_op));
		copy->ResolveOperatorTypes();
		input_op = std::move(copy);
	}
	Note("union-all-pushdown",
	     StringUtil::Format("%s %llu: into the %llu inputs of a UNION ALL", kind, count, union_all.children.size()));
	return true;
}

void Cutter::PushIntoUnions(unique_ptr<LogicalOperator> &plan) {
	// (top down: a copy above an input that is a UNION ALL itself is pushed into its inputs next)
	if (plan->type == LogicalOperatorType::LOGICAL_LIMIT || plan->type == LogicalOperatorType::LOGICAL_TOP_N) {
		PushIntoUnion(*plan);
	}
	for (auto &child : plan->children) {
		PushIntoUnions(child);
	}
}

bool Cutter::BroadcastIntoUnion(unique_ptr<LogicalOperator> &op, ColumnBindingReplacer &rebind, string &detail) {
	if (op->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN || op->children.size() != 2 ||
	    !op->expressions.empty()) {
		return false;
	}
	auto &join = op->Cast<LogicalComparisonJoin>();
	if (!union_broadcast_joins.count(op.get())) {
		return false;
	}
	bool allowed[2];
	if (!SharedSides(join.join_type, allowed) || !join.duplicate_eliminated_columns.empty()) {
		return false;
	}
	for (idx_t side = 0; side < 2; side++) {
		auto &setop = join.children[side];
		if (!allowed[side] || !IsUnionAll(*setop) || setop->children.size() > MAX_UNION_BROADCAST_INPUTS) {
			continue;
		}
		const idx_t other = 1 - side;
		// (each input is then a tree the workers share the scan of, or run in stages; its columns are those of the
		// UNION ALL, position by position, which the projection maps of the join count on)
		bool inputs = true;
		const auto column_count = setop->GetColumnBindings().size();
		for (auto &input_op : setop->children) {
			inputs = inputs && IsStageTree(*input_op) && input_op->GetColumnBindings().size() == column_count;
		}
		string why;
		if (!inputs || ChooseBroadcast(join, other) == BroadcastMode::NONE ||
		    !WorkersCanEvaluateTree(*join.children[other], false, false, why) ||
		    HasParameter(*join.children[other])) {
			continue;
		}
		auto &binder = input.optimizer.binder;
		auto &union_all = setop->Cast<LogicalSetOperation>();
		op->ResolveOperatorTypes();
		const auto old_bindings = op->GetColumnBindings();
		const idx_t input_count = union_all.children.size();
		const auto union_bindings = setop->GetColumnBindings();
		const auto broadcast_bindings = join.children[other]->GetColumnBindings();
		const idx_t union_rows = setop->has_estimated_cardinality ? setop->estimated_cardinality : 0;
		vector<unique_ptr<LogicalOperator>> joins;
		for (idx_t i = 0; i < input_count; i++) {
			auto branch = std::move(union_all.children[i]);
			const auto branch_bindings = branch->GetColumnBindings();
			LogicalOperatorDeepCopy deep_copy(binder, nullptr);
			auto copy = deep_copy.DeepCopy(join.children[other]);
			// (a copy of a scan of files is bound again and has lost its mark)
			MarkFileScans(context, *copy, nullptr);
			const auto copy_bindings = copy->GetColumnBindings();
			auto branch_join = make_uniq<LogicalComparisonJoin>(join.join_type);
			for (auto &condition : join.conditions) {
				branch_join->conditions.push_back(condition.Copy());
			}
			branch_join->mark_types = join.mark_types;
			branch_join->convert_mark_to_semi = join.convert_mark_to_semi;
			branch_join->left_projection_map = join.left_projection_map;
			branch_join->right_projection_map = join.right_projection_map;
			if (join.join_type == JoinType::MARK) {
				branch_join->mark_index = binder.GenerateTableIndex();
			}
			if (join.has_estimated_cardinality && branch->has_estimated_cardinality && union_rows > 0) {
				branch_join->SetEstimatedCardinality(
				    MaxValue<idx_t>(1, idx_t(double(join.estimated_cardinality) *
				                             double(branch->estimated_cardinality) / double(union_rows))));
			}
			// The join refers to the columns of this input and of its copy of the other side
			ColumnBindingReplacer replacer;
			replacer.AddReplacements(union_bindings, branch_bindings);
			replacer.AddReplacements(broadcast_bindings, copy_bindings);
			if (side == 0) {
				branch_join->children.push_back(std::move(branch));
				branch_join->children.push_back(std::move(copy));
			} else {
				branch_join->children.push_back(std::move(copy));
				branch_join->children.push_back(std::move(branch));
			}
			for (auto &condition : branch_join->conditions) {
				replacer.VisitExpression(&condition.LeftReference());
				replacer.VisitExpression(&condition.RightReference());
			}
			branch_join->ResolveOperatorTypes();
			optional_idx tag;
			if (filter_trial && join.filter_pushdown && side == 0) {
				auto entry = filter_trial->joins.find(join.filter_pushdown.get());
				if (entry != filter_trial->joins.end()) {
					tag = entry->second;
				}
			}
			if (tag.IsValid()) {
				// (the scans it filters are on its probe side, the UNION ALL: of those, the ones of this input)
				duckdb::unordered_set<const DynamicTableFilterSet *> input_filters;
				CollectDynamicFilters(*branch_join->children[side], input_filters);
				auto pushdown = make_uniq<JoinFilterPushdownInfo>();
				pushdown->join_condition = join.filter_pushdown->join_condition;
				pushdown->build_side_has_filter = join.filter_pushdown->build_side_has_filter;
				for (auto &probe : join.filter_pushdown->probe_info) {
					if (probe.dynamic_filters && input_filters.count(probe.dynamic_filters.get())) {
						pushdown->probe_info.push_back(probe);
					}
				}
				filter_trial->joins[pushdown.get()] = tag.GetIndex();
				filter_trial->copies.insert(pushdown.get());
				branch_join->filter_pushdown = std::move(pushdown);
			}
			joins.push_back(std::move(branch_join));
		}
		if (filter_trial && join.filter_pushdown) {
			// (freed with the join below: its address may be that of another one next)
			filter_trial->joins.erase(join.filter_pushdown.get());
			filter_trial->copies.erase(join.filter_pushdown.get());
		}
		auto result =
		    make_uniq<LogicalSetOperation>(binder.GenerateTableIndex(), old_bindings.size(), std::move(joins),
		                                   LogicalOperatorType::LOGICAL_UNION, true, union_all.allow_out_of_order);
		if (join.has_estimated_cardinality) {
			result->SetEstimatedCardinality(join.estimated_cardinality);
		}
		result->ResolveOperatorTypes();
		const auto new_bindings = result->GetColumnBindings();
		detail = StringUtil::Format("%s join: into the %llu inputs of a UNION ALL, its %s side broadcast",
		                            EnumUtil::ToString(join.join_type), input_count, other == 0 ? "left" : "right");
		op = std::move(result);
		rebind.AddReplacements(old_bindings, new_bindings);
		return true;
	}
	return false;
}

namespace {

//! Marks in `marked` the joins below `op` that BroadcastIntoUnions may push: `chain` holds the joins above `op`
//! whose child it is, each a child of the one before, top first
void MarkUnionBroadcasts(LogicalOperator &op, vector<LogicalOperator *> &chain,
                         duckdb::unordered_set<const LogicalOperator *> &marked) {
	if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN || op.children.size() != 2) {
		for (auto &child : op.children) {
			vector<LogicalOperator *> fresh;
			MarkUnionBroadcasts(*child, fresh, marked);
		}
		return;
	}
	chain.push_back(&op);
	for (idx_t side = 0; side < 2; side++) {
		if (!IsUnionAll(*op.children[side])) {
			continue;
		}
		// The chain from the top down to this join, each with the child it goes on with
		bool drops = false;
		for (idx_t i = 0; i < chain.size() && !drops; i++) {
			auto &join = chain[i]->Cast<LogicalComparisonJoin>();
			const LogicalOperator *next = i + 1 < chain.size() ? chain[i + 1] : op.children[side].get();
			const idx_t other = join.children[0].get() == next ? 1 : 0;
			const bool dropping = join.join_type == JoinType::INNER || join.join_type == JoinType::SEMI ||
			                      join.join_type == JoinType::RIGHT_SEMI;
			drops = dropping && IsFiltered(*join.children[other]);
		}
		if (drops) {
			marked.insert(chain.begin(), chain.end());
		}
	}
	for (auto &child : op.children) {
		MarkUnionBroadcasts(*child, chain, marked);
	}
	chain.pop_back();
}

//! BroadcastIntoUnion of every operator of `op`, children first. `rebind` holds what each push replaced, in the
//! order of the pushes: an operator is rebound once, when it is reached, before it is looked at itself (what refers
//! to a join that is pushed is above it, and is reached after it)
void BroadcastBottomUp(Cutter &cutter, unique_ptr<LogicalOperator> &op, ColumnBindingReplacer &rebind) {
	for (auto &child : op->children) {
		BroadcastBottomUp(cutter, child, rebind);
	}
	// (each replacement in turn: a column of a join pushed first may be one of a join pushed above it next)
	rebind.VisitOperatorBindings(*op);
	string detail;
	if (cutter.BroadcastIntoUnion(op, rebind, detail)) {
		cutter.Note("union-all-broadcast", detail);
	}
}

} // namespace

void Cutter::BroadcastIntoUnions(unique_ptr<LogicalOperator> &plan) {
	// Which joins may be pushed: those of a chain of joins above a UNION ALL (each a child of the next) of which one
	// drops the rows of the UNION ALL that do not match a side that is filtered (an INNER or SEMI join). A chain of
	// joins that keep every row saves no exchange: the same rows cross, wider by the columns of the sides every
	// worker gets (TPC-DS q2: 21.6 million rows either way, 11% slower when pushed). The optimizer's estimates do not
	// tell them apart: it takes a join with a filtered dimension table to keep every row as well (q5, q54).
	union_broadcast_joins.clear();
	vector<LogicalOperator *> chain;
	MarkUnionBroadcasts(*plan, chain, union_broadcast_joins);
	// What is above a join that is pushed refers to the columns of the UNION ALL in its place before a join above is
	// looked at (bottom up: it may be pushed into the same inputs next)
	ColumnBindingReplacer rebind;
	BroadcastBottomUp(*this, plan, rebind);
}

} // namespace skein
