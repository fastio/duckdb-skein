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
//===----------------------------------------------------------------------===//
#include "skein/planner/cutter.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/logical_operator_deep_copy.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"

namespace skein {

using namespace duckdb;

namespace {

bool IsUnionAll(const LogicalOperator &op) {
	return op.type == LogicalOperatorType::LOGICAL_UNION && op.Cast<LogicalSetOperation>().setop_all;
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

} // namespace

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
	if (!JoinSharedSides(join.join_type, allowed) || !join.duplicate_eliminated_columns.empty()) {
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
		    HasStatementParameter(*join.children[other])) {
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
			joins.push_back(std::move(branch_join));
		}
		auto result = make_uniq<LogicalSetOperation>(binder.GenerateTableIndex(), old_bindings.size(), std::move(joins),
		                                             LogicalOperatorType::LOGICAL_UNION, true,
		                                             union_all.allow_out_of_order);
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

void Cutter::BroadcastIntoUnions(unique_ptr<LogicalOperator> &plan) {
	// Which joins may be pushed: those of a chain of joins above a UNION ALL (each a child of the next) of which one
	// drops the rows of the UNION ALL that do not match a side that is filtered (an INNER or SEMI join). A chain of
	// joins that keep every row saves no exchange: the same rows cross, wider by the columns of the sides every
	// worker gets (TPC-DS q2: 21.6 million rows either way, 11% slower when pushed). The optimizer's estimates do not
	// tell them apart: it takes a join with a filtered dimension table to keep every row as well (q5, q54).
	union_broadcast_joins.clear();
	std::function<void(LogicalOperator &, vector<LogicalOperator *> &)> mark = [&](LogicalOperator &op,
	                                                                                vector<LogicalOperator *> &chain) {
		if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN || op.children.size() != 2) {
			for (auto &child : op.children) {
				vector<LogicalOperator *> fresh;
				mark(*child, fresh);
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
				union_broadcast_joins.insert(chain.begin(), chain.end());
			}
		}
		for (auto &child : op.children) {
			mark(*child, chain);
		}
		chain.pop_back();
	};
	vector<LogicalOperator *> chain;
	mark(*plan, chain);
	std::function<void(unique_ptr<LogicalOperator> &)> visit = [&](unique_ptr<LogicalOperator> &op) {
		for (auto &child : op->children) {
			visit(child);
		}
		string detail;
		ColumnBindingReplacer rebind;
		if (BroadcastIntoUnion(op, rebind, detail)) {
			// What is above the join refers to the columns of the UNION ALL in its place, before a join above is
			// looked at (bottom up: it may be pushed into the same inputs next)
			rebind.VisitOperator(*plan);
			Note("union-all-broadcast", detail);
		}
	};
	visit(plan);
}

} // namespace skein
