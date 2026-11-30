// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// How the rows of a stage are spread over its tasks (skein_exchange_elimination)
//
// The tasks of a stage each get the rows whose keys hash to them: the sender hashes the key columns in their order
// and takes the bucket from the hash and the number of tasks, which every stage that is no SINGLE one has the same of
// (ExchangeBuckets, BuildStageGraph). Rows with equal keys are on one task, and so are rows with equal values in any
// columns that hold all of those keys. An operator that needs its rows spread by some of its columns, a window by its
// partition keys, an aggregate by its groups, a join by its keys, has no exchange of its own when its input is
// spread like that already: it runs in the stage of its input. Two inputs of a join or a set operation are spread
// alike when each is hashed on the same keys, of the same types, in the same order.
//
// Deliver tells, without changing the plan, how PlaceStage would spread the rows of an operator; the Plan functions
// decide, the same for Deliver and for PlaceStage, where an operator's keys come from. Where an operator has to be
// hashed, it takes of its keys those the operator above asks for, so that the operator above needs no exchange.
//===----------------------------------------------------------------------===//
#include "skein/planner/cutter.hpp"
#include "skein/planner/plan_helpers.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/hash.hpp"
#include "duckdb/planner/column_binding_map.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/operator/logical_distinct.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"

#include <algorithm>

namespace skein {

using namespace duckdb;

namespace {

bool Contains(const vector<ColumnBinding> &columns, const ColumnBinding &column) {
	return std::find(columns.begin(), columns.end(), column) != columns.end();
}

//! The column `expr` is, when it is one
bool ColumnOf(const Expression &expr, ColumnBinding &column) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
		return false;
	}
	column = expr.Cast<BoundColumnRefExpression>().Binding();
	return true;
}

//! Whether `a` and `b` are the columns `left` and `right`, in either order
bool IsPair(const Expression &a, const Expression &b, const ColumnBinding &left, const ColumnBinding &right) {
	ColumnBinding x, y;
	if (!ColumnOf(a, x) || !ColumnOf(b, y)) {
		return false;
	}
	return (x == left && y == right) || (x == right && y == left);
}

//! COALESCE(l, r), or CASE WHEN l IS NOT NULL THEN l ELSE r END, of `left` and `right` in either order and of their
//! type: what holds the key of a join whatever side a row comes from
bool IsCoalesceOf(const Expression &expr, const ColumnBinding &left, const ColumnBinding &right) {
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_OPERATOR &&
	    expr.GetExpressionType() == ExpressionType::OPERATOR_COALESCE) {
		auto &children = expr.Cast<BoundOperatorExpression>().GetChildren();
		return children.size() == 2 && children[0]->GetReturnType() == expr.GetReturnType() &&
		       children[1]->GetReturnType() == expr.GetReturnType() && IsPair(*children[0], *children[1], left, right);
	}
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_CASE) {
		return false;
	}
	auto &case_expr = expr.Cast<BoundCaseExpression>();
	auto &checks = case_expr.CaseChecks();
	if (checks.size() != 1) {
		return false;
	}
	auto &when = *checks[0].when_expr;
	auto &then = *checks[0].then_expr;
	auto &otherwise = case_expr.Else();
	if (when.GetExpressionClass() != ExpressionClass::BOUND_OPERATOR ||
	    when.GetExpressionType() != ExpressionType::OPERATOR_IS_NOT_NULL) {
		return false;
	}
	auto &tested = when.Cast<BoundOperatorExpression>().GetChildren();
	ColumnBinding tested_column, then_column;
	if (tested.size() != 1 || !ColumnOf(*tested[0], tested_column) || !ColumnOf(then, then_column) ||
	    !(tested_column == then_column)) {
		return false;
	}
	return then.GetReturnType() == expr.GetReturnType() && otherwise.GetReturnType() == expr.GetReturnType() &&
	       IsPair(then, otherwise, left, right);
}

//! Whether the rows a join returns for a row of its left (right) side have that side's keys as they were
bool KeepsSide(JoinType type, idx_t side) {
	switch (type) {
	case JoinType::INNER:
		return true;
	case JoinType::LEFT:
	case JoinType::SEMI:
	case JoinType::ANTI:
	case JoinType::MARK:
	case JoinType::SINGLE:
		return side == 0;
	case JoinType::RIGHT:
	case JoinType::RIGHT_SEMI:
	case JoinType::RIGHT_ANTI:
		return side == 1;
	default:
		// (OUTER: the rows of one side alone have NULL for the keys of the other)
		return false;
	}
}

idx_t Cardinality(const LogicalOperator &op) {
	return op.has_estimated_cardinality ? op.estimated_cardinality : 0;
}

//! While the outermost of these lives the plan does not change: what Deliver finds is kept until then, and dropped
//! when the next outermost one begins (an operator it was of may be gone by then, and another at its address)
class DeliverScope {
public:
	explicit DeliverScope(Cutter &cutter) : depth(cutter.deliver_depth, cutter.deliver_depth + 1) {
		if (cutter.deliver_depth == 1) {
			cutter.deliver_cache.clear();
		}
	}

private:
	ScopedValue<idx_t> depth;
};

//! The targets of `distinct` that are columns
vector<ColumnBinding> TargetColumns(LogicalDistinct &distinct) {
	vector<ColumnBinding> result;
	for (auto &target : distinct.distinct_targets) {
		ColumnBinding column;
		if (ColumnOf(*target, column)) {
			result.push_back(column);
		}
	}
	return result;
}

} // namespace

vector<ColumnBinding> MapDownProjection(LogicalProjection &projection, const vector<ColumnBinding> &required) {
	vector<ColumnBinding> result;
	auto own = projection.GetColumnBindings();
	for (auto &column : required) {
		for (idx_t i = 0; i < own.size(); i++) {
			ColumnBinding child;
			if (own[i] == column && ColumnOf(*projection.expressions[i], child)) {
				if (!Contains(result, child)) {
					result.push_back(child);
				}
				break;
			}
		}
	}
	return result;
}

Partitioning MapUpProjection(LogicalProjection &projection, const Partitioning &input) {
	if (!input.IsHash()) {
		return input;
	}
	auto own = projection.GetColumnBindings();
	Partitioning result;
	result.kind = Partitioning::Kind::HASH;
	for (auto &key : input.keys) {
		PartitionKey mapped;
		optional_idx left, right;
		for (idx_t i = 0; i < own.size(); i++) {
			auto &expr = *projection.expressions[i];
			ColumnBinding column;
			if (ColumnOf(expr, column)) {
				if (Contains(key.columns, column)) {
					mapped.columns.push_back(own[i]);
				}
				if (key.has_pair && column == key.left && !left.IsValid()) {
					left = i;
				}
				if (key.has_pair && column == key.right && !right.IsValid()) {
					right = i;
				}
			} else if (key.has_pair && IsCoalesceOf(expr, key.left, key.right)) {
				mapped.columns.push_back(own[i]);
			}
		}
		if (left.IsValid() && right.IsValid()) {
			mapped.has_pair = true;
			mapped.left = own[left.GetIndex()];
			mapped.right = own[right.GetIndex()];
		}
		if (mapped.columns.empty() && !mapped.has_pair) {
			return Partitioning();
		}
		result.keys.push_back(std::move(mapped));
	}
	return result;
}

Partitioning Partitioning::Hash(const vector<ColumnBinding> &columns) {
	Partitioning result;
	if (columns.empty()) {
		return result;
	}
	result.kind = Kind::HASH;
	for (auto &column : columns) {
		PartitionKey key;
		key.columns.push_back(column);
		result.keys.push_back(std::move(key));
	}
	return result;
}

vector<idx_t> Partitioning::PositionsIn(const vector<ColumnBinding> &columns) const {
	vector<idx_t> result;
	if (!IsHash()) {
		return result;
	}
	for (auto &key : keys) {
		optional_idx found;
		for (idx_t i = 0; i < columns.size() && !found.IsValid(); i++) {
			if (Contains(key.columns, columns[i]) && std::find(result.begin(), result.end(), i) == result.end()) {
				found = i;
			}
		}
		if (!found.IsValid()) {
			return vector<idx_t>();
		}
		result.push_back(found.GetIndex());
	}
	return result;
}

bool Partitioning::Within(const vector<ColumnBinding> &columns) const {
	if (!IsHash()) {
		return false;
	}
	for (auto &key : keys) {
		bool held = false;
		for (auto &column : key.columns) {
			held = held || Contains(columns, column);
		}
		if (!held) {
			return false;
		}
	}
	return true;
}

Partitioning Partitioning::Restrict(const vector<ColumnBinding> &output) const {
	if (kind != Kind::HASH) {
		return *this;
	}
	Partitioning result;
	result.kind = Kind::HASH;
	for (auto &key : keys) {
		PartitionKey kept;
		for (auto &column : key.columns) {
			if (Contains(output, column)) {
				kept.columns.push_back(column);
			}
		}
		if (key.has_pair && Contains(output, key.left) && Contains(output, key.right)) {
			kept.has_pair = true;
			kept.left = key.left;
			kept.right = key.right;
		}
		if (kept.columns.empty() && !kept.has_pair) {
			return Partitioning();
		}
		result.keys.push_back(std::move(kept));
	}
	return result;
}

string Partitioning::ToString() const {
	switch (kind) {
	case Kind::ANY:
		return "ANY";
	case Kind::SINGLE:
		return "SINGLE";
	default:
		break;
	}
	vector<string> names;
	for (auto &key : keys) {
		if (!key.columns.empty()) {
			names.push_back(key.columns[0].ToString());
		} else {
			names.push_back("COALESCE(" + key.left.ToString() + ", " + key.right.ToString() + ")");
		}
	}
	return "HASH(" + StringUtil::Join(names, ", ") + ")";
}

hash_t DeliverKeyHash::operator()(const DeliverKey &key) const {
	auto result = Hash(static_cast<uint64_t>(CastPointerToValue(key.op)));
	for (auto &column : key.required) {
		result = CombineHash(result, ColumnBindingHashFunction()(column));
	}
	return result;
}

Partitioning Cutter::Deliver(LogicalOperator &op, const vector<ColumnBinding> &required) {
	// (a join below is planned once per side and what it asks for: without the cache, again for each operator above)
	DeliverScope scope(*this);
	DeliverKey key {&op, required};
	auto cached = deliver_cache.find(key);
	if (cached != deliver_cache.end()) {
		return cached->second;
	}
	auto result = DeliverUncached(op, required);
	deliver_cache.emplace(std::move(key), result);
	return result;
}

Partitioning Cutter::DeliverUncached(LogicalOperator &op, const vector<ColumnBinding> &required) {
	// (as PlaceStage goes: a scan the workers share comes first)
	if (ShardScan(op)) {
		return Partitioning();
	}
	if (IsCteLeaf(op)) {
		// (the CTE sends its rows hashed on what is asked of it, when that is columns of it)
		return CteLeafColumns(op, required).empty() ? Partitioning() : Partitioning::Hash(required);
	}
	if (IsChainLink(op)) {
		if (op.type == LogicalOperatorType::LOGICAL_FILTER) {
			return Deliver(*op.children[0], required).Restrict(op.GetColumnBindings());
		}
		auto &projection = op.Cast<LogicalProjection>();
		return MapUpProjection(projection, Deliver(*op.children[0], MapDownProjection(projection, required)));
	}
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
		auto &aggr = op.Cast<LogicalAggregate>();
		if (aggr.groups.empty()) {
			return stage_graph ? Partitioning::Single() : Partitioning();
		}
		if (aggr.grouping_sets.size() > 1 || !aggr.grouping_functions.empty()) {
			// (hashed on a grouping id too, which is no column of it)
			return Partitioning();
		}
		vector<ColumnBinding> groups;
		for (idx_t g = 0; g < aggr.groups.size(); g++) {
			groups.emplace_back(aggr.group_index, ProjectionIndex(g));
		}
		if (ExportsEveryState(aggr)) {
			return Partitioning::Hash(groups);
		}
		auto plan = PlanAggregate(aggr, required);
		if (plan.one_phase) {
			return AggregateOutput(aggr, Deliver(*aggr.children[0], plan.child_required));
		}
		vector<ColumnBinding> keys;
		for (auto g : plan.keys) {
			keys.push_back(groups[g]);
		}
		return Partitioning::Hash(keys);
	}
	case LogicalOperatorType::LOGICAL_WINDOW: {
		auto &window = op.Cast<LogicalWindow>();
		if (WindowKeys(window).empty()) {
			return Partitioning::Single();
		}
		auto plan = PlanWindow(window, required);
		if (plan.kept) {
			return Deliver(*window.children[0], plan.keys).Restrict(op.GetColumnBindings());
		}
		// (a window returns the columns of its input as they are)
		return Partitioning::Hash(plan.keys);
	}
	case LogicalOperatorType::LOGICAL_DISTINCT:
		if (!stage_graph) {
			break;
		}
		return Deliver(*op.children[0], DistinctRequired(op, required)).Restrict(op.GetColumnBindings());
	case LogicalOperatorType::LOGICAL_UNION:
	case LogicalOperatorType::LOGICAL_INTERSECT:
	case LogicalOperatorType::LOGICAL_EXCEPT: {
		if (!stage_graph) {
			break;
		}
		auto plan = PlanSetOp(op, required);
		auto own = op.GetColumnBindings();
		vector<ColumnBinding> keys;
		for (auto column : plan.columns) {
			keys.push_back(own[column]);
		}
		return Partitioning::Hash(keys);
	}
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT: {
		auto shared = StageSide(op);
		if (shared.IsValid()) {
			return Deliver(*op.children[shared.GetIndex()], required).Restrict(op.GetColumnBindings());
		}
		string why;
		if (op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT || !HasShuffleKeys(op, why)) {
			return stage_graph ? Partitioning::Single() : Partitioning();
		}
		auto &join = op.Cast<LogicalComparisonJoin>();
		return JoinOutput(join, PlanJoin(join, required).conditions);
	}
	default:
		break;
	}
	return Partitioning();
}

vector<ColumnBinding> Cutter::SideKeys(LogicalComparisonJoin &join, idx_t side, const vector<idx_t> &conditions) {
	vector<ColumnBinding> result;
	for (auto c : conditions) {
		auto &condition = join.conditions[c];
		ColumnBinding column;
		if (ColumnOf(side == 0 ? condition.GetLHS() : condition.GetRHS(), column) && !Contains(result, column)) {
			result.push_back(column);
		}
	}
	return result;
}

vector<idx_t> Cutter::MatchConditions(LogicalComparisonJoin &join, idx_t side, const Partitioning &partitioning) {
	vector<idx_t> result;
	if (!partitioning.IsHash()) {
		return result;
	}
	for (auto &key : partitioning.keys) {
		optional_idx found;
		for (idx_t c = 0; c < join.conditions.size() && !found.IsValid(); c++) {
			auto &condition = join.conditions[c];
			if (!IsEquality(condition) || std::find(result.begin(), result.end(), c) != result.end()) {
				continue;
			}
			ColumnBinding column;
			if (ColumnOf(side == 0 ? condition.GetLHS() : condition.GetRHS(), column) &&
			    Contains(key.columns, column)) {
				found = c;
			}
		}
		if (!found.IsValid()) {
			return vector<idx_t>();
		}
		result.push_back(found.GetIndex());
	}
	return result;
}

JoinPlan Cutter::PlanJoin(LogicalComparisonJoin &join, const vector<ColumnBinding> &required) {
	// (it asks Deliver of a side more than once: what it found the first time holds until it returns)
	DeliverScope scope(*this);
	JoinPlan plan;
	vector<idx_t> equalities;
	for (idx_t c = 0; c < join.conditions.size(); c++) {
		if (IsEquality(join.conditions[c])) {
			equalities.push_back(c);
		}
	}
	// The keys the operator above asks for, in its order; all of them when it asks for none
	vector<idx_t> wanted;
	for (auto &column : required) {
		for (auto c : equalities) {
			auto &condition = join.conditions[c];
			ColumnBinding left, right;
			const bool is_left = ColumnOf(condition.GetLHS(), left) && left == column;
			const bool is_right = ColumnOf(condition.GetRHS(), right) && right == column;
			if ((is_left || is_right) && std::find(wanted.begin(), wanted.end(), c) == wanted.end()) {
				wanted.push_back(c);
				break;
			}
		}
	}
	if (wanted.empty()) {
		wanted = equalities;
	}
	vector<idx_t> matched[2];
	for (idx_t side = 0; side < 2; side++) {
		matched[side] = MatchConditions(join, side, Deliver(*join.children[side], SideKeys(join, side, wanted)));
	}
	if (!matched[0].empty() && matched[0] == matched[1]) {
		plan.conditions = matched[0];
		plan.kept[0] = plan.kept[1] = true;
		return plan;
	}
	// One side stays where it is, the one with more rows when both could: the other is hashed on its keys
	optional_idx kept;
	for (idx_t side = 0; side < 2; side++) {
		if (matched[side].empty()) {
			continue;
		}
		if (!kept.IsValid() || Cardinality(*join.children[side]) > Cardinality(*join.children[kept.GetIndex()])) {
			kept = side;
		}
	}
	if (!kept.IsValid()) {
		plan.conditions = wanted;
		return plan;
	}
	const auto side = kept.GetIndex();
	plan.conditions = matched[side];
	plan.kept[side] = true;
	const auto other = 1 - side;
	plan.kept[other] =
	    MatchConditions(join, other, Deliver(*join.children[other], SideKeys(join, other, plan.conditions))) ==
	    plan.conditions;
	return plan;
}

Partitioning Cutter::JoinOutput(LogicalComparisonJoin &join, const vector<idx_t> &conditions) {
	Partitioning result;
	if (conditions.empty()) {
		return result;
	}
	result.kind = Partitioning::Kind::HASH;
	for (auto c : conditions) {
		auto &condition = join.conditions[c];
		PartitionKey key;
		ColumnBinding left, right;
		const bool has_left = ColumnOf(condition.GetLHS(), left);
		const bool has_right = ColumnOf(condition.GetRHS(), right);
		if (has_left && KeepsSide(join.join_type, 0)) {
			key.columns.push_back(left);
		}
		if (has_right && KeepsSide(join.join_type, 1)) {
			key.columns.push_back(right);
		}
		if (has_left && has_right) {
			key.has_pair = true;
			key.left = left;
			key.right = right;
		}
		result.keys.push_back(std::move(key));
	}
	return result.Restrict(join.GetColumnBindings());
}

AggregatePlan Cutter::PlanAggregate(LogicalAggregate &aggr, const vector<ColumnBinding> &required) {
	DeliverScope scope(*this);
	AggregatePlan plan;
	const idx_t group_count = aggr.groups.size();
	for (auto &column : required) {
		if (column.table_index == aggr.group_index && column.column_index.GetIndex() < group_count &&
		    std::find(plan.keys.begin(), plan.keys.end(), column.column_index.GetIndex()) == plan.keys.end()) {
			plan.keys.push_back(column.column_index.GetIndex());
		}
	}
	if (plan.keys.empty()) {
		for (idx_t g = 0; g < group_count; g++) {
			plan.keys.push_back(g);
		}
	}
	for (auto g : plan.keys) {
		ColumnBinding column;
		if (ColumnOf(*aggr.groups[g], column) && !Contains(plan.child_required, column)) {
			plan.child_required.push_back(column);
		}
	}
	// (states already exported, or several grouping sets: merged as they are, in two phases; so are the states each
	// input of a UNION ALL exports, PlaceAggregateIntoUnion)
	string kept_above;
	if (aggr.grouping_sets.size() <= 1 && aggr.grouping_functions.empty() && !ExportsEveryState(aggr) &&
	    !AggregateUnion(aggr, kept_above)) {
		plan.one_phase = AggregateOutput(aggr, Deliver(*aggr.children[0], plan.child_required)).IsHash();
	}
	return plan;
}

Partitioning Cutter::AggregateOutput(LogicalAggregate &aggr, const Partitioning &input) {
	Partitioning result;
	if (!input.IsHash()) {
		return result;
	}
	result.kind = Partitioning::Kind::HASH;
	for (auto &key : input.keys) {
		PartitionKey mapped;
		for (idx_t g = 0; g < aggr.groups.size(); g++) {
			ColumnBinding column;
			if (ColumnOf(*aggr.groups[g], column) && Contains(key.columns, column)) {
				mapped.columns.emplace_back(aggr.group_index, ProjectionIndex(g));
			}
		}
		if (mapped.columns.empty()) {
			return Partitioning();
		}
		result.keys.push_back(std::move(mapped));
	}
	return result;
}

WindowPlan Cutter::PlanWindow(LogicalWindow &window, const vector<ColumnBinding> &required) {
	DeliverScope scope(*this);
	WindowPlan plan;
	auto keys = WindowKeys(window);
	for (auto &column : required) {
		if (Contains(keys, column) && !Contains(plan.keys, column)) {
			plan.keys.push_back(column);
		}
	}
	if (plan.keys.empty()) {
		plan.keys = keys;
	}
	plan.kept = Deliver(*window.children[0], plan.keys).Within(keys);
	return plan;
}

SetOpPlan Cutter::PlanSetOp(LogicalOperator &setop, const vector<ColumnBinding> &required) {
	// (it asks Deliver of an input more than once: what it found the first time holds until it returns)
	DeliverScope scope(*this);
	SetOpPlan plan;
	const bool union_all =
	    setop.type == LogicalOperatorType::LOGICAL_UNION && setop.Cast<LogicalSetOperation>().setop_all;
	auto own = setop.GetColumnBindings();
	vector<idx_t> wanted;
	for (auto &column : required) {
		for (idx_t i = 0; i < own.size(); i++) {
			if (own[i] == column && std::find(wanted.begin(), wanted.end(), i) == wanted.end()) {
				wanted.push_back(i);
			}
		}
	}
	// A UNION ALL compares nothing: what is above it decides which columns may spread it. The others compare whole
	// rows: any of the columns do.
	const vector<idx_t> allowed = union_all ? wanted : vector<idx_t>();
	if (wanted.empty()) {
		for (idx_t i = 0; i < own.size(); i++) {
			wanted.push_back(i);
		}
	}
	auto columns_of = [&](idx_t child, const vector<idx_t> &positions) {
		auto bindings = setop.children[child]->GetColumnBindings();
		vector<ColumnBinding> result;
		for (auto p : positions) {
			result.push_back(bindings[p]);
		}
		return result;
	};
	auto positions_of = [&](idx_t child, const vector<idx_t> &positions) {
		auto spread = Deliver(*setop.children[child], columns_of(child, positions));
		auto result = spread.PositionsIn(setop.children[child]->GetColumnBindings());
		for (auto p : result) {
			if (!allowed.empty() && std::find(allowed.begin(), allowed.end(), p) == allowed.end()) {
				return vector<idx_t>();
			}
		}
		return result;
	};
	vector<vector<idx_t>> spread;
	optional_idx best;
	for (idx_t i = 0; i < setop.children.size(); i++) {
		spread.push_back(positions_of(i, wanted));
		if (!spread.back().empty() &&
		    (!best.IsValid() || Cardinality(*setop.children[i]) > Cardinality(*setop.children[best.GetIndex()]))) {
			best = i;
		}
	}
	plan.columns = best.IsValid() ? spread[best.GetIndex()] : wanted;
	for (idx_t i = 0; i < setop.children.size(); i++) {
		bool kept = spread[i] == plan.columns;
		if (!kept && best.IsValid() && plan.columns != wanted) {
			kept = positions_of(i, plan.columns) == plan.columns;
		}
		plan.kept.push_back(kept);
	}
	return plan;
}

vector<ColumnBinding> Cutter::DistinctRequired(LogicalOperator &distinct, const vector<ColumnBinding> &required) {
	auto targets = TargetColumns(distinct.Cast<LogicalDistinct>());
	vector<ColumnBinding> result;
	for (auto &column : required) {
		if (Contains(targets, column) && !Contains(result, column)) {
			result.push_back(column);
		}
	}
	return result.empty() ? targets : result;
}

void Cutter::CheckElided(const Partitioning &actual, const vector<ColumnBinding> &needed, const string &what) {
	// (Deliver and the Plan functions told PlaceStage how to spread it: an operator that runs without its exchange on
	// rows that are spread otherwise would return a wrong result)
	if (!actual.Within(needed)) {
		throw InternalException("exchange elimination: %s: its input is spread as %s, not by its keys", what,
		                        actual.ToString());
	}
}

void Cutter::NoteElidable(StageBuild &build, idx_t exchange, const string &what) {
	build.elidable.emplace_back(build.scan.exchanges[exchange].producer, what);
}

} // namespace skein
