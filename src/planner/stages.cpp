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
#include "skein/planner/cutter.hpp"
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

//! An operator of which the workers run a part on top of what is below it
bool IsSplitOperator(const LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
	case LogicalOperatorType::LOGICAL_DISTINCT:
	case LogicalOperatorType::LOGICAL_TOP_N:
	case LogicalOperatorType::LOGICAL_LIMIT:
	case LogicalOperatorType::LOGICAL_ORDER_BY:
		return op.children.size() == 1;
	default:
		return false;
	}
}

//! `aggr`, without a child, under its own table indexes
unique_ptr<LogicalAggregate> CopyAggregate(const LogicalAggregate &aggr) {
	vector<unique_ptr<Expression>> expressions;
	for (auto &expr : aggr.expressions) {
		expressions.push_back(expr->Copy());
	}
	auto copy = make_uniq<LogicalAggregate>(aggr.group_index, aggr.aggregate_index, std::move(expressions));
	copy->groupings_index = aggr.groupings_index;
	for (auto &group : aggr.groups) {
		copy->groups.push_back(group->Copy());
	}
	copy->grouping_sets = aggr.grouping_sets;
	copy->grouping_functions = aggr.grouping_functions;
	copy->distinct_validity = aggr.distinct_validity;
	for (auto &stats : aggr.group_stats) {
		copy->group_stats.push_back(stats ? stats->ToUnique() : nullptr);
	}
	if (aggr.has_estimated_cardinality) {
		copy->SetEstimatedCardinality(aggr.estimated_cardinality);
	}
	return copy;
}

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

bool HasShuffleKeys(const LogicalOperator &op, string &why) {
	if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN || op.children.size() != 2) {
		why = "not a join on a comparison of its sides";
		return false;
	}
	auto &join = op.Cast<LogicalComparisonJoin>();
	const auto name = EnumUtil::ToString(join.join_type) + " join";
	switch (join.join_type) {
	case JoinType::INNER:
	case JoinType::LEFT:
	case JoinType::RIGHT:
	case JoinType::OUTER:
	case JoinType::SEMI:
	case JoinType::ANTI:
	case JoinType::RIGHT_SEMI:
	case JoinType::RIGHT_ANTI:
		break;
	default:
		// (MARK: whether a row without a match is false or NULL depends on a NULL anywhere on the other side)
		why = name + ": what it returns for a row depends on all rows of the other side, of which a worker only has "
		             "those with the keys that hash to it";
		return false;
	}
	bool has_equality = false;
	for (auto &condition : join.conditions) {
		if (!IsEquality(condition)) {
			continue;
		}
		has_equality = true;
		if (condition.GetLHS().GetReturnType() != condition.GetRHS().GetReturnType()) {
			why = name + ": an equality between its sides compares values of different types";
			return false;
		}
	}
	if (!has_equality) {
		why = name + ": no equality between its sides to spread the rows by";
		return false;
	}
	return true;
}

namespace {

//! What CanShuffleJoin and CanSingleJoin ask of both sides of `op` (`name`: what the notes call it): each is
//! something the workers run in stages, and they can evaluate the join and all of both sides. Otherwise `why` says
//! what prevents it.
bool SidesRunInStages(Cutter &cutter, LogicalOperator &op, const string &name, string &why) {
	string reason;
	for (idx_t side = 0; side < 2; side++) {
		if (!cutter.IsStageSide(*op.children[side], reason)) {
			why = StringUtil::Format("%s: its %s side: %s", name, SIDE_NAMES[side], reason);
			return false;
		}
	}
	// Every worker evaluates the keys the same way: a row has to go where the rows it matches go.
	if (!cutter.WorkersCanEvaluate(op, false, reason)) {
		why = name + ": " + reason;
		return false;
	}
	for (idx_t side = 0; side < 2; side++) {
		if (!cutter.WorkersCanEvaluateTree(*op.children[side], false, true, reason)) {
			why = StringUtil::Format("%s: its %s side: %s", name, SIDE_NAMES[side], reason);
			return false;
		}
	}
	return true;
}

//! Whether one worker can finish `aggr`, an aggregate without group keys (skein_stage_graph): its input is a side the
//! workers run in stages (IsStageSide). Otherwise `why` says why.
bool CanStageSingleAggregate(Cutter &cutter, LogicalAggregate &aggr, string &why) {
	string reason;
	if (!cutter.IsStageSide(*aggr.children[0], reason)) {
		why = "an aggregate with no group keys whose input is not run by the workers: " + reason;
		return false;
	}
	return true;
}

//! Whether `op` (COMPARISON_JOIN, CROSS_PRODUCT) is one the workers can neither shuffle nor broadcast a side of, and
//! run instead in a SINGLE stage that reads both sides (stage_graph, both sides run in stages). Otherwise `why` says
//! why not.
bool CanSingleJoin(Cutter &cutter, LogicalOperator &op, string &why) {
	if (!cutter.stage_graph) {
		why = "skein_stage_graph is off";
		return false;
	}
	if (!cutter.shuffle_join) {
		why = "skein_shuffle_join is off";
		return false;
	}
	if (op.children.size() != 2 || (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
	                                op.type != LogicalOperatorType::LOGICAL_CROSS_PRODUCT)) {
		why = "not a join or a cross product";
		return false;
	}
	const auto name = op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT
	                      ? string("cross product")
	                      : EnumUtil::ToString(op.Cast<LogicalComparisonJoin>().join_type) + " join";
	string reason;
	if (HasShuffleKeys(op, reason)) {
		why = cutter.CanShuffleJoin(op, reason) ? name + ": the workers can shuffle it" : reason;
		return false;
	}
	if (!SidesRunInStages(cutter, op, name, why)) {
		return false;
	}
	// (last: what is asked above holds for a side that is broadcast too)
	if (cutter.StageSide(op).IsValid()) {
		why = name + ": the workers can share one side while each gets all of the other";
		return false;
	}
	return true;
}

//! SplitAggregate of `aggr` as a part of a stage, not as a cut of its own: what it notes when it fails is no note of
//! the statement, only `why` it fails
bool SplitForStage(Cutter &cutter, LogicalAggregate &aggr, AggregateSplit &split, string &why) {
	const auto noted = cutter.notes.size();
	if (cutter.SplitAggregate(aggr, split)) {
		return true;
	}
	D_ASSERT(cutter.notes.size() > noted);
	why = cutter.notes.back().detail;
	cutter.notes.resize(noted);
	return false;
}

} // namespace

bool Cutter::CanShuffleJoin(LogicalOperator &op, string &why) {
	if (!HasShuffleKeys(op, why)) {
		return false;
	}
	const auto name = EnumUtil::ToString(op.Cast<LogicalComparisonJoin>().join_type) + " join";
	return SidesRunInStages(*this, op, name, why);
}

bool Cutter::IsStageTree(LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET:
		// (a CTE whose body is cut into stages: its last stage writes what the leaf reads)
		return IsClusterScan(op) || IsCteLeaf(op);
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_PROJECTION:
		return op.children.size() == 1 && IsStageTree(*op.children[0]);
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
		if (op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT && !stage_graph) {
			return false;
		}
		if (ShardScan(op)) {
			return true;
		}
		if (!shuffle_join) {
			return false;
		}
		// (a side every worker reads in full comes first: fewer rows are exchanged for such a join)
		if (StageSide(op).IsValid()) {
			return true;
		}
		string why;
		if (HasShuffleKeys(op, why)) {
			return CanShuffleJoin(op, why);
		}
		return stage_graph && CanSingleJoin(*this, op, why);
	}
	default:
		return false;
	}
}

bool Cutter::IsStageSide(LogicalOperator &op, string &why) {
	reference<LogicalOperator> bottom = op;
	while (IsChainLink(bottom.get())) {
		bottom = *bottom.get().children[0];
	}
	if (bottom.get().type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY && bottom.get().children.size() == 1) {
		auto &aggr = bottom.get().Cast<LogicalAggregate>();
		if (stage_graph && aggr.groups.empty()) {
			return CanStageSingleAggregate(*this, aggr, why);
		}
		return CanStageAggregate(aggr, why);
	}
	if (stage_graph && bottom.get().type == LogicalOperatorType::LOGICAL_WINDOW) {
		return CanStageWindow(bottom.get().Cast<LogicalWindow>(), why);
	}
	if (stage_graph && IsSetOperation(bottom.get())) {
		return CanStageSetOp(bottom.get(), why);
	}
	if (stage_graph && bottom.get().type == LogicalOperatorType::LOGICAL_DISTINCT) {
		return CanStageDistinct(bottom.get(), why);
	}
	if (!IsStageTree(op)) {
		why = "more than scans, filters, projections and joins the workers run, or an aggregate of such";
		return false;
	}
	return true;
}

bool Cutter::CanStageAggregate(LogicalAggregate &aggr, string &why) {
	if (aggr.groups.empty()) {
		why = "an aggregate with no group keys: there is nothing to spread its rows by";
		return false;
	}
	if (aggr.grouping_sets.size() > 1 || !aggr.grouping_functions.empty()) {
		if (!stage_graph) {
			why = "an aggregate with grouping sets or a GROUPING() function";
			return false;
		}
		if (ExportsEveryState(aggr)) {
			// (what merges such states groups by the keys alone: there is no grouping id to tell the sets apart)
			why = "an aggregate that already exports its states, with grouping sets or a GROUPING() function";
			return false;
		}
	}
	if (!IsStageTree(*aggr.children[0])) {
		reference<LogicalOperator> bottom = *aggr.children[0];
		while (IsChainLink(bottom.get())) {
			bottom = *bottom.get().children[0];
		}
		string reason;
		if (!stage_graph || !IsSetOperation(bottom.get())) {
			why = "an aggregate of more than scans, filters, projections and joins the workers run";
			return false;
		}
		if (!CanStageSetOp(bottom.get(), reason)) {
			why = "an aggregate of a set operation the workers cannot run: " + reason;
			return false;
		}
	}
	// (it runs as a whole where the CTE sends the rows by its groups: PlaceAggregate)
	if (!CteGroupColumns(aggr).empty()) {
		return true;
	}
	if (ExportsEveryState(aggr)) {
		return CanStageExportedAggregate(aggr, why);
	}
	// (what SplitAggregate notes is about an aggregate that is cut: here it is only why the join is not)
	string reason;
	if (!CanSplitAggregate(aggr, reason)) {
		why = "an aggregate whose states the workers cannot hand each other: " + reason;
		return false;
	}
	return true;
}

bool Cutter::FindShuffleJoin(unique_ptr<LogicalOperator> &top, optional_ptr<StagePath> path) {
	reference<unique_ptr<LogicalOperator>> slot = top;
	string why;
	// (an operator the workers run a part of may be below projections and filters that join it in the last stage)
	bool above_split = true;
	while (true) {
		if (path) {
			path->slots.push_back(slot);
		}
		auto &current = *slot.get();
		if (IsChainLink(current)) {
			slot = current.children[0];
			continue;
		}
		if (above_split && IsSplitOperator(current)) {
			above_split = false;
			slot = current.children[0];
			continue;
		}
		above_split = false;
		if (IsCteLeaf(current)) {
			return true;
		}
		if (stage_graph && IsSetOperation(current)) {
			return CanStageSetOp(current, why);
		}
		if (stage_graph && current.type == LogicalOperatorType::LOGICAL_WINDOW) {
			return CanStageWindow(current.Cast<LogicalWindow>(), why);
		}
		// (a side every worker reads in full comes first: no rows are exchanged for such a join)
		const bool cross_product = stage_graph && current.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT;
		if ((current.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN && !cross_product) || ShardScan(current)) {
			return false;
		}
		auto side = StageSide(current);
		if (!side.IsValid()) {
			if (CanShuffleJoin(current, why)) {
				return true;
			}
			return stage_graph && CanSingleJoin(*this, current, why);
		}
		slot = current.children[side.GetIndex()];
	}
}

unique_ptr<LogicalOperator> &StageBuild::Keep(unique_ptr<LogicalOperator> op) {
	taken.push_back(make_uniq<unique_ptr<LogicalOperator>>(std::move(op)));
	return *taken.back();
}

void StageBuild::Rebind(unique_ptr<LogicalOperator> &root, const vector<ColumnBinding> &from,
                        const vector<ColumnBinding> &to) {
	ColumnBindingReplacer forward;
	forward.AddReplacements(from, to);
	forward.VisitOperator(*root);
	undo.push_back([&root, from, to]() {
		ColumnBindingReplacer back;
		back.AddReplacements(to, from);
		back.VisitOperator(*root);
	});
}

void StageBuild::TakeBack() {
	// (the scans first: where one was may be what a later step moves)
	RestoreScans(swapped);
	while (!undo.empty()) {
		undo.back()();
		undo.pop_back();
	}
}

namespace {

//! Puts what reads `exchange` in the place of child `child_index` of `parent`, which is in the plan `root` and returned
//! `types` under `bindings` (with the estimate `cardinality` when `has_cardinality`): a skein_exchange_scan of what the
//! stage writes (`output_types`, the states of an aggregate as their layouts), below a projection that restores the
//! states as `types` has them (always one with `always`: a stage hashed on computed keys writes more columns). What
//! referred to the child refers to the reader then.
void PlaceReader(Cutter &cutter, unique_ptr<LogicalOperator> &root, LogicalOperator &parent, idx_t child_index,
                 StageBuild &build, idx_t exchange, const vector<LogicalType> &output_types,
                 const vector<LogicalType> &types, bool always, const vector<ColumnBinding> &bindings,
                 bool has_cardinality, idx_t cardinality) {
	const auto reader_index = cutter.input.optimizer.binder.GenerateTableIndex();
	unique_ptr<LogicalOperator> reader = MakeExchangeScan(exchange, StateLayouts(output_types), reader_index);
	auto restorer = cutter.StateRestorer(types, reader_index, always);
	if (restorer) {
		if (has_cardinality) {
			reader->SetEstimatedCardinality(cardinality);
		}
		restorer->children.push_back(std::move(reader));
		reader = std::move(restorer);
	}
	if (has_cardinality) {
		reader->SetEstimatedCardinality(cardinality);
	}
	reader->ResolveOperatorTypes();
	const auto reader_bindings = reader->GetColumnBindings();
	D_ASSERT(reader_bindings.size() == bindings.size());
	parent.children[child_index] = std::move(reader);
	build.Rebind(root, bindings, reader_bindings);
}

//! Makes a side of `join`, which is in the plan `root`, a stage whose rows go where the keys of the join hash to
//! (below a projection that computes a key that is no column of the side). Returns its exchange, which a
//! skein_exchange_scan reads in the place of the side, below a projection that drops the computed keys.
//! `conditions`: the equality conditions it is hashed on, in that order; all of them when null. `required`: what the
//! side is asked for inside its stage.
idx_t PlaceSide(Cutter &cutter, unique_ptr<LogicalOperator> &root, LogicalComparisonJoin &join, idx_t side,
                StageBuild &build, const vector<idx_t> *conditions, const vector<ColumnBinding> &required) {
	PlanStage stage;
	auto &child = join.children[side];
	child->ResolveOperatorTypes();
	const auto bindings = child->GetColumnBindings();
	const auto types = child->types;
	vector<idx_t> chosen;
	if (conditions) {
		chosen = *conditions;
	} else {
		for (idx_t c = 0; c < join.conditions.size(); c++) {
			if (IsEquality(join.conditions[c])) {
				chosen.push_back(c);
			}
		}
	}
	// A row goes where its keys hash to: the columns of the side that are keys, and behind them a column for each
	// key that has to be computed.
	vector<unique_ptr<Expression>> computed;
	HashKeys keys;
	for (auto c : chosen) {
		auto &condition = join.conditions[c];
		auto &key = side == 0 ? condition.GetLHS() : condition.GetRHS();
		optional_idx column;
		if (key.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			auto &binding = key.Cast<BoundColumnRefExpression>().Binding();
			for (idx_t i = 0; i < bindings.size() && !column.IsValid(); i++) {
				if (bindings[i] == binding) {
					column = i;
				}
			}
		}
		if (!column.IsValid()) {
			column = bindings.size() + computed.size();
			computed.push_back(key.Copy());
		}
		keys.columns.push_back(column.GetIndex());
		keys.names.push_back(key.ToString());
	}
	if (computed.empty()) {
		// A side that reads a CTE through filters and projections stays here: the CTE sends its rows by the keys
		auto exchange = cutter.PlaceCteInput(root, child, keys.columns, build);
		if (exchange.IsValid()) {
			return exchange.GetIndex();
		}
	}
	const bool has_cardinality = child->has_estimated_cardinality;
	const idx_t cardinality = child->estimated_cardinality;
	auto &plan = build.Keep(std::move(child));
	const bool projected = !computed.empty();
	if (projected) {
		vector<unique_ptr<Expression>> select_list;
		for (idx_t i = 0; i < bindings.size(); i++) {
			select_list.push_back(make_uniq<BoundColumnRefExpression>(types[i], bindings[i]));
		}
		for (auto &key : computed) {
			select_list.push_back(std::move(key));
		}
		auto projection =
		    make_uniq<LogicalProjection>(cutter.input.optimizer.binder.GenerateTableIndex(), std::move(select_list));
		if (has_cardinality) {
			projection->SetEstimatedCardinality(cardinality);
		}
		projection->children.push_back(std::move(plan));
		plan = std::move(projection);
	}
	auto join_ptr = &join;
	build.undo.push_back([join_ptr, side, &plan, projected]() {
		join_ptr->children[side] = projected ? std::move(plan->children[0]) : std::move(plan);
	});
	// (the join that would tell a scan about its keys runs on the workers now)
	cutter.PlaceStage(plan, plan, stage, build, required);
	cutter.SealStage(*plan, stage);
	const auto output_types = stage.output_types;
	const auto producer = AddStage(build.scan, std::move(stage));
	const auto index = AddExchange(build.scan, producer, INITIATOR_STAGE, ExchangeKind::HASH, std::move(keys.columns),
	                               std::move(keys.names));
	// The stage that joins reads the side as it was, column by column. A computed key was only there to send the
	// rows by: a projection drops it, so that what is above the join finds each column where it was. It also
	// restores the states of an aggregate, which cross as their layouts.
	PlaceReader(cutter, root, join, side, build, index, output_types, types, projected, bindings, has_cardinality,
	            cardinality);
	return index;
}

} // namespace

idx_t Cutter::PlaceBroadcastSide(unique_ptr<LogicalOperator> &root, LogicalOperator &join, idx_t side,
                                 StageBuild &build) {
	PlanStage stage;
	auto &child = join.children[side];
	child->ResolveOperatorTypes();
	const auto bindings = child->GetColumnBindings();
	const bool has_cardinality = child->has_estimated_cardinality;
	const idx_t cardinality = child->estimated_cardinality;
	auto &plan = build.Keep(std::move(child));
	auto join_ptr = &join;
	build.undo.push_back([join_ptr, side, &plan]() { join_ptr->children[side] = std::move(plan); });
	PlaceStage(plan, plan, stage, build);
	SealStage(*plan, stage);
	const auto output_types = stage.output_types;
	const auto producer = AddStage(build.scan, std::move(stage));
	const auto index = AddExchange(build.scan, producer, INITIATOR_STAGE, ExchangeKind::BROADCAST, {}, {},
	                               BroadcastRuntimeLimit(broadcast_max_bytes));
	// The stage that joins reads the side as it was, column by column, the states of an aggregate restored
	PlaceReader(*this, root, join, side, build, index, output_types, output_types, false, bindings, has_cardinality,
	            cardinality);
	return index;
}

Partitioning Cutter::PlaceAggregate(unique_ptr<LogicalOperator> &root, unique_ptr<LogicalOperator> &slot,
                                    PlanStage &stage, StageBuild &build, const vector<ColumnBinding> &required) {
	auto &aggr = slot->Cast<LogicalAggregate>();
	const bool on = exchange_elimination == ExchangeElimination::ON;
	// (several grouping sets: hashed on a grouping id too, as they are; no group keys: a SINGLE stage)
	const bool planned = exchange_elimination != ExchangeElimination::OFF && !aggr.groups.empty() &&
	                     aggr.grouping_sets.size() <= 1 && aggr.grouping_functions.empty();
	AggregatePlan plan;
	if (planned) {
		plan = PlanAggregate(aggr, required);
	}
	vector<idx_t> cte_groups;
	auto cte_columns = CteGroupColumns(aggr, &cte_groups);
	if (!cte_columns.empty() && !(on && plan.one_phase)) {
		// It reads a CTE by some of its groups: the CTE sends it the rows hashed on them, and it runs as a whole here
		reference<unique_ptr<LogicalOperator>> leaf = aggr.children[0];
		while (!IsCteLeaf(*leaf.get())) {
			leaf = leaf.get()->children[0];
		}
		auto &cut = *ctes.at(CteLeafIndex(*leaf.get()).GetIndex());
		HashKeys keys;
		vector<ColumnBinding> spread;
		// (its groups hash as the columns of the CTE do only when they are of the same types)
		bool same_types = true;
		for (idx_t i = 0; i < cte_columns.size(); i++) {
			keys.columns.push_back(cte_columns[i]);
			keys.names.push_back(cut.names[cte_columns[i]]);
			spread.emplace_back(aggr.group_index, ProjectionIndex(cte_groups[i]));
			same_types = same_types && aggr.groups[cte_groups[i]]->GetReturnType() == cut.types[cte_columns[i]];
		}
		stage.inputs.push_back(PlaceCteRead(root, leaf.get(), build, std::move(keys)));
		return on && same_types ? Partitioning::Hash(spread) : Partitioning();
	}
	string kept_above;
	auto pushed = AggregateUnion(aggr, kept_above);
	if (!kept_above.empty()) {
		build.shuffles.push_back({"no-union-all-pushdown", kept_above});
	}
	if (on && plan.one_phase) {
		// Its input is spread by some of its groups already: it runs as a whole where its input does
		auto spread = PlaceStage(root, aggr.children[0], stage, build, plan.child_required);
		auto result = AggregateOutput(aggr, spread);
		if (!result.IsHash()) {
			throw CutRefusedException("exchange elimination: aggregate: its input is spread as %s, not by its groups",
			                          spread.ToString());
		}
		build.shuffles.push_back({"exchange-elided", "aggregate: in one phase, its input is spread by its groups"});
		return result;
	}
	// (the subtotals of several grouping sets need rows whose groups hash elsewhere)
	if (!on && stage_graph && !pushed && !aggr.groups.empty() && aggr.grouping_sets.size() <= 1) {
		vector<ColumnBinding> groups;
		for (auto &group : aggr.groups) {
			if (group->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
				groups.clear();
				break;
			}
			groups.push_back(group->Cast<BoundColumnRefExpression>().Binding());
		}
		vector<idx_t> keys;
		auto union_all = FindUnionAll(aggr.children[0], groups, keys);
		if (union_all) {
			// The whole aggregate runs here: the inputs of the UNION ALL send each row where its groups hash to
			vector<ColumnBinding> union_required;
			if (planned) {
				auto own = union_all->get()->GetColumnBindings();
				for (auto key : keys) {
					union_required.push_back(own[key]);
				}
			}
			PlaceUnionAll(root, *union_all, keys, stage, build, union_required);
			return Partitioning();
		}
	}
	if (ExportsEveryState(aggr)) {
		stage.inputs.push_back(PlaceExportedAggregate(slot, build, plan.child_required));
		if (!on) {
			return Partitioning();
		}
		vector<ColumnBinding> groups;
		for (idx_t g = 0; g < aggr.groups.size(); g++) {
			groups.emplace_back(aggr.group_index, ProjectionIndex(g));
		}
		return Partitioning::Hash(groups);
	}
	AggregateSplit split;
	string why;
	if (!SplitForStage(*this, aggr, split, why)) {
		throw CutRefusedException("an aggregate below the join cannot be split: %s", why);
	}
	if (on && planned) {
		// (hashed on the groups the operator above asks for: it needs no exchange of its own then)
		if (plan.keys.size() < aggr.groups.size()) {
			vector<string> names;
			for (auto g : plan.keys) {
				names.push_back(aggr.groups[g]->ToString());
			}
			build.shuffles.push_back({"hash-aligned", "aggregate: hashed on " + StringUtil::Join(names, ", ") +
			                                              " of its " + std::to_string(aggr.groups.size()) + " groups"});
		}
		split.shuffle_keys.clear();
		split.shuffle_key_names.clear();
		for (auto g : plan.keys) {
			split.shuffle_keys.push_back(g);
			split.shuffle_key_names.push_back(aggr.groups[g]->ToString());
		}
	}
	unique_ptr<LogicalOperator> leaf;
	if (pushed) {
		PlaceAggregateIntoUnion(*pushed, aggr, split, stage, build);
		leaf = std::move(*pushed);
	} else {
		// The part that exports the states, above what the aggregate read
		auto &partial_plan = build.Keep(std::move(split.worker));
		partial_plan->children.push_back(std::move(aggr.children[0]));
		auto aggr_ptr = &aggr;
		build.undo.push_back(
		    [aggr_ptr, &partial_plan]() { aggr_ptr->children[0] = std::move(partial_plan->children[0]); });
		PlanStage partial;
		PlaceStage(partial_plan, partial_plan->children[0], partial, build, plan.child_required);
		SealStage(*partial_plan, partial);
		const auto index = AddExchange(build.scan, AddStage(build.scan, std::move(partial)), INITIATOR_STAGE,
		                               ExchangeKind::HASH, split.shuffle_keys, split.shuffle_key_names);
		stage.inputs.push_back(index);
		if (plan.one_phase) {
			NoteElidable(build, index, "aggregate");
		}
		leaf = MakeExchangeScan(index, split.gather_types, split.gather_index);
	}
	// What merges and finalizes returns the columns of the aggregate, in their order
	auto merged = split.merge(std::move(leaf));
	const auto merged_bindings = merged->GetColumnBindings();
	auto &original = build.Keep(std::move(slot));
	slot = std::move(merged);
	build.undo.push_back([&slot, &original]() { slot = std::move(original); });
	build.Rebind(root, split.old_bindings, merged_bindings);
	if (!on || !planned) {
		return Partitioning();
	}
	vector<ColumnBinding> keys;
	for (auto g : plan.keys) {
		keys.push_back(merged_bindings[g]);
	}
	return Partitioning::Hash(keys);
}

optional_ptr<unique_ptr<LogicalOperator>> Cutter::AggregateUnion(LogicalAggregate &aggr, string &why) {
	why.clear();
	if (!stage_graph || !union_all_pushdown || aggr.groups.empty() || aggr.children.size() != 1) {
		return nullptr;
	}
	reference<unique_ptr<LogicalOperator>> slot = aggr.children[0];
	while (IsChainLink(*slot.get())) {
		slot = slot.get()->children[0];
	}
	auto &bottom = *slot.get();
	if (bottom.type != LogicalOperatorType::LOGICAL_UNION || !bottom.Cast<LogicalSetOperation>().setop_all) {
		return nullptr;
	}
	// (each input has the columns of the UNION ALL, position by position)
	const auto column_count = bottom.Cast<LogicalSetOperation>().column_count;
	for (auto &input_op : bottom.children) {
		if (input_op->GetColumnBindings().size() != column_count) {
			return nullptr;
		}
	}
	// (states exported already: merged as they are where the inputs send them)
	if (ExportsEveryState(aggr)) {
		why = "aggregate: it exports its states";
		return nullptr;
	}
	if (aggr.grouping_sets.size() > 1) {
		why = "aggregate: several grouping sets";
		return nullptr;
	}
	return &slot.get();
}

void Cutter::PlaceAggregateIntoUnion(unique_ptr<LogicalOperator> &union_all, LogicalAggregate &aggr,
                                     AggregateSplit &split, PlanStage &stage, StageBuild &build) {
	auto &setop = union_all->Cast<LogicalSetOperation>();
	D_ASSERT(setop.type == LogicalOperatorType::LOGICAL_UNION && setop.setop_all);
	// The filters and projections between the aggregate and the UNION ALL, the top first
	vector<reference<LogicalOperator>> links;
	for (reference<LogicalOperator> link = *aggr.children[0]; &link.get() != union_all.get();
	     link = *link.get().children[0]) {
		D_ASSERT(IsChainLink(link.get()));
		links.push_back(link);
	}
	const auto union_bindings = setop.GetColumnBindings();
	const idx_t input_count = setop.children.size();
	vector<unique_ptr<LogicalOperator>> readers;
	for (idx_t i = 0; i < input_count; i++) {
		auto &input_op = setop.children[i];
		const auto input_bindings = input_op->GetColumnBindings();
		const bool has_cardinality = input_op->has_estimated_cardinality;
		const idx_t cardinality = input_op->estimated_cardinality;
		// The part that exports the states above a copy of the links, on the columns of this input. Each row of the
		// UNION ALL is a row of one input: it goes through one copy, and its group gets its state there.
		auto &partial_plan = build.Keep(CopyAggregate(*split.worker));
		reference<LogicalOperator> bottom = *partial_plan;
		for (auto &link : links) {
			bottom.get().children.push_back(CopyLink(link.get()));
			bottom = *bottom.get().children[0];
		}
		ColumnBindingReplacer replacer;
		replacer.AddReplacements(union_bindings, input_bindings);
		replacer.VisitOperator(*partial_plan);
		if (has_cardinality) {
			for (reference<LogicalOperator> op = *partial_plan;; op = *op.get().children[0]) {
				const auto rows = op.get().has_estimated_cardinality
				                      ? MinValue(op.get().estimated_cardinality, cardinality)
				                      : cardinality;
				op.get().SetEstimatedCardinality(rows);
				if (op.get().children.empty()) {
					break;
				}
			}
		}
		auto bottom_ptr = &bottom.get();
		bottom_ptr->children.push_back(std::move(input_op));
		auto setop_ptr = &setop;
		build.undo.push_back(
		    [setop_ptr, i, bottom_ptr]() { setop_ptr->children[i] = std::move(bottom_ptr->children[0]); });
		PlanStage partial;
		PlaceStage(partial_plan, partial_plan->children[0], partial, build);
		SealStage(*partial_plan, partial);
		const auto index = AddExchange(build.scan, AddStage(build.scan, std::move(partial)), INITIATOR_STAGE,
		                               ExchangeKind::HASH, split.shuffle_keys, split.shuffle_key_names);
		stage.inputs.push_back(index);
		unique_ptr<LogicalOperator> reader =
		    MakeExchangeScan(index, split.gather_types, input.optimizer.binder.GenerateTableIndex());
		if (partial_plan->has_estimated_cardinality) {
			reader->SetEstimatedCardinality(partial_plan->estimated_cardinality);
		}
		readers.push_back(std::move(reader));
	}
	// What `stage` merges: the states of every input, under the index the merge reads
	idx_t rows = 0;
	bool rows_known = true;
	for (auto &reader : readers) {
		rows_known = rows_known && reader->has_estimated_cardinality;
		rows += reader->has_estimated_cardinality ? reader->estimated_cardinality : 0;
	}
	auto states = make_uniq<LogicalSetOperation>(split.gather_index, split.gather_types.size(), std::move(readers),
	                                             LogicalOperatorType::LOGICAL_UNION, true, setop.allow_out_of_order);
	if (rows_known) {
		states->SetEstimatedCardinality(rows);
	}
	states->ResolveOperatorTypes();
	auto &original = build.Keep(std::move(union_all));
	union_all = std::move(states);
	build.undo.push_back([&union_all, &original]() { union_all = std::move(original); });
	build.shuffles.push_back(
	    {"union-all-pushdown", StringUtil::Format("aggregate: into the %llu inputs of a UNION ALL", input_count)});
}

namespace {

//! `slot`: an aggregate without group keys in the plan `root` of `stage` (CanStageSingleAggregate), which becomes a
//! SINGLE stage. The part of the aggregate that exports states runs where its input does, and `stage` merges them in
//! its place; when its states cannot be merged, its input becomes a stage that sends `stage` all its rows.
void PlaceSingleAggregate(Cutter &cutter, unique_ptr<LogicalOperator> &root, unique_ptr<LogicalOperator> &slot,
                          PlanStage &stage, StageBuild &build) {
	auto &aggr = slot->Cast<LogicalAggregate>();
	D_ASSERT(aggr.groups.empty());
	stage.single = true;
	string why;
	bool mergeable;
	if (ExportsEveryState(aggr)) {
		mergeable = cutter.CanStageExportedAggregate(aggr, why);
	} else {
		// (what SplitAggregate notes is about an aggregate that is cut: here it is only why its rows cross whole)
		mergeable = cutter.CanSplitAggregate(aggr, why);
	}
	if (mergeable) {
		// The part that exports the states runs where its input does; this stage merges them
		cutter.PlaceAggregate(root, slot, stage, build);
		build.shuffles.push_back({"single-stage", "aggregate: no group keys"});
		return;
	}
	// The whole aggregate runs here, over all the rows of its input
	stage.inputs.push_back(cutter.PlaceInput(root, aggr, 0, HashKeys(), build));
	build.shuffles.push_back(
	    {"single-stage", "aggregate: no group keys, and the workers cannot merge its states: " + why});
}

//! `slot`: such a join (CanSingleJoin) in the plan `root` of `stage`, which becomes a SINGLE stage. Each side becomes
//! stages whose rows all go to `stage`, which runs the join.
void PlaceSingleJoin(Cutter &cutter, unique_ptr<LogicalOperator> &root, unique_ptr<LogicalOperator> &slot,
                     PlanStage &stage, StageBuild &build) {
	auto &join = *slot;
	string why;
	if (join.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
		why = "cross product: no condition on its sides to spread the rows by";
	} else {
		HasShuffleKeys(join, why);
	}
	// The rows that match a row may be anywhere: the join runs on one worker, which gets all rows of both sides
	stage.single = true;
	CutNote note {"single-stage", "join: " + why};
	for (idx_t side = 0; side < 2; side++) {
		stage.inputs.push_back(cutter.PlaceInput(root, join, side, HashKeys(), build));
	}
	build.shuffles.push_back(std::move(note));
}

} // namespace

idx_t Cutter::PlaceInput(unique_ptr<LogicalOperator> &root, LogicalOperator &parent, idx_t child_index, HashKeys keys,
                         StageBuild &build, const vector<ColumnBinding> &required) {
	PlanStage below;
	auto &child = parent.children[child_index];
	// (an input that reads a CTE through filters and projections stays with its parent)
	auto cte_exchange = PlaceCteInput(root, child, keys.columns, build);
	if (cte_exchange.IsValid()) {
		return cte_exchange.GetIndex();
	}
	child->ResolveOperatorTypes();
	const auto bindings = child->GetColumnBindings();
	const auto types = child->types;
	const bool has_cardinality = child->has_estimated_cardinality;
	const idx_t cardinality = child->estimated_cardinality;
	auto &plan = build.Keep(std::move(child));
	auto parent_ptr = &parent;
	build.undo.push_back([parent_ptr, child_index, &plan]() { parent_ptr->children[child_index] = std::move(plan); });
	PlaceStage(plan, plan, below, build, required);
	SealStage(*plan, below);
	const auto output_types = below.output_types;
	// (without keys its reader is a SINGLE stage, which gets every row)
	const auto kind = keys.columns.empty() ? ExchangeKind::GATHER : ExchangeKind::HASH;
	const auto index = AddExchange(build.scan, AddStage(build.scan, std::move(below)), INITIATOR_STAGE, kind,
	                               std::move(keys.columns), std::move(keys.names));
	// The parent reads its input as it was, column by column, the states of an aggregate restored
	PlaceReader(*this, root, parent, child_index, build, index, output_types, types, false, bindings, has_cardinality,
	            cardinality);
	return index;
}

namespace {

//! PlaceStage of `slot`, a CTE leaf: its rows are hashed on what the operator above asks for (`required`). Asked for
//! nothing, each task reads what the task of the CTE on its node wrote (skein_forward_exchange); the rows of a SINGLE
//! stage are hashed on all their columns that are no state, as are those of any without it.
Partitioning PlaceCteLeaf(Cutter &cutter, unique_ptr<LogicalOperator> &root, unique_ptr<LogicalOperator> &slot,
                          PlanStage &stage, StageBuild &build, const vector<ColumnBinding> &required) {
	auto &op = *slot;
	auto &cut = *cutter.ctes.at(CteLeafIndex(op).GetIndex());
	auto columns = CteLeafColumns(op, required);
	const bool asked = !columns.empty();
	if (!asked && cutter.forward_exchange && !build.scan.stages[cutter.PlaceCte(cut, build)].single) {
		stage.inputs.push_back(cutter.PlaceCteRead(root, slot, build, HashKeys(), ExchangeKind::FORWARD));
		return Partitioning();
	}
	if (!asked) {
		for (idx_t c = 0; c < cut.types.size(); c++) {
			if (!cut.types[c].IsAggregateState()) {
				columns.push_back(c);
			}
		}
	}
	if (columns.empty()) {
		throw CutRefusedException("CTE %s: it returns no column to spread its rows by", cut.name);
	}
	HashKeys keys;
	for (auto column : columns) {
		keys.columns.push_back(column);
		keys.names.push_back(cut.names[column]);
	}
	const auto leaf_bindings = op.GetColumnBindings();
	stage.inputs.push_back(cutter.PlaceCteRead(root, slot, build, std::move(keys)));
	if (!asked) {
		return Partitioning();
	}
	// (what reads the exchange in the leaf's place returns its columns under bindings of its own)
	const auto reader_bindings = slot->GetColumnBindings();
	vector<ColumnBinding> spread;
	for (auto &column : required) {
		auto position = std::find(leaf_bindings.begin(), leaf_bindings.end(), column);
		spread.push_back(reader_bindings[NumericCast<idx_t>(position - leaf_bindings.begin())]);
	}
	return Partitioning::Hash(spread);
}

//! Each task of `stage` reads the scans of side `other` of `op` in full itself: they are swapped for the scans a
//! worker runs in their place
void PlaceFullSide(Cutter &cutter, LogicalOperator &op, idx_t other, PlanStage &stage, StageBuild &build) {
	vector<reference<unique_ptr<LogicalOperator>>> scans;
	CollectScanSlots(op.children[other], scans);
	for (auto &scan : scans) {
		cutter.PlaceSplitScan(scan.get(), stage, false, build.swapped);
	}
}

//! PlaceStage of `op`, a join or cross product whose side `shared` stays where it is (StageSide): every task gets all
//! of the other side, which each reads in full or which is broadcast to it
Partitioning PlaceSharedJoin(Cutter &cutter, unique_ptr<LogicalOperator> &root, LogicalOperator &op, idx_t shared,
                             PlanStage &stage, StageBuild &build, const vector<ColumnBinding> &required) {
	const auto other = 1 - shared;
	const auto mode = cutter.ChooseBroadcast(op, other);
	if (mode != Cutter::BroadcastMode::EXCHANGE && cutter.MayBroadcastForFilters(op, other, build)) {
		// The side every worker would read in full is the build side of filters for a scan of the shared side.
		// When that scan ends up in a stage of its own, the side becomes a stage too, whose rows are broadcast:
		// the scan's stage can then wait for the filter (AssignRuntimeFilters), which it otherwise never gets.
		const auto broadcasts = stage.broadcasts.size();
		auto spread = cutter.PlaceStage(root, op.children[shared], stage, build, required);
		auto &join = op.Cast<LogicalComparisonJoin>();
		if (cutter.FiltersStagedScan(join, build)) {
			stage.inputs.push_back(cutter.PlaceBroadcastSide(root, op, other, build));
			build.shuffles.push_back({"filter-broadcast", DescribeJoin(join, true)});
		} else {
			const auto placed = stage.broadcasts.size();
			PlaceFullSide(cutter, op, other, stage, build);
			// (in the order they have when they are placed before the shared side)
			std::rotate(stage.broadcasts.begin() + NumericCast<int64_t>(broadcasts),
			            stage.broadcasts.begin() + NumericCast<int64_t>(placed), stage.broadcasts.end());
		}
		return spread.Restrict(op.GetColumnBindings());
	}
	if (mode == Cutter::BroadcastMode::EXCHANGE) {
		stage.inputs.push_back(cutter.PlaceBroadcastSide(root, op, other, build));
	} else {
		PlaceFullSide(cutter, op, other, stage, build);
	}
	// (every task gets all of the other side: the rows of the shared one stay where they are)
	auto spread = cutter.PlaceStage(root, op.children[shared], stage, build, required);
	return spread.Restrict(op.GetColumnBindings());
}

//! PlaceStage of a shuffled `join` with skein_exchange_elimination = 'on', as `plan` spreads it: a side spread by
//! the keys already stays here; the other is hashed on the same keys, in the same order
Partitioning PlaceAlignedJoin(Cutter &cutter, unique_ptr<LogicalOperator> &root, LogicalComparisonJoin &join,
                              const JoinPlan &plan, PlanStage &stage, StageBuild &build) {
	CutNote note {"join-shuffle", DescribeJoin(join, true, &plan.conditions)};
	const auto name = EnumUtil::ToString(join.join_type) + " join";
	Partitioning kept[2];
	for (idx_t side = 0; side < 2; side++) {
		auto keys = cutter.SideKeys(join, side, plan.conditions);
		if (plan.kept[side]) {
			kept[side] = cutter.PlaceStage(root, join.children[side], stage, build, keys);
		} else {
			stage.inputs.push_back(PlaceSide(cutter, root, join, side, build, &plan.conditions, keys));
		}
	}
	bool exchanged = false;
	for (idx_t side = 0; side < 2; side++) {
		if (!plan.kept[side]) {
			exchanged = true;
			continue;
		}
		// (what it was spread by, as the keys are now: the placement may have changed what they refer to)
		if (cutter.MatchConditions(join, side, kept[side]) != plan.conditions) {
			throw CutRefusedException("exchange elimination: %s: its %s side is spread as %s, not by its keys", name,
			                          SIDE_NAMES[side], kept[side].ToString());
		}
		build.shuffles.push_back(
		    {"exchange-elided", StringUtil::Format("%s: its %s side is spread by its keys", name, SIDE_NAMES[side])});
	}
	if (exchanged) {
		build.shuffles.push_back(std::move(note));
	}
	return cutter.JoinOutput(join, plan.conditions);
}

//! PlaceStage of a shuffled `join` otherwise: each side is hashed on all equalities of the join (a UNION ALL whose
//! columns the keys are, input by input). `plan`: what REPORT notes, when it predicts.
Partitioning PlaceHashedJoin(Cutter &cutter, unique_ptr<LogicalOperator> &root, LogicalComparisonJoin &join,
                             const JoinPlan &plan, bool predicting, PlanStage &stage, StageBuild &build) {
	// (said now: its keys are about to refer to what reads the exchanges)
	CutNote note {"join-shuffle", DescribeJoin(join, true)};
	for (idx_t side = 0; side < 2; side++) {
		// A side that is a UNION ALL of which each key is a column: its inputs send their rows here
		vector<ColumnBinding> columns;
		for (auto &condition : join.conditions) {
			if (!IsEquality(condition)) {
				continue;
			}
			auto &key = side == 0 ? condition.GetLHS() : condition.GetRHS();
			if (key.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
				columns.clear();
				break;
			}
			columns.push_back(key.Cast<BoundColumnRefExpression>().Binding());
		}
		vector<idx_t> keys;
		auto union_all = cutter.FindUnionAll(join.children[side], columns, keys);
		if (union_all) {
			vector<ColumnBinding> union_required;
			if (predicting) {
				auto own = union_all->get()->GetColumnBindings();
				for (auto key : keys) {
					union_required.push_back(own[key]);
				}
			}
			cutter.PlaceUnionAll(root, *union_all, keys, stage, build, union_required);
			continue;
		}
		auto keys_asked = predicting ? cutter.SideKeys(join, side, plan.conditions) : vector<ColumnBinding>();
		const auto index = PlaceSide(cutter, root, join, side, build, nullptr, keys_asked);
		stage.inputs.push_back(index);
		if (plan.kept[side]) {
			cutter.NoteElidable(build, index, EnumUtil::ToString(join.join_type) + " join");
		}
	}
	build.shuffles.push_back(std::move(note));
	return Partitioning();
}

} // namespace

Partitioning Cutter::PlaceStage(unique_ptr<LogicalOperator> &root, unique_ptr<LogicalOperator> &slot, PlanStage &stage,
                                StageBuild &build, const vector<ColumnBinding> &required) {
	auto &op = *slot;
	const bool predicting = exchange_elimination != ExchangeElimination::OFF;
	if (local_distincts.erase(&op)) {
		// (it keeps the columns of its input, and one of equal rows where they are)
		return PlaceStage(root, op.children[0], stage, build, required);
	}
	if (rank_prunes.erase(&op)) {
		// (it keeps the columns of its input, and adds the rank of each row among those of the worker)
		auto spread = PlaceStage(root, op.children[0], stage, build, required);
		return spread.Restrict(op.GetColumnBindings());
	}
	if (ShardScan(op)) {
		PlaceStageScans(root, slot, stage, false, build);
		return Partitioning();
	}
	if (IsCteLeaf(op)) {
		return PlaceCteLeaf(*this, root, slot, stage, build, required);
	}
	if (IsChainLink(op)) {
		if (op.type == LogicalOperatorType::LOGICAL_FILTER) {
			auto spread = PlaceStage(root, op.children[0], stage, build, required);
			return spread.Restrict(op.GetColumnBindings());
		}
		auto &projection = op.Cast<LogicalProjection>();
		auto below = predicting ? MapDownProjection(projection, required) : vector<ColumnBinding>();
		auto spread = PlaceStage(root, op.children[0], stage, build, below);
		return MapUpProjection(projection, spread);
	}
	if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		if (stage_graph && op.Cast<LogicalAggregate>().groups.empty()) {
			PlaceSingleAggregate(*this, root, slot, stage, build);
			return Partitioning::Single();
		}
		return PlaceAggregate(root, slot, stage, build, required);
	}
	if (op.type == LogicalOperatorType::LOGICAL_WINDOW) {
		return PlaceWindow(root, slot, stage, build, required);
	}
	if (stage_graph && IsSetOperation(op)) {
		return PlaceSetOp(root, slot, stage, build, required);
	}
	if (stage_graph && op.type == LogicalOperatorType::LOGICAL_DISTINCT) {
		return PlaceDistinct(root, slot, stage, build, required);
	}
	const bool cross_product = stage_graph && op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT;
	if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN && !cross_product) {
		throw InternalException("the workers cannot run %s in a stage", op.GetName());
	}
	auto shared = StageSide(op);
	if (shared.IsValid()) {
		return PlaceSharedJoin(*this, root, op, shared.GetIndex(), stage, build, required);
	}
	string why;
	if (stage_graph && !HasShuffleKeys(op, why)) {
		PlaceSingleJoin(*this, root, slot, stage, build);
		return Partitioning::Single();
	}
	auto &join = op.Cast<LogicalComparisonJoin>();
	JoinPlan plan;
	if (predicting) {
		plan = PlanJoin(join, required);
	}
	if (exchange_elimination == ExchangeElimination::ON) {
		return PlaceAlignedJoin(*this, root, join, plan, stage, build);
	}
	return PlaceHashedJoin(*this, root, join, plan, predicting, stage, build);
}

shared_ptr<DistributedScan> Cutter::ShipStages(unique_ptr<LogicalOperator> &subtree, const string &kind, bool found) {
	if (!found && !FindShuffleJoin(subtree)) {
		return nullptr;
	}
	if (HasParameter(*subtree)) {
		Note("no-cut", kind + ": the sub-plan refers to a prepared statement parameter");
		return nullptr;
	}
	auto scan = make_shared_ptr<DistributedScan>();
	scan->cut_kind = kind;
	// (only where the statement's stage graph holds: without it, the stages run as they always have)
	scan->join_filters = stage_graph && runtime_filters;
	StageBuild build(*scan);
	PlanStage last;
	try {
		// (the part of an operator the workers run on top of the joins is in the last stage with them, and so are
		// the projections and filters above it)
		reference<unique_ptr<LogicalOperator>> split = subtree;
		while (IsChainLink(*split.get())) {
			split = split.get()->children[0];
		}
		// (an aggregate or DISTINCT of a set operation is placed as a whole: PlaceAggregate and PlaceDistinct decide
		// where its parts run)
		bool whole = false;
		if (stage_graph && (split.get()->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY ||
		                    split.get()->type == LogicalOperatorType::LOGICAL_DISTINCT)) {
			reference<LogicalOperator> bottom = *split.get()->children[0];
			while (IsChainLink(bottom.get())) {
				bottom = *bottom.get().children[0];
			}
			whole = IsSetOperation(bottom.get());
		}
		// (an aggregate whose input is spread by its groups already runs in one phase: TryCutAggregate)
		whole = whole || (whole_aggregate && split.get().get() == whole_aggregate.get());
		PlaceStage(subtree, IsSplitOperator(*split.get()) && !whole ? split.get()->children[0] : subtree, last, build);
		SealStage(*subtree, last);
	} catch (std::exception &ex) {
		RethrowIfFatal(ex);
		build.TakeBack();
		subtree->ResolveOperatorTypes();
		Note("no-cut", kind + ": " + ErrorData(ex).RawMessage());
		return nullptr;
	}
	AddExchange(*scan, AddStage(*scan, std::move(last)), INITIATOR_STAGE, ExchangeKind::GATHER);
	// (the first stage is a scan: every stage that reads none reads a stage before it)
	scan->scan_id = scan->FirstScan()->scan_id;
	NoteBroadcasts(*scan);
	for (auto &note : build.shuffles) {
		Note(note.kind, note.detail);
	}
	for (auto &elidable : build.elidable) {
		Note("exchange-elidable",
		     StringUtil::Format("%s stage %llu: %s", scan->scan_id, elidable.first, elidable.second));
	}
	AssignRuntimeFilters(*scan, build, *subtree);
	// (the workers have it as its bytes)
	subtree.reset();
	cuts++;
	return scan;
}

bool Cutter::CutJoinTree(unique_ptr<LogicalOperator> &op) {
	reference<unique_ptr<LogicalOperator>> bottom = op;
	while (IsChainLink(*bottom.get())) {
		bottom = bottom.get()->children[0];
	}
	const bool cross_product = stage_graph && bottom.get()->type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT;
	if ((bottom.get()->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN && !cross_product) ||
	    bottom.get()->children.size() != 2) {
		return false;
	}
	// A join with a side every worker reads in full is cut where an operator above it is split, or not at all. One
	// whose broadcast side is finished in stages first would be shuffled otherwise: it is cut the same way.
	const bool broadcast_join = ShardScan(*bottom.get()) != nullptr;
	if (broadcast_join && (!broadcast_exchange || !BroadcastsThroughExchange(*bottom.get()))) {
		return false;
	}
	StagePath path;
	if (broadcast_join) {
		for (reference<unique_ptr<LogicalOperator>> slot = op;; slot = slot.get()->children[0]) {
			path.slots.push_back(slot);
			if (&slot.get() == &bottom.get()) {
				break;
			}
		}
		string why;
		if (!WorkersCanEvaluateTree(*bottom.get(), false, true, why)) {
			Note("no-cut", "join: " + why);
			for (auto &child : bottom.get()->children) {
				Visit(child);
			}
			return true;
		}
	} else if (!FindShuffleJoin(op, &path)) {
		// The join stays here. That is no error (the scans below are still cut), but nothing else would say why
		// the rows of both sides come here.
		auto &join = *bottom.get();
		string why;
		if (ReadsDistributed(*join.children[0]) && ReadsDistributed(*join.children[1])) {
			if (!cross_product && !CanShuffleJoin(join, why)) {
				Note("no-join-shuffle", why);
			}
			if (stage_graph && !CanSingleJoin(*this, join, why)) {
				Note("no-stage-graph", "join: " + why);
			}
		}
		for (auto &child : join.children) {
			Visit(child);
		}
		return true;
	}
	// The part of the way, counted from the join, that workers may evaluate
	auto &slots = path.slots;
	idx_t top = 0;
	string why;
	string kept_here;
	for (idx_t i = 0; i + 1 < slots.size(); i++) {
		auto &current = *slots[i].get();
		bool can = WorkersCanEvaluate(current, false, why);
		for (auto &child : current.children) {
			// (the side of a join that every worker reads in full)
			if (can && &child != &slots[i + 1].get()) {
				can = WorkersCanEvaluateTree(*child, false, false, why);
			}
		}
		if (!can) {
			kept_here = why;
			top = i + 1;
		}
	}
	if (!kept_here.empty()) {
		Note("no-cut", "join: " + kept_here);
	}
	// (a join that runs on one worker makes the last stage a SINGLE one)
	string unused;
	auto &exchanged = *slots.back().get();
	const bool exchanged_join = exchanged.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
	                            exchanged.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT;
	const string kind =
	    !broadcast_join && stage_graph && exchanged_join && !HasShuffleKeys(exchanged, unused) ? "single" : "join";
	// A sub-plan that cannot be shipped is tried again without its top operator, down to the join alone.
	idx_t cut = top;
	while (cut < slots.size() &&
	       !(broadcast_join ? CutWhole(slots[cut].get(), "join", "") : CutStages(slots[cut].get(), kind))) {
		cut++;
	}
	// What stays here of the way reads its other sides itself, and so does the join when nothing could be shipped.
	const idx_t kept = MinValue<idx_t>(cut, slots.size() - 1);
	for (idx_t i = 0; i < kept; i++) {
		for (auto &child : slots[i].get()->children) {
			if (&child != &slots[i + 1].get()) {
				Visit(child);
			}
		}
	}
	if (cut == slots.size()) {
		for (auto &child : slots.back().get()->children) {
			Visit(child);
		}
	}
	return true;
}

} // namespace skein
