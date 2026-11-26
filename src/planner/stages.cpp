//===----------------------------------------------------------------------===//
// Joins the workers run on rows they exchange
//
// A join of which no side is small enough for every worker to read in full is cut into stages: each side is a stage
// whose rows go to the worker their join keys hash to, and the stage that joins reads both through an exchange.
// Rows with equal keys meet on one worker, so each worker's join of its share is a part of the whole join. A side
// may be such a join itself, or an aggregate the workers finish the same way, by its group keys.
//===----------------------------------------------------------------------===//
#include "skein/planner/cutter.hpp"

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
#include "duckdb/planner/operator/logical_projection.hpp"

namespace skein {

using namespace duckdb;

namespace {

const char *const SIDE_NAMES[2] = {"left", "right"};

bool IsEquality(const JoinCondition &condition) {
	return condition.IsComparison() && (condition.GetComparisonType() == ExpressionType::COMPARE_EQUAL ||
	                                    condition.GetComparisonType() == ExpressionType::COMPARE_NOT_DISTINCT_FROM);
}

bool IsChainLink(const LogicalOperator &op) {
	return (op.type == LogicalOperatorType::LOGICAL_FILTER || op.type == LogicalOperatorType::LOGICAL_PROJECTION) &&
	       op.children.size() == 1;
}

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

bool ReadsClusterScan(const LogicalOperator &op) {
	if (IsClusterScan(op)) {
		return true;
	}
	for (auto &child : op.children) {
		if (ReadsClusterScan(*child)) {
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

//! "INNER join on a = b AND c IS NOT DISTINCT FROM d": the type of the join and what its rows are spread by
string DescribeShuffle(const LogicalComparisonJoin &join) {
	string keys;
	for (auto &condition : join.conditions) {
		if (!IsEquality(condition)) {
			continue;
		}
		keys += keys.empty() ? "" : " AND ";
		keys += condition.GetLHS().ToString();
		keys += condition.GetComparisonType() == ExpressionType::COMPARE_EQUAL ? " = " : " IS NOT DISTINCT FROM ";
		keys += condition.GetRHS().ToString();
	}
	return EnumUtil::ToString(join.join_type) + " join on " + keys;
}

} // namespace

bool Cutter::CanShuffleJoin(LogicalOperator &op, string &why) {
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
	string reason;
	for (idx_t side = 0; side < 2; side++) {
		if (!IsStageSide(*op.children[side], reason)) {
			why = StringUtil::Format("%s: its %s side: %s", name, SIDE_NAMES[side], reason);
			return false;
		}
	}
	// Every worker evaluates the keys the same way: a row has to go where the rows it matches go.
	if (!WorkersCanEvaluate(op, false, reason)) {
		why = name + ": " + reason;
		return false;
	}
	for (idx_t side = 0; side < 2; side++) {
		if (!WorkersCanEvaluateTree(*op.children[side], false, true, reason)) {
			why = StringUtil::Format("%s: its %s side: %s", name, SIDE_NAMES[side], reason);
			return false;
		}
	}
	return true;
}

bool Cutter::IsStageTree(LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET:
		return IsClusterScan(op);
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_PROJECTION:
		return op.children.size() == 1 && IsStageTree(*op.children[0]);
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
		if (ShardScan(op)) {
			return true;
		}
		if (!shuffle_join) {
			return false;
		}
		// (a side every worker reads in full comes first: fewer rows are exchanged for such a join)
		string why;
		return StageSide(op).IsValid() || CanShuffleJoin(op, why);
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
		return CanStageAggregate(bottom.get().Cast<LogicalAggregate>(), why);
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
		why = "an aggregate with grouping sets or a GROUPING() function";
		return false;
	}
	if (!IsStageTree(*aggr.children[0])) {
		why = "an aggregate of more than scans, filters, projections and joins the workers run";
		return false;
	}
	if (ExportsEveryState(aggr)) {
		return CanStageExportedAggregate(aggr, why);
	}
	// (what SplitAggregate notes is about an aggregate that is cut: here it is only why the join is not)
	AggregateSplit split;
	const auto noted = notes.size();
	if (!SplitAggregate(aggr, split)) {
		why = "an aggregate whose states the workers cannot hand each other: " + notes.back().detail;
		notes.resize(noted);
		return false;
	}
	return true;
}

bool Cutter::FindShuffleJoin(unique_ptr<LogicalOperator> &top, StagePath &path) {
	reference<unique_ptr<LogicalOperator>> slot = top;
	string why;
	// (an operator the workers run a part of may be below projections and filters that join it in the last stage)
	bool above_split = true;
	while (true) {
		path.slots.push_back(slot);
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
		// (a side every worker reads in full comes first: no rows are exchanged for such a join)
		if (current.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN || ShardScan(current)) {
			return false;
		}
		auto side = StageSide(current);
		if (!side.IsValid()) {
			return CanShuffleJoin(current, why);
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

idx_t Cutter::PlaceSide(unique_ptr<LogicalOperator> &root, LogicalComparisonJoin &join, idx_t side, StageBuild &build) {
	auto &binder = input.optimizer.binder;
	PlanStage stage;
	auto &child = join.children[side];
	child->ResolveOperatorTypes();
	const auto bindings = child->GetColumnBindings();
	const auto types = child->types;
	// A row goes where its keys hash to: the columns of the side that are keys, and behind them a column for each
	// key that has to be computed.
	vector<unique_ptr<Expression>> computed;
	for (auto &condition : join.conditions) {
		if (!IsEquality(condition)) {
			continue;
		}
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
		stage.hash_keys.push_back(column.GetIndex());
		stage.hash_key_names.push_back(key.ToString());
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
		auto projection = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(select_list));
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
	PlaceStage(plan, plan, stage, build);
	SealStage(*plan, stage);
	const idx_t index = build.scan.stages.size();
	// The stage that joins reads the side as it was, column by column. A computed key was only there to send the
	// rows by: a projection drops it, so that what is above the join finds each column where it was. It also
	// restores the states of an aggregate, which cross as their layouts.
	const auto reader_index = binder.GenerateTableIndex();
	unique_ptr<LogicalOperator> reader = MakeExchangeScan(index, StateLayouts(stage.output_types), reader_index);
	auto restorer = StateRestorer(types, reader_index, projected);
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
	build.scan.stages.push_back(std::move(stage));
	join.children[side] = std::move(reader);
	build.Rebind(root, bindings, reader_bindings);
	return index;
}

idx_t Cutter::PlaceBroadcastSide(unique_ptr<LogicalOperator> &root, LogicalComparisonJoin &join, idx_t side,
                                 StageBuild &build) {
	PlanStage stage;
	stage.broadcast_output = true;
	stage.broadcast_max_bytes = broadcast_max_bytes > NumericLimits<idx_t>::Maximum() / BROADCAST_RUNTIME_FACTOR
	                                ? NumericLimits<idx_t>::Maximum()
	                                : BROADCAST_RUNTIME_FACTOR * broadcast_max_bytes;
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
	const idx_t index = build.scan.stages.size();
	// The stage that joins reads the side as it was, column by column, the states of an aggregate restored
	const auto reader_index = input.optimizer.binder.GenerateTableIndex();
	unique_ptr<LogicalOperator> reader = MakeExchangeScan(index, StateLayouts(stage.output_types), reader_index);
	auto restorer = StateRestorer(stage.output_types, reader_index, false);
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
	build.scan.stages.push_back(std::move(stage));
	join.children[side] = std::move(reader);
	build.Rebind(root, bindings, reader_bindings);
	return index;
}

void Cutter::PlaceAggregate(unique_ptr<LogicalOperator> &root, unique_ptr<LogicalOperator> &slot, PlanStage &stage,
                            StageBuild &build) {
	auto &aggr = slot->Cast<LogicalAggregate>();
	if (ExportsEveryState(aggr)) {
		stage.inputs.push_back(PlaceExportedAggregate(slot, build));
		return;
	}
	AggregateSplit split;
	const auto noted = notes.size();
	if (!SplitAggregate(aggr, split)) {
		const auto why = notes.back().detail;
		notes.resize(noted);
		throw InvalidInputException("an aggregate below the join cannot be split: %s", why);
	}
	// The part that exports the states, above what the aggregate read
	auto &partial_plan = build.Keep(std::move(split.worker));
	partial_plan->children.push_back(std::move(aggr.children[0]));
	auto aggr_ptr = &aggr;
	build.undo.push_back([aggr_ptr, &partial_plan]() { aggr_ptr->children[0] = std::move(partial_plan->children[0]); });
	PlanStage partial;
	PlaceStage(partial_plan, partial_plan->children[0], partial, build);
	// (the groups are the leading columns of what it returns)
	for (idx_t g = 0; g < aggr.groups.size(); g++) {
		partial.hash_keys.push_back(g);
		partial.hash_key_names.push_back(aggr.groups[g]->ToString());
	}
	SealStage(*partial_plan, partial);
	const idx_t index = build.scan.stages.size();
	build.scan.stages.push_back(std::move(partial));
	stage.inputs.push_back(index);
	// What merges and finalizes returns the columns of the aggregate, in their order
	auto merged = split.merge(MakeExchangeScan(index, split.gather_types, split.gather_index));
	const auto merged_bindings = merged->GetColumnBindings();
	auto &original = build.Keep(std::move(slot));
	slot = std::move(merged);
	build.undo.push_back([&slot, &original]() { slot = std::move(original); });
	build.Rebind(root, split.old_bindings, merged_bindings);
}

void Cutter::PlaceStage(unique_ptr<LogicalOperator> &root, unique_ptr<LogicalOperator> &slot, PlanStage &stage,
                        StageBuild &build) {
	auto &op = *slot;
	if (ShardScan(op)) {
		PlaceStageScans(root, slot, stage, false, build);
		return;
	}
	if (IsChainLink(op)) {
		PlaceStage(root, op.children[0], stage, build);
		return;
	}
	if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		PlaceAggregate(root, slot, stage, build);
		return;
	}
	if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		throw InternalException("the workers cannot run %s in a stage", op.GetName());
	}
	auto shared = StageSide(op);
	if (shared.IsValid()) {
		const auto other = 1 - shared.GetIndex();
		if (ChooseBroadcast(op, other) == BroadcastMode::EXCHANGE) {
			stage.inputs.push_back(PlaceBroadcastSide(root, op.Cast<LogicalComparisonJoin>(), other, build));
		} else {
			vector<reference<unique_ptr<LogicalOperator>>> scans;
			CollectScanSlots(op.children[other], scans);
			for (auto &scan : scans) {
				PlaceSplitScan(scan.get(), stage, false, build.swapped);
			}
		}
		PlaceStage(root, op.children[shared.GetIndex()], stage, build);
		return;
	}
	auto &join = op.Cast<LogicalComparisonJoin>();
	// (said now: its keys are about to refer to what reads the exchanges)
	auto detail = DescribeShuffle(join);
	for (idx_t side = 0; side < 2; side++) {
		stage.inputs.push_back(PlaceSide(root, join, side, build));
	}
	build.shuffles.push_back(std::move(detail));
}

shared_ptr<DistributedScan> Cutter::ShipStages(unique_ptr<LogicalOperator> &subtree, const string &kind) {
	StagePath path;
	if (!FindShuffleJoin(subtree, path)) {
		return nullptr;
	}
	if (HasStatementParameter(*subtree)) {
		Note("no-cut", kind + ": the sub-plan refers to a prepared statement parameter");
		return nullptr;
	}
	auto scan = make_shared_ptr<DistributedScan>();
	scan->cut_kind = kind;
	StageBuild build(*scan);
	PlanStage last;
	try {
		// (the part of an operator the workers run on top of the joins is in the last stage with them, and so are
		// the projections and filters above it)
		reference<unique_ptr<LogicalOperator>> split = subtree;
		while (IsChainLink(*split.get())) {
			split = split.get()->children[0];
		}
		PlaceStage(subtree, IsSplitOperator(*split.get()) ? split.get()->children[0] : subtree, last, build);
		SealStage(*subtree, last);
	} catch (std::exception &ex) {
		build.TakeBack();
		subtree->ResolveOperatorTypes();
		Note("no-cut", kind + ": " + ErrorData(ex).RawMessage());
		return nullptr;
	}
	scan->stages.push_back(std::move(last));
	// (the first stage is a scan: every stage that reads none reads a stage before it)
	scan->scan_id = scan->FirstScan()->scan_id;
	NoteBroadcasts(*scan);
	for (auto &detail : build.shuffles) {
		Note("join-shuffle", detail);
	}
	// (the workers have it as its bytes)
	subtree.reset();
	cuts++;
	return scan;
}

bool Cutter::CutStages(unique_ptr<LogicalOperator> &op, const string &kind) {
	op->ResolveOperatorTypes();
	auto old_bindings = op->GetColumnBindings();
	auto types = op->types;
	const bool has_cardinality = op->has_estimated_cardinality;
	const idx_t cardinality = op->estimated_cardinality;
	// (an aggregate state crosses as its layout: a projection above the gather restores it)
	const auto gather_index = input.optimizer.binder.GenerateTableIndex();
	unique_ptr<LogicalProjection> restorer;
	try {
		restorer = StateRestorer(types, gather_index, false);
	} catch (std::exception &ex) {
		Note("no-cut", kind + ": " + ErrorData(ex).RawMessage());
		return false;
	}
	auto scan = ShipStages(op, kind);
	if (!scan) {
		return false;
	}
	// What is above the join stays where it is: nothing of it is moved into the stage that joins.
	extended_scans.insert(scan.get());
	unique_ptr<LogicalOperator> gather = MakeGather(std::move(scan), StateLayouts(types), gather_index);
	if (has_cardinality) {
		gather->SetEstimatedCardinality(cardinality);
	}
	if (restorer) {
		restorer->children.push_back(std::move(gather));
		if (has_cardinality) {
			restorer->SetEstimatedCardinality(cardinality);
		}
		restorer->ResolveOperatorTypes();
		gather = std::move(restorer);
	}
	replacer.AddReplacements(old_bindings, gather->GetColumnBindings());
	op = std::move(gather);
	Note(kind, "");
	return true;
}

bool Cutter::CutJoinTree(unique_ptr<LogicalOperator> &op) {
	reference<unique_ptr<LogicalOperator>> bottom = op;
	while (IsChainLink(*bottom.get())) {
		bottom = bottom.get()->children[0];
	}
	if (bottom.get()->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN || bottom.get()->children.size() != 2) {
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
	} else if (!FindShuffleJoin(op, path)) {
		// The join stays here. That is no error (the scans below are still cut), but nothing else would say why
		// the rows of both sides come here.
		auto &join = *bottom.get();
		string why;
		if (ReadsClusterScan(*join.children[0]) && ReadsClusterScan(*join.children[1]) && !CanShuffleJoin(join, why)) {
			Note("no-join-shuffle", why);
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
	// A sub-plan that cannot be shipped is tried again without its top operator, down to the join alone.
	idx_t cut = top;
	while (cut < slots.size() &&
	       !(broadcast_join ? CutWhole(slots[cut].get(), "join", "") : CutStages(slots[cut].get(), "join"))) {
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
