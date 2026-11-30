//===----------------------------------------------------------------------===//
// planner-merge: a join or a set operation between distributed scans runs on the workers
//
// The cuts leave a join on the initiator when nothing above it is split and a side can be read in full, or when a
// side was not something the workers run in stages before the cuts below it made it one. With both sides gathers,
// the stages of both become one distributed scan, and the join a stage of it: the stage of the side whose rows are
// joined where they are reads the other side as a BROADCAST, or a stage reads both hashed on the join keys, or, when
// there are none, a SINGLE stage reads all rows of both. What the join hands the scans of its probe side while the
// statement runs reaches them as the runtime filters between stages.
//
// A set operation whose inputs are all gathers is merged likewise: a UNION ALL compares nothing, and runs where the
// last stages of its inputs ran, which become one; UNION, INTERSECT and EXCEPT read their inputs hashed on all their
// columns, so that equal rows meet.
//
// A side or an input that the initiator aggregates (a DISTINCT, or the merge of the states the workers export)
// becomes a gather first: the aggregate runs in a stage that reads the rows of the gather hashed on its group keys.
// What is left with more than one gather is noted, with the lowest operator that reads two of them.
//===----------------------------------------------------------------------===//
#include "skein/planner/cutter.hpp"

#include "skein/errors.hpp"
#include "skein/exec/coordinator.hpp"
#include "skein/exec/exchange.hpp"
#include "skein/exec/gather.hpp"
#include "skein/exec/stage_graph.hpp"
#include "skein/planner/plan_codec.hpp"
#include "skein/planner/plan_helpers.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_distinct.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"

#include <algorithm>

namespace skein {

using namespace duckdb;

optional_ptr<const BoundColumnRefExpression> OneToOneColumn(const Expression &expression) {
	reference<const Expression> inner = expression;
	if (inner.get().GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
		auto &function = inner.get().Cast<BoundFunctionExpression>();
		auto &children = function.GetChildren();
		if (BoundCastExpression::IsCast(function)) {
			if (BoundCastExpression::IsTryCast(function) || !BoundCastExpression::TargetType(function).IsIntegral() ||
			    !BoundCastExpression::SourceType(function).IsIntegral()) {
				return nullptr;
			}
			inner = BoundCastExpression::Child(function);
		} else {
			if (!StringUtil::StartsWith(function.Function().GetName().GetIdentifierName(), "__internal_compress") ||
			    children.empty()) {
				return nullptr;
			}
			for (idx_t i = 1; i < children.size(); i++) {
				if (!children[i]->IsFoldable()) {
					return nullptr;
				}
			}
			inner = *children[0];
		}
	}
	if (inner.get().GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
		return nullptr;
	}
	return &inner.get().Cast<BoundColumnRefExpression>();
}

namespace {

//! The gather `side` reads through filters and projections, with those links (top first); null when it ends in
//! something else
optional_ptr<LogicalGet> SideGather(LogicalOperator &side, vector<reference<LogicalOperator>> &links) {
	links.clear();
	reference<LogicalOperator> op = side;
	while (IsChainLink(op.get())) {
		links.push_back(op);
		op = *op.get().children[0];
	}
	if (op.get().type != LogicalOperatorType::LOGICAL_GET) {
		return nullptr;
	}
	auto &get = op.get().Cast<LogicalGet>();
	if (!GatherScan(get)) {
		return nullptr;
	}
	return &get;
}

bool ReadsGather(LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_GET && GatherScan(op.Cast<LogicalGet>())) {
		return true;
	}
	for (auto &child : op.children) {
		if (ReadsGather(*child)) {
			return true;
		}
	}
	return false;
}

//! Of a DISTINCT whose targets are columns of a set operation below filters and projections (OneToOneColumn): the
//! set operation, with `keys` the columns of it its rows are hashed on, each once. Those of a UNION ALL (how UNION is
//! planned) are the targets; any other is hashed on all its columns, which the targets have to be. Null otherwise.
optional_ptr<unique_ptr<LogicalOperator>> SetOpOfDistinct(unique_ptr<LogicalOperator> &op, vector<idx_t> &keys) {
	keys.clear();
	if (op->type != LogicalOperatorType::LOGICAL_DISTINCT || op->children.size() != 1) {
		return nullptr;
	}
	auto &distinct = op->Cast<LogicalDistinct>();
	if (distinct.distinct_type != DistinctType::DISTINCT || distinct.distinct_targets.empty()) {
		return nullptr;
	}
	vector<ColumnBinding> bindings;
	for (auto &target : distinct.distinct_targets) {
		auto column = OneToOneColumn(*target);
		if (!column) {
			return nullptr;
		}
		bindings.push_back(column->Binding());
	}
	reference<unique_ptr<LogicalOperator>> slot = distinct.children[0];
	while (IsChainLink(*slot.get())) {
		auto &link = *slot.get();
		// (a filter returns the bindings of its child)
		if (link.type == LogicalOperatorType::LOGICAL_PROJECTION) {
			const auto own = link.GetColumnBindings();
			for (auto &binding : bindings) {
				auto position = std::find(own.begin(), own.end(), binding);
				if (position == own.end()) {
					return nullptr;
				}
				auto column = OneToOneColumn(*link.expressions[NumericCast<idx_t>(position - own.begin())]);
				if (!column) {
					return nullptr;
				}
				binding = column->Binding();
			}
		}
		slot = link.children[0];
	}
	auto &setop = *slot.get();
	if (!IsSetOperation(setop)) {
		return nullptr;
	}
	const auto own = setop.GetColumnBindings();
	for (auto &binding : bindings) {
		auto position = std::find(own.begin(), own.end(), binding);
		if (position == own.end()) {
			return nullptr;
		}
		const auto column = NumericCast<idx_t>(position - own.begin());
		if (std::find(keys.begin(), keys.end(), column) == keys.end()) {
			keys.push_back(column);
		}
	}
	if (!IsUnionAll(setop) && keys.size() != setop.Cast<LogicalSetOperation>().column_count) {
		return nullptr;
	}
	return &slot.get();
}

bool IsMergeableJoin(const LogicalOperator &op) {
	return (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
	        op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT) &&
	       op.children.size() == 2;
}

bool IsOtherJoin(const LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_ANY_JOIN:
	case LogicalOperatorType::LOGICAL_DELIM_JOIN:
	case LogicalOperatorType::LOGICAL_ASOF_JOIN:
	case LogicalOperatorType::LOGICAL_POSITIONAL_JOIN:
		return op.children.size() == 2;
	default:
		return false;
	}
}

string JoinName(const LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
		return "cross product";
	}
	if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return EnumUtil::ToString(op.Cast<LogicalComparisonJoin>().join_type) + " join";
	}
	return op.GetName();
}

//! Why `child` (`which`: "its left side", "its input 2"), which is no gather through filters and projections, keeps
//! its parent here
string ChildObstacle(LogicalOperator &child, const string &which) {
	reference<LogicalOperator> bottom = child;
	while (IsChainLink(bottom.get())) {
		bottom = *bottom.get().children[0];
	}
	if (!ReadsGather(bottom.get())) {
		return which + " is not distributed: it reads local data, or what the workers cannot run";
	}
	return StringUtil::Format("%s runs %s on this node, above the distributed scans it reads", which,
	                          bottom.get().GetName());
}

string SideName(idx_t side) {
	return StringUtil::Format("its %s side", SIDE_NAMES[side]);
}

string InputName(idx_t input) {
	return StringUtil::Format("its input %llu", input + 1);
}

//! Why side `side` of `join`, which is no gather through filters and projections, keeps the join here
string SideObstacle(LogicalOperator &join, idx_t side) {
	return ChildObstacle(*join.children[side], SideName(side));
}

//! Whether the gather `gather` returns all its columns in order, unfiltered
bool ReadsWhole(const LogicalGet &gather) {
	auto &column_ids = gather.GetColumnIds();
	bool whole = column_ids.size() == gather.returned_types.size() && gather.projection_ids.empty() &&
	             !gather.table_filters.HasFilters();
	for (idx_t i = 0; whole && i < column_ids.size(); i++) {
		whole = column_ids[i].GetPrimaryIndex() == i;
	}
	return whole;
}

//! Why the gather `gather` of `scan`, through which `which` of an operator reads it, keeps the operator here; empty
//! when it does not. A gather that reads a part of the columns or filters them is none with `partial`
//! (skein_merge_aggregates): the stage that takes its place does the same (StackChain). With `states`, one that
//! returns aggregate states is, whose layouts would have to be restored in the stage before what reads them.
string GatherObstacle(const DistributedScan &scan, LogicalGet &gather, const string &which, bool partial,
                      bool states = true) {
	if (scan.writes) {
		return StringUtil::Format("the workers of %s write files", which);
	}
	if (!scan.gather_order.empty() || scan.gather_limit > 0 || scan.gather_offset > 0) {
		return StringUtil::Format("the gather of %s merges the rows in order or keeps a number of them", which);
	}
	if (states && gather.returned_types != scan.Root().output_types) {
		return which + " returns aggregate states";
	}
	if (gather.returned_types != StateLayouts(scan.Root().output_types)) {
		return which + " returns other columns than the last stage of its distributed scan";
	}
	if (!ReadsWhole(gather)) {
		if (!partial) {
			return which + " reads a part of what its gather returns";
		}
		bool plain = gather.table_filters.GetMultiColumnFilters().empty() && gather.projected_input.empty();
		for (auto &column : gather.GetColumnIds()) {
			plain = plain && !column.IsVirtualColumn() && !column.HasChildren();
		}
		if (!plain) {
			return which + " reads its gather through a filter over several columns, or a part of a column";
		}
	}
	return string();
}

//! The ids of the scans of `scan` go into `ids`; false when one was there already
bool AddScanIds(const DistributedScan &scan, duckdb::unordered_set<string> &ids) {
	bool fresh = true;
	for (auto &stage : scan.stages) {
		if (stage.scan && !ids.insert(stage.scan->scan_id).second) {
			fresh = false;
		}
		for (auto &broadcast : stage.broadcasts) {
			if (!ids.insert(broadcast.scan_id).second) {
				fresh = false;
			}
		}
	}
	return fresh;
}

//! `plan`, the plan of the last stage of a scan, with `chain` (bottom first), which read the gather `gather` of
//! that scan, on top: what read column i of the gather reads column i of the stage. A gather that reads a part of
//! the columns or filters them (GatherObstacle) has the stage do so: a filter and a projection go below the chain.
unique_ptr<LogicalOperator> StackChain(Binder &binder, unique_ptr<LogicalOperator> plan, LogicalGet &gather,
                                       vector<unique_ptr<LogicalOperator>> &chain) {
	ColumnBindingReplacer to_stage;
	auto stage_bindings = plan->GetColumnBindings();
	if (ReadsWhole(gather)) {
		for (idx_t i = 0; i < stage_bindings.size(); i++) {
			to_stage.replacement_bindings.emplace_back(ColumnBinding(gather.table_index, ProjectionIndex(i)),
			                                           stage_bindings[i]);
		}
	} else {
		// (a binding of the gather, and a table filter, name a position in the columns it reads)
		auto &column_ids = gather.GetColumnIds();
		vector<unique_ptr<BoundColumnRefExpression>> read;
		for (auto &id : column_ids) {
			auto column = id.GetPrimaryIndex();
			read.push_back(make_uniq<BoundColumnRefExpression>(plan->types[column], stage_bindings[column]));
		}
		if (gather.table_filters.HasFilters()) {
			auto filter = make_uniq<LogicalFilter>();
			for (auto &&entry : gather.table_filters) {
				filter->expressions.push_back(entry.Filter().ToExpression(*read[entry.GetIndex().GetIndex()]));
			}
			if (gather.has_estimated_cardinality) {
				filter->SetEstimatedCardinality(gather.estimated_cardinality);
			}
			filter->children.push_back(std::move(plan));
			plan = std::move(filter);
		}
		const auto returned = gather.GetColumnBindings();
		vector<unique_ptr<Expression>> select_list;
		for (auto &binding : returned) {
			select_list.push_back(read[binding.column_index.GetIndex()]->Copy());
		}
		auto projection = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(select_list));
		if (gather.has_estimated_cardinality) {
			projection->SetEstimatedCardinality(gather.estimated_cardinality);
		}
		projection->children.push_back(std::move(plan));
		plan = std::move(projection);
		plan->ResolveOperatorTypes();
		to_stage.AddReplacements(returned, plan->GetColumnBindings());
	}
	to_stage.stop_operator = plan.get();
	for (auto &link : chain) {
		link->children.push_back(std::move(plan));
		plan = std::move(link);
	}
	chain.clear();
	to_stage.VisitOperator(*plan);
	plan->ResolveOperatorTypes();
	return plan;
}

//! Whether `op` is an aggregate or a DISTINCT that the workers may finish in a stage of its own above a gather
//! (Cutter::StageAboveGather)
bool IsStageable(const LogicalOperator &op) {
	if (op.children.size() != 1) {
		return false;
	}
	if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		return op.Cast<LogicalAggregate>().grouping_sets.size() <= 1;
	}
	return op.type == LogicalOperatorType::LOGICAL_DISTINCT &&
	       op.Cast<LogicalDistinct>().distinct_type == DistinctType::DISTINCT;
}

//! Whether `side` is, through filters and projections, a gather, or such aggregates and DISTINCTs (IsStageable)
//! above one
bool ReachesGather(LogicalOperator &side) {
	reference<LogicalOperator> op = side;
	while (IsChainLink(op.get())) {
		op = *op.get().children[0];
	}
	if (op.get().type == LogicalOperatorType::LOGICAL_GET) {
		return GatherScan(op.get().Cast<LogicalGet>()) != nullptr;
	}
	return IsStageable(op.get()) && ReachesGather(*op.get().children[0]);
}

//! Makes `side`, which ReachesGather, a gather through filters and projections: each of its aggregates and
//! DISTINCTs, the lowest first, becomes a stage together with what is above it up to the next. False with `why`
//! when one cannot; those below it stay stages. (Not Cutter::StageSide, which picks the side of a join the workers
//! share.)
bool StageIntoGather(Cutter &cutter, unique_ptr<LogicalOperator> &side, string &why) {
	reference<unique_ptr<LogicalOperator>> slot = side;
	while (IsChainLink(*slot.get())) {
		slot = slot.get()->children[0];
	}
	if (slot.get()->type == LogicalOperatorType::LOGICAL_GET) {
		return true;
	}
	return StageIntoGather(cutter, slot.get()->children[0], why) && cutter.StageAboveGather(side, *slot.get(), why);
}

//! The scans of the gathers the inputs of `setop` are, through filters and projections, in its order: true when
//! every input is one, or becomes one (StageIntoGather). When only some are, notes no-merge (`name`: the set operation)
//! and returns false.
bool GatherInputs(Cutter &cutter, LogicalOperator &setop, const string &name,
                  vector<duckdb::shared_ptr<DistributedScan>> &scans) {
	scans.clear();
	vector<reference<LogicalOperator>> links;
	optional_idx other;
	bool any_gather = false;
	for (idx_t i = 0; i < setop.children.size(); i++) {
		if (SideGather(*setop.children[i], links)) {
			any_gather = true;
		} else if (!other.IsValid() &&
		           !(cutter.shuffle_join && cutter.merge_aggregates && ReachesGather(*setop.children[i]))) {
			other = i;
		}
	}
	if (!any_gather && other.IsValid()) {
		return false;
	}
	if (other.IsValid()) {
		cutter.Note("no-merge",
		            name + ": " + ChildObstacle(*setop.children[other.GetIndex()], InputName(other.GetIndex())));
		return false;
	}
	for (idx_t i = 0; i < setop.children.size(); i++) {
		string why;
		if (!StageIntoGather(cutter, setop.children[i], why)) {
			cutter.Note("no-merge", StringUtil::Format("%s: %s: %s", name, InputName(i), why));
			return false;
		}
		scans.push_back(GatherScan(*SideGather(*setop.children[i], links)));
	}
	return true;
}

//! What SQL calls the set operation `setop` below a DISTINCT: a DISTINCT of a UNION ALL is a UNION
string DistinctSetOpName(const LogicalOperator &setop) {
	return IsUnionAll(setop) ? string("UNION") : SetOpName(setop);
}

vector<DistributedScan *> Pointers(const vector<duckdb::shared_ptr<DistributedScan>> &scans) {
	vector<DistributedScan *> result;
	for (auto &scan : scans) {
		result.push_back(scan.get());
	}
	return result;
}

//! The first no-merge note from `from` on, kept as why `op` stays on the initiator (NoteSingleGraph)
void KeepRefusal(Cutter &cutter, const LogicalOperator &op, idx_t from) {
	for (idx_t i = from; i < cutter.notes.size(); i++) {
		if (cutter.notes[i].kind == "no-merge") {
			cutter.merge_refusals.emplace(&op, cutter.notes[i].detail);
			return;
		}
	}
}

//! While it lives, what StageAboveGather changes is recorded (Cutter::stagings), so that Undo can put it back
class StagingScope {
public:
	explicit StagingScope(Cutter &cutter_p) : cutter(cutter_p), previous(cutter_p.stagings) {
		cutter.stagings = &done;
	}
	~StagingScope() {
		cutter.stagings = previous;
	}
	void Undo() {
		cutter.UndoStagings(done);
	}

private:
	Cutter &cutter;
	optional_ptr<vector<Cutter::Staging>> previous;
	vector<Cutter::Staging> done;
};

void MergeBottomUp(Cutter &cutter, unique_ptr<LogicalOperator> &op) {
	// (the gathers hold the scans: kept until the merge is done with them)
	vector<duckdb::shared_ptr<DistributedScan>> scans;
	vector<idx_t> keys;
	auto setop = SetOpOfDistinct(op, keys);
	if (setop) {
		// A DISTINCT of a set operation goes with it, or else the set operation alone
		for (auto &child : (*setop)->children) {
			MergeBottomUp(cutter, child);
		}
		const auto from = cutter.notes.size();
		auto &setop_op = **setop;
		StagingScope staging(cutter);
		if (!GatherInputs(cutter, setop_op, DistinctSetOpName(setop_op), scans) ||
		    (!cutter.MergeSetOp(op, Pointers(scans)) && !cutter.MergeSetOp(*setop, Pointers(scans)))) {
			staging.Undo();
			KeepRefusal(cutter, setop_op, from);
		}
		return;
	}
	for (auto &child : op->children) {
		MergeBottomUp(cutter, child);
	}
	const auto from = cutter.notes.size();
	if (IsSetOperation(*op)) {
		StagingScope staging(cutter);
		if (!GatherInputs(cutter, *op, SetOpName(*op), scans) || !cutter.MergeSetOp(op, Pointers(scans))) {
			staging.Undo();
			KeepRefusal(cutter, *op, from);
		}
		return;
	}
	if (!IsMergeableJoin(*op) && !IsOtherJoin(*op)) {
		return;
	}
	vector<reference<LogicalOperator>> links;
	optional_ptr<LogicalGet> gathers[2];
	bool reaches[2];
	for (idx_t side = 0; side < 2; side++) {
		gathers[side] = SideGather(*op->children[side], links);
		reaches[side] =
		    gathers[side] || (cutter.shuffle_join && cutter.merge_aggregates && ReachesGather(*op->children[side]));
	}
	if (!gathers[0] && !gathers[1] && !(reaches[0] && reaches[1])) {
		return;
	}
	const auto name = JoinName(*op);
	if (IsOtherJoin(*op)) {
		cutter.Note("no-merge", name + ": the workers do not run such a join in a stage");
		KeepRefusal(cutter, *op, from);
		return;
	}
	for (idx_t side = 0; side < 2; side++) {
		if (!reaches[side]) {
			cutter.Note("no-merge", name + ": " + SideObstacle(*op, side));
			KeepRefusal(cutter, *op, from);
			return;
		}
	}
	// A side staged for a join that stays here is put back: its rows would only take one more exchange
	StagingScope staging(cutter);
	for (idx_t side = 0; side < 2; side++) {
		string why;
		if (!StageIntoGather(cutter, op->children[side], why)) {
			staging.Undo();
			cutter.Note("no-merge", StringUtil::Format("%s: %s: %s", name, SideName(side), why));
			KeepRefusal(cutter, *op, from);
			return;
		}
		gathers[side] = SideGather(*op->children[side], links);
	}
	auto left = GatherScan(*gathers[0]);
	auto right = GatherScan(*gathers[1]);
	auto &join = *op;
	if (!cutter.MergeJoin(op, *left, *right)) {
		staging.Undo();
		KeepRefusal(cutter, join, from);
	}
}

//! The lowest operator of `op` (the leftmost of those) that has two children or more that read gathers; `reads`:
//! whether `op` reads a gather (ReadsGather, found on the same walk)
optional_ptr<LogicalOperator> MeetingPoint(LogicalOperator &op, bool &reads) {
	reads = op.type == LogicalOperatorType::LOGICAL_GET && GatherScan(op.Cast<LogicalGet>());
	idx_t reading = 0;
	for (auto &child : op.children) {
		bool child_reads;
		auto below = MeetingPoint(*child, child_reads);
		if (below) {
			return below;
		}
		if (child_reads) {
			reading++;
			reads = true;
		}
	}
	return reading >= 2 ? &op : nullptr;
}

void CountGathersOf(const LogicalOperator &op, idx_t &count) {
	if (op.type == LogicalOperatorType::LOGICAL_GET && GatherScan(op.Cast<LogicalGet>())) {
		count++;
	}
	for (auto &child : op.children) {
		CountGathersOf(*child, count);
	}
}

} // namespace

void Cutter::MergeGathers(unique_ptr<LogicalOperator> &plan) {
	merge_refusals.clear();
	if (!stage_graph) {
		return;
	}
	merge_plan = plan.get();
	MergeBottomUp(*this, plan);
	merge_plan = nullptr;
}

namespace {

//! Appends the stages and exchanges of `from` to `into`, renumbering inputs, outputs, start_after, filters and the
//! exchanges the skein_exchange_scans in the serialized plans read; returns the index of from's root in `into`.
//! Without `with_root`, its root and what it writes are left out (no filter of `from` may refer to them), and the
//! index is the one it would have had: the stages it reads are renumbered as the others are. With `root_plan`, the
//! plan of the root, renumbered, goes there instead of into the stage, whose plan the caller makes (SealStage) of
//! what it puts on top: it is not serialized again here.
idx_t AppendStages(ClientContext &context, DistributedScan &into, const DistributedScan &from, bool with_root = true,
                   optional_ptr<unique_ptr<LogicalOperator>> root_plan = nullptr) {
	D_ASSERT(!from.stages.empty());
	const idx_t offset = into.stages.size();
	const idx_t exchange_offset = into.exchanges.size();
	const idx_t filter_offset = into.filters.size();
	const idx_t root = from.stages.size() - 1;
	for (idx_t s = 0; s < from.stages.size(); s++) {
		auto &stage = from.stages[s];
		const bool handed = s == root && root_plan;
		if (handed) {
			*root_plan = DeserializePlan(context, stage.serialized_plan, true);
			OffsetExchangeScans(**root_plan, exchange_offset);
		}
		if (s == root && !with_root) {
			break;
		}
		PlanStage copy;
		if (stage.scan) {
			copy.scan = make_uniq<StageScan>(*stage.scan);
		}
		copy.broadcasts = stage.broadcasts;
		for (auto input : stage.inputs) {
			copy.inputs.push_back(input + exchange_offset);
		}
		for (auto output : stage.outputs) {
			copy.outputs.push_back(output + exchange_offset);
		}
		copy.output_types = stage.output_types;
		copy.single = stage.single;
		copy.estimated_rows = stage.estimated_rows;
		copy.handled_rows = stage.handled_rows;
		copy.topn = stage.topn;
		for (auto filter : stage.start_after) {
			copy.start_after.push_back(filter + filter_offset);
		}
		if (handed) {
			// (the caller seals it)
		} else if (exchange_offset == 0) {
			copy.serialized_plan = stage.serialized_plan;
			copy.plan_text = stage.plan_text;
			copy.plan_summary = stage.plan_summary;
		} else {
			auto plan = DeserializePlan(context, stage.serialized_plan, true);
			OffsetExchangeScans(*plan, exchange_offset);
			copy.serialized_plan = SerializePlan(*plan);
			copy.plan_text = plan->ToString();
			SummarizePlan(*plan, 0, copy.plan_summary);
		}
		into.stages.push_back(std::move(copy));
	}
	for (idx_t e = 0; e < from.exchanges.size(); e++) {
		auto exchange = from.exchanges[e];
		if (exchange.producer == root && !with_root) {
			// (what the root writes is numbered last: leaving it out renumbers no other)
			D_ASSERT(e + from.stages[root].outputs.size() >= from.exchanges.size());
			continue;
		}
		exchange.producer += offset;
		if (exchange.consumer != INITIATOR_STAGE) {
			exchange.consumer += offset;
		}
		into.exchanges.push_back(std::move(exchange));
	}
	for (auto &filter : from.filters) {
		D_ASSERT(with_root || (from.exchanges[filter.exchange].producer != root && filter.stage != root));
		auto spec = filter;
		spec.id += filter_offset;
		spec.exchange += exchange_offset;
		spec.stage += offset;
		into.filters.push_back(std::move(spec));
	}
	return offset + root;
}

//! Puts `gather`, the gather of a merged distributed scan, in `slot`, in the place of `replaced` (what returned
//! `old_bindings`), and has all of merge_plan refer to it; merge_plan is the gather when `replaced` was. Returns
//! whether it was.
bool PlaceMergedGather(Cutter &cutter, unique_ptr<LogicalOperator> &slot, const LogicalOperator *replaced,
                       unique_ptr<LogicalOperator> gather, const vector<ColumnBinding> &old_bindings) {
	const bool is_root = !cutter.merge_plan || cutter.merge_plan.get() == replaced;
	slot = std::move(gather);
	if (is_root) {
		cutter.merge_plan = slot.get();
	}
	ColumnBindingReplacer bindings;
	bindings.AddReplacements(old_bindings, slot->GetColumnBindings());
	bindings.VisitOperator(*cutter.merge_plan);
	return is_root;
}

//! Where a join of two gathers runs once merged: in the stage of one side, which gets every row of the other
//! (BROADCAST); in a stage that gets both hashed on the keys of the join (HASH); or, without keys, in a SINGLE one
enum class MergeMode : uint8_t { BROADCAST, HASH, SINGLE };

//! Why `op`, a join whose sides are gathers of `scans` through filters and projections, stays on the initiator;
//! empty when it does not. Fills `gathers` and `links` (top first) per side, and `chains` with copies of the
//! links, bottom first, prepared for the workers.
string JoinMergeObstacle(Cutter &cutter, LogicalOperator &op, DistributedScan *scans[2],
                         optional_ptr<LogicalGet> gathers[2], vector<reference<LogicalOperator>> links[2],
                         vector<unique_ptr<LogicalOperator>> chains[2]) {
	for (idx_t side = 0; side < 2; side++) {
		gathers[side] = SideGather(*op.children[side], links[side]);
		if (!gathers[side]) {
			return SideObstacle(op, side);
		}
	}
	if (scans[0] == scans[1]) {
		return "both sides read the same distributed scan";
	}
	duckdb::unordered_set<string> scan_ids;
	for (idx_t side = 0; side < 2; side++) {
		auto obstacle = GatherObstacle(*scans[side], *gathers[side], SideName(side), cutter.merge_aggregates);
		if (!obstacle.empty()) {
			return obstacle;
		}
		// (the workers know a scan by its id: no two scans of one graph may share one)
		if (!AddScanIds(*scans[side], scan_ids) && side == 1) {
			return "both sides read a scan of the same table index";
		}
	}
	if (HasParameter(op)) {
		return "it refers to a prepared statement parameter";
	}
	string why;
	if (!cutter.WorkersCanEvaluate(op, false, why)) {
		return why;
	}
	// The links between a gather and the join go to the stage of the side; only copies, until it takes them
	for (idx_t side = 0; side < 2; side++) {
		for (auto link = links[side].rbegin(); link != links[side].rend(); ++link) {
			auto copy = CopyLink(link->get());
			if (!cutter.WorkersCanEvaluate(*copy, false, why)) {
				return StringUtil::Format("its %s side: %s", SIDE_NAMES[side], why);
			}
			chains[side].push_back(std::move(copy));
		}
	}
	return string();
}

//! As for a join the workers run below the cuts: a side small enough (`small`) goes to every task of the stage of
//! the other, which joins the rows where they are; otherwise both sides are hashed on the keys of the join, or
//! without keys sent to one task. Invalid with `why` when neither is possible.
optional<MergeMode> ChooseMergeMode(Cutter &cutter, LogicalOperator &op, optional_idx &small, string &why) {
	// (skein_broadcast_exchange is about a side the workers could read in full instead: a side of a merge is the
	// output of a stage, which can only be sent)
	const bool comparison = op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN;
	bool shared[2] = {true, true};
	if (comparison) {
		SharedSides(op.Cast<LogicalComparisonJoin>().join_type, shared);
	}
	idx_t small_bytes = 0;
	for (idx_t side = 0; side < 2 && cutter.broadcast_max_bytes > 0; side++) {
		if (!shared[1 - side]) {
			continue;
		}
		auto bytes = cutter.EstimateRowBytes(*op.children[side]);
		if (!bytes.IsValid() || bytes.GetIndex() > cutter.broadcast_max_bytes) {
			continue;
		}
		if (!small.IsValid() || bytes.GetIndex() < small_bytes) {
			small = side;
			small_bytes = bytes.GetIndex();
		}
	}
	if (small.IsValid()) {
		return MergeMode::BROADCAST;
	}
	if (!cutter.shuffle_join) {
		why = "skein_shuffle_join is off, and neither side is estimated within skein_broadcast_max_bytes for every "
		      "worker to get all of it";
		return nullopt;
	}
	string unused;
	return comparison && HasShuffleKeys(op, unused) ? MergeMode::HASH : MergeMode::SINGLE;
}

//! `plan`, the plan of the root stage of side `side` of `join` (`side_bindings`, what the side returned) with its
//! links on top, below a projection that computes each of `conditions` that is no column of it: `exchange` gets the
//! columns its rows are hashed on. Returns the plan; `projected` says whether such a projection is on top.
unique_ptr<LogicalOperator> HashOnJoinKeys(Binder &binder, LogicalComparisonJoin &join, idx_t side,
                                           const vector<idx_t> &conditions, const vector<ColumnBinding> &side_bindings,
                                           const vector<LogicalType> &side_types, unique_ptr<LogicalOperator> plan,
                                           PlanExchange &exchange, bool &projected) {
	const auto bindings = plan->GetColumnBindings();
	D_ASSERT(bindings.size() == side_bindings.size());
	// A row goes where its keys hash to: the columns that are keys, behind them a column for each key that has to be
	// computed
	vector<unique_ptr<Expression>> computed;
	for (auto c : conditions) {
		auto &condition = join.conditions[c];
		auto &key = side == 0 ? condition.GetLHS() : condition.GetRHS();
		optional_idx column;
		if (key.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			auto &binding = key.Cast<BoundColumnRefExpression>().Binding();
			for (idx_t i = 0; i < side_bindings.size() && !column.IsValid(); i++) {
				if (side_bindings[i] == binding) {
					column = i;
				}
			}
		}
		if (!column.IsValid()) {
			auto copy = key.Copy();
			ColumnBindingReplacer to_side;
			to_side.AddReplacements(side_bindings, bindings);
			to_side.VisitExpression(&copy);
			column = bindings.size() + computed.size();
			computed.push_back(std::move(copy));
		}
		exchange.keys.push_back(column.GetIndex());
		exchange.key_names.push_back(key.ToString());
	}
	projected = !computed.empty();
	if (!projected) {
		return plan;
	}
	vector<unique_ptr<Expression>> select_list;
	for (idx_t i = 0; i < bindings.size(); i++) {
		select_list.push_back(make_uniq<BoundColumnRefExpression>(side_types[i], bindings[i]));
	}
	for (auto &key : computed) {
		select_list.push_back(std::move(key));
	}
	auto projection = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(select_list));
	if (plan->has_estimated_cardinality) {
		projection->SetEstimatedCardinality(plan->estimated_cardinality);
	}
	projection->children.push_back(std::move(plan));
	return std::move(projection);
}

} // namespace

bool Cutter::MergeJoin(unique_ptr<LogicalOperator> &op, DistributedScan &left, DistributedScan &right) {
	auto &binder = input.optimizer.binder;
	const auto name = JoinName(*op);
	auto refuse = [&](const string &why) {
		Note("no-merge", name + ": " + why);
		return false;
	};
	DistributedScan *scans[2] = {&left, &right};
	optional_ptr<LogicalGet> gathers[2];
	vector<reference<LogicalOperator>> links[2];
	vector<unique_ptr<LogicalOperator>> chains[2];
	auto obstacle = JoinMergeObstacle(*this, *op, scans, gathers, links, chains);
	if (!obstacle.empty()) {
		return refuse(obstacle);
	}
	optional_idx small;
	string why;
	auto chosen = ChooseMergeMode(*this, *op, small, why);
	if (!chosen) {
		return refuse(why);
	}
	const auto mode = *chosen;
	const bool comparison = op->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN;

	op->ResolveOperatorTypes();
	const auto old_bindings = op->GetColumnBindings();
	const auto types = op->types;
	const bool has_cardinality = op->has_estimated_cardinality;
	const idx_t cardinality = op->estimated_cardinality;
	const auto gather_index = binder.GenerateTableIndex();
	vector<ColumnBinding> side_bindings[2];
	vector<LogicalType> side_types[2];
	for (idx_t side = 0; side < 2; side++) {
		op->children[side]->ResolveOperatorTypes();
		side_bindings[side] = op->children[side]->GetColumnBindings();
		side_types[side] = op->children[side]->types;
	}

	auto merged = make_shared_ptr<DistributedScan>();
	merged->cut_kind = "join";
	merged->join_filters = runtime_filters;
	// What the merge takes out of the plan, put back when it fails: the sides, the join itself
	unique_ptr<LogicalOperator> sides[2];
	unique_ptr<LogicalOperator> join_plan;
	ColumnBindingReplacer to_readers;
	bool rebound = false;
	idx_t join_stage = 0;
	unique_ptr<LogicalProjection> restorer;
	try {
		restorer = StateRestorer(types, gather_index, false);
		// (the stage that reads a BROADCAST comes after it)
		idx_t order[2] = {0, 1};
		if (mode == MergeMode::BROADCAST) {
			order[0] = small.GetIndex();
			order[1] = 1 - small.GetIndex();
		}
		idx_t roots[2];
		// What the root of each side writes: its GATHER to the initiator, which goes to the join now
		idx_t root_exchanges[2];
		// The plan of the root stage of each side: what read column i of the gather reads column i of the stage
		unique_ptr<LogicalOperator> root_plans[2];
		for (auto side : order) {
			roots[side] = AppendStages(context, *merged, *scans[side], true, root_plans[side]);
			D_ASSERT(merged->stages[roots[side]].outputs.size() == 1);
			root_exchanges[side] = merged->stages[roots[side]].outputs[0];
		}
		vector<idx_t> conditions;
		if (mode == MergeMode::HASH) {
			auto &join = op->Cast<LogicalComparisonJoin>();
			for (idx_t c = 0; c < join.conditions.size(); c++) {
				if (IsEquality(join.conditions[c])) {
					conditions.push_back(c);
				}
			}
		}
		unique_ptr<LogicalOperator> readers[2];
		for (idx_t side = 0; side < 2; side++) {
			auto &stage = merged->stages[roots[side]];
			// The plan of the root stage of the side with the links on top
			auto plan = StackChain(binder, std::move(root_plans[side]), *gathers[side], chains[side]);
			if (mode == MergeMode::BROADCAST && side != small.GetIndex()) {
				// the stage that joins: the side's rows stay where they are
				readers[side] = std::move(plan);
				continue;
			}
			auto &exchange = merged->exchanges[root_exchanges[side]];
			bool projected = false;
			if (comparison) {
				plan = HashOnJoinKeys(binder, op->Cast<LogicalComparisonJoin>(), side, conditions, side_bindings[side],
				                      side_types[side], std::move(plan), exchange, projected);
			}
			if (mode == MergeMode::BROADCAST) {
				exchange.kind = ExchangeKind::BROADCAST;
				exchange.max_bytes = BroadcastRuntimeLimit(broadcast_max_bytes);
			} else {
				exchange.kind = exchange.keys.empty() ? ExchangeKind::GATHER : ExchangeKind::HASH;
			}
			SealStage(*plan, stage);
			// The join reads the side as it was, column by column: a computed key was only there to send the rows
			// by, and the states of an aggregate cross as their layouts
			const auto reader_index = binder.GenerateTableIndex();
			unique_ptr<LogicalOperator> reader =
			    MakeExchangeScan(root_exchanges[side], StateLayouts(stage.output_types), reader_index);
			auto side_restorer = StateRestorer(side_types[side], reader_index, projected);
			if (side_restorer) {
				if (stage.estimated_rows.IsValid()) {
					reader->SetEstimatedCardinality(stage.estimated_rows.GetIndex());
				}
				side_restorer->children.push_back(std::move(reader));
				reader = std::move(side_restorer);
			}
			if (stage.estimated_rows.IsValid()) {
				reader->SetEstimatedCardinality(stage.estimated_rows.GetIndex());
			}
			reader->ResolveOperatorTypes();
			readers[side] = std::move(reader);
		}
		// The join, with the readers as its sides, is the plan of its stage
		for (idx_t side = 0; side < 2; side++) {
			auto new_bindings = readers[side]->GetColumnBindings();
			D_ASSERT(new_bindings.size() == side_bindings[side].size());
			for (idx_t i = 0; i < new_bindings.size(); i++) {
				if (new_bindings[i] != side_bindings[side][i]) {
					to_readers.replacement_bindings.emplace_back(side_bindings[side][i], new_bindings[i]);
				}
			}
			sides[side] = std::move(op->children[side]);
			op->children[side] = std::move(readers[side]);
		}
		to_readers.VisitOperatorBindings(*op);
		rebound = true;
		join_plan = std::move(op);
		if (mode == MergeMode::BROADCAST) {
			const auto large = 1 - small.GetIndex();
			join_stage = roots[large];
			auto &stage = merged->stages[join_stage];
			stage.inputs.push_back(root_exchanges[small.GetIndex()]);
			merged->exchanges[root_exchanges[small.GetIndex()]].consumer = join_stage;
			SealStage(*join_plan, stage);
		} else {
			PlanStage stage;
			stage.inputs = {root_exchanges[0], root_exchanges[1]};
			stage.single = mode == MergeMode::SINGLE;
			SealStage(*join_plan, stage);
			join_stage = AddStage(*merged, std::move(stage));
			AddExchange(*merged, join_stage, INITIATOR_STAGE, ExchangeKind::GATHER);
		}
		if (join_plan->types != types) {
			throw CutRefusedException("the join changes its types in a stage");
		}
	} catch (std::exception &ex) {
		RethrowIfFatal(ex);
		if (join_plan) {
			op = std::move(join_plan);
		}
		for (idx_t side = 0; side < 2; side++) {
			if (sides[side]) {
				op->children[side] = std::move(sides[side]);
			}
		}
		if (rebound) {
			ColumnBindingReplacer back;
			for (auto &replacement : to_readers.replacement_bindings) {
				back.replacement_bindings.emplace_back(replacement.new_binding, replacement.old_binding);
			}
			back.VisitOperatorBindings(*op);
		}
		op->ResolveOperatorTypes();
		return refuse("its stage cannot be shipped: " + ErrorData(ex).RawMessage());
	}
	// (the runtime filters of the scans stay: a join still on this node may fill them, and what the merged join
	// would have filled is never ready, which the gather skips)
	merged->scan_id = merged->FirstScan()->scan_id;
	const char *mode_name = mode == MergeMode::BROADCAST ? "BROADCAST" : mode == MergeMode::HASH ? "HASH" : "SINGLE";
	Note("merge", StringUtil::Format("%s: %s of %llu stages", name, mode_name, merged->stages.size()));
	if (comparison) {
		AssignRuntimeFilters(*merged, join_plan->Cast<LogicalComparisonJoin>(), *join_plan, join_stage);
	}
	for (auto scan : scans) {
		extended_scans.erase(scan);
	}
	auto gather = MakeRestoredGather(std::move(merged), types, gather_index, std::move(restorer), has_cardinality,
	                                 cardinality);
	PlaceMergedGather(*this, op, join_plan.get(), std::move(gather), old_bindings);
	return true;
}

namespace {

//! Why `op`, a set operation `setop` (or a DISTINCT of it) whose inputs are gathers of `inputs` through filters and
//! projections, stays on the initiator; empty when it does not. `keys`: the columns its rows are hashed on unless
//! `local` (a UNION ALL that runs with the last stages of its inputs). Fills `gathers` per input, `input_types`,
//! and `chains` with copies of the links of each input, bottom first, prepared for the workers.
string SetOpMergeObstacle(Cutter &cutter, LogicalOperator &op, LogicalOperator &setop,
                          const vector<DistributedScan *> &inputs, const vector<idx_t> &keys, bool local,
                          vector<optional_ptr<LogicalGet>> &gathers, vector<LogicalType> &input_types,
                          vector<vector<unique_ptr<LogicalOperator>>> &chains) {
	const auto input_count = setop.children.size();
	vector<vector<reference<LogicalOperator>>> links(input_count);
	gathers.resize(input_count);
	duckdb::unordered_set<string> scan_ids;
	for (idx_t i = 0; i < input_count; i++) {
		gathers[i] = SideGather(*setop.children[i], links[i]);
		if (!gathers[i]) {
			return ChildObstacle(*setop.children[i], InputName(i));
		}
		for (idx_t j = 0; j < i; j++) {
			if (inputs[j] == inputs[i]) {
				return StringUtil::Format("its inputs %llu and %llu read the same distributed scan", j + 1, i + 1);
			}
		}
		auto obstacle = GatherObstacle(*inputs[i], *gathers[i], InputName(i), cutter.merge_aggregates);
		if (!obstacle.empty()) {
			return obstacle;
		}
		// (the workers know a scan by its id: no two scans of one graph may share one)
		if (!AddScanIds(*inputs[i], scan_ids)) {
			return InputName(i) + " reads a scan of the same table index as another input";
		}
	}
	if (HasParameter(op)) {
		return "it refers to a prepared statement parameter";
	}
	string why;
	for (reference<LogicalOperator> above = op;; above = *above.get().children[0]) {
		if (!cutter.WorkersCanEvaluate(above.get(), false, why)) {
			return why;
		}
		if (&above.get() == &setop) {
			break;
		}
	}
	for (idx_t i = 0; i < input_count; i++) {
		setop.children[i]->ResolveOperatorTypes();
		if (i == 0) {
			input_types = setop.children[i]->types;
		} else if (setop.children[i]->types != input_types) {
			return "its inputs have columns of different types";
		}
	}
	if (!local) {
		// Equal rows of two inputs meet only when their keys hash alike
		for (auto key : keys) {
			if (HasCollation(input_types[key])) {
				return "a column of " + input_types[key].ToString() +
				       ", whose equal values the workers would hash apart";
			}
		}
	} else {
		for (idx_t i = 0; i < input_count; i++) {
			auto &scan = *inputs[i];
			const idx_t root = scan.stages.size() - 1;
			auto &stage = scan.Root();
			if (stage.scan || stage.single) {
				return StringUtil::Format("the last stage of %s %s: what a stage of the others ran could not join it",
				                          InputName(i), stage.scan ? "scans a table" : "runs on one worker");
			}
			for (auto &filter : scan.filters) {
				if (scan.exchanges[filter.exchange].producer == root || filter.stage == root) {
					return StringUtil::Format("the last stage of %s takes part in a runtime filter", InputName(i));
				}
			}
		}
	}
	// The links between a gather and the set operation go to the stage of the input; only copies, until it takes
	// them
	chains.resize(input_count);
	for (idx_t i = 0; i < input_count; i++) {
		for (auto link = links[i].rbegin(); link != links[i].rend(); ++link) {
			auto copy = CopyLink(link->get());
			if (!cutter.WorkersCanEvaluate(*copy, false, why)) {
				return StringUtil::Format("%s: %s", InputName(i), why);
			}
			chains[i].push_back(std::move(copy));
		}
	}
	return string();
}

} // namespace

bool Cutter::MergeSetOp(unique_ptr<LogicalOperator> &op, vector<DistributedScan *> inputs) {
	auto &binder = input.optimizer.binder;
	// The set operation: `op`, or the UNION ALL of the DISTINCT `op` is, whose rows are hashed on its targets
	vector<idx_t> keys;
	reference<unique_ptr<LogicalOperator>> slot = op;
	const bool distinct = op->type == LogicalOperatorType::LOGICAL_DISTINCT;
	if (distinct) {
		auto setop_slot = SetOpOfDistinct(op, keys);
		D_ASSERT(setop_slot);
		slot = *setop_slot;
	}
	auto &setop = *slot.get();
	D_ASSERT(IsSetOperation(setop) && inputs.size() == setop.children.size());
	const auto name = distinct ? DistinctSetOpName(setop) : SetOpName(setop);
	auto refuse = [&](const string &why) {
		Note("no-merge", name + ": " + why);
		return false;
	};
	const auto input_count = setop.children.size();
	// A UNION ALL needs no row where another is: the last stages of its inputs become one, which runs it
	const bool local = !distinct && IsUnionAll(setop);
	if (!distinct) {
		for (idx_t i = 0; i < setop.Cast<LogicalSetOperation>().column_count; i++) {
			keys.push_back(i);
		}
	}
	if (input_count < 2) {
		return refuse("fewer than two inputs");
	}
	vector<optional_ptr<LogicalGet>> gathers;
	vector<LogicalType> input_types;
	vector<vector<unique_ptr<LogicalOperator>>> chains;
	auto obstacle = SetOpMergeObstacle(*this, *op, setop, inputs, keys, local, gathers, input_types, chains);
	if (!obstacle.empty()) {
		return refuse(obstacle);
	}
	// What a key is, for EXPLAIN: what an input that is a projection computes there
	vector<vector<string>> key_names(input_count);
	for (idx_t i = 0; i < input_count; i++) {
		auto &child = *setop.children[i];
		for (auto key : keys) {
			key_names[i].push_back(child.type == LogicalOperatorType::LOGICAL_PROJECTION &&
			                               key < child.expressions.size()
			                           ? child.expressions[key]->ToString()
			                           : "#" + std::to_string(key + 1));
		}
	}
	// (a set operation without ALL keeps one of equal rows: each input may drop its own duplicates first)
	const bool drops_duplicates = !setop.Cast<LogicalSetOperation>().setop_all || (distinct && IsUnionAll(setop));
	const bool local_distinct = !local && setop_local_distinct && drops_duplicates;

	op->ResolveOperatorTypes();
	const auto old_bindings = op->GetColumnBindings();
	const auto types = op->types;
	const bool has_cardinality = op->has_estimated_cardinality;
	const idx_t cardinality = op->estimated_cardinality;
	const auto gather_index = binder.GenerateTableIndex();

	auto merged = make_shared_ptr<DistributedScan>();
	merged->cut_kind = "setop";
	merged->join_filters = runtime_filters;
	// What the merge takes out of the plan, put back when it fails: the inputs, `op` itself
	vector<unique_ptr<LogicalOperator>> originals(input_count);
	unique_ptr<LogicalOperator> stage_plan;
	unique_ptr<LogicalProjection> restorer;
	vector<CutNote> local_notes;
	try {
		restorer = StateRestorer(types, gather_index, false);
		vector<unique_ptr<LogicalOperator>> readers(input_count);
		PlanStage stage;
		idx_t rows = 0;
		bool rows_known = true;
		for (idx_t i = 0; i < input_count; i++) {
			auto &from = *inputs[i];
			if (local) {
				// The stages below the last one of the input as they are; the last one's plan goes to the stage of
				// the UNION ALL, reading the same of them
				const idx_t exchange_offset = merged->exchanges.size();
				const idx_t filter_offset = merged->filters.size();
				unique_ptr<LogicalOperator> plan;
				AppendStages(context, *merged, from, false, plan);
				auto &root = from.Root();
				readers[i] = StackChain(binder, std::move(plan), *gathers[i], chains[i]);
				for (auto in : root.inputs) {
					stage.inputs.push_back(in + exchange_offset);
				}
				for (auto filter : root.start_after) {
					stage.start_after.push_back(filter + filter_offset);
				}
				for (auto &broadcast : root.broadcasts) {
					stage.broadcasts.push_back(broadcast);
				}
				if (root.estimated_rows.IsValid()) {
					rows += root.estimated_rows.GetIndex();
				} else {
					rows_known = false;
				}
				continue;
			}
			unique_ptr<LogicalOperator> root_plan;
			const auto root_index = AppendStages(context, *merged, from, true, root_plan);
			auto &root = merged->stages[root_index];
			auto plan = StackChain(binder, std::move(root_plan), *gathers[i], chains[i]);
			if (local_distinct) {
				const auto bindings = plan->GetColumnBindings();
				vector<unique_ptr<Expression>> targets;
				for (idx_t c = 0; c < bindings.size(); c++) {
					targets.push_back(make_uniq<BoundColumnRefExpression>(plan->types[c], bindings[c]));
				}
				auto local_distinct_op = make_uniq<LogicalDistinct>(std::move(targets), DistinctType::DISTINCT);
				if (plan->has_estimated_cardinality) {
					local_distinct_op->SetEstimatedCardinality(plan->estimated_cardinality);
				}
				local_distinct_op->children.push_back(std::move(plan));
				local_distinct_op->ResolveOperatorTypes();
				plan = std::move(local_distinct_op);
				local_notes.push_back(
				    {"setop-local-distinct",
				     StringUtil::Format("%s: its input %llu: %s", name, i + 1, StringUtil::Join(key_names[i], ", "))});
			}
			D_ASSERT(root.outputs.size() == 1);
			const auto root_exchange = root.outputs[0];
			auto &exchange = merged->exchanges[root_exchange];
			exchange.kind = ExchangeKind::HASH;
			exchange.keys = keys;
			exchange.key_names = key_names[i];
			SealStage(*plan, root);
			unique_ptr<LogicalOperator> reader =
			    MakeExchangeScan(root_exchange, StateLayouts(root.output_types), binder.GenerateTableIndex());
			if (root.estimated_rows.IsValid()) {
				reader->SetEstimatedCardinality(root.estimated_rows.GetIndex());
			}
			reader->ResolveOperatorTypes();
			stage.inputs.push_back(root_exchange);
			readers[i] = std::move(reader);
		}
		if (local && rows_known) {
			stage.estimated_rows = rows;
		}
		for (idx_t i = 0; i < input_count; i++) {
			originals[i] = std::move(setop.children[i]);
			setop.children[i] = std::move(readers[i]);
		}
		stage_plan = std::move(op);
		SealStage(*stage_plan, stage);
		if (stage_plan->types != types) {
			throw CutRefusedException("the set operation changes its types in a stage");
		}
		AddExchange(*merged, AddStage(*merged, std::move(stage)), INITIATOR_STAGE, ExchangeKind::GATHER);
	} catch (std::exception &ex) {
		RethrowIfFatal(ex);
		if (stage_plan) {
			op = std::move(stage_plan);
		}
		for (idx_t i = 0; i < input_count; i++) {
			if (originals[i]) {
				setop.children[i] = std::move(originals[i]);
			}
		}
		op->ResolveOperatorTypes();
		return refuse("its stage cannot be shipped: " + ErrorData(ex).RawMessage());
	}
	for (auto &note : local_notes) {
		Note(note.kind, note.detail);
	}
	merged->scan_id = merged->FirstScan()->scan_id;
	Note("merge", StringUtil::Format("%s: %s of %llu stages", name, local ? "LOCAL" : "HASH", merged->stages.size()));
	for (auto scan : inputs) {
		extended_scans.erase(scan);
	}
	auto gather = MakeRestoredGather(std::move(merged), types, gather_index, std::move(restorer), has_cardinality,
	                                 cardinality);
	PlaceMergedGather(*this, op, stage_plan.get(), std::move(gather), old_bindings);
	return true;
}

namespace {

//! Each of `keys` as a column of `gather`, read through `links` (top first) with the projections among them: the
//! columns the rows are hashed on, so that equal keys meet, each once, and what EXPLAIN calls them. Why not, when one
//! is no such column or one would hash equal values apart; empty otherwise.
string GatherKeyColumns(const vector<reference<const Expression>> &keys,
                        const vector<reference<LogicalOperator>> &links, LogicalGet &gather, vector<idx_t> &columns,
                        vector<string> &key_names) {
	const auto gather_bindings = gather.GetColumnBindings();
	for (auto &key : keys) {
		optional_idx position;
		auto column = OneToOneColumn(key.get());
		if (column) {
			auto binding = column->Binding();
			bool found = true;
			for (auto &link : links) {
				if (link.get().type != LogicalOperatorType::LOGICAL_PROJECTION) {
					continue;
				}
				const auto own = link.get().GetColumnBindings();
				auto at = std::find(own.begin(), own.end(), binding);
				optional_ptr<const BoundColumnRefExpression> inner;
				if (at != own.end()) {
					inner = OneToOneColumn(*link.get().expressions[NumericCast<idx_t>(at - own.begin())]);
				}
				if (!inner) {
					found = false;
					break;
				}
				binding = inner->Binding();
			}
			auto at = std::find(gather_bindings.begin(), gather_bindings.end(), binding);
			if (found && at != gather_bindings.end()) {
				position = NumericCast<idx_t>(at - gather_bindings.begin());
			}
		}
		if (!position.IsValid()) {
			return "its key " + key.get().ToString() + " is not a column of the distributed scan it reads";
		}
		auto &type = gather.returned_types[position.GetIndex()];
		if (HasCollation(type)) {
			return "a key of " + type.ToString() + ", whose equal values the workers would hash apart";
		}
		if (std::find(columns.begin(), columns.end(), position.GetIndex()) == columns.end()) {
			columns.push_back(position.GetIndex());
			key_names.push_back(key.get().ToString());
		}
	}
	return string();
}

} // namespace

bool Cutter::StageAboveGather(unique_ptr<LogicalOperator> &top, LogicalOperator &op, string &why) {
	D_ASSERT(IsStageable(op));
	auto &binder = input.optimizer.binder;
	// What a row goes by: the group keys of the aggregate, or the targets of the DISTINCT
	vector<reference<const Expression>> keys;
	string name;
	if (op.type == LogicalOperatorType::LOGICAL_DISTINCT) {
		name = "DISTINCT";
		for (auto &target : op.Cast<LogicalDistinct>().distinct_targets) {
			keys.push_back(*target);
		}
	} else {
		auto &aggr = op.Cast<LogicalAggregate>();
		name = aggr.groups.empty() ? "aggregate without group keys" : "aggregate";
		for (auto &group : aggr.groups) {
			keys.push_back(*group);
		}
	}
	auto refuse = [&](const string &reason) {
		why = name + ": " + reason;
		return false;
	};
	vector<reference<LogicalOperator>> links;
	auto gather = SideGather(*op.children[0], links);
	D_ASSERT(gather);
	auto scan = GatherScan(*gather);
	// (the stage reads the exchange as the initiator read the gather: column for column, states as their layouts)
	auto obstacle = GatherObstacle(*scan, *gather, "its input", true, false);
	if (!obstacle.empty()) {
		return refuse(obstacle);
	}
	if (!ReadsWhole(*gather)) {
		return refuse("its input reads a part of what its gather returns");
	}
	if (HasParameter(*top)) {
		return refuse("it refers to a prepared statement parameter");
	}
	for (reference<LogicalOperator> part = *top; &part.get() != gather.get(); part = *part.get().children[0]) {
		string reason;
		if (!WorkersCanEvaluate(part.get(), false, reason)) {
			return refuse(reason);
		}
	}
	vector<idx_t> columns;
	vector<string> key_names;
	auto key_obstacle = GatherKeyColumns(keys, links, *gather, columns, key_names);
	if (!key_obstacle.empty()) {
		return refuse(key_obstacle);
	}

	top->ResolveOperatorTypes();
	const auto old_bindings = top->GetColumnBindings();
	const auto types = top->types;
	const bool has_cardinality = top->has_estimated_cardinality;
	const idx_t cardinality = top->estimated_cardinality;
	const auto gather_index = binder.GenerateTableIndex();
	auto merged = make_shared_ptr<DistributedScan>();
	merged->cut_kind = op.type == LogicalOperatorType::LOGICAL_DISTINCT ? "distinct"
	                   : columns.empty()                                ? "aggregate"
	                                                                    : "aggregate-shuffle";
	merged->join_filters = scan->join_filters;
	// The gather gives way to what reads the exchange, under its table index; put back when the stage fails
	reference<unique_ptr<LogicalOperator>> bottom = links.empty() ? op.children[0] : links.back().get().children[0];
	unique_ptr<LogicalOperator> taken_gather;
	unique_ptr<LogicalOperator> stage_plan;
	unique_ptr<LogicalProjection> restorer;
	try {
		restorer = StateRestorer(types, gather_index, false);
		const auto root = AppendStages(context, *merged, *scan);
		D_ASSERT(merged->stages[root].outputs.size() == 1);
		const auto exchange = merged->stages[root].outputs[0];
		auto &edge = merged->exchanges[exchange];
		edge.kind = columns.empty() ? ExchangeKind::GATHER : ExchangeKind::HASH;
		edge.keys = columns;
		edge.key_names = key_names;
		unique_ptr<LogicalOperator> reader = MakeExchangeScan(exchange, gather->returned_types, gather->table_index);
		if (merged->stages[root].estimated_rows.IsValid()) {
			reader->SetEstimatedCardinality(merged->stages[root].estimated_rows.GetIndex());
		}
		reader->ResolveOperatorTypes();
		taken_gather = std::move(bottom.get());
		bottom.get() = std::move(reader);
		stage_plan = std::move(top);
		PlanStage stage;
		stage.inputs.push_back(exchange);
		stage.single = columns.empty();
		SealStage(*stage_plan, stage);
		if (stage_plan->types != types) {
			throw CutRefusedException("the %s changes its types in a stage", name);
		}
		AddExchange(*merged, AddStage(*merged, std::move(stage)), INITIATOR_STAGE, ExchangeKind::GATHER);
	} catch (std::exception &ex) {
		RethrowIfFatal(ex);
		if (stage_plan) {
			top = std::move(stage_plan);
		}
		if (taken_gather) {
			bottom.get() = std::move(taken_gather);
		}
		top->ResolveOperatorTypes();
		return refuse("its stage cannot be shipped: " + ErrorData(ex).RawMessage());
	}
	merged->scan_id = merged->FirstScan()->scan_id;
	const auto note = notes.size();
	Note("merge",
	     StringUtil::Format("%s: %s of %llu stages", name, columns.empty() ? "SINGLE" : "HASH", merged->stages.size()));
	const bool extended = extended_scans.erase(scan.get()) > 0;
	auto result = MakeRestoredGather(std::move(merged), types, gather_index, std::move(restorer), has_cardinality,
	                                 cardinality);
	const bool is_root = PlaceMergedGather(*this, top, stage_plan.get(), std::move(result), old_bindings);
	const auto new_bindings = top->GetColumnBindings();
	if (stagings) {
		Staging staging;
		staging.top = &top;
		staging.stage_plan = std::move(stage_plan);
		staging.bottom = &bottom.get();
		staging.gather = std::move(taken_gather);
		staging.old_bindings = old_bindings;
		staging.new_bindings = new_bindings;
		staging.scan = scan.get();
		staging.extended = extended;
		staging.root = is_root;
		staging.note = note;
		stagings->push_back(std::move(staging));
	}
	return true;
}

void Cutter::UndoStagings(vector<Staging> &done) {
	for (idx_t i = done.size(); i-- > 0;) {
		auto &staging = done[i];
		// (the exchange scan in its place goes, and so do the new gather and what restores its states)
		*staging.bottom = std::move(staging.gather);
		*staging.top = std::move(staging.stage_plan);
		auto &top = **staging.top;
		top.ResolveOperatorTypes();
		if (staging.root) {
			merge_plan = &top;
		}
		ColumnBindingReplacer bindings;
		bindings.AddReplacements(staging.new_bindings, staging.old_bindings);
		bindings.VisitOperator(*merge_plan);
		if (staging.extended) {
			extended_scans.insert(staging.scan);
		}
		notes.erase(notes.begin() + NumericCast<int64_t>(staging.note));
	}
	done.clear();
}

namespace {

//! The slot of the skein_exchange_scan of `exchange` in `op`; null when `op` has none
optional_ptr<unique_ptr<LogicalOperator>> ExchangeScanSlot(unique_ptr<LogicalOperator> &op, idx_t exchange) {
	if (op->type == LogicalOperatorType::LOGICAL_GET) {
		auto read = ExchangeScanExchange(op->Cast<LogicalGet>());
		if (read.IsValid() && read.GetIndex() == exchange) {
			return &op;
		}
	}
	for (auto &child : op->children) {
		auto found = ExchangeScanSlot(child, exchange);
		if (found) {
			return found;
		}
	}
	return nullptr;
}

//! `stage`'s plan is now `plan`: its bytes and what EXPLAIN shows of it (what else is told of a plan is set where it
//! changes: a plan whose exchanges are only renumbered keeps it)
void SetStagePlan(PlanStage &stage, LogicalOperator &plan) {
	stage.serialized_plan = SerializePlan(plan);
	stage.plan_text = plan.ToString();
	stage.plan_summary.clear();
	SummarizePlan(plan, 0, stage.plan_summary);
}

} // namespace

namespace {

//! Merges the stages that exchange `exchange` of `scan`, a FORWARD, links, as MergeForwardStages does; false when they
//! do not qualify, and `scan` is unchanged then
bool MergeForward(Cutter &cutter, DistributedScan &scan, idx_t exchange, idx_t worker_count, idx_t rows_per_task) {
	auto &context = cutter.context;
	auto &edge = scan.exchanges[exchange];
	if (edge.kind != ExchangeKind::FORWARD || edge.consumer == INITIATOR_STAGE) {
		return false;
	}
	const auto p = edge.producer;
	const auto c = edge.consumer;
	D_ASSERT(p < c && c < scan.stages.size());
	auto &producer = scan.stages[p];
	auto &consumer = scan.stages[c];
	if (producer.outputs.size() != 1 || producer.single || consumer.single || consumer.scan) {
		return false;
	}
	auto tasks = [&](const PlanStage &stage) {
		return stage.scan ? worker_count : FixedTaskCount(stage.estimated_rows, worker_count, rows_per_task);
	};
	if (tasks(producer) != tasks(consumer)) {
		return false;
	}
	// (a stage that scans reads BROADCAST exchanges only: every worker runs a task of it)
	if (producer.scan) {
		for (auto input : consumer.inputs) {
			if (input != exchange && scan.exchanges[input].kind != ExchangeKind::BROADCAST) {
				return false;
			}
		}
	}
	auto stage_of = [&](idx_t s) {
		return s == p ? c - 1 : s > p ? s - 1 : s;
	};
	auto exchange_of = [&](idx_t e) {
		return e > exchange ? e - 1 : e;
	};
	// (a filter is collected from an exchange, and goes to a stage other than the one that writes it)
	for (auto &filter : scan.filters) {
		if (filter.exchange == exchange ||
		    stage_of(filter.stage) == stage_of(scan.exchanges[filter.exchange].producer)) {
			return false;
		}
	}
	// Everything that can fail first: `scan` changes only once all of it is there
	PlanStage merged;
	vector<std::pair<idx_t, PlanStage>> replanned;
	try {
		auto plan = DeserializePlan(context, consumer.serialized_plan, true);
		auto slot = ExchangeScanSlot(plan, exchange);
		if (!slot) {
			return false;
		}
		auto &get = (*slot)->Cast<LogicalGet>();
		if (!get.projection_ids.empty() || get.table_filters.HasFilters()) {
			return false;
		}
		auto below = DeserializePlan(context, producer.serialized_plan, true);
		below->ResolveOperatorTypes();
		const auto bindings = below->GetColumnBindings();
		// What read column i of the exchange reads column i of the producer's plan, under the same binding
		vector<unique_ptr<Expression>> select_list;
		for (auto &id : get.GetColumnIds()) {
			const auto column = id.GetPrimaryIndex();
			if (column >= bindings.size() || column >= get.returned_types.size() ||
			    get.returned_types[column] != below->types[column]) {
				return false;
			}
			select_list.push_back(make_uniq<BoundColumnRefExpression>(below->types[column], bindings[column]));
		}
		auto projection = make_uniq<LogicalProjection>(get.table_index, std::move(select_list));
		if (get.has_estimated_cardinality) {
			projection->SetEstimatedCardinality(get.estimated_cardinality);
		}
		projection->children.push_back(std::move(below));
		*slot = std::move(projection);
		plan->ResolveOperatorTypes();
		if (plan->types != consumer.output_types) {
			return false;
		}
		DropExchangeNumber(*plan, exchange);
		SetStagePlan(merged, *plan);
		merged.handled_rows = MostEstimatedRows(*plan);
		merged.topn = TopNFilterOf(*plan);
		for (idx_t s = 0; s < scan.stages.size(); s++) {
			auto &inputs = scan.stages[s].inputs;
			if (s == p || s == c ||
			    std::none_of(inputs.begin(), inputs.end(), [&](idx_t input) { return input > exchange; })) {
				continue;
			}
			auto other = DeserializePlan(context, scan.stages[s].serialized_plan, true);
			DropExchangeNumber(*other, exchange);
			PlanStage again;
			SetStagePlan(again, *other);
			replanned.emplace_back(s, std::move(again));
		}
	} catch (std::exception &ex) {
		RethrowIfFatal(ex);
		LogSwallowed(context, "merging a stage into the stage it reads", ex);
		// (an optimization: the stages stay as they are)
		return false;
	}
	merged.scan = std::move(producer.scan);
	merged.broadcasts = producer.broadcasts;
	merged.broadcasts.insert(merged.broadcasts.end(), consumer.broadcasts.begin(), consumer.broadcasts.end());
	// (the exchanges the producer read take the place of the one the consumer read of it)
	for (auto input : consumer.inputs) {
		if (input != exchange) {
			merged.inputs.push_back(input);
			continue;
		}
		merged.inputs.insert(merged.inputs.end(), producer.inputs.begin(), producer.inputs.end());
	}
	merged.outputs = consumer.outputs;
	merged.output_types = consumer.output_types;
	merged.estimated_rows = consumer.estimated_rows;
	merged.start_after = producer.start_after;
	for (auto filter : consumer.start_after) {
		if (std::find(merged.start_after.begin(), merged.start_after.end(), filter) == merged.start_after.end()) {
			merged.start_after.push_back(filter);
		}
	}
	scan.stages[c] = std::move(merged);
	for (auto &entry : replanned) {
		auto &stage = scan.stages[entry.first];
		stage.serialized_plan = std::move(entry.second.serialized_plan);
		stage.plan_text = std::move(entry.second.plan_text);
		stage.plan_summary = std::move(entry.second.plan_summary);
	}
	scan.stages.erase(scan.stages.begin() + NumericCast<int64_t>(p));
	for (auto &stage : scan.stages) {
		for (auto &input : stage.inputs) {
			input = exchange_of(input);
		}
		for (auto &output : stage.outputs) {
			output = exchange_of(output);
		}
	}
	scan.exchanges.erase(scan.exchanges.begin() + NumericCast<int64_t>(exchange));
	for (auto &other : scan.exchanges) {
		other.producer = stage_of(other.producer);
		if (other.consumer != INITIATOR_STAGE) {
			other.consumer = stage_of(other.consumer);
		}
	}
	for (auto &filter : scan.filters) {
		filter.exchange = exchange_of(filter.exchange);
		filter.stage = stage_of(filter.stage);
	}
	cutter.Note("forward-merged",
	            StringUtil::Format("%s stage %llu into stage %llu, which read it through exchange %llu", scan.scan_id, p,
	                               c, exchange));
	return true;
}

} // namespace

void Cutter::MergeForwardStages(LogicalOperator &plan) {
	vector<duckdb::shared_ptr<DistributedScan>> scans;
	CollectDistributedScans(plan, scans);
	// (worker_count: as the constructor counted it)
	const auto rows_per_task = StageRowsPerTask(context);
	duckdb::unordered_set<const DistributedScan *> seen;
	for (auto &scan : scans) {
		if (!seen.insert(scan.get()).second) {
			continue;
		}
		// (a merge drops exchange e: the one after it is e then)
		for (idx_t e = 0; e < scan->exchanges.size();) {
			if (!MergeForward(*this, *scan, e, worker_count, rows_per_task)) {
				e++;
			}
		}
	}
}

idx_t CountGathers(const LogicalOperator &plan) {
	idx_t count = 0;
	CountGathersOf(plan, count);
	return count;
}

void Cutter::NoteSingleGraph(LogicalOperator &plan, idx_t before) {
	const auto after = CountGathers(plan);
	if (after == 1) {
		if (before > 1) {
			vector<duckdb::shared_ptr<DistributedScan>> scans;
			CollectDistributedScans(plan, scans);
			D_ASSERT(scans.size() == 1);
			Note("single-graph",
			     StringUtil::Format("%llu distributed scans into one of %llu stages", before, scans[0]->stages.size()));
		}
		return;
	}
	bool reads;
	auto meeting = MeetingPoint(plan, reads);
	if (after < 2 || !meeting || (!stage_graph && !gate_refused)) {
		// (with skein_stage_graph off the session asked for separate distributed scans)
		return;
	}
	auto refusal = merge_refusals.find(meeting.get());
	if (refusal != merge_refusals.end()) {
		Note("no-single-graph", refusal->second);
		return;
	}
	auto &op = *meeting;
	const bool join = IsMergeableJoin(op) || IsOtherJoin(op);
	const auto name = join ? JoinName(op) : IsSetOperation(op) ? SetOpName(op) : op.GetName();
	string why;
	if (!stage_graph) {
		why = "skein_stage_graph_gate keeps the statement out of the stage graph";
	} else if (join || IsSetOperation(op)) {
		vector<reference<LogicalOperator>> links;
		for (idx_t i = 0; i < op.children.size() && why.empty(); i++) {
			if (!SideGather(*op.children[i], links)) {
				why = ChildObstacle(*op.children[i], join ? SideName(i) : InputName(i));
			}
		}
		if (why.empty()) {
			why = "its inputs stay distributed scans of their own";
		}
	} else {
		why = "the workers do not run it in a stage";
	}
	Note("no-single-graph", name + ": " + why);
}

} // namespace skein
