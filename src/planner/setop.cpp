//===----------------------------------------------------------------------===//
// Set operations the workers run on rows they exchange
//
// UNION, INTERSECT and EXCEPT compare whole rows: sent to the worker all their columns hash to, equal rows of every
// input meet there, and each worker's set operation over its share is a part of the whole. A UNION ALL compares
// nothing: where what reads it hashes its rows on some of its columns, each of its inputs sends its rows where
// those columns hash to, and the UNION ALL stays with its reader.
//===----------------------------------------------------------------------===//
#include "skein/planner/cutter.hpp"

#include "skein/exec/gather.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_distinct.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"

#include <algorithm>
#include <functional>

namespace skein {

using namespace duckdb;

namespace {

bool ReadsClusterScan(const LogicalOperator &op) {
	if (IsClusterScan(op) || IsCteLeaf(op)) {
		return true;
	}
	for (auto &child : op.children) {
		if (ReadsClusterScan(*child)) {
			return true;
		}
	}
	return false;
}

bool IsChainLink(const LogicalOperator &op) {
	return (op.type == LogicalOperatorType::LOGICAL_FILTER || op.type == LogicalOperatorType::LOGICAL_PROJECTION) &&
	       op.children.size() == 1;
}

} // namespace

string SetOpName(const LogicalOperator &op) {
	string name;
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_UNION:
		name = "UNION";
		break;
	case LogicalOperatorType::LOGICAL_INTERSECT:
		name = "INTERSECT";
		break;
	default:
		name = "EXCEPT";
		break;
	}
	return op.Cast<LogicalSetOperation>().setop_all ? name + " ALL" : name;
}

bool HasCollation(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::VARCHAR:
		return !StringType::GetCollation(type).empty();
	case LogicalTypeId::STRUCT:
		for (auto &child : StructType::GetChildTypes(type)) {
			if (HasCollation(child.second)) {
				return true;
			}
		}
		return false;
	case LogicalTypeId::LIST:
		return HasCollation(ListType::GetChildType(type));
	case LogicalTypeId::ARRAY:
		return HasCollation(ArrayType::GetChildType(type));
	case LogicalTypeId::MAP:
		return HasCollation(MapType::KeyType(type)) || HasCollation(MapType::ValueType(type));
	default:
		return false;
	}
}

namespace {

//! What column `column` of `child` is, for EXPLAIN: the expression of a projection, or its position
string ColumnName(const LogicalOperator &child, idx_t column) {
	if (child.type == LogicalOperatorType::LOGICAL_PROJECTION && column < child.expressions.size()) {
		return child.expressions[column]->ToString();
	}
	return "#" + std::to_string(column + 1);
}

//! The operator that filters and projections down from `op` end in, where each of `columns` (columns of `op`) is
//! one of its own, which `keys` then lists in their order; null otherwise
optional_ptr<unique_ptr<LogicalOperator>> TraceColumns(unique_ptr<LogicalOperator> &op,
                                                       const vector<ColumnBinding> &columns, vector<idx_t> &keys) {
	auto bindings = columns;
	reference<unique_ptr<LogicalOperator>> slot = op;
	while (IsChainLink(*slot.get())) {
		auto &link = *slot.get();
		// (a filter returns the bindings of its child)
		if (link.type == LogicalOperatorType::LOGICAL_PROJECTION) {
			const auto own = link.GetColumnBindings();
			for (auto &binding : bindings) {
				optional_idx column;
				for (idx_t i = 0; i < own.size() && !column.IsValid(); i++) {
					if (own[i] == binding) {
						column = i;
					}
				}
				if (!column.IsValid()) {
					return nullptr;
				}
				auto &expr = *link.expressions[column.GetIndex()];
				if (expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
					return nullptr;
				}
				binding = expr.Cast<BoundColumnRefExpression>().Binding();
			}
		}
		slot = link.children[0];
	}
	const auto own = slot.get()->GetColumnBindings();
	keys.clear();
	for (auto &binding : bindings) {
		optional_idx column;
		for (idx_t i = 0; i < own.size() && !column.IsValid(); i++) {
			if (own[i] == binding) {
				column = i;
			}
		}
		if (!column.IsValid()) {
			return nullptr;
		}
		keys.push_back(column.GetIndex());
	}
	return &slot.get();
}

//! The targets of `distinct`, when each is a column
bool TargetColumns(const LogicalDistinct &distinct, vector<ColumnBinding> &targets) {
	for (auto &target : distinct.distinct_targets) {
		if (target->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
			return false;
		}
		targets.push_back(target->Cast<BoundColumnRefExpression>().Binding());
	}
	return !targets.empty();
}

//! Whether `columns` (of `op`) are columns of the set operation `op` ends in, `keys` then: a UNION ALL's rows can be
//! hashed on any of its columns; the rows of another arrive hashed on all of them, which have to be among `columns`
bool CoversSetOp(unique_ptr<LogicalOperator> &op, const vector<ColumnBinding> &columns, vector<idx_t> &keys) {
	auto bottom = TraceColumns(op, columns, keys);
	if (!bottom || !IsSetOperation(*bottom->get())) {
		return false;
	}
	auto &setop = bottom->get()->Cast<LogicalSetOperation>();
	if (setop.type == LogicalOperatorType::LOGICAL_UNION && setop.setop_all) {
		return true;
	}
	for (idx_t column = 0; column < setop.column_count; column++) {
		if (std::find(keys.begin(), keys.end(), column) == keys.end()) {
			return false;
		}
	}
	return true;
}

//! PlaceStage of `slot`, with `union_all` taken for the UNION ALL whose reader keeps one of equal rows meanwhile
Partitioning PlaceStageReadByDistinct(Cutter &cutter, unique_ptr<LogicalOperator> &root,
                                      unique_ptr<LogicalOperator> &slot, PlanStage &stage, StageBuild &build,
                                      const vector<ColumnBinding> &required, optional_ptr<LogicalOperator> union_all) {
	const auto outer = cutter.distinct_union;
	cutter.distinct_union = union_all;
	Partitioning spread;
	try {
		spread = cutter.PlaceStage(root, slot, stage, build, required);
	} catch (...) {
		cutter.distinct_union = outer;
		throw;
	}
	cutter.distinct_union = outer;
	return spread;
}

} // namespace

bool IsSetOperation(const LogicalOperator &op) {
	return op.type == LogicalOperatorType::LOGICAL_UNION || op.type == LogicalOperatorType::LOGICAL_INTERSECT ||
	       op.type == LogicalOperatorType::LOGICAL_EXCEPT;
}

bool Cutter::CanStageSetOp(LogicalOperator &op, string &why) {
	if (!stage_graph) {
		why = "skein_stage_graph is off";
		return false;
	}
	if (!IsSetOperation(op)) {
		why = "not a set operation";
		return false;
	}
	const auto name = SetOpName(op);
	const bool binary = op.type != LogicalOperatorType::LOGICAL_UNION;
	if (op.children.size() < 2 || (binary && op.children.size() != 2)) {
		why = name + ": not two inputs";
		return false;
	}
	for (auto &child : op.children) {
		child->ResolveOperatorTypes();
	}
	// Equal rows of two inputs hash alike only when their columns are of one type
	auto &types = op.children[0]->types;
	for (idx_t i = 1; i < op.children.size(); i++) {
		if (op.children[i]->types != types) {
			why = name + ": its inputs have columns of different types";
			return false;
		}
	}
	for (auto &type : types) {
		if (HasCollation(type)) {
			why = name + ": a column of " + type.ToString() + ", whose equal values the workers would hash apart";
			return false;
		}
	}
	string reason;
	for (idx_t i = 0; i < op.children.size(); i++) {
		if (!IsStageSide(*op.children[i], reason)) {
			why = StringUtil::Format("%s: its input %llu: %s", name, i + 1, reason);
			return false;
		}
	}
	for (idx_t i = 0; i < op.children.size(); i++) {
		if (!WorkersCanEvaluateTree(*op.children[i], false, true, reason)) {
			why = StringUtil::Format("%s: its input %llu: %s", name, i + 1, reason);
			return false;
		}
	}
	return true;
}

Partitioning Cutter::PlaceSetOp(unique_ptr<LogicalOperator> &root, unique_ptr<LogicalOperator> &slot, PlanStage &stage,
                                StageBuild &build, const vector<ColumnBinding> &required) {
	auto &setop = *slot;
	const bool on = exchange_elimination == ExchangeElimination::ON;
	const bool setop_all = setop.Cast<LogicalSetOperation>().setop_all;
	const bool union_all = setop.type == LogicalOperatorType::LOGICAL_UNION && setop_all;
	// (a UNION ALL the DISTINCT being placed reads is a UNION)
	const bool local_distinct = setop_local_distinct && (!setop_all || &setop == distinct_union.get());
	if (on) {
		// Every input is hashed on the same columns, in the same order: an input spread by them already stays here
		auto plan = PlanSetOp(setop, required);
		vector<string> names;
		for (auto column : plan.columns) {
			names.push_back(ColumnName(*setop.children[0], column));
		}
		CutNote note {"setop-shuffle", SetOpName(setop) + ": " + StringUtil::Join(names, ", ")};
		bool exchanged = false;
		for (idx_t i = 0; i < setop.children.size(); i++) {
			setop.children[i]->ResolveOperatorTypes();
			auto bindings = setop.children[i]->GetColumnBindings();
			vector<ColumnBinding> asked;
			for (auto column : plan.columns) {
				asked.push_back(bindings[column]);
			}
			if (plan.kept[i]) {
				// (when it is a UNION ALL, its own inputs may go through exchanges)
				optional_ptr<LogicalOperator> union_input;
				vector<idx_t> union_keys;
				if (!setop_all) {
					auto found = FindUnionAll(setop.children[i], bindings, union_keys);
					union_input = found ? found->get() : nullptr;
				}
				auto spread =
				    PlaceStageReadByDistinct(*this, root, setop.children[i], stage, build, asked, union_input);
				if (spread.PositionsIn(setop.children[i]->GetColumnBindings()) != plan.columns) {
					throw InvalidInputException("exchange elimination: %s: its input %llu is spread as %s, not by %s",
					                            SetOpName(setop), i + 1, spread.ToString(),
					                            StringUtil::Join(names, ", "));
				}
				build.shuffles.push_back(
				    {"exchange-elided", StringUtil::Format("%s: its input %llu is spread by %s", SetOpName(setop),
				                                           i + 1, StringUtil::Join(names, ", "))});
				continue;
			}
			HashKeys below;
			for (auto column : plan.columns) {
				below.columns.push_back(column);
				below.names.push_back(ColumnName(*setop.children[i], column));
			}
			if (local_distinct) {
				LocalDistinct(setop, i, build);
			}
			stage.inputs.push_back(PlaceInput(root, setop, i, std::move(below), build, asked));
			exchanged = true;
		}
		if (exchanged) {
			build.shuffles.push_back(std::move(note));
		}
		auto own = setop.GetColumnBindings();
		vector<ColumnBinding> keys;
		for (auto column : plan.columns) {
			keys.push_back(own[column]);
		}
		return Partitioning::Hash(keys);
	}
	vector<idx_t> keys;
	for (idx_t i = 0; i < setop.Cast<LogicalSetOperation>().column_count; i++) {
		keys.push_back(i);
	}
	if (union_all) {
		PlaceUnionAll(root, slot, keys, stage, build, required);
		return Partitioning();
	}
	const bool predicting = exchange_elimination != ExchangeElimination::OFF;
	SetOpPlan plan;
	if (predicting) {
		plan = PlanSetOp(setop, required);
	}
	vector<string> names;
	for (auto key : keys) {
		names.push_back(ColumnName(*setop.children[0], key));
	}
	// (said now: the inputs are about to become what reads the exchanges)
	CutNote note {"setop-shuffle", SetOpName(setop) + ": " + StringUtil::Join(names, ", ")};
	for (idx_t i = 0; i < setop.children.size(); i++) {
		// An input that is a UNION ALL sends the rows of its own inputs here
		vector<idx_t> union_keys;
		setop.children[i]->ResolveOperatorTypes();
		auto union_all_input = FindUnionAll(setop.children[i], setop.children[i]->GetColumnBindings(), union_keys);
		if (union_all_input) {
			// (equal rows of a UNION ALL that is an input of a set operation without ALL count once)
			PlaceUnionAll(root, *union_all_input, union_keys, stage, build, vector<ColumnBinding>(), !setop_all);
			continue;
		}
		HashKeys below;
		for (auto key : keys) {
			below.columns.push_back(key);
			below.names.push_back(ColumnName(*setop.children[i], key));
		}
		vector<ColumnBinding> asked;
		if (predicting) {
			auto bindings = setop.children[i]->GetColumnBindings();
			for (auto column : plan.columns) {
				asked.push_back(bindings[column]);
			}
		}
		if (local_distinct) {
			LocalDistinct(setop, i, build);
		}
		const auto index = PlaceInput(root, setop, i, std::move(below), build, asked);
		stage.inputs.push_back(index);
		if (predicting && plan.kept[i]) {
			NoteElidable(build, index, SetOpName(setop));
		}
	}
	build.shuffles.push_back(std::move(note));
	return Partitioning();
}

void Cutter::PlaceUnionAll(unique_ptr<LogicalOperator> &root, unique_ptr<LogicalOperator> &slot,
                           const vector<idx_t> &keys, PlanStage &stage, StageBuild &build,
                           const vector<ColumnBinding> &required, bool distinct_consumer) {
	auto &setop = *slot;
	D_ASSERT(setop.type == LogicalOperatorType::LOGICAL_UNION && setop.Cast<LogicalSetOperation>().setop_all);
	D_ASSERT(!keys.empty());
	// (REPORT: what ON would keep of the inputs of this UNION ALL, not of those of one below it)
	const bool predicting = exchange_elimination != ExchangeElimination::OFF;
	SetOpPlan plan;
	vector<ColumnBinding> asked = required;
	if (predicting) {
		if (asked.empty()) {
			auto own = setop.GetColumnBindings();
			for (auto key : keys) {
				asked.push_back(own[key]);
			}
		}
		plan = PlanSetOp(setop, asked);
	}
	vector<string> names;
	for (auto key : keys) {
		names.push_back(ColumnName(*setop.children[0], key));
	}
	CutNote note {"setop-shuffle", "UNION ALL: " + StringUtil::Join(names, ", ")};
	std::function<void(LogicalOperator &, const vector<idx_t> &, bool)> place_inputs =
	    [&](LogicalOperator &union_all, const vector<idx_t> &columns, bool top) {
		    for (idx_t i = 0; i < union_all.children.size(); i++) {
			    auto &child = union_all.children[i];
			    // An input that is a UNION ALL itself sends the rows of its own inputs here too
			    child->ResolveOperatorTypes();
			    const auto bindings = child->GetColumnBindings();
			    vector<ColumnBinding> child_columns;
			    for (auto column : columns) {
				    child_columns.push_back(bindings[column]);
			    }
			    vector<idx_t> nested_keys;
			    auto nested = FindUnionAll(child, child_columns, nested_keys);
			    if (nested) {
				    place_inputs(**nested, nested_keys, false);
				    continue;
			    }
			    HashKeys below;
			    for (auto column : columns) {
				    below.columns.push_back(column);
				    below.names.push_back(ColumnName(*child, column));
			    }
			    vector<ColumnBinding> child_asked;
			    if (predicting && top) {
				    for (auto column : plan.columns) {
					    child_asked.push_back(bindings[column]);
				    }
			    }
			    if (distinct_consumer && setop_local_distinct) {
				    LocalDistinct(union_all, i, build);
			    }
			    const auto index = PlaceInput(root, union_all, i, std::move(below), build, child_asked);
			    stage.inputs.push_back(index);
			    if (predicting && top && plan.kept[i]) {
				    NoteElidable(build, index, "UNION ALL");
			    }
		    }
	    };
	place_inputs(setop, keys, true);
	build.shuffles.push_back(std::move(note));
}

void Cutter::LocalDistinct(LogicalOperator &parent, idx_t child_index, StageBuild &build) {
	D_ASSERT(IsSetOperation(parent) && child_index < parent.children.size());
	auto &child = parent.children[child_index];
	child->ResolveOperatorTypes();
	const auto bindings = child->GetColumnBindings();
	D_ASSERT(bindings.size() == child->types.size());
	vector<unique_ptr<Expression>> targets;
	vector<string> names;
	for (idx_t i = 0; i < bindings.size(); i++) {
		targets.push_back(make_uniq<BoundColumnRefExpression>(child->types[i], bindings[i]));
		names.push_back(ColumnName(*child, i));
	}
	auto distinct = make_uniq<LogicalDistinct>(std::move(targets), DistinctType::DISTINCT);
	// (the estimate of what is exchanged stays that of the input: the gate decides as without it)
	if (child->has_estimated_cardinality) {
		distinct->SetEstimatedCardinality(child->estimated_cardinality);
	}
	distinct->children.push_back(std::move(child));
	distinct->ResolveOperatorTypes();
	const auto local = distinct.get();
	local_distincts.insert(local);
	parent.children[child_index] = std::move(distinct);
	auto parent_ptr = &parent;
	build.undo.push_back([this, parent_ptr, child_index, local]() {
		local_distincts.erase(local);
		auto &slot = parent_ptr->children[child_index];
		D_ASSERT(slot.get() == local);
		auto placed = std::move(slot);
		slot = std::move(placed->children[0]);
	});
	build.shuffles.push_back(
	    {"setop-local-distinct", StringUtil::Format("%s: its input %llu: %s", SetOpName(parent), child_index + 1,
	                                                StringUtil::Join(names, ", "))});
}

optional_ptr<unique_ptr<LogicalOperator>>
Cutter::FindUnionAll(unique_ptr<LogicalOperator> &op, const vector<ColumnBinding> &columns, vector<idx_t> &keys) {
	if (!stage_graph) {
		return nullptr;
	}
	auto bottom = TraceColumns(op, columns, keys);
	if (!bottom || keys.empty() || bottom->get()->type != LogicalOperatorType::LOGICAL_UNION ||
	    !bottom->get()->Cast<LogicalSetOperation>().setop_all) {
		return nullptr;
	}
	return bottom;
}

bool Cutter::CanStageDistinct(LogicalOperator &op, string &why) {
	if (!stage_graph) {
		why = "skein_stage_graph is off";
		return false;
	}
	if (op.type != LogicalOperatorType::LOGICAL_DISTINCT || op.children.size() != 1) {
		why = "not a DISTINCT";
		return false;
	}
	auto &distinct = op.Cast<LogicalDistinct>();
	if (distinct.distinct_type != DistinctType::DISTINCT) {
		why = "DISTINCT ON";
		return false;
	}
	vector<ColumnBinding> targets;
	if (!TargetColumns(distinct, targets)) {
		why = "DISTINCT of a computed value";
		return false;
	}
	reference<LogicalOperator> bottom = *distinct.children[0];
	while (IsChainLink(bottom.get())) {
		bottom = *bottom.get().children[0];
	}
	if (!IsSetOperation(bottom.get())) {
		why = "DISTINCT of no set operation";
		return false;
	}
	string reason;
	if (!CanStageSetOp(bottom.get(), reason)) {
		why = "DISTINCT of " + reason;
		return false;
	}
	vector<idx_t> keys;
	if (!CoversSetOp(distinct.children[0], targets, keys)) {
		why = "DISTINCT of a set operation: not each of its targets is a column of it";
		return false;
	}
	if (!WorkersCanEvaluate(distinct, false, reason) ||
	    !WorkersCanEvaluateTree(*distinct.children[0], false, true, reason)) {
		why = "DISTINCT: " + reason;
		return false;
	}
	return true;
}

Partitioning Cutter::PlaceDistinct(unique_ptr<LogicalOperator> &root, unique_ptr<LogicalOperator> &slot,
                                   PlanStage &stage, StageBuild &build, const vector<ColumnBinding> &required) {
	auto &distinct = slot->Cast<LogicalDistinct>();
	vector<ColumnBinding> targets;
	vector<idx_t> keys;
	if (!TargetColumns(distinct, targets) || !CoversSetOp(distinct.children[0], targets, keys)) {
		throw InternalException("the workers cannot run this DISTINCT in a stage");
	}
	auto union_all = FindUnionAll(distinct.children[0], targets, keys);
	const auto noted = build.shuffles.size();
	if (exchange_elimination == ExchangeElimination::ON) {
		// Equal rows have to be on one task: its input is spread by some of the targets
		auto spread =
		    PlaceStageReadByDistinct(*this, root, distinct.children[0], stage, build,
		                             DistinctRequired(distinct, required), union_all ? union_all->get() : nullptr);
		vector<ColumnBinding> now;
		TargetColumns(distinct, now);
		CheckElided(spread, now, "DISTINCT");
		if (union_all && build.shuffles.size() > noted) {
			// (a DISTINCT of a UNION ALL is how the binder writes UNION)
			for (idx_t i = noted; i < build.shuffles.size(); i++) {
				auto &detail = build.shuffles[i].detail;
				const auto &kind = build.shuffles[i].kind;
				if ((kind == "setop-shuffle" || kind == "setop-local-distinct") &&
				    StringUtil::StartsWith(detail, "UNION ALL")) {
					detail = "UNION" + detail.substr(string("UNION ALL").size());
				}
			}
		}
		return spread.Restrict(distinct.GetColumnBindings());
	}
	if (union_all) {
		vector<ColumnBinding> union_required;
		if (exchange_elimination != ExchangeElimination::OFF) {
			auto own = union_all->get()->GetColumnBindings();
			for (auto key : keys) {
				union_required.push_back(own[key]);
			}
		}
		PlaceUnionAll(root, *union_all, keys, stage, build, union_required, true);
		// (a DISTINCT of a UNION ALL is how the binder writes UNION)
		auto &detail = build.shuffles.back().detail;
		detail = "UNION" + detail.substr(string("UNION ALL").size());
		for (idx_t i = noted; i + 1 < build.shuffles.size(); i++) {
			auto &local = build.shuffles[i];
			if (local.kind == "setop-local-distinct" && StringUtil::StartsWith(local.detail, "UNION ALL")) {
				local.detail = "UNION" + local.detail.substr(string("UNION ALL").size());
			}
		}
		return Partitioning();
	}
	// The rows of any other set operation arrive by the hash of all its columns: equal rows are on one worker
	PlaceStage(root, distinct.children[0], stage, build);
	return Partitioning();
}

bool Cutter::TryCutSetOp(unique_ptr<LogicalOperator> &op) {
	if (!stage_graph || !IsSetOperation(*op) || !ReadsClusterScan(*op)) {
		return false;
	}
	// (each input of a UNION ALL nobody hashes is gathered on its own, unless one reads a CTE whose body is cut:
	// the stages of all its inputs then go with it)
	if (op->type == LogicalOperatorType::LOGICAL_UNION && op->Cast<LogicalSetOperation>().setop_all &&
	    !HasCteLeaf(*op)) {
		return false;
	}
	string why;
	if (!CanStageSetOp(*op, why)) {
		Note("no-stage-graph", "setop: " + why);
		return false;
	}
	if (!CutStages(op, "setop")) {
		return false;
	}
	// What is above the set operation may join its stage (ExtendShuffles)
	reference<LogicalOperator> gather = *op;
	while (gather.get().type == LogicalOperatorType::LOGICAL_PROJECTION) {
		gather = *gather.get().children[0];
	}
	auto scan = GatherScan(gather.get().Cast<LogicalGet>());
	if (scan) {
		extended_scans.erase(scan.get());
	}
	return true;
}

bool Cutter::TryCutOverSetOp(unique_ptr<LogicalOperator> &op) {
	if (!stage_graph || !ReadsClusterScan(*op) || op->children.size() != 1) {
		return false;
	}
	reference<LogicalOperator> bottom = *op->children[0];
	while (IsChainLink(bottom.get())) {
		bottom = *bottom.get().children[0];
	}
	if (!IsSetOperation(bottom.get())) {
		return false;
	}
	string why;
	const bool union_all =
	    bottom.get().type == LogicalOperatorType::LOGICAL_UNION && bottom.get().Cast<LogicalSetOperation>().setop_all;
	// (another set operation that the workers cannot run says so itself, when it is visited)
	if (!union_all && !CanStageSetOp(bottom.get(), why)) {
		return false;
	}
	if (op->type == LogicalOperatorType::LOGICAL_DISTINCT) {
		if (!CanStageDistinct(*op, why)) {
			Note("no-stage-graph", "setop: " + why);
			return false;
		}
	} else {
		auto &aggr = op->Cast<LogicalAggregate>();
		if (aggr.groups.empty() || !union_all) {
			return false;
		}
		if (!CanStageAggregate(aggr, why) || !WorkersCanEvaluate(aggr, true, why) ||
		    !WorkersCanEvaluateTree(*aggr.children[0], false, true, why)) {
			Note("no-stage-graph", "aggregate over UNION ALL: " + why);
			string kept_above;
			if (union_all_pushdown && AggregateUnion(aggr, kept_above)) {
				Note("no-union-all-pushdown", "aggregate: " + why);
			}
			return false;
		}
	}
	if (!CutStages(op, "setop")) {
		return false;
	}
	// What is above may join the last stage (ExtendShuffles)
	reference<LogicalOperator> gather = *op;
	while (gather.get().type == LogicalOperatorType::LOGICAL_PROJECTION) {
		gather = *gather.get().children[0];
	}
	auto scan = GatherScan(gather.get().Cast<LogicalGet>());
	if (scan) {
		extended_scans.erase(scan.get());
	}
	return true;
}

} // namespace skein
