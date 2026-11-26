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

bool IsChainLink(const LogicalOperator &op) {
	return (op.type == LogicalOperatorType::LOGICAL_FILTER || op.type == LogicalOperatorType::LOGICAL_PROJECTION) &&
	       op.children.size() == 1;
}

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

//! Strings with a collation are equal when their bytes are not, and would hash apart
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

void Cutter::PlaceSetOp(unique_ptr<LogicalOperator> &root, unique_ptr<LogicalOperator> &slot, PlanStage &stage,
                        StageBuild &build) {
	auto &setop = *slot;
	vector<idx_t> keys;
	for (idx_t i = 0; i < setop.Cast<LogicalSetOperation>().column_count; i++) {
		keys.push_back(i);
	}
	if (setop.type == LogicalOperatorType::LOGICAL_UNION && setop.Cast<LogicalSetOperation>().setop_all) {
		PlaceUnionAll(root, slot, keys, stage, build);
		return;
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
		auto union_all = FindUnionAll(setop.children[i], setop.children[i]->GetColumnBindings(), union_keys);
		if (union_all) {
			PlaceUnionAll(root, *union_all, union_keys, stage, build);
			continue;
		}
		PlanStage below;
		for (auto key : keys) {
			below.hash_keys.push_back(key);
			below.hash_key_names.push_back(ColumnName(*setop.children[i], key));
		}
		stage.inputs.push_back(PlaceInput(root, setop, i, std::move(below), build));
	}
	build.shuffles.push_back(std::move(note));
}

void Cutter::PlaceUnionAll(unique_ptr<LogicalOperator> &root, unique_ptr<LogicalOperator> &slot,
                           const vector<idx_t> &keys, PlanStage &stage, StageBuild &build) {
	auto &setop = *slot;
	D_ASSERT(setop.type == LogicalOperatorType::LOGICAL_UNION && setop.Cast<LogicalSetOperation>().setop_all);
	D_ASSERT(!keys.empty());
	vector<string> names;
	for (auto key : keys) {
		names.push_back(ColumnName(*setop.children[0], key));
	}
	CutNote note {"setop-shuffle", "UNION ALL: " + StringUtil::Join(names, ", ")};
	std::function<void(LogicalOperator &, const vector<idx_t> &)> place_inputs = [&](LogicalOperator &union_all,
	                                                                                 const vector<idx_t> &columns) {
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
				place_inputs(**nested, nested_keys);
				continue;
			}
			PlanStage below;
			for (auto column : columns) {
				below.hash_keys.push_back(column);
				below.hash_key_names.push_back(ColumnName(*child, column));
			}
			stage.inputs.push_back(PlaceInput(root, union_all, i, std::move(below), build));
		}
	};
	place_inputs(setop, keys);
	build.shuffles.push_back(std::move(note));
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

void Cutter::PlaceDistinct(unique_ptr<LogicalOperator> &root, unique_ptr<LogicalOperator> &slot, PlanStage &stage,
                           StageBuild &build) {
	auto &distinct = slot->Cast<LogicalDistinct>();
	vector<ColumnBinding> targets;
	vector<idx_t> keys;
	if (!TargetColumns(distinct, targets) || !CoversSetOp(distinct.children[0], targets, keys)) {
		throw InternalException("the workers cannot run this DISTINCT in a stage");
	}
	auto union_all = FindUnionAll(distinct.children[0], targets, keys);
	if (union_all) {
		PlaceUnionAll(root, *union_all, keys, stage, build);
		// (a DISTINCT of a UNION ALL is how the binder writes UNION)
		auto &detail = build.shuffles.back().detail;
		detail = "UNION" + detail.substr(string("UNION ALL").size());
		return;
	}
	// The rows of any other set operation arrive by the hash of all its columns: equal rows are on one worker
	PlaceStage(root, distinct.children[0], stage, build);
}

bool Cutter::TryCutSetOp(unique_ptr<LogicalOperator> &op) {
	if (!stage_graph || !IsSetOperation(*op) || !ReadsClusterScan(*op)) {
		return false;
	}
	// (each input of a UNION ALL nobody hashes is gathered on its own)
	if (op->type == LogicalOperatorType::LOGICAL_UNION && op->Cast<LogicalSetOperation>().setop_all) {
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
