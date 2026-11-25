#include "skein/planner/planner.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/optimizer/column_binding_replacer.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_distinct.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_top_n.hpp"

#include "skein/contracts/plan.hpp"
#include "skein/exec/coordinator.hpp"
#include "skein/planner/cutter.hpp"
#include "skein/planner/normalize.hpp"
#include "skein/exec/gather.hpp"
#include "skein/iceberg/iceberg_cluster.hpp"
#include "skein/planner/plan_codec.hpp"
#include "skein/planner/runtime_filter.hpp"
#include "skein/split/file_scan.hpp"
#include "skein/split/split_scan.hpp"
#include "skein/split/split_source.hpp"

#include <chrono>

namespace skein {

using namespace duckdb;

//===--------------------------------------------------------------------===//
// What may go below a cut
//===--------------------------------------------------------------------===//
bool IsClusterScan(const LogicalOperator &op) {
	if (op.type != LogicalOperatorType::LOGICAL_GET) {
		return false;
	}
	auto &get = op.Cast<LogicalGet>();
	return get.source_ordinality == OrdinalityType::WITHOUT_ORDINALITY &&
	       (IcebergClusterTableOf(get) != nullptr || IsMarkedFileScan(get));
}

namespace {

bool HasParameter(const Expression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_PARAMETER) {
		return true;
	}
	bool found = false;
	ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) { found = found || HasParameter(child); });
	return found;
}

//! A sub-plan with a prepared statement parameter cannot leave the process: the parameter's value lives in the
//! statement, not in the plan.
bool HasParameter(LogicalOperator &op) {
	bool found = false;
	LogicalOperatorVisitor::EnumerateExpressions(
	    op, [&](unique_ptr<Expression> *expr) { found = found || HasParameter(**expr); });
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto &filters = op.Cast<LogicalGet>().table_filters;
		for (auto &entry : filters) {
			found = found || HasParameter(*ExpressionFilter::GetExpressionFilter(entry.Filter(), "skein").expr);
		}
		for (auto &filter : filters.GetMultiColumnFilters()) {
			found = found || HasParameter(*ExpressionFilter::GetExpressionFilter(*filter, "skein").expr);
		}
	}
	for (auto &child : op.children) {
		found = found || HasParameter(*child);
	}
	return found;
}

} // namespace

bool HasStatementParameter(LogicalOperator &op) {
	return HasParameter(op);
}

//===--------------------------------------------------------------------===//
// Runtime filters
//===--------------------------------------------------------------------===//
//! Filters the optimizer hangs on a scan that get their value while the query runs (join and top-n pushdown). They
//! refer to state of this process and never decide the result, so they stay out of the worker's plan.
bool IsRuntimeFilter(const Expression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
		auto &function = expr.Cast<BoundFunctionExpression>();
		auto name = function.Function().GetName().GetIdentifierName();
		if (name == TableFilterDynamicFun::Name || name == TableFilterBloomFilterFun::Name ||
		    name == TableFilterPrefixRangeFun::Name) {
			return true;
		}
		if (name == TableFilterOptionalFun::Name && function.BindInfo()) {
			auto &child = function.BindInfo()->Cast<OptionalFilterFunctionData>().child_filter_expr;
			return child && IsRuntimeFilter(*child);
		}
		if (name == TableFilterSelectivityOptionalFun::Name && function.BindInfo()) {
			auto &child = function.BindInfo()->Cast<SelectivityOptionalFilterFunctionData>().child_filter_expr;
			return child && IsRuntimeFilter(*child);
		}
	}
	bool found = false;
	ExpressionIterator::EnumerateChildren(expr,
	                                      [&](const Expression &child) { found = found || IsRuntimeFilter(child); });
	return found;
}

namespace {

//! The filter without its runtime parts, or nullptr when nothing is left
unique_ptr<Expression> StaticPart(const Expression &expr) {
	if (expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
		vector<unique_ptr<Expression>> kept;
		for (auto &child : expr.Cast<BoundConjunctionExpression>().GetChildren()) {
			auto part = StaticPart(*child);
			if (part) {
				kept.push_back(std::move(part));
			}
		}
		if (kept.empty()) {
			return nullptr;
		}
		if (kept.size() == 1) {
			return std::move(kept[0]);
		}
		return BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_AND, std::move(kept));
	}
	return IsRuntimeFilter(expr) ? nullptr : expr.Copy();
}

TableFilterSet StaticFilters(const TableFilterSet &filters) {
	TableFilterSet result;
	for (auto &entry : filters) {
		auto part = StaticPart(*ExpressionFilter::GetExpressionFilter(entry.Filter(), "skein").expr);
		if (part) {
			result.PushFilter(entry.GetIndex(), make_uniq<ExpressionFilter>(std::move(part)));
		}
	}
	for (auto &filter : filters.GetMultiColumnFilters()) {
		auto part = StaticPart(*ExpressionFilter::GetExpressionFilter(*filter, "skein").expr);
		if (part) {
			result.PushMultiColumnFilter(make_uniq<ExpressionFilter>(std::move(part)));
		}
	}
	return result;
}

//===--------------------------------------------------------------------===//
// Cutter
//===--------------------------------------------------------------------===//
} // namespace

bool IsScanChain(const LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET:
		return IsClusterScan(op);
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_PROJECTION:
		return op.children.size() == 1 && IsScanChain(*op.children[0]);
	default:
		return false;
	}
}

Cutter::Cutter(OptimizerExtensionInput &input_p) : input(input_p), context(input_p.context) {
	Value value;
	allow_approx = context.TryGetCurrentSetting("skein_allow_approx", value) && !value.IsNull() &&
	               BooleanValue::Get(value.DefaultCastAs(LogicalType::BOOLEAN));
	broadcast_max_bytes = 512ULL * 1024 * 1024;
	if (context.TryGetCurrentSetting("skein_broadcast_max_bytes", value) && !value.IsNull()) {
		broadcast_max_bytes = UBigIntValue::Get(value.DefaultCastAs(LogicalType::UBIGINT));
	}
	// (the setting keeps the value as it was typed)
	shuffle_aggregate = context.TryGetCurrentSetting("skein_shuffle_aggregate", value) && !value.IsNull() &&
	                    StringUtil::Lower(value.ToString()) == "on";
	shuffle_join = context.TryGetCurrentSetting("skein_shuffle_join", value) && !value.IsNull() &&
	               BooleanValue::Get(value.DefaultCastAs(LogicalType::BOOLEAN));
}

//===--------------------------------------------------------------------===//
// Broadcast joins
//===--------------------------------------------------------------------===//
void SummarizePlan(const LogicalOperator &op, idx_t depth, vector<std::pair<string, string>> &result) {
	string detail;
	for (auto &entry : op.ParamsToString()) {
		if (entry.second.empty() || StringUtil::StartsWith(entry.first, "__") || entry.first == "Function") {
			continue;
		}
		detail += (detail.empty() ? "" : "\n") + entry.second;
	}
	string name = op.GetName();
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		name = StringUtil::Upper(op.Cast<LogicalGet>().function.GetName().GetIdentifierName());
	}
	// (an entry without text is not shown)
	result.emplace_back(string(depth, ' ') + "\u21b3 " + name, detail.empty() ? "-" : detail);
	for (auto &child : op.children) {
		SummarizePlan(*child, depth + 1, result);
	}
}

static void CollectScans(unique_ptr<LogicalOperator> &op, vector<reference<unique_ptr<LogicalOperator>>> &scans) {
	if (op->type == LogicalOperatorType::LOGICAL_GET) {
		scans.push_back(op);
		return;
	}
	for (auto &child : op->children) {
		CollectScans(child, scans);
	}
}

bool Cutter::CanBroadcast(LogicalOperator &op) {
	if (broadcast_max_bytes == 0) {
		return false;
	}
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET:
		return IsClusterScan(op) && CanBroadcastScan(op.Cast<LogicalGet>());
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_PROJECTION:
		return op.children.size() == 1 && CanBroadcast(*op.children[0]);
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
		// Each worker sees both sides in full, so any join gives what it gives on one node.
		return CanBroadcast(*op.children[0]) && CanBroadcast(*op.children[1]);
	default:
		return false;
	}
}

bool Cutter::CanBroadcastScan(LogicalGet &get) {
	auto known = broadcastable.find(get.table_index.index);
	if (known != broadcastable.end()) {
		return known->second;
	}
	bool fits = false;
	try {
		auto table = IcebergClusterTableOf(get);
		if (!table) {
			// files: what listing them told about their sizes
			auto bytes = MakeFileScanSource(get)->KnownBytes();
			fits = bytes.IsValid() && bytes.GetIndex() <= broadcast_max_bytes;
			broadcastable[get.table_index.index] = fits;
			return fits;
		}
		bool counted = !table->HasSnapshot();
		fits = counted;
		if (!counted) {
			// The snapshot's summary costs nothing to read. It is the whole table: a table that is larger may
			// still fit once its files are pruned.
			auto total = table->SnapshotMetric(IcebergSnapshotMetric::TOTAL_FILES_SIZE);
			if (total && *total >= 0) {
				fits = NumericCast<idx_t>(*total) <= broadcast_max_bytes;
				counted = fits || !get.table_filters.HasFilters();
			}
		}
		if (!counted) {
			auto filters = StaticFilters(get.table_filters);
			auto iterator = MakeIcebergSplitIterator(context, table, string(), table->CreateBinding().task_type,
			                                         get.GetColumnIds(), &filters);
			idx_t bytes = 0;
			SplitDesc split;
			while (bytes <= broadcast_max_bytes && iterator->Next(split)) {
				bytes += split.weight;
			}
			fits = bytes <= broadcast_max_bytes;
		}
	} catch (std::exception &) {
		fits = false;
	}
	broadcastable[get.table_index.index] = fits;
	return fits;
}

//! The sides of a join of this type whose scan the workers may share. A worker sees a part of the rows of the
//! shared scan and all rows of the other side: the join is right when every row it returns comes from a row of the
//! shared side, then each is returned by exactly one worker. False when that holds for neither side.
static bool SharedSides(JoinType type, bool allowed[2]) {
	allowed[0] = allowed[1] = false;
	switch (type) {
	case JoinType::INNER:
		allowed[0] = allowed[1] = true;
		return true;
	case JoinType::LEFT:
	case JoinType::SEMI:
	case JoinType::ANTI:
	case JoinType::MARK:
	case JoinType::SINGLE:
		allowed[0] = true;
		return true;
	case JoinType::RIGHT:
	case JoinType::RIGHT_SEMI:
	case JoinType::RIGHT_ANTI:
		allowed[1] = true;
		return true;
	default:
		return false;
	}
}

static bool HasSharedScan(const LogicalOperator &op) {
	if (IsClusterScan(op)) {
		return true;
	}
	for (auto &child : op.children) {
		if (HasSharedScan(*child)) {
			return true;
		}
	}
	return false;
}

string Cutter::JoinObstacle(LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_PROJECTION:
		return op.children.size() == 1 ? JoinObstacle(*op.children[0]) : string();
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
		break;
	default:
		return string();
	}
	if (!HasSharedScan(op)) {
		return string();
	}
	auto name = EnumUtil::ToString(op.Cast<LogicalComparisonJoin>().join_type) + " join";
	bool allowed[2];
	if (!SharedSides(op.Cast<LogicalComparisonJoin>().join_type, allowed)) {
		return name + ": it returns rows of both sides by themselves, so the workers cannot share the scan of either";
	}
	static const char *const SIDE[2] = {"left", "right"};
	string reasons;
	for (idx_t side = 0; side < 2; side++) {
		if (!allowed[side]) {
			continue;
		}
		string reason;
		if (!ShardScan(*op.children[side])) {
			// (a join below that the workers cannot run says why itself)
			reason = JoinObstacle(*op.children[side]);
			if (reason.empty()) {
				reason = StringUtil::Format("its %s side is not a scan the workers can share", SIDE[side]);
			}
		} else if (!CanBroadcast(*op.children[1 - side])) {
			reason = StringUtil::Format("its %s side is not a scan every worker can read in full: larger than "
			                            "skein_broadcast_max_bytes (%llu), or more than scans, filters and joins",
			                            SIDE[1 - side], broadcast_max_bytes);
		}
		if (!reason.empty() && reasons.find(reason) == string::npos) {
			reasons += (reasons.empty() ? "" : "; ") + reason;
		}
	}
	return reasons.empty() ? string() : name + ": " + reasons;
}

optional_idx Cutter::ShardSide(LogicalOperator &op) {
	if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return optional_idx();
	}
	bool allowed[2];
	if (!SharedSides(op.Cast<LogicalComparisonJoin>().join_type, allowed)) {
		return optional_idx();
	}
	// When either side could be the shared one, it is the one with more rows.
	idx_t first = 0;
	if (allowed[0] && allowed[1] && op.children[1]->has_estimated_cardinality &&
	    op.children[0]->has_estimated_cardinality &&
	    op.children[1]->estimated_cardinality > op.children[0]->estimated_cardinality) {
		first = 1;
	}
	bool shard[2] = {allowed[0] && ShardScan(*op.children[0]), allowed[1] && ShardScan(*op.children[1])};
	for (idx_t side : {first, 1 - first}) {
		if (shard[side] && CanBroadcast(*op.children[1 - side])) {
			return side;
		}
	}
	return optional_idx();
}

optional_ptr<LogicalGet> Cutter::ShardScan(LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET:
		return IsClusterScan(op) ? &op.Cast<LogicalGet>() : nullptr;
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_PROJECTION:
		return op.children.size() == 1 ? ShardScan(*op.children[0]) : nullptr;
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
		auto side = ShardSide(op);
		return side.IsValid() ? ShardScan(*op.children[side.GetIndex()]) : nullptr;
	}
	default:
		return nullptr;
	}
}

optional_idx Cutter::StageSide(LogicalOperator &op) {
	auto side = ShardSide(op);
	if (side.IsValid() || !shuffle_join || op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return side;
	}
	bool allowed[2];
	if (!SharedSides(op.Cast<LogicalComparisonJoin>().join_type, allowed)) {
		return optional_idx();
	}
	for (idx_t candidate = 0; candidate < 2; candidate++) {
		if (allowed[candidate] && CanBroadcast(*op.children[1 - candidate]) && IsStageTree(*op.children[candidate])) {
			return candidate;
		}
	}
	return optional_idx();
}

bool Cutter::WorkersCanEvaluateTree(LogicalOperator &op, bool below_aggregate, bool shared, string &why) {
	// Every worker evaluates the other side of a join: what gives a new value per row would differ between them.
	if (!WorkersCanEvaluate(op, shared && below_aggregate, why)) {
		return false;
	}
	auto side = shared ? ShardSide(op) : optional_idx();
	for (idx_t i = 0; i < op.children.size(); i++) {
		const bool child_shared = shared && (op.children.size() == 1 || (side.IsValid() && side.GetIndex() == i));
		if (!WorkersCanEvaluateTree(*op.children[i], below_aggregate, child_shared, why)) {
			return false;
		}
	}
	return true;
}

void Cutter::Note(string kind, string detail) {
	CutNote note;
	note.kind = std::move(kind);
	note.detail = std::move(detail);
	notes.push_back(std::move(note));
}

//! The scan a worker runs in place of an iceberg_cluster scan: the same columns, projection and static filters,
//! reading splits it asks for instead of the table's files.
static unique_ptr<LogicalGet> MakeSplitScan(LogicalGet &get, const ScanBinding &binding) {
	auto function = binding.format == ScanFormat::FILES ? GetFileScanFunction() : GetSplitScanFunction();
	auto result =
	    make_uniq<LogicalGet>(get.table_index, BoundTableFunction(std::move(function)), MakeSplitScanBindData(binding),
	                          get.returned_types, get.names, get.virtual_columns);
	auto column_ids = get.GetColumnIds();
	result->SetColumnIds(std::move(column_ids));
	result->projection_ids = get.projection_ids;
	result->table_filters = StaticFilters(get.table_filters);
	result->has_pushed_projection = get.has_pushed_projection;
	if (get.has_estimated_cardinality) {
		result->SetEstimatedCardinality(get.estimated_cardinality);
	}
	return result;
}

unique_ptr<LogicalGet> Cutter::MakeGather(shared_ptr<DistributedScan> scan, vector<LogicalType> types,
                                          TableIndex table_index) {
	vector<Identifier> names;
	for (idx_t i = 0; i < types.size(); i++) {
		names.emplace_back("c" + std::to_string(i));
	}
	auto column_count = types.size();
	auto get = make_uniq<LogicalGet>(table_index, BoundTableFunction(GetGatherFunction()),
	                                 MakeGatherBindData(context, std::move(scan)), std::move(types), std::move(names));
	for (idx_t i = 0; i < column_count; i++) {
		get->AddColumnId(i);
	}
	get->ResolveOperatorTypes();
	return get;
}

void RestoreScans(vector<SwappedScan> &swapped) {
	for (auto &scan : swapped) {
		scan.slot.get() = std::move(scan.original);
	}
	swapped.clear();
}

void Cutter::PlaceSplitScan(unique_ptr<LogicalOperator> &slot, PlanStage &stage, bool shared,
                            vector<SwappedScan> &swapped) {
	// File pruning on the initiator uses what a scan was given: its columns and its static filters.
	auto &get = slot->Cast<LogicalGet>();
	auto table = IcebergClusterTableOf(get);
	ScanBinding binding;
	string table_location;
	std::function<unique_ptr<SplitIterator>(const SplitIteratorInput &)> make_split_iterator;
	binding.scan_id = "scan-" + std::to_string(get.table_index.index);
	auto scan_id = binding.scan_id;
	if (!table) {
		// Files: those the scan is left with now are its splits. They are listed here, once, so that every
		// worker reads from the same set.
		binding.format = ScanFormat::FILES;
		binding.files = MakeFileScanBinding(get);
		auto source = MakeFileScanSource(get);
		table_location = source->files.empty() ? string() : source->files[0].path;
		make_split_iterator = [source, scan_id](const SplitIteratorInput &iterator_input) {
			return MakeFileSplitIterator(iterator_input.context, scan_id, source, iterator_input.filters);
		};
	} else {
		binding.iceberg = table->CreateBinding();
		table_location = table->table_location;
		auto column_ids = get.GetColumnIds();
		auto pruning_filters = make_shared_ptr<TableFilterSet>(StaticFilters(get.table_filters));
		auto task_type = binding.iceberg.task_type;
		make_split_iterator = [table, scan_id, task_type, column_ids,
		                       pruning_filters](const SplitIteratorInput &iterator_input) {
			if (!iterator_input.filters) {
				return MakeIcebergSplitIterator(iterator_input.context, table, scan_id, task_type, column_ids,
				                                pruning_filters.get());
			}
			// the filters of the plan and the runtime filters of this execution
			auto filters = CopyFilters(*pruning_filters);
			for (auto &entry : *iterator_input.filters) {
				filters->PushFilter(entry.GetIndex(),
				                    ExpressionFilter::GetExpressionFilter(entry.Filter(), "skein").Copy());
			}
			return MakeIcebergSplitIterator(iterator_input.context, table, scan_id, task_type, column_ids,
			                                filters.get());
		};
	}
	unique_ptr<LogicalOperator> split_scan = MakeSplitScan(get, binding);
	if (shared) {
		stage.scan = make_uniq<StageScan>();
		stage.scan->scan_id = scan_id;
		stage.scan->scan_table_index = get.table_index.index;
		stage.scan->binding = std::move(binding);
		stage.scan->table_location = std::move(table_location);
		stage.scan->make_split_iterator = std::move(make_split_iterator);
	} else {
		stage.broadcasts.push_back(
		    {scan_id, std::move(binding), std::move(table_location), std::move(make_split_iterator)});
	}
	SwappedScan entry {slot, std::move(slot)};
	swapped.push_back(std::move(entry));
	slot = std::move(split_scan);
}

void Cutter::PlaceStageScans(unique_ptr<LogicalOperator> &tree, PlanStage &stage, bool runtime_filters,
                             vector<SwappedScan> &swapped) {
	// The scan whose splits the workers share, and those of the joins on the way to it that each of them reads
	// in full
	vector<reference<unique_ptr<LogicalOperator>>> broadcast_slots;
	reference<unique_ptr<LogicalOperator>> scan_slot = tree;
	while (scan_slot.get()->type != LogicalOperatorType::LOGICAL_GET) {
		idx_t next = 0;
		if (scan_slot.get()->children.size() == 2) {
			next = ShardSide(*scan_slot.get()).GetIndex();
			CollectScans(scan_slot.get()->children[1 - next], broadcast_slots);
		}
		scan_slot = scan_slot.get()->children[next];
	}
	auto filters = scan_slot.get()->Cast<LogicalGet>().dynamic_filters;
	PlaceSplitScan(scan_slot.get(), stage, true, swapped);
	if (runtime_filters) {
		stage.scan->runtime_filters = std::move(filters);
	}
	for (auto &slot : broadcast_slots) {
		PlaceSplitScan(slot.get(), stage, false, swapped);
	}
}

void Cutter::SealStage(LogicalOperator &plan, PlanStage &stage) {
	plan.ResolveOperatorTypes();
	stage.output_types = plan.types;
	stage.serialized_plan = SerializePlan(plan);
	stage.plan_text = plan.ToString();
	stage.plan_summary.clear();
	SummarizePlan(plan, 0, stage.plan_summary);
	// What the worker will see: the plan has to survive the round trip with its types.
	auto copy = DeserializePlan(context, stage.serialized_plan);
	if (copy->types != stage.output_types) {
		throw InternalException("the sub-plan changes its types when serialized");
	}
}

shared_ptr<DistributedScan> Cutter::Ship(unique_ptr<LogicalOperator> &subtree, const string &kind) {
	StagePath path;
	if (shuffle_join && FindShuffleJoin(subtree, path)) {
		auto staged = ShipStages(subtree, kind);
		if (staged) {
			// Its last stage is a part of what the initiator finishes: nothing more is moved into it.
			extended_scans.insert(staged.get());
		}
		return staged;
	}
	if (HasParameter(*subtree)) {
		Note("no-cut", kind + ": the sub-plan refers to a prepared statement parameter");
		return nullptr;
	}
	auto scan = make_shared_ptr<DistributedScan>();
	scan->cut_kind = kind;
	scan->stages.emplace_back();
	auto &stage = scan->stages.back();
	vector<SwappedScan> swapped;
	PlaceStageScans(subtree, stage, true, swapped);
	scan->scan_id = stage.scan->scan_id;
	try {
		SealStage(*subtree, stage);
	} catch (std::exception &ex) {
		RestoreScans(swapped);
		subtree->ResolveOperatorTypes();
		Note("no-cut", kind + ": " + ErrorData(ex).RawMessage());
		return nullptr;
	}
	for (auto &broadcast : stage.broadcasts) {
		Note("broadcast", broadcast.table_location);
	}
	// (the workers have it as its bytes)
	subtree.reset();
	cuts++;
	return scan;
}

bool Cutter::CutWhole(unique_ptr<LogicalOperator> &op, const string &kind, const string &detail) {
	op->ResolveOperatorTypes();
	auto old_bindings = op->GetColumnBindings();
	auto types = op->types;
	auto has_cardinality = op->has_estimated_cardinality;
	auto cardinality = op->estimated_cardinality;
	auto scan = Ship(op, kind);
	if (!scan) {
		return false;
	}
	auto gather = MakeGather(std::move(scan), std::move(types), input.optimizer.binder.GenerateTableIndex());
	if (has_cardinality) {
		gather->SetEstimatedCardinality(cardinality);
	}
	replacer.AddReplacements(old_bindings, gather->GetColumnBindings());
	op = std::move(gather);
	Note(kind, detail);
	return true;
}

bool Cutter::CutBelow(unique_ptr<LogicalOperator> &op, unique_ptr<LogicalOperator> worker, const string &kind,
                      const string &detail) {
	worker->children.push_back(std::move(op->children[0]));
	if (!CutWhole(worker, kind, detail)) {
		op->children[0] = std::move(worker->children[0]);
		return false;
	}
	op->children[0] = std::move(worker);
	return true;
}

bool Cutter::WorkersCanEvaluate(LogicalOperator &op, bool below_aggregate, string &why) {
	string what;
	switch (NormalizeOperator(input.optimizer, op, what)) {
	case Reach::WORKER:
		return true;
	case Reach::WORKER_BELOW_AGGREGATE:
		if (below_aggregate) {
			return true;
		}
		why = what + " gives a new value per row; workers evaluate it only below an aggregate";
		return false;
	default:
		why = what + " is evaluated on the initiator";
		return false;
	}
}

bool Cutter::WorkersCanRun(LogicalOperator &op, bool below_aggregate, const string &note_kind,
                           const string &note_prefix) {
	if (!IsStageTree(*op.children[0])) {
		// A join the workers cannot run keeps what is above it here. That is no error and changes nothing else
		// (the scans below are still cut), but nothing else would say why the rows come here.
		auto obstacle = JoinObstacle(*op.children[0]);
		if (!obstacle.empty()) {
			Note("no-join", note_prefix + obstacle);
		}
		return false;
	}
	string why;
	if (!WorkersCanEvaluate(op, below_aggregate, why) ||
	    !WorkersCanEvaluateTree(*op.children[0], below_aggregate, true, why)) {
		Note(note_kind, note_prefix + why);
		return false;
	}
	return true;
}

void Cutter::CutChain(unique_ptr<LogicalOperator> &op) {
	// The part of the chain, counted from the scan, that workers may evaluate
	reference<unique_ptr<LogicalOperator>> top = op;
	string why;
	string kept_here;
	for (reference<unique_ptr<LogicalOperator>> current = op;; current = current.get()->children[0]) {
		const bool is_scan = current.get()->type == LogicalOperatorType::LOGICAL_GET;
		if (!WorkersCanEvaluate(*current.get(), false, why)) {
			if (is_scan) {
				// a filter inside the scan: nothing of it can leave
				Note("no-cut", "scan: " + why);
				return;
			}
			kept_here = why;
			top = current.get()->children[0];
		}
		if (is_scan) {
			break;
		}
	}
	if (!kept_here.empty()) {
		Note("no-cut", "scan: " + kept_here);
	}
	// A sub-plan that cannot be shipped is tried again without its top operator, down to the scan alone.
	for (reference<unique_ptr<LogicalOperator>> current = top;; current = current.get()->children[0]) {
		const bool is_scan = current.get()->type == LogicalOperatorType::LOGICAL_GET;
		if (CutWhole(current.get(), "scan", "") || is_scan) {
			return;
		}
	}
}

unique_ptr<LogicalOperator> Cutter::WorkerPart(LogicalOperator &op, string &detail) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_DISTINCT: {
		auto &distinct = op.Cast<LogicalDistinct>();
		if (distinct.distinct_type != DistinctType::DISTINCT) {
			return nullptr;
		}
		vector<unique_ptr<Expression>> targets;
		for (auto &target : distinct.distinct_targets) {
			targets.push_back(target->Copy());
		}
		detail = string();
		return make_uniq<LogicalDistinct>(std::move(targets), DistinctType::DISTINCT);
	}
	case LogicalOperatorType::LOGICAL_TOP_N: {
		auto &top_n = op.Cast<LogicalTopN>();
		vector<BoundOrderByNode> orders;
		for (auto &order : top_n.orders) {
			orders.push_back(order.Copy());
		}
		auto worker_limit = top_n.limit + top_n.offset;
		detail = "worker limit " + std::to_string(worker_limit);
		return make_uniq<LogicalTopN>(std::move(orders), worker_limit, 0);
	}
	case LogicalOperatorType::LOGICAL_LIMIT: {
		auto &limit = op.Cast<LogicalLimit>();
		if (limit.limit_val.Type() != LimitNodeType::CONSTANT_VALUE ||
		    (limit.offset_val.Type() != LimitNodeType::CONSTANT_VALUE &&
		     limit.offset_val.Type() != LimitNodeType::UNSET)) {
			return nullptr;
		}
		idx_t offset =
		    limit.offset_val.Type() == LimitNodeType::CONSTANT_VALUE ? limit.offset_val.GetConstantValue() : 0;
		auto worker_limit = limit.limit_val.GetConstantValue() + offset;
		detail = "worker limit " + std::to_string(worker_limit);
		return make_uniq<LogicalLimit>(BoundLimitNode::ConstantValue(NumericCast<int64_t>(worker_limit)),
		                               BoundLimitNode());
	}
	default:
		return nullptr;
	}
}

void Cutter::Visit(unique_ptr<LogicalOperator> &op) {
	switch (op->type) {
	case LogicalOperatorType::LOGICAL_COPY_TO_FILE:
		if (TryCutCopy(op)) {
			return;
		}
		break;
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
		if (TryCutAggregate(op)) {
			return;
		}
		break;
	case LogicalOperatorType::LOGICAL_DISTINCT:
	case LogicalOperatorType::LOGICAL_TOP_N:
	case LogicalOperatorType::LOGICAL_LIMIT: {
		// The workers run a part of the operator; the original stays above the gather and finishes what several
		// workers return.
		string kind = "limit";
		if (op->type == LogicalOperatorType::LOGICAL_DISTINCT) {
			kind = "distinct";
		} else if (op->type == LogicalOperatorType::LOGICAL_TOP_N) {
			kind = "topn";
		}
		string detail;
		if (WorkerPart(*op, detail) && WorkersCanRun(*op, false, "no-cut", kind + ": ")) {
			// (built again: WorkersCanRun has prepared the expressions of `op` for the workers)
			if (CutBelow(op, WorkerPart(*op, detail), kind, detail)) {
				return;
			}
		}
		break;
	}
	default:
		break;
	}
	if (IsScanChain(*op)) {
		CutChain(op);
		return;
	}
	if (shuffle_join && CutJoinTree(op)) {
		return;
	}
	for (auto &child : op->children) {
		Visit(child);
	}
}

namespace {

bool OrderDependentRunsLocally(ClientContext &context) {
	Value value;
	return context.TryGetCurrentSetting("skein_order_dependent", value) && !value.IsNull() &&
	       StringUtil::CIEquals(value.ToString(), "local");
}

bool FallbackRunsLocally(ClientContext &context) {
	Value value;
	return context.TryGetCurrentSetting("skein_fallback", value) && !value.IsNull() &&
	       StringUtil::CIEquals(value.ToString(), "local");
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

//! skein_fallback = local: whether a distributed scan below `op` would only get its rows from the workers, with
//! no aggregate, DISTINCT, top-n or LIMIT run there. The cutter changes the plan as it walks it and cannot take a
//! cut back, so the cuts are tried on copies of the sub-plans it would start at. The reasons go to `notes`.
bool OnlyScanPushdown(OptimizerExtensionInput &input, const LogicalOperator &op, vector<CutNote> &notes) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_COPY_TO_FILE:
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
	case LogicalOperatorType::LOGICAL_DISTINCT:
	case LogicalOperatorType::LOGICAL_TOP_N:
	case LogicalOperatorType::LOGICAL_LIMIT: {
		if (!HasClusterScan(op)) {
			return false;
		}
		unique_ptr<LogicalOperator> copy;
		try {
			copy = op.Copy(input.context);
		} catch (std::exception &ex) {
			CutNote note;
			note.kind = "no-cut";
			note.detail =
			    "skein_fallback = local: the cuts cannot be tried on a copy of the plan: " + ErrorData(ex).RawMessage();
			notes.push_back(std::move(note));
			return true;
		}
		// (a copy of a scan of files is bound again and has lost its mark)
		MarkFileScans(input.context, *copy, nullptr);
		Cutter trial(input);
		trial.Visit(copy);
		bool only_scan = trial.cuts == 0;
		for (auto &note : trial.notes) {
			if (note.kind == "scan" || note.kind == "join") {
				// (a join the workers run is none of the operators the setting asks for)
				only_scan = true;
			} else if (StringUtil::StartsWith(note.kind, "no-") && !IsSoftNote(note.kind)) {
				// (what kept the workers from running more; a soft note is not such a reason)
				notes.push_back(note);
			}
		}
		return only_scan;
	}
	default:
		break;
	}
	if (IsScanChain(op)) {
		return true;
	}
	for (auto &child : op.children) {
		if (OnlyScanPushdown(input, *child, notes)) {
			return true;
		}
	}
	return false;
}

//! What the pre-optimize pass found for the optimizer run that is still in progress, keyed by that optimizer
struct PreOptimizeState : public ClientContextState {
	static constexpr const char *KEY = "skein_pre_optimize";
	duckdb::unordered_map<uintptr_t, duckdb::set<idx_t>> guarded_firsts;
	//! What became of the scans of catalog tables (RewriteCatalogScans)
	duckdb::unordered_map<uintptr_t, vector<CutNote>> catalog_notes;
};

uintptr_t OptimizerKey(const Optimizer &optimizer) {
	return reinterpret_cast<uintptr_t>(&optimizer);
}

void SkeinPreOptimize(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
	auto &context = input.context;
	if (WorkerSessionState::Get(context) || !DistributionEnabled(context)) {
		return;
	}
	auto state = context.registered_state->GetOrCreate<PreOptimizeState>(PreOptimizeState::KEY);
	// first: what follows, and the optimizers after it, see the scans as the cutter will
	vector<CutNote> catalog_notes;
	RewriteCatalogScans(context, *plan, catalog_notes);
	PrepareFileScans(context, *plan);
	state->catalog_notes[OptimizerKey(input.optimizer)] = std::move(catalog_notes);
	state->guarded_firsts[OptimizerKey(input.optimizer)] = FindGuardedFirsts(*plan);
}

//! The notes the pre-optimize pass left for this optimizer run
vector<CutNote> TakeCatalogNotes(OptimizerExtensionInput &input) {
	vector<CutNote> notes;
	auto state = input.context.registered_state->Get<PreOptimizeState>(PreOptimizeState::KEY);
	if (state) {
		auto entry = state->catalog_notes.find(OptimizerKey(input.optimizer));
		if (entry != state->catalog_notes.end()) {
			notes = std::move(entry->second);
			state->catalog_notes.erase(entry);
		}
	}
	return notes;
}

//! The guarded firsts of `plan`, after the optimizer, and those the pre-optimize pass found for it
duckdb::set<idx_t> TakeGuardedFirsts(OptimizerExtensionInput &input, LogicalOperator &plan) {
	auto found = FindGuardedFirsts(plan);
	auto state = input.context.registered_state->Get<PreOptimizeState>(PreOptimizeState::KEY);
	if (state) {
		auto entry = state->guarded_firsts.find(OptimizerKey(input.optimizer));
		if (entry != state->guarded_firsts.end()) {
			found.insert(entry->second.begin(), entry->second.end());
			state->guarded_firsts.erase(entry);
		}
	}
	return found;
}

bool RequireDistributed(ClientContext &context) {
	Value value;
	return context.TryGetCurrentSetting("skein_require_distributed", value) && !value.IsNull() &&
	       BooleanValue::Get(value.DefaultCastAs(LogicalType::BOOLEAN));
}

//! skein_require_distributed: fails the statement when `plan`, as it will run, reads an Iceberg table on this node
void CheckRequireDistributed(ClientContext &context, LogicalOperator &plan, const string &why) {
	if (!RequireDistributed(context)) {
		return;
	}
	auto local = FindLocalLakeScans(plan, true);
	if (!local.empty()) {
		throw InvalidInputException("skein_require_distributed: %s would be read on this node: %s",
		                            StringUtil::Join(local, ", "), why);
	}
}

//! Why the planner left scans to this node, from its notes
string LocalReason(ClientContext &context, const vector<CutNote> &notes) {
	string why;
	for (auto &note : notes) {
		if (note.kind == "no-cut" || note.kind == "no-catalog-scan" || note.kind == "no-file-scan") {
			why += (why.empty() ? "" : "; ") + note.detail;
		}
	}
	if (!why.empty()) {
		return why;
	}
	return CatalogTablesEnabled(context) ? "the planner found nothing of the statement that workers can run"
	                                     : "skein_distribute_catalog_tables = false, or nothing of the statement "
	                                       "that workers can run";
}

void SkeinOptimize(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
	auto &context = input.context;
	// A worker executes the sub-plan it was given; it never distributes further.
	if (WorkerSessionState::Get(context)) {
		return;
	}
	if (!DistributionEnabled(context)) {
		CheckRequireDistributed(context, *plan,
		                        "the session has no workers (skein_cluster_nodes, skein_local_workers)");
		return;
	}
	const auto started = std::chrono::steady_clock::now();
	Cutter cutter(input);
	cutter.notes = TakeCatalogNotes(input);
	MarkFileScans(context, *plan, &cutter.notes);
	InlineSharedScans(input, plan, cutter.notes);
	// (the scans it copied)
	MarkFileScans(context, *plan, nullptr);
	// Distribution hands the rows to the plan in another order on every run. What depends on that order is
	// reported, and keeps the statement on this node when the session asks for it.
	auto order_dependent = FindOrderDependent(*plan, IsClusterScan, TakeGuardedFirsts(input, *plan));
	for (auto &construct : order_dependent) {
		cutter.Note("order-dependent", construct);
	}
	// Whether the session asked for what keeps the statement here
	bool asked_for = false;
	if (!order_dependent.empty() && OrderDependentRunsLocally(context)) {
		cutter.Note("no-cut", "skein_order_dependent = local: the statement runs on this node");
		asked_for = true;
	} else if (FallbackRunsLocally(context) && OnlyScanPushdown(input, *plan, cutter.notes)) {
		cutter.Note("no-cut", "skein_fallback = local: workers would only scan; the statement runs on this node");
		asked_for = true;
	} else {
		cutter.Visit(plan);
		if (cutter.cuts > 0) {
			cutter.replacer.VisitOperator(*plan);
			cutter.ExtendShuffles(plan);
		}
	}
	// What is still a scan of an Iceberg table runs here. The statement says so: by failing when the session
	// requires distribution, otherwise in the log and in skein_last_report().
	CheckRequireDistributed(context, *plan, LocalReason(context, cutter.notes));
	// (iceberg_scan('<location>') is one of them when the session has such scans distributed)
	auto local = StringUtil::Join(FindLocalLakeScans(*plan, FileScansEnabled(context)), ", ");
	// The log only has what the session did not ask for: a setting that keeps statements here is no news.
	bool noted = false;
	for (auto &note : cutter.notes) {
		noted = noted || note.kind == "no-cut" || note.kind == "no-catalog-scan" || note.kind == "no-file-scan";
	}
	if (!local.empty() && !asked_for && (noted || CatalogTablesEnabled(context))) {
		DUCKDB_LOG_WARNING(context, "skein: %s is read on this node%s: %s", local,
		                   cutter.cuts > 0 ? ", next to the distributed scans of the statement" : "",
		                   LocalReason(context, cutter.notes));
	}
	if (!cutter.notes.empty() || !local.empty()) {
		context.registered_state->GetOrCreate<InitiatorSessionState>(InitiatorSessionState::KEY)
		    ->SetCuts(std::move(cutter.notes),
		              std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - started)
		                  .count(),
		              std::move(local));
	}
}

} // namespace

OptimizerExtension GetPlannerExtension() {
	OptimizerExtension extension;
	extension.pre_optimize_function = SkeinPreOptimize;
	extension.optimize_function = SkeinOptimize;
	return extension;
}

} // namespace skein
