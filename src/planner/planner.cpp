// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/planner/planner.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/optimizer/column_binding_replacer.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_distinct.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_order.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_top_n.hpp"

#include "skein/errors.hpp"
#include "skein/contracts/plan.hpp"
#include "skein/exec/coordinator.hpp"
#include "skein/planner/planning.hpp"
#include "skein/planner/scans.hpp"
#include "skein/planner/stages.hpp"
#include "skein/planner/normalize.hpp"
#include "skein/planner/plan_helpers.hpp"
#include "skein/exec/gather.hpp"
#include "skein/iceberg/iceberg_cluster.hpp"
#include "skein/planner/cascades.hpp"
#include "skein/planner/plan_codec.hpp"
#include "skein/planner/runtime_filter.hpp"
#include "skein/settings.hpp"
#include "skein/split/file_scan.hpp"
#include "skein/split/split_scan.hpp"
#include "skein/split/split_source.hpp"

#include <algorithm>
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

namespace {

bool HasParameter(const Expression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_PARAMETER) {
		return true;
	}
	bool found = false;
	ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) { found = found || HasParameter(child); });
	return found;
}

} // namespace

// (a sub-plan with a prepared statement parameter cannot leave the process: the parameter's value lives in the
// statement, not in the plan)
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
// Planning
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

Planning::Planning(OptimizerExtensionInput &input_p) : input(input_p), context(input_p.context) {
	allow_approx = BoolSetting(context, "skein_allow_approx", DEFAULT_ALLOW_APPROX);
	runtime_filters = BoolSetting(context, "skein_runtime_filters", DEFAULT_RUNTIME_FILTERS);
	rank_prune = BoolSetting(context, "skein_rank_prune", DEFAULT_RANK_PRUNE);
	worker_count = MaxValue<idx_t>(ConfiguredWorkerCount(context), 1);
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

namespace {

//! Assumed for what a string or a list holds
constexpr idx_t ASSUMED_STRING_BYTES = 32;
constexpr idx_t ASSUMED_LIST_LENGTH = 4;

idx_t ValueWidth(const LogicalType &type) {
	switch (type.InternalType()) {
	case PhysicalType::VARCHAR:
		return sizeof(string_t) + ASSUMED_STRING_BYTES;
	case PhysicalType::LIST:
		return sizeof(list_entry_t) + ASSUMED_LIST_LENGTH * ValueWidth(ListType::GetChildType(type));
	case PhysicalType::ARRAY:
		return ArrayType::GetSize(type) * ValueWidth(ArrayType::GetChildType(type));
	case PhysicalType::STRUCT: {
		idx_t width = 0;
		for (auto &child : StructType::GetChildTypes(type)) {
			width += ValueWidth(child.second);
		}
		return width;
	}
	default:
		return TypeIsConstantSize(type.InternalType()) ? GetTypeIdSize(type.InternalType()) : sizeof(string_t);
	}
}

} // namespace

idx_t EstimateRowWidth(const vector<LogicalType> &types) {
	idx_t width = 0;
	for (auto &type : types) {
		width += ValueWidth(type);
	}
	return width;
}

namespace {} // namespace

//! Past how many bytes the files of a scan with filters are no longer counted: what it reads is large either way
static constexpr idx_t SCAN_BYTES_COUNTED = idx_t(512) * 1024 * 1024;

optional_idx ScanFileBytes(Planning &planning, LogicalGet &get) {
	auto known = planning.scan_file_bytes.find(get.table_index.index);
	if (known != planning.scan_file_bytes.end()) {
		return known->second;
	}
	const auto max_bytes = SCAN_BYTES_COUNTED;
	optional_idx result;
	try {
		auto table = IcebergClusterTableOf(get);
		if (!table) {
			// files: what listing them told about their sizes
			result = MakeFileScanSource(get)->KnownBytes();
		} else if (!table->HasSnapshot()) {
			result = 0;
		} else {
			// The snapshot's summary costs nothing to read. It is the whole table: a table that is larger may
			// still fit once its files are pruned.
			auto total = table->SnapshotMetric(IcebergSnapshotMetric::TOTAL_FILES_SIZE);
			if (total && *total >= 0 && (NumericCast<idx_t>(*total) <= max_bytes || !get.table_filters.HasFilters())) {
				result = NumericCast<idx_t>(*total);
			} else {
				auto filters = StaticFilters(get.table_filters);
				auto iterator = MakeIcebergSplitIterator(
				    planning.context, table, string(), table->CreateBinding().task_type, get.GetColumnIds(), &filters);
				idx_t bytes = 0;
				SplitDesc split;
				while (bytes <= max_bytes && iterator->Next(split)) {
					bytes = SaturatingAdd(bytes, split.weight);
				}
				result = bytes;
			}
		}
	} catch (std::exception &ex) {
		RethrowIfFatal(ex);
		LogSwallowed(planning.context, "estimating the bytes a scan reads", ex);
		result = optional_idx();
	}
	planning.scan_file_bytes[get.table_index.index] = result;
	return result;
}

namespace {} // namespace

void Planning::Note(string kind, string detail) {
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

unique_ptr<LogicalGet> MakeGather(Planning &planning, shared_ptr<DistributedScan> scan, vector<LogicalType> types,
                                  TableIndex table_index) {
	vector<Identifier> names;
	for (idx_t i = 0; i < types.size(); i++) {
		names.emplace_back("c" + std::to_string(i));
	}
	auto column_count = types.size();
	auto get = make_uniq<LogicalGet>(table_index, BoundTableFunction(GetGatherFunction()),
	                                 MakeGatherBindData(planning.context, std::move(scan)), std::move(types),
	                                 std::move(names));
	for (idx_t i = 0; i < column_count; i++) {
		get->AddColumnId(i);
	}
	get->ResolveOperatorTypes();
	return get;
}

void PlaceSplitScan(unique_ptr<LogicalOperator> &slot, PlanStage &stage, bool shared, vector<SwappedScan> &swapped,
                    optional<IcebergBucketColumn> bucket_column) {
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
		make_split_iterator = [table, scan_id, task_type, column_ids, pruning_filters,
		                       bucket_column](const SplitIteratorInput &iterator_input) {
			if (!iterator_input.filters) {
				return MakeIcebergSplitIterator(iterator_input.context, table, scan_id, task_type, column_ids,
				                                pruning_filters.get(), bucket_column);
			}
			// the filters of the plan and the runtime filters of this execution
			auto filters = CopyFilters(*pruning_filters);
			for (auto &entry : *iterator_input.filters) {
				filters->PushFilter(entry.GetIndex(),
				                    ExpressionFilter::GetExpressionFilter(entry.Filter(), "skein").Copy());
			}
			return MakeIcebergSplitIterator(iterator_input.context, table, scan_id, task_type, column_ids,
			                                filters.get(), bucket_column);
		};
	}
	unique_ptr<LogicalOperator> split_scan = MakeSplitScan(get, binding);
	if (shared) {
		stage.scan = make_uniq<StageScan>();
		stage.scan->by_bucket = table && bucket_column;
		stage.scan->scan_id = scan_id;
		stage.scan->scan_table_index = get.table_index.index;
		stage.scan->column_ids = get.GetColumnIds();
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

void NoteBroadcasts(Planning &planning, const DistributedScan &scan) {
	// (a side with an aggregate is finished in a stage without a scan: the table is that of a stage it reads)
	std::function<string(idx_t)> table_of = [&](idx_t index) {
		auto &stage = scan.stages[index];
		if (stage.scan) {
			return stage.scan->table_location;
		}
		for (auto input : stage.inputs) {
			auto location = table_of(scan.exchanges[input].producer);
			if (!location.empty()) {
				return location;
			}
		}
		return string();
	};
	for (idx_t s = 0; s < scan.stages.size(); s++) {
		auto &stage = scan.stages[s];
		for (auto &broadcast : stage.broadcasts) {
			planning.Note("broadcast", broadcast.table_location);
		}
		for (auto output : stage.outputs) {
			if (scan.exchanges[output].kind == ExchangeKind::BROADCAST) {
				planning.Note("broadcast-exchange", table_of(s));
			}
		}
	}
}

optional_idx EstimatedRows(LogicalOperator &op) {
	if (op.has_estimated_cardinality) {
		return op.estimated_cardinality;
	}
	if (op.children.empty()) {
		return optional_idx();
	}
	// (an operator the planner put in has no estimate: the largest of what it reads)
	idx_t most = 0;
	for (auto &child : op.children) {
		auto rows = EstimatedRows(*child);
		if (!rows.IsValid()) {
			return optional_idx();
		}
		most = MaxValue(most, rows.GetIndex());
	}
	return most;
}

void SealStage(Planning &planning, LogicalOperator &plan, PlanStage &stage) {
	// (a stage that scans runs on every worker: each reads its share of the splits)
	if (stage.single && stage.scan) {
		throw CutRefusedException("a stage that runs on one worker would scan a table the workers share");
	}
	plan.ResolveOperatorTypes();
	auto serialized = SerializePlan(plan);
	// What the worker will see: the plan has to survive the round trip with its types.
	auto copy = DeserializePlan(planning.context, serialized);
	if (copy->types != plan.types) {
		throw InternalException("the sub-plan changes its types when serialized");
	}
	// (only now: a stage that is extended stays as it was when its new plan cannot be shipped, ExtendStage)
	vector<std::pair<string, string>> summary;
	SummarizePlan(plan, 0, summary);
	stage.output_types = plan.types;
	stage.estimated_rows = EstimatedRows(plan);
	stage.topn = TopNFilterOf(plan);
	stage.serialized_plan = std::move(serialized);
	stage.plan_text = plan.ToString();
	stage.plan_summary = std::move(summary);
}

bool WorkersCanEvaluate(Planning &planning, LogicalOperator &op, bool below_aggregate, string &why) {
	string what;
	switch (NormalizeOperator(planning.input.optimizer, op, what)) {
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

namespace {} // namespace

unique_ptr<LogicalOperator> WorkerPart(LogicalOperator &op, string &detail) {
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

unique_ptr<Expression> MakeSortKey(ClientContext &context, const vector<BoundOrderByNode> &orders) {
	vector<unique_ptr<Expression>> children;
	for (auto &order : orders) {
		if ((order.type != OrderType::ASCENDING && order.type != OrderType::DESCENDING) ||
		    (order.null_order != OrderByNullType::NULLS_FIRST && order.null_order != OrderByNullType::NULLS_LAST)) {
			return nullptr;
		}
		// (the expression as bound: with the collation of the column it sorts, as the sort itself has it)
		children.push_back(order.expression->Copy());
		children.push_back(make_uniq<BoundConstantExpression>(Value(order.GetOrderModifier())));
	}
	if (children.empty()) {
		return nullptr;
	}
	FunctionBinder binder(context);
	ErrorData error;
	auto key = binder.BindScalarFunction(Identifier::DefaultSchema(), "create_sort_key", std::move(children), error);
	if (!key) {
		error.Throw();
	}
	return key;
}

unique_ptr<Expression> TryMakeSortKey(ClientContext &context, const vector<BoundOrderByNode> &orders) {
	try {
		return MakeSortKey(context, orders);
	} catch (std::exception &ex) {
		RethrowIfFatal(ex);
		// (what has no key is sorted here as before)
		return nullptr;
	}
}

namespace {} // namespace

namespace {

bool OrderDependentRunsLocally(ClientContext &context) {
	return StringUtil::CIEquals(StringSetting(context, "skein_order_dependent", DEFAULT_ORDER_DEPENDENT), "local");
}

//! What the pre-optimize pass found for the optimizer run that is still in progress, keyed by that optimizer. The
//! optimize pass of the same run takes it; what a run that failed in between left goes when its query ends.
struct PreOptimizeState : public ClientContextState {
	static constexpr const char *KEY = "skein_pre_optimize";
	duckdb::unordered_map<const Optimizer *, duckdb::set<idx_t>> guarded_firsts;
	//! What became of the scans of catalog tables (RewriteCatalogScans)
	duckdb::unordered_map<const Optimizer *, vector<CutNote>> catalog_notes;

	using ClientContextState::QueryEnd;
	void QueryEnd(ClientContext &context, optional_ptr<ErrorData> error) override {
		// (an optimizer lives within its query: no later run may find what this one left under its address)
		guarded_firsts.clear();
		catalog_notes.clear();
	}
};

const Optimizer *OptimizerKey(const Optimizer &optimizer) {
	return &optimizer;
}

void SkeinPreOptimize(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
	auto &context = input.context;
	if (WorkerSessionState::Get(context) || !DistributionEnabled(context)) {
		return;
	}
	auto state = context.registered_state->GetOrCreate<PreOptimizeState>(PreOptimizeState::KEY);
	// first: what follows, and the optimizers after it, see the scans as the planning will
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
	return BoolSetting(context, "skein_require_distributed", DEFAULT_REQUIRE_DISTRIBUTED);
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

//! A note that says why a scan stays on this node
bool IsLocalNote(const CutNote &note) {
	return note.kind == "no-cut" || note.kind == "no-catalog-scan" || note.kind == "no-file-scan";
}

//! Why the planner left scans to this node, from its notes
string LocalReason(ClientContext &context, const vector<CutNote> &notes) {
	string why;
	for (auto &note : notes) {
		if (IsLocalNote(note)) {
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
	Planning planning(input);
	planning.notes = TakeCatalogNotes(input);
	MarkFileScans(context, *plan, &planning.notes);
	InlineSharedScans(input, plan, planning.notes);
	// (the scans it copied)
	MarkFileScans(context, *plan, nullptr);
	// Distribution hands the rows to the plan in another order on every run. What depends on that order is
	// reported, and keeps the statement on this node when the session asks for it.
	auto order_dependent = FindOrderDependent(*plan, IsClusterScan, TakeGuardedFirsts(input, *plan));
	for (auto &construct : order_dependent) {
		planning.Note("order-dependent", construct);
	}
	// Whether the session asked for what keeps the statement here
	bool asked_for = false;
	auto cascades = CascadesOutcome::NOT_PLANNED;
	if (!order_dependent.empty() && OrderDependentRunsLocally(context)) {
		planning.Note("no-cut", "skein_order_dependent = local: the statement runs on this node");
		asked_for = true;
	} else {
		// The plan becomes the one the search chose, or the statement runs on this node
		cascades = PlanWithCascades(input, plan, planning);
		asked_for = cascades == CascadesOutcome::KEPT_LOCAL;
	}
	// What is still a scan of an Iceberg table runs here. The statement says so: by failing when the session
	// requires distribution, otherwise in the log and in skein_last_report().
	const auto reason = LocalReason(context, planning.notes);
	CheckRequireDistributed(context, *plan, reason);
	// (iceberg_scan('<location>') is one of them when the session has such scans distributed)
	auto local = StringUtil::Join(FindLocalLakeScans(*plan, FileScansEnabled(context)), ", ");
	// The log only has what the session did not ask for: a setting that keeps statements here is no news.
	const bool noted = std::any_of(planning.notes.begin(), planning.notes.end(), IsLocalNote);
	// (nor what the Cascades optimizer chose to read here; what it had no choice about, it has a note of)
	if (!local.empty() && !asked_for &&
	    (noted || (cascades != CascadesOutcome::LOWERED && CatalogTablesEnabled(context)))) {
		DUCKDB_LOG_WARNING(context, "skein: %s is read on this node%s: %s", local,
		                   planning.cuts > 0 ? ", next to the distributed scans of the statement" : "", reason);
	}
	if (!planning.notes.empty() || !local.empty()) {
		context.registered_state->GetOrCreate<InitiatorSessionState>(InitiatorSessionState::KEY)
		    ->SetCuts(std::move(planning.notes),
		              std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - started)
		                  .count(),
		              std::move(local));
	}
	if (cascades == CascadesOutcome::LOWERED || cascades == CascadesOutcome::FAILED ||
	    cascades == CascadesOutcome::KEPT_LOCAL) {
		AddCascadesExplain(input, plan);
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
