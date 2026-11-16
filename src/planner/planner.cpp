#include "skein/planner/planner.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/optimizer/column_binding_replacer.hpp"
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
#include "skein/exec/gather.hpp"
#include "skein/iceberg/iceberg_cluster.hpp"
#include "skein/planner/plan_codec.hpp"
#include "skein/split/split_scan.hpp"
#include "skein/split/split_source.hpp"

namespace skein {

using namespace duckdb;

namespace {

//===--------------------------------------------------------------------===//
// What may go below a cut
//===--------------------------------------------------------------------===//
bool IsClusterScan(const LogicalOperator &op) {
	if (op.type != LogicalOperatorType::LOGICAL_GET) {
		return false;
	}
	auto &get = op.Cast<LogicalGet>();
	return get.source_ordinality == OrdinalityType::WITHOUT_ORDINALITY && IcebergClusterTableOf(get) != nullptr;
}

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

bool IsPushableChain(const LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET:
		return IsClusterScan(op);
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_PROJECTION:
		return op.children.size() == 1 && IsPushableChain(*op.children[0]);
	default:
		return false;
	}
}

Cutter::Cutter(OptimizerExtensionInput &input_p) : input(input_p), context(input_p.context) {
	Value value;
	allow_approx = context.TryGetCurrentSetting("skein_allow_approx", value) && !value.IsNull() &&
	               BooleanValue::Get(value.DefaultCastAs(LogicalType::BOOLEAN));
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
	auto result = make_uniq<LogicalGet>(get.table_index, BoundTableFunction(GetSplitScanFunction()),
	                                    MakeSplitScanBindData(binding), get.returned_types, get.names,
	                                    get.virtual_columns);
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

shared_ptr<DistributedScan> Cutter::Ship(unique_ptr<LogicalOperator> &subtree, const string &kind) {
	if (HasParameter(*subtree)) {
		Note("no-cut", kind + ": the sub-plan refers to a prepared statement parameter");
		return nullptr;
	}
	reference<unique_ptr<LogicalOperator>> scan_slot = subtree;
	while (scan_slot.get()->type != LogicalOperatorType::LOGICAL_GET) {
		scan_slot = scan_slot.get()->children[0];
	}
	auto &get = scan_slot.get()->Cast<LogicalGet>();
	auto table = IcebergClusterTableOf(get);

	auto scan = make_shared_ptr<DistributedScan>();
	scan->scan_id = "scan-" + std::to_string(get.table_index.index);
	scan->cut_kind = kind;
	scan->binding.scan_id = scan->scan_id;
	scan->binding.iceberg = table->CreateBinding();
	scan->table_location = table->table_location;

	// File pruning on the initiator uses what the scan was given: its columns and its static filters.
	auto column_ids = get.GetColumnIds();
	auto split_scan = MakeSplitScan(get, scan->binding);
	auto pruning_filters = make_shared_ptr<TableFilterSet>(StaticFilters(get.table_filters));
	auto task_type = scan->binding.iceberg.task_type;
	auto scan_id = scan->scan_id;
	scan->make_split_iterator = [table, scan_id, task_type, column_ids,
	                             pruning_filters](const SplitIteratorInput &iterator_input) {
		return MakeIcebergSplitIterator(iterator_input.context, table, scan_id, task_type, column_ids,
		                                pruning_filters.get());
	};

	unique_ptr<LogicalOperator> original_get = std::move(scan_slot.get());
	scan_slot.get() = std::move(split_scan);
	try {
		subtree->ResolveOperatorTypes();
		scan->output_types = subtree->types;
		scan->serialized_plan = SerializePlan(*subtree);
		scan->plan_text = subtree->ToString();
		// What the worker will see: the plan has to survive the round trip with its types.
		auto copy = DeserializePlan(context, scan->serialized_plan);
		if (copy->types != scan->output_types) {
			throw InternalException("the sub-plan changes its types when serialized");
		}
	} catch (std::exception &ex) {
		scan_slot.get() = std::move(original_get);
		subtree->ResolveOperatorTypes();
		Note("no-cut", kind + ": " + ErrorData(ex).RawMessage());
		return nullptr;
	}
	scan->worker_plan = std::move(subtree);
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

void Cutter::Visit(unique_ptr<LogicalOperator> &op) {
	switch (op->type) {
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
		if (TryCutAggregate(op)) {
			return;
		}
		break;
	case LogicalOperatorType::LOGICAL_DISTINCT: {
		auto &distinct = op->Cast<LogicalDistinct>();
		if (distinct.distinct_type == DistinctType::DISTINCT && IsPushableChain(*op->children[0])) {
			// The workers run a copy of the DISTINCT; the original stays above the gather and removes what
			// several workers return.
			vector<unique_ptr<Expression>> targets;
			for (auto &target : distinct.distinct_targets) {
				targets.push_back(target->Copy());
			}
			if (CutBelow(op, make_uniq<LogicalDistinct>(std::move(targets), DistinctType::DISTINCT), "distinct",
			             "")) {
				return;
			}
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_TOP_N: {
		auto &top_n = op->Cast<LogicalTopN>();
		if (IsPushableChain(*op->children[0])) {
			vector<BoundOrderByNode> orders;
			for (auto &order : top_n.orders) {
				orders.push_back(order.Copy());
			}
			auto worker_limit = top_n.limit + top_n.offset;
			if (CutBelow(op, make_uniq<LogicalTopN>(std::move(orders), worker_limit, 0), "topn",
			             "worker limit " + std::to_string(worker_limit))) {
				return;
			}
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_LIMIT: {
		auto &limit = op->Cast<LogicalLimit>();
		if (IsPushableChain(*op->children[0]) && limit.limit_val.Type() == LimitNodeType::CONSTANT_VALUE &&
		    (limit.offset_val.Type() == LimitNodeType::CONSTANT_VALUE ||
		     limit.offset_val.Type() == LimitNodeType::UNSET)) {
			idx_t offset =
			    limit.offset_val.Type() == LimitNodeType::CONSTANT_VALUE ? limit.offset_val.GetConstantValue() : 0;
			auto worker_limit = limit.limit_val.GetConstantValue() + offset;
			auto worker = make_uniq<LogicalLimit>(BoundLimitNode::ConstantValue(NumericCast<int64_t>(worker_limit)),
			                                      BoundLimitNode());
			if (CutBelow(op, std::move(worker), "limit", "worker limit " + std::to_string(worker_limit))) {
				return;
			}
		}
		break;
	}
	default:
		break;
	}
	if (IsPushableChain(*op)) {
		CutWhole(op, "scan", "");
		return;
	}
	for (auto &child : op->children) {
		Visit(child);
	}
}

namespace {

void SkeinOptimize(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
	auto &context = input.context;
	// A worker executes the sub-plan it was given; it never distributes further.
	if (WorkerSessionState::Get(context) || !DistributionEnabled(context)) {
		return;
	}
	Cutter cutter(input);
	cutter.Visit(plan);
	if (cutter.cuts > 0) {
		cutter.replacer.VisitOperator(*plan);
	}
	if (!cutter.notes.empty()) {
		context.registered_state->GetOrCreate<InitiatorSessionState>(InitiatorSessionState::KEY)
		    ->SetCuts(std::move(cutter.notes));
	}
}

} // namespace

OptimizerExtension GetPlannerExtension() {
	OptimizerExtension extension;
	extension.optimize_function = SkeinOptimize;
	return extension;
}

} // namespace skein
