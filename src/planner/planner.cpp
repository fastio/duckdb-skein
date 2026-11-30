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
#include "skein/planner/cutter.hpp"
#include "skein/planner/normalize.hpp"
#include "skein/planner/plan_helpers.hpp"
#include "skein/exec/gather.hpp"
#include "skein/iceberg/iceberg_cluster.hpp"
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
	allow_approx = BoolSetting(context, "skein_allow_approx", DEFAULT_ALLOW_APPROX);
	broadcast_max_bytes = UBigIntSetting(context, "skein_broadcast_max_bytes", DEFAULT_BROADCAST_MAX_BYTES);
	// (the setting keeps the value as it was typed)
	shuffle_aggregate =
	    StringUtil::Lower(StringSetting(context, "skein_shuffle_aggregate", DEFAULT_SHUFFLE_AGGREGATE)) == "on";
	shuffle_join = BoolSetting(context, "skein_shuffle_join", DEFAULT_SHUFFLE_JOIN);
	broadcast_exchange = BoolSetting(context, "skein_broadcast_exchange", DEFAULT_BROADCAST_EXCHANGE);
	ordered_gather = BoolSetting(context, "skein_ordered_gather", DEFAULT_ORDERED_GATHER);
	stage_graph = BoolSetting(context, "skein_stage_graph", DEFAULT_STAGE_GRAPH);
	runtime_filters = BoolSetting(context, "skein_runtime_filters", DEFAULT_RUNTIME_FILTERS);
	const auto mode =
	    StringUtil::Lower(StringSetting(context, "skein_exchange_elimination", DEFAULT_EXCHANGE_ELIMINATION));
	exchange_elimination = mode == "on"       ? ExchangeElimination::ON
	                       : mode == "report" ? ExchangeElimination::REPORT
	                                          : ExchangeElimination::OFF;
	setop_local_distinct = BoolSetting(context, "skein_setop_local_distinct", DEFAULT_SETOP_LOCAL_DISTINCT);
	rank_prune = BoolSetting(context, "skein_rank_prune", DEFAULT_RANK_PRUNE);
	union_all_pushdown = BoolSetting(context, "skein_union_all_pushdown", DEFAULT_UNION_ALL_PUSHDOWN);
	stage_graph_cte = BoolSetting(context, "skein_stage_graph_cte", DEFAULT_STAGE_GRAPH_CTE);
	forward_exchange = BoolSetting(context, "skein_forward_exchange", DEFAULT_FORWARD_EXCHANGE);
	merge_aggregates = BoolSetting(context, "skein_merge_aggregates", DEFAULT_MERGE_AGGREGATES);
	worker_count = MaxValue<idx_t>(ConfiguredWorkerCount(context), 1);
#ifdef SKEIN_TESTING
	force_exchange = StringSetting(context, "skein_test_broadcast_choice", string()) == "exchange";
#endif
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

bool CanBroadcastScan(Cutter &cutter, LogicalGet &get) {
	auto bytes = cutter.ScanFileBytes(get);
	return bytes.IsValid() && bytes.GetIndex() <= cutter.broadcast_max_bytes;
}

//! Whether every worker can read `op` in full itself: a scan chain whose files, after pruning with its filters, are
//! within skein_broadcast_max_bytes, or filters, projections and joins of such (and cross products, with
//! skein_stage_graph)
bool CanReadInFull(Cutter &cutter, LogicalOperator &op) {
	if (cutter.broadcast_max_bytes == 0) {
		return false;
	}
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET:
		return IsClusterScan(op) && CanBroadcastScan(cutter, op.Cast<LogicalGet>());
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_PROJECTION:
		return op.children.size() == 1 && CanReadInFull(cutter, *op.children[0]);
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
		if (!cutter.stage_graph) {
			return false;
		}
		return CanReadInFull(cutter, *op.children[0]) && CanReadInFull(cutter, *op.children[1]);
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
		// Each worker sees both sides in full, so any join gives what it gives on one node.
		return CanReadInFull(cutter, *op.children[0]) && CanReadInFull(cutter, *op.children[1]);
	default:
		return false;
	}
}

//! The pruned file bytes of the scans in `op`; invalid when one of them is not known
optional_idx TreeFileBytes(Cutter &cutter, LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		return IsClusterScan(op) ? cutter.ScanFileBytes(op.Cast<LogicalGet>()) : optional_idx();
	}
	idx_t bytes = 0;
	for (auto &child : op.children) {
		auto child_bytes = TreeFileBytes(cutter, *child);
		if (!child_bytes.IsValid()) {
			return optional_idx();
		}
		bytes = SaturatingAdd(bytes, child_bytes.GetIndex());
	}
	return bytes;
}

bool HasAggregate(const LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		return true;
	}
	for (auto &child : op.children) {
		if (HasAggregate(*child)) {
			return true;
		}
	}
	return false;
}

//! Whether the size of what `op` returns can be told from what it is made of; `has_join` is set when a join is in
//! it, whose rows only the optimizer's estimate tells
bool SizeIsKnowable(const LogicalOperator &op, bool &has_join, string &why) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET:
		if (IsClusterScan(op)) {
			return true;
		}
		why = StringUtil::Format("cannot estimate its size: the table function %s may return any number of rows",
		                         op.Cast<LogicalGet>().function.GetName().GetIdentifierName());
		return false;
	case LogicalOperatorType::LOGICAL_UNNEST:
		why = "cannot estimate its size: UNNEST may return more rows than it reads";
		return false;
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_PROJECTION:
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
		break;
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
		has_join = true;
		break;
	default:
		why = op.GetName() + " is not a scan, filter, projection, aggregate or join";
		return false;
	}
	for (auto &child : op.children) {
		if (!SizeIsKnowable(*child, has_join, why)) {
			return false;
		}
	}
	return true;
}

//! The rows the optimizer expects of `op`. A filter, projection or aggregate it has none for returns no more rows
//! than its child.
optional_idx KnownRows(const LogicalOperator &op) {
	if (op.has_estimated_cardinality) {
		return op.estimated_cardinality;
	}
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_PROJECTION:
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
		return op.children.size() == 1 ? KnownRows(*op.children[0]) : optional_idx();
	default:
		return optional_idx();
	}
}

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

optional_idx Cutter::EstimateBroadcastBytes(LogicalOperator &side, string &why) {
	bool has_join = false;
	if (!SizeIsKnowable(side, has_join, why)) {
		return optional_idx();
	}
	if (has_join) {
		// A join may return more rows than its sides have: only the optimizer's estimate says how many.
		auto rows = KnownRows(side);
		if (!rows.IsValid()) {
			why = "cannot estimate its size: the optimizer has no estimate of the rows of its joins";
			return optional_idx();
		}
		side.ResolveOperatorTypes();
		return SaturatingMultiply(rows.GetIndex(), EstimateRowWidth(side.types));
	}
	vector<reference<unique_ptr<LogicalOperator>>> scans;
	for (auto &child : side.children) {
		CollectScanSlots(child, scans);
	}
	idx_t bytes = 0;
	auto add_scan = [&](LogicalOperator &scan) {
		auto scan_bytes = ScanFileBytes(scan.Cast<LogicalGet>());
		if (!scan_bytes.IsValid()) {
			why = "cannot estimate its size: the size of the files it reads is not known";
			return false;
		}
		bytes = SaturatingAdd(bytes, scan_bytes.GetIndex());
		return true;
	};
	if (side.type == LogicalOperatorType::LOGICAL_GET) {
		if (!add_scan(side)) {
			return optional_idx();
		}
	}
	for (auto &scan : scans) {
		if (!add_scan(*scan.get())) {
			return optional_idx();
		}
	}
	// (an aggregate returns no more than it reads)
	return SaturatingMultiply(bytes, BROADCAST_DECODE_FACTOR);
}

namespace {

//! FitsBroadcastExchange of `side`, whose EstimateBroadcastBytes is `bytes`
bool FitsBroadcastBytes(Cutter &cutter, LogicalOperator &side, optional_idx bytes) {
	if (!bytes.IsValid() || bytes.GetIndex() > cutter.broadcast_max_bytes) {
		return false;
	}
	if (cutter.ShardScan(side)) {
		return true;
	}
	// (the aggregate is finished in stages of its own; without one, a side is a tree ShardScan accepts or none)
	string why;
	return HasAggregate(side) && cutter.IsStageSide(side, why);
}

} // namespace

bool Cutter::FitsBroadcastExchange(LogicalOperator &side) {
	if (broadcast_max_bytes == 0) {
		return false;
	}
	string why;
	return FitsBroadcastBytes(*this, side, EstimateBroadcastBytes(side, why));
}

optional_idx Cutter::EstimateRowBytes(LogicalOperator &op) {
	auto rows = KnownRows(op);
	if (!rows.IsValid()) {
		return optional_idx();
	}
	op.ResolveOperatorTypes();
	return SaturatingMultiply(rows.GetIndex(), EstimateRowWidth(op.types));
}

Cutter::BroadcastMode Cutter::ChooseBroadcast(LogicalOperator &join, idx_t side, string *why) {
	auto &other = *join.children[side];
	const bool full = CanReadInFull(*this, other);
	if (!broadcast_exchange) {
		return full ? BroadcastMode::READ_IN_FULL : BroadcastMode::NONE;
	}
	// The decoded size of the side: what decides whether it may be sent (FitsBroadcastExchange), and below what
	// handling its rows takes
	string unused;
	const auto bound = broadcast_max_bytes == 0 ? optional_idx() : EstimateBroadcastBytes(other, unused);
	const bool exchange = broadcast_max_bytes != 0 && FitsBroadcastBytes(*this, other, bound);
	if (!full && !exchange) {
		return BroadcastMode::NONE;
	}
#ifdef SKEIN_TESTING
	if (force_exchange) {
		return exchange ? BroadcastMode::EXCHANGE : BroadcastMode::READ_IN_FULL;
	}
#endif
	// What a worker does for the side on its critical path, in each of the three ways (COST_READ and below). F:
	// the files of the side; D: its rows decoded, which the optimizer's estimate tells better than the files do
	// once filters or an aggregate keep few of them.
	auto files = TreeFileBytes(*this, other);
	auto rows = EstimateRowBytes(other);
	const double f = files.IsValid() ? double(files.GetIndex()) : 0;
	double d = f * BROADCAST_DECODE_FACTOR;
	if (rows.IsValid() && bound.IsValid()) {
		d = double(MinValue(rows.GetIndex(), bound.GetIndex()));
	} else if (rows.IsValid() || bound.IsValid()) {
		d = double(rows.IsValid() ? rows.GetIndex() : bound.GetIndex());
	}
	const double n = double(worker_count);
	// (DuckDB builds the hash table of a join on its right child)
	const double work = side == 1 ? COST_BUILD : COST_PROBE;
	auto mode = BroadcastMode::NONE;
	double best = 0;
	if (full) {
		// every worker reads all files and handles all rows
		mode = BroadcastMode::READ_IN_FULL;
		best = COST_READ * f + work * d;
	}
	if (exchange) {
		// the files read once by all of them, every row crossing to every worker
		const double cost = COST_READ * f / n + COST_WIRE * d + work * d + COST_EXCHANGE;
		if (mode == BroadcastMode::NONE || cost < best) {
			mode = BroadcastMode::EXCHANGE;
			best = cost;
		}
	}
	if (shuffle_join && shuffle_alternative && worker_count > 1) {
		// a share of the rows of both sides crossing to the worker their keys hash to, which handles them
		auto probe = EstimateRowBytes(*join.children[1 - side]);
		if (probe.IsValid()) {
			const double cost =
			    COST_READ * f / n + COST_WIRE * (d + double(probe.GetIndex())) / n + work * d / n + COST_EXCHANGE;
			string reason;
			if (cost * SHUFFLE_GAIN < best && CanShuffleJoin(join, reason)) {
				if (why) {
					*why = "shuffling the join is expected to take less time than having every worker " +
					       string(mode == BroadcastMode::EXCHANGE ? "receive" : "read") + " all of it";
				}
				return BroadcastMode::NONE;
			}
		}
	}
	return mode;
}

bool Cutter::BroadcastsThroughExchange(LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_PROJECTION:
		return op.children.size() == 1 && BroadcastsThroughExchange(*op.children[0]);
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
		auto side = ShardSide(op);
		if (!side.IsValid()) {
			return false;
		}
		return ChooseBroadcast(op, 1 - side.GetIndex()) == BroadcastMode::EXCHANGE ||
		       BroadcastsThroughExchange(*op.children[side.GetIndex()]);
	}
	default:
		return false;
	}
}

optional_idx Cutter::ScanFileBytes(LogicalGet &get) {
	auto known = scan_file_bytes.find(get.table_index.index);
	if (known != scan_file_bytes.end()) {
		return known->second;
	}
	const auto max_bytes = broadcast_max_bytes;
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
				auto iterator = MakeIcebergSplitIterator(context, table, string(), table->CreateBinding().task_type,
				                                         get.GetColumnIds(), &filters);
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
		LogSwallowed(context, "estimating the bytes a scan reads", ex);
		result = optional_idx();
	}
	scan_file_bytes[get.table_index.index] = result;
	return result;
}

//! The sides of a join of this type whose scan the workers may share. A worker sees a part of the rows of the
//! shared scan and all rows of the other side: the join is right when every row it returns comes from a row of the
//! shared side, then each is returned by exactly one worker. False when that holds for neither side.
bool SharedSides(JoinType type, bool allowed[2]) {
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
	if (!HasClusterScan(op)) {
		return string();
	}
	auto name = EnumUtil::ToString(op.Cast<LogicalComparisonJoin>().join_type) + " join";
	bool allowed[2];
	if (!SharedSides(op.Cast<LogicalComparisonJoin>().join_type, allowed)) {
		return name + ": it returns rows of both sides by themselves, so the workers cannot share the scan of either";
	}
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
				reason = StringUtil::Format("its %s side is not a scan the workers can share", SIDE_NAMES[side]);
			}
		} else if (ChooseBroadcast(op, 1 - side, &reason) == BroadcastMode::NONE) {
			string why;
			if (!reason.empty()) {
				reason = StringUtil::Format("its %s side: %s", SIDE_NAMES[1 - side], reason);
			} else if (broadcast_exchange && !EstimateBroadcastBytes(*op.children[1 - side], why).IsValid()) {
				reason = StringUtil::Format("its %s side cannot be broadcast: %s", SIDE_NAMES[1 - side], why);
			} else {
				reason = StringUtil::Format("its %s side is not a scan every worker can read in full: larger than "
				                            "skein_broadcast_max_bytes (%llu), or more than scans, filters and joins",
				                            SIDE_NAMES[1 - side], broadcast_max_bytes);
			}
		}
		if (!reason.empty() && reasons.find(reason) == string::npos) {
			reasons += (reasons.empty() ? "" : "; ") + reason;
		}
	}
	return reasons.empty() ? string() : name + ": " + reasons;
}

namespace {

//! 1 when the right side of `op` has more rows than its left one by the optimizer's estimate, else 0
idx_t LargerSide(const LogicalOperator &op) {
	if (op.children[0]->has_estimated_cardinality && op.children[1]->has_estimated_cardinality &&
	    op.children[1]->estimated_cardinality > op.children[0]->estimated_cardinality) {
		return 1;
	}
	return 0;
}

//! The sides of `op` the workers may share while each gets all of the other, in the order they are tried: of a cross
//! product (with skein_stage_graph) the one with more rows; of a join those SharedSides allows, with
//! `larger_first` the one with more rows first. None for any other operator.
vector<idx_t> ShareableSides(const Cutter &cutter, const LogicalOperator &op, bool larger_first) {
	vector<idx_t> result;
	if (op.children.size() != 2) {
		return result;
	}
	if (op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
		if (cutter.stage_graph) {
			result.push_back(LargerSide(op));
		}
		return result;
	}
	bool allowed[2];
	if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
	    !SharedSides(op.Cast<LogicalComparisonJoin>().join_type, allowed)) {
		return result;
	}
	const idx_t first = larger_first && allowed[0] && allowed[1] ? LargerSide(op) : 0;
	for (idx_t side : {first, 1 - first}) {
		if (allowed[side]) {
			result.push_back(side);
		}
	}
	return result;
}

//! ShardSide of `op`, and in `scan` what ShardScan finds below that side: found once, not again by ShardScan (a
//! chain of joins with a side every worker reads in full would otherwise be walked twice per join)
optional_idx FindShardSide(Cutter &cutter, LogicalOperator &op, optional_ptr<LogicalGet> &scan) {
	scan = nullptr;
	// When either side of a join could be the shared one, it is the one with more rows.
	for (auto side : ShareableSides(cutter, op, true)) {
		auto found = cutter.ShardScan(*op.children[side]);
		if (found && cutter.ChooseBroadcast(op, 1 - side) != Cutter::BroadcastMode::NONE) {
			scan = found;
			return side;
		}
	}
	return optional_idx();
}

} // namespace

optional_idx Cutter::ShardSide(LogicalOperator &op) {
	optional_ptr<LogicalGet> scan;
	return FindShardSide(*this, op, scan);
}

optional_ptr<LogicalGet> Cutter::ShardScan(LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET:
		return IsClusterScan(op) ? &op.Cast<LogicalGet>() : nullptr;
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_PROJECTION:
		return op.children.size() == 1 ? ShardScan(*op.children[0]) : nullptr;
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
		optional_ptr<LogicalGet> scan;
		FindShardSide(*this, op, scan);
		return scan;
	}
	default:
		return nullptr;
	}
}

optional_idx Cutter::StageSide(LogicalOperator &op) {
	auto side = ShardSide(op);
	if (side.IsValid() || !shuffle_join) {
		return side;
	}
	for (auto candidate : ShareableSides(*this, op, false)) {
		if (ChooseBroadcast(op, 1 - candidate) != BroadcastMode::NONE && IsStageTree(*op.children[candidate])) {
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

void Cutter::PlaceStageScans(unique_ptr<LogicalOperator> &root, unique_ptr<LogicalOperator> &tree, PlanStage &stage,
                             bool runtime_filters, StageBuild &build) {
	// The scan whose splits the workers share, and those of the joins on the way to it that each of them reads
	// in full, or that become stages of their own
	vector<reference<unique_ptr<LogicalOperator>>> broadcast_slots;
	vector<std::pair<reference<LogicalOperator>, idx_t>> broadcast_sides;
	reference<unique_ptr<LogicalOperator>> scan_slot = tree;
	while (scan_slot.get()->type != LogicalOperatorType::LOGICAL_GET) {
		idx_t next = 0;
		if (scan_slot.get()->children.size() == 2) {
			next = ShardSide(*scan_slot.get()).GetIndex();
			auto &other = scan_slot.get()->children[1 - next];
			if (ChooseBroadcast(*scan_slot.get(), 1 - next) == BroadcastMode::EXCHANGE) {
				broadcast_sides.emplace_back(*scan_slot.get(), 1 - next);
			} else {
				CollectScanSlots(other, broadcast_slots);
			}
		}
		scan_slot = scan_slot.get()->children[next];
	}
	auto filters = scan_slot.get()->Cast<LogicalGet>().dynamic_filters;
	PlaceSplitScan(scan_slot.get(), stage, true, build.swapped);
	if (runtime_filters) {
		stage.scan->runtime_filters = std::move(filters);
	}
	for (auto &slot : broadcast_slots) {
		PlaceSplitScan(slot.get(), stage, false, build.swapped);
	}
	// (last: the way down to the shared scan was found with the sides as they were)
	for (auto &side : broadcast_sides) {
		stage.inputs.push_back(PlaceBroadcastSide(root, side.first.get(), side.second, build));
	}
}

void Cutter::NoteBroadcasts(const DistributedScan &scan) {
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
			Note("broadcast", broadcast.table_location);
		}
		for (auto output : stage.outputs) {
			if (scan.exchanges[output].kind == ExchangeKind::BROADCAST) {
				Note("broadcast-exchange", table_of(s));
			}
		}
	}
}

void Cutter::SealStage(LogicalOperator &plan, PlanStage &stage) {
	// (a stage that scans runs on every worker: each reads its share of the splits)
	if (stage.single && stage.scan) {
		throw CutRefusedException("a stage that runs on one worker would scan a table the workers share");
	}
	if (HasCteLeaf(plan)) {
		throw CutRefusedException("the sub-plan reads a CTE that no stage of its distributed scan writes to it");
	}
	plan.ResolveOperatorTypes();
	auto serialized = SerializePlan(plan);
	// What the worker will see: the plan has to survive the round trip with its types.
	auto copy = DeserializePlan(context, serialized);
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

shared_ptr<DistributedScan> Cutter::Ship(unique_ptr<LogicalOperator> &subtree, const string &kind) {
	if (shuffle_join && FindShuffleJoin(subtree)) {
		auto staged = ShipStages(subtree, kind, true);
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
	scan->join_filters = stage_graph && runtime_filters;
	StageBuild build(*scan);
	PlanStage stage;
	try {
		PlaceStageScans(subtree, subtree, stage, true, build);
		SealStage(*subtree, stage);
	} catch (std::exception &ex) {
		RethrowIfFatal(ex);
		build.TakeBack();
		subtree->ResolveOperatorTypes();
		Note("no-cut", kind + ": " + ErrorData(ex).RawMessage());
		return nullptr;
	}
	// (the stages of the sides whose rows are broadcast come first)
	AddExchange(*scan, AddStage(*scan, std::move(stage)), INITIATOR_STAGE, ExchangeKind::GATHER);
	scan->scan_id = scan->Root().scan->scan_id;
	NoteBroadcasts(*scan);
	AssignRuntimeFilters(*scan, build, *subtree);
	// (the workers have it as its bytes)
	subtree.reset();
	cuts++;
	if (scan->Exchanges()) {
		// As for a shuffled join: the last stage is a part of what the initiator finishes.
		extended_scans.insert(scan.get());
	}
	return scan;
}

unique_ptr<LogicalOperator> Cutter::MakeRestoredGather(shared_ptr<DistributedScan> scan,
                                                       const vector<LogicalType> &types, TableIndex table_index,
                                                       unique_ptr<LogicalProjection> restorer, bool has_cardinality,
                                                       idx_t cardinality) {
	unique_ptr<LogicalOperator> gather = MakeGather(std::move(scan), StateLayouts(types), table_index);
	if (has_cardinality) {
		gather->SetEstimatedCardinality(cardinality);
	}
	if (!restorer) {
		return gather;
	}
	restorer->children.push_back(std::move(gather));
	if (has_cardinality) {
		restorer->SetEstimatedCardinality(cardinality);
	}
	restorer->ResolveOperatorTypes();
	return std::move(restorer);
}

namespace {

//! Replaces `op` by a gather of what `ship` (Ship or ShipStages) makes of it, below what restores the states of an
//! aggregate, and notes `kind` with `detail`. False when it ships nothing, and `op` is left as it was.
template <class SHIP>
bool ReplaceByGather(Cutter &cutter, unique_ptr<LogicalOperator> &op, const string &kind, const string &detail,
                     SHIP ship) {
	op->ResolveOperatorTypes();
	const auto old_bindings = op->GetColumnBindings();
	const auto types = op->types;
	const bool has_cardinality = op->has_estimated_cardinality;
	const idx_t cardinality = op->estimated_cardinality;
	// (an aggregate state crosses as its layout: a projection above the gather restores it)
	const auto gather_index = cutter.input.optimizer.binder.GenerateTableIndex();
	unique_ptr<LogicalProjection> restorer;
	try {
		restorer = cutter.StateRestorer(types, gather_index, false);
	} catch (std::exception &ex) {
		RethrowIfFatal(ex);
		cutter.Note("no-cut", kind + ": " + ErrorData(ex).RawMessage());
		return false;
	}
	auto scan = ship();
	if (!scan) {
		return false;
	}
	auto gather = cutter.MakeRestoredGather(std::move(scan), types, gather_index, std::move(restorer), has_cardinality,
	                                        cardinality);
	cutter.replacer.AddReplacements(old_bindings, gather->GetColumnBindings());
	op = std::move(gather);
	cutter.Note(kind, detail);
	return true;
}

//! Puts `worker` between `op` and its child, ships it and leaves a gather as the child of `op`
bool CutBelow(Cutter &cutter, unique_ptr<LogicalOperator> &op, unique_ptr<LogicalOperator> worker, const string &kind,
              const string &detail) {
	worker->children.push_back(std::move(op->children[0]));
	if (!cutter.CutWhole(worker, kind, detail)) {
		op->children[0] = std::move(worker->children[0]);
		return false;
	}
	op->children[0] = std::move(worker);
	return true;
}

} // namespace

bool Cutter::CutWhole(unique_ptr<LogicalOperator> &op, const string &kind, const string &detail) {
	return ReplaceByGather(*this, op, kind, detail, [&]() { return Ship(op, kind); });
}

bool Cutter::CutStages(unique_ptr<LogicalOperator> &op, const string &kind) {
	return ReplaceByGather(*this, op, kind, string(), [&]() {
		auto scan = ShipStages(op, kind);
		if (scan) {
			// What is above the join stays where it is: nothing of it is moved into the stage that joins.
			extended_scans.insert(scan.get());
		}
		return scan;
	});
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

namespace {

//! Cuts a scan chain at the highest operator workers can run: below what has to be evaluated here, and below what
//! cannot be serialized.
void CutChain(Cutter &cutter, unique_ptr<LogicalOperator> &op) {
	// The part of the chain, counted from the scan, that workers may evaluate
	reference<unique_ptr<LogicalOperator>> top = op;
	string why;
	string kept_here;
	for (reference<unique_ptr<LogicalOperator>> current = op;; current = current.get()->children[0]) {
		const bool is_scan = current.get()->type == LogicalOperatorType::LOGICAL_GET;
		if (!cutter.WorkersCanEvaluate(*current.get(), false, why)) {
			if (is_scan) {
				// a filter inside the scan: nothing of it can leave
				cutter.Note("no-cut", "scan: " + why);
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
		cutter.Note("no-cut", "scan: " + kept_here);
	}
	// A sub-plan that cannot be shipped is tried again without its top operator, down to the scan alone.
	for (reference<unique_ptr<LogicalOperator>> current = top;; current = current.get()->children[0]) {
		const bool is_scan = current.get()->type == LogicalOperatorType::LOGICAL_GET;
		if (cutter.CutWhole(current.get(), "scan", "") || is_scan) {
			return;
		}
	}
}

} // namespace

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

unique_ptr<LogicalOperator> OrderedWorkerPart(LogicalOperator &op, idx_t &limit, idx_t &offset) {
	limit = 0;
	offset = 0;
	vector<BoundOrderByNode> orders;
	if (op.type == LogicalOperatorType::LOGICAL_TOP_N) {
		auto &top_n = op.Cast<LogicalTopN>();
		if (top_n.limit == 0) {
			return nullptr;
		}
		limit = top_n.limit;
		offset = top_n.offset;
		for (auto &order : top_n.orders) {
			orders.push_back(order.Copy());
		}
		return make_uniq<LogicalTopN>(std::move(orders), limit + offset, 0);
	}
	D_ASSERT(op.type == LogicalOperatorType::LOGICAL_ORDER_BY);
	// (every column of the child: the sort key may need one the order does not return)
	for (auto &order : op.Cast<LogicalOrder>().orders) {
		orders.push_back(order.Copy());
	}
	return make_uniq<LogicalOrder>(std::move(orders));
}

string OrderedGatherDetail(const vector<BoundOrderByNode> &orders, idx_t limit, idx_t offset) {
	string text;
	for (auto &order : orders) {
		text += (text.empty() ? "" : ", ") + order.ToString();
	}
	if (limit > 0) {
		text += "; limit " + std::to_string(limit);
		if (offset > 0) {
			text += ", offset " + std::to_string(offset);
		}
	}
	return text;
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

namespace {

//! `op`: a top-n or ORDER BY the workers can run (WorkersCanRun). Each of them runs its part (OrderedWorkerPart)
//! with the sort key of its order as a last column and returns its rows in that order; a gather that merges them by
//! that key and applies the limit and the offset takes the place of `op`. Notes `ordered-gather` (and `topn` for a
//! top-n). False: nothing was changed.
bool CutOrdered(Cutter &cutter, unique_ptr<LogicalOperator> &op) {
	D_ASSERT(op->type == LogicalOperatorType::LOGICAL_TOP_N || op->type == LogicalOperatorType::LOGICAL_ORDER_BY);
	const bool is_top_n = op->type == LogicalOperatorType::LOGICAL_TOP_N;
	auto &orders = is_top_n ? op->Cast<LogicalTopN>().orders : op->Cast<LogicalOrder>().orders;
	idx_t limit;
	idx_t offset;
	auto worker = OrderedWorkerPart(*op, limit, offset);
	if (!worker) {
		return false;
	}
	auto key = TryMakeSortKey(cutter.context, orders);
	if (!key) {
		return false;
	}
	op->ResolveOperatorTypes();
	auto old_bindings = op->GetColumnBindings();
	auto types = op->types;
	const bool has_cardinality = op->has_estimated_cardinality;
	const idx_t cardinality = op->estimated_cardinality;
	// (what EXPLAIN says the gather merges by, and what the note says: the order with the limit and the offset)
	const auto order_text = OrderedGatherDetail(orders, 0, 0);
	const auto detail = OrderedGatherDetail(orders, limit, offset);
	// The worker's rows: the columns of `op`, then the key they are merged by
	worker->children.push_back(std::move(op->children[0]));
	worker->ResolveOperatorTypes();
	vector<unique_ptr<Expression>> columns;
	for (idx_t i = 0; i < old_bindings.size(); i++) {
		columns.push_back(make_uniq<BoundColumnRefExpression>(types[i], old_bindings[i]));
	}
	const auto key_column = columns.size();
	columns.push_back(std::move(key));
	unique_ptr<LogicalOperator> subtree =
	    make_uniq<LogicalProjection>(cutter.input.optimizer.binder.GenerateTableIndex(), std::move(columns));
	subtree->children.push_back(std::move(worker));
	auto scan = cutter.Ship(subtree, is_top_n ? "topn" : "order");
	if (!scan) {
		op->children[0] = std::move(subtree->children[0]->children[0]);
		return false;
	}
	OrderSpec by_key;
	by_key.column = key_column;
	scan->gather_order = {by_key};
	scan->gather_limit = limit;
	scan->gather_offset = offset;
	scan->gather_order_text = order_text;
	// Nothing more is moved into its last stage: the gather merges what that returns.
	cutter.extended_scans.insert(scan.get());
	auto gather =
	    cutter.MakeGather(std::move(scan), std::move(types), cutter.input.optimizer.binder.GenerateTableIndex());
	gather->function.order_preservation_type = OrderPreservationType::FIXED_ORDER;
	if (has_cardinality) {
		gather->SetEstimatedCardinality(cardinality);
	}
	cutter.replacer.AddReplacements(old_bindings, gather->GetColumnBindings());
	op = std::move(gather);
	if (is_top_n) {
		cutter.Note("topn", "worker limit " + std::to_string(limit + offset));
	}
	cutter.Note("ordered-gather", detail);
	return true;
}

} // namespace

void Cutter::Visit(unique_ptr<LogicalOperator> &op) {
	switch (op->type) {
	case LogicalOperatorType::LOGICAL_COPY_TO_FILE: {
		// (what is below a COPY that is not cut as a whole is cut as any other plan)
		bool cut;
		{
			ScopedValue<bool> no_shuffle(shuffle_alternative, false);
			cut = TryCutCopy(op);
		}
		if (cut) {
			return;
		}
		break;
	}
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
		if (stage_graph && op->type == LogicalOperatorType::LOGICAL_DISTINCT && TryCutOverSetOp(op)) {
			return;
		}
		string kind = "limit";
		if (op->type == LogicalOperatorType::LOGICAL_DISTINCT) {
			kind = "distinct";
		} else if (op->type == LogicalOperatorType::LOGICAL_TOP_N) {
			kind = "topn";
		}
		string detail;
		if (WorkerPart(*op, detail) && WorkersCanRun(*op, false, "no-cut", kind + ": ")) {
			// (the order of a top-n is the statement's when only projections and filters are above it)
			if (ordered_gather && op.get() == order_top.get() && CutOrdered(*this, op)) {
				return;
			}
			// (built again: WorkersCanRun has prepared the expressions of `op` for the workers)
			if (CutBelow(*this, op, WorkerPart(*op, detail), kind, detail)) {
				return;
			}
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_WINDOW:
		if (stage_graph && TryCutWindow(op)) {
			return;
		}
		break;
	case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
		if (TryCutCte(op)) {
			return;
		}
		break;
	case LogicalOperatorType::LOGICAL_UNION:
	case LogicalOperatorType::LOGICAL_INTERSECT:
	case LogicalOperatorType::LOGICAL_EXCEPT:
		if (stage_graph && TryCutSetOp(op)) {
			return;
		}
		break;
	case LogicalOperatorType::LOGICAL_ORDER_BY:
		// (the order of the result when only projections, filters and LIMITs are above it)
		if (ordered_gather && op.get() == order_top.get() && op->children.size() == 1 &&
		    IsStageTree(*op->children[0]) && WorkersCanRun(*op, false, "no-cut", "order: ") && CutOrdered(*this, op)) {
			return;
		}
		break;
	default:
		break;
	}
	if (IsScanChain(*op)) {
		CutChain(*this, op);
		return;
	}
	if (shuffle_join && CutJoinTree(op)) {
		return;
	}
	for (auto &child : op->children) {
		Visit(child);
	}
}

void Cutter::PrepareCuts(unique_ptr<LogicalOperator> &plan) {
	if (stage_graph && union_all_pushdown) {
		PushIntoUnions(plan);
	}
	order_top = FindOrderTop(*plan);
	if (stage_graph && exchange_elimination == ExchangeElimination::ON) {
		BroadcastIntoUnions(plan);
	}
	if (stage_graph && rank_prune) {
		FindRankBounds(*plan);
	}
}

void Cutter::Cut(unique_ptr<LogicalOperator> &plan) {
	PrepareCuts(plan);
	Visit(plan);
	if (cuts == 0) {
		return;
	}
	replacer.VisitOperator(*plan);
	ExtendShuffles(plan);
	const auto gathers = CountGathers(*plan);
	MergeGathers(plan);
	NoteSingleGraph(*plan, gathers);
	MergeForwardStages(*plan);
}

optional_ptr<LogicalOperator> FindOrderTop(LogicalOperator &plan) {
	reference<LogicalOperator> op = plan;
	// (EXPLAIN shows the plan of the statement it explains, and EXPLAIN ANALYZE runs it)
	if (op.get().type == LogicalOperatorType::LOGICAL_EXPLAIN && op.get().children.size() == 1) {
		op = *op.get().children[0];
	}
	while ((op.get().type == LogicalOperatorType::LOGICAL_PROJECTION ||
	        op.get().type == LogicalOperatorType::LOGICAL_FILTER ||
	        op.get().type == LogicalOperatorType::LOGICAL_LIMIT) &&
	       op.get().children.size() == 1) {
		op = *op.get().children[0];
	}
	if (op.get().type != LogicalOperatorType::LOGICAL_TOP_N && op.get().type != LogicalOperatorType::LOGICAL_ORDER_BY) {
		return nullptr;
	}
	return &op.get();
}

namespace {

bool OrderDependentRunsLocally(ClientContext &context) {
	return StringUtil::CIEquals(StringSetting(context, "skein_order_dependent", DEFAULT_ORDER_DEPENDENT), "local");
}

bool FallbackRunsLocally(ClientContext &context) {
	return StringUtil::CIEquals(StringSetting(context, "skein_fallback", DEFAULT_FALLBACK), "local");
}

//! skein_fallback = local: whether a distributed scan below `op` would only get its rows from the workers, with
//! no aggregate, DISTINCT, top-n or LIMIT run there. The cutter changes the plan as it walks it and cannot take a
//! cut back, so the cuts are tried on copies of the sub-plans it would start at, prepared as Cutter::Cut prepares
//! the plan and with skein_stage_graph as the gate left it (`stage_graph`): what the workers get of a statement is
//! what they would run of it. The reasons go to `notes`.
bool OnlyScanPushdown(OptimizerExtensionInput &input, const LogicalOperator &op, bool stage_graph,
                      vector<CutNote> &notes) {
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
			RethrowIfFatal(ex);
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
		trial.stage_graph = stage_graph;
		// (the order of the copy is that of the statement only when the copy is the statement: either way, what is
		// ordered is cut)
		trial.PrepareCuts(copy);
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
		if (OnlyScanPushdown(input, *child, stage_graph, notes)) {
			return true;
		}
	}
	return false;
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
	} else {
		// (whether the workers would only scan is asked of the cuts as the gate leaves them)
		cutter.stage_graph = cutter.StageGraphGate(*plan);
		if (FallbackRunsLocally(context) && OnlyScanPushdown(input, *plan, cutter.stage_graph, cutter.notes)) {
			cutter.Note("no-cut", "skein_fallback = local: workers would only scan; the statement runs on this node");
			asked_for = true;
		} else {
			cutter.Cut(plan);
		}
	}
	// What is still a scan of an Iceberg table runs here. The statement says so: by failing when the session
	// requires distribution, otherwise in the log and in skein_last_report().
	const auto reason = LocalReason(context, cutter.notes);
	CheckRequireDistributed(context, *plan, reason);
	// (iceberg_scan('<location>') is one of them when the session has such scans distributed)
	auto local = StringUtil::Join(FindLocalLakeScans(*plan, FileScansEnabled(context)), ", ");
	// The log only has what the session did not ask for: a setting that keeps statements here is no news.
	const bool noted = std::any_of(cutter.notes.begin(), cutter.notes.end(), IsLocalNote);
	if (!local.empty() && !asked_for && (noted || CatalogTablesEnabled(context))) {
		DUCKDB_LOG_WARNING(context, "skein: %s is read on this node%s: %s", local,
		                   cutter.cuts > 0 ? ", next to the distributed scans of the statement" : "", reason);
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
