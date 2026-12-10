// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "duckdb/common/enums/expression_type.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_column_data_get.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_expression_get.hpp"
#include "duckdb/planner/operator/logical_distinct.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_order.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"
#include "duckdb/planner/operator/logical_top_n.hpp"
#include "duckdb/planner/operator/logical_window.hpp"
#include "skein/settings.hpp"
#include "skein/planner/cascades.hpp"
#include "skein/planner/aggregate_split.hpp"
#include "skein/planner/normalize.hpp"
#include "skein/planner/planning.hpp"
#include "skein/planner/scans.hpp"
#include "skein/planner/stages.hpp"
#include "skein/planner/plan_helpers.hpp"

namespace skein {

using namespace duckdb; // NOLINT

namespace {

//! What a description keeps of the text of an expression
constexpr idx_t DESCRIPTION_LIMIT = 120;

string Shorten(string text) {
	if (text.size() > DESCRIPTION_LIMIT) {
		text.resize(DESCRIPTION_LIMIT - 3);
		text += "...";
	}
	return text;
}

bool IsPlainColumn(const Expression &expr) {
	return expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
	       expr.Cast<BoundColumnRefExpression>().Depth() == 0;
}

string PlainColumnName(const Expression &expr) {
	return CascadesColumnName(expr.Cast<BoundColumnRefExpression>().Binding());
}

//! The names of the columns that `expr` reads, each once, in the order they come up
void CollectColumnNames(const Expression &expr, cascades::Names &names) {
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		auto name = PlainColumnName(expr);
		if (std::find(names.begin(), names.end(), name) == names.end()) {
			names.push_back(std::move(name));
		}
		return;
	}
	ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) { CollectColumnNames(child, names); });
}

//! The name the optimizer's statistics know a function by, for the ones they estimate; else the name DuckDB has
string FunctionName(const Expression &expr) {
	switch (expr.GetExpressionType()) {
	case ExpressionType::COMPARE_EQUAL:
		return "equals";
	case ExpressionType::COMPARE_NOTEQUAL:
		return "notEquals";
	case ExpressionType::COMPARE_LESSTHAN:
		return "less";
	case ExpressionType::COMPARE_GREATERTHAN:
		return "greater";
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		return "lessOrEquals";
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		return "greaterOrEquals";
	case ExpressionType::COMPARE_DISTINCT_FROM:
		return "isDistinctFrom";
	case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
		return "isNotDistinctFrom";
	case ExpressionType::COMPARE_IN:
		return "in";
	case ExpressionType::COMPARE_NOT_IN:
		return "notIn";
	case ExpressionType::CONJUNCTION_AND:
		return "and";
	case ExpressionType::CONJUNCTION_OR:
		return "or";
	case ExpressionType::OPERATOR_NOT:
		return "not";
	case ExpressionType::OPERATOR_IS_NULL:
		return "isNull";
	case ExpressionType::OPERATOR_IS_NOT_NULL:
		return "isNotNull";
	default:
		break;
	}
	if (BoundCastExpression::IsCast(expr)) {
		return "CAST";
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
		auto name = expr.Cast<BoundFunctionExpression>().Function().GetName().GetIdentifierName();
		if (name == "~~" || name == "like_escape") {
			return "like";
		}
		if (name == "!~~" || name == "not_like_escape") {
			return "notLike";
		}
		if (name == "~~*" || name == "ilike_escape") {
			return "ilike";
		}
		if (name == "!~~*" || name == "not_ilike_escape") {
			return "notILike";
		}
		return name;
	}
	return StringUtil::Lower(ExpressionClassToString(expr.GetExpressionClass()));
}

const char *ComparisonOperator(ExpressionType type) {
	switch (type) {
	case ExpressionType::COMPARE_EQUAL:
		return "=";
	case ExpressionType::COMPARE_NOTEQUAL:
		return "!=";
	case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
		return "<=>";
	case ExpressionType::COMPARE_LESSTHAN:
		return "<";
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		return "<=";
	case ExpressionType::COMPARE_GREATERTHAN:
		return ">";
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		return ">=";
	default:
		return "Unknown";
	}
}

cascades::SortColumn SortColumnOf(const BoundOrderByNode &order) {
	// The nulls direction of a sort column is that of the comparison: 1 when a NULL compares greater than every value
	const bool descending = order.type == OrderType::DESCENDING;
	const bool nulls_first = order.null_order == OrderByNullType::NULLS_FIRST;
	return cascades::SortColumn(PlainColumnName(*order.expression), descending ? -1 : 1,
	                            descending == nulls_first ? 1 : -1);
}

bool AllPlain(const vector<BoundOrderByNode> &orders) {
	for (auto &order : orders) {
		if (!IsPlainColumn(*order.expression)) {
			return false;
		}
	}
	return true;
}

string DescribeOrders(const vector<BoundOrderByNode> &orders) {
	string text;
	for (auto &order : orders) {
		text += (text.empty() ? "" : ", ") + order.ToString();
	}
	return Shorten(text);
}

} // namespace

string CascadesColumnName(const ColumnBinding &binding) {
	return "t" + std::to_string(binding.table_index.index) + ".c" + std::to_string(binding.column_index.GetIndex());
}

//===--------------------------------------------------------------------===//
// Expressions
//===--------------------------------------------------------------------===//
size_t DagBuilder::Input(const cascades::HeaderColumn &column) {
	auto known = input_nodes.find(column.name);
	if (known != input_nodes.end()) {
		return known->second;
	}
	cascades::DagNode node;
	node.type = cascades::DagNodeType::INPUT;
	node.name = column.name;
	node.result_type = column.type;
	dag.nodes.push_back(std::move(node));
	const size_t index = dag.nodes.size() - 1;
	dag.inputs.push_back(index);
	input_nodes[column.name] = index;
	return index;
}

size_t DagBuilder::Add(const Expression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		auto known = input_nodes.find(PlainColumnName(expr));
		if (known != input_nodes.end()) {
			return known->second;
		}
		// A column of a query around this one: a value that is the same for every row here
	}
	cascades::DagNode node;
	node.result_type = expr.GetReturnType().ToString();
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT ||
	    expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF ||
	    expr.GetExpressionClass() == ExpressionClass::BOUND_PARAMETER) {
		node.type = cascades::DagNodeType::COLUMN;
		node.constant = true;
		if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
			node.has_value = true;
			node.value = expr.Cast<BoundConstantExpression>().GetValue().ToString();
		}
	} else {
		node.type = cascades::DagNodeType::FUNCTION;
		node.has_function = true;
		node.function = FunctionName(expr);
		ExpressionIterator::EnumerateChildren(expr,
		                                      [&](const Expression &child) { node.children.push_back(Add(child)); });
		// (of this node alone: its arguments have nodes of their own)
		bool arguments_volatile = false;
		ExpressionIterator::EnumerateChildren(
		    expr, [&](const Expression &child) { arguments_volatile = arguments_volatile || child.IsVolatile(); });
		node.deterministic_in_query = arguments_volatile || !expr.IsVolatile();
		if (!node.deterministic_in_query) {
			has_nondeterministic = true;
		}
	}
	node.name = "_n" + std::to_string(dag.nodes.size());
	dag.nodes.push_back(std::move(node));
	return dag.nodes.size() - 1;
}

void DagBuilder::Output(size_t node, const string &name, const string &type) {
	if (dag.nodes[node].type == cascades::DagNodeType::INPUT && dag.nodes[node].name == name) {
		dag.outputs.push_back(node);
		return;
	}
	cascades::DagNode alias;
	alias.type = cascades::DagNodeType::ALIAS;
	alias.name = name;
	alias.result_type = type;
	alias.children.push_back(node);
	dag.nodes.push_back(std::move(alias));
	dag.outputs.push_back(dag.nodes.size() - 1);
}

//===--------------------------------------------------------------------===//
// The tables
//===--------------------------------------------------------------------===//
Ingestion::Ingestion(OptimizerExtensionInput &input_p, Planning &planning_p, idx_t node_count_p,
                     const cascades::TableStatisticsHints &hints_p, bool has_hints_p)
    : input(input_p), context(input_p.context), planning(planning_p), node_count(node_count_p), hints(hints_p),
      has_hints(has_hints_p) {
}

uint64_t Ingestion::AddOperator(LogicalOperator &op) {
	operators.emplace_back(op);
	// An operator with what only this node evaluates (sleep_ms(), a function of this session) stays here: the
	// search, when its first plan has it in a stage, is run again with it pinned, and the stages end below it
	string what;
	if (NormalizeOperator(input.optimizer, op, what) == Reach::INITIATOR) {
		operators.back().initiator_only = true;
		operators.back().initiator_reason = what + " is evaluated on the initiator";
	}
	return operators.size();
}

SyntheticOrigin &Ingestion::AddSynthetic(SyntheticKind kind, LogicalOperator &op, uint64_t &origin) {
	synthetics.emplace_back(kind, op);
	origin = SYNTHETIC_ORIGIN_BASE + synthetics.size();
	return synthetics.back();
}

optional_ptr<const OperatorOrigin> Ingestion::FindOperator(uint64_t origin) const {
	if (origin == 0 || origin > operators.size()) {
		return nullptr;
	}
	return &operators[origin - 1];
}

optional_ptr<const SyntheticOrigin> Ingestion::FindSynthetic(uint64_t origin) const {
	if (origin <= SYNTHETIC_ORIGIN_BASE || origin - SYNTHETIC_ORIGIN_BASE > synthetics.size()) {
		return nullptr;
	}
	return &synthetics[origin - SYNTHETIC_ORIGIN_BASE - 1];
}

bool Ingestion::FindBinding(const string &name, ColumnBinding &binding) const {
	auto known = binding_of_name.find(name);
	if (known == binding_of_name.end()) {
		return false;
	}
	binding = known->second;
	return true;
}

const string &Ingestion::DisplayName(const string &name) const {
	auto known = display_names.find(name);
	return known == display_names.end() ? name : known->second;
}

void Ingestion::SetDisplayName(const string &name, const Expression &expr) {
	if (IsPlainColumn(expr)) {
		auto source = PlainColumnName(expr);
		auto known = display_names.find(source);
		if (known != display_names.end()) {
			auto display = known->second;
			display_names[name] = std::move(display);
		}
		return;
	}
	display_names[name] = Shorten(expr.ToString());
}

string Ingestion::WithDisplayNames(const string &text) const {
	string result;
	idx_t at = 0;
	while (at < text.size()) {
		// t<digits>.c<digits>, not within a longer word
		idx_t end = at;
		if (text[at] == 't' &&
		    (at == 0 || !(isalnum(static_cast<unsigned char>(text[at - 1])) || text[at - 1] == '_'))) {
			idx_t digits = at + 1;
			while (digits < text.size() && isdigit(static_cast<unsigned char>(text[digits]))) {
				digits++;
			}
			if (digits > at + 1 && digits + 1 < text.size() && text[digits] == '.' && text[digits + 1] == 'c') {
				idx_t last = digits + 2;
				while (last < text.size() && isdigit(static_cast<unsigned char>(text[last]))) {
					last++;
				}
				if (last > digits + 2) {
					end = last;
				}
			}
		}
		if (end == at) {
			result += text[at++];
			continue;
		}
		result += DisplayName(text.substr(at, end - at));
		at = end;
	}
	return result;
}

string Ingestion::DisplayNamesJson() const {
	vector<string> names;
	for (auto &entry : display_names) {
		names.push_back(entry.first);
	}
	std::sort(names.begin(), names.end());
	cascades::JsonWriter json;
	json.BeginObject();
	for (auto &name : names) {
		json.Key(name);
		json.String(display_names.at(name));
	}
	json.EndObject();
	return json.Text();
}

const cascades::ExpressionStatistics *Ingestion::LeafStatistics(uint64_t origin) const {
	auto known = leaf_statistics.find(origin);
	return known == leaf_statistics.end() ? nullptr : &known->second;
}

double CascadesTypeWidth(const LogicalType &type) {
	return static_cast<double>(EstimateRowWidth({type}));
}

cascades::HeaderColumn Ingestion::ColumnOf(const ColumnBinding &binding, const LogicalType &type) {
	cascades::HeaderColumn column;
	column.name = CascadesColumnName(binding);
	column.type = type.ToString();
	column.default_width = CascadesTypeWidth(type);
	column.width_known = TypeIsConstantSize(type.InternalType());
	// (the workers hash a value the same way wherever they are: no type of DuckDB breaks a split by it)
	column.breaks_hash_sharding = false;
	binding_of_name[column.name] = binding;
	return column;
}

cascades::Header Ingestion::HeaderOf(LogicalOperator &op) {
	auto bindings = op.GetColumnBindings();
	if (bindings.size() != op.types.size()) {
		throw InternalException("skein cascades: %s returns %llu columns and has %llu types", op.GetName(),
		                        bindings.size(), op.types.size());
	}
	cascades::Header header;
	for (idx_t i = 0; i < bindings.size(); i++) {
		header.push_back(ColumnOf(bindings[i], op.types[i]));
	}
	return header;
}

std::shared_ptr<cascades::Step> Ingestion::MakeStep(cascades::StepKind kind, const string &name, uint64_t origin,
                                                    const vector<Sub> &inputs, cascades::Header output_header) {
	auto step = std::make_shared<cascades::Step>();
	step->kind = kind;
	step->name = name;
	step->serialization_name = name;
	step->origin = origin;
	for (auto &step_input : inputs) {
		step->input_headers.push_back(step_input.header);
	}
	step->has_output_header = true;
	step->output_header = std::move(output_header);
	return step;
}

namespace {

//! The sub-plan of a step over the sub-plans of its inputs
template <class SUB>
SUB Over(std::shared_ptr<cascades::Step> step, vector<SUB> inputs) {
	SUB result;
	result.header = step->output_header;
	result.plan.step = std::move(step);
	for (auto &step_input : inputs) {
		result.plan.children.push_back(std::move(step_input.plan));
	}
	return result;
}

double KnownRowsOf(ClientContext &context, LogicalOperator &op) {
	return static_cast<double>(op.has_estimated_cardinality ? op.estimated_cardinality
	                                                        : op.EstimateCardinality(context));
}

} // namespace

//===--------------------------------------------------------------------===//
// Operators
//===--------------------------------------------------------------------===//
void Ingestion::Ingest(LogicalOperator &root) {
	root.ResolveOperatorTypes();
	auto main = IngestOperator(root);
	FoldReadBuckets();
	IngestedPlan plan;
	plan.name = "main";
	plan.plan = std::move(main.plan);
	plans.push_back(std::move(plan));
}

Ingestion::Sub Ingestion::IngestOperator(LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET:
		return IngestGet(op);
	case LogicalOperatorType::LOGICAL_CHUNK_GET:
		return IngestConstantTable(op, static_cast<double>(op.Cast<LogicalColumnDataGet>().collection->Count()));
	case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
		return IngestConstantTable(op, 1);
	case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
		// (VALUES: rows of expressions over a scan of one row; a leaf with all of it)
		return IngestConstantTable(op, static_cast<double>(op.Cast<LogicalExpressionGet>().expressions.size()));
	case LogicalOperatorType::LOGICAL_EMPTY_RESULT:
		return IngestConstantTable(op, 0);
	case LogicalOperatorType::LOGICAL_FILTER:
		return IngestFilter(op);
	case LogicalOperatorType::LOGICAL_PROJECTION:
		return IngestProjection(op);
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
		return IngestJoin(op);
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
		return IngestAggregate(op);
	case LogicalOperatorType::LOGICAL_ORDER_BY:
		return IngestOrder(op);
	case LogicalOperatorType::LOGICAL_TOP_N:
		return IngestTopN(op);
	case LogicalOperatorType::LOGICAL_LIMIT:
		return IngestLimit(op);
	case LogicalOperatorType::LOGICAL_DISTINCT:
		return IngestDistinct(op);
	case LogicalOperatorType::LOGICAL_WINDOW:
		return IngestWindow(op);
	case LogicalOperatorType::LOGICAL_UNION:
	case LogicalOperatorType::LOGICAL_EXCEPT:
	case LogicalOperatorType::LOGICAL_INTERSECT:
		return IngestSetOperation(op);
	case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
		return IngestMaterializedCte(op);
	case LogicalOperatorType::LOGICAL_CTE_REF:
		return IngestCteRef(op);
	case LogicalOperatorType::LOGICAL_DELIM_JOIN:
		// The DELIM_GET below it reads what the join collects: the two run in one place
		return IngestOpaqueLeaf(op, "DELIM_JOIN");
	case LogicalOperatorType::LOGICAL_RECURSIVE_CTE:
		// Its recursive side reads what the node itself collects
		return IngestOpaqueLeaf(op, "RECURSIVE_CTE");
	default:
		return op.children.empty() ? IngestOpaqueLeaf(op, op.GetName()) : IngestUnknown(op);
	}
}

Ingestion::Sub Ingestion::IngestUnknown(LogicalOperator &op) {
	vector<Sub> inputs;
	for (auto &child : op.children) {
		inputs.push_back(IngestOperator(*child));
	}
	return IngestUnknownOver(op, std::move(inputs));
}

Ingestion::Sub Ingestion::IngestUnknownOver(LogicalOperator &op, vector<Sub> inputs) {
	auto step = MakeStep(cascades::StepKind::OTHER, op.GetName(), AddOperator(op), inputs, HeaderOf(op));
	return Over(std::move(step), std::move(inputs));
}

Ingestion::Sub Ingestion::IngestOpaqueLeaf(LogicalOperator &op, const string &what) {
	const uint64_t origin = AddOperator(op);
	operators.back().opaque = true;
	operators.back().initiator_only = true;
	auto step = MakeStep(cascades::StepKind::OTHER, op.GetName(), origin, {}, HeaderOf(op));
	step->description = Shorten(what);

	cascades::ExpressionStatistics statistics;
	statistics.estimated_row_count = KnownRowsOf(context, op);
	statistics.max_row_count = statistics.estimated_row_count;
	for (auto &column : step->output_header) {
		statistics.column_statistics[column.name].avg_bytes = column.default_width;
	}
	statistics.estimated_bytes_per_row = cascades::EstimateRowWidth(step->output_header, statistics.column_statistics);
	leaf_statistics[origin] = std::move(statistics);
	if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
		cte_readers[origin] = op.Cast<LogicalCTERef>().cte_index.index;
	}
	return Over(std::move(step), vector<Sub>());
}

Ingestion::Sub Ingestion::IngestCteRef(LogicalOperator &op) {
	auto &reference = op.Cast<LogicalCTERef>();
	const auto what = "CTE " + CascadesColumnName(ColumnBinding(reference.cte_index, ProjectionIndex(0)));
	if (!BoolSetting(context, "skein_cte_stages", true) || local_ctes.count(reference.cte_index.index)) {
		return IngestOpaqueLeaf(op, what);
	}
	// A read that the search places: on this node, or, once the body is known to leave its rows on the nodes
	// (PlaceCteReads), there
	const uint64_t origin = AddOperator(op);
	operators.back().opaque = true;
	auto step = MakeStep(cascades::StepKind::READ, "Read", origin, {}, HeaderOf(op));
	for (auto &column : step->output_header) {
		step->read.all_columns.push_back(column.name);
	}
	step->read.table = "cte";
	auto name = cte_names.find(reference.cte_index.index);
	step->description = Shorten(name == cte_names.end() ? what : "CTE " + name->second);
	// (the columns are known by what the CTE calls them)
	for (idx_t i = 0; i < step->output_header.size() && i < reference.bound_columns.size(); i++) {
		display_names[step->output_header[i].name] = reference.bound_columns[i].GetIdentifierName();
	}

	cascades::ExpressionStatistics statistics;
	statistics.estimated_row_count = KnownRowsOf(context, op);
	statistics.max_row_count = statistics.estimated_row_count;
	for (auto &column : step->output_header) {
		statistics.column_statistics[column.name].avg_bytes = column.default_width;
	}
	statistics.estimated_bytes_per_row = cascades::EstimateRowWidth(step->output_header, statistics.column_statistics);
	leaf_statistics[origin] = std::move(statistics);
	cte_readers[origin] = reference.cte_index.index;
	cte_reads.insert(origin);
	return Over(std::move(step), vector<Sub>());
}

void Ingestion::KeepCteLocal(idx_t cte_index) {
	for (auto &reader : cte_readers) {
		if (reader.second == cte_index) {
			operators[reader.first - 1].initiator_only = true;
		}
	}
}

void Ingestion::PlaceCteReads(const cascades::PlanInput &plan, const unordered_map<idx_t, CtePlace> &places) {
	for (auto &child : plan.children) {
		PlaceCteReads(child, places);
	}
	if (!cte_reads.count(plan.step->origin)) {
		return;
	}
	auto place = places.find(cte_readers[plan.step->origin]);
	if (place == places.end() || place->second.node_count != node_count || node_count < 2) {
		return;
	}
	auto &step = *std::const_pointer_cast<cascades::Step>(plan.step);
	step.read.buckets_for_parallel_read = node_count;
	step.read.parallel_for_one_node = true;
	step.read.no_local_read = true;
	for (auto key : place->second.keys) {
		if (key >= step.output_header.size()) {
			step.read.distributed_by.clear();
			return;
		}
		step.read.distributed_by.push_back(step.output_header[key].name);
	}
	step.read.distributed_hash_types = place->second.hash_types;
}

Ingestion::Sub Ingestion::IngestGet(LogicalOperator &op) {
	if (!IsClusterScan(op)) {
		return IngestOpaqueLeaf(op, "scan " + op.GetName());
	}
	auto step = MakeStep(cascades::StepKind::READ, "Read", AddOperator(op), {}, HeaderOf(op));
	for (auto &column : step->output_header) {
		step->read.all_columns.push_back(column.name);
	}
	if (op.Cast<LogicalGet>().dynamic_filters) {
		filtered_reads[op.Cast<LogicalGet>().dynamic_filters.get()] = step->origin;
	}
	step->read.shared_storage = true;
	if (node_count > 1) {
		step->read.buckets_for_parallel_read = node_count;
		step->read.buckets_for_replicated_read = 1;
		SetReadBuckets(op, *step);
	}
	SetReadStatistics(op, *step);
	return Over(std::move(step), vector<Sub>());
}

Ingestion::Sub Ingestion::IngestConstantTable(LogicalOperator &op, double rows) {
	const uint64_t origin = AddOperator(op);
	// (with its input, when it has one)
	operators.back().opaque = !op.children.empty();
	auto step = MakeStep(cascades::StepKind::READ, "Read", origin, {}, HeaderOf(op));
	for (auto &column : step->output_header) {
		step->read.all_columns.push_back(column.name);
	}
	step->read.table = "constants";
	step->description = op.GetName();
	// Rows that are part of the plan: every node has them, and they are not split
	step->read.shared_storage = true;
	if (node_count > 1) {
		step->read.buckets_for_parallel_read = 1;
		step->read.buckets_for_replicated_read = 1;
	}
	cascades::ExpressionStatistics statistics;
	statistics.estimated_row_count = rows;
	statistics.max_row_count = rows;
	for (auto &column : step->output_header) {
		statistics.column_statistics[column.name].avg_bytes = column.default_width;
	}
	statistics.estimated_bytes_per_row = cascades::EstimateRowWidth(step->output_header, statistics.column_statistics);
	statistics.physical_read_bytes = rows * statistics.estimated_bytes_per_row;
	leaf_statistics[origin] = std::move(statistics);
	return Over(std::move(step), vector<Sub>());
}

Ingestion::Sub Ingestion::IngestFilter(LogicalOperator &op) {
	vector<Sub> inputs;
	inputs.push_back(IngestOperator(*op.children[0]));
	const uint64_t origin = AddOperator(op);
	auto step = MakeStep(cascades::StepKind::FILTER, "Filter", origin, inputs, HeaderOf(op));
	step->distribution_passthrough = true;

	auto &dag = step->expression.dag;
	DagBuilder builder(dag);
	for (auto &column : inputs[0].header) {
		builder.Input(column);
	}
	string text;
	vector<size_t> conjuncts;
	for (auto &expr : op.expressions) {
		conjuncts.push_back(builder.Add(*expr));
		text += (text.empty() ? "" : " AND ") + expr->ToString();
	}
	cascades::DagNode predicate;
	predicate.result_type = "BOOLEAN";
	if (conjuncts.empty()) {
		// (a filter that only drops columns)
		predicate.type = cascades::DagNodeType::COLUMN;
		predicate.constant = true;
		predicate.has_value = true;
		predicate.value = "true";
	} else {
		predicate.type = cascades::DagNodeType::FUNCTION;
		predicate.has_function = true;
		predicate.function = "and";
		predicate.children = conjuncts;
	}
	size_t predicate_node;
	if (conjuncts.size() == 1) {
		predicate_node = conjuncts[0];
	} else {
		predicate.name = "_n" + std::to_string(dag.nodes.size());
		dag.nodes.push_back(std::move(predicate));
		predicate_node = dag.nodes.size() - 1;
	}
	step->expression.filter_column = dag.nodes[predicate_node].name;
	for (auto &column : step->output_header) {
		builder.Output(builder.Input(column), column.name, column.type);
	}
	step->expression.has_nondeterministic = builder.has_nondeterministic;
	step->description = Shorten(text);

	auto &child = *op.children[0];
	if (op.has_estimated_cardinality && child.has_estimated_cardinality && child.estimated_cardinality > 0) {
		filter_selectivity[origin] = MinValue<double>(1.0, static_cast<double>(op.estimated_cardinality) /
		                                                       static_cast<double>(child.estimated_cardinality));
	}
	return Over(std::move(step), std::move(inputs));
}

Ingestion::Sub Ingestion::IngestProjection(LogicalOperator &op) {
	vector<Sub> inputs;
	inputs.push_back(IngestOperator(*op.children[0]));
	auto step = MakeStep(cascades::StepKind::EXPRESSION, "Expression", AddOperator(op), inputs, HeaderOf(op));
	step->distribution_passthrough = true;

	DagBuilder builder(step->expression.dag);
	for (auto &column : inputs[0].header) {
		builder.Input(column);
	}
	for (idx_t i = 0; i < op.expressions.size(); i++) {
		auto &column = step->output_header[i];
		builder.Output(builder.Add(*op.expressions[i]), column.name, column.type);
		SetDisplayName(column.name, *op.expressions[i]);
	}
	step->expression.has_nondeterministic = builder.has_nondeterministic;
	step->description = "Projection";
	return Over(std::move(step), std::move(inputs));
}

Ingestion::Sub Ingestion::AddKeyProjection(Sub step_input, SyntheticKind kind, LogicalOperator &op, idx_t side,
                                           vector<unique_ptr<Expression>> expressions) {
	uint64_t origin;
	auto &synthetic = AddSynthetic(kind, op, origin);
	synthetic.side = side;
	const auto table_index = input.optimizer.binder.GenerateTableIndex();

	cascades::Header header = step_input.header;
	for (idx_t i = 0; i < expressions.size(); i++) {
		ColumnBinding binding(table_index, ProjectionIndex(i));
		header.push_back(ColumnOf(binding, expressions[i]->GetReturnType()));
		synthetic.bindings.push_back(binding);
	}
	vector<Sub> inputs;
	inputs.push_back(std::move(step_input));
	auto step = MakeStep(cascades::StepKind::EXPRESSION, "Expression", origin, inputs, header);
	step->distribution_passthrough = true;
	step->description = kind == SyntheticKind::JOIN_KEY_PROJECTION ? "Join keys" : "Group keys";

	DagBuilder builder(step->expression.dag);
	for (auto &column : inputs[0].header) {
		builder.Output(builder.Input(column), column.name, column.type);
	}
	for (idx_t i = 0; i < expressions.size(); i++) {
		auto &column = header[inputs[0].header.size() + i];
		builder.Output(builder.Add(*expressions[i]), column.name, column.type);
		SetDisplayName(column.name, *expressions[i]);
	}
	step->expression.has_nondeterministic = builder.has_nondeterministic;
	// (the reference into `synthetics` is still good: nothing was added since)
	synthetic.expressions = std::move(expressions);
	return Over(std::move(step), std::move(inputs));
}

Ingestion::Sub Ingestion::IngestJoin(LogicalOperator &op) {
	vector<Sub> inputs;
	inputs.push_back(IngestOperator(*op.children[0]));
	inputs.push_back(IngestOperator(*op.children[1]));

	cascades::JoinInfo join;
	join.locality = "Unspecified";
	join.set_operation = "None";
	join.join_algorithms.push_back("hash");
	string text;
	bool computed_keys = false;
	if (op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
		join.join_kind = "CROSS";
		text = "CROSS";
	} else {
		auto &comparison_join = op.Cast<LogicalComparisonJoin>();
		switch (comparison_join.join_type) {
		case JoinType::INNER:
			join.join_kind = "INNER";
			join.strictness = "ALL";
			break;
		case JoinType::LEFT:
			join.join_kind = "LEFT";
			join.strictness = "ALL";
			break;
		case JoinType::RIGHT:
			join.join_kind = "RIGHT";
			join.strictness = "ALL";
			break;
		case JoinType::OUTER:
			join.join_kind = "FULL";
			join.strictness = "ALL";
			break;
		case JoinType::SEMI:
			join.join_kind = "LEFT";
			join.strictness = "SEMI";
			break;
		case JoinType::ANTI:
			join.join_kind = "LEFT";
			join.strictness = "ANTI";
			break;
		case JoinType::RIGHT_SEMI:
			join.join_kind = "RIGHT";
			join.strictness = "SEMI";
			break;
		case JoinType::RIGHT_ANTI:
			join.join_kind = "RIGHT";
			join.strictness = "ANTI";
			break;
		case JoinType::MARK:
			join.join_kind = "LEFT";
			join.strictness = "MARK";
			break;
		case JoinType::SINGLE:
			join.join_kind = "LEFT";
			join.strictness = "SINGLE";
			break;
		default:
			// (no join of an optimized plan)
			return IngestUnknownOver(op, std::move(inputs));
		}
		text = EnumUtil::ToString(comparison_join.join_type);

		// The keys of each side that are no plain columns, and the bindings the projection below gives them
		vector<unique_ptr<Expression>> computed[2];
		vector<idx_t> pending[2];
		string conditions;
		for (auto &condition : comparison_join.conditions) {
			cascades::JoinPredicate predicate;
			if (!condition.IsComparison()) {
				auto &expr = condition.GetJoinExpression();
				predicate.text = expr.ToString();
				predicate.op = "Unknown";
				join.has_nondeterministic = join.has_nondeterministic || expr.IsVolatile();
				conditions += (conditions.empty() ? "" : " AND ") + predicate.text;
				join.predicates.push_back(std::move(predicate));
				continue;
			}
			auto &left = condition.GetLHS();
			auto &right = condition.GetRHS();
			const auto type = condition.GetComparisonType();
			predicate.op = ComparisonOperator(type);
			predicate.text = left.ToString() + " " + predicate.op + " " + right.ToString();
			conditions += (conditions.empty() ? "" : " AND ") + predicate.text;
			join.has_nondeterministic = join.has_nondeterministic || left.IsVolatile() || right.IsVolatile();

			const bool equality =
			    type == ExpressionType::COMPARE_EQUAL || type == ExpressionType::COMPARE_NOT_DISTINCT_FROM;
			const bool plain = IsPlainColumn(left) && IsPlainColumn(right);
			if (!equality && !plain) {
				// Not a comparison of two columns, and no key: nothing reads its sides
				join.predicates.push_back(std::move(predicate));
				continue;
			}
			// A key is a column of its side. One that is computed gets a projection below the side; two of
			// different types are both cast to the type that holds the values of either.
			unique_ptr<Expression> sides[2];
			auto key_type = left.GetReturnType();
			if (left.GetReturnType() != right.GetReturnType()) {
				key_type = LogicalType::ForceMaxLogicalType(context, left.GetReturnType(), right.GetReturnType());
			}
			const Expression *originals[2] = {&left, &right};
			cascades::JoinSide *predicate_sides[2] = {&predicate.left, &predicate.right};
			for (idx_t side = 0; side < 2; side++) {
				auto &original = *originals[side];
				predicate_sides[side]->type = key_type.ToString();
				if (IsPlainColumn(original) && original.GetReturnType() == key_type) {
					predicate_sides[side]->column = PlainColumnName(original);
					continue;
				}
				auto key = original.Copy();
				if (key->GetReturnType() != key_type) {
					key = BoundCastExpression::AddCastToType(context, std::move(key), key_type);
				}
				computed[side].push_back(std::move(key));
				// (named once the projection has its table index)
				pending[side].push_back(join.predicates.size());
			}
			predicate.binary = true;
			predicate.left.from_left = true;
			predicate.right.from_right = true;
			predicate.types_equal = true;
			predicate.exact_equality = true;
			predicate.has_least_supertype = true;
			predicate.least_supertype = key_type.ToString();
			join.predicates.push_back(std::move(predicate));
		}
		for (idx_t side = 0; side < 2; side++) {
			if (computed[side].empty()) {
				continue;
			}
			computed_keys = true;
			const idx_t columns_below = inputs[side].header.size();
			inputs[side] = AddKeyProjection(std::move(inputs[side]), SyntheticKind::JOIN_KEY_PROJECTION, op, side,
			                                std::move(computed[side]));
			for (idx_t i = 0; i < pending[side].size(); i++) {
				auto &predicate = join.predicates[pending[side][i]];
				(side == 0 ? predicate.left : predicate.right).column = inputs[side].header[columns_below + i].name;
			}
		}
		text += conditions.empty() ? "" : " ON " + conditions;
	}
	// The left input may be split while every node has all of the right one: each row of the result then comes
	// from one left row
	join.can_split_left_input = join.join_kind == "LEFT" || join.join_kind == "CROSS" || join.join_kind == "INNER";
	if (op.has_estimated_cardinality) {
		join.result_rows_estimation = static_cast<double>(op.estimated_cardinality);
	}

	auto step = MakeStep(cascades::StepKind::JOIN, "Join", AddOperator(op), inputs, HeaderOf(op));
	step->name = "JoinLogical";
	if (!computed_keys && op.type != LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
		// What the condition reads of each input, for the rule that puts an aggregation below the join. A key
		// that is computed is no column of what the join reads in the plan of DuckDB: such a join says nothing.
		DagBuilder builder(join.dag);
		for (auto &input : inputs) {
			for (auto &column : input.header) {
				builder.Input(column);
			}
		}
		auto &conditions = op.Cast<LogicalComparisonJoin>().conditions;
		for (idx_t i = 0; i < conditions.size(); i++) {
			auto &predicate = join.predicates[i];
			if (!conditions[i].IsComparison()) {
				join.predicate_nodes.push_back(builder.Add(conditions[i].GetJoinExpression()));
				continue;
			}
			cascades::DagNode node;
			node.type = cascades::DagNodeType::FUNCTION;
			node.has_function = true;
			node.function = predicate.op;
			node.result_type = "BOOLEAN";
			node.children.push_back(builder.Add(conditions[i].GetLHS()));
			node.children.push_back(builder.Add(conditions[i].GetRHS()));
			node.name = "_n" + std::to_string(join.dag.nodes.size());
			join.dag.nodes.push_back(std::move(node));
			join.predicate_nodes.push_back(join.dag.nodes.size() - 1);
		}
		for (auto &column : step->output_header) {
			// (the column a MARK join adds is of neither input)
			for (auto &input : inputs) {
				if (cascades::FindColumn(input.header, column.name)) {
					join.dag.outputs.push_back(builder.Input(column));
					break;
				}
			}
		}
		join.has_condition_nodes = true;
	}
	for (auto &input : inputs) {
		cascades::Names names;
		for (auto &column : input.header) {
			names.push_back(column.name);
		}
		join_inputs[step->origin].push_back(std::move(names));
	}
	// What DuckDB linked the keys of the right side to: a scan below the left one that they filter
	if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN && op.Cast<LogicalComparisonJoin>().filter_pushdown) {
		auto &pushdown = *op.Cast<LogicalComparisonJoin>().filter_pushdown;
		for (auto &probe : pushdown.probe_info) {
			auto read = filtered_reads.find(probe.dynamic_filters.get());
			if (read == filtered_reads.end()) {
				continue;
			}
			for (auto &column : probe.columns) {
				if (column.join_filter_idx >= pushdown.join_condition.size() ||
				    pushdown.join_condition[column.join_filter_idx] >= join.predicates.size()) {
					continue;
				}
				auto &predicate = join.predicates[pushdown.join_condition[column.join_filter_idx]];
				if (!predicate.binary || predicate.op != "=" || !predicate.left.from_left ||
				    !predicate.right.from_right) {
					continue;
				}
				cascades::RuntimeFilterLink link;
				link.read_origin = read->second;
				link.probe_key = predicate.left.column;
				link.build_key = predicate.right.column;
				if (op.has_estimated_cardinality && op.children[0]->has_estimated_cardinality &&
				    op.children[0]->estimated_cardinality > 0) {
					link.planned_keeps =
					    MinValue<double>(1.0, static_cast<double>(op.estimated_cardinality) /
					                              static_cast<double>(op.children[0]->estimated_cardinality));
				}
				join.filter_links.push_back(std::move(link));
			}
		}
	}
	step->join = std::move(join);
	step->description = Shorten(text);
	return Over(std::move(step), std::move(inputs));
}

Ingestion::Sub Ingestion::IngestAggregate(LogicalOperator &op) {
	auto &aggregate = op.Cast<LogicalAggregate>();
	vector<Sub> inputs;
	inputs.push_back(IngestOperator(*op.children[0]));

	// The keys as columns of the input: a key that is computed gets a projection below
	vector<unique_ptr<Expression>> computed;
	vector<idx_t> computed_groups;
	vector<string> key_names(aggregate.groups.size());
	for (idx_t i = 0; i < aggregate.groups.size(); i++) {
		if (IsPlainColumn(*aggregate.groups[i])) {
			key_names[i] = PlainColumnName(*aggregate.groups[i]);
		} else {
			computed.push_back(aggregate.groups[i]->Copy());
			computed_groups.push_back(i);
		}
	}
	if (!computed.empty()) {
		const idx_t columns_below = inputs[0].header.size();
		inputs[0] =
		    AddKeyProjection(std::move(inputs[0]), SyntheticKind::GROUP_KEY_PROJECTION, op, 0, std::move(computed));
		for (idx_t i = 0; i < computed_groups.size(); i++) {
			key_names[computed_groups[i]] = inputs[0].header[columns_below + i].name;
		}
	}

	// What DuckDB returns: the groups, the aggregates and the GROUPING() values, each under a binding of its own.
	// The keys keep the names of the input through the aggregation, as the rules expect of a key.
	auto output_header = HeaderOf(op);
	for (idx_t i = 0; i < aggregate.groups.size(); i++) {
		if (IsPlainColumn(*aggregate.groups[i])) {
			SetDisplayName(output_header[i].name, *aggregate.groups[i]);
		} else if (display_names.count(key_names[i])) {
			display_names[output_header[i].name] = display_names[key_names[i]];
		}
	}
	for (idx_t i = 0; i < aggregate.expressions.size(); i++) {
		SetDisplayName(output_header[aggregate.groups.size() + i].name, *aggregate.expressions[i]);
	}
	cascades::Header aggregated_header;
	cascades::Names keys;
	for (idx_t i = 0; i < aggregate.groups.size(); i++) {
		if (std::find(keys.begin(), keys.end(), key_names[i]) != keys.end()) {
			continue;
		}
		keys.push_back(key_names[i]);
		auto column = output_header[i];
		column.name = key_names[i];
		aggregated_header.push_back(std::move(column));
	}
	for (idx_t i = aggregate.groups.size(); i < output_header.size(); i++) {
		aggregated_header.push_back(output_header[i]);
	}

	auto step = MakeStep(cascades::StepKind::AGGREGATING, "Aggregating", AddOperator(op), inputs, aggregated_header);
	aggregate_keys[step->origin] = key_names;
	auto &aggregation = step->aggregation;
	aggregation.keys = keys;
	aggregation.final = true;
	aggregation.no_pushdown = !aggregate.grouping_functions.empty() || keys.size() != aggregate.groups.size();
	string text;
	for (idx_t i = 0; i < aggregate.expressions.size(); i++) {
		auto &expr = *aggregate.expressions[i];
		cascades::AggregateFunction function;
		function.column = output_header[aggregate.groups.size() + i].name;
		function.result_type = expr.GetReturnType().ToString();
		CollectColumnNames(expr, function.arguments);
		function.size_of_data = 16;
		if (expr.GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE) {
			auto &bound = expr.Cast<BoundAggregateExpression>();
			function.function = bound.Function().GetName().GetIdentifierName();
			if (bound.Function().HasStateSizeCallback()) {
				AggregateStateInput state_input(bound.Function(), bound.BindInfo().get());
				function.size_of_data = static_cast<double>(bound.Function().GetStateSizeCallback()(state_input));
			}
			string why;
			if (!CanExportAggregate(bound, planning.allow_approx, why)) {
				aggregation.unsplittable = true;
			}
		} else {
			function.function = FunctionName(expr);
			aggregation.unsplittable = true;
		}
		function.state_type = "AggregateFunction(" + function.function + ")";
		text += (text.empty() ? "" : ", ") + expr.ToString();
		aggregation.aggregates.push_back(std::move(function));
	}
	if (aggregate.grouping_sets.size() > 1) {
		for (auto &grouping_set : aggregate.grouping_sets) {
			cascades::GroupingSet set;
			for (idx_t i = 0; i < aggregate.groups.size(); i++) {
				auto &target = grouping_set.count(ProjectionIndex(i)) ? set.used_keys : set.missing_keys;
				if (std::find(target.begin(), target.end(), key_names[i]) == target.end()) {
					target.push_back(key_names[i]);
				}
			}
			aggregation.grouping_sets.push_back(std::move(set));
		}
	}
	step->description = Shorten(text);
	auto aggregated = Over(std::move(step), std::move(inputs));
	if (aggregate.groups.empty()) {
		return aggregated;
	}

	// Above: the keys under the bindings DuckDB gives them
	uint64_t origin;
	AddSynthetic(SyntheticKind::AGGREGATE_RENAME, op, origin);
	vector<Sub> rename_inputs;
	rename_inputs.push_back(std::move(aggregated));
	auto rename = MakeStep(cascades::StepKind::EXPRESSION, "Expression", origin, rename_inputs, output_header);
	rename->distribution_passthrough = true;
	rename->description = "Group names";
	DagBuilder builder(rename->expression.dag);
	for (auto &column : rename_inputs[0].header) {
		builder.Input(column);
	}
	for (idx_t i = 0; i < output_header.size(); i++) {
		auto &column = output_header[i];
		cascades::HeaderColumn source = column;
		if (i < aggregate.groups.size()) {
			source.name = key_names[i];
		}
		builder.Output(builder.Input(source), column.name, column.type);
	}
	return Over(std::move(rename), std::move(rename_inputs));
}

Ingestion::Sub Ingestion::IngestOrder(LogicalOperator &op) {
	auto &order = op.Cast<LogicalOrder>();
	// The order becomes what is required of the input, by columns of the input: that takes plain columns, and
	// an operator that returns what its input does
	if (!AllPlain(order.orders) || order.orders.empty()) {
		return IngestUnknown(op);
	}
	vector<Sub> inputs;
	inputs.push_back(IngestOperator(*op.children[0]));
	auto step = MakeStep(cascades::StepKind::SORTING, "Sorting", AddOperator(op), inputs, inputs[0].header);
	for (auto &order_node : order.orders) {
		step->sorting.sort_description.push_back(SortColumnOf(order_node));
	}
	step->description = DescribeOrders(order.orders);
	auto sorted = Over(std::move(step), std::move(inputs));
	if (!order.HasProjectionMap()) {
		return sorted;
	}
	// An order that returns some of the columns it sorts: those are dropped above it
	uint64_t origin;
	AddSynthetic(SyntheticKind::ORDER_PROJECTION, op, origin);
	vector<Sub> projection_inputs;
	projection_inputs.push_back(std::move(sorted));
	auto projection = MakeStep(cascades::StepKind::EXPRESSION, "Expression", origin, projection_inputs, HeaderOf(op));
	projection->distribution_passthrough = true;
	projection->description = "Sorted columns";
	DagBuilder builder(projection->expression.dag);
	for (auto &column : projection_inputs[0].header) {
		builder.Input(column);
	}
	for (auto &column : projection->output_header) {
		builder.Output(builder.Input(column), column.name, column.type);
	}
	return Over(std::move(projection), std::move(projection_inputs));
}

Ingestion::Sub Ingestion::IngestTopN(LogicalOperator &op) {
	auto &top_n = op.Cast<LogicalTopN>();
	// (a limit of no rows would read as no limit)
	const idx_t limit = SaturatingAdd(top_n.limit, top_n.offset);
	if (!AllPlain(top_n.orders) || top_n.orders.empty() || limit == 0) {
		return IngestUnknown(op);
	}
	vector<Sub> inputs;
	inputs.push_back(IngestOperator(*op.children[0]));
	auto step = MakeStep(cascades::StepKind::SORTING, "Sorting", AddOperator(op), inputs, HeaderOf(op));
	for (auto &order_node : top_n.orders) {
		step->sorting.sort_description.push_back(SortColumnOf(order_node));
	}
	// The rows the sort keeps: the offset is skipped by the operator itself, after them
	step->sorting.limit = limit;
	step->description = DescribeOrders(top_n.orders);
	return Over(std::move(step), std::move(inputs));
}

Ingestion::Sub Ingestion::IngestLimit(LogicalOperator &op) {
	auto &limit = op.Cast<LogicalLimit>();
	const auto limit_type = limit.limit_val.Type();
	const auto offset_type = limit.offset_val.Type();
	const bool has_limit = limit_type == LimitNodeType::CONSTANT_VALUE;
	const bool has_offset = offset_type == LimitNodeType::CONSTANT_VALUE;
	if ((!has_limit && limit_type != LimitNodeType::UNSET) || (!has_offset && offset_type != LimitNodeType::UNSET) ||
	    (!has_limit && !has_offset)) {
		return IngestUnknown(op);
	}
	vector<Sub> inputs;
	inputs.push_back(IngestOperator(*op.children[0]));
	// A LIMIT asks its input for one node. A step between it and the read asks the read for the nodes as well;
	// right above the read nothing does, and the nodes would never be considered for it.
	if (inputs[0].plan.step && inputs[0].plan.step->kind == cascades::StepKind::READ) {
		std::const_pointer_cast<cascades::Step>(inputs[0].plan.step)->read.parallel_for_one_node = true;
	}
	auto step = MakeStep(has_limit ? cascades::StepKind::LIMIT : cascades::StepKind::OFFSET,
	                     has_limit ? "Limit" : "Offset", AddOperator(op), inputs, HeaderOf(op));
	step->limit.limit = has_limit ? limit.limit_val.GetConstantValue() : 0;
	step->limit.offset = has_offset ? limit.offset_val.GetConstantValue() : 0;
	return Over(std::move(step), std::move(inputs));
}

Ingestion::Sub Ingestion::IngestDistinct(LogicalOperator &op) {
	auto &distinct = op.Cast<LogicalDistinct>();
	bool plain = distinct.distinct_type == DistinctType::DISTINCT;
	for (auto &target : distinct.distinct_targets) {
		plain = plain && IsPlainColumn(*target);
	}
	if (!plain) {
		return IngestUnknown(op);
	}
	vector<Sub> inputs;
	inputs.push_back(IngestOperator(*op.children[0]));
	auto step = MakeStep(cascades::StepKind::DISTINCT, "Distinct", AddOperator(op), inputs, HeaderOf(op));
	for (auto &target : distinct.distinct_targets) {
		auto name = PlainColumnName(*target);
		if (std::find(step->distinct.columns.begin(), step->distinct.columns.end(), name) ==
		    step->distinct.columns.end()) {
			step->distinct.columns.push_back(std::move(name));
		}
	}
	return Over(std::move(step), std::move(inputs));
}

Ingestion::Sub Ingestion::IngestWindow(LogicalOperator &op) {
	vector<Sub> inputs;
	inputs.push_back(IngestOperator(*op.children[0]));
	auto step = MakeStep(cascades::StepKind::WINDOW, "Window", AddOperator(op), inputs, HeaderOf(op));
	auto &window = step->window;

	// The rows are split by the partition keys only when every window of the operator has the same ones, as
	// plain columns
	bool same_partitions = true;
	cascades::Names partitions;
	string text;
	const idx_t columns_below = inputs[0].header.size();
	for (idx_t i = 0; i < op.expressions.size(); i++) {
		auto &expr = *op.expressions[i];
		cascades::WindowFunction function;
		function.column = step->output_header[columns_below + i].name;
		function.function = StringUtil::Lower(ExpressionTypeToString(expr.GetExpressionType()));
		text += (text.empty() ? "" : ", ") + expr.ToString();
		if (expr.GetExpressionClass() != ExpressionClass::BOUND_WINDOW) {
			same_partitions = false;
			window.functions.push_back(std::move(function));
			continue;
		}
		auto &bound = expr.Cast<BoundWindowExpression>();
		for (auto &child : bound.GetChildren()) {
			CollectColumnNames(*child, function.arguments);
		}
		window.functions.push_back(std::move(function));

		cascades::Names keys;
		bool plain = true;
		for (auto &partition : bound.Partitions()) {
			plain = plain && IsPlainColumn(*partition);
			if (plain) {
				keys.push_back(PlainColumnName(*partition));
			}
		}
		if (!plain || (i > 0 && keys != partitions)) {
			same_partitions = false;
		}
		if (i == 0) {
			partitions = keys;
			// The order the optimizer's window reads its input in; DuckDB's sorts for itself, so this only shapes
			// the plan and its cost. That of the first window stands for all.
			for (auto &order_node : bound.OrderBy()) {
				if (IsPlainColumn(*order_node.expression)) {
					window.order_by.push_back(SortColumnOf(order_node));
				}
			}
		}
	}
	if (same_partitions) {
		for (auto &key : partitions) {
			window.partition_by.push_back(cascades::SortColumn(key));
		}
	}
	window.full_sort_description = window.partition_by;
	for (auto &column : window.order_by) {
		bool known = false;
		for (auto &sorted : window.full_sort_description) {
			known = known || sorted.column == column.column;
		}
		if (!known) {
			window.full_sort_description.push_back(column);
		}
	}
	step->description = Shorten(text);
	return Over(std::move(step), std::move(inputs));
}

//! Whether values of the type, or of a type inside it, compare by a collation: two that are equal then may differ in
//! their bytes, and hash differently
static bool HasCollation(const LogicalType &type) {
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

Ingestion::Sub Ingestion::IngestSetOperation(LogicalOperator &op) {
	auto &set_operation = op.Cast<LogicalSetOperation>();
	vector<Sub> inputs;
	for (auto &child : op.children) {
		inputs.push_back(IngestOperator(*child));
	}
	auto header = HeaderOf(op);
	if (op.type != LogicalOperatorType::LOGICAL_UNION) {
		auto step =
		    MakeStep(cascades::StepKind::INTERSECT_OR_EXCEPT, "IntersectOrExcept", AddOperator(op), inputs, header);
		step->set_operator = string(op.type == LogicalOperatorType::LOGICAL_EXCEPT ? "EXCEPT" : "INTERSECT") +
		                     (set_operation.setop_all ? "_ALL" : "_DISTINCT");
		step->description = step->set_operator;
		// Equal rows of two inputs are on one node when both are split by the hash of all their columns: only when
		// a column is of one type in every input, and equal values of it are the same bytes
		step->rows_hash_alike = !op.types.empty();
		for (auto &child : op.children) {
			step->rows_hash_alike = step->rows_hash_alike && child->types == op.types;
		}
		for (auto &type : op.types) {
			step->rows_hash_alike = step->rows_hash_alike && !HasCollation(type);
		}
		return Over(std::move(step), std::move(inputs));
	}
	if (set_operation.setop_all) {
		auto step = MakeStep(cascades::StepKind::UNION, "Union", AddOperator(op), inputs, header);
		step->narrowing_allowed = true;
		return Over(std::move(step), std::move(inputs));
	}
	// A UNION is the DISTINCT of a UNION ALL
	uint64_t origin;
	AddSynthetic(SyntheticKind::DISTINCT_UNION, op, origin);
	auto union_step = MakeStep(cascades::StepKind::UNION, "Union", origin, inputs, header);
	union_step->narrowing_allowed = true;
	vector<Sub> distinct_inputs;
	distinct_inputs.push_back(Over(std::move(union_step), std::move(inputs)));
	auto step = MakeStep(cascades::StepKind::DISTINCT, "Distinct", AddOperator(op), distinct_inputs, header);
	for (auto &column : header) {
		step->distinct.columns.push_back(column.name);
	}
	step->description = "UNION";
	return Over(std::move(step), std::move(distinct_inputs));
}

Ingestion::Sub Ingestion::IngestMaterializedCte(LogicalOperator &op) {
	auto &cte = op.Cast<LogicalMaterializedCTE>();
	// The body is a plan of its own; its readers are leaves of the plan around it
	auto body = IngestOperator(*op.children[0]);
	IngestedPlan plan;
	plan.name = "cte " + cte.ctename.GetIdentifierName();
	cte_names[cte.table_index.index] = cte.ctename.GetIdentifierName();
	plan.plan = std::move(body.plan);
	plan.cte_index = cte.table_index;
	plan.cte = &op;
	plan.is_cte = true;
	plans.push_back(std::move(plan));
	return IngestOperator(*op.children[1]);
}

} // namespace skein
