// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/cascades/ir.hpp"

#include "skein/cascades/json.hpp"
#include "skein/cascades/statistics.hpp"

namespace skein {
namespace cascades {

size_t ActionsDag::FindInOutputs(const string &name) const {
	for (size_t output : outputs) {
		if (nodes[output].name == name) {
			return output;
		}
	}
	return nodes.size();
}

bool ActionsDag::HasNondeterministic() const {
	for (auto &node : nodes) {
		if (node.type == DagNodeType::FUNCTION && !node.deterministic_in_query) {
			return true;
		}
	}
	return false;
}

const char *StepKindName(StepKind kind) {
	switch (kind) {
	case StepKind::JOIN:
		return "Join";
	case StepKind::READ:
		return "Read";
	case StepKind::FILTER:
		return "Filter";
	case StepKind::EXPRESSION:
		return "Expression";
	case StepKind::AGGREGATING:
		return "Aggregating";
	case StepKind::MERGING_AGGREGATED:
		return "MergingAggregated";
	case StepKind::SORTING:
		return "Sorting";
	case StepKind::DISTINCT:
		return "Distinct";
	case StepKind::WINDOW:
		return "Window";
	case StepKind::UNION:
		return "Union";
	case StepKind::LIMIT:
		return "Limit";
	case StepKind::OFFSET:
		return "Offset";
	case StepKind::ROLLUP:
		return "Rollup";
	case StepKind::CUBE:
		return "Cube";
	case StepKind::INTERSECT_OR_EXCEPT:
		return "IntersectOrExcept";
	case StepKind::EXCHANGE:
		return "Exchange";
	case StepKind::OTHER:
		break;
	}
	return "Other";
}

namespace {

Error FormatError(const string &message) {
	return Error(ErrorKind::BAD_ARGUMENTS, "case file: " + message);
}

StepKind StepKindFromName(const string &name) {
	static const StepKind KINDS[] = {StepKind::JOIN,       StepKind::READ,        StepKind::FILTER,
	                                 StepKind::EXPRESSION, StepKind::AGGREGATING, StepKind::MERGING_AGGREGATED,
	                                 StepKind::SORTING,    StepKind::DISTINCT,    StepKind::WINDOW,
	                                 StepKind::UNION,      StepKind::LIMIT,       StepKind::OFFSET,
	                                 StepKind::ROLLUP,     StepKind::CUBE,        StepKind::INTERSECT_OR_EXCEPT,
	                                 StepKind::EXCHANGE,   StepKind::OTHER};
	for (auto kind : KINDS) {
		if (name == StepKindName(kind)) {
			return kind;
		}
	}
	throw FormatError("unknown step kind '" + name + "'");
}

Names NamesFromJson(const JsonValue &json) {
	Names result;
	for (auto &name : json.AsArray()) {
		result.push_back(name.AsString());
	}
	return result;
}

DagNodeType DagNodeTypeFromName(const string &name) {
	if (name == "INPUT") {
		return DagNodeType::INPUT;
	}
	if (name == "COLUMN") {
		return DagNodeType::COLUMN;
	}
	if (name == "ALIAS") {
		return DagNodeType::ALIAS;
	}
	if (name == "ARRAY_JOIN") {
		return DagNodeType::ARRAY_JOIN;
	}
	if (name == "FUNCTION") {
		return DagNodeType::FUNCTION;
	}
	if (name == "PLACEHOLDER") {
		return DagNodeType::PLACEHOLDER;
	}
	throw FormatError("unknown node type '" + name + "'");
}

ActionsDag DagFromJson(const JsonValue &json) {
	ActionsDag dag;
	auto &nodes = json.At("nodes").AsArray();
	for (auto &node_json : nodes) {
		DagNode node;
		if (node_json.At("id").AsUInt64() != dag.nodes.size()) {
			throw FormatError("the nodes of a dag are not in the order of their ids");
		}
		node.type = DagNodeTypeFromName(node_json.At("type").AsString());
		node.name = node_json.At("name").AsString();
		node.result_type = node_json.At("result_type").AsString();
		auto &function = node_json.At("function");
		if (!function.IsNull()) {
			node.has_function = true;
			node.function = function.AsString();
		}
		auto &deterministic = node_json.At("deterministic_in_query");
		node.deterministic_in_query = deterministic.IsNull() || deterministic.AsBool();
		node.constant = node_json.At("constant").AsBool();
		auto &value = node_json.At("value");
		if (!value.IsNull()) {
			node.has_value = true;
			node.value = value.AsString();
		}
		for (auto &child : node_json.At("children").AsArray()) {
			size_t index = static_cast<size_t>(child.AsUInt64());
			if (index >= nodes.size()) {
				throw FormatError("a dag node has a child that is not there");
			}
			node.children.push_back(index);
		}
		dag.nodes.push_back(std::move(node));
	}
	for (auto &index : json.At("inputs").AsArray()) {
		dag.inputs.push_back(static_cast<size_t>(index.AsUInt64()));
	}
	for (auto &index : json.At("outputs").AsArray()) {
		dag.outputs.push_back(static_cast<size_t>(index.AsUInt64()));
	}
	for (auto &list : {dag.inputs, dag.outputs}) {
		for (size_t index : list) {
			if (index >= dag.nodes.size()) {
				throw FormatError("a dag lists a node that is not there");
			}
		}
	}
	return dag;
}

//! The node of the dag that a predicate is, printed as "<name of the node>: {<source relations>}"
bool FindConditionNode(const ActionsDag &dag, const string &text, size_t &node) {
	auto end = text.rfind(": {");
	if (end == string::npos) {
		return false;
	}
	bool found = false;
	for (size_t i = 0; i < dag.nodes.size(); i++) {
		if (dag.nodes[i].name.size() != end || text.compare(0, end, dag.nodes[i].name) != 0) {
			continue;
		}
		// (of nodes with one name, the one that is not an input: an input is named as what computes it only
		// when that is itself)
		if (!found || (dag.nodes[node].type == DagNodeType::INPUT && dag.nodes[i].type != DagNodeType::INPUT)) {
			node = i;
			found = true;
		}
	}
	return found;
}

void ResolveConditionNodes(JoinInfo &join) {
	join.predicate_nodes.clear();
	join.residual_nodes.clear();
	join.has_condition_nodes = false;
	for (auto &predicate : join.predicates) {
		size_t node = 0;
		if (!FindConditionNode(join.dag, predicate.text, node)) {
			join.predicate_nodes.clear();
			return;
		}
		join.predicate_nodes.push_back(node);
	}
	for (auto &text : join.residual_filter) {
		size_t node = 0;
		if (!FindConditionNode(join.dag, text, node)) {
			join.predicate_nodes.clear();
			join.residual_nodes.clear();
			return;
		}
		join.residual_nodes.push_back(node);
	}
	join.has_condition_nodes = true;
}

JoinSide JoinSideFromJson(const JsonValue &json) {
	JoinSide side;
	side.column = json.At("column").AsString();
	side.type = json.At("type").AsString();
	side.from_left = json.At("from_left").AsBool();
	side.from_right = json.At("from_right").AsBool();
	return side;
}

void JoinFromJson(const JsonValue &json, JoinInfo &join) {
	join.join_kind = json.At("join_kind").AsString();
	join.strictness = json.At("strictness").AsString();
	join.locality = json.At("locality").AsString();
	join.set_operation = json.At("set_operation").AsString();
	join.can_split_left_input = json.At("can_split_left_input").AsBool();
	for (auto &predicate_json : json.At("predicates").AsArray()) {
		JoinPredicate predicate;
		predicate.text = predicate_json.At("text").AsString();
		predicate.op = predicate_json.At("op").AsString();
		if (predicate_json.Has("left")) {
			predicate.binary = true;
			predicate.left = JoinSideFromJson(predicate_json.At("left"));
			predicate.right = JoinSideFromJson(predicate_json.At("right"));
			predicate.types_equal = predicate_json.At("types_equal").AsBool();
			predicate.exact_equality = predicate_json.At("exact_equality").AsBool();
			auto &supertype = predicate_json.At("least_supertype");
			if (!supertype.IsNull()) {
				predicate.has_least_supertype = true;
				predicate.least_supertype = supertype.AsString();
			}
		}
		join.predicates.push_back(std::move(predicate));
	}
	join.residual_filter = NamesFromJson(json.At("residual_filter"));
	join.join_any_take_last_row = json.At("join_any_take_last_row").AsBool();
	join.join_algorithms = NamesFromJson(json.At("join_algorithms"));
	join.allows_hash_family = json.At("allows_hash_family").AsBool();
	join.has_nondeterministic = json.At("has_nondeterministic").AsBool();
	auto &estimation = json.At("result_rows_estimation");
	if (!estimation.IsNull()) {
		join.result_rows_estimation = estimation.AsDouble();
	}
	join.dag = DagFromJson(json.At("dag"));
	ResolveConditionNodes(join);
}

void AggregationFromJson(const JsonValue &json, bool merging, AggregationInfo &aggregation) {
	aggregation.keys = NamesFromJson(json.At("keys"));
	for (auto &aggregate_json : json.At("aggregates").AsArray()) {
		AggregateFunction aggregate;
		aggregate.column = aggregate_json.At("column").AsString();
		aggregate.function = aggregate_json.At("function").AsString();
		aggregate.parameters = NamesFromJson(aggregate_json.At("parameters"));
		aggregate.arguments = NamesFromJson(aggregate_json.At("arguments"));
		aggregate.state_type = aggregate_json.At("state_type").AsString();
		aggregate.result_type = aggregate_json.At("result_type").AsString();
		aggregate.size_of_data = aggregate_json.At("size_of_data").AsDouble();
		aggregation.aggregates.push_back(std::move(aggregate));
	}
	aggregation.overflow_row = json.At("overflow_row").AsBool();
	aggregation.max_rows_to_group_by = json.At("max_rows_to_group_by").AsUInt64();
	aggregation.only_merge = json.At("only_merge").AsBool();
	aggregation.final = json.At("final").AsBool();
	for (auto &set_json : json.At("grouping_sets").AsArray()) {
		GroupingSet grouping_set;
		grouping_set.used_keys = NamesFromJson(set_json.At("used_keys"));
		grouping_set.missing_keys = NamesFromJson(set_json.At("missing_keys"));
		aggregation.grouping_sets.push_back(std::move(grouping_set));
	}
	aggregation.bucket_order = json.At("bucket_order").AsBool();
	// (optional)
	auto unsplittable = json.Find("unsplittable");
	aggregation.unsplittable = unsplittable && unsplittable->AsBool();
	auto no_pushdown = json.Find("no_pushdown");
	aggregation.no_pushdown = no_pushdown && no_pushdown->AsBool();
	if (merging) {
		aggregation.memory_efficient = json.At("memory_efficient").AsBool();
		aggregation.memory_bound_merging_will_be_used = json.At("memory_bound_merging_will_be_used").AsBool();
	} else {
		aggregation.group_by_use_nulls = json.At("group_by_use_nulls").AsBool();
		aggregation.in_order = json.At("in_order").AsBool();
		aggregation.explicit_sorting_required = json.At("explicit_sorting_required").AsBool();
		aggregation.using_memory_bound_merging = json.At("using_memory_bound_merging").AsBool();
	}
}

Optional<uint64_t> OptionalUInt64(const JsonValue &json) {
	if (json.IsNull()) {
		return Optional<uint64_t>();
	}
	return Optional<uint64_t>(json.AsUInt64());
}

} // namespace

SortDescription SortDescriptionFromJson(const JsonValue &json) {
	SortDescription result;
	for (auto &column_json : json.AsArray()) {
		SortColumn column;
		column.column = column_json.At("column").AsString();
		column.direction = static_cast<int>(column_json.At("direction").AsInt64());
		column.nulls_direction = static_cast<int>(column_json.At("nulls_direction").AsInt64());
		auto &collation = column_json.At("collation");
		if (!collation.IsNull()) {
			column.has_collation = true;
			column.collation = collation.AsString();
		}
		column.with_fill = column_json.At("with_fill").AsBool();
		result.push_back(std::move(column));
	}
	return result;
}

Header HeaderFromJson(const JsonValue &json) {
	Header header;
	for (auto &column_json : json.AsArray()) {
		HeaderColumn column;
		column.name = column_json.At("name").AsString();
		column.type = column_json.At("type").AsString();
		column.default_width = column_json.At("default_width").AsDouble();
		column.width_known = column_json.At("width_known").AsBool();
		column.breaks_hash_sharding = column_json.At("breaks_hash_sharding").AsBool();
		header.push_back(std::move(column));
	}
	return header;
}

ExchangeInfo ExchangeFromJson(const string &name, const JsonValue &json) {
	ExchangeInfo exchange;
	if (name == "BroadcastExchange") {
		exchange.kind = ExchangeKind::BROADCAST;
	} else if (name == "ShuffleExchange") {
		exchange.kind = ExchangeKind::SHUFFLE;
	} else if (name == "GatherExchange") {
		exchange.kind = ExchangeKind::GATHER;
	} else if (name == "ScatterExchange") {
		exchange.kind = ExchangeKind::SCATTER;
	} else {
		throw FormatError("unknown exchange '" + name + "'");
	}
	exchange.source_buckets = json.At("source_buckets").AsUInt64();
	exchange.result_buckets = json.At("result_buckets").AsUInt64();
	exchange.keys = NamesFromJson(json.At("keys"));
	auto &maintain_sort = json.At("maintain_sort");
	if (!maintain_sort.IsNull()) {
		exchange.maintains_sort = true;
		exchange.maintain_sort = SortDescriptionFromJson(maintain_sort);
	}
	return exchange;
}

Step StepFromJson(const JsonValue &json) {
	Step step;
	step.kind = StepKindFromName(json.At("kind").AsString());
	step.name = json.At("name").AsString();
	step.serialization_name = json.At("serialization_name").AsString();
	step.description = json.At("description").AsString();
	for (auto &header : json.At("input_headers").AsArray()) {
		step.input_headers.push_back(HeaderFromJson(header));
	}
	auto &output_header = json.At("output_header");
	if (!output_header.IsNull()) {
		step.has_output_header = true;
		step.output_header = HeaderFromJson(output_header);
	}
	step.distribution_passthrough = json.At("distribution_passthrough").AsBool();

	switch (step.kind) {
	case StepKind::JOIN:
		JoinFromJson(json, step.join);
		break;
	case StepKind::READ:
		step.read.database = json.At("database").AsString();
		step.read.table = json.At("table").AsString();
		step.read.all_columns = NamesFromJson(json.At("all_columns"));
		step.read.shared_storage = json.At("shared_storage").AsBool();
		step.read.buckets_for_parallel_read = OptionalUInt64(json.At("buckets_for_parallel_read"));
		step.read.buckets_for_replicated_read = OptionalUInt64(json.At("buckets_for_replicated_read"));
		break;
	case StepKind::FILTER:
		step.expression.filter_column = json.At("filter_column").AsString();
		step.expression.has_nondeterministic = json.At("has_nondeterministic").AsBool();
		step.expression.dag = DagFromJson(json.At("dag"));
		break;
	case StepKind::EXPRESSION:
		step.expression.has_nondeterministic = json.At("has_nondeterministic").AsBool();
		step.expression.dag = DagFromJson(json.At("dag"));
		break;
	case StepKind::AGGREGATING:
		AggregationFromJson(json, false, step.aggregation);
		break;
	case StepKind::MERGING_AGGREGATED:
		AggregationFromJson(json, true, step.aggregation);
		break;
	case StepKind::SORTING:
		step.sorting.sort_type = json.At("sort_type").AsString();
		step.sorting.sort_description = SortDescriptionFromJson(json.At("sort_description"));
		step.sorting.limit = json.At("limit").AsUInt64();
		step.sorting.partition_by = SortDescriptionFromJson(json.At("partition_by"));
		step.sorting.partial_top_n = json.At("partial_top_n").AsBool();
		step.sorting.window_sorting = json.At("window_sorting").AsBool();
		break;
	case StepKind::DISTINCT:
		step.distinct.columns = NamesFromJson(json.At("columns"));
		step.distinct.preliminary = json.At("preliminary").AsBool();
		step.distinct.preserves_input_order = json.At("preserves_input_order").AsBool();
		step.distinct.deduplication_skipped = json.At("deduplication_skipped").AsBool();
		step.distinct.max_rows = json.At("max_rows").AsUInt64();
		step.distinct.max_bytes = json.At("max_bytes").AsUInt64();
		break;
	case StepKind::WINDOW:
		step.window.partition_by = SortDescriptionFromJson(json.At("partition_by"));
		step.window.order_by = SortDescriptionFromJson(json.At("order_by"));
		step.window.full_sort_description = SortDescriptionFromJson(json.At("full_sort_description"));
		step.window.frame = json.At("frame").AsString();
		step.window.streams_fan_out = json.At("streams_fan_out").AsBool();
		for (auto &function_json : json.At("functions").AsArray()) {
			WindowFunction function;
			function.column = function_json.At("column").AsString();
			function.function = function_json.At("function").AsString();
			function.arguments = NamesFromJson(function_json.At("arguments"));
			step.window.functions.push_back(std::move(function));
		}
		break;
	case StepKind::UNION:
		step.narrowing_allowed = json.At("narrowing_allowed").AsBool();
		break;
	case StepKind::LIMIT:
		step.limit.limit = json.At("limit").AsUInt64();
		step.limit.offset = json.At("offset").AsUInt64();
		break;
	case StepKind::OFFSET:
		step.limit.offset = json.At("offset").AsUInt64();
		break;
	case StepKind::ROLLUP:
	case StepKind::CUBE:
		step.keys = NamesFromJson(json.At("keys"));
		break;
	case StepKind::INTERSECT_OR_EXCEPT:
		step.set_operator = json.At("operator").AsString();
		break;
	case StepKind::EXCHANGE:
		step.exchange = ExchangeFromJson(step.name, json.At("exchange"));
		break;
	case StepKind::OTHER:
		break;
	}
	return step;
}

} // namespace cascades
} // namespace skein
