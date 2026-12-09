// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/cascades/dump.hpp"

#include "skein/cascades/optimizer.hpp"
#include "skein/cascades/rule.hpp"

namespace skein {
namespace cascades {

// The JSON of test/cascades/FORMAT.md, field for field

namespace {

void WriteColumnSets(JsonWriter &json, const DistributionColumns &columns) {
	json.BeginArray();
	for (auto &column_set : columns) {
		json.Strings(Names(column_set.begin(), column_set.end()));
	}
	json.EndArray();
}

void WriteHeader(JsonWriter &json, const Header &header) {
	json.BeginArray();
	for (auto &column : header) {
		json.BeginObject();
		json.Key("name");
		json.String(column.name);
		json.Key("type");
		json.String(column.type);
		json.Key("default_width");
		json.Number(column.default_width);
		json.Key("width_known");
		json.Boolean(column.width_known);
		json.Key("breaks_hash_sharding");
		json.Boolean(column.breaks_hash_sharding);
		json.EndObject();
	}
	json.EndArray();
}

void WriteHeaderNames(JsonWriter &json, const Step &step) {
	json.BeginArray();
	if (step.has_output_header) {
		for (auto &column : step.output_header) {
			json.String(column.name);
		}
	}
	json.EndArray();
}

const char *DagNodeTypeName(DagNodeType type) {
	switch (type) {
	case DagNodeType::INPUT:
		return "INPUT";
	case DagNodeType::COLUMN:
		return "COLUMN";
	case DagNodeType::ALIAS:
		return "ALIAS";
	case DagNodeType::ARRAY_JOIN:
		return "ARRAY_JOIN";
	case DagNodeType::FUNCTION:
		return "FUNCTION";
	case DagNodeType::PLACEHOLDER:
		break;
	}
	return "PLACEHOLDER";
}

void WriteDag(JsonWriter &json, const ActionsDag &dag) {
	json.BeginObject();
	json.Key("nodes");
	json.BeginArray();
	for (size_t id = 0; id < dag.nodes.size(); id++) {
		auto &node = dag.nodes[id];
		json.BeginObject();
		json.Key("id");
		json.Integer(id);
		json.Key("type");
		json.String(DagNodeTypeName(node.type));
		json.Key("name");
		json.String(node.name);
		json.Key("result_type");
		json.String(node.result_type);
		json.Key("function");
		if (node.has_function) {
			json.String(node.function);
		} else {
			json.Null();
		}
		json.Key("deterministic_in_query");
		if (node.has_function) {
			json.Boolean(node.deterministic_in_query);
		} else {
			json.Null();
		}
		json.Key("constant");
		json.Boolean(node.constant);
		json.Key("value");
		if (node.has_value) {
			json.String(node.value);
		} else {
			json.Null();
		}
		json.Key("children");
		json.BeginArray();
		for (size_t child : node.children) {
			json.Integer(child);
		}
		json.EndArray();
		json.EndObject();
	}
	json.EndArray();
	json.Key("inputs");
	json.BeginArray();
	for (size_t node : dag.inputs) {
		json.Integer(node);
	}
	json.EndArray();
	json.Key("outputs");
	json.BeginArray();
	for (size_t node : dag.outputs) {
		json.Integer(node);
	}
	json.EndArray();
	json.EndObject();
}

//! How each output of the expressions maps to the input, as the rules see it
void WriteOutputNameTranslation(JsonWriter &json, const ActionsDag &dag) {
	json.BeginArray();
	NameSet seen;
	for (size_t output : dag.outputs) {
		auto &name = dag.nodes[output].name;
		if (!seen.insert(name).second) {
			continue;
		}
		string input_name;
		auto translated = ClassifyOutputName(dag, name, input_name);
		json.BeginObject();
		json.Key("name");
		json.String(name);
		json.Key("class");
		switch (translated) {
		case TranslatedName::TRACED:
			json.String("traced");
			break;
		case TranslatedName::PASSTHROUGH:
			json.String("passthrough");
			break;
		case TranslatedName::COMPUTED:
			json.String("computed");
			break;
		}
		json.Key("input");
		if (translated == TranslatedName::TRACED) {
			json.String(input_name);
		} else {
			json.Null();
		}
		json.EndObject();
	}
	json.EndArray();
}

void WritePredicateTree(JsonWriter &json, const ActionsDag &dag, size_t index) {
	// Not recursive: a predicate of a thousand conjuncts is a chain as deep
	struct Frame {
		size_t node;
		size_t next_child;
	};
	vector<Frame> stack;
	stack.push_back({index, 0});
	while (!stack.empty()) {
		auto &frame = stack.back();
		auto &node = dag.nodes[frame.node];
		if (frame.next_child == 0) {
			json.BeginObject();
			json.Key("type");
			json.String(DagNodeTypeName(node.type));
			json.Key("name");
			json.String(node.name);
			json.Key("function");
			if (node.has_function) {
				json.String(node.function);
			} else {
				json.Null();
			}
			json.Key("constant");
			json.Boolean(node.constant);
			json.Key("children");
			json.BeginArray();
		}
		if (frame.next_child < node.children.size()) {
			size_t child = node.children[frame.next_child];
			frame.next_child++;
			stack.push_back({child, 0});
			continue;
		}
		json.EndArray();
		json.EndObject();
		stack.pop_back();
	}
}

void WriteAggregation(JsonWriter &json, const AggregationInfo &aggregation) {
	json.Key("keys");
	json.Strings(aggregation.keys);
	json.Key("aggregates");
	json.BeginArray();
	for (auto &aggregate : aggregation.aggregates) {
		json.BeginObject();
		json.Key("column");
		json.String(aggregate.column);
		json.Key("function");
		json.String(aggregate.function);
		json.Key("parameters");
		json.Strings(aggregate.parameters);
		json.Key("arguments");
		json.Strings(aggregate.arguments);
		json.Key("state_type");
		json.String(aggregate.state_type);
		json.Key("result_type");
		json.String(aggregate.result_type);
		json.Key("size_of_data");
		json.Number(aggregate.size_of_data);
		json.EndObject();
	}
	json.EndArray();
	json.Key("overflow_row");
	json.Boolean(aggregation.overflow_row);
	json.Key("max_rows_to_group_by");
	json.Integer(aggregation.max_rows_to_group_by);
	json.Key("only_merge");
	json.Boolean(aggregation.only_merge);
	json.Key("final");
	json.Boolean(aggregation.final);
	// (written only when set, so that a step of a case file is written as it was read)
	if (aggregation.unsplittable) {
		json.Key("unsplittable");
		json.Boolean(true);
	}
	if (aggregation.no_pushdown) {
		json.Key("no_pushdown");
		json.Boolean(true);
	}
	json.Key("grouping_sets");
	json.BeginArray();
	for (auto &grouping_set : aggregation.grouping_sets) {
		json.BeginObject();
		json.Key("used_keys");
		json.Strings(grouping_set.used_keys);
		json.Key("missing_keys");
		json.Strings(grouping_set.missing_keys);
		json.EndObject();
	}
	json.EndArray();
}

void WriteJoinSide(JsonWriter &json, const JoinSide &side) {
	json.BeginObject();
	json.Key("column");
	json.String(side.column);
	json.Key("type");
	json.String(side.type);
	json.Key("from_left");
	json.Boolean(side.from_left);
	json.Key("from_right");
	json.Boolean(side.from_right);
	json.EndObject();
}

void WriteJoin(JsonWriter &json, const JoinInfo &join) {
	json.Key("join_kind");
	json.String(join.join_kind);
	json.Key("strictness");
	json.String(join.strictness);
	json.Key("locality");
	json.String(join.locality);
	json.Key("set_operation");
	json.String(join.set_operation);
	json.Key("can_split_left_input");
	json.Boolean(join.can_split_left_input);
	json.Key("predicates");
	json.BeginArray();
	for (auto &predicate : join.predicates) {
		json.BeginObject();
		json.Key("text");
		json.String(predicate.text);
		json.Key("op");
		json.String(predicate.op);
		if (predicate.binary) {
			json.Key("left");
			WriteJoinSide(json, predicate.left);
			json.Key("right");
			WriteJoinSide(json, predicate.right);
			json.Key("types_equal");
			json.Boolean(predicate.types_equal);
			json.Key("exact_equality");
			json.Boolean(predicate.exact_equality);
			json.Key("least_supertype");
			if (predicate.has_least_supertype) {
				json.String(predicate.least_supertype);
			} else {
				json.Null();
			}
		}
		json.EndObject();
	}
	json.EndArray();
	json.Key("residual_filter");
	json.Strings(join.residual_filter);
	json.Key("join_any_take_last_row");
	json.Boolean(join.join_any_take_last_row);
	json.Key("join_algorithms");
	json.Strings(join.join_algorithms);
	json.Key("allows_hash_family");
	json.Boolean(join.allows_hash_family);
	json.Key("has_nondeterministic");
	json.Boolean(join.has_nondeterministic);
	json.Key("result_rows_estimation");
	if (join.result_rows_estimation.HasValue()) {
		json.Number(*join.result_rows_estimation);
	} else {
		json.Null();
	}
	json.Key("dag");
	WriteDag(json, join.dag);
}

void WriteOptionalInteger(JsonWriter &json, const Optional<uint64_t> &value, bool write) {
	if (write && value.HasValue()) {
		json.Integer(*value);
	} else {
		json.Null();
	}
}

//! The keys, bucket counts and kept order of an exchange; null for any other step
void WriteExchange(JsonWriter &json, const Step &step) {
	if (step.kind != StepKind::EXCHANGE) {
		json.Null();
		return;
	}
	auto &exchange = step.exchange;
	json.BeginObject();
	json.Key("source_buckets");
	json.Integer(exchange.source_buckets);
	json.Key("result_buckets");
	json.Integer(exchange.result_buckets);
	json.Key("keys");
	json.Strings(exchange.keys);
	json.Key("maintain_sort");
	if (exchange.maintains_sort) {
		WriteSortDescription(json, exchange.maintain_sort);
	} else {
		json.Null();
	}
	json.EndObject();
}

void WriteInputs(JsonWriter &json, const GroupExpression &expression) {
	json.BeginArray();
	for (auto &input : expression.inputs) {
		json.BeginObject();
		json.Key("group");
		json.Integer(input.group_id);
		json.Key("required");
		WriteProperties(json, input.required_properties);
		json.EndObject();
	}
	json.EndArray();
}

void WriteCost(JsonWriter &json, const Cost &cost, const CostConfig &cost_config) {
	json.BeginObject();
	json.Key("work");
	json.Number(cost.work);
	json.Key("network");
	json.Number(cost.network);
	json.Key("sequential");
	json.Number(cost.sequential);
	json.Key("total");
	json.Number(cost.Total(cost_config));
	json.EndObject();
}

void WriteExpression(JsonWriter &json, const GroupExpression &expression, const Memo &memo, bool with_step) {
	auto &cost_config = memo.GetContext().cost_config;
	json.BeginObject();
	json.Key("name");
	json.String(expression.GetName());
	json.Key("description");
	json.String(expression.GetDescription());
	json.Key("strategy");
	if (expression.strategy) {
		json.String(expression.strategy->name);
	} else {
		json.Null();
	}
	json.Key("description_suffix");
	json.String(expression.description_suffix);
	json.Key("properties");
	WriteProperties(json, expression.properties);
	json.Key("inputs");
	WriteInputs(json, expression);
	json.Key("enforced_for");
	json.BeginArray();
	for (auto &enforced_properties : expression.enforced_for) {
		WriteProperties(json, enforced_properties);
	}
	json.EndArray();
	json.Key("partial_of_two_stage_aggregation");
	json.Boolean(expression.is_partial_of_two_stage_aggregation);
	json.Key("cost");
	if (expression.cost.HasValue()) {
		json.BeginObject();
		json.Key("local");
		WriteCost(json, expression.cost->cost, cost_config);
		json.Key("subtree");
		WriteCost(json, expression.cost->subtree_cost, cost_config);
		json.EndObject();
	} else {
		json.Null();
	}
	json.Key("physical_output_rows");
	if (expression.physical_output_rows.HasValue()) {
		json.Number(*expression.physical_output_rows);
	} else {
		json.Null();
	}
	auto step = expression.GetStep();
	if (with_step) {
		json.Key("step");
		WriteStep(json, *step, false);
	} else {
		json.Key("output_header");
		WriteHeaderNames(json, *step);
		json.Key("exchange");
		WriteExchange(json, *step);
	}
	json.EndObject();
}

} // namespace

void WriteSortDescription(JsonWriter &json, const SortDescription &description) {
	json.BeginArray();
	for (auto &column : description) {
		json.BeginObject();
		json.Key("column");
		json.String(column.column);
		json.Key("direction");
		json.SignedInteger(column.direction);
		json.Key("nulls_direction");
		json.SignedInteger(column.nulls_direction);
		json.Key("collation");
		if (column.has_collation) {
			json.String(column.collation);
		} else {
			json.Null();
		}
		json.Key("with_fill");
		json.Boolean(column.with_fill);
		json.EndObject();
	}
	json.EndArray();
}

void WriteProperties(JsonWriter &json, const ExpressionProperties &properties) {
	json.BeginObject();
	json.Key("sorting");
	WriteSortDescription(json, properties.sorting);
	json.Key("distribution");
	json.BeginObject();
	json.Key("node_count");
	json.Integer(properties.distribution.node_count);
	json.Key("replicated");
	json.Boolean(properties.distribution.is_replicated);
	json.Key("columns");
	WriteColumnSets(json, properties.distribution.columns);
	json.Key("hash_types");
	json.Strings(properties.distribution.hash_type_names);
	json.Key("without_enforcer");
	json.Boolean(properties.distribution.without_enforcer);
	json.EndObject();
	json.Key("stream_layout");
	switch (properties.stream_layout) {
	case StreamLayout::UNKNOWN:
		json.String("unknown");
		break;
	case StreamLayout::SINGLE:
		json.String("single");
		break;
	case StreamLayout::DISJOINT:
		json.String("disjoint");
		break;
	}
	json.Key("stream_disjoint_columns");
	WriteColumnSets(json, properties.stream_disjoint_columns);
	json.Key("sorting_for_window");
	json.Boolean(properties.sorting_for_window);
	json.EndObject();
}

string PropertiesToJson(const ExpressionProperties &properties) {
	JsonWriter json;
	WriteProperties(json, properties);
	return json.Text();
}

void WriteStep(JsonWriter &json, const Step &step, bool with_read_buckets) {
	json.BeginObject();
	json.Key("name");
	json.String(step.name);
	json.Key("serialization_name");
	json.String(step.serialization_name);
	json.Key("description");
	json.String(step.description);
	json.Key("input_headers");
	json.BeginArray();
	for (auto &header : step.input_headers) {
		WriteHeader(json, header);
	}
	json.EndArray();
	json.Key("output_header");
	if (step.has_output_header) {
		WriteHeader(json, step.output_header);
	} else {
		json.Null();
	}
	json.Key("kind");
	json.String(StepKindName(step.kind));

	switch (step.kind) {
	case StepKind::JOIN:
		WriteJoin(json, step.join);
		break;
	case StepKind::READ:
		json.Key("database");
		json.String(step.read.database);
		json.Key("table");
		json.String(step.read.table);
		json.Key("all_columns");
		json.Strings(step.read.all_columns);
		json.Key("shared_storage");
		json.Boolean(step.read.shared_storage);
		json.Key("buckets_for_parallel_read");
		WriteOptionalInteger(json, step.read.buckets_for_parallel_read, with_read_buckets);
		json.Key("buckets_for_replicated_read");
		WriteOptionalInteger(json, step.read.buckets_for_replicated_read, with_read_buckets);
		break;
	case StepKind::FILTER:
	case StepKind::EXPRESSION: {
		auto &dag = step.expression.dag;
		if (step.kind == StepKind::FILTER) {
			json.Key("filter_column");
			json.String(step.expression.filter_column);
		}
		json.Key("has_nondeterministic");
		json.Boolean(step.expression.has_nondeterministic);
		json.Key("outputs");
		WriteOutputNameTranslation(json, dag);
		if (step.kind == StepKind::FILTER) {
			// The node that the statistics of a filter take for the predicate
			json.Key("predicate");
			size_t filter_node = 0;
			while (filter_node < dag.nodes.size() && dag.nodes[filter_node].name != step.expression.filter_column) {
				filter_node++;
			}
			if (filter_node < dag.nodes.size()) {
				WritePredicateTree(json, dag, filter_node);
			} else {
				json.Null();
			}
		}
		json.Key("dag");
		WriteDag(json, dag);
		break;
	}
	case StepKind::AGGREGATING:
		WriteAggregation(json, step.aggregation);
		json.Key("group_by_use_nulls");
		json.Boolean(step.aggregation.group_by_use_nulls);
		json.Key("bucket_order");
		json.Boolean(step.aggregation.bucket_order);
		json.Key("in_order");
		json.Boolean(step.aggregation.in_order);
		json.Key("explicit_sorting_required");
		json.Boolean(step.aggregation.explicit_sorting_required);
		json.Key("using_memory_bound_merging");
		json.Boolean(step.aggregation.using_memory_bound_merging);
		break;
	case StepKind::MERGING_AGGREGATED:
		WriteAggregation(json, step.aggregation);
		json.Key("bucket_order");
		json.Boolean(step.aggregation.bucket_order);
		json.Key("memory_efficient");
		json.Boolean(step.aggregation.memory_efficient);
		json.Key("memory_bound_merging_will_be_used");
		json.Boolean(step.aggregation.memory_bound_merging_will_be_used);
		break;
	case StepKind::SORTING:
		json.Key("sort_type");
		json.String(step.sorting.sort_type);
		json.Key("sort_description");
		WriteSortDescription(json, step.sorting.sort_description);
		json.Key("limit");
		json.Integer(step.sorting.limit);
		json.Key("partition_by");
		WriteSortDescription(json, step.sorting.partition_by);
		json.Key("partial_top_n");
		json.Boolean(step.sorting.partial_top_n);
		json.Key("window_sorting");
		json.Boolean(step.sorting.window_sorting);
		json.Key("is_top_n");
		json.Boolean(IsTopNSort(step));
		break;
	case StepKind::DISTINCT:
		json.Key("columns");
		json.Strings(step.distinct.columns);
		json.Key("preliminary");
		json.Boolean(step.distinct.preliminary);
		json.Key("preserves_input_order");
		json.Boolean(step.distinct.preserves_input_order);
		json.Key("deduplication_skipped");
		json.Boolean(step.distinct.deduplication_skipped);
		json.Key("max_rows");
		json.Integer(step.distinct.max_rows);
		json.Key("max_bytes");
		json.Integer(step.distinct.max_bytes);
		break;
	case StepKind::WINDOW:
		json.Key("partition_by");
		WriteSortDescription(json, step.window.partition_by);
		json.Key("order_by");
		WriteSortDescription(json, step.window.order_by);
		json.Key("full_sort_description");
		WriteSortDescription(json, step.window.full_sort_description);
		json.Key("frame");
		json.String(step.window.frame);
		json.Key("streams_fan_out");
		json.Boolean(step.window.streams_fan_out);
		json.Key("functions");
		json.BeginArray();
		for (auto &function : step.window.functions) {
			json.BeginObject();
			json.Key("column");
			json.String(function.column);
			json.Key("function");
			json.String(function.function);
			json.Key("arguments");
			json.Strings(function.arguments);
			json.EndObject();
		}
		json.EndArray();
		break;
	case StepKind::UNION:
		json.Key("narrowing_allowed");
		json.Boolean(step.narrowing_allowed);
		break;
	case StepKind::LIMIT:
		json.Key("limit");
		json.Integer(step.limit.limit);
		json.Key("offset");
		json.Integer(step.limit.offset);
		break;
	case StepKind::OFFSET:
		json.Key("offset");
		json.Integer(step.limit.offset);
		break;
	case StepKind::ROLLUP:
	case StepKind::CUBE:
		json.Key("keys");
		json.Strings(step.keys);
		break;
	case StepKind::INTERSECT_OR_EXCEPT:
		json.Key("operator");
		json.String(step.set_operator);
		break;
	case StepKind::EXCHANGE:
		json.Key("exchange");
		WriteExchange(json, step);
		break;
	case StepKind::OTHER:
		break;
	}

	json.Key("distribution_passthrough");
	json.Boolean(IsDistributionPassthroughStep(step));
	json.EndObject();
}

string StepToJson(const Step &step, bool with_read_buckets) {
	JsonWriter json;
	WriteStep(json, step, with_read_buckets);
	return json.Text();
}

string ExpressionRefToJson(const Memo &memo, const GroupExpressionPtr &expression) {
	auto group = memo.GetGroup(expression->group_id);
	const char *kind = "detached";
	size_t index = 0;
	for (size_t i = 0; i < group->logical_expressions.size(); i++) {
		if (group->logical_expressions[i] == expression) {
			kind = "logical";
			index = i;
		}
	}
	for (size_t i = 0; i < group->physical_expressions.size(); i++) {
		if (group->physical_expressions[i] == expression) {
			kind = "physical";
			index = i;
		}
	}
	return string("{\"kind\":\"") + kind + "\",\"index\":" + std::to_string(index) + "}";
}

void WriteGroups(JsonWriter &json, const Memo &memo) {
	json.BeginArray();
	for (GroupId group_id = 0; group_id < memo.GetGroupCount(); group_id++) {
		auto group = memo.GetGroup(group_id);
		json.BeginObject();
		json.Key("id");
		json.Integer(group_id);
		json.Key("logical");
		json.BeginArray();
		for (auto &expression : group->logical_expressions) {
			WriteExpression(json, *expression, memo, true);
		}
		json.EndArray();
		json.Key("physical");
		json.BeginArray();
		for (auto &expression : group->physical_expressions) {
			WriteExpression(json, *expression, memo, false);
		}
		json.EndArray();
		// The order within a bucket decides ties, so it is kept; the buckets come by their key
		json.Key("best");
		json.BeginArray();
		for (auto &bucket : group->best_implementations) {
			json.BeginObject();
			json.Key("node_count");
			json.Integer(bucket.first >> 1);
			json.Key("replicated");
			json.Boolean((bucket.first & 1) != 0);
			json.Key("expressions");
			json.BeginArray();
			for (auto &best : bucket.second) {
				size_t index = 0;
				for (size_t i = 0; i < group->physical_expressions.size(); i++) {
					if (group->physical_expressions[i] == best) {
						index = i;
					}
				}
				json.Integer(index);
			}
			json.EndArray();
			json.EndObject();
		}
		json.EndArray();
		json.EndObject();
	}
	json.EndArray();
}

void WritePlan(JsonWriter &json, const PlanNode &root) {
	// Not recursive: a plan is as deep as its query is long
	struct Frame {
		const PlanNode *node;
		size_t next_child;
	};
	vector<Frame> stack;
	stack.push_back({&root, 0});
	while (!stack.empty()) {
		auto &frame = stack.back();
		auto &node = *frame.node;
		if (frame.next_child == 0) {
			json.BeginObject();
			json.Key("group");
			if (node.group_id != INVALID_GROUP_ID) {
				json.Integer(node.group_id);
			} else {
				json.Null();
			}
			json.Key("expression");
			if (node.group_id != INVALID_GROUP_ID) {
				json.Integer(node.physical_index);
			} else {
				json.Null();
			}
			json.Key("name");
			json.String(node.step->name);
			json.Key("serialization_name");
			json.String(node.step->serialization_name);
			json.Key("description");
			json.String(node.step->description);
			json.Key("rows");
			if (node.has_estimation) {
				json.Number(node.rows);
			} else {
				json.Null();
			}
			json.Key("cost");
			if (node.has_estimation) {
				json.Number(node.cost);
			} else {
				json.Null();
			}
			json.Key("output_header");
			WriteHeaderNames(json, *node.step);
			json.Key("exchange");
			WriteExchange(json, *node.step);
			json.Key("children");
			json.BeginArray();
		}
		if (frame.next_child < node.children.size()) {
			auto child = node.children[frame.next_child].get();
			frame.next_child++;
			stack.push_back({child, 0});
			continue;
		}
		json.EndArray();
		json.EndObject();
		stack.pop_back();
	}
}

} // namespace cascades
} // namespace skein
