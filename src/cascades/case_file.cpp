// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/cascades/case_file.hpp"

#include "skein/cascades/json.hpp"

namespace skein {
namespace cascades {

CaseFile CaseFile::Load(const JsonValue &json, Memo &memo) {
	CaseFile result;

	auto &context = json.At("context");
	result.context.cluster_node_count = static_cast<size_t>(context.At("cluster_node_count").AsUInt64());
	auto &cost_config = context.At("cost_config");
	result.context.cost_config.work_weight = cost_config.At("work_weight").AsDouble();
	result.context.cost_config.network_weight = cost_config.At("network_weight").AsDouble();
	result.context.cost_config.sequential_weight = cost_config.At("sequential_weight").AsDouble();
	result.context.cost_config.exchange_fixed_overhead = cost_config.At("exchange_fixed_overhead").AsDouble();
	result.context.cost_config.expression_cost_per_row = cost_config.At("expression_cost_per_row").AsDouble();
	result.context.cost_config.hash_table_build_factor = cost_config.At("hash_table_build_factor").AsDouble();
	// (a case written before the field was there was priced with a byte at 1)
	auto build_cost_per_byte = cost_config.Find("hash_table_build_cost_per_byte");
	result.context.cost_config.hash_table_build_cost_per_byte =
	    build_cost_per_byte ? build_cost_per_byte->AsDouble() : 1.0;
	result.context.cost_config.unknown_leaf_cost = cost_config.At("unknown_leaf_cost").AsDouble();
	result.context.cost_config.funnel_sequential_cost_per_row =
	    cost_config.At("funnel_sequential_cost_per_row").AsDouble();
	result.context.cost_config.merge_sequential_cost_per_row =
	    cost_config.At("merge_sequential_cost_per_row").AsDouble();
	result.task_limit = context.At("task_limit").AsUInt64();
	result.context.distributed_plan_execute_locally = context.At("distributed_plan_execute_locally").AsBool();
	result.context.distributed_aggregation_memory_efficient =
	    context.At("distributed_aggregation_memory_efficient").AsBool();
	result.context.distributed_plan_force_shuffle_aggregation =
	    context.At("distributed_plan_force_shuffle_aggregation").AsBool();
	result.context.distributed_plan_partial_aggregation_before_shuffle =
	    context.At("distributed_plan_partial_aggregation_before_shuffle").AsBool();
	result.context.cascades_aggregation_pushdown = context.At("cascades_aggregation_pushdown").AsBool();
	result.context.exact_rows_before_limit = context.At("exact_rows_before_limit").AsBool();
	if (auto at_required_count = context.Find("passthrough_at_required_count")) {
		result.context.passthrough_at_required_count = at_required_count->AsBool();
	}
	if (auto for_one_node = context.Find("parallel_read_for_one_node")) {
		result.context.parallel_read_for_one_node = for_one_node->AsBool();
	}
	memo.SetContext(result.context);

	auto &groups = json.At("groups").AsArray();
	for (auto &group_json : groups) {
		if (group_json.At("id").AsUInt64() != memo.GetGroupCount()) {
			throw Error(ErrorKind::BAD_ARGUMENTS, "case file: the groups are not in the order of their ids");
		}
		auto expression =
		    std::make_shared<GroupExpression>(std::make_shared<Step>(StepFromJson(group_json.At("step"))));
		for (auto &input_json : group_json.At("inputs").AsArray()) {
			GroupId input_group = static_cast<GroupId>(input_json.At("group").AsUInt64());
			if (input_group >= groups.size()) {
				throw Error(ErrorKind::BAD_ARGUMENTS, "case file: an input group that is not there");
			}
			expression->inputs.emplace_back(input_group, PropertiesFromJson(input_json.At("required")));
		}
		auto group = memo.GetGroup(memo.AddGroup(std::move(expression)));
		auto &prepopulated = group_json.At("prepopulated_stats");
		if (!prepopulated.IsNull()) {
			group->statistics = StatisticsFromJson(prepopulated);
		}
	}

	auto &root = json.At("root");
	result.root_group = static_cast<GroupId>(root.At("group").AsUInt64());
	if (result.root_group >= memo.GetGroupCount()) {
		throw Error(ErrorKind::BAD_ARGUMENTS, "case file: a root group that is not there");
	}
	result.root_required = PropertiesFromJson(root.At("required"));

	for (auto &member : json.At("group_stats").Members()) {
		// (a group id of a size that a memo can have: `resize` below is given it)
		size_t group_id = 0;
		if (member.first.empty() || member.first.size() > 6) {
			throw Error(ErrorKind::BAD_ARGUMENTS, "case file: '" + member.first + "' is no group id");
		}
		for (char digit : member.first) {
			if (digit < '0' || digit > '9') {
				throw Error(ErrorKind::BAD_ARGUMENTS, "case file: '" + member.first + "' is no group id");
			}
			group_id = group_id * 10 + static_cast<size_t>(digit - '0');
		}
		if (group_id >= result.group_stats.size()) {
			result.group_stats.resize(group_id + 1);
		}
		if (!member.second.IsNull()) {
			result.group_stats[group_id] = StatisticsFromJson(member.second);
		}
	}
	auto hints = json.Find("hints");
	if (hints) {
		result.hints = *hints;
	}
	return result;
}

} // namespace cascades
} // namespace skein
