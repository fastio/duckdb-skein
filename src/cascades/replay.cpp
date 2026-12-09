// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/cascades/replay.hpp"

#include "skein/cascades/case_file.hpp"
#include "skein/cascades/dump.hpp"
#include "skein/cascades/optimizer.hpp"
#include "skein/cascades/statistics_derivation.hpp"

#include <algorithm>

namespace skein {
namespace cascades {

namespace {

//! The statistics of the case file, given to every group as soon as it is there. A search derives them when a rule
//! or a cost first asks; a search that takes the same path with them all there from the start shows that no rule
//! depends on statistics being absent.
class CaseStatistics : public StatisticsSource {
public:
	explicit CaseStatistics(const CaseFile &case_file_p) : case_file(case_file_p) {
	}

	void DeriveStatistics(Memo &memo, GroupId) override {
		for (; next_group < memo.GetGroupCount(); next_group++) {
			if (next_group < case_file.group_stats.size() && case_file.group_stats[next_group].HasValue()) {
				memo.GetGroup(next_group)->statistics = case_file.group_stats[next_group];
			}
		}
	}

private:
	const CaseFile &case_file;
	GroupId next_group = 0;
};

//! The plan below a group of the memo of a case. An input that is required sorted gets the sort back that the
//! ingestion took off: a plain one for one stream per node, one by partitions for disjoint streams.
PlanInput PlanOfGroup(const Memo &memo, GroupId group_id);

PlanInput PlanOfInput(const Memo &memo, GroupId group_id, const ExpressionProperties &required) {
	auto plan = PlanOfGroup(memo, group_id);
	if (required == ExpressionProperties()) {
		return plan;
	}
	auto sorting_step = std::make_shared<Step>();
	sorting_step->kind = StepKind::SORTING;
	sorting_step->name = "Sorting";
	sorting_step->serialization_name = "Sorting";
	sorting_step->input_headers.push_back(plan.step->output_header);
	sorting_step->has_output_header = true;
	sorting_step->output_header = plan.step->output_header;
	sorting_step->sorting.sort_description = required.sorting;
	sorting_step->sorting.window_sorting = required.sorting_for_window;
	if (required.stream_layout == StreamLayout::DISJOINT) {
		// (the partition keys are a prefix of the sort; the memo keeps them as sets in an order of its own)
		auto count = std::min(required.stream_disjoint_columns.size(), required.sorting.size());
		sorting_step->sorting.partition_by.assign(required.sorting.begin(), required.sorting.begin() + count);
	}
	PlanInput sort;
	sort.step = std::move(sorting_step);
	sort.children.push_back(std::move(plan));
	return sort;
}

PlanInput PlanOfGroup(const Memo &memo, GroupId group_id) {
	auto &expression = memo.GetGroup(group_id)->logical_expressions.front();
	PlanInput plan;
	plan.step = expression->plan_step;
	for (auto &input : expression->inputs) {
		plan.children.push_back(PlanOfInput(memo, input.group_id, input.required_properties));
	}
	return plan;
}

//! The derivation of a replay. The statistics of a read that ingestion set none on (one with a filter that has no
//! estimate) come from the rows and the column sizes of the table, which a case file does not have: such a read
//! gets the statistics that the case file has for it.
class CaseDerivation : public StatisticsDerivation {
public:
	CaseDerivation(const TableStatistics &hints, const CaseFile &case_file_p)
	    : StatisticsDerivation(hints), case_file(case_file_p) {
	}

	ExpressionStatistics DeriveLeafReadStatistics(GroupId group_id, const Step &read_step) const override {
		if (group_id < case_file.group_stats.size() && case_file.group_stats[group_id].HasValue()) {
			return *case_file.group_stats[group_id];
		}
		return DeriveReadStatistics(read_step);
	}

private:
	const CaseFile &case_file;
};

class NoStatistics : public StatisticsSource {
public:
	void DeriveStatistics(Memo &, GroupId) override {
	}
};

} // namespace

string CaseStepsToJson(const string &case_json) {
	auto document = JsonValue::Parse(case_json);
	JsonWriter json;
	json.BeginArray();
	for (auto &group_json : document.At("groups").AsArray()) {
		WriteStep(json, StepFromJson(group_json.At("step")), true);
	}
	json.EndArray();
	return json.Text();
}

string CheckCaseIngestion(const string &case_json) {
	Memo case_memo;
	auto case_file = CaseFile::Load(JsonValue::Parse(case_json), case_memo);

	NoStatistics statistics;
	Optimizer optimizer(statistics);
	auto &memo = optimizer.GetMemo();
	memo.SetContext(case_file.context);
	auto root = optimizer.AddGroup(PlanOfInput(case_memo, case_file.root_group, case_file.root_required));

	if (root.first != case_file.root_group) {
		return "the root is group #" + std::to_string(root.first) + ", not #" + std::to_string(case_file.root_group);
	}
	if (root.second != case_file.root_required) {
		return "the root is required " + PropertiesToJson(root.second) + ", not " +
		       PropertiesToJson(case_file.root_required);
	}
	if (memo.GetGroupCount() != case_memo.GetGroupCount()) {
		return std::to_string(memo.GetGroupCount()) + " groups, not " + std::to_string(case_memo.GetGroupCount());
	}
	for (GroupId group_id = 0; group_id < memo.GetGroupCount(); group_id++) {
		auto where = "group #" + std::to_string(group_id);
		auto &expressions = memo.GetGroup(group_id)->logical_expressions;
		auto &expected = *case_memo.GetGroup(group_id)->logical_expressions.front();
		if (expressions.size() != 1 || !memo.GetGroup(group_id)->physical_expressions.empty()) {
			return where + ": not one logical expression";
		}
		auto &actual = *expressions.front();
		if (actual.plan_step != expected.plan_step) {
			return where + ": the step is " + actual.GetDescription() + ", not " + expected.GetDescription();
		}
		if (actual.inputs.size() != expected.inputs.size()) {
			return where + ": " + std::to_string(actual.inputs.size()) + " inputs, not " +
			       std::to_string(expected.inputs.size());
		}
		for (size_t i = 0; i < actual.inputs.size(); i++) {
			if (actual.inputs[i].group_id != expected.inputs[i].group_id) {
				return where + ": input " + std::to_string(i) + " is group #" +
				       std::to_string(actual.inputs[i].group_id) + ", not #" +
				       std::to_string(expected.inputs[i].group_id);
			}
			if (actual.inputs[i].required_properties != expected.inputs[i].required_properties) {
				return where + ": input " + std::to_string(i) + " is required " +
				       PropertiesToJson(actual.inputs[i].required_properties) + ", not " +
				       PropertiesToJson(expected.inputs[i].required_properties);
			}
		}
	}
	return string();
}

ReplayStatistics ParseReplayStatistics(const string &name) {
	if (name == "given") {
		return ReplayStatistics::GIVEN;
	}
	if (name == "derive") {
		return ReplayStatistics::DERIVE;
	}
	throw Error(ErrorKind::BAD_ARGUMENTS, "the statistics of a replay are 'given' or 'derive', not '" + name + "'");
}

string ReplayCase(const string &case_json, ReplayStatistics statistics_mode) {
	CaseFile case_file;
	CaseStatistics given(case_file);
	TableStatisticsHints hints;
	CaseDerivation derivation(hints, case_file);
	bool derive = statistics_mode == ReplayStatistics::DERIVE;
	Optimizer optimizer(derive ? static_cast<StatisticsSource &>(derivation) : given);
	auto &memo = optimizer.GetMemo();
	case_file = CaseFile::Load(JsonValue::Parse(case_json), memo);
	if (derive) {
		hints = TableStatisticsHints(case_file.hints);
	} else {
		given.DeriveStatistics(memo, case_file.root_group);
	}

	optimizer.EnableTrace();
	optimizer.SetTaskLimit(case_file.task_limit);
	bool finished = optimizer.Search(case_file.root_group, case_file.root_required);

	const char *error = nullptr;
	PlanNodePtr plan;
	if (!finished) {
		error = "task_budget_exceeded";
	} else {
		try {
			plan = optimizer.BuildBestPlan(case_file.root_group, case_file.root_required);
		} catch (const Error &plan_error) {
			if (plan_error.kind != ErrorKind::UNSUPPORTED) {
				throw;
			}
			error = "no_plan_at_root";
		}
	}

	return SearchResultToJson(optimizer, plan.get(), error);
}

string SearchResultToJson(const Optimizer &optimizer, const PlanNode *plan, const char *error) {
	auto &memo = optimizer.GetMemo();
	JsonWriter json;
	json.BeginObject();
	json.Key("tasks");
	json.Integer(optimizer.ExecutedTasks());
	json.Key("task_trace");
	json.BeginArray();
	for (auto &task : optimizer.TaskTrace()) {
		json.Raw(task);
	}
	json.EndArray();
	json.Key("groups");
	WriteGroups(json, memo);
	json.Key("plan");
	if (plan) {
		WritePlan(json, *plan);
	} else {
		json.Null();
	}
	json.Key("error");
	if (error) {
		json.String(error);
	} else {
		json.Null();
	}
	json.Key("group_stats");
	json.BeginObject();
	for (GroupId group_id = 0; group_id < memo.GetGroupCount(); group_id++) {
		json.Key(std::to_string(group_id));
		auto &group_statistics = memo.GetGroup(group_id)->statistics;
		if (group_statistics.HasValue()) {
			WriteStatistics(json, *group_statistics);
		} else {
			json.Null();
		}
	}
	json.EndObject();
	json.EndObject();
	return json.Text();
}

string MemoToCaseFile(const Memo &memo, uint64_t task_limit, GroupId root_group,
                      const ExpressionProperties &root_required, const string &sql) {
	auto &context = memo.GetContext();
	JsonWriter json;
	json.BeginObject();
	json.Key("sql");
	json.String(sql);
	json.Key("context");
	json.BeginObject();
	json.Key("cluster_node_count");
	json.Integer(context.cluster_node_count);
	json.Key("cost_config");
	json.Raw(context.cost_config.Dump());
	json.Key("task_limit");
	json.Integer(task_limit);
	json.Key("distributed_plan_execute_locally");
	json.Boolean(context.distributed_plan_execute_locally);
	json.Key("distributed_aggregation_memory_efficient");
	json.Boolean(context.distributed_aggregation_memory_efficient);
	json.Key("distributed_plan_force_shuffle_aggregation");
	json.Boolean(context.distributed_plan_force_shuffle_aggregation);
	json.Key("distributed_plan_partial_aggregation_before_shuffle");
	json.Boolean(context.distributed_plan_partial_aggregation_before_shuffle);
	json.Key("cascades_aggregation_pushdown");
	json.Boolean(context.cascades_aggregation_pushdown);
	json.Key("exact_rows_before_limit");
	json.Boolean(context.exact_rows_before_limit);
	if (context.passthrough_at_required_count) {
		json.Key("passthrough_at_required_count");
		json.Boolean(true);
	}
	if (context.parallel_read_for_one_node) {
		json.Key("parallel_read_for_one_node");
		json.Boolean(true);
	}
	json.EndObject();
	json.Key("hints");
	json.Null();
	json.Key("root");
	json.BeginObject();
	json.Key("group");
	json.Integer(root_group);
	json.Key("required");
	WriteProperties(json, root_required);
	json.EndObject();
	json.Key("groups");
	json.BeginArray();
	for (GroupId group_id = 0; group_id < memo.GetGroupCount(); group_id++) {
		auto group = memo.GetGroup(group_id);
		auto &expression = *group->logical_expressions.front();
		json.BeginObject();
		json.Key("id");
		json.Integer(group_id);
		json.Key("step");
		WriteStep(json, *expression.GetStep(), true);
		json.Key("inputs");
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
		json.Key("prepopulated_stats");
		if (group->statistics.HasValue()) {
			WriteStatistics(json, *group->statistics);
		} else {
			json.Null();
		}
		json.EndObject();
	}
	json.EndArray();
	json.Key("group_stats");
	json.BeginObject();
	json.EndObject();
	json.EndObject();
	return json.Text();
}

} // namespace cascades
} // namespace skein
