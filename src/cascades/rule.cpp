// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/cascades/rule.hpp"

#include <algorithm>

namespace skein {
namespace cascades {

GroupExpressionPtr Rule::AddTwoStageSplit(Memo &memo, const GroupExpressionPtr &source_expression,
                                          const GroupExpressionPtr &partial_expression, StepPtr final_step,
                                          ExpressionProperties final_input_required) const {
	partial_expression->inputs = source_expression->inputs;
	GroupId partial_group_id = memo.AddGroup(partial_expression);

	auto final_expression = std::make_shared<GroupExpression>(std::move(final_step));
	final_expression->inputs.emplace_back(partial_group_id, std::move(final_input_required));
	final_expression->SetApplied(*this, ExpressionProperties());
	// The partial group is new, so the final expression is a duplicate only when the same split is there already.
	// Nothing is returned then, so that the dropped expression is not explored.
	if (!memo.GetGroup(source_expression->group_id)->AddLogicalExpression(final_expression)) {
		return nullptr;
	}
	return final_expression;
}

void Rule::AddPhysicalToMemo(const GroupExpressionPtr &expression, const ExpressionProperties &required_properties,
                             Memo &memo, GroupExpressions &result) const {
	expression->SetApplied(*this, required_properties);
	// An expression that is made for a requirement which accepts no exchange from the distribution enforcer, and
	// that has the required distribution, has it without such an exchange: its rule provides the distribution
	// itself, or asks an input for it and passes the requirement on. A rule also makes expressions with another
	// distribution, for another node count for example; they get no mark. An enforcer keeps the properties that
	// it is built with.
	if (!expression->IsEnforcer()) {
		auto required_distribution = required_properties.distribution;
		required_distribution.without_enforcer = false;
		expression->properties.distribution.without_enforcer =
		    required_properties.distribution.without_enforcer && !required_distribution.columns.empty() &&
		    ExpressionProperties::IsDistributionSatisfiedBy(required_distribution, expression->properties.distribution);
	}

	auto stored_expression = memo.GetGroup(expression->group_id)->AddPhysicalExpression(expression);
	if (stored_expression == expression) {
		result.push_back(expression);
		return;
	}
	// The group has an equal expression. If it is an enforcer, it is now made for these required properties too.
	for (auto &enforced_properties : expression->enforced_for) {
		auto &enforced_for = stored_expression->enforced_for;
		if (std::find(enforced_for.begin(), enforced_for.end(), enforced_properties) == enforced_for.end()) {
			enforced_for.push_back(enforced_properties);
		}
	}
}

GroupExpressions Rule::AddPhysicalToMemo(const GroupExpressionPtr &expression,
                                         const ExpressionProperties &required_properties, Memo &memo) const {
	GroupExpressions result;
	AddPhysicalToMemo(expression, required_properties, memo, result);
	return result;
}

GroupExpressions Rule::Apply(const GroupExpressionPtr &expression, const ExpressionProperties &required_properties,
                             Memo &memo) const {
	auto new_expressions = ApplyImpl(expression, required_properties, memo);
	expression->SetApplied(*this, required_properties);
	return new_expressions;
}

bool IsTopNSort(const Step &step) {
	// A partitioned sort with a limit keeps one stream per partition instead of one top-N, so the top-N rules,
	// which promise one sorted stream, must not take it
	return step.kind == StepKind::SORTING && step.sorting.sort_type == "Full" && step.sorting.limit > 0 &&
	       !step.sorting.HasPartitions();
}

bool IsDistributionPassthroughStep(const Step &step) {
	// (an Expression, a Filter, a preliminary Distinct, a runtime filter build: whoever makes the step says so)
	return step.distribution_passthrough;
}

void SetStepDescription(Step &step, string description) {
	if (description.size() > STEP_DESCRIPTION_LIMIT) {
		description.resize(STEP_DESCRIPTION_LIMIT);
	}
	step.description = std::move(description);
}

std::shared_ptr<Step> CloneStepForRule(const Step &step) {
	auto result = step.Clone();
	if (step.kind == StepKind::AGGREGATING || step.kind == StepKind::MERGING_AGGREGATED ||
	    step.kind == StepKind::SORTING || step.name == "DelayedCreatingSets" || step.name == "ReadNothing") {
		result->description.clear();
	}
	return result;
}

const HeaderColumn *FindColumn(const Header &header, const string &name) {
	for (auto &column : header) {
		if (column.name == name) {
			return &column;
		}
	}
	return nullptr;
}

GroupExpressionPtr TryMakeBucketedReadVariant(const GroupExpressionPtr &expression, size_t node_count,
                                              size_t target_buckets, const ImplementationStrategy *strategy,
                                              const char *description_prefix, bool is_replicated, const Memo &memo) {
	auto &read_step = *expression->GetStep();
	Optional<uint64_t> actual_buckets;
	if (target_buckets == 1) {
		actual_buckets = read_step.read.buckets_for_replicated_read;
	} else if (target_buckets == memo.GetContext().cluster_node_count) {
		actual_buckets = read_step.read.buckets_for_parallel_read;
	}
	if (!actual_buckets.HasValue() || *actual_buckets != target_buckets) {
		return nullptr;
	}
	auto bucketed_read_step = read_step.Clone();
	SetStepDescription(*bucketed_read_step, string(description_prefix) + " " + read_step.description);

	auto bucketed_read_expression = std::make_shared<GroupExpression>(*expression);
	bucketed_read_expression->plan_step = std::move(bucketed_read_step);
	bucketed_read_expression->strategy = strategy;
	bucketed_read_expression->properties.distribution.node_count = node_count;
	bucketed_read_expression->properties.distribution.is_replicated = is_replicated;
	return bucketed_read_expression;
}

GroupExpressionPtr MakeEnforcerExpression(const GroupExpressionPtr &source, StepPtr step,
                                          ExpressionProperties input_required, ExpressionProperties output_properties,
                                          const ExpressionProperties &required_properties) {
	auto enforcer_expression = std::make_shared<GroupExpression>(std::move(step));
	enforcer_expression->group_id = source->group_id;
	enforcer_expression->inputs.emplace_back(source->group_id, std::move(input_required));
	enforcer_expression->properties = std::move(output_properties);
	enforcer_expression->enforced_for.push_back(required_properties);
	return enforcer_expression;
}

namespace {

//! `materialize(x)` keeps the values and with them the hash, so a distribution is traced through it
bool IsMaterializeNode(const DagNode &node) {
	return node.type == DagNodeType::FUNCTION && node.children.size() == 1 && node.function == "materialize";
}

} // namespace

TranslatedName ClassifyOutputName(const ActionsDag &dag, const string &output_name, string &input_name) {
	size_t index = dag.FindInOutputs(output_name);
	if (index >= dag.nodes.size()) {
		return TranslatedName::PASSTHROUGH;
	}
	const DagNode *node = &dag.nodes[index];
	while (node->type == DagNodeType::ALIAS || IsMaterializeNode(*node)) {
		node = &dag.nodes[node->children.front()];
	}
	if (node->type == DagNodeType::INPUT) {
		input_name = node->name;
		return TranslatedName::TRACED;
	}
	return TranslatedName::COMPUTED;
}

bool TranslateDistributionColumns(const ActionsDag &dag, DistributionColumns &columns) {
	for (auto &column_set : columns) {
		NameSet translated;
		for (auto &name : column_set) {
			string input_name;
			switch (ClassifyOutputName(dag, name, input_name)) {
			case TranslatedName::TRACED:
				translated.insert(input_name);
				break;
			case TranslatedName::PASSTHROUGH:
				translated.insert(name);
				break;
			case TranslatedName::COMPUTED:
				break;
			}
		}
		if (translated.empty()) {
			return false;
		}
		column_set = std::move(translated);
	}
	return true;
}

bool TranslateSortDescription(const ActionsDag &dag, SortDescription &sorting) {
	for (auto &column : sorting) {
		string input_name;
		switch (ClassifyOutputName(dag, column.column, input_name)) {
		case TranslatedName::TRACED:
			column.column = input_name;
			break;
		case TranslatedName::PASSTHROUGH:
			break;
		case TranslatedName::COMPUTED:
			return false;
		}
	}
	return true;
}

} // namespace cascades
} // namespace skein
