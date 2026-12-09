// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/cascades/rule.hpp"

namespace skein {
namespace cascades {

namespace {

//! The partition keys as distribution columns, or nothing when the window cannot run per node: without
//! PARTITION BY all rows are one partition; a key that is no column of the input cannot be hashed by name; and a
//! key whose equal values can hash differently would tear a partition apart.
DistributionColumns PartitionKeyColumns(const Step &window_step) {
	DistributionColumns columns;
	auto &input_header = window_step.input_headers.at(0);
	for (auto &partition_column : window_step.window.partition_by) {
		auto column = FindColumn(input_header, partition_column.column);
		if (!column || column->breaks_hash_sharding) {
			return DistributionColumns();
		}
		columns.push_back(NameSet {partition_column.column});
	}
	return columns;
}

//! The window needs each stream sorted by its sort description and each partition in one stream (or one stream in
//! all when the partition keys cannot be hashed). A window without ORDER BY and PARTITION BY needs nothing. The
//! sorting is marked as a window's, so that the sort that is built for it is one.
ExpressionProperties WindowInputRequirement(const Step &window_step, const DistributionColumns &partition_columns) {
	ExpressionProperties required;
	required.sorting = window_step.window.full_sort_description;
	if (required.sorting.empty()) {
		return required;
	}
	required.sorting_for_window = true;
	if (partition_columns.empty()) {
		required.stream_layout = StreamLayout::SINGLE;
	} else {
		required.SetDisjointStreams(partition_columns);
	}
	return required;
}

//! A window on one node (always), and for a window with PARTITION BY on each node: rows with equal partition keys
//! are required on one node and the sort order of the window on each node, and the enforcers add the shuffle and
//! the sort.
class WindowImplementation : public Rule {
public:
	string GetName() const override {
		return "Window";
	}

	bool CheckPattern(const GroupExpressionPtr &expression, const ExpressionProperties &, const Memo &) const override {
		return expression->GetStep()->kind == StepKind::WINDOW;
	}

	Promise GetPromise() const override {
		return 5000;
	}
	bool IsTransformation() const override {
		return false;
	}

protected:
	GroupExpressions ApplyImpl(const GroupExpressionPtr &expression, const ExpressionProperties &required_properties,
	                           Memo &memo) const override {
		if (expression->inputs.size() != 1) {
			throw Error(ErrorKind::LOGICAL,
			            "Window: expected 1 input for expression '" + expression->GetDescription() + "'");
		}
		auto &window_step = *expression->GetStep();

		GroupExpressions result;
		const DistributionColumns partition_columns = PartitionKeyColumns(window_step);
		const ExpressionProperties window_input_requirement = WindowInputRequirement(window_step, partition_columns);

		// On one node: always, and the only one when the window cannot be split
		{
			auto single_node = std::make_shared<GroupExpression>(*expression);
			single_node->strategy = GetStrategy(StrategyId::WINDOW);
			single_node->inputs[0].required_properties = window_input_requirement;
			single_node->properties = ExpressionProperties();
			// The window gives its rows in the order of the input and within their stream, so the sorting and
			// the layout of the input hold for the output; not with the fan-out, which makes new streams
			if (!window_step.window.streams_fan_out) {
				single_node->properties.sorting = window_input_requirement.sorting;
				single_node->properties.stream_layout = window_input_requirement.stream_layout;
				single_node->properties.stream_disjoint_columns = window_input_requirement.stream_disjoint_columns;
			}
			AddPhysicalToMemo(single_node, required_properties, memo, result);
		}

		if (partition_columns.empty()) {
			return result;
		}

		for (size_t candidate_node_count : GetCandidateNodeCounts(memo.GetContext().cluster_node_count)) {
			auto distributed = std::make_shared<GroupExpression>(*expression);
			// The fan-out makes the pipeline of one node parallel again after the last window; here the nodes
			// are the parallelism, and the fan-out would only lose the order of the output
			auto new_step = window_step.Clone();
			new_step->window.streams_fan_out = false;
			SetStepDescription(*new_step, "Partitioned " + window_step.description);
			distributed->plan_step = std::move(new_step);
			distributed->strategy = GetStrategy(StrategyId::WINDOW);

			ExpressionProperties input_required = window_input_requirement;
			input_required.distribution.node_count = candidate_node_count;
			input_required.distribution.columns = partition_columns;
			distributed->inputs[0].required_properties = input_required;

			// The window moves no rows and keeps them in their stream: the output has the distribution, the
			// layout and the order of the input
			distributed->properties = ExpressionProperties();
			distributed->properties.distribution = input_required.distribution;
			distributed->properties.sorting = input_required.sorting;
			distributed->properties.stream_layout = input_required.stream_layout;
			distributed->properties.stream_disjoint_columns = input_required.stream_disjoint_columns;
			AddPhysicalToMemo(distributed, required_properties, memo, result);
		}
		return result;
	}
};

} // namespace

RulePtr CreateWindowImplementation() {
	return std::make_shared<WindowImplementation>();
}

} // namespace cascades
} // namespace skein
