// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/cascades/rule.hpp"

namespace skein {
namespace cascades {

namespace {

//! Makes a sort as an expression of the group over the group itself, with the sorting and the stream layout not
//! required of the input. Composes with the distribution enforcer: gather then sort, or sort on each node then a
//! gather that keeps the order.
class SortingEnforcer : public Rule {
public:
	string GetName() const override {
		return "SortingEnforcer";
	}

	bool CheckPattern(const GroupExpressionPtr &expression, const ExpressionProperties &required_properties,
	                  const Memo &) const override {
		// Without a required sorting there is nothing to build
		if (required_properties.sorting.empty()) {
			return false;
		}
		// The stream layout is this enforcer's too: a gap of the layout alone exists (streams disjoint on more
		// columns than required), and the sort closes both gaps
		return !ExpressionProperties::IsSortingSatisfiedBy(required_properties.sorting,
		                                                   expression->properties.sorting) ||
		       !ExpressionProperties::IsStreamLayoutSatisfiedBy(required_properties, expression->properties);
	}

	Promise GetPromise() const override {
		return 1000;
	}
	bool IsTransformation() const override {
		return false;
	}

protected:
	GroupExpressions ApplyImpl(const GroupExpressionPtr &expression, const ExpressionProperties &required_properties,
	                           Memo &memo) const override {
		auto &sort_description = required_properties.sorting;
		auto &input_header = expression->GetStep()->output_header;

		// Disjoint streams are made by splitting the streams by the required columns before the sort. The
		// columns must be a prefix of the sort, so that every partition is whole in one stream and each stream
		// stays sorted. When they are not, the plain sort still serves: one stream keeps every group whole.
		SortDescription partition_by;
		if (required_properties.stream_layout == StreamLayout::DISJOINT) {
			for (auto &sort_column : sort_description) {
				if (partition_by.size() == required_properties.stream_disjoint_columns.size()) {
					break;
				}
				bool is_disjoint_column = false;
				for (auto &column_set : required_properties.stream_disjoint_columns) {
					if (column_set.count(sort_column.column)) {
						is_disjoint_column = true;
						break;
					}
				}
				if (!is_disjoint_column) {
					break;
				}
				partition_by.push_back(sort_column);
			}
			if (partition_by.size() != required_properties.stream_disjoint_columns.size()) {
				partition_by.clear();
			}
		}

		// The input: the distribution of the source, no sorting and no layout. A row limit belongs to a limit
		// or a top-N, never to the sorting property.
		ExpressionProperties input_required = expression->properties;
		input_required.sorting.clear();
		input_required.sorting_for_window = false;
		input_required.stream_layout = StreamLayout::UNKNOWN;
		input_required.stream_disjoint_columns.clear();

		// The sort makes the layout: one merged stream, or streams split by the partition columns
		ExpressionProperties output_properties = expression->properties;
		output_properties.sorting = sort_description;
		// A sort for a window is not the plain sort by the same columns: it must not be dropped as its
		// duplicate, and a sorted gather above it must require the window sort again
		output_properties.sorting_for_window = required_properties.sorting_for_window;
		if (partition_by.empty()) {
			output_properties.stream_layout = StreamLayout::SINGLE;
			output_properties.stream_disjoint_columns.clear();
		} else {
			output_properties.SetDisjointStreams(required_properties.stream_disjoint_columns);
		}

		auto sorting_step = std::make_shared<Step>();
		sorting_step->kind = StepKind::SORTING;
		sorting_step->name = "Sorting";
		sorting_step->serialization_name = "Sorting";
		sorting_step->input_headers.push_back(input_header);
		sorting_step->has_output_header = true;
		sorting_step->output_header = input_header;
		sorting_step->sorting.sort_description = sort_description;
		sorting_step->sorting.partition_by = std::move(partition_by);
		sorting_step->sorting.window_sorting = required_properties.sorting_for_window;

		auto sort_expression = MakeEnforcerExpression(expression, std::move(sorting_step), std::move(input_required),
		                                              std::move(output_properties), required_properties);
		return AddPhysicalToMemo(sort_expression, required_properties, memo);
	}
};

} // namespace

RulePtr CreateSortingEnforcer() {
	return std::make_shared<SortingEnforcer>();
}

} // namespace cascades
} // namespace skein
