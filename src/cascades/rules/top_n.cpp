// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/cascades/rule.hpp"

namespace skein {
namespace cascades {

namespace {

//! A top-N is a full sort with a limit; the limit is the operator's, not the sorting property's. It runs on one
//! node (the input gathered, then the bounded sort), or, as the partial of a two-stage top-N, on each node with the
//! output still on all nodes and sorted, so that a sorted gather moves only the top rows of each node.
class TopNImplementation : public Rule {
public:
	string GetName() const override {
		return "TopN";
	}
	bool CheckPattern(const GroupExpressionPtr &expression, const ExpressionProperties &, const Memo &) const override {
		return IsTopNSort(*expression->GetStep());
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
		auto &sorting = expression->GetStep()->sorting;
		GroupExpressions result;

		auto make_variant = [&](size_t node_count) {
			auto implementation = std::make_shared<GroupExpression>(*expression);
			ExpressionProperties input_required;
			// The input as it is, not sorted
			input_required.distribution.node_count = node_count;
			implementation->inputs[0].required_properties = input_required;

			implementation->properties = ExpressionProperties();
			implementation->properties.distribution.node_count = node_count;
			implementation->properties.sorting = sorting.sort_description;
			// The bounded sort merges the streams of a node
			implementation->properties.stream_layout = StreamLayout::SINGLE;
			AddPhysicalToMemo(implementation, required_properties, memo, result);
		};

		if (sorting.partial_top_n) {
			for (size_t candidate : GetCandidateNodeCounts(memo.GetContext().cluster_node_count)) {
				make_variant(candidate);
			}
		} else {
			make_variant(1);
		}
		return result;
	}
};

//! Splits a top-N into a bounded sort per node and a limit on one node over their sorted merge:
//!   Sorting(limit L) on N nodes -> sorted gather -> Limit(L) on one node
class TwoStageTopN : public Rule {
public:
	string GetName() const override {
		return "TwoStageTopN";
	}
	bool CheckPattern(const GroupExpressionPtr &expression, const ExpressionProperties &,
	                  const Memo &memo) const override {
		// With `exact_rows_before_limit` the sorts of the nodes must count all their rows, and the limit below
		// cuts what collects those counts
		if (memo.GetContext().exact_rows_before_limit) {
			return false;
		}
		// Not the partial that this rule makes
		return IsTopNSort(*expression->GetStep()) && !expression->GetStep()->sorting.partial_top_n;
	}
	Promise GetPromise() const override {
		return 5000;
	}
	bool IsTransformation() const override {
		return true;
	}

protected:
	GroupExpressions ApplyImpl(const GroupExpressionPtr &expression, const ExpressionProperties &,
	                           Memo &memo) const override {
		if (expression->inputs.size() != 1) {
			throw Error(ErrorKind::LOGICAL,
			            "TwoStageTopN: expected 1 input for expression '" + expression->GetDescription() + "'");
		}
		auto &sorting_step = *expression->GetStep();

		// Phase 1: the same step, marked so that it is implemented per node and not split again
		auto partial_step = CloneStepForRule(sorting_step);
		partial_step->sorting.partial_top_n = true;
		auto partial_expression = std::make_shared<GroupExpression>(StepPtr(partial_step));

		// Phase 2: the limit over the merged partial runs. Its input is required sorted on one node, so the
		// distribution enforcer puts a sorted gather there.
		auto limit_step = std::make_shared<Step>();
		limit_step->kind = StepKind::LIMIT;
		limit_step->name = "Limit";
		limit_step->serialization_name = "Limit";
		limit_step->origin = sorting_step.origin;
		limit_step->input_headers.push_back(sorting_step.output_header);
		limit_step->has_output_header = true;
		limit_step->output_header = sorting_step.output_header;
		limit_step->limit.limit = sorting_step.sorting.limit;
		SetStepDescription(*limit_step, "TopN merge " + sorting_step.description);

		ExpressionProperties merge_input_required;
		merge_input_required.sorting = sorting_step.sorting.sort_description;
		merge_input_required.distribution.node_count = 1;
		auto final_expression = AddTwoStageSplit(memo, expression, partial_expression, std::move(limit_step),
		                                         std::move(merge_input_required));
		if (!final_expression) {
			return GroupExpressions();
		}
		return GroupExpressions {final_expression};
	}
};

} // namespace

RulePtr CreateTopNImplementation() {
	return std::make_shared<TopNImplementation>();
}

RulePtr CreateTwoStageTopN() {
	return std::make_shared<TwoStageTopN>();
}

} // namespace cascades
} // namespace skein
