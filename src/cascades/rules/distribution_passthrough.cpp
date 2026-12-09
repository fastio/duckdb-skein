// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/cascades/rule.hpp"

namespace skein {
namespace cascades {

namespace {

//! The expressions of an Expression or a Filter, or nullptr
const ActionsDag *TryGetActionsDag(const Step *step) {
	if (step->kind == StepKind::EXPRESSION || step->kind == StepKind::FILTER) {
		return &step->expression.dag;
	}
	return nullptr;
}

//! Implements the steps that run on any split of their input: passes the required distribution to the input, and
//! makes candidates on all nodes. Also candidates that pass a required sorting to the input, so that the sort can
//! go below the step when that is cheaper.
class DistributionPassthrough : public Rule {
public:
	string GetName() const override {
		return "DistributionPassthrough";
	}

	bool CheckPattern(const GroupExpressionPtr &expression, const ExpressionProperties &, const Memo &) const override {
		return IsDistributionPassthroughStep(*expression->GetStep());
	}

	Promise GetPromise() const override {
		return 1;
	}
	bool IsTransformation() const override {
		return false;
	}

protected:
	GroupExpressions ApplyImpl(const GroupExpressionPtr &expression, const ExpressionProperties &required_properties,
	                           Memo &memo) const override {
		GroupExpressions result;
		const ActionsDag *dag = TryGetActionsDag(expression->GetStep());

		// A function that gives another value per block or per call gives other values when the stream is split
		// among nodes or computed again per replica: such a step runs on one node only
		if (dag && expression->GetStep()->expression.has_nondeterministic) {
			if (auto implementation_expression = TryCreateAtDistribution(expression, DistributionDescription())) {
				AddPhysicalToMemo(implementation_expression, required_properties, memo, result);
			}
			return result;
		}

		// At the distribution that the parent requires
		bool at_required = false;
		if (auto implementation_expression = TryCreateAtDistribution(expression, required_properties.distribution)) {
			AddPhysicalToMemo(implementation_expression, required_properties, memo, result);
			at_required = true;
		}

		// And at every candidate node count
		auto candidates = GetCandidateNodeCounts(memo.GetContext().cluster_node_count);
		for (size_t candidate : candidates) {
			// (see OptimizerContext::passthrough_at_required_count)
			if (candidate == required_properties.distribution.node_count &&
			    (at_required || !memo.GetContext().passthrough_at_required_count)) {
				continue;
			}
			DistributionDescription distribution;
			distribution.node_count = candidate;
			if (auto implementation_expression = TryCreateAtDistribution(expression, distribution)) {
				AddPhysicalToMemo(implementation_expression, required_properties, memo, result);
			}
		}

		// The sorting passed to the input (its columns as the input names them). Competes with the unsorted
		// candidates under a sorting enforcer.
		if (required_properties.sorting.empty()) {
			return result;
		}
		SortDescription input_sorting = required_properties.sorting;
		bool can_translate = !dag || TranslateSortDescription(*dag, input_sorting);

		// The step keeps rows within their stream, so a required stream layout is passed on too: the input
		// delivers it and the output has it. Disjoint columns that do not map through the expressions become a
		// requirement of one stream, which delivers every layout.
		StreamLayout input_layout = required_properties.stream_layout;
		DistributionColumns input_disjoint_columns = required_properties.stream_disjoint_columns;
		if (input_layout == StreamLayout::DISJOINT && dag &&
		    !TranslateDistributionColumns(*dag, input_disjoint_columns)) {
			input_layout = StreamLayout::SINGLE;
			input_disjoint_columns.clear();
		}
		if (!can_translate) {
			return result;
		}

		auto create_sorted_variant = [&](const DistributionDescription &input_distribution,
		                                 const DistributionDescription &output_distribution) {
			auto sorted_implementation = std::make_shared<GroupExpression>(*expression);
			auto &sorted_input_properties = sorted_implementation->inputs[0].required_properties;

			sorted_input_properties.distribution = input_distribution;
			sorted_input_properties.sorting = input_sorting;
			// The sort that is passed to the input is still the sort of the window above
			sorted_input_properties.sorting_for_window = required_properties.sorting_for_window;
			// The translation renames columns, so the order of the sets is made anew
			if (input_layout == StreamLayout::DISJOINT) {
				sorted_input_properties.SetDisjointStreams(input_disjoint_columns);
			} else {
				sorted_input_properties.stream_layout = input_layout;
				sorted_input_properties.stream_disjoint_columns.clear();
			}

			sorted_implementation->properties.distribution = output_distribution;
			sorted_implementation->properties.sorting = required_properties.sorting;
			sorted_implementation->properties.sorting_for_window = required_properties.sorting_for_window;
			sorted_implementation->properties.stream_layout = required_properties.stream_layout;
			sorted_implementation->properties.stream_disjoint_columns = required_properties.stream_disjoint_columns;

			AddPhysicalToMemo(sorted_implementation, required_properties, memo, result);
		};

		for (size_t candidate : candidates) {
			DistributionDescription distribution;
			distribution.node_count = candidate;
			create_sorted_variant(distribution, distribution);
		}
		create_sorted_variant(DistributionDescription(), DistributionDescription());

		// A sorted candidate at the whole required distribution, its columns translated through the step as in
		// `TryCreateAtDistribution`. Without it a sort below this step could never serve a consumer that requires
		// a distribution by columns (a window per node): the shuffle and the sort would always be above this
		// step, also when the input can deliver both below it.
		if (!required_properties.distribution.columns.empty()) {
			DistributionDescription translated = required_properties.distribution;
			if (!dag || TranslateDistributionColumns(*dag, translated.columns)) {
				create_sorted_variant(translated, required_properties.distribution);
			}
		}
		return result;
	}

private:
	GroupExpressionPtr TryCreateAtDistribution(const GroupExpressionPtr &expression,
	                                           const DistributionDescription &distribution) const {
		// A sorting that ingestion put on the input does not go with several nodes: each node would sort its part
		if (!expression->inputs[0].required_properties.sorting.empty() && distribution.node_count > 1) {
			return nullptr;
		}

		auto implementation_expression = std::make_shared<GroupExpression>(*expression);
		auto &input_properties = implementation_expression->inputs[0].required_properties;
		if (input_properties.sorting.empty()) {
			input_properties.distribution = distribution;
			// The distribution columns as the input names them
			if (!input_properties.distribution.columns.empty()) {
				const ActionsDag *dag = TryGetActionsDag(implementation_expression->GetStep());
				if (dag && !TranslateDistributionColumns(*dag, input_properties.distribution.columns)) {
					// A distribution column does not map through the step
					return nullptr;
				}
			}
			implementation_expression->properties.distribution = distribution;
		}
		return implementation_expression;
	}
};

} // namespace

RulePtr CreateDistributionPassthrough() {
	return std::make_shared<DistributionPassthrough>();
}

} // namespace cascades
} // namespace skein
