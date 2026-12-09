// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/cascades/rule.hpp"

namespace skein {
namespace cascades {

namespace {

//! The implementations of a final DISTINCT:
//!   - local: the whole input on one node (always);
//!   - shuffle: the input split by the DISTINCT columns, by all of them or by one, so that equal rows meet on one
//!     node and each node deduplicates its share.
//! The preliminary DISTINCT below deduplicates each stream on its own and runs wherever its input is.
class DistinctImplementation : public Rule {
public:
	string GetName() const override {
		return "Distinct";
	}

	bool CheckPattern(const GroupExpressionPtr &expression, const ExpressionProperties &, const Memo &) const override {
		auto &step = *expression->GetStep();
		return step.kind == StepKind::DISTINCT && !step.distinct.preliminary && expression->strategy == nullptr;
	}

	Promise GetPromise() const override {
		return 3000;
	}
	bool IsTransformation() const override {
		return false;
	}

protected:
	GroupExpressions ApplyImpl(const GroupExpressionPtr &expression, const ExpressionProperties &required_properties,
	                           Memo &memo) const override {
		auto &step = *expression->GetStep();
		GroupExpressions result;

		auto add_alternative = [&](const ImplementationStrategy *strategy, const DistributionDescription &distribution,
		                           const string &strategy_name) {
			auto new_step = step.Clone();
			SetStepDescription(*new_step,
			                   step.description.empty() ? strategy_name : strategy_name + " " + step.description);
			auto alternative = std::make_shared<GroupExpression>(*expression);
			alternative->plan_step = std::move(new_step);
			alternative->strategy = strategy;
			alternative->inputs[0].required_properties.distribution = distribution;
			alternative->properties.distribution = distribution;
			AddPhysicalToMemo(alternative, required_properties, memo, result);
		};

		add_alternative(GetStrategy(StrategyId::LOCAL_DISTINCT), DistributionDescription(), "Local");

		// A DISTINCT that keeps the order of its input stays on one node: the shares of the nodes would mix when
		// gathered. So does one with a limit on its set: each node would check it on its share only.
		auto &columns = step.distinct.columns;
		const bool has_size_limits = step.distinct.max_rows != 0 || step.distinct.max_bytes != 0;
		if (step.distinct.preserves_input_order || has_size_limits || columns.empty()) {
			return result;
		}

		for (size_t node_count : GetCandidateNodeCounts(memo.GetContext().cluster_node_count)) {
			DistributionDescription by_all_columns;
			by_all_columns.node_count = node_count;
			for (auto &column : columns) {
				by_all_columns.columns.push_back(NameSet {column});
			}
			add_alternative(GetStrategy(StrategyId::SHUFFLE_DISTINCT), by_all_columns, "Shuffle");

			// Rows equal in all columns are equal in any one of them, so a split by one column brings equal
			// rows together too, and lets the input keep a split that it has
			if (columns.size() < 2) {
				continue;
			}
			for (auto &column : columns) {
				DistributionDescription by_one_column;
				by_one_column.node_count = node_count;
				by_one_column.columns.push_back(NameSet {column});
				add_alternative(GetStrategy(StrategyId::SHUFFLE_DISTINCT), by_one_column,
				                "Shuffle (by " + column + ")");
			}
		}
		return result;
	}
};

} // namespace

RulePtr CreateDistinctImplementation() {
	return std::make_shared<DistinctImplementation>();
}

} // namespace cascades
} // namespace skein
