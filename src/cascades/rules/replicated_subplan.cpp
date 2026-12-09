// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/cascades/rule.hpp"

namespace skein {
namespace cascades {

namespace {

//! Whether the step gives the same result on every node when it runs over the same inputs. A step that is not
//! proven to is not: reads have a rule of their own, per-row steps the distribution passthrough, a top-N and a
//! limit pick different rows on different nodes, and aggregations can differ in the order of what they add up.
bool IsReplicationSafe(const Step &step) {
	if (step.kind != StepKind::JOIN) {
		return false;
	}
	// An ANY join keeps one arbitrary matching row per key when the build side has the key twice; which one
	// depends on the order of the parallel build
	if (step.join.strictness == "ANY" || step.join.strictness == "RIGHT_ANY") {
		return false;
	}
	// A hash join is otherwise deterministic, unless a function of its condition is not
	return !step.join.has_nondeterministic;
}

//! Computes a step on every node again instead of once and broadcasting the result: all inputs are required
//! replicated, and so is the output. Only when the parent requires a replicated result: the candidate satisfies
//! nothing else.
class ReplicatedSubplanImplementation : public Rule {
public:
	string GetName() const override {
		return "ReplicatedSubplan";
	}

	bool CheckPattern(const GroupExpressionPtr &expression, const ExpressionProperties &required_properties,
	                  const Memo &) const override {
		return required_properties.distribution.is_replicated && required_properties.distribution.node_count > 1 &&
		       required_properties.distribution.columns.empty() && expression->strategy == nullptr &&
		       expression->GetStep() && IsReplicationSafe(*expression->GetStep());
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
		DistributionDescription replicated_distribution;
		replicated_distribution.node_count = required_properties.distribution.node_count;
		replicated_distribution.is_replicated = true;

		auto replicated_expression = std::make_shared<GroupExpression>(*expression);
		replicated_expression->strategy = GetStrategy(StrategyId::REPLICATED_SUBPLAN);
		for (auto &input : replicated_expression->inputs) {
			input.required_properties.distribution = replicated_distribution;
		}
		replicated_expression->properties.distribution = replicated_distribution;
		return AddPhysicalToMemo(replicated_expression, required_properties, memo);
	}
};

} // namespace

RulePtr CreateReplicatedSubplanImplementation() {
	return std::make_shared<ReplicatedSubplanImplementation>();
}

} // namespace cascades
} // namespace skein
