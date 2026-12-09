// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/cascades/rule.hpp"

namespace skein {
namespace cascades {

namespace {

//! The rule for steps that no other rule implements: one implementation on one node, with no distribution passed
//! to the input. Steps that run on any split of their input are the distribution passthrough's.
class DefaultImplementation : public Rule {
public:
	string GetName() const override {
		return "DefaultImplementation";
	}

	bool CheckPattern(const GroupExpressionPtr &expression, const ExpressionProperties &, const Memo &) const override {
		auto &step = *expression->GetStep();
		// Steps with rules of their own
		switch (step.kind) {
		case StepKind::AGGREGATING:
		case StepKind::DISTINCT:
		case StepKind::MERGING_AGGREGATED:
		case StepKind::JOIN:
		case StepKind::WINDOW:
		case StepKind::READ:
		case StepKind::UNION:
			return false;
		default:
			break;
		}
		// A top-N is the top-N rule's; any other sort that is left in the memo runs on one node
		if (IsTopNSort(step)) {
			return false;
		}
		return !IsDistributionPassthroughStep(step);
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
		// The output stays on one node
		return AddPhysicalToMemo(std::make_shared<GroupExpression>(*expression), required_properties, memo);
	}
};

} // namespace

RulePtr CreateDefaultImplementation() {
	return std::make_shared<DefaultImplementation>();
}

} // namespace cascades
} // namespace skein
