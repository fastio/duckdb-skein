// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/cascades/rule.hpp"

namespace skein {
namespace cascades {

namespace {

//! The join with its inputs swapped: LEFT and RIGHT change places, every column is of the other input, the output is
//! the same
std::shared_ptr<Step> CloneSwapped(const Step &join_step) {
	auto swapped = join_step.Clone();
	std::swap(swapped->input_headers[0], swapped->input_headers[1]);
	auto &join = swapped->join;
	// (the filter of a join's keys goes to its probe side, which is the other input now)
	join.filter_links.clear();
	if (join.join_kind == "LEFT") {
		join.join_kind = "RIGHT";
	} else if (join.join_kind == "RIGHT") {
		join.join_kind = "LEFT";
	}
	for (auto &predicate : join.predicates) {
		std::swap(predicate.left.from_left, predicate.left.from_right);
		std::swap(predicate.right.from_left, predicate.right.from_right);
	}
	// (the left input may be split while the right one is replicated)
	join.can_split_left_input = join.join_kind == "LEFT" || join.join_kind == "CROSS" || join.join_kind == "COMMA" ||
	                            (join.join_kind == "INNER" && join.strictness != "ANY");
	return swapped;
}

class JoinCommutativity : public Rule {
public:
	string GetName() const override {
		return "JoinCommutativity";
	}

	bool CheckPattern(const GroupExpressionPtr &expression, const ExpressionProperties &, const Memo &) const override {
		auto &step = *expression->GetStep();
		if (step.kind != StepKind::JOIN) {
			return false;
		}
		auto &join = step.join;
		// The closest value of an ASOF join is found per left row
		if (join.strictness == "ASOF") {
			return false;
		}
		// An inner join commutes only as ALL: ANY (one match at most) and RIGHT_ANY (the right keys once) depend
		// on which side is which, and the swap changes the kind only
		if (join.join_kind == "INNER") {
			return join.strictness == "ALL";
		}
		// `join_any_take_last_row` says which matching row an ANY join keeps, and that row is of the build side
		if (join.strictness == "ANY" && join.join_any_take_last_row) {
			return false;
		}
		return join.join_kind == "CROSS" || join.strictness == "SEMI" || join.strictness == "ANY" ||
		       join.strictness == "ANTI";
	}

	Promise GetPromise() const override {
		return 2000;
	}
	bool IsTransformation() const override {
		return true;
	}

protected:
	GroupExpressions ApplyImpl(const GroupExpressionPtr &expression, const ExpressionProperties &,
	                           Memo &memo) const override {
		if (expression->inputs.size() != 2) {
			throw Error(ErrorKind::LOGICAL,
			            "JoinCommutativity: expected 2 inputs for expression '" + expression->GetDescription() + "'");
		}
		auto &join_step = *expression->GetStep();
		auto swapped_join_step = CloneSwapped(join_step);
		SetStepDescription(*swapped_join_step, join_step.description + " swapped");

		auto expression_with_swapped_inputs = std::make_shared<GroupExpression>(StepPtr(swapped_join_step));
		expression_with_swapped_inputs->inputs.push_back(expression->inputs[1]);
		expression_with_swapped_inputs->inputs.push_back(expression->inputs[0]);
		// The swapped join is marked, or the rule would swap it back and forth
		expression_with_swapped_inputs->SetApplied(*this, ExpressionProperties());
		if (!memo.GetGroup(expression->group_id)->AddLogicalExpression(expression_with_swapped_inputs)) {
			return GroupExpressions();
		}
		return GroupExpressions {expression_with_swapped_inputs};
	}
};

} // namespace

RulePtr CreateJoinCommutativity() {
	return std::make_shared<JoinCommutativity>();
}

} // namespace cascades
} // namespace skein
