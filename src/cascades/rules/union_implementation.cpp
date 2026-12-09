// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/cascades/rule.hpp"

#include <algorithm>

namespace skein {
namespace cascades {

namespace {

//! UNION ALL puts its inputs one after another, so the union of the share that a node has of every input is the
//! share of that node of the result: the work above it stays on all nodes. Only a union that the query asks for
//! runs on several nodes, and only when its inputs have no requirements of their own.
class UnionImplementation : public Rule {
public:
	string GetName() const override {
		return "Union";
	}

	bool CheckPattern(const GroupExpressionPtr &expression, const ExpressionProperties &, const Memo &) const override {
		return expression->GetStep()->kind == StepKind::UNION;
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
		AddPhysicalToMemo(std::make_shared<GroupExpression>(*expression), required_properties, memo, result);

		if (!expression->GetStep()->narrowing_allowed) {
			return result;
		}
		for (auto &input : expression->inputs) {
			if (!(input.required_properties == ExpressionProperties())) {
				return result;
			}
		}

		auto node_counts = GetCandidateNodeCounts(memo.GetContext().cluster_node_count);
		if (required_properties.distribution.node_count > 1 &&
		    std::find(node_counts.begin(), node_counts.end(), required_properties.distribution.node_count) ==
		        node_counts.end()) {
			node_counts.push_back(required_properties.distribution.node_count);
		}

		for (size_t node_count : node_counts) {
			auto implementation = std::make_shared<GroupExpression>(*expression);
			for (auto &input : implementation->inputs) {
				input.required_properties.distribution.node_count = node_count;
			}
			implementation->properties.distribution.node_count = node_count;
			AddPhysicalToMemo(implementation, required_properties, memo, result);
		}
		return result;
	}
};

} // namespace

RulePtr CreateUnionImplementation() {
	return std::make_shared<UnionImplementation>();
}

} // namespace cascades
} // namespace skein
