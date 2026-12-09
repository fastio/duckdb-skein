// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// Extension rules
//
// They are registered by Optimizer::RegisterSkeinExtensionRules, which the replay of a case file does not call: a
// case is searched with the base rules only. Each of them only adds candidates to a group, for
// steps that say so with fields that the base rules do not read.
//===----------------------------------------------------------------------===//
#include "skein/cascades/optimizer.hpp"
#include "skein/cascades/rule.hpp"

namespace skein {
namespace cascades {

namespace {

//! The read of rows that are on the nodes already, spread by some of their columns (ReadInfo::distributed_by): what
//! a materialized CTE whose last step merges by those columns left there. Like the parallel read, with that
//! distribution promised, so that a join or an aggregation by the same columns reads the rows where they are.
class DistributedReadImplementation : public Rule {
public:
	string GetName() const override {
		return "DistributedRead";
	}
	bool CheckPattern(const GroupExpressionPtr &expression, const ExpressionProperties &required_properties,
	                  const Memo &memo) const override {
		auto &step = *expression->GetStep();
		return step.kind == StepKind::READ && !step.read.distributed_by.empty() &&
		       !required_properties.distribution.is_replicated && memo.GetContext().cluster_node_count > 1;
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
		// (at the node count of the cluster, whatever is required: the enforcer gathers for one node)
		const size_t node_count = memo.GetContext().cluster_node_count;
		auto variant =
		    TryMakeBucketedReadVariant(expression, node_count, node_count, GetStrategy(StrategyId::PARALLEL_READ),
		                               "ParallelRead by keys", false, memo);
		if (!variant) {
			return GroupExpressions();
		}
		auto &read = expression->GetStep()->read;
		auto &distribution = variant->properties.distribution;
		for (auto &column : read.distributed_by) {
			distribution.columns.push_back(NameSet {column});
		}
		distribution.hash_type_names = read.distributed_hash_types;
		return AddPhysicalToMemo(variant, required_properties, memo);
	}
};

//! INTERSECT and EXCEPT on several nodes: every input split by the hash of all its columns, so that equal rows of
//! all inputs are on one node, where the set operation of the shares is the share of the result. With ALL too: the
//! copies of a row are all on its node. Only for a step whose rows hash alike in every input (Step::rows_hash_alike).
class ShuffleSetOperation : public Rule {
public:
	string GetName() const override {
		return "ShuffleSetOperation";
	}
	bool CheckPattern(const GroupExpressionPtr &expression, const ExpressionProperties &,
	                  const Memo &memo) const override {
		auto &step = *expression->GetStep();
		if (step.kind != StepKind::INTERSECT_OR_EXCEPT || !step.rows_hash_alike || expression->strategy != nullptr ||
		    !expression->description_suffix.empty() || memo.GetContext().cluster_node_count < 2) {
			return false;
		}
		if (!step.has_output_header || step.output_header.empty() ||
		    step.input_headers.size() != expression->inputs.size()) {
			return false;
		}
		for (auto &header : step.input_headers) {
			if (header.size() != step.output_header.size()) {
				return false;
			}
			for (auto &column : header) {
				if (column.breaks_hash_sharding) {
					return false;
				}
			}
		}
		return true;
	}
	Promise GetPromise() const override {
		return 2;
	}
	bool IsTransformation() const override {
		return false;
	}

protected:
	GroupExpressions ApplyImpl(const GroupExpressionPtr &expression, const ExpressionProperties &required_properties,
	                           Memo &memo) const override {
		auto &step = *expression->GetStep();
		GroupExpressions result;
		for (size_t node_count : GetCandidateNodeCounts(memo.GetContext().cluster_node_count)) {
			auto alternative = std::make_shared<GroupExpression>(*expression);
			alternative->description_suffix = "shuffled";
			for (size_t input = 0; input < alternative->inputs.size(); input++) {
				DistributionDescription distribution;
				distribution.node_count = node_count;
				for (auto &column : step.input_headers[input]) {
					distribution.columns.push_back(NameSet {column.name});
				}
				alternative->inputs[input].required_properties.distribution = std::move(distribution);
			}
			// A row of the result is a row of the first input, on the node of the hash of its columns
			DistributionDescription output;
			output.node_count = node_count;
			for (auto &column : step.output_header) {
				output.columns.push_back(NameSet {column.name});
			}
			alternative->properties.distribution = std::move(output);
			AddPhysicalToMemo(alternative, required_properties, memo, result);
		}
		return result;
	}
};

//! The keys a MARK or SINGLE join may be shuffled by: pairs of columns, one of each side. Empty when the join must
//! see all right rows for a left row.
//!   - SINGLE (a left row with its only match, or with nulls): the matches of a left row have its keys, so they are
//!     on its node whatever the other conditions are, and so is the second match that makes the join fail.
//!   - MARK (a left row with whether it has a match): TRUE, FALSE or NULL. With `=` a row without a match is NULL when
//!     any right row has a null key, wherever that row is: such a join is not shuffled. When every condition is
//!     `<=>` (IS NOT DISTINCT FROM, as for the columns of a correlated sub-query) nulls are values like others, the
//!     mark is never NULL, and the right rows that decide it have the keys of the left row.
static vector<const JoinPredicate *> SubqueryJoinKeys(const JoinInfo &join) {
	vector<const JoinPredicate *> keys;
	const bool mark = join.strictness == "MARK";
	for (auto &predicate : join.predicates) {
		const bool key = predicate.binary && predicate.exact_equality && predicate.types_equal &&
		                 predicate.left.from_left && predicate.right.from_right &&
		                 (predicate.op == "<=>" || (!mark && predicate.op == "="));
		if (key) {
			keys.push_back(&predicate);
		} else if (mark) {
			return vector<const JoinPredicate *>();
		}
	}
	return keys;
}

//! A MARK or SINGLE join with both inputs split by its keys (SubqueryJoinKeys), by all of them or by one. The hash
//! join rule only runs them on one node or with the right side on every node.
class SubqueryJoinShuffle : public Rule {
public:
	string GetName() const override {
		return "SubqueryJoinShuffle";
	}
	bool CheckPattern(const GroupExpressionPtr &expression, const ExpressionProperties &,
	                  const Memo &memo) const override {
		auto &step = *expression->GetStep();
		if (step.kind != StepKind::JOIN || expression->strategy != nullptr || expression->inputs.size() != 2 ||
		    memo.GetContext().cluster_node_count < 2) {
			return false;
		}
		auto &join = step.join;
		return (join.strictness == "MARK" || join.strictness == "SINGLE") && join.allows_hash_family &&
		       !join.has_nondeterministic && !SubqueryJoinKeys(join).empty();
	}
	Promise GetPromise() const override {
		return 1999;
	}
	bool IsTransformation() const override {
		return false;
	}

protected:
	GroupExpressions ApplyImpl(const GroupExpressionPtr &expression, const ExpressionProperties &required_properties,
	                           Memo &memo) const override {
		auto keys = SubqueryJoinKeys(expression->GetStep()->join);
		GroupExpressions result;
		auto add = [&](size_t node_count, const vector<const JoinPredicate *> &by, string suffix) {
			auto alternative = std::make_shared<GroupExpression>(*expression);
			alternative->strategy = GetStrategy(StrategyId::SHUFFLE_JOIN);
			alternative->description_suffix = std::move(suffix);
			DistributionDescription left, right;
			left.node_count = node_count;
			right.node_count = node_count;
			for (auto key : by) {
				left.columns.push_back(NameSet {key->left.column});
				right.columns.push_back(NameSet {key->right.column});
			}
			// Every left row is returned once, where it is: the result is split as the left input
			alternative->properties.distribution = left;
			alternative->inputs[0].required_properties.distribution = std::move(left);
			alternative->inputs[1].required_properties.distribution = std::move(right);
			AddPhysicalToMemo(alternative, required_properties, memo, result);
		};
		for (size_t node_count : GetCandidateNodeCounts(memo.GetContext().cluster_node_count)) {
			add(node_count, keys, string());
			if (keys.size() < 2) {
				continue;
			}
			for (auto key : keys) {
				add(node_count, {key}, "(by " + key->left.column + ")");
			}
		}
		return result;
	}
};

} // namespace

void Optimizer::RegisterSkeinExtensionRules() {
	AddRule(std::make_shared<DistributedReadImplementation>());
	AddRule(std::make_shared<ShuffleSetOperation>());
	AddRule(std::make_shared<SubqueryJoinShuffle>());
}

} // namespace cascades
} // namespace skein
