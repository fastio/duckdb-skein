// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/cascades/rule.hpp"

namespace skein {
namespace cascades {

namespace {

//! All implementations of a hash join:
//!   - local: both inputs on one node (always);
//!   - broadcast: the left input split among N nodes in any way, the right one replicated;
//!   - shuffle: both inputs split by the join keys (a join with equality keys only).
//! On a cluster of one node the three are the same plan, and only the local one is made.
class HashJoinImplementation : public Rule {
public:
	string GetName() const override {
		return "HashJoin";
	}

	bool CheckPattern(const GroupExpressionPtr &expression, const ExpressionProperties &, const Memo &) const override {
		return expression->GetStep()->kind == StepKind::JOIN && expression->strategy == nullptr;
	}

	Promise GetPromise() const override {
		return 2000;
	}
	bool IsTransformation() const override {
		return false;
	}

protected:
	GroupExpressions ApplyImpl(const GroupExpressionPtr &expression, const ExpressionProperties &required_properties,
	                           Memo &memo) const override;
};

//! A side is preserved when the join never gives a row with that side filled with nulls or defaults: its key
//! columns are real values in every row of the output. Only the key columns of a preserved side can be given as the
//! distribution of the output of a shuffle join.
bool JoinPreservesLeftSide(const string &kind) {
	return kind == "INNER" || kind == "LEFT" || kind == "CROSS" || kind == "COMMA";
}

bool JoinPreservesRightSide(const string &kind) {
	return kind == "INNER" || kind == "RIGHT" || kind == "CROSS" || kind == "COMMA";
}

//! One method per strategy
class StrategyEnumerator {
public:
	StrategyEnumerator(const HashJoinImplementation &rule_p, const GroupExpressionPtr &expression_p,
	                   const ExpressionProperties &required_properties_p, Memo &memo_p, GroupExpressions &result_p)
	    : rule(rule_p), expression(expression_p), join_step(*expression_p->GetStep()),
	      required_properties(required_properties_p), memo(memo_p), result(result_p) {
		ExtractEquiJoinKeys();
		left_preserved = JoinPreservesLeftSide(join_step.join.join_kind);
		right_preserved = JoinPreservesRightSide(join_step.join.join_kind);
	}

	//! Both inputs on one node
	void AddLocalJoin() {
		DistributionDescription single_node;
		AddAlternative(GetStrategy(StrategyId::LOCAL_JOIN), single_node, single_node, single_node, string());
	}

	void AddBroadcastJoins(size_t node_count);
	void AddShuffleJoin(size_t node_count);
	void AddSingleKeyShuffleJoins(size_t node_count);

	bool HasEquiKeys() const {
		return !equi_keys.empty();
	}
	bool HasMultipleEquiKeys() const {
		return equi_keys.size() >= 2;
	}
	//! A join that is a set operation removes duplicates only among the rows that it sees, so its left side must
	//! not be split
	bool IsBroadcastSafe() const {
		return join_step.join.can_split_left_input && join_step.join.set_operation == "None";
	}
	//! OptimizerContext::broadcast_row_limit: the right side is estimated too large to give all of it to each of
	//! `node_count` nodes. Never for a join without equality keys, which cannot be shuffled instead.
	bool IsBroadcastTooLarge(size_t node_count) const {
		auto &context = memo.GetContext();
		if (context.broadcast_row_limit <= 0 || !HasEquiKeys()) {
			return false;
		}
		// (the statistics of the inputs are derived before a rule is applied)
		auto left_group = memo.GetGroup(expression->inputs[0].group_id);
		auto right_group = memo.GetGroup(expression->inputs[1].group_id);
		if (!left_group->statistics.HasValue() || !right_group->statistics.HasValue()) {
			return false;
		}
		auto &left = *left_group->statistics;
		auto &right = *right_group->statistics;
		if (right.estimated_row_count <= context.broadcast_row_limit) {
			return false;
		}
		const auto left_bytes = left.estimated_row_count * left.estimated_bytes_per_row;
		const auto right_bytes = right.estimated_row_count * right.estimated_bytes_per_row;
		return left_bytes < right_bytes * static_cast<double>(node_count) * context.broadcast_left_scale_factor;
	}

private:
	//! `hash_type_name` is the least supertype that both sides are cast to before hashing when their types differ
	//! (the sides would hash into different buckets otherwise); empty when they are the same
	struct JoinKeyPair {
		string left;
		string right;
		string hash_type_name;
		string raw_type_name;
	};

	void ExtractEquiJoinKeys() {
		// (a MARK or SINGLE join asks all right rows about a left row, so it has no keys to split its inputs by)
		if (join_step.join.strictness == "MARK" || join_step.join.strictness == "SINGLE") {
			return;
		}
		for (auto &predicate : join_step.join.predicates) {
			// `<=>` (IS NOT DISTINCT FROM, as for the columns of a correlated sub-query) is a key as `=` is: nulls
			// hash as one value, so the rows that it matches are on one node too
			if (!predicate.binary || (predicate.op != "=" && predicate.op != "<=>")) {
				continue;
			}
			const JoinSide *left = &predicate.left;
			const JoinSide *right = &predicate.right;
			if (left->from_right && right->from_left) {
				std::swap(left, right);
			} else if (!left->from_left || !right->from_right) {
				continue;
			}
			// The shuffle hashes the keys after a cast. For a pair that the join does not compare exactly
			// (FixedString and String) rows that match would hash differently and be on different nodes.
			if (!predicate.exact_equality) {
				continue;
			}
			string hash_type_name;
			if (!predicate.types_equal) {
				// Keys without a common supertype are left out
				if (!predicate.has_least_supertype) {
					continue;
				}
				hash_type_name = predicate.least_supertype;
				needs_hash_cast = true;
			}
			equi_keys.push_back({left->column, right->column, std::move(hash_type_name), left->type});
		}
	}

	//! The logical join as a physical one with the strategy and the distributions
	void AddAlternative(const ImplementationStrategy *strategy, const DistributionDescription &left_distribution,
	                    const DistributionDescription &right_distribution,
	                    const DistributionDescription &output_distribution, string description_suffix) {
		auto alternative = std::make_shared<GroupExpression>(*expression);
		alternative->strategy = strategy;
		alternative->description_suffix = std::move(description_suffix);
		alternative->inputs[0].required_properties.distribution = left_distribution;
		alternative->inputs[1].required_properties.distribution = right_distribution;
		alternative->properties.distribution = output_distribution;
		rule.AddPhysicalToMemo(alternative, required_properties, memo, result);
	}

	const HashJoinImplementation &rule;
	GroupExpressionPtr expression;
	const Step &join_step;
	const ExpressionProperties &required_properties;
	Memo &memo;
	GroupExpressions &result;
	vector<JoinKeyPair> equi_keys;
	bool needs_hash_cast = false;
	bool left_preserved = false;
	bool right_preserved = false;
};

//! The left input split among N nodes in any way, the right one replicated to all of them
void StrategyEnumerator::AddBroadcastJoins(size_t node_count) {
	DistributionDescription left_distribution;
	left_distribution.node_count = node_count;

	DistributionDescription right_distribution;
	right_distribution.node_count = node_count;
	right_distribution.is_replicated = true;

	// The output has no distribution columns: the left input may be split in any way
	AddAlternative(GetStrategy(StrategyId::BROADCAST_JOIN), left_distribution, right_distribution, left_distribution,
	               string());

	// With keys: when every distribution column that the parent requires maps to an equality key or to a column
	// of the left side that reaches the output, the left input is required split by those columns and the
	// output has them. Every output row stays on the node of its left row, so the split holds; without this
	// candidate the requirement of the parent would always cost a shuffle of the joined rows.
	if (required_properties.distribution.columns.empty() || required_properties.distribution.is_replicated ||
	    required_properties.distribution.node_count != node_count) {
		return;
	}

	auto &left_header = join_step.input_headers.front();
	auto &right_header = join_step.input_headers.back();
	auto &output_header = join_step.output_header;

	// A left column carries its split to the output when it reaches the output unchanged and cannot be taken
	// for a column of the right side
	auto is_surviving_left_column = [&](const string &name) {
		auto left_column = FindColumn(left_header, name);
		auto output_column = FindColumn(output_header, name);
		if (!left_column || FindColumn(right_header, name) || !output_column) {
			return false;
		}
		return left_column->type == output_column->type;
	};

	DistributionDescription keyed_left_distribution;
	keyed_left_distribution.node_count = node_count;
	keyed_left_distribution.without_enforcer = required_properties.distribution.without_enforcer;
	DistributionDescription keyed_output_distribution;
	keyed_output_distribution.node_count = node_count;

	for (auto &required_column_set : required_properties.distribution.columns) {
		bool found = false;
		for (auto &key : equi_keys) {
			// A key that is cast never serves the requirement of the parent, which names no types
			if (!key.hash_type_name.empty()) {
				continue;
			}
			if (required_column_set.count(key.left) || (right_preserved && required_column_set.count(key.right))) {
				keyed_left_distribution.columns.push_back(NameSet {key.left});
				NameSet output_key;
				output_key.insert(key.left);
				// The right name is an equal key only when no right values filled with nulls can be there
				if (right_preserved) {
					output_key.insert(key.right);
				}
				keyed_output_distribution.columns.push_back(std::move(output_key));
				found = true;
				break;
			}
		}
		if (!found) {
			for (auto &required_column : required_column_set) {
				if (is_surviving_left_column(required_column)) {
					keyed_left_distribution.columns.push_back(NameSet {required_column});
					keyed_output_distribution.columns.push_back(NameSet {required_column});
					found = true;
					break;
				}
			}
		}
		if (!found) {
			return;
		}
	}

	// The join does not move the left rows, so it keeps a split whose keys are cast before hashing too
	keyed_left_distribution.hash_type_names = required_properties.distribution.hash_type_names;
	keyed_output_distribution.hash_type_names = required_properties.distribution.hash_type_names;

	AddAlternative(GetStrategy(StrategyId::BROADCAST_JOIN), keyed_left_distribution, right_distribution,
	               keyed_output_distribution, string());
}

//! Both inputs split by the columns of the join keys
void StrategyEnumerator::AddShuffleJoin(size_t node_count) {
	// When a key is cast, the type is named for every key, so that the lists of both sides stay in key order
	auto hash_type_for = [](const JoinKeyPair &key) -> const string & {
		return key.hash_type_name.empty() ? key.raw_type_name : key.hash_type_name;
	};

	DistributionDescription left_distribution;
	left_distribution.node_count = node_count;
	DistributionDescription right_distribution;
	right_distribution.node_count = node_count;
	DistributionDescription output_distribution;
	output_distribution.node_count = node_count;

	auto add_key = [&](const JoinKeyPair &key) {
		left_distribution.columns.push_back(NameSet {key.left});
		right_distribution.columns.push_back(NameSet {key.right});
		if (needs_hash_cast) {
			left_distribution.hash_type_names.push_back(hash_type_for(key));
			right_distribution.hash_type_names.push_back(hash_type_for(key));
		}
		// The split of the output only by the preserved sides
		NameSet output_key;
		if (left_preserved) {
			output_key.insert(key.left);
		}
		if (right_preserved) {
			output_key.insert(key.right);
		}
		if (!output_key.empty()) {
			output_distribution.columns.push_back(std::move(output_key));
			if (needs_hash_cast) {
				output_distribution.hash_type_names.push_back(hash_type_for(key));
			}
		}
	};
	auto clear_keys = [&]() {
		left_distribution.columns.clear();
		right_distribution.columns.clear();
		output_distribution.columns.clear();
		left_distribution.hash_type_names.clear();
		right_distribution.hash_type_names.clear();
		output_distribution.hash_type_names.clear();
	};

	// When the parent requires distribution columns, they are matched to join keys, so that the output of the
	// join serves the requirement as it is; all keys when not every one of them matches
	bool all_matched = !required_properties.distribution.columns.empty();
	for (auto &required_column_set : required_properties.distribution.columns) {
		bool found = false;
		for (auto &key : equi_keys) {
			if (required_column_set.count(key.left) || required_column_set.count(key.right)) {
				add_key(key);
				found = true;
				break;
			}
		}
		if (!found) {
			all_matched = false;
			break;
		}
	}
	if (!all_matched) {
		clear_keys();
		for (auto &key : equi_keys) {
			add_key(key);
		}
	}

	AddAlternative(GetStrategy(StrategyId::SHUFFLE_JOIN), left_distribution, right_distribution, output_distribution,
	               string());
}

//! For a join with two keys or more, a shuffle by each single pair of keys: the cost picks it when an input is
//! split by that key already. Rows that match are on one node as their first keys are equal; the other keys are
//! compared in the hash table.
void StrategyEnumerator::AddSingleKeyShuffleJoins(size_t node_count) {
	for (auto &key : equi_keys) {
		DistributionDescription left_distribution;
		left_distribution.node_count = node_count;
		left_distribution.columns.push_back(NameSet {key.left});

		DistributionDescription right_distribution;
		right_distribution.node_count = node_count;
		right_distribution.columns.push_back(NameSet {key.right});

		DistributionDescription output_distribution;
		output_distribution.node_count = node_count;
		NameSet output_key;
		if (left_preserved) {
			output_key.insert(key.left);
		}
		if (right_preserved) {
			output_key.insert(key.right);
		}

		if (!key.hash_type_name.empty()) {
			left_distribution.hash_type_names.push_back(key.hash_type_name);
			right_distribution.hash_type_names.push_back(key.hash_type_name);
		}
		if (!output_key.empty()) {
			output_distribution.columns.push_back(std::move(output_key));
			if (!key.hash_type_name.empty()) {
				output_distribution.hash_type_names.push_back(key.hash_type_name);
			}
		}

		AddAlternative(GetStrategy(StrategyId::SHUFFLE_JOIN), left_distribution, right_distribution,
		               output_distribution, "(by " + key.left + ")");
	}
}

GroupExpressions HashJoinImplementation::ApplyImpl(const GroupExpressionPtr &expression,
                                                   const ExpressionProperties &required_properties, Memo &memo) const {
	if (expression->inputs.size() != 2) {
		throw Error(ErrorKind::LOGICAL,
		            "HashJoin: expected 2 inputs for expression '" + expression->GetDescription() + "'");
	}
	auto candidate_node_counts = GetCandidateNodeCounts(memo.GetContext().cluster_node_count);

	GroupExpressions result;
	StrategyEnumerator strategies(*this, expression, required_properties, memo, result);

	strategies.AddLocalJoin();

	// On one node the strategies for several nodes are the local join
	if (candidate_node_counts.empty()) {
		return result;
	}
	// The strategies for several nodes shape and price the plan for a hash join. When no algorithm of the hash
	// family is allowed, the join that runs would not be the one that is priced: it stays on one node.
	if (!expression->GetStep()->join.allows_hash_family) {
		return result;
	}

	for (size_t candidate_node_count : candidate_node_counts) {
		if (strategies.IsBroadcastSafe() && !strategies.IsBroadcastTooLarge(candidate_node_count)) {
			strategies.AddBroadcastJoins(candidate_node_count);
		}
		if (strategies.HasEquiKeys()) {
			strategies.AddShuffleJoin(candidate_node_count);
		}
		if (strategies.HasMultipleEquiKeys()) {
			strategies.AddSingleKeyShuffleJoins(candidate_node_count);
		}
	}
	return result;
}

} // namespace

RulePtr CreateHashJoinImplementation() {
	return std::make_shared<HashJoinImplementation>();
}

} // namespace cascades
} // namespace skein
