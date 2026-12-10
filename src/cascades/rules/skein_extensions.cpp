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

//! The split of rows by one column that the storage keeps in the buckets of `hash`. No exchange makes it: a
//! requirement of it is only met by what has it already.
static DistributionDescription BucketDistribution(size_t node_count, const string &column, const string &hash) {
	DistributionDescription distribution;
	distribution.node_count = node_count;
	distribution.columns.push_back(NameSet {column});
	distribution.hash_type_names.push_back(hash);
	distribution.without_enforcer = true;
	return distribution;
}

//! The read of a table that the storage keeps in buckets by some of its columns (ReadInfo::bucket_columns), with
//! every bucket read on the node that its number gives: split by one of those columns, as far as another read of
//! the same buckets is concerned. One candidate per column.
class BucketedReadImplementation : public Rule {
public:
	string GetName() const override {
		return "BucketedRead";
	}
	bool CheckPattern(const GroupExpressionPtr &expression, const ExpressionProperties &required_properties,
	                  const Memo &memo) const override {
		auto &step = *expression->GetStep();
		// (only for whoever asks for such a split: any other requirement is met by the parallel read as well)
		return step.kind == StepKind::READ && !step.read.bucket_columns.empty() &&
		       required_properties.distribution.hash_type_names.size() == 1 &&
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
		const size_t node_count = memo.GetContext().cluster_node_count;
		auto &read = expression->GetStep()->read;
		GroupExpressions result;
		for (size_t i = 0; i < read.bucket_columns.size() && i < read.bucket_hashes.size(); i++) {
			if (read.bucket_hashes[i] != required_properties.distribution.hash_type_names[0]) {
				continue;
			}
			auto variant =
			    TryMakeBucketedReadVariant(expression, node_count, node_count, GetStrategy(StrategyId::PARALLEL_READ),
			                               "ParallelRead by buckets", false, memo);
			if (!variant) {
				continue;
			}
			variant->properties.distribution =
			    BucketDistribution(node_count, read.bucket_columns[i], read.bucket_hashes[i]);
			variant->properties.distribution.without_enforcer = false;
			AddPhysicalToMemo(variant, required_properties, memo, result);
		}
		return result;
	}
};

//! Whether an exchange can put rows where the files of their bucket are read: the buckets of a bucket[N] field of
//! a type whose values the exchange can tell the bucket of
static bool ExchangeMakesBuckets(const string &hash) {
	const auto close = hash.find("]:");
	if (hash.rfind("iceberg_bucket[", 0) != 0 || close == string::npos) {
		return false;
	}
	const auto type = hash.substr(close + 2);
	return type == "INTEGER" || type == "BIGINT" || type == "VARCHAR" || type == "DATE";
}

//! A join by a column that both inputs are in the same buckets by: rows that match are on one node as they are
//! read, and the join runs there with no exchange below it. Each input is asked for the split by one key, in every
//! bucket hash of the plan; an input that is no read of such buckets cannot give it, and the candidate comes to
//! nothing. The other conditions are compared in the join.
//!
//! Also with one input only in those buckets: the other is asked for the same split with an exchange allowed,
//! which sends its rows to the node that reads the files of their bucket (two more candidates, one per side).
class ColocatedJoin : public Rule {
public:
	string GetName() const override {
		return "ColocatedJoin";
	}
	bool CheckPattern(const GroupExpressionPtr &expression, const ExpressionProperties &,
	                  const Memo &memo) const override {
		auto &step = *expression->GetStep();
		return step.kind == StepKind::JOIN && expression->strategy == nullptr && expression->inputs.size() == 2 &&
		       memo.GetContext().cluster_node_count > 1 && !memo.GetContext().bucket_hashes.empty() &&
		       step.join.allows_hash_family && !step.join.has_nondeterministic && step.join.set_operation == "None";
	}
	Promise GetPromise() const override {
		return 1998;
	}
	bool IsTransformation() const override {
		return false;
	}

protected:
	GroupExpressions ApplyImpl(const GroupExpressionPtr &expression, const ExpressionProperties &required_properties,
	                           Memo &memo) const override {
		auto &join = expression->GetStep()->join;
		// The pairs of columns, the left one first, that rows have to be equal in to be joined
		vector<std::pair<string, string>> keys;
		if (join.strictness == "MARK" || join.strictness == "SINGLE") {
			for (auto key : SubqueryJoinKeys(join)) {
				keys.emplace_back(key->left.column, key->right.column);
			}
		} else {
			for (auto &predicate : join.predicates) {
				if (!predicate.binary || predicate.op != "=" || !predicate.exact_equality || !predicate.types_equal) {
					continue;
				}
				if (predicate.left.from_left && predicate.right.from_right) {
					keys.emplace_back(predicate.left.column, predicate.right.column);
				} else if (predicate.left.from_right && predicate.right.from_left) {
					keys.emplace_back(predicate.right.column, predicate.left.column);
				}
			}
		}
		// (see JoinPreservesLeftSide of the hash join rule: the keys of a side that may be filled with nulls say
		// nothing of where a row of the output is)
		auto &kind = join.join_kind;
		const bool left_preserved = kind == "INNER" || kind == "LEFT";
		const bool right_preserved = kind == "INNER" || kind == "RIGHT";

		const size_t node_count = memo.GetContext().cluster_node_count;
		GroupExpressions result;
		for (auto &key : keys) {
			for (auto &hash : memo.GetContext().bucket_hashes) {
				// `shuffled`: the input an exchange may bring into the buckets (2: neither)
				auto add = [&](size_t shuffled) {
					auto alternative = std::make_shared<GroupExpression>(*expression);
					alternative->strategy = GetStrategy(StrategyId::SHUFFLE_JOIN);
					alternative->description_suffix = "(buckets of " + (shuffled == 0 ? key.second : key.first) + ")";
					alternative->inputs[0].required_properties.distribution =
					    BucketDistribution(node_count, key.first, hash);
					alternative->inputs[1].required_properties.distribution =
					    BucketDistribution(node_count, key.second, hash);
					if (shuffled < 2) {
						alternative->inputs[shuffled].required_properties.distribution.without_enforcer = false;
					}
					DistributionDescription output;
					output.node_count = node_count;
					NameSet output_key;
					if (left_preserved) {
						output_key.insert(key.first);
					}
					if (right_preserved) {
						output_key.insert(key.second);
					}
					if (!output_key.empty()) {
						output.columns.push_back(std::move(output_key));
						output.hash_type_names.push_back(hash);
					}
					alternative->properties.distribution = std::move(output);
					AddPhysicalToMemo(alternative, required_properties, memo, result);
				};
				add(2);
				if (memo.GetContext().bucket_exchanges && ExchangeMakesBuckets(hash)) {
					add(0);
					add(1);
				}
			}
		}
		return result;
	}
};

//! An aggregation by keys of which one is a column its input is in buckets by: every group is whole on one node,
//! which returns it finished. As the shuffle by a single key of the aggregation rule, with the split read rather
//! than made.
class ColocatedAggregation : public Rule {
public:
	string GetName() const override {
		return "ColocatedAggregation";
	}
	bool CheckPattern(const GroupExpressionPtr &expression, const ExpressionProperties &,
	                  const Memo &memo) const override {
		auto &step = *expression->GetStep();
		if (step.kind != StepKind::AGGREGATING || expression->strategy != nullptr || expression->inputs.size() != 1 ||
		    memo.GetContext().cluster_node_count < 2 || memo.GetContext().bucket_hashes.empty()) {
			return false;
		}
		// (as the shuffle of the aggregation rule: see its IsShuffleApplicable)
		auto &aggregation = step.aggregation;
		return aggregation.final && !aggregation.only_merge && !aggregation.keys.empty() &&
		       aggregation.grouping_sets.size() <= 1 && !aggregation.overflow_row &&
		       aggregation.max_rows_to_group_by == 0 && !aggregation.bucket_order;
	}
	Promise GetPromise() const override {
		return 1998;
	}
	bool IsTransformation() const override {
		return false;
	}

protected:
	GroupExpressions ApplyImpl(const GroupExpressionPtr &expression, const ExpressionProperties &required_properties,
	                           Memo &memo) const override {
		auto &step = *expression->GetStep();
		const size_t node_count = memo.GetContext().cluster_node_count;
		GroupExpressions result;
		for (auto &key : step.aggregation.keys) {
			for (auto &hash : memo.GetContext().bucket_hashes) {
				auto new_step = step.Clone();
				SetStepDescription(*new_step, "Colocated (by " + key + ") " + step.description);
				auto alternative = std::make_shared<GroupExpression>(*expression);
				alternative->plan_step = std::move(new_step);
				alternative->strategy = GetStrategy(StrategyId::SHUFFLE_AGGREGATION);
				alternative->inputs[0].required_properties.distribution = BucketDistribution(node_count, key, hash);
				alternative->properties.distribution = BucketDistribution(node_count, key, hash);
				alternative->properties.distribution.without_enforcer = false;
				AddPhysicalToMemo(alternative, required_properties, memo, result);
			}
		}
		return result;
	}
};

} // namespace

void Optimizer::RegisterSkeinExtensionRules() {
	AddRule(std::make_shared<DistributedReadImplementation>());
	AddRule(std::make_shared<BucketedReadImplementation>());
	AddRule(std::make_shared<ShuffleSetOperation>());
	AddRule(std::make_shared<SubqueryJoinShuffle>());
	AddRule(std::make_shared<ColocatedJoin>());
	AddRule(std::make_shared<ColocatedAggregation>());
}

} // namespace cascades
} // namespace skein
