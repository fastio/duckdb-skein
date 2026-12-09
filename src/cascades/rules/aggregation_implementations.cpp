// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/cascades/rule.hpp"

#include <algorithm>

namespace skein {
namespace cascades {

namespace {

bool IsGroupingSets(const Step &step) {
	return !step.aggregation.grouping_sets.empty();
}

//! The implementations of an aggregation in one phase:
//!   - local: all input on one node (always);
//!   - shuffle: the input split by the keys, each node aggregates its keys (several nodes, with keys);
//!   - partial: an aggregation that is not final stays where its input is, but one that promises bucket order to a
//!     consumer outside of the plan runs on one node.
//! The split into a partial and a merge is the two-stage transformation's.
class AggregationImplementation : public Rule {
public:
	string GetName() const override {
		return "Aggregation";
	}

	bool CheckPattern(const GroupExpressionPtr &expression, const ExpressionProperties &, const Memo &) const override {
		return expression->GetStep()->kind == StepKind::AGGREGATING && expression->strategy == nullptr;
	}

	Promise GetPromise() const override {
		return 3000;
	}
	bool IsTransformation() const override {
		return false;
	}

protected:
	GroupExpressions ApplyImpl(const GroupExpressionPtr &expression, const ExpressionProperties &required_properties,
	                           Memo &memo) const override;
};

//! One method per strategy
class StrategyEnumerator {
public:
	StrategyEnumerator(const AggregationImplementation &rule_p, const GroupExpressionPtr &expression_p,
	                   const ExpressionProperties &required_properties_p, Memo &memo_p, GroupExpressions &result_p)
	    : rule(rule_p), expression(expression_p), aggregation_step(*expression_p->GetStep()),
	      required_properties(required_properties_p), memo(memo_p), result(result_p) {
	}

	//! Not final, at the node count; no distribution columns promised
	void AddPartialAggregation(size_t node_count) {
		DistributionDescription distribution;
		distribution.node_count = node_count;
		AddAlternative(GetStrategy(StrategyId::PARTIAL_AGGREGATION), distribution, distribution, string());
	}

	void AddLocalAggregation() {
		DistributionDescription single_node;
		AddAlternative(GetStrategy(StrategyId::LOCAL_AGGREGATION), single_node, single_node,
		               "Local " + aggregation_step.description);
	}

	void AddShuffleAggregation(size_t node_count) {
		DistributionDescription by_keys;
		by_keys.node_count = node_count;
		for (auto &key : aggregation_step.aggregation.keys) {
			by_keys.columns.push_back(NameSet {key});
		}
		AddAlternative(GetStrategy(StrategyId::SHUFFLE_AGGREGATION), by_keys, by_keys,
		               "Shuffle " + aggregation_step.description);
	}

	//! With two keys or more, a shuffle by each single key: rows with the same (A, B) have the same A
	void AddSingleKeyShuffleAggregations(const vector<size_t> &candidate_node_counts) {
		for (auto &single_key : aggregation_step.aggregation.keys) {
			for (size_t candidate_node_count : candidate_node_counts) {
				DistributionDescription by_single_key;
				by_single_key.node_count = candidate_node_count;
				by_single_key.columns.push_back(NameSet {single_key});
				AddAlternative(GetStrategy(StrategyId::SHUFFLE_AGGREGATION), by_single_key, by_single_key,
				               "Shuffle (by " + single_key + ") " + aggregation_step.description);
			}
		}
	}

	//! No shuffle without keys (nothing to split by), with grouping sets (the keys are the union of the sets, and
	//! a split by the union tears the groups of one set apart), with an overflow row (one per node), and with
	//! `max_rows_to_group_by` (a limit of the whole result that each node would check on its own)
	bool IsShuffleApplicable() const {
		auto &aggregation = aggregation_step.aggregation;
		return !aggregation.keys.empty() && !IsGroupingSets(aggregation_step) && !aggregation.overflow_row &&
		       aggregation.max_rows_to_group_by == 0;
	}

	bool HasMultipleKeys() const {
		return aggregation_step.aggregation.keys.size() >= 2;
	}

	//! From here on the shuffle strategy takes no exchange that makes the distribution of its input
	void RequireShuffleInputWithoutExchange() {
		shuffle_input_without_enforcer = true;
	}

private:
	void AddAlternative(const ImplementationStrategy *strategy, const DistributionDescription &input_distribution,
	                    const DistributionDescription &output_distribution, string description) {
		auto new_step = aggregation_step.Clone();
		if (!description.empty()) {
			SetStepDescription(*new_step, std::move(description));
		}

		auto alternative = std::make_shared<GroupExpression>(*expression);
		alternative->plan_step = std::move(new_step);
		alternative->strategy = strategy;
		alternative->inputs[0].required_properties.distribution = input_distribution;
		if (strategy == GetStrategy(StrategyId::SHUFFLE_AGGREGATION)) {
			alternative->inputs[0].required_properties.distribution.without_enforcer = shuffle_input_without_enforcer;
		}
		alternative->properties.distribution = output_distribution;
		rule.AddPhysicalToMemo(alternative, required_properties, memo, result);
	}

	const AggregationImplementation &rule;
	GroupExpressionPtr expression;
	const Step &aggregation_step;
	const ExpressionProperties &required_properties;
	Memo &memo;
	GroupExpressions &result;
	bool shuffle_input_without_enforcer = false;
};

//! Whether the statistics of the input cannot show how much the aggregation reduces it: a key has no distinct
//! count, so the group count is a default, and no other key shows that there are fewer than two rows per group
bool IsGroupCountUnknown(const Names &keys, const Group &input_group) {
	if (!input_group.statistics.HasValue()) {
		return true;
	}
	auto &column_statistics = input_group.statistics->column_statistics;
	bool has_key_without_distinct_count = false;
	uint64_t largest_distinct_count = 0;
	for (auto &key : keys) {
		auto key_statistics = column_statistics.find(key);
		if (key_statistics == column_statistics.end() || key_statistics->second.num_distinct_values == 0) {
			has_key_without_distinct_count = true;
		} else {
			largest_distinct_count = std::max(largest_distinct_count, key_statistics->second.num_distinct_values);
		}
	}
	// There are at least as many groups as values of one key. Compared with the largest possible number of input
	// rows, because the estimate of the rows after a filter or a join can be a guess itself.
	return has_key_without_distinct_count &&
	       static_cast<double>(largest_distinct_count) * 2 <= input_group.statistics->max_row_count;
}

GroupExpressions AggregationImplementation::ApplyImpl(const GroupExpressionPtr &expression,
                                                      const ExpressionProperties &required_properties,
                                                      Memo &memo) const {
	if (expression->inputs.size() != 1) {
		throw Error(ErrorKind::LOGICAL,
		            "Aggregation: expected 1 input for expression '" + expression->GetDescription() + "'");
	}
	auto &aggregation = expression->GetStep()->aggregation;
	auto candidate_node_counts = GetCandidateNodeCounts(memo.GetContext().cluster_node_count);

	GroupExpressions result;
	StrategyEnumerator strategies(*this, expression, required_properties, memo, result);

	// A partial aggregation gets implementations on all nodes. When the parent (the merge) requires one node, the
	// distribution enforcer gathers the output of the partial, which is small, and not its input. No candidate on
	// one node for a cluster of several: it would be the best for one node at once, and the enforcer would never
	// run. A cluster of one has no other.
	if (!aggregation.final) {
		// One that promises bucket order to a consumer outside of this plan (the memory-efficient merge of the
		// initiator, which reads this shard as one stream) keeps the promise only as one instance: several order
		// their own shares, and the gather mixes the sequences. The partial half of a two-stage split is exempt:
		// its merge is in this plan and reads the gathered inputs one stream per node.
		if (aggregation.bucket_order && !expression->is_partial_of_two_stage_aggregation) {
			strategies.AddPartialAggregation(1);
			return result;
		}
		auto partial_candidates = candidate_node_counts;
		if (partial_candidates.empty()) {
			partial_candidates.push_back(1);
		}
		for (size_t candidate_node_count : partial_candidates) {
			strategies.AddPartialAggregation(candidate_node_count);
		}
		return result;
	}

	auto &context = memo.GetContext();
	// `distributed_plan_force_shuffle_aggregation` leaves the shuffle as the only strategy on several nodes
	// wherever it applies. An aggregation above what only the node that plans can run keeps its local strategy, as
	// no exchange may bring it rows.
	const bool only_shuffle = context.distributed_plan_force_shuffle_aggregation && strategies.IsShuffleApplicable() &&
	                          !candidate_node_counts.empty() && !memo.IsPinned(*expression);
	if (!only_shuffle) {
		strategies.AddLocalAggregation();
	}
	if (candidate_node_counts.empty()) {
		return result;
	}

	// A shuffle of the input rows is better than a shuffle of partial states only when the aggregation makes
	// about as many groups as it has input rows. When the group count is not known the costs cannot show that,
	// and a wrong shuffle of the input rows moves much more data than a wrong shuffle of the states. The shuffle
	// strategy then takes only an input that has the distribution already, such as the output of a shuffle join
	// by a key; for other inputs the two-stage aggregation is the alternative on several nodes.
	const bool can_shuffle_partial_states =
	    context.distributed_plan_partial_aggregation_before_shuffle &&
	    !context.distributed_plan_force_shuffle_aggregation && !aggregation.only_merge && !aggregation.bucket_order &&
	    !aggregation.in_order && !aggregation.explicit_sorting_required && !aggregation.unsplittable;
	const bool group_count_is_unknown =
	    IsGroupCountUnknown(aggregation.keys, *memo.GetGroup(expression->inputs.front().group_id));
	if (can_shuffle_partial_states && group_count_is_unknown) {
		strategies.RequireShuffleInputWithoutExchange();
	}

	if (strategies.IsShuffleApplicable()) {
		for (size_t candidate_node_count : candidate_node_counts) {
			strategies.AddShuffleAggregation(candidate_node_count);
		}
		if (strategies.HasMultipleKeys()) {
			strategies.AddSingleKeyShuffleAggregations(candidate_node_counts);
		}
	}
	return result;
}

//! Splits an aggregation into a partial one, which makes states on each node, and a merge of the states. The
//! exchange between them is the distribution enforcer's, by what the implementations of the merge require.
//! An aggregation that is not final is split too when it promises bucket order to a consumer outside of the plan:
//! the merge then stays not final and restores the bucket order over the gathered partials.
class TwoStageAggregationTransformation : public Rule {
public:
	string GetName() const override {
		return "TwoStageAggregation";
	}

	bool CheckPattern(const GroupExpressionPtr &expression, const ExpressionProperties &,
	                  const Memo &memo) const override {
		auto &step = *expression->GetStep();
		if (step.kind != StepKind::AGGREGATING || expression->strategy != nullptr) {
			return false;
		}
		auto &aggregation = step.aggregation;
		// (an aggregate function of skein may have no state to merge)
		if (aggregation.unsplittable) {
			return false;
		}
		if (!aggregation.final) {
			// Only for the bucket order (see above). The partial half of a split is never split again. An
			// aggregation in order stays on one node: its consumer expects the stream sorted by the keys too.
			const bool split_for_bucket_order = aggregation.bucket_order &&
			                                    !expression->is_partial_of_two_stage_aggregation &&
			                                    !aggregation.in_order && !aggregation.explicit_sorting_required;
			if (!split_for_bucket_order) {
				return false;
			}
		}
		// `distributed_plan_force_shuffle_aggregation` forbids the split wherever the shuffle strategy exists: a
		// final aggregation with keys and without grouping sets
		const bool shuffle_available = aggregation.final && !aggregation.keys.empty() && !IsGroupingSets(step);
		if (shuffle_available && memo.GetContext().distributed_plan_force_shuffle_aggregation) {
			return false;
		}
		// (a limit on the rows of the whole result is one aggregator's; a merge is not split again)
		return !aggregation.overflow_row && aggregation.max_rows_to_group_by == 0 && !aggregation.only_merge;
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
		if (expression->inputs.size() != 1) {
			throw Error(ErrorKind::LOGICAL,
			            "TwoStageAggregation: expected 1 input for expression '" + expression->GetDescription() + "'");
		}
		auto &aggregation_step = *expression->GetStep();

		// Phase 1: rows in, states out
		auto partial_step = aggregation_step.Clone();
		partial_step->aggregation.final = false;
		// The memory-efficient merge expects every input to deliver its two-level buckets in order. It does not
		// do the states per set of grouping sets, so for them it stays off.
		const bool memory_efficient_merge =
		    memo.GetContext().distributed_aggregation_memory_efficient && !IsGroupingSets(aggregation_step);
		if (memory_efficient_merge) {
			partial_step->aggregation.bucket_order = true;
		}
		SetStepDescription(*partial_step, "Partial: " + aggregation_step.description);
		// The output: the columns of the step with the states in the place of the results
		for (auto &column : partial_step->output_header) {
			for (auto &aggregate : aggregation_step.aggregation.aggregates) {
				if (aggregate.column == column.name) {
					column.type = StateTypeOfHeader(aggregate.state_type);
					column.default_width = aggregate.size_of_data;
					column.width_known = true;
					column.breaks_hash_sharding = false;
					break;
				}
			}
		}

		// Phase 2: states in, the result of the original step out: final, or merged states when that was not
		auto merge_step = std::make_shared<Step>();
		merge_step->kind = StepKind::MERGING_AGGREGATED;
		merge_step->name = "MergingAggregated";
		merge_step->serialization_name = "MergingAggregated";
		merge_step->origin = aggregation_step.origin;
		merge_step->input_headers.push_back(partial_step->output_header);
		merge_step->has_output_header = aggregation_step.has_output_header;
		merge_step->output_header = aggregation_step.output_header;
		merge_step->aggregation = aggregation_step.aggregation;
		merge_step->aggregation.only_merge = true;
		merge_step->aggregation.memory_efficient = memory_efficient_merge;
		// (a merge that a rule makes has no order of its keys yet, so it is not the memory-bound one)
		merge_step->aggregation.memory_bound_merging_will_be_used = false;
		SetStepDescription(*merge_step, "Merge: " + aggregation_step.description);

		// The partial aggregation is a group of its own over the inputs; the merge a logical expression of the
		// original group. The implementations of the merge say where it runs, and the enforcer puts the
		// exchange above the partial.
		auto partial_expression = std::make_shared<GroupExpression>(StepPtr(partial_step));
		partial_expression->is_partial_of_two_stage_aggregation = true;
		auto merge_expression =
		    AddTwoStageSplit(memo, expression, partial_expression, std::move(merge_step), ExpressionProperties());
		if (!merge_expression) {
			return GroupExpressions();
		}
		return GroupExpressions {merge_expression};
	}
};

//! The implementations of the merge half of a two-stage split:
//!   - local: the states gathered to one node and merged there (always);
//!   - shuffle: the states arrive split by the keys, each node merges the states of its keys, and only the final
//!     groups leave the nodes.
class MergingAggregationImplementation : public Rule {
public:
	string GetName() const override {
		return "MergingAggregation";
	}

	bool CheckPattern(const GroupExpressionPtr &expression, const ExpressionProperties &, const Memo &) const override {
		return expression->GetStep()->kind == StepKind::MERGING_AGGREGATED && expression->strategy == nullptr;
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
		if (expression->inputs.size() != 1) {
			throw Error(ErrorKind::LOGICAL,
			            "MergingAggregation: expected 1 input for expression '" + expression->GetDescription() + "'");
		}
		auto &merge_step = *expression->GetStep();
		GroupExpressions result;

		auto local = std::make_shared<GroupExpression>(*expression);
		local->strategy = GetStrategy(StrategyId::LOCAL_MERGE);
		AddPhysicalToMemo(local, required_properties, memo, result);

		if (!IsShuffleApplicable(*expression, merge_step, memo)) {
			return result;
		}

		for (size_t candidate_node_count : GetCandidateNodeCounts(memo.GetContext().cluster_node_count)) {
			DistributionDescription by_keys;
			by_keys.node_count = candidate_node_count;
			for (auto &key : merge_step.aggregation.keys) {
				by_keys.columns.push_back(NameSet {key});
			}

			auto shuffle = std::make_shared<GroupExpression>(*expression);
			// Each node gets the states of its keys from every sender in no order of buckets, which the
			// memory-efficient merge cannot read
			auto shuffle_step = merge_step.Clone();
			shuffle_step->aggregation.memory_efficient = false;
			shuffle->plan_step = std::move(shuffle_step);
			shuffle->strategy = GetStrategy(StrategyId::SHUFFLE_MERGE);
			shuffle->inputs[0].required_properties.distribution = by_keys;
			shuffle->properties.distribution = by_keys;
			AddPhysicalToMemo(shuffle, required_properties, memo, result);
		}
		return result;
	}

private:
	//! Whether the merge may also run per bucket over states that are shuffled by the keys
	static bool IsShuffleApplicable(const GroupExpression &expression, const Step &merge_step, const Memo &memo) {
		auto &context = memo.GetContext();
		if (!context.distributed_plan_partial_aggregation_before_shuffle) {
			return false;
		}
		// This setting asks for a shuffle of the input rows, not of states
		if (context.distributed_plan_force_shuffle_aggregation) {
			return false;
		}
		// Only the merge that the two-stage split made: its group has the statistics of the original
		// aggregation, which the cost model compares the two plans by
		auto &partial_expressions = memo.GetGroup(expression.inputs.front().group_id)->logical_expressions;
		if (partial_expressions.empty() || !partial_expressions.front()->is_partial_of_two_stage_aggregation) {
			return false;
		}
		auto &aggregation = merge_step.aggregation;
		// A merge that is not final, or that must give its buckets in order, feeds a consumer of one ordered stream
		if (!aggregation.final || aggregation.bucket_order || aggregation.memory_bound_merging_will_be_used) {
			return false;
		}
		if (aggregation.keys.empty() || IsGroupingSets(merge_step)) {
			return false;
		}
		return !aggregation.overflow_row && aggregation.max_rows_to_group_by == 0;
	}
};

} // namespace

//! The type of a state column in the header of a partial aggregation. The state type of a function whose states
//! have versions (`uniq`) names the version, "AggregateFunction(1, uniq, UInt64)"; the header of the step is made from
//! the function and its arguments, which gives the name without it.
string StateTypeOfHeader(const string &state_type) {
	static const char PREFIX[] = "AggregateFunction(";
	size_t start = sizeof(PREFIX) - 1;
	if (state_type.compare(0, start, PREFIX) != 0) {
		return state_type;
	}
	size_t end = start;
	while (end < state_type.size() && state_type[end] >= '0' && state_type[end] <= '9') {
		end++;
	}
	if (end == start || state_type.compare(end, 2, ", ") != 0) {
		return state_type;
	}
	return state_type.substr(0, start) + state_type.substr(end + 2);
}

RulePtr CreateAggregationImplementation() {
	return std::make_shared<AggregationImplementation>();
}

RulePtr CreateTwoStageAggregationTransformation() {
	return std::make_shared<TwoStageAggregationTransformation>();
}

RulePtr CreateMergingAggregationImplementation() {
	return std::make_shared<MergingAggregationImplementation>();
}

} // namespace cascades
} // namespace skein
