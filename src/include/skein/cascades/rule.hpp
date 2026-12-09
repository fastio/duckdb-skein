// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#pragma once

#include "skein/cascades/memo.hpp"

namespace skein {
namespace cascades {

typedef size_t Promise;

class Rule {
public:
	virtual ~Rule() = default;

	virtual string GetName() const = 0;
	virtual bool CheckPattern(const GroupExpressionPtr &expression, const ExpressionProperties &required_properties,
	                          const Memo &memo) const = 0;
	//! Of the rules that match an expression, the one with the higher promise runs first
	virtual Promise GetPromise() const = 0;
	//! A transformation makes logical expressions, an implementation physical ones
	virtual bool IsTransformation() const = 0;

	//! Runs the rule and marks the expression, so that the rule is not applied to it for these properties again
	GroupExpressions Apply(const GroupExpressionPtr &expression, const ExpressionProperties &required_properties,
	                       Memo &memo) const;

	//! Puts a physical expression that the rule made into its group and appends it to `result` if the group took
	//! it (a structural duplicate is dropped). Marks the expression with this rule. When the duplicate is an
	//! enforcer, the equal enforcer of the group is from now on made for the required properties of the new one too.
	void AddPhysicalToMemo(const GroupExpressionPtr &expression, const ExpressionProperties &required_properties,
	                       Memo &memo, GroupExpressions &result) const;
	GroupExpressions AddPhysicalToMemo(const GroupExpressionPtr &expression,
	                                   const ExpressionProperties &required_properties, Memo &memo) const;

	//! Registers a two-stage split of `source_expression`: the partial expression becomes a group of its own with
	//! the inputs of the source, and `final_step` a logical expression of the source group over that group.
	//! Returns the final expression, or null when the same split is there already.
	GroupExpressionPtr AddTwoStageSplit(Memo &memo, const GroupExpressionPtr &source_expression,
	                                    const GroupExpressionPtr &partial_expression, StepPtr final_step,
	                                    ExpressionProperties final_input_required) const;

protected:
	virtual GroupExpressions ApplyImpl(const GroupExpressionPtr &expression,
	                                   const ExpressionProperties &required_properties, Memo &memo) const = 0;
};

typedef std::shared_ptr<const Rule> RulePtr;

// The rules, in the files of src/cascades/rules that are named after them
RulePtr CreateJoinCommutativity();
RulePtr CreateHashJoinImplementation();
RulePtr CreateAggregationImplementation();
RulePtr CreateDistinctImplementation();
RulePtr CreateTwoStageAggregationTransformation();
RulePtr CreateAggregationPushdown();
RulePtr CreateMergingAggregationImplementation();
RulePtr CreateLocalReadImplementation();
RulePtr CreateParallelReadImplementation();
RulePtr CreateReplicatedReadImplementation();
RulePtr CreateReplicatedSubplanImplementation();
RulePtr CreateTopNImplementation();
RulePtr CreateTwoStageTopN();
RulePtr CreateWindowImplementation();
RulePtr CreateDefaultImplementation();
RulePtr CreateDistributionPassthrough();
RulePtr CreateUnionImplementation();
RulePtr CreateDistributionEnforcer();
RulePtr CreateSortingEnforcer();

//! The descriptions that rules give their steps are cut at this length
static const size_t STEP_DESCRIPTION_LIMIT = 200;
void SetStepDescription(Step &step, string description);
//! A copy of the step for a rule: for the steps that are copied by making them anew from their parameters (an
//! aggregation, a merge of aggregation states, a sort, the creation of sets, a read of nothing) the copy has no
//! description. The descriptions of the chosen plan depend on it.
std::shared_ptr<Step> CloneStepForRule(const Step &step);

//! The type of a state column in the header of a partial aggregation, from the state type of its function
string StateTypeOfHeader(const string &state_type);

//! The column of a header by its name, or nullptr
const HeaderColumn *FindColumn(const Header &header, const string &name);

//! A read with its data pinned into `target_buckets` buckets, as a physical expression with the strategy and the
//! distribution. Null when the read does not split into as many: the step says into how many it splits for the
//! node count of the cluster and for one, and nothing for other counts.
GroupExpressionPtr TryMakeBucketedReadVariant(const GroupExpressionPtr &expression, size_t node_count,
                                              size_t target_buckets, const ImplementationStrategy *strategy,
                                              const char *description_prefix, bool is_replicated, const Memo &memo);

//! A full sort with a limit and without partitions: it reduces rows, so it stays an operator of the memo (a full
//! sort without a limit is a required property instead)
bool IsTopNSort(const Step &step);

//! Node counts at which the rules make candidates that run on several nodes: the whole cluster, and nothing for a
//! cluster of one
inline vector<size_t> GetCandidateNodeCounts(size_t max_node_count) {
	if (max_node_count <= 1) {
		return {};
	}
	return {max_node_count};
}

//! Steps that run on any split of their input, which the distribution passthrough rule implements and the default
//! rule therefore leaves alone
bool IsDistributionPassthroughStep(const Step &step);

//! The expression that an enforcer puts into the group of `source`: its only input is the same group, with
//! `input_required`. Records `required_properties`, which the enforcer rule runs for.
GroupExpressionPtr MakeEnforcerExpression(const GroupExpressionPtr &source, StepPtr step,
                                          ExpressionProperties input_required, ExpressionProperties output_properties,
                                          const ExpressionProperties &required_properties);

//! How an output column name of a step maps to its input
enum class TranslatedName : uint8_t {
	//! It is an input column, through aliases and `materialize`
	TRACED,
	//! Not among the outputs of the expressions: it may be an input column that the step carries around them
	PASSTHROUGH,
	//! A function made it
	COMPUTED
};

//! Sets `input_name` for TRACED only
TranslatedName ClassifyOutputName(const ActionsDag &dag, const string &output_name, string &input_name);
//! Distribution columns as names of the input; a computed name drops out of its set. False when a set gets empty.
bool TranslateDistributionColumns(const ActionsDag &dag, DistributionColumns &columns);
//! Sort columns as names of the input. False when a column is computed.
bool TranslateSortDescription(const ActionsDag &dag, SortDescription &sorting);

} // namespace cascades
} // namespace skein
