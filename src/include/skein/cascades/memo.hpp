// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#pragma once

#include "skein/cascades/cost.hpp"
#include "skein/cascades/properties.hpp"

#include <map>
#include <unordered_map>
#include <unordered_set>

namespace skein {
namespace cascades {

class Rule;

//! One operator of a group: a logical one, or a physical one with its properties and (once it is priced) its cost
class GroupExpression {
public:
	explicit GroupExpression(StepPtr step_p) : plan_step(std::move(step_p)) {
	}

	//! A copy for a rule to change: shares the step, takes the identity of the expression and none of what the
	//! search has recorded on it (properties, rules applied, cost)
	GroupExpression(const GroupExpression &other)
	    : group_id(other.group_id), plan_step(other.plan_step), strategy(other.strategy),
	      description_suffix(other.description_suffix), inputs(other.inputs),
	      is_partial_of_two_stage_aggregation(other.is_partial_of_two_stage_aggregation) {
	}
	GroupExpression &operator=(const GroupExpression &other) = delete;

	//! The serialization name of the step
	string GetName() const;
	//! Name and description of the step: what the memo compares and prints
	string GetDescription() const;
	const Step *GetStep() const {
		return plan_step.get();
	}
	bool IsApplied(const Rule &rule, const ExpressionProperties &required_properties) const;
	void SetApplied(const Rule &rule, const ExpressionProperties &required_properties);

	string Dump(const CostConfig &cost_config) const;
	size_t Fingerprint() const;
	//! Properties, inputs (group and required properties), step name, step description and strategy are equal.
	//! The fingerprint only finds candidates; this decides, so that a hash collision drops nothing.
	bool StructurallyEqualTo(const GroupExpression &other) const;

	bool IsEnforcer() const {
		return !enforced_for.empty();
	}

	//! Whether the group can use this expression as an implementation for `required_properties`. Its properties
	//! must satisfy them. An enforcer adds an operator to get some properties, so it also satisfies weaker ones,
	//! among them those of its own input in the same group; to those it is no answer: the plan below it is.
	bool Answers(const ExpressionProperties &required_properties) const;

	struct Input {
		GroupId group_id = INVALID_GROUP_ID;
		ExpressionProperties required_properties;

		Input() {
		}
		Input(GroupId group_id_p, ExpressionProperties required_properties_p)
		    : group_id(group_id_p), required_properties(std::move(required_properties_p)) {
		}
	};

	GroupId group_id = INVALID_GROUP_ID;
	StepPtr plan_step;
	//! Null for a logical expression and for one that the default rule made
	const ImplementationStrategy *strategy = nullptr;
	//! What a rule adds to tell its candidates apart ("(by col)" for a single-key shuffle)
	string description_suffix;
	vector<Input> inputs;
	ExpressionProperties properties;
	//! For an enforcer: the required properties that enforcer rules made it for
	vector<ExpressionProperties> enforced_for;
	//! The partial half that the two-stage aggregation rule made: it may run on several nodes and still promise
	//! bucket order, because the merge half of the same plan reads its output one stream per node
	bool is_partial_of_two_stage_aggregation = false;
	std::unordered_set<RulePropertiesKey, RulePropertiesKeyHash> applied_rules;
	Optional<ExpressionCost> cost;
	//! Rows the expression emits when that differs from the statistics of the group; set when it is priced
	Optional<double> physical_output_rows;
	//! A join priced with OptimizerContext::runtime_filter_cost: the reads its keys filter
	//! (their origins) and the share of the rows that each filter is estimated to keep
	vector<std::pair<uint64_t, double>> filtered_reads;
};

typedef std::shared_ptr<GroupExpression> GroupExpressionPtr;
typedef vector<GroupExpressionPtr> GroupExpressions;

struct ExpressionWithCost {
	GroupExpressionPtr expression;
	ExpressionCost cost;
};

//! The expressions that give the same result
class Group {
public:
	explicit Group(GroupId group_id_p) : group_id(group_id_p) {
	}

	//! False when the group has a structurally equal expression already: the given one is dropped
	bool AddLogicalExpression(GroupExpressionPtr expression);
	//! The expression that the group keeps: the given one, or a structurally equal one that it had
	GroupExpressionPtr AddPhysicalExpression(GroupExpressionPtr expression);

	bool IsExplored() const {
		return is_explored;
	}
	void SetExplored() {
		is_explored = true;
	}
	bool IsOptimizedFor(const ExpressionProperties &required_properties) const {
		return optimized_properties.count(required_properties) > 0;
	}
	void SetOptimizedFor(const ExpressionProperties &required_properties) {
		optimized_properties.insert(required_properties);
	}
	bool IsEnforcedFor(const ExpressionProperties &required_properties) const {
		return enforced_properties.count(required_properties) > 0;
	}
	void SetEnforcedFor(const ExpressionProperties &required_properties) {
		enforced_properties.insert(required_properties);
	}
	//! All stages (explore, implement, enforce) are done for the properties
	bool IsFullyDoneFor(const ExpressionProperties &required_properties) const {
		return fully_done_properties.count(required_properties) > 0;
	}
	void SetFullyDoneFor(const ExpressionProperties &required_properties) {
		fully_done_properties.insert(required_properties);
	}

	//! Takes a priced expression into the best implementations, unless one that is there is as good for every
	//! requirement and not costlier; removes those that the new one is better than in that way
	void UpdateBestImplementation(GroupExpressionPtr expression, const CostConfig &cost_config);

	//! The cheapest best implementation that answers `required_properties` and is not in `excluded`; of two that
	//! cost the same, the one that came first. Plan extraction excludes the expressions of the chain it is on.
	ExpressionWithCost GetBestImplementation(const ExpressionProperties &required_properties,
	                                         const CostConfig &cost_config,
	                                         const std::unordered_set<const GroupExpression *> &excluded) const;
	ExpressionWithCost GetBestImplementation(const ExpressionProperties &required_properties,
	                                         const CostConfig &cost_config) const;

	string Dump(const CostConfig &cost_config, const string &indent = string()) const;

	GroupId GetId() const {
		return group_id;
	}

	GroupExpressions logical_expressions;
	GroupExpressions physical_expressions;
	//! By distribution shape, node_count << 1 | is_replicated. Ordered, so that the dump is; within a bucket in
	//! the order of arrival, which decides ties.
	std::map<uint64_t, GroupExpressions> best_implementations;
	Optional<ExpressionStatistics> statistics;

private:
	typedef std::unordered_set<ExpressionProperties, ExpressionPropertiesHash> PropertiesSet;

	const GroupId group_id;
	bool is_explored = false;
	PropertiesSet optimized_properties;
	PropertiesSet enforced_properties;
	PropertiesSet fully_done_properties;
	std::unordered_map<size_t, GroupExpressions> physical_expressions_by_fingerprint;
	std::unordered_map<size_t, vector<const GroupExpression *>> logical_expressions_by_fingerprint;

	static uint64_t DistributionKey(const DistributionDescription &distribution) {
		return (static_cast<uint64_t>(distribution.node_count) << 1) |
		       static_cast<uint64_t>(distribution.is_replicated);
	}
};

typedef std::shared_ptr<Group> GroupPtr;

//! What a query is optimized under: the cluster size, the cost model and the settings that the rules read
struct OptimizerContext {
	size_t cluster_node_count = 1;
	CostConfig cost_config;
	//! All nodes read the same local storage, so a replicated read is allowed on storage that is not shared
	bool distributed_plan_execute_locally = false;
	bool distributed_aggregation_memory_efficient = true;
	bool distributed_plan_force_shuffle_aggregation = false;
	bool distributed_plan_partial_aggregation_before_shuffle = true;
	bool cascades_aggregation_pushdown = true;
	bool exact_rows_before_limit = false;
	//! A join with equality keys is not broadcast when its right side is estimated at more rows than this and the
	//! left side is not broadcast_left_scale_factor times the bytes all nodes would keep of the right one: every
	//! node would build on all of a large side to save little. 0: no limit. Off in a replay.
	double broadcast_row_limit = 0;
	double broadcast_left_scale_factor = 10;
	//! A step that passes the distribution on is also implemented at the required node count when the required
	//! columns do not map through it. Without such a candidate a join by a key that a projection computes has no
	//! source for its shuffle when that is the first thing asked of the group. Off in a replay.
	bool passthrough_at_required_count = false;
	//! A read that is required on one node is also made on several, behind a gather. Off, a read is asked for
	//! several nodes only from a step that runs on several, so that what is below a step that runs on one node (one
	//! with a nondeterministic function, or one that only the planning node runs) is read on that node alone. Off
	//! in a replay.
	bool parallel_read_for_one_node = false;
	//! The origins of the steps that only the node that plans can run. The distribution enforcer puts no exchange
	//! above a group that has one of them below it, so that all the way to the root is on that node. Empty: no
	//! step is held back.
	std::unordered_set<uint64_t> pinned_origins;
	//! A join whose keys filter a read of its probe side (JoinInfo::filter_links) is priced with what the filter
	//! saves on the way from that read to the join.
	bool runtime_filter_cost = false;
	//! With runtime_filter_cost: the largest build side whose keys are collected for such a filter; 0: any
	double runtime_filter_max_build_rows = 0;
	//! The hashes the reads of the plan have their rows in buckets by (ReadInfo::bucket_hashes), each once. Two
	//! reads with the same one have equal values of their bucket columns on the same node: a join or an
	//! aggregation by such a column may ask its inputs for that split, which only those reads have.
	Names bucket_hashes;
	//! An exchange may send rows to the node that reads the files of their bucket, for a join of such a read
	//! with an input that is not in those buckets
	bool bucket_exchanges = true;
};

class Memo {
public:
	//! A new group with the expression as its logical one; ids are given in order and never taken back
	GroupId AddGroup(GroupExpressionPtr expression);
	//! Throws Error (LOGICAL) when there is no such group
	GroupPtr GetGroup(GroupId group_id) const;
	size_t GetGroupCount() const {
		return groups_by_id.size();
	}

	const OptimizerContext &GetContext() const {
		return context;
	}
	void SetContext(OptimizerContext context_p) {
		context = std::move(context_p);
	}

	//! Whether the group has a step of OptimizerContext::pinned_origins in it or below it
	bool IsPinned(GroupId group_id) const;
	//! The same of an expression: its step, or a group it reads
	bool IsPinned(const GroupExpression &expression) const;

	//! The memo as text, with the names of a column set and the buckets of best implementations sorted
	string Dump() const;

private:
	vector<GroupPtr> groups_by_id;
	OptimizerContext context;
	//! IsPinned of the groups that were asked
	mutable std::unordered_map<GroupId, bool> pinned_groups;
};

} // namespace cascades
} // namespace skein
