// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#pragma once

#include "skein/cascades/rule.hpp"

#include <memory>

namespace skein {
namespace cascades {

//! The budget of optimization tasks of one query. A search that does not end within it gives no plan: a plan of a
//! part of the memo would not be the cheapest one, or none at all.
static const uint64_t DEFAULT_TASK_LIMIT = 100000;

//! A budget that is asked for can only lower the default (tests force the search to give up with it): 0 and
//! anything above the default are the default
uint64_t EffectiveTaskLimit(uint64_t requested);

//! A node of a plan as it is given to the optimizer: a step over its inputs
struct PlanInput {
	StepPtr step;
	vector<PlanInput> children;
};

//! A node of the plan that the search chose
struct PlanNode {
	//! A copy of the step of the expression, with the description that says how it runs
	std::shared_ptr<Step> step;
	//! The physical expression that the node is of. INVALID_GROUP_ID for a node that plan extraction adds (it
	//! puts the columns of an input into the order that its parent expects).
	GroupId group_id = INVALID_GROUP_ID;
	size_t physical_index = 0;
	//! False for an added node
	bool has_estimation = false;
	//! Estimated rows of the group
	double rows = 0;
	//! Total cost of the subtree
	double cost = 0;
	//! The smallest share of the rows of a read that the keys of this join were priced to keep
	//! (GroupExpression::filtered_reads); 1 for a join priced without a filter and for every other node
	double filter_keeps = 1;
	vector<std::unique_ptr<PlanNode>> children;
};

typedef std::unique_ptr<PlanNode> PlanNodePtr;

//! Where the statistics of the groups come from
class StatisticsSource {
public:
	virtual ~StatisticsSource() = default;
	//! Called before a rule runs on an expression of the group and before one is priced: the group and all groups
	//! below it have their statistics afterwards
	virtual void DeriveStatistics(Memo &memo, GroupId group_id) = 0;
};

class Optimizer;

class OptimizationTask {
public:
	virtual ~OptimizationTask() = default;
	virtual void Execute(Optimizer &optimizer) = 0;
	//! One line for the error of a spent budget: which task, on what
	virtual string Describe() const = 0;
	//! The task as a JSON object (test/cascades/FORMAT.md)
	virtual string TraceJson(const Memo &memo) const = 0;
};

//! The Cascades search: a memo, the rules, and a stack of tasks that explore the groups, implement them for the
//! properties that are required of them, add enforcers and price what comes of it. Runs once.
class Optimizer {
public:
	//! Registers the rules. The memo has its context (`GetMemo().SetContext`) before a search starts.
	explicit Optimizer(StatisticsSource &statistics);
	~Optimizer();
	//! Adds the extension rules (rules/skein_extensions.cpp). Not for the replay of a case file.
	void RegisterSkeinExtensionRules();

	//! Puts a plan into the memo, a group per step, in preorder. A full sort without a limit is no group: it is
	//! what its input is required to be (the sorting, and one stream per node or streams disjoint on the
	//! partition keys). Returns the group of the node and what is required of it.
	std::pair<GroupId, ExpressionProperties> AddGroup(const PlanInput &node);

	//! Every executed task is recorded (`TaskTrace`)
	void EnableTrace() {
		trace_enabled = true;
	}
	//! See `EffectiveTaskLimit`
	void SetTaskLimit(uint64_t requested) {
		task_limit = EffectiveTaskLimit(requested);
	}

	//! Runs the tasks for the root. False when tasks are left as the budget is spent.
	bool Search(GroupId root_group_id, const ExpressionProperties &root_required_properties);
	//! After Search, the tasks for the root with other required properties, in the same memo.
	//! False when tasks are left as the budget is spent.
	bool SearchAlso(GroupId root_group_id, const ExpressionProperties &root_required_properties);
	//! The cheapest plan of the memo for the root. Throws Error (UNSUPPORTED) when the root has none.
	PlanNodePtr BuildBestPlan(GroupId root_group_id, const ExpressionProperties &required_properties);
	//! Both; throws Error (UNSUPPORTED) when the budget does not suffice
	PlanNodePtr Optimize(GroupId root_group_id, const ExpressionProperties &root_required_properties);

	size_t ExecutedTasks() const {
		return executed_tasks;
	}
	size_t TasksLeft() const {
		return tasks.size();
	}
	const vector<string> &TaskTrace() const {
		return task_trace;
	}

	Memo &GetMemo() {
		return memo;
	}
	const Memo &GetMemo() const {
		return memo;
	}

	// For the tasks

	void PushTask(std::unique_ptr<OptimizationTask> task);
	GroupPtr GetGroup(GroupId group_id) {
		return memo.GetGroup(group_id);
	}
	void DeriveStatistics(GroupId group_id);
	//! Prices the expression (its operator and the best implementations of its inputs), records the cost on it and
	//! offers it to its group as a best implementation. An expression with an input that has no implementation
	//! gets no cost.
	void CostAndUpdateBest(const GroupExpressionPtr &expression);
	//! Prices the expression now when all its inputs are done. False when one is not.
	bool TryUpdateBestPlanDirectly(const GroupExpressionPtr &expression);
	//! Prices the expression now, or schedules its inputs first
	void ScheduleCosting(const GroupExpressionPtr &expression);

	const vector<RulePtr> &GetTransformationRules() const {
		return transformation_rules;
	}
	const vector<RulePtr> &GetImplementationRules() const {
		return implementation_rules;
	}
	const vector<RulePtr> &GetEnforcerRules() const {
		return enforcer_rules;
	}

private:
	void AddRule(RulePtr rule);

	StatisticsSource &statistics;
	Memo memo;
	CostEstimator cost_estimator;
	vector<RulePtr> transformation_rules;
	vector<RulePtr> implementation_rules;
	vector<RulePtr> enforcer_rules;
	vector<std::unique_ptr<OptimizationTask>> tasks;
	uint64_t task_limit = DEFAULT_TASK_LIMIT;
	size_t executed_tasks = 0;
	bool search_was_called = false;
	bool trace_enabled = false;
	vector<string> task_trace;
};

} // namespace cascades
} // namespace skein
