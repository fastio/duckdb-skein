// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/cascades/optimizer.hpp"

#include "skein/cascades/dump.hpp"

#include <algorithm>

namespace skein {
namespace cascades {

// The tasks are those of "Extensible Query Optimizers in Practice", section 2.3.

namespace {

class OptimizeGroupTask final : public OptimizationTask {
public:
	OptimizeGroupTask(GroupId group_id_p, ExpressionProperties required_properties_p)
	    : group_id(group_id_p), required_properties(std::move(required_properties_p)) {
	}

	void Execute(Optimizer &optimizer) override;
	string Describe() const override {
		return "optimize group #" + std::to_string(group_id) + " for " + required_properties.Dump();
	}
	string TraceJson(const Memo &) const override {
		return "{\"task\":\"OptimizeGroup\",\"group\":" + std::to_string(group_id) +
		       ",\"required\":" + PropertiesToJson(required_properties) + "}";
	}

private:
	//! Stage 3: runs the enforcer rules over the physical expressions of the group until nothing new comes of
	//! them. Returns what they added; expressions that satisfy the properties are priced.
	GroupExpressions RunEnforcementStage(Optimizer &optimizer, const GroupPtr &group) const;

	GroupId group_id;
	ExpressionProperties required_properties;
};

class ExploreGroupTask final : public OptimizationTask {
public:
	explicit ExploreGroupTask(GroupId group_id_p) : group_id(group_id_p) {
	}

	void Execute(Optimizer &optimizer) override;
	string Describe() const override {
		return "explore group #" + std::to_string(group_id);
	}
	string TraceJson(const Memo &) const override {
		return "{\"task\":\"ExploreGroup\",\"group\":" + std::to_string(group_id) + "}";
	}

private:
	GroupId group_id;
};

class ExploreExpressionTask final : public OptimizationTask {
public:
	explicit ExploreExpressionTask(GroupExpressionPtr expression_p) : expression(std::move(expression_p)) {
	}

	void Execute(Optimizer &optimizer) override;
	string Describe() const override {
		return "explore expression '" + expression->GetName() + "'";
	}
	string TraceJson(const Memo &memo) const override {
		return "{\"task\":\"ExploreExpression\",\"group\":" + std::to_string(expression->group_id) +
		       ",\"expression\":" + ExpressionRefToJson(memo, expression) + "}";
	}

private:
	GroupExpressionPtr expression;
};

class OptimizeExpressionTask final : public OptimizationTask {
public:
	OptimizeExpressionTask(GroupExpressionPtr expression_p, ExpressionProperties required_properties_p)
	    : expression(std::move(expression_p)), required_properties(std::move(required_properties_p)) {
	}

	void Execute(Optimizer &optimizer) override;
	string Describe() const override {
		return "optimize expression '" + expression->GetName() + "' for " + required_properties.Dump();
	}
	string TraceJson(const Memo &memo) const override {
		return "{\"task\":\"OptimizeExpression\",\"group\":" + std::to_string(expression->group_id) +
		       ",\"expression\":" + ExpressionRefToJson(memo, expression) +
		       ",\"required\":" + PropertiesToJson(required_properties) + "}";
	}

private:
	GroupExpressionPtr expression;
	ExpressionProperties required_properties;
};

class ApplyRuleTask final : public OptimizationTask {
public:
	ApplyRuleTask(GroupExpressionPtr expression_p, ExpressionProperties required_properties_p, RulePtr rule_p)
	    : expression(std::move(expression_p)), required_properties(std::move(required_properties_p)),
	      rule(std::move(rule_p)) {
	}

	void Execute(Optimizer &optimizer) override;
	string Describe() const override {
		return "apply rule " + rule->GetName() + " to '" + expression->GetName() + "'";
	}
	string TraceJson(const Memo &memo) const override {
		return "{\"task\":\"ApplyRule\",\"rule\":" + JsonQuote(rule->GetName()) +
		       ",\"group\":" + std::to_string(expression->group_id) +
		       ",\"expression\":" + ExpressionRefToJson(memo, expression) +
		       ",\"required\":" + PropertiesToJson(required_properties) + "}";
	}

private:
	GroupExpressionPtr expression;
	ExpressionProperties required_properties;
	RulePtr rule;
};

class OptimizeInputsTask final : public OptimizationTask {
public:
	OptimizeInputsTask(GroupExpressionPtr expression_p, size_t input_index_to_optimize_p)
	    : expression(std::move(expression_p)), input_index_to_optimize(input_index_to_optimize_p) {
	}

	void Execute(Optimizer &optimizer) override;
	string Describe() const override {
		return "optimize input #" + std::to_string(input_index_to_optimize) + " of '" + expression->GetName() + "'";
	}
	string TraceJson(const Memo &memo) const override {
		return "{\"task\":\"OptimizeInputs\",\"group\":" + std::to_string(expression->group_id) +
		       ",\"expression\":" + ExpressionRefToJson(memo, expression) +
		       ",\"input\":" + std::to_string(input_index_to_optimize) + "}";
	}

private:
	GroupExpressionPtr expression;
	const size_t input_index_to_optimize;
};

template <class T, class... ARGS>
std::unique_ptr<OptimizationTask> MakeTask(ARGS &&...args) {
	return std::unique_ptr<OptimizationTask>(new T(std::forward<ARGS>(args)...));
}

void OptimizeGroupTask::Execute(Optimizer &optimizer) {
	auto group = optimizer.GetGroup(group_id);

	// The group is left alone only when all its stages are done for these properties and it has a plan for them:
	// running again would do nothing. A best implementation within some cost is no reason: its cost is an upper
	// bound, and the enforcers of stage 3 may still add what runs on several nodes.
	{
		auto &cost_config = optimizer.GetMemo().GetContext().cost_config;
		bool group_fully_processed = group->IsExplored() && group->IsOptimizedFor(required_properties) &&
		                             group->IsEnforcedFor(required_properties);
		if (group_fully_processed && group->GetBestImplementation(required_properties, cost_config).expression) {
			group->SetFullyDoneFor(required_properties);
			return;
		}
	}

	if (!group->IsExplored()) {
		// Explore the group, then this task again
		optimizer.PushTask(MakeTask<OptimizeGroupTask>(group_id, required_properties));
		optimizer.PushTask(MakeTask<ExploreGroupTask>(group_id));
	} else if (!group->IsOptimizedFor(required_properties)) {
		optimizer.PushTask(MakeTask<OptimizeGroupTask>(group_id, required_properties));
		for (auto &expression : group->logical_expressions) {
			optimizer.PushTask(MakeTask<OptimizeExpressionTask>(expression, required_properties));
		}
		group->SetOptimizedFor(required_properties);
	} else if (!group->IsEnforcedFor(required_properties)) {
		// Stage 3: enforcers over the physical expressions that do not satisfy the required properties. They
		// run once per group and properties, whether the group has a best implementation or not, so that the
		// plans they make (a gather over a subtree on all nodes) compete by cost with implementations that
		// satisfy the properties as they are.
		//
		// A shuffle by the required columns is made from an implementation that is spread over the nodes in
		// any way. The group may have none yet: the rules gave it only what passes the requirement on to its
		// input (a filter over a shuffled read), and the shuffle of the group's own output (the filter first,
		// then fewer rows to move) would never be made. So the group is optimized for the same nodes without
		// columns first.
		auto &required_distribution = required_properties.distribution;
		if (!required_distribution.columns.empty() && !required_distribution.is_replicated &&
		    !required_distribution.without_enforcer) {
			ExpressionProperties source_properties;
			source_properties.distribution.node_count = required_distribution.node_count;
			if (!group->IsFullyDoneFor(source_properties)) {
				optimizer.PushTask(MakeTask<OptimizeGroupTask>(group_id, required_properties));
				optimizer.PushTask(MakeTask<OptimizeGroupTask>(group_id, source_properties));
				return;
			}
		}
		group->SetEnforcedFor(required_properties);

		auto enforcer_expressions = RunEnforcementStage(optimizer, group);
		if (!enforcer_expressions.empty()) {
			// This task first: it is at the bottom, and runs after the inputs of the new expressions are
			// optimized, to see whether they need enforcers in turn
			optimizer.PushTask(MakeTask<OptimizeGroupTask>(group_id, required_properties));
			for (auto &new_expression : enforcer_expressions) {
				optimizer.ScheduleCosting(new_expression);
			}
		}
	} else {
		// Explored, implemented, enforced: done
		group->SetFullyDoneFor(required_properties);
	}
}

GroupExpressions OptimizeGroupTask::RunEnforcementStage(Optimizer &optimizer, const GroupPtr &group) const {
	GroupExpressions enforcer_expressions;

	// Over the expressions that the pass before added, until a pass adds none: a sort makes a sorted gather
	// possible, and so on
	size_t enforced_up_to = 0;
	bool new_enforcers_created = true;
	while (new_enforcers_created) {
		new_enforcers_created = false;

		// A copy: the enforcers add to the list of the group
		auto physical_expressions = group->physical_expressions;
		for (size_t i = enforced_up_to; i < physical_expressions.size(); i++) {
			auto &expression = physical_expressions[i];

			if (required_properties.IsSatisfiedBy(expression->properties)) {
				// It may still wait for its cost, or its inputs may have better implementations by now: the
				// enforcers below are priced on it
				optimizer.CostAndUpdateBest(expression);
				continue;
			}

			for (auto &enforcer : optimizer.GetEnforcerRules()) {
				if (!enforcer->CheckPattern(expression, required_properties, optimizer.GetMemo())) {
					continue;
				}
				// An enforcer returns only what the group took: a structural duplicate is dropped there,
				// and is neither scheduled nor counted as progress
				auto new_expressions = enforcer->Apply(expression, required_properties, optimizer.GetMemo());
				if (new_expressions.empty()) {
					continue;
				}
				enforcer_expressions.insert(enforcer_expressions.end(), new_expressions.begin(), new_expressions.end());
				new_enforcers_created = true;
			}
		}
		enforced_up_to = physical_expressions.size();
	}
	return enforcer_expressions;
}

void ExploreGroupTask::Execute(Optimizer &optimizer) {
	auto group = optimizer.GetGroup(group_id);
	group->SetExplored();
	for (auto &expression : group->logical_expressions) {
		optimizer.PushTask(MakeTask<ExploreExpressionTask>(expression));
	}
}

//! A task per rule that matches the expression, then the exploration of every input group that is not explored.
//! Exploring and optimizing differ in the rules and in the properties that the rules are matched against.
void ScheduleApplicableRules(Optimizer &optimizer, const GroupExpressionPtr &expression,
                             const ExpressionProperties &required_properties, const vector<RulePtr> &rules) {
	vector<std::pair<Promise, RulePtr>> moves;
	for (auto &rule : rules) {
		if (!expression->IsApplied(*rule, required_properties) &&
		    rule->CheckPattern(expression, required_properties, optimizer.GetMemo())) {
			moves.emplace_back(rule->GetPromise(), rule);
		}
	}
	// Ascending, so that the stack gives the rule with the highest promise first; rules of one promise in the
	// order they are registered in
	std::stable_sort(moves.begin(), moves.end(),
	                 [](const std::pair<Promise, RulePtr> &left, const std::pair<Promise, RulePtr> &right) {
		                 return left.first < right.first;
	                 });
	for (auto &move : moves) {
		optimizer.PushTask(MakeTask<ApplyRuleTask>(expression, required_properties, move.second));
	}
	for (auto &input : expression->inputs) {
		if (!optimizer.GetGroup(input.group_id)->IsExplored()) {
			optimizer.PushTask(MakeTask<ExploreGroupTask>(input.group_id));
		}
	}
}

void ExploreExpressionTask::Execute(Optimizer &optimizer) {
	// Transformations make logical expressions: they are matched against no required properties
	ScheduleApplicableRules(optimizer, expression, ExpressionProperties(), optimizer.GetTransformationRules());
}

void OptimizeExpressionTask::Execute(Optimizer &optimizer) {
	ScheduleApplicableRules(optimizer, expression, required_properties, optimizer.GetImplementationRules());
}

void ApplyRuleTask::Execute(Optimizer &optimizer) {
	// Rules may read the statistics
	optimizer.DeriveStatistics(expression->group_id);

	auto new_expressions = rule->Apply(expression, required_properties, optimizer.GetMemo());
	for (auto &new_expression : new_expressions) {
		if (rule->IsTransformation()) {
			optimizer.PushTask(MakeTask<ExploreExpressionTask>(new_expression));
		} else {
			optimizer.ScheduleCosting(new_expression);
		}
	}
}

void OptimizeInputsTask::Execute(Optimizer &optimizer) {
	// All inputs are optimized: price the expression
	if (input_index_to_optimize == expression->inputs.size()) {
		auto &cost_config = optimizer.GetMemo().GetContext().cost_config;
		// An input without an implementation: the expression cannot be built
		for (auto &input : expression->inputs) {
			if (!optimizer.GetGroup(input.group_id)
			         ->GetBestImplementation(input.required_properties, cost_config)
			         .expression) {
				return;
			}
		}
		optimizer.DeriveStatistics(expression->group_id);
		optimizer.CostAndUpdateBest(expression);
		return;
	}

	auto &input = expression->inputs[input_index_to_optimize];
	auto child_group = optimizer.GetGroup(input.group_id);
	// The input group is skipped only when all its stages are done for what is required. One that merely has a
	// best implementation already may still get a cheaper one from an enforcer.
	bool child_already_done = child_group->IsFullyDoneFor(input.required_properties);

	optimizer.PushTask(MakeTask<OptimizeInputsTask>(expression, input_index_to_optimize + 1));
	if (!child_already_done) {
		// No cost budget for the subtree: the best cost of a sibling that is still being optimized is an upper
		// bound, and pruning by it could drop what becomes the cheapest. The task budget bounds the work.
		optimizer.PushTask(MakeTask<OptimizeGroupTask>(input.group_id, input.required_properties));
	}
}

//! The partition keys of a partitioned sort as columns that the streams are disjoint on, or nothing when the split
//! cannot be made again safely: the keys must be a prefix of the sort, columns of its input, and of types whose
//! equal values hash equally
DistributionColumns StreamSplitColumns(const Step &sorting_step) {
	auto &partition_by = sorting_step.sorting.partition_by;
	auto &sort_description = sorting_step.sorting.sort_description;
	if (sort_description.size() < partition_by.size() ||
	    !std::equal(partition_by.begin(), partition_by.end(), sort_description.begin())) {
		return DistributionColumns();
	}
	auto &input_header = sorting_step.input_headers.front();
	DistributionColumns columns;
	for (auto &partition_column : partition_by) {
		auto column = FindColumn(input_header, partition_column.column);
		if (!column || column->breaks_hash_sharding) {
			return DistributionColumns();
		}
		columns.push_back(NameSet {partition_column.column});
	}
	return columns;
}

bool HeadersHaveEqualStructure(const Header &left, const Header &right) {
	if (left.size() != right.size()) {
		return false;
	}
	for (size_t i = 0; i < left.size(); i++) {
		if (left[i].name != right[i].name || left[i].type != right[i].type) {
			return false;
		}
	}
	return true;
}

//! Drops the columns that the parent does not take and puts the others into its order: an Expression over the plan
//! when the header of the plan is not the expected one
void AddConvertingExpression(PlanNodePtr &plan, const Header &expected_header) {
	auto &current_header = plan->step->output_header;
	if (HeadersHaveEqualStructure(current_header, expected_header)) {
		return;
	}
	auto step = std::make_shared<Step>();
	step->kind = StepKind::EXPRESSION;
	step->name = "Expression";
	step->serialization_name = "Expression";
	step->description = "Convert column list";
	step->distribution_passthrough = true;
	step->input_headers.push_back(current_header);
	step->has_output_header = true;
	step->output_header = expected_header;
	// The columns are matched by name; a column of another type is cast
	auto &dag = step->expression.dag;
	for (auto &column : current_header) {
		DagNode input;
		input.type = DagNodeType::INPUT;
		input.name = column.name;
		input.result_type = column.type;
		dag.inputs.push_back(dag.nodes.size());
		dag.nodes.push_back(std::move(input));
	}
	for (auto &column : expected_header) {
		size_t source = 0;
		while (source < current_header.size() && current_header[source].name != column.name) {
			source++;
		}
		if (source == current_header.size()) {
			throw Error(ErrorKind::LOGICAL, "Cascades optimizer: the plan below a step has no column '" + column.name +
			                                    "' that the step expects");
		}
		if (current_header[source].type == column.type) {
			dag.outputs.push_back(source);
			continue;
		}
		DagNode cast;
		cast.type = DagNodeType::FUNCTION;
		cast.name = column.name;
		cast.result_type = column.type;
		cast.has_function = true;
		cast.function = "_CAST";
		cast.children.push_back(source);
		dag.outputs.push_back(dag.nodes.size());
		dag.nodes.push_back(std::move(cast));
	}

	PlanNodePtr converting(new PlanNode());
	converting->step = std::move(step);
	converting->children.push_back(std::move(plan));
	plan = std::move(converting);
}

bool IsJoinStrategy(const ImplementationStrategy *strategy) {
	return strategy->id == StrategyId::LOCAL_JOIN || strategy->id == StrategyId::BROADCAST_JOIN ||
	       strategy->id == StrategyId::SHUFFLE_JOIN;
}

//! A copy of the step of the expression. The strategies of a join and of a replicated subplan share the logical
//! step, so the description that names the strategy is made here; other strategies get theirs from their rules.
std::shared_ptr<Step> CloneStepForBestPlan(const GroupExpression &expression) {
	auto step = CloneStepForRule(*expression.GetStep());
	if (expression.strategy &&
	    (IsJoinStrategy(expression.strategy) || expression.strategy->id == StrategyId::REPLICATED_SUBPLAN)) {
		auto &suffix = expression.description_suffix;
		auto &original = expression.GetStep()->description;
		if (suffix.empty()) {
			SetStepDescription(*step, string(expression.strategy->name) + " " + original);
		} else {
			SetStepDescription(*step, string(expression.strategy->name) + " " + suffix + " " + original);
		}
	}
	return step;
}

//! The partial aggregation under a merge per bucket gives its result in bucket order only for the memory-efficient
//! merge on one node, which shares its memo group: the shuffle between them keeps no order, and with the order the
//! partial aggregation would send its result from one stream
void DropBucketOrderOfPartialAggregationBelow(PlanNode *node) {
	while (node->children.size() == 1 && node->step->kind == StepKind::EXCHANGE) {
		node = node->children.front().get();
	}
	if (node->step->kind == StepKind::AGGREGATING && !node->step->aggregation.final) {
		node->step->aggregation.bucket_order = false;
	}
}

} // namespace

uint64_t EffectiveTaskLimit(uint64_t requested) {
	if (requested > 0 && requested < DEFAULT_TASK_LIMIT) {
		return requested;
	}
	return DEFAULT_TASK_LIMIT;
}

Optimizer::Optimizer(StatisticsSource &statistics_p) : statistics(statistics_p), cost_estimator(memo) {
	// (the context of the memo is set after the rules are, so `AggregationPushdown` is always there and matches
	// nothing when its setting is off)
	AddRule(CreateJoinCommutativity());
	AddRule(CreateHashJoinImplementation());
	AddRule(CreateDefaultImplementation());
	AddRule(CreateDistributionPassthrough());
	AddRule(CreateUnionImplementation());
	AddRule(CreateTwoStageAggregationTransformation());
	AddRule(CreateAggregationPushdown());
	AddRule(CreateAggregationImplementation());
	AddRule(CreateDistinctImplementation());
	AddRule(CreateMergingAggregationImplementation());
	AddRule(CreateLocalReadImplementation());
	AddRule(CreateParallelReadImplementation());
	AddRule(CreateReplicatedReadImplementation());
	AddRule(CreateReplicatedSubplanImplementation());
	AddRule(CreateTopNImplementation());
	AddRule(CreateTwoStageTopN());
	AddRule(CreateWindowImplementation());
	enforcer_rules.push_back(CreateDistributionEnforcer());
	enforcer_rules.push_back(CreateSortingEnforcer());
}

Optimizer::~Optimizer() {
}

void Optimizer::AddRule(RulePtr rule) {
	if (rule->IsTransformation()) {
		transformation_rules.push_back(std::move(rule));
	} else {
		implementation_rules.push_back(std::move(rule));
	}
}

std::pair<GroupId, ExpressionProperties> Optimizer::AddGroup(const PlanInput &node) {
	auto &step = *node.step;
	// A full sort without a limit is taken off: a sorting is a physical property, not a logical operator. The
	// group of its input is returned with the sorting as what is required of it, and the caller puts that on the
	// input of the expression above. A sort with a limit is a top-N, which reduces rows, and stays an operator.
	if (step.kind == StepKind::SORTING && step.sorting.sort_type == "Full" && step.sorting.limit == 0) {
		if (node.children.size() != 1) {
			throw Error(ErrorKind::LOGICAL,
			            "Cascades optimizer: a sort with " + std::to_string(node.children.size()) + " inputs");
		}
		auto child_group_id = AddGroup(node.children.front()).first;
		ExpressionProperties stripped_properties;
		stripped_properties.sorting = step.sorting.sort_description;
		stripped_properties.sorting_for_window = step.sorting.window_sorting;
		// The stream layout that the sort made is required too: a plain sort merges the streams of a node into
		// one, a partitioned sort (which the planner builds for windows) keeps them disjoint on the partition
		// keys. A partitioned sort whose keys cannot be split by requires one stream, which keeps every group
		// whole.
		DistributionColumns disjoint_columns;
		if (step.sorting.HasPartitions()) {
			disjoint_columns = StreamSplitColumns(step);
		}
		if (!disjoint_columns.empty()) {
			stripped_properties.SetDisjointStreams(std::move(disjoint_columns));
		} else {
			stripped_properties.stream_layout = StreamLayout::SINGLE;
		}
		return std::make_pair(child_group_id, stripped_properties);
	}

	auto group_expression = std::make_shared<GroupExpression>(node.step);
	auto group_id = memo.AddGroup(group_expression);
	for (auto &child_node : node.children) {
		auto input = AddGroup(child_node);
		group_expression->inputs.emplace_back(input.first, input.second);
	}
	return std::make_pair(group_id, ExpressionProperties());
}

void Optimizer::PushTask(std::unique_ptr<OptimizationTask> task) {
	tasks.push_back(std::move(task));
}

void Optimizer::DeriveStatistics(GroupId group_id) {
	statistics.DeriveStatistics(memo, group_id);
}

void Optimizer::CostAndUpdateBest(const GroupExpressionPtr &expression) {
	auto &cost_config = memo.GetContext().cost_config;
	auto group = memo.GetGroup(expression->group_id);
	auto cost = cost_estimator.EstimateCost(expression);
	// No cost for it: plan extraction must never walk into a subtree that has no implementation for an input
	if (!cost.buildable) {
		return;
	}
	expression->cost = cost;
	group->UpdateBestImplementation(expression, cost_config);
}

bool Optimizer::TryUpdateBestPlanDirectly(const GroupExpressionPtr &expression) {
	auto &cost_config = memo.GetContext().cost_config;
	// All inputs must have all their stages done. A group can be done and have no implementation (no rule gives
	// the required distribution): the expression is skipped then.
	for (auto &input : expression->inputs) {
		auto child_group = GetGroup(input.group_id);
		if (!child_group->IsFullyDoneFor(input.required_properties)) {
			return false;
		}
		if (!child_group->GetBestImplementation(input.required_properties, cost_config).expression) {
			return true;
		}
	}
	DeriveStatistics(expression->group_id);
	CostAndUpdateBest(expression);
	return true;
}

void Optimizer::ScheduleCosting(const GroupExpressionPtr &expression) {
	if (!TryUpdateBestPlanDirectly(expression)) {
		PushTask(MakeTask<OptimizeInputsTask>(expression, 0));
	}
}

bool Optimizer::Search(GroupId root_group_id, const ExpressionProperties &root_required_properties) {
	if (search_was_called) {
		throw Error(ErrorKind::LOGICAL, "Cascades optimizer: a second search; the memo and the tasks are of one run");
	}
	search_was_called = true;

	PushTask(MakeTask<OptimizeGroupTask>(root_group_id, root_required_properties));

	// The limit is on tasks and not on time, so that the plan of a query does not depend on the load of the machine
	for (; !tasks.empty() && executed_tasks < task_limit; executed_tasks++) {
		auto task = std::move(tasks.back());
		tasks.pop_back();
		if (trace_enabled) {
			task_trace.push_back(task->TraceJson(memo));
		}
		task->Execute(*this);
	}
	return tasks.empty();
}

bool Optimizer::SearchAlso(GroupId root_group_id, const ExpressionProperties &root_required_properties) {
	if (!search_was_called || !tasks.empty()) {
		throw Error(ErrorKind::LOGICAL, "Cascades optimizer: no search that ended to go on from");
	}
	PushTask(MakeTask<OptimizeGroupTask>(root_group_id, root_required_properties));
	for (; !tasks.empty() && executed_tasks < task_limit; executed_tasks++) {
		auto task = std::move(tasks.back());
		tasks.pop_back();
		if (trace_enabled) {
			task_trace.push_back(task->TraceJson(memo));
		}
		task->Execute(*this);
	}
	return tasks.empty();
}

PlanNodePtr Optimizer::Optimize(GroupId root_group_id, const ExpressionProperties &root_required_properties) {
	if (!Search(root_group_id, root_required_properties)) {
		throw Error(ErrorKind::UNSUPPORTED,
		            "Cascades optimizer did not finish within the task budget of " + std::to_string(task_limit) +
		                " tasks (root group #" + std::to_string(root_group_id) + ", required properties " +
		                root_required_properties.Dump() + ", " + std::to_string(memo.GetGroupCount()) +
		                " groups in memo, " + std::to_string(tasks.size()) +
		                " tasks left, next: " + tasks.back()->Describe() + ")");
	}
	return BuildBestPlan(root_group_id, root_required_properties);
}

PlanNodePtr Optimizer::BuildBestPlan(GroupId subtree_root_group_id, const ExpressionProperties &required_properties) {
	auto &cost_config = memo.GetContext().cost_config;

	// The expressions with one input on the path from the root. An enforcer is no answer to its own input, but
	// the enforcers of a group can lead to each other through different required properties (a gather from N
	// nodes, a scatter from one). Their costs keep that from being a cycle only while an exchange costs more than
	// nothing, so the path excludes it. Of the path only: the same expression can be used in another branch.
	std::unordered_set<const GroupExpression *> active_path;

	struct Frame {
		GroupId group_id;
		GroupExpressionPtr expression;
		size_t next_child;
		vector<PlanNodePtr> child_plans;
		bool on_active_path;
	};
	vector<Frame> stack;
	PlanNodePtr result;

	auto push_frame = [&](GroupId group_id, GroupExpressionPtr expression) {
		const bool on_active_path = expression->inputs.size() == 1;
		if (on_active_path) {
			active_path.insert(expression.get());
		}
		Frame frame;
		frame.group_id = group_id;
		frame.expression = std::move(expression);
		frame.next_child = 0;
		frame.on_active_path = on_active_path;
		stack.push_back(std::move(frame));
	};

	// No implementation at the root: the query has no plan (an operator that runs on one node only under a
	// requirement of several). Below the root a missing one is a bug: a best implementation has inputs that can
	// be built.
	{
		auto root_best =
		    memo.GetGroup(subtree_root_group_id)->GetBestImplementation(required_properties, cost_config, active_path);
		if (!root_best.expression) {
			throw Error(ErrorKind::UNSUPPORTED,
			            "Cascades optimizer: no plan satisfies " + required_properties.Dump() + " at the root");
		}
		push_frame(subtree_root_group_id, std::move(root_best.expression));
	}

	while (!stack.empty()) {
		auto &frame = stack.back();

		// The inputs first
		if (frame.next_child < frame.expression->inputs.size()) {
			auto &input = frame.expression->inputs[frame.next_child];
			frame.next_child++;
			auto group = memo.GetGroup(input.group_id);
			auto child = group->GetBestImplementation(input.required_properties, cost_config, active_path).expression;
			if (!child) {
				throw Error(ErrorKind::LOGICAL,
				            "Cascades optimizer: no acyclic implementation found for group #" +
				                std::to_string(input.group_id) + " satisfying required properties " +
				                input.required_properties.Dump() + ".\nGroup state:\n" + group->Dump(cost_config));
			}
			push_frame(input.group_id, std::move(child));
			continue;
		}

		// Then the node
		auto group = memo.GetGroup(frame.group_id);
		result.reset(new PlanNode());
		result->step = CloneStepForBestPlan(*frame.expression);
		if (frame.expression->inputs.size() == 1) {
			if (frame.expression->strategy == GetStrategy(StrategyId::SHUFFLE_MERGE)) {
				DropBucketOrderOfPartialAggregationBelow(frame.child_plans[0].get());
			}
		}
		for (size_t i = 0; i < frame.child_plans.size(); i++) {
			AddConvertingExpression(frame.child_plans[i], result->step->input_headers.at(i));
			result->children.push_back(std::move(frame.child_plans[i]));
		}
		if (!group->statistics.HasValue()) {
			throw Error(ErrorKind::LOGICAL, "Cascades optimizer: group #" + std::to_string(frame.group_id) +
			                                    " of the plan has no statistics");
		}
		result->group_id = frame.group_id;
		result->physical_index = 0;
		while (result->physical_index < group->physical_expressions.size() &&
		       group->physical_expressions[result->physical_index] != frame.expression) {
			result->physical_index++;
		}
		result->has_estimation = true;
		result->cost = frame.expression->cost->subtree_cost.Total(cost_config);
		result->rows = group->statistics->estimated_row_count;
		for (auto &filtered : frame.expression->filtered_reads) {
			result->filter_keeps = std::min(result->filter_keeps, filtered.second);
		}

		if (frame.on_active_path) {
			active_path.erase(frame.expression.get());
		}
		stack.pop_back();
		if (!stack.empty()) {
			stack.back().child_plans.push_back(std::move(result));
		}
	}
	return result;
}

} // namespace cascades
} // namespace skein
