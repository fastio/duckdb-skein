// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/cascades/rule.hpp"

#include <algorithm>
#include <unordered_map>
#include <unordered_set>

namespace skein {
namespace cascades {

namespace {

//! The join under the matched aggregation, reached directly or through one Expression that only passes columns on
//! (`Before GROUP BY`), which the transformation drops
struct MatchedJoin {
	GroupExpressionPtr join_expression;
	const Step *join_step = nullptr;
	const Step *peeled_expression = nullptr;
};

//! The columns of each input that the conjuncts of the join condition and of the residual filter read
struct ConditionInputs {
	Names left;
	Names right;
};

//! The output columns of the join that are columns of an input as they are, by input
struct JoinOutputBindings {
	NameSet left;
	NameSet right;
};

enum class Side : uint8_t { LEFT, RIGHT };

//! Which joins an aggregation is pushed through, and to which side. The pushed side is never the one the join
//! fills with defaults: a state made of nothing is an empty state, which adds nothing where the original plan
//! counts a row. By strictness:
//!   - ALL: a pushed row comes out once per matching row of the other side, which depends on the columns of the
//!     condition only; they are keys of the pushed aggregation, so whole groups are multiplied alike and the merge
//!     above gives the result of the original plan;
//!   - ANY, SEMI, ANTI: only when the strictness filters the pushed side itself, so that each pushed row comes out
//!     once at most. An inner ANY join gives one row per key, and RIGHT_ANY as well, which is not that.
bool IsPushdownAllowed(const JoinInfo &join, Side side) {
	const char *pushed_side_kind = side == Side::LEFT ? "LEFT" : "RIGHT";
	if (join.join_kind != "INNER" && join.join_kind != pushed_side_kind) {
		return false;
	}
	if (join.strictness == "ALL") {
		return true;
	}
	if (join.strictness == "ANY" || join.strictness == "SEMI" || join.strictness == "ANTI") {
		return join.join_kind == pushed_side_kind;
	}
	return false;
}

//! The whole aggregation goes below the join and nothing is merged above: the join gives each pushed row once at
//! most. The caller checks that every key is of the pushed side and that the condition reads keys only.
bool IsFullPushdownAllowed(const JoinInfo &join, Side side) {
	const char *pushed_side_kind = side == Side::LEFT ? "LEFT" : "RIGHT";
	return join.join_kind == pushed_side_kind &&
	       (join.strictness == "ANY" || join.strictness == "SEMI" || join.strictness == "ANTI");
}

void AddJoinCandidate(vector<MatchedJoin> &result, const GroupExpressionPtr &join_expression,
                      const Step *peeled_expression) {
	for (auto &existing : result) {
		if (existing.join_expression == join_expression) {
			return;
		}
	}
	auto &step = *join_expression->GetStep();
	if (step.kind != StepKind::JOIN || join_expression->inputs.size() != 2) {
		return;
	}
	// (an input that is aggregated before a join that is a set operation would lose the duplicates it counts)
	if (step.join.set_operation != "None") {
		return;
	}
	MatchedJoin match;
	match.join_expression = join_expression;
	match.join_step = &step;
	match.peeled_expression = peeled_expression;
	result.push_back(std::move(match));
}

//! Every join among the logical expressions of the group below the aggregation, and of the group below an
//! Expression of that group. An input with required properties has a sorting that the transformation would
//! drop: such shapes do not match. `stop_at_first_pushable`: the first candidate whose kind and strictness allow
//! a side is all that is asked for.
vector<MatchedJoin> CollectJoinsUnderAggregation(const GroupExpression &expression, const Memo &memo,
                                                 bool stop_at_first_pushable) {
	vector<MatchedJoin> result;
	if (expression.inputs.size() != 1) {
		return result;
	}
	const ExpressionProperties no_properties;
	if (!(expression.inputs[0].required_properties == no_properties)) {
		return result;
	}
	auto is_pushable = [](const MatchedJoin &match) {
		return IsPushdownAllowed(match.join_step->join, Side::LEFT) ||
		       IsPushdownAllowed(match.join_step->join, Side::RIGHT);
	};
	for (auto &child_expression : memo.GetGroup(expression.inputs[0].group_id)->logical_expressions) {
		const size_t size_before = result.size();
		auto &child_step = *child_expression->GetStep();
		if (child_step.kind == StepKind::JOIN) {
			AddJoinCandidate(result, child_expression, nullptr);
		} else if (child_step.kind == StepKind::EXPRESSION) {
			if (child_expression->inputs.size() != 1 ||
			    !(child_expression->inputs[0].required_properties == no_properties)) {
				continue;
			}
			for (auto &grandchild_expression :
			     memo.GetGroup(child_expression->inputs[0].group_id)->logical_expressions) {
				if (grandchild_expression->GetStep()->kind == StepKind::JOIN) {
					AddJoinCandidate(result, grandchild_expression, &child_step);
				}
			}
		}
		if (stop_at_first_pushable) {
			for (size_t i = size_before; i < result.size(); i++) {
				if (is_pushable(result[i])) {
					return {result[i]};
				}
			}
		}
	}
	if (stop_at_first_pushable) {
		return {};
	}
	return result;
}

bool HeaderHas(const Header &header, const string &name) {
	return FindColumn(header, name) != nullptr;
}

//! False when a column the condition reads is of neither input, or the condition has a function that gives
//! another result for the same arguments within the query (it is evaluated per joined row, and the rewrite would
//! have it evaluated once per group), or the join does not say which nodes its condition is
bool CollectConditionInputs(const Step &join_step, ConditionInputs &result) {
	auto &join = join_step.join;
	if (!join.has_condition_nodes) {
		return false;
	}
	auto &dag = join.dag;
	std::unordered_set<size_t> inputs(dag.inputs.begin(), dag.inputs.end());
	auto &left_header = join_step.input_headers.front();
	auto &right_header = join_step.input_headers.back();

	vector<size_t> stack;
	stack.insert(stack.end(), join.predicate_nodes.begin(), join.predicate_nodes.end());
	stack.insert(stack.end(), join.residual_nodes.begin(), join.residual_nodes.end());
	std::unordered_set<size_t> visited;
	NameSet seen_left;
	NameSet seen_right;
	while (!stack.empty()) {
		const size_t index = stack.back();
		stack.pop_back();
		if (!visited.insert(index).second) {
			continue;
		}
		auto &node = dag.nodes[index];
		if (node.has_function && !node.deterministic_in_query) {
			return false;
		}
		if (node.type == DagNodeType::INPUT) {
			if (!inputs.count(index)) {
				return false;
			}
			if (HeaderHas(left_header, node.name)) {
				if (seen_left.insert(node.name).second) {
					result.left.push_back(node.name);
				}
			} else if (HeaderHas(right_header, node.name)) {
				if (seen_right.insert(node.name).second) {
					result.right.push_back(node.name);
				}
			} else {
				return false;
			}
		}
		for (size_t child : node.children) {
			stack.push_back(child);
		}
	}
	return true;
}

JoinOutputBindings CollectOutputBindings(const Step &join_step) {
	JoinOutputBindings result;
	auto &dag = join_step.join.dag;
	for (size_t output : dag.outputs) {
		auto &node = dag.nodes[output];
		if (node.type != DagNodeType::INPUT) {
			continue;
		}
		if (HeaderHas(join_step.input_headers.front(), node.name)) {
			result.left.insert(node.name);
		} else if (HeaderHas(join_step.input_headers.back(), node.name)) {
			result.right.insert(node.name);
		}
	}
	return result;
}

//! Which inputs the columns that `root` is computed from are of
void SourceSides(const Step &join_step, const ActionsDag &dag, size_t root, bool &from_left, bool &from_right) {
	vector<size_t> stack {root};
	std::unordered_set<size_t> visited;
	while (!stack.empty()) {
		const size_t index = stack.back();
		stack.pop_back();
		if (!visited.insert(index).second) {
			continue;
		}
		auto &node = dag.nodes[index];
		if (node.type == DagNodeType::INPUT) {
			if (HeaderHas(join_step.input_headers.front(), node.name)) {
				from_left = true;
			} else if (HeaderHas(join_step.input_headers.back(), node.name)) {
				from_right = true;
			}
		}
		stack.insert(stack.end(), node.children.begin(), node.children.end());
	}
}

//! The join changes the type of the columns of a side on its way out (`join_use_nulls`, the casts of `USING`):
//! an output that is computed from the columns of one side. The state of an aggregate function cannot be made
//! Nullable, so such a join takes no pushed aggregation.
bool ChangesTypes(const Step &join_step) {
	auto &dag = join_step.join.dag;
	for (size_t output : dag.outputs) {
		auto &node = dag.nodes[output];
		if (node.type == DagNodeType::INPUT || node.type == DagNodeType::COLUMN) {
			continue;
		}
		bool from_left = false;
		bool from_right = false;
		SourceSides(join_step, dag, output, from_left, from_right);
		if (from_left != from_right) {
			return true;
		}
	}
	return false;
}

//! The nodes that `roots` are computed from, each after its arguments, the arguments of a node in their order: the
//! order a part of a dag is copied in
vector<size_t> PostOrder(const ActionsDag &dag, const vector<size_t> &roots) {
	vector<size_t> order;
	std::unordered_set<size_t> visited;
	vector<std::pair<size_t, size_t>> stack;
	for (size_t root : roots) {
		if (!visited.insert(root).second) {
			continue;
		}
		stack.emplace_back(root, 0);
		while (!stack.empty()) {
			const size_t node = stack.back().first;
			auto &children = dag.nodes[node].children;
			if (stack.back().second < children.size()) {
				const size_t child = children[stack.back().second++];
				if (visited.insert(child).second) {
					stack.emplace_back(child, 0);
				}
				continue;
			}
			order.push_back(node);
			stack.pop_back();
		}
	}
	return order;
}

//! The join with the header of its pushed input replaced by `new_pushed_header` (what the pushed aggregation
//! returns) and `output_names` as its output. Its expressions are made anew: the columns of both inputs as the
//! inputs of the dag, then what the condition computes, copied from the old dag. Null when a column the condition
//! reads, or one of the output, is in neither header.
std::shared_ptr<Step> RebuildJoinWithNewInput(const Step &join_step, size_t pushed_input_index,
                                              const Header &new_pushed_header, const Names &output_names) {
	auto &join = join_step.join;
	auto &old_dag = join.dag;

	auto new_step = join_step.Clone();
	new_step->input_headers[pushed_input_index] = new_pushed_header;
	auto &left_header = new_step->input_headers.front();
	auto &right_header = new_step->input_headers.back();

	ActionsDag dag;
	std::unordered_map<string, size_t> inputs_by_name;
	for (auto header : {&left_header, &right_header}) {
		for (auto &column : *header) {
			DagNode input;
			input.type = DagNodeType::INPUT;
			input.name = column.name;
			input.result_type = column.type;
			// (of two columns of one name the condition reads the first)
			inputs_by_name.emplace(column.name, dag.nodes.size());
			dag.inputs.push_back(dag.nodes.size());
			dag.nodes.push_back(std::move(input));
		}
	}

	vector<size_t> roots = join.predicate_nodes;
	roots.insert(roots.end(), join.residual_nodes.begin(), join.residual_nodes.end());
	std::unordered_map<size_t, size_t> copies;
	for (size_t old_index : PostOrder(old_dag, roots)) {
		auto &old_node = old_dag.nodes[old_index];
		if (old_node.type == DagNodeType::INPUT) {
			auto input = inputs_by_name.find(old_node.name);
			if (input == inputs_by_name.end()) {
				return nullptr;
			}
			copies[old_index] = input->second;
			continue;
		}
		auto node = old_node;
		for (auto &child : node.children) {
			child = copies.at(child);
		}
		copies[old_index] = dag.nodes.size();
		dag.nodes.push_back(std::move(node));
	}

	Header output_header;
	for (auto &name : output_names) {
		auto input = inputs_by_name.find(name);
		if (input == inputs_by_name.end()) {
			return nullptr;
		}
		dag.outputs.push_back(input->second);
		auto column = FindColumn(left_header, name);
		output_header.push_back(column ? *column : *FindColumn(right_header, name));
	}

	auto &new_join = new_step->join;
	new_join.dag = std::move(dag);
	for (size_t i = 0; i < new_join.predicate_nodes.size(); i++) {
		new_join.predicate_nodes[i] = copies.at(join.predicate_nodes[i]);
	}
	for (size_t i = 0; i < new_join.residual_nodes.size(); i++) {
		new_join.residual_nodes[i] = copies.at(join.residual_nodes[i]);
	}
	// The estimate of the rows was of the join of rows that were not aggregated: without it the rows of the new
	// join are derived from its inputs
	new_join.result_rows_estimation = Optional<double>();
	new_step->has_output_header = true;
	new_step->output_header = std::move(output_header);
	return new_step;
}

//! Each key that has no distinct count is estimated as a tenth of the rows, which is a fair guess for the cost of
//! the original aggregation; the pushed one has more keys, and the guess would price them as if they were the
//! original ones. Every pushed key has a count of its own.
bool PushedKeysHaveReliableCardinality(const ExpressionStatistics &input_statistics, const Names &pushed_keys) {
	for (auto &key : pushed_keys) {
		auto statistics = input_statistics.column_statistics.find(key);
		if (statistics == input_statistics.column_statistics.end() || statistics->second.num_distinct_values == 0) {
			return false;
		}
	}
	return true;
}

//! By how much the pushed aggregation has to shrink its input for certain
const double MIN_GUARANTEED_REDUCTION = 2.0;

//! The product of the distinct counts of the pushed keys is the most groups there can be. The search prices the
//! alternative by the largest of them, so the product has to show the reduction.
bool PushedKeysGuaranteeReduction(const ExpressionStatistics &input_statistics, const Names &pushed_keys) {
	double composite = 1;
	for (auto &key : pushed_keys) {
		const double distinct_values =
		    std::min(static_cast<double>(input_statistics.column_statistics.at(key).num_distinct_values),
		             input_statistics.estimated_row_count);
		composite *= distinct_values;
		if (composite >= input_statistics.estimated_row_count) {
			composite = input_statistics.estimated_row_count;
			break;
		}
	}
	return composite * MIN_GUARANTEED_REDUCTION <= input_statistics.estimated_row_count;
}

struct PushdownKeys {
	//! The keys of the aggregation that are of the pushed side, then the columns of that side the condition reads
	Names pushed_keys;
	NameSet pushed_key_set;
	bool has_other_side_keys = false;
	bool condition_extends_keys = false;
};

//! False when a key is of both inputs or of none, is not an output of the join that is a column of its input, or
//! is there twice
bool ClassifyPushdownKeys(const AggregationInfo &aggregation, const Header &pushed_header, const Header &other_header,
                          const NameSet &pushed_bindings, const NameSet &other_bindings,
                          const Names &pushed_condition_inputs, PushdownKeys &result) {
	NameSet other_key_set;
	for (auto &key : aggregation.keys) {
		const bool in_pushed = HeaderHas(pushed_header, key);
		const bool in_other = HeaderHas(other_header, key);
		if (in_pushed == in_other) {
			return false;
		}
		if (!(in_pushed ? pushed_bindings : other_bindings).count(key)) {
			return false;
		}
		if (in_pushed) {
			if (!result.pushed_key_set.insert(key).second) {
				return false;
			}
			result.pushed_keys.push_back(key);
		} else if (!other_key_set.insert(key).second) {
			return false;
		}
	}
	result.has_other_side_keys = !other_key_set.empty();
	for (auto &name : pushed_condition_inputs) {
		if (result.pushed_key_set.insert(name).second) {
			result.pushed_keys.push_back(name);
			result.condition_extends_keys = true;
		}
	}
	return true;
}

//! Whether `alternative` has the columns of `original`, each of the same type, and no other
bool HasColumnsOf(const Header &alternative, const Header &original) {
	if (alternative.size() != original.size()) {
		return false;
	}
	for (auto &column : original) {
		auto alternative_column = FindColumn(alternative, column.name);
		if (!alternative_column || alternative_column->type != column.type) {
			return false;
		}
	}
	return true;
}

//! Pushes an aggregation below a join. Partly (shown for the left side):
//!
//!     Aggregating(final, keys=G, aggs=F)      Aggregating(only_merge, keys=G, aggs=F)
//!             |                                            |
//!           Join(L, R)                =>                 Join'(L', R)
//!           /      \                                     /      \
//!          L        R                     Aggregating(final=false,
//!                                           keys=G_L+J_L, aggs=F)
//!                                                 |
//!                                                 L
//!
//! G_L are the keys of L, J_L the columns of L that the join condition reads. The rows of a partial group are the
//! same to the join, which keeps or multiplies whole groups; merging a state m times is what its rows m times give.
//! Wholly: when every key is of the pushed side, the condition reads keys only and the join gives each pushed row
//! once at most, the aggregation stays final below the join and nothing is merged above. Only that one is made
//! where it is allowed. No pushdown without distinct counts of the pushed keys that show the input shrinks.
class AggregationPushdown : public Rule {
public:
	string GetName() const override {
		return "AggregationPushdown";
	}

	bool CheckPattern(const GroupExpressionPtr &expression, const ExpressionProperties &,
	                  const Memo &memo) const override {
		if (!memo.GetContext().cascades_aggregation_pushdown) {
			return false;
		}
		auto &step = *expression->GetStep();
		if (step.kind != StepKind::AGGREGATING || expression->strategy != nullptr) {
			return false;
		}
		auto &aggregation = step.aggregation;
		// (grouping sets: their states are not merged across nodes; a limit of the rows of the whole result is one
		// aggregator's; a merge is the half of a split already)
		if (!aggregation.final || !aggregation.grouping_sets.empty() || aggregation.overflow_row ||
		    aggregation.max_rows_to_group_by != 0 || aggregation.only_merge || aggregation.in_order ||
		    aggregation.explicit_sorting_required) {
			return false;
		}
		if (aggregation.no_pushdown) {
			return false;
		}
		// Without keys an empty join gives one row, and nothing through a partial and a merge
		if (aggregation.keys.empty()) {
			return false;
		}
		return !CollectJoinsUnderAggregation(*expression, memo, true).empty();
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
		auto &aggregation_step = *expression->GetStep();
		if (aggregation_step.kind != StepKind::AGGREGATING) {
			throw Error(ErrorKind::LOGICAL,
			            "AggregationPushdown: the expression '" + expression->GetDescription() + "' is no aggregation");
		}
		auto &aggregation = aggregation_step.aggregation;
		GroupExpressions result;
		for (auto &match : CollectJoinsUnderAggregation(*expression, memo, false)) {
			auto &join_step = *match.join_step;
			if (ChangesTypes(join_step)) {
				continue;
			}
			// Every column the aggregation needs has to come through the dropped Expression as it is
			if (match.peeled_expression) {
				Names needed_names = aggregation.keys;
				for (auto &aggregate : aggregation.aggregates) {
					needed_names.insert(needed_names.end(), aggregate.arguments.begin(), aggregate.arguments.end());
				}
				bool traced = true;
				for (auto &name : needed_names) {
					string input_name;
					if (ClassifyOutputName(match.peeled_expression->expression.dag, name, input_name) !=
					        TranslatedName::TRACED ||
					    input_name != name) {
						traced = false;
						break;
					}
				}
				if (!traced) {
					continue;
				}
			}
			ConditionInputs condition_inputs;
			if (!CollectConditionInputs(join_step, condition_inputs)) {
				continue;
			}
			const auto output_bindings = CollectOutputBindings(join_step);
			for (auto side : {Side::LEFT, Side::RIGHT}) {
				if (!IsPushdownAllowed(join_step.join, side)) {
					continue;
				}
				auto alternative =
				    BuildPushdownAlternative(expression, match, condition_inputs, output_bindings, side, memo);
				if (alternative) {
					result.push_back(std::move(alternative));
				}
			}
		}
		return result;
	}

private:
	GroupExpressionPtr BuildPushdownAlternative(const GroupExpressionPtr &source_expression, const MatchedJoin &match,
	                                            const ConditionInputs &condition_inputs,
	                                            const JoinOutputBindings &output_bindings, Side side,
	                                            Memo &memo) const {
		auto &aggregation_step = *source_expression->GetStep();
		auto &aggregation = aggregation_step.aggregation;
		auto &join_step = *match.join_step;

		const size_t pushed_input_index = side == Side::LEFT ? 0 : 1;
		auto &pushed_header = join_step.input_headers[pushed_input_index];
		auto &other_header = join_step.input_headers[1 - pushed_input_index];
		auto &pushed_condition_inputs = side == Side::LEFT ? condition_inputs.left : condition_inputs.right;
		auto &pushed_bindings = side == Side::LEFT ? output_bindings.left : output_bindings.right;
		auto &other_bindings = side == Side::LEFT ? output_bindings.right : output_bindings.left;

		// Every argument of an aggregate is a column of the pushed side that the join returns as it is
		for (auto &aggregate : aggregation.aggregates) {
			for (auto &argument : aggregate.arguments) {
				if (!HeaderHas(pushed_header, argument) || HeaderHas(other_header, argument) ||
				    !pushed_bindings.count(argument)) {
					return nullptr;
				}
			}
		}

		PushdownKeys keys;
		if (!ClassifyPushdownKeys(aggregation, pushed_header, other_header, pushed_bindings, other_bindings,
		                          pushed_condition_inputs, keys)) {
			return nullptr;
		}

		// (the statistics of the inputs are derived before a rule is applied)
		auto pushed_input_group = memo.GetGroup(match.join_expression->inputs[pushed_input_index].group_id);
		if (!pushed_input_group->statistics.HasValue() ||
		    !PushedKeysHaveReliableCardinality(*pushed_input_group->statistics, keys.pushed_keys) ||
		    !PushedKeysGuaranteeReduction(*pushed_input_group->statistics, keys.pushed_keys)) {
			return nullptr;
		}

		const bool full_pushdown =
		    !keys.has_other_side_keys && !keys.condition_extends_keys && IsFullPushdownAllowed(join_step.join, side);
		// `distributed_plan_force_shuffle_aggregation` forbids a partial and a merge
		if (!full_pushdown && memo.GetContext().distributed_plan_force_shuffle_aggregation) {
			return nullptr;
		}
		// (an aggregate function of skein may have no state to merge)
		if (!full_pushdown && aggregation.unsplittable) {
			return nullptr;
		}

		// What the pushed aggregation returns has no column twice and none of the other side
		NameSet new_pushed_names = keys.pushed_key_set;
		for (auto &aggregate : aggregation.aggregates) {
			if (!new_pushed_names.insert(aggregate.column).second) {
				return nullptr;
			}
		}
		for (auto &name : new_pushed_names) {
			if (HeaderHas(other_header, name)) {
				return nullptr;
			}
		}

		// The pushed aggregation: the original over the pushed input, by the pushed keys. One that is whole keeps
		// its results; a partial one returns states.
		auto partial_step = CloneStepForRule(aggregation_step);
		if (!full_pushdown) {
			partial_step->aggregation.final = false;
		}
		partial_step->aggregation.keys = keys.pushed_keys;
		partial_step->aggregation.below_join = true;
		partial_step->input_headers = {pushed_header};
		Header partial_header;
		for (auto &key : keys.pushed_keys) {
			partial_header.push_back(*FindColumn(pushed_header, key));
		}
		for (auto &aggregate : aggregation.aggregates) {
			HeaderColumn column;
			auto result_column = FindColumn(aggregation_step.output_header, aggregate.column);
			if (full_pushdown) {
				if (!result_column) {
					return nullptr;
				}
				column = *result_column;
			} else {
				column.name = aggregate.column;
				column.type = StateTypeOfHeader(aggregate.state_type);
				column.default_width = aggregate.size_of_data;
				column.width_known = true;
			}
			partial_header.push_back(std::move(column));
		}
		partial_step->has_output_header = true;
		partial_step->output_header = partial_header;
		SetStepDescription(*partial_step,
		                   string(full_pushdown ? "Pushed" : "Partial") + ": " + aggregation_step.description);

		// The join returns what the merge reads by position: the keys, then the aggregates
		Names output_names = aggregation.keys;
		for (auto &aggregate : aggregation.aggregates) {
			output_names.push_back(aggregate.column);
		}
		auto new_join_step = RebuildJoinWithNewInput(join_step, pushed_input_index, partial_header, output_names);
		if (!new_join_step) {
			return nullptr;
		}

		if (full_pushdown) {
			if (!HasColumnsOf(new_join_step->output_header, aggregation_step.output_header)) {
				return nullptr;
			}
			return RegisterPushdownAlternative(memo, source_expression, match.join_expression, pushed_input_index,
			                                   std::make_shared<GroupExpression>(StepPtr(partial_step)),
			                                   std::make_shared<GroupExpression>(StepPtr(new_join_step)), nullptr);
		}

		// The merge above the join: an aggregation that only merges (it reads keys and states by position, with nothing
		// said about the chunks, which a MergingAggregated would need)
		auto merge_step = aggregation_step.Clone();
		merge_step->aggregation.only_merge = true;
		merge_step->aggregation.final = true;
		merge_step->aggregation.in_order = false;
		merge_step->aggregation.explicit_sorting_required = false;
		merge_step->input_headers = {new_join_step->output_header};
		SetStepDescription(*merge_step, "Merge: " + aggregation_step.description);
		if (!HasColumnsOf(merge_step->output_header, aggregation_step.output_header)) {
			return nullptr;
		}
		return RegisterPushdownAlternative(memo, source_expression, match.join_expression, pushed_input_index,
		                                   std::make_shared<GroupExpression>(StepPtr(partial_step)),
		                                   std::make_shared<GroupExpression>(StepPtr(new_join_step)),
		                                   StepPtr(merge_step));
	}

	//! The pushed aggregation becomes a group over the pushed input of the join, the new join a group over that
	//! and the other input. With `merge_step` the merge is the alternative in the group of the source; without,
	//! the new join is. Null when the group has the same alternative already.
	GroupExpressionPtr RegisterPushdownAlternative(Memo &memo, const GroupExpressionPtr &source_expression,
	                                               const GroupExpressionPtr &join_expression, size_t pushed_input_index,
	                                               GroupExpressionPtr pushed_aggregation_expression,
	                                               GroupExpressionPtr join_alternative_expression,
	                                               StepPtr merge_step) const {
		pushed_aggregation_expression->inputs = {join_expression->inputs[pushed_input_index]};
		const GroupId aggregation_group_id = memo.AddGroup(pushed_aggregation_expression);

		join_alternative_expression->inputs = join_expression->inputs;
		join_alternative_expression->inputs[pushed_input_index] =
		    GroupExpression::Input(aggregation_group_id, ExpressionProperties());

		GroupExpressionPtr top_expression;
		if (merge_step) {
			const GroupId join_group_id = memo.AddGroup(join_alternative_expression);
			top_expression = std::make_shared<GroupExpression>(std::move(merge_step));
			top_expression->inputs.emplace_back(join_group_id, ExpressionProperties());
		} else {
			top_expression = std::move(join_alternative_expression);
		}
		top_expression->SetApplied(*this, ExpressionProperties());
		if (!memo.GetGroup(source_expression->group_id)->AddLogicalExpression(top_expression)) {
			return nullptr;
		}
		return top_expression;
	}
};

} // namespace

RulePtr CreateAggregationPushdown() {
	return std::make_shared<AggregationPushdown>();
}

} // namespace cascades
} // namespace skein
