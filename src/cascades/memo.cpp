// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include <map>
#include "skein/cascades/memo.hpp"

#include <algorithm>

namespace skein {
namespace cascades {

string GroupExpression::GetName() const {
	if (plan_step) {
		return plan_step->Name();
	}
	return string();
}

string GroupExpression::GetDescription() const {
	string description;
	if (plan_step) {
		description = plan_step->Description();
	}
	if (description.empty()) {
		return GetName();
	}
	return GetName() + " " + description;
}

bool GroupExpression::IsApplied(const Rule &rule, const ExpressionProperties &required_properties) const {
	RulePropertiesKey key;
	key.rule = &rule;
	key.properties = required_properties;
	return applied_rules.count(key) > 0;
}

void GroupExpression::SetApplied(const Rule &rule, const ExpressionProperties &required_properties) {
	RulePropertiesKey key;
	key.rule = &rule;
	key.properties = required_properties;
	applied_rules.insert(std::move(key));
}

string GroupExpression::Dump(const CostConfig &cost_config) const {
	string out = properties.Dump();
	out += " '" + GetDescription() + "'";
	if (strategy) {
		out += string(" [") + strategy->name + "]";
	}
	if (IsEnforcer()) {
		out += " [enforcer for";
		for (auto &enforced_properties : enforced_for) {
			out += " " + enforced_properties.Dump();
		}
		out += "]";
	}
	out += " inputs:";
	for (auto &input : inputs) {
		out += " #" + std::to_string(input.group_id);
	}
	if (cost.HasValue()) {
		out += " cost: " + FormatFloat(cost->subtree_cost.Total(cost_config));
	}
	return out;
}

bool GroupExpression::Answers(const ExpressionProperties &required_properties) const {
	if (!required_properties.IsSatisfiedBy(properties)) {
		return false;
	}
	return !IsEnforcer() || properties == required_properties ||
	       std::find(enforced_for.begin(), enforced_for.end(), required_properties) != enforced_for.end();
}

bool GroupExpression::StructurallyEqualTo(const GroupExpression &other) const {
	if (!(properties == other.properties)) {
		return false;
	}
	if (inputs.size() != other.inputs.size()) {
		return false;
	}
	for (size_t i = 0; i < inputs.size(); i++) {
		if (inputs[i].group_id != other.inputs[i].group_id) {
			return false;
		}
		if (!(inputs[i].required_properties == other.inputs[i].required_properties)) {
			return false;
		}
	}
	if (GetName() != other.GetName() || GetDescription() != other.GetDescription()) {
		return false;
	}
	// One instance per strategy, so equal addresses are the same strategy
	return strategy == other.strategy;
}

size_t GroupExpression::Fingerprint() const {
	std::hash<string> hash_string;
	size_t hash_value = ExpressionPropertiesHash()(properties);
	for (auto &input : inputs) {
		HashCombine(hash_value, std::hash<size_t>()(input.group_id));
		HashCombine(hash_value, ExpressionPropertiesHash()(input.required_properties));
	}
	HashCombine(hash_value, hash_string(GetName()));
	HashCombine(hash_value, hash_string(GetDescription()));
	if (strategy) {
		HashCombine(hash_value, hash_string(strategy->name));
	}
	return hash_value;
}

bool Group::AddLogicalExpression(GroupExpressionPtr expression) {
	auto &same_fingerprint = logical_expressions_by_fingerprint[expression->Fingerprint()];
	for (auto existing : same_fingerprint) {
		if (existing->StructurallyEqualTo(*expression)) {
			return false;
		}
	}
	expression->group_id = group_id;
	same_fingerprint.push_back(expression.get());
	logical_expressions.push_back(std::move(expression));
	return true;
}

GroupExpressionPtr Group::AddPhysicalExpression(GroupExpressionPtr expression) {
	auto &same_fingerprint = physical_expressions_by_fingerprint[expression->Fingerprint()];
	for (auto &existing : same_fingerprint) {
		if (existing->StructurallyEqualTo(*expression)) {
			return existing;
		}
	}
	expression->group_id = group_id;
	same_fingerprint.push_back(expression);
	physical_expressions.push_back(expression);
	return expression;
}

void Group::UpdateBestImplementation(GroupExpressionPtr expression, const CostConfig &cost_config) {
	auto &bucket = best_implementations[DistributionKey(expression->properties.distribution)];

	// An expression that is cheaper and has at least the same properties replaces another one. An enforcer does
	// not: it answers only some required properties (see `GroupExpression::Answers`), so an expression that it
	// would replace can still be the only answer to other ones. Only the bucket of the same distribution shape
	// needs a look: `IsSatisfiedBy` wants the node count and the replication equal.
	for (auto best_it = bucket.begin(); best_it != bucket.end();) {
		// The expression got its cost again.
		if (*best_it == expression) {
			return;
		}
		if (!(*best_it)->IsEnforcer() && expression->properties.IsSatisfiedBy((*best_it)->properties) &&
		    (*best_it)->cost->subtree_cost.Total(cost_config) <= expression->cost->subtree_cost.Total(cost_config)) {
			// There is a cheaper implementation that satisfies the same properties
			return;
		}
		if (!expression->IsEnforcer() && (*best_it)->properties.IsSatisfiedBy(expression->properties) &&
		    (*best_it)->cost->subtree_cost.Total(cost_config) > expression->cost->subtree_cost.Total(cost_config)) {
			// The order of the bucket is kept: of alternatives that cost the same, the first one wins. Removing
			// by a swap with the last one would reorder them and change plans.
			best_it = bucket.erase(best_it);
		} else {
			++best_it;
		}
	}
	bucket.push_back(std::move(expression));
}

ExpressionWithCost Group::GetBestImplementation(const ExpressionProperties &required_properties,
                                                const CostConfig &cost_config,
                                                const std::unordered_set<const GroupExpression *> &excluded) const {
	auto it = best_implementations.find(DistributionKey(required_properties.distribution));
	if (it == best_implementations.end()) {
		return ExpressionWithCost();
	}
	GroupExpressionPtr found_best;
	for (auto &expression : it->second) {
		if (excluded.count(expression.get()) || !expression->Answers(required_properties)) {
			continue;
		}
		if (!found_best ||
		    found_best->cost->subtree_cost.Total(cost_config) > expression->cost->subtree_cost.Total(cost_config)) {
			found_best = expression;
		}
	}
	if (!found_best) {
		return ExpressionWithCost();
	}
	ExpressionWithCost result;
	result.expression = found_best;
	result.cost = *found_best->cost;
	return result;
}

ExpressionWithCost Group::GetBestImplementation(const ExpressionProperties &required_properties,
                                                const CostConfig &cost_config) const {
	return GetBestImplementation(required_properties, cost_config, std::unordered_set<const GroupExpression *>());
}

string Group::Dump(const CostConfig &cost_config, const string &indent) const {
	string out;
	if (statistics.HasValue()) {
		out += indent + "Statistics: rows: " + FormatFloat(statistics->estimated_row_count);
		// Of a read: the distinct counts that the table gave, which everything above is derived from
		if (!logical_expressions.empty() && logical_expressions.front()->GetStep()->kind == StepKind::READ) {
			std::map<string, uint64_t> counts;
			for (auto &column : statistics->column_statistics) {
				if (column.second.num_distinct_values != 0) {
					counts[column.first] = column.second.num_distinct_values;
				}
			}
			string text;
			for (auto &count : counts) {
				text += (text.empty() ? "" : ", ") + count.first + ": " + std::to_string(count.second);
			}
			if (!text.empty()) {
				out += ", distinct values: " + text;
			}
		}
		out += "\n";
	}
	out += indent + "Logical:\n";
	for (auto &expression : logical_expressions) {
		out += indent + indent + expression->Dump(cost_config) + "\n";
	}
	out += indent + "Physical:\n";
	for (auto &expression : physical_expressions) {
		out += indent + indent + expression->Dump(cost_config) + "\n";
	}
	for (auto &entry : best_implementations) {
		for (auto &best : entry.second) {
			out += indent + "Best for " + best->properties.Dump() + ":\n";
			out += indent + indent + "Cost: local(" + best->cost->cost.Dump(cost_config) + ") subtree(" +
			       best->cost->subtree_cost.Dump(cost_config) + ") : " + best->GetDescription();
			// The inputs with their required properties: which bucket of each input group the plan is built from
			for (auto &input : best->inputs) {
				out += " <- #" + std::to_string(input.group_id) + " " + input.required_properties.Dump();
			}
			out += "\n";
		}
	}
	return out;
}

GroupId Memo::AddGroup(GroupExpressionPtr expression) {
	GroupId group_id = groups_by_id.size();
	auto new_group = std::make_shared<Group>(group_id);
	expression->group_id = group_id;
	new_group->AddLogicalExpression(std::move(expression));
	groups_by_id.push_back(std::move(new_group));
	return group_id;
}

GroupPtr Memo::GetGroup(GroupId group_id) const {
	if (group_id >= groups_by_id.size()) {
		throw Error(ErrorKind::LOGICAL, "No group #" + std::to_string(group_id) + " in the memo (" +
		                                    std::to_string(groups_by_id.size()) + " groups)");
	}
	return groups_by_id[group_id];
}

bool Memo::IsPinned(const GroupExpression &expression) const {
	if (context.pinned_origins.empty()) {
		return false;
	}
	if (context.pinned_origins.count(expression.GetStep()->origin)) {
		return true;
	}
	for (auto &input : expression.inputs) {
		if (IsPinned(input.group_id)) {
			return true;
		}
	}
	return false;
}

bool Memo::IsPinned(GroupId group_id) const {
	if (context.pinned_origins.empty()) {
		return false;
	}
	auto known = pinned_groups.find(group_id);
	if (known != pinned_groups.end()) {
		return known->second;
	}
	// (an enforcer reads its own group: while the group is asked, it is not pinned by that)
	pinned_groups[group_id] = false;
	auto group = GetGroup(group_id);
	const bool pinned = !group->logical_expressions.empty() && IsPinned(*group->logical_expressions.front());
	pinned_groups[group_id] = pinned;
	return pinned;
}

string Memo::Dump() const {
	string out;
	for (GroupId group_id = 0; group_id < groups_by_id.size(); group_id++) {
		out += "Group #" + std::to_string(group_id) + "\n";
		out += groups_by_id[group_id]->Dump(context.cost_config, "    ");
		out += "\n";
	}
	return out;
}

} // namespace cascades
} // namespace skein
