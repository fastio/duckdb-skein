// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/cascades/rule.hpp"

namespace skein {
namespace cascades {

namespace {

const char *ExchangeName(ExchangeKind kind) {
	switch (kind) {
	case ExchangeKind::BROADCAST:
		return "BroadcastExchange";
	case ExchangeKind::SHUFFLE:
		return "ShuffleExchange";
	case ExchangeKind::GATHER:
		return "GatherExchange";
	case ExchangeKind::SCATTER:
		break;
	}
	return "ScatterExchange";
}

std::shared_ptr<Step> MakeExchange(ExchangeKind kind, const Header &header, uint64_t source_buckets,
                                   uint64_t result_buckets) {
	auto step = std::make_shared<Step>();
	step->kind = StepKind::EXCHANGE;
	step->name = ExchangeName(kind);
	step->serialization_name = step->name;
	step->input_headers.push_back(header);
	step->has_output_header = true;
	step->output_header = header;
	step->exchange.kind = kind;
	step->exchange.source_buckets = source_buckets;
	step->exchange.result_buckets = result_buckets;
	return step;
}

//! Makes the exchanges that bridge a gap between the distribution of an expression and a required one. Each is an
//! expression of the same group whose only input is that group again, with only the node count and the replication
//! (and the sorting where it is kept) required: the search picks the cheapest source of that shape, and the
//! enforcers compose through the group (a sort and a gather give gather-then-sort and sort-then-sorted-gather).
class DistributionEnforcer : public Rule {
public:
	string GetName() const override {
		return "DistributionEnforcer";
	}

	bool CheckPattern(const GroupExpressionPtr &expression, const ExpressionProperties &required_properties,
	                  const Memo &memo) const override {
		// (what only the planning node runs has no exchange on its way to the root)
		return !memo.IsPinned(*expression) && !required_properties.distribution.without_enforcer &&
		       !ExpressionProperties::IsDistributionSatisfiedBy(required_properties.distribution,
		                                                        expression->properties.distribution);
	}

	Promise GetPromise() const override {
		return 1000;
	}
	bool IsTransformation() const override {
		return false;
	}

protected:
	GroupExpressions ApplyImpl(const GroupExpressionPtr &expression, const ExpressionProperties &required_properties,
	                           Memo &memo) const override;
};

//! One method per kind of exchange
class EnforcerEnumerator {
public:
	EnforcerEnumerator(const DistributionEnforcer &rule_p, const GroupExpressionPtr &expression_p,
	                   const ExpressionProperties &required_properties_p, Memo &memo_p, GroupExpressions &result_p)
	    : rule(rule_p), expression(expression_p), input_header(expression_p->GetStep()->output_header),
	      required_properties(required_properties_p), memo(memo_p), result(result_p) {
	}

	//! A broadcast has one source: its input is required on one node, and a source on several nodes gets there
	//! through a gather
	void AddBroadcast() {
		ExpressionProperties input_required;
		input_required.distribution.node_count = 1;
		// Each receiving node gets one stream from the one source
		AddEnforcer(MakeExchange(ExchangeKind::BROADCAST, input_header, 1, required_properties.distribution.node_count),
		            std::move(input_required), SortDescription(), StreamLayout::SINGLE);
	}

	//! A scatter without columns: the rows go round, any node may get any row. One source, as the broadcast.
	void AddRoundRobinScatter() {
		ExpressionProperties input_required;
		input_required.distribution.node_count = 1;
		AddEnforcer(MakeExchange(ExchangeKind::SCATTER, input_header, 1, required_properties.distribution.node_count),
		            std::move(input_required), SortDescription(), StreamLayout::SINGLE);
	}

	//! N nodes to one; the sorting is lost
	void AddGather() {
		AddEnforcer(MakeExchange(ExchangeKind::GATHER, input_header, expression->properties.distribution.node_count, 1),
		            InputAtSourceDistribution(), SortDescription(), StreamLayout::UNKNOWN);
	}

	//! N nodes to one by a merge that keeps the sorting; only for a source that is sorted
	void AddSortedGather() {
		ExpressionProperties input_required = InputAtSourceDistribution();
		input_required.sorting = expression->properties.sorting;
		// The sort per node of a window stays a window sort; a plain sort by the same columns could be built
		// for it otherwise
		input_required.sorting_for_window = expression->properties.sorting_for_window;

		auto step = MakeExchange(ExchangeKind::GATHER, input_header, expression->properties.distribution.node_count, 1);
		step->exchange.maintains_sort = true;
		step->exchange.maintain_sort = expression->properties.sorting;
		// The merge makes one stream of the sources
		AddEnforcer(std::move(step), std::move(input_required), expression->properties.sorting, StreamLayout::SINGLE);
	}

	//! By the required columns: a scatter from a source on one node, a shuffle otherwise
	void AddKeyedShuffle() {
		if (required_properties.distribution.is_replicated) {
			throw Error(ErrorKind::LOGICAL, "Cannot enforce replicated distribution with specific columns");
		}
		// A shuffle of a replicated source hashes the whole copy of every node: the rows times the node count.
		// The requirement is served from an implementation of the group that is not replicated.
		if (expression->properties.distribution.is_replicated && expression->properties.distribution.node_count > 1) {
			return;
		}

		Names shuffle_columns;
		for (auto &distribution_column : required_properties.distribution.columns) {
			// The smallest equal name that the input has: the exchange finds its column by name
			string chosen_column;
			for (auto &equivalent_name : distribution_column) {
				if (FindColumn(input_header, equivalent_name)) {
					chosen_column = equivalent_name;
					break;
				}
			}
			// None of them is in the input: no such shuffle
			if (chosen_column.empty()) {
				return;
			}
			shuffle_columns.push_back(std::move(chosen_column));
		}

		const bool is_scatter = expression->properties.distribution.node_count == 1;
		auto step =
		    MakeExchange(is_scatter ? ExchangeKind::SCATTER : ExchangeKind::SHUFFLE, input_header,
		                 expression->properties.distribution.node_count, required_properties.distribution.node_count);
		step->exchange.keys = std::move(shuffle_columns);
		// The keys are cast before they are hashed when the requirement names hash types (join keys of two
		// types), so that both sides of the join hash into the same buckets
		step->exchange.hash_types = required_properties.distribution.hash_type_names;

		// The sorting is lost. A scatter gives each node one stream from its one source; a shuffle one stream
		// per sending node, with no relation.
		AddEnforcer(std::move(step), InputAtSourceDistribution(), SortDescription(),
		            is_scatter ? StreamLayout::SINGLE : StreamLayout::UNKNOWN);
	}

private:
	void AddEnforcer(StepPtr step, ExpressionProperties input_required, SortDescription output_sorting,
	                 StreamLayout output_layout) {
		ExpressionProperties output_properties;
		output_properties.distribution = required_properties.distribution;
		output_properties.sorting = std::move(output_sorting);
		output_properties.stream_layout = output_layout;
		auto enforcer_expression = MakeEnforcerExpression(expression, std::move(step), std::move(input_required),
		                                                  std::move(output_properties), required_properties);
		rule.AddPhysicalToMemo(enforcer_expression, required_properties, memo, result);
	}

	//! The distribution shape of the source: the exchange takes the stream where it is
	ExpressionProperties InputAtSourceDistribution() const {
		ExpressionProperties input_required;
		input_required.distribution.node_count = expression->properties.distribution.node_count;
		input_required.distribution.is_replicated = expression->properties.distribution.is_replicated;
		return input_required;
	}

	const DistributionEnforcer &rule;
	GroupExpressionPtr expression;
	const Header &input_header;
	const ExpressionProperties &required_properties;
	Memo &memo;
	GroupExpressions &result;
};

GroupExpressions DistributionEnforcer::ApplyImpl(const GroupExpressionPtr &expression,
                                                 const ExpressionProperties &required_properties, Memo &memo) const {
	GroupExpressions result;
	EnforcerEnumerator enforcers(*this, expression, required_properties, memo, result);

	if (!required_properties.distribution.columns.empty()) {
		enforcers.AddKeyedShuffle();
	} else if (required_properties.distribution.is_replicated) {
		enforcers.AddBroadcast();
	} else if (required_properties.distribution.node_count > 1) {
		enforcers.AddRoundRobinScatter();
	} else if (required_properties.distribution.node_count == 1 && expression->properties.distribution.node_count > 1 &&
	           !expression->properties.distribution.is_replicated) {
		enforcers.AddGather();
		if (!expression->properties.sorting.empty()) {
			enforcers.AddSortedGather();
		}
	}
	return result;
}

} // namespace

RulePtr CreateDistributionEnforcer() {
	return std::make_shared<DistributionEnforcer>();
}

} // namespace cascades
} // namespace skein
