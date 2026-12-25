// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#pragma once

#include "skein/cascades/statistics.hpp"

#include <cmath>

namespace skein {
namespace cascades {

//! total = work * work_weight + network * network_weight + sequential * sequential_weight.
//! A cost approximates the wall-clock time on the busiest node: `work` is rows or bytes processed, divided by the
//! parallelism; `network` is bytes moved between nodes; `sequential` is what one thread of a node does alone.
struct CostConfig {
	double work_weight = 1.0;
	double network_weight = 1.0;
	//! About the threads of a node: one serial row costs as much as that many rows of work
	double sequential_weight = 32.0;
	//! What an exchange costs whatever it moves, in sequential rows
	double exchange_fixed_overhead = 3000.0;
	double expression_cost_per_row = 0.1;
	//! A hash table insert costs about two probes
	double hash_table_build_factor = 2.0;
	//! and a byte of the row it stores a hundredth and a half of that: 20 million rows of 8 to 200 bytes take
	//! 7 ns each and 0.1 ns for every byte (test/bench/hash_build_width.py)
	double hash_table_build_cost_per_byte = 0.03;
	//! A source the model knows nothing about: large, so that it is avoided, and finite, so that a plan with it
	//! can be built
	double unknown_leaf_cost = 100500;
	double funnel_sequential_cost_per_row = 1.0;
	double merge_sequential_cost_per_row = 1.0;

	//! The ten fields as JSON, in the order above
	string Dump() const;
};

//! A cost configuration from JSON: an object with any of the ten fields (`cpu_weight` is an old name of
//! `work_weight`). Throws Error (BAD_ARGUMENTS) for what is not such an object and for a value that is negative
//! or not finite.
//! A field the object does not have keeps its value of `defaults`.
CostConfig ParseCostConfig(const string &json_text, const CostConfig &defaults = CostConfig());

struct Cost {
	double work = 0;
	double network = 0;
	double sequential = 0;

	Cost() {
	}
	Cost(double work_p, double network_p, double sequential_p)
	    : work(work_p), network(network_p), sequential(sequential_p) {
	}

	double Total(const CostConfig &config) const {
		// A component that is not finite makes the plan impossible. Multiplying first would let a zero weight
		// turn it into NaN, which compares as neither better nor worse.
		if (!std::isfinite(work) || !std::isfinite(network) || !std::isfinite(sequential)) {
			return std::numeric_limits<double>::infinity();
		}
		return work * config.work_weight + network * config.network_weight + sequential * config.sequential_weight;
	}

	static Cost Infinity() {
		double infinity = std::numeric_limits<double>::infinity();
		return Cost(infinity, infinity, infinity);
	}

	Cost &operator+=(const Cost &other) {
		work += other.work;
		network += other.network;
		sequential += other.sequential;
		return *this;
	}

	//! "work=1 network=2 sequential=3 total=6"
	string Dump(const CostConfig &config) const;
};

struct ExpressionCost {
	//! The expression alone
	Cost cost;
	//! With the best implementations of its inputs
	Cost subtree_cost;
	//! False when an input has no implementation for what is required of it: no plan can be built from the
	//! expression, and it must not become a best implementation
	bool buildable = true;
};

//! How an operator is executed. Rules give it to the physical expressions that they make; a logical expression and
//! one that the default rule makes have none. One instance of each, so that expressions compare them by address.
enum class StrategyId : uint8_t {
	LOCAL_JOIN,
	BROADCAST_JOIN,
	SHUFFLE_JOIN,
	LOCAL_AGGREGATION,
	SHUFFLE_AGGREGATION,
	PARTIAL_AGGREGATION,
	WINDOW,
	LOCAL_DISTINCT,
	SHUFFLE_DISTINCT,
	LOCAL_MERGE,
	SHUFFLE_MERGE,
	REPLICATED_SUBPLAN,
	PARALLEL_READ,
	REPLICATED_READ
};

struct ImplementationStrategy {
	StrategyId id;
	//! Part of the memo dump
	const char *name;
};

const ImplementationStrategy *GetStrategy(StrategyId id);
//! By its name, or nullptr
const ImplementationStrategy *FindStrategy(const string &name);

struct Step;
struct ExpressionProperties;

//! All that the cost of one operator may read: no memo, so that it is a function of statistics and configuration
struct CostInputs {
	//! May be null: an expression without a step is priced as a step that the model does not know
	const Step *step = nullptr;
	const ExpressionStatistics *output_stats = nullptr;
	//! By input; an entry is null when the input group has no statistics
	vector<const ExpressionStatistics *> input_stats;
	//! The node count when the data is split among the nodes, 1 when every node does all the work (replicated)
	double parallelism = 1.0;
	//! Node count of the distribution of the expression
	double node_count = 1.0;
	//! Rows the selected input emits when that differs from the statistics of its group: a partial top-N emits up
	//! to its limit on each node, a preliminary distinct a value once per node. For an exchange, which moves these
	//! rows, and a final distinct, which inserts them.
	Optional<double> input_physical_rows;
	//! Properties of the selected implementation of the first input, or null. A sorted gather reads the stream
	//! layout: a sender with several streams per node merges them first.
	const ExpressionProperties *first_input_properties = nullptr;
	const CostConfig *config = nullptr;
};

//! The cost of one operator alone: by its strategy when that has a formula, otherwise by the kind of the step
Cost EstimateOperatorCost(const CostInputs &inputs, const ImplementationStrategy *strategy);

class Memo;
class GroupExpression;

struct ExpressionWithCost;

class CostEstimator {
public:
	explicit CostEstimator(Memo &memo_p) : memo(memo_p) {
	}

	//! The cost of the operator, and with it the subtree cost over the best implementations of the inputs.
	//! Records `physical_output_rows` on the expression. The statistics of its group must be there.
	ExpressionCost EstimateCost(const std::shared_ptr<GroupExpression> &expression);

private:
	//! Takes what the runtime filters of a join save off the cost of its subtree, and records them on the
	//! expression (`filtered_reads`); nothing without OptimizerContext::runtime_filter_cost
	void CreditRuntimeFilters(const std::shared_ptr<GroupExpression> &expression,
	                          const vector<ExpressionWithCost> &selected_inputs, ExpressionCost &cost);

	Memo &memo;
};

} // namespace cascades
} // namespace skein
