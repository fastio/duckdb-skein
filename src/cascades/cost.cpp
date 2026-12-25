// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/cascades/cost.hpp"

#include "skein/cascades/json.hpp"
#include "skein/cascades/memo.hpp"

#include <algorithm>
#include <cmath>

namespace skein {
namespace cascades {

// A formula that is rearranged rounds differently, and a tie between two plans can then go the other way: keep the
// order of the operations.

namespace {

struct CostConfigField {
	const char *name;
	double CostConfig::*member;
};

//! In the order they are read and checked
const CostConfigField COST_CONFIG_FIELDS[] = {
    {"work_weight", &CostConfig::work_weight},
    {"network_weight", &CostConfig::network_weight},
    {"sequential_weight", &CostConfig::sequential_weight},
    {"exchange_fixed_overhead", &CostConfig::exchange_fixed_overhead},
    {"expression_cost_per_row", &CostConfig::expression_cost_per_row},
    {"hash_table_build_factor", &CostConfig::hash_table_build_factor},
    {"hash_table_build_cost_per_byte", &CostConfig::hash_table_build_cost_per_byte},
    {"unknown_leaf_cost", &CostConfig::unknown_leaf_cost},
    {"funnel_sequential_cost_per_row", &CostConfig::funnel_sequential_cost_per_row},
    {"merge_sequential_cost_per_row", &CostConfig::merge_sequential_cost_per_row},
};

} // namespace

CostConfig ParseCostConfig(const string &json_text, const CostConfig &defaults) {
	CostConfig config = defaults;
	try {
		auto object = JsonValue::Parse(json_text);
		if (!object.IsObject()) {
			throw Error(ErrorKind::BAD_ARGUMENTS, "value is not a JSON object");
		}
		for (auto &field : COST_CONFIG_FIELDS) {
			if (auto value = object.Find(field.name)) {
				config.*field.member = value->AsDouble();
			}
		}
		// `cpu_weight` is an old name of `work_weight`
		if (!object.Has("work_weight")) {
			if (auto value = object.Find("cpu_weight")) {
				config.work_weight = value->AsDouble();
			}
		}
	} catch (const Error &error) {
		throw Error(ErrorKind::BAD_ARGUMENTS,
		            "Invalid Cascades cost config '" + json_text + "': " + string(error.what()));
	}
	// Zero is allowed: it lets a test ignore a dimension. A negative value would make more work look cheaper, and
	// then a plan could cost less than a part of it.
	for (auto &field : COST_CONFIG_FIELDS) {
		double value = config.*field.member;
		if (!std::isfinite(value) || value < 0) {
			throw Error(ErrorKind::BAD_ARGUMENTS, string("Cascades cost config: '") + field.name +
			                                          "' must be a finite non-negative number, got " +
			                                          FormatFloatFmt(value));
		}
	}
	return config;
}

string CostConfig::Dump() const {
	// (the object is printed with its keys sorted)
	vector<std::pair<string, double>> fields;
	for (auto &field : COST_CONFIG_FIELDS) {
		fields.emplace_back(field.name, this->*field.member);
	}
	std::sort(fields.begin(), fields.end());
	string out = "{";
	for (size_t i = 0; i < fields.size(); i++) {
		if (i > 0) {
			out += ",";
		}
		out += JsonQuote(fields[i].first) + ":" + FormatFloat(fields[i].second);
	}
	return out + "}";
}

string Cost::Dump(const CostConfig &config) const {
	return "work=" + FormatFloatFmt(work) + " network=" + FormatFloatFmt(network) +
	       " sequential=" + FormatFloatFmt(sequential) + " total=" + FormatFloatFmt(Total(config));
}

namespace {

const ImplementationStrategy STRATEGIES[] = {
    {StrategyId::LOCAL_JOIN, "Local HashJoin"},
    {StrategyId::BROADCAST_JOIN, "Broadcast HashJoin"},
    {StrategyId::SHUFFLE_JOIN, "Shuffle HashJoin"},
    {StrategyId::LOCAL_AGGREGATION, "LocalAggregation"},
    {StrategyId::SHUFFLE_AGGREGATION, "ShuffleAggregation"},
    {StrategyId::PARTIAL_AGGREGATION, "PartialAggregation"},
    {StrategyId::WINDOW, "Window"},
    {StrategyId::LOCAL_DISTINCT, "LocalDistinct"},
    {StrategyId::SHUFFLE_DISTINCT, "ShuffleDistinct"},
    {StrategyId::LOCAL_MERGE, "LocalMerge"},
    {StrategyId::SHUFFLE_MERGE, "ShuffleMerge"},
    {StrategyId::REPLICATED_SUBPLAN, "Replicated"},
    {StrategyId::PARALLEL_READ, "ParallelRead"},
    {StrategyId::REPLICATED_READ, "ReplicatedRead"},
};

} // namespace

const ImplementationStrategy *GetStrategy(StrategyId id) {
	for (auto &strategy : STRATEGIES) {
		if (strategy.id == id) {
			return &strategy;
		}
	}
	throw Error(ErrorKind::LOGICAL, "unknown implementation strategy");
}

const ImplementationStrategy *FindStrategy(const string &name) {
	for (auto &strategy : STRATEGIES) {
		if (name == strategy.name) {
			return &strategy;
		}
	}
	return nullptr;
}

namespace {

//! The statistics of an input; throws when its group has none
const ExpressionStatistics &InputStats(const CostInputs &inputs, size_t input_index) {
	if (input_index >= inputs.input_stats.size() || !inputs.input_stats[input_index]) {
		throw Error(ErrorKind::LOGICAL, "CostEstimator: statistics not derived for input #" +
		                                    std::to_string(input_index) + " of step '" +
		                                    (inputs.step ? inputs.step->name : string("<none>")) + "'");
	}
	return *inputs.input_stats[input_index];
}

//! Probe of the left side, build of the right one, output. A broadcast join builds the whole table on every node,
//! the others a share of it. The network is the business of the exchanges.
Cost HashJoinCost(const CostInputs &inputs, bool is_broadcast) {
	auto &left_stats = InputStats(inputs, 0);
	auto &right_stats = InputStats(inputs, 1);

	Cost cost;
	cost.work = (left_stats.estimated_row_count + inputs.output_stats->estimated_row_count) / inputs.parallelism;
	const double build_rows_per_node =
	    is_broadcast ? right_stats.estimated_row_count : right_stats.estimated_row_count / inputs.parallelism;
	cost.work +=
	    build_rows_per_node * (inputs.config->hash_table_build_factor +
	                           inputs.config->hash_table_build_cost_per_byte * right_stats.estimated_bytes_per_row);
	return cost;
}

//! One node reads the whole table: what it scans, not what it outputs
Cost FullReadCost(const CostInputs &inputs) {
	if (inputs.output_stats->physical_read_bytes > 0) {
		return Cost(inputs.output_stats->physical_read_bytes, 0, 0);
	}
	return Cost(inputs.output_stats->estimated_row_count * inputs.output_stats->estimated_bytes_per_row, 0, 0);
}

//! Build of the hash table, probes, output; divided when each node has a share
Cost AggregationCost(const CostInputs &inputs, double divide_by) {
	Cost cost;
	cost.work = (inputs.output_stats->estimated_row_count +
	             inputs.output_stats->estimated_row_count * inputs.output_stats->estimated_bytes_per_row +
	             InputStats(inputs, 0).estimated_row_count) /
	            divide_by;
	return cost;
}

//! A distinct inserts every input row into a hash set and stores every distinct row. The final one deduplicates
//! one stream on each node, so its inserts are sequential there too.
Cost DistinctCost(const CostInputs &inputs, bool is_final) {
	const double input_rows =
	    inputs.input_physical_rows.HasValue() ? *inputs.input_physical_rows : InputStats(inputs, 0).estimated_row_count;
	Cost cost;
	cost.work = (input_rows + inputs.output_stats->estimated_row_count * inputs.output_stats->estimated_bytes_per_row) /
	            inputs.parallelism;
	if (is_final) {
		cost.sequential = inputs.config->merge_sequential_cost_per_row * input_rows / inputs.parallelism;
	}
	return cost;
}

//! One output row per input row, written with the columns that the window appends
Cost WindowCost(const CostInputs &inputs) {
	Cost cost;
	cost.work = inputs.output_stats->estimated_row_count * (1.0 + inputs.output_stats->estimated_bytes_per_row) /
	            inputs.parallelism;
	return cost;
}

Cost MergingAggregatedCost(const CostInputs &inputs) {
	Cost cost;
	cost.work = (inputs.output_stats->estimated_row_count +
	             inputs.output_stats->estimated_row_count * inputs.output_stats->estimated_bytes_per_row +
	             InputStats(inputs, 0).estimated_row_count) /
	            inputs.parallelism;
	// About the size of the hash table: makes a merge of a large output on one node costly
	cost.sequential = inputs.output_stats->estimated_row_count / inputs.parallelism;
	return cost;
}

//! Every receiving node takes the whole payload, all of them at once: one payload is what a node waits for
Cost BroadcastExchangeCost(const CostInputs &inputs) {
	Cost cost;
	cost.network += inputs.output_stats->estimated_row_count * inputs.output_stats->estimated_bytes_per_row;
	cost.sequential += inputs.config->exchange_fixed_overhead;
	return cost;
}

Cost ExchangeCost(const CostInputs &inputs, const ExchangeInfo &exchange) {
	// A sorted gather over a partial top-N moves the rows that the partial emits, not the limit that the
	// statistics of the group are trimmed to
	const double rows =
	    inputs.input_physical_rows.HasValue() ? *inputs.input_physical_rows : inputs.output_stats->estimated_row_count;
	Cost cost;
	// A shuffle moves a share of the data per node, all nodes at once
	double network_bytes = rows * inputs.output_stats->estimated_bytes_per_row;
	if (exchange.kind == ExchangeKind::SHUFFLE) {
		network_bytes /= std::max(1.0, inputs.node_count);
	}
	cost.network += network_bytes;
	cost.sequential += inputs.config->exchange_fixed_overhead;
	// A gather and a scatter push every row through one node. A sorted gather under a limit funnels only the
	// rows that are consumed: the receiver stops the senders when it has enough.
	const bool is_gather = exchange.kind == ExchangeKind::GATHER;
	if (is_gather || exchange.kind == ExchangeKind::SCATTER) {
		double funnel_rows = rows;
		if (is_gather && exchange.maintains_sort) {
			funnel_rows = std::min(funnel_rows, inputs.output_stats->estimated_row_count);
		}
		cost.sequential += inputs.config->funnel_sequential_cost_per_row * funnel_rows;
	}
	if (is_gather && exchange.maintains_sort) {
		// The receiver merges the sorted streams of the buckets into one, as far as the consumer pulls
		if (exchange.source_buckets > 1) {
			cost.sequential += inputs.config->merge_sequential_cost_per_row * inputs.output_stats->estimated_row_count;
		}
		// A sender whose node has several streams merges them first; the senders do so at the same time, each
		// with the share of its node
		if (inputs.first_input_properties && inputs.first_input_properties->stream_layout != StreamLayout::SINGLE) {
			cost.sequential +=
			    inputs.config->merge_sequential_cost_per_row * rows /
			    std::max(1.0, static_cast<double>(inputs.first_input_properties->distribution.node_count));
		}
	}
	return cost;
}

Cost SortCost(const CostInputs &inputs, const SortingInfo &sorting) {
	double rows = inputs.output_stats->estimated_row_count;
	// A top-N scans all of its input and keeps the best rows; the statistics of the group are trimmed to the
	// limit already
	if (sorting.limit > 0) {
		rows = InputStats(inputs, 0).estimated_row_count;
	}
	// A heap of at most `limit` rows for a top-N, n * log n for a full sort
	const double sorted_rows = sorting.limit > 0 ? std::min(rows, static_cast<double>(sorting.limit)) : rows;
	Cost cost;
	cost.work += rows * std::max(1.0, std::log2(sorted_rows)) / inputs.parallelism;
	// The merge is one thread and sees the rows that the sort emits. A partitioned sort keeps a stream per
	// partition and merges nothing.
	if (!sorting.HasPartitions()) {
		cost.sequential += inputs.config->merge_sequential_cost_per_row * inputs.output_stats->estimated_row_count /
		                   inputs.parallelism;
	}
	return cost;
}

bool IsJoinStrategy(const ImplementationStrategy *strategy) {
	return strategy && (strategy->id == StrategyId::LOCAL_JOIN || strategy->id == StrategyId::BROADCAST_JOIN ||
	                    strategy->id == StrategyId::SHUFFLE_JOIN);
}

bool IsAggregationStrategy(const ImplementationStrategy *strategy) {
	return strategy &&
	       (strategy->id == StrategyId::LOCAL_AGGREGATION || strategy->id == StrategyId::SHUFFLE_AGGREGATION ||
	        strategy->id == StrategyId::PARTIAL_AGGREGATION);
}

} // namespace

Cost EstimateOperatorCost(const CostInputs &inputs, const ImplementationStrategy *strategy) {
	const Step *step = inputs.step;
	const StepKind kind = step ? step->kind : StepKind::OTHER;

	switch (kind) {
	case StepKind::JOIN:
		// (a join without a join strategy, a logical one or a replicated subplan, is priced as not broadcast)
		return HashJoinCost(inputs, IsJoinStrategy(strategy) && strategy->id == StrategyId::BROADCAST_JOIN);
	case StepKind::READ:
		if (strategy && strategy->id == StrategyId::PARALLEL_READ) {
			// Each node reads a share
			Cost cost = FullReadCost(inputs);
			cost.work /= inputs.node_count;
			return cost;
		}
		// A read on one node, and a replicated read: every node reads the whole table from shared storage
		return FullReadCost(inputs);
	case StepKind::FILTER:
	case StepKind::EXPRESSION:
		return Cost(inputs.config->expression_cost_per_row * InputStats(inputs, 0).estimated_row_count /
		                inputs.parallelism,
		            0, 0);
	case StepKind::AGGREGATING:
		if (IsAggregationStrategy(strategy) && strategy->id != StrategyId::LOCAL_AGGREGATION) {
			return AggregationCost(inputs, inputs.parallelism);
		}
		// Local, and an aggregation without a strategy (from the default rule)
		return AggregationCost(inputs, 1.0);
	case StepKind::DISTINCT:
		if (strategy && (strategy->id == StrategyId::LOCAL_DISTINCT || strategy->id == StrategyId::SHUFFLE_DISTINCT)) {
			return DistinctCost(inputs, true);
		}
		return DistinctCost(inputs, !step->distinct.preliminary);
	case StepKind::MERGING_AGGREGATED:
		return MergingAggregatedCost(inputs);
	case StepKind::WINDOW:
		return WindowCost(inputs);
	case StepKind::EXCHANGE:
		if (step->exchange.kind == ExchangeKind::BROADCAST) {
			return BroadcastExchangeCost(inputs);
		}
		return ExchangeCost(inputs, step->exchange);
	case StepKind::SORTING:
		return SortCost(inputs, step->sorting);
	default:
		break;
	}

	if (inputs.input_stats.empty()) {
		return Cost(inputs.config->unknown_leaf_cost, 0, 0);
	}
	// Steps with inputs and without a model of their own (a limit, a runtime filter build) cost nothing: they are
	// cheap per row and the same in all the alternatives that are compared
	return Cost();
}

namespace {

//! Distinct values of a column by the statistics, or 0
double DistinctValues(const ExpressionStatistics &stats, const string &column) {
	auto found = stats.column_statistics.find(column);
	return found == stats.column_statistics.end() ? 0 : static_cast<double>(found->second.num_distinct_values);
}

//! What the best plan of `expression` spends on the rows of the read `target`, from the read up to `expression`:
//! the cost that a filter of that read saves when it drops all its rows. The read itself, the steps and exchanges
//! above it by their own costs, and of a join only its probes. False when the read is not below `expression`.
//! `factor`: the share of the rows that filters priced before leave (a join on the way that filters the same read
//! has taken its part). `crosses_exchange`: an exchange is on the way, so that the read is in another stage than
//! `expression`.
bool CostOfReadRows(const Memo &memo, const CostConfig &config, const GroupExpression &expression, uint64_t target,
                    double factor, Cost &result, bool &crosses_exchange) {
	const Step *step = expression.GetStep();
	if (!step || !expression.cost.HasValue()) {
		return false;
	}
	if (step->kind == StepKind::READ) {
		if (step->origin != target) {
			return false;
		}
		result.work += factor * expression.cost->cost.work;
		return true;
	}
	bool found = false;
	for (size_t i = 0; i < expression.inputs.size() && !found; i++) {
		auto &input = expression.inputs[i];
		auto input_group = memo.GetGroup(input.group_id);
		auto best = input_group->GetBestImplementation(input.required_properties, config);
		if (!best.expression) {
			continue;
		}
		double input_factor = factor;
		if (step->kind == StepKind::JOIN && i == 0) {
			for (auto &filtered : expression.filtered_reads) {
				if (filtered.first == target) {
					input_factor *= filtered.second;
				}
			}
		}
		if (!CostOfReadRows(memo, config, *best.expression, target, input_factor, result, crosses_exchange)) {
			continue;
		}
		found = true;
		crosses_exchange = crosses_exchange || step->kind == StepKind::EXCHANGE;
		if (step->kind == StepKind::JOIN) {
			if (input_group->statistics.HasValue()) {
				auto &distribution = expression.properties.distribution;
				const double parallelism = distribution.is_replicated
				                               ? 1.0
				                               : static_cast<double>(std::max<size_t>(distribution.node_count, 1));
				result.work += input_factor * input_group->statistics->estimated_row_count / parallelism;
			}
		} else {
			result.work += factor * expression.cost->cost.work;
			result.network += factor * expression.cost->cost.network;
			result.sequential += factor * expression.cost->cost.sequential;
		}
	}
	return found;
}

//! Whether the rows of `expression` come through an exchange, below steps that only pass rows on: the keys of
//! such a side are complete before the join that reads it starts
bool ComesThroughExchange(const Memo &memo, const CostConfig &config, const GroupExpression &expression) {
	const Step *step = expression.GetStep();
	if (!step) {
		return false;
	}
	if (step->kind == StepKind::EXCHANGE) {
		return true;
	}
	if ((step->kind != StepKind::EXPRESSION && step->kind != StepKind::DISTINCT) || expression.inputs.size() != 1) {
		return false;
	}
	auto &input = expression.inputs[0];
	auto best = memo.GetGroup(input.group_id)->GetBestImplementation(input.required_properties, config);
	return best.expression && ComesThroughExchange(memo, config, *best.expression);
}

} // namespace

//! A join has all the keys of its build side before its probe side is read, and DuckDB linked them
//! to a read below that side: the read drops the rows whose key the build side does not have. Estimated as the share of
//! the probe side's distinct keys that the build side has; what the dropped rows would have cost from the read to the
//! join, less collecting the keys, comes off the cost of the subtree.
void CostEstimator::CreditRuntimeFilters(const GroupExpressionPtr &expression,
                                         const vector<ExpressionWithCost> &selected_inputs, ExpressionCost &cost) {
	expression->filtered_reads.clear();
	auto &context = memo.GetContext();
	const Step *step = expression->GetStep();
	if (!context.runtime_filter_cost || !step || step->kind != StepKind::JOIN || step->join.filter_links.empty() ||
	    selected_inputs.size() != 2 || !expression->strategy) {
		return;
	}
	auto &distribution = expression->properties.distribution;
	if (distribution.is_replicated || !IsJoinStrategy(expression->strategy)) {
		return;
	}
	auto &config = context.cost_config;
	auto probe_group = memo.GetGroup(expression->inputs[0].group_id);
	auto build_group = memo.GetGroup(expression->inputs[1].group_id);
	if (!probe_group->statistics.HasValue() || !build_group->statistics.HasValue() || !selected_inputs[0].expression ||
	    !selected_inputs[1].expression) {
		return;
	}
	auto &probe_stats = *probe_group->statistics;
	auto &build_stats = *build_group->statistics;
	const double build_rows = build_stats.estimated_row_count;
	// A read in the stage of the join is in one plan with it, where DuckDB hands the keys from the join to the
	// scan. To a read of another stage the keys go only when an exchange brings the build side: the tasks that
	// send it collect them, up to a size.
	const bool collected =
	    ComesThroughExchange(memo, config, *selected_inputs[1].expression) &&
	    (context.runtime_filter_max_build_rows <= 0 || build_rows <= context.runtime_filter_max_build_rows);
	const double node_count = static_cast<double>(distribution.node_count);
	Cost saved;
	for (auto &link : step->join.filter_links) {
		const double probe_keys = DistinctValues(probe_stats, link.probe_key);
		double build_keys = DistinctValues(build_stats, link.build_key);
		if (build_keys <= 0 || build_keys > build_rows) {
			build_keys = build_rows;
		}
		// (without distinct keys of the probe side: the share of its rows that the join was planned to return)
		const double keeps = probe_keys > 0 ? std::min(1.0, build_keys / probe_keys) : link.planned_keeps;
		bool priced = false;
		for (auto &filtered : expression->filtered_reads) {
			priced = priced || filtered.first == link.read_origin;
		}
		if (keeps >= 1 || priced) {
			continue;
		}
		Cost of_rows;
		bool crosses_exchange = false;
		if (!CostOfReadRows(memo, config, *selected_inputs[0].expression, link.read_origin, 1.0, of_rows,
		                    crosses_exchange) ||
		    (crosses_exchange && !collected)) {
			continue;
		}
		of_rows.work += probe_stats.estimated_row_count / node_count;
		saved.work += (1 - keeps) * of_rows.work;
		saved.network += (1 - keeps) * of_rows.network;
		saved.sequential += (1 - keeps) * of_rows.sequential;
		expression->filtered_reads.emplace_back(link.read_origin, keeps);
	}
	if (expression->filtered_reads.empty()) {
		return;
	}
	// Every key of the build side is put into the filter by the task that sends it
	saved.work -= config.hash_table_build_factor * build_rows / node_count;
	if (saved.Total(config) <= 0) {
		expression->filtered_reads.clear();
		return;
	}
	cost.subtree_cost.work = std::max(0.0, cost.subtree_cost.work - saved.work);
	cost.subtree_cost.network = std::max(0.0, cost.subtree_cost.network - saved.network);
	cost.subtree_cost.sequential = std::max(0.0, cost.subtree_cost.sequential - saved.sequential);
}

ExpressionCost CostEstimator::EstimateCost(const GroupExpressionPtr &expression) {
	auto group = memo.GetGroup(expression->group_id);
	const CostConfig &config = memo.GetContext().cost_config;

	if (!group->statistics.HasValue()) {
		throw Error(ErrorKind::LOGICAL, "CostEstimator: statistics not derived for group #" +
		                                    std::to_string(expression->group_id) + " (expression '" +
		                                    expression->GetDescription() + "') before estimateCost.\nGroup state:\n" +
		                                    group->Dump(config));
	}

	const double distribution_node_count =
	    static_cast<double>(std::max<size_t>(expression->properties.distribution.node_count, 1));
	// Split among the nodes: a share per node. Replicated: every node does all the work.
	const double parallelism = expression->properties.distribution.is_replicated ? 1.0 : distribution_node_count;

	// The best implementation of each input first: the subtree cost adds them up, and an exchange prices what it
	// moves by the rows that the selected input emits
	vector<ExpressionWithCost> selected_inputs;
	selected_inputs.reserve(expression->inputs.size());
	bool has_unsatisfiable_input = false;
	for (auto &input : expression->inputs) {
		auto best = memo.GetGroup(input.group_id)->GetBestImplementation(input.required_properties, config);
		if (!best.expression) {
			has_unsatisfiable_input = true;
		}
		selected_inputs.push_back(std::move(best));
	}

	const Step *step = expression->GetStep();
	const bool is_exchange = step && step->kind == StepKind::EXCHANGE;
	const bool is_final_distinct = step && step->kind == StepKind::DISTINCT && !step->distinct.preliminary;
	Optional<double> input_physical_rows;
	if ((is_exchange || is_final_distinct) && !selected_inputs.empty() && selected_inputs[0].expression) {
		input_physical_rows = selected_inputs[0].expression->physical_output_rows;
	}
	// An exchange emits the rows that it moves
	if (is_exchange) {
		expression->physical_output_rows = input_physical_rows;
	}

	CostInputs inputs;
	inputs.step = step;
	inputs.output_stats = &*group->statistics;
	inputs.parallelism = parallelism;
	inputs.node_count = distribution_node_count;
	inputs.input_physical_rows = input_physical_rows;
	inputs.first_input_properties = selected_inputs.empty() || !selected_inputs[0].expression
	                                    ? nullptr
	                                    : &selected_inputs[0].expression->properties;
	inputs.config = &config;
	inputs.input_stats.reserve(expression->inputs.size());
	// (the groups are kept here: the statistics are read through pointers into them)
	vector<GroupPtr> input_groups;
	for (auto &input : expression->inputs) {
		auto input_group = memo.GetGroup(input.group_id);
		inputs.input_stats.push_back(input_group->statistics.HasValue() ? &*input_group->statistics : nullptr);
		input_groups.push_back(std::move(input_group));
	}

	// A partial top-N emits up to its limit on each of its nodes, while the statistics of the group are trimmed
	// to the limit
	if (step && step->kind == StepKind::SORTING && step->sorting.partial_top_n && !inputs.input_stats.empty() &&
	    inputs.input_stats[0]) {
		expression->physical_output_rows = std::min(inputs.input_stats[0]->estimated_row_count,
		                                            static_cast<double>(step->sorting.limit) * distribution_node_count);
	}

	// A preliminary distinct on several nodes emits a value once on every node that has it, unless its input is
	// split by some of the distinct columns, which brings equal rows to one node
	if (step && step->kind == StepKind::DISTINCT && step->distinct.preliminary && !inputs.input_stats.empty() &&
	    inputs.input_stats[0]) {
		auto &distribution = expression->properties.distribution;
		const NameSet distinct_columns(step->distinct.columns.begin(), step->distinct.columns.end());
		bool split_by_distinct_columns = !distribution.columns.empty();
		for (auto &equivalent_columns : distribution.columns) {
			bool any = false;
			for (auto &name : equivalent_columns) {
				if (distinct_columns.count(name)) {
					any = true;
					break;
				}
			}
			if (!any) {
				split_by_distinct_columns = false;
				break;
			}
		}
		const double copies_per_value =
		    distribution.is_replicated || split_by_distinct_columns ? 1.0 : distribution_node_count;
		expression->physical_output_rows = std::min(inputs.input_stats[0]->estimated_row_count,
		                                            inputs.output_stats->estimated_row_count * copies_per_value);
	}

	// A partial aggregation on several nodes emits a group once on every node that has rows of it, unless its
	// input is split by some of the keys. With the rows of a group anywhere, a node that reads `rows / nodes` of
	// them has `groups * (1 - exp(-rows / (nodes * groups)))` of the groups.
	if (step && step->kind == StepKind::AGGREGATING && expression->strategy &&
	    expression->strategy->id == StrategyId::PARTIAL_AGGREGATION && distribution_node_count > 1 &&
	    !step->aggregation.keys.empty() && !inputs.input_stats.empty() && inputs.input_stats[0]) {
		auto &distribution = expression->properties.distribution;
		const NameSet keys(step->aggregation.keys.begin(), step->aggregation.keys.end());
		bool split_by_keys = !distribution.columns.empty();
		for (auto &equivalent_columns : distribution.columns) {
			bool any = false;
			for (auto &name : equivalent_columns) {
				if (keys.count(name)) {
					any = true;
					break;
				}
			}
			if (!any) {
				split_by_keys = false;
				break;
			}
		}
		const double input_rows = inputs.input_stats[0]->estimated_row_count;
		const double groups = inputs.output_stats->estimated_row_count;
		if (!distribution.is_replicated && !split_by_keys && groups > 0 && input_rows > groups) {
			const double per_node = groups * (1.0 - std::exp(-input_rows / (distribution_node_count * groups)));
			expression->physical_output_rows = std::min(input_rows, per_node * distribution_node_count);
		}
	}

	ExpressionCost total_cost;
	total_cost.cost = EstimateOperatorCost(inputs, expression->strategy);
	total_cost.subtree_cost = total_cost.cost;

	// An input without an implementation for what is required of it: no plan can be built from this expression
	if (has_unsatisfiable_input) {
		total_cost.subtree_cost = Cost::Infinity();
		total_cost.buildable = false;
		return total_cost;
	}
	for (auto &selected : selected_inputs) {
		total_cost.subtree_cost += selected.cost.subtree_cost;
	}
	CreditRuntimeFilters(expression, selected_inputs, total_cost);
	return total_cost;
}

} // namespace cascades
} // namespace skein
