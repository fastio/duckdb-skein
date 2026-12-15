// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/cascades/statistics_derivation.hpp"

#include <algorithm>
#include <unordered_map>
#include <unordered_set>

namespace skein {
namespace cascades {

// The hints

const JsonValue *TableStatisticsHints::Find(const string &table_name, const char *field) const {
	if (!hints.IsObject()) {
		return nullptr;
	}
	auto table = hints.Find(table_name);
	if (!table || !table->IsObject()) {
		return nullptr;
	}
	return table->Find(field);
}

const JsonValue *TableStatisticsHints::Find(const string &table_name, const char *field,
                                            const string &column_name) const {
	auto columns = Find(table_name, field);
	if (!columns || !columns->IsObject()) {
		return nullptr;
	}
	return columns->Find(column_name);
}

namespace {

Optional<uint64_t> HintAsUInt64(const JsonValue *value) {
	if (!value || !value->IsNumber()) {
		return Optional<uint64_t>();
	}
	try {
		return Optional<uint64_t>(value->AsUInt64());
	} catch (const Error &) {
		return Optional<uint64_t>();
	}
}

Optional<double> HintAsDouble(const JsonValue *value) {
	if (!value || !value->IsNumber()) {
		return Optional<double>();
	}
	return Optional<double>(value->AsDouble());
}

} // namespace

Optional<uint64_t> TableStatisticsHints::GetCardinality(const string &table_name) const {
	return HintAsUInt64(Find(table_name, "cardinality"));
}

Optional<uint64_t> TableStatisticsHints::GetNumberOfDistinctValues(const string &table_name,
                                                                   const string &column_name) const {
	return HintAsUInt64(Find(table_name, "distinct_keys", column_name));
}

Optional<double> TableStatisticsHints::GetAvgRowBytes(const string &table_name) const {
	return HintAsDouble(Find(table_name, "avg_row_bytes"));
}

Optional<double> TableStatisticsHints::GetAvgColumnBytes(const string &table_name, const string &column_name) const {
	auto bytes = HintAsDouble(Find(table_name, "column_bytes", column_name));
	// (a width of 0 is no width)
	if (bytes.HasValue() && *bytes == 0) {
		return Optional<double>();
	}
	return bytes;
}

// The widths

double EstimateRowWidth(const Header &header, const std::map<string, ColumnStatistics> &column_statistics) {
	double total = 0;
	for (auto &column : header) {
		auto found = column_statistics.find(column.name);
		if (found != column_statistics.end() && found->second.avg_bytes > 0) {
			total += found->second.avg_bytes;
		} else {
			total += column.default_width;
		}
	}
	return std::max(total, MIN_ROW_WIDTH);
}

namespace {

//! Whether the width of each column of the header is known: one in the statistics, or a type that gives it.
//! `EstimateRowWidth` takes a default for each other column.
bool HasKnownRowWidth(const Header &header, const std::map<string, ColumnStatistics> &column_statistics) {
	for (auto &column : header) {
		auto found = column_statistics.find(column.name);
		bool has_size_in_statistics = found != column_statistics.end() && found->second.avg_bytes > 0;
		if (!has_size_in_statistics && !column.width_known) {
			return false;
		}
	}
	return true;
}

} // namespace

double EstimateOutputRowWidth(const Header &header, const std::map<string, ColumnStatistics> &column_statistics,
                              double input_row_width) {
	double width = EstimateRowWidth(header, column_statistics);
	return HasKnownRowWidth(header, column_statistics) ? width : std::max(width, input_row_width);
}

// What an output of the actions has of an input

namespace {

const char NULLABLE[] = "Nullable(";
const char LOW_CARDINALITY[] = "LowCardinality(";

bool StartsWith(const string &text, const char *prefix) {
	return text.compare(0, std::char_traits<char>::length(prefix), prefix) == 0;
}

//! The type inside `prefix...)`
string Unwrap(const string &type, const char *prefix) {
	auto length = std::char_traits<char>::length(prefix);
	return type.substr(length, type.size() - length - 1);
}

bool IsNullableOrLowCardinalityNullable(const string &type) {
	if (StartsWith(type, NULLABLE)) {
		return true;
	}
	return StartsWith(type, LOW_CARDINALITY) && StartsWith(Unwrap(type, LOW_CARDINALITY), NULLABLE);
}

string RemoveLowCardinalityAndNullable(const string &type) {
	string result = type;
	if (StartsWith(result, LOW_CARDINALITY)) {
		result = Unwrap(result, LOW_CARDINALITY);
	}
	if (StartsWith(result, NULLABLE)) {
		result = Unwrap(result, NULLABLE);
	}
	return result;
}

enum class LineageKind : uint8_t { IDENTITY, VALUE_PRESERVING, DISTINCT_VALUES_BOUND };

struct LineageHop {
	LineageKind kind;
	uint64_t ndv_delta;
	//! The average width of the values of the argument holds for the result too
	bool preserves_width;
};

struct InputLineage {
	size_t input_position;
	LineageKind kind;
	uint64_t ndv_delta;
	bool preserves_width;
};

//! What a node is of its first argument, or nothing when it is not one of the kinds that are followed. The
//! argument itself may still lead to no input.
Optional<LineageHop> DescribeLineageHop(const ActionsDag &actions, const DagNode &node) {
	if (node.type == DagNodeType::ALIAS && node.children.size() == 1) {
		return Optional<LineageHop>(LineageHop {LineageKind::IDENTITY, 0, true});
	}
	if (node.type != DagNodeType::FUNCTION || !node.has_function || node.children.empty()) {
		return Optional<LineageHop>();
	}
	LineageKind kind;
	if ((node.function == "materialize" || node.function == "toNullable") && node.children.size() == 1) {
		kind = LineageKind::VALUE_PRESERVING;
	} else if (node.function == "_CAST" || node.function == "CAST") {
		kind = LineageKind::DISTINCT_VALUES_BOUND;
	} else if (node.children.size() == 1 && node.deterministic_in_query) {
		// (deterministic within a query, which is the same as deterministic at all for the functions of one argument
		// but the few that read the state of the server)
		kind = LineageKind::DISTINCT_VALUES_BOUND;
	} else {
		return Optional<LineageHop>();
	}
	// A distinct count is of the values that are not NULL. A hop from a Nullable argument to a result that is not
	// can make NULL one more value.
	auto &argument_type = actions.nodes[node.children[0]].result_type;
	bool collapses_null =
	    IsNullableOrLowCardinalityNullable(argument_type) && !IsNullableOrLowCardinalityNullable(node.result_type);
	bool preserves_width =
	    RemoveLowCardinalityAndNullable(node.result_type) == RemoveLowCardinalityAndNullable(argument_type);
	return Optional<LineageHop>(LineageHop {kind, collapses_null ? 1u : 0u, preserves_width});
}

//! Per output of the actions, the input that it is of, if it is of one
vector<Optional<InputLineage>> TraceLineage(const ActionsDag &actions) {
	std::unordered_map<size_t, size_t> input_positions;
	for (size_t position = 0; position < actions.inputs.size(); position++) {
		input_positions[actions.inputs[position]] = position;
	}

	std::unordered_map<size_t, Optional<InputLineage>> traced;
	for (size_t output : actions.outputs) {
		// (the node, and whether its argument was pushed)
		vector<std::pair<size_t, bool>> nodes_to_process;
		nodes_to_process.emplace_back(output, false);
		while (!nodes_to_process.empty()) {
			size_t node_id = nodes_to_process.back().first;
			bool child_pushed = nodes_to_process.back().second;
			if (traced.count(node_id)) {
				nodes_to_process.pop_back();
				continue;
			}
			auto input = input_positions.find(node_id);
			if (input != input_positions.end()) {
				traced[node_id] = InputLineage {input->second, LineageKind::IDENTITY, 0, true};
				nodes_to_process.pop_back();
				continue;
			}
			auto &node = actions.nodes[node_id];
			auto hop = DescribeLineageHop(actions, node);
			if (hop.HasValue() && !child_pushed) {
				nodes_to_process.back().second = true;
				nodes_to_process.emplace_back(node.children[0], false);
				continue;
			}
			Optional<InputLineage> result;
			if (hop.HasValue()) {
				auto &child = traced.at(node.children[0]);
				if (child.HasValue()) {
					auto kind = LineageKind::IDENTITY;
					if (hop->kind == LineageKind::DISTINCT_VALUES_BOUND ||
					    child->kind == LineageKind::DISTINCT_VALUES_BOUND) {
						kind = LineageKind::DISTINCT_VALUES_BOUND;
					} else if (hop->kind == LineageKind::VALUE_PRESERVING ||
					           child->kind == LineageKind::VALUE_PRESERVING) {
						kind = LineageKind::VALUE_PRESERVING;
					}
					result = InputLineage {child->input_position, kind, child->ndv_delta + hop->ndv_delta,
					                       child->preserves_width && hop->preserves_width};
				}
			}
			traced[node_id] = result;
			nodes_to_process.pop_back();
		}
	}

	vector<Optional<InputLineage>> result;
	result.reserve(actions.outputs.size());
	for (size_t output : actions.outputs) {
		result.push_back(traced.at(output));
	}
	return result;
}

void RemapColumnStats(std::map<string, ColumnStatistics> &mapped, const ActionsDag &actions) {
	if (mapped.empty()) {
		return;
	}
	std::map<string, ColumnStatistics> original;
	original.swap(mapped);

	auto lineage = TraceLineage(actions);
	for (size_t output_position = 0; output_position < lineage.size(); output_position++) {
		auto &input = lineage[output_position];
		if (!input.HasValue()) {
			continue;
		}
		auto found = original.find(actions.nodes[actions.inputs[input->input_position]].name);
		if (found == original.end()) {
			continue;
		}
		ColumnStatistics stats = found->second;
		// (not past the largest count)
		if (stats.num_distinct_values <= std::numeric_limits<uint64_t>::max() - input->ndv_delta) {
			stats.num_distinct_values += input->ndv_delta;
		}
		if (input->kind == LineageKind::DISTINCT_VALUES_BOUND) {
			// The measured range does not describe the values of a function that may change them
			stats.AddTransformation(STATS_NDV_BOUND_EXPRESSION);
			stats.KeepOnlyEnclosingValueRange();
		}
		// A hop that changes the type changes the bytes of the values
		if (!input->preserves_width) {
			stats.avg_bytes = 0;
		}
		mapped[actions.nodes[actions.outputs[output_position]].name] = stats;
	}
}

bool HeaderHas(const Header &header, const string &name) {
	return FindColumn(header, name) != nullptr;
}

//! The statistics of the input columns that a step with the actions passes to its output without a name in the
//! actions: a column of the input that is no input of the actions goes to the output unchanged
std::map<string, ColumnStatistics> StatsOfColumnsPassedWithoutName(const std::map<string, ColumnStatistics> &input,
                                                                   const ActionsDag &actions,
                                                                   const Header &output_header) {
	std::unordered_set<string> names_in_actions;
	for (size_t node : actions.inputs) {
		names_in_actions.insert(actions.nodes[node].name);
	}
	for (size_t node : actions.outputs) {
		names_in_actions.insert(actions.nodes[node].name);
	}
	std::map<string, ColumnStatistics> passed;
	for (auto &column : input) {
		if (!names_in_actions.count(column.first) && HeaderHas(output_header, column.first)) {
			passed.insert(column);
		}
	}
	return passed;
}

} // namespace

void RemapColumnStatsOfStep(std::map<string, ColumnStatistics> &mapped, const ActionsDag &actions,
                            const Header &output_header) {
	auto passed = StatsOfColumnsPassedWithoutName(mapped, actions, output_header);
	RemapColumnStats(mapped, actions);
	mapped.insert(passed.begin(), passed.end());
}

namespace {

//! The equalities between the columns that `keeps` takes
template <class PREDICATE>
EquivalenceClasses KeepEquivalencesBetween(const EquivalenceClasses &equivalences, PREDICATE keeps) {
	EquivalenceClasses result;
	for (auto &members : equivalences.Classes()) {
		Names kept;
		for (auto &member : members) {
			if (keeps(member)) {
				kept.push_back(member);
			}
		}
		// (a class with less than two members that are kept says nothing)
		for (size_t i = 1; i < kept.size(); i++) {
			result.Add(kept[0], kept[i]);
		}
	}
	return result;
}

size_t SkipAliases(const ActionsDag &actions, size_t node) {
	while (actions.nodes[node].type == DagNodeType::ALIAS) {
		node = actions.nodes[node].children.front();
	}
	return node;
}

//! The equalities of the input between the outputs that are input columns under other names. A computed
//! expression changes the values, so it keeps no equality.
EquivalenceClasses RemapEquivalences(const EquivalenceClasses &equivalences, const ActionsDag &actions) {
	std::unordered_map<string, Names> input_to_outputs;
	for (size_t output : actions.outputs) {
		auto &node = actions.nodes[SkipAliases(actions, output)];
		if (node.type == DagNodeType::INPUT) {
			input_to_outputs[node.name].push_back(actions.nodes[output].name);
		}
	}
	EquivalenceClasses result;
	for (auto &members : equivalences.Classes()) {
		Names renamed;
		for (auto &member : members) {
			auto found = input_to_outputs.find(member);
			if (found != input_to_outputs.end()) {
				renamed.insert(renamed.end(), found->second.begin(), found->second.end());
			}
		}
		for (size_t i = 1; i < renamed.size(); i++) {
			result.Add(renamed[0], renamed[i]);
		}
	}
	return result;
}

//! A step that has no estimate of its own gets the rows of its first input, and the statistics of the columns
//! that it passes with the same name and type. A column that the step adds or changes has no statistics.
ExpressionStatistics DeriveStatisticsOfPassedColumns(const Step &step, const ExpressionStatistics &input) {
	ExpressionStatistics result = input;
	if (!step.has_output_header || step.input_headers.empty()) {
		return result;
	}
	auto &input_header = step.input_headers.front();
	auto &output_header = step.output_header;
	auto passes_unchanged = [&](const string &column_name) {
		auto input_column = FindColumn(input_header, column_name);
		auto output_column = FindColumn(output_header, column_name);
		return input_column && output_column && input_column->type == output_column->type;
	};
	for (auto column = result.column_statistics.begin(); column != result.column_statistics.end();) {
		if (passes_unchanged(column->first)) {
			++column;
		} else {
			column = result.column_statistics.erase(column);
		}
	}
	result.equivalences = KeepEquivalencesBetween(input.equivalences, passes_unchanged);
	result.estimated_bytes_per_row =
	    EstimateOutputRowWidth(output_header, result.column_statistics, input.estimated_bytes_per_row);
	return result;
}

//! No column has more distinct values than there are rows
void ClampDistinctValuesToRows(ExpressionStatistics &statistics) {
	for (auto &column : statistics.column_statistics) {
		if (static_cast<double>(column.second.num_distinct_values) > statistics.estimated_row_count) {
			column.second.num_distinct_values = ToUInt64Saturating(statistics.estimated_row_count);
		}
	}
}

} // namespace

void UpdateJoinKeyDistinctCounts(ColumnStatistics &left, ColumnStatistics &right, const string &kind,
                                 const string &strictness) {
	bool update_left = false;
	bool update_right = false;
	if (strictness == "SEMI") {
		// Only the side that is in the output is held to the keys that match
		update_left = kind == "LEFT";
		update_right = kind == "RIGHT";
	} else if (strictness != "ANTI") {
		// An outer join keeps the side that it is named after
		update_left = kind == "INNER" || kind == "RIGHT" || kind == "CROSS" || kind == "COMMA";
		update_right = kind == "INNER" || kind == "LEFT" || kind == "CROSS" || kind == "COMMA";
	}
	uint64_t minimum = std::min(left.num_distinct_values, right.num_distinct_values);
	if (update_left) {
		left.num_distinct_values = minimum;
	}
	if (update_right) {
		right.num_distinct_values = minimum;
	}
}

double ClampJoinRowCount(const string &kind, const string &strictness, double base, double left, double right) {
	// By position, without keys: a row per pair
	if (kind == "PASTE") {
		return std::min(left, right);
	}
	if (kind == "CROSS" || kind == "COMMA") {
		return base;
	}
	// A full join keeps the rows of both sides that match nothing, whatever the strictness
	if (kind == "FULL") {
		return std::max(std::max(base, left), right);
	}
	double preserved = kind == "RIGHT" ? right : left;
	// Semi and anti joins filter the side that they keep
	if (strictness == "SEMI" || strictness == "ANTI") {
		return std::min(base, preserved);
	}
	// (MARK and SINGLE, which only skein has, are LEFT joins that give every left row once)
	if (strictness == "ANY" || strictness == "RIGHT_ANY" || strictness == "ASOF" || strictness == "MARK" ||
	    strictness == "SINGLE") {
		// An outer one keeps every row of that side, with one match
		if (kind == "LEFT" || kind == "RIGHT") {
			return preserved;
		}
		// An inner asof join keeps the nearest match of a left row
		if (strictness == "ASOF") {
			return std::min(base, left);
		}
		// An inner any join emits a row per key that matches at most
		return std::min(std::min(base, left), right);
	}
	// ALL, or none: an outer join keeps every row of the side that it is named after
	if (kind == "LEFT") {
		return std::max(base, left);
	}
	if (kind == "RIGHT") {
		return std::max(base, right);
	}
	return base;
}

double ClampJoinMaxRowCount(const string &kind, const string &strictness, double product, double left, double right) {
	if (kind == "PASTE") {
		return std::min(left, right);
	}
	// A full join of sides without a common key emits every row of both
	if (kind == "FULL") {
		return std::max(product, left + right);
	}
	double preserved = kind == "RIGHT" ? right : left;
	bool reduces_to_preserved = strictness == "SEMI" || strictness == "ANTI" || strictness == "ANY" ||
	                            strictness == "RIGHT_ANY" || strictness == "ASOF" || strictness == "MARK" ||
	                            strictness == "SINGLE";
	// At most a row per row of the side that is kept (an anti join can keep all of it)
	if (reduces_to_preserved && (kind == "LEFT" || kind == "RIGHT")) {
		return preserved;
	}
	if (kind == "LEFT") {
		return std::max(product, left);
	}
	if (kind == "RIGHT") {
		return std::max(product, right);
	}
	return product;
}

ExpressionStatistics StatisticsDerivation::DeriveJoinStatistics(const Step &join_step, const ExpressionStatistics &left,
                                                                const ExpressionStatistics &right) const {
	auto &join = join_step.join;
	ExpressionStatistics statistics;
	statistics.min_row_count = 0;
	statistics.max_row_count = left.max_row_count * right.max_row_count;

	statistics.column_statistics.insert(left.column_statistics.begin(), left.column_statistics.end());
	statistics.column_statistics.insert(right.column_statistics.begin(), right.column_statistics.end());

	double join_selectivity = 1.0;

	// The columns that a predicate has used on each side. A predicate that uses one again follows from the others
	// (through a join below) and adds nothing to the selectivity.
	std::unordered_set<string> left_bound_columns;
	std::unordered_set<string> right_bound_columns;
	// The pairs of keys that are equal, for the equal columns of the output
	vector<std::pair<string, string>> equi_pairs;
	uint64_t left_row_count = ToUInt64Saturating(left.estimated_row_count);
	uint64_t right_row_count = ToUInt64Saturating(right.estimated_row_count);

	for (auto &predicate : join.predicates) {
		// (other operators are not estimated)
		if (!predicate.binary || predicate.op != "=") {
			continue;
		}
		auto left_side = &predicate.left;
		auto right_side = &predicate.right;
		if (left_side->from_right && right_side->from_left) {
			std::swap(left_side, right_side);
		}
		auto &left_column = left_side->column;
		auto &right_column = right_side->column;
		equi_pairs.emplace_back(left_column, right_column);

		bool left_already_bound = !left_bound_columns.insert(left_column).second;
		bool right_already_bound = !right_bound_columns.insert(right_column).second;

		auto left_column_statistics = left.column_statistics.find(left_column);
		auto right_column_statistics = right.column_statistics.find(right_column);
		bool has_left = left_column_statistics != left.column_statistics.end();
		bool has_right = right_column_statistics != right.column_statistics.end();
		uint64_t left_distinct_values = has_left ? left_column_statistics->second.num_distinct_values : 0;
		uint64_t right_distinct_values = has_right ? right_column_statistics->second.num_distinct_values : 0;
		// A key nobody counted (0) is taken to have a value per row of its side: of two such sides the smaller
		// one is the side of the key, each row of which the larger one refers to. Taken as one value, every join
		// without counts would be a cross product.
		if (left_distinct_values == 0 && !uncounted_join_keys_are_one_value) {
			left_distinct_values = left_row_count;
		}
		if (right_distinct_values == 0 && !uncounted_join_keys_are_one_value) {
			right_distinct_values = right_row_count;
		}

		// The selectivity of an equality is 1 / max(NDV(a), NDV(b)): every value is as likely as another. A
		// relation without rows has a distinct count of 0; then 1, so that the selectivity stays finite.
		uint64_t max_distinct_values = std::max<uint64_t>(std::max(left_distinct_values, right_distinct_values), 1);
		double predicate_selectivity = 1.0 / static_cast<double>(max_distinct_values);

		// A key of an input has no more values than the input has rows. Then the sides whose rows this join
		// can filter are narrowed.
		statistics.column_statistics[left_column].num_distinct_values =
		    std::min(has_left ? left_column_statistics->second.num_distinct_values : left_row_count, left_row_count);
		statistics.column_statistics[right_column].num_distinct_values = std::min(
		    has_right ? right_column_statistics->second.num_distinct_values : right_row_count, right_row_count);
		UpdateJoinKeyDistinctCounts(statistics.column_statistics.at(left_column),
		                            statistics.column_statistics.at(right_column), join.join_kind, join.strictness);

		if (left_already_bound || right_already_bound) {
			continue;
		}
		// The predicates are taken as independent
		join_selectivity *= predicate_selectivity;
	}

	statistics.estimated_row_count = left.estimated_row_count * right.estimated_row_count * join_selectivity;

	// The estimate of the join order is a lower bound: it is better with predicates that depend on each other
	// (a foreign key of several columns) than the product of their selectivities
	if (join.result_rows_estimation.HasValue() && *join.result_rows_estimation > statistics.estimated_row_count) {
		statistics.estimated_row_count = *join.result_rows_estimation;
	}

	// After the bound above, so that it cannot lead past what the join can emit
	statistics.estimated_row_count = ClampJoinRowCount(join.join_kind, join.strictness, statistics.estimated_row_count,
	                                                   left.estimated_row_count, right.estimated_row_count);
	statistics.max_row_count = ClampJoinMaxRowCount(join.join_kind, join.strictness, statistics.max_row_count,
	                                                left.max_row_count, right.max_row_count);

	// The equal columns of both inputs stay (the sides share no names). An inner join also makes its keys equal
	// on every row; the other kinds keep rows without a match, where they are not.
	statistics.equivalences = left.equivalences;
	statistics.equivalences.Merge(right.equivalences);
	if (join.join_kind == "INNER") {
		for (auto &pair : equi_pairs) {
			statistics.equivalences.Add(pair.first, pair.second);
		}
	}

	// The width is that of the columns that the join emits: the sum of both inputs would count the keys twice
	// and columns that the join drops
	statistics.estimated_bytes_per_row = EstimateRowWidth(join_step.output_header, statistics.column_statistics);

	ClampDistinctValuesToRows(statistics);
	return statistics;
}

ExpressionStatistics StatisticsDerivation::DeriveReadStatistics(const Step &read_step) const {
	// A read that knows its rows brings its statistics along; this is the read of which nothing is known.
	auto &read = read_step.read;
	ExpressionStatistics statistics;
	statistics.min_row_count = 0;
	statistics.estimated_row_count = 1000000;

	for (auto &column_name : read.all_columns) {
		auto distinct_values = table_statistics.GetNumberOfDistinctValues(read.table, column_name);
		if (distinct_values.HasValue()) {
			statistics.column_statistics[column_name].num_distinct_values = *distinct_values;
		}
	}
	auto cardinality = table_statistics.GetCardinality(read.table);
	if (cardinality.HasValue()) {
		statistics.estimated_row_count = std::min(statistics.estimated_row_count, static_cast<double>(*cardinality));
	}

	// The widths: those of the types, scaled to the width of a row when there is a hint of it
	auto &header = read_step.output_header;
	std::map<string, double> widths;
	double type_width_sum = 0;
	for (auto &column_name : read.all_columns) {
		auto header_column = FindColumn(header, column_name);
		if (header_column && widths.emplace(column_name, header_column->default_width).second) {
			type_width_sum += header_column->default_width;
		}
	}
	auto avg_row_bytes = table_statistics.GetAvgRowBytes(read.table);
	double scale = avg_row_bytes.HasValue() && type_width_sum > 0 ? *avg_row_bytes / type_width_sum : 1.0;
	for (auto &width : widths) {
		statistics.column_statistics[width.first].avg_bytes = width.second * scale;
	}
	// (a hint of the width of a column is taken before one of the row)
	for (auto &column_name : read.all_columns) {
		auto column_bytes = table_statistics.GetAvgColumnBytes(read.table, column_name);
		if (column_bytes.HasValue()) {
			statistics.column_statistics[column_name].avg_bytes = *column_bytes;
		}
	}
	statistics.estimated_bytes_per_row = EstimateRowWidth(header, statistics.column_statistics);
	statistics.physical_read_bytes = statistics.estimated_row_count * statistics.estimated_bytes_per_row;
	return statistics;
}

double EstimatePredicateSelectivity(const ActionsDag &actions, size_t node_id, const ExpressionStatistics &input) {
	auto &node = actions.nodes[SkipAliases(actions, node_id)];
	// A constant: a filter that is never true is removed before, so it is true
	if (node.type == DagNodeType::COLUMN) {
		return 1.0;
	}
	if (node.type != DagNodeType::FUNCTION) {
		return DEFAULT_UNKNOWN_SELECTIVITY;
	}
	auto &name = node.function;
	if (name == "and") {
		double selectivity = 1.0;
		for (size_t child : node.children) {
			selectivity *= EstimatePredicateSelectivity(actions, child, input);
		}
		return selectivity;
	}
	if (name == "or") {
		double none_passes = 1.0;
		for (size_t child : node.children) {
			none_passes *= 1.0 - EstimatePredicateSelectivity(actions, child, input);
		}
		return 1.0 - none_passes;
	}
	if (name == "not" && node.children.size() == 1) {
		return 1.0 - EstimatePredicateSelectivity(actions, node.children.front(), input);
	}
	// A runtime filter of a join repeats the selectivity of the join, which the estimate of the join has
	if (name == "__applyFilter") {
		return 1.0;
	}
	if (name == "like" || name == "ilike") {
		return DEFAULT_LIKE_SELECTIVITY;
	}
	if (name == "notLike" || name == "notILike") {
		return 1.0 - DEFAULT_LIKE_SELECTIVITY;
	}
	if (name == "isNull") {
		return DEFAULT_EQUALITY_SELECTIVITY;
	}
	if (name == "isNotNull") {
		return 1.0 - DEFAULT_EQUALITY_SELECTIVITY;
	}

	bool is_equals = name == "equals";
	bool is_not_equals = name == "notEquals";
	bool is_range = name == "less" || name == "greater" || name == "lessOrEquals" || name == "greaterOrEquals";
	if ((is_equals || is_not_equals || is_range) && node.children.size() == 2) {
		if (is_range) {
			return DEFAULT_RANGE_SELECTIVITY;
		}
		auto &left = actions.nodes[SkipAliases(actions, node.children[0])];
		auto &right = actions.nodes[SkipAliases(actions, node.children[1])];
		auto column_ndv = [&](const DagNode &side) -> uint64_t {
			auto found = input.column_statistics.find(side.name);
			return found != input.column_statistics.end() ? found->second.num_distinct_values : 0;
		};
		double equal_selectivity = DEFAULT_EQUALITY_SELECTIVITY;
		if (!left.constant && !right.constant) {
			// Two columns. An equality that the plan below enforces (the keys of an inner join under the
			// filter) holds on every row; else as for a join, 1 / max(NDV).
			auto left_class = input.equivalences.GetClass(left.name);
			uint64_t max_ndv = std::max(column_ndv(left), column_ndv(right));
			if (left_class && left_class == input.equivalences.GetClass(right.name)) {
				equal_selectivity = 1.0;
			} else if (max_ndv) {
				equal_selectivity = 1.0 / static_cast<double>(max_ndv);
			}
		} else {
			uint64_t ndv = column_ndv(left.constant ? right : left);
			if (ndv) {
				equal_selectivity = 1.0 / static_cast<double>(ndv);
			}
		}
		return is_equals ? equal_selectivity : 1.0 - equal_selectivity;
	}
	return DEFAULT_UNKNOWN_SELECTIVITY;
}

ExpressionStatistics StatisticsDerivation::DeriveFilterStatistics(const Step &filter_step,
                                                                  const ExpressionStatistics &input) const {
	auto &actions = filter_step.expression.dag;
	ExpressionStatistics result = input;
	RemapColumnStatsOfStep(result.column_statistics, actions, filter_step.output_header);
	result.equivalences = RemapEquivalences(input.equivalences, actions);
	// The filter can drop and add columns, as an expression can
	result.estimated_bytes_per_row =
	    EstimateOutputRowWidth(filter_step.output_header, result.column_statistics, input.estimated_bytes_per_row);

	size_t filter_node = actions.nodes.size();
	for (size_t node = 0; node < actions.nodes.size(); node++) {
		if (actions.nodes[node].name == filter_step.expression.filter_column) {
			filter_node = node;
			break;
		}
	}
	if (filter_node < actions.nodes.size()) {
		double selectivity = EstimatePredicateSelectivity(actions, filter_node, input);
		result.estimated_row_count *= selectivity;
		result.min_row_count = 0;
		ClampDistinctValuesToRows(result);
	}
	return result;
}

ExpressionStatistics StatisticsDerivation::DeriveExpressionStatistics(const Step &expression_step,
                                                                      const ExpressionStatistics &input) const {
	auto &actions = expression_step.expression.dag;
	ExpressionStatistics result = input;
	RemapColumnStatsOfStep(result.column_statistics, actions, expression_step.output_header);
	result.equivalences = RemapEquivalences(input.equivalences, actions);
	// The expression can drop and add columns, so the row is as wide as its output columns: a column that passes
	// through keeps the width of the statistics, a computed one gets that of its type
	result.estimated_bytes_per_row =
	    EstimateOutputRowWidth(expression_step.output_header, result.column_statistics, input.estimated_bytes_per_row);
	return result;
}

namespace {

//! The share of the input rows that is taken as distinct for a key without statistics
const double DEFAULT_DISTINCT_VALUES_RATIO = 0.1;

//! The distinct count of a key in the input. A read has a count of 0 for a column without statistics; taken as
//! known, it would make one group of any input.
double KeyDistinctValues(const string &column, const ExpressionStatistics &input) {
	auto found = input.column_statistics.find(column);
	if (found != input.column_statistics.end() && found->second.num_distinct_values > 0) {
		return std::min(static_cast<double>(found->second.num_distinct_values), input.max_row_count);
	}
	return DEFAULT_DISTINCT_VALUES_RATIO * input.estimated_row_count;
}

//! The estimated count of the combinations of values of columns whose largest distinct count is given; 0 for no
//! columns, which is one combination
double EstimateGroupCountFromLargestNDV(double largest_ndv, const ExpressionStatistics &input) {
	return std::min(std::max(largest_ndv, 1.0), input.estimated_row_count);
}

//! The estimated and the largest count of the combinations of values of the columns: the largest distinct count
//! of one column, and the product. The rows of an aggregation by the columns and of a DISTINCT over them.
std::pair<double, double> EstimateGroupCount(const Names &columns, const ExpressionStatistics &input) {
	double largest_ndv = 0;
	double ndv_product = 1;
	for (auto &column : columns) {
		double ndv = KeyDistinctValues(column, input);
		largest_ndv = std::max(largest_ndv, ndv);
		ndv_product *= ndv;
	}
	return std::make_pair(EstimateGroupCountFromLargestNDV(largest_ndv, input),
	                      std::min(ndv_product, input.max_row_count));
}

//! The rows of a step that emits a set of groups for each of several sets of keys: GROUPING SETS, ROLLUP, CUBE
struct GroupSetsRowCounts {
	double estimated = 0;
	double maximum = 0;

	//! `set_count` sets of groups by keys whose largest distinct count is given. A set has at most the rows of
	//! the input.
	void AddSetsWithKeys(double set_count, double largest_ndv, const ExpressionStatistics &input) {
		estimated += set_count * EstimateGroupCountFromLargestNDV(largest_ndv, input);
		maximum += set_count * input.max_row_count;
	}
	//! The set of groups without keys: one row
	void AddSetWithoutKeys(const ExpressionStatistics &input) {
		estimated += EstimateGroupCountFromLargestNDV(0, input);
		maximum += 1;
	}
};

//! In the rows of a set without the key, the key holds a default value or NULL: one more value, which the input
//! need not have
void AddValueOfSetsWithoutKey(ColumnStatistics &key_statistics) {
	if (key_statistics.num_distinct_values > 0 &&
	    key_statistics.num_distinct_values < std::numeric_limits<uint64_t>::max()) {
		++key_statistics.num_distinct_values;
	}
	key_statistics.AddTransformation(STATS_UNMODELED);
	key_statistics.KeepOnlyEnclosingValueRange();
}

//! The statistics of the rows that ROLLUP or CUBE makes of the groups of an aggregation by the keys
ExpressionStatistics MakeGroupSetsStatistics(const Names &keys, const Header &output_header,
                                             const GroupSetsRowCounts &row_counts, const ExpressionStatistics &input) {
	ExpressionStatistics statistics;
	statistics.min_row_count = 0;
	statistics.estimated_row_count = row_counts.estimated;
	statistics.max_row_count = row_counts.maximum;
	// A key keeps its width, and its values with one more for the sets without it. The aggregates are final
	// values of the width of their type.
	for (auto &key : keys) {
		auto input_key_statistics = input.column_statistics.find(key);
		if (input_key_statistics == input.column_statistics.end()) {
			continue;
		}
		auto &key_statistics = statistics.column_statistics[key];
		key_statistics = input_key_statistics->second;
		AddValueOfSetsWithoutKey(key_statistics);
	}
	statistics.estimated_bytes_per_row =
	    EstimateOutputRowWidth(output_header, statistics.column_statistics, input.estimated_bytes_per_row);
	return statistics;
}

void TrimStatisticsByLimit(ExpressionStatistics &statistics, uint64_t limit) {
	statistics.estimated_row_count = std::min(statistics.estimated_row_count, static_cast<double>(limit));
	statistics.max_row_count = std::min(statistics.max_row_count, static_cast<double>(limit));
	ClampDistinctValuesToRows(statistics);
}

//! A final DISTINCT right over a preliminary one on the same columns
bool IsOverPreliminaryDistinct(const Step &distinct_step, const Group &input_group) {
	if (distinct_step.distinct.preliminary || input_group.logical_expressions.empty()) {
		return false;
	}
	auto &input_step = *input_group.logical_expressions.front()->GetStep();
	return input_step.kind == StepKind::DISTINCT && input_step.distinct.preliminary &&
	       input_step.distinct.columns == distinct_step.distinct.columns;
}

} // namespace

ExpressionStatistics StatisticsDerivation::DeriveAggregatingStatistics(const Step &aggregating_step,
                                                                       const ExpressionStatistics &input) const {
	auto &aggregation = aggregating_step.aggregation;
	ExpressionStatistics statistics;
	for (auto &key : aggregation.keys) {
		statistics.column_statistics[key].num_distinct_values = ToUInt64Saturating(KeyDistinctValues(key, input));
	}

	std::set<string> keys_missing_in_a_set;
	statistics.min_row_count = 0;
	if (!aggregation.grouping_sets.empty()) {
		GroupSetsRowCounts row_counts;
		for (auto &grouping_set : aggregation.grouping_sets) {
			if (grouping_set.used_keys.empty()) {
				row_counts.AddSetWithoutKeys(input);
			} else {
				double largest_ndv = 0;
				for (auto &key : grouping_set.used_keys) {
					largest_ndv = std::max(largest_ndv, KeyDistinctValues(key, input));
				}
				row_counts.AddSetsWithKeys(1, largest_ndv, input);
			}
			keys_missing_in_a_set.insert(grouping_set.missing_keys.begin(), grouping_set.missing_keys.end());
		}
		statistics.estimated_row_count = row_counts.estimated;
		statistics.max_row_count = row_counts.maximum;
	} else {
		auto counts = EstimateGroupCount(aggregation.keys, input);
		statistics.estimated_row_count = counts.first;
		statistics.max_row_count = counts.second;
	}
	// The keys pass through with the widths of their values
	for (auto &column : statistics.column_statistics) {
		auto input_column = input.column_statistics.find(column.first);
		if (input_column != input.column_statistics.end()) {
			column.second.avg_bytes = input_column->second.avg_bytes;
		}
	}
	for (auto &key : keys_missing_in_a_set) {
		AddValueOfSetsWithoutKey(statistics.column_statistics[key]);
	}
	// The aggregation has other columns than its input (the keys and the aggregates or their states)
	statistics.estimated_bytes_per_row = EstimateRowWidth(aggregating_step.output_header, statistics.column_statistics);

	// The keys pass through with their values, so their equalities stay; the column statistics hold exactly the
	// keys here. In the rows of a grouping set without a key the key is a default value or NULL, so two keys
	// are not equal on every row then.
	if (aggregation.grouping_sets.empty()) {
		statistics.equivalences = KeepEquivalencesBetween(input.equivalences, [&](const string &column_name) {
			return statistics.column_statistics.count(column_name) > 0;
		});
	}
	return statistics;
}

ExpressionStatistics StatisticsDerivation::DeriveRollupStatistics(const Step &rollup_step,
                                                                  const ExpressionStatistics &input) const {
	// A set of groups for each prefix of the keys, the one without keys too
	GroupSetsRowCounts row_counts;
	row_counts.AddSetWithoutKeys(input);
	double largest_ndv = 0;
	for (auto &key : rollup_step.keys) {
		largest_ndv = std::max(largest_ndv, KeyDistinctValues(key, input));
		row_counts.AddSetsWithKeys(1, largest_ndv, input);
	}
	return MakeGroupSetsStatistics(rollup_step.keys, rollup_step.output_header, row_counts, input);
}

ExpressionStatistics StatisticsDerivation::DeriveCubeStatistics(const Step &cube_step,
                                                                const ExpressionStatistics &input) const {
	// A set of groups for each subset of the keys. The subsets are not listed (a cube can have tens of keys):
	// the key with the i-th smallest distinct count is the one with the largest count in 2^i subsets.
	vector<double> distinct_values;
	distinct_values.reserve(cube_step.keys.size());
	for (auto &key : cube_step.keys) {
		distinct_values.push_back(KeyDistinctValues(key, input));
	}
	std::sort(distinct_values.begin(), distinct_values.end());

	GroupSetsRowCounts row_counts;
	row_counts.AddSetWithoutKeys(input);
	double subsets_with_this_largest_key = 1;
	for (double largest_ndv : distinct_values) {
		row_counts.AddSetsWithKeys(subsets_with_this_largest_key, largest_ndv, input);
		subsets_with_this_largest_key *= 2;
	}
	return MakeGroupSetsStatistics(cube_step.keys, cube_step.output_header, row_counts, input);
}

ExpressionStatistics
StatisticsDerivation::DeriveUnionStatistics(const Step &union_step,
                                            const vector<const ExpressionStatistics *> &inputs) const {
	ExpressionStatistics statistics;
	statistics.max_row_count = 0;
	statistics.estimated_distinct_bound = 0;
	for (auto input : inputs) {
		statistics.estimated_row_count += input->estimated_row_count;
		statistics.min_row_count += input->min_row_count;
		statistics.max_row_count += input->max_row_count;
		statistics.estimated_distinct_bound += std::min(input->estimated_distinct_bound, input->estimated_row_count);
	}

	// The inputs have the same columns; a column of the output gets its statistics from the columns at its
	// position. The equal columns are not kept: an input can lack an equality of another one.
	auto &output_header = union_step.output_header;
	for (size_t position = 0; position < output_header.size(); position++) {
		// The inputs can have the same values or others, so the sum is the upper limit of the distinct count.
		// An input without a count for the column adds its rows. If no input has a count, the output has none.
		double distinct_values = 0;
		bool has_distinct_count = false;
		double bytes = 0;
		for (size_t input_index = 0; input_index < inputs.size(); input_index++) {
			auto &input = *inputs[input_index];
			// (an input without rows adds no values)
			if (input.estimated_row_count <= 0) {
				continue;
			}
			auto &input_column = union_step.input_headers.at(input_index).at(position);
			auto input_column_statistics = input.column_statistics.find(input_column.name);
			bool has_statistics = input_column_statistics != input.column_statistics.end();
			if (has_statistics && input_column_statistics->second.num_distinct_values > 0) {
				has_distinct_count = true;
				distinct_values += static_cast<double>(input_column_statistics->second.num_distinct_values);
			} else {
				distinct_values += input.estimated_row_count;
			}
			double value_bytes = has_statistics && input_column_statistics->second.avg_bytes > 0
			                         ? input_column_statistics->second.avg_bytes
			                         : input_column.default_width;
			bytes += input.estimated_row_count * value_bytes;
		}
		if (statistics.estimated_row_count <= 0) {
			continue;
		}
		auto &column_statistics = statistics.column_statistics[output_header[position].name];
		column_statistics.avg_bytes = bytes / statistics.estimated_row_count;
		if (has_distinct_count) {
			column_statistics.num_distinct_values =
			    ToUInt64Saturating(std::min(distinct_values, statistics.estimated_row_count));
		}
	}
	statistics.estimated_bytes_per_row = EstimateRowWidth(output_header, statistics.column_statistics);
	return statistics;
}

ExpressionStatistics StatisticsDerivation::DeriveSortingStatistics(const Step &sorting_step,
                                                                   const ExpressionStatistics &input) const {
	ExpressionStatistics result = input;
	// (a sort without a limit changes nothing)
	if (sorting_step.sorting.limit) {
		TrimStatisticsByLimit(result, sorting_step.sorting.limit);
	}
	return result;
}

ExpressionStatistics StatisticsDerivation::DeriveLimitStatistics(const Step &limit_step,
                                                                 const ExpressionStatistics &input) const {
	ExpressionStatistics result = input;
	if (limit_step.limit.limit) {
		TrimStatisticsByLimit(result, limit_step.limit.limit);
	}
	return result;
}

ExpressionStatistics StatisticsDerivation::DeriveDistinctStatistics(const Step &distinct_step,
                                                                    const ExpressionStatistics &input) const {
	// A row per combination of values
	ExpressionStatistics result = input;
	auto counts = EstimateGroupCount(distinct_step.distinct.columns, input);
	result.estimated_row_count = std::min(counts.first, input.estimated_distinct_bound);
	result.max_row_count = counts.second;
	result.min_row_count = input.min_row_count > 0 ? 1 : 0;
	// Every row is distinct
	result.estimated_distinct_bound = result.estimated_row_count;
	// (the rows can be fewer now than the values of a column were)
	uint64_t most_values = ToUInt64Saturating(std::max(result.estimated_row_count, 1.0));
	for (auto &column : result.column_statistics) {
		column.second.num_distinct_values = std::min(column.second.num_distinct_values, most_values);
	}
	return result;
}

ExpressionStatistics
StatisticsDerivation::DeriveIntersectOrExceptStatistics(const Step &step,
                                                        const vector<const ExpressionStatistics *> &inputs) const {
	// The output has the header of the first input and so its column statistics. Only INTERSECT ALL is bounded by
	// the smallest input; the DISTINCT ones keep every duplicate of the first input that matches (a Distinct above
	// removes them), and EXCEPT keeps at most the first input.
	ExpressionStatistics result = *inputs.at(0);
	bool intersect_all = step.set_operator == "INTERSECT_ALL";
	if (intersect_all || step.set_operator == "INTERSECT_DISTINCT") {
		// Every row also matches a row of each other input, so the distinct count of a column is bounded by
		// that of every input at the same position
		auto &first_header = step.input_headers.at(0);
		for (size_t input_index = 1; input_index < inputs.size(); input_index++) {
			auto &other = *inputs[input_index];
			if (intersect_all) {
				result.estimated_row_count = std::min(result.estimated_row_count, other.estimated_row_count);
				result.max_row_count = std::min(result.max_row_count, other.max_row_count);
			}
			// The distinct rows are not more than those of any input, with distinct counts or without
			result.estimated_distinct_bound = std::min(
			    std::min(result.estimated_distinct_bound, other.estimated_row_count), other.estimated_distinct_bound);
			for (size_t position = 0; position < first_header.size(); position++) {
				auto output_column = result.column_statistics.find(first_header[position].name);
				if (output_column == result.column_statistics.end()) {
					continue;
				}
				auto other_column = other.column_statistics.find(step.input_headers.at(input_index).at(position).name);
				if (other_column == other.column_statistics.end()) {
					continue;
				}
				output_column->second.num_distinct_values =
				    std::min(output_column->second.num_distinct_values, other_column->second.num_distinct_values);
			}
		}
		uint64_t most_values = ToUInt64Saturating(std::max(result.estimated_row_count, 1.0));
		for (auto &column : result.column_statistics) {
			column.second.num_distinct_values = std::min(column.second.num_distinct_values, most_values);
		}
	}
	result.min_row_count = 0;
	return result;
}

void StatisticsDerivation::DeriveStatistics(Memo &memo, GroupId group_id) {
	auto group = memo.GetGroup(group_id);
	if (group->statistics.HasValue()) {
		return;
	}
	// All logical expressions of a group are the same result: the first one is taken
	if (group->logical_expressions.empty()) {
		throw Error(ErrorKind::LOGICAL,
		            "Group #" + std::to_string(group_id) + " has no logical expressions to derive statistics from");
	}
	auto expression = group->logical_expressions.front();
	auto &step = *expression->GetStep();

	// From the bottom up
	vector<const ExpressionStatistics *> inputs;
	for (auto &input : expression->inputs) {
		DeriveStatistics(memo, input.group_id);
	}
	for (auto &input : expression->inputs) {
		inputs.push_back(&*memo.GetGroup(input.group_id)->statistics);
	}
	auto input_statistics = [&](size_t index) -> const ExpressionStatistics & {
		if (index >= inputs.size()) {
			throw Error(ErrorKind::LOGICAL, "Expression '" + expression->GetName() + "' has " +
			                                    std::to_string(inputs.size()) +
			                                    " inputs, statistics derivation needs input #" + std::to_string(index));
		}
		return *inputs[index];
	};

	ExpressionStatistics statistics;
	switch (step.kind) {
	case StepKind::JOIN:
		statistics = DeriveJoinStatistics(step, input_statistics(0), input_statistics(1));
		break;
	case StepKind::READ:
		statistics = DeriveLeafReadStatistics(group_id, step);
		break;
	case StepKind::FILTER:
		statistics = DeriveFilterStatistics(step, input_statistics(0));
		break;
	case StepKind::EXPRESSION:
		statistics = DeriveExpressionStatistics(step, input_statistics(0));
		break;
	case StepKind::AGGREGATING:
		statistics = DeriveAggregatingStatistics(step, input_statistics(0));
		break;
	case StepKind::SORTING:
		statistics = DeriveSortingStatistics(step, input_statistics(0));
		break;
	case StepKind::LIMIT:
		statistics = DeriveLimitStatistics(step, input_statistics(0));
		break;
	case StepKind::DISTINCT:
		// A preliminary DISTINCT gets the rows of a full one, as if over one stream. Over several nodes it can
		// emit a value once per node; its physical expression records that, and the exchange above is priced
		// on those rows. The final DISTINCT over it keeps the rows: its input is distinct already, and a key
		// without a distinct count would take the default reduction twice. A DISTINCT that skips the
		// deduplication passes its input through as well.
		if (step.distinct.deduplication_skipped ||
		    IsOverPreliminaryDistinct(step, *memo.GetGroup(expression->inputs.at(0).group_id))) {
			statistics = input_statistics(0);
		} else {
			statistics = DeriveDistinctStatistics(step, input_statistics(0));
		}
		break;
	case StepKind::INTERSECT_OR_EXCEPT:
		input_statistics(0);
		statistics = DeriveIntersectOrExceptStatistics(step, inputs);
		break;
	case StepKind::ROLLUP:
		statistics = DeriveRollupStatistics(step, input_statistics(0));
		break;
	case StepKind::CUBE:
		statistics = DeriveCubeStatistics(step, input_statistics(0));
		break;
	case StepKind::UNION:
		statistics = DeriveUnionStatistics(step, inputs);
		break;
	default:
		if (!inputs.empty()) {
			statistics = DeriveStatisticsOfPassedColumns(step, input_statistics(0));
		}
		break;
	}
	// (the group is asked for again: a rule may have made groups since, which moves them)
	memo.GetGroup(group_id)->statistics = std::move(statistics);
}

} // namespace cascades
} // namespace skein
