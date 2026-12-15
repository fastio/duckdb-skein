// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#pragma once

#include "skein/cascades/json.hpp"
#include "skein/cascades/optimizer.hpp"

namespace skein {
namespace cascades {

//! Selectivities of predicates that the statistics say nothing about, and the widths of values that neither the
//! statistics nor the type give
static const double DEFAULT_EQUALITY_SELECTIVITY = 0.01;
static const double DEFAULT_RANGE_SELECTIVITY = 0.33;
static const double DEFAULT_UNKNOWN_SELECTIVITY = 0.33;
static const double DEFAULT_LIKE_SELECTIVITY = 0.1;
static const double MIN_ROW_WIDTH = 1.0;

//! What is known of the tables besides what the reads of the plan bring along
class TableStatistics {
public:
	virtual ~TableStatistics() = default;
	virtual Optional<uint64_t> GetCardinality(const string &table_name) const = 0;
	virtual Optional<uint64_t> GetNumberOfDistinctValues(const string &table_name, const string &column_name) const = 0;
	virtual Optional<double> GetAvgRowBytes(const string &table_name) const = 0;
	virtual Optional<double> GetAvgColumnBytes(const string &table_name, const string &column_name) const = 0;
};

//! Statistics hints, for tests. Per table name, all optional:
//!
//!     {"region": {"cardinality": 5, "distinct_keys": {"r_regionkey": 5}, "avg_row_bytes": 120,
//!                 "column_bytes": {"r_name": 10}}}
//!
//! A hint that is not of this form says nothing.
class TableStatisticsHints : public TableStatistics {
public:
	//! No hints
	TableStatisticsHints() {
	}
	explicit TableStatisticsHints(JsonValue hints_p) : hints(std::move(hints_p)) {
	}
	//! Throws Error (BAD_ARGUMENTS) for what is not JSON
	static TableStatisticsHints Parse(const string &hints_json) {
		return TableStatisticsHints(JsonValue::Parse(hints_json));
	}

	Optional<uint64_t> GetCardinality(const string &table_name) const override;
	Optional<uint64_t> GetNumberOfDistinctValues(const string &table_name, const string &column_name) const override;
	Optional<double> GetAvgRowBytes(const string &table_name) const override;
	Optional<double> GetAvgColumnBytes(const string &table_name, const string &column_name) const override;

private:
	const JsonValue *Find(const string &table_name, const char *field) const;
	const JsonValue *Find(const string &table_name, const char *field, const string &column_name) const;

	JsonValue hints;
};

//! The estimate of a join that is made as an inner one (`base`), held to what the kind and the strictness of the
//! join allow; `left` and `right` are the estimates of the inputs. `kind` and `strictness` as the IR names them.
double ClampJoinRowCount(const string &kind, const string &strictness, double base, double left, double right);
//! An upper bound of the rows of a join from those of its inputs and their product. Never below what the join can
//! emit: a FULL join of disjoint sides emits `left + right` rows, an ANTI join all of the side that it keeps.
double ClampJoinMaxRowCount(const string &kind, const string &strictness, double product, double left, double right);

//! Lowers the distinct counts of the two keys of a join predicate to the smaller one, on the sides whose rows the
//! join can drop: an outer join keeps the values of the side that it is named after
void UpdateJoinKeyDistinctCounts(ColumnStatistics &left, ColumnStatistics &right, const string &kind,
                                 const string &strictness);

//! The fraction of the rows for which the node of the actions is true, from the distinct counts and the equal
//! columns of the input: 1/NDV for an equality, the defaults above for what the statistics say nothing about
double EstimatePredicateSelectivity(const ActionsDag &actions, size_t node, const ExpressionStatistics &input);

//! The width of a row of the header: per column the width in the statistics, else that of its type
double EstimateRowWidth(const Header &header, const std::map<string, ColumnStatistics> &column_statistics);
//! The same for a step that makes its rows from rows of `input_row_width`: where the width of a column is not
//! known (a `concat` of columns, say), the row is at least as wide as the input row
double EstimateOutputRowWidth(const Header &header, const std::map<string, ColumnStatistics> &column_statistics,
                              double input_row_width);

//! Changes the column statistics of the input of a step with the actions into those of its output. An output
//! that is an input column under aliases, casts and functions of one argument gets the statistics of that
//! column; a column of the input that the actions do not name keeps its statistics.
void RemapColumnStatsOfStep(std::map<string, ColumnStatistics> &mapped, const ActionsDag &actions,
                            const Header &output_header);

//! Derives the statistics of the groups, the logical properties that rules and costs read: the rows, their bounds
//! and width, per column the distinct count and the width, the columns that are equal. A group that has
//! statistics keeps them (ingestion sets those of the reads); the others get theirs from their first logical
//! expression, their inputs first.
class StatisticsDerivation : public StatisticsSource {
public:
	explicit StatisticsDerivation(const TableStatistics &table_statistics_p) : table_statistics(table_statistics_p) {
	}

	void DeriveStatistics(Memo &memo, GroupId group_id) override;

	//! A join key nobody counted is one value, which makes a cross product of its join, instead of a value per
	//! row of its side (the tests whose plans were written for that)
	bool uncounted_join_keys_are_one_value = false;

	//! The statistics of a read that ingestion set none on. Whoever knows more of the table than the hints
	//! (its rows, the widths of its columns) says so here; else `DeriveReadStatistics`.
	virtual ExpressionStatistics DeriveLeafReadStatistics(GroupId group_id, const Step &read_step) const {
		(void)group_id;
		return DeriveReadStatistics(read_step);
	}

	ExpressionStatistics DeriveJoinStatistics(const Step &join_step, const ExpressionStatistics &left,
	                                          const ExpressionStatistics &right) const;
	//! Of a read that brings no statistics along: nothing is known of its table but the hints
	ExpressionStatistics DeriveReadStatistics(const Step &read_step) const;
	ExpressionStatistics DeriveFilterStatistics(const Step &filter_step, const ExpressionStatistics &input) const;
	ExpressionStatistics DeriveExpressionStatistics(const Step &expression_step,
	                                                const ExpressionStatistics &input) const;
	ExpressionStatistics DeriveAggregatingStatistics(const Step &aggregating_step,
	                                                 const ExpressionStatistics &input) const;
	ExpressionStatistics DeriveRollupStatistics(const Step &rollup_step, const ExpressionStatistics &input) const;
	ExpressionStatistics DeriveCubeStatistics(const Step &cube_step, const ExpressionStatistics &input) const;
	ExpressionStatistics DeriveUnionStatistics(const Step &union_step,
	                                           const vector<const ExpressionStatistics *> &inputs) const;
	ExpressionStatistics DeriveSortingStatistics(const Step &sorting_step, const ExpressionStatistics &input) const;
	ExpressionStatistics DeriveLimitStatistics(const Step &limit_step, const ExpressionStatistics &input) const;
	ExpressionStatistics DeriveDistinctStatistics(const Step &distinct_step, const ExpressionStatistics &input) const;
	ExpressionStatistics DeriveIntersectOrExceptStatistics(const Step &step,
	                                                       const vector<const ExpressionStatistics *> &inputs) const;

private:
	const TableStatistics &table_statistics;
};

} // namespace cascades
} // namespace skein
