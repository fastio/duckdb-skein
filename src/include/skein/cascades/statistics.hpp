// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#pragma once

#include "skein/cascades/common.hpp"

#include <map>

namespace skein {
namespace cascades {

class JsonValue;

// The statistics of groups and columns: what the derivation reads and writes

//! Where a fact about a column comes from before the plan changes it
enum class StatsOrigin : uint8_t {
	//! No statistic: the fact is a default
	UNKNOWN,
	//! Read from stored statistics
	MEASURED_STATISTICS,
	//! A guessed distinct count
	SYNTHETIC_FALLBACK,
	//! From the hints of the tests. A distinct count of this origin is trusted as if measured.
	SYNTHETIC_OVERRIDE
};

//! What the plan did to a fact about a column; flags, in no order
enum StatsTransformation : uint16_t {
	//! Rows were dropped or repeated without a change of the values
	STATS_ROW_SUBSET = 1 << 0,
	//! The distinct count was lowered to an estimated row count
	STATS_ESTIMATED_ROW_COUNT_CLAMP = 1 << 1,
	//! The column is a function of the measured one that cannot have more distinct values but other ones
	STATS_NDV_BOUND_EXPRESSION = 1 << 2,
	//! The statistics cover only some of the rows
	STATS_PARTIAL_STATISTICS_COVERAGE = 1 << 3,
	//! A step whose effect on the column is not modeled
	STATS_UNMODELED = 1 << 4
};

struct StatsProvenance {
	StatsOrigin origin = StatsOrigin::UNKNOWN;
	uint16_t transformations = 0;

	void Add(StatsTransformation transformation) {
		transformations = static_cast<uint16_t>(transformations | transformation);
	}
	bool HasOnly(uint16_t allowed) const {
		return (transformations & ~allowed) == 0;
	}
	//! "measured-statistics[row-subset,unmodeled]"
	string ToString() const;
	//! Throws Error (BAD_ARGUMENTS) for what `ToString` does not give
	static StatsProvenance Parse(const string &text);

	bool operator==(const StatsProvenance &other) const {
		return origin == other.origin && transformations == other.transformations;
	}
};

struct ColumnStatistics {
	//! Estimated number of distinct values that are not NULL; 0 when unknown
	uint64_t num_distinct_values = 0;
	StatsProvenance ndv_provenance;
	//! Average width of a value; 0 when unknown
	double avg_bytes = 0;
	//! The value range, as text: nothing computes with it, it is only kept or dropped
	bool has_min = false;
	string min;
	bool has_max = false;
	string max;
	Optional<double> null_fraction;
	StatsProvenance range_provenance;

	//! Records the transformation for both facts
	void AddTransformation(StatsTransformation transformation) {
		ndv_provenance.Add(transformation);
		range_provenance.Add(transformation);
	}
	//! Drops the value range unless it still contains the values of the column: a measured one of which only rows
	//! were dropped
	void KeepOnlyEnclosingValueRange();
};

//! Classes of names that are equal, merged transitively
class EquivalenceClasses {
public:
	EquivalenceClasses() {
	}
	//! A copy has no class of one member (`Add(a, a)` makes one): it says nothing
	EquivalenceClasses(const EquivalenceClasses &other) {
		Merge(other);
	}
	EquivalenceClasses &operator=(const EquivalenceClasses &other) {
		if (this != &other) {
			EquivalenceClasses copy(other);
			classes.swap(copy.classes);
			class_of_member.swap(copy.class_of_member);
		}
		return *this;
	}

	void Add(const string &a, const string &b);
	//! All classes of the other one, with two members or more
	void Merge(const EquivalenceClasses &other);
	//! The class of the name, or nullptr. Two names are equal exactly when they have the same class.
	const NameSet *GetClass(const string &name) const;
	//! The classes, in the order of their smallest names; those of one member too
	vector<NameSet> Classes() const;
	bool Empty() const {
		return class_of_member.empty();
	}

private:
	//! (a class that was merged into another one stays, empty)
	vector<NameSet> classes;
	std::map<string, size_t> class_of_member;
};

//! The statistics of a group, shared by all its expressions
struct ExpressionStatistics {
	//! Estimated row count
	double estimated_row_count = 0;
	//! Proven bounds of the row count
	double min_row_count = 0;
	double max_row_count = static_cast<double>(std::numeric_limits<uint64_t>::max());
	//! Estimated upper bound of the number of distinct rows. Below the row count when an operator keeps duplicates
	//! but limits the values: every value of an INTERSECT is in every input.
	double estimated_distinct_bound = static_cast<double>(std::numeric_limits<uint64_t>::max());
	//! Estimated average width of a row
	double estimated_bytes_per_row = 1.0;
	//! For a read: the bytes it scans, which can be far more than it outputs. 0 when unknown and for other steps.
	double physical_read_bytes = 0;
	//! By output column name (in the order of the names, so that a dump is the same every time)
	std::map<string, ColumnStatistics> column_statistics;
	//! Classes of output columns that hold equal values on every row
	EquivalenceClasses equivalences;

	//! The statistics as text, the columns and the classes in the order of their names
	string Dump() const;
};

//! A double as the unsigned integer below it, 0 for what is not positive and the largest one for what is too large
uint64_t ToUInt64Saturating(double estimate);

//! The statistics objects of the case files (test/cascades/FORMAT.md)
ExpressionStatistics StatisticsFromJson(const JsonValue &json);
class JsonWriter;
void WriteStatistics(JsonWriter &json, const ExpressionStatistics &statistics);

} // namespace cascades
} // namespace skein
