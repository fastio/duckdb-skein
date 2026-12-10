// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#pragma once

#include "skein/cascades/common.hpp"

namespace skein {
namespace cascades {

class JsonValue;

//! The operators that the optimizer works on, described without the engine they come from: what the rules, statistics
//! and costs read of a plan step, and nothing else. test/cascades/FORMAT.md defines every field; a case file of
//! test/cascades is this, written as JSON.

struct HeaderColumn {
	string name;
	//! The name of the type; two columns have the same type exactly when the names are equal
	string type;
	//! Bytes of a value when no statistics give its width
	double default_width = 0;
	//! The type gives the width
	bool width_known = false;
	//! Equal values of the type can hash differently, so data cannot be split by it
	bool breaks_hash_sharding = false;
};
typedef vector<HeaderColumn> Header;

struct SortColumn {
	string column;
	int direction = 1;
	int nulls_direction = 1;
	bool has_collation = false;
	string collation;
	bool with_fill = false;

	SortColumn() {
	}
	explicit SortColumn(string column_p, int direction_p = 1, int nulls_direction_p = 1)
	    : column(std::move(column_p)), direction(direction_p), nulls_direction(nulls_direction_p) {
	}

	//! As `SortColumnDescription::operator==`: `with_fill` is not part of it
	bool operator==(const SortColumn &other) const {
		return column == other.column && direction == other.direction && nulls_direction == other.nulls_direction &&
		       has_collation == other.has_collation && collation == other.collation;
	}
	bool operator!=(const SortColumn &other) const {
		return !(*this == other);
	}
};
typedef vector<SortColumn> SortDescription;

//! "a ASC, b DESC"
string DumpSortDescription(const SortDescription &sorting);

enum class DagNodeType : uint8_t { INPUT, COLUMN, ALIAS, ARRAY_JOIN, FUNCTION, PLACEHOLDER };

struct DagNode {
	DagNodeType type = DagNodeType::INPUT;
	//! Result column name
	string name;
	string result_type;
	//! The node has a function: `function` is its name
	bool has_function = false;
	string function;
	bool deterministic_in_query = true;
	bool constant = false;
	bool has_value = false;
	string value;
	//! Indexes of the argument nodes
	vector<size_t> children;
};

//! The expressions of an Expression, a Filter or a Join
struct ActionsDag {
	vector<DagNode> nodes;
	vector<size_t> inputs;
	vector<size_t> outputs;

	//! The index of the output with this name, or nodes.size()
	size_t FindInOutputs(const string &name) const;
	//! Some function of the expressions gives different results for the same arguments within a query
	bool HasNondeterministic() const;
};

struct JoinSide {
	string column;
	string type;
	bool from_left = false;
	bool from_right = false;
};

struct JoinPredicate {
	string text;
	//! "=", "!=", "<=>", "<", "<=", ">", ">=", "AND", "OR", "Unknown"
	string op;
	//! False when the predicate is not a comparison of two columns; the fields below mean nothing then
	bool binary = false;
	JoinSide left;
	JoinSide right;
	bool types_equal = false;
	bool exact_equality = false;
	bool has_least_supertype = false;
	string least_supertype;
};

//! The keys of a join's right side, once they are all known, filter a read below its left side (a runtime filter).
//! No part of a case file, nor of what a step is to the memo.
struct RuntimeFilterLink {
	//! `origin` of the Read step
	uint64_t read_origin = 0;
	//! The columns of the condition the filter is of, as the left and the right input name them
	string probe_key;
	string build_key;
	//! The share of the left input's rows that the join returns by the estimate of whoever made the plan, at most
	//! 1: what the filter keeps when the statistics know no distinct keys. 1 when there is no estimate.
	double planned_keeps = 1;
};

struct JoinInfo {
	//! "INNER", "LEFT", "RIGHT", "FULL", "CROSS", "COMMA", "PASTE"
	string join_kind;
	//! "ALL", "ANY", "SEMI", "ANTI", "ASOF", "RIGHT_ANY", or empty for a cross join. Also "MARK"
	//! (every left row once, with a column that says whether it has a match) and "SINGLE" (every left row once,
	//! with its only match), both of kind "LEFT". Their sides are never swapped, and the join rule never shuffles
	//! them: a rule of skein's own does, by the keys that keep all that decides about a left row on its node
	//! (SubqueryJoinShuffle).
	string strictness;
	string locality;
	string set_operation;
	bool can_split_left_input = false;
	vector<JoinPredicate> predicates;
	vector<string> residual_filter;
	bool join_any_take_last_row = false;
	vector<string> join_algorithms;
	bool allows_hash_family = true;
	bool has_nondeterministic = false;
	Optional<double> result_rows_estimation;
	ActionsDag dag;
	//! The node of `dag` that each predicate is, and each conjunct of `residual_filter`, in their order. No part
	//! of a case file, which names them in their texts: `has_condition_nodes` is false when a text names no node,
	//! and for a join whose expressions were not written as a dag at all.
	bool has_condition_nodes = false;
	vector<size_t> predicate_nodes;
	vector<size_t> residual_nodes;
	//! The reads below the left input that the keys of the right one filter while the join runs as the statement
	//! has it. Empty for a join whose inputs a rule swapped. Only the cost reads them, and only with
	//! OptimizerContext::runtime_filter_cost.
	vector<RuntimeFilterLink> filter_links;
};

struct ReadInfo {
	string database;
	string table;
	Names all_columns;
	bool shared_storage = false;
	//! Buckets the read splits into when asked for the node count, and for one; absent on a single node
	Optional<uint64_t> buckets_for_parallel_read;
	Optional<uint64_t> buckets_for_replicated_read;
	//! The read is also made on the nodes when it is required on one, with a gather above it.
	//! For the read right below a LIMIT, which asks for one node only, so that no other step asks the read for more.
	bool parallel_for_one_node = false;
	//! The rows are on the nodes already (what a materialized CTE returned there), so that one node reads them
	//! through a gather only: no read on one node. Set with parallel_for_one_node.
	bool no_local_read = false;
	//! The rows are spread over the nodes by these columns, each hashed as the type of the same position (empty: as
	//! they are). What the extension rule DistributedRead reads.
	Names distributed_by;
	Names distributed_hash_types;
	//! Columns the storage keeps the rows in buckets by, and for each what its buckets are (the name of a hash that
	//! no exchange makes, as OptimizerContext::bucket_hashes has it). The nodes can read the rows split by any one
	//! of them, a bucket always on the same node. What the extension rule BucketedRead reads.
	Names bucket_columns;
	Names bucket_hashes;
};

//! An Expression or a Filter
struct ExpressionInfo {
	bool has_nondeterministic = false;
	ActionsDag dag;
	//! Filter only
	string filter_column;
};

struct AggregateFunction {
	//! Output column name
	string column;
	string function;
	vector<string> parameters;
	Names arguments;
	string state_type;
	string result_type;
	//! Bytes of the state: the width of the state column of a partial aggregation
	double size_of_data = 0;
};

struct GroupingSet {
	Names used_keys;
	Names missing_keys;
};

//! An Aggregating or a MergingAggregated
struct AggregationInfo {
	Names keys;
	vector<AggregateFunction> aggregates;
	bool overflow_row = false;
	uint64_t max_rows_to_group_by = 0;
	bool only_merge = false;
	bool final = true;
	vector<GroupingSet> grouping_sets;
	bool bucket_order = false;
	//! The aggregation has an aggregate function without a state to merge, so it is never split into a partial and
	//! a merging half
	bool unsplittable = false;
	//! The aggregation is never put below a join. One that returns a column that is neither a key nor an aggregate
	//! (GROUPING()), or that has a key twice.
	bool no_pushdown = false;
	//! A rule put the aggregation below a join. For whoever reads the chosen plan; no part of what a step is to the
	//! memo.
	bool below_join = false;
	// Aggregating only
	bool group_by_use_nulls = false;
	bool in_order = false;
	bool explicit_sorting_required = false;
	bool using_memory_bound_merging = false;
	// MergingAggregated only
	bool memory_efficient = false;
	bool memory_bound_merging_will_be_used = false;
};

struct SortingInfo {
	//! "Full", "FinishSorting", "PartitionedFinishSorting", "MergingSorted"
	string sort_type = "Full";
	SortDescription sort_description;
	uint64_t limit = 0;
	SortDescription partition_by;
	bool partial_top_n = false;
	bool window_sorting = false;

	bool HasPartitions() const {
		return !partition_by.empty();
	}
};

struct DistinctInfo {
	Names columns;
	bool preliminary = false;
	bool preserves_input_order = false;
	bool deduplication_skipped = false;
	uint64_t max_rows = 0;
	uint64_t max_bytes = 0;
};

struct WindowFunction {
	string column;
	string function;
	Names arguments;
};

struct WindowInfo {
	SortDescription partition_by;
	SortDescription order_by;
	SortDescription full_sort_description;
	string frame;
	bool streams_fan_out = false;
	vector<WindowFunction> functions;
};

struct LimitInfo {
	uint64_t limit = 0;
	uint64_t offset = 0;
};

enum class ExchangeKind : uint8_t { BROADCAST, SHUFFLE, GATHER, SCATTER };

struct ExchangeInfo {
	ExchangeKind kind = ExchangeKind::GATHER;
	uint64_t source_buckets = 1;
	uint64_t result_buckets = 1;
	//! The shuffle columns; empty for gather, broadcast and round-robin scatter
	Names keys;
	//! The type each key is cast to before it is hashed; empty when the keys are hashed as they are
	Names hash_types;
	//! The order a gather merges its sources by
	bool maintains_sort = false;
	SortDescription maintain_sort;
};

enum class StepKind : uint8_t {
	JOIN,
	READ,
	FILTER,
	EXPRESSION,
	AGGREGATING,
	MERGING_AGGREGATED,
	SORTING,
	DISTINCT,
	WINDOW,
	UNION,
	LIMIT,
	OFFSET,
	ROLLUP,
	CUBE,
	INTERSECT_OR_EXCEPT,
	EXCHANGE,
	//! A step no rule looks into
	OTHER
};

const char *StepKindName(StepKind kind);

struct Step {
	StepKind kind = StepKind::OTHER;
	//! The name of the step ("JoinLogical"); only in messages
	string name;
	//! The serialization name ("Join"): with the description, the identity of the step in the memo
	string serialization_name;
	//! The description of the step
	string description;
	vector<Header> input_headers;
	bool has_output_header = false;
	Header output_header;
	//! The step runs on any split of its input: an Expression, a Filter, a preliminary Distinct, a runtime filter build
	bool distribution_passthrough = false;
	//! Where the step comes from, for whoever built the memo: no part of the name, the description, the structural
	//! equality or any hash. A copy keeps it; a step that a rule makes anew has 0. 0 in a replay.
	uint64_t origin = 0;

	// What the step has by its kind; the others stay as constructed
	JoinInfo join;
	ReadInfo read;
	ExpressionInfo expression;
	AggregationInfo aggregation;
	SortingInfo sorting;
	DistinctInfo distinct;
	WindowInfo window;
	//! Union: it may run on all nodes
	bool narrowing_allowed = false;
	LimitInfo limit;
	//! Rollup, Cube
	Names keys;
	//! IntersectOrExcept: "INTERSECT_ALL", "INTERSECT_DISTINCT", "EXCEPT_ALL", "EXCEPT_DISTINCT"
	string set_operator;
	//! IntersectOrExcept: equal rows of two inputs hash alike (the columns of the inputs are of one type at each
	//! position, and none compares by a collation), so the inputs may be split by all their columns. No part of a
	//! case file.
	bool rows_hash_alike = false;
	ExchangeInfo exchange;

	const string &Name() const {
		return serialization_name;
	}
	const string &Description() const {
		return description;
	}
	//! A copy for a rule to change; `origin` goes along
	std::shared_ptr<Step> Clone() const {
		return std::make_shared<Step>(*this);
	}
};

typedef std::shared_ptr<const Step> StepPtr;

//! A step from the `step` object of a case file
Step StepFromJson(const JsonValue &json);
//! An exchange from the name of a physical expression and its `exchange` object
ExchangeInfo ExchangeFromJson(const string &name, const JsonValue &json);
SortDescription SortDescriptionFromJson(const JsonValue &json);
Header HeaderFromJson(const JsonValue &json);

} // namespace cascades
} // namespace skein
