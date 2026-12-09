// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#pragma once

#include "skein/cascades/ir.hpp"

namespace skein {
namespace cascades {

class JsonValue;

//! A list of columns, each with all the names that equality predicates make equal to it
typedef vector<NameSet> DistributionColumns;

struct DistributionDescription {
	//! The columns the data is distributed by
	DistributionColumns columns;
	//! The type each key is cast to before hashing (parallel to `columns`; empty when the keys are hashed as they are)
	Names hash_type_names;
	//! Every node has all the data
	bool is_replicated = false;
	//! Nodes the data is spread over
	size_t node_count = 1;
	//! In a requirement: the input must have this distribution already, the distribution enforcer must not add an
	//! exchange for it. In the properties of an expression: it has its distribution without such an exchange.
	//! Only a requirement with distribution columns can have it.
	bool without_enforcer = false;

	bool operator==(const DistributionDescription &other) const {
		return columns == other.columns && hash_type_names == other.hash_type_names &&
		       is_replicated == other.is_replicated && node_count == other.node_count &&
		       without_enforcer == other.without_enforcer;
	}
};

//! How the streams of one node relate to each other. `sorting` describes each single stream.
enum class StreamLayout : uint8_t {
	//! Several streams with no relation
	UNKNOWN,
	//! One stream per node
	SINGLE,
	//! Streams disjoint on `stream_disjoint_columns`: rows equal on them share a stream
	DISJOINT
};

struct ExpressionProperties {
	SortDescription sorting;
	DistributionDescription distribution;
	StreamLayout stream_layout = StreamLayout::UNKNOWN;
	//! Not empty exactly for DISJOINT; set by `SetDisjointStreams`
	DistributionColumns stream_disjoint_columns;
	//! The sorting is required by a window. Passed along with a required sorting; no part of `IsSatisfiedBy`.
	bool sorting_for_window = false;

	//! Marks the streams disjoint on the columns (sets that are not empty), and orders the sets, so that equal
	//! layouts compare and hash equal
	void SetDisjointStreams(DistributionColumns columns);

	bool operator==(const ExpressionProperties &other) const {
		return sorting == other.sorting && distribution == other.distribution && stream_layout == other.stream_layout &&
		       stream_disjoint_columns == other.stream_disjoint_columns &&
		       sorting_for_window == other.sorting_for_window;
	}
	bool operator!=(const ExpressionProperties &other) const {
		return !(*this == other);
	}

	//! Whether these, as a requirement, are met by the properties of an expression
	bool IsSatisfiedBy(const ExpressionProperties &existing) const;

	static bool IsSortingSatisfiedBy(const SortDescription &required, const SortDescription &existing);
	static bool IsDistributionSatisfiedBy(const DistributionDescription &required,
	                                      const DistributionDescription &existing);
	static bool IsStreamLayoutSatisfiedBy(const ExpressionProperties &required, const ExpressionProperties &existing);

	//! "{[a ASC], {4 nodes, not replicated, {"a", "b"}, single stream}}", with the names of a set in order
	string Dump() const;
};

//! Consistent with operator==
struct ExpressionPropertiesHash {
	size_t operator()(const ExpressionProperties &properties) const;
};

//! Which (rule, required properties) pairs an expression has seen
struct RulePropertiesKey {
	//! The address of the rule, which lives as long as the optimizer
	const void *rule = nullptr;
	ExpressionProperties properties;

	bool operator==(const RulePropertiesKey &other) const {
		return rule == other.rule && properties == other.properties;
	}
};

struct RulePropertiesKeyHash {
	size_t operator()(const RulePropertiesKey &key) const;
};

//! As boost::hash_combine
void HashCombine(size_t &seed, size_t value);

//! The `required` and `properties` objects of the case files (test/cascades/FORMAT.md)
ExpressionProperties PropertiesFromJson(const JsonValue &json);

} // namespace cascades
} // namespace skein
