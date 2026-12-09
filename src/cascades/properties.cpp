// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/cascades/properties.hpp"

#include "skein/cascades/json.hpp"

#include <algorithm>
#include <functional>
#include <numeric>

namespace skein {
namespace cascades {

string DumpSortDescription(const SortDescription &sorting) {
	string result;
	for (auto &column : sorting) {
		if (!result.empty()) {
			result += ", ";
		}
		result += column.column;
		result += column.direction > 0 ? " ASC" : " DESC";
		if (column.with_fill) {
			result += " WITH FILL";
		}
	}
	return result;
}

void ExpressionProperties::SetDisjointStreams(DistributionColumns columns) {
	// The sets are ordered by their whole sorted name lists: one name per set would leave sets that share it in
	// an order that depends on how the caller wrote them. A NameSet is sorted already, so it is its own key.
	vector<size_t> order(columns.size());
	std::iota(order.begin(), order.end(), 0);
	std::sort(order.begin(), order.end(), [&](size_t left, size_t right) { return columns[left] < columns[right]; });

	stream_layout = StreamLayout::DISJOINT;
	stream_disjoint_columns.clear();
	stream_disjoint_columns.reserve(columns.size());
	for (size_t i : order) {
		stream_disjoint_columns.push_back(std::move(columns[i]));
	}
}

bool ExpressionProperties::IsStreamLayoutSatisfiedBy(const ExpressionProperties &required,
                                                     const ExpressionProperties &existing) {
	if (required.stream_layout == StreamLayout::UNKNOWN) {
		return true;
	}
	// One stream keeps every group of equal rows whole.
	if (existing.stream_layout == StreamLayout::SINGLE) {
		return true;
	}
	if (required.stream_layout == StreamLayout::SINGLE || existing.stream_layout != StreamLayout::DISJOINT) {
		return false;
	}
	// Streams disjoint on the existing columns meet the requirement when every existing set matches one of the
	// required sets: rows equal on the required columns are then equal on the existing ones.
	for (auto &existing_column : existing.stream_disjoint_columns) {
		bool found = false;
		for (auto &required_column : required.stream_disjoint_columns) {
			for (auto &name : existing_column) {
				if (required_column.count(name)) {
					found = true;
					break;
				}
			}
			if (found) {
				break;
			}
		}
		if (!found) {
			return false;
		}
	}
	return true;
}

bool ExpressionProperties::IsSortingSatisfiedBy(const SortDescription &required, const SortDescription &existing) {
	// A required sorting is met by a sorting that it is a prefix of
	if (required.size() > existing.size()) {
		return false;
	}
	for (size_t i = 0; i < required.size(); i++) {
		if (required[i] != existing[i]) {
			return false;
		}
	}
	return true;
}

bool ExpressionProperties::IsDistributionSatisfiedBy(const DistributionDescription &required,
                                                     const DistributionDescription &existing) {
	if (required.node_count != existing.node_count) {
		return false;
	}
	if (required.is_replicated != existing.is_replicated) {
		return false;
	}
	if (required.without_enforcer && !existing.without_enforcer) {
		return false;
	}
	// No required columns: any distribution of that shape will do
	if (required.columns.empty()) {
		return true;
	}
	if (required.columns.size() != existing.columns.size()) {
		return false;
	}
	// The hash chains the keys in order and may cast them first, so the match is by position and the hash types
	// must agree
	if (required.hash_type_names != existing.hash_type_names) {
		return false;
	}
	for (size_t i = 0; i < required.columns.size(); i++) {
		bool found = false;
		for (auto &equivalent_column : required.columns[i]) {
			if (existing.columns[i].count(equivalent_column)) {
				found = true;
				break;
			}
		}
		if (!found) {
			return false;
		}
	}
	return true;
}

bool ExpressionProperties::IsSatisfiedBy(const ExpressionProperties &existing) const {
	return IsSortingSatisfiedBy(sorting, existing.sorting) &&
	       IsDistributionSatisfiedBy(distribution, existing.distribution) && IsStreamLayoutSatisfiedBy(*this, existing);
}

namespace {

//! Column sets as fmt prints a vector of sets of strings, joined by ",": {"a", "b"},{"c"}
string DumpColumns(const DistributionColumns &columns) {
	string result;
	for (size_t i = 0; i < columns.size(); i++) {
		if (i > 0) {
			result += ",";
		}
		result += "{";
		bool first = true;
		for (auto &name : columns[i]) {
			if (!first) {
				result += ", ";
			}
			first = false;
			result += JsonQuote(name);
		}
		result += "}";
	}
	return result;
}

} // namespace

string ExpressionProperties::Dump() const {
	string result = "{[" + DumpSortDescription(sorting) + "], {";
	result += std::to_string(distribution.node_count) + " nodes, ";
	result += distribution.is_replicated ? "replicated" : "not replicated";
	result += ", " + DumpColumns(distribution.columns);
	if (distribution.without_enforcer) {
		result += ", without enforcer";
	}
	if (stream_layout == StreamLayout::SINGLE) {
		result += ", single stream";
	} else if (stream_layout == StreamLayout::DISJOINT) {
		result += ", streams disjoint on " + DumpColumns(stream_disjoint_columns);
	}
	result += "}}";
	return result;
}

void HashCombine(size_t &seed, size_t value) {
	seed ^= value + 0x9e3779b9 + (seed << 6) + (seed >> 2);
}

size_t ExpressionPropertiesHash::operator()(const ExpressionProperties &properties) const {
	std::hash<string> hash_string;
	size_t h = std::hash<size_t>()(properties.distribution.node_count);
	HashCombine(h, properties.distribution.is_replicated ? 1 : 0);
	HashCombine(h, properties.distribution.without_enforcer ? 1 : 0);
	for (auto &column_set : properties.distribution.columns) {
		size_t set_hash = 0;
		for (auto &name : column_set) {
			set_hash += hash_string(name);
		}
		HashCombine(h, set_hash);
	}
	for (auto &type_name : properties.distribution.hash_type_names) {
		HashCombine(h, hash_string(type_name));
	}
	HashCombine(h, static_cast<size_t>(properties.stream_layout));
	HashCombine(h, properties.sorting_for_window ? 1 : 0);
	for (auto &column_set : properties.stream_disjoint_columns) {
		size_t set_hash = 0;
		for (auto &name : column_set) {
			set_hash += hash_string(name);
		}
		HashCombine(h, set_hash);
	}
	// Exactly the fields that SortColumn::operator== compares
	for (auto &column : properties.sorting) {
		HashCombine(h, hash_string(column.column));
		HashCombine(h, std::hash<int>()(column.direction));
		HashCombine(h, std::hash<int>()(column.nulls_direction));
		if (column.has_collation) {
			HashCombine(h, hash_string(column.collation));
		}
	}
	return h;
}

size_t RulePropertiesKeyHash::operator()(const RulePropertiesKey &key) const {
	size_t h = std::hash<const void *>()(key.rule);
	HashCombine(h, ExpressionPropertiesHash()(key.properties));
	return h;
}

namespace {

DistributionColumns ColumnSetsFromJson(const JsonValue &json) {
	DistributionColumns result;
	for (auto &set_json : json.AsArray()) {
		NameSet names;
		for (auto &name : set_json.AsArray()) {
			names.insert(name.AsString());
		}
		result.push_back(std::move(names));
	}
	return result;
}

} // namespace

ExpressionProperties PropertiesFromJson(const JsonValue &json) {
	ExpressionProperties result;
	result.sorting = SortDescriptionFromJson(json.At("sorting"));
	auto &distribution = json.At("distribution");
	result.distribution.node_count = static_cast<size_t>(distribution.At("node_count").AsUInt64());
	result.distribution.is_replicated = distribution.At("replicated").AsBool();
	result.distribution.columns = ColumnSetsFromJson(distribution.At("columns"));
	for (auto &type_name : distribution.At("hash_types").AsArray()) {
		result.distribution.hash_type_names.push_back(type_name.AsString());
	}
	result.distribution.without_enforcer = distribution.At("without_enforcer").AsBool();
	auto &layout = json.At("stream_layout").AsString();
	if (layout == "single") {
		result.stream_layout = StreamLayout::SINGLE;
	} else if (layout == "disjoint") {
		result.stream_layout = StreamLayout::DISJOINT;
	} else if (layout != "unknown") {
		throw Error(ErrorKind::BAD_ARGUMENTS, "unknown stream layout '" + layout + "'");
	}
	// (not through SetDisjointStreams: the document has the order that the memo had)
	result.stream_disjoint_columns = ColumnSetsFromJson(json.At("stream_disjoint_columns"));
	result.sorting_for_window = json.At("sorting_for_window").AsBool();
	return result;
}

} // namespace cascades
} // namespace skein
