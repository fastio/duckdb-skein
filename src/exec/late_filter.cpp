// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/exec/late_filter.hpp"

#include "skein/contracts/binary_codec.hpp"

#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"

namespace skein {

using namespace duckdb;

namespace {

void PushFilters(TableFilterSet &into, const TableFilterSet &added) {
	for (auto &entry : added) {
		into.PushFilter(entry.GetIndex(), ExpressionFilter::GetExpressionFilter(entry.Filter(), "skein").Copy());
	}
}

} // namespace

LateFilterSlot::LateFilterSlot(idx_t scan_table_index_p) : scan_table_index(scan_table_index_p) {
}

void LateFilterSlot::Merge(const TableFilterSet &added) {
	if (!added.HasFilters()) {
		return;
	}
	lock_guard<mutex> guard(lock);
	if (!merged) {
		merged = make_uniq<TableFilterSet>();
	}
	PushFilters(*merged, added);
	Combine();
}

void LateFilterSlot::Bound(const TableFilterSet &added) {
	if (!added.HasFilters()) {
		return;
	}
	lock_guard<mutex> guard(lock);
	bound = make_uniq<TableFilterSet>();
	PushFilters(*bound, added);
	Combine();
}

void LateFilterSlot::Combine() {
	auto combined = make_uniq<TableFilterSet>();
	if (merged) {
		PushFilters(*combined, *merged);
	}
	if (bound) {
		PushFilters(*combined, *bound);
	}
	filters = shared_ptr<const TableFilterSet>(std::move(combined));
	version++;
}

bool LateFilterSlot::Newer(idx_t seen, idx_t &version_out, shared_ptr<const TableFilterSet> &filters_out,
                           bool &has_merged, bool &has_bound) const {
	lock_guard<mutex> guard(lock);
	if (version <= seen) {
		return false;
	}
	version_out = version;
	filters_out = filters;
	has_merged = merged != nullptr;
	has_bound = bound != nullptr;
	return true;
}

bool TopNBound(const DynamicFilterData &data, Value &value) {
	if (!data.initialized) {
		return false;
	}
	annotated_shared_lock<annotated_shared_mutex> guard(data.lock);
	if (!data.initialized || data.constant.IsNull()) {
		return false;
	}
	value = data.constant;
	return true;
}

string EncodeTopNBound(const Value &value) {
	return EncodeBinary([&](Serializer &serializer) { serializer.WriteProperty(100, "bound", value); });
}

Value DecodeTopNBound(const string &bytes) {
	if (bytes.empty()) {
		throw InvalidInputException("skein: the bound of a top-n is missing");
	}
	return DecodeBinary(bytes, [](Deserializer &deserializer) { return deserializer.ReadProperty<Value>(100, "bound"); });
}

} // namespace skein
