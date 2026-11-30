#include "skein/exec/late_filter.hpp"

#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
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

bool LateFilterSlot::Newer(idx_t seen, idx_t &version_out, shared_ptr<const TableFilterSet> &filters_out) const {
	bool has_merged;
	bool has_bound;
	return Newer(seen, version_out, filters_out, has_merged, has_bound);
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
	MemoryStream stream;
	BinarySerializer serializer(stream);
	serializer.Begin();
	serializer.WriteProperty(100, "bound", value);
	serializer.End();
	return string(const_char_ptr_cast(stream.GetData()), stream.GetPosition());
}

Value DecodeTopNBound(const string &bytes) {
	if (bytes.empty()) {
		throw InvalidInputException("skein: the bound of a top-n is missing");
	}
	// MemoryStream reads only from a mutable buffer.
	string copy = bytes;
	MemoryStream stream(data_ptr_cast(&copy[0]), copy.size());
	BinaryDeserializer deserializer(stream);
	deserializer.Begin();
	auto value = deserializer.ReadProperty<Value>(100, "bound");
	deserializer.End();
	return value;
}

} // namespace skein
