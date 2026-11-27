#include "skein/exec/filter_collector.hpp"

#include "duckdb/common/operator/comparison_operators.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/types/value_map.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"

namespace skein {

using namespace duckdb;

namespace {

//! The rows of the lowest and highest non-NULL value of `vector`; invalid when it has none
template <class T>
void TypedRange(const Vector &vector, optional_idx &low_row, optional_idx &high_row) {
	auto values = vector.Values<T>();
	bool any = false;
	T low {};
	T high {};
	for (auto entry : values) {
		if (!entry.IsValid()) {
			continue;
		}
		const auto &value = entry.GetValue();
		if (!any || LessThan::Operation<T>(value, low)) {
			low = value;
			low_row = entry.GetIndex();
		}
		if (!any || GreaterThan::Operation<T>(value, high)) {
			high = value;
			high_row = entry.GetIndex();
		}
		any = true;
	}
}

//! Of a type without a typed path: by the values themselves
void ValueRange(const Vector &vector, idx_t count, optional_idx &low_row, optional_idx &high_row) {
	Value low;
	Value high;
	for (idx_t i = 0; i < count; i++) {
		auto value = vector.GetValue(i);
		if (value.IsNull()) {
			continue;
		}
		if (!low_row.IsValid() || value < low) {
			low = value;
			low_row = i;
		}
		if (!high_row.IsValid() || value > high) {
			high = value;
			high_row = i;
		}
	}
}

void RangeRows(const Vector &vector, idx_t count, optional_idx &low_row, optional_idx &high_row) {
	switch (vector.GetType().InternalType()) {
	case PhysicalType::BOOL:
		return TypedRange<bool>(vector, low_row, high_row);
	case PhysicalType::INT8:
		return TypedRange<int8_t>(vector, low_row, high_row);
	case PhysicalType::INT16:
		return TypedRange<int16_t>(vector, low_row, high_row);
	case PhysicalType::INT32:
		return TypedRange<int32_t>(vector, low_row, high_row);
	case PhysicalType::INT64:
		return TypedRange<int64_t>(vector, low_row, high_row);
	case PhysicalType::UINT8:
		return TypedRange<uint8_t>(vector, low_row, high_row);
	case PhysicalType::UINT16:
		return TypedRange<uint16_t>(vector, low_row, high_row);
	case PhysicalType::UINT32:
		return TypedRange<uint32_t>(vector, low_row, high_row);
	case PhysicalType::UINT64:
		return TypedRange<uint64_t>(vector, low_row, high_row);
	case PhysicalType::INT128:
		return TypedRange<hugeint_t>(vector, low_row, high_row);
	case PhysicalType::UINT128:
		return TypedRange<uhugeint_t>(vector, low_row, high_row);
	case PhysicalType::FLOAT:
		return TypedRange<float>(vector, low_row, high_row);
	case PhysicalType::DOUBLE:
		return TypedRange<double>(vector, low_row, high_row);
	case PhysicalType::VARCHAR:
		return TypedRange<string_t>(vector, low_row, high_row);
	default:
		return ValueRange(vector, count, low_row, high_row);
	}
}

//! Whether `values` has `value`
bool Contains(const vector<Value> &values, const Value &value) {
	for (auto &kept : values) {
		if (Value::NotDistinctFrom(kept, value)) {
			return true;
		}
	}
	return false;
}

} // namespace

//===--------------------------------------------------------------------===//
// CollectedFilter
//===--------------------------------------------------------------------===//
CollectedFilter CollectedFilter::Empty(idx_t key_count, idx_t max_in) {
	CollectedFilter result;
	result.min.resize(key_count);
	result.max.resize(key_count);
	result.in.resize(key_count);
	result.max_in = max_in;
	return result;
}

void CollectedFilter::Serialize(Serializer &serializer) const {
	serializer.WriteProperty<idx_t>(100, "rows", rows);
	serializer.WriteProperty(101, "min", min);
	serializer.WriteProperty(102, "max", max);
	serializer.WriteProperty(103, "in", in);
	serializer.WriteProperty<bool>(104, "in_overflow", in_overflow);
	serializer.WriteProperty<idx_t>(105, "max_in", max_in);
}

CollectedFilter CollectedFilter::Deserialize(Deserializer &deserializer) {
	CollectedFilter result;
	result.rows = deserializer.ReadProperty<idx_t>(100, "rows");
	result.min = deserializer.ReadProperty<vector<Value>>(101, "min");
	result.max = deserializer.ReadProperty<vector<Value>>(102, "max");
	result.in = deserializer.ReadProperty<vector<vector<Value>>>(103, "in");
	result.in_overflow = deserializer.ReadProperty<bool>(104, "in_overflow");
	result.max_in = deserializer.ReadProperty<idx_t>(105, "max_in");
	if (result.min.size() != result.max.size() || (!result.in_overflow && result.in.size() != result.min.size())) {
		throw InvalidInputException("skein: the values collected for a runtime filter do not match its keys");
	}
	return result;
}

string CollectedFilter::Encode() const {
	MemoryStream stream;
	BinarySerializer serializer(stream);
	serializer.Begin();
	Serialize(serializer);
	serializer.End();
	return string(const_char_ptr_cast(stream.GetData()), stream.GetPosition());
}

CollectedFilter CollectedFilter::Decode(const string &bytes) {
	if (bytes.empty()) {
		throw InvalidInputException("skein: the values collected for a runtime filter are missing");
	}
	// MemoryStream reads only from a mutable buffer.
	string copy = bytes;
	MemoryStream stream(data_ptr_cast(&copy[0]), copy.size());
	BinaryDeserializer deserializer(stream);
	deserializer.Begin();
	auto result = Deserialize(deserializer);
	deserializer.End();
	return result;
}

void CollectedFilter::Merge(const CollectedFilter &other) {
	if (other.min.size() != min.size()) {
		throw InternalException("skein: values collected for runtime filters of different keys are merged");
	}
	max_in = MinValue(max_in, other.max_in);
	for (idx_t c = 0; c < min.size(); c++) {
		if (!other.min[c].IsNull() && (min[c].IsNull() || other.min[c] < min[c])) {
			min[c] = other.min[c];
		}
		if (!other.max[c].IsNull() && (max[c].IsNull() || other.max[c] > max[c])) {
			max[c] = other.max[c];
		}
	}
	rows += other.rows;
	if (!in_overflow && !other.in_overflow) {
		for (idx_t c = 0; c < in.size() && !in_overflow; c++) {
			for (auto &value : other.in[c]) {
				if (Contains(in[c], value)) {
					continue;
				}
				if (in[c].size() >= max_in) {
					in_overflow = true;
					break;
				}
				in[c].push_back(value);
			}
		}
	} else {
		in_overflow = true;
	}
	if (in_overflow) {
		in.clear();
	}
}

void CollectedFilter::Add(DataChunk &chunk, const vector<idx_t> &columns) {
	D_ASSERT(columns.size() == min.size());
	const auto count = chunk.size();
	if (count == 0) {
		return;
	}
	auto part = Empty(columns.size(), max_in);
	part.in_overflow = in_overflow;
	vector<bool> all_valid(count, true);
	for (idx_t c = 0; c < columns.size(); c++) {
		auto &vector = chunk.data[columns[c]];
		auto validity = vector.Validity();
		if (validity.CanHaveNull()) {
			for (idx_t i = 0; i < count; i++) {
				all_valid[i] = all_valid[i] && validity.IsValid(i);
			}
		}
		optional_idx low_row;
		optional_idx high_row;
		RangeRows(vector, count, low_row, high_row);
		if (low_row.IsValid()) {
			part.min[c] = vector.GetValue(low_row.GetIndex());
			part.max[c] = vector.GetValue(high_row.GetIndex());
		}
		if (part.in_overflow) {
			continue;
		}
		value_set_t distinct;
		for (idx_t i = 0; i < count && !part.in_overflow; i++) {
			if (!validity.IsValid(i)) {
				continue;
			}
			if (distinct.insert(vector.GetValue(i)).second && distinct.size() > max_in) {
				part.in_overflow = true;
			}
		}
		if (!part.in_overflow) {
			part.in[c].assign(distinct.begin(), distinct.end());
		}
	}
	if (part.in_overflow) {
		part.in.clear();
	}
	for (auto valid : all_valid) {
		part.rows += valid ? 1 : 0;
	}
	Merge(part);
}

//===--------------------------------------------------------------------===//
// FilterCollector
//===--------------------------------------------------------------------===//
FilterCollector::FilterCollector(shared_ptr<ExchangeOutput> inner_p, vector<RuntimeFilterSpec> filters_p, idx_t max_in)
    : inner(std::move(inner_p)), filters(std::move(filters_p)) {
	for (auto &filter : filters) {
		collected.push_back(CollectedFilter::Empty(filter.columns.size(), max_in));
	}
}

unique_ptr<ChunkConsumerLocal> FilterCollector::MakeLocal() {
	return inner->MakeLocal();
}

ChunkOffer FilterCollector::Offer(DataChunk &chunk, const InterruptState &interrupt,
                                  optional_ptr<ChunkConsumerLocal> local) {
	// (collected apart from the others, then merged: the threads of the stage offer at once)
	vector<CollectedFilter> parts;
	{
		lock_guard<mutex> guard(lock);
		for (auto &entry : collected) {
			auto part = CollectedFilter::Empty(entry.min.size(), entry.max_in);
			part.in_overflow = entry.in_overflow;
			parts.push_back(std::move(part));
		}
	}
	for (idx_t f = 0; f < filters.size(); f++) {
		parts[f].Add(chunk, filters[f].columns);
	}
	auto offer = inner->Offer(chunk, interrupt, local);
	if (offer != ChunkOffer::ACCEPTED) {
		return offer;
	}
	lock_guard<mutex> guard(lock);
	for (idx_t f = 0; f < filters.size(); f++) {
		collected[f].Merge(parts[f]);
	}
	return offer;
}

void FilterCollector::Combine(ChunkConsumerLocal &local) {
	inner->Combine(local);
}

bool FilterCollector::Flush() {
	return inner->Flush();
}

ChunkOffer FilterCollector::TryFlush(const InterruptState &interrupt) {
	return inner->TryFlush(interrupt);
}

void FilterCollector::Finish(WorkerEvent end, std::function<void()> on_done) {
	inner->Finish(std::move(end), std::move(on_done));
}

void FilterCollector::Stop() {
	inner->Stop();
}

bool FilterCollector::Refused(idx_t &bucket, string &error) {
	return inner->Refused(bucket, error);
}

idx_t FilterCollector::RowsOut() const {
	return inner->RowsOut();
}

idx_t FilterCollector::BytesOut() const {
	return inner->BytesOut();
}

string FilterCollector::Collected(idx_t filter) {
	lock_guard<mutex> guard(lock);
	for (idx_t f = 0; f < filters.size(); f++) {
		if (filters[f].id == filter) {
			return collected[f].Encode();
		}
	}
	return string();
}

} // namespace skein
