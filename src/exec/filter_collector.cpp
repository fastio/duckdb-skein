#include "skein/exec/filter_collector.hpp"

#include "duckdb/common/operator/comparison_operators.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/types/value_map.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"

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

//! The hashes of the first `count` values of `values`, as a bloom filter takes them
Vector HashesOf(const Vector &values, idx_t count) {
	Vector hashes(LogicalType::HASH, MaxValue<idx_t>(count, STANDARD_VECTOR_SIZE));
	VectorOperations::Hash(values, hashes, count);
	return hashes;
}

void InsertValues(SkeinBloom &bloom, const value_set_t &values) {
	if (values.empty()) {
		return;
	}
	Vector batch(values.begin()->type(), STANDARD_VECTOR_SIZE);
	idx_t count = 0;
	for (auto &value : values) {
		batch.SetValue(count++, value);
		if (count == STANDARD_VECTOR_SIZE) {
			bloom.Insert(HashesOf(batch, count), count);
			count = 0;
		}
	}
	if (count > 0) {
		bloom.Insert(HashesOf(batch, count), count);
	}
}

//! Whether `rows` rows are more keys than a bloom filter of `bytes` bytes tells apart from others
bool BloomOverflows(idx_t rows, idx_t bytes) {
	return rows > bytes * 4;
}

} // namespace

//===--------------------------------------------------------------------===//
// CollectedFilter
//===--------------------------------------------------------------------===//
CollectedFilter::CollectedFilter(const CollectedFilter &other) {
	*this = other;
}

CollectedFilter &CollectedFilter::operator=(const CollectedFilter &other) {
	if (this == &other) {
		return *this;
	}
	rows = other.rows;
	min = other.min;
	max = other.max;
	in = other.in;
	in_overflow = other.in_overflow;
	max_in = other.max_in;
	bloom.clear();
	for (auto &column : other.bloom) {
		bloom.push_back(make_uniq<SkeinBloom>(*column));
	}
	bloom_overflow = other.bloom_overflow;
	bloom_bytes = other.bloom_bytes;
	return *this;
}

CollectedFilter CollectedFilter::Empty(idx_t key_count, idx_t max_in, idx_t bloom_bytes) {
	CollectedFilter result;
	result.min.resize(key_count);
	result.max.resize(key_count);
	result.in.resize(key_count);
	result.max_in = max_in;
	result.bloom_bytes = bloom_bytes;
	return result;
}

void CollectedFilter::BloomOfValues() {
	D_ASSERT(bloom.empty() && in.size() == min.size());
	for (idx_t c = 0; c < in.size(); c++) {
		bloom.push_back(make_uniq<SkeinBloom>(bloom_bytes));
		InsertValues(*bloom.back(), in[c]);
	}
}

void CollectedFilter::Serialize(Serializer &serializer) const {
	serializer.WriteProperty<idx_t>(100, "rows", rows);
	serializer.WriteProperty(101, "min", min);
	serializer.WriteProperty(102, "max", max);
	vector<vector<Value>> values;
	for (auto &column : in) {
		values.emplace_back(column.begin(), column.end());
	}
	serializer.WriteProperty(103, "in", values);
	serializer.WriteProperty<bool>(104, "in_overflow", in_overflow);
	serializer.WriteProperty<idx_t>(105, "max_in", max_in);
	serializer.WriteList(106, "bloom", bloom.size(), [&](Serializer::List &list, idx_t i) {
		list.WriteObject([&](Serializer &object) { bloom[i]->Serialize(object); });
	});
	serializer.WritePropertyWithDefault<bool>(107, "bloom_overflow", bloom_overflow, false);
	serializer.WritePropertyWithDefault<idx_t>(108, "bloom_bytes", bloom_bytes, 0);
}

CollectedFilter CollectedFilter::Deserialize(Deserializer &deserializer) {
	CollectedFilter result;
	result.rows = deserializer.ReadProperty<idx_t>(100, "rows");
	result.min = deserializer.ReadProperty<vector<Value>>(101, "min");
	result.max = deserializer.ReadProperty<vector<Value>>(102, "max");
	auto values = deserializer.ReadProperty<vector<vector<Value>>>(103, "in");
	for (auto &column : values) {
		result.in.emplace_back(column.begin(), column.end());
	}
	result.in_overflow = deserializer.ReadProperty<bool>(104, "in_overflow");
	result.max_in = deserializer.ReadProperty<idx_t>(105, "max_in");
	deserializer.ReadList(106, "bloom", [&](Deserializer::List &list, idx_t) {
		list.ReadObject([&](Deserializer &object) {
			result.bloom.push_back(make_uniq<SkeinBloom>(SkeinBloom::Deserialize(object)));
		});
	});
	result.bloom_overflow = deserializer.ReadPropertyWithExplicitDefault<bool>(107, "bloom_overflow", false);
	result.bloom_bytes = deserializer.ReadPropertyWithExplicitDefault<idx_t>(108, "bloom_bytes", 0);
	if (result.min.size() != result.max.size() || (!result.in_overflow && result.in.size() != result.min.size())) {
		throw InvalidInputException("skein: the values collected for a runtime filter do not match its keys");
	}
	if (!result.bloom.empty() && (result.bloom.size() != result.min.size() || !result.in_overflow)) {
		throw InvalidInputException("skein: the bloom filters collected for a runtime filter do not match its keys");
	}
	for (auto &column : result.bloom) {
		if (column->Bytes() != result.bloom_bytes) {
			throw InvalidInputException("skein: a bloom filter collected for a runtime filter is not of its size");
		}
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
	if (other.min.size() != min.size() || other.bloom_bytes != bloom_bytes) {
		throw InternalException("skein: values collected for runtime filters of different keys are merged");
	}
	const bool overflowed = in_overflow;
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
			auto &values = in[c];
			in_overflow = values.size() > max_in;
			for (auto it = other.in[c].begin(); it != other.in[c].end() && !in_overflow; ++it) {
				in_overflow = values.insert(*it).second && values.size() > max_in;
			}
		}
	} else {
		in_overflow = true;
	}
	// (without bloom filters, as a task keeps its values apart from them, there is nothing to give up)
	bloom_overflow = bloom_overflow || other.bloom_overflow || (bloom_bytes > 0 && BloomOverflows(rows, bloom_bytes));
	if (bloom_bytes > 0 && in_overflow && !bloom_overflow) {
		// (the values of a side whose values did not overflow stand for its bloom filters, which it does not have)
		if (bloom.empty()) {
			if (overflowed) {
				bloom_overflow = true;
			} else {
				BloomOfValues();
			}
		}
		if (!bloom_overflow && !other.bloom.empty()) {
			for (idx_t c = 0; c < bloom.size(); c++) {
				bloom[c]->Or(*other.bloom[c]);
			}
		} else if (!bloom_overflow && !other.in_overflow) {
			for (idx_t c = 0; c < bloom.size(); c++) {
				InsertValues(*bloom[c], other.in[c]);
			}
		} else {
			bloom_overflow = true;
		}
	}
	if (bloom_overflow) {
		bloom.clear();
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
	auto part = Empty(columns.size(), max_in, bloom_bytes);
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
			part.in[c] = std::move(distinct);
		}
	}
	if (part.in_overflow) {
		part.in.clear();
	}
	for (auto valid : all_valid) {
		part.rows += valid ? 1 : 0;
	}
	if (bloom_bytes > 0 && part.in_overflow && !bloom_overflow && !BloomOverflows(part.rows, bloom_bytes)) {
		for (auto column : columns) {
			part.bloom.push_back(make_uniq<SkeinBloom>(bloom_bytes));
			part.bloom.back()->Insert(HashesOf(chunk.data[column], count), count);
		}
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
		vector<unique_ptr<SkeinBloom>> columns;
		if (filter.bloom_bytes > 0) {
			for (idx_t c = 0; c < filter.columns.size(); c++) {
				columns.push_back(make_uniq<SkeinBloom>(filter.bloom_bytes));
			}
		}
		blooms.push_back(std::move(columns));
		blooms_given_up.push_back(false);
	}
}

unique_ptr<ChunkConsumerLocal> FilterCollector::MakeLocal() {
	return inner->MakeLocal();
}

ChunkOffer FilterCollector::Offer(DataChunk &chunk, const InterruptState &interrupt,
                                  optional_ptr<ChunkConsumerLocal> local) {
	// (collected apart from the others, then merged: the threads of the stage offer at once)
	vector<CollectedFilter> parts;
	vector<bool> hashed;
	{
		lock_guard<mutex> guard(lock);
		for (idx_t f = 0; f < collected.size(); f++) {
			auto &entry = collected[f];
			auto part = CollectedFilter::Empty(entry.min.size(), entry.max_in);
			part.in_overflow = entry.in_overflow;
			parts.push_back(std::move(part));
			hashed.push_back(!blooms[f].empty());
		}
	}
	const auto count = chunk.size();
	// per filter, the hashes of each of its key columns, while it keeps bloom filters
	vector<vector<Vector>> hashes(filters.size());
	for (idx_t f = 0; f < filters.size(); f++) {
		parts[f].Add(chunk, filters[f].columns);
		if (!hashed[f]) {
			continue;
		}
		for (auto column : filters[f].columns) {
			hashes[f].emplace_back(LogicalType::HASH, MaxValue<idx_t>(count, STANDARD_VECTOR_SIZE));
			VectorOperations::Hash(chunk.data[column], hashes[f].back(), count);
		}
	}
	auto offer = inner->Offer(chunk, interrupt, local);
	if (offer != ChunkOffer::ACCEPTED) {
		return offer;
	}
	lock_guard<mutex> guard(lock);
	for (idx_t f = 0; f < filters.size(); f++) {
		collected[f].Merge(parts[f]);
		auto &columns = blooms[f];
		if (columns.empty() || hashes[f].empty()) {
			continue;
		}
		if (BloomOverflows(collected[f].rows, filters[f].bloom_bytes)) {
			columns.clear();
			blooms_given_up[f] = true;
			continue;
		}
		for (idx_t c = 0; c < columns.size(); c++) {
			columns[c]->Insert(hashes[f][c], count);
		}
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

ChunkOffer FilterCollector::Deliver(const InterruptState &interrupt) {
	return inner->Deliver(interrupt);
}

idx_t FilterCollector::RefusedOutput() const {
	return inner->RefusedOutput();
}

idx_t FilterCollector::SpillBytes() const {
	return inner->SpillBytes();
}

idx_t FilterCollector::HeldBytes() const {
	return inner->HeldBytes();
}

string FilterCollector::Collected(idx_t filter) {
	lock_guard<mutex> guard(lock);
	for (idx_t f = 0; f < filters.size(); f++) {
		if (filters[f].id != filter) {
			continue;
		}
		auto result = collected[f];
		result.bloom_bytes = filters[f].bloom_bytes;
		// (while the values did not overflow, they stand for the bloom filters)
		if (result.bloom_bytes > 0 && result.in_overflow) {
			result.bloom_overflow = blooms_given_up[f];
			for (auto &column : blooms[f]) {
				result.bloom.push_back(make_uniq<SkeinBloom>(*column));
			}
		}
		return result.Encode();
	}
	return string();
}

} // namespace skein
