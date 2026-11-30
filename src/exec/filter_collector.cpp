// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/exec/filter_collector.hpp"

#include "skein/contracts/binary_codec.hpp"

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/operator/comparison_operators.hpp"
#include "duckdb/common/string_map_set.hpp"
#include "duckdb/common/types/value_map.hpp"
#include "duckdb/common/unordered_map.hpp"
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

//! The distinct non-NULL values of `vector`, into `distinct`; false once they are more than `max_in`. Keyed by
//! the physical value, whose equality is that of the Value of each of these types: a Value is made only of the first
//! row of each distinct key, where one per row would be most of the work of a chunk of few keys.
template <class T, class HASH = std::hash<T>, class EQUAL = std::equal_to<T>>
bool TypedDistinct(const Vector &vector, idx_t max_in, value_set_t &distinct) {
	unordered_map<T, idx_t, HASH, EQUAL> first_rows;
	for (auto entry : vector.Values<T>()) {
		if (!entry.IsValid()) {
			continue;
		}
		if (first_rows.emplace(entry.GetValue(), entry.GetIndex()).second && first_rows.size() > max_in) {
			return false;
		}
	}
	for (auto &first : first_rows) {
		distinct.insert(vector.GetValue(first.second));
	}
	return true;
}

//! Of a type without a typed path (floating point, whose NaN and -0.0 a Value compares in its own way, nested and
//! others): by the values themselves
bool ValueDistinct(const Vector &vector, idx_t count, idx_t max_in, value_set_t &distinct) {
	auto validity = vector.Validity();
	for (idx_t i = 0; i < count; i++) {
		if (!validity.IsValid(i)) {
			continue;
		}
		if (distinct.insert(vector.GetValue(i)).second && distinct.size() > max_in) {
			return false;
		}
	}
	return true;
}

bool DistinctValues(const Vector &vector, idx_t count, idx_t max_in, value_set_t &distinct) {
	switch (vector.GetType().InternalType()) {
	case PhysicalType::BOOL:
		return TypedDistinct<bool>(vector, max_in, distinct);
	case PhysicalType::INT8:
		return TypedDistinct<int8_t>(vector, max_in, distinct);
	case PhysicalType::INT16:
		return TypedDistinct<int16_t>(vector, max_in, distinct);
	case PhysicalType::INT32:
		return TypedDistinct<int32_t>(vector, max_in, distinct);
	case PhysicalType::INT64:
		return TypedDistinct<int64_t>(vector, max_in, distinct);
	case PhysicalType::UINT8:
		return TypedDistinct<uint8_t>(vector, max_in, distinct);
	case PhysicalType::UINT16:
		return TypedDistinct<uint16_t>(vector, max_in, distinct);
	case PhysicalType::UINT32:
		return TypedDistinct<uint32_t>(vector, max_in, distinct);
	case PhysicalType::UINT64:
		return TypedDistinct<uint64_t>(vector, max_in, distinct);
	case PhysicalType::VARCHAR:
		// (byte for byte, as Value::NotDistinctFrom compares strings and blobs)
		return TypedDistinct<string_t, StringHash, StringEquality>(vector, max_in, distinct);
	default:
		return ValueDistinct(vector, count, max_in, distinct);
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

} // namespace

//===--------------------------------------------------------------------===//
// CollectedFilter
//===--------------------------------------------------------------------===//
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
		bloom.push_back(make_shared_ptr<SkeinBloom>(bloom_bytes));
		InsertValues(*bloom.back(), in[c]);
	}
}

void CollectedFilter::OwnBlooms() {
	for (auto &column : bloom) {
		// (a filter held by this collection only cannot be shared meanwhile: another reference is made of one that
		// exists. One that is shared can stop being so meanwhile, and is copied once more than needed then. A
		// collection is written by one thread at a time; those that share its filters read them only)
		if (column.use_count() > 1) {
			column = make_shared_ptr<SkeinBloom>(*column);
		} else {
			// (the reads of the last other holder, which released it, come before the writes here)
			std::atomic_thread_fence(std::memory_order_acquire);
		}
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
			result.bloom.push_back(make_shared_ptr<SkeinBloom>(SkeinBloom::Deserialize(object)));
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
	return EncodeBinary([&](Serializer &serializer) { Serialize(serializer); });
}

CollectedFilter CollectedFilter::Decode(const string &bytes) {
	if (bytes.empty()) {
		throw InvalidInputException("skein: the values collected for a runtime filter are missing");
	}
	return DecodeBinary(bytes, [](Deserializer &deserializer) { return Deserialize(deserializer); });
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
	// (not by the rows: a key that repeats sets no more bits. What the bloom filters hold is seen once they are
	// merged, below)
	bloom_overflow = bloom_overflow || other.bloom_overflow;
	if (bloom_bytes > 0 && in_overflow && !bloom_overflow) {
		// (the values of a side whose values did not overflow stand for its bloom filters, which it does not have)
		if (bloom.empty()) {
			if (overflowed) {
				bloom_overflow = true;
			} else {
				BloomOfValues();
			}
		}
		if (!bloom_overflow && (!other.bloom.empty() || !other.in_overflow)) {
			OwnBlooms();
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
		for (idx_t c = 0; c < bloom.size() && !bloom_overflow; c++) {
			bloom_overflow = SkeinBloom::TooFull(bloom[c]->SetBits(), bloom_bytes);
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
	vector<VectorValidityIterator> validity;
	validity.reserve(columns.size());
	bool any_null = false;
	for (idx_t c = 0; c < columns.size(); c++) {
		auto &vector = chunk.data[columns[c]];
		validity.push_back(vector.Validity());
		any_null = any_null || validity.back().CanHaveNull();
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
		if (DistinctValues(vector, count, max_in, distinct)) {
			part.in[c] = std::move(distinct);
		} else {
			part.in_overflow = true;
		}
	}
	if (part.in_overflow) {
		part.in.clear();
	}
	if (!any_null) {
		part.rows = count;
	} else {
		for (idx_t i = 0; i < count; i++) {
			bool all_valid = true;
			for (auto &column : validity) {
				all_valid = all_valid && column.IsValid(i);
			}
			part.rows += all_valid ? 1 : 0;
		}
	}
	// (a part has no bloom filters: when its values overflowed, Merge gives up those of this collection, which do not
	// hold its rows)
	Merge(part);
}

//===--------------------------------------------------------------------===//
// FilterCollector
//===--------------------------------------------------------------------===//
FilterCollector::FilterCollector(shared_ptr<ExchangeOutput> inner_p, vector<RuntimeFilterSpec> filters_p, idx_t max_in_p)
    : inner(std::move(inner_p)), filters(std::move(filters_p)), max_in(max_in_p) {
	for (auto &filter : filters) {
		Collecting entry;
		entry.values = CollectedFilter::Empty(filter.columns.size(), max_in);
		if (filter.bloom_bytes > 0) {
			for (idx_t c = 0; c < filter.columns.size(); c++) {
				entry.blooms.push_back(make_shared_ptr<SkeinBloom>(filter.bloom_bytes));
			}
			entry.set_bits.resize(filter.columns.size(), 0);
		}
		collecting.push_back(std::move(entry));
	}
}

unique_ptr<ChunkConsumerLocal> FilterCollector::MakeLocal() {
	return inner->MakeLocal();
}

ChunkOffer FilterCollector::Offer(DataChunk &chunk, const InterruptState &interrupt,
                                  optional_ptr<ChunkConsumerLocal> local) {
	// Collected once the inner output took the chunk: one it holds back (BLOCKED) is offered again, and what had been
	// collected of it would have been thrown away. The outputs copy what they take and leave `chunk` as it is.
	auto offer = inner->Offer(chunk, interrupt, local);
	if (offer == ChunkOffer::ACCEPTED && chunk.size() > 0) {
		Collect(chunk);
	}
	return offer;
}

void FilterCollector::Collect(DataChunk &chunk) {
	const auto count = chunk.size();
	// (what the work on the rows needs of what is shared; the bloom filters stay alive for it when they are given up
	// meanwhile)
	vector<bool> overflowed(filters.size());
	vector<vector<shared_ptr<SkeinBloom>>> blooms(filters.size());
	{
		lock_guard<mutex> guard(lock);
		for (idx_t f = 0; f < filters.size(); f++) {
			overflowed[f] = collecting[f].values.in_overflow;
			blooms[f] = collecting[f].blooms;
		}
	}
	vector<CollectedFilter> parts;
	parts.reserve(filters.size());
	// per filter and key column, the bits this chunk set in its bloom filter
	vector<vector<idx_t>> set_bits(filters.size());
	unique_ptr<Vector> hashes;
	for (idx_t f = 0; f < filters.size(); f++) {
		auto part = CollectedFilter::Empty(filters[f].columns.size(), max_in);
		part.in_overflow = overflowed[f];
		part.Add(chunk, filters[f].columns);
		parts.push_back(std::move(part));
		for (idx_t c = 0; c < blooms[f].size(); c++) {
			if (!hashes) {
				hashes = make_uniq<Vector>(LogicalType::HASH, MaxValue<idx_t>(count, STANDARD_VECTOR_SIZE));
			}
			auto &keys = chunk.data[filters[f].columns[c]];
			VectorOperations::Hash(keys, *hashes, count);
			// (NULL matches no key: it is not added)
			set_bits[f].push_back(blooms[f][c]->InsertConcurrent(*hashes, keys.Validity(), count));
		}
	}
	lock_guard<mutex> guard(lock);
	for (idx_t f = 0; f < filters.size(); f++) {
		auto &entry = collecting[f];
		entry.values.Merge(parts[f]);
		if (entry.blooms.empty() || set_bits[f].empty()) {
			// (none, or given up meanwhile)
			continue;
		}
		bool too_full = false;
		for (idx_t c = 0; c < entry.blooms.size(); c++) {
			entry.set_bits[c] += set_bits[f][c];
			too_full = too_full || SkeinBloom::TooFull(entry.set_bits[c], filters[f].bloom_bytes);
		}
		if (too_full) {
			// (what the initiator would leave out costs nothing more to collect or to send)
			entry.blooms.clear();
			entry.set_bits.clear();
			entry.given_up = true;
		}
	}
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
		auto &entry = collecting[f];
		auto result = entry.values;
		// (the values are collected without bloom filters, which have nothing to give up: whether they were is said
		// by the bloom filters themselves only)
		D_ASSERT(!result.bloom_overflow && result.bloom.empty());
		result.bloom_bytes = filters[f].bloom_bytes;
		// (while the values did not overflow, they stand for the bloom filters, however full those are)
		if (result.bloom_bytes > 0 && result.in_overflow) {
			result.bloom_overflow = entry.given_up;
			// (shared, not copied: the rows have all been offered, nothing adds to them any more, and `result` is only
			// encoded)
			result.bloom = entry.blooms;
		}
		return result.Encode();
	}
	return string();
}

} // namespace skein
