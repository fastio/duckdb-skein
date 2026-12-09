// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/iceberg/distinct_counts.hpp"

#include "duckdb/common/helper.hpp"
#include "duckdb/common/string_util.hpp"

#include <cmath>
#include <cstring>

namespace skein {

using namespace duckdb; // NOLINT

const char *const THETA_SKETCH_BLOB_TYPE = "apache-datasketches-theta-v1";

namespace {

// The preamble of a compact sketch (DataSketches, theta/PreambleUtil.java): byte 0 has the number of 8-byte words
// before the hashes, byte 1 the serial version, byte 2 the family, byte 5 the flags; then the number of hashes
// kept, and with three words theta, below which a hash is kept, as a fraction of 2^63.
constexpr idx_t PREAMBLE_WORDS_BYTE = 0;
constexpr idx_t SERIAL_VERSION_BYTE = 1;
constexpr idx_t FAMILY_BYTE = 2;
constexpr idx_t FLAGS_BYTE = 5;
constexpr idx_t RETAINED_OFFSET = 8;
constexpr idx_t THETA_OFFSET = 16;
constexpr uint8_t SERIAL_VERSION = 3;
constexpr uint8_t FAMILY_COMPACT = 3;
constexpr uint8_t FLAG_EMPTY = 1 << 2;
constexpr uint8_t FLAG_SINGLE_ITEM = 1 << 5;

template <class T>
T LoadLittleEndian(const_data_ptr_t data) {
	T result = 0;
	for (idx_t i = 0; i < sizeof(T); i++) {
		result |= static_cast<T>(data[i]) << (8 * i);
	}
	return result;
}

} // namespace

optional<double> ThetaSketchEstimate(const_data_ptr_t data, idx_t size) {
	if (!data || size < 8) {
		return nullopt;
	}
	const idx_t preamble_words = data[PREAMBLE_WORDS_BYTE] & 0x3F;
	if (data[SERIAL_VERSION_BYTE] != SERIAL_VERSION || data[FAMILY_BYTE] != FAMILY_COMPACT) {
		return nullopt;
	}
	const uint8_t flags = data[FLAGS_BYTE];
	if (flags & FLAG_EMPTY) {
		return 0.0;
	}
	if (preamble_words == 1) {
		// (no count of the hashes: the sketch has one, or none)
		return flags & FLAG_SINGLE_ITEM ? 1.0 : 0.0;
	}
	if (preamble_words != 2 && preamble_words != 3) {
		return nullopt;
	}
	if (size < preamble_words * 8) {
		return nullopt;
	}
	const auto retained = LoadLittleEndian<uint32_t>(data + RETAINED_OFFSET);
	if (size < preamble_words * 8 + idx_t(retained) * 8) {
		return nullopt;
	}
	if (preamble_words == 2) {
		// Every hash was kept: the count is exact
		return static_cast<double>(retained);
	}
	const auto theta = LoadLittleEndian<uint64_t>(data + THETA_OFFSET);
	if (theta == 0 || theta > (uint64_t(1) << 63)) {
		return nullopt;
	}
	return static_cast<double>(retained) / (static_cast<double>(theta) / 9223372036854775808.0);
}

optional<idx_t> ParseDistinctCount(const string &text) {
	if (text.empty() || text.size() > 19) {
		return nullopt;
	}
	idx_t result = 0;
	for (auto c : text) {
		if (c < '0' || c > '9') {
			return nullopt;
		}
		result = result * 10 + idx_t(c - '0');
	}
	return result;
}

DistinctCountCache &DistinctCountCache::Get() {
	static DistinctCountCache cache;
	return cache;
}

string DistinctCountCache::Key(const string &metadata_file, int64_t snapshot_id) {
	return metadata_file + "#" + std::to_string(snapshot_id);
}

bool DistinctCountCache::Find(const string &key, FieldDistinctCounts &result) {
	lock_guard<mutex> guard(lock);
	auto entry = by_key.find(key);
	if (entry == by_key.end()) {
		misses++;
		return false;
	}
	hits++;
	entries.splice(entries.begin(), entries, entry->second);
	result = entry->second->second;
	return true;
}

void DistinctCountCache::Put(const string &key, FieldDistinctCounts counts) {
	lock_guard<mutex> guard(lock);
	auto entry = by_key.find(key);
	if (entry != by_key.end()) {
		entry->second->second = std::move(counts);
		entries.splice(entries.begin(), entries, entry->second);
		return;
	}
	entries.emplace_front(key, std::move(counts));
	by_key[key] = entries.begin();
	while (entries.size() > CAPACITY) {
		by_key.erase(entries.back().first);
		entries.pop_back();
	}
}

string DistinctCountCache::Describe() {
	lock_guard<mutex> guard(lock);
	return StringUtil::Format("entries=%llu hits=%llu misses=%llu", entries.size(), hits, misses);
}

} // namespace skein
