// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/exec/bloom.hpp"

#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"

#include <bitset>
#include <cmath>

namespace skein {

using namespace duckdb;

namespace {

constexpr idx_t WORDS_PER_BLOCK = SkeinBloom::BLOCK_BYTES / sizeof(uint32_t);
//! Odd constants that spread the low half of a hash over the eight words of a block (as Parquet's split block
//! bloom filter does)
constexpr uint32_t SALT[WORDS_PER_BLOCK] = {0x47b6137bU, 0x44974d91U, 0x8824ad5bU, 0xa2b7289dU,
                                            0x705495c7U, 0x2df1424bU, 0x9efc4947U, 0x5c6bfb31U};
inline uint32_t BitOf(uint32_t key, idx_t word) {
	return uint32_t(1) << ((key * SALT[word]) >> 27);
}

} // namespace

SkeinBloom::SkeinBloom(idx_t bytes) {
	if (bytes < MIN_BYTES || bytes > MAX_BYTES || !IsPowerOfTwo(bytes)) {
		throw InvalidInputException("skein: a bloom filter of %llu bytes is not a power of two from %llu to %llu bytes",
		                            bytes, MIN_BYTES, MAX_BYTES);
	}
	words.resize(bytes / sizeof(uint32_t), 0);
	block_mask = bytes / BLOCK_BYTES - 1;
}

idx_t SkeinBloom::Bytes() const {
	return words.size() * sizeof(uint32_t);
}

void SkeinBloom::Insert(const Vector &hashes, idx_t count) {
	D_ASSERT(hashes.GetType() == LogicalType::HASH || hashes.GetType().InternalType() == PhysicalType::UINT64);
	auto values = hashes.Values<hash_t>();
	for (idx_t i = 0; i < count; i++) {
		const auto hash = values[i].GetValueUnsafe();
		auto block = &words[((hash >> 32) & block_mask) * WORDS_PER_BLOCK];
		const auto key = static_cast<uint32_t>(hash);
		for (idx_t w = 0; w < WORDS_PER_BLOCK; w++) {
			block[w] |= BitOf(key, w);
		}
	}
}

idx_t SkeinBloom::InsertConcurrent(const Vector &hashes, const VectorValidityIterator &valid, idx_t count) {
	static_assert(sizeof(atomic<uint32_t>) == sizeof(uint32_t), "a word of a bloom filter is changed as an atomic");
	D_ASSERT(hashes.GetType() == LogicalType::HASH || hashes.GetType().InternalType() == PhysicalType::UINT64);
	auto values = hashes.Values<hash_t>();
	idx_t set = 0;
	for (idx_t i = 0; i < count; i++) {
		if (!valid.IsValid(i)) {
			continue;
		}
		const auto hash = values[i].GetValueUnsafe();
		auto block = &words[((hash >> 32) & block_mask) * WORDS_PER_BLOCK];
		const auto key = static_cast<uint32_t>(hash);
		for (idx_t w = 0; w < WORDS_PER_BLOCK; w++) {
			const auto bit = BitOf(key, w);
			auto &word = *reinterpret_cast<atomic<uint32_t> *>(&block[w]);
			// (a bit that is set already is only read: keys that repeat leave the shared word unwritten)
			if (!(word.load(std::memory_order_relaxed) & bit) && !(word.fetch_or(bit, std::memory_order_relaxed) & bit)) {
				set++;
			}
		}
	}
	return set;
}

idx_t SkeinBloom::SetBits() const {
	idx_t set = 0;
	for (auto word : words) {
		set += std::bitset<32>(word).count();
	}
	return set;
}

bool SkeinBloom::TooFull(idx_t set_bits, idx_t bytes) {
	D_ASSERT(bytes > 0);
	// a probe of an absent key hits when the bit it looks at is set in each word of its block
	const double fill = static_cast<double>(set_bits) / static_cast<double>(bytes * 8);
	return std::pow(fill, double(WORDS_PER_BLOCK)) > MAX_FALSE_POSITIVE_RATE;
}

bool SkeinBloom::Contains(hash_t hash) const {
	auto block = &words[((hash >> 32) & block_mask) * WORDS_PER_BLOCK];
	const auto key = static_cast<uint32_t>(hash);
	for (idx_t w = 0; w < WORDS_PER_BLOCK; w++) {
		if (!(block[w] & BitOf(key, w))) {
			return false;
		}
	}
	return true;
}

void SkeinBloom::Probe(const Vector &hashes, idx_t count, SelectionVector &sel, idx_t &found) const {
	auto values = hashes.Values<hash_t>();
	found = 0;
	for (idx_t i = 0; i < count; i++) {
		if (Contains(values[i].GetValueUnsafe())) {
			sel.set_index(found++, i);
		}
	}
}

void SkeinBloom::Or(const SkeinBloom &other) {
	if (other.words.size() != words.size()) {
		throw InternalException("skein: bloom filters of %llu and %llu bytes are merged", Bytes(), other.Bytes());
	}
	for (idx_t i = 0; i < words.size(); i++) {
		words[i] |= other.words[i];
	}
}

double SkeinBloom::FalsePositiveRate(idx_t distinct_estimate) const {
	if (distinct_estimate == 0) {
		return 0;
	}
	// a probe of a random hash hits when the bit it looks at is set in each word of its block
	const auto blocks = block_mask + 1;
	double by_bits = 0;
	for (idx_t b = 0; b < blocks; b++) {
		double hit = 1;
		for (idx_t w = 0; w < WORDS_PER_BLOCK; w++) {
			hit *= static_cast<double>(std::bitset<32>(words[b * WORDS_PER_BLOCK + w]).count()) / 32.0;
		}
		by_bits += hit;
	}
	by_bits /= static_cast<double>(blocks);
	// each of n keys sets one bit of a word of its block: a bit stays clear with (1 - 1/32)^(n / blocks)
	const double per_block = static_cast<double>(distinct_estimate) / static_cast<double>(blocks);
	const double by_keys = std::pow(1.0 - std::pow(1.0 - 1.0 / 32.0, per_block), double(WORDS_PER_BLOCK));
	return MinValue(by_bits, by_keys);
}

void SkeinBloom::Serialize(Serializer &serializer) const {
	serializer.WriteProperty<idx_t>(100, "bytes", Bytes());
	serializer.WriteProperty(101, "words", const_data_ptr_cast(words.data()), Bytes());
}

SkeinBloom SkeinBloom::Deserialize(Deserializer &deserializer) {
	auto bytes = deserializer.ReadProperty<idx_t>(100, "bytes");
	// (the constructor refuses a size past MAX_BYTES before anything is allocated for it)
	SkeinBloom result(bytes);
	deserializer.ReadProperty(101, "words", data_ptr_cast(result.words.data()), bytes);
	return result;
}

bool SkeinBloom::operator==(const SkeinBloom &other) const {
	return words == other.words;
}

} // namespace skein
