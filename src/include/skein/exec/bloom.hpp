// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// bloom: the bloom filter a runtime filter carries from the tasks of a build side to the scans of a probe side
//
// Each task of the stage that writes the build side inserts the hashes of a key column (VectorOperations::Hash);
// the initiator ORs what the tasks built and hands the result to the scans, which keep a row only when the hash
// of its key may be in it. Both sides hash values of the same type, so a key of the build side always hits.
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/types/selection_vector.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/planner/expression.hpp"

namespace duckdb {
class Serializer;
class Deserializer;
class VectorValidityIterator;
} // namespace duckdb

namespace skein {

using duckdb::idx_t;
using duckdb::vector;

//! A split block bloom filter: a hash picks a block of eight 32-bit words with its high half and sets one bit in
//! each word with its low half
class SkeinBloom {
public:
	//! The size of a block in bytes
	static constexpr idx_t BLOCK_BYTES = 32;
	//! The smallest size
	static constexpr idx_t MIN_BYTES = 64;
	//! The bits a filter is sized with per key it is to hold, where the number of keys is estimated: with eight bits
	//! set per key, about 0.3% of absent keys are taken for present. TooFull gives a filter up at about 4 bits a key,
	//! so one that holds up to three times the estimate is still used.
	static constexpr idx_t BITS_PER_KEY = 12;
	//! The largest size: what skein_runtime_filter_bloom_max_bytes is capped at, and what a bloom filter read from
	//! another node may claim (Deserialize allocates it before its words are read)
	static constexpr idx_t MAX_BYTES = idx_t(1) << 32;
	//! A bloom filter that takes more absent keys for present than this is not used: it would cost the scans more
	//! than it saves them. The tasks give theirs up past it, and the initiator leaves out one that is past it.
	static constexpr double MAX_FALSE_POSITIVE_RATE = 0.3;

	//! `bytes`: a power of two from MIN_BYTES to MAX_BYTES; throws otherwise
	explicit SkeinBloom(idx_t bytes);

	idx_t Bytes() const;
	//! Adds the first `count` hashes of `hashes` (LogicalType::HASH)
	void Insert(const duckdb::Vector &hashes, idx_t count);
	//! Adds the first `count` hashes of `hashes` of the rows `valid` says are not NULL, while other threads add
	//! theirs: a word is changed with an atomic OR, as DuckDB's BloomFilter::InsertOne does. Returns the bits it set
	//! that were not set before; summed over every call, the bits that are set. Nothing else may use the filter
	//! meanwhile.
	idx_t InsertConcurrent(const duckdb::Vector &hashes, const duckdb::VectorValidityIterator &valid, idx_t count);
	//! The bits that are set
	idx_t SetBits() const;
	//! Whether a filter of `bytes` bytes with `set_bits` bits set takes more absent keys for present than
	//! MAX_FALSE_POSITIVE_RATE: by the share of its bits that are set, as if they were spread evenly. That is the
	//! measure of how many distinct keys it holds, which nothing else knows before the keys are all there.
	static bool TooFull(idx_t set_bits, idx_t bytes);
	//! The rows of the first `count` hashes that may have been inserted, ascending, into `sel`; `found` of them
	void Probe(const duckdb::Vector &hashes, idx_t count, duckdb::SelectionVector &sel, idx_t &found) const;
	//! Adds what `other` has; throws when it is not of the same size
	void Or(const SkeinBloom &other);
	//! The share of absent keys a probe takes for present: by the bits that are set, and no more than
	//! `distinct_estimate` keys would give
	double FalsePositiveRate(idx_t distinct_estimate) const;

	void Serialize(duckdb::Serializer &serializer) const;
	static SkeinBloom Deserialize(duckdb::Deserializer &deserializer);

	bool operator==(const SkeinBloom &other) const;

private:
	bool Contains(duckdb::hash_t hash) const;

private:
	vector<uint32_t> words;
	idx_t block_mask;
};

//! skein_bloom_probe(col) -> BOOLEAN, as registered: it takes a column of any type and has no bloom; a statement
//! cannot call it. Plans carry it with the bloom of one key column (BloomProbe), which survives their
//! serialization.
duckdb::ScalarFunction GetBloomProbeFunction();
//! `skein_bloom_probe(input)` with `bloom`: true where the value of `input` (of type `type`, that of the column
//! the bloom was built from) may be in it; false for NULL
duckdb::unique_ptr<duckdb::Expression> BloomProbe(duckdb::shared_ptr<const SkeinBloom> bloom,
                                                  const duckdb::LogicalType &type,
                                                  duckdb::unique_ptr<duckdb::Expression> input);

} // namespace skein
