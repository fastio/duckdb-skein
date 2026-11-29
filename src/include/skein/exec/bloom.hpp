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

	//! `bytes`: a power of two, at least MIN_BYTES; throws otherwise
	explicit SkeinBloom(idx_t bytes);

	idx_t Bytes() const;
	//! Adds the first `count` hashes of `hashes` (LogicalType::HASH)
	void Insert(const duckdb::Vector &hashes, idx_t count);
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
