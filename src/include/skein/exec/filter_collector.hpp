//===----------------------------------------------------------------------===//
// filter_collector: what the rows of a stage tell the runtime filters of the stages that wait for them
//
// The stage that writes the exchange a join reads its build side from sees every row of that side on the way. As
// they are offered to the exchange, the values of the join keys are collected: their range and, while there are
// few of them, the values themselves. The rows of the exchange are a superset of what reaches the join, so the
// filter made of them never drops a row the join would keep.
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/subquery.hpp"
#include "skein/exec/bloom.hpp"
#include "skein/exec/exchange.hpp"

#include "duckdb/common/mutex.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/types/value_map.hpp"

namespace duckdb {
class Serializer;
class Deserializer;
} // namespace duckdb

namespace skein {

//! What the rows of one producing task give a filter: per key column min, max and up to `max_in` distinct values,
//! and a bloom filter of its values once they are more. Only rows whose keys are all non-NULL count: no other row
//! matches an equality.
struct CollectedFilter {
	CollectedFilter() = default;
	CollectedFilter(const CollectedFilter &other);
	CollectedFilter &operator=(const CollectedFilter &other);
	CollectedFilter(CollectedFilter &&other) noexcept = default;
	CollectedFilter &operator=(CollectedFilter &&other) noexcept = default;

	idx_t rows = 0;
	//! Per key column; NULL values while `rows` is 0
	vector<duckdb::Value> min, max;
	//! Per key column, its distinct values; empty once it overflowed. Encoded as a list per column.
	vector<duckdb::value_set_t> in;
	//! The values are not usable: a column had more than `max_in`. The range still is.
	bool in_overflow = false;
	//! How many distinct values a column may have and still be kept (dynamic_or_filter_threshold)
	idx_t max_in = 0;
	//! Per key column, a bloom filter of its values of `bloom_bytes` bytes, once the values overflowed; empty
	//! while they did not (the values stand for it then) and once it was given up
	vector<duckdb::unique_ptr<SkeinBloom>> bloom;
	//! The bloom filters were given up: the keys are too many for their size
	bool bloom_overflow = false;
	//! RuntimeFilterSpec::bloom_bytes; 0 keeps no bloom filter
	idx_t bloom_bytes = 0;

	//! An empty collection of `key_count` key columns
	static CollectedFilter Empty(idx_t key_count, idx_t max_in, idx_t bloom_bytes = 0);

	void Serialize(duckdb::Serializer &serializer) const;
	static CollectedFilter Deserialize(duckdb::Deserializer &deserializer);
	//! As one buffer, for a report to the initiator
	string Encode() const;
	//! What Encode made; throws when the bytes are not that
	static CollectedFilter Decode(const string &bytes);

	//! Adds what other rows gave, of the same key columns and bloom size, in time linear in the values of `other`.
	//! The distinct values overflow when either side's did or when there are more than the lower of their `max_in`
	//! together; the range is kept then, and the bloom filters take the values of both sides. Those are given up
	//! when either side's were, or when the rows are more than four per byte of a bloom filter.
	void Merge(const CollectedFilter &other);
	//! Adds the key columns `columns` of `chunk`; the distinct values are not looked at once they overflowed
	void Add(duckdb::DataChunk &chunk, const vector<idx_t> &columns);

private:
	//! The bloom filters, made of the distinct values; under the condition that they did not overflow
	void BloomOfValues();
};

//! Wraps the output of a stage whose exchanges feed filters: collects as rows are taken; what it collected is read
//! once the stage has produced all its rows (Collected). Around a MultiCastOutput a chunk counts once the output
//! took it, also when a route holds it back for later.
class FilterCollector : public ExchangeOutput {
public:
	//! `filters`: those collected from the exchanges `inner` writes; their columns are those of the stage's rows
	FilterCollector(duckdb::shared_ptr<ExchangeOutput> inner, vector<RuntimeFilterSpec> filters, idx_t max_in);

	duckdb::unique_ptr<ChunkConsumerLocal> MakeLocal() override;
	//! What the inner output takes counts: a chunk it holds back is offered again
	ChunkOffer Offer(duckdb::DataChunk &chunk, const duckdb::InterruptState &interrupt,
	                 duckdb::optional_ptr<ChunkConsumerLocal> local = nullptr) override;
	void Combine(ChunkConsumerLocal &local) override;
	bool Flush() override;
	ChunkOffer TryFlush(const duckdb::InterruptState &interrupt) override;
	void Finish(WorkerEvent end, std::function<void()> on_done) override;
	void Stop() override;
	bool Refused(idx_t &bucket, string &error) override;
	idx_t RowsOut() const override;
	idx_t BytesOut() const override;
	ChunkOffer Deliver(const duckdb::InterruptState &interrupt) override;
	idx_t RefusedOutput() const override;
	idx_t SpillBytes() const override;
	idx_t HeldBytes() const override;

	//! What was collected for filter `filter` (a RuntimeFilterSpec::id), encoded; empty for a filter it does not
	//! collect
	string Collected(idx_t filter);

private:
	duckdb::shared_ptr<ExchangeOutput> inner;
	vector<RuntimeFilterSpec> filters;
	duckdb::mutex lock;
	//! As `filters`, without bloom filters
	vector<CollectedFilter> collected;
	//! As `filters`: per key column, the bloom filter of its values (RuntimeFilterSpec::bloom_bytes); empty
	//! without one or once given up
	vector<vector<duckdb::unique_ptr<SkeinBloom>>> blooms;
	//! As `filters`: the bloom filters were given up
	vector<bool> blooms_given_up;
};

} // namespace skein
