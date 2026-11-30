// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// statement_memory: what the statements of this node hold in memory, by statement
//
// Every stage a node runs for a statement runs on a connection whose buffer manager records the blocks it
// allocates (TrackingBufferManager). The blocks of every stage of the statement on the node, the stages of
// all its scans together, count toward the statement, with what skein itself buffers for it (rows received
// and held for slow readers) and what its operators allocate outside blocks (aggregate states). Sampling sums
// what is loaded of them and keeps the highest sum: the peak. What is pinned or cannot be evicted is what the
// statement holds: skein_statement_memory_limit bounds that.
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/common.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/object_cache.hpp"

#include <chrono>
#include <deque>

namespace duckdb {
class ClientContext;
class DatabaseInstance;
} // namespace duckdb

namespace skein {

using duckdb::idx_t;
using duckdb::string;
using duckdb::vector;

class StatementMemory;
struct CountingAllocatorData;

//! The key StatementMemory counts statement `statement_id` under on node `node_id`: the workers that share a
//! process (skein_local_workers) count apart, those that replace a lost one (n1~1) as the node. Empty for an empty id.
string StatementMemoryKey(const string &statement_id, const string &node_id);
//! The limit of one statement on this node: skein_statement_memory_limit, a size or a share of memory_limit (80% when
//! unset); NumericLimits<idx_t>::Maximum() for none
idx_t StatementMemoryLimit(duckdb::DatabaseInstance &db);
//! Throws for a value of skein_statement_memory_limit that is neither a size nor a percentage of (0, 100]
void CheckStatementMemoryLimit(const string &value);

//! What one statement holds on this node
struct StatementUsage {
	//! Blocks its stages allocated, some of them freed since
	duckdb::mutex lock;
	vector<duckdb::weak_ptr<duckdb::BlockHandle>> blocks;
	//! What skein buffers for it beyond those blocks
	duckdb::atomic<int64_t> extra {0};
	//! What its connections allocated outside blocks and did not free yet: per allocator that counts toward it now
	//! (StatementMemory::CountTo), the allocator's count when it started to; and what those that stopped counted
	//! meanwhile. Under `lock`.
	duckdb::unordered_map<CountingAllocatorData *, int64_t> allocators;
	int64_t allocated_before = 0;
	//! Of the last sample, and the highest of all
	duckdb::atomic<idx_t> current {0};
	duckdb::atomic<idx_t> peak {0};
	//! Of the last sample: what of `current` the buffer manager cannot evict (pinned blocks, allocations, extra)
	duckdb::atomic<idx_t> held {0};
	//! Connections that count toward it now; under StatementMemory's lock
	idx_t attached = 0;

	void Add(const duckdb::shared_ptr<duckdb::BlockHandle> &block);
	//! The loaded bytes of its blocks that are still there, with `extra` and what its allocators counted; drops the
	//! blocks that are gone. `held`: what of that is pinned or not in blocks.
	idx_t Sum(idx_t &held);
	//! `allocator`, whose count is `count` now, counts toward it from now on, or no more
	void StartCounting(CountingAllocatorData &allocator, int64_t count);
	void StopCounting(CountingAllocatorData &allocator, int64_t count);
};

//! The buffer manager of a connection that runs stages: forwards everything to the one it replaced, and records the
//! blocks allocated through it for the statement it runs for, if any
class TrackingBufferManager : public duckdb::BufferManager {
public:
	//! Its buffer allocator is one `memory` lends it
	TrackingBufferManager(duckdb::unique_ptr<duckdb::BufferManager> inner, duckdb::shared_ptr<StatementMemory> memory);
	~TrackingBufferManager() override;

	//! Blocks allocated from now on count toward `usage`; null: toward none
	void Track(duckdb::shared_ptr<StatementUsage> usage);

public:
	duckdb::shared_ptr<duckdb::BlockHandle> AllocateTemporaryMemory(duckdb::MemoryTag tag, idx_t block_size,
	                                                                bool can_destroy = true) override;
	duckdb::shared_ptr<duckdb::BlockHandle> AllocateMemory(duckdb::MemoryTag tag, duckdb::BlockManager *block_manager,
	                                                       bool can_destroy = true) override;
	duckdb::BufferHandle Allocate(duckdb::MemoryTag tag, idx_t block_size, bool can_destroy = true) override;
	duckdb::BufferHandle Allocate(duckdb::MemoryTag tag, duckdb::BlockManager *block_manager,
	                              bool can_destroy = true) override;
	duckdb::BufferHandle Allocate(duckdb::QueryContext context, duckdb::MemoryTag tag, idx_t block_size,
	                              bool can_destroy = true) override;
	duckdb::BufferHandle Allocate(duckdb::QueryContext context, duckdb::MemoryTag tag,
	                              duckdb::BlockManager *block_manager, bool can_destroy = true) override;
	duckdb::BufferHandle Pin(duckdb::shared_ptr<duckdb::BlockHandle> &handle) override;
	duckdb::BufferHandle Pin(const duckdb::QueryContext &context,
	                         duckdb::shared_ptr<duckdb::BlockHandle> &handle) override;
	void Prefetch(duckdb::QueryContext context, vector<duckdb::shared_ptr<duckdb::BlockHandle>> &handles) override;
	vector<duckdb::unique_ptr<duckdb::AsyncTask>>
	CreatePrefetchTasks(duckdb::QueryContext context,
	                    vector<duckdb::shared_ptr<duckdb::BlockHandle>> &handles) override;
	void Unpin(duckdb::shared_ptr<duckdb::BlockHandle> &handle) override;

	idx_t GetUsedMemory() const override;
	idx_t GetMaxMemory() const override;
	idx_t GetUsedSwap() const override;
	duckdb::optional_idx GetMaxSwap() const override;
	idx_t GetBlockAllocSize() const override;
	idx_t GetBlockSize() const override;
	idx_t GetOperatorMemoryLimit() const override;

	duckdb::shared_ptr<duckdb::BlockHandle> RegisterTransientMemory(const idx_t size,
	                                                                duckdb::BlockManager &block_manager) override;
	duckdb::shared_ptr<duckdb::BlockHandle> RegisterSmallMemory(const idx_t size) override;
	duckdb::shared_ptr<duckdb::BlockHandle> RegisterSmallMemory(duckdb::MemoryTag tag, const idx_t size) override;

	duckdb::Allocator &GetBufferAllocator() override;
	void ReserveMemory(idx_t size) override;
	void FreeReservedMemory(idx_t size) override;
	vector<duckdb::MemoryInformation> GetMemoryUsageInfo() const override;
	void SetMemoryLimit(idx_t limit = (idx_t)-1) override;
	void SetSwapLimit(duckdb::optional_idx limit = duckdb::optional_idx()) override;

	duckdb::BlockManager &GetTemporaryBlockManager() override;
	vector<duckdb::TemporaryFileInformation> GetTemporaryFiles() override;
	const string &GetTemporaryDirectory() const override;
	void SetTemporaryDirectory(const string &new_dir) override;
	bool HasTemporaryDirectory() const override;
	bool HasFilesInTemporaryDirectory() const override;

	duckdb::unique_ptr<duckdb::FileBuffer>
	ConstructManagedBuffer(idx_t size, idx_t block_header_size, duckdb::unique_ptr<duckdb::FileBuffer> &&source,
	                       duckdb::FileBufferType type = duckdb::FileBufferType::MANAGED_BUFFER) override;
	duckdb::BufferPool &GetBufferPool() const override;
	const duckdb::DatabaseInstance &GetDatabase() const override;
	duckdb::DatabaseInstance &GetDatabase() override;
	duckdb::TemporaryMemoryManager &GetTemporaryMemoryManager() override;

	void PurgeQueue(const duckdb::BlockHandle &handle) override;
	void AddToEvictionQueue(duckdb::shared_ptr<duckdb::BlockHandle> &handle) override;
	void WriteTemporaryBuffer(duckdb::QueryContext context, duckdb::MemoryTag tag, duckdb::block_id_t block_id,
	                          duckdb::FileBuffer &buffer) override;
	duckdb::unique_ptr<duckdb::FileBuffer> ReadTemporaryBuffer(duckdb::QueryContext context, duckdb::MemoryTag tag,
	                                                           duckdb::BlockHandle &block,
	                                                           duckdb::unique_ptr<duckdb::FileBuffer> buffer) override;
	void DeleteTemporaryFile(duckdb::BlockMemory &memory) override;

private:
	void Record(const duckdb::shared_ptr<duckdb::BlockHandle> &block);

	duckdb::unique_ptr<duckdb::BufferManager> inner;
	duckdb::shared_ptr<StatementMemory> memory;
	//! Counts what it allocates toward `usage`
	duckdb::Allocator &allocator;
	duckdb::mutex lock;
	duckdb::shared_ptr<StatementUsage> usage;
};

//! The memory of the statements this node runs stages of, by the id of the statement (initial_query_id). A
//! statement is known from its first stage until a while after its last one: its peak can still be read then.
class StatementMemory : public duckdb::ObjectCacheEntry {
public:
	static duckdb::shared_ptr<StatementMemory> Get(duckdb::DatabaseInstance &db);

	static string ObjectType() {
		return "skein_statement_memory";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	duckdb::optional_idx GetEstimatedCacheMemory() const override {
		return duckdb::optional_idx();
	}

	//! Counts the buffers `context` allocates, and `extra` bytes of skein's own, toward statement `statement_id`
	//! until Detach; nothing (null) for an empty id. `context` runs no query meanwhile. Returns the usage of the
	//! statement: what a sample found is read from it, without a lookup.
	duckdb::shared_ptr<StatementUsage> Attach(const string &statement_id, duckdb::ClientContext &context);
	void Detach(const string &statement_id, duckdb::ClientContext &context);
	//! The connections that count toward `usage` now
	idx_t Attached(const StatementUsage &usage);
	//! Adds `bytes` (negative: takes them back) to what skein buffers for the statement
	void AddExtra(const string &statement_id, int64_t bytes);
	//! How often, at most, the stages of a node sample what the statements hold (Sample's `min_interval_ms`):
	//! a sample sums what every statement on the node counts, too much to do each time a stage is looked at
	static constexpr idx_t SAMPLE_MS = 10;

	//! Samples every statement, unless that was done less than `min_interval_ms` ago: sets the `current`, `peak`
	//! and `held` of each StatementUsage
	void Sample(idx_t min_interval_ms = 0);

	//! An allocator over `inner` that counts what it allocates toward the usage CountTo gives it. It outlives the
	//! connection it is lent to, which may leave allocations behind: given back, it is lent again.
	duckdb::Allocator &LendAllocator(duckdb::Allocator &inner);
	void ReturnAllocator(duckdb::Allocator &allocator);
	//! What `allocator` (one LendAllocator lent) allocates from now on counts toward `usage`; null: toward none
	static void CountTo(duckdb::Allocator &allocator, duckdb::shared_ptr<StatementUsage> usage);

private:
	//! Under `lock`: forgets the oldest of the statements no connection counts toward, beyond what it keeps
	void Trim();

	mutable duckdb::mutex lock;
	duckdb::unordered_map<string, duckdb::shared_ptr<StatementUsage>> statements;
	//! The statements no connection counts toward any more, by when that happened, oldest first
	std::deque<string> idle;
	//! Of the last sample, in steady-clock microseconds
	duckdb::atomic<int64_t> sampled_us {0};
	//! One sample at a time
	duckdb::mutex sample_lock;
	//! The allocators lent, and those given back
	duckdb::mutex allocators_lock;
	vector<duckdb::unique_ptr<duckdb::Allocator>> allocators;
	vector<duckdb::Allocator *> spare_allocators;
};

} // namespace skein
