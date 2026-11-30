// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// Executing a worker sub-plan, shared by the in-process worker and remote-exec
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/task.hpp"
#include "skein/exec/chunk_collector.hpp"
#include "skein/exec/scan_worker.hpp"
#include "skein/planner/session.hpp"

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/storage/object_cache.hpp"

#include <chrono>
#include <functional>

namespace duckdb {
struct DynamicFilterData;
class TableFilterSet;
} // namespace duckdb

namespace skein {

class ExchangeInput;
class LateFilterSlot;
struct TopNFilterSpec;
class StatementMemory;
struct StatementUsage;
struct WorkerSessionState;

struct SubplanOutcome {
	bool ok = true;
	//! DuckDB exception type name and message when !ok
	string exception_type;
	string message;
	//! Time the scan threads were parked waiting for splits
	int64_t scan_idle_us = 0;
	//! The splits its scan opened with filters that came after it started (WorkerSessionState::late_filters)
	idx_t late_filter_splits = 0;
	//! Of those, the splits it opened with the bound of the stage's top-n (WorkerSessionState::topn_filter_splits)
	idx_t topn_filter_splits = 0;
	//! How it started; connect_us is the caller's, which got the connection
	StageStartTimes start;
	//! What its query wrote to temp_directory
	idx_t spill_bytes = 0;
	//! The peak of what its statement held on this node (StatementMemory) when it ended
	idx_t peak_memory_bytes = 0;
};

//! A node could not be reached or went away: the exception type the initiator reports for it
SubplanOutcome FailedOutcome(const string &exception_type, const string &message);

//! A sub-plan that was submitted: its query, its transaction, and what the end needs
struct SubplanRun {
	explicit SubplanRun(duckdb::Connection &connection);
	//! Its connection no longer counts toward its statement
	~SubplanRun();

	duckdb::Connection &connection;
	duckdb::shared_ptr<WorkerSessionState> session;
	duckdb::unique_ptr<ScopedChunkCollector> collector;
	bool in_transaction = false;
	duckdb::unique_ptr<duckdb::QueryResult> result;
	//! Set once it has ended
	bool ended = false;
	SubplanOutcome outcome;
	//! How it started, kept for its outcome
	StageStartTimes start;
	//! Where what its connection holds counts, under memory_key (SessionSnapshot::statement_id on its node), until
	//! it ends; null when it counts nowhere
	duckdb::shared_ptr<StatementMemory> memory;
	//! The usage of its statement in `memory` (StatementMemory::Attach), which the samples set
	duckdb::shared_ptr<StatementUsage> usage;
	string statement_id;
	string node_id;
	string memory_key;
	//! How often a poll samples what the statements hold, at most: StatementMemory::SAMPLE_MS, or (testing)
	//! skein_test_memory_sample_ms
	idx_t sample_ms = 0;
	//! skein_statement_memory_limit of its node (StatementMemoryLimit)
	idx_t memory_limit = duckdb::NumericLimits<idx_t>::Maximum();
	//! The bound its top-n keeps, when it was given one (StartSubplan's `topn`); null otherwise
	duckdb::shared_ptr<duckdb::DynamicFilterData> topn_bound;
	//! Set on an execution thread once its sink has all its rows (ScopedChunkCollector's `finalized`): the query
	//! ends right after. Shared with the collector, which may outlive nothing of the run but this.
	duckdb::shared_ptr<duckdb::atomic<bool>> finalized;

	//! For a caller that got RUNNING: when it polls again at the latest, unless it was woken first. Nothing wakes it
	//! when a task of the query fails, nor when the statement's memory is to be sampled: that is when it learns of
	//! either, every sample_ms (StatementMemory::SAMPLE_MS when it counts nowhere).
	std::chrono::steady_clock::time_point PollBy() const;

	//! Samples what the statements hold, unless that was done less than sample_ms ago; throws an out-of-memory
	//! error when its statement holds more than memory_limit on the node
	void SampleMemory();
	//! Ends it with `ended_with`: its transaction is committed when it succeeded, rolled back otherwise
	void End(SubplanOutcome ended_with);
	void Fail(std::exception &ex);
};

//! Where a sub-plan stands after a poll
enum class SubplanPoll : uint8_t {
	//! Its tasks run on the scheduler's threads, or wait: the caller polls again once woken (StartSubplan's `wake`,
	//! or whoever interrupts its connection) or at SubplanRun::PollBy at the latest
	RUNNING,
	//! Nothing wakes the caller, which polls again after a short pause: the poll runs its tasks (the scheduler has
	//! no thread of its own) and none could run now, or its sink has all its rows and it ends any moment
	IDLE,
	//! The poll ran a task of it (the scheduler has no thread of its own): it has more to run right away
	PROGRESSED,
	//! It ended, committed or rolled back: the outcome is set
	ENDED
};

//! Submits a serialized sub-plan on `connection` as received (optimizer off), in the initiator's `session`, without
//! waiting for it. Its scans pull splits from `source`, a secret that storage refuses is replaced through
//! `secrets`; its rows go to `consumer`. `exchanges`: where the skein_exchange_scans of a stage that reads others
//! read, by the stage that is read (its session holds them while the plan runs). `ordered`: its rows go to
//! `consumer` in the order the plan returns them. `join_filters`: its joins filter the scans of the plan while it
//! runs (AddJoinFilters). `late_filters`: where the filters go that reach its scan of table index
//! LateFilterSlot::scan_table_index after it started. `stages`: the stages its statement runs on this node, which
//! share the statement's memory there. `topn`: its top-n keeps its bound in SubplanRun::topn_bound, and the scan
//! of `topn` is filtered by it. `wake` (may be empty) is called on an execution thread once its sink has all its
//! rows, possibly before this returns: a caller waiting after RUNNING polls then. `scan_filters`: added to its
//! skein_split_scan of table index `scan_filters_table_index` once it is read (AddScanFilters); when they cannot
//! be, it runs as planned. Never throws: a sub-plan that cannot start has ended at the first poll.
duckdb::unique_ptr<SubplanRun>
StartSubplan(duckdb::Connection &connection, const string &node_id, const SessionSnapshot &session, const string &plan,
             const vector<duckdb::LogicalType> &output_types, duckdb::shared_ptr<TaskSource> source,
             duckdb::shared_ptr<SecretSource> secrets, duckdb::shared_ptr<ChunkConsumer> consumer,
             duckdb::map<idx_t, duckdb::shared_ptr<ExchangeInput>> exchanges = {}, bool ordered = false,
             bool join_filters = false, duckdb::shared_ptr<LateFilterSlot> late_filters = nullptr, idx_t stages = 1,
             duckdb::optional_ptr<const TopNFilterSpec> topn = nullptr,
             std::function<void()> wake = nullptr,
             duckdb::optional_ptr<const duckdb::TableFilterSet> scan_filters = nullptr,
             idx_t scan_filters_table_index = 0);
//! Looks at the sub-plan once, without waiting; runs one of its tasks only when the scheduler has no thread of its
//! own, where nobody else would. On ENDED `outcome` is how it ended. Never throws.
SubplanPoll PollSubplan(SubplanRun &run, SubplanOutcome &outcome);

#ifdef SKEIN_TESTING
//! StartSubplan, then polls on the calling thread until the sub-plan has ended (the selftests)
SubplanOutcome RunSubplan(duckdb::Connection &connection, const string &node_id, const SessionSnapshot &session,
                          const string &plan, const vector<duckdb::LogicalType> &output_types,
                          duckdb::shared_ptr<TaskSource> source, duckdb::shared_ptr<SecretSource> secrets,
                          duckdb::shared_ptr<ChunkConsumer> consumer,
                          duckdb::map<idx_t, duckdb::shared_ptr<ExchangeInput>> exchanges = {}, bool ordered = false,
                          bool join_filters = false);
#endif

//! Connections to the node's database, reset to the node's settings when they come back. The pool keeps at most
//! skein_connection_pool_size of them, and none while the database has no other connection open: what it keeps
//! holds the database open.
class ConnectionPool : public duckdb::ObjectCacheEntry {
public:
	ConnectionPool(duckdb::DatabaseInstance &db, idx_t capacity);
	~ConnectionPool() override;

	//! The pool of `db`, its capacity adjusted to skein_connection_pool_size
	static duckdb::shared_ptr<ConnectionPool> Get(duckdb::DatabaseInstance &db);

	static string ObjectType() {
		return "skein_connection_pool";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	duckdb::optional_idx GetEstimatedCacheMemory() const override {
		return duckdb::optional_idx();
	}

	//! A connection that has come back, or a new one
	duckdb::unique_ptr<duckdb::Connection> Take();
	//! Takes `connection` back once nothing runs on it any more; the pool keeps it with its session settings and
	//! state reset, or closes it
	void Give(duckdb::unique_ptr<duckdb::Connection> connection);
	//! A connection of the database closes; `remaining` connections, this one among them, are open. Called with
	//! the connection list of the database locked.
	void ConnectionClosed(idx_t remaining);
	//! A connection of the database opened
	void ConnectionOpened();

private:
	//! Closes a connection the pool no longer keeps, which is not on the database's connection list
	static void Discard(duckdb::unique_ptr<duckdb::Connection> connection);

	duckdb::weak_ptr<duckdb::DatabaseInstance> database;
	duckdb::mutex lock;
	idx_t capacity;
	vector<duckdb::unique_ptr<duckdb::Connection>> idle;
	//! No connection but those it keeps is open: it keeps none
	bool closed = false;
};

//! Calls the pool of the database when a connection opens or closes
void RegisterConnectionPoolCallback(duckdb::DBConfig &config);

//! What the operators of each of the `stages` stages of a statement on this node may hold before they spill: its
//! share of `statement_limit` (StatementMemoryLimit), or less when the session asks for less
//! (skein_worker_memory_limit) or the node grants a sub-query less (skein_max_subquery_memory).
//! NumericLimits<idx_t>::Maximum(): no limit.
idx_t StageOperatorMemory(duckdb::ClientContext &context, idx_t statement_limit, idx_t stages);

//! Runs DuckDB's JoinFilterPushdownOptimizer alone on `plan`: each join DuckDB allows it for passes what it knows
//! of its build side, once that is complete, to the scans of its probe side. Returns the columns of scans it gave a
//! filter.
idx_t AddJoinFilters(duckdb::ClientContext &context, duckdb::LogicalOperator &plan);

#ifdef SKEIN_TESTING
//! Tasks a thread that polled a sub-plan ran itself, since the process started; tests expect it not to grow while
//! the scheduler has background threads
idx_t TasksRunByDrivers();
#endif

} // namespace skein
