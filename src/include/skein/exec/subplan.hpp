//===----------------------------------------------------------------------===//
// Executing a worker sub-plan, shared by the in-process worker and remote-exec
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/task.hpp"
#include "skein/exec/chunk_collector.hpp"
#include "skein/planner/session.hpp"

#include "duckdb/common/map.hpp"
#include "duckdb/main/connection.hpp"

namespace skein {

class ExchangeInput;
class LateFilterSlot;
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
};

//! A node could not be reached or went away: the exception type the initiator reports for it
SubplanOutcome FailedOutcome(const string &exception_type, const string &message);

//! A sub-plan that was submitted: its query, its transaction, and what the end needs
struct SubplanRun {
	explicit SubplanRun(duckdb::Connection &connection);

	duckdb::Connection &connection;
	duckdb::shared_ptr<WorkerSessionState> session;
	duckdb::unique_ptr<ScopedChunkCollector> collector;
	bool in_transaction = false;
	duckdb::unique_ptr<duckdb::QueryResult> result;
	//! Set once it has ended
	bool ended = false;
	SubplanOutcome outcome;

	//! Ends it with `ended_with`: its transaction is committed when it succeeded, rolled back otherwise
	void End(SubplanOutcome ended_with);
	void Fail(std::exception &ex);
};

//! Where a sub-plan stands after a poll
enum class SubplanPoll : uint8_t {
	//! Its tasks run on the scheduler's threads, or wait
	RUNNING,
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
//! LateFilterSlot::scan_table_index after it started. Never throws: a sub-plan that cannot start has ended at the
//! first poll.
duckdb::unique_ptr<SubplanRun>
StartSubplan(duckdb::Connection &connection, const string &node_id, const SessionSnapshot &session, const string &plan,
             const vector<duckdb::LogicalType> &output_types, duckdb::shared_ptr<TaskSource> source,
             duckdb::shared_ptr<SecretSource> secrets, duckdb::shared_ptr<ChunkConsumer> consumer,
             duckdb::map<idx_t, duckdb::shared_ptr<ExchangeInput>> exchanges = {}, bool ordered = false,
             bool join_filters = false, duckdb::shared_ptr<LateFilterSlot> late_filters = nullptr);
//! Looks at the sub-plan once, without waiting; runs one of its tasks only when the scheduler has no thread of its
//! own, where nobody else would. On ENDED `outcome` is how it ended. Never throws.
SubplanPoll PollSubplan(SubplanRun &run, SubplanOutcome &outcome);

//! StartSubplan, then polls on the calling thread until the sub-plan has ended
SubplanOutcome RunSubplan(duckdb::Connection &connection, const string &node_id, const SessionSnapshot &session,
                          const string &plan, const vector<duckdb::LogicalType> &output_types,
                          duckdb::shared_ptr<TaskSource> source, duckdb::shared_ptr<SecretSource> secrets,
                          duckdb::shared_ptr<ChunkConsumer> consumer,
                          duckdb::map<idx_t, duckdb::shared_ptr<ExchangeInput>> exchanges = {}, bool ordered = false,
                          bool join_filters = false);

//! Runs DuckDB's JoinFilterPushdownOptimizer alone on `plan`: each join DuckDB allows it for passes what it knows
//! of its build side, once that is complete, to the scans of its probe side. Returns the columns of scans it gave a
//! filter.
idx_t AddJoinFilters(duckdb::ClientContext &context, duckdb::LogicalOperator &plan);

//! Tasks a thread that polled a sub-plan ran itself, since the process started; tests expect it not to grow while
//! the scheduler has background threads
idx_t TasksRunByDrivers();

} // namespace skein
