//===----------------------------------------------------------------------===//
// Executing a worker sub-plan, shared by the in-process worker and remote-exec
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/task.hpp"
#include "skein/exec/chunk_collector.hpp"
#include "skein/planner/session.hpp"

#include "duckdb/main/connection.hpp"

namespace skein {

class ExchangeInput;

struct SubplanOutcome {
	bool ok = true;
	//! DuckDB exception type name and message when !ok
	string exception_type;
	string message;
	//! Time the scan threads were parked waiting for splits
	int64_t scan_idle_us = 0;
};

//! A node could not be reached or went away: the exception type the initiator reports for it
SubplanOutcome FailedOutcome(const string &exception_type, const string &message);

//! Runs a serialized sub-plan on `connection` as received (optimizer off), in the initiator's `session`. Its scans pull
//! splits from `source`, a secret that storage refuses is replaced through `secrets`; its rows go to `consumer`.
//! `exchange`: where the skein_exchange_scan of a consuming stage reads (its session holds it while the plan runs).
//! The calling thread waits for the scheduler's threads to run the plan, and runs it itself only when the
//! scheduler has none. Never throws: a failure is the outcome.
SubplanOutcome RunSubplan(duckdb::Connection &connection, const string &node_id, const SessionSnapshot &session,
                          const string &plan, const vector<duckdb::LogicalType> &output_types,
                          duckdb::shared_ptr<TaskSource> source, duckdb::shared_ptr<SecretSource> secrets,
                          duckdb::shared_ptr<ChunkConsumer> consumer,
                          duckdb::shared_ptr<ExchangeInput> exchange = nullptr);

//! Tasks a thread that drove a sub-plan ran itself, since the process started; tests expect it not to grow while
//! the scheduler has background threads
idx_t TasksRunByDrivers();

} // namespace skein
