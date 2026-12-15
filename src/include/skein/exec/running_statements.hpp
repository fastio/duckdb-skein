// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// running statements: the distributed statements of this process that have not ended, and how to stop one;
// skein_metrics(), what this node counts, a row per number
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/function/function_set.hpp"
#include "duckdb/function/table_function.hpp"

namespace duckdb {
class ClientContext;
} // namespace duckdb

namespace skein {

using duckdb::idx_t;
using duckdb::string;
using duckdb::vector;

//! A statement of this process with distributed scans that has not ended
struct RunningStatement {
	//! The id its sub-queries carry on the nodes (InitiatorSessionState::StatementId)
	string id;
	uint64_t connection_id = 0;
	string query;
	duckdb::timestamp_t started;
	int64_t elapsed_us = 0;
	//! It waits for one of the node's skein_max_statements places: none of its scans has started
	bool queued = false;
	//! Scans of it that started, and those of them that have not reported their end
	idx_t scans = 0;
	idx_t scans_running = 0;
	//! What its workers read to the end so far, all scans and nodes together
	idx_t read_rows = 0;
	idx_t read_bytes = 0;
};

//! The statements of this process, across its sessions and databases, from the first scan one sets up to its end
class RunningStatements {
public:
	//! The statement set up a scan; `queued`: without a place among the statements of its node, so far
	static void Seen(const string &id, duckdb::ClientContext &context, bool queued);
	//! A scan of it started / reported its end
	static void ScanStarted(const string &id);
	static void ScanEnded(const string &id);
	static void Read(const string &id, idx_t rows, idx_t bytes);
	//! The statement ended, or its session went on to another
	static void Ended(const string &id);
	//! Oldest first
	static vector<RunningStatement> List();
	//! Interrupts the statement as its client would: it fails with an interrupt, its sub-queries on the nodes are
	//! cancelled. False when no such statement runs (any more).
	static bool Cancel(const string &id);
};

//! skein_running_statements_selftest(files): finds and stops a statement that reads the Parquet files of the SQL
//! list `files` on another connection (tests only)
string RunRunningStatementsSelftest(duckdb::ClientContext &context, const string &files);

//! skein_running_statements()
duckdb::TableFunction GetRunningStatementsFunction();
//! skein_cancel_statement(id)
duckdb::ScalarFunction GetCancelStatementFunction();
//! skein_metrics()
duckdb::TableFunction GetMetricsFunction();

} // namespace skein
