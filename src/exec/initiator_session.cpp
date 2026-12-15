// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/exec/initiator_session.hpp"

#include "skein/exec/running_statements.hpp"
#include "skein/settings.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"

namespace skein {

using namespace duckdb;

namespace {

//! Adds a scan of the statement and what its workers did to the statement's `record`
void AddScan(QueryRecord &record, const ScanReport &scan, const vector<ScanNodeReport> &reports) {
	record.scans++;
	record.modes += (record.modes.empty() ? "" : ",") + scan.mode;
	idx_t ran = 0;
	for (auto &node : reports) {
		if (!node.error.empty()) {
			record.skipped_nodes += (record.skipped_nodes.empty() ? "" : "; ") + node.node_id + ": " + node.error;
			continue;
		}
		// (a worker has a report per stage)
		ran += node.stage == 0 ? 1 : 0;
		record.splits += node.splits;
		record.split_bytes += node.split_bytes;
		record.returned_rows += node.rows;
		record.returned_bytes += node.bytes;
		record.read_rows += node.read_rows;
		record.read_bytes += node.read_bytes;
		record.peak_memory_bytes = MaxValue(record.peak_memory_bytes, node.peak_memory_bytes);
		record.spill_bytes += node.spill_bytes;
	}
	record.nodes = MaxValue<idx_t>(record.nodes, ran);
}

} // namespace

InitiatorSessionState::~InitiatorSessionState() {
	RunningStatements::Ended(statement_id);
	if (admission) {
		admission->Leave(statement_id);
	}
}

void InitiatorSessionState::TakesPlaceIn(shared_ptr<StatementAdmission> admission_p) {
	lock_guard<mutex> guard(lock);
	admission = std::move(admission_p);
}

void InitiatorSessionState::StatementBegin(ClientContext &) {
	unique_lock<mutex> guard(lock);
	// (the statement before lets go of its place, whatever is left of it)
	const auto ended_statement = statement_id;
	const auto leave = admission;
	statement_over = false;
	// (scans of the statement before that are still open, behind a result nobody reads, are not waited for)
	WriteRecord(true);
	record = QueryRecord();
	ended = false;
	statement_cut = false;
	statement_start = std::chrono::steady_clock::now();
	statement_id = UUID::ToString(UUID::GenerateRandomUUID());
	statement_read_rows = 0;
	statement_read_bytes = 0;
	// (outside the lock: it calls back the statements that wait for the place)
	guard.unlock();
	// (one that ended without StatementEnd)
	RunningStatements::Ended(ended_statement);
	if (leave) {
		leave->Leave(ended_statement);
	}
}

void InitiatorSessionState::QueryBegin(ClientContext &) {
	lock_guard<mutex> guard(lock);
	if (!finished.empty()) {
		last = std::move(finished);
		finished.clear();
		last_scans = std::move(finished_scans);
		finished_scans.clear();
	}
}

void InitiatorSessionState::StatementEnd(ClientContext &context, optional_ptr<ErrorData> error) {
	unique_lock<mutex> guard(lock);
	ended = true;
	record.connection_id = context.GetConnectionId();
	record.query = context.GetCurrentQuery();
	StringUtil::Trim(record.query);
	record.elapsed_us =
	    std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - statement_start)
	        .count();
	record.started = timestamp_t(Timestamp::GetCurrentTimestamp().value - record.elapsed_us);
	record.error.clear();
	if (error && error->HasError()) {
		record.error = error->Message();
	}
	keep_records = UBigIntSetting(context, "skein_query_history_size", DEFAULT_QUERY_HISTORY_SIZE);
	database = context.db;
	WriteRecord(false);
	statement_over = true;
	const auto leave = active_runs == 0 ? admission : nullptr;
	const auto ended_statement = statement_id;
	guard.unlock();
	RunningStatements::Ended(ended_statement);
	if (leave) {
		leave->Leave(ended_statement);
	}
}

void InitiatorSessionState::RunStarted() {
	lock_guard<mutex> guard(lock);
	active_runs++;
	RunningStatements::ScanStarted(statement_id);
}

void InitiatorSessionState::WriteRecord(bool force) {
	if (!ended || (active_runs > 0 && !force)) {
		return;
	}
	auto written = std::move(record);
	record = QueryRecord();
	ended = false;
	// Only statements with distributed scans, or that failed where the planner had cut them
	if (written.scans == 0 && (written.error.empty() || !statement_cut)) {
		return;
	}
	statement_cut = false;
	AddQueryRecord(written, keep_records);
	auto db = database.lock();
	if (db) {
		// the query log: a line of JSON per statement, wherever DuckDB's log goes
		DUCKDB_LOG_INFO(*db, "skein query %s", written.ToJSON());
	}
}

void InitiatorSessionState::Report(ScanReport scan, vector<ScanNodeReport> reports) {
	unique_lock<mutex> guard(lock);
	// (the record keeps only the sums: the reports themselves go to skein_last_scans() as they are)
	AddScan(record, scan, reports);
	if (active_runs > 0) {
		active_runs--;
	}
	RunningStatements::ScanEnded(statement_id);
	WriteRecord(false);
	const auto leave = statement_over && active_runs == 0 ? admission : nullptr;
	const auto ended_statement = statement_id;
	finished_scans.push_back(std::move(scan));
	for (auto &report : reports) {
		finished.push_back(std::move(report));
	}
	cuts_are_newer = false;
	guard.unlock();
	if (leave) {
		leave->Leave(ended_statement);
	}
}

vector<ScanReport> InitiatorSessionState::LastScans() {
	lock_guard<mutex> guard(lock);
	return last_scans;
}

string InitiatorSessionState::StatementId() {
	lock_guard<mutex> guard(lock);
	return statement_id;
}

std::chrono::steady_clock::time_point InitiatorSessionState::StatementStart() {
	lock_guard<mutex> guard(lock);
	return statement_start;
}

string InitiatorSessionState::AddStatementRead(idx_t rows, idx_t bytes, idx_t max_rows, idx_t max_bytes) {
	lock_guard<mutex> guard(lock);
	statement_read_rows += rows;
	statement_read_bytes += bytes;
	RunningStatements::Read(statement_id, rows, bytes);
	if (max_rows > 0 && statement_read_rows > max_rows) {
		return StringUtil::Format("skein: the statement read more than skein_max_rows_to_read (%llu) rows", max_rows);
	}
	if (max_bytes > 0 && statement_read_bytes > max_bytes) {
		return StringUtil::Format("skein: the statement read more than skein_max_bytes_to_read (%llu) bytes",
		                          max_bytes);
	}
	return string();
}

int64_t InitiatorSessionState::PlanningUs() {
	lock_guard<mutex> guard(lock);
	return planning_us;
}

bool InitiatorSessionState::CutsAreNewer() {
	lock_guard<mutex> guard(lock);
	return cuts_are_newer;
}

vector<ScanNodeReport> InitiatorSessionState::Last() {
	lock_guard<mutex> guard(lock);
	return last;
}

bool IsSoftNote(const string &kind) {
	return kind == "no-shuffle" || kind == "no-shuffle-extend" || kind == "no-join" || kind == "no-join-shuffle" ||
	       kind == "no-stage-graph" || kind == "no-rank-prune" || kind == "no-union-all-pushdown" ||
	       kind == "no-merge" || kind == "no-cte" || kind == "no-single-graph";
}

void InitiatorSessionState::SetCuts(vector<CutNote> notes, int64_t planning_us_p, string local_tables_p) {
	lock_guard<mutex> guard(lock);
	for (auto &note : notes) {
		statement_cut = statement_cut || !StringUtil::StartsWith(note.kind, "no-");
	}
	cuts = std::move(notes);
	local_tables = std::move(local_tables_p);
	planning_us = planning_us_p;
	cuts_are_newer = true;
}

string InitiatorSessionState::LocalTables() {
	lock_guard<mutex> guard(lock);
	return local_tables;
}

vector<CutNote> InitiatorSessionState::Cuts() {
	lock_guard<mutex> guard(lock);
	return cuts;
}

string InitiatorSessionState::Remember(const shared_ptr<DistributedScan> &scan) {
	lock_guard<mutex> guard(lock);
	for (auto entry = planned.begin(); entry != planned.end();) {
		entry = entry->second.expired() ? planned.erase(entry) : std::next(entry);
	}
	// (unique in the process: a plan of another session finds nothing here)
	auto token = "plan-" + plan_prefix + "-" + std::to_string(++plan_count);
	planned[token] = scan;
	return token;
}

shared_ptr<DistributedScan> InitiatorSessionState::Recall(const string &token) {
	lock_guard<mutex> guard(lock);
	auto entry = planned.find(token);
	return entry == planned.end() ? nullptr : entry->second.lock();
}

} // namespace skein
