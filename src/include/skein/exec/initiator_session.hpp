// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// initiator_session: what the initiator's session records of its distributed scans, for the reports
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/cut_note.hpp"
#include "skein/contracts/plan.hpp"
#include "skein/exec/query_history.hpp"
#include "skein/exec/scan_worker.hpp"
#include "skein/exec/statement_admission.hpp"

#include "duckdb/common/mutex.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/main/client_context_state.hpp"

#include <chrono>

namespace skein {

//! What one worker did in one stage of a scan; a node that was left out has one, of stage 0
struct ScanNodeReport {
	string scan_id;
	string node_id;
	//! Position in DistributedScan::stages. What belongs to no stage is said once per worker: the splits with the
	//! stage whose scan they are of, `rows` and `bytes` with the last stage, which returns them.
	idx_t stage = 0;
	idx_t task_requests = 0;
	idx_t splits = 0;
	//! Of `splits`, those taken from the queue of another node
	idx_t stolen = 0;
	idx_t rows = 0;
	//! Set for a node of skein_cluster_nodes that was left out of the scan: why it could not be used
	string error;
	//! Columns of the scan that got a runtime filter from a join for this execution
	idx_t runtime_filters = 0;
	//! Memory of the data chunks the worker returned
	idx_t bytes = 0;
	//! From the start of the scan to the end of the worker's sub-query; -1 for a node that was left out
	int64_t elapsed_us = -1;
	//! What the files of `splits` hold according to the manifests: rows (before deletes) and bytes
	idx_t split_rows = 0;
	idx_t split_bytes = 0;
	//! Of a scan whose workers exchange rows, for a worker that ended in order (0 otherwise): the rows the stage
	//! sent to the stage that reads it, and those it read from the stages before it
	idx_t exchange_rows_out = 0;
	idx_t exchange_rows_in = 0;
	//! The bytes of `exchange_rows_out`
	idx_t exchange_bytes_out = 0;
	//! For a worker that ended in order: of a stage that writes several exchanges, the bytes of its rows that waited
	//! for a slow reader in the buffer manager, which writes them to temp_directory when memory runs short; and the
	//! bytes the stage's query wrote to temp_directory
	idx_t spill_bytes = 0;
	//! For a worker that ended in order: the peak of what the statement held on its node until the worker's
	//! sub-query ended, the stages of all its scans there together; the same for each of its stages
	idx_t peak_memory_bytes = 0;
	//! Of a stage that starts after runtime filters: from the start of the workers until the initiator let it run
	idx_t filter_wait_us = 0;
	//! Of such a stage: the splits of its scan the filters it was let run with left out, and those the filters that
	//! came after it was let run without them left out of what was not handed out yet. The same for each of its
	//! workers.
	idx_t filter_pruned_splits = 0;
	//! Of `filter_pruned_splits`, those the filters that came late left out
	idx_t late_filter_pruned_splits = 0;
	//! Of a stage that started before its runtime filters were there, for a worker that ended in order: the splits
	//! its scan opened with the filters that came after
	idx_t late_filter_splits = 0;
	//! Of a stage with a top-n that filters its scan, for a worker that ended in order: the splits its scan opened
	//! with the bound of the top-n this node sent (TopNBounds)
	idx_t topn_filter_splits = 0;
	//! Of a stage that starts after runtime filters: why a filter was used with fewer parts than collected, or not
	//! at all (StageGates::Degraded); the same for each of its workers
	string filter_degraded;
	//! Of a stage the worker ran, for a worker that ended in order: how long each step of starting it took
	bool has_start = false;
	StageStartTimes start;
	//! What the worker read to the end, of this scan and of those its sub-plan reads in full: rows (before deletes
	//! and filters) and bytes, and the rows its scans returned of them
	idx_t read_rows = 0;
	idx_t read_bytes = 0;
	idx_t scan_rows_out = 0;
	//! For a worker that ended in order: the stage ended before it was through because no reader needed its rows
	//! any more (StageStopper, or every reader of it was gone); not a failure
	bool stopped = false;
};

//! One execution of a distributed scan, for the execution report (skein_last_report())
struct ScanReport {
	string scan_id;
	string table_location;
	//! Where the plan was cut: what the workers ran
	string mode;
	string worker_plan;
	//! Connecting to the nodes and starting the sub-queries
	int64_t startup_us = 0;
	//! From the start of the scan until the first rows of a worker arrived; -1: none did
	int64_t first_rows_us = -1;
	int64_t total_us = 0;
};

//! Per-session record of the distributed scans of the most recent query that had any (skein_last_scans()).
struct InitiatorSessionState : public duckdb::ClientContextState {
	static constexpr const char *KEY = "skein_initiator_session";

	~InitiatorSessionState() override;

	void QueryBegin(duckdb::ClientContext &context) override;
	void StatementBegin(duckdb::ClientContext &context) override;
	void StatementEnd(duckdb::ClientContext &context, duckdb::optional_ptr<duckdb::ErrorData> error) override;
	//! A scan of the running statement started; Report ends it
	void RunStarted();
	//! Where the running statement takes its place among the distributed statements of this node
	//! (skein_max_statements): it lets go of it once it has ended and its scans have reported
	void TakesPlaceIn(duckdb::shared_ptr<StatementAdmission> admission);
	void Report(ScanReport scan, vector<ScanNodeReport> reports);
	vector<ScanNodeReport> Last();
	vector<ScanReport> LastScans();
	//! The planner's decisions for the most recent statement that had an iceberg_cluster scan (skein_last_cuts()),
	//! and how long it took to make them
	//! `local_tables`: the Iceberg tables that statement reads on this node, not on the workers; empty when none
	void SetCuts(vector<CutNote> notes, int64_t planning_us, string local_tables = string());
	vector<CutNote> Cuts();
	string LocalTables();
	int64_t PlanningUs();
	//! Whether no scan has run since the planner's last decisions: they are of a statement that was not
	//! distributed, or not executed
	bool CutsAreNewer();
	//! When the statement that is running started; for the statement this state was created in, when that was
	//! (while it was planned)
	std::chrono::steady_clock::time_point StatementStart();
	//! A UUID of the statement that is running, the initial_query_id of its sub-queries: what they hold on a node
	//! counts toward it, all its scans together
	string StatementId();
	//! Adds what a node read since it last reported; the error to fail the statement with when a limit is passed,
	//! empty otherwise. Reset by StatementBegin.
	string AddStatementRead(idx_t rows, idx_t bytes, idx_t max_rows, idx_t max_bytes);
	//! The scans the planner placed in plans of this session, by token. A gather that is serialized and read back
	//! in this process (debug_verify_serializer) finds its scan here; the scan itself never leaves the process.
	string Remember(const duckdb::shared_ptr<DistributedScan> &scan);
	duckdb::shared_ptr<DistributedScan> Recall(const string &token);

private:
	duckdb::mutex lock;
	vector<ScanNodeReport> finished;
	vector<ScanNodeReport> last;
	vector<ScanReport> finished_scans;
	vector<ScanReport> last_scans;
	vector<CutNote> cuts;
	string local_tables;
	int64_t planning_us = 0;
	bool cuts_are_newer = false;
	std::chrono::steady_clock::time_point statement_start = std::chrono::steady_clock::now();
	string statement_id = duckdb::UUID::ToString(duckdb::UUID::GenerateRandomUUID());
	//! What the scans of the running statement read so far, all nodes together
	idx_t statement_read_rows = 0;
	idx_t statement_read_bytes = 0;

	// The record of the running statement for skein_query_history(). It is written once the statement has ended
	// and every scan of it has reported, which a scan may do after the statement's end.
	//! Writes `record` when the statement ended and no scan is running any more, or in any case once it ended
	//! (`force`: the next statement begins)
	void WriteRecord(bool force);
	idx_t active_runs = 0;
	duckdb::shared_ptr<StatementAdmission> admission;
	//! The running statement has ended (StatementEnd); a scan of it may still report
	bool statement_over = false;
	//! What the scans of the statement that have reported add up to, and once it ended (`ended`), what they do not
	//! know
	QueryRecord record;
	bool ended = false;
	//! Whether the planner cut the statement
	bool statement_cut = false;
	idx_t keep_records = 0;
	duckdb::weak_ptr<duckdb::DatabaseInstance> database;
	duckdb::unordered_map<string, duckdb::weak_ptr<DistributedScan>> planned;
	//! The tokens of `planned`: this session's UUID and a count, unique in the process
	string plan_prefix = duckdb::UUID::ToString(duckdb::UUID::GenerateRandomUUID());
	idx_t plan_count = 0;
};

} // namespace skein
