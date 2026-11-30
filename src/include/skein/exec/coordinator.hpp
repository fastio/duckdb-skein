//===----------------------------------------------------------------------===//
// coordinator: the runtime of one distributed scan
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/plan.hpp"
#include "skein/contracts/task.hpp"
#include "skein/exec/query_history.hpp"
#include "skein/exec/scan_worker.hpp"

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/main/client_context_state.hpp"

#include <chrono>
#include <condition_variable>
#include <thread>

namespace skein {

class AffinityDistributor;
struct CollectedFilter;
class GatherStream;
class PingCancel;
class ReceiverRegistry;
class ScanRegistry;
class ScanRouter;
class ScanWorker;
class SplitService;
class StageStops;
class TopNBounds;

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
	//! with the bound of the top-n this node sent (TopNThreshold)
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

//! One decision of the planner: a cut (kind = scan, aggregate, ...) or why an operator was not split (no-agg-cut,
//! no-cut)
struct CutNote {
	string kind;
	string detail;
};

//! A `no-` note that says how the workers finish an operator they run, or why a join stayed on this node while
//! its scans are still distributed, not why a scan stayed here: no-shuffle, no-shuffle-extend, no-join,
//! no-join-shuffle, no-stage-graph, no-merge, no-cte, no-single-graph. Used by skein_last_report(),
//! InlineSharedScans and OnlyScanPushdown.
bool IsSoftNote(const string &kind);

//! How many workers a scan started now would run on if every node of skein_cluster_nodes answered: the
//! skein_local_workers in-process workers and the configured nodes, at most skein_max_nodes of them. A node
//! listed that is this one counts like any other, as the scan asks it too.
idx_t ConfiguredWorkerCount(duckdb::ClientContext &context);
//! skein_stage_rows_per_task: about how many rows a task of a FIXED stage gets (FixedTaskCount); 0: one task per
//! worker
idx_t StageRowsPerTask(duckdb::ClientContext &context);
//! skein_stage_rows_per_thread: about how many rows a thread of a task of a stage gets (StageMaxThreads); 0: as
//! many threads as the node has
idx_t StageRowsPerThread(duckdb::ClientContext &context);
//! The threads a task of a stage may use of a node: this node's, at most skein_worker_threads of them
idx_t StageNodeThreads(duckdb::ClientContext &context);

//! The filter and the task of skein_test_filter_report_corrupt, '<filter>:<task>'; false when `text` is not that
bool ParseFilterReportCorrupt(const string &text, idx_t &filter, idx_t &task);

//! Per-session record of the distributed scans of the most recent query that had any (skein_last_scans()).
struct InitiatorSessionState : public duckdb::ClientContextState {
	static constexpr const char *KEY = "skein_initiator_session";

	void QueryBegin(duckdb::ClientContext &context) override;
	void StatementBegin(duckdb::ClientContext &context) override;
	void StatementEnd(duckdb::ClientContext &context, duckdb::optional_ptr<duckdb::ErrorData> error) override;
	//! A scan of the running statement started; Report ends it
	void RunStarted();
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
	//! Writes `ended` when no scan is running any more, or in any case (`force`: the next statement begins)
	void WriteRecord(bool force);
	idx_t active_runs = 0;
	//! The scans of the statement that have reported
	vector<std::pair<ScanReport, vector<ScanNodeReport>>> statement_scans;
	//! Whether the planner cut the statement
	bool statement_cut = false;
	//! Set at the end of the statement: what the scans do not know
	duckdb::unique_ptr<QueryRecord> ended;
	idx_t keep_records = 0;
	duckdb::weak_ptr<duckdb::DatabaseInstance> database;
	duckdb::unordered_map<string, duckdb::weak_ptr<DistributedScan>> planned;
};

//! The stages of a scan that start after runtime filters (StageSpec::start_after), as the initiator sees them. A
//! stage is let run once every task of the stages that write the exchanges of its filters has reported, with the
//! union of what they collected, or without them once StageGraph::filter_wait_ms has passed since the workers were
//! started. The filters of a stage let run without them are still collected: once complete, they go to `late`.
class StageGates {
public:
	//! Lets stage `stage` run on every worker. `filters`: keyed by position in the columns of its scan; null when it
	//! runs without them. `empty`: the build side of a filter has no row, and the scan has none to return.
	using ReleaseCallback =
	    std::function<void(idx_t stage, duckdb::shared_ptr<const duckdb::TableFilterSet> filters, bool empty)>;

	//! `release` and `late` are called without a lock held, never after Stop. `late` (as `release`) gets the
	//! filters of a stage that was let run without them, once they are complete; not when there are none.
	StageGates(const StageGraph &graph, ReleaseCallback release, ReleaseCallback late = nullptr);
	//! Stop
	~StageGates();

	//! Whether a stage of `graph` waits
	static bool Needed(const StageGraph &graph);
	//! The workers are about to start: the wait counts from now
	void Start();
	//! Every worker has started: the stages whose filters are complete run now, the others once they are or at
	//! their time
	void Arm();
	//! A task of the stage that writes the exchange of `filter` has written all its rows, and collected `values`
	//! (CollectedFilter::Encode; a filter without them, or with values that cannot be read, is left out); from any
	//! thread
	void Report(idx_t filter, idx_t task, const string &values);
	//! Lets no more stages run; waits for the releases under way
	void Stop();
	//! How long stage `stage` waited until it was let run; 0 for one that does not wait or was not let run
	idx_t WaitUs(idx_t stage);
	//! The columns of the scan of stage `stage` it was let run with filters on
	idx_t FilterColumns(idx_t stage);
	//! Why a filter of stage `stage` was used with fewer parts than collected, or not at all: "in-overflow" (too
	//! many distinct values, the range and the bloom filter are used), then "bloom-over-limit" (more keys than its
	//! bloom filter can take) or "bloom-fpp" (the bloom filter takes too many other keys for them) when the bloom
	//! filter is left out too, or "task-unreadable" (a task's values could not be read: the filter lets every row
	//! through); of the filters that were, joined with ','. Empty when none was.
	string Degraded(idx_t stage);

private:
	struct Release {
		idx_t stage;
		duckdb::shared_ptr<const duckdb::TableFilterSet> filters;
		bool empty = false;
		//! The stage runs already, without these filters
		bool late = false;
		//! As Degraded
		string degraded;
	};
	//! The stages that may run now and are not running yet, marked as running, with their filters, and those let
	//! run without their filters that are complete now; under `lock`
	vector<Release> Ready(bool expired);
	//! The filters of stage `stage`, all of which are complete; under `lock`. `late`: the stage runs without them.
	Release FiltersOfStage(idx_t stage, bool late);
	void Run(vector<Release> releases, std::unique_lock<duckdb::mutex> &guard);
	//! On its own thread from Arm until every stage runs or Stop
	void Timer();

	ReleaseCallback release;
	ReleaseCallback late;
	std::chrono::milliseconds wait;
	vector<RuntimeFilterSpec> specs;
	//! Per filter: the types of its keys
	vector<vector<duckdb::LogicalType>> key_types;
	duckdb::mutex lock;
	std::condition_variable changed;
	//! Per filter: the tasks of the stage that writes its exchange, those that reported, the union of what they
	//! collected, and whether one of them had nothing to go by
	vector<idx_t> expected;
	vector<duckdb::set<idx_t>> reported;
	vector<duckdb::unique_ptr<CollectedFilter>> collected;
	vector<bool> unusable;
	//! Per stage: the filters it waits for, whether it runs, how long it waited and on how many columns it was
	//! filtered
	vector<vector<idx_t>> waits;
	vector<bool> released;
	//! Per stage: let run without its filters, which are not complete yet
	vector<bool> awaiting_late;
	vector<idx_t> wait_us;
	vector<idx_t> filter_columns;
	vector<string> degraded;
	std::chrono::steady_clock::time_point started;
	bool armed = false;
	bool stopped = false;
	//! Calls of `release` and `late` under way
	idx_t releasing = 0;
	std::thread timer;
};

//! Which stages of a graph no reader needs any more. A stage is stopped once every task of every stage that reads
//! it has ended before it read all of its inputs, or was stopped itself; what the initiator reads (the GATHER of the
//! last stage) is never stopped this way. Each stage is returned once, by whichever call stops it.
class StageStopper {
public:
	explicit StageStopper(const StageGraph &graph);

	//! Task `task` of `stage` ended before its inputs were closed; returns the stages to stop now (each once),
	//! going up the inputs of every one of them
	vector<idx_t> ReaderEnded(idx_t stage, idx_t task);
	//! Every stage not ended yet: the initiator's reader stopped before the end of the graph
	vector<idx_t> All();

private:
	//! Stage `stage` reads nothing more: the stages it was the last reader of stop, and so on up their inputs;
	//! under `lock`
	void Ended(idx_t stage, vector<idx_t> &stopping);

	duckdb::mutex lock;
	//! Per stage: the stages that write what it reads, those that read what it writes (INITIATOR_STAGE for the
	//! initiator) and how many tasks it has
	vector<vector<idx_t>> producers;
	vector<vector<idx_t>> readers;
	vector<idx_t> task_counts;
	//! Per stage: the tasks that ended before their inputs were closed; whether all of them did (or it was
	//! stopped), and whether it was stopped
	vector<duckdb::set<idx_t>> ended_tasks;
	vector<bool> ended;
	vector<bool> stopped;
};

//! The tightest bound the tasks of a stage reported for its top-n: a row of its scan ordered after the bound of any
//! task is not among the top n rows, which that task holds n rows before
class TopNThreshold {
public:
	//! `nulls_first`: NULL is before every value, and passes the filter; `single_key`: the top-n orders by the
	//! column only, so that a row equal to the bound is not needed either
	TopNThreshold(duckdb::LogicalType type, bool descending, bool nulls_first = false, bool single_key = false);

	//! Returns whether `value` is tighter than what was known
	bool Report(const duckdb::Value &value);
	//! The filter of the bound, of the column at `scan_position` of the scan; null while there is none
	duckdb::unique_ptr<duckdb::TableFilterSet> Filters(idx_t scan_position) const;

private:
	duckdb::LogicalType type;
	bool descending;
	bool nulls_first;
	bool single_key;
	//! NULL while no task reported a bound
	duckdb::Value bound;
};

//! Runs one distributed scan: owns its scheduler and its workers, and feeds their output to skein_gather.
//! Destroying it cancels whatever is still running and waits for it.
class ScanRun {
public:
	//! Starts the scan's stages on every reachable node of skein_cluster_nodes and on skein_local_workers
	//! in-process workers. Throws when that leaves no worker at all. `runtime_filters`: what the joins above the
	//! scan know about the rows of its first stage scan by now, keyed by position in that scan's columns; may be
	//! null.
	ScanRun(duckdb::ClientContext &context, duckdb::shared_ptr<DistributedScan> scan,
	        duckdb::optional_ptr<const duckdb::TableFilterSet> runtime_filters);
	~ScanRun();

	WorkerStream &Stream();
	//! Every worker finished its sub-plan and the reader has everything they returned
	bool Succeeded();
	//! How far the scan is, from 0 to 1; negative when that cannot be told
	double Progress();
	//! What each worker did so far, and the nodes that were left out
	vector<ScanNodeReport> NodeReports();
	//! The reader gives up (an error it reads fails the query): the other workers are cancelled now, not when
	//! the scan is torn down
	void Cancel();
	//! This run takes the place of one that lost a node (`reason`: the error the scan would have failed with).
	//! Called before anything reads from it; the reports of the scan say so.
	void RestartedAfter(const string &reason);
	//! Whether a node of the scan is gone: one failed lately, or does not answer now (it is then noted as failed,
	//! so that the next scan leaves it out). Asks the nodes and waits for their answers, a few seconds at most.
	bool LostNode();

private:
	//! Stops handing out splits, refuses further rows and interrupts the sub-queries; does not wait
	void Stop();
	//! The reader stopped before the end: as Stop, but every stage that runs is stopped (StageStopper::All) instead
	//! of interrupted, which is no failure of any of them; does not wait
	void StopGraph();
	//! After the workers have ended: the calls of workers find the scan no more
	void Unregister();
	//! A report per worker with its name and rows, then one per worker that was lost
	vector<ScanNodeReport> WorkerReports();
	//! Adds what the scheduler and the stream counted, and the nodes that were left out
	void CompleteReports(vector<ScanNodeReport> &reports);

	duckdb::shared_ptr<DistributedScan> scan;
	duckdb::shared_ptr<InitiatorSessionState> session;
	//! A UUID: the workers send their rows and calls under it
	string query_id;
	duckdb::shared_ptr<GatherStream> stream;
	//! One per scan the workers share, in stage order
	vector<duckdb::shared_ptr<AffinityDistributor>> distributors;
	//! The stage of each of them
	vector<idx_t> distributor_stages;
	//! Of stages with more than one scan between them; null otherwise
	duckdb::shared_ptr<ScanRouter> router;
	//! What the workers ask: the only distributor, or the router
	duckdb::shared_ptr<SplitDistributor> splits;
	//! The iterators may use the session of the query: they go while it is there
	void ReleaseIterators();
	//! The scan's thread for what the calls of its workers ask
	duckdb::shared_ptr<SplitService> service;
	//! Where the stream's receiver and the scan are registered while it runs
	duckdb::shared_ptr<ReceiverRegistry> receivers;
	duckdb::shared_ptr<ScanRegistry> scans;
	vector<unique_ptr<ScanWorker>> workers;
	//! Nodes that could not be reached when the scan started
	vector<ScanNodeReport> left_out;
	//! Of a scan whose workers exchange rows: what each stage of the graph they were sent is (DescribeStage)
	vector<vector<string>> stage_descriptions;
	idx_t runtime_filter_count = 0;
	int64_t startup_us = 0;
	//! On the watch thread until the scan is torn down. `timeout_ms` (skein_query_timeout_ms; 0: none): fails the
	//! scan when the statement's time is up, at `deadline`. `node_timeout_ms` (skein_node_timeout_ms; 0: nodes are
	//! not asked): asks the nodes of the sub-queries that still run whether they are there, and gives up the
	//! sub-query of a node that has not answered for that long (ScanWorker::Abandon).
	void Watch(std::chrono::steady_clock::time_point deadline, idx_t timeout_ms, idx_t node_timeout_ms);
	//! The nodes the scan started on, host:port
	vector<string> peer_addresses;
	std::thread watch;
	duckdb::mutex watch_lock;
	std::condition_variable watch_wake;
	bool watch_stop = false;
	//! The calls of the watch thread that are under way
	duckdb::shared_ptr<PingCancel> pings;
	//! skein_max_rows_to_read / skein_max_bytes_to_read failed the scan already
	duckdb::atomic<bool> read_limit_hit {false};
	//! Of a scan whose stages wait for runtime filters; null otherwise
	duckdb::shared_ptr<StageGates> gates;
	//! Of a scan whose workers exchange rows: what stops the stages nobody reads any more; null otherwise
	duckdb::shared_ptr<StageStops> stops;
	//! Of a scan with a stage whose top-n filters its scan: what sends the workers the tightest bound; null
	//! otherwise
	duckdb::shared_ptr<TopNBounds> topn_bounds;
	//! The reader gave up (Cancel)
	duckdb::atomic<bool> cancelled {false};
	//! How long the workers may take to end once the reader ended early and their stages were stopped
	//! (skein_node_timeout_ms, unless it is 0); those that have not ended by then are cancelled
	idx_t stop_wait_ms = 15000;
	//! Per distributor of a stage that waits: the filters its splits are listed with, set when the stage is let run
	struct GatedScan;
	vector<duckdb::shared_ptr<GatedScan>> gated_scans;
};

} // namespace skein
