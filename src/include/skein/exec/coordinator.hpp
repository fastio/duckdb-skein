//===----------------------------------------------------------------------===//
// coordinator: the runtime of one distributed scan
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/plan.hpp"
#include "skein/contracts/task.hpp"
#include "skein/exec/initiator_session.hpp"
#include "skein/exec/scan_worker.hpp"

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/types/value.hpp"

#include <chrono>
#include <condition_variable>
#include <thread>

namespace skein {

class AffinityDistributor;
struct DistributorOptions;
class GatherStream;
class ReceiverRegistry;
class ScanRegistry;
class ScanRouter;
class ScanWatch;
class ScanWorker;
class SplitService;
class StageGates;
class StageStops;
class TopNBounds;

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

#ifdef SKEIN_TESTING
//! The filter and the task of skein_test_filter_report_corrupt, '<filter>:<task>'; false when `text` is not that
bool ParseFilterReportCorrupt(const string &text, idx_t &filter, idx_t &task);
#endif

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
	//! A distributor per scan the workers share (its splits filtered by `filters` when it is the first stage scan),
	//! and what the workers ask; adds the tables the workers read to `table_locations`
	void MakeDistributors(duckdb::ClientContext &context, duckdb::optional_ptr<const duckdb::TableFilterSet> filters,
	                      const vector<string> &node_ids, const DistributorOptions &options,
	                      vector<string> &table_locations);
	//! Of a scan whose workers exchange rows: the gates of the stages that wait for runtime filters, the stops of
	//! those nobody reads any more and the bounds of their top-n, as `graph` needs them
	void MakeStageControls(duckdb::ClientContext &context, const StageGraph &graph);
	//! Every worker is there: what the stage controls decided goes to them, and from now on as they decide it
	void ArmStageControls();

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
	//! The nodes the scan started on, host:port
	vector<string> peer_addresses;
	//! What fails the scan once skein_query_timeout_ms is up and gives up the nodes that stop answering
	//! (skein_node_timeout_ms), until the scan is torn down; null when neither is set. It reads the workers, the
	//! stream and the service, so it is stopped (and waited for) before they go.
	friend class ScanWatch;
	duckdb::shared_ptr<ScanWatch> watch;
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
