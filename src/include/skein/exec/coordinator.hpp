//===----------------------------------------------------------------------===//
// coordinator: the runtime of one distributed scan
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/plan.hpp"

#include "duckdb/common/unordered_map.hpp"
#include "duckdb/main/client_context_state.hpp"

namespace skein {

class AffinityDistributor;
class ScanWorker;
class QueueWorkerStream;

//! What one worker did for one scan
struct ScanNodeReport {
	string scan_id;
	string node_id;
	idx_t task_requests = 0;
	idx_t splits = 0;
	//! Of `splits`, those taken from the queue of another node
	idx_t stolen = 0;
	idx_t rows = 0;
	//! Set for a node of skein_cluster_nodes that was left out of the scan: why it could not be used
	string error;
	//! Columns of the scan that got a runtime filter from a join for this execution
	idx_t runtime_filters = 0;
};

//! One decision of the planner: a cut (kind = scan, aggregate, ...) or why an operator was not split (no-agg-cut,
//! no-cut)
struct CutNote {
	string kind;
	string detail;
};

//! Per-session record of the distributed scans of the most recent query that had any (skein_last_scans()).
struct InitiatorSessionState : public duckdb::ClientContextState {
	static constexpr const char *KEY = "skein_initiator_session";

	void QueryBegin(duckdb::ClientContext &context) override;
	void Report(vector<ScanNodeReport> reports);
	vector<ScanNodeReport> Last();
	//! The planner's decisions for the most recent statement that had an iceberg_cluster scan (skein_last_cuts())
	void SetCuts(vector<CutNote> notes);
	vector<CutNote> Cuts();
	//! The scans the planner placed in plans of this session, by token. A gather that is serialized and read back
	//! in this process (debug_verify_serializer) finds its scan here; the scan itself never leaves the process.
	string Remember(const duckdb::shared_ptr<DistributedScan> &scan);
	duckdb::shared_ptr<DistributedScan> Recall(const string &token);

private:
	duckdb::mutex lock;
	vector<ScanNodeReport> finished;
	vector<ScanNodeReport> last;
	vector<CutNote> cuts;
	duckdb::unordered_map<string, duckdb::weak_ptr<DistributedScan>> planned;
};

//! Runs one distributed scan: owns its scheduler and its workers, and feeds their output to skein_gather.
//! Destroying it cancels whatever is still running and waits for it.
class ScanRun {
public:
	//! Starts the scan's sub-plan on every reachable node of skein_cluster_nodes and on skein_local_workers
	//! in-process workers. Throws when that leaves no worker at all. `runtime_filters`: what the joins above the
	//! scan know about its rows by now, keyed by position in the scan's columns; may be null.
	ScanRun(duckdb::ClientContext &context, duckdb::shared_ptr<DistributedScan> scan,
	        duckdb::optional_ptr<const duckdb::TableFilterSet> runtime_filters);
	~ScanRun();

	WorkerStream &Stream();

private:
	//! Stops handing out splits, refuses further rows and interrupts the sub-queries; does not wait
	void Stop();

	duckdb::shared_ptr<DistributedScan> scan;
	duckdb::shared_ptr<InitiatorSessionState> session;
	duckdb::shared_ptr<QueueWorkerStream> stream;
	duckdb::shared_ptr<AffinityDistributor> distributor;
	vector<unique_ptr<ScanWorker>> workers;
	//! Nodes that could not be reached when the scan started
	vector<ScanNodeReport> left_out;
	idx_t runtime_filter_count = 0;
};

} // namespace skein
