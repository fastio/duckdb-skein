#include "skein/exec/coordinator.hpp"

#include "duckdb/main/client_context.hpp"

#include "skein/exec/gather.hpp"
#include "skein/exec/local_worker.hpp"
#include "skein/exec/remote_worker.hpp"
#include "skein/exec/scheduler.hpp"
#include "skein/exec/worker_stream.hpp"
#include "skein/planner/runtime_filter.hpp"
#include "skein/planner/session.hpp"
#include "skein/wire/link.hpp"

#include <chrono>

namespace skein {

using namespace duckdb;

//! Data chunks per worker a scan buffers between its workers and skein_gather before the workers are held back
static idx_t StreamCapacityPerWorker(ClientContext &context) {
	Value value;
	if (!context.TryGetCurrentSetting("skein_gather_buffer_chunks", value) || value.IsNull()) {
		return 16;
	}
	return MaxValue<idx_t>(1, UBigIntValue::Get(value.DefaultCastAs(LogicalType::UBIGINT)));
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

void InitiatorSessionState::Report(ScanReport scan, vector<ScanNodeReport> reports) {
	lock_guard<mutex> guard(lock);
	finished_scans.push_back(std::move(scan));
	for (auto &report : reports) {
		finished.push_back(std::move(report));
	}
	cuts_are_newer = false;
}

vector<ScanReport> InitiatorSessionState::LastScans() {
	lock_guard<mutex> guard(lock);
	return last_scans;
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

void InitiatorSessionState::SetCuts(vector<CutNote> notes, int64_t planning_us_p, string local_tables_p) {
	lock_guard<mutex> guard(lock);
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

static atomic<uint64_t> plan_counter {0};

string InitiatorSessionState::Remember(const shared_ptr<DistributedScan> &scan) {
	lock_guard<mutex> guard(lock);
	for (auto entry = planned.begin(); entry != planned.end();) {
		entry = entry->second.expired() ? planned.erase(entry) : std::next(entry);
	}
	auto token = "plan-" + std::to_string(++plan_counter);
	planned[token] = scan;
	return token;
}

shared_ptr<DistributedScan> InitiatorSessionState::Recall(const string &token) {
	lock_guard<mutex> guard(lock);
	auto entry = planned.find(token);
	return entry == planned.end() ? nullptr : entry->second.lock();
}

static atomic<uint64_t> query_counter {0};

ScanRun::ScanRun(ClientContext &context, shared_ptr<DistributedScan> scan_p,
                 optional_ptr<const TableFilterSet> runtime_filters)
    : scan(std::move(scan_p)) {
	session = context.registered_state->GetOrCreate<InitiatorSessionState>(InitiatorSessionState::KEY);
	const auto started = std::chrono::steady_clock::now();
	auto local_count = LocalWorkerCount(context);
	// Connect first: the scan runs on the nodes that answer now. A node that cannot be reached or runs another
	// build is left out; one that fails later fails the query.
	struct Peer {
		NodeAddress address;
		NodeLink link;
	};
	vector<Peer> peers;
	string unreachable;
	auto idle_limit_us = NodePool::IdleLimitUs(context);
	auto probe_idle = NodePool::ProbeIdle(context);
	for (auto &address : ClusterNodes(context)) {
		try {
			auto link = NodePool::Acquire(address, idle_limit_us, probe_idle);
			peers.push_back({address, std::move(link)});
		} catch (std::exception &ex) {
			ScanNodeReport report;
			report.scan_id = scan->scan_id;
			report.node_id = address.ToString();
			report.error = ErrorData(ex).RawMessage();
			unreachable += (unreachable.empty() ? "" : "; ") + report.error;
			left_out.push_back(std::move(report));
		}
	}
	auto worker_count = peers.size() + local_count;
	if (worker_count == 0) {
		throw IOException("skein: no worker is available for the distributed scan%s",
		                  unreachable.empty() ? string() : " (" + unreachable + ")");
	}

	// What the joins above know about the rows of this scan by now prunes files here and filters rows on the
	// workers. It is an optimization: when it cannot be shipped, the scan runs as it was planned.
	auto plan = scan->serialized_plan;
	unique_ptr<TableFilterSet> filters;
	if (runtime_filters) {
		try {
			filters = MaterializeRuntimeFilters(*runtime_filters);
			if (filters) {
				plan = AddScanFilters(context, scan->serialized_plan, scan->scan_table_index, *filters);
				for (auto &entry : *filters) {
					(void)entry;
					runtime_filter_count++;
				}
			}
		} catch (std::exception &) {
			filters.reset();
			plan = scan->serialized_plan;
			runtime_filter_count = 0;
		}
	}
	vector<ColumnIndex> no_columns;
	SplitIteratorInput input {context, no_columns, filters.get()};
	// The nodes of the scan are fixed before any of them asks for work: the owner of a file is chosen among them.
	vector<string> node_ids;
	for (auto &peer : peers) {
		node_ids.push_back(peer.link.peer.node_id);
	}
	for (idx_t i = 0; i < local_count; i++) {
		node_ids.push_back("local-" + std::to_string(i));
	}
	DistributorOptions options;
	Value setting;
	if (context.TryGetCurrentSetting("skein_split_affinity", setting) && !setting.IsNull()) {
		options.affinity = BooleanValue::Get(setting.DefaultCastAs(LogicalType::BOOLEAN));
	}
	if (context.TryGetCurrentSetting("skein_steal_wait_ms", setting) && !setting.IsNull()) {
		options.steal_wait_us = NumericCast<int64_t>(UBigIntValue::Get(setting.DefaultCastAs(LogicalType::UBIGINT))) * 1000;
	}
	// A node that is lost before any of its rows arrived is replaced, twice at most.
	idx_t max_takeovers = 2;
	if (context.TryGetCurrentSetting("skein_retry_lost_workers", setting) && !setting.IsNull() &&
	    !BooleanValue::Get(setting.DefaultCastAs(LogicalType::BOOLEAN))) {
		max_takeovers = 0;
	}
	options.remember_handed = max_takeovers > 0 && !peers.empty();
	vector<NodeAddress> addresses;
	for (auto &peer : peers) {
		addresses.push_back(peer.address);
	}
	distributor = make_shared_ptr<AffinityDistributor>(scan->make_split_iterator(input), std::move(node_ids),
	                                                    std::move(options));
	splits = distributor;
	vector<string> table_locations {scan->table_location};
	if (!scan->broadcasts.empty()) {
		auto router = make_shared_ptr<BroadcastRouter>(distributor);
		// (the runtime filters are those of the shared scan)
		SplitIteratorInput broadcast_input {context, no_columns, nullptr};
		for (auto &broadcast : scan->broadcasts) {
			router->AddBroadcast(broadcast.scan_id, broadcast.make_split_iterator(broadcast_input));
			table_locations.push_back(broadcast.table_location);
		}
		splits = std::move(router);
	}
	stream = make_shared_ptr<QueueWorkerStream>(worker_count, worker_count * StreamCapacityPerWorker(context));
	startup_us = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - started).count();
	auto query_id = "q" + std::to_string(++query_counter);
	// The workers run the sub-plan in the session this query runs in.
	auto worker_session = make_shared_ptr<const SessionSnapshot>(CaptureSession(context, table_locations));
	// The workers cannot renew a secret themselves: they ask this session, which lives as long as the scan.
	auto secrets = make_shared_ptr<InitiatorSecrets>(context, table_locations);
	try {
		for (auto &peer : peers) {
			workers.push_back(
			    make_uniq<RemoteWorker>(peer.address, std::move(peer.link), idle_limit_us, addresses, max_takeovers,
			                            query_id, scan, plan, stream, splits, secrets, worker_session));
		}
		for (idx_t i = 0; i < local_count; i++) {
			auto node_id = "local-" + std::to_string(i);
			auto source = make_shared_ptr<LocalTaskSource>(*splits, node_id);
			workers.push_back(make_uniq<LocalWorker>(*context.db, node_id, scan, plan, stream, std::move(source),
			                                        secrets, worker_session));
		}
	} catch (...) {
		// The workers already started must not be left waiting for a reader that never comes.
		Stop();
		workers.clear();
		throw;
	}
}

void ScanRun::Stop() {
	splits->Drain();
	stream->Close();
	for (auto &worker : workers) {
		worker->Cancel();
	}
}

ScanRun::~ScanRun() {
	// Normal end: every worker has finished and this only joins. Early end (LIMIT satisfied, error, cancel): stop
	// handing out splits, refuse further rows and interrupt the sub-queries.
	Stop();
	auto reports = WorkerReports();
	// Joins the worker threads: what the scheduler and the stream counted is final after that
	workers.clear();
	CompleteReports(reports);
	ScanReport summary;
	summary.scan_id = scan->scan_id;
	summary.table_location = scan->table_location;
	summary.mode = scan->cut_kind;
	summary.worker_plan = scan->plan_text;
	summary.startup_us = startup_us;
	auto first_rows_us = stream->FirstRowsUs();
	summary.first_rows_us = first_rows_us < 0 ? -1 : startup_us + first_rows_us;
	summary.total_us = startup_us + stream->ElapsedUs();
	session->Report(std::move(summary), std::move(reports));
}

vector<ScanNodeReport> ScanRun::WorkerReports() {
	vector<ScanNodeReport> reports;
	vector<ScanNodeReport> lost;
	for (auto &worker : workers) {
		ScanNodeReport report;
		report.node_id = worker->NodeId();
		report.rows = worker->Rows();
		for (auto &name : worker->Lost()) {
			ScanNodeReport gone;
			gone.node_id = name;
			gone.error = "lost before any of its rows arrived; what it was handed ran again (" + report.node_id + ")";
			lost.push_back(std::move(gone));
		}
		reports.push_back(std::move(report));
	}
	for (auto &report : lost) {
		reports.push_back(std::move(report));
	}
	return reports;
}

void ScanRun::CompleteReports(vector<ScanNodeReport> &reports) {
	auto stats = distributor->Stats();
	auto delivered = stream->NodeStats();
	for (auto &report : reports) {
		report.scan_id = scan->scan_id;
		auto &node = stats[report.node_id];
		report.task_requests = node.requests;
		report.splits = node.splits;
		report.stolen = node.stolen;
		report.runtime_filters = runtime_filter_count;
		report.split_rows = node.split_rows;
		report.split_bytes = node.split_bytes;
		auto entry = delivered.find(report.node_id);
		if (report.error.empty() && entry != delivered.end()) {
			report.bytes = entry->second.bytes;
			report.elapsed_us = entry->second.elapsed_us < 0 ? -1 : startup_us + entry->second.elapsed_us;
		}
	}
	for (auto &report : left_out) {
		reports.push_back(report);
	}
}

vector<ScanNodeReport> ScanRun::NodeReports() {
	auto reports = WorkerReports();
	CompleteReports(reports);
	return reports;
}

double ScanRun::Progress() {
	return distributor->Progress();
}

WorkerStream &ScanRun::Stream() {
	return *stream;
}

} // namespace skein
