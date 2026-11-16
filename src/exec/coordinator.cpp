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
	}
}

void InitiatorSessionState::Report(vector<ScanNodeReport> reports) {
	lock_guard<mutex> guard(lock);
	for (auto &report : reports) {
		finished.push_back(std::move(report));
	}
}

vector<ScanNodeReport> InitiatorSessionState::Last() {
	lock_guard<mutex> guard(lock);
	return last;
}

void InitiatorSessionState::SetCuts(vector<CutNote> notes) {
	lock_guard<mutex> guard(lock);
	cuts = std::move(notes);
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
	auto local_count = LocalWorkerCount(context);
	// Connect first: the scan runs on the nodes that answer now. A node that cannot be reached or runs another
	// build is left out; one that fails later fails the query.
	struct Peer {
		unique_ptr<Link> link;
		string node_id;
	};
	vector<Peer> peers;
	string unreachable;
	for (auto &address : ClusterNodes(context)) {
		try {
			HelloFrame hello;
			auto link = ConnectNode(address, hello);
			peers.push_back({std::move(link), hello.node_id});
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
				plan = AddScanFilters(context, scan->serialized_plan, *filters);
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
		node_ids.push_back(peer.node_id);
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
	distributor = make_shared_ptr<AffinityDistributor>(scan->make_split_iterator(input), std::move(node_ids),
	                                                    std::move(options));
	stream = make_shared_ptr<QueueWorkerStream>(worker_count, worker_count * StreamCapacityPerWorker(context));
	auto query_id = "q" + std::to_string(++query_counter);
	// The workers run the sub-plan in the session this query runs in.
	auto worker_session = make_shared_ptr<const SessionSnapshot>(CaptureSession(context, scan->table_location));
	// The workers cannot renew a secret themselves: they ask this session, which lives as long as the scan.
	auto secrets = make_shared_ptr<InitiatorSecrets>(context, scan->table_location);
	try {
		for (auto &peer : peers) {
			workers.push_back(
			    make_uniq<RemoteWorker>(std::move(peer.link), peer.node_id, query_id, scan, plan, stream,
			                            distributor, secrets, worker_session));
		}
		for (idx_t i = 0; i < local_count; i++) {
			auto node_id = "local-" + std::to_string(i);
			auto source = make_shared_ptr<LocalTaskSource>(*distributor, node_id);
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
	distributor->Drain();
	stream->Close();
	for (auto &worker : workers) {
		worker->Cancel();
	}
}

ScanRun::~ScanRun() {
	// Normal end: every worker has finished and this only joins. Early end (LIMIT satisfied, error, cancel): stop
	// handing out splits, refuse further rows and interrupt the sub-queries.
	Stop();
	vector<ScanNodeReport> reports;
	auto stats = distributor->Stats();
	for (auto &worker : workers) {
		ScanNodeReport report;
		report.scan_id = scan->scan_id;
		report.node_id = worker->NodeId();
		auto &node = stats[report.node_id];
		report.task_requests = node.requests;
		report.splits = node.splits;
		report.stolen = node.stolen;
		report.runtime_filters = runtime_filter_count;
		reports.push_back(std::move(report));
	}
	// Joins the worker threads
	for (idx_t i = 0; i < workers.size(); i++) {
		auto rows = workers[i]->Rows();
		workers[i].reset();
		reports[i].rows = rows;
	}
	workers.clear();
	for (auto &report : left_out) {
		reports.push_back(std::move(report));
	}
	session->Report(std::move(reports));
}

WorkerStream &ScanRun::Stream() {
	return *stream;
}

} // namespace skein
