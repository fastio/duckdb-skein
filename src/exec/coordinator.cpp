#include "skein/exec/coordinator.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"

#include "skein/errors.hpp"
#include "skein/exec/exchange.hpp"
#include "skein/exec/filter_collector.hpp"
#include "skein/exec/gather.hpp"
#include "skein/exec/late_filter.hpp"
#include "skein/exec/local_worker.hpp"
#include "skein/exec/ordered_merge.hpp"
#include "skein/exec/remote_exec.hpp"
#include "skein/exec/receiver.hpp"
#include "skein/exec/remote_worker.hpp"
#include "skein/exec/rpc_worker.hpp"
#include "skein/exec/scheduler.hpp"
#include "skein/exec/stage_gates.hpp"
#include "skein/exec/stage_graph.hpp"
#include "skein/exec/stage_stops.hpp"
#include "skein/exec/topn_bounds.hpp"
#include "skein/exec/worker_stream.hpp"
#include "skein/planner/runtime_filter.hpp"
#include "skein/planner/session.hpp"
#include "skein/settings.hpp"
#include "skein/rpc/node_health.hpp"
#include "skein/rpc/protocol.hpp"
#include "skein/rpc/rpc_pool.hpp"

#include <algorithm>
#include <chrono>
#include <thread>

namespace skein {

using namespace duckdb;

//! Bytes a scan buffers between its workers and skein_gather before the workers are held back
static idx_t GatherBufferBytes(ClientContext &context) {
	return UBigIntSetting(context, "skein_gather_buffer_bytes", DEFAULT_GATHER_BUFFER_BYTES);
}

#ifdef SKEIN_TESTING
bool ParseFilterReportCorrupt(const string &text, idx_t &filter, idx_t &task) {
	auto colon = text.find(':');
	if (colon == string::npos) {
		return false;
	}
	vector<string> parts {text.substr(0, colon), text.substr(colon + 1)};
	for (auto &part : parts) {
		if (part.empty() || part.size() > 9 || !std::all_of(part.begin(), part.end(), StringUtil::CharacterIsDigit)) {
			return false;
		}
	}
	filter = std::stoull(parts[0]);
	task = std::stoull(parts[1]);
	return true;
}
#endif

//! How long after the statement's time is up a worker stops its sub-query by itself: the initiator cancels it at
//! that time, and its clock need not agree with the worker's to the second
static constexpr int64_t WORKER_DEADLINE_GRACE_US = 30 * 1000 * 1000;
//! How long LostNode waits for the nodes of a scan that failed
static constexpr int LOST_NODE_PING_MS = 2000;

//! Whether `host` only reaches the machine it is used on
static bool IsLoopback(const string &host) {
	return StringUtil::StartsWith(host, "127.") || StringUtil::CIEquals(host, "localhost");
}

//! Every node of a cluster listens, the one that starts a statement too: the nodes it names connect to each other
//! and to it (the rows a worker of this process produces are read from here). Returns the listener of this
//! process; throws when it has none, or one the nodes in `cluster_nodes` cannot reach.
static shared_ptr<SkeinServer> RequireListener(ClientContext &context, const vector<NodeAddress> &cluster_nodes) {
	auto server = SkeinServer::Get(*context.db);
	if (!server) {
		throw InvalidInputException(
		    "skein: this node has no listener. Every node of a cluster listens on an address the other nodes can "
		    "connect to, also the node a statement is run on: set skein_listen_address and skein_port (0 picks a "
		    "free port) before a statement uses skein_cluster_nodes");
	}
	auto address = server->Address();
	if (IsLoopback(address.substr(0, address.rfind(':')))) {
		for (auto &node : cluster_nodes) {
			if (!IsLoopback(node.host)) {
				throw InvalidInputException(
				    "skein: this node listens on %s, which node %s cannot connect to: set skein_listen_address to an "
				    "address of this node the other nodes can reach, before skein_port",
				    address, node.ToString());
			}
		}
	}
	return server;
}

//! Of `listed` nodes, how many a scan uses when they all answer: skein_max_nodes (`max_nodes`) of them, 0: all
static idx_t UsableNodes(idx_t listed, idx_t max_nodes) {
	return max_nodes > 0 ? MinValue(listed, max_nodes) : listed;
}

idx_t ConfiguredWorkerCount(ClientContext &context) {
	return LocalWorkerCount(context) + UsableNodes(ClusterNodes(context).size(), MaxScanNodes(context));
}

idx_t StageRowsPerTask(ClientContext &context) {
	return UBigIntSetting(context, "skein_stage_rows_per_task", DEFAULT_STAGE_ROWS_PER_TASK);
}

idx_t StageRowsPerThread(ClientContext &context) {
	return UBigIntSetting(context, "skein_stage_rows_per_thread", DEFAULT_STAGE_ROWS_PER_THREAD);
}

idx_t StageNodeThreads(ClientContext &context) {
	auto threads = NumericCast<idx_t>(TaskScheduler::GetScheduler(context).NumberOfThreads());
	auto worker_threads = UBigIntSetting(context, "skein_worker_threads", DEFAULT_WORKER_THREADS);
	if (worker_threads > 0) {
		threads = MinValue(threads, worker_threads);
	}
	return MaxValue<idx_t>(1, threads);
}

#ifdef SKEIN_TESTING
//! skein_test_single_node: 'local' puts every SINGLE stage on a worker of this process (this node first), 'remote'
//! on a node that is not this one (`self`); otherwise invalid, and each goes where its graph id hashes to
static optional_idx TestSingleNode(ClientContext &context, const StageGraph &graph, const string &self) {
	auto where = StringSetting(context, "skein_test_single_node", string());
	if (where.empty()) {
		return optional_idx();
	}
	optional_idx local;
	for (idx_t i = 0; i < graph.nodes.size(); i++) {
		auto &worker_id = graph.nodes[i].worker_id;
		const bool here = worker_id == self || StringUtil::StartsWith(worker_id, "local-");
		if (where == "remote" && !here) {
			return i;
		}
		if (where == "local" && here && (!local.IsValid() || worker_id == self)) {
			local = i;
		}
	}
	if (where == "local" && local.IsValid()) {
		return local;
	}
	throw InvalidInputException("skein_test_single_node is '%s', and no worker of the statement is %s", where,
	                            where == "local" ? "on this node" : "on another node");
}
#endif

//! Of a stage that waits for runtime filters: what its scan's splits are listed with once it may run
struct ScanRun::GatedScan {
	mutex lock;
	shared_ptr<const TableFilterSet> filters;
	//! The build side of a filter has no row: the scan returns nothing, its splits are not handed out
	bool empty = false;
	idx_t pruned_splits = 0;
	//! What the filters that came after the stage was let run without them left out of what was not handed out
	idx_t late_pruned_splits = 0;
	//! Lists the splits with the planned filters and `filters`; set before the scan starts
	std::function<unique_ptr<SplitIterator>(optional_ptr<const TableFilterSet> filters, bool empty, idx_t &pruned)>
	    list;
};

namespace {

class NoSplits : public SplitIterator {
public:
	bool Next(SplitDesc &) override {
		return false;
	}
};

//! The splits of the scan of stage `stage`, listed with `planned` and `released` together. `empty`: none, those
//! listed count in `pruned`, as do those the filters left out (when the iterator can tell).
unique_ptr<SplitIterator> ListGatedScan(ClientContext &context, const DistributedScan &scan, idx_t stage,
                                        optional_ptr<const TableFilterSet> planned,
                                        optional_ptr<const TableFilterSet> released, bool empty, idx_t &pruned) {
	unique_ptr<TableFilterSet> pruning;
	if (planned) {
		pruning = CopyFilters(*planned);
	}
	if (released) {
		if (!pruning) {
			pruning = make_uniq<TableFilterSet>();
		}
		for (auto &entry : *released) {
			pruning->PushFilter(entry.GetIndex(),
			                    ExpressionFilter::GetExpressionFilter(entry.Filter(), "skein").Copy());
		}
	}
	vector<ColumnIndex> columns;
	SplitIteratorInput input {context, columns, pruning.get()};
	auto iterator = scan.stages[stage].scan->make_split_iterator(input);
	pruned = released ? iterator->PrunedSplits() : 0;
	if (empty) {
		SplitDesc split;
		while (iterator->Next(split)) {
			pruned++;
		}
		iterator = make_uniq<NoSplits>();
	}
	return iterator;
}


//! The nodes of `cluster_nodes` the scan runs on: those that answer now, at most `usable_nodes` of them. A node that
//! cannot be reached or runs another build is left out: a report of it goes to `left_out`, its error to
//! `unreachable`. One that fails later fails the query.
vector<NodeStatus> ProbePeers(ClientContext &context, const vector<NodeAddress> &cluster_nodes, idx_t usable_nodes,
                              const string &scan_id, vector<ScanNodeReport> &left_out, string &unreachable) {
	vector<NodeStatus> peers;
	for (auto &status : ProbeNodes(context, cluster_nodes)) {
		if (peers.size() >= usable_nodes) {
			break;
		}
		if (status.error.empty()) {
			peers.push_back(std::move(status));
			continue;
		}
		ScanNodeReport report;
		report.scan_id = scan_id;
		report.node_id = status.address.ToString();
		report.error = status.error;
		unreachable += (unreachable.empty() ? "" : "; ") + report.error;
		left_out.push_back(std::move(report));
	}
	return peers;
}

//! Adds what the joins above know about the rows of the first stage scan by now (`runtime_filters`) to the plans of
//! the stages that scan it: it prunes files here and filters rows on the workers. Returns those filters, keyed by
//! position in that scan's columns, and counts them in `filter_count`. It is an optimization: when they cannot be
//! shipped, the scan runs as it was planned.
unique_ptr<TableFilterSet> AddRuntimeFilters(ClientContext &context, const DistributedScan &scan,
                                             optional_ptr<const TableFilterSet> runtime_filters, vector<string> &plans,
                                             idx_t &filter_count) {
	unique_ptr<TableFilterSet> filters;
	auto first_scan = scan.FirstScan();
	if (!runtime_filters || !first_scan) {
		return filters;
	}
	for (idx_t s = 0; s < scan.stages.size(); s++) {
		if (scan.stages[s].scan.get() != first_scan.get()) {
			continue;
		}
		try {
			filters = MaterializeRuntimeFilters(*runtime_filters);
			if (filters) {
				plans[s] = AddScanFilters(context, plans[s], first_scan->scan_table_index, *filters);
				filter_count += filters->FilterCount();
			}
		} catch (std::exception &ex) {
			RethrowIfFatal(ex);
			LogSwallowed(context, "adding the runtime filters of the joins above to a scan", ex);
			filters.reset();
			plans[s] = scan.stages[s].serialized_plan;
			filter_count = 0;
		}
	}
	return filters;
}

//! How often a node that is lost before any of its rows arrived is replaced: twice at most, never when what it did
//! cannot be done again
idx_t MaxTakeovers(ClientContext &context, const DistributedScan &scan) {
	if (!BoolSetting(context, "skein_retry_lost_workers", DEFAULT_RETRY_LOST_WORKERS)) {
		return 0;
	}
	if (scan.writes) {
		// what the lost node wrote of its splits is there: another node would write those rows again
		return 0;
	}
	if (scan.Exchanges()) {
		// the other workers have already taken in what the lost one produced: it cannot be produced again
		return 0;
	}
	return 2;
}

//! How the splits of the scan are handed out, by the session's settings
DistributorOptions SplitOptions(ClientContext &context) {
	DistributorOptions options;
	options.affinity = BoolSetting(context, "skein_split_affinity", DEFAULT_SPLIT_AFFINITY);
	options.steal_wait_us =
	    NumericCast<int64_t>(UBigIntSetting(context, "skein_steal_wait_ms", DEFAULT_STEAL_WAIT_MS)) * 1000;
	options.wait_timeout_us =
	    NumericCast<int64_t>(UBigIntSetting(context, "skein_split_wait_ms", DEFAULT_SPLIT_WAIT_MS)) * 1000;
	return options;
}

//! What the workers of a scan report to the initiator while they run, and where it goes; each is empty when the scan
//! has nothing to take it
struct WorkerCallbacks {
	FilterReportCallback on_filter;
	StageEndCallback on_stage_end;
	TopNReportCallback on_topn;
	//! As on_topn, for the workers of this process, which hand over the bound as it is
	ExchangeRun::TopNReporter local_topn;
};

WorkerCallbacks MakeWorkerCallbacks(ClientContext &context, const shared_ptr<StageGates> &gates,
                                    const shared_ptr<StageStops> &stops, const shared_ptr<TopNBounds> &topn_bounds) {
	WorkerCallbacks result;
	if (gates) {
		auto reported_to = gates;
#ifdef SKEIN_TESTING
		idx_t corrupt_filter = DConstants::INVALID_INDEX;
		idx_t corrupt_task = DConstants::INVALID_INDEX;
		if (!ParseFilterReportCorrupt(StringSetting(context, "skein_test_filter_report_corrupt", string()),
		                              corrupt_filter, corrupt_task)) {
			corrupt_filter = DConstants::INVALID_INDEX;
		}
		result.on_filter = [reported_to, corrupt_filter, corrupt_task](idx_t filter, idx_t task, const string &values) {
			if (filter == corrupt_filter && task == corrupt_task) {
				reported_to->Report(filter, task, string("\xff", 1));
				return;
			}
			reported_to->Report(filter, task, values);
		};
#else
		result.on_filter = [reported_to](idx_t filter, idx_t task, const string &values) {
			reported_to->Report(filter, task, values);
		};
#endif
	}
	if (stops) {
		auto stopped_by = stops;
		result.on_stage_end = [stopped_by](idx_t stage, idx_t task) {
			stopped_by->ReaderEnded(stage, task);
		};
	}
	if (topn_bounds) {
		auto bounds = topn_bounds;
		result.on_topn = [bounds](idx_t stage, const string &bound) {
			Value value;
			// (an optimization: a bound that cannot be read is left out. Not thrown on the thread that answers the
			// worker; not logged either: the database is not held here)
			try {
				value = DecodeTopNBound(bound);
			} catch (std::exception &) {
				CountSwallowed();
				return;
			}
			bounds->Report(stage, value);
		};
		result.local_topn = [bounds](idx_t stage, const Value &bound) {
			bounds->Report(stage, bound);
		};
	}
	return result;
}

//! What every remote worker of the scan is sent, before the stage graph of each: `plan` is the sub-plan of a scan
//! without exchanges. `deadline`: when the statement's time is up, if it has a limit.
SubqueryRequest WorkerRequest(ClientContext &context, const DistributedScan &scan, const SessionSnapshot &session,
                              const string &query_id, const string &plan, const string &reply_address,
                              idx_t peer_count, optional<std::chrono::steady_clock::time_point> deadline) {
	SubqueryRequest request;
	request.query_id = query_id;
	request.initial_query_id = session.statement_id;
	request.role = QueryRole::WORKER;
	if (deadline) {
		// This node cancels the sub-queries when the statement's time is up. A worker stops by itself some time
		// after that: when this node is held up or cut off then, nobody else tells it.
		auto left_us =
		    std::chrono::duration_cast<std::chrono::microseconds>(*deadline - std::chrono::steady_clock::now()).count();
		request.deadline_us =
		    Timestamp::GetCurrentTimestamp().value + MaxValue<int64_t>(left_us, 0) + WORKER_DEADLINE_GRACE_US;
	}
	request.settings = session.settings;
	request.extensions = session.extensions;
	request.secrets = session.secrets;
	request.test_expire_secrets = session.test_expire_secrets;
	if (!scan.Exchanges()) {
		request.plan = plan;
		request.plan_text = scan.Root().plan_text;
		request.output_order = scan.gather_order;
	}
	request.output_types = scan.Root().output_types;
	auto build = LocalBuild(string());
	request.protocol_version = build.protocol_version;
	request.duckdb_source_id = build.duckdb_source_id;
	request.skein_version = build.skein_version;
	request.reply_address = reply_address;
	// (the workers of this process hand their rows over as they are, without a window)
	request.gather_senders = peer_count;
	request.gather_buffer_bytes = GatherBufferBytes(context);
	return request;
}

//! Waits until `until`; throws InterruptException once the query is interrupted. (DuckDB's interrupt is a flag
//! with nothing to wait on: it is looked at every millisecond, for at most the backoff of an admission retry.)
void WaitUnlessInterrupted(ClientContext &context, std::chrono::steady_clock::time_point until) {
	while (std::chrono::steady_clock::now() < until) {
		if (context.IsInterrupted()) {
			throw InterruptException();
		}
		std::this_thread::sleep_for(std::chrono::milliseconds(1));
	}
}

} // namespace

void ScanRun::MakeDistributors(ClientContext &context, optional_ptr<const TableFilterSet> filters,
                               const vector<string> &node_ids, const DistributorOptions &options,
                               vector<string> &table_locations) {
	auto first_scan = scan->FirstScan();
	vector<ColumnIndex> no_columns;
	vector<string> shared_ids;
	vector<string> broadcast_locations;
	vector<std::pair<string, unique_ptr<SplitIterator>>> broadcast_iterators;
	for (idx_t s = 0; s < scan->stages.size(); s++) {
		auto &stage = scan->stages[s];
		if (stage.scan && scan->Exchanges() && !stage.start_after.empty()) {
			// Its splits are listed once the stage may run, with the filters it was let run with: the files they
			// exclude are not handed out.
			auto gated = make_shared_ptr<GatedScan>();
			shared_ptr<TableFilterSet> planned;
			if (stage.scan.get() == first_scan.get() && filters) {
				planned = CopyFilters(*filters);
			}
			auto listed = scan;
			gated->list = [&context, listed, s, planned](optional_ptr<const TableFilterSet> released, bool empty,
			                                             idx_t &pruned) {
				return ListGatedScan(context, *listed, s, planned.get(), released, empty, pruned);
			};
			auto make_iterator = [gated]() -> unique_ptr<SplitIterator> {
				shared_ptr<const TableFilterSet> released;
				bool empty;
				{
					lock_guard<mutex> guard(gated->lock);
					released = gated->filters;
					empty = gated->empty;
				}
				idx_t pruned = 0;
				auto iterator = gated->list(released.get(), empty, pruned);
				lock_guard<mutex> guard(gated->lock);
				gated->pruned_splits = pruned;
				return iterator;
			};
			distributors.push_back(make_shared_ptr<AffinityDistributor>(
			    std::function<unique_ptr<SplitIterator>()>(std::move(make_iterator)), node_ids, options));
			gated_scans.push_back(std::move(gated));
			distributor_stages.push_back(s);
			shared_ids.push_back(stage.scan->scan_id);
			table_locations.push_back(stage.scan->table_location);
		} else if (stage.scan) {
			// (the runtime filters are those of the first stage scan)
			auto stage_filters = stage.scan.get() == first_scan.get() ? filters.get() : nullptr;
			SplitIteratorInput input {context, no_columns, stage_filters};
			distributors.push_back(
			    make_shared_ptr<AffinityDistributor>(stage.scan->make_split_iterator(input), node_ids, options));
			gated_scans.push_back(nullptr);
			distributor_stages.push_back(s);
			shared_ids.push_back(stage.scan->scan_id);
			table_locations.push_back(stage.scan->table_location);
		}
		SplitIteratorInput broadcast_input {context, no_columns, nullptr};
		for (auto &broadcast : stage.broadcasts) {
			broadcast_iterators.emplace_back(broadcast.scan_id, broadcast.make_split_iterator(broadcast_input));
			broadcast_locations.push_back(broadcast.table_location);
		}
	}
	table_locations.insert(table_locations.end(), scan->write_locations.begin(), scan->write_locations.end());
	table_locations.insert(table_locations.end(), broadcast_locations.begin(), broadcast_locations.end());
	if (distributors.size() == 1 && broadcast_iterators.empty()) {
		splits = distributors[0];
		return;
	}
	router = make_shared_ptr<ScanRouter>();
	for (idx_t i = 0; i < distributors.size(); i++) {
		router->AddShared(shared_ids[i], distributors[i]);
	}
	for (auto &broadcast : broadcast_iterators) {
		router->AddBroadcast(broadcast.first, std::move(broadcast.second));
	}
	splits = router;
}

void ScanRun::MakeStageControls(ClientContext &context, const StageGraph &graph) {
	if (StageGates::Needed(graph)) {
		// A filter complete only after its stage was let run without it prunes the splits not handed out yet
		const bool late_filters = BoolSetting(context, "skein_late_runtime_filters", DEFAULT_LATE_RUNTIME_FILTERS);
		StageGates::ReleaseCallback late;
		if (late_filters) {
			late = [this](idx_t stage, shared_ptr<const TableFilterSet> stage_filters, bool empty) {
				// the workers filter the splits they open from now on, those already handed out among them
				if (stage_filters) {
					for (auto &worker : workers) {
						worker->ReleaseStage(stage, stage_filters);
					}
				}
				// Listing can read manifests: on the thread of the splits, not on the one that reported
				for (idx_t d = 0; d < distributors.size(); d++) {
					if (distributor_stages[d] != stage || !gated_scans[d]) {
						continue;
					}
					auto distributor = distributors[d];
					auto gated = gated_scans[d];
					service->Post([distributor, gated, stage_filters, empty](bool run) {
						if (!run) {
							return;
						}
						idx_t pruned = 0;
						try {
							pruned = distributor->Refine([&]() {
								idx_t listed_out = 0;
								return gated->list(stage_filters.get(), empty, listed_out);
							});
						} catch (std::exception &) {
							// (an optimization: the splits are handed out as they were. Not thrown on the thread
							// of the splits; not logged either: the database is not held here)
							CountSwallowed();
							return;
						}
						lock_guard<mutex> guard(gated->lock);
						gated->late_pruned_splits += pruned;
					});
				}
			};
		}
		// (only once armed, when every worker is there; never after the gates have stopped)
		gates = make_shared_ptr<StageGates>(
		    graph,
		    [this](idx_t stage, shared_ptr<const TableFilterSet> stage_filters, bool empty) {
			    // the splits first: the workers ask for them once they have been let run
			    for (idx_t d = 0; d < distributors.size(); d++) {
				    if (distributor_stages[d] != stage || !gated_scans[d]) {
					    continue;
				    }
				    {
					    lock_guard<mutex> guard(gated_scans[d]->lock);
					    gated_scans[d]->filters = stage_filters;
					    gated_scans[d]->empty = empty;
				    }
				    distributors[d]->Release();
			    }
			    for (auto &worker : workers) {
				    worker->ReleaseStage(stage, stage_filters);
			    }
		    },
		    std::move(late));
	}
	stops = make_shared_ptr<StageStops>(graph);
	if (TopNBounds::Needed(graph)) {
		topn_bounds = make_shared_ptr<TopNBounds>(graph);
	}
}

void ScanRun::ArmStageControls() {
	if (gates) {
		gates->Arm();
	}
	vector<ScanWorker *> targets;
	for (auto &worker : workers) {
		targets.push_back(worker.get());
	}
	if (stops) {
		stops->Arm(targets);
	}
	if (topn_bounds) {
		topn_bounds->Arm(std::move(targets));
	}
}

//! The watch of a ScanRun, as a state machine on timers: nothing waits for a time or for the answers of the nodes on
//! a thread of its own. A TimedTask (brpc's timer thread, then the rpc pool) wakes it at the deadline of the
//! statement or when the nodes are to be asked next; the nodes are asked with PingNodesAsync, whose answer runs it
//! again. At most one round of pings is under way at a time.
//!
//! Lifetime: the timer and the answer of a round hold only a weak_ptr to the watch, and what they do to the run
//! they do between Enter and Leave. Stop (from ~ScanRun, before the workers, the stream and the service go) takes
//! the timer back, gives up the pings under way and waits for whatever entered to leave; after it nothing enters,
//! so a timer or an answer that comes later finds the watch stopped, or gone, and touches nothing of the run.
class ScanWatch : public enable_shared_from_this<ScanWatch> {
public:
	using clock = std::chrono::steady_clock;

	//! `timeout_ms` (skein_query_timeout_ms; 0: none): fails the scan when the statement's time is up, at
	//! `deadline`. `node_timeout_ms` (skein_node_timeout_ms; 0: nodes are not asked): asks the nodes of the
	//! sub-queries that still run whether they are there, and gives up the sub-query of a node that has not
	//! answered for that long (ScanWorker::Abandon).
	ScanWatch(ScanRun &run_p, clock::time_point deadline_p, idx_t timeout_ms_p, idx_t node_timeout_ms_p)
	    : run(run_p), deadline(deadline_p), timeout_ms(timeout_ms_p), node_timeout_ms(node_timeout_ms_p),
	      // A node is asked three times within its time: one answer that is late or lost does not give it up
	      interval(std::chrono::milliseconds(MaxValue<idx_t>(node_timeout_ms_p / 3, 100))),
	      node_timeout(std::chrono::milliseconds(node_timeout_ms_p)), started(clock::now()),
	      pings(make_shared_ptr<PingCancel>()), timed(timeout_ms_p > 0), asks(node_timeout_ms_p > 0),
	      next_ask(started + interval) {
	}

	//! Sets the first timer; once the watch is owned by a shared_ptr
	void Start() {
		lock_guard<mutex> guard(lock);
		Arm();
	}

	//! Nothing of the watch runs after this returns: the timer is taken back, the pings under way are given up
	//! (their answers find the watch stopped), and a timer or an answer that runs already is waited for
	void Stop() {
		unique_ptr<TimedTask> ending;
		{
			lock_guard<mutex> guard(lock);
			stopped = true;
			ending = std::move(timer);
		}
		// (a timer that runs already finds the watch stopped, unless it entered before: that one is waited for)
		ending.reset();
		// (the answer of a round does not wait for a node that does not answer)
		pings->Cancel();
		unique_lock<mutex> guard(lock);
		left.wait(guard, [&]() { return busy == 0; });
	}

private:
	//! Between Enter and Leave, the run is there: Stop waits for it. False once the watch is stopped.
	bool Enter() {
		lock_guard<mutex> guard(lock);
		if (stopped) {
			return false;
		}
		busy++;
		return true;
	}

	void Leave() {
		lock_guard<mutex> guard(lock);
		D_ASSERT(busy > 0);
		if (--busy == 0) {
			left.notify_all();
		}
	}

	//! Leaves whatever happens: a Stop must not wait for one that threw
	struct Entered {
		explicit Entered(ScanWatch &watch_p) : watch(watch_p) {
		}
		~Entered() {
			watch.Leave();
		}
		ScanWatch &watch;
	};

	//! Sets the timer for what comes first: the deadline of the statement, or the next round of pings when none
	//! is under way (its answer sets it again). Under `lock`.
	void Arm() {
		if (stopped) {
			return;
		}
		bool waits = false;
		clock::time_point wake;
		if (timed) {
			wake = deadline;
			waits = true;
		}
		if (asks && !asking) {
			wake = waits ? MinValue(wake, next_ask) : next_ask;
			waits = true;
		}
		if (!waits) {
			timer.reset();
			return;
		}
		// (a timer replaced after it was due may still run: it finds nothing due, and arms the watch again)
		weak_ptr<ScanWatch> self = weak_from_this();
		timer = make_uniq<TimedTask>(wake, [self]() {
			auto watch = self.lock();
			if (watch) {
				watch->Due();
			}
		});
	}

	//! On a thread of the rpc pool, when the timer is up
	void Due() {
		if (!Enter()) {
			return;
		}
		Entered entered(*this);
		const auto now = clock::now();
		bool expired = false;
		bool ask = false;
		{
			lock_guard<mutex> guard(lock);
			if (timed && now >= deadline) {
				timed = false;
				expired = true;
			}
			if (asks && !asking && now >= next_ask) {
				asking = true;
				ask = true;
			}
		}
		if (expired) {
			// The reader fails with this; the scan is then torn down, which cancels the sub-queries.
			WorkerEvent event;
			event.kind = WorkerEventKind::EXCEPTION;
			event.exception_type = EnumUtil::ToString(ExceptionType::INTERRUPT);
			event.message = "skein: the statement ran longer than skein_query_timeout_ms (" +
			                std::to_string(timeout_ms) + " ms); its sub-queries are cancelled";
			// (what its scans waited for, if they did: the difference between a slow statement and a stuck one)
			auto held = run.service->Describe();
			if (!held.empty()) {
				event.message += ". Split requests held: " + held;
			}
			run.stream->Fail(std::move(event));
		}
		if (ask) {
			// (the workers are there from before the watch started until after it has stopped)
			vector<string> addresses;
			for (auto &worker : run.workers) {
				auto address = worker->Address();
				if (!address.empty() && std::find(addresses.begin(), addresses.end(), address) == addresses.end()) {
					addresses.push_back(std::move(address));
				}
			}
			// (the answer may run here, before PingNodesAsync returns: no lock is held)
			weak_ptr<ScanWatch> self = weak_from_this();
			PingNodesAsync(addresses, NumericCast<int>(interval.count()), pings,
			               [self, addresses](vector<string> errors) {
				               auto watch = self.lock();
				               if (watch) {
					               watch->Answered(addresses, errors);
				               }
			               });
		}
		lock_guard<mutex> guard(lock);
		Arm();
	}

	//! On a thread of the rpc pool, once every node of a round answered or failed
	void Answered(const vector<string> &addresses, const vector<string> &errors) {
		if (!Enter()) {
			return;
		}
		Entered entered(*this);
		const auto now = clock::now();
		vector<std::pair<string, string>> silent;
		{
			lock_guard<mutex> guard(lock);
			for (idx_t i = 0; i < addresses.size(); i++) {
				// (every node of the scan answered when it started)
				auto last = answered.emplace(addresses[i], started).first;
				if (errors[i].empty()) {
					last->second = now;
					continue;
				}
				if (now - last->second < node_timeout) {
					continue;
				}
				auto silent_ms = std::chrono::duration_cast<std::chrono::milliseconds>(now - last->second).count();
				silent.emplace_back(addresses[i],
				                    StringUtil::Format("skein: node %s has not answered for %lld ms "
				                                       "(skein_node_timeout_ms = %llu): %s",
				                                       addresses[i], silent_ms, node_timeout_ms, errors[i]));
			}
		}
		for (auto &node : silent) {
			for (auto &worker : run.workers) {
				worker->Abandon(node.first, node.second);
			}
		}
		lock_guard<mutex> guard(lock);
		asking = false;
		next_ask = MaxValue(next_ask + interval, clock::now());
		Arm();
	}

	ScanRun &run;
	const clock::time_point deadline;
	const idx_t timeout_ms;
	const idx_t node_timeout_ms;
	const std::chrono::milliseconds interval;
	const std::chrono::milliseconds node_timeout;
	const clock::time_point started;
	//! The calls of the round under way
	const shared_ptr<PingCancel> pings;

	mutex lock;
	//! Signalled when the last that entered left
	std::condition_variable left;
	//! Stop was called: nothing enters any more, and no timer is set
	bool stopped = false;
	//! Timers and answers that entered and have not left
	idx_t busy = 0;
	//! The deadline has not failed the scan yet
	bool timed;
	const bool asks;
	//! A round of pings is under way
	bool asking = false;
	clock::time_point next_ask;
	unique_ptr<TimedTask> timer;
	//! When each node last answered
	duckdb::map<string, clock::time_point> answered;
};

ScanRun::ScanRun(ClientContext &context, shared_ptr<DistributedScan> scan_p,
                 optional_ptr<const TableFilterSet> runtime_filters)
    : scan(std::move(scan_p)) {
	if (scan->stages.empty()) {
		throw InternalException("skein: a distributed scan without a stage");
	}
	session = context.registered_state->GetOrCreate<InitiatorSessionState>(InitiatorSessionState::KEY);
	auto first_scan = scan->FirstScan();
	const auto table_location = first_scan ? first_scan->table_location : string();
	const auto started = std::chrono::steady_clock::now();
	auto local_count = LocalWorkerCount(context);
	auto cluster_nodes = ClusterNodes(context);
	// (a scan on workers of this process only is no cluster)
	auto server = cluster_nodes.empty() ? nullptr : RequireListener(context, cluster_nodes);
	// With a limit, the nodes are taken in the order the table ranks them: repeated scans of one table keep
	// hitting the caches of the same nodes, and different tables spread over the cluster.
	auto max_nodes = MaxScanNodes(context);
	if (max_nodes > 0) {
		cluster_nodes = RankNodes(cluster_nodes, table_location.empty() ? scan->scan_id : table_location);
	}
	string unreachable;
	auto peers = ProbePeers(context, cluster_nodes, UsableNodes(cluster_nodes.size(), max_nodes), scan->scan_id,
	                        left_out, unreachable);
	auto worker_count = peers.size() + local_count;
	if (worker_count == 0) {
		throw IOException("skein: no worker is available for the distributed scan%s",
		                  unreachable.empty() ? string() : " (" + unreachable + ")");
	}

	vector<string> plans;
	for (auto &stage : scan->stages) {
		plans.push_back(stage.serialized_plan);
	}
	auto filters = AddRuntimeFilters(context, *scan, runtime_filters, plans, runtime_filter_count);
	// The nodes of the scan are fixed before any of them asks for work: the owner of a file is chosen among them.
	vector<string> node_ids;
	for (auto &peer : peers) {
		node_ids.push_back(peer.node_id);
		peer_addresses.push_back(peer.address.ToString());
	}
	for (idx_t i = 0; i < local_count; i++) {
		node_ids.push_back("local-" + std::to_string(i));
	}
	auto options = SplitOptions(context);
	const auto max_takeovers = MaxTakeovers(context, *scan);
	options.remember_handed = max_takeovers > 0 && !peers.empty();
	const idx_t max_rows_to_read = UBigIntSetting(context, "skein_max_rows_to_read", DEFAULT_MAX_ROWS_TO_READ);
	const idx_t max_bytes_to_read = UBigIntSetting(context, "skein_max_bytes_to_read", DEFAULT_MAX_BYTES_TO_READ);
	if (max_rows_to_read > 0 || max_bytes_to_read > 0) {
		// Reads only arrive from workers, which start after the stream exists and have ended before it goes.
		options.on_read = [this, max_rows_to_read, max_bytes_to_read](idx_t rows, idx_t bytes) {
			auto error = session->AddStatementRead(rows, bytes, max_rows_to_read, max_bytes_to_read);
			if (error.empty() || read_limit_hit.exchange(true)) {
				return;
			}
			// As when the statement's time is up: the reader fails, and tearing the scan down cancels the rest.
			WorkerEvent event;
			event.kind = WorkerEventKind::EXCEPTION;
			event.exception_type = EnumUtil::ToString(ExceptionType::OUT_OF_RANGE);
			event.message = std::move(error);
			stream->Fail(std::move(event));
		};
	}
	// A distributor per scan the workers share; the scans a stage reads in full are handed out whole.
	vector<string> table_locations;
	MakeDistributors(context, filters.get(), node_ids, options, table_locations);
	query_id = UUID::ToString(UUID::GenerateRandomUUID());
	unique_ptr<OrderedMerge> merge;
	if (!scan->gather_order.empty()) {
		// a slot per worker, the nodes first: what each sends under when it starts
		vector<string> senders;
		for (idx_t i = 0; i < peers.size(); i++) {
			senders.push_back(RemoteSubqueryId(query_id, i, peers[i].node_id));
		}
		for (idx_t i = 0; i < local_count; i++) {
			senders.push_back("local-" + std::to_string(i));
		}
		merge = make_uniq<OrderedMerge>(std::move(senders), scan->gather_order[0].column, scan->gather_limit,
		                                scan->gather_offset);
	}
	stream = make_shared_ptr<GatherStream>(worker_count, GatherBufferBytes(context), std::move(merge));
	auto delivered_to = splits;
	stream->OnDelivered([delivered_to](const string &node_id) { delivered_to->OnNodeDelivered(node_id); });
	// A statement whose scans wait for splits that nobody takes says so in the log, wherever DuckDB's log goes
	weak_ptr<DatabaseInstance> logged_to = context.db;
	auto logged_query = query_id;
	service = make_shared_ptr<SplitService>(splits, [logged_to, logged_query](const string &held) {
		auto db = logged_to.lock();
		if (db) {
			DUCKDB_LOG_WARNING(*db, "skein query %s: split requests are held and nothing changes: %s", logged_query,
			                   held);
		}
	});
	startup_us =
	    std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - started).count();
	// The workers run the sub-plan in the session this query runs in.
	auto captured = CaptureSession(context, table_locations);
	captured.statement_id = session->StatementId();
	auto worker_session = make_shared_ptr<const SessionSnapshot>(std::move(captured));
	// The workers cannot renew a secret themselves: they ask this session, which lives as long as the scan.
	auto secrets = make_shared_ptr<InitiatorSecrets>(context, table_locations);
	// With more than one stage every worker runs a task of each SOURCE stage, the first nodes those of a FIXED stage
	// (of a SINGLE stage only the worker its graph id hashes to): a stage that is read pushes the rows of each bucket
	// (by the hash of the exchange's keys) to the task that reads it, which has a receiver for them. Every worker runs
	// a task: the nodes push to the workers of this process at the address this process listens on.
	vector<unique_ptr<StageGraph>> graphs(worker_count);
	StageGraph graph;
	// Under a new id each time the nodes are asked for places: what one asking left behind is not in the way
	auto place_graph = [&]() {
		graph.graph_id = UUID::ToString(UUID::GenerateRandomUUID());
#ifdef SKEIN_TESTING
		PlaceSingleStages(graph, TestSingleNode(context, graph, server ? server->NodeId() : string()));
#else
		PlaceSingleStages(graph);
#endif
		for (idx_t w = 0; w < worker_count; w++) {
			graphs[w] = make_uniq<StageGraph>(graph);
			auto &worker_graph = *graphs[w];
			worker_graph.worker_id = graph.nodes[w].worker_id;
			worker_graph.task = NumericCast<int64_t>(w);
			// A worker gets the plans of the stages it runs only (CheckStageGraph): no node takes over the tasks
			// of another once the stages exchange rows (MaxTakeovers), so nobody needs the plans of the rest
			for (idx_t s = 0; s < worker_graph.stages.size(); s++) {
				if (RunsStage(worker_graph, s, w)) {
					worker_graph.stages[s].plan = plans[s];
					worker_graph.stages[s].plan_text = scan->stages[s].plan_text;
				}
			}
		}
		stage_descriptions.clear();
		for (idx_t s = 0; s < scan->stages.size(); s++) {
			stage_descriptions.push_back(DescribeStage(*scan, graph, s));
		}
	};
	if (scan->Exchanges()) {
		graph = BuildStageGraph(*scan, plans, worker_count, StageRowsPerTask(context), StageNodeThreads(context),
		                        StageRowsPerThread(context));
		// (the plans go to the graph of each worker by the stages it runs, from `plans`: the graph copied for
		// each of them carries none)
		for (auto &stage : graph.stages) {
			stage.plan = string();
			stage.plan_text = string();
		}
		graph.join_filters = scan->join_filters;
		graph.filter_wait_ms =
		    UBigIntSetting(context, "skein_runtime_filter_wait_ms", DEFAULT_RUNTIME_FILTER_WAIT_MS);
		for (auto &peer : peers) {
			graph.nodes.push_back({peer.node_id, peer.address.ToString()});
		}
		for (idx_t i = 0; i < local_count; i++) {
			graph.nodes.push_back({"local-" + std::to_string(i), server ? server->Address() : string()});
		}
		place_graph();
		MakeStageControls(context, graph);
	}
	auto callbacks = MakeWorkerCallbacks(context, gates, stops, topn_bounds);

	const idx_t timeout_ms = UBigIntSetting(context, "skein_query_timeout_ms", DEFAULT_QUERY_TIMEOUT_MS);
	const auto deadline = session->StatementStart() + std::chrono::milliseconds(timeout_ms);

	// What every remote worker is sent; with an exchange, each its own part of it
	vector<string> requests(peers.size());
	SubqueryRequest request;
	auto encode_requests = [&]() {
		for (idx_t i = 0; i < peers.size(); i++) {
			if (scan->Exchanges()) {
				request.graph = std::move(graphs[i]);
			}
			requests[i] = EncodeSubquery(request);
		}
	};
	if (!peers.empty()) {
		request = WorkerRequest(context, *scan, *worker_session, query_id, plans[0], server->Address(), peers.size(),
		                        timeout_ms > 0 ? optional<std::chrono::steady_clock::time_point>(deadline) : nullopt);
		encode_requests();
		// The receiver exists before any worker is asked: its rows have somewhere to go.
		receivers = ReceiverRegistry::Get(*context.db);
		receivers->Register(ReceiverKey {query_id, GATHER_RECEIVER_ID}, stream->Receiver());
		scans = ScanRegistry::Get(*context.db);
		scans->Register(query_id,
		                make_shared_ptr<ScanEndpoint>(splits, service, secrets, callbacks.on_filter,
		                                              callbacks.on_stage_end, callbacks.on_topn));
	}
	vector<PrepareTarget> prepared;
	vector<unique_ptr<ExchangeRun>> local_exchanges(local_count);
	// The sub-queries of the nodes are named after it; each time the nodes are asked again, anew
	auto subquery_base = query_id;
	try {
		const auto admission_started = std::chrono::steady_clock::now();
		const idx_t admission_wait_ms =
		    UBigIntSetting(context, "skein_admission_wait_ms", DEFAULT_ADMISSION_WAIT_MS);
		idx_t backoff_ms = 1;
		for (idx_t attempt = 1;; attempt++) {
			// The receivers of the workers of this process first, then those of the nodes (PrepareSubquery): no
			// producer runs before every bucket has somewhere to go.
			for (idx_t i = 0; i < local_count && scan->Exchanges(); i++) {
				local_exchanges[i] =
				    make_uniq<ExchangeRun>(*context.db, std::move(*graphs[peers.size() + i]), *worker_session);
				if (callbacks.on_filter) {
					local_exchanges[i]->SetFilterReporter(callbacks.on_filter);
				}
				if (callbacks.on_stage_end) {
					local_exchanges[i]->SetStageEndReporter(callbacks.on_stage_end);
				}
				if (callbacks.local_topn) {
					local_exchanges[i]->SetTopNReporter(callbacks.local_topn);
				}
			}
			if (gates) {
				gates->Start();
			}
			if (!scan->Exchanges() || peers.empty()) {
				break;
			}
			for (idx_t i = 0; i < peers.size(); i++) {
				prepared.push_back({peers[i].address.ToString(), RemoteSubqueryId(subquery_base, i, peers[i].node_id),
				                    peers[i].node_id, requests[i]});
			}
			string error_type;
			string error;
			bool busy = false;
			if (PrepareSubqueries(prepared, error_type, error, busy)) {
				break;
			}
			prepared.clear();
			auto type = EnumUtil::FromString<ExceptionType>(error_type.c_str());
			if (!busy) {
				throw Exception(type, error);
			}
			// A node without a place for its part: every node lets go of what it prepared, and all of them are
			// asked again in a while. Waiting on the node instead could wait forever for the places of another.
			const auto now = std::chrono::steady_clock::now();
			const auto waited_ms = NumericCast<idx_t>(
			    std::chrono::duration_cast<std::chrono::milliseconds>(now - admission_started).count());
			auto budget_ms = admission_wait_ms;
			if (timeout_ms > 0) {
				auto left_ms = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count();
				budget_ms = MinValue<idx_t>(budget_ms, NumericCast<idx_t>(MaxValue<int64_t>(left_ms, 0)));
			}
			if (waited_ms >= budget_ms) {
				throw Exception(type, error + "; waited " + std::to_string(waited_ms) + " ms");
			}
			for (auto &local_exchange : local_exchanges) {
				local_exchange.reset();
			}
			D_ASSERT(server);
			server->counters->admission_retries++;
			const auto backoff = std::chrono::milliseconds(MinValue(backoff_ms, budget_ms - waited_ms));
			WaitUnlessInterrupted(context, now + backoff);
			backoff_ms = MinValue<idx_t>(backoff_ms * 2, 200);
			subquery_base = query_id + "#" + std::to_string(attempt);
			place_graph();
			encode_requests();
		}
		for (idx_t i = 0; i < peers.size(); i++) {
			workers.push_back(make_uniq<RemoteWorker>(peers[i], peers, max_takeovers, subquery_base, i,
			                                          std::move(requests[i]), stream, splits));
		}
		for (idx_t i = 0; i < local_count; i++) {
			auto node_id = "local-" + std::to_string(i);
			auto source = make_shared_ptr<LocalTaskSource>(*splits, node_id, service);
			workers.push_back(make_uniq<LocalWorker>(*context.db, node_id, scan, plans[0], stream, std::move(source),
			                                         secrets, worker_session, std::move(local_exchanges[i])));
		}
	} catch (...) {
		if (gates) {
			gates->Stop();
		}
		// the prepared sub-queries that were not started are dropped on their nodes
		for (idx_t i = workers.size(); i < prepared.size(); i++) {
			CancelRemoteSubquery(prepared[i].address, prepared[i].subquery_id);
		}
		// The workers already started must not be left waiting for a reader that never comes.
		Stop();
		if (stops) {
			stops->Disarm();
		}
		if (topn_bounds) {
			topn_bounds->Disarm();
		}
		workers.clear();
		Unregister();
		ReleaseIterators();
		throw;
	}
	// A node that stops answering while its sub-query runs (its process is held up, its machine is cut off) closes
	// no connection: the call would wait for it for as long as the statement may run.
	idx_t node_timeout_ms = UBigIntSetting(context, "skein_node_timeout_ms", DEFAULT_NODE_TIMEOUT_MS);
	// (a node that does not end its sub-query once its stages are stopped is given up after as long)
	if (node_timeout_ms > 0) {
		stop_wait_ms = node_timeout_ms;
	}
	if (peers.empty()) {
		node_timeout_ms = 0;
	}
	ArmStageControls();
	session->RunStarted();
	// (last: once it runs, only the destructor stops it, which a constructor that throws does not reach)
	if (timeout_ms > 0 || node_timeout_ms > 0) {
		watch = make_shared_ptr<ScanWatch>(*this, deadline, timeout_ms, node_timeout_ms);
		watch->Start();
	}
}

void ScanRun::RestartedAfter(const string &reason) {
	ScanNodeReport report;
	report.scan_id = scan->scan_id;
	report.node_id = "restart";
	report.error = "the scan started over without a node that was lost: " + reason;
	left_out.push_back(std::move(report));
}

bool ScanRun::LostNode() {
	if (peer_addresses.empty()) {
		return false;
	}
	auto &health = NodeHealth::Instance();
	bool lost = false;
	vector<string> ask;
	for (auto &address : peer_addresses) {
		if (health.ShouldSkip(address)) {
			lost = true;
		} else {
			ask.push_back(address);
		}
	}
	auto errors = PingNodes(ask, LOST_NODE_PING_MS);
	for (idx_t i = 0; i < ask.size(); i++) {
		if (!errors[i].empty()) {
			health.Failed(ask[i], errors[i]);
			lost = true;
		}
	}
	return lost;
}

void ScanRun::Stop() {
	// (first: the ends of the workers that are cancelled now do not reach the reader)
	stream->Close();
	if (receivers) {
		// rows that arrive from now on are answered "closed"
		receivers->Close(ReceiverKey {query_id, GATHER_RECEIVER_ID}, string());
	}
	// The sub-queries before the splits: handing out no more splits waits for a request that is being answered,
	// which lasts as long as the next tasks take to plan, and a worker that was told meanwhile that there are no
	// more would end as if the scan had been read to its end.
	for (auto &worker : workers) {
		worker->Cancel();
	}
	splits->Drain();
}

void ScanRun::StopGraph() {
	// (the stages first: a last stage that finds the reader gone before it was stopped ends as interrupted. The
	// stops of a remote worker travel on another connection than its rows: what it is refused from now on says
	// itself that the reader is done, whichever comes first)
	stops->StopAll();
	stream->Close(true);
	if (receivers) {
		receivers->Close(ReceiverKey {query_id, GATHER_RECEIVER_ID}, string(), true);
	}
	splits->Drain();
}

void ScanRun::Cancel() {
	cancelled = true;
	Stop();
}

void ScanRun::Unregister() {
	// what the workers asked and is still held is answered: there is nothing more
	service->Stop();
	if (scans) {
		scans->Unregister(query_id);
	}
}

ScanRun::~ScanRun() {
	// (before the workers go: a release goes to each of them)
	if (gates) {
		gates->Stop();
	}
	// (it does not wait for a node that does not answer; once it returns, no timer or answer of it touches the run)
	if (watch) {
		watch->Stop();
	}
	// Normal end: every worker has finished and this only waits for them. Error: stop handing out splits, refuse
	// further rows and interrupt the sub-queries. Early end of the reader (a LIMIT above the scan is full): the
	// stages of the graph stop as no longer needed, which fails none of them.
	if (stops && !cancelled && !stream->Succeeded()) {
		StopGraph();
		// What the stopped stages did is known once their workers have ended. A worker that has not ended by then
		// (its node does not answer, or the reader ended on an error and the worker is busy) is cancelled: the
		// watch that would give up a silent node is stopped, and the call has no time limit of its own.
		const auto until = std::chrono::steady_clock::now() + std::chrono::milliseconds(stop_wait_ms);
		for (auto &worker : workers) {
			if (!worker->WaitUntil(until)) {
				worker->Cancel();
			}
		}
	} else {
		Stop();
	}
	auto reports = WorkerReports();
	if (stops) {
		stops->Disarm();
	}
	if (topn_bounds) {
		topn_bounds->Disarm();
	}
	// Every worker has ended after this: what the scheduler and the stream counted is final
	workers.clear();
	Unregister();
	// (here, while the query's session is there)
	ReleaseIterators();
	CompleteReports(reports);
	ScanReport summary;
	summary.scan_id = scan->scan_id;
	auto first_scan = scan->FirstScan();
	summary.table_location = first_scan ? first_scan->table_location : string();
	summary.mode = scan->cut_kind;
	for (idx_t s = 0; s < scan->stages.size(); s++) {
		if (s < stage_descriptions.size()) {
			// the stages one after the other, each under what EXPLAIN says of it
			summary.worker_plan += StringUtil::Format("%sStage %llu, %s:\n", s == 0 ? "" : "\n", s,
			                                          StringUtil::Join(stage_descriptions[s], ", "));
		}
		summary.worker_plan += scan->stages[s].plan_text;
	}
	summary.startup_us = startup_us;
	auto first_rows_us = stream->FirstRowsUs();
	summary.first_rows_us = first_rows_us < 0 ? -1 : startup_us + first_rows_us;
	summary.total_us = startup_us + stream->ElapsedUs();
	session->Report(std::move(summary), std::move(reports));
}

vector<ScanNodeReport> ScanRun::WorkerReports() {
	vector<ScanNodeReport> reports;
	vector<ScanNodeReport> lost;
	const idx_t stage_count = scan->stages.size();
	for (auto &worker : workers) {
		const auto node_id = worker->NodeId();
		const auto exchanged = worker->Stages();
		const auto peak_memory_bytes = worker->PeakMemoryBytes();
		for (idx_t s = 0; s < stage_count; s++) {
			ScanNodeReport report;
			report.node_id = node_id;
			report.stage = s;
			report.peak_memory_bytes = peak_memory_bytes;
			// (the last stage returns the rows of the sub-query)
			report.rows = s + 1 == stage_count ? worker->Rows() : 0;
			if (s < exchanged.size()) {
				report.exchange_rows_out = exchanged[s].out;
				report.exchange_rows_in = exchanged[s].in;
				report.exchange_bytes_out = exchanged[s].bytes_out;
				report.spill_bytes = exchanged[s].spill_bytes;
				report.late_filter_splits = exchanged[s].late_filter_splits;
				report.topn_filter_splits = exchanged[s].topn_filter_splits;
				report.stopped = exchanged[s].stopped;
				report.has_start = exchanged[s].has_start;
				report.start = exchanged[s].start;
			}
			reports.push_back(std::move(report));
		}
		for (auto &name : worker->Lost()) {
			ScanNodeReport gone;
			gone.node_id = name;
			gone.error = "lost before any of its rows arrived; what it was handed ran again (" + node_id + ")";
			lost.push_back(std::move(gone));
		}
	}
	for (auto &report : lost) {
		reports.push_back(std::move(report));
	}
	return reports;
}

void ScanRun::ReleaseIterators() {
	if (router) {
		router->ReleaseIterators();
	}
	for (auto &distributor : distributors) {
		distributor->ReleaseIterator();
	}
}

void ScanRun::CompleteReports(vector<ScanNodeReport> &reports) {
	// What a scan handed out and what was read of it belongs to the stage of the scan
	duckdb::map<std::pair<string, idx_t>, NodeScanStats> stats;
	for (idx_t d = 0; d < distributors.size(); d++) {
		for (auto &entry : distributors[d]->Stats()) {
			auto &node = stats[std::make_pair(entry.first, distributor_stages[d])];
			node.requests += entry.second.requests;
			node.splits += entry.second.splits;
			node.stolen += entry.second.stolen;
			node.split_rows += entry.second.split_rows;
			node.split_bytes += entry.second.split_bytes;
			node.read_rows += entry.second.read_rows;
			node.read_bytes += entry.second.read_bytes;
			node.scan_rows_out += entry.second.scan_rows_out;
			node.runtime_filters += entry.second.runtime_filters;
		}
	}
	auto delivered = stream->NodeStats();
	// (the runtime filters are those of the first stage scan)
	idx_t filtered_stage = distributor_stages.empty() ? 0 : distributor_stages[0];
	auto first_scan = scan->FirstScan();
	for (idx_t s = 0; s < scan->stages.size(); s++) {
		if (first_scan && scan->stages[s].scan.get() == first_scan.get()) {
			filtered_stage = s;
			break;
		}
	}
	for (auto &report : reports) {
		report.scan_id = scan->scan_id;
		auto &node = stats[std::make_pair(report.node_id, report.stage)];
		report.task_requests = node.requests;
		report.splits = node.splits;
		report.stolen = node.stolen;
		// (those of the initiator, and those the joins of the stage's own plan put on its scans)
		report.runtime_filters = (report.stage == filtered_stage ? runtime_filter_count : 0) + node.runtime_filters;
		report.split_rows = node.split_rows;
		report.split_bytes = node.split_bytes;
		report.read_rows = node.read_rows;
		report.read_bytes = node.read_bytes;
		report.scan_rows_out = node.scan_rows_out;
		report.filter_wait_us = gates ? gates->WaitUs(report.stage) : 0;
		if (report.error.empty() && gates) {
			report.filter_degraded = gates->Degraded(report.stage);
			// (the filters the stage was let run with: the same for each of its workers)
			report.runtime_filters += gates->FilterColumns(report.stage);
			for (idx_t d = 0; d < distributors.size(); d++) {
				if (distributor_stages[d] == report.stage && gated_scans[d]) {
					lock_guard<mutex> guard(gated_scans[d]->lock);
					report.filter_pruned_splits += gated_scans[d]->pruned_splits + gated_scans[d]->late_pruned_splits;
					report.late_filter_pruned_splits += gated_scans[d]->late_pruned_splits;
				}
			}
		}
		auto entry = delivered.find(report.node_id);
		if (report.error.empty() && entry != delivered.end()) {
			// (the time is that of the worker's sub-query, the same for each of its stages)
			report.bytes = report.stage + 1 == scan->stages.size() ? entry->second.bytes : 0;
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
	// of several scans: the mean of those that can tell
	double sum = 0;
	idx_t known = 0;
	for (auto &distributor : distributors) {
		auto progress = distributor->Progress();
		if (progress >= 0) {
			sum += progress;
			known++;
		}
	}
	return known == 0 ? -1 : sum / double(known);
}

WorkerStream &ScanRun::Stream() {
	return *stream;
}

bool ScanRun::Succeeded() {
	return stream->Succeeded();
}

} // namespace skein
