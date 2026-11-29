#include "skein/exec/coordinator.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"

#include "skein/exec/exchange.hpp"
#include "skein/exec/filter_collector.hpp"
#include "skein/exec/gather.hpp"
#include "skein/exec/local_worker.hpp"
#include "skein/exec/ordered_merge.hpp"
#include "skein/exec/remote_exec.hpp"
#include "skein/exec/receiver.hpp"
#include "skein/exec/remote_worker.hpp"
#include "skein/exec/rpc_worker.hpp"
#include "skein/exec/scheduler.hpp"
#include "skein/exec/stage_graph.hpp"
#include "skein/exec/worker_stream.hpp"
#include "skein/planner/runtime_filter.hpp"
#include "skein/planner/session.hpp"
#include "skein/rpc/node_health.hpp"
#include "skein/rpc/protocol.hpp"

#include <algorithm>
#include <chrono>
#include <thread>

namespace skein {

using namespace duckdb;

//! Bytes a scan buffers between its workers and skein_gather before the workers are held back
static idx_t GatherBufferBytes(ClientContext &context) {
	Value value;
	if (!context.TryGetCurrentSetting("skein_gather_buffer_bytes", value) || value.IsNull()) {
		return 32ULL * 1024 * 1024;
	}
	return UBigIntValue::Get(value.DefaultCastAs(LogicalType::UBIGINT));
}

void InitiatorSessionState::StatementBegin(ClientContext &) {
	lock_guard<mutex> guard(lock);
	// (scans of the statement before that are still open, behind a result nobody reads, are not waited for)
	WriteRecord(true);
	statement_scans.clear();
	statement_cut = false;
	statement_start = std::chrono::steady_clock::now();
	statement_id = UUID::ToString(UUID::GenerateRandomUUID());
	statement_read_rows = 0;
	statement_read_bytes = 0;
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
	lock_guard<mutex> guard(lock);
	ended = make_uniq<QueryRecord>();
	ended->connection_id = context.GetConnectionId();
	ended->query = context.GetCurrentQuery();
	StringUtil::Trim(ended->query);
	ended->elapsed_us =
	    std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - statement_start)
	        .count();
	ended->started = timestamp_t(Timestamp::GetCurrentTimestamp().value - ended->elapsed_us);
	if (error && error->HasError()) {
		ended->error = error->Message();
	}
	keep_records = 100;
	Value setting;
	if (context.TryGetCurrentSetting("skein_query_history_size", setting) && !setting.IsNull()) {
		keep_records = UBigIntValue::Get(setting.DefaultCastAs(LogicalType::UBIGINT));
	}
	database = context.db;
	WriteRecord(false);
}

void InitiatorSessionState::RunStarted() {
	lock_guard<mutex> guard(lock);
	active_runs++;
}

void InitiatorSessionState::WriteRecord(bool force) {
	if (!ended || (active_runs > 0 && !force)) {
		return;
	}
	auto record = std::move(*ended);
	ended.reset();
	// Only statements with distributed scans, or that failed where the planner had cut them
	if (statement_scans.empty() && (record.error.empty() || !statement_cut)) {
		return;
	}
	for (auto &entry : statement_scans) {
		record.scans++;
		record.modes += (record.modes.empty() ? "" : ",") + entry.first.mode;
		idx_t ran = 0;
		for (auto &node : entry.second) {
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
	statement_scans.clear();
	statement_cut = false;
	AddQueryRecord(record, keep_records);
	auto db = database.lock();
	if (db) {
		// the query log: a line of JSON per statement, wherever DuckDB's log goes
		DUCKDB_LOG_INFO(*db, "skein query %s", record.ToJSON());
	}
}

void InitiatorSessionState::Report(ScanReport scan, vector<ScanNodeReport> reports) {
	lock_guard<mutex> guard(lock);
	statement_scans.emplace_back(scan, reports);
	if (active_runs > 0) {
		active_runs--;
	}
	WriteRecord(false);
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

//! How long after the statement's time is up a worker stops its sub-query by itself: the initiator cancels it at
//! that time, and its clock need not agree with the worker's to the second
static constexpr int64_t WORKER_DEADLINE_GRACE_US = 30 * 1000 * 1000;
//! How long LostNode waits for the nodes of a scan that failed
static constexpr int LOST_NODE_PING_MS = 2000;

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
	Value setting;
	if (!context.TryGetCurrentSetting("skein_stage_rows_per_task", setting) || setting.IsNull()) {
		return 0;
	}
	return UBigIntValue::Get(setting.DefaultCastAs(LogicalType::UBIGINT));
}

//! skein_test_single_node: 'local' puts every SINGLE stage on a worker of this process (this node first), 'remote'
//! on a node that is not this one (`self`); otherwise invalid, and each goes where its graph id hashes to
static optional_idx TestSingleNode(ClientContext &context, const StageGraph &graph, const string &self) {
	Value setting;
	if (!context.TryGetCurrentSetting("skein_test_single_node", setting) || setting.IsNull()) {
		return optional_idx();
	}
	auto where = setting.ToString();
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

//===--------------------------------------------------------------------===//
// StageGates
//===--------------------------------------------------------------------===//
//! Above this share of absent keys taken for present, a bloom filter is not used
static constexpr double MAX_BLOOM_FALSE_POSITIVE_RATE = 0.3;

StageGates::StageGates(const StageGraph &graph, ReleaseCallback release_p, ReleaseCallback late_p)
    : release(std::move(release_p)), late(std::move(late_p)), wait(std::chrono::milliseconds(graph.filter_wait_ms)),
      specs(graph.filters), started(std::chrono::steady_clock::now()) {
	for (auto &filter : graph.filters) {
		auto &producer = graph.stages[graph.exchanges[filter.exchange].producer];
		expected.push_back(producer.task_count);
		vector<LogicalType> types;
		for (auto column : filter.columns) {
			types.push_back(producer.output_types[column]);
		}
		key_types.push_back(std::move(types));
		collected.push_back(nullptr);
	}
	reported.resize(graph.filters.size());
	unusable.resize(graph.filters.size(), false);
	for (auto &stage : graph.stages) {
		waits.push_back(stage.start_after);
		// (a stage that waits for nothing runs as it is)
		released.push_back(stage.start_after.empty());
	}
	awaiting_late.resize(graph.stages.size(), false);
	wait_us.resize(graph.stages.size(), 0);
	filter_columns.resize(graph.stages.size(), 0);
	degraded.resize(graph.stages.size());
}

StageGates::~StageGates() {
	Stop();
}

bool StageGates::Needed(const StageGraph &graph) {
	for (auto &stage : graph.stages) {
		if (!stage.start_after.empty()) {
			return true;
		}
	}
	return false;
}

void StageGates::Start() {
	lock_guard<mutex> guard(lock);
	started = std::chrono::steady_clock::now();
}

StageGates::Release StageGates::FiltersOfStage(idx_t stage, bool late_filters) {
	Release result;
	result.stage = stage;
	result.late = late_filters;
	auto filters = make_shared_ptr<TableFilterSet>();
	vector<string> reasons;
	for (auto f : waits[stage]) {
		if (unusable[f]) {
			reasons.emplace_back("task-unreadable");
			continue;
		}
		if (!collected[f]) {
			continue;
		}
		auto &values = *collected[f];
		// (a bloom filter that takes too many absent keys for present is left out: it would cost more than it saves)
		string bloom_reason;
		if (values.rows > 0 && values.in_overflow && values.bloom_bytes == 0 && specs[f].bloom_over_limit) {
			bloom_reason = "bloom-over-limit";
		} else if (values.rows > 0 && values.in_overflow && values.bloom_bytes > 0) {
			if (values.bloom_overflow || values.bloom.size() != specs[f].columns.size()) {
				bloom_reason = "bloom-over-limit";
			} else {
				for (auto &column : values.bloom) {
					if (column->FalsePositiveRate(values.rows) > MAX_BLOOM_FALSE_POSITIVE_RATE) {
						bloom_reason = "bloom-fpp";
					}
				}
			}
		}
		// (an optimization: a filter that cannot be made is left out, the stage runs without it)
		unique_ptr<TableFilterSet> made;
		try {
			made = FiltersOf(specs[f], values, key_types[f], bloom_reason.empty());
		} catch (std::exception &) {
			made.reset();
		}
		if (!made) {
			continue;
		}
		if (values.rows == 0) {
			result.empty = true;
		} else if (values.in_overflow) {
			reasons.emplace_back("in-overflow");
			if (!bloom_reason.empty()) {
				reasons.push_back(bloom_reason);
			}
		}
		for (auto &entry : *made) {
			filters->PushFilter(entry.GetIndex(),
			                    ExpressionFilter::GetExpressionFilter(entry.Filter(), "skein").Copy());
		}
	}
	result.degraded = StringUtil::Join(reasons, ",");
	if (filters->HasFilters()) {
		// (the workers run without late filters: only the splits not handed out yet are pruned with them)
		if (!late_filters) {
			filter_columns[stage] = filters->FilterCount();
		}
		result.filters = std::move(filters);
	}
	return result;
}

vector<StageGates::Release> StageGates::Ready(bool expired) {
	vector<Release> result;
	if (!armed || stopped) {
		return result;
	}
	const auto now = std::chrono::steady_clock::now();
	for (idx_t s = 0; s < waits.size(); s++) {
		bool complete = true;
		for (auto f : waits[s]) {
			complete = complete && reported[f].size() >= expected[f];
		}
		if (released[s]) {
			if (awaiting_late[s] && complete) {
				awaiting_late[s] = false;
				auto filters = FiltersOfStage(s, true);
				if (late) {
					degraded[s] = filters.degraded;
				}
				if (late && (filters.filters || filters.empty)) {
					result.push_back(std::move(filters));
				}
			}
			continue;
		}
		if (!complete && !expired) {
			continue;
		}
		released[s] = true;
		wait_us[s] = NumericCast<idx_t>(
		    MaxValue<int64_t>(std::chrono::duration_cast<std::chrono::microseconds>(now - started).count(), 0));
		if (complete) {
			auto filters = FiltersOfStage(s, false);
			degraded[s] = filters.degraded;
			result.push_back(std::move(filters));
			continue;
		}
		// (what is still missing then is not waited for: the stage runs without its filters)
		awaiting_late[s] = true;
		Release bare;
		bare.stage = s;
		result.push_back(std::move(bare));
	}
	return result;
}

void StageGates::Run(vector<Release> releases, std::unique_lock<mutex> &guard) {
	if (releases.empty()) {
		return;
	}
	releasing++;
	guard.unlock();
	for (auto &entry : releases) {
		auto &callback = entry.late ? late : release;
		callback(entry.stage, std::move(entry.filters), entry.empty);
	}
	guard.lock();
	releasing--;
	changed.notify_all();
}

void StageGates::Arm() {
	std::unique_lock<mutex> guard(lock);
	if (armed || stopped) {
		return;
	}
	armed = true;
	Run(Ready(false), guard);
	bool waiting = false;
	for (auto done : released) {
		waiting = waiting || !done;
	}
	if (waiting && !stopped) {
		timer = std::thread([this]() { Timer(); });
	}
}

void StageGates::Report(idx_t filter, idx_t task, const string &values) {
	// (read before the lock is taken: the values of a large key can take a while)
	unique_ptr<CollectedFilter> part;
	try {
		part = make_uniq<CollectedFilter>(CollectedFilter::Decode(values));
	} catch (std::exception &) {
		part.reset();
	}
	std::unique_lock<mutex> guard(lock);
	if (filter >= reported.size() || task >= expected[filter] || !reported[filter].insert(task).second) {
		return;
	}
	if (!part || part->min.size() != specs[filter].columns.size()) {
		unusable[filter] = true;
	} else if (!collected[filter]) {
		collected[filter] = std::move(part);
	} else {
		try {
			collected[filter]->Merge(*part);
		} catch (std::exception &) {
			unusable[filter] = true;
		}
	}
	Run(Ready(false), guard);
}

void StageGates::Timer() {
	std::unique_lock<mutex> guard(lock);
	auto all_released = [&]() {
		for (auto done : released) {
			if (!done) {
				return false;
			}
		}
		return true;
	};
	changed.wait_until(guard, started + wait, [&]() { return stopped || all_released(); });
	if (stopped) {
		return;
	}
	Run(Ready(true), guard);
}

void StageGates::Stop() {
	std::thread ending;
	{
		std::unique_lock<mutex> guard(lock);
		stopped = true;
		changed.notify_all();
		changed.wait(guard, [&]() { return releasing == 0; });
		ending.swap(timer);
	}
	if (ending.joinable()) {
		ending.join();
	}
}

idx_t StageGates::WaitUs(idx_t stage) {
	lock_guard<mutex> guard(lock);
	return stage < wait_us.size() ? wait_us[stage] : 0;
}

idx_t StageGates::FilterColumns(idx_t stage) {
	lock_guard<mutex> guard(lock);
	return stage < filter_columns.size() ? filter_columns[stage] : 0;
}

string StageGates::Degraded(idx_t stage) {
	lock_guard<mutex> guard(lock);
	return stage < degraded.size() ? degraded[stage] : string();
}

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

} // namespace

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
	const auto usable_nodes = UsableNodes(cluster_nodes.size(), max_nodes);
	// The scan runs on the nodes that answer now. A node that cannot be reached or runs another build is left out;
	// one that fails later fails the query.
	vector<NodeStatus> peers;
	string unreachable;
	for (auto &status : ProbeNodes(context, cluster_nodes)) {
		if (peers.size() >= usable_nodes) {
			break;
		}
		if (status.error.empty()) {
			peers.push_back(std::move(status));
			continue;
		}
		ScanNodeReport report;
		report.scan_id = scan->scan_id;
		report.node_id = status.address.ToString();
		report.error = status.error;
		unreachable += (unreachable.empty() ? "" : "; ") + report.error;
		left_out.push_back(std::move(report));
	}
	auto worker_count = peers.size() + local_count;
	if (worker_count == 0) {
		throw IOException("skein: no worker is available for the distributed scan%s",
		                  unreachable.empty() ? string() : " (" + unreachable + ")");
	}

	// What the joins above know about the rows of the first stage scan by now prunes files here and filters rows
	// on the workers. It is an optimization: when it cannot be shipped, the scan runs as it was planned.
	vector<string> plans;
	for (auto &stage : scan->stages) {
		plans.push_back(stage.serialized_plan);
	}
	unique_ptr<TableFilterSet> filters;
	if (runtime_filters && first_scan) {
		for (idx_t s = 0; s < scan->stages.size(); s++) {
			if (scan->stages[s].scan.get() != first_scan.get()) {
				continue;
			}
			try {
				filters = MaterializeRuntimeFilters(*runtime_filters);
				if (filters) {
					plans[s] = AddScanFilters(context, plans[s], first_scan->scan_table_index, *filters);
					for (auto &entry : *filters) {
						(void)entry;
						runtime_filter_count++;
					}
				}
			} catch (std::exception &) {
				filters.reset();
				plans[s] = scan->stages[s].serialized_plan;
				runtime_filter_count = 0;
			}
		}
	}
	vector<ColumnIndex> no_columns;
	// The nodes of the scan are fixed before any of them asks for work: the owner of a file is chosen among them.
	vector<string> node_ids;
	for (auto &peer : peers) {
		node_ids.push_back(peer.node_id);
		peer_addresses.push_back(peer.address.ToString());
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
		options.steal_wait_us =
		    NumericCast<int64_t>(UBigIntValue::Get(setting.DefaultCastAs(LogicalType::UBIGINT))) * 1000;
	}
	if (context.TryGetCurrentSetting("skein_split_wait_ms", setting) && !setting.IsNull()) {
		options.wait_timeout_us =
		    NumericCast<int64_t>(UBigIntValue::Get(setting.DefaultCastAs(LogicalType::UBIGINT))) * 1000;
	}
	// A node that is lost before any of its rows arrived is replaced, twice at most.
	idx_t max_takeovers = 2;
	if (context.TryGetCurrentSetting("skein_retry_lost_workers", setting) && !setting.IsNull() &&
	    !BooleanValue::Get(setting.DefaultCastAs(LogicalType::BOOLEAN))) {
		max_takeovers = 0;
	}
	if (scan->writes) {
		// what the lost node wrote of its splits is there: another node would write those rows again
		max_takeovers = 0;
	}
	if (scan->Exchanges()) {
		// the other workers have already taken in what the lost one produced: it cannot be produced again
		max_takeovers = 0;
	}
	options.remember_handed = max_takeovers > 0 && !peers.empty();
	idx_t max_rows_to_read = 0;
	idx_t max_bytes_to_read = 0;
	if (context.TryGetCurrentSetting("skein_max_rows_to_read", setting) && !setting.IsNull()) {
		max_rows_to_read = UBigIntValue::Get(setting.DefaultCastAs(LogicalType::UBIGINT));
	}
	if (context.TryGetCurrentSetting("skein_max_bytes_to_read", setting) && !setting.IsNull()) {
		max_bytes_to_read = UBigIntValue::Get(setting.DefaultCastAs(LogicalType::UBIGINT));
	}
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
			SplitIteratorInput input {context, no_columns,
			                          stage.scan.get() == first_scan.get() ? filters.get() : nullptr};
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
	} else {
		router = make_shared_ptr<ScanRouter>();
		for (idx_t i = 0; i < distributors.size(); i++) {
			router->AddShared(shared_ids[i], distributors[i]);
		}
		for (auto &broadcast : broadcast_iterators) {
			router->AddBroadcast(broadcast.first, std::move(broadcast.second));
		}
		splits = router;
	}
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
		PlaceSingleStages(graph, TestSingleNode(context, graph, server ? server->NodeId() : string()));
		for (idx_t w = 0; w < worker_count; w++) {
			graphs[w] = make_uniq<StageGraph>(graph);
			graphs[w]->worker_id = graph.nodes[w].worker_id;
			graphs[w]->task = NumericCast<int64_t>(w);
		}
		stage_descriptions.clear();
		for (idx_t s = 0; s < scan->stages.size(); s++) {
			stage_descriptions.push_back(DescribeStage(*scan, graph, s));
		}
	};
	if (scan->Exchanges()) {
		graph = BuildStageGraph(*scan, plans, worker_count, StageRowsPerTask(context));
		graph.join_filters = scan->join_filters;
		graph.filter_wait_ms = 1000;
		if (context.TryGetCurrentSetting("skein_runtime_filter_wait_ms", setting) && !setting.IsNull()) {
			graph.filter_wait_ms = UBigIntValue::Get(setting.DefaultCastAs(LogicalType::UBIGINT));
		}
		for (auto &peer : peers) {
			graph.nodes.push_back({peer.node_id, peer.address.ToString()});
		}
		for (idx_t i = 0; i < local_count; i++) {
			graph.nodes.push_back({"local-" + std::to_string(i), server ? server->Address() : string()});
		}
		place_graph();
		if (StageGates::Needed(graph)) {
			// A filter complete only after its stage was let run without it prunes the splits not handed out yet
			const bool late_filters = !context.TryGetCurrentSetting("skein_late_runtime_filters", setting) ||
			                          setting.IsNull() ||
			                          BooleanValue::Get(setting.DefaultCastAs(LogicalType::BOOLEAN));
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
								// (an optimization: the splits are handed out as they were)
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
	}
	FilterReportCallback on_filter;
	if (gates) {
		auto reported_to = gates;
		idx_t corrupt_filter = DConstants::INVALID_INDEX;
		idx_t corrupt_task = DConstants::INVALID_INDEX;
		if (context.TryGetCurrentSetting("skein_test_filter_report_corrupt", setting) && !setting.IsNull() &&
		    !ParseFilterReportCorrupt(setting.ToString(), corrupt_filter, corrupt_task)) {
			corrupt_filter = DConstants::INVALID_INDEX;
		}
		on_filter = [reported_to, corrupt_filter, corrupt_task](idx_t filter, idx_t task, const string &values) {
			if (filter == corrupt_filter && task == corrupt_task) {
				reported_to->Report(filter, task, string("\xff", 1));
				return;
			}
			reported_to->Report(filter, task, values);
		};
	}

	idx_t timeout_ms = 0;
	if (context.TryGetCurrentSetting("skein_query_timeout_ms", setting) && !setting.IsNull()) {
		timeout_ms = UBigIntValue::Get(setting.DefaultCastAs(LogicalType::UBIGINT));
	}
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
		request.query_id = query_id;
		request.initial_query_id = worker_session->statement_id;
		request.role = QueryRole::WORKER;
		if (timeout_ms > 0) {
			// This node cancels the sub-queries when the statement's time is up. A worker stops by itself some
			// time after that: when this node is held up or cut off then, nobody else tells it.
			auto left_us =
			    std::chrono::duration_cast<std::chrono::microseconds>(deadline - std::chrono::steady_clock::now())
			        .count();
			request.deadline_us =
			    Timestamp::GetCurrentTimestamp().value + MaxValue<int64_t>(left_us, 0) + WORKER_DEADLINE_GRACE_US;
		}
		request.settings = worker_session->settings;
		request.extensions = worker_session->extensions;
		request.secrets = worker_session->secrets;
		request.test_expire_secrets = worker_session->test_expire_secrets;
		if (!scan->Exchanges()) {
			request.plan = plans[0];
			request.plan_text = scan->Root().plan_text;
			request.output_order = scan->gather_order;
		}
		request.output_types = scan->Root().output_types;
		auto build = LocalBuild(string());
		request.protocol_version = build.protocol_version;
		request.duckdb_source_id = build.duckdb_source_id;
		request.skein_version = build.skein_version;
		request.reply_address = server->Address();
		// (the workers of this process hand their rows over as they are, without a window)
		request.gather_senders = peers.size();
		request.gather_buffer_bytes = GatherBufferBytes(context);
		encode_requests();
		// The receiver exists before any worker is asked: its rows have somewhere to go.
		receivers = ReceiverRegistry::Get(*context.db);
		receivers->Register(ReceiverKey {query_id, GATHER_RECEIVER_ID}, stream->Receiver());
		scans = ScanRegistry::Get(*context.db);
		scans->Register(query_id, make_shared_ptr<ScanEndpoint>(splits, service, secrets, on_filter));
	}
	vector<PrepareTarget> prepared;
	vector<unique_ptr<ExchangeRun>> local_exchanges(local_count);
	// The sub-queries of the nodes are named after it; each time the nodes are asked again, anew
	auto subquery_base = query_id;
	try {
		const auto admission_started = std::chrono::steady_clock::now();
		idx_t admission_wait_ms = 10000;
		if (context.TryGetCurrentSetting("skein_admission_wait_ms", setting) && !setting.IsNull()) {
			admission_wait_ms = UBigIntValue::Get(setting.DefaultCastAs(LogicalType::UBIGINT));
		}
		idx_t backoff_ms = 1;
		for (idx_t attempt = 1;; attempt++) {
			// The receivers of the workers of this process first, then those of the nodes (PrepareSubquery): no
			// producer runs before every bucket has somewhere to go.
			for (idx_t i = 0; i < local_count && scan->Exchanges(); i++) {
				local_exchanges[i] =
				    make_uniq<ExchangeRun>(*context.db, std::move(*graphs[peers.size() + i]), *worker_session);
				if (on_filter) {
					local_exchanges[i]->SetFilterReporter(on_filter);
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
			const auto until = now + std::chrono::milliseconds(MinValue(backoff_ms, budget_ms - waited_ms));
			while (std::chrono::steady_clock::now() < until) {
				if (context.IsInterrupted()) {
					throw InterruptException();
				}
				std::this_thread::sleep_for(std::chrono::milliseconds(1));
			}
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
		workers.clear();
		Unregister();
		ReleaseIterators();
		throw;
	}
	// A node that stops answering while its sub-query runs (its process is held up, its machine is cut off) closes
	// no connection: the call would wait for it for as long as the statement may run.
	idx_t node_timeout_ms = 15000;
	if (context.TryGetCurrentSetting("skein_node_timeout_ms", setting) && !setting.IsNull()) {
		node_timeout_ms = UBigIntValue::Get(setting.DefaultCastAs(LogicalType::UBIGINT));
	}
	if (peers.empty()) {
		node_timeout_ms = 0;
	}
	if (timeout_ms > 0 || node_timeout_ms > 0) {
		pings = make_shared_ptr<PingCancel>();
		watch = std::thread(
		    [this, deadline, timeout_ms, node_timeout_ms]() { Watch(deadline, timeout_ms, node_timeout_ms); });
	}
	if (gates) {
		gates->Arm();
	}
	session->RunStarted();
}

void ScanRun::Watch(std::chrono::steady_clock::time_point deadline, idx_t timeout_ms, idx_t node_timeout_ms) {
	using clock = std::chrono::steady_clock;
	// A node is asked three times within its time: one answer that is late or lost does not give it up
	const auto interval = std::chrono::milliseconds(MaxValue<idx_t>(node_timeout_ms / 3, 100));
	const auto node_timeout = std::chrono::milliseconds(node_timeout_ms);
	bool timed = timeout_ms > 0;
	const bool asks = node_timeout_ms > 0;
	auto next_ask = clock::now() + interval;
	// When each node last answered; every node of the scan answered when it started
	duckdb::map<string, clock::time_point> answered;
	const auto started = clock::now();
	unique_lock<mutex> guard(watch_lock);
	while (!watch_stop && (timed || asks)) {
		auto wake = timed ? deadline : next_ask;
		if (timed && asks) {
			wake = MinValue(deadline, next_ask);
		}
		watch_wake.wait_until(guard, wake, [&]() { return watch_stop; });
		if (watch_stop) {
			return;
		}
		if (timed && clock::now() >= deadline) {
			timed = false;
			guard.unlock();
			// The reader fails with this; the scan is then torn down, which cancels the sub-queries.
			WorkerEvent event;
			event.kind = WorkerEventKind::EXCEPTION;
			event.exception_type = EnumUtil::ToString(ExceptionType::INTERRUPT);
			event.message = "skein: the statement ran longer than skein_query_timeout_ms (" +
			                std::to_string(timeout_ms) + " ms); its sub-queries are cancelled";
			// (what its scans waited for, if they did: the difference between a slow statement and a stuck one)
			auto held = service->Describe();
			if (!held.empty()) {
				event.message += ". Split requests held: " + held;
			}
			stream->Fail(std::move(event));
			guard.lock();
			continue;
		}
		if (!asks || clock::now() < next_ask) {
			continue;
		}
		guard.unlock();
		// (the workers are there from before this thread started until after it has ended)
		vector<string> addresses;
		for (auto &worker : workers) {
			auto address = worker->Address();
			if (!address.empty() && std::find(addresses.begin(), addresses.end(), address) == addresses.end()) {
				addresses.push_back(std::move(address));
			}
		}
		auto errors = PingNodes(addresses, NumericCast<int>(interval.count()), pings.get());
		const auto now = clock::now();
		for (idx_t i = 0; i < addresses.size(); i++) {
			auto last = answered.emplace(addresses[i], started).first;
			if (errors[i].empty()) {
				last->second = now;
				continue;
			}
			if (now - last->second < node_timeout) {
				continue;
			}
			auto silent_ms = std::chrono::duration_cast<std::chrono::milliseconds>(now - last->second).count();
			auto error = StringUtil::Format("skein: node %s has not answered for %lld ms (skein_node_timeout_ms = "
			                                "%llu): %s",
			                                addresses[i], silent_ms, node_timeout_ms, errors[i]);
			for (auto &worker : workers) {
				worker->Abandon(addresses[i], error);
			}
		}
		guard.lock();
		next_ask = MaxValue(next_ask + interval, clock::now());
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

void ScanRun::Cancel() {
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
	if (watch.joinable()) {
		{
			lock_guard<mutex> guard(watch_lock);
			watch_stop = true;
		}
		// (it does not wait for a node that does not answer)
		pings->Cancel();
		watch_wake.notify_all();
		watch.join();
	}
	// Normal end: every worker has finished and this only waits for them. Early end (LIMIT satisfied, error,
	// cancel): stop handing out splits, refuse further rows and interrupt the sub-queries.
	Stop();
	auto reports = WorkerReports();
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
