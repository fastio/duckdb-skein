// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/exec/gather.hpp"
#include "skein/exec/running_statements.hpp"
#include "skein/errors.hpp"

#include "duckdb/planner/operator/logical_get.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/query_profiler.hpp"
#include "duckdb/parallel/task_scheduler.hpp"

#include "skein/exec/coordinator.hpp"
#include "skein/exec/statement_admission.hpp"
#include "skein/rpc/rpc_pool.hpp"
#include "skein/exec/stage_graph.hpp"
#include "skein/membership/nodes.hpp"
#include "skein/settings.hpp"

namespace skein {

using namespace duckdb;

idx_t LocalWorkerCount(ClientContext &context) {
	return UBigIntSetting(context, "skein_local_workers", DEFAULT_LOCAL_WORKERS);
}

bool DistributionEnabled(ClientContext &context) {
	return LocalWorkerCount(context) > 0 || !ClusterNodes(context).empty();
}

namespace {

struct GatherBindData : public TableFunctionData {
	shared_ptr<DistributedScan> scan;
	//! Names the scan in the session's InitiatorSessionState
	string token;
	//! The workers the session had when the statement was planned, for EXPLAIN
	string workers;
	//! How many workers the stages run on by the session's configuration then (ConfiguredWorkerCount), for
	//! EXPLAIN
	idx_t task_count = 0;
};

//! "2 nodes, 1 in-process"
string DescribeWorkers(ClientContext &context) {
	auto nodes = ClusterNodes(context).size();
	auto local = LocalWorkerCount(context);
	string result;
	if (nodes > 0) {
		result = std::to_string(nodes) + (nodes == 1 ? " node" : " nodes");
	}
	if (local > 0) {
		result += (result.empty() ? "" : ", ") + std::to_string(local) + " in-process";
	}
	return result;
}

//! What EXPLAIN says of the cluster of the session: its workers, and the tasks its stages get
void DescribeCluster(ClientContext &context, GatherBindData &bind) {
	bind.workers = DescribeWorkers(context);
	bind.task_count = ConfiguredWorkerCount(context);
}

//! EXPLAIN: what was cut out of the plan here and runs on the workers
InsertionOrderPreservingMap<string> GatherToString(TableFunctionToStringInput &input) {
	InsertionOrderPreservingMap<string> result;
	result["Function"] = "SKEIN_GATHER";
	if (!input.bind_data) {
		return result;
	}
	auto &bind = input.bind_data->Cast<GatherBindData>();
	if (!bind.scan) {
		return result;
	}
	result["Distributed"] = bind.scan->cut_kind;
	if (!bind.workers.empty()) {
		result["Workers"] = bind.workers;
	}
	auto first_scan = bind.scan->FirstScan();
	result["Table"] = first_scan ? first_scan->table_location : string();
	if (!bind.scan->gather_order.empty()) {
		// the workers return their rows in this order and this merges them
		result["Order"] = bind.scan->gather_order_text;
		if (bind.scan->gather_limit > 0) {
			result["Limit"] = std::to_string(bind.scan->gather_limit);
		}
		if (bind.scan->gather_offset > 0) {
			result["Offset"] = std::to_string(bind.scan->gather_offset);
		}
	}
	// the sub-plan the workers run; two operators of the same name at the same depth need different keys
	auto add = [&](const std::pair<string, string> &line) {
		auto key = line.first;
		for (idx_t n = 2; result.find(key) != result.end(); n++) {
			key = line.first + " #" + std::to_string(n);
		}
		result[key] = line.second;
	};
	auto &stages = bind.scan->stages;
	// (the tasks the configuration gives; a scan runs in fewer when a node does not answer)
	StageGraph graph;
	if (bind.scan->Exchanges()) {
		graph = BuildStageGraph(*bind.scan, vector<string>(stages.size()), bind.task_count);
	}
	for (idx_t s = 0; s < stages.size(); s++) {
		auto &stage = stages[s];
		if (bind.scan->Exchanges()) {
			// where the stage runs, the exchanges it reads and the one its rows go to
			auto lines = DescribeStage(*bind.scan, graph, s);
			lines.push_back(StringUtil::Format("tasks=%llu", graph.stages[s].task_count));
			add({"Stage " + std::to_string(s), StringUtil::Join(lines, "\n")});
		}
		for (auto &line : stage.plan_summary) {
			add(line);
		}
	}
	if (bind.scan->Exchanges()) {
		add({"Stage root", StringUtil::Join(DescribeRoot(*bind.scan, graph), "\n")});
	}
	return result;
}

//! A gather is part of the initiator's plan and is never shipped. It is serialized only when the plan is verified
//! by a round trip in this process, and then stands for the same scan again.
void GatherSerialize(Serializer &serializer, const optional_ptr<FunctionData> bind_data, const BoundTableFunction &) {
	serializer.WriteProperty(100, "token", bind_data->Cast<GatherBindData>().token);
}

unique_ptr<FunctionData> GatherDeserialize(Deserializer &deserializer, BoundTableFunction &function) {
	auto result = make_uniq<GatherBindData>();
	result->token = deserializer.ReadProperty<string>(100, "token");
	auto &context = deserializer.Get<ClientContext &>();
	auto session = context.registered_state->Get<InitiatorSessionState>(InitiatorSessionState::KEY);
	if (session) {
		result->scan = session->Recall(result->token);
	}
	if (!result->scan) {
		throw InvalidInputException("skein_gather: this plan was made by another session or process");
	}
	if (!result->scan->gather_order.empty()) {
		function.order_preservation_type = OrderPreservationType::FIXED_ORDER;
	}
	DescribeCluster(context, *result);
	return std::move(result);
}

struct GatherGlobalState : public GlobalTableFunctionState {
	//! Of a scan whose workers write. Declared before the run: it goes after the workers have stopped.
	unique_ptr<WriteGuard> write;
	//! What the joins above knew about the rows of the scan when it started: a run that starts over uses it again
	unique_ptr<TableFilterSet> runtime_filters;
	//! Held by the thread that starts the scan over, from the moment it gives the run up until the next one is
	//! there. Taken before `lock`, never inside it.
	mutable mutex restart_lock;
	//! Guards `run` and what decides whether it may start over. The progress bar takes it inside the executor's
	//! lock: nothing that wakes a task (cancelling a run does) is called with it held.
	mutable mutex lock;
	//! The run the threads read from. It is replaced when the scan starts over (RestartScan); a thread keeps the
	//! one it reads from alive until it has seen the new one.
	shared_ptr<ScanRun> run;
	//! A row of the scan has been handed to the plan above: the scan cannot start over any more. Set under `lock`.
	atomic<bool> emitted {false};
	//! `run` was given up and the one that takes its place is not there yet: its rows are dropped. Under `lock`.
	bool starting_over = false;
	//! How often the scan started over
	idx_t restarts = 0;
	idx_t max_threads = 1;

	//! Where the statement takes its place before the first run starts (skein_max_statements), and under which id
	shared_ptr<StatementAdmission> admission;
	string statement_id;
	idx_t max_statements = 0;
	//! Held by the thread that starts the first run. Taken before `lock`, never inside it.
	mutex start_lock;
	//! Since when the statement waits for its place, and until when it may
	std::chrono::steady_clock::time_point queued_since;
	std::chrono::steady_clock::time_point queue_deadline;
	idx_t queue_wait_ms = 0;
	//! Calls back the threads that wait once `queue_deadline` has passed; under `start_lock`
	unique_ptr<TimedTask> queue_timer;

	shared_ptr<ScanRun> Run() const {
		lock_guard<mutex> guard(lock);
		return run;
	}

	//! The run once no thread is in the middle of starting the scan over
	shared_ptr<ScanRun> SettledRun() const {
		lock_guard<mutex> restart_guard(restart_lock);
		return Run();
	}

	idx_t MaxThreads() const override {
		return max_threads;
	}
};

struct GatherLocalState : public LocalTableFunctionState {
	//! The chunk the output references until the next call
	unique_ptr<DataChunk> current;
	//! The run this thread knows to be the one whose rows are handed on: the scan's run when `emitted` was set or
	//! seen set under the lock. Weak: the thread does not keep a run alive between its calls.
	weak_ptr<ScanRun> emitting;
};

unique_ptr<FunctionData> GatherBind(ClientContext &, TableFunctionBindInput &, vector<LogicalType> &,
                                    vector<Identifier> &) {
	throw BinderException("skein_gather is internal: the planner places it where a query is distributed");
}

unique_ptr<GlobalTableFunctionState> GatherInitGlobal(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind = input.bind_data->Cast<GatherBindData>();
	auto state = make_uniq<GatherGlobalState>();
	state->max_threads = NumericCast<idx_t>(TaskScheduler::GetScheduler(context).NumberOfThreads());
	if (!bind.scan->gather_order.empty()) {
		// the merged rows are in order as one thread hands them on
		state->max_threads = 1;
	}
	// The joins above have finished their build sides by now and have left what they know about the rows of this
	// scan in its runtime filters.
	auto &runtime_filters = state->runtime_filters;
	auto first_scan = bind.scan->FirstScan();
	shared_ptr<DynamicTableFilterSet> filters;
	if (first_scan) {
		filters = first_scan->runtime_filters;
	}
	if (filters && filters->HasFilters() && input.op && input.op->type == PhysicalOperatorType::TABLE_SCAN &&
	    BoolSetting(context, "skein_runtime_filters", DEFAULT_RUNTIME_FILTERS)) {
		runtime_filters = filters->GetFinalTableFilters(input.op->Cast<PhysicalTableScan>(), nullptr);
	}
	if (bind.scan->begin_write) {
		state->write = bind.scan->begin_write(context);
	}
	// The statement takes its place among those of this node before its first scan starts. Without one the scan
	// starts later, from GatherFunction, which can wait for it without a thread.
	auto session = context.registered_state->GetOrCreate<InitiatorSessionState>(InitiatorSessionState::KEY);
	state->admission = StatementAdmission::Get(*context.db);
	state->statement_id = session->StatementId();
	state->max_statements = UBigIntSetting(*context.db, "skein_max_statements", DEFAULT_MAX_STATEMENTS);
	state->queue_wait_ms = UBigIntSetting(context, "skein_statement_queue_wait_ms", DEFAULT_STATEMENT_QUEUE_WAIT_MS);
	state->queued_since = std::chrono::steady_clock::now();
	state->queue_deadline = state->queued_since + std::chrono::milliseconds(state->queue_wait_ms);
	const auto timeout_ms = UBigIntSetting(context, "skein_query_timeout_ms", DEFAULT_QUERY_TIMEOUT_MS);
	if (timeout_ms > 0) {
		state->queue_deadline =
		    MinValue(state->queue_deadline, session->StatementStart() + std::chrono::milliseconds(timeout_ms));
	}
	session->TakesPlaceIn(state->admission);
	const bool placed = state->admission->TryEnter(state->statement_id, state->max_statements);
	RunningStatements::Seen(state->statement_id, context, !placed);
	if (placed) {
		state->run = make_shared_ptr<ScanRun>(context, bind.scan, runtime_filters.get());
	}
	return std::move(state);
}

unique_ptr<LocalTableFunctionState> GatherInitLocal(ExecutionContext &, TableFunctionInitInput &,
                                                    GlobalTableFunctionState *) {
	return make_uniq<GatherLocalState>();
}

//! What to add to an error of a worker: a table given by a path of this machine is read by every node itself
static string WorkerErrorHint(const DistributedScan &scan, const WorkerEvent &event) {
	const bool in_process = StringUtil::StartsWith(event.node_id, "local-");
	auto first_scan = scan.FirstScan();
	const auto table_location = first_scan ? first_scan->table_location : string();
	const bool local_path =
	    table_location.find("://") == string::npos || StringUtil::StartsWith(table_location, "file://");
	// (what skein says itself, of a node that is lost or busy, is not about where the files are)
	if (in_process || !local_path || event.exception_type != EnumUtil::ToString(ExceptionType::IO) ||
	    StringUtil::StartsWith(event.message, "skein:")) {
		return string();
	}
	return "; \"" + table_location +
	       "\" is a path of the initiator's file system: every node reads the files itself and needs them at the "
	       "same path";
}

//! How often a scan starts over after it lost a node
static constexpr idx_t MAX_SCAN_RESTARTS = 2;

//! A worker of `run` failed with `event`. When that is because a node of the scan is gone and no row of the scan
//! has been handed to the plan above, the scan starts over on the nodes that are left: nothing of the failed run
//! is in the result. True: the caller reads on, from the run the scan has now. False: the statement fails with
//! the event; `why` is what to add to its message when the scan could have started over but did not.
static bool RestartScan(ClientContext &context, GatherGlobalState &global, const GatherBindData &bind,
                        const shared_ptr<ScanRun> &run, const WorkerEvent &event, string &why) {
	// (an error that is no worker's is the scan's own: the statement's time is up, it read too much)
	if (event.node_id.empty() || event.exception_type == "INTERRUPT" || bind.scan->writes) {
		return false;
	}
	if (!BoolSetting(context, "skein_retry_lost_workers", DEFAULT_RETRY_LOST_WORKERS)) {
		return false;
	}
	lock_guard<mutex> restart_guard(global.restart_lock);
	if (global.Run() != run) {
		// another thread read an error of the same run and started the scan over
		return true;
	}
	// The other workers stop now: what they send from here on is not read.
	run->Cancel();
	// An error of a worker that is there need not be about a node that is gone, and one that is about it (a worker
	// of a shuffled aggregate cannot reach another) need not name it: the nodes are asked.
	if (!run->LostNode()) {
		return false;
	}
	{
		lock_guard<mutex> guard(global.lock);
		if (global.emitted) {
			why = "; rows of the scan were already in use, so it could not start over without the node";
			return false;
		}
		if (global.restarts >= MAX_SCAN_RESTARTS) {
			why = "; the scan had started over " + std::to_string(global.restarts) + " times already";
			return false;
		}
		// from here on no row of the run is handed on
		global.starting_over = true;
	}
	shared_ptr<ScanRun> next;
	try {
		next = make_shared_ptr<ScanRun>(context, bind.scan, global.runtime_filters.get());
		next->RestartedAfter(event.message + " (on worker " + event.node_id + ")");
	} catch (std::exception &ex) {
		// (the statement fails: the rows of the run stay dropped)
		why = "; the scan could not start over without the node: " + ErrorData(ex).RawMessage();
		return false;
	}
	lock_guard<mutex> guard(global.lock);
	global.run = std::move(next);
	global.starting_over = false;
	global.restarts++;
	return true;
}

//! The first run of a scan whose statement had no place when the scan was set up: started once the statement has
//! one. Null while it waits: the task is parked (BLOCKED) until a place may be free or its time to wait is up.
static shared_ptr<ScanRun> StartQueuedRun(ClientContext &context, TableFunctionInput &data, GatherGlobalState &global) {
	RequireParking(data);
	lock_guard<mutex> start_guard(global.start_lock);
	auto run = global.Run();
	if (run) {
		return run;
	}
	context.InterruptCheck();
	auto &admission = *global.admission;
	const auto now = std::chrono::steady_clock::now();
	if (now >= global.queue_deadline) {
		// (asked without a callback: one that is kept must find its task parked)
		if (!admission.TryEnter(global.statement_id, global.max_statements)) {
			const auto waited_ms =
			    std::chrono::duration_cast<std::chrono::milliseconds>(now - global.queued_since).count();
			throw IOException("skein: this node runs %llu distributed statements at a time (skein_max_statements) "
			                  "and %llu wait for a place; waited %lld ms (skein_statement_queue_wait_ms, "
			                  "skein_query_timeout_ms)",
			                  global.max_statements, admission.Queued(), waited_ms);
		}
	} else {
		auto interrupt = *data.interrupt_state;
		if (!admission.TryEnter(global.statement_id, global.max_statements, [interrupt]() { interrupt.Callback(); })) {
			if (!global.queue_timer) {
				weak_ptr<StatementAdmission> waits_in = global.admission;
				auto statement = global.statement_id;
				global.queue_timer = make_uniq<TimedTask>(global.queue_deadline, [waits_in, statement]() {
					auto admission = waits_in.lock();
					if (admission) {
						admission->Wake(statement);
					}
				});
			}
			data.async_result = AsyncResultType::BLOCKED;
			return nullptr;
		}
	}
	global.queue_timer.reset();
	auto &bind = data.bind_data->Cast<GatherBindData>();
	run = make_shared_ptr<ScanRun>(context, bind.scan, global.runtime_filters.get());
	lock_guard<mutex> guard(global.lock);
	global.run = run;
	return run;
}

void GatherFunction(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &global = data.global_state->Cast<GatherGlobalState>();
	auto &local = data.local_state->Cast<GatherLocalState>();
	while (true) {
		// (kept until this thread has seen the run that took its place, if one did)
		auto run = global.Run();
		if (!run) {
			run = StartQueuedRun(context, data, global);
			if (!run) {
				return;
			}
		}
		WorkerEvent event;
		switch (NextStreamEvent(context, data, run->Stream(), event)) {
		case StreamPoll::CLOSED:
			// (a run that is being given up is closed before the one that takes its place is there)
			if (global.SettledRun() != run) {
				// closed because the scan started over: its rows come from the new run
				continue;
			}
			if (global.write && run->Succeeded()) {
				global.write->Succeeded();
			}
			return;
		case StreamPoll::PENDING:
			return;
		case StreamPoll::EVENT:
			break;
		}
		switch (event.kind) {
		case WorkerEventKind::DATA:
			if (local.emitting.lock() != run) {
				// From here on the scan cannot start over. Decided with the lock a restart holds: either this row
				// is handed on first, or it is a row of a run that was given up and is dropped. `emitted` alone
				// does not tell: another thread may have set it for the run that took the place of this one.
				lock_guard<mutex> guard(global.lock);
				if (global.run != run || global.starting_over) {
					continue;
				}
				global.emitted = true;
				local.emitting = run;
			}
			local.current = std::move(event.chunk);
			// An aggregate state arrives as its layout type or, from a worker of this process, as the state
			// type itself; the column is declared with the layout type and both have the same representation.
			for (idx_t c = 0; c < output.ColumnCount(); c++) {
				output.data[c].Reinterpret(local.current->data[c]);
			}
			output.SetCardinalityUnsafe(local.current->size());
			return;
		case WorkerEventKind::END_OF_STREAM:
			continue;
		case WorkerEventKind::EXCEPTION: {
			auto &bind = data.bind_data->Cast<GatherBindData>();
			string why;
			if (RestartScan(context, global, bind, run, event, why)) {
				continue;
			}
			run->Cancel();
			if (event.node_id.empty()) {
				// not a worker's error: the scan itself gave up
				ThrowRemoteError(event.exception_type, event.message);
			}
			ThrowRemoteError(event.exception_type, event.message + " (on worker " + event.node_id + ")" + why +
			                                           WorkerErrorHint(*bind.scan, event));
		}
		}
	}
}

//! The progress bar: the share of the scan's rows that are in splits the workers are through with
double GatherProgress(ClientContext &, const FunctionData *, const GlobalTableFunctionState *global_state) {
	if (!global_state) {
		return -1;
	}
	auto run = global_state->Cast<GatherGlobalState>().Run();
	auto progress = run ? run->Progress() : -1;
	return progress < 0 ? -1 : progress * 100.0;
}

//! EXPLAIN ANALYZE: what each worker did for this scan so far (skein_last_scans() has it once the statement ended)
void GatherGetMetrics(TableFunctionGetMetricsInput &input) {
	if (!input.global_state) {
		return;
	}
	auto run = input.global_state->Cast<GatherGlobalState>().Run();
	if (!run) {
		return;
	}
	bool shuffled = input.bind_data && input.bind_data->Cast<GatherBindData>().scan &&
	                input.bind_data->Cast<GatherBindData>().scan->Exchanges();
	idx_t splits = 0;
	string nodes;
	auto reports = run->NodeReports();
	for (idx_t first = 0; first < reports.size();) {
		// a line per worker: the reports of its stages follow one another
		auto &node = reports[first];
		idx_t end = first + 1;
		while (end < reports.size() && node.error.empty() && reports[end].error.empty() &&
		       reports[end].node_id == node.node_id && reports[end].stage > reports[end - 1].stage) {
			end++;
		}
		nodes += nodes.empty() ? "" : "\n";
		if (!node.error.empty()) {
			nodes += node.node_id + ": not used (" + node.error + ")";
			first = end;
			continue;
		}
		idx_t node_splits = 0, split_bytes = 0, rows = 0, bytes = 0;
		string exchanged;
		for (idx_t i = first; i < end; i++) {
			node_splits += reports[i].splits;
			split_bytes += reports[i].split_bytes;
			rows += reports[i].rows;
			bytes += reports[i].bytes;
			exchanged +=
			    StringUtil::Format("%s stage %llu %llu out / %llu in", i == first ? ", shuffled" : ",",
			                       reports[i].stage, reports[i].exchange_rows_out, reports[i].exchange_rows_in);
			if (reports[i].spill_bytes > 0) {
				exchanged += " (" + StringUtil::BytesToHumanReadableString(reports[i].spill_bytes) + " spilled)";
			}
		}
		splits += node_splits;
		nodes += StringUtil::Format("%s: %llu splits (%s), %llu rows (%s)", node.node_id, node_splits,
		                            StringUtil::BytesToHumanReadableString(split_bytes), rows,
		                            StringUtil::BytesToHumanReadableString(bytes));
		if (node.elapsed_us >= 0) {
			nodes += StringUtil::Format(", %.1f ms", double(node.elapsed_us) / 1000.0);
		}
		if (shuffled) {
			nodes += exchanged;
		}
		first = end;
	}
	input.operator_metrics.AddExtraInfo("Splits", std::to_string(splits));
	input.operator_metrics.AddExtraInfo("Per Worker", nodes);
}

//===--------------------------------------------------------------------===//
// skein_last_scans()
//===--------------------------------------------------------------------===//
struct LastScansState : public GlobalTableFunctionState {
	vector<ScanNodeReport> reports;
	idx_t next = 0;
};

//! A column of skein_last_scans(): its name, its type and its value of a report
struct LastScansColumn {
	const char *name;
	LogicalType type;
	Value (*get)(const ScanNodeReport &report);
};

Value Count(idx_t value) {
	return Value::BIGINT(NumericCast<int64_t>(value));
}

//! NULL for an empty text
Value Text(const string &value) {
	return value.empty() ? Value(LogicalType::VARCHAR) : Value(value);
}

//! A step of starting the stage (StageStartTimes); NULL when the worker did not say
Value StartTime(const ScanNodeReport &report, idx_t StageStartTimes::*step) {
	return report.has_start ? Count(report.start.*step) : Value(LogicalType::BIGINT);
}

//! The columns in order: each carries its value, so that none can be read from the wrong position
const vector<LastScansColumn> &LastScansColumns() {
	using R = const ScanNodeReport &;
	static const vector<LastScansColumn> columns {
	    {"scan_id", LogicalType::VARCHAR, [](R r) { return Value(r.scan_id); }},
	    {"node_id", LogicalType::VARCHAR, [](R r) { return Value(r.node_id); }},
	    {"task_requests", LogicalType::BIGINT, [](R r) { return Count(r.task_requests); }},
	    {"splits", LogicalType::BIGINT, [](R r) { return Count(r.splits); }},
	    {"rows", LogicalType::BIGINT, [](R r) { return Count(r.rows); }},
	    {"error", LogicalType::VARCHAR, [](R r) { return Text(r.error); }},
	    {"stolen", LogicalType::BIGINT, [](R r) { return Count(r.stolen); }},
	    {"runtime_filters", LogicalType::BIGINT, [](R r) { return Count(r.runtime_filters); }},
	    {"bytes", LogicalType::BIGINT, [](R r) { return Count(r.bytes); }},
	    {"elapsed_us", LogicalType::BIGINT,
	     [](R r) { return r.elapsed_us < 0 ? Value(LogicalType::BIGINT) : Value::BIGINT(r.elapsed_us); }},
	    {"exchange_rows_out", LogicalType::BIGINT, [](R r) { return Count(r.exchange_rows_out); }},
	    {"exchange_rows_in", LogicalType::BIGINT, [](R r) { return Count(r.exchange_rows_in); }},
	    {"read_rows", LogicalType::BIGINT, [](R r) { return Count(r.read_rows); }},
	    {"read_bytes", LogicalType::BIGINT, [](R r) { return Count(r.read_bytes); }},
	    {"stage", LogicalType::BIGINT, [](R r) { return Count(r.stage); }},
	    {"scan_rows_out", LogicalType::BIGINT, [](R r) { return Count(r.scan_rows_out); }},
	    {"exchange_bytes_out", LogicalType::BIGINT, [](R r) { return Count(r.exchange_bytes_out); }},
	    {"filter_wait_us", LogicalType::BIGINT, [](R r) { return Count(r.filter_wait_us); }},
	    {"filter_pruned_splits", LogicalType::BIGINT, [](R r) { return Count(r.filter_pruned_splits); }},
	    {"spill_bytes", LogicalType::BIGINT, [](R r) { return Count(r.spill_bytes); }},
	    {"late_filter_pruned_splits", LogicalType::BIGINT, [](R r) { return Count(r.late_filter_pruned_splits); }},
	    {"late_filter_splits", LogicalType::BIGINT, [](R r) { return Count(r.late_filter_splits); }},
	    {"filter_degraded", LogicalType::VARCHAR, [](R r) { return Text(r.filter_degraded); }},
	    {"start_connect_us", LogicalType::BIGINT, [](R r) { return StartTime(r, &StageStartTimes::connect_us); }},
	    {"start_session_us", LogicalType::BIGINT, [](R r) { return StartTime(r, &StageStartTimes::session_us); }},
	    {"start_plan_us", LogicalType::BIGINT, [](R r) { return StartTime(r, &StageStartTimes::plan_us); }},
	    {"start_join_filter_us", LogicalType::BIGINT,
	     [](R r) { return StartTime(r, &StageStartTimes::join_filter_us); }},
	    {"start_physical_us", LogicalType::BIGINT, [](R r) { return StartTime(r, &StageStartTimes::physical_us); }},
	    {"start_exec_us", LogicalType::BIGINT, [](R r) { return StartTime(r, &StageStartTimes::exec_us); }},
	    {"peak_memory_bytes", LogicalType::BIGINT, [](R r) { return Count(r.peak_memory_bytes); }},
	    {"stopped", LogicalType::BOOLEAN, [](R r) { return Value::BOOLEAN(r.stopped); }},
	    {"topn_filter_splits", LogicalType::BIGINT, [](R r) { return Count(r.topn_filter_splits); }}};
	return columns;
}

unique_ptr<FunctionData> LastScansBind(ClientContext &, TableFunctionBindInput &, vector<LogicalType> &types,
                                       vector<Identifier> &names) {
	for (auto &column : LastScansColumns()) {
		names.emplace_back(column.name);
		types.push_back(column.type);
	}
	return make_uniq<TableFunctionData>();
}

unique_ptr<GlobalTableFunctionState> LastScansInit(ClientContext &context, TableFunctionInitInput &) {
	auto state = make_uniq<LastScansState>();
	auto session = context.registered_state->Get<InitiatorSessionState>(InitiatorSessionState::KEY);
	if (session) {
		state->reports = session->Last();
	}
	return std::move(state);
}

void LastScansFunction(ClientContext &, TableFunctionInput &data, DataChunk &output) {
	auto &state = data.global_state->Cast<LastScansState>();
	auto &columns = LastScansColumns();
	idx_t count = 0;
	for (; state.next < state.reports.size() && count < STANDARD_VECTOR_SIZE; state.next++, count++) {
		auto &report = state.reports[state.next];
		for (idx_t c = 0; c < columns.size(); c++) {
			output.SetValue(c, count, columns[c].get(report));
		}
	}
	output.SetChildCardinality(count);
}

//===--------------------------------------------------------------------===//
// skein_last_cuts()
//===--------------------------------------------------------------------===//
struct LastCutsState : public GlobalTableFunctionState {
	vector<CutNote> notes;
	idx_t next = 0;
};

unique_ptr<FunctionData> LastCutsBind(ClientContext &, TableFunctionBindInput &, vector<LogicalType> &types,
                                      vector<Identifier> &names) {
	names.emplace_back("kind");
	types.push_back(LogicalType::VARCHAR);
	names.emplace_back("detail");
	types.push_back(LogicalType::VARCHAR);
	return make_uniq<TableFunctionData>();
}

unique_ptr<GlobalTableFunctionState> LastCutsInit(ClientContext &context, TableFunctionInitInput &) {
	auto state = make_uniq<LastCutsState>();
	auto session = context.registered_state->Get<InitiatorSessionState>(InitiatorSessionState::KEY);
	if (session) {
		state->notes = session->Cuts();
	}
	return std::move(state);
}

void LastCutsFunction(ClientContext &, TableFunctionInput &data, DataChunk &output) {
	auto &state = data.global_state->Cast<LastCutsState>();
	idx_t count = 0;
	for (; state.next < state.notes.size() && count < STANDARD_VECTOR_SIZE; state.next++, count++) {
		output.SetValue(0, count, Value(state.notes[state.next].kind));
		output.SetValue(1, count, Value(state.notes[state.next].detail));
	}
	output.SetChildCardinality(count);
}

//===--------------------------------------------------------------------===//
// skein_last_report(): the execution report
//===--------------------------------------------------------------------===//
//! A row of skein_last_report(): a scan, or what the statement read on this node. What is not set is NULL.
struct ReportRow {
	Value scan_id, table_location, mode, reason, worker_plan, nodes, skipped_nodes, splits, split_rows, split_bytes,
	    returned_rows, returned_bytes, returned_ratio, planning_us, startup_us, first_rows_us, total_us, read_rows,
	    read_bytes, filter_pruned_splits, late_filter_pruned_splits;
};

//! A column of skein_last_report(): its name, its type and where its value is in a row
struct LastReportColumn {
	const char *name;
	LogicalType type;
	Value ReportRow::*value;
};

//! The columns in order: each names its field of the row, so that none can be read from the wrong position
const vector<LastReportColumn> &LastReportColumns() {
	static const vector<LastReportColumn> columns {
	    {"scan_id", LogicalType::VARCHAR, &ReportRow::scan_id},
	    {"table_location", LogicalType::VARCHAR, &ReportRow::table_location},
	    {"mode", LogicalType::VARCHAR, &ReportRow::mode},
	    {"reason", LogicalType::VARCHAR, &ReportRow::reason},
	    {"worker_plan", LogicalType::VARCHAR, &ReportRow::worker_plan},
	    {"nodes", LogicalType::BIGINT, &ReportRow::nodes},
	    {"skipped_nodes", LogicalType::VARCHAR, &ReportRow::skipped_nodes},
	    {"splits", LogicalType::BIGINT, &ReportRow::splits},
	    {"split_rows", LogicalType::BIGINT, &ReportRow::split_rows},
	    {"split_bytes", LogicalType::BIGINT, &ReportRow::split_bytes},
	    {"returned_rows", LogicalType::BIGINT, &ReportRow::returned_rows},
	    {"returned_bytes", LogicalType::BIGINT, &ReportRow::returned_bytes},
	    {"returned_ratio", LogicalType::DOUBLE, &ReportRow::returned_ratio},
	    {"planning_us", LogicalType::BIGINT, &ReportRow::planning_us},
	    {"startup_us", LogicalType::BIGINT, &ReportRow::startup_us},
	    {"first_rows_us", LogicalType::BIGINT, &ReportRow::first_rows_us},
	    {"total_us", LogicalType::BIGINT, &ReportRow::total_us},
	    {"read_rows", LogicalType::BIGINT, &ReportRow::read_rows},
	    {"read_bytes", LogicalType::BIGINT, &ReportRow::read_bytes},
	    {"filter_pruned_splits", LogicalType::BIGINT, &ReportRow::filter_pruned_splits},
	    {"late_filter_pruned_splits", LogicalType::BIGINT, &ReportRow::late_filter_pruned_splits}};
	return columns;
}

struct LastReportState : public GlobalTableFunctionState {
	vector<ReportRow> rows;
	idx_t next = 0;
};

unique_ptr<FunctionData> LastReportBind(ClientContext &, TableFunctionBindInput &, vector<LogicalType> &types,
                                        vector<Identifier> &names) {
	for (auto &column : LastReportColumns()) {
		names.emplace_back(column.name);
		types.push_back(column.type);
	}
	return make_uniq<TableFunctionData>();
}

unique_ptr<GlobalTableFunctionState> LastReportInit(ClientContext &context, TableFunctionInitInput &) {
	auto state = make_uniq<LastReportState>();
	auto session = context.registered_state->Get<InitiatorSessionState>(InitiatorSessionState::KEY);
	if (!session) {
		return std::move(state);
	}
	auto notes = session->Cuts();
	const bool cuts_are_newer = session->CutsAreNewer();
	// Why operators were not handed to the workers. The planner's notes are those of the last statement it saw:
	// they belong to the scans that ran last unless a statement was planned since and ran none. (A soft note
	// says how the workers finish what they run: no operator stayed here for it.)
	string reason;
	for (auto &note : notes) {
		if (StringUtil::StartsWith(note.kind, "no-") && !IsSoftNote(note.kind)) {
			reason += (reason.empty() ? "" : "; ") + note.detail;
		}
	}
	// What the statement read on this node: one row, no scan
	auto local_tables = session->LocalTables();
	unique_ptr<ReportRow> local_row;
	if (!local_tables.empty()) {
		local_row = make_uniq<ReportRow>();
		local_row->table_location = Value(local_tables);
		local_row->mode = Value("local");
		local_row->reason = Text(reason);
		local_row->nodes = Value::BIGINT(0);
		local_row->planning_us = Value::BIGINT(session->PlanningUs());
	}
	if (cuts_are_newer && local_row) {
		// nothing of the statement was distributed
		state->rows.push_back(std::move(*local_row));
		return std::move(state);
	}
	auto nodes = session->Last();
	for (auto &scan : session->LastScans()) {
		idx_t ran = 0, splits = 0, split_rows = 0, split_bytes = 0, rows = 0, bytes = 0, read_rows = 0, read_bytes = 0;
		string skipped;
		// (the splits a stage's filters pruned are the same on each of its workers)
		duckdb::map<idx_t, std::pair<idx_t, idx_t>> pruned_by_stage;
		// (a scan can run more than once in a statement; its node rows are then those of all its runs)
		for (auto &node : nodes) {
			if (node.scan_id != scan.scan_id) {
				continue;
			}
			if (!node.error.empty()) {
				skipped += (skipped.empty() ? "" : "; ") + node.node_id + ": " + node.error;
				continue;
			}
			// (a worker has a row per stage)
			ran += node.stage == 0 ? 1 : 0;
			splits += node.splits;
			split_rows += node.split_rows;
			split_bytes += node.split_bytes;
			rows += node.rows;
			bytes += node.bytes;
			read_rows += node.read_rows;
			read_bytes += node.read_bytes;
			auto &pruned = pruned_by_stage[node.stage];
			pruned.first = MaxValue(pruned.first, node.filter_pruned_splits);
			pruned.second = MaxValue(pruned.second, node.late_filter_pruned_splits);
		}
		idx_t filter_pruned = 0, late_filter_pruned = 0;
		for (auto &entry : pruned_by_stage) {
			filter_pruned += entry.second.first;
			late_filter_pruned += entry.second.second;
		}
		ReportRow row;
		row.scan_id = Value(scan.scan_id);
		row.table_location = Value(scan.table_location);
		row.mode = Value(scan.mode);
		row.reason = cuts_are_newer ? Value() : Text(reason);
		row.worker_plan = Value(scan.worker_plan);
		row.nodes = Count(ran);
		row.skipped_nodes = Text(skipped);
		row.splits = Count(splits);
		row.split_rows = Count(split_rows);
		row.split_bytes = Count(split_bytes);
		row.returned_rows = Count(rows);
		row.returned_bytes = Count(bytes);
		if (split_rows > 0) {
			row.returned_ratio = Value::DOUBLE(double(rows) / double(split_rows));
		}
		if (!cuts_are_newer) {
			row.planning_us = Value::BIGINT(session->PlanningUs());
		}
		row.startup_us = Value::BIGINT(scan.startup_us);
		if (scan.first_rows_us >= 0) {
			row.first_rows_us = Value::BIGINT(scan.first_rows_us);
		}
		row.total_us = Value::BIGINT(scan.total_us);
		row.read_rows = Count(read_rows);
		row.read_bytes = Count(read_bytes);
		row.filter_pruned_splits = Count(filter_pruned);
		row.late_filter_pruned_splits = Count(late_filter_pruned);
		state->rows.push_back(std::move(row));
	}
	if (!cuts_are_newer && local_row) {
		// ... and what the statement read here next to its distributed scans
		state->rows.push_back(std::move(*local_row));
	}
	return std::move(state);
}

void LastReportFunction(ClientContext &, TableFunctionInput &data, DataChunk &output) {
	auto &state = data.global_state->Cast<LastReportState>();
	auto &columns = LastReportColumns();
	idx_t count = 0;
	for (; state.next < state.rows.size() && count < STANDARD_VECTOR_SIZE; state.next++, count++) {
		auto &row = state.rows[state.next];
		for (idx_t c = 0; c < columns.size(); c++) {
			auto &value = row.*columns[c].value;
			// (a field left unset is the NULL of its column)
			output.SetValue(c, count, value.IsNull() ? Value(columns[c].type) : value);
		}
	}
	output.SetChildCardinality(count);
}

} // namespace

void RequireParking(TableFunctionInput &data) {
	// Waiting means parking the task until it is called back; a thread that cannot park would have to poll.
	if (data.results_execution_mode != AsyncResultsExecutionMode::TASK_EXECUTOR || !data.interrupt_state) {
		throw NotImplementedException(
		    "skein: a gather cannot run where DuckDB does not let it wait for the rows of its workers (a scan run "
		    "synchronously, as with debug_physical_table_scan_execution_strategy = 'SYNCHRONOUS', or read by a "
		    "POSITIONAL JOIN)");
	}
}

StreamPoll NextStreamEvent(ClientContext &context, TableFunctionInput &data, WorkerStream &stream, WorkerEvent &event) {
	RequireParking(data);
	context.InterruptCheck();
	auto interrupt = *data.interrupt_state;
	auto poll = stream.TryNext(event, [interrupt]() { interrupt.Callback(); });
	if (poll == StreamPoll::PENDING) {
		data.async_result = AsyncResultType::BLOCKED;
	}
	return poll;
}

unique_ptr<FunctionData> MakeGatherBindData(ClientContext &context, shared_ptr<DistributedScan> scan) {
	auto result = make_uniq<GatherBindData>();
	result->token =
	    context.registered_state->GetOrCreate<InitiatorSessionState>(InitiatorSessionState::KEY)->Remember(scan);
	result->scan = std::move(scan);
	DescribeCluster(context, *result);
	return std::move(result);
}

shared_ptr<DistributedScan> GatherScan(const LogicalGet &get) {
	if (get.function.GetName().GetIdentifierName() != "skein_gather" || !get.bind_data) {
		return nullptr;
	}
	return get.bind_data->Cast<GatherBindData>().scan;
}

void CollectDistributedScans(LogicalOperator &plan, vector<shared_ptr<DistributedScan>> &result) {
	if (plan.type == LogicalOperatorType::LOGICAL_GET) {
		auto scan = GatherScan(plan.Cast<LogicalGet>());
		if (scan) {
			result.push_back(std::move(scan));
		}
	}
	for (auto &child : plan.children) {
		CollectDistributedScans(*child, result);
	}
}

TableFunction GetGatherFunction() {
	TableFunction function("skein_gather", {}, GatherFunction, GatherBind, GatherInitGlobal, GatherInitLocal);
	function.order_preservation_type = OrderPreservationType::NO_ORDER;
	function.to_string = GatherToString;
	function.get_metrics = GatherGetMetrics;
	function.table_scan_progress = GatherProgress;
	function.serialize = GatherSerialize;
	function.deserialize = GatherDeserialize;
	return function;
}

TableFunction GetLastCutsFunction() {
	return TableFunction("skein_last_cuts", {}, LastCutsFunction, LastCutsBind, LastCutsInit);
}

TableFunction GetLastReportFunction() {
	return TableFunction("skein_last_report", {}, LastReportFunction, LastReportBind, LastReportInit);
}

TableFunction GetLastScansFunction() {
	return TableFunction("skein_last_scans", {}, LastScansFunction, LastScansBind, LastScansInit);
}

} // namespace skein
