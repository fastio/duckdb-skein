#include "skein/exec/gather.hpp"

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
#include "skein/membership/nodes.hpp"

#include <condition_variable>

namespace skein {

using namespace duckdb;

idx_t LocalWorkerCount(ClientContext &context) {
	Value value;
	if (!context.TryGetCurrentSetting("skein_local_workers", value) || value.IsNull()) {
		return 0;
	}
	return UBigIntValue::Get(value.DefaultCastAs(LogicalType::UBIGINT));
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
	result["Table"] = bind.scan->table_location;
	// the sub-plan the workers run; two operators of the same name at the same depth need different keys
	auto add = [&](const std::pair<string, string> &line) {
		auto key = line.first;
		for (idx_t n = 2; result.find(key) != result.end(); n++) {
			key = line.first + " #" + std::to_string(n);
		}
		result[key] = line.second;
	};
	for (auto &line : bind.scan->plan_summary) {
		add(line);
	}
	// a shuffled aggregate: what the workers then run on the groups that hash to them
	auto &shuffle = bind.scan->shuffle;
	if (shuffle) {
		add({"Final", "by a hash of " + std::to_string(shuffle->key_count) +
		                  (shuffle->key_count == 1 ? " key column" : " key columns")});
		for (auto &line : shuffle->plan_summary) {
			add(line);
		}
	}
	return result;
}

//! A gather is part of the initiator's plan and is never shipped. It is serialized only when the plan is verified
//! by a round trip in this process, and then stands for the same scan again.
void GatherSerialize(Serializer &serializer, const optional_ptr<FunctionData> bind_data, const BoundTableFunction &) {
	serializer.WriteProperty(100, "token", bind_data->Cast<GatherBindData>().token);
}

unique_ptr<FunctionData> GatherDeserialize(Deserializer &deserializer, BoundTableFunction &) {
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
	result->workers = DescribeWorkers(context);
	return std::move(result);
}

struct GatherGlobalState : public GlobalTableFunctionState {
	//! Of a scan whose workers write. Declared before the run: it goes after the workers have stopped.
	unique_ptr<WriteGuard> write;
	unique_ptr<ScanRun> run;
	idx_t max_threads = 1;

	idx_t MaxThreads() const override {
		return max_threads;
	}
};

struct GatherLocalState : public LocalTableFunctionState {
	//! The chunk the output references until the next call
	unique_ptr<DataChunk> current;
};

//! Wakes a thread that waits synchronously (the scan runs outside a task and cannot park)
struct SyncWaiter {
	mutex lock;
	std::condition_variable ready;
	bool done = false;
};

unique_ptr<FunctionData> GatherBind(ClientContext &, TableFunctionBindInput &, vector<LogicalType> &,
                                    vector<Identifier> &) {
	throw BinderException("skein_gather is internal: the planner places it where a query is distributed");
}

unique_ptr<GlobalTableFunctionState> GatherInitGlobal(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind = input.bind_data->Cast<GatherBindData>();
	auto state = make_uniq<GatherGlobalState>();
	state->max_threads = NumericCast<idx_t>(TaskScheduler::GetScheduler(context).NumberOfThreads());
	// The joins above have finished their build sides by now and have left what they know about the rows of this
	// scan in its runtime filters.
	unique_ptr<TableFilterSet> runtime_filters;
	Value enabled;
	auto &filters = bind.scan->runtime_filters;
	if (filters && filters->HasFilters() && input.op && input.op->type == PhysicalOperatorType::TABLE_SCAN &&
	    (!context.TryGetCurrentSetting("skein_runtime_filters", enabled) || enabled.IsNull() ||
	     BooleanValue::Get(enabled.DefaultCastAs(LogicalType::BOOLEAN)))) {
		runtime_filters = filters->GetFinalTableFilters(input.op->Cast<PhysicalTableScan>(), nullptr);
	}
	if (bind.scan->begin_write) {
		state->write = bind.scan->begin_write(context);
	}
	state->run = make_uniq<ScanRun>(context, bind.scan, runtime_filters.get());
	return std::move(state);
}

unique_ptr<LocalTableFunctionState> GatherInitLocal(ExecutionContext &, TableFunctionInitInput &,
                                                    GlobalTableFunctionState *) {
	return make_uniq<GatherLocalState>();
}

//! What to add to an error of a worker: a table given by a path of this machine is read by every node itself
static string WorkerErrorHint(const DistributedScan &scan, const WorkerEvent &event) {
	const bool in_process = StringUtil::StartsWith(event.node_id, "local-");
	const bool local_path = scan.table_location.find("://") == string::npos ||
	                        StringUtil::StartsWith(scan.table_location, "file://");
	if (in_process || !local_path || event.exception_type != EnumUtil::ToString(ExceptionType::IO)) {
		return string();
	}
	return "; \"" + scan.table_location +
	       "\" is a path of the initiator's file system: every node reads the files itself and needs them at the "
	       "same path";
}

void GatherFunction(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &global = data.global_state->Cast<GatherGlobalState>();
	auto &stream = global.run->Stream();
	auto &local = data.local_state->Cast<GatherLocalState>();
	while (true) {
		WorkerEvent event;
		switch (NextStreamEvent(context, data, stream, event)) {
		case StreamPoll::CLOSED:
			if (global.write && global.run->Succeeded()) {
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
			local.current = std::move(event.chunk);
			if (global.write) {
				global.write->Returned(*local.current);
			}
			// An aggregate state arrives as its layout type or, from a worker of this process, as the state
			// type itself; the column is declared with the layout type and both have the same representation.
			for (idx_t c = 0; c < output.ColumnCount(); c++) {
				output.data[c].Reinterpret(local.current->data[c]);
			}
			output.SetCardinalityUnsafe(local.current->size());
			return;
		case WorkerEventKind::END_OF_STREAM:
			continue;
		case WorkerEventKind::EXCEPTION:
			if (event.node_id.empty()) {
				// not a worker's error: the scan itself gave up
				throw Exception(EnumUtil::FromString<ExceptionType>(event.exception_type.c_str()), event.message);
			}
			throw Exception(EnumUtil::FromString<ExceptionType>(event.exception_type.c_str()),
			                event.message + " (on worker " + event.node_id + ")" +
			                    WorkerErrorHint(*data.bind_data->Cast<GatherBindData>().scan, event));
		}
	}
}

//! The progress bar: the share of the scan's rows that are in splits the workers are through with
double GatherProgress(ClientContext &, const FunctionData *, const GlobalTableFunctionState *global_state) {
	if (!global_state) {
		return -1;
	}
	auto &run = global_state->Cast<GatherGlobalState>().run;
	auto progress = run ? run->Progress() : -1;
	return progress < 0 ? -1 : progress * 100.0;
}

//! EXPLAIN ANALYZE: what each worker did for this scan so far (skein_last_scans() has it once the statement ended)
void GatherGetMetrics(TableFunctionGetMetricsInput &input) {
	if (!input.global_state) {
		return;
	}
	auto &run = input.global_state->Cast<GatherGlobalState>().run;
	if (!run) {
		return;
	}
	bool shuffled = input.bind_data && input.bind_data->Cast<GatherBindData>().scan &&
	                input.bind_data->Cast<GatherBindData>().scan->shuffle;
	idx_t splits = 0;
	string nodes;
	for (auto &report : run->NodeReports()) {
		nodes += nodes.empty() ? "" : "\n";
		if (!report.error.empty()) {
			nodes += report.node_id + ": not used (" + report.error + ")";
			continue;
		}
		splits += report.splits;
		nodes += StringUtil::Format("%s: %llu splits (%s), %llu rows (%s)", report.node_id, report.splits,
		                            StringUtil::BytesToHumanReadableString(report.split_bytes), report.rows,
		                            StringUtil::BytesToHumanReadableString(report.bytes));
		if (report.elapsed_us >= 0) {
			nodes += StringUtil::Format(", %.1f ms", double(report.elapsed_us) / 1000.0);
		}
		if (shuffled) {
			nodes += StringUtil::Format(", shuffled %llu out / %llu in", report.exchange_rows_out,
			                            report.exchange_rows_in);
		}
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

unique_ptr<FunctionData> LastScansBind(ClientContext &, TableFunctionBindInput &, vector<LogicalType> &types,
                                       vector<Identifier> &names) {
	child_list_t<LogicalType> columns {{"scan_id", LogicalType::VARCHAR},
	                                   {"node_id", LogicalType::VARCHAR},
	                                   {"task_requests", LogicalType::BIGINT},
	                                   {"splits", LogicalType::BIGINT},
	                                   {"rows", LogicalType::BIGINT},
	                                   {"error", LogicalType::VARCHAR},
	                                   {"stolen", LogicalType::BIGINT},
	                                   {"runtime_filters", LogicalType::BIGINT},
	                                   {"bytes", LogicalType::BIGINT},
	                                   {"elapsed_us", LogicalType::BIGINT},
	                                   {"exchange_rows_out", LogicalType::BIGINT},
	                                   {"exchange_rows_in", LogicalType::BIGINT}};
	for (auto &column : columns) {
		names.emplace_back(column.first);
		types.push_back(column.second);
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
	idx_t count = 0;
	for (; state.next < state.reports.size() && count < STANDARD_VECTOR_SIZE; state.next++, count++) {
		auto &report = state.reports[state.next];
		output.SetValue(0, count, Value(report.scan_id));
		output.SetValue(1, count, Value(report.node_id));
		output.SetValue(2, count, Value::BIGINT(NumericCast<int64_t>(report.task_requests)));
		output.SetValue(3, count, Value::BIGINT(NumericCast<int64_t>(report.splits)));
		output.SetValue(4, count, Value::BIGINT(NumericCast<int64_t>(report.rows)));
		output.SetValue(5, count, report.error.empty() ? Value(LogicalType::VARCHAR) : Value(report.error));
		output.SetValue(6, count, Value::BIGINT(NumericCast<int64_t>(report.stolen)));
		output.SetValue(7, count, Value::BIGINT(NumericCast<int64_t>(report.runtime_filters)));
		output.SetValue(8, count, Value::BIGINT(NumericCast<int64_t>(report.bytes)));
		output.SetValue(9, count, report.elapsed_us < 0 ? Value(LogicalType::BIGINT) : Value::BIGINT(report.elapsed_us));
		output.SetValue(10, count, Value::BIGINT(NumericCast<int64_t>(report.exchange_rows_out)));
		output.SetValue(11, count, Value::BIGINT(NumericCast<int64_t>(report.exchange_rows_in)));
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
struct LastReportState : public GlobalTableFunctionState {
	vector<vector<Value>> rows;
	idx_t next = 0;
};

const child_list_t<LogicalType> &LastReportColumns() {
	static const child_list_t<LogicalType> columns {{"scan_id", LogicalType::VARCHAR},
	                                                {"table_location", LogicalType::VARCHAR},
	                                                {"mode", LogicalType::VARCHAR},
	                                                {"reason", LogicalType::VARCHAR},
	                                                {"worker_plan", LogicalType::VARCHAR},
	                                                {"nodes", LogicalType::BIGINT},
	                                                {"skipped_nodes", LogicalType::VARCHAR},
	                                                {"splits", LogicalType::BIGINT},
	                                                {"split_rows", LogicalType::BIGINT},
	                                                {"split_bytes", LogicalType::BIGINT},
	                                                {"returned_rows", LogicalType::BIGINT},
	                                                {"returned_bytes", LogicalType::BIGINT},
	                                                {"returned_ratio", LogicalType::DOUBLE},
	                                                {"planning_us", LogicalType::BIGINT},
	                                                {"startup_us", LogicalType::BIGINT},
	                                                {"first_rows_us", LogicalType::BIGINT},
	                                                {"total_us", LogicalType::BIGINT}};
	return columns;
}

unique_ptr<FunctionData> LastReportBind(ClientContext &, TableFunctionBindInput &, vector<LogicalType> &types,
                                        vector<Identifier> &names) {
	for (auto &column : LastReportColumns()) {
		names.emplace_back(column.first);
		types.push_back(column.second);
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
	// they belong to the scans that ran last unless a statement was planned since and ran none. (no-shuffle says
	// why an aggregate the workers run is merged here: no operator stayed here for it.)
	string reason;
	for (auto &note : notes) {
		if (StringUtil::StartsWith(note.kind, "no-") && note.kind != "no-shuffle") {
			reason += (reason.empty() ? "" : "; ") + note.detail;
		}
	}
	auto column_count = LastReportColumns().size();
	// What the statement read on this node: one row, no scan
	auto local_tables = session->LocalTables();
	vector<Value> local_row;
	if (!local_tables.empty()) {
		for (auto &column : LastReportColumns()) {
			local_row.emplace_back(column.second);
		}
		local_row[1] = Value(local_tables);
		local_row[2] = Value("local");
		local_row[3] = reason.empty() ? Value(LogicalType::VARCHAR) : Value(reason);
		local_row[5] = Value::BIGINT(0);
		local_row[13] = Value::BIGINT(session->PlanningUs());
	}
	if (cuts_are_newer && !local_row.empty()) {
		// nothing of the statement was distributed
		state->rows.push_back(std::move(local_row));
		return std::move(state);
	}
	auto nodes = session->Last();
	for (auto &scan : session->LastScans()) {
		idx_t ran = 0, splits = 0, split_rows = 0, split_bytes = 0, rows = 0, bytes = 0;
		string skipped;
		// (a scan can run more than once in a statement; its node rows are then those of all its runs)
		for (auto &node : nodes) {
			if (node.scan_id != scan.scan_id) {
				continue;
			}
			if (!node.error.empty()) {
				skipped += (skipped.empty() ? "" : "; ") + node.node_id + ": " + node.error;
				continue;
			}
			ran++;
			splits += node.splits;
			split_rows += node.split_rows;
			split_bytes += node.split_bytes;
			rows += node.rows;
			bytes += node.bytes;
		}
		vector<Value> row(column_count);
		row[0] = Value(scan.scan_id);
		row[1] = Value(scan.table_location);
		row[2] = Value(scan.mode);
		row[3] = cuts_are_newer || reason.empty() ? Value(LogicalType::VARCHAR) : Value(reason);
		row[4] = Value(scan.worker_plan);
		row[5] = Value::BIGINT(NumericCast<int64_t>(ran));
		row[6] = skipped.empty() ? Value(LogicalType::VARCHAR) : Value(skipped);
		row[7] = Value::BIGINT(NumericCast<int64_t>(splits));
		row[8] = Value::BIGINT(NumericCast<int64_t>(split_rows));
		row[9] = Value::BIGINT(NumericCast<int64_t>(split_bytes));
		row[10] = Value::BIGINT(NumericCast<int64_t>(rows));
		row[11] = Value::BIGINT(NumericCast<int64_t>(bytes));
		row[12] = split_rows == 0 ? Value(LogicalType::DOUBLE) : Value::DOUBLE(double(rows) / double(split_rows));
		row[13] = cuts_are_newer ? Value(LogicalType::BIGINT) : Value::BIGINT(session->PlanningUs());
		row[14] = Value::BIGINT(scan.startup_us);
		row[15] = scan.first_rows_us < 0 ? Value(LogicalType::BIGINT) : Value::BIGINT(scan.first_rows_us);
		row[16] = Value::BIGINT(scan.total_us);
		state->rows.push_back(std::move(row));
	}
	if (!cuts_are_newer && !local_row.empty()) {
		// ... and what the statement read here next to its distributed scans
		state->rows.push_back(std::move(local_row));
	}
	return std::move(state);
}

void LastReportFunction(ClientContext &, TableFunctionInput &data, DataChunk &output) {
	auto &state = data.global_state->Cast<LastReportState>();
	idx_t count = 0;
	for (; state.next < state.rows.size() && count < STANDARD_VECTOR_SIZE; state.next++, count++) {
		auto &row = state.rows[state.next];
		for (idx_t column = 0; column < row.size(); column++) {
			output.SetValue(column, count, row[column]);
		}
	}
	output.SetChildCardinality(count);
}

} // namespace

StreamPoll NextStreamEvent(ClientContext &context, TableFunctionInput &data, WorkerStream &stream,
                           WorkerEvent &event) {
	// Parking needs a task to reschedule; otherwise wait on this thread.
	bool can_park = data.results_execution_mode == AsyncResultsExecutionMode::TASK_EXECUTOR && data.interrupt_state;
	while (true) {
		context.InterruptCheck();
		shared_ptr<SyncWaiter> waiter;
		std::function<void()> on_ready;
		if (can_park) {
			auto interrupt = *data.interrupt_state;
			on_ready = [interrupt]() { interrupt.Callback(); };
		} else {
			waiter = make_shared_ptr<SyncWaiter>();
			on_ready = [waiter]() {
				{
					lock_guard<mutex> guard(waiter->lock);
					waiter->done = true;
				}
				waiter->ready.notify_all();
			};
		}
		switch (stream.TryNext(event, std::move(on_ready))) {
		case StreamPoll::CLOSED:
			return StreamPoll::CLOSED;
		case StreamPoll::PENDING: {
			if (can_park) {
				data.async_result = AsyncResultType::BLOCKED;
				return StreamPoll::PENDING;
			}
			unique_lock<mutex> guard(waiter->lock);
			while (!waiter->done) {
				waiter->ready.wait_for(guard, std::chrono::milliseconds(10));
				if (context.IsInterrupted()) {
					throw InterruptException();
				}
			}
			continue;
		}
		case StreamPoll::EVENT:
			return StreamPoll::EVENT;
		}
	}
}

unique_ptr<FunctionData> MakeGatherBindData(ClientContext &context, shared_ptr<DistributedScan> scan) {
	auto result = make_uniq<GatherBindData>();
	result->token = context.registered_state->GetOrCreate<InitiatorSessionState>(InitiatorSessionState::KEY)
	                    ->Remember(scan);
	result->scan = std::move(scan);
	result->workers = DescribeWorkers(context);
	return std::move(result);
}

void CollectDistributedScans(LogicalOperator &plan, vector<shared_ptr<DistributedScan>> &result) {
	if (plan.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = plan.Cast<LogicalGet>();
		if (get.function.GetName().GetIdentifierName() == "skein_gather" && get.bind_data) {
			result.push_back(get.bind_data->Cast<GatherBindData>().scan);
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
