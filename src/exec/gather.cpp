#include "skein/exec/gather.hpp"

#include "duckdb/planner/operator/logical_get.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/main/client_context.hpp"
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
};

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
	return std::move(result);
}

struct GatherGlobalState : public GlobalTableFunctionState {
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
	state->run = make_uniq<ScanRun>(context, bind.scan, runtime_filters.get());
	return std::move(state);
}

unique_ptr<LocalTableFunctionState> GatherInitLocal(ExecutionContext &, TableFunctionInitInput &,
                                                    GlobalTableFunctionState *) {
	return make_uniq<GatherLocalState>();
}

void GatherFunction(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &stream = data.global_state->Cast<GatherGlobalState>().run->Stream();
	auto &local = data.local_state->Cast<GatherLocalState>();
	// Parking needs a task to reschedule; otherwise wait on this thread.
	bool can_park = data.results_execution_mode == AsyncResultsExecutionMode::TASK_EXECUTOR && data.interrupt_state;
	while (true) {
		context.InterruptCheck();
		WorkerEvent event;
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
			return;
		case StreamPoll::PENDING: {
			if (can_park) {
				data.async_result = AsyncResultType::BLOCKED;
				return;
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
			break;
		}
		switch (event.kind) {
		case WorkerEventKind::DATA:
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
		case WorkerEventKind::EXCEPTION:
			throw Exception(EnumUtil::FromString<ExceptionType>(event.exception_type.c_str()),
			                event.message + " (on worker " + event.node_id + ")");
		}
	}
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
	                                   {"runtime_filters", LogicalType::BIGINT}};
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

} // namespace

unique_ptr<FunctionData> MakeGatherBindData(ClientContext &context, shared_ptr<DistributedScan> scan) {
	auto result = make_uniq<GatherBindData>();
	result->token = context.registered_state->GetOrCreate<InitiatorSessionState>(InitiatorSessionState::KEY)
	                    ->Remember(scan);
	result->scan = std::move(scan);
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
	function.serialize = GatherSerialize;
	function.deserialize = GatherDeserialize;
	return function;
}

TableFunction GetLastCutsFunction() {
	return TableFunction("skein_last_cuts", {}, LastCutsFunction, LastCutsBind, LastCutsInit);
}

TableFunction GetLastScansFunction() {
	return TableFunction("skein_last_scans", {}, LastScansFunction, LastScansBind, LastScansInit);
}

} // namespace skein
