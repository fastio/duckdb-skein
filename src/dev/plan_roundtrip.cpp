#include "skein/dev/plan_roundtrip.hpp"

#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/query_result.hpp"
#include "duckdb/parser/statement/logical_plan_statement.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/planner/logical_operator.hpp"

#include "skein/exec/gather.hpp"
#include "skein/planner/plan_codec.hpp"

namespace skein {

using namespace duckdb;

namespace {

//! A serialized plan and the names of its output columns (the plan itself only carries types).
struct PlanEnvelope {
	vector<string> names;
	string plan;
};

string EncodeEnvelope(const PlanEnvelope &envelope) {
	MemoryStream stream;
	BinarySerializer serializer(stream);
	serializer.Begin();
	serializer.WriteProperty(100, "names", envelope.names);
	serializer.WriteProperty(101, "plan", envelope.plan);
	serializer.End();
	return string(const_char_ptr_cast(stream.GetData()), stream.GetPosition());
}

PlanEnvelope DecodeEnvelope(const string &bytes) {
	string copy = bytes;
	MemoryStream stream(data_ptr_cast(&copy[0]), copy.size());
	BinaryDeserializer deserializer(stream);
	deserializer.Begin();
	PlanEnvelope result;
	result.names = deserializer.ReadProperty<vector<string>>(100, "names");
	result.plan = deserializer.ReadProperty<string>(101, "plan");
	deserializer.End();
	return result;
}

unique_ptr<LogicalOperator> DeserializeBarePlan(ClientContext &context, const string &bytes) {
	string copy = bytes;
	MemoryStream stream(data_ptr_cast(&copy[0]), copy.size());
	bound_parameter_map_t parameters;
	return BinaryDeserializer::Deserialize<LogicalOperator>(stream, context, parameters);
}

//===--------------------------------------------------------------------===//
// skein_plan_export(sql): the optimized plan of sql, serialized as a worker receives a sub-plan
//===--------------------------------------------------------------------===//
struct PlanExportBindData : public TableFunctionData {
	string bytes;
	idx_t plan_bytes = 0;
};

struct OnceState : public GlobalTableFunctionState {
	bool done = false;
};

unique_ptr<FunctionData> PlanExportBind(ClientContext &context, TableFunctionBindInput &input,
                                        vector<LogicalType> &types, vector<Identifier> &names) {
	if (input.inputs[0].IsNull()) {
		throw InvalidInputException("skein_plan_export expects a query, got NULL");
	}
	auto sql = StringValue::Get(input.inputs[0]);
	// Plan on a separate connection (this one is busy binding), with the caller's variables.
	Connection con(*context.db);
	ClientConfig::GetConfig(*con.context).user_variables = ClientConfig::GetConfig(context).user_variables;
	PlanEnvelope envelope;
	{
		auto prepared = con.Prepare(sql);
		if (prepared->HasError()) {
			throw InvalidInputException("skein_plan_export: %s", prepared->GetError());
		}
		for (auto &name : prepared->GetNames()) {
			envelope.names.push_back(name.GetIdentifierName());
		}
	}
	auto plan = con.context->ExtractPlan(sql);
	MemoryStream stream;
	SerializationOptions options;
	options.storage_compatibility = StorageCompatibility::Latest();
	BinarySerializer::Serialize(*plan, stream, options);
	envelope.plan = string(const_char_ptr_cast(stream.GetData()), stream.GetPosition());

	auto result = make_uniq<PlanExportBindData>();
	result->plan_bytes = envelope.plan.size();
	result->bytes = EncodeEnvelope(envelope);
	names.emplace_back("plan");
	types.push_back(LogicalType::BLOB);
	names.emplace_back("plan_bytes");
	types.push_back(LogicalType::BIGINT);
	return std::move(result);
}

unique_ptr<GlobalTableFunctionState> OnceInit(ClientContext &, TableFunctionInitInput &) {
	return make_uniq<OnceState>();
}

void PlanExportFunction(ClientContext &, TableFunctionInput &data, DataChunk &output) {
	auto &state = data.global_state->Cast<OnceState>();
	if (state.done) {
		return;
	}
	state.done = true;
	auto &bind = data.bind_data->Cast<PlanExportBindData>();
	output.SetValue(0, 0, Value::BLOB_RAW(bind.bytes));
	output.SetValue(1, 0, Value::BIGINT(NumericCast<int64_t>(bind.plan_bytes)));
	output.SetChildCardinality(1);
}

//===--------------------------------------------------------------------===//
// skein_plan_execute(plan): deserialize and run a plan the way a worker does (fresh connection, optimizer off)
//===--------------------------------------------------------------------===//
struct PlanExecuteBindData : public TableFunctionData {
	string plan;
};

struct PlanExecuteState : public GlobalTableFunctionState {
	unique_ptr<Connection> con;
	unique_ptr<QueryResult> result;
	//! The chunk the output references until the next call.
	unique_ptr<DataChunk> current;
	bool done = false;
};

unique_ptr<Connection> WorkerConnection(DatabaseInstance &db) {
	auto con = make_uniq<Connection>(db);
	// SESSION: enable_optimizer is GLOBAL by default and would also switch it off for the calling connection.
	auto set = con->Query("SET SESSION enable_optimizer = false");
	if (set->HasError()) {
		throw InvalidInputException("skein_plan_execute: %s", set->GetError());
	}
	return con;
}

unique_ptr<FunctionData> PlanExecuteBind(ClientContext &context, TableFunctionBindInput &input,
                                         vector<LogicalType> &types, vector<Identifier> &names) {
	if (input.inputs[0].IsNull()) {
		throw InvalidInputException("skein_plan_execute expects a plan, got NULL");
	}
	auto envelope = DecodeEnvelope(StringValue::Get(input.inputs[0]));
	// Deserialize once here for the output types; execution deserializes again in its own connection.
	auto con = WorkerConnection(*context.db);
	con->BeginTransaction();
	auto plan = DeserializeBarePlan(*con->context, envelope.plan);
	plan->ResolveOperatorTypes();
	con->Commit();
	types = plan->types;
	if (envelope.names.size() != types.size()) {
		throw InvalidInputException("skein_plan_execute: plan has %llu columns but %llu names", types.size(),
		                            envelope.names.size());
	}
	for (auto &name : envelope.names) {
		names.emplace_back(name);
	}
	auto result = make_uniq<PlanExecuteBindData>();
	result->plan = std::move(envelope.plan);
	return std::move(result);
}

unique_ptr<GlobalTableFunctionState> PlanExecuteInit(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind = input.bind_data->Cast<PlanExecuteBindData>();
	auto state = make_uniq<PlanExecuteState>();
	state->con = WorkerConnection(*context.db);
	// Deserializing looks up catalog entries, so it runs inside the transaction that executes the plan.
	state->con->BeginTransaction();
	auto plan = DeserializeBarePlan(*state->con->context, bind.plan);
	plan->ResolveOperatorTypes();
	state->result = state->con->Query(make_uniq<LogicalPlanStatement>(std::move(plan)));
	if (state->result->HasError()) {
		throw InvalidInputException("skein_plan_execute: %s", state->result->GetError());
	}
	return std::move(state);
}

void PlanExecuteFunction(ClientContext &, TableFunctionInput &data, DataChunk &output) {
	auto &state = data.global_state->Cast<PlanExecuteState>();
	if (state.done) {
		return;
	}
	auto chunk = state.result->Fetch();
	if (!chunk || chunk->size() == 0) {
		if (state.result->HasError()) {
			throw InvalidInputException("skein_plan_execute: %s", state.result->GetError());
		}
		state.done = true;
		state.current.reset();
		state.con->Commit();
		return;
	}
	state.current = std::move(chunk);
	output.Reference(*state.current);
}

//===--------------------------------------------------------------------===//
// skein_worker_plans(sql): the physical plans workers build for the distributed scans of sql
//===--------------------------------------------------------------------===//
struct WorkerPlansBindData : public TableFunctionData {
	vector<string> scan_ids;
	vector<string> cut_kinds;
	vector<string> plans;
};

struct WorkerPlansState : public GlobalTableFunctionState {
	idx_t next = 0;
};

unique_ptr<FunctionData> WorkerPlansBind(ClientContext &context, TableFunctionBindInput &input,
                                         vector<LogicalType> &types, vector<Identifier> &names) {
	if (input.inputs[0].IsNull()) {
		throw InvalidInputException("skein_worker_plans expects a query, got NULL");
	}
	auto sql = StringValue::Get(input.inputs[0]);
	// Plan on a separate connection (this one is busy binding) with the caller's distribution settings.
	Connection con(*context.db);
	for (auto name : {"skein_cluster_nodes", "skein_local_workers", "skein_allow_approx", "skein_shuffle_aggregate"}) {
		Value value;
		if (context.TryGetCurrentSetting(name, value)) {
			auto set = con.Query(string("SET ") + name + " = " + value.ToSQLString());
			if (set->HasError()) {
				set->ThrowError();
			}
		}
	}
	auto plan = con.context->ExtractPlan(sql);
	vector<shared_ptr<DistributedScan>> scans;
	CollectDistributedScans(*plan, scans);

	auto result = make_uniq<WorkerPlansBindData>();
	for (auto &scan : scans) {
		auto worker = WorkerConnection(*context.db);
		worker->BeginTransaction();
		auto subplan = DeserializePlan(*worker->context, scan->serialized_plan);
		PhysicalPlanGenerator generator(*worker->context);
		auto physical = generator.Plan(std::move(subplan));
		result->scan_ids.push_back(scan->scan_id);
		result->cut_kinds.push_back(scan->cut_kind);
		result->plans.push_back(physical->Root().ToString());
		physical.reset();
		worker->Rollback();
		if (!scan->shuffle) {
			continue;
		}
		// a shuffled aggregate: the stage that finishes the groups, a row of its own
		worker = WorkerConnection(*context.db);
		worker->BeginTransaction();
		auto final_stage = DeserializePlan(*worker->context, scan->shuffle->serialized_plan);
		PhysicalPlanGenerator final_generator(*worker->context);
		auto final_physical = final_generator.Plan(std::move(final_stage));
		result->scan_ids.push_back(scan->scan_id);
		result->cut_kinds.push_back(scan->cut_kind + " final");
		result->plans.push_back(final_physical->Root().ToString());
		final_physical.reset();
		worker->Rollback();
	}
	names.emplace_back("scan_id");
	types.push_back(LogicalType::VARCHAR);
	names.emplace_back("cut");
	types.push_back(LogicalType::VARCHAR);
	names.emplace_back("plan");
	types.push_back(LogicalType::VARCHAR);
	return std::move(result);
}

unique_ptr<GlobalTableFunctionState> WorkerPlansInit(ClientContext &, TableFunctionInitInput &) {
	return make_uniq<WorkerPlansState>();
}

void WorkerPlansFunction(ClientContext &, TableFunctionInput &data, DataChunk &output) {
	auto &state = data.global_state->Cast<WorkerPlansState>();
	auto &bind = data.bind_data->Cast<WorkerPlansBindData>();
	idx_t count = 0;
	for (; state.next < bind.plans.size() && count < STANDARD_VECTOR_SIZE; state.next++, count++) {
		output.SetValue(0, count, Value(bind.scan_ids[state.next]));
		output.SetValue(1, count, Value(bind.cut_kinds[state.next]));
		output.SetValue(2, count, Value(bind.plans[state.next]));
	}
	output.SetChildCardinality(count);
}

} // namespace

TableFunction GetPlanExportFunction() {
	return TableFunction("skein_plan_export", {LogicalType::VARCHAR}, PlanExportFunction, PlanExportBind, OnceInit);
}

TableFunction GetPlanExecuteFunction() {
	return TableFunction("skein_plan_execute", {LogicalType::BLOB}, PlanExecuteFunction, PlanExecuteBind,
	                     PlanExecuteInit);
}

TableFunction GetWorkerPlansFunction() {
	return TableFunction("skein_worker_plans", {LogicalType::VARCHAR}, WorkerPlansFunction, WorkerPlansBind,
	                     WorkerPlansInit);
}

//===--------------------------------------------------------------------===//
// skein_dev_unshippable(x)
//===--------------------------------------------------------------------===//
namespace {

void UnshippableFunction(DataChunk &args, ExpressionState &, Vector &result) {
	result.Reference(args.data[0]);
}

void UnshippableSerialize(Serializer &, const optional_ptr<FunctionData>, const BoundScalarFunction &) {
	throw NotImplementedException("skein_dev_unshippable cannot be serialized");
}

unique_ptr<FunctionData> UnshippableDeserialize(Deserializer &, BoundScalarFunction &) {
	throw NotImplementedException("skein_dev_unshippable cannot be deserialized");
}

} // namespace

ScalarFunction GetDevUnshippableFunction() {
	ScalarFunction function("skein_dev_unshippable", {LogicalType::BIGINT}, LogicalType::BIGINT, UnshippableFunction);
	function.SetSerializeCallback(UnshippableSerialize);
	function.SetDeserializeCallback(UnshippableDeserialize);
	return function;
}

} // namespace skein
