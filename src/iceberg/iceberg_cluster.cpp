#include "skein/iceberg/iceberg_cluster.hpp"

#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/function/partition_stats.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

#include "skein/iceberg/split_codec.hpp"
#include "skein/iceberg/task_scan.hpp"
#include "skein/split/split_source.hpp"

#include <chrono>
#include <thread>

namespace skein {

using namespace duckdb;

namespace {

//===--------------------------------------------------------------------===//
// iceberg_cluster: plans with iceberg's scan planner and reads every task locally
//===--------------------------------------------------------------------===//
struct IcebergClusterBindData : public TableFunctionData {
	shared_ptr<IcebergClusterTable> table;
};

struct IcebergClusterGlobalState : public TaskScanGlobalState {
	IcebergClusterGlobalState(ClientContext &context, const IcebergClusterTable &table,
	                          vector<ColumnIndex> column_indexes, optional_ptr<TableFilterSet> filters)
	    : TaskScanGlobalState(std::move(column_indexes), filters), execution(table.execution),
	      planner(table.CreatePlanner(context, this->column_indexes, this->filters.get())) {
	}

	shared_ptr<IcebergTaskExecutionContext> execution;
	unique_ptr<IcebergScanPlanner> planner;
	idx_t next_task = 0;

	TaskPoll PollTask(ClientContext &, unique_lock<mutex> &, TaskStart &start) override {
		auto task = planner->GetScanTask(next_task);
		if (!task) {
			return TaskPoll::DONE;
		}
		next_task++;
		start = IcebergTask(execution, std::move(*task));
		return TaskPoll::TASK;
	}
};

unique_ptr<FunctionData> IcebergClusterBind(ClientContext &context, TableFunctionBindInput &input,
                                            vector<LogicalType> &types, vector<Identifier> &names) {
	auto result = make_uniq<IcebergClusterBindData>();
	result->table = input.inputs.empty() ? ResolveIcebergCatalogTable(context, input, "iceberg_cluster")
	                                     : ResolveIcebergTable(context, input, "iceberg_cluster");
	BindIcebergTableColumns(result->table->execution->schema, types, names);
	return std::move(result);
}

unique_ptr<GlobalTableFunctionState> IcebergClusterInitGlobal(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind = input.bind_data->Cast<IcebergClusterBindData>();
	return make_uniq<IcebergClusterGlobalState>(context, *bind.table, input.column_indexes, input.filters);
}

//! The number of rows the optimizer plans with (join order, which side of a join is built). Taken from the
//! snapshot's summary, which costs nothing to read; no column statistics are reported (they would be baked into
//! the sub-plans the workers run as they are).
unique_ptr<NodeStatistics> IcebergClusterCardinality(ClientContext &context, const FunctionData *bind_data) {
	auto &table = *bind_data->Cast<IcebergClusterBindData>().table;
	auto snapshot = table.scan_info->snapshot_info.snapshot;
	if (!snapshot) {
		// a table without a snapshot has no rows
		return make_uniq<NodeStatistics>(0);
	}
	auto &metrics = snapshot->metrics.GetMetrics();
	auto total = metrics.find(IcebergSnapshotMetricType::TOTAL_RECORDS);
	if (total != metrics.end() && total->second >= 0) {
		return make_uniq<NodeStatistics>(NumericCast<idx_t>(total->second));
	}
	// The writer left no summary: count from the manifests, as iceberg_scan does.
	auto counted = table.CreatePlanner(context, {}, nullptr)->GetCardinality();
	return counted ? make_uniq<NodeStatistics>(counted->estimated_cardinality) : nullptr;
}

//! The exact number of rows of the table when the manifests give it (no delete file applies), as iceberg_scan
//! reports it. The optimizer answers count(*) from it, and then nothing of the query is distributed.
vector<PartitionStatistics> IcebergClusterPartitionStats(ClientContext &context, GetPartitionStatsInput &input) {
	auto &table = *input.bind_data->Cast<IcebergClusterBindData>().table;
	vector<PartitionStatistics> result;
	table.CreatePlanner(context, {}, nullptr)->GetStatistics(result);
	return result;
}

//===--------------------------------------------------------------------===//
// skein_iceberg_binding: what iceberg_cluster pins for a table
//===--------------------------------------------------------------------===//
struct OnceGlobalState : public GlobalTableFunctionState {
	bool done = false;
};

unique_ptr<GlobalTableFunctionState> OnceInitGlobal(ClientContext &, TableFunctionInitInput &) {
	return make_uniq<OnceGlobalState>();
}

unique_ptr<FunctionData> IcebergBindingBind(ClientContext &context, TableFunctionBindInput &input,
                                            vector<LogicalType> &types, vector<Identifier> &names) {
	auto result = make_uniq<IcebergClusterBindData>();
	result->table = ResolveIcebergTable(context, input, "skein_iceberg_binding");
	child_list_t<LogicalType> columns {{"table_location", LogicalType::VARCHAR},
	                                   {"format_version", LogicalType::INTEGER},
	                                   {"snapshot_id", LogicalType::BIGINT},
	                                   {"schema_id", LogicalType::INTEGER},
	                                   {"column_count", LogicalType::BIGINT},
	                                   {"metadata_json_bytes", LogicalType::BIGINT}};
	for (auto &column : columns) {
		names.emplace_back(column.first);
		types.push_back(column.second);
	}
	return std::move(result);
}

void IcebergBindingFunction(ClientContext &, TableFunctionInput &data, DataChunk &output) {
	auto &state = data.global_state->Cast<OnceGlobalState>();
	if (state.done) {
		return;
	}
	state.done = true;
	auto &table = *data.bind_data->Cast<IcebergClusterBindData>().table;
	auto &metadata = table.execution->metadata;
	auto snapshot_id = table.SnapshotId();
	output.SetValue(0, 0, Value(table.table_location));
	output.SetValue(1, 0, Value::INTEGER(metadata.iceberg_version));
	output.SetValue(2, 0, snapshot_id ? Value::BIGINT(*snapshot_id) : Value(LogicalType::BIGINT));
	output.SetValue(3, 0, Value::INTEGER(table.SchemaId()));
	output.SetValue(4, 0, Value::BIGINT(NumericCast<int64_t>(table.execution->schema.columns.size())));
	output.SetValue(5, 0, Value::BIGINT(NumericCast<int64_t>(metadata.ToJSON().size())));
	output.SetChildCardinality(1);
}

//===--------------------------------------------------------------------===//
// skein_iceberg_export_splits: the encoded query binding and every task, as the initiator sends them
//===--------------------------------------------------------------------===//
struct ExportSplitsGlobalState : public GlobalTableFunctionState {
	unique_ptr<IcebergScanPlanner> planner;
	IcebergQueryBinding binding;
	bool binding_done = false;
	bool done = false;
	idx_t next_task = 0;
};

unique_ptr<FunctionData> ExportSplitsBind(ClientContext &context, TableFunctionBindInput &input,
                                          vector<LogicalType> &types, vector<Identifier> &names) {
	auto result = make_uniq<IcebergClusterBindData>();
	result->table = ResolveIcebergTable(context, input, "skein_iceberg_export_splits");
	names.emplace_back("kind");
	types.push_back(LogicalType::VARCHAR);
	names.emplace_back("seq");
	types.push_back(LogicalType::BIGINT);
	names.emplace_back("payload");
	types.push_back(LogicalType::BLOB);
	return std::move(result);
}

unique_ptr<GlobalTableFunctionState> ExportSplitsInitGlobal(ClientContext &context, TableFunctionInitInput &input) {
	auto &table = *input.bind_data->Cast<IcebergClusterBindData>().table;
	auto result = make_uniq<ExportSplitsGlobalState>();
	result->planner = table.CreatePlanner(context, {}, nullptr);
	result->binding = table.CreateBinding();
	return std::move(result);
}

void ExportSplitsFunction(ClientContext &, TableFunctionInput &data, DataChunk &output) {
	auto &state = data.global_state->Cast<ExportSplitsGlobalState>();
	idx_t count = 0;
	if (!state.binding_done) {
		state.binding_done = true;
		output.SetValue(0, count, Value("binding"));
		output.SetValue(1, count, Value::BIGINT(0));
		output.SetValue(2, count, Value::BLOB_RAW(state.binding.Encode()));
		count++;
	}
	for (; !state.done && count < STANDARD_VECTOR_SIZE; count++) {
		auto task = state.planner->GetScanTask(state.next_task);
		if (!task) {
			state.done = true;
			break;
		}
		state.next_task++;
		output.SetValue(0, count, Value("task"));
		output.SetValue(1, count, Value::BIGINT(NumericCast<int64_t>(state.next_task)));
		output.SetValue(2, count, Value::BLOB_RAW(EncodeIcebergTask(*task, state.binding.task_type)));
	}
	output.SetChildCardinality(count);
}

//===--------------------------------------------------------------------===//
// skein_iceberg_read_splits(binding, splits): a worker rebuilding executor input from encoded splits
//===--------------------------------------------------------------------===//
struct ReadSplitsBindData : public TableFunctionData {
	//! The encoded IcebergQueryBinding: what a serialized sub-plan carries to rebuild the scan on a worker.
	string binding;
	unique_ptr<IcebergBoundScan> scan;
	vector<string> splits;
	//! Testing: wait this long before each split is handed out, like a TaskRequest round trip.
	int64_t arrival_delay_ms = 0;
};

struct ReadSplitsGlobalState : public TaskScanGlobalState {
	ReadSplitsGlobalState(const ReadSplitsBindData &bind, vector<ColumnIndex> column_indexes,
	                      optional_ptr<TableFilterSet> filters)
	    : TaskScanGlobalState(std::move(column_indexes), filters), bind(bind) {
	}

	const ReadSplitsBindData &bind;
	idx_t next_split = 0;

	TaskPoll PollTask(ClientContext &, unique_lock<mutex> &, TaskStart &start) override {
		if (next_split >= bind.splits.size()) {
			return TaskPoll::DONE;
		}
		if (bind.arrival_delay_ms > 0) {
			std::this_thread::sleep_for(std::chrono::milliseconds(bind.arrival_delay_ms));
		}
		start = IcebergTask(bind.scan->execution, bind.scan->DecodeTask(bind.splits[next_split++]));
		return TaskPoll::TASK;
	}
};

unique_ptr<FunctionData> ReadSplitsBind(ClientContext &, TableFunctionBindInput &input, vector<LogicalType> &types,
                                        vector<Identifier> &names) {
	auto &binding = input.inputs[0];
	auto &splits = input.inputs[1];
	if (binding.IsNull()) {
		throw InvalidInputException("skein_iceberg_read_splits expects a query binding, got NULL");
	}
	auto result = make_uniq<ReadSplitsBindData>();
	result->binding = StringValue::Get(binding);
	result->scan = make_uniq<IcebergBoundScan>(IcebergQueryBinding::Decode(result->binding));
	if (!splits.IsNull()) {
		for (auto &split : ListValue::GetChildren(splits)) {
			if (split.IsNull()) {
				throw InvalidInputException("skein_iceberg_read_splits splits cannot contain NULL");
			}
			result->splits.push_back(StringValue::Get(split));
		}
	}
	auto delay = input.named_parameters.find("arrival_delay_ms");
	if (delay != input.named_parameters.end() && !delay->second.IsNull()) {
		result->arrival_delay_ms = BigIntValue::Get(delay->second);
	}
	types = result->scan->types;
	names = result->scan->names;
	return std::move(result);
}

unique_ptr<GlobalTableFunctionState> ReadSplitsInitGlobal(ClientContext &, TableFunctionInitInput &input) {
	auto &bind = input.bind_data->Cast<ReadSplitsBindData>();
	return make_uniq<ReadSplitsGlobalState>(bind, input.column_indexes, input.filters);
}

//! A worker sub-plan carries the scan as its binding and splits; deserializing rebuilds the execution context from
//! the metadata without resolving the table again.
void ReadSplitsSerialize(Serializer &serializer, const optional_ptr<FunctionData> bind_data,
                         const BoundTableFunction &) {
	auto &bind = bind_data->Cast<ReadSplitsBindData>();
	serializer.WriteProperty(100, "binding", bind.binding);
	serializer.WriteProperty(101, "splits", bind.splits);
	serializer.WritePropertyWithDefault<int64_t>(102, "arrival_delay_ms", bind.arrival_delay_ms, 0);
}

unique_ptr<FunctionData> ReadSplitsDeserialize(Deserializer &deserializer, BoundTableFunction &) {
	auto result = make_uniq<ReadSplitsBindData>();
	result->binding = deserializer.ReadProperty<string>(100, "binding");
	result->splits = deserializer.ReadProperty<vector<string>>(101, "splits");
	result->arrival_delay_ms = deserializer.ReadPropertyWithExplicitDefault<int64_t>(102, "arrival_delay_ms", 0);
	result->scan = make_uniq<IcebergBoundScan>(IcebergQueryBinding::Decode(result->binding));
	return std::move(result);
}

} // namespace

shared_ptr<IcebergClusterTable> IcebergClusterTableOf(const LogicalGet &get) {
	if (get.function.GetName().GetIdentifierName() != "iceberg_cluster" || !get.bind_data) {
		return nullptr;
	}
	return get.bind_data->Cast<IcebergClusterBindData>().table;
}

//! iceberg_cluster(catalog_table := 'catalog.schema.table', ...)
static TableFunction IcebergClusterByName() {
	TableFunction by_name("iceberg_cluster", {}, nullptr, IcebergClusterBind, IcebergClusterInitGlobal);
	AddIcebergCatalogTableOptions(by_name);
	SetTaskScanCallbacks(by_name);
	by_name.cardinality = IcebergClusterCardinality;
	by_name.get_partition_stats = IcebergClusterPartitionStats;
	return by_name;
}

//! iceberg_cluster('<location>', ...)
static TableFunction IcebergClusterByLocation() {
	TableFunction by_location("iceberg_cluster", {LogicalType::VARCHAR}, nullptr, IcebergClusterBind,
	                          IcebergClusterInitGlobal);
	AddIcebergLocationOptions(by_location);
	SetTaskScanCallbacks(by_location);
	by_location.cardinality = IcebergClusterCardinality;
	by_location.get_partition_stats = IcebergClusterPartitionStats;
	return by_location;
}

//! Makes `get` the scan `function` binds for `table` from these arguments, when its columns are those of `get`
static bool ReplaceGet(LogicalGet &get, shared_ptr<IcebergClusterTable> table, TableFunction function,
                       vector<Value> parameters, named_argument_map_t named_parameters) {
	vector<LogicalType> types;
	vector<Identifier> names;
	BindIcebergTableColumns(table->execution->schema, types, names);
	if (types != get.returned_types || names != get.names) {
		return false;
	}
	// The statement was bound to the columns by their position, which is the same in both scans, so the column
	// ids and the projection stay. Nothing has been pushed into the scan yet.
	D_ASSERT(!get.table_filters.HasFilters() && !get.dynamic_filters);
	auto bind_data = make_uniq<IcebergClusterBindData>();
	bind_data->table = std::move(table);
	get.function = BoundTableFunction(std::move(function));
	get.bind_data = std::move(bind_data);
	get.bind_info.reset();
	get.virtual_columns = virtual_column_map_t();
	// When the plan is rebuilt from its serialized form the function binds again from these.
	get.parameters = std::move(parameters);
	get.named_parameters = std::move(named_parameters);
	get.extra_info = ExtraOperatorInfo();
	get.at_clause.reset();
	return true;
}

bool ReplaceByIcebergCluster(LogicalGet &get, shared_ptr<IcebergClusterTable> table, const string &name) {
	// the same table, at the snapshot that was resolved here
	named_argument_map_t named_parameters;
	named_parameters["catalog_table"] = Value(name);
	auto snapshot_id = table->SnapshotId();
	if (get.at_clause && snapshot_id) {
		named_parameters["snapshot_from_id"] = Value::UBIGINT(NumericCast<uint64_t>(*snapshot_id));
	}
	return ReplaceGet(get, std::move(table), IcebergClusterByName(), {}, std::move(named_parameters));
}

bool ReplaceByIcebergClusterAt(LogicalGet &get, shared_ptr<IcebergClusterTable> table,
                               named_argument_map_t named_parameters) {
	vector<Value> parameters;
	parameters.emplace_back(table->input);
	return ReplaceGet(get, std::move(table), IcebergClusterByLocation(), std::move(parameters),
	                  std::move(named_parameters));
}

TableFunctionSet GetIcebergClusterFunction() {
	TableFunctionSet set("iceberg_cluster");
	set.AddFunction(IcebergClusterByLocation());
	set.AddFunction(IcebergClusterByName());
	return set;
}

TableFunction GetIcebergBindingFunction() {
	TableFunction function("skein_iceberg_binding", {LogicalType::VARCHAR}, IcebergBindingFunction,
	                       IcebergBindingBind, OnceInitGlobal);
	AddIcebergLocationOptions(function);
	return function;
}

TableFunction GetIcebergExportSplitsFunction() {
	TableFunction function("skein_iceberg_export_splits", {LogicalType::VARCHAR}, ExportSplitsFunction,
	                       ExportSplitsBind, ExportSplitsInitGlobal);
	AddIcebergLocationOptions(function);
	return function;
}

TableFunction GetIcebergReadSplitsFunction() {
	TableFunction function("skein_iceberg_read_splits", {LogicalType::BLOB, LogicalType::LIST(LogicalType::BLOB)},
	                       nullptr, ReadSplitsBind, ReadSplitsInitGlobal);
	function.GetSignature().WithTypedKwargs(
	    "options", [&](TypedKwargs &options) { options.Add("arrival_delay_ms", LogicalType::BIGINT); });
	SetTaskScanCallbacks(function);
	function.serialize = ReadSplitsSerialize;
	function.deserialize = ReadSplitsDeserialize;
	return function;
}

} // namespace skein
