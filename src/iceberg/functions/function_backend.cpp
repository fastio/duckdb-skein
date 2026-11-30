// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// The Iceberg backend over the table functions the iceberg extension registers: iceberg_scan_plan gives the file
// tasks of a scan, one row each, and iceberg_scan_tasks reads tasks. Both are found by name in the catalog, so
// nothing of that extension is compiled or linked against.
//
// A task goes to a worker the way the internal backend sends it: the per-file columns of its row with the split,
// what the rows of a scan have in common (the table metadata, the snapshot, the schema) once per query.
//===----------------------------------------------------------------------===//
#include "skein/iceberg/backend.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/common/json_document.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/open_file_info.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/keyword_helper.hpp"
#include "duckdb/parser/qualified_name.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/tableref/bound_at_clause.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include "skein/errors.hpp"
#include "skein/iceberg/row_groups.hpp"
#include "skein/iceberg/task_scan.hpp"

namespace skein {

using namespace duckdb;

namespace {

//===--------------------------------------------------------------------===//
// The task contract of iceberg_scan_plan / iceberg_scan_tasks
//===--------------------------------------------------------------------===//
//! The columns of a task row, in the order iceberg_scan_plan returns them
enum TaskColumn : idx_t {
	FILE_PATH,
	FILE_FORMAT,
	FILE_SIZE,
	RECORD_COUNT,
	SEQUENCE_NUMBER,
	FIRST_ROW_ID,
	PARTITION_SPEC_ID,
	PARTITION_CONSTANTS,
	DELETE_FILES,
	SNAPSHOT_ID,
	SCHEMA_ID,
	METADATA,
	SCHEMA,
	ROW_FILTER,
	COLUMN_COUNT
};

const char *const TASK_COLUMN_NAMES[] = {"file_path",       "file_format",  "file_size_in_bytes", "record_count",
                                         "sequence_number", "first_row_id", "partition_spec_id",  "partition_constants",
                                         "delete_files",    "snapshot_id",  "schema_id",          "metadata",
                                         "schema",          "row_filter"};

//! The columns that differ from file to file; the rest are the same for every task of a scan
constexpr idx_t PER_FILE_COLUMNS = DELETE_FILES + 1;

//! Checks that `task_type` is the task row this backend was written for
void CheckTaskType(const LogicalType &task_type) {
	bool known = task_type.id() == LogicalTypeId::STRUCT && StructType::GetChildCount(task_type) == COLUMN_COUNT;
	for (idx_t i = 0; known && i < COLUMN_COUNT; i++) {
		known = StringUtil::CIEquals(StructType::GetChildName(task_type, i).GetIdentifierName(), TASK_COLUMN_NAMES[i]);
	}
	if (!known || StructType::GetChildType(task_type, SCHEMA).id() != LogicalTypeId::STRUCT) {
		throw NotImplementedException("skein: the iceberg extension loaded here describes a scan task as %s, which "
		                              "this version of skein does not read",
		                              task_type.ToString());
	}
}

//! The columns of the table, from the task type
void SchemaColumns(const LogicalType &task_type, vector<LogicalType> &types, vector<Identifier> &names) {
	for (auto &column : StructType::GetChildTypes(StructType::GetChildType(task_type, SCHEMA))) {
		names.emplace_back(column.first);
		types.push_back(column.second);
	}
}

//===--------------------------------------------------------------------===//
// Calling a table function of the catalog
//===--------------------------------------------------------------------===//
struct FunctionCall {
	TableFunction function;
	unique_ptr<FunctionData> bind;
	vector<LogicalType> types;
	vector<Identifier> names;
};

FunctionCall BindCall(ClientContext &context, const char *name, vector<Value> arguments,
                      named_argument_map_t parameters) {
	FunctionCall call;
	auto &entry = Catalog::GetEntry<TableFunctionCatalogEntry>(
	    context, QualifiedName(SYSTEM_CATALOG, DEFAULT_SCHEMA, Identifier(name)));
	vector<LogicalType> argument_types;
	for (auto &argument : arguments) {
		argument_types.push_back(argument.type());
	}
	call.function = *entry.functions.GetFunctionByArguments(context, argument_types);
	vector<LogicalType> input_types;
	vector<Identifier> input_names;
	TableFunctionRef ref;
	BoundTableFunction bound_function(call.function);
	TableFunctionBindInput bind_input(arguments, parameters, input_types, input_names, nullptr, nullptr, bound_function,
	                                  ref);
	call.bind = call.function.bind(context, bind_input, call.types, call.names);
	return call;
}

//! MemoryStream reads only from a mutable buffer.
struct ReadBuffer {
	explicit ReadBuffer(const string &bytes) : data(bytes), stream(data_ptr_cast(&data[0]), data.size()) {
	}
	string data;
	MemoryStream stream;
};

//===--------------------------------------------------------------------===//
// Tasks
//===--------------------------------------------------------------------===//
//! What the tasks of one scan have in common
struct ScanContext {
	LogicalType task_type;
	Value snapshot_id;
	Value schema_id;
	//! The table metadata as iceberg_scan_tasks takes it (VARIANT). A worker has it as text, and converts it when
	//! its first task is opened.
	string metadata_json;
	mutex lock;
	bool has_metadata = false;
	Value metadata;

	Value Metadata(ClientContext &context) {
		lock_guard<mutex> guard(lock);
		if (!has_metadata) {
			metadata =
			    Value(metadata_json).CastAs(context, LogicalType::JSON()).CastAs(context, LogicalType::VARIANT());
			has_metadata = true;
		}
		return metadata;
	}
};

//! iceberg_scan_tasks of one task as the executor of it
class FunctionSplitExecutor : public SplitExecutor {
public:
	FunctionSplitExecutor(ClientContext &context, FunctionCall call_p, vector<ColumnIndex> column_indexes_p,
	                      unique_ptr<TableFilterSet> filters_p)
	    : call(std::move(call_p)), column_indexes(std::move(column_indexes_p)), filters(std::move(filters_p)) {
		TableFunctionInitInput init(call.bind.get(), column_indexes, projection_ids, filters.get());
		global = call.function.init_global(context, init);
	}

	unique_ptr<LocalTableFunctionState> InitializeLocal(ExecutionContext &context) override {
		TableFunctionInitInput init(call.bind.get(), column_indexes, projection_ids, filters.get());
		return call.function.init_local(context, init, global.get());
	}

	bool Read(ClientContext &context, LocalTableFunctionState &local, DataChunk &output) override {
		output.Reset();
		TableFunctionInput input(call.bind.get(), &local, global.get());
		call.function.function(context, input, output);
		return output.size() > 0;
	}

private:
	// (the scan state goes before the bind data it refers to)
	FunctionCall call;
	vector<ColumnIndex> column_indexes;
	vector<idx_t> projection_ids;
	unique_ptr<TableFilterSet> filters;
	unique_ptr<GlobalTableFunctionState> global;
};

class FunctionFileTask : public IcebergFileTask {
public:
	//! `fields`: the per-file columns of the task row
	FunctionFileTask(shared_ptr<ScanContext> scan_p, vector<Value> fields_p)
	    : scan(std::move(scan_p)), fields(std::move(fields_p)) {
		if (fields.size() != PER_FILE_COLUMNS) {
			throw InvalidInputException("Iceberg split has %llu fields, expected %llu", fields.size(),
			                            PER_FILE_COLUMNS);
		}
		if (fields[FILE_PATH].IsNull()) {
			throw InvalidInputException("Iceberg split names no file");
		}
	}

	const string &FilePath() const override {
		return StringValue::Get(fields[FILE_PATH]);
	}
	int64_t FileSize() const override {
		return fields[FILE_SIZE].IsNull() ? 0 : BigIntValue::Get(fields[FILE_SIZE]);
	}
	int64_t RecordCount() const override {
		return fields[RECORD_COUNT].IsNull() ? 0 : BigIntValue::Get(fields[RECORD_COUNT]);
	}
	bool HasDeleteFiles() const {
		return !fields[DELETE_FILES].IsNull() && !ListValue::GetChildren(fields[DELETE_FILES]).empty();
	}

	string Encode(const LogicalType &) const override {
		MemoryStream stream;
		BinarySerializer serializer(stream);
		serializer.Begin();
		serializer.WriteProperty(100, "fields", fields);
		serializer.End();
		return string(const_char_ptr_cast(stream.GetData()), stream.GetPosition());
	}

	vector<idx_t> RowGroupRows(ClientContext &context) const override {
		// Named the way the reader of the task names the file, so that the two share what is cached of it.
		OpenFileInfo file(FilePath());
		file.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
		auto &options = file.extended_info->options;
		options["file_size"] = Value::UBIGINT(NumericCast<uint64_t>(MaxValue<int64_t>(FileSize(), 0)));
		options["validate_external_file_cache"] = Value::BOOLEAN(false);
		options["etag"] = Value("");
		options["last_modified"] = Value::TIMESTAMP(timestamp_t(0));
		return ParquetRowGroupRows(context, file);
	}

	shared_ptr<SplitExecutor> Open(ClientContext &context, vector<ColumnIndex> column_indexes,
	                               const TableFilterSet &filters) override {
		auto &task_type = scan->task_type;
		auto row = std::move(fields);
		row.push_back(scan->snapshot_id);
		row.push_back(scan->schema_id);
		row.push_back(scan->Metadata(context));
		// the columns of the table are in the type of this one; a row filter prunes files, which is done
		row.emplace_back(StructType::GetChildType(task_type, SCHEMA));
		row.emplace_back(LogicalType::VARCHAR);
		vector<Value> tasks;
		tasks.push_back(Value::STRUCT(task_type, std::move(row)));
		vector<Value> arguments;
		arguments.push_back(Value::LIST(task_type, std::move(tasks)));
		// One task per call: the threads of the scan that join this executor all read this file.
		auto call = BindCall(context, "iceberg_scan_tasks", std::move(arguments), named_argument_map_t());
		return make_shared_ptr<FunctionSplitExecutor>(context, std::move(call), std::move(column_indexes),
		                                              filters.Copy());
	}

private:
	shared_ptr<ScanContext> scan;
	vector<Value> fields;
};

//! iceberg_scan_plan, read row by row
class FunctionTaskPlan : public IcebergTaskPlan {
public:
	FunctionTaskPlan(ClientContext &context_p, FunctionCall call_p) : context(context_p), call(std::move(call_p)) {
		vector<column_t> column_ids;
		for (idx_t i = 0; i < call.types.size(); i++) {
			column_ids.push_back(i);
		}
		TableFunctionInitInput init(call.bind.get(), std::move(column_ids), projection_ids, nullptr);
		global = call.function.init_global(context, init);
		chunk.Initialize(Allocator::Get(context), call.types);
	}

	//! Tasks of the rows refer to `scan_p`; without it, to what the first row says the scan is
	void SetScan(shared_ptr<ScanContext> scan_p) {
		scan = std::move(scan_p);
	}

	//! Positions on the next row; false when there are no more
	bool NextRow() {
		if (done) {
			return false;
		}
		row++;
		if (row < chunk.size()) {
			return true;
		}
		chunk.Reset();
		TableFunctionInput input(call.bind.get(), nullptr, global.get());
		call.function.function(context, input, chunk);
		row = 0;
		done = chunk.size() == 0;
		return !done;
	}

	Value Get(TaskColumn column) {
		return chunk.GetValue(column, row);
	}

	unique_ptr<FunctionFileTask> NextTask() {
		if (!NextRow()) {
			return nullptr;
		}
		if (!scan) {
			scan = make_shared_ptr<ScanContext>();
			scan->task_type = TaskType();
			scan->snapshot_id = Get(SNAPSHOT_ID);
			scan->schema_id = Get(SCHEMA_ID);
			scan->metadata = Get(METADATA);
			scan->has_metadata = true;
		}
		vector<Value> fields;
		for (idx_t i = 0; i < PER_FILE_COLUMNS; i++) {
			fields.push_back(chunk.GetValue(i, row));
		}
		return make_uniq<FunctionFileTask>(scan, std::move(fields));
	}

	unique_ptr<IcebergFileTask> Next() override {
		return NextTask();
	}

	LogicalType TaskType() const {
		child_list_t<LogicalType> columns;
		for (idx_t i = 0; i < call.types.size(); i++) {
			columns.emplace_back(call.names[i].GetIdentifierName(), call.types[i]);
		}
		return LogicalType::STRUCT(std::move(columns));
	}

private:
	ClientContext &context;
	FunctionCall call;
	vector<idx_t> projection_ids;
	unique_ptr<GlobalTableFunctionState> global;
	DataChunk chunk;
	idx_t row = 0;
	bool done = false;
	shared_ptr<ScanContext> scan;
};

//===--------------------------------------------------------------------===//
// Filters as the row_filter of iceberg_scan_plan
//===--------------------------------------------------------------------===//
// iceberg_scan_plan prunes files with a predicate it is given as SQL. A filter of the scan is handed to it only in
// the shapes below, where the text means what the expression does; anything else is left out, which prunes less
// and changes no result: the readers apply every filter to the rows.

bool IsColumn(const Expression &expr, const LogicalType &type) {
	return expr.GetExpressionClass() == ExpressionClass::BOUND_REF && expr.GetReturnType() == type;
}

bool ConstantSql(const Expression &expr, const LogicalType &type, string &sql) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
		return false;
	}
	auto &value = expr.Cast<BoundConstantExpression>().GetValue();
	if (value.IsNull() || value.type() != type || type.IsNested()) {
		return false;
	}
	sql = value.ToSQLString();
	return true;
}

//! `expr`, a filter of one column, as a predicate of `column` (its quoted name); false when it is not translated
bool FilterSql(const Expression &expr, const string &column, const LogicalType &type, string &sql) {
	auto expression_type = expr.GetExpressionType();
	if (expression_type == ExpressionType::CONJUNCTION_AND || expression_type == ExpressionType::CONJUNCTION_OR) {
		const bool all = expression_type == ExpressionType::CONJUNCTION_OR;
		vector<string> parts;
		for (auto &child : expr.Cast<BoundConjunctionExpression>().GetChildren()) {
			string part;
			if (FilterSql(*child, column, type, part)) {
				parts.push_back(std::move(part));
			} else if (all) {
				return false;
			}
			// (a conjunct that is left out only makes the predicate weaker)
		}
		if (parts.empty()) {
			return false;
		}
		sql = "(" + StringUtil::Join(parts, all ? " OR " : " AND ") + ")";
		return true;
	}
	if (BoundComparisonExpression::IsComparison(expr)) {
		switch (expression_type) {
		case ExpressionType::COMPARE_EQUAL:
		case ExpressionType::COMPARE_NOTEQUAL:
		case ExpressionType::COMPARE_LESSTHAN:
		case ExpressionType::COMPARE_GREATERTHAN:
		case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
			break;
		default:
			return false;
		}
		auto &comparison = expr.Cast<BoundFunctionExpression>();
		string constant;
		if (!IsColumn(BoundComparisonExpression::Left(comparison), type) ||
		    !ConstantSql(BoundComparisonExpression::Right(comparison), type, constant)) {
			return false;
		}
		sql = "(" + column + " " + ExpressionTypeToOperator(expression_type) + " " + constant + ")";
		return true;
	}
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_OPERATOR) {
		return false;
	}
	auto &children = expr.Cast<BoundOperatorExpression>().GetChildren();
	if (children.empty() || !IsColumn(*children[0], type)) {
		return false;
	}
	if (expression_type == ExpressionType::OPERATOR_IS_NULL ||
	    expression_type == ExpressionType::OPERATOR_IS_NOT_NULL) {
		if (children.size() != 1) {
			return false;
		}
		sql = "(" + column + (expression_type == ExpressionType::OPERATOR_IS_NULL ? " IS NULL)" : " IS NOT NULL)");
		return true;
	}
	if (expression_type != ExpressionType::COMPARE_IN || children.size() < 2) {
		return false;
	}
	vector<string> values;
	for (idx_t i = 1; i < children.size(); i++) {
		string constant;
		if (!ConstantSql(*children[i], type, constant)) {
			return false;
		}
		values.push_back(std::move(constant));
	}
	sql = "(" + column + " IN (" + StringUtil::Join(values, ", ") + "))";
	return true;
}

//! The filters of a scan (keyed by position in `column_indexes`) as one predicate of the columns of the table;
//! empty when none of them is translated
string RowFilterSql(const LogicalType &task_type, const vector<ColumnIndex> &column_indexes,
                    const TableFilterSet &filters) {
	auto &columns = StructType::GetChildTypes(StructType::GetChildType(task_type, SCHEMA));
	vector<string> parts;
	for (auto &entry : filters) {
		auto &column_index = column_indexes[entry.GetIndex().GetIndex()];
		if (column_index.IsVirtualColumn() || column_index.HasChildren() ||
		    column_index.GetPrimaryIndex() >= columns.size()) {
			continue;
		}
		auto &column = columns[column_index.GetPrimaryIndex()];
		auto &filter = ExpressionFilter::GetExpressionFilter(entry.Filter(), "iceberg_cluster");
		string part;
		if (FilterSql(*filter.expr, KeywordHelper::WriteQuoted(column.first.GetIdentifierName(), '"'), column.second,
		              part)) {
			parts.push_back(std::move(part));
		}
	}
	return StringUtil::Join(parts, " AND ");
}

//===--------------------------------------------------------------------===//
// Tables
//===--------------------------------------------------------------------===//
class FunctionTable : public IcebergClusterTable {
public:
	//! Resolves the table iceberg_scan_plan(`argument`, `parameters`) plans: a location or the name of a table of
	//! an attached catalog, with the options of iceberg_scan_plan
	FunctionTable(ClientContext &context, string input_p, string argument_p, named_argument_map_t parameters_p)
	    : argument(std::move(argument_p)), parameters(std::move(parameters_p)) {
		input = std::move(input_p);
		// What the scan is (its snapshot, its schema, the table metadata) comes with the rows of the plan.
		auto plan = MakePlan(context);
		task_type = plan->TaskType();
		CheckTaskType(task_type);
		if (!plan->NextRow()) {
			// nothing to read: no snapshot, or one without files
			return;
		}
		scan = make_shared_ptr<ScanContext>();
		scan->task_type = task_type;
		scan->snapshot_id = plan->Get(SNAPSHOT_ID);
		scan->schema_id = plan->Get(SCHEMA_ID);
		scan->metadata = plan->Get(METADATA);
		scan->has_metadata = true;
		scan->metadata_json = StringValue::Get(scan->metadata.CastAs(context, LogicalType::JSON()));
		ReadMetadata();
	}

	optional<int64_t> SnapshotId() const override {
		return scan && !scan->snapshot_id.IsNull() ? optional<int64_t>(BigIntValue::Get(scan->snapshot_id)) : nullopt;
	}

	int32_t SchemaId() const override {
		return scan ? IntegerValue::Get(scan->schema_id) : 0;
	}

	int32_t FormatVersion() const override {
		return format_version;
	}

	void BindColumns(vector<LogicalType> &types, vector<Identifier> &names) const override {
		SchemaColumns(task_type, types, names);
	}

	IcebergQueryBinding CreateBinding() const override {
		IcebergQueryBinding result;
		result.metadata_json = scan ? scan->metadata_json : string();
		result.schema_id = SchemaId();
		result.snapshot_id = SnapshotId();
		result.task_type = task_type;
		return result;
	}

	unique_ptr<IcebergTaskPlan> Plan(ClientContext &context, const vector<ColumnIndex> &column_indexes,
	                                 optional_ptr<const TableFilterSet> filters) const override {
		unique_ptr<FunctionTaskPlan> plan;
		auto row_filter = filters ? RowFilterSql(task_type, column_indexes, *filters) : string();
		if (!row_filter.empty()) {
			try {
				plan = MakePlan(context, row_filter);
			} catch (std::exception &ex) {
				RethrowIfFatal(ex);
				// iceberg_scan_plan does not take the predicate: every file is planned, and the readers filter
			}
		}
		if (!plan) {
			plan = MakePlan(context);
		}
		if (scan) {
			plan->SetScan(scan);
		}
		return std::move(plan);
	}

	bool HasSnapshot() const override {
		return scan != nullptr;
	}

	optional<int64_t> SnapshotMetric(IcebergSnapshotMetric metric) const override {
		return metric == IcebergSnapshotMetric::TOTAL_RECORDS ? total_records : total_files_size;
	}

	unique_ptr<NodeStatistics> CountRows(ClientContext &context) const override {
		bool exact;
		auto rows = CountPlanned(context, exact);
		return make_uniq<NodeStatistics>(rows, rows);
	}

	void PartitionStats(ClientContext &context, vector<PartitionStatistics> &result) const override {
		bool exact;
		auto rows = CountPlanned(context, exact);
		if (!exact) {
			return;
		}
		PartitionStatistics stats;
		stats.count = rows;
		stats.count_type = CountType::COUNT_EXACT;
		result.push_back(stats);
	}

private:
	unique_ptr<FunctionTaskPlan> MakePlan(ClientContext &context, const string &row_filter = string()) const {
		vector<Value> arguments;
		arguments.emplace_back(argument);
		auto plan_parameters = parameters;
		if (!row_filter.empty()) {
			plan_parameters[Identifier("row_filter")] = Value(row_filter);
		}
		return make_uniq<FunctionTaskPlan>(
		    context, BindCall(context, "iceberg_scan_plan", std::move(arguments), std::move(plan_parameters)));
	}

	//! The rows the manifests count; `exact` when no delete file applies to any of them
	idx_t CountPlanned(ClientContext &context, bool &exact) const {
		auto plan = MakePlan(context);
		idx_t rows = 0;
		exact = true;
		while (auto task = plan->NextTask()) {
			rows += NumericCast<idx_t>(MaxValue<int64_t>(task->RecordCount(), 0));
			exact = exact && !task->HasDeleteFiles();
		}
		return rows;
	}

	//! What skein reads of the table metadata itself: where the table is, and the summary of the snapshot
	void ReadMetadata() {
		auto &text = scan->metadata_json;
		auto document = JSONDocument::Parse(text.c_str(), text.size());
		auto root = document->GetRoot();
		auto version = root.GetMember("format-version");
		if (version.IsValid() && version.IsInteger()) {
			format_version = NumericCast<int32_t>(version.GetSignedInteger());
		}
		auto location = root.GetMember("location");
		if (location.IsValid() && location.IsString()) {
			table_location = location.GetString();
		}
		auto snapshot_id = SnapshotId();
		auto snapshots = root.GetMember("snapshots");
		if (!snapshot_id || !snapshots.IsValid() || !snapshots.IsArray()) {
			return;
		}
		snapshots.IterateArray([&](JSONValue snapshot) {
			auto id = snapshot.GetMember("snapshot-id");
			if (!id.IsValid() || !id.IsInteger() || id.GetSignedInteger() != *snapshot_id) {
				return;
			}
			auto summary = snapshot.GetMember("summary");
			if (!summary.IsValid() || !summary.IsObject()) {
				return;
			}
			total_records = Metric(summary.GetMember("total-records"));
			total_files_size = Metric(summary.GetMember("total-files-size"));
		});
	}

	//! A figure of a snapshot summary, which states them as text
	static optional<int64_t> Metric(JSONValue value) {
		if (!value.IsValid()) {
			return nullopt;
		}
		if (value.IsInteger()) {
			return value.GetSignedInteger();
		}
		if (!value.IsString()) {
			return nullopt;
		}
		auto number = Value(value.GetString()).DefaultTryCastAs(LogicalType::BIGINT);
		return number && !number->IsNull() ? optional<int64_t>(BigIntValue::Get(*number)) : nullopt;
	}

private:
	string argument;
	named_argument_map_t parameters;
	LogicalType task_type;
	//! Null for a table there is nothing to read of
	shared_ptr<ScanContext> scan;
	int32_t format_version = 0;
	optional<int64_t> total_records;
	optional<int64_t> total_files_size;
};

//===--------------------------------------------------------------------===//
// Bound scans
//===--------------------------------------------------------------------===//
class FunctionBoundScan : public IcebergBoundScan {
public:
	explicit FunctionBoundScan(const IcebergQueryBinding &binding) : scan(make_shared_ptr<ScanContext>()) {
		CheckTaskType(binding.task_type);
		SchemaColumns(binding.task_type, types, names);
		scan->task_type = binding.task_type;
		scan->snapshot_id = binding.snapshot_id ? Value::BIGINT(*binding.snapshot_id) : Value(LogicalType::BIGINT);
		scan->schema_id = Value::INTEGER(binding.schema_id);
		scan->metadata_json = binding.metadata_json;
	}

	unique_ptr<IcebergFileTask> Decode(const string &payload) const override {
		ReadBuffer buffer(payload);
		BinaryDeserializer deserializer(buffer.stream);
		deserializer.Begin();
		auto fields = deserializer.ReadProperty<vector<Value>>(100, "fields");
		deserializer.End();
		return make_uniq<FunctionFileTask>(scan, std::move(fields));
	}

private:
	shared_ptr<ScanContext> scan;
};

//===--------------------------------------------------------------------===//
// Backend
//===--------------------------------------------------------------------===//
class FunctionBackend : public IcebergBackend {
public:
	string Describe() const override {
		return "iceberg table functions: iceberg_scan_plan, iceberg_scan_tasks";
	}

	shared_ptr<IcebergClusterTable> ResolveLocation(ClientContext &context, const string &location,
	                                                named_argument_map_t &named_parameters) override {
		auto result = make_shared_ptr<FunctionTable>(context, location, location, named_parameters);
		// where the table is now, which is not where its metadata says once it was moved
		result->table_location = location;
		return std::move(result);
	}

	bool IsCatalogTable(TableCatalogEntry &entry) override {
		return entry.ParentCatalog().GetCatalogType() == "iceberg";
	}

	CatalogTableBlocker CatalogBlocker(ClientContext &context, TableCatalogEntry &entry) override {
		// Which tables a transaction wrote to is the catalog's to know: a transaction that changed the catalog at
		// all keeps every table of it on this node.
		auto modified = MetaTransaction::Get(context).ModifiedDatabase();
		if (modified && modified.get() == &entry.ParentCatalog().GetAttached()) {
			return CatalogTableBlocker::UNCOMMITTED_CHANGES;
		}
		// iceberg_scan_plan refuses a table whose files are read with a secret chosen per file
		try {
			vector<Value> arguments;
			arguments.emplace_back(QualifiedNameOf(entry));
			BindCall(context, "iceberg_scan_plan", std::move(arguments), named_argument_map_t());
		} catch (std::exception &ex) {
			RethrowIfFatal(ex);
			if (StringUtil::Contains(ErrorData(ex).RawMessage(), "file credentials")) {
				return CatalogTableBlocker::FILE_CREDENTIALS;
			}
			// resolving the table reports anything else
		}
		return CatalogTableBlocker::NONE;
	}

	void LoadCatalogCredentials(ClientContext &, TableCatalogEntry &) override {
		// iceberg_scan_plan loads them whenever it plans the table
	}

	shared_ptr<IcebergClusterTable> ResolveCatalogTable(ClientContext &context, TableCatalogEntry &entry, string name,
	                                                    named_argument_map_t &named_parameters) override {
		named_argument_map_t parameters;
		for (auto &parameter : named_parameters) {
			if (StringUtil::CIEquals(parameter.first.GetIdentifierName(), "snapshot_from_id") ||
			    StringUtil::CIEquals(parameter.first.GetIdentifierName(), "snapshot_from_timestamp")) {
				parameters[parameter.first] = parameter.second;
			}
		}
		return make_shared_ptr<FunctionTable>(context, std::move(name), QualifiedNameOf(entry), std::move(parameters));
	}

	shared_ptr<IcebergClusterTable> ResolveCatalogScan(ClientContext &context, TableCatalogEntry &entry, string name,
	                                                   optional_ptr<BoundAtClause> at) override {
		named_argument_map_t parameters;
		if (at) {
			auto &unit = at->Unit();
			auto &value = at->GetValue();
			if (value.IsNull()) {
				throw InvalidInputException("NULL values can not be used as the 'unit' of a time travel clause");
			}
			if (unit == "version") {
				parameters[Identifier("snapshot_from_id")] = value.DefaultCastAs(LogicalType::UBIGINT);
			} else if (unit == "timestamp") {
				parameters[Identifier("snapshot_from_timestamp")] = value.DefaultCastAs(LogicalType::TIMESTAMP_MS);
			} else {
				throw InvalidInputException(
				    "Unit '%s' for time travel is not valid, supported options are 'version' and 'timestamp'",
				    unit.GetIdentifierName());
			}
		}
		// The columns are those of the snapshot's schema. When the entry was bound with another one, the scan
		// has other columns than the statement and stays as it is.
		return make_shared_ptr<FunctionTable>(context, std::move(name), QualifiedNameOf(entry), std::move(parameters));
	}

	unique_ptr<IcebergBoundScan> Bind(const IcebergQueryBinding &binding) override {
		return make_uniq<FunctionBoundScan>(binding);
	}

private:
	//! catalog.schema.table, quoted so that iceberg_scan_plan reads it back
	static string QualifiedNameOf(TableCatalogEntry &entry) {
		return QualifiedName(entry.ParentCatalog().GetName(), entry.ParentSchema().name, entry.name).ToString();
	}
};

} // namespace

IcebergBackend &FunctionIcebergBackend() {
	static FunctionBackend backend;
	return backend;
}

} // namespace skein
