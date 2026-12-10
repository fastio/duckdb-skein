// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// The Iceberg backend over the iceberg extension's internal C++ API: its scan planner, task codec and task
// executor. This directory is the only place that includes headers of the iceberg extension; both extensions have
// to be linked into the same binary for it.
//===----------------------------------------------------------------------===//
#include "skein/iceberg/backend.hpp"

#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/query_result.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"

#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "catalog/rest/iceberg_catalog.hpp"
#include "catalog/rest/iceberg_file_credentials.hpp"
#include "common/iceberg_utils.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "core/metadata/partition/iceberg_partition_constants.hpp"
#include "core/metadata/puffin/iceberg_puffin_metadata.hpp"
#include "catalog/rest/iceberg_table_metadata_cache.hpp"
#include "execution/scan/iceberg_task_executor.hpp"
#include "function/scan_planning/iceberg_scan_task_codec.hpp"
#include "iceberg_options.hpp"
#include "planning/iceberg_multi_file_reader.hpp"
#include "planning/pruning/iceberg_table_filter.hpp"
#include "planning/scan_plan/iceberg_scan_planner.hpp"
#include "planning/snapshot/iceberg_scan_info.hpp"
#include "skein/iceberg/distinct_counts.hpp"
#include "skein/iceberg/row_groups.hpp"
#include "skein/iceberg/task_scan.hpp"

namespace skein {

using namespace duckdb;
using TaskCodec = IcebergScanTaskCodec;

namespace {

//===--------------------------------------------------------------------===//
// Tasks
//===--------------------------------------------------------------------===//
// The iceberg extension's task codec describes a task as one struct row that repeats the whole table metadata.
// skein sends that metadata once per query (IcebergQueryBinding, part of the ScanBinding contract) and only the
// per-file part with each split (SplitDesc::payload).

//! The codec columns WriteTask fills; the rest (snapshot, schema id, metadata, schema, row filter) are per query.
constexpr idx_t PER_FILE_COLUMNS = TaskCodec::DELETE_FILES + 1;

//! MemoryStream reads only from a mutable buffer.
struct ReadBuffer {
	explicit ReadBuffer(const string &bytes) : data(bytes), stream(data_ptr_cast(&data[0]), data.size()) {
	}
	string data;
	MemoryStream stream;
};

//! An IcebergTaskExecutor as the executor of a task
class InternalSplitExecutor : public SplitExecutor {
public:
	InternalSplitExecutor(ClientContext &context, shared_ptr<IcebergTaskExecutionContext> execution,
	                      vector<IcebergFileScanTask> tasks, vector<ColumnIndex> column_indexes,
	                      const TableFilterSet &filters)
	    : executor(context, std::move(execution), std::move(tasks), std::move(column_indexes), filters, nullptr) {
	}

	unique_ptr<LocalTableFunctionState> InitializeLocal(ExecutionContext &context) override {
		return executor.InitializeLocal(context);
	}

	bool Read(ClientContext &context, LocalTableFunctionState &local, DataChunk &output) override {
		return executor.Read(context, local, output);
	}

private:
	IcebergTaskExecutor executor;
};

class InternalFileTask : public IcebergFileTask {
public:
	//! `execution`: the context every task executor of the scan shares; it owns the metadata the task refers to
	InternalFileTask(shared_ptr<IcebergTaskExecutionContext> execution_p, IcebergFileScanTask task_p)
	    : execution(std::move(execution_p)), task(std::move(task_p)) {
	}

	const string &FilePath() const override {
		return task.file_path;
	}
	int64_t FileSize() const override {
		return task.file_size_in_bytes;
	}
	int64_t RecordCount() const override {
		return task.record_count;
	}

	string Encode(const LogicalType &task_type) const override {
		auto &fields = StructType::GetChildTypes(task_type);
		vector<LogicalType> types;
		for (idx_t i = 0; i < PER_FILE_COLUMNS; i++) {
			types.push_back(fields[i].second);
		}
		DataChunk chunk;
		chunk.Initialize(Allocator::DefaultAllocator(), types, 1);
		TaskCodec::WriteTask(task, chunk, 0);
		chunk.SetChildCardinality(1);
		vector<Value> values;
		for (idx_t i = 0; i < PER_FILE_COLUMNS; i++) {
			values.push_back(chunk.GetValue(i, 0));
		}
		MemoryStream stream;
		BinarySerializer serializer(stream);
		serializer.Begin();
		serializer.WriteProperty(100, "fields", values);
		serializer.End();
		return string(const_char_ptr_cast(stream.GetData()), stream.GetPosition());
	}

	vector<idx_t> RowGroupRows(ClientContext &context) const override {
		return ParquetRowGroupRows(context, IcebergMultiFileReader::FileInfo(task));
	}

	shared_ptr<SplitExecutor> Open(ClientContext &context, vector<ColumnIndex> column_indexes,
	                               const TableFilterSet &filters) override {
		// One task per executor: delete processing keeps per-file reader state for the executor's lifetime.
		vector<IcebergFileScanTask> tasks;
		tasks.push_back(std::move(task));
		return make_shared_ptr<InternalSplitExecutor>(context, execution, std::move(tasks), std::move(column_indexes),
		                                              filters);
	}

private:
	shared_ptr<IcebergTaskExecutionContext> execution;
	IcebergFileScanTask task;
};

class InternalTaskPlan : public IcebergTaskPlan {
public:
	InternalTaskPlan(shared_ptr<IcebergTaskExecutionContext> execution_p, unique_ptr<IcebergScanPlanner> planner_p)
	    : execution(std::move(execution_p)), planner(std::move(planner_p)) {
	}

	unique_ptr<IcebergFileTask> Next() override {
		auto task = planner->GetScanTask(next_task);
		if (!task) {
			return nullptr;
		}
		next_task++;
		last_file = task->original_file_path;
		return make_uniq<InternalFileTask>(execution, std::move(*task));
	}

	optional_idx BucketOfLast(const IcebergBucketColumn &column) const override {
		// (what the planner read of the manifest entry of the file)
		auto partition = planner->GetPartitionForDataFile(last_file);
		auto spec = execution->metadata.partition_specs.find(partition.partition_spec_id);
		if (spec != execution->metadata.partition_specs.end()) {
			for (auto &field : spec->second.fields) {
				if (NumericCast<int32_t>(field.source_id) != column.source_id) {
					continue;
				}
				if (column.identity ? field.transform != IcebergTransformType::IDENTITY
				                    : (field.transform != IcebergTransformType::BUCKET ||
				                       field.transform.GetBucketModulo() != column.count)) {
					continue;
				}
				for (auto &value : partition.fields) {
					if (value.field_id != field.partition_field_id) {
						continue;
					}
					if (value.value.IsNull()) {
						return optional_idx();
					}
					if (column.identity) {
						// (of the text of the value: the same for every file of the partition, and for the
						// files of another table with that value of a column of the same type)
						auto text = value.value.ToString();
						return NumericCast<idx_t>(Hash(text.c_str(), text.size()) >> 33);
					}
					auto bucket = value.value.DefaultCastAs(LogicalType::BIGINT).GetValue<int64_t>();
					if (bucket >= 0 && NumericCast<idx_t>(bucket) < column.count) {
						return NumericCast<idx_t>(bucket);
					}
				}
			}
		}
		throw InvalidInputException("skein: the data file '%s' is in no %s of \"%s\"; SET "
		                            "skein_iceberg_bucket_distribution = false to read the table without its buckets",
		                            last_file,
		                            column.identity ? string("partition") : "bucket[" + to_string(column.count) + "]",
		                            column.column);
	}

private:
	//! Owns the metadata the planner references
	shared_ptr<IcebergTaskExecutionContext> execution;
	unique_ptr<IcebergScanPlanner> planner;
	idx_t next_task = 0;
	//! The path the manifest has for the data file of the task returned last
	string last_file;
};

//===--------------------------------------------------------------------===//
// Statistics files
//===--------------------------------------------------------------------===//
//! The estimate of the sketch of `blob` as the puffin file has it, for a writer that did not state it with the
//! blob. None for a blob that is compressed (Spark and Trino compress theta sketches, and state the estimate), or
//! that is no sketch.
optional<idx_t> SketchOfFile(FileSystem &fs, FileHandle &handle, const IcebergPuffinBlobMetadata &blob) {
	if (blob.compression_codec || blob.offset < 0 || blob.length <= 0 || blob.length > 64 * 1024 * 1024) {
		return nullopt;
	}
	auto bytes = make_unsafe_uniq_array<data_t>(NumericCast<idx_t>(blob.length));
	fs.Read(handle, bytes.get(), blob.length, NumericCast<idx_t>(blob.offset));
	auto estimate = ThetaSketchEstimate(bytes.get(), NumericCast<idx_t>(blob.length));
	if (!estimate || *estimate < 0 || *estimate > 9e18) {
		return nullopt;
	}
	// (cut off, as the writers do that state the estimate with the blob)
	return static_cast<idx_t>(*estimate);
}

//! The distinct counts of the snapshot `snapshot_id` by field id: what the theta sketches of its statistics file
//! estimate. A writer states the estimate with the blob (`ndv`); the file is read only for one that did not.
FieldDistinctCounts CountsOfStatistics(ClientContext &context,
                                       const optional<vector<rest_api_objects::StatisticsFile>> &statistics,
                                       int64_t snapshot_id) {
	FieldDistinctCounts result;
	if (!statistics) {
		return result;
	}
	for (auto &file : *statistics) {
		if (file.snapshot_id != snapshot_id) {
			continue;
		}
		vector<int32_t> unstated;
		for (auto &blob : file.blob_metadata) {
			if (blob.type != THETA_SKETCH_BLOB_TYPE || blob.fields.size() != 1) {
				continue;
			}
			optional<idx_t> count;
			if (blob.properties) {
				auto stated = blob.properties->find("ndv");
				if (stated != blob.properties->end()) {
					count = ParseDistinctCount(stated->second);
				}
			}
			if (count) {
				result[blob.fields[0]] = *count;
			} else {
				unstated.push_back(blob.fields[0]);
			}
		}
		if (unstated.empty()) {
			continue;
		}
		auto &fs = FileSystem::GetFileSystem(context);
		auto handle = fs.OpenFile(file.statistics_path, FileFlags::FILE_FLAGS_READ);
		auto footer = IcebergPuffinReader::ReadFooter(fs, *handle, file.statistics_path);
		if (!std::holds_alternative<IcebergPuffinFileFooter>(footer)) {
			continue;
		}
		for (auto &blob : std::get<IcebergPuffinFileFooter>(footer).file_metadata.blobs) {
			if (blob.type != THETA_SKETCH_BLOB_TYPE || blob.fields.size() != 1 ||
			    std::find(unstated.begin(), unstated.end(), blob.fields[0]) == unstated.end()) {
				continue;
			}
			auto count = SketchOfFile(fs, *handle, blob);
			if (count) {
				result[blob.fields[0]] = *count;
			}
		}
	}
	return result;
}

//===--------------------------------------------------------------------===//
// Tables
//===--------------------------------------------------------------------===//
//! The metadata is owned by the execution context, which the planner and every local task executor share.
class InternalTable : public IcebergClusterTable {
public:
	IcebergOptions options;
	shared_ptr<IcebergTaskExecutionContext> execution;
	shared_ptr<IcebergScanInfo> scan_info;
	//! Of a table of a catalog: what the catalog answered when the table was loaded, which has the statistics
	//! files of its snapshots. A table given by its location has them in its metadata file.
	shared_ptr<const IcebergLoadTableResponse> catalog_response;

	case_insensitive_map_t<idx_t> DistinctCounts(ClientContext &context) const override {
		case_insensitive_map_t<idx_t> result;
		auto snapshot = scan_info->snapshot_info.snapshot;
		if (!snapshot) {
			return result;
		}
		auto &cache = DistinctCountCache::Get();
		FieldDistinctCounts counts;
		if (catalog_response) {
			auto &loaded = catalog_response->result;
			const auto key = DistinctCountCache::Key(
			    loaded.metadata_location ? *loaded.metadata_location : "catalog:" + input, snapshot->snapshot_id);
			if (!cache.Find(key, counts)) {
				counts = CountsOfStatistics(context, loaded.metadata.statistics, snapshot->snapshot_id);
				// (without the metadata file the entry would outlive the statistics it was read of)
				if (loaded.metadata_location) {
					cache.Put(key, counts);
				}
			}
		} else {
			auto &fs = FileSystem::GetFileSystem(context);
			const auto metadata_file = IcebergTableMetadata::GetMetaDataPath(context, table_location, fs, options);
			const auto key = DistinctCountCache::Key(metadata_file, snapshot->snapshot_id);
			if (!cache.Find(key, counts)) {
				auto parsed =
				    IcebergTableMetadata::Parse(OpenFileInfo(metadata_file), fs, options.metadata_compression_codec);
				counts = CountsOfStatistics(context, parsed.statistics, snapshot->snapshot_id);
				cache.Put(key, counts);
			}
		}
		for (auto &entry : counts) {
			auto column = execution->metadata.FindColumnByFieldId(entry.first);
			if (column) {
				result[column->name] = entry.second;
			}
		}
		return result;
	}

	optional<int64_t> SnapshotId() const override {
		auto snapshot = scan_info->snapshot_info.snapshot;
		return snapshot ? optional<int64_t>(snapshot->snapshot_id) : nullopt;
	}

	int32_t SchemaId() const override {
		return scan_info->snapshot_info.schema_id;
	}

	int32_t FormatVersion() const override {
		return execution->metadata.iceberg_version;
	}

	void BindColumns(vector<LogicalType> &types, vector<Identifier> &names) const override {
		vector<string> column_names;
		execution->schema.GetColumnNamesAndTypes(column_names, types);
		for (auto &name : column_names) {
			names.emplace_back(name);
		}
		QueryResult::DeduplicateColumns(names);
	}

	IcebergQueryBinding CreateBinding() const override {
		auto &metadata = execution->metadata;
		IcebergQueryBinding result;
		result.metadata_json = metadata.ToJSON();
		result.schema_id = SchemaId();
		result.snapshot_id = SnapshotId();
		auto &schema = metadata.GetSchemaFromId(result.schema_id);
		// Identity sources of every spec, also historical ones absent from the selected schema (as
		// iceberg_scan_plan).
		map<uint64_t, LogicalType> sources;
		for (auto &spec : metadata.partition_specs) {
			for (auto &field : spec.second.fields) {
				auto type = IcebergPartitionConstants::GetType(field.source_id, schema, metadata.GetSchemas());
				if (field.transform == IcebergTransformType::IDENTITY && type) {
					sources.emplace(field.source_id, *type);
				}
			}
		}
		child_list_t<LogicalType> constants;
		for (auto &source : sources) {
			constants.emplace_back(std::to_string(source.first), source.second);
		}
		result.task_type = LogicalType::STRUCT(
		    TaskCodec::Columns(LogicalType::STRUCT(std::move(constants)), TaskCodec::SchemaType(schema)));
		return result;
	}

	unique_ptr<IcebergScanPlanner> CreatePlanner(ClientContext &context, const vector<ColumnIndex> &column_indexes,
	                                             optional_ptr<const TableFilterSet> filters) const {
		auto planner = make_uniq<IcebergScanPlanner>(context, scan_info, scan_info->metadata_path, options);
		// A table given by its location has no catalog to plan it.
		planner->DisableServerSidePlanning();
		if (!filters) {
			return planner;
		}
		// As IcebergMultiFileList::PushdownInternal; the executors apply the same filters to rows.
		IcebergTableFilters planning_filters;
		auto column_count = execution->schema.columns.size();
		for (auto &entry : *filters) {
			auto &column_index = column_indexes[entry.GetIndex().GetIndex()];
			if (column_index.IsVirtualColumn() || column_index.GetPrimaryIndex() >= column_count) {
				continue;
			}
			auto &filter = ExpressionFilter::GetExpressionFilter(entry.Filter(), "iceberg_cluster");
			planning_filters.PushFilter(column_index, filter.Copy());
		}
		if (planning_filters.HasFilters()) {
			planner = planner->CreateView(std::move(planning_filters));
		}
		return planner;
	}

	unique_ptr<IcebergTaskPlan> Plan(ClientContext &context, const vector<ColumnIndex> &column_indexes,
	                                 optional_ptr<const TableFilterSet> filters) const override {
		return make_uniq<InternalTaskPlan>(execution, CreatePlanner(context, column_indexes, filters));
	}

	vector<IcebergBucketColumn> BucketColumns() const override {
		vector<IcebergBucketColumn> result;
		auto &metadata = execution->metadata;
		auto &schema = metadata.GetSchemaFromId(SchemaId());
		bool first = true;
		// A file is written with one of the specs of the table: a bucket field all of them have is one every
		// file has.
		for (auto &spec : metadata.partition_specs) {
			vector<IcebergBucketColumn> of_spec;
			for (auto &field : spec.second.fields) {
				const bool identity = field.transform == IcebergTransformType::IDENTITY;
				if (field.transform != IcebergTransformType::BUCKET && !identity) {
					continue;
				}
				// (a column of the table, not a field within one)
				auto index = schema.TryGetColumnIndexByFieldId(field.source_id);
				auto column = schema.TryGetColumnByFieldId(field.source_id);
				if (!index || index->HasChildren() || !column) {
					continue;
				}
				// (values that are equal and not the same, as 0.0 and -0.0, are in two partitions)
				if (identity && (column->type.IsNested() || column->type.id() == LogicalTypeId::FLOAT ||
				                 column->type.id() == LogicalTypeId::DOUBLE)) {
					continue;
				}
				IcebergBucketColumn bucket;
				bucket.column = column->name;
				bucket.type = column->type;
				bucket.identity = identity;
				bucket.count = identity ? 0 : field.transform.GetBucketModulo();
				bucket.source_id = NumericCast<int32_t>(field.source_id);
				of_spec.push_back(std::move(bucket));
			}
			if (first) {
				result = std::move(of_spec);
				first = false;
				continue;
			}
			vector<IcebergBucketColumn> kept;
			for (auto &bucket : result) {
				for (auto &other : of_spec) {
					if (other.source_id == bucket.source_id && other.count == bucket.count &&
					    other.identity == bucket.identity) {
						kept.push_back(bucket);
						break;
					}
				}
			}
			result = std::move(kept);
		}
		return result;
	}

	bool HasSnapshot() const override {
		return scan_info->snapshot_info.snapshot != nullptr;
	}

	optional<int64_t> SnapshotMetric(IcebergSnapshotMetric metric) const override {
		auto snapshot = scan_info->snapshot_info.snapshot;
		if (!snapshot) {
			return nullopt;
		}
		auto &metrics = snapshot->metrics.GetMetrics();
		auto entry =
		    metrics.find(metric == IcebergSnapshotMetric::TOTAL_RECORDS ? IcebergSnapshotMetricType::TOTAL_RECORDS
		                                                                : IcebergSnapshotMetricType::TOTAL_FILES_SIZE);
		return entry != metrics.end() ? optional<int64_t>(entry->second) : nullopt;
	}

	unique_ptr<NodeStatistics> CountRows(ClientContext &context) const override {
		return CreatePlanner(context, {}, nullptr)->GetCardinality();
	}

	void PartitionStats(ClientContext &context, vector<PartitionStatistics> &result) const override {
		CreatePlanner(context, {}, nullptr)->GetStatistics(result);
	}
};

//! The metadata `execution` owns, kept alive by it, as IcebergScanInfo takes it
shared_ptr<const IcebergTableMetadata> MetadataOwner(const shared_ptr<IcebergTaskExecutionContext> &execution) {
	return shared_ptr<const IcebergTableMetadata>(execution, &execution->metadata);
}

//! `schema_id` is the schema the columns are read with; without it, that of the snapshot.
shared_ptr<IcebergClusterTable> ResolveCatalogEntry(ClientContext &context, IcebergTableSchemaVersion &entry,
                                                    string name, IcebergOptions options, optional_idx schema_id) {
	auto result = make_shared_ptr<InternalTable>();
	result->input = std::move(name);
	result->options = std::move(options);
	// The catalog's metadata object is the version this transaction sees. The scan gets its own copy: the
	// catalog's is shared with other connections.
	auto &table = entry.table_info;
	auto metadata = table.GetMetadata().Copy();
	auto metadata_path = metadata.GetMetadataPath(FileSystem::GetFileSystem(context));
	result->table_location = metadata.location;
	result->catalog_response = table.initialization_source;
	auto pinned_schema = schema_id.IsValid() ? NumericCast<int32_t>(schema_id.GetIndex())
	                                         : metadata.GetSnapshot(*result->options.snapshot_lookup).schema_id;
	result->execution = make_shared_ptr<IcebergTaskExecutionContext>(std::move(metadata), pinned_schema);
	auto &owned = result->execution->metadata;
	auto snapshot = owned.GetSnapshot(*result->options.snapshot_lookup);
	snapshot.schema_id = pinned_schema;
	// (the secret as IcebergTableSchemaVersion::GetScanFunction gives it: CatalogBlocker keeps tables whose files
	// are read with file credentials on this node, so it names none, and scopes what the planner caches to the
	// catalog)
	result->scan_info = make_shared_ptr<IcebergScanInfo>(
	    metadata_path, MetadataOwner(result->execution), snapshot, result->execution->schema,
	    IcebergFileSecret(IcebergFileCredentialsCallback::Get(context, table), std::to_string(table.catalog.GetOid())));
	return std::move(result);
}

//===--------------------------------------------------------------------===//
// Bound scans
//===--------------------------------------------------------------------===//
class InternalBoundScan : public IcebergBoundScan {
public:
	explicit InternalBoundScan(const IcebergQueryBinding &binding) : task_type(binding.task_type) {
		layout = TaskCodec::BindInput(task_type, types, names);
		auto snapshot = binding.snapshot_id ? Value::BIGINT(*binding.snapshot_id) : Value(LogicalType::BIGINT);
		auto metadata = TaskCodec::ReadMetadata(binding.metadata_json, binding.schema_id, snapshot, layout.schema_type);
		execution = make_shared_ptr<IcebergTaskExecutionContext>(std::move(metadata), binding.schema_id);
	}

	unique_ptr<IcebergFileTask> Decode(const string &payload) const override {
		ReadBuffer buffer(payload);
		BinaryDeserializer deserializer(buffer.stream);
		deserializer.Begin();
		auto values = deserializer.ReadProperty<vector<Value>>(100, "fields");
		deserializer.End();
		auto &fields = StructType::GetChildTypes(task_type);
		if (values.size() != PER_FILE_COLUMNS) {
			throw InvalidInputException("Iceberg split has %llu fields, expected %llu", values.size(),
			                            PER_FILE_COLUMNS);
		}
		// ReadTask reads only the per-file columns; the per-query ones come from the binding.
		for (idx_t i = PER_FILE_COLUMNS; i < fields.size(); i++) {
			values.emplace_back(fields[i].second);
		}
		auto task = TaskCodec::ReadTask(Value::STRUCT(task_type, std::move(values)), layout, execution->metadata,
		                                execution->schema);
		return make_uniq<InternalFileTask>(execution, std::move(task));
	}

private:
	LogicalType task_type;
	TaskCodec::InputLayout layout;
	//! The execution context every task executor of the scan shares
	shared_ptr<IcebergTaskExecutionContext> execution;
};

//===--------------------------------------------------------------------===//
// Backend
//===--------------------------------------------------------------------===//
class InternalBackend : public IcebergBackend {
public:
	string Describe() const override {
		return "iceberg delete file descriptor: " + TaskCodec::DeleteFileType().ToString();
	}

	shared_ptr<IcebergClusterTable> ResolveLocation(ClientContext &context, const string &location,
	                                                named_argument_map_t &named_parameters) override {
		auto result = make_shared_ptr<InternalTable>();
		result->input = location;
		result->options = IcebergOptions(named_parameters);
		auto resolved = IcebergUtils::ResolveTableMetadata(context, result->input, result->options);
		result->table_location = resolved.table_location;
		auto schema_id = resolved.metadata->GetSnapshot(*result->options.snapshot_lookup).schema_id;
		// (the context owns its metadata by value; what ResolveTableMetadata returns may be shared)
		result->execution = make_shared_ptr<IcebergTaskExecutionContext>(resolved.metadata->Copy(), schema_id);
		// Resolve again against the metadata the context now owns, so the snapshot pointer outlives the bind.
		auto &metadata = result->execution->metadata;
		auto snapshot = metadata.GetSnapshot(*result->options.snapshot_lookup);
		result->scan_info =
		    make_shared_ptr<IcebergScanInfo>(result->table_location, MetadataOwner(result->execution), snapshot,
		                                     result->execution->schema, std::move(resolved.file_secret));
		return std::move(result);
	}

	bool IsCatalogTable(TableCatalogEntry &entry) override {
		return dynamic_cast<IcebergTableSchemaVersion *>(&entry) != nullptr;
	}

	CatalogTableBlocker CatalogBlocker(ClientContext &context, TableCatalogEntry &entry) override {
		auto &table = Version(entry).table_info;
		if (table.HasTransactionUpdates()) {
			return CatalogTableBlocker::UNCOMMITTED_CHANGES;
		}
		if (!IcebergFileCredentialsCallback::Get(context, table).empty()) {
			return CatalogTableBlocker::FILE_CREDENTIALS;
		}
		return CatalogTableBlocker::NONE;
	}

	void LoadCatalogCredentials(ClientContext &context, TableCatalogEntry &entry) override {
		Version(entry).PrepareIcebergScanFromEntry(context);
	}

	shared_ptr<IcebergClusterTable> ResolveCatalogTable(ClientContext &context, TableCatalogEntry &entry, string name,
	                                                    named_argument_map_t &named_parameters) override {
		return ResolveCatalogEntry(context, Version(entry), std::move(name), IcebergOptions(named_parameters),
		                           optional_idx());
	}

	shared_ptr<IcebergClusterTable> ResolveCatalogScan(ClientContext &context, TableCatalogEntry &entry, string name,
	                                                   optional_ptr<BoundAtClause> at) override {
		auto &version = Version(entry);
		IcebergOptions options;
		options.snapshot_lookup.emplace(IcebergSnapshotLookup::FromAtClause(at));
		return ResolveCatalogEntry(context, version, std::move(name), std::move(options), version.schema_id);
	}

	unique_ptr<IcebergBoundScan> Bind(const IcebergQueryBinding &binding) override {
		return make_uniq<InternalBoundScan>(binding);
	}

private:
	static IcebergTableSchemaVersion &Version(TableCatalogEntry &entry) {
		auto version = dynamic_cast<IcebergTableSchemaVersion *>(&entry);
		if (!version) {
			throw InternalException("\"%s\" is not a table of an attached Iceberg catalog",
			                        entry.name.GetIdentifierName());
		}
		return *version;
	}
};

} // namespace

IcebergBackend &InternalIcebergBackend() {
	static InternalBackend backend;
	return backend;
}

// Never called: forces the executor's constructor, Read and the codec's decoders into the link, so a missing
// symbol fails the build instead of the first query that uses them.
unique_ptr<IcebergTaskExecutor> IcebergLinkProbeExecutor(ClientContext &context, const string &metadata_text,
                                                         int32_t schema_id, const Value &snapshot_id, const Value &task,
                                                         const LogicalType &task_type) {
	vector<LogicalType> types;
	vector<Identifier> names;
	auto layout = TaskCodec::BindInput(task_type, types, names);
	auto metadata = TaskCodec::ReadMetadata(metadata_text, schema_id, snapshot_id, layout.schema_type);
	auto execution = make_shared_ptr<IcebergTaskExecutionContext>(std::move(metadata), schema_id);
	vector<IcebergFileScanTask> tasks;
	tasks.push_back(TaskCodec::ReadTask(task, layout, execution->metadata, execution->schema));
	TableFilterSet filters;
	return make_uniq<IcebergTaskExecutor>(context, std::move(execution), std::move(tasks), vector<ColumnIndex>(),
	                                      filters, nullptr);
}

} // namespace skein
