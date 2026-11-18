#include "skein/split/split_source.hpp"

#include "duckdb/main/client_context.hpp"
#include "duckdb/main/query_result.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/parser/qualified_name.hpp"

#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "catalog/rest/iceberg_file_credentials.hpp"
#include "common/iceberg_utils.hpp"
#include "planning/pruning/iceberg_table_filter.hpp"
#include "skein/iceberg/split_codec.hpp"

namespace skein {

using namespace duckdb;

optional<int64_t> IcebergClusterTable::SnapshotId() const {
	auto snapshot = scan_info->snapshot_info.snapshot;
	return snapshot ? optional<int64_t>(snapshot->snapshot_id) : nullopt;
}

int32_t IcebergClusterTable::SchemaId() const {
	return scan_info->snapshot_info.schema_id;
}

unique_ptr<IcebergScanPlanner> IcebergClusterTable::CreatePlanner(ClientContext &context,
                                                                  const vector<ColumnIndex> &column_indexes,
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

IcebergQueryBinding IcebergClusterTable::CreateBinding() const {
	return IcebergQueryBinding::Create(execution->metadata, SchemaId(), SnapshotId());
}

// (name, type) of the named parameters of a table given by its location
static const std::pair<const char *, LogicalType> &LocationOption(idx_t index) {
	static const std::pair<const char *, LogicalType> OPTIONS[] = {
	    {"snapshot_from_id", LogicalType::UBIGINT},       {"snapshot_from_timestamp", LogicalType::TIMESTAMP_MS},
	    {"allow_moved_paths", LogicalType::BOOLEAN},      {"metadata_compression_codec", LogicalType::VARCHAR},
	    {"version", LogicalType::VARCHAR},                {"version_name_format", LogicalType::VARCHAR},
	};
	return OPTIONS[index];
}
static constexpr idx_t LOCATION_OPTION_COUNT = 6;

void AddIcebergLocationOptions(TableFunction &function) {
	function.GetSignature().WithTypedKwargs("options", [&](TypedKwargs &options) {
		for (idx_t i = 0; i < LOCATION_OPTION_COUNT; i++) {
			options.Add(LocationOption(i).first, LocationOption(i).second);
		}
	});
}

bool IcebergLocationOption(const string &name, LogicalType &type) {
	for (idx_t i = 0; i < LOCATION_OPTION_COUNT; i++) {
		if (StringUtil::CIEquals(name, LocationOption(i).first)) {
			type = LocationOption(i).second;
			return true;
		}
	}
	return false;
}

shared_ptr<IcebergClusterTable> ResolveIcebergLocation(ClientContext &context, const string &location,
                                                       named_argument_map_t &named_parameters) {
	auto result = make_shared_ptr<IcebergClusterTable>();
	result->input = location;
	result->options = IcebergOptions(named_parameters);
	auto resolved = IcebergUtils::ResolveTableMetadata(context, result->input, result->options);
	result->table_location = resolved.table_location;
	auto schema_id = resolved.metadata.GetSnapshot(*result->options.snapshot_lookup).schema_id;
	result->execution = make_shared_ptr<IcebergTaskExecutionContext>(std::move(resolved.metadata), schema_id);
	// Resolve again against the metadata the context now owns, so the snapshot pointer outlives the bind.
	auto &metadata = result->execution->metadata;
	auto snapshot = metadata.GetSnapshot(*result->options.snapshot_lookup);
	result->scan_info =
	    make_shared_ptr<IcebergScanInfo>(result->table_location, metadata, snapshot, result->execution->schema);
	return result;
}

shared_ptr<IcebergClusterTable> ResolveIcebergTable(ClientContext &context, TableFunctionBindInput &input,
                                                    const char *function_name) {
	if (input.inputs[0].IsNull()) {
		throw InvalidInputException("%s expects a table location, got NULL", function_name);
	}
	for (auto &parameter : input.named_parameters) {
		if (parameter.second.IsNull()) {
			throw InvalidInputException("%s parameter '%s' cannot be NULL", function_name, parameter.first);
		}
	}
	return ResolveIcebergLocation(context, input.inputs[0].ToString(), input.named_parameters);
}

void AddIcebergCatalogTableOptions(TableFunction &function) {
	function.GetSignature().WithTypedKwargs("options", [&](TypedKwargs &options) {
		options.Add("catalog_table", LogicalType::VARCHAR)
		    .Add("snapshot_from_id", LogicalType::UBIGINT)
		    .Add("snapshot_from_timestamp", LogicalType::TIMESTAMP_MS);
	});
}

CatalogTableBlocker IcebergCatalogTableBlocker(ClientContext &context, IcebergTableSchemaVersion &entry) {
	auto &table = entry.table_info;
	if (table.HasTransactionUpdates()) {
		return CatalogTableBlocker::UNCOMMITTED_CHANGES;
	}
	if (!IcebergFileCredentialsCallback::Get(context, table).empty()) {
		return CatalogTableBlocker::FILE_CREDENTIALS;
	}
	return CatalogTableBlocker::NONE;
}

const char *CatalogTableBlockerReason(CatalogTableBlocker blocker) {
	switch (blocker) {
	case CatalogTableBlocker::UNCOMMITTED_CHANGES:
		// Workers read what is committed; they cannot see what this transaction wrote.
		return "has changes of the current transaction that are not committed";
	case CatalogTableBlocker::FILE_CREDENTIALS:
		return "is read with a secret chosen per file by another extension, which workers cannot do";
	default:
		return "";
	}
}

shared_ptr<IcebergClusterTable> ResolveIcebergCatalogEntry(ClientContext &context, IcebergTableSchemaVersion &entry,
                                                           string name, IcebergOptions options,
                                                           optional_idx schema_id) {
	auto result = make_shared_ptr<IcebergClusterTable>();
	result->input = std::move(name);
	result->options = std::move(options);
	// The catalog's metadata object is the version this transaction sees. The scan gets its own copy: the
	// catalog's is shared with other connections.
	auto metadata = entry.table_info.table_metadata.Copy();
	auto metadata_path = metadata.GetMetadataPath(FileSystem::GetFileSystem(context));
	result->table_location = metadata.location;
	auto pinned_schema = schema_id.IsValid() ? NumericCast<int32_t>(schema_id.GetIndex())
	                                         : metadata.GetSnapshot(*result->options.snapshot_lookup).schema_id;
	result->execution = make_shared_ptr<IcebergTaskExecutionContext>(std::move(metadata), pinned_schema);
	auto &owned = result->execution->metadata;
	auto snapshot = owned.GetSnapshot(*result->options.snapshot_lookup);
	snapshot.schema_id = pinned_schema;
	result->scan_info = make_shared_ptr<IcebergScanInfo>(metadata_path, owned, snapshot, result->execution->schema);
	return result;
}

shared_ptr<IcebergClusterTable> ResolveIcebergCatalogTable(ClientContext &context, TableFunctionBindInput &input,
                                                           const char *function_name) {
	for (auto &parameter : input.named_parameters) {
		if (parameter.second.IsNull()) {
			throw InvalidInputException("%s parameter '%s' cannot be NULL", function_name, parameter.first);
		}
	}
	auto parameter = input.named_parameters.find("catalog_table");
	if (parameter == input.named_parameters.end()) {
		throw InvalidInputException("%s expects a table location, or catalog_table := 'catalog.schema.table'",
		                            function_name);
	}
	auto name = parameter->second.ToString();
	auto &entry = Catalog::GetEntry<TableCatalogEntry>(context, QualifiedName::Parse(name));
	auto version = dynamic_cast<IcebergTableSchemaVersion *>(&entry);
	if (!version) {
		throw InvalidInputException("%s: \"%s\" is not a table of an attached Iceberg catalog", function_name, name);
	}
	auto blocker = IcebergCatalogTableBlocker(context, *version);
	if (blocker == CatalogTableBlocker::UNCOMMITTED_CHANGES) {
		throw InvalidInputException("%s: \"%s\" %s", function_name, name, CatalogTableBlockerReason(blocker));
	}
	if (blocker != CatalogTableBlocker::NONE) {
		throw NotImplementedException("%s: \"%s\" %s", function_name, name, CatalogTableBlockerReason(blocker));
	}
	// Registers the credentials the catalog issued as secrets of this transaction; they reach the workers with
	// the sub-query like any other secret that applies to the table.
	version->PrepareIcebergScanFromEntry(context);
	return ResolveIcebergCatalogEntry(context, *version, std::move(name), IcebergOptions(input.named_parameters),
	                                  optional_idx());
}

void BindIcebergTableColumns(const IcebergTableSchema &schema, vector<LogicalType> &types,
                             vector<Identifier> &names) {
	vector<string> column_names;
	schema.GetColumnNamesAndTypes(column_names, types);
	for (auto &name : column_names) {
		names.emplace_back(name);
	}
	QueryResult::DeduplicateColumns(names);
}

namespace {

class IcebergSplitIterator : public SplitIterator {
public:
	IcebergSplitIterator(shared_ptr<IcebergClusterTable> table_p, unique_ptr<IcebergScanPlanner> planner_p,
	                     string scan_id_p, LogicalType task_type_p, idx_t max_bytes_p)
	    : table(std::move(table_p)), planner(std::move(planner_p)), scan_id(std::move(scan_id_p)),
	      task_type(std::move(task_type_p)), max_bytes(max_bytes_p) {
	}

	bool Next(SplitDesc &result) override {
		if (piece < pieces) {
			// the next piece of a large file
			result = file;
			result.split_id = next_split++;
			result.row_begin = file.record_count * piece / pieces;
			result.row_end = file.record_count * (piece + 1) / pieces;
			result.record_count = result.row_end - result.row_begin;
			result.weight = file.weight / pieces;
			piece++;
			return true;
		}
		auto task = planner->GetScanTask(next_task);
		if (!task) {
			return false;
		}
		next_task++;
		result = SplitDesc();
		result.scan_id = scan_id;
		result.file_path = task->file_path;
		result.weight = NumericCast<idx_t>(MaxValue<int64_t>(task->file_size_in_bytes, 0));
		result.record_count = NumericCast<idx_t>(MaxValue<int64_t>(task->record_count, 0));
		result.payload = EncodeIcebergTask(*task, task_type);
		// A file larger than the limit goes out in pieces of about that size, each a range of its rows, so that
		// several nodes can read it. The ranges are by row count, as the row groups of the file are not known
		// here: the worker that gets a piece reads the row groups that begin in its range.
		if (max_bytes > 0 && result.weight > max_bytes && result.record_count > 1) {
			pieces = MinValue<idx_t>((result.weight + max_bytes - 1) / max_bytes, result.record_count);
			piece = 0;
			file = std::move(result);
			return Next(result);
		}
		result.split_id = next_split++;
		return true;
	}

	idx_t EstimatedRecords() override {
		auto snapshot = table->scan_info->snapshot_info.snapshot;
		if (!snapshot) {
			return 0;
		}
		auto &metrics = snapshot->metrics.GetMetrics();
		auto total = metrics.find(IcebergSnapshotMetricType::TOTAL_RECORDS);
		return total != metrics.end() && total->second > 0 ? NumericCast<idx_t>(total->second) : 0;
	}

private:
	//! Keeps the metadata the planner references alive
	shared_ptr<IcebergClusterTable> table;
	unique_ptr<IcebergScanPlanner> planner;
	string scan_id;
	LogicalType task_type;
	//! skein_split_max_bytes; 0: a file is one split
	idx_t max_bytes;
	idx_t next_task = 0;
	idx_t next_split = 0;
	//! The file being handed out in pieces, and how far that is
	SplitDesc file;
	idx_t pieces = 0;
	idx_t piece = 0;
};

} // namespace

unique_ptr<SplitIterator> MakeIcebergSplitIterator(ClientContext &context, shared_ptr<IcebergClusterTable> table,
                                                   string scan_id, LogicalType task_type,
                                                   const vector<ColumnIndex> &column_indexes,
                                                   optional_ptr<const TableFilterSet> filters) {
	auto planner = table->CreatePlanner(context, column_indexes, filters);
	idx_t max_bytes = 0;
	Value setting;
	if (context.TryGetCurrentSetting("skein_split_max_bytes", setting) && !setting.IsNull()) {
		max_bytes = UBigIntValue::Get(setting.DefaultCastAs(LogicalType::UBIGINT));
	}
	return make_uniq<IcebergSplitIterator>(std::move(table), std::move(planner), std::move(scan_id),
	                                       std::move(task_type), max_bytes);
}

} // namespace skein
