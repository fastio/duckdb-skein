// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/split/split_source.hpp"

#include "skein/settings.hpp"

#include "duckdb/main/client_context.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/parser/qualified_name.hpp"

namespace skein {

using namespace duckdb;

// (name, type) of the named parameters of a table given by its location
static const std::pair<const char *, LogicalType> &LocationOption(idx_t index) {
	static const std::pair<const char *, LogicalType> OPTIONS[] = {
	    {"snapshot_from_id", LogicalType::UBIGINT},  {"snapshot_from_timestamp", LogicalType::TIMESTAMP_MS},
	    {"allow_moved_paths", LogicalType::BOOLEAN}, {"metadata_compression_codec", LogicalType::VARCHAR},
	    {"version", LogicalType::VARCHAR},           {"version_name_format", LogicalType::VARCHAR},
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
	return IcebergBackend::Get().ResolveLocation(context, input.inputs[0].ToString(), input.named_parameters);
}

void AddIcebergCatalogTableOptions(TableFunction &function) {
	function.GetSignature().WithTypedKwargs("options", [&](TypedKwargs &options) {
		options.Add("catalog_table", LogicalType::VARCHAR)
		    .Add("snapshot_from_id", LogicalType::UBIGINT)
		    .Add("snapshot_from_timestamp", LogicalType::TIMESTAMP_MS);
	});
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
	auto &backend = IcebergBackend::Get();
	if (!backend.IsCatalogTable(entry)) {
		throw InvalidInputException("%s: \"%s\" is not a table of an attached Iceberg catalog", function_name, name);
	}
	auto blocker = backend.CatalogBlocker(context, entry);
	if (blocker == CatalogTableBlocker::UNCOMMITTED_CHANGES) {
		throw InvalidInputException("%s: \"%s\" %s", function_name, name, CatalogTableBlockerReason(blocker));
	}
	if (blocker != CatalogTableBlocker::NONE) {
		throw NotImplementedException("%s: \"%s\" %s", function_name, name, CatalogTableBlockerReason(blocker));
	}
	// Registers the credentials the catalog issued as secrets of this transaction; they reach the workers with
	// the sub-query like any other secret that applies to the table.
	backend.LoadCatalogCredentials(context, entry);
	return backend.ResolveCatalogTable(context, entry, std::move(name), input.named_parameters);
}

namespace {

class IcebergSplitIterator : public SplitIterator {
public:
	IcebergSplitIterator(shared_ptr<IcebergClusterTable> table_p, unique_ptr<IcebergTaskPlan> plan_p, string scan_id_p,
	                     LogicalType task_type_p, idx_t max_bytes_p, optional<IcebergBucketColumn> bucket_column_p)
	    : table(std::move(table_p)), plan(std::move(plan_p)), scan_id(std::move(scan_id_p)),
	      task_type(std::move(task_type_p)), max_bytes(max_bytes_p), bucket_column(std::move(bucket_column_p)) {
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
		auto task = plan->Next();
		if (!task) {
			return false;
		}
		result = SplitDesc();
		result.scan_id = scan_id;
		result.file_path = task->FilePath();
		result.weight = NumericCast<idx_t>(MaxValue<int64_t>(task->FileSize(), 0));
		result.record_count = NumericCast<idx_t>(MaxValue<int64_t>(task->RecordCount(), 0));
		result.payload = task->Encode(task_type);
		if (bucket_column) {
			// (the pieces of a large file are all of its bucket)
			result.bucket = plan->BucketOfLast(*bucket_column);
			if (result.bucket.IsValid() && bucket_column->fold > 0) {
				result.bucket = result.bucket.GetIndex() % bucket_column->fold;
			}
		}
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
		auto total = table->SnapshotMetric(IcebergSnapshotMetric::TOTAL_RECORDS);
		return total && *total > 0 ? NumericCast<idx_t>(*total) : 0;
	}

private:
	shared_ptr<IcebergClusterTable> table;
	unique_ptr<IcebergTaskPlan> plan;
	string scan_id;
	LogicalType task_type;
	//! skein_split_max_bytes; 0: a file is one split
	idx_t max_bytes;
	//! The column whose buckets the splits tell, if any
	optional<IcebergBucketColumn> bucket_column;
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
                                                   optional_ptr<const TableFilterSet> filters,
                                                   optional<IcebergBucketColumn> bucket_column) {
	auto plan = table->Plan(context, column_indexes, filters);
	const auto max_bytes = UBigIntSetting(context, "skein_split_max_bytes", DEFAULT_SPLIT_MAX_BYTES);
	return make_uniq<IcebergSplitIterator>(std::move(table), std::move(plan), std::move(scan_id), std::move(task_type),
	                                       max_bytes, std::move(bucket_column));
}

} // namespace skein
