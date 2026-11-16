//===----------------------------------------------------------------------===//
// split-source
//
// Resolves an Iceberg table once per query, pins its snapshot and enumerates the splits of a scan with the iceberg
// extension's scan planner. Runs on the initiator only.
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/plan.hpp"
#include "skein/contracts/scan_binding.hpp"

#include "duckdb/function/table_function.hpp"
#include "execution/scan/iceberg_task_executor.hpp"
#include "iceberg_options.hpp"
#include "planning/scan_plan/iceberg_scan_planner.hpp"
#include "planning/snapshot/iceberg_scan_info.hpp"

namespace skein {

//! A table resolved once per query: the metadata, the pinned snapshot and its schema. The metadata is owned by the
//! execution context, which the planner and every local task executor share.
struct IcebergClusterTable {
	//! The location the table was given by, or its qualified name in an attached catalog
	string input;
	string table_location;
	duckdb::IcebergOptions options;
	duckdb::shared_ptr<duckdb::IcebergTaskExecutionContext> execution;
	duckdb::shared_ptr<duckdb::IcebergScanInfo> scan_info;

	duckdb::optional<int64_t> SnapshotId() const;
	int32_t SchemaId() const;
	//! A planner over the pinned snapshot that prunes files with `filters` (keyed by position in `column_indexes`)
	//! and attaches delete files, as iceberg_scan's file list does.
	unique_ptr<duckdb::IcebergScanPlanner> CreatePlanner(duckdb::ClientContext &context,
	                                                     const vector<duckdb::ColumnIndex> &column_indexes,
	                                                     duckdb::optional_ptr<const duckdb::TableFilterSet> filters) const;
	IcebergQueryBinding CreateBinding() const;
};

//! The named parameters of a table given by its location (as iceberg_scan)
void AddIcebergLocationOptions(duckdb::TableFunction &function);

//! Resolves a table by its location only, the way iceberg_scan does (version hint, version, options).
duckdb::shared_ptr<IcebergClusterTable> ResolveIcebergTable(duckdb::ClientContext &context,
                                                            duckdb::TableFunctionBindInput &input,
                                                            const char *function_name);

//! The named parameters of a table of an attached Iceberg catalog: `catalog_table` and the snapshot options
void AddIcebergCatalogTableOptions(duckdb::TableFunction &function);

//! Resolves the named parameter `catalog_table` (catalog.schema.table) in an attached Iceberg REST catalog, at the version
//! the current transaction sees unless a snapshot option asks for another. The catalog's credentials for the table
//! are loaded on the way, the way a scan of the catalog table loads them.
duckdb::shared_ptr<IcebergClusterTable> ResolveIcebergCatalogTable(duckdb::ClientContext &context,
                                                                   duckdb::TableFunctionBindInput &input,
                                                                   const char *function_name);

//! The output columns of a table: the same names, order and deduplication as the task executor's reader binds.
void BindIcebergTableColumns(const duckdb::IcebergTableSchema &schema, vector<duckdb::LogicalType> &types,
                             vector<duckdb::Identifier> &names);

//! The splits of one scan of `table`, planned lazily. `task_type` is IcebergQueryBinding::task_type of the scan.
unique_ptr<SplitIterator> MakeIcebergSplitIterator(duckdb::ClientContext &context,
                                                   duckdb::shared_ptr<IcebergClusterTable> table, string scan_id,
                                                   duckdb::LogicalType task_type,
                                                   const vector<duckdb::ColumnIndex> &column_indexes,
                                                   duckdb::optional_ptr<const duckdb::TableFilterSet> filters);

} // namespace skein
