// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// split-source
//
// Resolves an Iceberg table once per query, pins its snapshot and enumerates the splits of a scan, through the
// Iceberg backend. Runs on the initiator only.
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/plan.hpp"
#include "skein/iceberg/backend.hpp"

#include "duckdb/function/table_function.hpp"

namespace skein {

//! The named parameters of a table given by its location (as iceberg_scan)
void AddIcebergLocationOptions(duckdb::TableFunction &function);

//! Whether `name` is one of these parameters; `type` is then the type it takes
bool IcebergLocationOption(const string &name, duckdb::LogicalType &type);

//! Resolves a table by its location, from the arguments of a table function (IcebergBackend::ResolveLocation)
duckdb::shared_ptr<IcebergClusterTable>
ResolveIcebergTable(duckdb::ClientContext &context, duckdb::TableFunctionBindInput &input, const char *function_name);

//! The named parameters of a table of an attached Iceberg catalog: `catalog_table` and the snapshot options
void AddIcebergCatalogTableOptions(duckdb::TableFunction &function);

//! Resolves the named parameter `catalog_table` (catalog.schema.table) in an attached Iceberg REST catalog, at the
//! version the current transaction sees unless a snapshot option asks for another. The catalog's credentials for the
//! table are loaded on the way, the way a scan of the catalog table loads them.
duckdb::shared_ptr<IcebergClusterTable> ResolveIcebergCatalogTable(duckdb::ClientContext &context,
                                                                   duckdb::TableFunctionBindInput &input,
                                                                   const char *function_name);

//! What follows the table's name in a message, as in `"lake.sales.orders" has changes of ...`
const char *CatalogTableBlockerReason(CatalogTableBlocker blocker);

//! The splits of one scan of `table`, planned lazily. `task_type` is IcebergQueryBinding::task_type of the scan.
//! With `bucket_column` (one of the table's BucketColumns) every split says which bucket of it its file is in.
unique_ptr<SplitIterator> MakeIcebergSplitIterator(duckdb::ClientContext &context,
                                                   duckdb::shared_ptr<IcebergClusterTable> table, string scan_id,
                                                   duckdb::LogicalType task_type,
                                                   const vector<duckdb::ColumnIndex> &column_indexes,
                                                   duckdb::optional_ptr<const duckdb::TableFilterSet> filters,
                                                   optional<IcebergBucketColumn> bucket_column = duckdb::nullopt);

} // namespace skein
