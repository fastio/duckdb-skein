// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#pragma once

#include "duckdb/function/function_set.hpp"
#include "duckdb/function/table_function.hpp"

namespace duckdb {
class LogicalGet;
} // namespace duckdb

namespace skein {

struct IcebergClusterTable;

//! iceberg_cluster(location, ...) and iceberg_cluster(catalog_table := 'catalog.schema.table', ...): an Iceberg table,
//! given by its location or by its name in an attached Iceberg REST catalog, resolved and planned through the iceberg
//! extension. By itself it plans with iceberg's scan planner and reads every task locally; the planner replaces it
//! by a distributed scan when the session has workers.
duckdb::TableFunctionSet GetIcebergClusterFunction();

//! The table of an iceberg_cluster scan, or nullptr when `get` is something else
duckdb::shared_ptr<IcebergClusterTable> IcebergClusterTableOf(const duckdb::LogicalGet &get);

//! Makes `get`, the iceberg extension's scan of a catalog table, the scan iceberg_cluster(catalog_table := name)
//! binds for `table`, which was resolved from the same catalog entry. The columns the statement reads stay as they
//! are. Returns false, with `get` untouched, when the columns of the two scans differ.
bool ReplaceByIcebergCluster(duckdb::LogicalGet &get, duckdb::shared_ptr<IcebergClusterTable> table,
                             const duckdb::string &name);

//! The same for `get`, the iceberg extension's scan of a table given by its location (iceberg_scan('<location>')):
//! it becomes iceberg_cluster('<location>') with `named_parameters`, which `table` was resolved with.
bool ReplaceByIcebergClusterAt(duckdb::LogicalGet &get, duckdb::shared_ptr<IcebergClusterTable> table,
                               duckdb::named_argument_map_t named_parameters);

//! skein_iceberg_binding(location, ...): the table location, snapshot and schema iceberg_cluster pins.
duckdb::TableFunction GetIcebergBindingFunction();

//! skein_iceberg_export_splits(location, ...): one 'binding' row (the per-query metadata) and one 'task' row per
//! planned task, encoded the way the initiator sends them.
duckdb::TableFunction GetIcebergExportSplitsFunction();

//! skein_iceberg_read_splits(binding, splits): reads encoded splits with iceberg's task executor, one task at a time.
duckdb::TableFunction GetIcebergReadSplitsFunction();

} // namespace skein
