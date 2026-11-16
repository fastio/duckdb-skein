#pragma once

#include "duckdb/function/table_function.hpp"

namespace duckdb {
class LogicalGet;
} // namespace duckdb

namespace skein {

struct IcebergClusterTable;

//! iceberg_cluster(location, ...) and iceberg_cluster(catalog_table := 'catalog.schema.table', ...): an Iceberg table, given
//! by its location or by its name in an attached Iceberg REST catalog, resolved and planned through the iceberg
//! extension. By itself it plans with iceberg's scan planner and reads every task locally; the planner replaces it
//! by a distributed scan when the session has workers.
duckdb::TableFunctionSet GetIcebergClusterFunction();

//! The table of an iceberg_cluster scan, or nullptr when `get` is something else
duckdb::shared_ptr<IcebergClusterTable> IcebergClusterTableOf(const duckdb::LogicalGet &get);

//! skein_iceberg_binding(location, ...): the table location, snapshot and schema iceberg_cluster pins.
duckdb::TableFunction GetIcebergBindingFunction();

//! skein_iceberg_export_splits(location, ...): one 'binding' row (the per-query metadata) and one 'task' row per
//! planned task, encoded the way the initiator sends them.
duckdb::TableFunction GetIcebergExportSplitsFunction();

//! skein_iceberg_read_splits(binding, splits): reads encoded splits with iceberg's task executor, one task at a time.
duckdb::TableFunction GetIcebergReadSplitsFunction();

} // namespace skein
