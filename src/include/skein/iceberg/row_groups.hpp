//===----------------------------------------------------------------------===//
// The row groups of the data file of a task, from the footer of the file
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/open_file_info.hpp"
#include "duckdb/common/vector.hpp"
#include "planning/scan_plan/iceberg_scan_task.hpp"

namespace duckdb {
class ClientContext;
}

namespace skein {

//! The number of rows of each row group of the file, in the order of the file. Reads the footer the way the task
//! executor does when it opens the file, so that only one of the two reads leaves this node: the other is served
//! by the external file cache, or by parquet_metadata_cache when that is on.
duckdb::vector<duckdb::idx_t> RowGroupRows(duckdb::ClientContext &context, const duckdb::IcebergFileScanTask &task);
//! The same of a Parquet file that is no data file of a table
duckdb::vector<duckdb::idx_t> ParquetRowGroupRows(duckdb::ClientContext &context, const duckdb::OpenFileInfo &file);

} // namespace skein
