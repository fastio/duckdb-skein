//===----------------------------------------------------------------------===//
// The row groups of a Parquet file, from its footer
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/open_file_info.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {
class ClientContext;
}

namespace skein {

//! The number of rows of each row group of a Parquet file, in the order of the file. Reads the footer itself, in
//! the ranges a scan reads when it opens the file, so that only one of the two reads leaves this node when the
//! external file cache is on.
duckdb::vector<duckdb::idx_t> ParquetRowGroupRows(duckdb::ClientContext &context, const duckdb::OpenFileInfo &file);

} // namespace skein
