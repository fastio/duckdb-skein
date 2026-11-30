// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// The row groups of a Parquet file, from its footer
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/open_file_info.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {
class ClientContext;
}

namespace skein {

//! The number of rows of each row group of a Parquet file, in the order of the file. Reads the footer itself, in
//! the ranges a scan reads when it opens the file, so that only one of the two reads leaves this node when the
//! external file cache is on.
duckdb::vector<duckdb::idx_t> ParquetRowGroupRows(duckdb::ClientContext &context, const duckdb::OpenFileInfo &file);

//! The statistics of a column chunk as the footer has them
struct ParquetColumnStats {
	//! The physical type of the column (Type of parquet.thrift); -1 when it is not a top-level column of the file
	int32_t physical_type = -1;
	//! Its annotations: the ConvertedType of parquet.thrift and the id of the member of its LogicalType union; -1
	//! when the file has none
	int32_t converted_type = -1;
	int32_t logical_type = -1;
	//! min and max in the plain encoding of the physical type. `deprecated_min_max`: the fields that predate
	//! min_value and max_value, which order binary values as signed bytes.
	bool has_min_max = false;
	bool deprecated_min_max = false;
	duckdb::string min;
	duckdb::string max;
	duckdb::optional_idx null_count;
};

//! A row group of a Parquet file: its rows and the statistics of the columns asked for
struct ParquetRowGroup {
	duckdb::idx_t rows = 0;
	duckdb::vector<ParquetColumnStats> columns;
};

//! The row groups of a Parquet file, as ParquetRowGroupRows reads them, with the statistics of the top-level columns
//! `names` in the order of `names`
duckdb::vector<ParquetRowGroup> ParquetRowGroupStats(duckdb::ClientContext &context, const duckdb::OpenFileInfo &file,
                                                     const duckdb::vector<duckdb::string> &names);

} // namespace skein
