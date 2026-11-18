#include "skein/iceberg/row_groups.hpp"

// The Parquet headers bring names into scope that DuckDB has too (ColumnIndex, LogicalType): they stay in this file.
#include "parquet_reader.hpp"
#include "planning/iceberg_multi_file_reader.hpp"

namespace skein {

duckdb::vector<duckdb::idx_t> RowGroupRows(duckdb::ClientContext &context, const duckdb::IcebergFileScanTask &task) {
	return ParquetRowGroupRows(context, duckdb::IcebergMultiFileReader::FileInfo(task));
}

duckdb::vector<duckdb::idx_t> ParquetRowGroupRows(duckdb::ClientContext &context, const duckdb::OpenFileInfo &file) {
	duckdb::ParquetReader reader(context, file, duckdb::ParquetOptions(context));
	duckdb::vector<duckdb::idx_t> result;
	for (auto &group : reader.GetFileMetadata()->row_groups) {
		result.push_back(duckdb::NumericCast<duckdb::idx_t>(duckdb::MaxValue<int64_t>(group.num_rows, 0)));
	}
	return result;
}

} // namespace skein
