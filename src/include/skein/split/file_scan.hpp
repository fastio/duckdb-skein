// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// file-scan: Parquet and CSV files a statement names by where they are
//
// read_parquet or read_csv of several files is a distributed scan like iceberg_cluster: the files it was bound to,
// after the pruning DuckDB did with the statement's filters, are its splits. A file is one split; a Parquet file
// larger than skein_split_max_bytes is several, each a share of its row groups. The scan itself stays in the
// initiator's plan as DuckDB bound it; where the plan is cut, a worker gets a skein_file_scan in its place, which
// reads each file it is handed with DuckDB's own reader under the schema the statement was bound to.
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/scan_binding.hpp"
#include "skein/contracts/split.hpp"
#include "skein/iceberg/task_scan.hpp"

#include "duckdb/common/optional.hpp"
#include "duckdb/common/multi_file/multi_file_options.hpp"
#include "duckdb/common/open_file_info.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/planner/table_filter_set.hpp"

namespace duckdb {
class ClientContext;
class LogicalGet;
} // namespace duckdb

namespace skein {

//! What the planner keeps on a scan of files
struct FileScanInfo {
	//! Of a CSV scan: the files its schema and dialect were read from, the first of the files it was bound to. The
	//! workers read them the same way before they read a file of theirs. Taken before DuckDB's optimizers prune
	//! the files.
	vector<duckdb::OpenFileInfo> sample;
	//! The schema was read from more files than a sub-query carries
	bool sample_too_large = false;
	//! Workers can run the scan (MarkFileScans)
	bool marked = false;
};
//! What the planner keeps on `get`, a scan of files; null when it keeps nothing
duckdb::optional_ptr<FileScanInfo> FileScanInfoOf(const duckdb::LogicalGet &get);
//! Starts keeping it, as the scan is right after it was bound. It goes with the info of the scan's function; null
//! when what the function has there leaves no room for it.
duckdb::optional_ptr<FileScanInfo> AttachFileScanInfo(duckdb::LogicalGet &get);

//! read_parquet / parquet_scan of DuckDB's Parquet extension
bool IsParquetScan(const duckdb::LogicalGet &get);
//! How many values lie between the least and the largest value the first Parquet file of the scan states for the
//! column of the table at `column` (its names), both included: no more distinct values than that, when the other
//! files hold the same range. Only for whole numbers and dates; invalid when the file states none. Opens nothing:
//! the file was opened when the scan was bound.
duckdb::optional_idx ParquetValueSpan(duckdb::ClientContext &context, const duckdb::LogicalGet &get, idx_t column);
//! Whether every filter of the scan that it must apply keeps all rows by what the first Parquet file states of its
//! column (`l_orderkey IS NOT NULL` over a column without nulls): the scan then returns the rows of the table, when
//! the other files are alike. DuckDB sees no statistics of a scan of several files and expects such a filter to
//! keep a fifth. False without filters, for a filter of several columns, and when the file states nothing.
bool ParquetFiltersKeepAll(duckdb::ClientContext &context, const duckdb::LogicalGet &get);
//! The part of the rows that the filters of the scan keep, when those it must apply are ranges of columns of whole
//! numbers, dates or timestamps (`l_shipdate >= DATE '1995-09-01' AND l_shipdate < DATE '1995-10-01'`): the part of the
//! values between the least and the largest that the first Parquet file states for the column which lies in the
//! range, as if every value had as many rows. DuckDB, which sees no statistics of a scan of several files, expects
//! a fifth of the rows of any range. One file says where the values of the others lie only when they are alike:
//! of several files, a range that is open to one side or reaches beyond the values of the first keeps no less
//! than `expected`, the part DuckDB expected. Invalid for any other filter, and when the file states nothing.
duckdb::optional<double> ParquetRangeFiltersKeep(duckdb::ClientContext &context, const duckdb::LogicalGet &get,
                                                 double expected);
//! read_csv / read_csv_auto
bool IsCsvScan(const duckdb::LogicalGet &get);
//! What messages call the scan: read_parquet('<what it was given>')
string FileScanName(const duckdb::LogicalGet &get);
//! Whether the scan reads more than one file. A scan of one file is left alone: handing it to one worker gains
//! nothing.
bool ReadsSeveralFiles(const duckdb::LogicalGet &get);
//! What keeps `get`, a scan of files, on this node; empty when workers can run it. Looks at the scan as it is, so
//! it is asked again after DuckDB's optimizers have run.
string FileScanBlocker(duckdb::ClientContext &context, const duckdb::LogicalGet &get);

//! What the workers bind the scan with: its options and the schema it has here
FileScanBinding MakeFileScanBinding(const duckdb::LogicalGet &get);

//! The files of a scan as the initiator hands them out
struct FileScanSource {
	//! The files the scan reads, as it would read them when it was planned
	vector<duckdb::OpenFileInfo> files;
	//! What files are pruned with while the statement runs: the scan's partitioning and columns
	duckdb::MultiFileOptions file_options;
	vector<duckdb::Identifier> names;
	vector<duckdb::LogicalType> types;
	//! The columns the scan reads; the filters it is given while the statement runs are keyed by position in them
	vector<duckdb::ColumnIndex> column_indexes;
	//! A large file can be handed out in pieces (Parquet)
	bool splittable = false;

	//! The size of the files together; invalid when the size of one of them is not known without asking storage
	duckdb::optional_idx KnownBytes() const;
};
duckdb::shared_ptr<FileScanSource> MakeFileScanSource(const duckdb::LogicalGet &get);
//! The splits of the scan. `runtime_filters`: filters that got their value when the statement ran (of joins);
//! files they exclude by their partition are left out.
unique_ptr<SplitIterator> MakeFileSplitIterator(duckdb::ClientContext &context, string scan_id,
                                                duckdb::shared_ptr<const FileScanSource> source,
                                                duckdb::optional_ptr<const duckdb::TableFilterSet> runtime_filters);

//! What a worker keeps of a scan of files between the files it reads
class FileScanWorker {
public:
	virtual ~FileScanWorker() = default;
	//! The executor of a split; null when there is nothing to read for it (a piece of a file in which no row group
	//! begins). `column_indexes`, `projection_ids` and `filters` are those of the scan in the sub-plan. `rows`: the
	//! rows of the file the split covers, before filters; invalid when they are not known before the file is read.
	//! `prune_filters` (of `filters`): the row groups whose statistics they rule out do not count among the rows
	//! the split covers, and a split they rule out entirely has nothing to read.
	virtual duckdb::shared_ptr<SplitExecutor>
	Open(duckdb::ClientContext &context, const SplitDesc &split, const vector<duckdb::ColumnIndex> &column_indexes,
	     const vector<idx_t> &projection_ids, const duckdb::TableFilterSet &filters, duckdb::optional_idx &rows,
	     duckdb::optional_ptr<const duckdb::TableFilterSet> prune_filters = nullptr) = 0;
};
duckdb::shared_ptr<FileScanWorker> MakeFileScanWorker(const FileScanBinding &binding);

} // namespace skein
