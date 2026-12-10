// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// Iceberg backend
//
// Everything skein asks of the iceberg extension goes through this interface: resolving a table, planning the file
// tasks of a scan, carrying a task to a worker and reading it there. The rest of skein names no type of the
// iceberg extension, so that the way these are obtained can change without it.
//
// Two backends exist. iceberg/internal calls the iceberg extension's internal C++ API, which needs both extensions
// linked into the same binary (the SKEIN_ICEBERG_INTERNAL build). iceberg/functions calls the table functions that
// extension registers (iceberg_scan_plan, iceberg_scan_tasks), which needs it loaded and nothing else. What they send
// to the workers is the same.
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/scan_binding.hpp"

#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/function/partition_stats.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include "duckdb/storage/statistics/node_statistics.hpp"

namespace duckdb {
class BoundAtClause;
class TableCatalogEntry;
} // namespace duckdb

namespace skein {

using duckdb::idx_t;
using duckdb::optional;
using duckdb::shared_ptr;
using duckdb::string;
using duckdb::unique_ptr;
using duckdb::vector;

class SplitExecutor;

//! One file task of a scan of an Iceberg table: a data file and the delete files that apply to it. Planned on the
//! initiator, or decoded from a split on a worker.
class IcebergFileTask {
public:
	virtual ~IcebergFileTask() = default;

	virtual const string &FilePath() const = 0;
	//! As the manifest states them; not positive when it does not
	virtual int64_t FileSize() const = 0;
	virtual int64_t RecordCount() const = 0;
	//! The per-file part of the task, as a split carries it (SplitDesc::payload). `task_type`:
	//! IcebergQueryBinding::task_type of the scan.
	virtual string Encode(const duckdb::LogicalType &task_type) const = 0;
	//! The number of rows of each row group of the data file, in the order of the file. Reads the footer the way
	//! Open does, so that only one of the two reads leaves this node.
	virtual vector<idx_t> RowGroupRows(duckdb::ClientContext &context) const = 0;
	//! Opens the task for reading with these columns and filters. The task is consumed: called once.
	virtual shared_ptr<SplitExecutor> Open(duckdb::ClientContext &context, vector<duckdb::ColumnIndex> column_indexes,
	                                       const duckdb::TableFilterSet &filters) = 0;
};

//! A column that every data file of a table is in buckets by: the partition field bucket[count] of the column,
//! which every partition spec of the table has. Rows with the same value of the column are in files of the same
//! bucket, of this table and of any other with the same count and type. Or, with `identity`, the partition field
//! that is the column itself: a file has one value of it, and the bucket of the file is a hash of that value.
struct IcebergBucketColumn {
	string column;
	duckdb::LogicalType type;
	//! (0 with identity)
	idx_t count = 0;
	bool identity = false;
	//! The field id of the column
	int32_t source_id = 0;
	//! A divisor of `count` that the buckets are told modulo, which is the bucket the file would be in if the
	//! table had this many: what a table with another count is read by next to one whose count shares the
	//! divisor. 0: the buckets as they are.
	idx_t fold = 0;
};

//! The file tasks of one scan, planned lazily
class IcebergTaskPlan {
public:
	virtual ~IcebergTaskPlan() = default;
	//! The next task, or null when there are no more
	virtual unique_ptr<IcebergFileTask> Next() = 0;
	//! The bucket of `column` (one of IcebergClusterTable::BucketColumns) that the data file of the task returned
	//! last is in. Invalid for a file whose rows have no value of the column; throws for a file that is in no
	//! bucket of it.
	virtual duckdb::optional_idx BucketOfLast(const IcebergBucketColumn &column) const {
		throw duckdb::NotImplementedException("skein: this Iceberg backend does not tell the bucket of a file");
	}
};

//! Figures of the summary a writer leaves with a snapshot
enum class IcebergSnapshotMetric : uint8_t { TOTAL_RECORDS, TOTAL_FILES_SIZE };

//! A table resolved once per query: the metadata, the pinned snapshot and its schema.
class IcebergClusterTable {
public:
	virtual ~IcebergClusterTable() = default;

	//! The location the table was given by, or its qualified name in an attached catalog
	string input;
	string table_location;

	virtual optional<int64_t> SnapshotId() const = 0;
	virtual int32_t SchemaId() const = 0;
	virtual int32_t FormatVersion() const = 0;
	//! The output columns of the table: the same names, order and deduplication as the reader of a task binds.
	virtual void BindColumns(vector<duckdb::LogicalType> &types, vector<duckdb::Identifier> &names) const = 0;
	//! What the workers need once per query to read the tasks of a scan of the table
	virtual IcebergQueryBinding CreateBinding() const = 0;

	//! The tasks of a scan of the pinned snapshot. Files are pruned with `filters` (keyed by position in
	//! `column_indexes`) and delete files attached, as iceberg_scan's file list does.
	virtual unique_ptr<IcebergTaskPlan> Plan(duckdb::ClientContext &context,
	                                         const vector<duckdb::ColumnIndex> &column_indexes,
	                                         duckdb::optional_ptr<const duckdb::TableFilterSet> filters) const = 0;

	//! The distinct values of the columns of the pinned snapshot, by the name of the column, as the statistics
	//! file a writer left with that snapshot states them; empty when it left none, and from a backend that does
	//! not see the statistics files. What is read for it is read once (DistinctCountCache).
	virtual duckdb::case_insensitive_map_t<idx_t> DistinctCounts(duckdb::ClientContext &context) const {
		return duckdb::case_insensitive_map_t<idx_t>();
	}

	//! The columns the files of the table are in buckets by; empty from a backend that does not see the partition
	//! of a file
	virtual vector<IcebergBucketColumn> BucketColumns() const {
		return vector<IcebergBucketColumn>();
	}

	//! False for a table nothing was written to yet: it has no rows
	virtual bool HasSnapshot() const = 0;
	//! A figure of the snapshot's summary, which costs nothing to read; none when the writer left it out
	virtual optional<int64_t> SnapshotMetric(IcebergSnapshotMetric metric) const = 0;
	//! The number of rows counted from the manifests, as iceberg_scan does; null when they do not tell
	virtual unique_ptr<duckdb::NodeStatistics> CountRows(duckdb::ClientContext &context) const = 0;
	//! The exact number of rows when the manifests give it (no delete file applies), as iceberg_scan reports it
	virtual void PartitionStats(duckdb::ClientContext &context, vector<duckdb::PartitionStatistics> &result) const = 0;
};

//! A query binding decoded on a worker: what every task of the scan shares.
class IcebergBoundScan {
public:
	virtual ~IcebergBoundScan() = default;

	//! The columns of the scan
	vector<duckdb::LogicalType> types;
	vector<duckdb::Identifier> names;

	//! The task of a split, from IcebergFileTask::Encode
	virtual unique_ptr<IcebergFileTask> Decode(const string &payload) const = 0;
};

//! Why workers cannot read a table of an attached Iceberg catalog
enum class CatalogTableBlocker : uint8_t {
	NONE,
	//! The current transaction wrote to the table, which only this node can see
	UNCOMMITTED_CHANGES,
	//! Another extension chooses a secret per file
	FILE_CREDENTIALS
};

class IcebergBackend {
public:
	virtual ~IcebergBackend() = default;

	//! The backend of this process. A build with SKEIN_ICEBERG_INTERNAL uses the internal one, unless the
	//! environment variable SKEIN_ICEBERG_BACKEND was 'functions' when it was first asked for; any other build has
	//! the functions backend only.
	static IcebergBackend &Get();

	//! What the backend is made of, for skein_iceberg_link_probe()
	virtual string Describe() const = 0;

	//! Resolves a table by its location only, the way iceberg_scan does (version hint, version, options).
	//! `named_parameters`: those of AddIcebergLocationOptions that were given, none of them NULL.
	virtual shared_ptr<IcebergClusterTable> ResolveLocation(duckdb::ClientContext &context, const string &location,
	                                                        duckdb::named_argument_map_t &named_parameters) = 0;

	//! Whether `entry` is a table of an attached Iceberg catalog. The remaining functions take such an entry.
	virtual bool IsCatalogTable(duckdb::TableCatalogEntry &entry) = 0;
	virtual CatalogTableBlocker CatalogBlocker(duckdb::ClientContext &context, duckdb::TableCatalogEntry &entry) = 0;
	//! Registers the credentials the catalog issued for the table as secrets of this transaction, the way a scan
	//! of the catalog table loads them. Every load registers another secret.
	virtual void LoadCatalogCredentials(duckdb::ClientContext &context, duckdb::TableCatalogEntry &entry) = 0;
	//! Resolves a table that no CatalogTableBlocker applies to, at the version the current transaction sees unless
	//! `named_parameters` (snapshot_from_id, snapshot_from_timestamp) ask for another snapshot. The columns are
	//! read with the schema of the snapshot. `name` is what messages call the table. The catalog's credentials
	//! are not loaded here.
	virtual shared_ptr<IcebergClusterTable> ResolveCatalogTable(duckdb::ClientContext &context,
	                                                            duckdb::TableCatalogEntry &entry, string name,
	                                                            duckdb::named_argument_map_t &named_parameters) = 0;
	//! The same for a scan the statement was bound to: at the snapshot of its AT clause, if any, and with the
	//! schema `entry` was bound with.
	virtual shared_ptr<IcebergClusterTable> ResolveCatalogScan(duckdb::ClientContext &context,
	                                                           duckdb::TableCatalogEntry &entry, string name,
	                                                           duckdb::optional_ptr<duckdb::BoundAtClause> at) = 0;

	//! The scan of a binding on a worker, rebuilt without resolving the table again
	virtual unique_ptr<IcebergBoundScan> Bind(const IcebergQueryBinding &binding) = 0;
};

//! The backends (see above); the internal one exists in builds with SKEIN_ICEBERG_INTERNAL
IcebergBackend &InternalIcebergBackend();
IcebergBackend &FunctionIcebergBackend();

} // namespace skein
