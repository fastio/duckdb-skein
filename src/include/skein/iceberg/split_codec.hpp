//===----------------------------------------------------------------------===//
// Iceberg split transport
//
// The iceberg extension's task codec describes a task as one struct row that repeats the whole table metadata.
// skein sends that metadata once per query (IcebergQueryBinding, part of the ScanBinding contract) and only the
// per-file part with each split (SplitDesc::payload).
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/scan_binding.hpp"

#include "execution/scan/iceberg_task_executor.hpp"
#include "function/scan_planning/iceberg_scan_task_codec.hpp"

namespace skein {

using duckdb::idx_t;
using duckdb::optional;
using duckdb::shared_ptr;
using duckdb::string;
using duckdb::vector;

//! A query binding decoded on a worker: the execution context every task executor of the scan shares.
struct IcebergBoundScan {
	explicit IcebergBoundScan(const IcebergQueryBinding &binding);

	duckdb::LogicalType task_type;
	duckdb::IcebergScanTaskCodec::InputLayout layout;
	vector<duckdb::LogicalType> types;
	vector<duckdb::Identifier> names;
	shared_ptr<duckdb::IcebergTaskExecutionContext> execution;

	duckdb::IcebergFileScanTask DecodeTask(const string &bytes) const;
};

//! The per-file part of a task, written through the iceberg codec.
string EncodeIcebergTask(const duckdb::IcebergFileScanTask &task, const duckdb::LogicalType &task_type);

} // namespace skein
