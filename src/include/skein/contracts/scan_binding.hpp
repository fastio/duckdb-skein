//===----------------------------------------------------------------------===//
// skein shared contracts: ScanBinding
//
// The bind data of each skein_split_scan in a worker sub-plan. Produced by planner-cut, consumed by
// split-scan and plan-codec (serialized as part of the sub-plan).
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/split.hpp"

#include "duckdb/common/optional.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/types/value.hpp"

namespace duckdb {
struct IcebergTableMetadata;
} // namespace duckdb

namespace skein {

//! What every worker needs once per query to execute the Iceberg splits of one scan. The worker rebuilds the
//! execution context from it (IcebergBoundScan); output names and types follow from the metadata and schema id.
struct IcebergQueryBinding {
	//! The table metadata resolved when the snapshot was pinned
	string metadata_json;
	int32_t schema_id = 0;
	duckdb::optional<int64_t> snapshot_id;
	//! The task struct type of the iceberg codec: fixes the partition constants and schema the split payloads carry.
	duckdb::LogicalType task_type;

	//! Defined with the iceberg task codec (iceberg/split_codec.cpp)
	static IcebergQueryBinding Create(const duckdb::IcebergTableMetadata &metadata, int32_t schema_id,
	                                  duckdb::optional<int64_t> snapshot_id);
	//! The binding as a standalone byte string
	string Encode() const;
	static IcebergQueryBinding Decode(const string &bytes);

	void Serialize(duckdb::Serializer &serializer) const;
	static IcebergQueryBinding Deserialize(duckdb::Deserializer &deserializer);
	bool operator==(const IcebergQueryBinding &other) const;
	bool operator!=(const IcebergQueryBinding &other) const {
		return !(*this == other);
	}
};

//! What every worker needs once per query to read the files of one scan of files a statement names by where they
//! are (read_parquet, read_csv): the worker binds each file it is handed with `function` and `options`, and gets
//! the columns the scan has on the initiator.
struct FileScanBinding {
	//! The table function that reads a file: parquet_scan, read_csv
	string function;
	//! Its named parameters: how the statement reads the files, and the schema and partitioning the scan was bound
	//! to on the initiator, stated explicitly
	duckdb::map<string, duckdb::Value> options;
	//! The columns of the scan; the sub-plan refers to them by position
	duckdb::vector<duckdb::LogicalType> types;
	duckdb::vector<string> names;
	//! read_csv: the files the schema and the dialect of the scan were read from on the initiator, each as
	//! OpenFileInfo::ToValue gives it. The worker reads them from these again.
	duckdb::vector<duckdb::Value> sample;

	void Serialize(duckdb::Serializer &serializer) const;
	static FileScanBinding Deserialize(duckdb::Deserializer &deserializer);
	bool operator==(const FileScanBinding &other) const;
	bool operator!=(const FileScanBinding &other) const {
		return !(*this == other);
	}
};

//! What the splits of a scan are
enum class ScanFormat : uint8_t {
	ICEBERG = 0, //!< tasks of an Iceberg table (ScanBinding::iceberg)
	FILES = 1,   //!< files (ScanBinding::files)
};

enum class SplitGranularity : uint8_t {
	FILE = 0,      //!< one split per data file
	ROW_GROUP = 1, //!< one split per row group range (not produced yet)
};

struct ScanBinding {
	string scan_id;
	SplitGranularity granularity = SplitGranularity::FILE;
	ScanFormat format = ScanFormat::ICEBERG;
	IcebergQueryBinding iceberg;
	FileScanBinding files;

	void Serialize(duckdb::Serializer &serializer) const;
	static ScanBinding Deserialize(duckdb::Deserializer &deserializer);
	bool operator==(const ScanBinding &other) const;
	bool operator!=(const ScanBinding &other) const {
		return !(*this == other);
	}
};

} // namespace skein
