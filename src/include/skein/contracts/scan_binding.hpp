//===----------------------------------------------------------------------===//
// skein shared contracts: ScanBinding
//
// The bind data of each skein_split_scan in a worker sub-plan. Produced by planner-cut, consumed by
// split-scan and plan-codec (serialized as part of the sub-plan).
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/split.hpp"

#include "duckdb/common/optional.hpp"
#include "duckdb/common/types.hpp"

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

enum class SplitGranularity : uint8_t {
	FILE = 0,      //!< one split per data file
	ROW_GROUP = 1, //!< one split per row group range (not produced yet)
};

struct ScanBinding {
	string scan_id;
	SplitGranularity granularity = SplitGranularity::FILE;
	IcebergQueryBinding iceberg;

	void Serialize(duckdb::Serializer &serializer) const;
	static ScanBinding Deserialize(duckdb::Deserializer &deserializer);
	bool operator==(const ScanBinding &other) const;
	bool operator!=(const ScanBinding &other) const {
		return !(*this == other);
	}
};

} // namespace skein
