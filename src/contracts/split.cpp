// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/contracts/split.hpp"

#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"

namespace skein {

using duckdb::Deserializer;
using duckdb::Serializer;

string SplitDesc::ToString() const {
	return "split " + std::to_string(split_id) + " of " + scan_id + ": " + file_path + " (" +
	       std::to_string(record_count) + " rows, " + std::to_string(weight) + " bytes, payload " +
	       std::to_string(payload.size()) + " bytes)";
}

void SplitDesc::Serialize(Serializer &serializer) const {
	serializer.WriteProperty<uint64_t>(100, "split_id", split_id);
	serializer.WriteProperty(101, "scan_id", scan_id);
	serializer.WriteProperty(102, "file_path", file_path);
	serializer.WriteProperty<idx_t>(103, "weight", weight);
	serializer.WriteProperty<idx_t>(104, "record_count", record_count);
	serializer.WriteProperty(105, "payload", payload);
	serializer.WriteProperty<idx_t>(106, "row_begin", row_begin);
	serializer.WriteProperty<idx_t>(107, "row_end", row_end);
}

SplitDesc SplitDesc::Deserialize(Deserializer &deserializer) {
	SplitDesc result;
	result.split_id = deserializer.ReadProperty<uint64_t>(100, "split_id");
	result.scan_id = deserializer.ReadProperty<string>(101, "scan_id");
	result.file_path = deserializer.ReadProperty<string>(102, "file_path");
	result.weight = deserializer.ReadProperty<idx_t>(103, "weight");
	result.record_count = deserializer.ReadProperty<idx_t>(104, "record_count");
	result.payload = deserializer.ReadProperty<string>(105, "payload");
	result.row_begin = deserializer.ReadProperty<idx_t>(106, "row_begin");
	result.row_end = deserializer.ReadProperty<idx_t>(107, "row_end");
	return result;
}

bool SplitDesc::operator==(const SplitDesc &other) const {
	return split_id == other.split_id && scan_id == other.scan_id && file_path == other.file_path &&
	       weight == other.weight && record_count == other.record_count && payload == other.payload &&
	       row_begin == other.row_begin && row_end == other.row_end;
}

} // namespace skein
