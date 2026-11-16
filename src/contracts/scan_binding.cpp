#include "skein/contracts/scan_binding.hpp"

#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"

namespace skein {

using duckdb::BinaryDeserializer;
using duckdb::BinarySerializer;
using duckdb::Deserializer;
using duckdb::LogicalType;
using duckdb::MemoryStream;
using duckdb::Serializer;

//===--------------------------------------------------------------------===//
// IcebergQueryBinding
//===--------------------------------------------------------------------===//
void IcebergQueryBinding::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "metadata_json", metadata_json);
	serializer.WriteProperty<int32_t>(101, "schema_id", schema_id);
	serializer.WriteProperty<bool>(102, "has_snapshot", snapshot_id.has_value());
	serializer.WritePropertyWithDefault<int64_t>(103, "snapshot_id", snapshot_id ? *snapshot_id : 0, 0);
	serializer.WriteProperty(104, "task_type", task_type);
}

IcebergQueryBinding IcebergQueryBinding::Deserialize(Deserializer &deserializer) {
	IcebergQueryBinding result;
	result.metadata_json = deserializer.ReadProperty<string>(100, "metadata_json");
	result.schema_id = deserializer.ReadProperty<int32_t>(101, "schema_id");
	auto has_snapshot = deserializer.ReadProperty<bool>(102, "has_snapshot");
	auto snapshot_id = deserializer.ReadPropertyWithExplicitDefault<int64_t>(103, "snapshot_id", 0);
	if (has_snapshot) {
		result.snapshot_id = snapshot_id;
	}
	result.task_type = deserializer.ReadProperty<LogicalType>(104, "task_type");
	return result;
}

string IcebergQueryBinding::Encode() const {
	MemoryStream stream;
	BinarySerializer serializer(stream);
	serializer.Begin();
	Serialize(serializer);
	serializer.End();
	return string(duckdb::const_char_ptr_cast(stream.GetData()), stream.GetPosition());
}

IcebergQueryBinding IcebergQueryBinding::Decode(const string &bytes) {
	// MemoryStream reads only from a mutable buffer.
	string data = bytes;
	MemoryStream stream(duckdb::data_ptr_cast(&data[0]), data.size());
	BinaryDeserializer deserializer(stream);
	deserializer.Begin();
	auto result = Deserialize(deserializer);
	deserializer.End();
	return result;
}

bool IcebergQueryBinding::operator==(const IcebergQueryBinding &other) const {
	return metadata_json == other.metadata_json && schema_id == other.schema_id && snapshot_id == other.snapshot_id &&
	       task_type == other.task_type;
}

//===--------------------------------------------------------------------===//
// ScanBinding
//===--------------------------------------------------------------------===//
void ScanBinding::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "scan_id", scan_id);
	serializer.WriteProperty<uint8_t>(101, "granularity", static_cast<uint8_t>(granularity));
	serializer.WriteProperty(102, "iceberg", iceberg);
}

ScanBinding ScanBinding::Deserialize(Deserializer &deserializer) {
	ScanBinding result;
	result.scan_id = deserializer.ReadProperty<string>(100, "scan_id");
	result.granularity = static_cast<SplitGranularity>(deserializer.ReadProperty<uint8_t>(101, "granularity"));
	result.iceberg = deserializer.ReadProperty<IcebergQueryBinding>(102, "iceberg");
	return result;
}

bool ScanBinding::operator==(const ScanBinding &other) const {
	return scan_id == other.scan_id && granularity == other.granularity && iceberg == other.iceberg;
}

} // namespace skein
