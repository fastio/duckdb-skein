#include "skein/iceberg/split_codec.hpp"

#include "core/metadata/partition/iceberg_partition_constants.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"

namespace skein {

using namespace duckdb;
using TaskCodec = IcebergScanTaskCodec;

//! The codec columns WriteTask fills; the rest (snapshot, schema id, metadata, schema, row filter) are per query.
static constexpr idx_t PER_FILE_COLUMNS = TaskCodec::DELETE_FILES + 1;

//! MemoryStream reads only from a mutable buffer.
struct ReadBuffer {
	explicit ReadBuffer(const string &bytes) : data(bytes), stream(data_ptr_cast(&data[0]), data.size()) {
	}
	string data;
	MemoryStream stream;
};

IcebergQueryBinding IcebergQueryBinding::Create(const IcebergTableMetadata &metadata, int32_t schema_id,
                                                optional<int64_t> snapshot_id) {
	IcebergQueryBinding result;
	result.metadata_json = metadata.ToJSON();
	result.schema_id = schema_id;
	result.snapshot_id = snapshot_id;
	auto &schema = metadata.GetSchemaFromId(schema_id);
	// Identity sources of every spec, also historical ones absent from the selected schema (as iceberg_scan_plan).
	map<uint64_t, LogicalType> sources;
	for (auto &spec : metadata.partition_specs) {
		for (auto &field : spec.second.fields) {
			auto type = IcebergPartitionConstants::GetType(field.source_id, schema, metadata.GetSchemas());
			if (field.transform == IcebergTransformType::IDENTITY && type) {
				sources.emplace(field.source_id, *type);
			}
		}
	}
	child_list_t<LogicalType> constants;
	for (auto &source : sources) {
		constants.emplace_back(std::to_string(source.first), source.second);
	}
	result.task_type =
	    LogicalType::STRUCT(TaskCodec::Columns(LogicalType::STRUCT(std::move(constants)), TaskCodec::SchemaType(schema)));
	return result;
}

IcebergBoundScan::IcebergBoundScan(const IcebergQueryBinding &binding) : task_type(binding.task_type) {
	layout = TaskCodec::BindInput(task_type, types, names);
	auto snapshot = binding.snapshot_id ? Value::BIGINT(*binding.snapshot_id) : Value(LogicalType::BIGINT);
	auto metadata = TaskCodec::ReadMetadata(binding.metadata_json, binding.schema_id, snapshot, layout.schema_type);
	execution = make_shared_ptr<IcebergTaskExecutionContext>(std::move(metadata), binding.schema_id);
}

string EncodeIcebergTask(const IcebergFileScanTask &task, const LogicalType &task_type) {
	auto &fields = StructType::GetChildTypes(task_type);
	vector<LogicalType> types;
	for (idx_t i = 0; i < PER_FILE_COLUMNS; i++) {
		types.push_back(fields[i].second);
	}
	DataChunk chunk;
	chunk.Initialize(Allocator::DefaultAllocator(), types, 1);
	TaskCodec::WriteTask(task, chunk, 0);
	chunk.SetChildCardinality(1);
	vector<Value> values;
	for (idx_t i = 0; i < PER_FILE_COLUMNS; i++) {
		values.push_back(chunk.GetValue(i, 0));
	}
	MemoryStream stream;
	BinarySerializer serializer(stream);
	serializer.Begin();
	serializer.WriteProperty(100, "fields", values);
	serializer.End();
	return string(const_char_ptr_cast(stream.GetData()), stream.GetPosition());
}

IcebergFileScanTask IcebergBoundScan::DecodeTask(const string &bytes) const {
	ReadBuffer buffer(bytes);
	BinaryDeserializer deserializer(buffer.stream);
	deserializer.Begin();
	auto values = deserializer.ReadProperty<vector<Value>>(100, "fields");
	deserializer.End();
	auto &fields = StructType::GetChildTypes(task_type);
	if (values.size() != PER_FILE_COLUMNS) {
		throw InvalidInputException("Iceberg split has %llu fields, expected %llu", values.size(), PER_FILE_COLUMNS);
	}
	// ReadTask reads only the per-file columns; the per-query ones come from the binding.
	for (idx_t i = PER_FILE_COLUMNS; i < fields.size(); i++) {
		values.emplace_back(fields[i].second);
	}
	return TaskCodec::ReadTask(Value::STRUCT(task_type, std::move(values)), layout, execution->metadata,
	                           execution->schema);
}

} // namespace skein
