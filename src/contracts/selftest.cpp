#include "skein/contracts/selftest.hpp"

#include "skein/contracts/contracts.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/types/vector.hpp"

namespace skein {

using duckdb::BinaryDeserializer;
using duckdb::BinarySerializer;
using duckdb::DataChunk;
using duckdb::InternalException;
using duckdb::LogicalType;
using duckdb::MemoryStream;
using duckdb::Value;

namespace {

template <class T>
T RoundTrip(const T &value, idx_t &bytes) {
	MemoryStream stream;
	BinarySerializer serializer(stream);
	serializer.Begin();
	value.Serialize(serializer);
	serializer.End();
	bytes += stream.GetPosition();

	MemoryStream reader(stream.GetData(), stream.GetPosition());
	BinaryDeserializer deserializer(reader);
	deserializer.Begin();
	auto result = T::Deserialize(deserializer);
	deserializer.End();
	return result;
}

template <class T>
void Check(const char *name, const T &value, idx_t &count, idx_t &bytes) {
	auto copy = RoundTrip(value, bytes);
	if (!(copy == value)) {
		throw InternalException("skein contracts selftest: %s does not survive a BinarySerializer round trip", name);
	}
	count++;
}

SplitDesc SampleSplit(uint64_t id) {
	SplitDesc split;
	split.split_id = id;
	split.scan_id = "t0";
	split.file_path = "s3://lake/orders/data/region=eu/00000-" + std::to_string(id) + ".parquet";
	split.weight = 134217728;
	split.record_count = 1000000;
	// A piece of a large file
	split.row_begin = 20000;
	split.row_end = 40000;
	// Opaque bytes: embedded zeros and high bytes must survive
	split.payload = string("\x00\x01task\xff\x00", 8) + std::to_string(id);
	return split;
}

ScanBinding SampleBinding() {
	ScanBinding binding;
	binding.scan_id = "t0";
	binding.iceberg.metadata_json = R"({"format-version":2,"table-uuid":"00000000-0000-0000-0000-000000000000"})";
	binding.iceberg.schema_id = 3;
	binding.iceberg.snapshot_id = 7730204188433429507;
	binding.iceberg.task_type = LogicalType::STRUCT(
	    {{"file_path", LogicalType::VARCHAR},
	     {"record_count", LogicalType::BIGINT},
	     {"partition", LogicalType::STRUCT({{"2", LogicalType::VARCHAR}, {"7", LogicalType::DATE}})},
	     {"delete_files", LogicalType::LIST(LogicalType::STRUCT({{"file_path", LogicalType::VARCHAR}}))}});
	return binding;
}

} // namespace

string RunContractsSelftest() {
	idx_t count = 0;
	idx_t bytes = 0;

	Check("SplitDesc", SampleSplit(1), count, bytes);
	Check("SplitDesc (defaults)", SplitDesc(), count, bytes);

	Check("ScanBinding", SampleBinding(), count, bytes);
	// A table without a snapshot (empty table) and row group granularity
	auto no_snapshot = SampleBinding();
	no_snapshot.granularity = SplitGranularity::ROW_GROUP;
	no_snapshot.iceberg.snapshot_id = duckdb::nullopt;
	Check("ScanBinding (no snapshot)", no_snapshot, count, bytes);
	Check("ScanBinding (defaults)", ScanBinding(), count, bytes);
	// A scan of files: the options and the schema the workers bind a file with
	ScanBinding files;
	files.scan_id = "t1";
	files.format = ScanFormat::FILES;
	files.files.function = "parquet_scan";
	files.files.options["hive_partitioning"] = duckdb::Value::BOOLEAN(true);
	files.files.options["bound_schema"] =
	    duckdb::Value::STRUCT({{"id", duckdb::Value("BIGINT")}, {"dt", duckdb::Value("DATE")}});
	files.files.types = {LogicalType::BIGINT, LogicalType::DATE};
	files.files.names = {"id", "dt"};
	Check("ScanBinding (files)", files, count, bytes);
	files.files.function = "read_csv";
	files.files.sample = {duckdb::Value("s3://bucket/a.csv"), duckdb::Value("s3://bucket/b.csv")};
	Check("ScanBinding (CSV files)", files, count, bytes);
	// The standalone encoding of the Iceberg part agrees with the nested one
	if (!(IcebergQueryBinding::Decode(SampleBinding().iceberg.Encode()) == SampleBinding().iceberg) ||
	    IcebergQueryBinding::Decode(no_snapshot.iceberg.Encode()).snapshot_id.has_value()) {
		throw InternalException("skein contracts selftest: IcebergQueryBinding does not survive Encode / Decode");
	}
	count++;

	NodeInfo node {"n3", "10.0.0.3:9411", "v2.0.0-1041", "cb56736851", SKEIN_VERSION, 2};
	Check("NodeInfo", node, count, bytes);

	SubqueryRequest request;
	request.query_id = "q-20261106-7f3a/n3";
	request.initial_query_id = "q-20261106-7f3a";
	request.role = QueryRole::WORKER;
	request.deadline_us = 1794811080000000;
	request.test_expire_secrets = true;
	request.settings["TimeZone"] = Value("Asia/Shanghai");
	request.settings["Calendar"] = Value("gregorian");
	request.settings["threads"] = Value::BIGINT(12);
	request.global_settings["default_collation"] = Value("");
	request.extensions = {{"icu", "v2.1.0"}, {"json", "v2.1.0"}};
	SecretDesc secret;
	secret.type = "s3";
	secret.provider = "config";
	secret.name = "lake";
	secret.scopes = {"s3://lake/orders/"};
	secret.redact_keys = {"secret", "session_token"};
	secret.options["key_id"] = Value("AKIA...");
	secret.options["secret"] = Value("...");
	secret.options["session_token"] = Value("...");
	request.secrets = {secret};
	request.plan = string("\x00\x01\x02serialized-plan\xff", 19);
	request.plan_text = "PROJECTION <- AGGREGATE <- SKEIN_SPLIT_SCAN";
	request.output_types = {LogicalType::VARCHAR, LogicalType::DOUBLE,
	                        LogicalType::STRUCT({{"count", LogicalType::UBIGINT}, {"value", LogicalType::DOUBLE}})};
	Check("SubqueryRequest", request, count, bytes);
	Check("SubqueryRequest (defaults)", SubqueryRequest(), count, bytes);
	// One side of a shuffle: a worker that finishes a bucket, then one that only produces
	request.exchange = duckdb::make_uniq<ExchangeSpec>();
	request.exchange->exchange_id = "0b0e4c3e-8f1d-4c55-9d3a-2f6a1c7e9b40";
	request.exchange->worker_id = "n3";
	request.exchange->key_count = 2;
	request.exchange->bucket_count = 3;
	request.exchange->bucket = 2;
	request.exchange->producers = {{"n2", "10.0.0.2:9411"}, {"n3", "10.0.0.3:9411"}, {"local-0", ""}};
	request.exchange->stage_types = {LogicalType::VARCHAR, LogicalType::BIGINT,
	                                 LogicalType::STRUCT({{"count", LogicalType::UBIGINT}})};
	request.exchange->final_plan = string("\x00\x01"
	                                      "final-plan\xff",
	                                      13);
	request.exchange->final_plan_text = "PROJECTION <- AGGREGATE <- SKEIN_EXCHANGE_SCAN";
	Check("SubqueryRequest (exchange)", request, count, bytes);
	request.exchange->bucket = -1;
	request.exchange->final_plan_text.clear();
	Check("SubqueryRequest (exchange, produce only)", request, count, bytes);

	HelloFrame hello {SKEIN_PROTOCOL_VERSION, "v2.0.0-1041", "cb56736851", SKEIN_VERSION, "n1", "nonce-1", ""};
	Check("HelloFrame", hello, count, bytes);
	hello.auth_proof = "proof";
	Check("HelloFrame (ack)", hello, count, bytes);
	Check("TaskRequestFrame", TaskRequestFrame {7, "t0", 2}, count, bytes);
	TaskResponseFrame response;
	response.request_id = 7;
	response.splits = {SampleSplit(10), SampleSplit(11)};
	Check("TaskResponseFrame", response, count, bytes);
	TaskResponseFrame drained;
	drained.request_id = 8;
	drained.exhausted = true;
	Check("TaskResponseFrame (exhausted)", drained, count, bytes);
	Check("SecretRequestFrame", SecretRequestFrame {3, "s3", "lake", "1f3a"}, count, bytes);
	SecretResponseFrame renewed;
	renewed.request_id = 3;
	renewed.secrets = {secret};
	Check("SecretResponseFrame", renewed, count, bytes);
	SecretResponseFrame refused;
	refused.request_id = 4;
	refused.error = "the catalog did not vend new credentials";
	Check("SecretResponseFrame (error)", refused, count, bytes);
	Check("ProgressFrame", ProgressFrame {3, 123456, 7890123, ""}, count, bytes);
	Check("ProgressFrame (scan)", ProgressFrame {3, 123456, 7890123, "scan-4"}, count, bytes);
	ProfileInfoFrame profile;
	profile.elapsed_us = 1234567;
	profile.counters["cache_hit_bytes"] = 1 << 20;
	profile.counters["files_without_field_ids"] = 0;
	Check("ProfileInfoFrame", profile, count, bytes);
	Check("ExceptionFrame", ExceptionFrame {"INTERRUPT", "INTERRUPT Error: Interrupted!"}, count, bytes);
	Check("EndOfStreamFrame", EndOfStreamFrame {100000}, count, bytes);
	Check("EndOfStreamFrame (exchange)", EndOfStreamFrame {100000, 250000, 120000}, count, bytes);
	Check("ExchangeOpenFrame", ExchangeOpenFrame {"0b0e4c3e-8f1d-4c55-9d3a-2f6a1c7e9b40", "n2", 2, 10000}, count,
	      bytes);

	// DataFrame: chunks with a flat, a constant and a NULL-bearing column survive with their values
	DataFrame data;
	data.bucket = 3;
	for (idx_t c = 0; c < 2; c++) {
		auto chunk = duckdb::make_uniq<DataChunk>();
		chunk->Initialize(duckdb::Allocator::DefaultAllocator(), {LogicalType::BIGINT, LogicalType::VARCHAR});
		chunk->SetChildCardinality(100);
		for (idx_t row = 0; row < 100; row++) {
			chunk->SetValue(0, row, Value::BIGINT(int64_t(c * 100 + row)));
			chunk->SetValue(1, row, row % 7 == 0 ? Value(LogicalType::VARCHAR) : Value("v" + std::to_string(row)));
		}
		data.chunks.push_back(std::move(chunk));
	}
	auto data_copy = RoundTrip(data, bytes);
	if (data_copy.bucket != data.bucket || data_copy.chunks.size() != data.chunks.size()) {
		throw InternalException("skein contracts selftest: DataFrame header does not survive a round trip");
	}
	for (idx_t c = 0; c < data.chunks.size(); c++) {
		auto &a = *data.chunks[c];
		auto &b = *data_copy.chunks[c];
		if (a.size() != b.size() || a.GetTypes() != b.GetTypes()) {
			throw InternalException("skein contracts selftest: DataFrame chunk shape does not survive a round trip");
		}
		for (idx_t col = 0; col < a.ColumnCount(); col++) {
			for (idx_t row = 0; row < a.size(); row++) {
				if (!Value::NotDistinctFrom(a.GetValue(col, row), b.GetValue(col, row))) {
					throw InternalException("skein contracts selftest: DataFrame value differs after a round trip");
				}
			}
		}
	}
	count++;

	// Frame type names and the control-frame classification used by the fair writer
	if (string(FrameTypeToString(FrameType::TASK_REQUEST)) != "TASK_REQUEST" || IsControlFrame(FrameType::DATA) ||
	    !IsControlFrame(FrameType::TASK_REQUEST) || !IsControlFrame(FrameType::CANCEL) ||
	    string(FrameTypeToString(FrameType::EXCHANGE_OPEN)) != "EXCHANGE_OPEN" ||
	    !IsControlFrame(FrameType::EXCHANGE_OPEN)) {
		throw InternalException("skein contracts selftest: frame type helpers are wrong");
	}

	// Logs never contain sensitive fields or plan bytes; they name the exchange and the bucket
	auto described = request.ToString();
	if (described.find("AKIA") != string::npos) {
		throw InternalException("skein contracts selftest: ToString leaks a sensitive field");
	}
	if (described.find(request.exchange->exchange_id) == string::npos ||
	    described.find("bucket -1 of 3") == string::npos || described.find("final-plan") != string::npos ||
	    described.find("SKEIN_EXCHANGE_SCAN") != string::npos) {
		throw InternalException("skein contracts selftest: ToString does not describe the exchange as expected");
	}

	return "ok: " + std::to_string(count) + " contracts round-tripped, " + std::to_string(bytes) + " bytes";
}

} // namespace skein
