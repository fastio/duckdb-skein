#include "skein/contracts/frame.hpp"

#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"

namespace skein {

using duckdb::DataChunk;
using duckdb::Deserializer;
using duckdb::Serializer;

const char *FrameTypeToString(FrameType type) {
	switch (type) {
	case FrameType::HELLO:
		return "HELLO";
	case FrameType::HELLO_ACK:
		return "HELLO_ACK";
	case FrameType::QUERY:
		return "QUERY";
	case FrameType::TASK_REQUEST:
		return "TASK_REQUEST";
	case FrameType::TASK_RESPONSE:
		return "TASK_RESPONSE";
	case FrameType::EXTERNAL_DATA:
		return "EXTERNAL_DATA";
	case FrameType::DATA:
		return "DATA";
	case FrameType::PROGRESS:
		return "PROGRESS";
	case FrameType::PROFILE_INFO:
		return "PROFILE_INFO";
	case FrameType::EXCEPTION:
		return "EXCEPTION";
	case FrameType::END_OF_STREAM:
		return "END_OF_STREAM";
	case FrameType::CANCEL:
		return "CANCEL";
	case FrameType::PING:
		return "PING";
	case FrameType::PONG:
		return "PONG";
	case FrameType::SECRET_REQUEST:
		return "SECRET_REQUEST";
	case FrameType::SECRET_RESPONSE:
		return "SECRET_RESPONSE";
	case FrameType::EXCHANGE_OPEN:
		return "EXCHANGE_OPEN";
	}
	return "UNKNOWN";
}

bool IsControlFrame(FrameType type) {
	return type != FrameType::DATA && type != FrameType::EXTERNAL_DATA;
}

//===--------------------------------------------------------------------===//
// HelloFrame
//===--------------------------------------------------------------------===//
void HelloFrame::Serialize(Serializer &serializer) const {
	serializer.WriteProperty<uint32_t>(100, "protocol_version", protocol_version);
	serializer.WriteProperty(101, "duckdb_version", duckdb_version);
	serializer.WriteProperty(102, "duckdb_source_id", duckdb_source_id);
	serializer.WriteProperty(103, "skein_version", skein_version);
	serializer.WriteProperty(104, "node_id", node_id);
	serializer.WriteProperty(105, "nonce", nonce);
	serializer.WritePropertyWithDefault(106, "auth_proof", auth_proof);
}

HelloFrame HelloFrame::Deserialize(Deserializer &deserializer) {
	HelloFrame result;
	result.protocol_version = deserializer.ReadProperty<uint32_t>(100, "protocol_version");
	result.duckdb_version = deserializer.ReadProperty<string>(101, "duckdb_version");
	result.duckdb_source_id = deserializer.ReadProperty<string>(102, "duckdb_source_id");
	result.skein_version = deserializer.ReadProperty<string>(103, "skein_version");
	result.node_id = deserializer.ReadProperty<string>(104, "node_id");
	result.nonce = deserializer.ReadProperty<string>(105, "nonce");
	result.auth_proof = deserializer.ReadPropertyWithDefault<string>(106, "auth_proof");
	return result;
}

bool HelloFrame::operator==(const HelloFrame &other) const {
	return protocol_version == other.protocol_version && duckdb_version == other.duckdb_version &&
	       duckdb_source_id == other.duckdb_source_id && skein_version == other.skein_version &&
	       node_id == other.node_id && nonce == other.nonce && auth_proof == other.auth_proof;
}

//===--------------------------------------------------------------------===//
// TaskRequestFrame / TaskResponseFrame
//===--------------------------------------------------------------------===//
void TaskRequestFrame::Serialize(Serializer &serializer) const {
	serializer.WriteProperty<uint64_t>(100, "request_id", request_id);
	serializer.WriteProperty(101, "scan_id", scan_id);
	serializer.WriteProperty<idx_t>(102, "count", count);
}

TaskRequestFrame TaskRequestFrame::Deserialize(Deserializer &deserializer) {
	TaskRequestFrame result;
	result.request_id = deserializer.ReadProperty<uint64_t>(100, "request_id");
	result.scan_id = deserializer.ReadProperty<string>(101, "scan_id");
	result.count = deserializer.ReadProperty<idx_t>(102, "count");
	return result;
}

bool TaskRequestFrame::operator==(const TaskRequestFrame &other) const {
	return request_id == other.request_id && scan_id == other.scan_id && count == other.count;
}

void TaskResponseFrame::Serialize(Serializer &serializer) const {
	serializer.WriteProperty<uint64_t>(100, "request_id", request_id);
	serializer.WritePropertyWithDefault(101, "splits", splits);
	serializer.WriteProperty<bool>(102, "exhausted", exhausted);
}

TaskResponseFrame TaskResponseFrame::Deserialize(Deserializer &deserializer) {
	TaskResponseFrame result;
	result.request_id = deserializer.ReadProperty<uint64_t>(100, "request_id");
	result.splits = deserializer.ReadPropertyWithDefault<vector<SplitDesc>>(101, "splits");
	result.exhausted = deserializer.ReadProperty<bool>(102, "exhausted");
	return result;
}

bool TaskResponseFrame::operator==(const TaskResponseFrame &other) const {
	return request_id == other.request_id && splits == other.splits && exhausted == other.exhausted;
}

//===--------------------------------------------------------------------===//
// SecretRequestFrame / SecretResponseFrame
//===--------------------------------------------------------------------===//
void SecretRequestFrame::Serialize(Serializer &serializer) const {
	serializer.WriteProperty<uint64_t>(100, "request_id", request_id);
	serializer.WriteProperty(101, "type", type);
	serializer.WriteProperty(102, "name", name);
	serializer.WriteProperty(103, "fingerprint", fingerprint);
}

SecretRequestFrame SecretRequestFrame::Deserialize(Deserializer &deserializer) {
	SecretRequestFrame result;
	result.request_id = deserializer.ReadProperty<uint64_t>(100, "request_id");
	result.type = deserializer.ReadProperty<string>(101, "type");
	result.name = deserializer.ReadProperty<string>(102, "name");
	result.fingerprint = deserializer.ReadProperty<string>(103, "fingerprint");
	return result;
}

bool SecretRequestFrame::operator==(const SecretRequestFrame &other) const {
	return request_id == other.request_id && type == other.type && name == other.name &&
	       fingerprint == other.fingerprint;
}

void SecretResponseFrame::Serialize(Serializer &serializer) const {
	serializer.WriteProperty<uint64_t>(100, "request_id", request_id);
	serializer.WritePropertyWithDefault(101, "secrets", secrets);
	serializer.WritePropertyWithDefault(102, "error", error);
}

SecretResponseFrame SecretResponseFrame::Deserialize(Deserializer &deserializer) {
	SecretResponseFrame result;
	result.request_id = deserializer.ReadProperty<uint64_t>(100, "request_id");
	result.secrets = deserializer.ReadPropertyWithDefault<vector<SecretDesc>>(101, "secrets");
	result.error = deserializer.ReadPropertyWithDefault<string>(102, "error");
	return result;
}

bool SecretResponseFrame::operator==(const SecretResponseFrame &other) const {
	return request_id == other.request_id && secrets == other.secrets && error == other.error;
}

//===--------------------------------------------------------------------===//
// DataFrame
//===--------------------------------------------------------------------===//
void DataFrame::Serialize(Serializer &serializer) const {
	serializer.WritePropertyWithDefault<int64_t>(100, "bucket", bucket, -1);
	serializer.WriteList(101, "chunks", chunks.size(), [&](Serializer::List &list, idx_t i) {
		list.WriteObject([&](Serializer &object) { chunks[i]->Serialize(object); });
	});
}

DataFrame DataFrame::Deserialize(Deserializer &deserializer) {
	DataFrame result;
	result.bucket = deserializer.ReadPropertyWithExplicitDefault<int64_t>(100, "bucket", -1);
	deserializer.ReadList(101, "chunks", [&](Deserializer::List &list, idx_t i) {
		list.ReadObject([&](Deserializer &object) {
			auto chunk = duckdb::make_uniq<DataChunk>();
			chunk->Deserialize(object);
			result.chunks.push_back(std::move(chunk));
		});
	});
	return result;
}

//===--------------------------------------------------------------------===//
// ProgressFrame / ProfileInfoFrame
//===--------------------------------------------------------------------===//
void ProgressFrame::Serialize(Serializer &serializer) const {
	serializer.WriteProperty<idx_t>(100, "splits_done", splits_done);
	serializer.WriteProperty<idx_t>(101, "rows_scanned", rows_scanned);
	serializer.WriteProperty<idx_t>(102, "bytes_scanned", bytes_scanned);
	serializer.WritePropertyWithDefault(103, "scan_id", scan_id);
}

ProgressFrame ProgressFrame::Deserialize(Deserializer &deserializer) {
	ProgressFrame result;
	result.splits_done = deserializer.ReadProperty<idx_t>(100, "splits_done");
	result.rows_scanned = deserializer.ReadProperty<idx_t>(101, "rows_scanned");
	result.bytes_scanned = deserializer.ReadProperty<idx_t>(102, "bytes_scanned");
	result.scan_id = deserializer.ReadPropertyWithDefault<string>(103, "scan_id");
	return result;
}

bool ProgressFrame::operator==(const ProgressFrame &other) const {
	return splits_done == other.splits_done && rows_scanned == other.rows_scanned &&
	       bytes_scanned == other.bytes_scanned && scan_id == other.scan_id;
}

void ProfileInfoFrame::Serialize(Serializer &serializer) const {
	serializer.WriteProperty<int64_t>(100, "elapsed_us", elapsed_us);
	serializer.WritePropertyWithDefault(101, "counters", counters);
}

ProfileInfoFrame ProfileInfoFrame::Deserialize(Deserializer &deserializer) {
	ProfileInfoFrame result;
	result.elapsed_us = deserializer.ReadProperty<int64_t>(100, "elapsed_us");
	result.counters = deserializer.ReadPropertyWithDefault<duckdb::map<string, int64_t>>(101, "counters");
	return result;
}

bool ProfileInfoFrame::operator==(const ProfileInfoFrame &other) const {
	return elapsed_us == other.elapsed_us && counters == other.counters;
}

//===--------------------------------------------------------------------===//
// ExceptionFrame / EndOfStreamFrame
//===--------------------------------------------------------------------===//
void ExceptionFrame::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "exception_type", exception_type);
	serializer.WriteProperty(101, "message", message);
}

ExceptionFrame ExceptionFrame::Deserialize(Deserializer &deserializer) {
	ExceptionFrame result;
	result.exception_type = deserializer.ReadProperty<string>(100, "exception_type");
	result.message = deserializer.ReadProperty<string>(101, "message");
	return result;
}

bool ExceptionFrame::operator==(const ExceptionFrame &other) const {
	return exception_type == other.exception_type && message == other.message;
}

void EndOfStreamFrame::Serialize(Serializer &serializer) const {
	serializer.WriteProperty<idx_t>(100, "rows", rows);
	serializer.WritePropertyWithDefault<idx_t>(101, "exchange_rows_out", exchange_rows_out, 0);
	serializer.WritePropertyWithDefault<idx_t>(102, "exchange_rows_in", exchange_rows_in, 0);
}

EndOfStreamFrame EndOfStreamFrame::Deserialize(Deserializer &deserializer) {
	EndOfStreamFrame result;
	result.rows = deserializer.ReadProperty<idx_t>(100, "rows");
	result.exchange_rows_out = deserializer.ReadPropertyWithExplicitDefault<idx_t>(101, "exchange_rows_out", 0);
	result.exchange_rows_in = deserializer.ReadPropertyWithExplicitDefault<idx_t>(102, "exchange_rows_in", 0);
	return result;
}

bool EndOfStreamFrame::operator==(const EndOfStreamFrame &other) const {
	return rows == other.rows && exchange_rows_out == other.exchange_rows_out &&
	       exchange_rows_in == other.exchange_rows_in;
}

//===--------------------------------------------------------------------===//
// ExchangeOpenFrame
//===--------------------------------------------------------------------===//
void ExchangeOpenFrame::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "exchange_id", exchange_id);
	serializer.WriteProperty(101, "producer_id", producer_id);
	serializer.WriteProperty<idx_t>(102, "bucket", bucket);
	serializer.WriteProperty<idx_t>(103, "wait_ms", wait_ms);
}

ExchangeOpenFrame ExchangeOpenFrame::Deserialize(Deserializer &deserializer) {
	ExchangeOpenFrame result;
	result.exchange_id = deserializer.ReadProperty<string>(100, "exchange_id");
	result.producer_id = deserializer.ReadProperty<string>(101, "producer_id");
	result.bucket = deserializer.ReadProperty<idx_t>(102, "bucket");
	result.wait_ms = deserializer.ReadProperty<idx_t>(103, "wait_ms");
	return result;
}

bool ExchangeOpenFrame::operator==(const ExchangeOpenFrame &other) const {
	return exchange_id == other.exchange_id && producer_id == other.producer_id && bucket == other.bucket &&
	       wait_ms == other.wait_ms;
}

} // namespace skein
