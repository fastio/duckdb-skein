//===----------------------------------------------------------------------===//
// skein shared contracts: frame types and payloads of the node-to-node protocol
//
// This file only defines what each frame carries. Framing on the wire (length prefix, compression, checksums,
// fair write ordering) belongs to wire-codec and wire-transport.
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/split.hpp"
#include "skein/contracts/subquery.hpp"

#include "duckdb/common/types/data_chunk.hpp"

namespace skein {

//! Bumped on any incompatible change of a frame payload. Nodes with different versions refuse each other in Hello.
static constexpr uint32_t SKEIN_PROTOCOL_VERSION = 4;

//! Values are part of the wire format: never renumber, only append.
enum class FrameType : uint8_t {
	HELLO = 1,
	HELLO_ACK = 2,
	QUERY = 3,
	TASK_REQUEST = 4,
	TASK_RESPONSE = 5,
	EXTERNAL_DATA = 6, //!< v2
	DATA = 7,
	PROGRESS = 8,
	PROFILE_INFO = 9,
	EXCEPTION = 10,
	END_OF_STREAM = 11,
	CANCEL = 12,
	PING = 13,
	PONG = 14,
	SECRET_REQUEST = 15,
	SECRET_RESPONSE = 16,
	EXCHANGE_OPEN = 17,
};

const char *FrameTypeToString(FrameType type);
//! Control frames are never compressed and are written ahead of the next data frame
bool IsControlFrame(FrameType type);

//! HELLO / HELLO_ACK
struct HelloFrame {
	uint32_t protocol_version = SKEIN_PROTOCOL_VERSION;
	string duckdb_version;
	string duckdb_source_id;
	string skein_version;
	string node_id;
	//! Nonce chosen by the sender; the peer proves knowledge of skein_cluster_secret over both nonces
	string nonce;
	//! HMAC over the handshake transcript with skein_cluster_secret; empty in the first message of the exchange
	string auth_proof;

	void Serialize(duckdb::Serializer &serializer) const;
	static HelloFrame Deserialize(duckdb::Deserializer &deserializer);
	bool operator==(const HelloFrame &other) const;
};

//! worker -> initiator
struct TaskRequestFrame {
	uint64_t request_id = 0;
	string scan_id;
	idx_t count = 1;

	void Serialize(duckdb::Serializer &serializer) const;
	static TaskRequestFrame Deserialize(duckdb::Deserializer &deserializer);
	bool operator==(const TaskRequestFrame &other) const;
};

//! initiator -> worker
struct TaskResponseFrame {
	uint64_t request_id = 0;
	vector<SplitDesc> splits;
	//! No more splits for this worker
	bool exhausted = false;

	void Serialize(duckdb::Serializer &serializer) const;
	static TaskResponseFrame Deserialize(duckdb::Deserializer &deserializer);
	bool operator==(const TaskResponseFrame &other) const;
};

//! worker -> initiator: storage refused a secret the initiator sent (expired or invalid credentials)
struct SecretRequestFrame {
	uint64_t request_id = 0;
	//! Type and name of the secret, as in the SecretDesc the worker holds
	string type;
	string name;
	//! SecretFingerprint of the credentials the worker holds: tells the initiator whether its own are newer
	string fingerprint;

	void Serialize(duckdb::Serializer &serializer) const;
	static SecretRequestFrame Deserialize(duckdb::Deserializer &deserializer);
	bool operator==(const SecretRequestFrame &other) const;
};

//! initiator -> worker
struct SecretResponseFrame {
	uint64_t request_id = 0;
	//! The secret the initiator would use now: one entry, or none when it no longer has one
	vector<SecretDesc> secrets;
	//! Set when the initiator could not refresh its secret
	string error;

	void Serialize(duckdb::Serializer &serializer) const;
	static SecretResponseFrame Deserialize(duckdb::Deserializer &deserializer);
	bool operator==(const SecretResponseFrame &other) const;
};

//! worker -> initiator: one or more DataChunks of the sub-query result
struct DataFrame {
	//! Bucket number for the third aggregation stage and streaming merge (v2); -1 = none
	int64_t bucket = -1;
	vector<unique_ptr<duckdb::DataChunk>> chunks;

	void Serialize(duckdb::Serializer &serializer) const;
	static DataFrame Deserialize(duckdb::Deserializer &deserializer);
};

//! worker -> initiator, at most every 100 ms per scan and once before END_OF_STREAM: what the sub-query has read
//! of a scan so far (totals of the splits it read to their end)
struct ProgressFrame {
	idx_t splits_done = 0;
	idx_t rows_scanned = 0;
	idx_t bytes_scanned = 0;
	string scan_id;

	void Serialize(duckdb::Serializer &serializer) const;
	static ProgressFrame Deserialize(duckdb::Deserializer &deserializer);
	bool operator==(const ProgressFrame &other) const;
};

//! worker -> initiator, once at the end: counters for the execution report
struct ProfileInfoFrame {
	int64_t elapsed_us = 0;
	//! Named counters, e.g. "cache_hit_bytes", "cache_miss_bytes", "spill_bytes", "files_without_field_ids"
	duckdb::map<string, int64_t> counters;

	void Serialize(duckdb::Serializer &serializer) const;
	static ProfileInfoFrame Deserialize(duckdb::Deserializer &deserializer);
	bool operator==(const ProfileInfoFrame &other) const;
};

//! worker -> initiator
struct ExceptionFrame {
	//! DuckDB exception type name (ExceptionTypeToString), e.g. "INTERRUPT", "IO"
	string exception_type;
	string message;

	void Serialize(duckdb::Serializer &serializer) const;
	static ExceptionFrame Deserialize(duckdb::Deserializer &deserializer);
	bool operator==(const ExceptionFrame &other) const;
};

//! worker -> initiator: the sub-query finished normally
struct EndOfStreamFrame {
	idx_t rows = 0;
	//! Rows the producing stage of a shuffled sub-query put into its outbox; 0 without a shuffle
	idx_t exchange_rows_out = 0;
	//! Rows the consuming stage of a shuffled sub-query read from the producers; 0 without a shuffle
	idx_t exchange_rows_in = 0;

	void Serialize(duckdb::Serializer &serializer) const;
	static EndOfStreamFrame Deserialize(duckdb::Deserializer &deserializer);
	bool operator==(const EndOfStreamFrame &other) const;
};

//! consumer -> producer, on a connection of its own: asks for one bucket of the producer's outbox. The answer
//! is DATA frames (DataFrame::bucket set) followed by END_OF_STREAM, or EXCEPTION.
struct ExchangeOpenFrame {
	string exchange_id;
	//! The worker whose output is asked for, as ExchangeSpec::producers names it
	string producer_id;
	idx_t bucket = 0;
	//! How long to wait for the producer to register its outbox (skein_exchange_open_timeout_ms)
	idx_t wait_ms = 0;

	void Serialize(duckdb::Serializer &serializer) const;
	static ExchangeOpenFrame Deserialize(duckdb::Deserializer &deserializer);
	bool operator==(const ExchangeOpenFrame &other) const;
};

// QUERY carries a SubqueryRequest. CANCEL, PING and PONG have no payload. EXTERNAL_DATA (v2) will reuse DataFrame.

} // namespace skein
