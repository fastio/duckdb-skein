//===----------------------------------------------------------------------===//
// skein shared contracts: SubqueryRequest, the payload of the Query frame
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/split.hpp"

#include "duckdb/common/types.hpp"

namespace skein {

enum class QueryRole : uint8_t {
	INITIATOR = 0,
	//! Written to the session's skein_role on the worker; prevents recursive distribution
	WORKER = 1,
};

struct ExtensionRef {
	string name;
	string version;

	void Serialize(duckdb::Serializer &serializer) const;
	static ExtensionRef Deserialize(duckdb::Deserializer &deserializer);
	bool operator==(const ExtensionRef &other) const;
};

//! A secret of the initiator that applies to the table a sub-query reads: configured by the user or issued by the
//! catalog. Sensitive: the worker registers it for the transaction of the sub-query only; it never appears in SQL
//! text, logs or profiles.
struct SecretDesc {
	//! Secret type, e.g. "s3"
	string type;
	string provider;
	string name;
	//! Path prefixes the secret applies to
	vector<string> scopes;
	//! Names of the options that are redacted when the secret is displayed
	vector<string> redact_keys;
	//! Secret parameters (key_id, secret, session_token, region, endpoint, ...)
	duckdb::map<string, duckdb::Value> options;

	void Serialize(duckdb::Serializer &serializer) const;
	static SecretDesc Deserialize(duckdb::Deserializer &deserializer);
	bool operator==(const SecretDesc &other) const;
};

struct ExchangeProducer {
	//! The name the worker runs under: a node id, or local-<n> for a worker in the initiator's process
	string worker_id;
	//! host:port of the brpc server of its node, where the receiver of the bucket it finishes takes rows; empty for
	//! a worker in the initiator's process when that process does not listen
	string address;

	void Serialize(duckdb::Serializer &serializer) const;
	static ExchangeProducer Deserialize(duckdb::Deserializer &deserializer);
	bool operator==(const ExchangeProducer &other) const;
};

//! Present when the sub-query is one side of a shuffle: `plan` is then the producing stage
struct ExchangeSpec {
	//! Unique across initiators (a UUID per execution of the scan)
	string exchange_id;
	//! This worker's own entry in `producers`
	string worker_id;
	//! The leading columns of the producing stage's output that decide the bucket of a row
	idx_t key_count = 0;
	idx_t bucket_count = 1;
	//! The bucket this worker reads from every producer and finishes; -1: it only produces
	int64_t bucket = -1;
	//! Every worker of the scan; bucket b is finished by producers[b]
	vector<ExchangeProducer> producers;
	//! What the producing stage returns: the columns of skein_exchange_scan
	vector<duckdb::LogicalType> stage_types;
	//! The consuming stage, serialized like `plan`; it returns SubqueryRequest::output_types
	string final_plan;
	string final_plan_text;

	void Serialize(duckdb::Serializer &serializer) const;
	//! Returns a pointer so that SubqueryRequest can read it as an optional property
	static duckdb::unique_ptr<ExchangeSpec> Deserialize(duckdb::Deserializer &deserializer);
	bool operator==(const ExchangeSpec &other) const;
};

struct SubqueryRequest {
	//! The scan the sub-query is part of (a UUID): the initiator's receiver and its split requests go by it
	string query_id;
	//! The user's query; cancellation and log correlation use it
	string initial_query_id;
	QueryRole role = QueryRole::WORKER;
	//! Worker-side timeout for orphan cleanup, microseconds since epoch (UTC); 0 = none
	int64_t deadline_us = 0;
	//! All session-level settings of the initiator minus the excluded ones; applied before execution
	duckdb::map<string, duckdb::Value> settings;
	//! Global settings that affect results; the worker compares them and refuses to run on mismatch
	duckdb::map<string, duckdb::Value> global_settings;
	//! Extensions loaded on the initiator; loaded on the worker before the plan is deserialized
	vector<ExtensionRef> extensions;
	vector<SecretDesc> secrets;
	//! Testing: the worker registers the secrets with credentials storage refuses, as if they had expired
	bool test_expire_secrets = false;
	//! The worker sub-plan serialized with BinarySerializer (plan-codec)
	string plan;
	//! EXPLAIN text of the sub-plan; logs and execution reports only
	string plan_text;
	//! The deserialized plan must produce exactly these types, or the worker answers with Exception. With an
	//! exchange these are the types of the consuming stage: what the sub-query returns to the initiator.
	vector<duckdb::LogicalType> output_types;
	//! Set when the sub-query is one side of a shuffle; not written when absent
	duckdb::unique_ptr<ExchangeSpec> exchange;
	//! The build of the initiator; a worker runs no sub-query of another build
	uint32_t protocol_version = 0;
	string duckdb_source_id;
	string skein_version;
	//! host:port of the initiator's brpc server: where the rows go and the splits and secrets are asked for
	string reply_address;
	//! Remote workers that send rows to the initiator's gather receiver; 0: not told
	idx_t gather_senders = 0;
	//! The limit of that receiver (skein_gather_buffer_bytes); 0: not told
	idx_t gather_buffer_bytes = 0;

	//! Short description for logs; leaves out secrets and the plan bytes of both stages
	string ToString() const;

	void Serialize(duckdb::Serializer &serializer) const;
	static SubqueryRequest Deserialize(duckdb::Deserializer &deserializer);
	bool operator==(const SubqueryRequest &other) const;
};

} // namespace skein
