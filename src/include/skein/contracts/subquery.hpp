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

struct SubqueryRequest {
	//! This sub-query, e.g. "q-20261106-7f3a/n3"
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
	//! The deserialized plan must produce exactly these types, or the worker answers with Exception
	vector<duckdb::LogicalType> output_types;

	//! Short description for logs; leaves out secrets and the plan bytes
	string ToString() const;

	void Serialize(duckdb::Serializer &serializer) const;
	static SubqueryRequest Deserialize(duckdb::Deserializer &deserializer);
	bool operator==(const SubqueryRequest &other) const;
};

} // namespace skein
