#include "skein/contracts/subquery.hpp"

#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"

namespace skein {

using duckdb::Deserializer;
using duckdb::LogicalType;
using duckdb::Serializer;
using duckdb::Value;

static bool SameSettings(const duckdb::map<string, Value> &a, const duckdb::map<string, Value> &b) {
	if (a.size() != b.size()) {
		return false;
	}
	for (auto ia = a.begin(), ib = b.begin(); ia != a.end(); ++ia, ++ib) {
		if (ia->first != ib->first || ia->second.type() != ib->second.type() ||
		    !Value::NotDistinctFrom(ia->second, ib->second)) {
			return false;
		}
	}
	return true;
}

//===--------------------------------------------------------------------===//
// ExtensionRef
//===--------------------------------------------------------------------===//
void ExtensionRef::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "name", name);
	serializer.WriteProperty(101, "version", version);
}

ExtensionRef ExtensionRef::Deserialize(Deserializer &deserializer) {
	ExtensionRef result;
	result.name = deserializer.ReadProperty<string>(100, "name");
	result.version = deserializer.ReadProperty<string>(101, "version");
	return result;
}

bool ExtensionRef::operator==(const ExtensionRef &other) const {
	return name == other.name && version == other.version;
}

//===--------------------------------------------------------------------===//
// SecretDesc
//===--------------------------------------------------------------------===//
void SecretDesc::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "type", type);
	serializer.WriteProperty(101, "scopes", scopes);
	serializer.WriteProperty(102, "options", options);
	serializer.WritePropertyWithDefault(103, "provider", provider);
	serializer.WritePropertyWithDefault(104, "name", name);
	serializer.WritePropertyWithDefault(105, "redact_keys", redact_keys);
}

SecretDesc SecretDesc::Deserialize(Deserializer &deserializer) {
	SecretDesc result;
	result.type = deserializer.ReadProperty<string>(100, "type");
	result.scopes = deserializer.ReadProperty<vector<string>>(101, "scopes");
	result.options = deserializer.ReadProperty<duckdb::map<string, Value>>(102, "options");
	result.provider = deserializer.ReadPropertyWithDefault<string>(103, "provider");
	result.name = deserializer.ReadPropertyWithDefault<string>(104, "name");
	result.redact_keys = deserializer.ReadPropertyWithDefault<vector<string>>(105, "redact_keys");
	return result;
}

bool SecretDesc::operator==(const SecretDesc &other) const {
	return type == other.type && provider == other.provider && name == other.name && scopes == other.scopes &&
	       redact_keys == other.redact_keys && SameSettings(options, other.options);
}

//===--------------------------------------------------------------------===//
// ExchangeProducer / StageSpec / ExchangePlan
//===--------------------------------------------------------------------===//
void ExchangeProducer::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "worker_id", worker_id);
	serializer.WritePropertyWithDefault(101, "address", address);
}

ExchangeProducer ExchangeProducer::Deserialize(Deserializer &deserializer) {
	ExchangeProducer result;
	result.worker_id = deserializer.ReadProperty<string>(100, "worker_id");
	result.address = deserializer.ReadPropertyWithDefault<string>(101, "address");
	return result;
}

bool ExchangeProducer::operator==(const ExchangeProducer &other) const {
	return worker_id == other.worker_id && address == other.address;
}

void StageSpec::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "plan", plan);
	serializer.WritePropertyWithDefault(101, "plan_text", plan_text);
	serializer.WriteProperty(102, "output_types", output_types);
	serializer.WritePropertyWithDefault(103, "inputs", inputs);
	serializer.WritePropertyWithDefault(104, "hash_keys", hash_keys);
}

StageSpec StageSpec::Deserialize(Deserializer &deserializer) {
	StageSpec result;
	result.plan = deserializer.ReadProperty<string>(100, "plan");
	result.plan_text = deserializer.ReadPropertyWithDefault<string>(101, "plan_text");
	result.output_types = deserializer.ReadProperty<vector<LogicalType>>(102, "output_types");
	result.inputs = deserializer.ReadPropertyWithDefault<vector<idx_t>>(103, "inputs");
	result.hash_keys = deserializer.ReadPropertyWithDefault<vector<idx_t>>(104, "hash_keys");
	return result;
}

bool StageSpec::operator==(const StageSpec &other) const {
	return plan == other.plan && plan_text == other.plan_text && output_types == other.output_types &&
	       inputs == other.inputs && hash_keys == other.hash_keys;
}

void ExchangePlan::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "exchange_id", exchange_id);
	serializer.WriteProperty(101, "worker_id", worker_id);
	serializer.WriteProperty<idx_t>(102, "bucket_count", bucket_count);
	serializer.WriteProperty<int64_t>(103, "bucket", bucket);
	serializer.WriteProperty(104, "producers", producers);
	serializer.WriteProperty(105, "stages", stages);
}

duckdb::unique_ptr<ExchangePlan> ExchangePlan::Deserialize(Deserializer &deserializer) {
	auto result = duckdb::make_uniq<ExchangePlan>();
	result->exchange_id = deserializer.ReadProperty<string>(100, "exchange_id");
	result->worker_id = deserializer.ReadProperty<string>(101, "worker_id");
	result->bucket_count = deserializer.ReadProperty<idx_t>(102, "bucket_count");
	result->bucket = deserializer.ReadProperty<int64_t>(103, "bucket");
	result->producers = deserializer.ReadProperty<vector<ExchangeProducer>>(104, "producers");
	result->stages = deserializer.ReadProperty<vector<StageSpec>>(105, "stages");
	return result;
}

bool ExchangePlan::operator==(const ExchangePlan &other) const {
	return exchange_id == other.exchange_id && worker_id == other.worker_id && bucket_count == other.bucket_count &&
	       bucket == other.bucket && producers == other.producers && stages == other.stages;
}

//===--------------------------------------------------------------------===//
// SubqueryRequest
//===--------------------------------------------------------------------===//
string SubqueryRequest::ToString() const {
	string result = "sub-query " + query_id + " of " + initial_query_id + " (" + std::to_string(settings.size()) +
	                " settings, " + std::to_string(extensions.size()) + " extensions, " +
	                std::to_string(secrets.size()) + " secrets, plan " + std::to_string(plan.size()) + " bytes, " +
	                std::to_string(output_types.size()) + " output columns";
	if (exchange) {
		result += ", exchange " + exchange->exchange_id + " bucket " + std::to_string(exchange->bucket) + " of " +
		          std::to_string(exchange->bucket_count) + ", " + std::to_string(exchange->stages.size()) + " stages";
	}
	return result + ")";
}

void SubqueryRequest::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "query_id", query_id);
	serializer.WriteProperty(101, "initial_query_id", initial_query_id);
	serializer.WriteProperty<uint8_t>(102, "role", static_cast<uint8_t>(role));
	serializer.WritePropertyWithDefault<int64_t>(103, "deadline_us", deadline_us, 0);
	serializer.WritePropertyWithDefault(104, "settings", settings);
	serializer.WritePropertyWithDefault(105, "global_settings", global_settings);
	serializer.WritePropertyWithDefault(106, "extensions", extensions);
	serializer.WritePropertyWithDefault(107, "secrets", secrets);
	serializer.WriteProperty(108, "plan", plan);
	serializer.WritePropertyWithDefault(109, "plan_text", plan_text);
	serializer.WriteProperty(110, "output_types", output_types);
	serializer.WritePropertyWithDefault(111, "test_expire_secrets", test_expire_secrets, false);
	serializer.WritePropertyWithDefault(112, "exchange", exchange);
	serializer.WritePropertyWithDefault<uint32_t>(113, "protocol_version", protocol_version, 0);
	serializer.WritePropertyWithDefault(114, "duckdb_source_id", duckdb_source_id);
	serializer.WritePropertyWithDefault(115, "skein_version", skein_version);
	serializer.WritePropertyWithDefault(116, "reply_address", reply_address);
	serializer.WritePropertyWithDefault<idx_t>(117, "gather_senders", gather_senders, 0);
	serializer.WritePropertyWithDefault<idx_t>(118, "gather_buffer_bytes", gather_buffer_bytes, 0);
}

SubqueryRequest SubqueryRequest::Deserialize(Deserializer &deserializer) {
	SubqueryRequest result;
	result.query_id = deserializer.ReadProperty<string>(100, "query_id");
	result.initial_query_id = deserializer.ReadProperty<string>(101, "initial_query_id");
	result.role = static_cast<QueryRole>(deserializer.ReadProperty<uint8_t>(102, "role"));
	result.deadline_us = deserializer.ReadPropertyWithExplicitDefault<int64_t>(103, "deadline_us", 0);
	result.settings = deserializer.ReadPropertyWithDefault<duckdb::map<string, Value>>(104, "settings");
	result.global_settings = deserializer.ReadPropertyWithDefault<duckdb::map<string, Value>>(105, "global_settings");
	result.extensions = deserializer.ReadPropertyWithDefault<vector<ExtensionRef>>(106, "extensions");
	result.secrets = deserializer.ReadPropertyWithDefault<vector<SecretDesc>>(107, "secrets");
	result.plan = deserializer.ReadProperty<string>(108, "plan");
	result.plan_text = deserializer.ReadPropertyWithDefault<string>(109, "plan_text");
	result.output_types = deserializer.ReadProperty<vector<LogicalType>>(110, "output_types");
	result.test_expire_secrets = deserializer.ReadPropertyWithExplicitDefault<bool>(111, "test_expire_secrets", false);
	result.exchange = deserializer.ReadPropertyWithDefault<duckdb::unique_ptr<ExchangePlan>>(112, "exchange");
	result.protocol_version = deserializer.ReadPropertyWithExplicitDefault<uint32_t>(113, "protocol_version", 0);
	result.duckdb_source_id = deserializer.ReadPropertyWithDefault<string>(114, "duckdb_source_id");
	result.skein_version = deserializer.ReadPropertyWithDefault<string>(115, "skein_version");
	result.reply_address = deserializer.ReadPropertyWithDefault<string>(116, "reply_address");
	result.gather_senders = deserializer.ReadPropertyWithExplicitDefault<idx_t>(117, "gather_senders", 0);
	result.gather_buffer_bytes = deserializer.ReadPropertyWithExplicitDefault<idx_t>(118, "gather_buffer_bytes", 0);
	return result;
}

bool SubqueryRequest::operator==(const SubqueryRequest &other) const {
	return query_id == other.query_id && initial_query_id == other.initial_query_id && role == other.role &&
	       deadline_us == other.deadline_us && SameSettings(settings, other.settings) &&
	       SameSettings(global_settings, other.global_settings) && extensions == other.extensions &&
	       secrets == other.secrets && plan == other.plan && plan_text == other.plan_text &&
	       output_types == other.output_types && test_expire_secrets == other.test_expire_secrets &&
	       (exchange && other.exchange ? *exchange == *other.exchange : !exchange && !other.exchange) &&
	       protocol_version == other.protocol_version && duckdb_source_id == other.duckdb_source_id &&
	       skein_version == other.skein_version && reply_address == other.reply_address &&
	       gather_senders == other.gather_senders && gather_buffer_bytes == other.gather_buffer_bytes;
}

} // namespace skein
