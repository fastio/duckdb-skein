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
// SubqueryRequest
//===--------------------------------------------------------------------===//
string SubqueryRequest::ToString() const {
	return "sub-query " + query_id + " of " + initial_query_id + " (" + std::to_string(settings.size()) +
	       " settings, " + std::to_string(extensions.size()) + " extensions, " + std::to_string(secrets.size()) +
	       " secrets, plan " + std::to_string(plan.size()) + " bytes, " + std::to_string(output_types.size()) +
	       " output columns)";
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
	return result;
}

bool SubqueryRequest::operator==(const SubqueryRequest &other) const {
	return query_id == other.query_id && initial_query_id == other.initial_query_id && role == other.role &&
	       deadline_us == other.deadline_us && SameSettings(settings, other.settings) &&
	       SameSettings(global_settings, other.global_settings) && extensions == other.extensions &&
	       secrets == other.secrets && plan == other.plan && plan_text == other.plan_text &&
	       output_types == other.output_types && test_expire_secrets == other.test_expire_secrets;
}

} // namespace skein
