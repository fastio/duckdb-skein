// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/contracts/subquery.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/string_util.hpp"

namespace duckdb {

using skein::ExchangeKind;
using skein::Placement;
using skein::QueryRole;

static const StringUtil::EnumStringLiteral *GetQueryRoleValues() {
	static constexpr StringUtil::EnumStringLiteral values[] {{static_cast<uint32_t>(QueryRole::INITIATOR), "INITIATOR"},
	                                                         {static_cast<uint32_t>(QueryRole::WORKER), "WORKER"}};
	return values;
}

template <>
const char *EnumUtil::ToChars<QueryRole>(QueryRole value) {
	return StringUtil::EnumToString(GetQueryRoleValues(), 2, "QueryRole", static_cast<uint32_t>(value));
}

template <>
QueryRole EnumUtil::FromString<QueryRole>(const char *value) {
	return static_cast<QueryRole>(StringUtil::StringToEnum(GetQueryRoleValues(), 2, "QueryRole", value));
}

static const StringUtil::EnumStringLiteral *GetExchangeKindValues() {
	static constexpr StringUtil::EnumStringLiteral values[] {
	    {static_cast<uint32_t>(ExchangeKind::HASH), "HASH"},
	    {static_cast<uint32_t>(ExchangeKind::BROADCAST), "BROADCAST"},
	    {static_cast<uint32_t>(ExchangeKind::GATHER), "GATHER"},
	    {static_cast<uint32_t>(ExchangeKind::FORWARD), "FORWARD"},
	    {static_cast<uint32_t>(ExchangeKind::ROUND_ROBIN), "ROUND_ROBIN"}};
	return values;
}

template <>
const char *EnumUtil::ToChars<ExchangeKind>(ExchangeKind value) {
	return StringUtil::EnumToString(GetExchangeKindValues(), 5, "ExchangeKind", static_cast<uint32_t>(value));
}

template <>
ExchangeKind EnumUtil::FromString<ExchangeKind>(const char *value) {
	return static_cast<ExchangeKind>(StringUtil::StringToEnum(GetExchangeKindValues(), 5, "ExchangeKind", value));
}

static const StringUtil::EnumStringLiteral *GetPlacementValues() {
	static constexpr StringUtil::EnumStringLiteral values[] {
	    {static_cast<uint32_t>(Placement::SOURCE), "SOURCE"},
	    {static_cast<uint32_t>(Placement::FIXED), "FIXED"},
	    {static_cast<uint32_t>(Placement::SINGLE), "SINGLE"},
	    {static_cast<uint32_t>(Placement::INITIATOR), "INITIATOR"}};
	return values;
}

template <>
const char *EnumUtil::ToChars<Placement>(Placement value) {
	return StringUtil::EnumToString(GetPlacementValues(), 4, "Placement", static_cast<uint32_t>(value));
}

template <>
Placement EnumUtil::FromString<Placement>(const char *value) {
	return static_cast<Placement>(StringUtil::StringToEnum(GetPlacementValues(), 4, "Placement", value));
}

} // namespace duckdb

namespace skein {

//! Reads an enum property, and refuses a value the enum does not have up to `last` (its values run from 0 to it): a
//! request that is corrupt, or of a build whose enums differ, is not decoded into what no code expects
template <class T>
static T ReadEnumProperty(duckdb::Deserializer &deserializer, const duckdb::field_id_t field_id, const char *tag,
                          T last) {
	auto value = deserializer.ReadProperty<T>(field_id, tag);
	if (static_cast<uint32_t>(value) > static_cast<uint32_t>(last)) {
		throw duckdb::SerializationException("skein: property \"%s\" has the value %d, which its enum does not have",
		                                     tag, static_cast<int32_t>(value));
	}
	return value;
}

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
// ExchangeProducer / OrderSpec / ExchangeSpec / StageSpec / StageGraph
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

void OrderSpec::Serialize(Serializer &serializer) const {
	serializer.WriteProperty<idx_t>(100, "column", column);
	serializer.WriteProperty(101, "type", type);
	serializer.WriteProperty(102, "null_order", null_order);
}

OrderSpec OrderSpec::Deserialize(Deserializer &deserializer) {
	OrderSpec result;
	result.column = deserializer.ReadProperty<idx_t>(100, "column");
	result.type = ReadEnumProperty(deserializer, 101, "type", duckdb::OrderType::DESCENDING);
	result.null_order = ReadEnumProperty(deserializer, 102, "null_order", duckdb::OrderByNullType::NULLS_LAST);
	return result;
}

bool OrderSpec::operator==(const OrderSpec &other) const {
	return column == other.column && type == other.type && null_order == other.null_order;
}

void ExchangeSpec::Serialize(Serializer &serializer) const {
	serializer.WriteProperty<idx_t>(100, "id", id);
	serializer.WriteProperty(101, "kind", kind);
	serializer.WriteProperty<idx_t>(102, "producer", producer);
	serializer.WriteProperty<idx_t>(103, "consumer", consumer);
	serializer.WritePropertyWithDefault(104, "keys", keys);
	serializer.WritePropertyWithDefault(105, "order", order);
	serializer.WritePropertyWithDefault<idx_t>(106, "limit", limit, 0);
	serializer.WritePropertyWithDefault<idx_t>(107, "offset", offset, 0);
	serializer.WritePropertyWithDefault<idx_t>(108, "max_bytes", max_bytes, 0);
	serializer.WritePropertyWithDefault<bool>(109, "by_bucket", by_bucket, false);
}

ExchangeSpec ExchangeSpec::Deserialize(Deserializer &deserializer) {
	ExchangeSpec result;
	result.id = deserializer.ReadProperty<idx_t>(100, "id");
	result.kind = ReadEnumProperty(deserializer, 101, "kind", ExchangeKind::ROUND_ROBIN);
	result.producer = deserializer.ReadProperty<idx_t>(102, "producer");
	result.consumer = deserializer.ReadProperty<idx_t>(103, "consumer");
	result.keys = deserializer.ReadPropertyWithDefault<vector<idx_t>>(104, "keys");
	result.order = deserializer.ReadPropertyWithDefault<vector<OrderSpec>>(105, "order");
	result.limit = deserializer.ReadPropertyWithExplicitDefault<idx_t>(106, "limit", 0);
	result.offset = deserializer.ReadPropertyWithExplicitDefault<idx_t>(107, "offset", 0);
	result.max_bytes = deserializer.ReadPropertyWithExplicitDefault<idx_t>(108, "max_bytes", 0);
	result.by_bucket = deserializer.ReadPropertyWithExplicitDefault<bool>(109, "by_bucket", false);
	return result;
}

bool ExchangeSpec::operator==(const ExchangeSpec &other) const {
	return id == other.id && kind == other.kind && producer == other.producer && consumer == other.consumer &&
	       keys == other.keys && order == other.order && limit == other.limit && offset == other.offset &&
	       max_bytes == other.max_bytes && by_bucket == other.by_bucket;
}

void TopNFilterSpec::Serialize(Serializer &serializer) const {
	serializer.WriteProperty<idx_t>(100, "scan_table_index", scan_table_index);
	serializer.WriteProperty<idx_t>(101, "scan_position", scan_position);
	serializer.WriteProperty(102, "type", type);
	serializer.WriteProperty<bool>(103, "descending", descending);
	serializer.WriteProperty<bool>(104, "nulls_first", nulls_first);
	serializer.WriteProperty<bool>(105, "single_key", single_key);
}

TopNFilterSpec TopNFilterSpec::Deserialize(Deserializer &deserializer) {
	TopNFilterSpec result;
	result.scan_table_index = deserializer.ReadProperty<idx_t>(100, "scan_table_index");
	result.scan_position = deserializer.ReadProperty<idx_t>(101, "scan_position");
	result.type = deserializer.ReadProperty<LogicalType>(102, "type");
	result.descending = deserializer.ReadProperty<bool>(103, "descending");
	result.nulls_first = deserializer.ReadProperty<bool>(104, "nulls_first");
	result.single_key = deserializer.ReadProperty<bool>(105, "single_key");
	return result;
}

bool TopNFilterSpec::operator==(const TopNFilterSpec &other) const {
	return scan_table_index == other.scan_table_index && scan_position == other.scan_position && type == other.type &&
	       descending == other.descending && nulls_first == other.nulls_first && single_key == other.single_key;
}

void StageSpec::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "plan", plan);
	serializer.WritePropertyWithDefault(101, "plan_text", plan_text);
	serializer.WriteProperty(102, "output_types", output_types);
	serializer.WriteProperty(103, "placement", placement);
	serializer.WriteProperty<idx_t>(104, "task_count", task_count);
	serializer.WritePropertyWithDefault(105, "inputs", inputs);
	serializer.WritePropertyWithDefault(106, "outputs", outputs);
	serializer.WritePropertyWithDefault<idx_t>(107, "node", node, 0);
	serializer.WritePropertyWithDefault(108, "start_after", start_after);
	// (109 was max_threads, 110 and 111 were has_topn and topn)
	serializer.WriteProperty(112, "topn", topn);
}

StageSpec StageSpec::Deserialize(Deserializer &deserializer) {
	StageSpec result;
	result.plan = deserializer.ReadProperty<string>(100, "plan");
	result.plan_text = deserializer.ReadPropertyWithDefault<string>(101, "plan_text");
	result.output_types = deserializer.ReadProperty<vector<LogicalType>>(102, "output_types");
	result.placement = ReadEnumProperty(deserializer, 103, "placement", Placement::INITIATOR);
	result.task_count = deserializer.ReadProperty<idx_t>(104, "task_count");
	result.inputs = deserializer.ReadPropertyWithDefault<vector<idx_t>>(105, "inputs");
	result.outputs = deserializer.ReadPropertyWithDefault<vector<idx_t>>(106, "outputs");
	result.node = deserializer.ReadPropertyWithExplicitDefault<idx_t>(107, "node", 0);
	result.start_after = deserializer.ReadPropertyWithDefault<vector<idx_t>>(108, "start_after");
	result.topn = deserializer.ReadProperty<duckdb::optional<TopNFilterSpec>>(112, "topn");
	return result;
}

bool StageSpec::operator==(const StageSpec &other) const {
	return plan == other.plan && plan_text == other.plan_text && output_types == other.output_types &&
	       placement == other.placement && task_count == other.task_count && inputs == other.inputs &&
	       outputs == other.outputs && node == other.node && start_after == other.start_after && topn == other.topn;
}

void RuntimeFilterSpec::Serialize(Serializer &serializer) const {
	serializer.WriteProperty<idx_t>(100, "id", id);
	serializer.WriteProperty<idx_t>(101, "exchange", exchange);
	serializer.WriteProperty(102, "columns", columns);
	serializer.WriteProperty<idx_t>(103, "stage", stage);
	serializer.WriteProperty<idx_t>(104, "scan_table_index", scan_table_index);
	serializer.WriteProperty(105, "scan_columns", scan_columns);
	serializer.WriteProperty(106, "scan_positions", scan_positions);
	serializer.WritePropertyWithDefault<idx_t>(107, "bloom_bytes", bloom_bytes, 0);
	serializer.WritePropertyWithDefault<bool>(108, "bloom_over_limit", bloom_over_limit, false);
}

RuntimeFilterSpec RuntimeFilterSpec::Deserialize(Deserializer &deserializer) {
	RuntimeFilterSpec result;
	result.id = deserializer.ReadProperty<idx_t>(100, "id");
	result.exchange = deserializer.ReadProperty<idx_t>(101, "exchange");
	result.columns = deserializer.ReadProperty<vector<idx_t>>(102, "columns");
	result.stage = deserializer.ReadProperty<idx_t>(103, "stage");
	result.scan_table_index = deserializer.ReadProperty<idx_t>(104, "scan_table_index");
	result.scan_columns = deserializer.ReadProperty<vector<duckdb::ColumnIndex>>(105, "scan_columns");
	result.scan_positions = deserializer.ReadProperty<vector<idx_t>>(106, "scan_positions");
	result.bloom_bytes = deserializer.ReadPropertyWithExplicitDefault<idx_t>(107, "bloom_bytes", 0);
	result.bloom_over_limit = deserializer.ReadPropertyWithExplicitDefault<bool>(108, "bloom_over_limit", false);
	return result;
}

bool RuntimeFilterSpec::operator==(const RuntimeFilterSpec &other) const {
	return id == other.id && exchange == other.exchange && columns == other.columns && stage == other.stage &&
	       scan_table_index == other.scan_table_index && scan_columns == other.scan_columns &&
	       scan_positions == other.scan_positions && bloom_bytes == other.bloom_bytes &&
	       bloom_over_limit == other.bloom_over_limit;
}

void StageGraph::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "graph_id", graph_id);
	serializer.WriteProperty(101, "worker_id", worker_id);
	serializer.WriteProperty<int64_t>(102, "task", task);
	serializer.WriteProperty(103, "nodes", nodes);
	serializer.WriteProperty(104, "stages", stages);
	serializer.WriteProperty(105, "exchanges", exchanges);
	serializer.WritePropertyWithDefault(106, "join_filters", join_filters, false);
	serializer.WritePropertyWithDefault(107, "filters", filters);
	serializer.WritePropertyWithDefault<idx_t>(108, "filter_wait_ms", filter_wait_ms, 0);
}

duckdb::unique_ptr<StageGraph> StageGraph::Deserialize(Deserializer &deserializer) {
	auto result = duckdb::make_uniq<StageGraph>();
	result->graph_id = deserializer.ReadProperty<string>(100, "graph_id");
	result->worker_id = deserializer.ReadProperty<string>(101, "worker_id");
	result->task = deserializer.ReadProperty<int64_t>(102, "task");
	result->nodes = deserializer.ReadProperty<vector<ExchangeProducer>>(103, "nodes");
	result->stages = deserializer.ReadProperty<vector<StageSpec>>(104, "stages");
	result->exchanges = deserializer.ReadProperty<vector<ExchangeSpec>>(105, "exchanges");
	result->join_filters = deserializer.ReadPropertyWithExplicitDefault<bool>(106, "join_filters", false);
	result->filters = deserializer.ReadPropertyWithDefault<vector<RuntimeFilterSpec>>(107, "filters");
	result->filter_wait_ms = deserializer.ReadPropertyWithExplicitDefault<idx_t>(108, "filter_wait_ms", 0);
	return result;
}

bool StageGraph::operator==(const StageGraph &other) const {
	return graph_id == other.graph_id && worker_id == other.worker_id && task == other.task && nodes == other.nodes &&
	       stages == other.stages && exchanges == other.exchanges && join_filters == other.join_filters &&
	       filters == other.filters && filter_wait_ms == other.filter_wait_ms;
}

//===--------------------------------------------------------------------===//
// SubqueryRequest
//===--------------------------------------------------------------------===//
string SubqueryRequest::ToString() const {
	string result = "sub-query " + query_id + " of " + initial_query_id + " (" + std::to_string(settings.size()) +
	                " settings, " + std::to_string(extensions.size()) + " extensions, " +
	                std::to_string(secrets.size()) + " secrets, plan " + std::to_string(plan.size()) + " bytes, " +
	                std::to_string(output_types.size()) + " output columns";
	if (graph) {
		result += ", graph " + graph->graph_id + " task " + std::to_string(graph->task) + " of " +
		          std::to_string(graph->nodes.size()) + ", " + std::to_string(graph->stages.size()) + " stages";
	}
	return result + ")";
}

void SubqueryRequest::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "query_id", query_id);
	serializer.WriteProperty(101, "initial_query_id", initial_query_id);
	serializer.WriteProperty(102, "role", role);
	serializer.WritePropertyWithDefault<int64_t>(103, "deadline_us", deadline_us, 0);
	serializer.WritePropertyWithDefault(104, "settings", settings);
	serializer.WritePropertyWithDefault(105, "global_settings", global_settings);
	serializer.WritePropertyWithDefault(106, "extensions", extensions);
	serializer.WritePropertyWithDefault(107, "secrets", secrets);
	serializer.WriteProperty(108, "plan", plan);
	serializer.WritePropertyWithDefault(109, "plan_text", plan_text);
	serializer.WriteProperty(110, "output_types", output_types);
	serializer.WritePropertyWithDefault(111, "test_expire_secrets", test_expire_secrets, false);
	serializer.WritePropertyWithDefault<uint32_t>(113, "protocol_version", protocol_version, 0);
	serializer.WritePropertyWithDefault(114, "duckdb_source_id", duckdb_source_id);
	serializer.WritePropertyWithDefault(115, "skein_version", skein_version);
	serializer.WritePropertyWithDefault(116, "reply_address", reply_address);
	serializer.WritePropertyWithDefault<idx_t>(117, "gather_senders", gather_senders, 0);
	serializer.WritePropertyWithDefault<idx_t>(118, "gather_buffer_bytes", gather_buffer_bytes, 0);
	serializer.WritePropertyWithDefault(119, "graph", graph);
	serializer.WritePropertyWithDefault(120, "output_order", output_order);
}

SubqueryRequest SubqueryRequest::Deserialize(Deserializer &deserializer) {
	SubqueryRequest result;
	result.query_id = deserializer.ReadProperty<string>(100, "query_id");
	result.initial_query_id = deserializer.ReadProperty<string>(101, "initial_query_id");
	result.role = ReadEnumProperty(deserializer, 102, "role", QueryRole::WORKER);
	result.deadline_us = deserializer.ReadPropertyWithExplicitDefault<int64_t>(103, "deadline_us", 0);
	result.settings = deserializer.ReadPropertyWithDefault<duckdb::map<string, Value>>(104, "settings");
	result.global_settings = deserializer.ReadPropertyWithDefault<duckdb::map<string, Value>>(105, "global_settings");
	result.extensions = deserializer.ReadPropertyWithDefault<vector<ExtensionRef>>(106, "extensions");
	result.secrets = deserializer.ReadPropertyWithDefault<vector<SecretDesc>>(107, "secrets");
	result.plan = deserializer.ReadProperty<string>(108, "plan");
	result.plan_text = deserializer.ReadPropertyWithDefault<string>(109, "plan_text");
	result.output_types = deserializer.ReadProperty<vector<LogicalType>>(110, "output_types");
	result.test_expire_secrets = deserializer.ReadPropertyWithExplicitDefault<bool>(111, "test_expire_secrets", false);
	result.protocol_version = deserializer.ReadPropertyWithExplicitDefault<uint32_t>(113, "protocol_version", 0);
	result.duckdb_source_id = deserializer.ReadPropertyWithDefault<string>(114, "duckdb_source_id");
	result.skein_version = deserializer.ReadPropertyWithDefault<string>(115, "skein_version");
	result.reply_address = deserializer.ReadPropertyWithDefault<string>(116, "reply_address");
	result.gather_senders = deserializer.ReadPropertyWithExplicitDefault<idx_t>(117, "gather_senders", 0);
	result.gather_buffer_bytes = deserializer.ReadPropertyWithExplicitDefault<idx_t>(118, "gather_buffer_bytes", 0);
	result.graph = deserializer.ReadPropertyWithDefault<duckdb::unique_ptr<StageGraph>>(119, "graph");
	result.output_order = deserializer.ReadPropertyWithDefault<vector<OrderSpec>>(120, "output_order");
	return result;
}

bool SubqueryRequest::operator==(const SubqueryRequest &other) const {
	return query_id == other.query_id && initial_query_id == other.initial_query_id && role == other.role &&
	       deadline_us == other.deadline_us && SameSettings(settings, other.settings) &&
	       SameSettings(global_settings, other.global_settings) && extensions == other.extensions &&
	       secrets == other.secrets && plan == other.plan && plan_text == other.plan_text &&
	       output_types == other.output_types && test_expire_secrets == other.test_expire_secrets &&
	       protocol_version == other.protocol_version && duckdb_source_id == other.duckdb_source_id &&
	       skein_version == other.skein_version && reply_address == other.reply_address &&
	       gather_senders == other.gather_senders && gather_buffer_bytes == other.gather_buffer_bytes &&
	       output_order == other.output_order &&
	       (graph && other.graph ? *graph == *other.graph : !graph && !other.graph);
}

} // namespace skein
