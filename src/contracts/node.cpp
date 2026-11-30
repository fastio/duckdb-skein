// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/contracts/node.hpp"

#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"

namespace skein {

using duckdb::Deserializer;
using duckdb::Serializer;

void NodeInfo::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "node_id", node_id);
	serializer.WriteProperty(101, "skein_addr", skein_addr);
	serializer.WriteProperty(102, "duckdb_version", duckdb_version);
	serializer.WriteProperty(103, "duckdb_source_id", duckdb_source_id);
	serializer.WriteProperty(104, "skein_version", skein_version);
	serializer.WritePropertyWithDefault<idx_t>(105, "load", load, 0);
}

NodeInfo NodeInfo::Deserialize(Deserializer &deserializer) {
	NodeInfo result;
	result.node_id = deserializer.ReadProperty<string>(100, "node_id");
	result.skein_addr = deserializer.ReadProperty<string>(101, "skein_addr");
	result.duckdb_version = deserializer.ReadProperty<string>(102, "duckdb_version");
	result.duckdb_source_id = deserializer.ReadProperty<string>(103, "duckdb_source_id");
	result.skein_version = deserializer.ReadProperty<string>(104, "skein_version");
	result.load = deserializer.ReadPropertyWithExplicitDefault<idx_t>(105, "load", 0);
	return result;
}

bool NodeInfo::operator==(const NodeInfo &other) const {
	return node_id == other.node_id && skein_addr == other.skein_addr && duckdb_version == other.duckdb_version &&
	       duckdb_source_id == other.duckdb_source_id && skein_version == other.skein_version && load == other.load;
}

} // namespace skein
