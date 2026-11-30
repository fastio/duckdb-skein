// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// skein shared contracts: NodeInfo, CandidateSet
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/split.hpp"

namespace skein {

struct NodeInfo {
	//! Stable node identity reported in Hello; scheduling and affinity are keyed by it, never by connection order
	string node_id;
	//! host:port of the skein protocol listener
	string skein_addr;
	string duckdb_version;
	//! DuckDB build (source id); nodes of different builds never join the same query
	string duckdb_source_id;
	string skein_version;
	//! Load reported by the node (running sub-queries); 0 when unknown
	idx_t load = 0;

	void Serialize(duckdb::Serializer &serializer) const;
	static NodeInfo Deserialize(duckdb::Deserializer &deserializer);
	bool operator==(const NodeInfo &other) const;
	bool operator!=(const NodeInfo &other) const {
		return !(*this == other);
	}
};

//! The nodes that take part in one query.
class CandidateSet {
public:
	virtual ~CandidateSet() = default;
	virtual const vector<NodeInfo> &Nodes() const = 0;
	//! The preferred node for `key` (a data file path) by rendezvous hashing over the candidates
	virtual const NodeInfo &AffinityNode(const string &key) const = 0;
};

} // namespace skein
