// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// membership: which nodes a query runs on
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/common.hpp"

namespace duckdb {
class ClientContext;
} // namespace duckdb

namespace skein {

struct NodeAddress {
	duckdb::string host;
	int port = 0;

	duckdb::string ToString() const {
		return host + ":" + std::to_string(port);
	}
};

//! Parses a comma-separated list of host:port. Throws InvalidInputException on a malformed entry.
duckdb::vector<NodeAddress> ParseNodeList(const duckdb::string &list);

//! The worker nodes of this session: the list in skein_cluster_nodes, or, when that is empty and
//! skein_etcd_endpoints is set, the nodes registered in etcd (EtcdMembership)
duckdb::vector<NodeAddress> ClusterNodes(duckdb::ClientContext &context);

//! The nodes in the order a scan of `key` prefers them (rendezvous hash of address and key): the same key ranks
//! them the same way whatever order they are listed in
duckdb::vector<NodeAddress> RankNodes(const duckdb::vector<NodeAddress> &nodes, const duckdb::string &key);

//! skein_max_nodes: the nodes a distributed scan uses at most; 0: every node
duckdb::idx_t MaxScanNodes(duckdb::ClientContext &context);

} // namespace skein
