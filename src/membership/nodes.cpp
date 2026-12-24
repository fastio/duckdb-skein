// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/membership/nodes.hpp"

#include "skein/membership/etcd.hpp"
#include "skein/settings.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/hash.hpp"
#include "duckdb/main/client_context.hpp"

#include <algorithm>

namespace skein {

using namespace duckdb;

vector<NodeAddress> ParseNodeList(const string &list) {
	vector<NodeAddress> result;
	for (auto &part : StringUtil::Split(list, ',')) {
		auto entry = part;
		StringUtil::Trim(entry);
		if (entry.empty()) {
			continue;
		}
		auto colon = entry.rfind(':');
		NodeAddress address;
		bool valid = colon != string::npos && colon > 0 && colon + 1 < entry.size();
		if (valid) {
			address.host = entry.substr(0, colon);
			// A host name or an IPv4 address; anything else is a typo (a missing comma, a stray space)
			valid = address.host.find_first_not_of(
			            "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789.-_") == string::npos;
		}
		if (valid) {
			auto port = entry.substr(colon + 1);
			valid = port.size() <= 5 && port.find_first_not_of("0123456789") == string::npos;
			if (valid) {
				address.port = std::stoi(port);
				valid = address.port > 0 && address.port <= 65535;
			}
		}
		if (!valid) {
			throw InvalidInputException("skein_cluster_nodes: '%s' is not host:port", entry);
		}
		result.push_back(std::move(address));
	}
	return result;
}

vector<NodeAddress> ClusterNodes(ClientContext &context) {
	auto nodes = ParseNodeList(StringSetting(context, "skein_cluster_nodes", string()));
	if (!nodes.empty()) {
		return nodes;
	}
	// No list: the nodes that registered themselves, as this process last read them
	auto membership = EtcdMembership::Get(*context.db);
	if (!membership) {
		return nodes;
	}
	string list;
	for (auto &member : membership->Members()) {
		// (one that drains is about to leave: what starts now does not go to it)
		if (!member.draining) {
			list += (list.empty() ? "" : ",") + member.address;
		}
	}
	return ParseNodeList(list);
}

vector<NodeAddress> RankNodes(const vector<NodeAddress> &nodes, const string &key) {
	vector<std::pair<hash_t, NodeAddress>> scored;
	for (auto &node : nodes) {
		auto entry = node.ToString() + '\n' + key;
		scored.emplace_back(Hash(entry.c_str(), entry.size()), node);
	}
	std::sort(scored.begin(), scored.end(),
	          [](const std::pair<hash_t, NodeAddress> &a, const std::pair<hash_t, NodeAddress> &b) {
		          if (a.first != b.first) {
			          return a.first > b.first;
		          }
		          return a.second.ToString() < b.second.ToString();
	          });
	vector<NodeAddress> result;
	for (auto &entry : scored) {
		result.push_back(std::move(entry.second));
	}
	return result;
}

idx_t MaxScanNodes(ClientContext &context) {
	return UBigIntSetting(context, "skein_max_nodes", DEFAULT_MAX_NODES);
}

} // namespace skein
