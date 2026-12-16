// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// etcd: the nodes of a cluster register themselves in etcd and read each other from it
//
// A node that listens writes a key under skein_etcd_prefix, named after its address and bound to a lease it keeps
// alive; when the node goes away the lease runs out and the key with it. Every process that has
// skein_etcd_endpoints set reads the keys under the prefix every few seconds: they are the nodes its statements
// use while skein_cluster_nodes is empty. etcd is not asked when a statement runs, and one that cannot be reached
// leaves the nodes as they were last read.
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/storage/object_cache.hpp"

namespace duckdb {
class DatabaseInstance;
class TableFunction;
} // namespace duckdb

namespace skein {

using duckdb::idx_t;
using duckdb::shared_ptr;
using duckdb::string;
using duckdb::unique_ptr;
using duckdb::vector;

static constexpr idx_t DEFAULT_ETCD_TTL_SECONDS = 10;
static constexpr idx_t MIN_ETCD_TTL_SECONDS = 2;
static constexpr idx_t MAX_ETCD_TTL_SECONDS = 3600;
inline constexpr const char *DEFAULT_ETCD_PREFIX = "/skein/nodes/";
//! How long etcd may take to answer a call, and a connection to it to open
static constexpr int ETCD_TIMEOUT_MS = 2000;

struct EtcdConfig {
	//! http://host:port or https://host:port, tried in this order
	vector<string> endpoints;
	//! The keys of the nodes are this and their address; ends with '/'
	string prefix = DEFAULT_ETCD_PREFIX;
	//! Empty: etcd is used without authentication
	string user;
	string password;
	//! PEM file of the CA an https endpoint is checked by; empty: its certificate is not checked
	string ca_file;
	//! Of the lease of this node's key. The node is read and its lease kept alive three times in it.
	idx_t ttl_seconds = DEFAULT_ETCD_TTL_SECONDS;
	//! false: this process reads the nodes and is not one of them
	bool register_node = true;
};

//! skein_etcd_endpoints as a list of URLs; throws InvalidInputException for an entry that is not
//! [http://|https://]host:port
vector<string> ParseEtcdEndpoints(const string &list);
//! skein_etcd_prefix with the '/' it ends with; throws InvalidInputException when it is empty
string NormalizeEtcdPrefix(const string &prefix);

struct ClusterMember {
	//! host:port the node listens on
	string address;
	string node_id;
	string skein_version;
};

struct EtcdStatus {
	string endpoint;
	string prefix;
	//! This node's key is in etcd
	bool registered = false;
	//! What this node registers as; empty while it does not listen
	string address;
	string lease_id;
	idx_t members = 0;
	//! When the nodes were last read; invalid before the first time
	bool refreshed = false;
	duckdb::timestamp_t last_refresh;
	//! Why the last round failed; empty when it did not
	string error;
};

//! The membership of one database, while skein_etcd_endpoints is set. One thread makes every call to etcd.
class EtcdMembership : public duckdb::ObjectCacheEntry {
public:
	//! Starts the thread and waits for its first round. Does not throw when etcd cannot be reached: Status()
	//! says so, and the thread goes on trying.
	explicit EtcdMembership(EtcdConfig config);
	//! Stops the thread and takes this node's key out of etcd
	~EtcdMembership() override;

	static string ObjectType() {
		return "skein_etcd_membership";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	duckdb::optional_idx GetEstimatedCacheMemory() const override {
		return duckdb::optional_idx();
	}

	//! The membership of `db`; null while skein_etcd_endpoints is not set
	static shared_ptr<EtcdMembership> Get(duckdb::DatabaseInstance &db);
	//! Replaces the membership of `db` by one of `config`
	static void Start(duckdb::DatabaseInstance &db, EtcdConfig config);
	//! Ends the membership of `db`, if it has one
	static void Stop(duckdb::DatabaseInstance &db);

	//! This node listens on `address` and is called `node_id`: it is registered when the configuration says so.
	//! Waits for the round that does it.
	void Listening(const string &address, const string &node_id);

	//! The nodes as they were last read, in the order of their addresses
	vector<ClusterMember> Members() const;
	EtcdStatus Status() const;

private:
	struct State;
	unique_ptr<State> state;
};

//! skein_cluster_members(): the nodes registered in etcd as this process last read them
duckdb::TableFunction GetClusterMembersFunction();
//! skein_etcd_status(): one row while skein_etcd_endpoints is set: whether this node is registered, when the
//! nodes were last read and what went wrong
duckdb::TableFunction GetEtcdStatusFunction();

} // namespace skein
