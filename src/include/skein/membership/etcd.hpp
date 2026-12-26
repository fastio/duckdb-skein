// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// etcd: the nodes of a cluster register themselves in etcd and read each other from it
//
// A node that listens writes a key under skein_etcd_prefix, named after its address and bound to a lease it keeps
// alive; when the node goes away the lease runs out and the key with it. Every process that has
// skein_etcd_endpoints set reads the keys under the prefix and watches them, reading them again when etcd says
// that they changed: they are the nodes its statements use while skein_cluster_nodes is empty. While the watch is
// down the keys are read every few seconds. etcd is not asked when a statement runs, and one that cannot be
// reached leaves the nodes as they were last read.
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/storage/object_cache.hpp"

namespace duckdb {
class ClientContext;
class DatabaseInstance;
struct DBConfig;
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
	//! Of the lease of this node's key, which is kept alive three times in it; the nodes are read as often while
	//! they are not watched
	idx_t ttl_seconds = DEFAULT_ETCD_TTL_SECONDS;
	//! false: this process reads the nodes and is not one of them
	bool register_node = true;
	//! Where the configuration of the cluster is (etcd_config.hpp), ending with '/'; empty: none is read
	string config_prefix;
	//! A file the last configuration read is kept in, for a start while etcd is away; empty: none
	string config_cache;
	//! How often the configuration is looked at: applied again where it failed, and read while it is not watched
	idx_t config_poll_ms = 2000;
	//! The node's id as far as it is known at the start: which overrides of node/<id>/ are its own
	string node_id;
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
	//! The node takes no new statements of others: it is about to leave (skein_drain)
	bool draining = false;
	//! The node applies the configuration of the cluster, and said what of it
	bool has_config = false;
	//! The generation it applied last, and when that one was written (etcd's revision; empty for one applied from
	//! the node's cache)
	string config_generation;
	string config_revision;
	//! How many keys of it failed on the node, and why the first of them did (key, error)
	idx_t config_failed = 0;
	vector<std::pair<string, string>> config_errors;
};

//! One change of the configuration: a key under skein_etcd_config_prefix that is written or deleted
struct ConfigChange {
	string key;
	bool remove = false;
	//! Of a key that is deleted: the change is refused when the key is not there
	bool has_to_exist = false;
	string value;
};

struct ConfigWritten {
	string generation;
	//! The revision of etcd the change was written at: a node whose config_revision is this or more has seen it
	string revision;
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
	//! etcd tells this process of changes (of the nodes, and of the configuration when it has one); false while
	//! it finds them by asking
	bool watching = false;
	//! Why the last round failed, or why etcd is not watched; empty when neither
	string error;
};

//! The membership of one database, while skein_etcd_endpoints is set. One thread makes every call to etcd.
class ConfigApplier;

class EtcdMembership : public duckdb::ObjectCacheEntry {
public:
	//! Starts the thread and waits for its first membership round. The configuration, when there is one, is applied
	//! right after it; statements wait for that in WaitForConfig, not here: this runs inside a SET, maybe on a worker
	//! of the scheduler, and applying runs statements that may stop and restart those workers. Does not throw when
	//! etcd cannot be reached: Status() says so, and the thread goes on trying.
	EtcdMembership(EtcdConfig config, duckdb::weak_ptr<duckdb::DatabaseInstance> db);
	//! Stops the thread and takes this node's key out of etcd
	~EtcdMembership() override;
	//! What the destructor does; call it outside the lock of the object cache, since the thread may be applying a
	//! configuration that takes it (a view over Parquet files reads their metadata through the cache)
	void Shutdown();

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
	//! Waits for the membership round that does it; the configuration of the node is applied after it (see the
	//! constructor).
	void Listening(const string &address, const string &node_id);

	//! Waits until the configuration rounds asked for so far (the first one, the one after Listening) are applied.
	//! Returns at once on the thread that applies them.
	void WaitForConfig() const;
	//! Makes every statement of `context` wait for the configuration of `db` first (see WaitForConfig)
	static void GateStatements(duckdb::ClientContext &context);
	//! A connection of the database opened or is closing; `own` when the thread that applies the configuration
	//! opened it, `remaining` the connections there are, the closing one among them. True when the last one of
	//! anybody else closes: no configuration is applied until one opens, and whoever closed it waits for the one
	//! that is being applied (WaitForApplied) before it lets go of the database.
	void ConnectionOpened(bool own);
	bool ConnectionClosed(bool own, duckdb::idx_t remaining);
	void WaitForApplied();
	//! Gates every connection opened from now on
	static void RegisterConfigGate(duckdb::DBConfig &config);

	//! The nodes as they were last read, in the order of their addresses
	vector<ClusterMember> Members() const;

	//! This node is draining, or no longer: said in its key, so that the others leave it out at once
	void SetDraining(bool draining);

	//! Writes `changes` and the next generation in one transaction of etcd, on the thread that calls. `expect`: the
	//! generation the writer holds to be the current one; another one refuses the change (empty: whatever it
	//! is). `replace`: the keys of `changes` are all the configuration is to hold, every other key is deleted.
	//! `user` and `password` are the writer's own; with `own_credentials` unset the node's are used. Throws
	//! IOException when etcd does not take it.
	ConfigWritten WriteConfig(const vector<ConfigChange> &changes, const string &expect, bool replace,
	                          bool own_credentials, const string &user, const string &password) const;
	EtcdStatus Status() const;

	//! The configuration of the cluster this node applies; null when skein_etcd_config_prefix is not set
	shared_ptr<ConfigApplier> Config() const;
	const string &ConfigPrefix() const;
	//! This process reaches etcd as a user (who, for the configuration, is one that may only read)
	bool HasUser() const;

private:
	struct State;
	//! (shared with the thread, which outlives this when it is the one that destroys the database)
	shared_ptr<State> state;
};

//! skein_cluster_members(): the nodes registered in etcd as this process last read them
duckdb::TableFunction GetClusterMembersFunction();
//! skein_etcd_status(): one row while skein_etcd_endpoints is set: whether this node is registered, when the
//! nodes were last read and what went wrong
duckdb::TableFunction GetEtcdStatusFunction();

} // namespace skein
