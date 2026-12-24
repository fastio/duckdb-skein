// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// The configuration of the cluster in etcd, applied to every node
//
// Under skein_etcd_config_prefix etcd holds what every node is to have: global settings (with overrides for one
// node), extensions to load, secrets, attached catalogs, and views and macros. Each is one key, whose value says
// what it is to be; a node reads all of them and changes only what differs from what it applied last, so a node that
// starts and a node that follows a change take the same path. Every write bumps <prefix>generation in the same
// transaction, which is what nodes watch (and ask for every so often while the watch is down).
//
// The keys, under the prefix:
//   generation                           bumped by every change
//   settings/<name>                      {"value": "<text>"}
//   node/<node id>/settings/<name>       the same, for one node; wins over settings/<name>
//   extensions/<name>                    {}: LOAD it
//   secrets/<name>                       {"type": "s3", "options": {"key_id": "${env:S3_KEY}", ...}}
//   catalogs/<name>                      {"path": "<what to attach>", "options": {"type": "iceberg", ...}}
//   objects/<schema>.<name>              {"sql": "CREATE VIEW ..." or "CREATE MACRO ..."}
//
// The applier is the node's: it is given snapshots, keeps what it applied, and says how each key went. It runs on
// the thread of the membership (etcd.cpp), which reads the snapshots.
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/types/timestamp.hpp"

#include <map>
#include <mutex>

namespace duckdb {
class ClientContext;
class DatabaseInstance;
class ExtensionLoader;
class TableFunction;
} // namespace duckdb

namespace skein {
namespace cascades {
class JsonValue;
} // namespace cascades

using duckdb::idx_t;
using duckdb::string;
using duckdb::vector;
using duckdb::weak_ptr;

inline constexpr idx_t DEFAULT_ETCD_CONFIG_POLL_MS = 2000;
inline constexpr idx_t MIN_ETCD_CONFIG_POLL_MS = 100;
inline constexpr const char *DEFAULT_CONFIG_DRIFT = "report";
inline constexpr bool DEFAULT_CONFIG_INLINE_SECRETS = false;

//! What the prefix holds at one revision of etcd
struct ConfigSnapshot {
	//! The value of <prefix>generation; empty when there is none
	string generation;
	//! When <prefix>generation was last written (etcd's mod_revision); empty when there is none
	string generation_revision;
	//! Key (without the prefix) -> value, every key under the prefix but generation
	std::map<string, string> keys;
};

//! Settings a node takes from its own start, never from etcd: what it needs to reach etcd and the other nodes, and
//! the switches that limit what etcd may do to it
bool IsBootstrapSetting(const string &name);

//! "${env:NAME}" or "${file:/path}": what a value of a secret's option is, resolved on the node. false for a value
//! that refers to nothing; throws for one that refers to something the node does not have.
bool ResolveReference(const string &value, string &resolved);

enum class ConfigItemState : uint8_t { APPLIED, FAILED, PENDING_RESTART, DRIFT, OVERRIDDEN };

struct ConfigItemStatus {
	string key;
	ConfigItemState state = ConfigItemState::APPLIED;
	string error;
	//! The generation it was last applied (or tried) at
	string generation;
	bool applied = false;
	duckdb::timestamp_t applied_at;
};

struct ConfigStatus {
	//! etcd, cache, or empty before any snapshot was applied
	string source;
	string generation;
	//! When that generation was written (etcd's mod_revision of the key): later ones are greater
	string revision;
	bool polled = false;
	duckdb::timestamp_t last_poll;
	bool changed = false;
	duckdb::timestamp_t last_change;
	//! Why the last poll failed; empty when it did not
	string error;
	idx_t items = 0;
	idx_t failed = 0;
	idx_t pending_restart = 0;
	idx_t drift = 0;
};

class ConfigApplier {
public:
	ConfigApplier(weak_ptr<duckdb::DatabaseInstance> db, string node_id);
	~ConfigApplier();

	//! Makes the node what `snapshot` says, changing only what differs from the last snapshot it applied; retries
	//! what failed, and checks the settings it set for changes made on the node. `source`: etcd or cache.
	void Apply(const ConfigSnapshot &snapshot, const string &source);
	//! The node's id, which picks its overrides; known once it listens
	void SetNodeId(const string &node_id);

	//! etcd was asked for the generation, which failed or worked, for the status
	void Polled(const string &error);

	ConfigStatus Status() const;
	vector<ConfigItemStatus> Items() const;
	//! The snapshot last applied
	ConfigSnapshot Desired() const;
	//! The same as one JSON document, {"generation": ..., "keys": {<key>: <value>}}. Of a secret, an option DuckDB
	//! holds to be secret shows as *** unless it is a reference to the node's environment; so does every option
	//! of a secret this node could not create, of which it does not know which are.
	string Export() const;

private:
	struct State;
	duckdb::unique_ptr<State> state;
};

//! The key (objects/<schema>.<name>) a CREATE VIEW or CREATE MACRO of the configuration belongs under; throws
//! InvalidInputException for any other statement, a temporary object, or one of another database
string ConfigObjectKey(duckdb::ClientContext &context, const string &sql);
//! A parsed JSON value as text again
string ConfigJsonText(const cascades::JsonValue &value);
//! Throws unless `name` is one a setting, an extension, a secret or a catalog of the configuration may have
void CheckConfigName(const string &name);

//! What writes the configuration (config_write.cpp): skein_config_set, skein_config_reset, skein_config_export,
//! skein_config_import, skein_on_cluster and the ON CLUSTER of statements, and the secret type skein_etcd
void RegisterConfigWriting(duckdb::ExtensionLoader &loader);
//! skein_drain(), skein_undrain() (drain.cpp)
void RegisterDrain(duckdb::ExtensionLoader &loader);

//! skein_config(), skein_config_status(), skein_config_items()
duckdb::TableFunction GetConfigFunction();
duckdb::TableFunction GetConfigStatusFunction();
duckdb::TableFunction GetConfigItemsFunction();

} // namespace skein
