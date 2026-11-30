// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// planner-normalize: the session a sub-plan has to run in to give the same results as on the initiator
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/subquery.hpp"
#include "skein/contracts/task.hpp"

#include "duckdb/common/mutex.hpp"

#include "duckdb/function/table_function.hpp"

namespace duckdb {
class ClientContext;
class Connection;
class ExtensionLoader;
class Value;
} // namespace duckdb

namespace skein {

//! What a worker session takes over from the initiator's session
struct SessionSnapshot {
	//! The initiator's value of every setting that is not node-local (see IsNodeLocalSetting)
	duckdb::map<string, duckdb::Value> settings;
	//! The extensions loaded on the initiator
	vector<ExtensionRef> extensions;
	//! The initiator's secrets that apply to the table the sub-plan reads
	vector<SecretDesc> secrets;
	//! skein_test_expire_worker_secrets: the workers start with credentials that storage refuses (only a build with
	//! SKEIN_TESTING sets it or acts on it)
	bool test_expire_secrets = false;
	//! The statement the sub-plan runs for (SubqueryRequest::initial_query_id): what it holds on a node counts
	//! toward it (StatementMemory); empty: toward none
	string statement_id;
};

//! Whether a setting stays what the node itself configured: resources, paths, access control, storage, logging,
//! and what only matters before a plan is cut. Every other setting is sent, so that a setting nobody classified
//! reaches the workers instead of being silently different there.
bool IsNodeLocalSetting(const string &name);

//! `table_locations` select the secrets: for every secret type, the ones the initiator itself would use there.
SessionSnapshot CaptureSession(duckdb::ClientContext &context, const vector<string> &table_locations);

//! Loads the extensions and sets the settings that differ in the session of `connection`. Throws when an extension
//! is missing or of another version, or when a setting cannot be applied: the sub-plan must not run then.
void ApplySession(duckdb::Connection &connection, const SessionSnapshot &session);

//! Sets `name` to `value` on `context` as SET SESSION would, without a statement. Throws as SET would. The setting
//! is remembered: ResetSessionValues takes it back.
void SetSessionValue(duckdb::ClientContext &context, const string &name, const duckdb::Value &value);
//! Takes `name` back to what the node has, as RESET SESSION would, without a statement
void ResetSessionValue(duckdb::ClientContext &context, const string &name);
//! ResetSessionValue of every setting SetSessionValue changed on `context`
void ResetSessionValues(duckdb::ClientContext &context);

//! Registers the secrets for the current transaction of `context`: no other transaction of the node sees them,
//! and they are gone when it ends. A secret of an object store type is registered so that it is renewed through
//! the session's SecretSource when storage refuses it. `expired`: with credentials that storage refuses.
void ApplySecrets(duckdb::ClientContext &context, const vector<SecretDesc> &secrets, bool expired = false);

//! Identifies the credentials of a secret: equal for two descriptions of the same secret with the same options
string SecretFingerprint(const SecretDesc &secret);

//! The initiator's side of renewing secrets for the workers of one scan. Lives as long as the scan runs, inside
//! the query whose `context` it uses.
class InitiatorSecrets : public SecretSource {
public:
	InitiatorSecrets(duckdb::ClientContext &context, vector<string> table_locations);

	//! Looks up the secret this session uses for the table now. When its credentials are the ones the worker
	//! holds and the secret knows how to renew itself (credentials issued by a catalog, or a secret created with
	//! REFRESH), it is renewed first, the way httpfs renews it when a request of this node is refused.
	SecretDesc Renew(const string &type, const string &name, const string &fingerprint) override;

private:
	duckdb::ClientContext &context;
	//! Where the tables of the sub-query are
	vector<string> table_locations;
	//! One renewal at a time: the workers of a scan run into the same expiry together
	duckdb::mutex lock;
};

//! The secret provider behind the secrets ApplySecrets registers
void RegisterWorkerSecretProvider(duckdb::ExtensionLoader &loader);

//! skein_session_settings(): the settings of this session a worker takes over, with their values
duckdb::TableFunction GetSessionSettingsFunction();

} // namespace skein
