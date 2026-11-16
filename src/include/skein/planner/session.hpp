//===----------------------------------------------------------------------===//
// planner-normalize: the session a sub-plan has to run in to give the same results as on the initiator
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/subquery.hpp"

#include "duckdb/function/table_function.hpp"

namespace duckdb {
class ClientContext;
class Connection;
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
};

//! Whether a setting stays what the node itself configured: resources, paths, access control, storage, logging,
//! and what only matters before a plan is cut. Every other setting is sent, so that a setting nobody classified
//! reaches the workers instead of being silently different there.
bool IsNodeLocalSetting(const string &name);

//! `table_location` selects the secrets: for every secret type, the one the initiator itself would use there.
SessionSnapshot CaptureSession(duckdb::ClientContext &context, const string &table_location);

//! Loads the extensions and sets the settings that differ in the session of `connection`. Throws when an extension
//! is missing or of another version, or when a setting cannot be applied: the sub-plan must not run then.
void ApplySession(duckdb::Connection &connection, const SessionSnapshot &session);

//! Registers the secrets for the current transaction of `context`: no other transaction of the node sees them,
//! and they are gone when it ends.
void ApplySecrets(duckdb::ClientContext &context, const vector<SecretDesc> &secrets);

//! skein_session_settings(): the settings of this session a worker takes over, with their values
duckdb::TableFunction GetSessionSettingsFunction();

} // namespace skein
