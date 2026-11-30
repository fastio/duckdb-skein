// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// rpc-auth: the shared secret of a cluster and the credential a connection presents
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/string.hpp"

#include <brpc/authenticator.h>

#include <cstdint>

namespace skein {

using duckdb::shared_ptr;
using duckdb::string;

//! skein_cluster_secret as this process last set it. The brpc callbacks read this copy, never DuckDB's settings.
class ClusterSecret {
public:
	static void Set(const string &secret);
	static shared_ptr<const string> Get();
};

//! How far the clock of a peer may be off before its credential is refused
static constexpr int64_t CREDENTIAL_MAX_SKEW_SECONDS = 300;

//! v5:<unix seconds>:<node id>:<hex HMAC-SHA256 of what precedes it under `secret`>
string MakeCredential(const string &secret, const string &node_id, int64_t unix_seconds);
//! Whether `credential` was made with `secret` within CREDENTIAL_MAX_SKEW_SECONDS of `now_seconds`
bool CheckCredential(const string &secret, const string &credential, int64_t now_seconds);

//! The credential of each new connection, under the cluster's secret
class SecretAuthenticator : public brpc::Authenticator {
public:
	explicit SecretAuthenticator(string node_id);
	//! With a secret of its own instead of the cluster's
	SecretAuthenticator(string node_id, shared_ptr<const string> secret);

	int GenerateCredential(std::string *auth_str) const override;
	int VerifyCredential(const std::string &auth_str, const butil::EndPoint &client_addr,
	                     brpc::AuthContext *out_ctx) const override;

private:
	shared_ptr<const string> Secret() const;

	string node_id;
	shared_ptr<const string> fixed_secret;
};

} // namespace skein
