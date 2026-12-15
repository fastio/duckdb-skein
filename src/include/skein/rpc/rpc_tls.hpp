// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// rpc-tls: TLS between the nodes of a cluster, with certificates on both ends of a connection
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/string.hpp"

namespace brpc {
struct ChannelOptions;
struct ServerOptions;
} // namespace brpc

namespace skein {

using duckdb::shared_ptr;
using duckdb::string;

//! The PEM files a node proves itself with and checks its peers by
struct TlsFiles {
	//! skein_tls_cert_file: the certificate of this node, and those between it and the CA
	string cert;
	//! skein_tls_key_file: the private key of that certificate
	string key;
	//! skein_tls_ca_file: the CA whose certificates the peers must present
	string ca;

	bool Any() const {
		return !cert.empty() || !key.empty() || !ca.empty();
	}
	bool All() const {
		return !cert.empty() && !key.empty() && !ca.empty();
	}
};

enum class TlsFile : uint8_t { CERT, KEY, CA };

//! The three settings as this process last set them. brpc is given this copy, never DuckDB's settings.
class ClusterTls {
public:
	//! Also drops the channels of this process: the next call to a node connects with the new files
	static void Set(TlsFile which, const string &path);
	static shared_ptr<const TlsFiles> Get();
	//! The files when the connections of this process are to use TLS, null when none of the three is set. Throws
	//! InvalidInputException when only some are set, or when OpenSSL cannot load one of them (it says which, and
	//! why): brpc would only fail to connect or to listen.
	static shared_ptr<const TlsFiles> Checked();
};

//! Depth of the chain between a peer's certificate and the CA
static constexpr int TLS_VERIFY_DEPTH = 4;

//! A channel that connects with TLS 1.2 or later, presents this node's certificate and takes a peer whose
//! certificate the CA signed
void ApplyTls(brpc::ChannelOptions &options, const TlsFiles &files);
//! A server that takes TLS connections only, from peers that present a certificate the CA signed
void ApplyTls(brpc::ServerOptions &options, const TlsFiles &files);

} // namespace skein
