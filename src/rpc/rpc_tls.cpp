// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/rpc/rpc_tls.hpp"

#include "skein/rpc/rpc_channels.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/mutex.hpp"

#include <brpc/channel.h>
#include <brpc/server.h>
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>

namespace skein {

using namespace duckdb;

namespace {

struct TlsState {
	mutex lock;
	shared_ptr<const TlsFiles> files = make_shared_ptr<const TlsFiles>();
};

//! Never destroyed, as the secret: a call may read it while the process exits
TlsState &State() {
	static auto state = new TlsState();
	return *state;
}

string LastOpenSslError() {
	char text[256];
	auto code = ERR_get_error();
	if (code == 0) {
		return "the file cannot be read";
	}
	ERR_error_string_n(code, text, sizeof(text));
	ERR_clear_error();
	return text;
}

struct FreeContext {
	void operator()(SSL_CTX *ctx) const {
		SSL_CTX_free(ctx);
	}
};

void CheckFiles(const TlsFiles &files) {
	ERR_clear_error();
	std::unique_ptr<SSL_CTX, FreeContext> ctx(SSL_CTX_new(TLS_method()));
	if (!ctx) {
		throw InternalException("skein: OpenSSL gives no context: %s", LastOpenSslError());
	}
	if (SSL_CTX_use_certificate_chain_file(ctx.get(), files.cert.c_str()) != 1) {
		throw InvalidInputException("skein_tls_cert_file: no certificate in \"%s\": %s", files.cert,
		                            LastOpenSslError());
	}
	// (OpenSSL compares the key with the certificate as it takes it)
	if (SSL_CTX_use_PrivateKey_file(ctx.get(), files.key.c_str(), SSL_FILETYPE_PEM) != 1 &&
	    ERR_GET_REASON(ERR_peek_last_error()) != X509_R_KEY_VALUES_MISMATCH) {
		throw InvalidInputException("skein_tls_key_file: no private key in \"%s\": %s", files.key, LastOpenSslError());
	}
	ERR_clear_error();
	if (SSL_CTX_check_private_key(ctx.get()) != 1) {
		throw InvalidInputException("skein_tls_key_file: the key in \"%s\" is not the one of the certificate in "
		                            "\"%s\" (skein_tls_cert_file)",
		                            files.key, files.cert);
	}
	if (SSL_CTX_load_verify_locations(ctx.get(), files.ca.c_str(), nullptr) != 1) {
		throw InvalidInputException("skein_tls_ca_file: no certificate in \"%s\": %s", files.ca, LastOpenSslError());
	}
}

} // namespace

void ClusterTls::Set(TlsFile which, const string &path) {
	auto &state = State();
	{
		lock_guard<mutex> guard(state.lock);
		auto files = make_shared_ptr<TlsFiles>(*state.files);
		switch (which) {
		case TlsFile::CERT:
			files->cert = path;
			break;
		case TlsFile::KEY:
			files->key = path;
			break;
		case TlsFile::CA:
			files->ca = path;
			break;
		}
		state.files = std::move(files);
	}
	ChannelCache::Clear();
}

shared_ptr<const TlsFiles> ClusterTls::Get() {
	auto &state = State();
	lock_guard<mutex> guard(state.lock);
	return state.files;
}

shared_ptr<const TlsFiles> ClusterTls::Checked() {
	auto files = Get();
	if (!files->Any()) {
		return nullptr;
	}
	if (!files->All()) {
		throw InvalidInputException("skein: TLS between nodes needs skein_tls_cert_file, skein_tls_key_file and "
		                            "skein_tls_ca_file; %s is not set",
		                            files->cert.empty()  ? "skein_tls_cert_file"
		                            : files->key.empty() ? "skein_tls_key_file"
		                                                 : "skein_tls_ca_file");
	}
	CheckFiles(*files);
	return files;
}

void ApplyTls(brpc::ChannelOptions &options, const TlsFiles &files) {
	auto &ssl = *options.mutable_ssl_options();
	ssl.protocols = "TLSv1.2,TLSv1.3";
	ssl.client_cert.certificate = files.cert;
	ssl.client_cert.private_key = files.key;
	ssl.verify.verify_depth = TLS_VERIFY_DEPTH;
	ssl.verify.verify_mode = brpc::VerifyMode::VERIFY_PEER;
	ssl.verify.ca_file_path = files.ca;
}

void ApplyTls(brpc::ServerOptions &options, const TlsFiles &files) {
	auto &ssl = *options.mutable_ssl_options();
	ssl.default_cert.certificate = files.cert;
	ssl.default_cert.private_key = files.key;
	ssl.verify.verify_depth = TLS_VERIFY_DEPTH;
	ssl.verify.verify_mode = brpc::VerifyMode::VERIFY_FAIL_IF_NO_PEER_CERT;
	ssl.verify.ca_file_path = files.ca;
	// (brpc would otherwise take a connection without TLS on the same port)
	options.force_ssl = true;
}

} // namespace skein
