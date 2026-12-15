// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// The certificates the tests of TLS between nodes use: made here, so that no test keeps a key in the repository
// or needs the openssl command.
//===----------------------------------------------------------------------===//
#ifdef SKEIN_TESTING

#include "skein/rpc/transport_selftest.hpp"

#include "duckdb/common/exception.hpp"

#include <openssl/ec.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/x509.h>
#include <openssl/x509v3.h>

#include <cstdio>
#include <memory>

namespace skein {

using namespace duckdb;

namespace {

struct FreeKey {
	void operator()(EVP_PKEY *key) const {
		EVP_PKEY_free(key);
	}
};
struct FreeCert {
	void operator()(X509 *cert) const {
		X509_free(cert);
	}
};
using Key = std::unique_ptr<EVP_PKEY, FreeKey>;
using Cert = std::unique_ptr<X509, FreeCert>;

void Require(bool ok, const char *what) {
	if (!ok) {
		throw InternalException("skein: the test certificates cannot be made: %s", what);
	}
}

Key MakeKey() {
	Key key(EVP_EC_gen("P-256"));
	Require(key != nullptr, "no key");
	return key;
}

void AddExtension(X509 &cert, X509 &issuer, int nid, const char *value) {
	X509V3_CTX ctx;
	X509V3_set_ctx_nodb(&ctx);
	X509V3_set_ctx(&ctx, &issuer, &cert, nullptr, nullptr, 0);
	auto extension = X509V3_EXT_conf_nid(nullptr, &ctx, nid, value);
	Require(extension != nullptr, "an extension is not taken");
	X509_add_ext(&cert, extension, -1);
	X509_EXTENSION_free(extension);
}

//! A certificate of `key` named `name`, signed by `issuer_key`; its own issuer when `issuer` is null, and then a CA
Cert MakeCert(EVP_PKEY &key, const string &name, X509 *issuer, EVP_PKEY &issuer_key, long serial) {
	Cert cert(X509_new());
	Require(cert != nullptr, "no certificate");
	X509_set_version(cert.get(), 2);
	ASN1_INTEGER_set(X509_get_serialNumber(cert.get()), serial);
	X509_gmtime_adj(X509_getm_notBefore(cert.get()), -3600);
	X509_gmtime_adj(X509_getm_notAfter(cert.get()), 24 * 3600);
	X509_set_pubkey(cert.get(), &key);
	auto subject = X509_get_subject_name(cert.get());
	X509_NAME_add_entry_by_txt(subject, "CN", MBSTRING_ASC, reinterpret_cast<const unsigned char *>(name.c_str()), -1,
	                           -1, 0);
	X509_set_issuer_name(cert.get(), issuer ? X509_get_subject_name(issuer) : subject);
	if (issuer) {
		AddExtension(*cert, *issuer, NID_basic_constraints, "critical,CA:FALSE");
		AddExtension(*cert, *issuer, NID_subject_alt_name, "IP:127.0.0.1,DNS:localhost");
	} else {
		AddExtension(*cert, *cert, NID_basic_constraints, "critical,CA:TRUE");
		AddExtension(*cert, *cert, NID_key_usage, "critical,keyCertSign,cRLSign");
	}
	Require(X509_sign(cert.get(), &issuer_key, EVP_sha256()) > 0, "a certificate is not signed");
	return cert;
}

struct CloseFile {
	void operator()(FILE *file) const {
		fclose(file);
	}
};

std::unique_ptr<FILE, CloseFile> Open(const string &path) {
	std::unique_ptr<FILE, CloseFile> file(fopen(path.c_str(), "w"));
	if (!file) {
		throw IOException("skein: cannot write \"%s\"", path);
	}
	return file;
}

void Write(const string &path, X509 &cert) {
	Require(PEM_write_X509(Open(path).get(), &cert) == 1, "a certificate is not written");
}

void Write(const string &path, EVP_PKEY &key) {
	Require(PEM_write_PrivateKey(Open(path).get(), &key, nullptr, nullptr, 0, nullptr, nullptr) == 1,
	        "a key is not written");
}

} // namespace

void WriteTestCertificates(const string &directory) {
	// Two CAs, a node of each: one cluster, and a stranger to it
	const char *const names[] = {"node", "stranger"};
	for (auto name : names) {
		auto ca_key = MakeKey();
		auto ca = MakeCert(*ca_key, string("skein test CA of ") + name, nullptr, *ca_key, 1);
		auto key = MakeKey();
		auto cert = MakeCert(*key, name, ca.get(), *ca_key, 2);
		Write(directory + "/" + name + "_ca.pem", *ca);
		Write(directory + "/" + name + ".pem", *cert);
		Write(directory + "/" + name + ".key", *key);
	}
}

} // namespace skein

#endif
