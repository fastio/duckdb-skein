// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/rpc/rpc_auth.hpp"

#include "duckdb/common/helper.hpp"
#include "duckdb/common/mutex.hpp"

#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>

#include <chrono>

namespace skein {

using namespace duckdb;

namespace {

constexpr const char *CREDENTIAL_VERSION = "v5";

struct SecretState {
	mutex lock;
	shared_ptr<const string> secret = make_shared_ptr<const string>();
};

//! Never destroyed: brpc may check a credential while the process exits
SecretState &State() {
	static auto state = new SecretState();
	return *state;
}

int64_t UnixSeconds() {
	return std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch())
	    .count();
}

string HexHmac(const string &secret, const string &message) {
	unsigned char digest[EVP_MAX_MD_SIZE];
	unsigned int length = 0;
	HMAC(EVP_sha256(), secret.data(), static_cast<int>(secret.size()),
	     reinterpret_cast<const unsigned char *>(message.data()), message.size(), digest, &length);
	static constexpr char HEX[] = "0123456789abcdef";
	string result;
	result.reserve(length * 2);
	for (unsigned int i = 0; i < length; i++) {
		result += HEX[digest[i] >> 4];
		result += HEX[digest[i] & 0xf];
	}
	return result;
}

} // namespace

void ClusterSecret::Set(const string &secret) {
	auto copy = make_shared_ptr<const string>(secret);
	auto &state = State();
	lock_guard<mutex> guard(state.lock);
	state.secret = std::move(copy);
}

shared_ptr<const string> ClusterSecret::Get() {
	auto &state = State();
	lock_guard<mutex> guard(state.lock);
	return state.secret;
}

string MakeCredential(const string &secret, const string &node_id, int64_t unix_seconds) {
	auto signed_part = string(CREDENTIAL_VERSION) + ":" + std::to_string(unix_seconds) + ":" + node_id;
	return signed_part + ":" + HexHmac(secret, signed_part);
}

bool CheckCredential(const string &secret, const string &credential, int64_t now_seconds) {
	// The node id may hold ':' itself: the time is after the first one, the HMAC after the last.
	auto version_end = credential.find(':');
	auto mac_start = credential.rfind(':');
	if (version_end == string::npos || mac_start == version_end ||
	    credential.compare(0, version_end, CREDENTIAL_VERSION) != 0) {
		return false;
	}
	auto time_end = credential.find(':', version_end + 1);
	if (time_end == string::npos || time_end > mac_start || time_end == version_end + 1) {
		return false;
	}
	int64_t seconds = 0;
	for (auto i = version_end + 1; i < time_end; i++) {
		auto c = credential[i];
		if (c < '0' || c > '9' || seconds > (INT64_MAX - 9) / 10) {
			return false;
		}
		seconds = seconds * 10 + (c - '0');
	}
	if (seconds > now_seconds + CREDENTIAL_MAX_SKEW_SECONDS || seconds < now_seconds - CREDENTIAL_MAX_SKEW_SECONDS) {
		return false;
	}
	auto expected = HexHmac(secret, credential.substr(0, mac_start));
	auto mac = credential.substr(mac_start + 1);
	return mac.size() == expected.size() && CRYPTO_memcmp(mac.data(), expected.data(), mac.size()) == 0;
}

SecretAuthenticator::SecretAuthenticator(string node_id_p) : node_id(std::move(node_id_p)) {
}

SecretAuthenticator::SecretAuthenticator(string node_id_p, shared_ptr<const string> secret)
    : node_id(std::move(node_id_p)), fixed_secret(std::move(secret)) {
}

shared_ptr<const string> SecretAuthenticator::Secret() const {
	return fixed_secret ? fixed_secret : ClusterSecret::Get();
}

int SecretAuthenticator::GenerateCredential(std::string *auth_str) const {
	*auth_str = MakeCredential(*Secret(), node_id, UnixSeconds());
	return 0;
}

int SecretAuthenticator::VerifyCredential(const std::string &auth_str, const butil::EndPoint &,
                                          brpc::AuthContext *) const {
	return CheckCredential(*Secret(), auth_str, UnixSeconds()) ? 0 : -1;
}

} // namespace skein
