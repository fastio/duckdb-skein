// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/rpc/rpc_channels.hpp"

#include "skein/rpc/rpc_auth.hpp"
#include "skein/rpc/rpc_tls.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/unordered_map.hpp"

#include <brpc/errno.pb.h>
#include <butil/endpoint.h>
#include <butil/logging.h>
#include <gflags/gflags.h>

#include <chrono>
#include <mutex>

namespace skein {

using namespace duckdb;

void InitRpcRuntime() {
	static std::once_flag once;
	std::call_once(once, []() {
		// A peer that vanishes without a word is noticed within 15 s + 3 x 5 s.
		GFLAGS_NAMESPACE::SetCommandLineOption("socket_keepalive", "true");
		GFLAGS_NAMESPACE::SetCommandLineOption("socket_keepalive_idle_s", "15");
		GFLAGS_NAMESPACE::SetCommandLineOption("socket_keepalive_interval_s", "5");
		GFLAGS_NAMESPACE::SetCommandLineOption("socket_keepalive_count", "3");
		// brpc's 64 MiB each would close the connection under a batch of wide rows, and fail the calls behind a
		// few large batches that a slow network has not taken yet.
		GFLAGS_NAMESPACE::SetCommandLineOption("max_body_size", std::to_string(RPC_MAX_BODY_BYTES).c_str());
		GFLAGS_NAMESPACE::SetCommandLineOption("socket_max_unwritten_bytes",
		                                       std::to_string(RPC_MAX_UNWRITTEN_BYTES).c_str());
		// What brpc would say about refused or broken connections reaches the caller as the call's error; printed,
		// it would end up in the output of whichever client runs the statement.
		logging::SetMinLogLevel(logging::BLOG_FATAL);
	});
}

namespace {

struct CachedChannel {
	shared_ptr<brpc::Channel> channel;
	//! When it was last asked for
	int64_t used_ms = 0;
};

struct ChannelState {
	mutex lock;
	//! By kind, then by address
	unordered_map<string, CachedChannel> channels[2];
	//! Channels of different groups do not share their connection
	idx_t generation = 0;
	//! When the channels were last looked over
	int64_t swept_ms = 0;
	idx_t sweeps = 0;
	std::function<int64_t()> clock;

	int64_t Now() const {
		if (clock) {
			return clock();
		}
		auto now = std::chrono::steady_clock::now().time_since_epoch();
		return std::chrono::duration_cast<std::chrono::milliseconds>(now).count();
	}

	unordered_map<string, CachedChannel> &Of(ChannelKind kind) {
		return channels[static_cast<uint8_t>(kind)];
	}

	//! Drops the channels nobody holds that are broken or idle for too long, but not the one that is asked for
	void Sweep(const string &address, ChannelKind kind, int64_t now) {
		swept_ms = now;
		sweeps++;
		for (auto &of_kind : channels) {
			const bool asked_kind = &of_kind == &Of(kind);
			for (auto entry = of_kind.begin(); entry != of_kind.end();) {
				auto &cached = entry->second;
				const bool unused = !(asked_kind && entry->first == address) && cached.channel.use_count() == 1;
				if (unused && (now - cached.used_ms >= CHANNEL_IDLE_EXPIRE_MS || cached.channel->CheckHealth() != 0)) {
					entry = of_kind.erase(entry);
				} else {
					++entry;
				}
			}
		}
	}
};

// The process-wide objects of the calls are never destroyed. A process may end while sub-queries of its node still
// run (they keep their database open), and their threads go on calling other nodes while the process exits: an
// object destroyed by then would be used after its end.
ChannelState &Channels() {
	static auto state = new ChannelState();
	return *state;
}

const SecretAuthenticator &ClientAuthenticator() {
	static auto authenticator = new SecretAuthenticator(butil::my_hostname());
	return *authenticator;
}

} // namespace

shared_ptr<brpc::Channel> ChannelCache::Get(const string &address, ChannelKind kind) {
	InitRpcRuntime();
	auto &state = Channels();
	lock_guard<mutex> guard(state.lock);
	const auto now = state.Now();
	// A connection that broke is only tried again by brpc's health check, every few seconds, and calls fail with
	// "not connected yet" meanwhile: a node that restarted, or another process at the address of one that ended
	// (an initiator listens on a port it was given), would be refused. Such a channel is replaced by one with a
	// connection of its own, and dropped once nobody uses it. So is a channel nobody asked for in a long time:
	// the nodes of a cluster come and go, and each would leave its connections behind. A call under way holds its
	// channel, so neither happens under it. The others are only looked at now and then: every call comes through
	// here, and must not pay for the number of nodes.
	if (now - state.swept_ms >= CHANNEL_SWEEP_INTERVAL_MS) {
		state.Sweep(address, kind, now);
	}
	auto &channels = state.Of(kind);
	auto entry = channels.find(address);
	if (entry != channels.end()) {
		if (entry->second.channel->CheckHealth() == 0) {
			entry->second.used_ms = now;
			return entry->second.channel;
		}
		channels.erase(entry);
	}
	brpc::ChannelOptions options;
	options.connection_group = std::to_string(++state.generation);
	options.protocol = "baidu_std";
	options.connection_type = "single";
	options.connect_timeout_ms = RPC_CONNECT_TIMEOUT_MS;
	options.timeout_ms = RPC_STATUS_TIMEOUT_MS;
	options.max_retry = 0;
	options.auth = &ClientAuthenticator();
	auto tls = ClusterTls::Checked();
	if (tls) {
		ApplyTls(options, *tls);
	}
	auto channel = make_shared_ptr<brpc::Channel>();
	if (channel->Init(address.c_str(), &options) != 0) {
		throw IOException("skein: cannot connect to node %s: the address does not resolve", address);
	}
	channels.emplace(address, CachedChannel {channel, now});
	return channel;
}

void ChannelCache::Clear() {
	auto &state = Channels();
	lock_guard<mutex> guard(state.lock);
	for (auto &of_kind : state.channels) {
		of_kind.clear();
	}
}

bool ChannelCache::Holds(const string &address, ChannelKind kind) {
	auto &state = Channels();
	lock_guard<mutex> guard(state.lock);
	auto &channels = state.Of(kind);
	return channels.find(address) != channels.end();
}

idx_t ChannelCache::Size() {
	auto &state = Channels();
	lock_guard<mutex> guard(state.lock);
	return state.channels[0].size() + state.channels[1].size();
}

idx_t ChannelCache::Sweeps() {
	auto &state = Channels();
	lock_guard<mutex> guard(state.lock);
	return state.sweeps;
}

void ChannelCache::SetClock(std::function<int64_t()> clock) {
	auto &state = Channels();
	lock_guard<mutex> guard(state.lock);
	state.clock = std::move(clock);
	state.swept_ms = state.Now();
}

void PrepareCall(brpc::Controller &cntl, int timeout_ms) {
	cntl.set_timeout_ms(timeout_ms);
	cntl.set_request_checksum_type(brpc::CHECKSUM_TYPE_CRC32C);
	cntl.set_request_checksum_attachment(true);
}

string CallError(const brpc::Controller &cntl, const string &address) {
	switch (cntl.ErrorCode()) {
	case brpc::ERPCAUTH:
		return "skein: node " + address +
		       " refused the credentials of this node: skein_cluster_secret differs between them";
	case ECONNREFUSED:
	case EHOSTUNREACH:
	case ENETUNREACH:
	case EHOSTDOWN:
		return "skein: cannot connect to node " + address + ": " + cntl.ErrorText();
	case brpc::ESSL:
		return "skein: no TLS connection to node " + address +
		       ": the two do not accept each other's certificates, or only one of them uses TLS (skein_tls_cert_file, "
		       "skein_tls_key_file, skein_tls_ca_file): " +
		       cntl.ErrorText();
	case brpc::EOVERCROWDED:
		return "skein: the connection to node " + address + " is overcrowded";
	case brpc::ERPCTIMEDOUT:
	case ETIMEDOUT:
		return "skein: node " + address + " did not answer in time: " + cntl.ErrorText();
	default:
		return "skein: call to node " + address + " failed: " + cntl.ErrorText();
	}
}

bool PeerGone(const brpc::Controller &cntl) {
	switch (cntl.ErrorCode()) {
	case ECONNREFUSED:
	case ECONNRESET:
	case ECONNABORTED:
	case EPIPE:
	case ENOTCONN:
	case EHOSTUNREACH:
	case ENETUNREACH:
	case EHOSTDOWN:
	case ETIMEDOUT: // (keepalive gave the connection up)
	case brpc::EFAILEDSOCKET:
	case brpc::EEOF:
	case brpc::ELOGOFF:
	case brpc::ECLOSE:
		return true;
	default:
		return false;
	}
}

} // namespace skein
