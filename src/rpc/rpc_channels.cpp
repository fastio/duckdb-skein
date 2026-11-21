#include "skein/rpc/rpc_channels.hpp"

#include "skein/rpc/rpc_auth.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/unordered_map.hpp"

#include <brpc/errno.pb.h>
#include <butil/endpoint.h>
#include <butil/logging.h>
#include <gflags/gflags.h>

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
		// What brpc would say about refused or broken connections reaches the caller as the call's error; printed,
		// it would end up in the output of whichever client runs the statement.
		logging::SetMinLogLevel(logging::BLOG_FATAL);
	});
}

namespace {

struct ChannelState {
	mutex lock;
	unordered_map<string, shared_ptr<brpc::Channel>> channels;
	//! Channels of different groups do not share their connection
	idx_t generation = 0;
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

shared_ptr<brpc::Channel> ChannelCache::Get(const string &address) {
	InitRpcRuntime();
	auto &state = Channels();
	lock_guard<mutex> guard(state.lock);
	// A connection that broke is only tried again by brpc's health check, every few seconds, and calls fail with
	// "not connected yet" meanwhile: a node that restarted, or another process at the address of one that ended
	// (an initiator listens on a port it was given), would be refused. Such a channel is replaced by one with a
	// connection of its own, and dropped once nobody uses it.
	for (auto entry = state.channels.begin(); entry != state.channels.end();) {
		if (entry->first != address && entry->second.use_count() == 1 && entry->second->CheckHealth() != 0) {
			entry = state.channels.erase(entry);
		} else {
			++entry;
		}
	}
	auto entry = state.channels.find(address);
	if (entry != state.channels.end()) {
		if (entry->second->CheckHealth() == 0) {
			return entry->second;
		}
		state.channels.erase(entry);
	}
	brpc::ChannelOptions options;
	options.connection_group = std::to_string(++state.generation);
	options.protocol = "baidu_std";
	options.connection_type = "single";
	options.connect_timeout_ms = RPC_CONNECT_TIMEOUT_MS;
	options.timeout_ms = RPC_STATUS_TIMEOUT_MS;
	options.max_retry = 0;
	options.auth = &ClientAuthenticator();
	auto channel = make_shared_ptr<brpc::Channel>();
	if (channel->Init(address.c_str(), &options) != 0) {
		throw IOException("skein: cannot connect to node %s: the address does not resolve", address);
	}
	state.channels.emplace(address, channel);
	return channel;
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
	case brpc::ERPCTIMEDOUT:
	case ETIMEDOUT:
		return "skein: node " + address + " did not answer in time: " + cntl.ErrorText();
	default:
		return "skein: call to node " + address + " failed: " + cntl.ErrorText();
	}
}

} // namespace skein
