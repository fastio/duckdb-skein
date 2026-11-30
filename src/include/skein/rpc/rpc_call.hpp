// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// rpc-call: the shapes of the calls a node makes to other nodes that are not answered on the calling thread
//
// A call made with a done of its own owns itself until brpc has run it (UnansweredCall, SendUnanswered); calls made
// to several nodes at once are all under way before the first is waited for (CallAll).
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/errors.hpp"
#include "skein/rpc/rpc_channels.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/vector.hpp"

#include <brpc/callback.h>
#include <brpc/channel.h>
#include <brpc/controller.h>

#include <exception>

namespace skein {

//! A call and what it takes and gives; the channel is held until the call has ended
template <class REQUEST, class RESPONSE>
struct RpcCall {
	duckdb::shared_ptr<brpc::Channel> channel;
	brpc::Controller cntl;
	REQUEST request;
	RESPONSE response;
};

//! A call nobody waits for: brpc runs it as its done once the call has ended, which frees it
template <class REQUEST, class RESPONSE>
struct UnansweredCall : public RpcCall<REQUEST, RESPONSE>, public google::protobuf::Closure {
	void Run() override {
		delete this;
	}
};

//! Makes a call nobody waits for to `address`, on its CONTROL channel within RPC_STATUS_TIMEOUT_MS: `fill(call)`
//! sets its request (and attachment), `issue(channel, call)` makes it with `call` as its done. A node that cannot be
//! reached, or a request that cannot be made, loses the call as one that does not arrive would be; that is counted
//! (CountSwallowed).
template <class REQUEST, class RESPONSE, class FILL, class ISSUE>
void SendUnanswered(const string &address, FILL &&fill, ISSUE &&issue) {
	auto call = duckdb::make_uniq<UnansweredCall<REQUEST, RESPONSE>>();
	try {
		call->channel = ChannelCache::Get(address, ChannelKind::CONTROL);
		fill(*call);
	} catch (std::exception &) {
		CountSwallowed();
		return;
	}
	PrepareCall(call->cntl, RPC_STATUS_TIMEOUT_MS);
	auto channel = call->channel;
	// (the call may have ended, and be gone, before `issue` returns)
	issue(*channel, call.release());
}

//! Makes a call to each of `count` targets and waits for all of them, every one under way before the first is
//! waited for. `start(i)` makes the call of target i with brpc::DoNothing() as its done and returns it, or null for
//! none; what it throws is the error of target i, in `errors` (of `count` entries).
template <class CALL, class START>
duckdb::vector<duckdb::unique_ptr<CALL>> CallAll(idx_t count, duckdb::vector<string> &errors, START &&start) {
	D_ASSERT(errors.size() == count);
	duckdb::vector<duckdb::unique_ptr<CALL>> calls(count);
	for (idx_t i = 0; i < count; i++) {
		try {
			calls[i] = start(i);
		} catch (std::exception &ex) {
			errors[i] = duckdb::ErrorData(ex).RawMessage();
		}
	}
	for (auto &call : calls) {
		if (call) {
			brpc::Join(call->cntl.call_id());
		}
	}
	return calls;
}

} // namespace skein
