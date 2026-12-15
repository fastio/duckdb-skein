// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// rpc-channels: this process's connections to other nodes
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/string.hpp"

#include <brpc/channel.h>
#include <brpc/controller.h>

#include <functional>

namespace skein {

using duckdb::idx_t;
using duckdb::shared_ptr;
using duckdb::string;

//! How long a connection to a node may take to open
static constexpr int RPC_CONNECT_TIMEOUT_MS = 2000;
//! How long a node may take to answer Status
static constexpr int RPC_STATUS_TIMEOUT_MS = 5000;

//! The largest message with its attachment a node reads (brpc's max_body_size, 64 MiB unless set)
static constexpr uint64_t RPC_MAX_BODY_BYTES = 2147483648ULL;
//! Bytes that may wait to be written to one connection before calls on it fail as overcrowded (brpc's
//! socket_max_unwritten_bytes, 64 MiB unless set)
static constexpr int64_t RPC_MAX_UNWRITTEN_BYTES = 1073741824LL;
//! A channel nobody holds and nobody asked for in this long is dropped, and its connection with it. A call that
//! is under way holds its channel.
static constexpr int64_t CHANNEL_IDLE_EXPIRE_MS = 3600 * 1000;

//! The process-wide settings of brpc (TCP keepalive, the two limits above, logging), once, before its first
//! server or channel
void InitRpcRuntime();

//! Broken and idle channels are looked for at most this often
static constexpr int64_t CHANNEL_SWEEP_INTERVAL_MS = 10 * 1000;

//! What a channel carries. Small calls do not wait behind the batches of rows written to the same connection.
enum class ChannelKind : uint8_t {
	DATA = 0,    //!< TransmitChunks and ExecSubquery
	CONTROL = 1, //!< every other call
};

//! Two brpc::Channels per peer address for the whole process, one of each kind; a channel keeps one connection to
//! its node, which every call of its kind to that node shares.
class ChannelCache {
public:
	//! Throws IOException when the address does not resolve. A broken channel is replaced. Once every
	//! CHANNEL_SWEEP_INTERVAL_MS this also drops the other channels that nobody holds and that are broken or idle
	//! for CHANNEL_IDLE_EXPIRE_MS; between two sweeps it looks at the one channel only. Whoever makes a call keeps
	//! the channel until the call's completion callback has run, so a channel with a call under way counts as held.
	static shared_ptr<brpc::Channel> Get(const string &address, ChannelKind kind);
	//! Drops every channel: the next call to a node makes a new one, with a connection of its own. A call under
	//! way keeps the channel it holds.
	static void Clear();
	//! Whether there is a channel of `kind` to `address`
	static bool Holds(const string &address, ChannelKind kind);
	//! Channels kept now
	static idx_t Size();
	//! How often the channels were looked over for broken and idle ones
	static idx_t Sweeps();
	//! The clock idle channels and sweeps are measured by, in milliseconds; an empty function brings the real one
	//! back. The time to the next sweep starts anew.
	static void SetClock(std::function<int64_t()> clock);
};

//! What every call sets on its controller: a CRC32C checksum over the message and its attachment
void PrepareCall(brpc::Controller &cntl, int timeout_ms);

//! The error of a failed call, in the words skein uses for a node that cannot be reached or refuses this one
string CallError(const brpc::Controller &cntl, const string &address);

//! Whether a call failed because its node is not there (any more): it cannot be connected to, or the connection
//! broke or was closed under the call. Any other failure is of a node that is there and could not take the call.
bool PeerGone(const brpc::Controller &cntl);

} // namespace skein
