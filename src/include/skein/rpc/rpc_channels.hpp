//===----------------------------------------------------------------------===//
// rpc-channels: this process's connections to other nodes
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/string.hpp"

#include <brpc/channel.h>
#include <brpc/controller.h>

namespace skein {

using duckdb::shared_ptr;
using duckdb::string;

//! How long a connection to a node may take to open
static constexpr int RPC_CONNECT_TIMEOUT_MS = 2000;
//! How long a node may take to answer Status
static constexpr int RPC_STATUS_TIMEOUT_MS = 5000;

//! The process-wide settings of brpc (TCP keepalive, logging), once, before its first server or channel
void InitRpcRuntime();

//! One brpc::Channel per peer address for the whole process; a channel keeps one connection to its node, which
//! every call to that node shares.
class ChannelCache {
public:
	//! Throws IOException when the address does not resolve
	static shared_ptr<brpc::Channel> Get(const string &address);
};

//! What every call sets on its controller: a CRC32C checksum over the message and its attachment
void PrepareCall(brpc::Controller &cntl, int timeout_ms);

//! The error of a failed call, in the words skein uses for a node that cannot be reached or refuses this one
string CallError(const brpc::Controller &cntl, const string &address);

} // namespace skein
