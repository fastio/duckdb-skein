// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// rpc-server: the brpc server of a node
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/vector.hpp"

#include <cstdint>
#include <functional>
#include <utility>

namespace duckdb {
class DatabaseInstance;
} // namespace duckdb

namespace skein {

class ReceiverRegistry;
class ScanRegistry;
class SubqueryHost;

using duckdb::shared_ptr;
using duckdb::string;
using duckdb::unique_ptr;
using duckdb::vector;

//! The counters a node reports in Status, read when a call asks for them
using StatusCounters = std::function<vector<std::pair<string, int64_t>>()>;

//! Serves the calls of other nodes on `address`:`port`. Refuses connections without the cluster's credential and
//! serves none of brpc's built-in pages.
class RpcServer {
public:
	//! Throws IOException when it cannot listen. TransmitChunks delivers to `receivers`, by default the database's;
	//! the calls of workers reach the scans of `scans`, by default the database's. PrepareSubquery, ExecSubquery
	//! and CancelSubquery go to `host`, which answers them from threads of its own or of the rpc pool; without
	//! one the node runs no sub-query.
	RpcServer(duckdb::DatabaseInstance &db, const string &address, int port, const string &node_id,
	          StatusCounters counters, shared_ptr<ReceiverRegistry> receivers = nullptr,
	          shared_ptr<SubqueryHost> host = nullptr, shared_ptr<ScanRegistry> scans = nullptr);
	//! Closes every receiver, which answers every call it still holds, then stops and waits for the calls in
	//! progress
	~RpcServer();

	//! From now on the node calls itself `node_id` and runs sub-queries on `host`: for a server that is named
	//! after the port it got
	void Serve(const string &node_id, shared_ptr<SubqueryHost> host);

	//! host:port it listens on
	string Address() const;
	int Port() const;

private:
	struct State;
	unique_ptr<State> state;
};

} // namespace skein
