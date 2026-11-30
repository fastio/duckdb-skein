// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/rpc/protocol.hpp"

#include "skein/contracts/contracts.hpp"

#include "duckdb/common/mutex.hpp"
#include "duckdb/main/database.hpp"

namespace skein {

using namespace duckdb;

#ifdef SKEIN_TESTING
namespace {

struct TestVersion {
	mutex lock;
	string version;
};

//! Never destroyed: a node checks the build of a sub-query on its own thread, which may run while the process exits
TestVersion &Test() {
	static auto test = new TestVersion();
	return *test;
}

} // namespace

void SetTestSkeinVersion(const string &version) {
	auto &test = Test();
	lock_guard<mutex> guard(test.lock);
	test.version = version;
}
#endif

NodeBuild LocalBuild(const string &node_id) {
	NodeBuild build;
	build.protocol_version = SKEIN_PROTOCOL_VERSION;
	build.duckdb_version = DuckDB::LibraryVersion();
	build.duckdb_source_id = DuckDB::SourceID();
	build.skein_version = SKEIN_VERSION;
#ifdef SKEIN_TESTING
	{
		auto &test = Test();
		lock_guard<mutex> guard(test.lock);
		if (!test.version.empty()) {
			build.skein_version = test.version;
		}
	}
#endif
	build.node_id = node_id;
	return build;
}

string BuildMismatch(const NodeBuild &peer) {
	auto mine = LocalBuild("");
	if (peer.protocol_version != mine.protocol_version) {
		return "it speaks protocol version " + std::to_string(peer.protocol_version) + ", this node " +
		       std::to_string(mine.protocol_version);
	}
	// Sub-plans are serialized DuckDB plans: they are only valid between identical builds.
	if (peer.duckdb_source_id != mine.duckdb_source_id || peer.duckdb_version != mine.duckdb_version) {
		return "it is built on DuckDB " + peer.duckdb_version + " (" + peer.duckdb_source_id + "), this node on " +
		       mine.duckdb_version + " (" + mine.duckdb_source_id + ")";
	}
	if (peer.skein_version != mine.skein_version) {
		return "it runs skein " + peer.skein_version + ", this node " + mine.skein_version;
	}
	return string();
}

} // namespace skein
