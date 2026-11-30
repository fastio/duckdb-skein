// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// rpc-protocol: the version of the calls between nodes and the build a node runs
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/string.hpp"

#include <cstdint>

namespace skein {

using duckdb::string;

//! Bumped on any incompatible change of the calls between nodes or of what they carry. A node runs no sub-query of
//! an initiator with another version, and an initiator leaves such a node out.
static constexpr uint32_t SKEIN_PROTOCOL_VERSION = 29;

//! What a node says about its build in Status, and what an initiator sends along with every sub-query
struct NodeBuild {
	uint32_t protocol_version = SKEIN_PROTOCOL_VERSION;
	string duckdb_version;
	string duckdb_source_id;
	string skein_version;
	string node_id;
};

//! The build of this process, under the name `node_id`
NodeBuild LocalBuild(const string &node_id);
//! Empty when `peer` runs a build this one can work with, otherwise how the two differ, the peer's side first
string BuildMismatch(const NodeBuild &peer);
#ifdef SKEIN_TESTING
//! skein_test_version: the skein version this process claims from now on; empty: its own
void SetTestSkeinVersion(const string &version);
#endif

} // namespace skein
