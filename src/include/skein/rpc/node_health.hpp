// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// node-health: the nodes of this process's clusters that failed lately
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/mutex.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/unordered_map.hpp"

#include <cstdint>

namespace skein {

using duckdb::idx_t;
using duckdb::string;

//! A node that failed is skipped for min(60 s, 5 s x 2^(failures in a row - 1)); one success clears it, and a node
//! with no new failure for 5 minutes is forgotten.
class NodeHealth {
public:
	static constexpr int64_t FIRST_BACKOFF_MS = 5000;
	static constexpr int64_t MAX_BACKOFF_MS = 60000;
	static constexpr int64_t FORGET_AFTER_MS = 5 * 60 * 1000;

	//! The one of this process
	static NodeHealth &Instance();

	//! `error`: why, kept for whoever skips the node
	void Failed(const string &address, const string &error = string());
	void Succeeded(const string &address);
	bool ShouldSkip(const string &address) const;
	//! Why the node last failed; empty when it did not, or nobody said
	string LastError(const string &address) const;

	//! At a time given in milliseconds of a steady clock
	void Failed(const string &address, int64_t now_ms, const string &error = string());
	bool ShouldSkip(const string &address, int64_t now_ms) const;
	//! Nodes with a failure that is not forgotten yet
	idx_t Size(int64_t now_ms);

	static int64_t NowMs();

private:
	struct Entry {
		idx_t failures = 0;
		int64_t last_failure_ms = 0;
		int64_t skip_until_ms = 0;
		string error;
	};
	void Forget(int64_t now_ms);

	mutable duckdb::mutex lock;
	duckdb::unordered_map<string, Entry> entries;
};

} // namespace skein
