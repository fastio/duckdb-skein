// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// Small pieces the exchanges, the receivers and the workers of a node share
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/plan.hpp"

#include "duckdb/common/types/hash.hpp"

#include <chrono>
#include <functional>

namespace skein {

//! What a reader is told when the exchange it reads is cancelled before its producers ended
inline constexpr const char *EXCHANGE_CANCELLED_MESSAGE = "skein: the exchange was cancelled";

//! Microseconds on the steady clock: for durations and deadlines within this process, never for wall time
inline int64_t NowUs() {
	return std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now().time_since_epoch())
	    .count();
}

//! An end event for another bucket, route or reader; WorkerEvent cannot be copied because of its chunk
inline WorkerEvent CopyEnd(const WorkerEvent &end) {
	WorkerEvent result;
	result.node_id = end.node_id;
	result.kind = end.kind;
	result.exception_type = end.exception_type;
	result.message = end.message;
	return result;
}

//! Calls each of `callbacks`: the waiters a queue took out while it held its lock, called once it no longer does
inline void RunCallbacks(duckdb::vector<std::function<void()>> &callbacks) {
	for (auto &callback : callbacks) {
		callback();
	}
}

//! Rendezvous (highest random weight) hashing: of `count` candidates, the one whose `id(i)` + '\n' + `key` hashes
//! highest, the first of equals. A key stays with its candidate when others come or go, unless its own goes.
template <class ID>
idx_t RendezvousPick(idx_t count, const string &key, ID &&id) {
	D_ASSERT(count > 0);
	idx_t best = 0;
	duckdb::hash_t best_hash = 0;
	for (idx_t i = 0; i < count; i++) {
		auto candidate = id(i) + '\n' + key;
		auto hash = duckdb::Hash(candidate.c_str(), candidate.size());
		if (i == 0 || hash > best_hash) {
			best = i;
			best_hash = hash;
		}
	}
	return best;
}

} // namespace skein
