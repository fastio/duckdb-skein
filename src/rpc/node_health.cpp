// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/rpc/node_health.hpp"

#include <chrono>

namespace skein {

using namespace duckdb;

NodeHealth &NodeHealth::Instance() {
	// never destroyed: the calls of a scan may still end while the process exits
	static auto health = new NodeHealth();
	return *health;
}

int64_t NodeHealth::NowMs() {
	return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now().time_since_epoch())
	    .count();
}

void NodeHealth::Failed(const string &address, const string &error) {
	Failed(address, NowMs(), error);
}

string NodeHealth::LastError(const string &address) const {
	lock_guard<mutex> guard(lock);
	auto entry = entries.find(address);
	return entry == entries.end() ? string() : entry->second.error;
}

bool NodeHealth::ShouldSkip(const string &address) const {
	return ShouldSkip(address, NowMs());
}

void NodeHealth::Failed(const string &address, int64_t now_ms, const string &error) {
	lock_guard<mutex> guard(lock);
	Forget(now_ms);
	auto &entry = entries[address];
	entry.failures++;
	if (!error.empty()) {
		entry.error = error;
	}
	entry.last_failure_ms = now_ms;
	int64_t backoff = FIRST_BACKOFF_MS;
	for (idx_t i = 1; i < entry.failures && backoff < MAX_BACKOFF_MS; i++) {
		backoff *= 2;
	}
	entry.skip_until_ms = now_ms + MinValue(backoff, MAX_BACKOFF_MS);
}

void NodeHealth::Succeeded(const string &address) {
	lock_guard<mutex> guard(lock);
	entries.erase(address);
}

bool NodeHealth::ShouldSkip(const string &address, int64_t now_ms) const {
	lock_guard<mutex> guard(lock);
	auto entry = entries.find(address);
	return entry != entries.end() && now_ms < entry->second.skip_until_ms;
}

idx_t NodeHealth::Size(int64_t now_ms) {
	lock_guard<mutex> guard(lock);
	Forget(now_ms);
	return entries.size();
}

void NodeHealth::Forget(int64_t now_ms) {
	for (auto entry = entries.begin(); entry != entries.end();) {
		if (now_ms - entry->second.last_failure_ms >= FORGET_AFTER_MS) {
			entry = entries.erase(entry);
		} else {
			++entry;
		}
	}
}

} // namespace skein
