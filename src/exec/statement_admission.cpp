// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/exec/statement_admission.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/main/database.hpp"

#include <algorithm>

namespace skein {

using namespace duckdb;

shared_ptr<StatementAdmission> StatementAdmission::Get(DatabaseInstance &db) {
	auto admission = db.GetObjectCache().GetOrCreate<StatementAdmission>(ObjectType());
	if (!admission) {
		throw InternalException("skein: the object cache holds something else under \"%s\"", ObjectType());
	}
	return admission;
}

void StatementAdmission::TakeCallbacks(vector<std::function<void()>> &result) {
	for (auto &entry : waiting) {
		for (auto &callback : entry.on_change) {
			result.push_back(std::move(callback));
		}
		entry.on_change.clear();
	}
}

bool StatementAdmission::TryEnter(const string &statement, idx_t limit, std::function<void()> on_change) {
	vector<std::function<void()>> wake;
	{
		lock_guard<mutex> guard(lock);
		if (admitted.count(statement)) {
			return true;
		}
		auto entry = std::find_if(waiting.begin(), waiting.end(),
		                          [&](const Waiting &other) { return other.statement == statement; });
		const bool first = entry == waiting.begin();
		if (limit > 0 && (!first || admitted.size() >= limit)) {
			if (entry == waiting.end()) {
				waiting.push_back({statement, {}});
				entry = std::prev(waiting.end());
				queued_total++;
			}
			if (on_change) {
				entry->on_change.push_back(std::move(on_change));
			}
			return false;
		}
		admitted.insert(statement);
		if (entry != waiting.end()) {
			// (its other threads see that it holds a place now)
			wake = std::move(entry->on_change);
			waiting.erase(entry);
		}
		// (the next in line may have a place too)
		TakeCallbacks(wake);
	}
	for (auto &callback : wake) {
		callback();
	}
	return true;
}

void StatementAdmission::Leave(const string &statement) {
	vector<std::function<void()>> wake;
	{
		lock_guard<mutex> guard(lock);
		auto entry = std::find_if(waiting.begin(), waiting.end(),
		                          [&](const Waiting &other) { return other.statement == statement; });
		const bool waited = entry != waiting.end();
		if (waited) {
			waiting.erase(entry);
		}
		if (!admitted.erase(statement) && !waited) {
			return;
		}
		TakeCallbacks(wake);
	}
	for (auto &callback : wake) {
		callback();
	}
}

void StatementAdmission::Wake(const string &statement) {
	vector<std::function<void()>> wake;
	{
		lock_guard<mutex> guard(lock);
		for (auto &entry : waiting) {
			if (entry.statement == statement) {
				wake = std::move(entry.on_change);
				entry.on_change.clear();
			}
		}
	}
	for (auto &callback : wake) {
		callback();
	}
}

idx_t StatementAdmission::Running() {
	lock_guard<mutex> guard(lock);
	return admitted.size();
}

idx_t StatementAdmission::Queued() {
	lock_guard<mutex> guard(lock);
	return waiting.size();
}

idx_t StatementAdmission::QueuedTotal() {
	lock_guard<mutex> guard(lock);
	return queued_total;
}

} // namespace skein
