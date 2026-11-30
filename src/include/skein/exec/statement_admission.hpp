// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// statement_admission: how many distributed statements this node starts at a time
//
// A statement takes a place before the first of its distributed scans starts and keeps it until it has ended: all
// its scans run under the one place, so that none of them waits for another. The statements that find no place
// wait in the order they came. They wait without a thread: a gather that has no place parks its task
// (GatherFunction) and is called back when a place may be free.
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/storage/object_cache.hpp"

#include <functional>
#include <list>

namespace duckdb {
class DatabaseInstance;
} // namespace duckdb

namespace skein {

using duckdb::idx_t;
using duckdb::string;
using duckdb::vector;

//! The places of skein_max_statements of this database. Lives in its object cache.
class StatementAdmission : public duckdb::ObjectCacheEntry {
public:
	static duckdb::shared_ptr<StatementAdmission> Get(duckdb::DatabaseInstance &db);

	static string ObjectType() {
		return "skein_statement_admission";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	duckdb::optional_idx GetEstimatedCacheMemory() const override {
		return duckdb::optional_idx();
	}

	//! True when `statement` holds a place: it had one, or one of `limit` (0: no limit) is free and no statement
	//! waits before it. Otherwise the statement waits in line, and `on_change`, when given, is called once, on
	//! another thread or after this returned, when a place may be free or Wake is called: the caller asks again
	//! then. It is not called when this returns true.
	bool TryEnter(const string &statement, idx_t limit, std::function<void()> on_change = nullptr);
	//! The statement ended: its place is free and it waits no more. What it was to be called back with is dropped.
	void Leave(const string &statement);
	//! Calls back what waits for `statement`, which asks again (its time to wait is up)
	void Wake(const string &statement);

	//! Statements that hold a place now, those that wait for one, and how many ever had to wait
	idx_t Running();
	idx_t Queued();
	idx_t QueuedTotal();

private:
	struct Waiting {
		string statement;
		vector<std::function<void()>> on_change;
	};
	//! Takes what every waiting statement is called back with; under the lock
	void TakeCallbacks(vector<std::function<void()>> &result);

	duckdb::mutex lock;
	duckdb::set<string> admitted;
	//! In the order they came
	std::list<Waiting> waiting;
	idx_t queued_total = 0;
};

} // namespace skein
