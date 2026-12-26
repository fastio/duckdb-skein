// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// skein_running_statements_selftest(files): a statement over `files` that takes long runs on a connection of its
// own; this one finds it among the running statements and stops it.
//===----------------------------------------------------------------------===//
#ifdef SKEIN_TESTING

#include "skein/exec/running_statements.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"

#include <chrono>
#include <thread>

namespace skein {

using namespace duckdb;

string RunRunningStatementsSelftest(ClientContext &context, const string &files) {
	idx_t passed = 0;
	auto expect = [&](bool ok, const string &what) {
		if (!ok) {
			throw InternalException("skein running statements selftest: %s", what);
		}
		passed++;
	};
	auto &db = DatabaseInstance::GetDatabase(context);
	const auto before = RunningStatements::List().size();
	expect(!RunningStatements::Cancel("no-such-statement"), "a statement that does not run is cancelled");

	Connection connection(db);
	auto prepared = connection.Query("SET skein_local_workers = 2; SET skein_distribute_files = true; "
	                                 "SET skein_cascades_cost_config = '{\"exchange_fixed_overhead\": 0}'");
	expect(!prepared->HasError(),
	       "the session cannot be set up: " + (prepared->HasError() ? prepared->GetError() : string()));
	// (long enough to be found: every row costs a hash of some hundred kilobytes)
	const auto query = "SELECT count(*) FROM read_parquet(" + files + ") WHERE md5(repeat(id::VARCHAR, 100000)) <> ''";
	unique_ptr<QueryResult> result;
	std::thread runner([&]() { result = connection.Query(query); });

	RunningStatement found;
	bool listed = false;
	const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
	while (!listed && std::chrono::steady_clock::now() < deadline) {
		for (auto &statement : RunningStatements::List()) {
			if (statement.query == query && statement.scans > 0) {
				found = statement;
				listed = true;
			}
		}
		if (!listed) {
			std::this_thread::sleep_for(std::chrono::milliseconds(5));
		}
	}
	const bool cancelled = listed && RunningStatements::Cancel(found.id);
	runner.join();
	expect(listed, "the statement was not among the running ones; it ended with: " +
	                   (result->HasError() ? result->GetError() : string("a result")));
	expect(!found.queued && found.scans_running > 0, "the statement that runs a scan is not said to");
	expect(found.connection_id == connection.context->GetConnectionId(), "the statement is of another connection");
	expect(cancelled, "the statement could not be cancelled");
	expect(result->HasError() && result->GetErrorObject().Type() == ExceptionType::INTERRUPT,
	       "the cancelled statement ended with: " + (result->HasError() ? result->GetError() : string("a result")));
	expect(RunningStatements::List().size() == before, "the cancelled statement is still listed");
	expect(!RunningStatements::Cancel(found.id), "a statement that ended is cancelled");
	// its connection goes on
	auto next = connection.Query("SELECT count(*) FROM read_parquet(" + files + ")");
	expect(!next->HasError(),
	       "the statement after a cancelled one fails: " + (next->HasError() ? next->GetError() : string()));
	expect(RunningStatements::List().size() == before, "a statement that ended is still listed");
	return "ok: " + std::to_string(passed) + " checks";
}

} // namespace skein

#endif
