//===----------------------------------------------------------------------===//
// A worker in the initiator's own process: runs a sub-plan on its own connection
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/plan.hpp"
#include "skein/contracts/task.hpp"
#include "skein/exec/scan_worker.hpp"
#include "skein/planner/session.hpp"

#include "duckdb/common/atomic.hpp"
#include "duckdb/main/connection.hpp"

#include <thread>

namespace skein {

class GatherStream;
class ExchangeRun;
class LocalTaskSource;

class LocalWorker : public ScanWorker {
public:
	//! Starts executing `plan`, the scan's sub-plan as this execution runs it. Its rows go to `stream` as they are,
	//! followed by END_OF_STREAM or EXCEPTION. With `exchange` (a shuffled aggregate, its receiver registered
	//! already), `plan` is the producing stage and the rows are those of the consuming stage, none for a worker that
	//! only produces.
	LocalWorker(duckdb::DatabaseInstance &db, string node_id, duckdb::shared_ptr<DistributedScan> scan, string plan,
	            duckdb::shared_ptr<GatherStream> stream, duckdb::shared_ptr<LocalTaskSource> source,
	            duckdb::shared_ptr<SecretSource> secrets, duckdb::shared_ptr<const SessionSnapshot> session,
	            duckdb::unique_ptr<ExchangeRun> exchange = nullptr);
	//! Joins the worker thread
	~LocalWorker() override;

	void Cancel() override;
	idx_t Rows() const override {
		return rows;
	}
	idx_t ExchangeRowsOut() const override {
		return exchange_rows_out;
	}
	idx_t ExchangeRowsIn() const override {
		return exchange_rows_in;
	}
	string NodeId() override {
		return node_id;
	}

private:
	void Run();

	string node_id;
	duckdb::shared_ptr<DistributedScan> scan;
	string plan;
	duckdb::shared_ptr<GatherStream> stream;
	duckdb::shared_ptr<LocalTaskSource> source;
	duckdb::shared_ptr<SecretSource> secrets;
	duckdb::shared_ptr<const SessionSnapshot> session;
	duckdb::unique_ptr<duckdb::Connection> connection;
	//! Of a shuffled aggregate: both stages, the producing one on a connection of its own
	duckdb::unique_ptr<ExchangeRun> exchange;
	duckdb::unique_ptr<duckdb::Connection> producer_connection;
	duckdb::atomic<idx_t> rows {0};
	duckdb::atomic<idx_t> exchange_rows_out {0};
	duckdb::atomic<idx_t> exchange_rows_in {0};
	std::thread thread;
};

} // namespace skein
