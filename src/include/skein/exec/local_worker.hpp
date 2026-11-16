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

class QueueWorkerStream;

class LocalWorker : public ScanWorker {
public:
	//! Starts executing `plan`, the scan's sub-plan as this execution runs it. Its rows go to `stream`, followed
	//! by END_OF_STREAM or EXCEPTION.
	LocalWorker(duckdb::DatabaseInstance &db, string node_id, duckdb::shared_ptr<DistributedScan> scan,
	            string plan, duckdb::shared_ptr<QueueWorkerStream> stream, duckdb::shared_ptr<TaskSource> source,
	            duckdb::shared_ptr<SecretSource> secrets, duckdb::shared_ptr<const SessionSnapshot> session);
	//! Joins the worker thread
	~LocalWorker() override;

	void Cancel() override;
	idx_t Rows() const override {
		return rows;
	}
	const string &NodeId() const override {
		return node_id;
	}

private:
	void Run();

	string node_id;
	duckdb::shared_ptr<DistributedScan> scan;
	string plan;
	duckdb::shared_ptr<QueueWorkerStream> stream;
	duckdb::shared_ptr<TaskSource> source;
	duckdb::shared_ptr<SecretSource> secrets;
	duckdb::shared_ptr<const SessionSnapshot> session;
	duckdb::unique_ptr<duckdb::Connection> connection;
	duckdb::atomic<idx_t> rows {0};
	std::thread thread;
};

} // namespace skein
