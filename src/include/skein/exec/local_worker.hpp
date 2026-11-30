// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// A worker in the initiator's own process: runs a sub-plan on its own connection
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/plan.hpp"
#include "skein/contracts/task.hpp"
#include "skein/exec/scan_worker.hpp"
#include "skein/exec/stage_driver.hpp"
#include "skein/exec/subplan.hpp"
#include "skein/planner/session.hpp"

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/main/connection.hpp"

#include <condition_variable>

namespace skein {

class GatherStream;
class ExchangeRun;
class LocalTaskSource;

class LocalWorker : public ScanWorker {
public:
	//! Starts executing `plan`, the plan of the scan's only stage as this execution runs it. Its rows go to `stream`
	//! as they are, followed by END_OF_STREAM or EXCEPTION. With `exchange` (a scan of several stages, its
	//! receivers registered already), the stages are those of the exchange and the rows those of the last one.
	LocalWorker(duckdb::DatabaseInstance &db, string node_id, duckdb::shared_ptr<DistributedScan> scan, string plan,
	            duckdb::shared_ptr<GatherStream> stream, duckdb::shared_ptr<LocalTaskSource> source,
	            duckdb::shared_ptr<SecretSource> secrets, duckdb::shared_ptr<const SessionSnapshot> session,
	            duckdb::unique_ptr<ExchangeRun> exchange = nullptr);
	//! Waits for the sub-plan to end
	~LocalWorker() override;

	void Cancel() override;
	void Wait() override;
	bool WaitUntil(std::chrono::steady_clock::time_point until) override;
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
	//! ExchangeRun::Release of its stages
	void ReleaseStage(idx_t stage, duckdb::shared_ptr<const duckdb::TableFilterSet> filters) override;
	//! ExchangeRun::Stop of its stages
	void StopStages(const vector<idx_t> &stages) override;
	//! ExchangeRun::BoundTopN of its stages
	void BoundTopN(idx_t stage, duckdb::shared_ptr<const duckdb::TableFilterSet> filters) override;

private:
	class Task;
	//! The sub-plan has ended with `outcome`: the stream gets its end
	void End(SubplanOutcome outcome);

	string node_id;
	duckdb::shared_ptr<DistributedScan> scan;
	string plan;
	duckdb::shared_ptr<GatherStream> stream;
	duckdb::shared_ptr<LocalTaskSource> source;
	duckdb::shared_ptr<SecretSource> secrets;
	duckdb::shared_ptr<const SessionSnapshot> session;
	//! Where its connections come from and go back to
	duckdb::shared_ptr<ConnectionPool> pool;
	//! Of a scan of one stage: its connection, and how long getting it took
	duckdb::unique_ptr<duckdb::Connection> connection;
	idx_t connect_us = 0;
	//! Of a scan of one stage: what steps its task again; set before the task runs
	DrivenTaskWaker waker;
	//! Of a scan of several stages: the stages, each on a connection of its own
	duckdb::unique_ptr<ExchangeRun> exchange;
	vector<duckdb::unique_ptr<duckdb::Connection>> stage_connections;
	duckdb::atomic<idx_t> rows {0};
	duckdb::atomic<idx_t> exchange_rows_out {0};
	duckdb::atomic<idx_t> exchange_rows_in {0};
	struct Ended {
		duckdb::mutex lock;
		std::condition_variable changed;
		bool ended = false;
	};
	//! Shared with whoever ends the sub-plan, who may still hold it when the worker is gone
	duckdb::shared_ptr<Ended> ended;
};

} // namespace skein
