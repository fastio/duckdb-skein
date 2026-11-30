// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// One worker of a running distributed scan, as the coordinator sees it
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/vector.hpp"

#include <chrono>

namespace duckdb {
class TableFilterSet;
} // namespace duckdb

namespace skein {

//! How long a stage took to start on a worker, in microseconds: getting its connection, applying the initiator's
//! session, decoding its plan, adding the join filters, planning it physically, and setting up its executor
struct StageStartTimes {
	duckdb::idx_t connect_us = 0, session_us = 0, plan_us = 0, join_filter_us = 0, physical_us = 0, exec_us = 0;
};

//! What one stage of a worker's sub-query exchanged: the rows it sent to the stage that reads it, and those it
//! read from the stages before it; `bytes_out`: the bytes of the rows it sent; `spill_bytes`: the bytes of them
//! that waited for a slow reader in the buffer manager, and those its query wrote to temp_directory;
//! `late_filter_splits`: the splits its scan opened with runtime filters that came after it started;
//! `topn_filter_splits`: those it opened with the bound of its top-n; `start`: how it started, when `has_start` (it
//! ran on the worker)
struct StageRows {
	duckdb::idx_t out = 0;
	duckdb::idx_t in = 0;
	duckdb::idx_t bytes_out = 0;
	duckdb::idx_t spill_bytes = 0;
	duckdb::idx_t late_filter_splits = 0;
	duckdb::idx_t topn_filter_splits = 0;
	bool has_start = false;
	StageStartTimes start;
	//! It ended before it was through because no reader needed its rows any more
	bool stopped = false;
};

//! Started by its constructor; ends by putting END_OF_STREAM or EXCEPTION into the scan's stream. The destructor
//! waits for it.
class ScanWorker {
public:
	virtual ~ScanWorker() = default;
	//! Stops the sub-query as fast as possible; returns immediately
	virtual void Cancel() = 0;
	//! Waits until the sub-query has ended
	virtual void Wait() = 0;
	//! Waits until the sub-query has ended, or until `until`; whether it has ended
	virtual bool WaitUntil(std::chrono::steady_clock::time_point until) = 0;
	virtual duckdb::idx_t Rows() const = 0;
	//! Of a sub-query with more than one stage that ended in order: the rows its stages put into the exchange and
	//! those they read from it, all stages together; 0 otherwise
	virtual duckdb::idx_t ExchangeRowsOut() const {
		return 0;
	}
	virtual duckdb::idx_t ExchangeRowsIn() const {
		return 0;
	}
	//! The name the worker asks for splits under: its node, or node~n for the n-th sub-query that took over from a
	//! worker that was lost
	virtual duckdb::string NodeId() = 0;
	//! The workers this one took over from, lost before any of their rows arrived
	virtual duckdb::vector<duckdb::string> Lost() {
		return {};
	}
	//! host:port of the node the sub-query runs on now; empty for a worker of this process and once it has ended
	virtual duckdb::string Address() {
		return duckdb::string();
	}
	//! The node at `address` does not answer any more (`error` says so): when the sub-query still runs there it is
	//! given up as if the connection to the node had been lost
	virtual void Abandon(const duckdb::string &address, const duckdb::string &error) {
	}
	//! Stage `stage` of the sub-query, which waits for runtime filters, may run; with `filters` (may be null) on its
	//! scan. A stage that runs already takes the filters for the splits it opens from then on. Returns immediately;
	//! nothing happens when the sub-query has ended.
	virtual void ReleaseStage(duckdb::idx_t stage, duckdb::shared_ptr<const duckdb::TableFilterSet> filters) {
	}
	//! The stages `stages` of the sub-query stop: no reader needs their rows any more (ExchangeRun::Stop). Returns
	//! immediately; nothing happens when the sub-query has ended.
	virtual void StopStages(const duckdb::vector<duckdb::idx_t> &stages) {
	}
	//! The tightest bound of the top-n of stage `stage` any task reported, as `filters` of its scan
	//! (ExchangeRun::BoundTopN). Returns immediately; nothing happens when the sub-query has ended.
	virtual void BoundTopN(duckdb::idx_t stage, duckdb::shared_ptr<const duckdb::TableFilterSet> filters) {
	}
	//! The same per stage, in the order of the scan's stages; empty until such a sub-query has ended in order
	duckdb::vector<StageRows> Stages() const {
		duckdb::lock_guard<duckdb::mutex> guard(stages_lock);
		return stages;
	}
	//! Of a sub-query that ended in order: the peak of what its statement held on the worker's node until then,
	//! every sub-query of the statement there together; 0 otherwise
	duckdb::idx_t PeakMemoryBytes() const {
		duckdb::lock_guard<duckdb::mutex> guard(stages_lock);
		return peak_memory_bytes;
	}

protected:
	void SetStages(duckdb::vector<StageRows> rows) {
		duckdb::lock_guard<duckdb::mutex> guard(stages_lock);
		stages = std::move(rows);
	}
	void SetPeakMemoryBytes(duckdb::idx_t bytes) {
		duckdb::lock_guard<duckdb::mutex> guard(stages_lock);
		peak_memory_bytes = bytes;
	}

private:
	mutable duckdb::mutex stages_lock;
	duckdb::vector<StageRows> stages;
	duckdb::idx_t peak_memory_bytes = 0;
};

} // namespace skein
