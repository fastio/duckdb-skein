// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// topn_bounds: the tightest bound of the top-n of each stage that filters its scan by it, sent to the workers
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/subquery.hpp"

#include "duckdb/common/mutex.hpp"
#include "duckdb/common/types/value.hpp"

namespace skein {

class ScanWorker;

//! Sends the workers of a scan the tightest bound of the top-n of each stage that has one that filters its scan
//! (StageSpec::topn). What is tighter before they are all there waits for them; nothing is sent once Disarm
//! returned.
class TopNBounds {
public:
	explicit TopNBounds(const StageGraph &graph);
	~TopNBounds();

	static bool Needed(const StageGraph &graph);

	//! From any thread: a task of stage `stage` reported the bound of its top-n
	void Report(idx_t stage, const duckdb::Value &value);
	void Arm(vector<ScanWorker *> workers);
	void Disarm();

private:
	//! The tightest bound the tasks of one stage reported
	class Threshold;

	//! Under `lock`: workers do not call back into this on the calling thread
	void Send(idx_t stage);

	duckdb::mutex lock;
	//! Per stage: the bound of its top-n, null for a stage without one; the position of the column it filters
	vector<duckdb::unique_ptr<Threshold>> thresholds;
	vector<idx_t> positions;
	//! Per stage: its bound got tighter before the workers were there
	vector<bool> pending;
	vector<ScanWorker *> targets;
	bool armed = false;
	bool disarmed = false;
};

} // namespace skein
