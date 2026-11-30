// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// stage_gates: when the initiator lets the stages that wait for runtime filters run, and with which filters
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/subquery.hpp"

#include "duckdb/common/mutex.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/planner/table_filter_set.hpp"

#include <chrono>
#include <condition_variable>
#include <functional>

namespace skein {

struct CollectedFilter;
class TimedTask;

//! The stages of a scan that start after runtime filters (StageSpec::start_after), as the initiator sees them. A
//! stage is let run once every task of the stages that write the exchanges of its filters has reported, with the
//! union of what they collected, or without them once StageGraph::filter_wait_ms has passed since the workers were
//! started. The filters of a stage let run without them are still collected: once complete, they go to `late`.
//! Made with make_shared_ptr: the timer of that wait holds it weakly.
class StageGates : public duckdb::enable_shared_from_this<StageGates> {
public:
	//! Lets stage `stage` run on every worker. `filters`: keyed by position in the columns of its scan; null when it
	//! runs without them. `empty`: the build side of a filter has no row, and the scan has none to return.
	using ReleaseCallback =
	    std::function<void(idx_t stage, duckdb::shared_ptr<const duckdb::TableFilterSet> filters, bool empty)>;

	//! `release` and `late` are called without a lock held, never after Stop. `late` (as `release`) gets the
	//! filters of a stage that was let run without them, once they are complete; not when there are none.
	StageGates(const StageGraph &graph, ReleaseCallback release, ReleaseCallback late = nullptr);
	//! Stop
	~StageGates();

	//! Whether a stage of `graph` waits
	static bool Needed(const StageGraph &graph);
	//! The workers are about to start: the wait counts from now
	void Start();
	//! Every worker has started: the stages whose filters are complete run now, the others once they are or at
	//! their time
	void Arm();
	//! A task of the stage that writes the exchange of `filter` has written all its rows, and collected `values`
	//! (CollectedFilter::Encode; a filter without them, or with values that cannot be read, is left out); from any
	//! thread
	void Report(idx_t filter, idx_t task, const string &values);
	//! Lets no more stages run; waits for the releases under way
	void Stop();
	//! How long stage `stage` waited until it was let run; 0 for one that does not wait or was not let run
	idx_t WaitUs(idx_t stage);
	//! The columns of the scan of stage `stage` it was let run with filters on
	idx_t FilterColumns(idx_t stage);
	//! Why a filter of stage `stage` was used with fewer parts than collected, or not at all: "in-overflow" (too
	//! many distinct values, the range and the bloom filter are used), then "bloom-over-limit" (more keys than its
	//! bloom filter can take) or "bloom-fpp" (the bloom filter takes too many other keys for them) when the bloom
	//! filter is left out too, or "task-unreadable" (a task's values could not be read: the filter lets every row
	//! through), or "filter-unbuildable" (the values were read, but making the filter of them failed: it is left
	//! out); of the filters that were, joined with ','. Empty when none was.
	string Degraded(idx_t stage);

private:
	struct Release {
		idx_t stage;
		duckdb::shared_ptr<const duckdb::TableFilterSet> filters;
		bool empty = false;
		//! The stage runs already, without these filters
		bool late = false;
		//! As Degraded
		string degraded;
	};
	//! The stages that may run now and are not running yet, marked as running, with their filters, and those let
	//! run without their filters that are complete now; under `lock`
	vector<Release> Ready(bool expired);
	//! The filters of stage `stage`, all of which are complete; under `lock`. `late`: the stage runs without them.
	Release FiltersOfStage(idx_t stage, bool late);
	//! Whether a stage still waits for filter `filter`, before it runs or (with `late`) to get it late; under
	//! `lock`
	bool Wanted(idx_t filter) const;
	void Run(vector<Release> releases, duckdb::unique_lock<duckdb::mutex> &guard);
	//! On a thread of the rpc pool once StageGraph::filter_wait_ms has passed after Start (the timer Arm sets): the
	//! stages still waiting run without the filters that are not complete
	void Expire();

	ReleaseCallback release;
	ReleaseCallback late;
	std::chrono::milliseconds wait;
	vector<RuntimeFilterSpec> specs;
	//! Per filter: the types of its keys
	vector<vector<duckdb::LogicalType>> key_types;
	duckdb::mutex lock;
	std::condition_variable changed;
	//! Per filter: the tasks of the stage that writes its exchange, those that reported, the union of what they
	//! collected, and whether one of them had nothing to go by
	vector<idx_t> expected;
	vector<duckdb::set<idx_t>> reported;
	vector<duckdb::unique_ptr<CollectedFilter>> collected;
	vector<bool> unusable;
	//! Per stage: the filters it waits for, whether it runs, how long it waited and on how many columns it was
	//! filtered
	vector<vector<idx_t>> waits;
	vector<bool> released;
	//! Per stage: let run without its filters, which are not complete yet, and get them late once they are (never
	//! without `late`)
	vector<bool> awaiting_late;
	vector<idx_t> wait_us;
	vector<idx_t> filter_columns;
	vector<string> degraded;
	std::chrono::steady_clock::time_point started;
	bool armed = false;
	bool stopped = false;
	//! Calls of `release` and `late` under way
	idx_t releasing = 0;
	//! Set by Arm while a stage waits; Stop takes it back
	duckdb::unique_ptr<TimedTask> timer;
};

} // namespace skein
