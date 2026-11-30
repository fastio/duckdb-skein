// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// stage_stops: which stages of a scan no reader needs any more, and telling their workers to stop them
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/subquery.hpp"

#include "duckdb/common/mutex.hpp"
#include "duckdb/common/set.hpp"

namespace skein {

class ScanWorker;

//! Which stages of a graph no reader needs any more. A stage is stopped once every task of every stage that reads
//! it has ended before it read all of its inputs, or was stopped itself; what the initiator reads (the GATHER of the
//! last stage) is never stopped this way. Each stage is returned once, by whichever call stops it.
class StageStopper {
public:
	explicit StageStopper(const StageGraph &graph);

	//! Task `task` of `stage` ended before its inputs were closed; returns the stages to stop now (each once),
	//! going up the inputs of every one of them
	vector<idx_t> ReaderEnded(idx_t stage, idx_t task);
	//! Every stage not ended yet: the initiator's reader stopped before the end of the graph
	vector<idx_t> All();

private:
	//! Stage `stage` reads nothing more: the stages it was the last reader of stop, and so on up their inputs;
	//! under `lock`
	void Ended(idx_t stage, vector<idx_t> &stopping);

	duckdb::mutex lock;
	//! Per stage: the stages that write what it reads, those that read what it writes (INITIATOR_STAGE for the
	//! initiator) and how many tasks it has
	vector<vector<idx_t>> producers;
	vector<vector<idx_t>> readers;
	vector<idx_t> task_counts;
	//! Per stage: the tasks that ended before their inputs were closed; whether all of them did (or it was
	//! stopped), and whether it was stopped
	vector<duckdb::set<idx_t>> ended_tasks;
	vector<bool> ended;
	vector<bool> stopped;
};

//! Hands what a StageStopper decides to the workers of a scan. What it decides before they are all there waits for
//! them; nothing is handed on once Disarm returned.
class StageStops {
public:
	explicit StageStops(const StageGraph &graph);

	//! From any thread
	void ReaderEnded(idx_t stage, idx_t task);
	void StopAll();
	//! The workers are there: what was decided goes to them now
	void Arm(vector<ScanWorker *> workers);
	//! Waits for what is being handed on
	void Disarm();

private:
	//! Under `lock`: workers do not call back into this on the calling thread
	void Send(const vector<idx_t> &stages);

	duckdb::mutex lock;
	StageStopper stopper;
	vector<ScanWorker *> targets;
	vector<idx_t> pending;
	bool armed = false;
	bool disarmed = false;
};

} // namespace skein
