// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/exec/stage_stops.hpp"

#include "skein/exec/scan_worker.hpp"

#include <algorithm>

namespace skein {

using namespace duckdb;

//===--------------------------------------------------------------------===//
// StageStopper
//===--------------------------------------------------------------------===//
StageStopper::StageStopper(const StageGraph &graph) {
	const auto count = graph.stages.size();
	producers.resize(count);
	readers.resize(count);
	ended_tasks.resize(count);
	ended.assign(count, false);
	stopped.assign(count, false);
	for (auto &stage : graph.stages) {
		task_counts.push_back(stage.placement == Placement::SINGLE ? 1 : stage.task_count);
	}
	for (auto &exchange : graph.exchanges) {
		if (exchange.producer >= count) {
			continue;
		}
		auto &out = readers[exchange.producer];
		if (std::find(out.begin(), out.end(), exchange.consumer) == out.end()) {
			out.push_back(exchange.consumer);
		}
		if (exchange.consumer < count) {
			auto &in = producers[exchange.consumer];
			if (std::find(in.begin(), in.end(), exchange.producer) == in.end()) {
				in.push_back(exchange.producer);
			}
		}
	}
}

vector<idx_t> StageStopper::ReaderEnded(idx_t stage, idx_t task) {
	lock_guard<mutex> guard(lock);
	vector<idx_t> stopping;
	if (stage >= ended.size() || ended[stage] || stopped[stage]) {
		return stopping;
	}
	ended_tasks[stage].insert(task);
	if (ended_tasks[stage].size() >= task_counts[stage]) {
		Ended(stage, stopping);
	}
	return stopping;
}

void StageStopper::Ended(idx_t stage, vector<idx_t> &stopping) {
	ended[stage] = true;
	for (auto producer : producers[stage]) {
		if (ended[producer] || stopped[producer]) {
			continue;
		}
		bool unread = true;
		for (auto reader : readers[producer]) {
			unread = unread && reader < ended.size() && ended[reader];
		}
		if (!unread) {
			continue;
		}
		stopped[producer] = true;
		stopping.push_back(producer);
		Ended(producer, stopping);
	}
}

vector<idx_t> StageStopper::All() {
	lock_guard<mutex> guard(lock);
	vector<idx_t> stopping;
	for (idx_t s = 0; s < ended.size(); s++) {
		if (!ended[s] && !stopped[s]) {
			ended[s] = true;
			stopped[s] = true;
			stopping.push_back(s);
		}
	}
	return stopping;
}

//===--------------------------------------------------------------------===//
// StageStops
//===--------------------------------------------------------------------===//
StageStops::StageStops(const StageGraph &graph) : stopper(graph) {
}

void StageStops::ReaderEnded(idx_t stage, idx_t task) {
	lock_guard<mutex> guard(lock);
	Send(stopper.ReaderEnded(stage, task));
}

void StageStops::StopAll() {
	lock_guard<mutex> guard(lock);
	Send(stopper.All());
}

void StageStops::Arm(vector<ScanWorker *> workers) {
	lock_guard<mutex> guard(lock);
	if (disarmed) {
		return;
	}
	targets = std::move(workers);
	armed = true;
	Send(pending);
	pending.clear();
}

void StageStops::Disarm() {
	lock_guard<mutex> guard(lock);
	disarmed = true;
	armed = false;
	targets.clear();
	pending.clear();
}

void StageStops::Send(const vector<idx_t> &stages) {
	if (stages.empty() || disarmed) {
		return;
	}
	if (!armed) {
		pending.insert(pending.end(), stages.begin(), stages.end());
		return;
	}
	for (auto worker : targets) {
		worker->StopStages(stages);
	}
}

} // namespace skein
