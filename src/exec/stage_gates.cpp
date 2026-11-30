// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/exec/stage_gates.hpp"

#include "skein/errors.hpp"
#include "skein/exec/filter_collector.hpp"
#include "skein/planner/runtime_filter.hpp"
#include "skein/rpc/rpc_pool.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"

#include <algorithm>

namespace skein {

using namespace duckdb;

//===--------------------------------------------------------------------===//
// StageGates
//===--------------------------------------------------------------------===//
//! Above this share of absent keys taken for present, a bloom filter is not used (the tasks give theirs up past it)
static constexpr double MAX_BLOOM_FALSE_POSITIVE_RATE = SkeinBloom::MAX_FALSE_POSITIVE_RATE;

StageGates::StageGates(const StageGraph &graph, ReleaseCallback release_p, ReleaseCallback late_p)
    : release(std::move(release_p)), late(std::move(late_p)), wait(std::chrono::milliseconds(graph.filter_wait_ms)),
      specs(graph.filters), started(std::chrono::steady_clock::now()) {
	for (auto &filter : graph.filters) {
		auto &producer = graph.stages[graph.exchanges[filter.exchange].producer];
		expected.push_back(producer.task_count);
		vector<LogicalType> types;
		for (auto column : filter.columns) {
			types.push_back(producer.output_types[column]);
		}
		key_types.push_back(std::move(types));
		collected.push_back(nullptr);
	}
	reported.resize(graph.filters.size());
	unusable.resize(graph.filters.size(), false);
	for (auto &stage : graph.stages) {
		waits.push_back(stage.start_after);
		// (a stage that waits for nothing runs as it is)
		released.push_back(stage.start_after.empty());
	}
	awaiting_late.resize(graph.stages.size(), false);
	wait_us.resize(graph.stages.size(), 0);
	filter_columns.resize(graph.stages.size(), 0);
	degraded.resize(graph.stages.size());
}

StageGates::~StageGates() {
	Stop();
}

bool StageGates::Needed(const StageGraph &graph) {
	for (auto &stage : graph.stages) {
		if (!stage.start_after.empty()) {
			return true;
		}
	}
	return false;
}

void StageGates::Start() {
	lock_guard<mutex> guard(lock);
	started = std::chrono::steady_clock::now();
}

StageGates::Release StageGates::FiltersOfStage(idx_t stage, bool late_filters) {
	Release result;
	result.stage = stage;
	result.late = late_filters;
	auto filters = make_shared_ptr<TableFilterSet>();
	vector<string> reasons;
	for (auto f : waits[stage]) {
		if (unusable[f]) {
			reasons.emplace_back("task-unreadable");
			continue;
		}
		if (!collected[f]) {
			continue;
		}
		auto &values = *collected[f];
		// (a bloom filter that takes too many absent keys for present is left out: it would cost more than it saves)
		string bloom_reason;
		if (values.rows > 0 && values.in_overflow && values.bloom_bytes == 0 && specs[f].bloom_over_limit) {
			bloom_reason = "bloom-over-limit";
		} else if (values.rows > 0 && values.in_overflow && values.bloom_bytes > 0) {
			if (values.bloom_overflow || values.bloom.size() != specs[f].columns.size()) {
				bloom_reason = "bloom-over-limit";
			} else {
				for (auto &column : values.bloom) {
					if (column->FalsePositiveRate(values.rows) > MAX_BLOOM_FALSE_POSITIVE_RATE) {
						bloom_reason = "bloom-fpp";
					}
				}
			}
		}
		// (an optimization: a filter that cannot be made is left out, the stage runs without it. Everything is
		// swallowed: this runs on the threads that answer the workers and on the timer, which must not throw)
		unique_ptr<TableFilterSet> made;
		try {
			made = FiltersOf(specs[f], values, key_types[f], bloom_reason.empty());
		} catch (std::exception &) {
			CountSwallowed();
			reasons.emplace_back("filter-unbuildable");
			made.reset();
		}
		if (!made) {
			continue;
		}
		if (values.rows == 0) {
			result.empty = true;
		} else if (values.in_overflow) {
			reasons.emplace_back("in-overflow");
			if (!bloom_reason.empty()) {
				reasons.push_back(bloom_reason);
			}
		}
		for (auto &entry : *made) {
			filters->PushFilter(entry.GetIndex(),
			                    ExpressionFilter::GetExpressionFilter(entry.Filter(), "skein").Copy());
		}
	}
	result.degraded = StringUtil::Join(reasons, ",");
	if (filters->HasFilters()) {
		// (the workers run without late filters: only the splits not handed out yet are pruned with them)
		if (!late_filters) {
			filter_columns[stage] = filters->FilterCount();
		}
		result.filters = std::move(filters);
	}
	return result;
}

vector<StageGates::Release> StageGates::Ready(bool expired) {
	vector<Release> result;
	if (!armed || stopped) {
		return result;
	}
	const auto now = std::chrono::steady_clock::now();
	for (idx_t s = 0; s < waits.size(); s++) {
		bool complete = true;
		for (auto f : waits[s]) {
			complete = complete && reported[f].size() >= expected[f];
		}
		if (released[s]) {
			if (awaiting_late[s] && complete) {
				awaiting_late[s] = false;
				auto filters = FiltersOfStage(s, true);
				degraded[s] = filters.degraded;
				if (filters.filters || filters.empty) {
					result.push_back(std::move(filters));
				}
			}
			continue;
		}
		if (!complete && !expired) {
			continue;
		}
		released[s] = true;
		wait_us[s] = NumericCast<idx_t>(
		    MaxValue<int64_t>(std::chrono::duration_cast<std::chrono::microseconds>(now - started).count(), 0));
		if (complete) {
			auto filters = FiltersOfStage(s, false);
			degraded[s] = filters.degraded;
			result.push_back(std::move(filters));
			continue;
		}
		// (what is still missing then is not waited for: the stage runs without its filters, and gets them late
		// when it can use them)
		awaiting_late[s] = late != nullptr;
		Release bare;
		bare.stage = s;
		result.push_back(std::move(bare));
	}
	return result;
}

void StageGates::Run(vector<Release> releases, unique_lock<mutex> &guard) {
	if (releases.empty()) {
		return;
	}
	releasing++;
	guard.unlock();
	for (auto &entry : releases) {
		auto &callback = entry.late ? late : release;
		callback(entry.stage, std::move(entry.filters), entry.empty);
	}
	guard.lock();
	releasing--;
	changed.notify_all();
}

void StageGates::Arm() {
	unique_lock<mutex> guard(lock);
	if (armed || stopped) {
		return;
	}
	armed = true;
	Run(Ready(false), guard);
	bool waiting = false;
	for (auto done : released) {
		waiting = waiting || !done;
	}
	if (waiting && !stopped) {
		// (one timer of the process for every such wait; it holds nothing of the gates but this, and finds them
		// stopped, or gone, when it comes after Stop)
		weak_ptr<StageGates> gates = shared_from_this();
		timer = make_uniq<TimedTask>(started + wait, [gates]() {
			auto expired = gates.lock();
			if (expired) {
				expired->Expire();
			}
		});
	}
}

bool StageGates::Wanted(idx_t filter) const {
	if (stopped) {
		return false;
	}
	for (idx_t s = 0; s < waits.size(); s++) {
		const bool waiting = !released[s] || awaiting_late[s];
		if (waiting && std::find(waits[s].begin(), waits[s].end(), filter) != waits[s].end()) {
			return true;
		}
	}
	return false;
}

void StageGates::Report(idx_t filter, idx_t task, const string &values) {
	{
		// (what no stage waits for any more is not read: a stage let run without it gets no late filters)
		lock_guard<mutex> guard(lock);
		if (filter < reported.size() && task < expected[filter] && !Wanted(filter)) {
			reported[filter].insert(task);
			return;
		}
	}
	// (read before the lock is taken: the values of a large key can take a while)
	unique_ptr<CollectedFilter> part;
	// (what cannot be read or merged makes the filter "task-unreadable" (Degraded); nothing is thrown to the thread
	// that answers the worker)
	try {
		part = make_uniq<CollectedFilter>(CollectedFilter::Decode(values));
	} catch (std::exception &) {
		CountSwallowed();
		part.reset();
	}
	unique_lock<mutex> guard(lock);
	if (filter >= reported.size() || task >= expected[filter] || !reported[filter].insert(task).second) {
		return;
	}
	if (!part || part->min.size() != specs[filter].columns.size()) {
		unusable[filter] = true;
	} else if (!collected[filter]) {
		collected[filter] = std::move(part);
	} else {
		// (under the lock, as every use of `collected`: the filters released of it share its bloom filters, and Merge
		// copies those it shares before writing to them, so the stages that probe them never see them change)
		try {
			collected[filter]->Merge(*part);
		} catch (std::exception &) {
			CountSwallowed();
			unusable[filter] = true;
		}
	}
	Run(Ready(false), guard);
}

void StageGates::Expire() {
	unique_lock<mutex> guard(lock);
	// (the stages released meanwhile are left as they are: Ready lets run only those still waiting)
	if (stopped) {
		return;
	}
	Run(Ready(true), guard);
}

void StageGates::Stop() {
	unique_ptr<TimedTask> ending;
	{
		unique_lock<mutex> guard(lock);
		stopped = true;
		changed.wait(guard, [&]() { return releasing == 0; });
		ending = std::move(timer);
	}
	// (a timer that runs already finds the gates stopped: nothing of it is waited for)
	ending.reset();
}

idx_t StageGates::WaitUs(idx_t stage) {
	lock_guard<mutex> guard(lock);
	return stage < wait_us.size() ? wait_us[stage] : 0;
}

idx_t StageGates::FilterColumns(idx_t stage) {
	lock_guard<mutex> guard(lock);
	return stage < filter_columns.size() ? filter_columns[stage] : 0;
}

string StageGates::Degraded(idx_t stage) {
	lock_guard<mutex> guard(lock);
	return stage < degraded.size() ? degraded[stage] : string();
}

} // namespace skein
