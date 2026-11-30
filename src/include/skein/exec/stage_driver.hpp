// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// stage_driver: the few threads of a node that advance the stages of its sub-queries, none of them its own
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckdb/storage/object_cache.hpp"

#include <chrono>
#include <functional>
#include <thread>

namespace duckdb {
class DatabaseInstance;
} // namespace duckdb

namespace skein {

using duckdb::idx_t;
using duckdb::string;
using duckdb::vector;

//! A unit a driver thread advances without blocking: Step runs one bounded slice of work and says whether it is
//! done, waits for something (and will be woken through Wake; with WaitUntil, at a time at the latest), wants to
//! be polled again after a short pause, or did some work and has more to do right away. POLL is for what nothing
//! wakes the task for (a sub-plan whose tasks only the poll runs): whatever has an event of its own waits.
class DrivenTask {
public:
	enum class Progress : uint8_t { DONE, WAITING, POLL, BUSY };
	virtual ~DrivenTask() = default;
	//! Should not throw: a task turns what fails in it into its own failure (StepThrew is the last resort)
	virtual Progress Step() = 0;
	//! Step threw `error` all the same: the task fails with it and goes on to where it ends, so that whoever waits
	//! for it learns of the failure; returns how it goes on, as Step does. Never throws.
	virtual Progress StepThrew(const duckdb::ErrorData &error) = 0;

protected:
	//! What a step returns that waits to be woken, or until `until` at the latest: the task is stepped again at
	//! whichever comes first
	Progress WaitUntil(std::chrono::steady_clock::time_point until) {
		wait_until = until;
		return Progress::WAITING;
	}

private:
	friend class StageDriver;
	//! Set by WaitUntil for the step that returns it; only the thread that steps the task touches it
	duckdb::optional<std::chrono::steady_clock::time_point> wait_until;
};

//! The driver threads of a database. A task is stepped by one thread at a time; a task that waits costs no
//! thread. skein_stage_drivers threads (0: half the database's threads, at least one), as Configure last found
//! the setting.
class StageDriver : public duckdb::ObjectCacheEntry {
public:
	StageDriver();
	~StageDriver() override;

	//! The driver of `db`, as it is: a new one has no thread before Configure
	static duckdb::shared_ptr<StageDriver> Get(duckdb::DatabaseInstance &db);
	//! Its threads follow skein_stage_drivers of `db` now: those past the setting leave at their next turn, the
	//! missing ones start. Called before tasks are submitted, and where the setting is to be followed.
	void Configure(duckdb::DatabaseInstance &db);

	static string ObjectType() {
		return "skein_stage_driver";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	duckdb::optional_idx GetEstimatedCacheMemory() const override {
		return duckdb::optional_idx();
	}

	//! Steps `task` until it is done; Configure has given the driver its threads
	void Submit(duckdb::shared_ptr<DrivenTask> task);
	//! A task that waits is stepped again; one that is being stepped is stepped once more when it then waits.
	//! From any thread; nothing happens for a task the driver does not have.
	void Wake(const DrivenTask &task);
	//! Driver threads now
	idx_t ThreadCount() const;

private:
	struct Pool;
	void Resize(idx_t target);
	//! The time the step that returned WAITING set (DrivenTask::WaitUntil), taken off the task
	static duckdb::optional<std::chrono::steady_clock::time_point> TakeWaitUntil(DrivenTask &task);

	duckdb::shared_ptr<Pool> pool;
	duckdb::mutex resize_lock;
	vector<std::thread> threads;
};

//! Wakes a task from another thread: from a callback, or through the interrupt of an offer that was BLOCKED. Holds
//! neither the task nor its driver.
class DrivenTaskWaker {
public:
	DrivenTaskWaker() = default;
	DrivenTaskWaker(const duckdb::shared_ptr<StageDriver> &driver, const duckdb::shared_ptr<DrivenTask> &task);

	void Wake() const;
	//! For an offer: its Callback wakes the task. The state is valid as long as this waker or a copy is.
	duckdb::InterruptState Interrupt() const;

private:
	class WakeTask;
	duckdb::shared_ptr<WakeTask> wake;
};

} // namespace skein
