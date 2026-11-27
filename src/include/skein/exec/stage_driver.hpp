//===----------------------------------------------------------------------===//
// stage_driver: the few threads of a node that advance the stages of its sub-queries, none of them its own
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckdb/storage/object_cache.hpp"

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
//! done, waits for something (and will be woken through Wake), wants to be polled again after a pause, or did
//! some work and has more to do right away.
class DrivenTask {
public:
	enum class Progress : uint8_t { DONE, WAITING, POLL, BUSY };
	virtual ~DrivenTask() = default;
	//! Never throws
	virtual Progress Step() = 0;
};

//! The driver threads of a database. A task is stepped by one thread at a time; a task that waits costs no
//! thread. skein_stage_drivers threads (0: half the database's threads, at least one), adjusted to the setting
//! whenever the driver is looked up (Get).
class StageDriver : public duckdb::ObjectCacheEntry {
public:
	StageDriver();
	~StageDriver() override;

	//! The driver of `db`, its threads adjusted to skein_stage_drivers
	static duckdb::shared_ptr<StageDriver> Get(duckdb::DatabaseInstance &db);

	static string ObjectType() {
		return "skein_stage_driver";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	duckdb::optional_idx GetEstimatedCacheMemory() const override {
		return duckdb::optional_idx();
	}

	//! Steps `task` until it is done
	void Submit(duckdb::shared_ptr<DrivenTask> task);
	//! A task that waits is stepped again; one that is being stepped is stepped once more when it then waits.
	//! From any thread; nothing happens for a task the driver does not have.
	void Wake(const DrivenTask &task);
	//! Driver threads now
	idx_t ThreadCount() const;

private:
	struct Pool;
	void Resize(idx_t target);

	duckdb::shared_ptr<Pool> pool;
	std::mutex resize_lock;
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
