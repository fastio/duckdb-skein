#include "skein/exec/stage_driver.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/parallel/task.hpp"
#include "duckdb/parallel/task_scheduler.hpp"

#include <chrono>
#include <condition_variable>
#include <deque>
#include <map>

namespace skein {

using namespace duckdb;

namespace {

using Clock = std::chrono::steady_clock;

constexpr std::chrono::microseconds SHORTEST_PAUSE {50};
constexpr std::chrono::microseconds LONGEST_PAUSE {1000};

idx_t TargetThreads(DatabaseInstance &db) {
	Value value;
	idx_t drivers = 0;
	if (db.TryGetCurrentSetting(Identifier("skein_stage_drivers"), value) && !value.IsNull()) {
		drivers = UBigIntValue::Get(value.DefaultCastAs(LogicalType::UBIGINT));
	}
	if (drivers > 0) {
		return drivers;
	}
	return MaxValue<idx_t>(1, NumericCast<idx_t>(TaskScheduler::GetScheduler(db).NumberOfThreads()) / 2);
}

} // namespace

struct StageDriver::Pool {
	enum class State : uint8_t { QUEUED, RUNNING, PARKED, TIMED };
	struct Entry {
		shared_ptr<DrivenTask> task;
		State state = State::QUEUED;
		//! Woken while it was being stepped
		bool woken = false;
		std::chrono::microseconds pause = SHORTEST_PAUSE;
		std::multimap<Clock::time_point, const DrivenTask *>::iterator timer;
	};

	std::mutex lock;
	std::condition_variable changed;
	bool stopping = false;
	//! Threads with an index from this on leave
	idx_t target = 0;
	//! Threads that drive, not leaving
	idx_t live = 0;
	//! By index: whether the thread has left (or never started)
	vector<bool> exited;
	unordered_map<const DrivenTask *, Entry> entries;
	std::deque<const DrivenTask *> ready;
	//! The tasks that are polled again after a pause, by when
	std::multimap<Clock::time_point, const DrivenTask *> timers;

	//! Under `lock`
	void Queue(Entry &entry, const DrivenTask *key) {
		entry.state = State::QUEUED;
		ready.push_back(key);
		changed.notify_one();
	}

	void Wake(const DrivenTask &task) {
		lock_guard<std::mutex> guard(lock);
		auto found = entries.find(&task);
		if (found == entries.end()) {
			return;
		}
		auto &entry = found->second;
		entry.pause = SHORTEST_PAUSE;
		switch (entry.state) {
		case State::QUEUED:
			return;
		case State::RUNNING:
			entry.woken = true;
			return;
		case State::TIMED:
			timers.erase(entry.timer);
			Queue(entry, &task);
			return;
		case State::PARKED:
			Queue(entry, &task);
			return;
		}
	}

	static void Drive(shared_ptr<Pool> pool, idx_t index) {
		pool->Run(index);
	}

	void Run(idx_t index) {
		shared_ptr<DrivenTask> done;
		std::unique_lock<std::mutex> guard(lock);
		while (true) {
			if (done) {
				// (the last reference may hold a lot: it goes without the lock)
				guard.unlock();
				done.reset();
				guard.lock();
			}
			if (stopping || index >= target) {
				live--;
				exited[index] = true;
				return;
			}
			auto now = Clock::now();
			while (!timers.empty() && timers.begin()->first <= now) {
				auto key = timers.begin()->second;
				timers.erase(timers.begin());
				Queue(entries[key], key);
			}
			if (ready.empty()) {
				if (timers.empty()) {
					changed.wait(guard);
				} else {
					// copy: wait_until reads the deadline after dropping the lock, when
					// another driver may already have erased the timer
					auto deadline = timers.begin()->first;
					changed.wait_until(guard, deadline);
				}
				continue;
			}
			auto key = ready.front();
			ready.pop_front();
			auto &entry = entries[key];
			entry.state = State::RUNNING;
			entry.woken = false;
			auto task = entry.task;
			guard.unlock();
			auto progress = DrivenTask::Progress::DONE;
			try {
				progress = task->Step();
			} catch (...) { // NOLINT
				// a task that throws is dropped, the driver goes on
				D_ASSERT(false);
			}
			guard.lock();
			auto &stepped = entries[key];
			switch (progress) {
			case DrivenTask::Progress::DONE:
				entries.erase(key);
				done = std::move(task);
				break;
			case DrivenTask::Progress::BUSY:
				stepped.pause = SHORTEST_PAUSE;
				Queue(stepped, key);
				break;
			case DrivenTask::Progress::POLL:
				if (stepped.woken) {
					stepped.pause = SHORTEST_PAUSE;
					Queue(stepped, key);
					break;
				}
				stepped.state = State::TIMED;
				stepped.timer = timers.emplace(Clock::now() + stepped.pause, key);
				stepped.pause = MinValue(stepped.pause * 2, LONGEST_PAUSE);
				break;
			case DrivenTask::Progress::WAITING:
				if (stepped.woken) {
					Queue(stepped, key);
					break;
				}
				stepped.state = State::PARKED;
				break;
			}
		}
	}
};

StageDriver::StageDriver() : pool(make_shared_ptr<Pool>()) {
}

StageDriver::~StageDriver() {
	{
		lock_guard<std::mutex> guard(pool->lock);
		pool->stopping = true;
	}
	pool->changed.notify_all();
	lock_guard<std::mutex> guard(resize_lock);
	for (auto &thread : threads) {
		if (!thread.joinable()) {
			continue;
		}
		// (a driver thread can let go of the last reference: it leaves once its step returns)
		if (thread.get_id() == std::this_thread::get_id()) {
			thread.detach();
			continue;
		}
		thread.join();
	}
}

shared_ptr<StageDriver> StageDriver::Get(DatabaseInstance &db) {
	auto result = db.GetObjectCache().GetOrCreate<StageDriver>(ObjectType());
	if (!result) {
		throw InternalException("skein: the object cache holds something else under \"%s\"", ObjectType());
	}
	result->Resize(TargetThreads(db));
	return result;
}

void StageDriver::Resize(idx_t target) {
	lock_guard<std::mutex> resize_guard(resize_lock);
	{
		lock_guard<std::mutex> guard(pool->lock);
		if (pool->target == target && pool->live >= target) {
			return;
		}
		pool->target = target;
		pool->exited.resize(MaxValue<idx_t>(pool->exited.size(), target), true);
	}
	pool->changed.notify_all();
	// A thread past the target leaves at its next turn; only one that has left is joined, here or when one is
	// needed in its place again (the thread that resizes may be a driver itself, and another one may be resizing)
	if (threads.size() < target) {
		threads.resize(target);
	}
	for (idx_t index = 0; index < threads.size(); index++) {
		bool left;
		{
			lock_guard<std::mutex> guard(pool->lock);
			left = pool->exited[index];
		}
		if (left && threads[index].joinable()) {
			threads[index].join();
		}
		if (index >= target || threads[index].joinable()) {
			continue;
		}
		{
			lock_guard<std::mutex> guard(pool->lock);
			pool->exited[index] = false;
			pool->live++;
		}
		threads[index] = std::thread(Pool::Drive, pool, index);
	}
}

void StageDriver::Submit(shared_ptr<DrivenTask> task) {
	D_ASSERT(task);
	lock_guard<std::mutex> guard(pool->lock);
	auto key = task.get();
	auto &entry = pool->entries[key];
	entry.task = std::move(task);
	pool->Queue(entry, key);
}

void StageDriver::Wake(const DrivenTask &task) {
	pool->Wake(task);
}

idx_t StageDriver::ThreadCount() const {
	lock_guard<std::mutex> guard(pool->lock);
	return MinValue(pool->live, pool->target);
}

//===--------------------------------------------------------------------===//
// DrivenTaskWaker
//===--------------------------------------------------------------------===//
class DrivenTaskWaker::WakeTask : public Task {
public:
	WakeTask(const shared_ptr<StageDriver> &driver_p, const shared_ptr<DrivenTask> &task_p)
	    : driver(driver_p), task(task_p) {
	}

	TaskExecutionResult Execute(TaskExecutionMode) override {
		throw InternalException("skein: the waker of a driven task is never executed");
	}
	void Deschedule() override {
	}
	void Reschedule() override {
		auto owner = driver.lock();
		auto woken = task.lock();
		if (owner && woken) {
			owner->Wake(*woken);
		}
	}
	string TaskType() const override {
		return "SkeinDrivenTaskWaker";
	}

private:
	weak_ptr<StageDriver> driver;
	weak_ptr<DrivenTask> task;
};

DrivenTaskWaker::DrivenTaskWaker(const shared_ptr<StageDriver> &driver, const shared_ptr<DrivenTask> &task)
    : wake(make_shared_ptr<WakeTask>(driver, task)) {
}

void DrivenTaskWaker::Wake() const {
	if (wake) {
		wake->Reschedule();
	}
}

InterruptState DrivenTaskWaker::Interrupt() const {
	D_ASSERT(wake);
	return InterruptState(weak_ptr<Task>(wake));
}

} // namespace skein
