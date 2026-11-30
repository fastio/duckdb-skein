// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/rpc/rpc_pool.hpp"

#include "skein/errors.hpp"

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/helper.hpp"

#include <bthread/bthread.h>
#include <bthread/unstable.h>
#include <butil/time.h>

namespace skein {

using namespace duckdb;

RpcWorkPool::RpcWorkPool() : thread_count(MaxValue<idx_t>(std::thread::hardware_concurrency(), 1)) {
}

RpcWorkPool &RpcWorkPool::Instance() {
	// (never destroyed: its threads run until the process ends)
	static auto pool = new RpcWorkPool();
	return *pool;
}

bool RpcWorkPool::TryOffer(std::function<void()> task) {
	{
		lock_guard<mutex> guard(lock);
		if (queue.size() >= QUEUE_LIMIT) {
			return false;
		}
		queue.push_back(std::move(task));
		if (threads.empty()) {
			for (idx_t i = 0; i < thread_count; i++) {
				threads.emplace_back([this]() { Work(); });
			}
		}
	}
	wake.notify_one();
	return true;
}

idx_t RpcWorkPool::Queued() {
	lock_guard<mutex> guard(lock);
	return queue.size();
}

void RpcWorkPool::Work() {
	unique_lock<mutex> guard(lock);
	while (true) {
		wake.wait(guard, [&]() { return !queue.empty(); });
		auto task = std::move(queue.front());
		queue.pop_front();
		guard.unlock();
		// (an exception that left the thread would end the process)
		try {
			task();
		} catch (...) {
			CountSwallowed();
		}
		// (what the task holds goes before the lock is taken again)
		task = nullptr;
		guard.lock();
	}
}

void OfferOrRun(std::function<void()> task) {
	if (!RpcWorkPool::Instance().TryOffer(task)) {
		task();
	}
}

static atomic<idx_t> threads_started_aside {0};

namespace {

//! What RunAside runs when the pool does not take it: a few threads that start with a task and end once none is
//! left. However many tasks wait, no more threads than MAX_ASIDE_THREADS run them: a node whose pool is full is
//! overloaded, and a thread per task would add to that without bound.
class AsideQueue {
public:
	static AsideQueue &Instance() {
		// (never destroyed: its threads may outlive the statics of the process)
		static auto queue = new AsideQueue();
		return *queue;
	}

	void Add(std::function<void()> task) {
		lock_guard<mutex> guard(lock);
		tasks.push_back(std::move(task));
		// (a thread that runs a task may wait for what another task lets go of: one per waiting task, up to the limit)
		if (threads < MAX_ASIDE_THREADS && threads - busy < tasks.size()) {
			threads++;
			threads_started_aside++;
			std::thread([this]() { Work(); }).detach();
		}
	}

private:
	void Work() {
		unique_lock<mutex> guard(lock);
		while (!tasks.empty()) {
			auto task = std::move(tasks.front());
			tasks.pop_front();
			busy++;
			guard.unlock();
			// (an exception that left the thread would end the process)
			try {
				task();
			} catch (...) {
				CountSwallowed();
			}
			// (what the task holds goes before the lock is taken again)
			task = nullptr;
			guard.lock();
			busy--;
		}
		threads--;
	}

	mutex lock;
	std::deque<std::function<void()>> tasks;
	//! Threads that run Work, and those of them that run a task now
	idx_t threads = 0;
	idx_t busy = 0;
};

} // namespace

void RunAside(std::function<void()> task) {
	auto &pool = RpcWorkPool::Instance();
	// A pool of one thread is not asked: closing the database waits for the calls the pool still holds, and
	// would wait for them on the only thread that answers them
	if (pool.Threads() > 1 && pool.TryOffer(task)) {
		return;
	}
	AsideQueue::Instance().Add(std::move(task));
}

idx_t ThreadsStartedAside() {
	return threads_started_aside;
}

struct TimedTask::Armed {
	std::function<void()> task;
};

struct TimedTask::Aside {
	std::function<void()> task;
	mutex lock;
	std::condition_variable cancelled;
	//! Set by whichever comes first: Cancel, or the thread that runs the task
	bool taken = false;
};

void TimedTask::Due(void *arg) {
	auto task = std::move(static_cast<Armed *>(arg)->task);
	delete static_cast<Armed *>(arg);
	// (a full pool must not lose it: the timer thread runs it then, as it does a sub-query's deadline)
	OfferOrRun(std::move(task));
}

TimedTask::TimedTask(std::chrono::steady_clock::time_point until, std::function<void()> task)
    : armed(new Armed {std::move(task)}) {
	// (brpc's timers go by the wall clock: what is left until `until` is counted from now)
	const auto delay_us =
	    std::chrono::duration_cast<std::chrono::microseconds>(until - std::chrono::steady_clock::now()).count();
	bthread_timer_t id;
	if (bthread_timer_add(&id, butil::microseconds_from_now(MaxValue<int64_t>(delay_us, 0)), Due, armed) == 0) {
		timer = id;
		return;
	}
	aside = make_shared_ptr<Aside>();
	aside->task = std::move(armed->task);
	delete armed;
	armed = nullptr;
	auto waiting = aside;
	// (a thread of its own, not one of the pool's, which it would hold until `until`; Cancel wakes it)
	std::thread([waiting, until]() {
		std::function<void()> task;
		{
			std::unique_lock<mutex> guard(waiting->lock);
			waiting->cancelled.wait_until(guard, until, [&]() { return waiting->taken; });
			if (waiting->taken) {
				return;
			}
			waiting->taken = true;
			task = std::move(waiting->task);
		}
		try {
			task();
		} catch (std::exception &ex) {
			LogSwallowed(nullptr, "a timed task without a timer", ex);
		} catch (...) { // NOLINT
			CountSwallowed();
		}
	}).detach();
}

TimedTask::~TimedTask() {
	Cancel();
}

void TimedTask::Cancel() {
	// (0: taken back before it ran, with what it was handed; otherwise it runs or ran, and freed that itself)
	if (armed && bthread_timer_del(timer) == 0) {
		delete armed;
	}
	armed = nullptr;
	if (aside) {
		{
			lock_guard<mutex> guard(aside->lock);
			aside->taken = true;
		}
		aside->cancelled.notify_all();
		aside.reset();
	}
}

static atomic<idx_t> work_on_rpc_threads {0};

void NoteOffRpcThread() {
	// (0: not one of brpc's)
	if (bthread_self() != 0) {
		work_on_rpc_threads++;
	}
}

idx_t WorkOnRpcThreads() {
	return work_on_rpc_threads;
}

} // namespace skein
