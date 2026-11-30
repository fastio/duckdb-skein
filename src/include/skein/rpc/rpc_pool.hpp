// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// rpc-pool: the threads that do the work of calls brpc's threads only hand on
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/vector.hpp"

#include <chrono>
#include <condition_variable>
#include <deque>
#include <functional>
#include <thread>

namespace skein {

using duckdb::idx_t;

//! A fixed number of threads for the whole process, one per core, that read the requests of calls, build and drop
//! what runs them and answer them. brpc's own threads are few and shared by every call and every batch of rows: a
//! handler that did this work itself would hold up the others. The pool starts with its first task and is never
//! destroyed.
class RpcWorkPool {
public:
	//! Tasks that may wait for a thread; one more is refused
	static constexpr idx_t QUEUE_LIMIT = 1024;

	static RpcWorkPool &Instance();
	//! Runs `task` on a thread of the pool, which it must not hold for long. False when the queue is full: the
	//! task is not kept, and the caller answers that the node is busy or does the work itself. An exception that
	//! leaves the task is dropped: a task that answers a call does so whatever happens.
	bool TryOffer(std::function<void()> task);
	idx_t Threads() const {
		return thread_count;
	}
	//! Tasks that wait for a thread now
	idx_t Queued();

private:
	RpcWorkPool();
	void Work();

	const idx_t thread_count;
	duckdb::mutex lock;
	std::condition_variable wake;
	std::deque<std::function<void()>> queue;
	duckdb::vector<std::thread> threads;
};

//! Runs `task` off the calling thread, whatever happens: on a thread of the pool, or, when the pool does not take
//! it, on one of a few threads kept for that, where it may wait for the tasks before it. For what must not run
//! where it is asked for and must not be lost, like dropping what may hold the last reference to the database.
//! The task is copied: what it holds, it lets go of itself.
void RunAside(std::function<void()> task);
//! Threads that run what RunAside was asked for and the pool did not take, at most
inline constexpr idx_t MAX_ASIDE_THREADS = 4;
//! Runs `task` on a thread of the pool, or on the calling thread when the pool does not take it: for work brpc's
//! threads should only hand on but that must not be lost (a cancellation, a stop, a report)
void OfferOrRun(std::function<void()> task);
//! Threads RunAside started for tasks the pool did not take; tests expect it not to grow while the pool has room
idx_t ThreadsStartedAside();

//! A task that runs once a time has passed. brpc's timer thread, one for every such time of the process, hands it
//! to the rpc pool then (OfferOrRun): nothing waits for a time on a thread of its own. Not thread-safe: its owner
//! cancels it, under its own lock where it needs one.
class TimedTask {
public:
	//! `task` runs once `until` has passed, unless the timer is cancelled first. When no timer can be set (the
	//! process is ending) a thread of its own waits for `until` instead, and Cancel wakes it: running the task at
	//! once would make an owner that sets the timer again from its task (a watch, an entry not due yet) spin.
	TimedTask(std::chrono::steady_clock::time_point until, std::function<void()> task);
	//! Cancel
	~TimedTask();
	TimedTask(const TimedTask &) = delete;
	TimedTask &operator=(const TimedTask &) = delete;

	//! The task does not run unless it has begun already. One that runs or ran is not waited for: what it touches,
	//! it holds itself (through a weak_ptr), or its owner waits for it.
	void Cancel();

private:
	struct Armed;
	struct Aside;
	//! On brpc's timer thread: hands the task on
	static void Due(void *arg);

	uint64_t timer = 0;
	//! What the timer was handed, until it is cancelled; the timer frees it once it ran
	Armed *armed = nullptr;
	//! Without a timer: what the thread that waits for `until` runs, unless it is cancelled first
	duckdb::shared_ptr<Aside> aside;
};

//! Called where a node does work that brpc's threads must only hand on (reading a request or an answer, building
//! or dropping what runs a sub-query): counts the calls that were made on one of brpc's threads all the same
void NoteOffRpcThread();
//! How often NoteOffRpcThread was called on a thread of brpc's; tests expect it not to grow
idx_t WorkOnRpcThreads();

} // namespace skein
