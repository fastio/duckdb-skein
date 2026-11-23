//===----------------------------------------------------------------------===//
// rpc-pool: the threads that do the work of calls brpc's threads only hand on
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/vector.hpp"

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

//! Runs `task` off the calling thread, whatever happens: on a thread of the pool, or on a thread of its own when
//! the pool does not take it. For what must not run where it is asked for and must not be lost, like dropping what
//! may hold the last reference to the database. The task is copied: what it holds, it lets go of itself.
void RunAside(std::function<void()> task);
//! Threads RunAside started; tests expect it not to grow while the pool has room
idx_t ThreadsStartedAside();

//! Called where a node does work that brpc's threads must only hand on (reading a request or an answer, building
//! or dropping what runs a sub-query): counts the calls that were made on one of brpc's threads all the same
void NoteOffRpcThread();
//! How often NoteOffRpcThread was called on a thread of brpc's; tests expect it not to grow
idx_t WorkOnRpcThreads();

} // namespace skein
