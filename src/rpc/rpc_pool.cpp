#include "skein/rpc/rpc_pool.hpp"

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/helper.hpp"

#include <bthread/bthread.h>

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
		} catch (...) { // NOLINT
		}
		// (what the task holds goes before the lock is taken again)
		task = nullptr;
		guard.lock();
	}
}

static atomic<idx_t> threads_started_aside {0};

void RunAside(std::function<void()> task) {
	auto &pool = RpcWorkPool::Instance();
	// A pool of one thread is not asked: closing the database waits for the calls the pool still holds, and
	// would wait for them on the only thread that answers them
	if (pool.Threads() > 1 && pool.TryOffer(task)) {
		return;
	}
	threads_started_aside++;
	std::thread([task]() {
		// (an exception that left the thread would end the process)
		try {
			task();
		} catch (...) { // NOLINT
		}
	}).detach();
}

idx_t ThreadsStartedAside() {
	return threads_started_aside;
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
