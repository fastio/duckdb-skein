#include "skein/exec/worker_stream.hpp"

namespace skein {

using duckdb::lock_guard;
using duckdb::mutex;

static void Run(vector<std::function<void()>> &callbacks) {
	for (auto &callback : callbacks) {
		callback();
	}
}

//! One event or one free slot serves one waiter; the others stay parked.
static void TakeOne(vector<std::function<void()>> &waiting, vector<std::function<void()>> &result) {
	if (!waiting.empty()) {
		result.push_back(std::move(waiting.back()));
		waiting.pop_back();
	}
}

QueueWorkerStream::QueueWorkerStream(idx_t workers, idx_t capacity_p) : open_workers(workers), capacity(capacity_p) {
}

StreamPoll QueueWorkerStream::TryNext(WorkerEvent &result, std::function<void()> on_ready) {
	vector<std::function<void()>> writers;
	{
		lock_guard<mutex> guard(lock);
		if (events.empty()) {
			if (open_workers == 0 || closed) {
				return StreamPoll::CLOSED;
			}
			waiting_readers.push_back(std::move(on_ready));
			return StreamPoll::PENDING;
		}
		result = std::move(events.front());
		events.pop_front();
		if (result.kind == WorkerEventKind::DATA) {
			data_events--;
			TakeOne(waiting_writers, writers);
		}
	}
	Run(writers);
	return StreamPoll::EVENT;
}

StreamPush QueueWorkerStream::TryPush(WorkerEvent &event, std::function<void()> on_space) {
	vector<std::function<void()>> readers;
	{
		lock_guard<mutex> guard(lock);
		if (closed) {
			return StreamPush::CLOSED;
		}
		if (data_events >= capacity) {
			waiting_writers.push_back(std::move(on_space));
			return StreamPush::FULL;
		}
		events.push_back(std::move(event));
		data_events++;
		TakeOne(waiting_readers, readers);
	}
	Run(readers);
	return StreamPush::ACCEPTED;
}

void QueueWorkerStream::Finish(WorkerEvent event) {
	vector<std::function<void()>> readers;
	{
		lock_guard<mutex> guard(lock);
		if (open_workers > 0) {
			open_workers--;
		}
		if (!closed) {
			events.push_back(std::move(event));
		}
		readers.swap(waiting_readers);
	}
	Run(readers);
}

void QueueWorkerStream::Close() {
	vector<std::function<void()>> readers;
	vector<std::function<void()>> writers;
	{
		lock_guard<mutex> guard(lock);
		closed = true;
		events.clear();
		data_events = 0;
		readers.swap(waiting_readers);
		writers.swap(waiting_writers);
	}
	Run(readers);
	Run(writers);
}

} // namespace skein
