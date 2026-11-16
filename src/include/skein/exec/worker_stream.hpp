//===----------------------------------------------------------------------===//
// The in-memory WorkerStream between the workers of a scan and skein_gather
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/plan.hpp"

#include "duckdb/common/mutex.hpp"

#include <deque>

namespace skein {

enum class StreamPush : uint8_t {
	ACCEPTED = 0,
	FULL = 1,   //!< not accepted; `on_space` is called once there is room
	CLOSED = 2, //!< the reader is gone; the producer should stop
};

//! A bounded multi-producer multi-consumer queue of worker events. Neither side blocks: a producer that finds it
//! full and a consumer that finds it empty register a callback and yield their thread.
class QueueWorkerStream : public WorkerStream {
public:
	//! `workers`: how many workers will each end with END_OF_STREAM or EXCEPTION. `capacity`: data events queued
	//! before producers are held back.
	QueueWorkerStream(idx_t workers, idx_t capacity);

	StreamPoll TryNext(WorkerEvent &result, std::function<void()> on_ready) override;

	//! Offers a DATA event. On FULL the event is left untouched and `on_space` is kept.
	StreamPush TryPush(WorkerEvent &event, std::function<void()> on_space);
	//! A worker ended: END_OF_STREAM or EXCEPTION. Always accepted.
	void Finish(WorkerEvent event);
	//! The reader stops: queued events are dropped, pushes return CLOSED, waiting producers are released.
	void Close();

private:
	duckdb::mutex lock;
	std::deque<WorkerEvent> events;
	idx_t data_events = 0;
	idx_t open_workers;
	const idx_t capacity;
	bool closed = false;
	vector<std::function<void()>> waiting_readers;
	vector<std::function<void()>> waiting_writers;
};

} // namespace skein
