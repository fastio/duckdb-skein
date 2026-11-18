//===----------------------------------------------------------------------===//
// The in-memory WorkerStream between the workers of a scan and skein_gather
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/plan.hpp"

#include "duckdb/common/map.hpp"
#include "duckdb/common/mutex.hpp"

#include <chrono>
#include <deque>

namespace skein {

//! What one worker put into the stream, for the execution report
struct StreamNodeStats {
	//! Memory of the data chunks it delivered
	idx_t bytes = 0;
	//! From the creation of the stream to the worker's END_OF_STREAM or EXCEPTION, in microseconds; -1: not ended
	int64_t elapsed_us = -1;
};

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
	//! The scan fails for a reason that is no worker's: `event` (an EXCEPTION) is the next thing the reader gets
	void Fail(WorkerEvent event);
	//! The reader stops: queued events are dropped, pushes return CLOSED, waiting producers are released.
	void Close();
	//! Every worker ended with END_OF_STREAM, the reader has all their events and did not stop before
	bool Succeeded();

	//! Microseconds since the stream was created
	int64_t ElapsedUs() const;
	//! ... until the first data chunk arrived; -1: none did
	int64_t FirstRowsUs();
	duckdb::map<string, StreamNodeStats> NodeStats();

private:
	const std::chrono::steady_clock::time_point created = std::chrono::steady_clock::now();
	int64_t first_rows_us = -1;
	duckdb::map<string, StreamNodeStats> node_stats;
	duckdb::mutex lock;
	std::deque<WorkerEvent> events;
	idx_t data_events = 0;
	idx_t open_workers;
	const idx_t capacity;
	bool closed = false;
	//! A worker ended with EXCEPTION, or the scan failed (Fail)
	bool failed = false;
	vector<std::function<void()>> waiting_readers;
	vector<std::function<void()>> waiting_writers;
};

} // namespace skein
