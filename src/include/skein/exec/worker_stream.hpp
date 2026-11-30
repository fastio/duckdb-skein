// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// The in-memory WorkerStream between the workers of a scan and skein_gather
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/plan.hpp"
#include "skein/exec/ordered_merge.hpp"

#include "duckdb/common/map.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/common/unordered_set.hpp"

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

#ifdef SKEIN_TESTING
enum class StreamPush : uint8_t {
	ACCEPTED = 0,
	FULL = 1,   //!< not accepted; `on_space` is called once there is room
	CLOSED = 2, //!< the reader is gone; the producer should stop
};

//! A bounded multi-producer multi-consumer queue of worker events. Neither side blocks: a producer that finds it
//! full and a consumer that finds it empty register a callback and yield their thread. The selftests stand it in
//! for the workers of a scan.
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
#endif

//! What skein_gather reads: the rows of every worker of a scan. Those of workers on other nodes arrive as batches
//! in a ReceiveQueue (Receiver(), registered under the scan's key), those of workers in this process are handed
//! over as they are (PushLocal). A worker ends with Finish, after all of its rows are in: for a remote worker, once
//! its ExecSubquery is answered. The stream ends once every worker has ended and the reader has their rows.
//! With a merge, each worker returns its rows in order and the reader gets them merged, in that order: the
//! receiver keeps them sender by sender, and the stream ends once the merge has; it may end before the workers do.
class GatherStream : public WorkerStream {
public:
	//! `workers`: how many Finish calls end the stream; `limit_bytes`: what the stream holds before senders are
	//! held back. `merge`: a slot per worker.
	GatherStream(idx_t workers, idx_t limit_bytes, duckdb::unique_ptr<OrderedMerge> merge = nullptr);
	~GatherStream() override;

	StreamPoll TryNext(WorkerEvent &result, std::function<void()> on_ready) override;

	duckdb::shared_ptr<ReceiveQueue> Receiver() const {
		return receiver;
	}
	//! A DATA event of a worker of this process, as ReceiveQueue::PushLocal
	bool PushLocal(WorkerEvent event, std::function<void()> on_space, bool &full);
	//! A worker ended: END_OF_STREAM or EXCEPTION
	void Finish(WorkerEvent end);
	//! The rows `sender` transmits are those of the worker `worker_id`: the reader gets them under that name. With
	//! a merge, `slot` is the worker's slot, which is read from `sender` from now on.
	void NameSender(const string &sender, const string &worker_id, duckdb::optional_idx slot = duckdb::optional_idx());
	//! The rows of `sender` that are not read yet, and any that come later, are dropped; false (and nothing is
	//! dropped) when rows of it were read already
	bool ForgetIfUndelivered(const string &sender);
	//! Called on the reader's thread with the name of a worker whose first rows it takes
	void OnDelivered(std::function<void(const string &node_id)> callback);
	//! The scan fails for a reason that is no worker's: `event` (an EXCEPTION) is the next thing the reader gets
	void Fail(WorkerEvent event);
	//! The reader stops: what is queued is dropped, senders are told to stop. `reader_done`: it needs no more rows
	//! (ReceiveQueue::MarkReaderDone)
	void Close(bool reader_done = false);
	//! Every worker ended with END_OF_STREAM, the reader has all their events and did not stop before
	bool Succeeded();

	int64_t ElapsedUs() const;
	//! Until the reader took the first rows; -1: it took none
	int64_t FirstRowsUs();
	duckdb::map<string, StreamNodeStats> NodeStats();

private:
	struct Wakeup;
	//! Calls of on_ready still registered here; those that have run are dropped
	void Prune();
	//! A wakeup that calls `on_ready`: the spare one when there is one; under the lock
	duckdb::shared_ptr<Wakeup> TakeWakeup(std::function<void()> on_ready);
	//! `wakeup`, which the reader did not have to wait with, is the spare one now unless someone else holds it; its
	//! callback goes to `dropped`, to be destroyed outside the lock. Under the lock.
	void KeepSpare(duckdb::shared_ptr<Wakeup> &wakeup, std::function<void()> &dropped);
	//! TryNext with a merge
	StreamPoll TryNextMerged(WorkerEvent &result, std::function<void()> on_ready);
	//! With a merge: the merge took a chunk of `sender`
	void Taken(const string &sender, const duckdb::DataChunk &chunk);

	const std::chrono::steady_clock::time_point created = std::chrono::steady_clock::now();
	duckdb::shared_ptr<ReceiveQueue> receiver;
	duckdb::unique_ptr<OrderedMerge> merge;
	std::function<void(const string &)> on_delivered;
	duckdb::mutex lock;
	const idx_t workers;
	idx_t finished = 0;
	bool closed = false;
	bool failed = false;
	//! Ends of workers with an error, and the scan's own failure first: what the reader gets before any row
	std::deque<WorkerEvent> errors;
	//! By sender
	duckdb::unordered_set<string> delivered;
	duckdb::unordered_set<string> forgotten;
	duckdb::map<string, string> names;
	//! With a merge: changes when a slot gets another sender, which a reader that is about to wait looks for
	idx_t renamed = 0;
	int64_t first_rows_us = -1;
	duckdb::map<string, StreamNodeStats> node_stats;
	vector<duckdb::shared_ptr<Wakeup>> waiting;
	//! A wakeup a read that did not wait left behind, for the next read: most reads find rows ready
	duckdb::shared_ptr<Wakeup> spare;
};

} // namespace skein
