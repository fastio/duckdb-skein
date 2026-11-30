// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/exec/worker_stream.hpp"

#include "skein/exec/exec_helpers.hpp"
#include "skein/exec/ordered_merge.hpp"
#include "skein/exec/receiver.hpp"

#include "duckdb/common/limits.hpp"

namespace skein {

using duckdb::lock_guard;
using duckdb::mutex;

#ifdef SKEIN_TESTING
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
	RunCallbacks(writers);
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
		if (first_rows_us < 0) {
			first_rows_us = ElapsedUs();
		}
		if (event.chunk) {
			node_stats[event.node_id].bytes += event.chunk->GetAllocationSize();
		}
		events.push_back(std::move(event));
		data_events++;
		TakeOne(waiting_readers, readers);
	}
	RunCallbacks(readers);
	return StreamPush::ACCEPTED;
}

void QueueWorkerStream::Finish(WorkerEvent event) {
	vector<std::function<void()>> readers;
	{
		lock_guard<mutex> guard(lock);
		if (open_workers > 0) {
			open_workers--;
		}
		node_stats[event.node_id].elapsed_us = ElapsedUs();
		failed = failed || event.kind == WorkerEventKind::EXCEPTION;
		if (!closed) {
			events.push_back(std::move(event));
		}
		readers.swap(waiting_readers);
	}
	RunCallbacks(readers);
}

void QueueWorkerStream::Fail(WorkerEvent event) {
	vector<std::function<void()>> readers;
	{
		lock_guard<mutex> guard(lock);
		if (closed) {
			return;
		}
		failed = true;
		events.push_front(std::move(event));
		readers.swap(waiting_readers);
	}
	RunCallbacks(readers);
}

bool QueueWorkerStream::Succeeded() {
	lock_guard<mutex> guard(lock);
	return open_workers == 0 && events.empty() && !closed && !failed;
}

int64_t QueueWorkerStream::ElapsedUs() const {
	return std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - created).count();
}

int64_t QueueWorkerStream::FirstRowsUs() {
	lock_guard<mutex> guard(lock);
	return first_rows_us;
}

duckdb::map<string, StreamNodeStats> QueueWorkerStream::NodeStats() {
	lock_guard<mutex> guard(lock);
	return node_stats;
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
	RunCallbacks(readers);
	RunCallbacks(writers);
}
#endif

//===--------------------------------------------------------------------===//
// GatherStream
//===--------------------------------------------------------------------===//
//! The reader's on_ready, registered with the receiver and here: whichever wakes it first calls it, once
struct GatherStream::Wakeup {
	mutex lock;
	std::function<void()> callback;
	bool fired = false;

	void Fire() {
		std::function<void()> run;
		{
			lock_guard<mutex> guard(lock);
			if (fired) {
				return;
			}
			fired = true;
			run = std::move(callback);
		}
		if (run) {
			run();
		}
	}
	bool Fired() {
		lock_guard<mutex> guard(lock);
		return fired;
	}
	//! It will not be called: its callback, for the reader to wait with again; empty when it was called already
	std::function<void()> Disarm() {
		lock_guard<mutex> guard(lock);
		if (fired) {
			return nullptr;
		}
		fired = true;
		return std::move(callback);
	}
};

GatherStream::GatherStream(idx_t workers_p, idx_t limit_bytes, duckdb::unique_ptr<OrderedMerge> merge_p)
    : receiver(merge_p ? duckdb::make_shared_ptr<ReceiveQueue>(duckdb::MaxValue<idx_t>(merge_p->Slots(), 1),
                                                               limit_bytes, 0, string(), ReceiveOrder::PER_SENDER)
                       : duckdb::make_shared_ptr<ReceiveQueue>(duckdb::NumericLimits<idx_t>::Maximum(), limit_bytes)),
      merge(std::move(merge_p)), workers(workers_p) {
	D_ASSERT(!merge || merge->Slots() == workers);
	if (merge) {
		merge->OnTaken([this](const string &sender, const duckdb::DataChunk &chunk) { Taken(sender, chunk); });
	}
	if (workers == 0) {
		receiver->NoMoreSenders();
	}
}

GatherStream::~GatherStream() {
}

void GatherStream::Prune() {
	for (idx_t i = 0; i < waiting.size();) {
		if (waiting[i]->Fired()) {
			waiting.erase_at(i);
		} else {
			i++;
		}
	}
}

duckdb::shared_ptr<GatherStream::Wakeup> GatherStream::TakeWakeup(std::function<void()> on_ready) {
	duckdb::shared_ptr<Wakeup> wakeup;
	if (spare) {
		wakeup = std::move(spare);
	} else {
		wakeup = duckdb::make_shared_ptr<Wakeup>();
	}
	wakeup->callback = std::move(on_ready);
	return wakeup;
}

void GatherStream::KeepSpare(duckdb::shared_ptr<Wakeup> &wakeup, std::function<void()> &dropped) {
	// (one the receiver or the merge kept, to call later, is theirs: only an unshared one is used again)
	if (spare || wakeup.use_count() != 1) {
		return;
	}
	dropped = std::move(wakeup->callback);
	wakeup->callback = nullptr;
	wakeup->fired = false;
	spare = std::move(wakeup);
}

void GatherStream::Taken(const string &sender, const duckdb::DataChunk &chunk) {
	string first;
	{
		lock_guard<mutex> guard(lock);
		auto name = names.find(sender);
		auto worker = name == names.end() ? sender : name->second;
		if (delivered.insert(sender).second) {
			first = worker;
		}
		node_stats[worker].bytes += chunk.GetAllocationSize();
	}
	if (!first.empty() && on_delivered) {
		on_delivered(first);
	}
}

StreamPoll GatherStream::TryNextMerged(WorkerEvent &result, std::function<void()> on_ready) {
	duckdb::shared_ptr<Wakeup> wakeup;
	while (true) {
		idx_t renamed_before;
		{
			lock_guard<mutex> guard(lock);
			if (closed) {
				return StreamPoll::CLOSED;
			}
			if (!errors.empty()) {
				result = std::move(errors.front());
				errors.pop_front();
				return StreamPoll::EVENT;
			}
			renamed_before = renamed;
			if (!wakeup) {
				wakeup = TakeWakeup(std::move(on_ready));
			}
		}
		WorkerEvent event;
		auto poll = merge->Next(*receiver, event, [wakeup]() { wakeup->Fire(); });
		if (poll == StreamPoll::CLOSED) {
			if (merge->LimitReached()) {
				// the workers that still run learn from the answers of the receiver that nothing more is read
				receiver->Close(string());
				return StreamPoll::CLOSED;
			}
			// every worker returned all its rows: their ends, which may be errors, come with Finish
			lock_guard<mutex> guard(lock);
			if (closed) {
				return StreamPoll::CLOSED;
			}
			if (!errors.empty()) {
				continue;
			}
			if (finished >= workers) {
				return StreamPoll::CLOSED;
			}
			Prune();
			waiting.push_back(wakeup);
			return StreamPoll::PENDING;
		}
		if (poll == StreamPoll::EVENT) {
			if (event.kind == WorkerEventKind::DATA) {
				std::function<void()> dropped;
				lock_guard<mutex> guard(lock);
				if (first_rows_us < 0) {
					first_rows_us = ElapsedUs();
				}
				KeepSpare(wakeup, dropped);
				result = std::move(event);
				return StreamPoll::EVENT;
			}
			if (!event.node_id.empty()) {
				// a sender that ended with an error: the worker's own end comes with Finish
				continue;
			}
			// the receiver was closed for a reason of its node (it stopped serving)
			lock_guard<mutex> guard(lock);
			failed = true;
			result = std::move(event);
			return StreamPoll::EVENT;
		}
		bool look_again;
		{
			lock_guard<mutex> guard(lock);
			Prune();
			waiting.push_back(wakeup);
			// (a slot that got another sender meanwhile is read from that one)
			look_again = closed || !errors.empty() || renamed != renamed_before;
		}
		if (!look_again) {
			return StreamPoll::PENDING;
		}
		// (registered where it may still be called: the next look waits with a wakeup of its own)
		auto callback = wakeup->Disarm();
		if (!callback) {
			return StreamPoll::PENDING;
		}
		on_ready = std::move(callback);
		wakeup = nullptr;
	}
}

StreamPoll GatherStream::TryNext(WorkerEvent &result, std::function<void()> on_ready) {
	if (merge) {
		return TryNextMerged(result, std::move(on_ready));
	}
	duckdb::shared_ptr<Wakeup> wakeup;
	while (true) {
		bool all_ended;
		{
			lock_guard<mutex> guard(lock);
			if (closed) {
				return StreamPoll::CLOSED;
			}
			if (!errors.empty()) {
				result = std::move(errors.front());
				errors.pop_front();
				return StreamPoll::EVENT;
			}
			all_ended = finished >= workers;
			if (!wakeup) {
				wakeup = TakeWakeup(std::move(on_ready));
			}
		}
		// Once every worker has ended, all of their rows are in the receiver, which ends once it has handed them
		// all out (NoMoreSenders)
		WorkerEvent event;
		auto poll = receiver->TryNext(event, [wakeup]() { wakeup->Fire(); });
		if (poll == StreamPoll::CLOSED) {
			return StreamPoll::CLOSED;
		}
		if (poll == StreamPoll::EVENT) {
			if (event.kind != WorkerEventKind::DATA) {
				if (!event.node_id.empty()) {
					// the end a sender transmitted after its rows; the worker's own comes with Finish
					continue;
				}
				// the receiver was closed for a reason of its node (it stopped serving)
				lock_guard<mutex> guard(lock);
				failed = true;
				result = std::move(event);
				return StreamPoll::EVENT;
			}
			string first;
			std::function<void()> dropped;
			{
				lock_guard<mutex> guard(lock);
				if (!forgotten.empty() && forgotten.count(event.node_id)) {
					continue;
				}
				const bool first_of_sender = delivered.insert(event.node_id).second;
				auto name = names.find(event.node_id);
				if (name != names.end()) {
					event.node_id = name->second;
				}
				if (first_of_sender) {
					first = event.node_id;
				}
				if (first_rows_us < 0) {
					first_rows_us = ElapsedUs();
				}
				if (event.chunk) {
					node_stats[event.node_id].bytes += event.chunk->GetAllocationSize();
				}
				KeepSpare(wakeup, dropped);
			}
			if (!first.empty() && on_delivered) {
				on_delivered(first);
			}
			result = std::move(event);
			return StreamPoll::EVENT;
		}
		bool look_again;
		{
			lock_guard<mutex> guard(lock);
			Prune();
			waiting.push_back(wakeup);
			// what came between the look above and now would find the reader parked already
			look_again = closed || !errors.empty() || (!all_ended && finished >= workers);
		}
		// The reader's own thread must not call it: the task is rescheduled only once it has parked. When someone
		// did call it meanwhile, the reader parks and is rescheduled at once.
		if (!look_again) {
			return StreamPoll::PENDING;
		}
		auto callback = wakeup->Disarm();
		if (!callback) {
			return StreamPoll::PENDING;
		}
		on_ready = std::move(callback);
		wakeup = nullptr;
	}
}

bool GatherStream::PushLocal(WorkerEvent event, std::function<void()> on_space, bool &full) {
	{
		lock_guard<mutex> guard(lock);
		if (closed) {
			full = false;
			return false;
		}
	}
	return receiver->PushLocal(std::move(event), std::move(on_space), full);
}

void GatherStream::Finish(WorkerEvent end) {
	D_ASSERT(end.kind != WorkerEventKind::DATA);
	if (merge && end.kind == WorkerEventKind::END_OF_STREAM) {
		// A worker of this process sends under its own name and ends here only; the end a remote one transmitted
		// is in the receiver already, where a second one does not count.
		string sender = end.node_id;
		{
			lock_guard<mutex> guard(lock);
			for (auto &name : names) {
				if (name.second == end.node_id) {
					sender = name.first;
				}
			}
		}
		WorkerEvent sender_end;
		sender_end.node_id = sender;
		sender_end.kind = WorkerEventKind::END_OF_STREAM;
		receiver->Finish(sender, std::move(sender_end));
	}
	vector<duckdb::shared_ptr<Wakeup>> wake;
	bool all_ended;
	{
		lock_guard<mutex> guard(lock);
		finished++;
		all_ended = finished == workers;
		node_stats[end.node_id].elapsed_us = ElapsedUs();
		if (end.kind == WorkerEventKind::EXCEPTION) {
			failed = true;
			if (!closed) {
				errors.push_back(std::move(end));
			}
		}
		wake.swap(waiting);
	}
	if (all_ended) {
		receiver->NoMoreSenders();
	}
	for (auto &wakeup : wake) {
		wakeup->Fire();
	}
}

void GatherStream::NameSender(const string &sender, const string &worker_id, duckdb::optional_idx slot) {
	vector<duckdb::shared_ptr<Wakeup>> wake;
	{
		lock_guard<mutex> guard(lock);
		names[sender] = worker_id;
		if (merge && slot.IsValid()) {
			merge->SetSender(slot.GetIndex(), sender);
			renamed++;
			wake.swap(waiting);
		}
	}
	for (auto &wakeup : wake) {
		wakeup->Fire();
	}
}

bool GatherStream::ForgetIfUndelivered(const string &sender) {
	{
		lock_guard<mutex> guard(lock);
		if (delivered.count(sender)) {
			return false;
		}
		if (!merge) {
			// (with the look at `delivered`: the reader takes no row of the sender in between)
			forgotten.insert(sender);
			return true;
		}
	}
	// (the merge takes rows of a sender from the receiver, which decides whether it took any)
	if (!receiver->Forget(sender)) {
		return false;
	}
	lock_guard<mutex> guard(lock);
	forgotten.insert(sender);
	return true;
}

void GatherStream::OnDelivered(std::function<void(const string &node_id)> callback) {
	lock_guard<mutex> guard(lock);
	on_delivered = std::move(callback);
}

void GatherStream::Fail(WorkerEvent event) {
	vector<duckdb::shared_ptr<Wakeup>> wake;
	{
		lock_guard<mutex> guard(lock);
		if (closed) {
			return;
		}
		failed = true;
		errors.push_front(std::move(event));
		wake.swap(waiting);
	}
	for (auto &wakeup : wake) {
		wakeup->Fire();
	}
}

void GatherStream::Close(bool reader_done) {
	vector<duckdb::shared_ptr<Wakeup>> wake;
	{
		lock_guard<mutex> guard(lock);
		closed = true;
		errors.clear();
		wake.swap(waiting);
	}
	if (reader_done) {
		receiver->MarkReaderDone();
	}
	// answers the calls the receiver holds and releases the local senders that wait for room
	receiver->Close(string());
	for (auto &wakeup : wake) {
		wakeup->Fire();
	}
}

bool GatherStream::Succeeded() {
	lock_guard<mutex> guard(lock);
	return finished >= workers && !failed && !closed && errors.empty();
}

int64_t GatherStream::ElapsedUs() const {
	return std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - created).count();
}

int64_t GatherStream::FirstRowsUs() {
	lock_guard<mutex> guard(lock);
	return first_rows_us;
}

duckdb::map<string, StreamNodeStats> GatherStream::NodeStats() {
	lock_guard<mutex> guard(lock);
	return node_stats;
}

} // namespace skein
