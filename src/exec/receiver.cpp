// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/exec/receiver.hpp"

#include "skein/exec/exec_helpers.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/main/database.hpp"

#include <exception>

namespace skein {

using namespace duckdb;

ReceiveQueue::ReceiveQueue(idx_t senders, idx_t limit_bytes_p, idx_t max_decoded_bytes_p, string over_limit_message_p,
                           ReceiveOrder order_p)
    : limit_bytes(limit_bytes_p), order(order_p),
      sender_limit(MaxValue<idx_t>(limit_bytes_p / MaxValue<idx_t>(senders, 1), 1)),
      max_decoded_bytes(max_decoded_bytes_p), over_limit_message(std::move(over_limit_message_p)),
      open_senders(senders) {
}

bool ReceiveQueue::OverLimit(idx_t bytes) {
	received_bytes += bytes;
	return max_decoded_bytes > 0 && received_bytes > max_decoded_bytes;
}

idx_t ReceiveQueue::HeldLimit() const {
	return MaxValue<idx_t>(limit_bytes, hold_bytes);
}

void ReceiveQueue::StartReading() {
	hold_bytes = 0;
}

void ReceiveQueue::HoldUpTo(idx_t bytes) {
	lock_guard<mutex> guard(lock);
	hold_bytes = bytes;
}

void ReceiveQueue::TakeReplies(std::deque<Entry> &queued, vector<TransmitReply> &replies) {
	for (auto &entry : queued) {
		if (entry.reply) {
			replies.push_back(std::move(entry.reply));
		}
	}
}

void ReceiveQueue::TakeReplies(Sender &queue, vector<TransmitReply> &replies) {
	TakeReplies(queue.entries, replies);
	for (auto &early : queue.early) {
		if (early.second.reply) {
			replies.push_back(std::move(early.second.reply));
		}
	}
}

ReceiveQueue::~ReceiveQueue() {
	// (every call is answered exactly once: one that is not would leave its sender waiting for its timeout)
	vector<TransmitReply> replies;
	TakeReplies(entries, replies);
	for (auto &sender : senders) {
		TakeReplies(sender.second, replies);
	}
	for (auto &reply : replies) {
		reply(true);
	}
}

void ReceiveQueue::Push(Entry entry, vector<std::function<void()>> &readers) {
	queued_bytes += entry.bytes;
	entries.push_back(std::move(entry));
	readers.swap(waiting_readers);
}

void ReceiveQueue::PushOf(Sender &queue, Entry entry, optional_idx seq, vector<std::function<void()>> &readers) {
	queue.queued_bytes += entry.bytes;
	queued_bytes += entry.bytes;
	if (seq.IsValid() && seq.GetIndex() > queue.next_seq) {
		queue.early.emplace(seq.GetIndex(), std::move(entry));
		return;
	}
	D_ASSERT(!seq.IsValid() || seq.GetIndex() == queue.next_seq);
	queue.entries.push_back(std::move(entry));
	if (seq.IsValid()) {
		queue.next_seq++;
	}
	// the batches that waited for it
	while (!queue.early.empty() && queue.early.begin()->first == queue.next_seq) {
		queue.entries.push_back(std::move(queue.early.begin()->second));
		queue.early.erase(queue.early.begin());
		queue.next_seq++;
	}
	readers.swap(queue.readers);
}

void ReceiveQueue::Enqueue(const string &sender, ChunkBatch batch, TransmitReply reply, optional_idx seq) {
	vector<std::function<void()>> readers;
	bool held = false;
	bool refused = false;
	{
		lock_guard<mutex> guard(lock);
		auto &state = senders[sender];
		auto count = ++state.arrived;
		if (closed || state.ended || state.forgotten) {
			refused = true;
		} else {
			Entry entry;
			entry.sender = sender;
			entry.encoded = true;
			entry.bytes = batch.data.size();
			entry.batch = std::move(batch);
			if (order == ReceiveOrder::PER_SENDER) {
				// (an empty queue takes a batch of any size)
				const bool over = hold_bytes > 0 ? queued_bytes + entry.bytes > hold_bytes
				                                 : state.queued_bytes + entry.bytes > sender_limit;
				if (state.queued_bytes > 0 && over) {
					entry.reply = std::move(reply);
					held = true;
				}
				PushOf(state, std::move(entry), seq, readers);
			} else {
				if (queued_bytes + entry.bytes > HeldLimit()) {
					entry.reply = std::move(reply);
					held = true;
				}
				Push(std::move(entry), readers);
			}
		}
		// the last batch an end in order waited for: the end follows it
		if (state.end_held && count >= state.held_batches) {
			state.end_held = false;
			EndSender(sender, state, std::move(state.held_end), readers);
		}
	}
	// the reply runs outside the lock: answering may call back into whoever waits for it
	if (!held) {
		reply(refused);
	}
	RunCallbacks(readers);
}

bool ReceiveQueue::PushLocal(WorkerEvent event, std::function<void()> on_space, bool &full) {
	D_ASSERT(event.kind == WorkerEventKind::DATA);
	vector<std::function<void()>> readers;
	{
		unique_lock<mutex> guard(lock);
		full = false;
		if (closed) {
			return false;
		}
		Entry entry;
		entry.sender = event.node_id;
		entry.bytes = event.chunk ? event.chunk->GetAllocationSize() : 0;
		if (OverLimit(entry.bytes)) {
			guard.unlock();
			Close(over_limit_message);
			return false;
		}
		entry.event = std::move(event);
		if (order == ReceiveOrder::PER_SENDER) {
			auto &queue = senders[entry.sender];
			if (queue.forgotten) {
				return false;
			}
			PushOf(queue, std::move(entry), optional_idx(), readers);
			if (hold_bytes > 0 ? queued_bytes >= hold_bytes : queue.queued_bytes >= sender_limit) {
				full = true;
				queue.waiting_local.push_back(std::move(on_space));
			}
		} else {
			Push(std::move(entry), readers);
			if (queued_bytes >= HeldLimit()) {
				full = true;
				waiting_local.push_back(std::move(on_space));
			}
		}
	}
	RunCallbacks(readers);
	return true;
}

void ReceiveQueue::Finish(const string &sender, WorkerEvent end, optional_idx batches) {
	D_ASSERT(end.kind != WorkerEventKind::DATA);
	vector<std::function<void()>> readers;
	{
		lock_guard<mutex> guard(lock);
		auto &state = senders[sender];
		if (state.ended || state.end_held) {
			return;
		}
		if (end.kind == WorkerEventKind::END_OF_STREAM && batches.IsValid() && state.arrived < batches.GetIndex()) {
			// (an exception ends the sender at once: what it still sends is refused)
			state.end_held = true;
			state.held_batches = batches.GetIndex();
			state.held_end = std::move(end);
			return;
		}
		EndSender(sender, state, std::move(end), readers);
	}
	RunCallbacks(readers);
}

void ReceiveQueue::EndSender(const string &sender, Sender &state, WorkerEvent end,
                             vector<std::function<void()>> &readers) {
	if (state.ended) {
		return;
	}
	state.ended = true;
	if (open_senders > 0) {
		open_senders--;
	}
	if (closed) {
		return;
	}
	Entry entry;
	entry.sender = sender;
	entry.event = std::move(end);
	vector<std::function<void()>> waiting;
	if (order == ReceiveOrder::PER_SENDER) {
		if (state.forgotten) {
			return;
		}
		state.entries.push_back(std::move(entry));
		waiting.swap(state.readers);
	} else {
		Push(std::move(entry), waiting);
	}
	for (auto &reader : waiting) {
		readers.push_back(std::move(reader));
	}
}

void ReceiveQueue::Close(const string &reason) {
	vector<TransmitReply> replies;
	vector<std::function<void()>> waiters;
	{
		lock_guard<mutex> guard(lock);
		if (closed) {
			return;
		}
		closed = true;
		close_reason = reason;
		TakeReplies(entries, replies);
		entries.clear();
		decoded.clear();
		queued_bytes = 0;
		waiters.swap(waiting_readers);
		for (auto &waiter : waiting_local) {
			waiters.push_back(std::move(waiter));
		}
		waiting_local.clear();
		for (auto &sender : senders) {
			auto &queue = sender.second;
			TakeReplies(queue, replies);
			queue.entries.clear();
			queue.early.clear();
			queue.decoded.clear();
			queue.queued_bytes = 0;
			for (auto &waiter : queue.readers) {
				waiters.push_back(std::move(waiter));
			}
			queue.readers.clear();
			for (auto &waiter : queue.waiting_local) {
				waiters.push_back(std::move(waiter));
			}
			queue.waiting_local.clear();
		}
	}
	for (auto &reply : replies) {
		reply(true);
	}
	RunCallbacks(waiters);
}

bool ReceiveQueue::WaitsForDecode(const Entry &entry) {
	if (entry.encoded || entry.event.kind == WorkerEventKind::DATA) {
		return false;
	}
	auto state = senders.find(entry.sender);
	return state != senders.end() && state->second.decoding > 0;
}

StreamPoll ReceiveQueue::ClosedPoll(WorkerEvent &result) {
	D_ASSERT(closed);
	if (close_reason.empty()) {
		return StreamPoll::CLOSED;
	}
	result = WorkerEvent();
	result.kind = WorkerEventKind::EXCEPTION;
	result.exception_type = EnumUtil::ToString(ExceptionType::IO);
	result.message = close_reason;
	close_reason.clear();
	return StreamPoll::EVENT;
}

void ReceiveQueue::Decode(const Entry &entry, vector<unique_ptr<DataChunk>> &chunks, vector<idx_t> &bytes) {
	DecodeBatch(entry.batch.data, entry.batch.compressed, chunks);
	bytes.reserve(chunks.size());
	for (auto &chunk : chunks) {
		bytes.push_back(chunk->GetAllocationSize());
	}
}

bool ReceiveQueue::HandOutDecoded(unique_lock<mutex> &guard, const string &sender, vector<unique_ptr<DataChunk>> &chunks,
                                  const vector<idx_t> &bytes, std::deque<Decoded> &held,
                                  optional_ptr<idx_t> queue_bytes, WorkerEvent &result) {
	idx_t decoded_bytes = 0;
	for (auto chunk_bytes : bytes) {
		decoded_bytes += chunk_bytes;
	}
	if (!closed && OverLimit(decoded_bytes)) {
		// (the reader gets why at its next turn, from the closed queue)
		guard.unlock();
		Close(over_limit_message);
		return false;
	}
	if (closed || chunks.empty()) {
		return false;
	}
	result = WorkerEvent();
	result.node_id = sender;
	result.chunk = std::move(chunks[0]);
	for (idx_t i = 1; i < chunks.size(); i++) {
		Decoded chunk;
		chunk.event.node_id = sender;
		chunk.event.chunk = std::move(chunks[i]);
		chunk.bytes = bytes[i];
		// (what waits for the reader takes memory as much as what is still encoded)
		queued_bytes += chunk.bytes;
		if (queue_bytes) {
			*queue_bytes += chunk.bytes;
		}
		held.push_back(std::move(chunk));
	}
	return true;
}

StreamPoll ReceiveQueue::TryNext(WorkerEvent &result, std::function<void()> on_ready) {
	D_ASSERT(order == ReceiveOrder::ARRIVAL);
	vector<std::function<void()>> wake;
	vector<TransmitReply> replies;
	auto poll = StreamPoll::EVENT;
	std::exception_ptr failure;
	while (true) {
		Entry entry;
		{
			lock_guard<mutex> guard(lock);
			StartReading();
			if (closed) {
				decoded.clear();
				poll = ClosedPoll(result);
				break;
			}
			bool taken = false;
			if (!decoded.empty()) {
				result = std::move(decoded.front().event);
				queued_bytes -= decoded.front().bytes;
				decoded.pop_front();
				taken = true;
			} else if (entries.empty() || WaitsForDecode(entries.front())) {
				if (entries.empty() && decoding == 0 && open_senders == 0) {
					poll = StreamPoll::CLOSED;
				} else {
					waiting_readers.push_back(std::move(on_ready));
					poll = StreamPoll::PENDING;
				}
				break;
			} else {
				entry = std::move(entries.front());
				entries.pop_front();
				queued_bytes -= entry.bytes;
				if (entry.encoded) {
					decoding++;
					senders[entry.sender].decoding++;
				}
			}
			if (queued_bytes < limit_bytes) {
				for (auto &waiter : waiting_local) {
					wake.push_back(std::move(waiter));
				}
				waiting_local.clear();
			}
			if (taken) {
				break;
			}
		}
		if (entry.reply) {
			replies.push_back(std::move(entry.reply));
		}
		if (!entry.encoded) {
			result = std::move(entry.event);
			break;
		}
		vector<unique_ptr<DataChunk>> chunks;
		vector<idx_t> bytes;
		try {
			Decode(entry, chunks, bytes);
		} catch (...) {
			failure = std::current_exception();
		}
		unique_lock<mutex> guard(lock);
		D_ASSERT(decoding > 0);
		decoding--;
		auto &state = senders[entry.sender];
		D_ASSERT(state.decoding > 0);
		state.decoding--;
		// readers parked meanwhile may now find chunks, the end of a sender or the end of the queue
		for (auto &reader : waiting_readers) {
			wake.push_back(std::move(reader));
		}
		waiting_readers.clear();
		if (failure) {
			break;
		}
		if (HandOutDecoded(guard, entry.sender, chunks, bytes, decoded, nullptr, result)) {
			break;
		}
	}
	for (auto &reply : replies) {
		reply(false);
	}
	RunCallbacks(wake);
	if (failure) {
		std::rethrow_exception(failure);
	}
	return poll;
}

StreamPoll ReceiveQueue::TryNextOf(const string &sender, WorkerEvent &result, std::function<void()> on_ready) {
	D_ASSERT(order == ReceiveOrder::PER_SENDER);
	vector<std::function<void()>> wake;
	vector<TransmitReply> replies;
	auto poll = StreamPoll::EVENT;
	std::exception_ptr failure;
	while (true) {
		Entry entry;
		{
			lock_guard<mutex> guard(lock);
			StartReading();
			if (closed) {
				poll = ClosedPoll(result);
				break;
			}
			auto &queue = senders[sender];
			bool taken = false;
			if (!queue.decoded.empty()) {
				result = std::move(queue.decoded.front().event);
				queue.queued_bytes -= queue.decoded.front().bytes;
				queued_bytes -= queue.decoded.front().bytes;
				queue.decoded.pop_front();
				taken = true;
			} else if (queue.forgotten || queue.entries.empty()) {
				queue.readers.push_back(std::move(on_ready));
				poll = StreamPoll::PENDING;
				break;
			} else {
				entry = std::move(queue.entries.front());
				queue.entries.pop_front();
				queue.queued_bytes -= entry.bytes;
				queued_bytes -= entry.bytes;
				// (from here on the sender cannot be forgotten: the reader has its rows)
				queue.read = queue.read || entry.encoded || entry.event.kind == WorkerEventKind::DATA;
			}
			if (queue.queued_bytes < sender_limit) {
				for (auto &waiter : queue.waiting_local) {
					wake.push_back(std::move(waiter));
				}
				queue.waiting_local.clear();
			}
			if (taken) {
				break;
			}
		}
		if (entry.reply) {
			replies.push_back(std::move(entry.reply));
		}
		if (!entry.encoded) {
			result = std::move(entry.event);
			break;
		}
		vector<unique_ptr<DataChunk>> chunks;
		vector<idx_t> bytes;
		try {
			Decode(entry, chunks, bytes);
		} catch (...) {
			failure = std::current_exception();
			break;
		}
		unique_lock<mutex> guard(lock);
		auto &queue = senders[sender];
		if (HandOutDecoded(guard, sender, chunks, bytes, queue.decoded, &queue.queued_bytes, result)) {
			break;
		}
	}
	for (auto &reply : replies) {
		reply(false);
	}
	RunCallbacks(wake);
	if (failure) {
		std::rethrow_exception(failure);
	}
	return poll;
}

bool ReceiveQueue::Forget(const string &sender) {
	D_ASSERT(order == ReceiveOrder::PER_SENDER);
	vector<TransmitReply> replies;
	vector<std::function<void()>> wake;
	{
		lock_guard<mutex> guard(lock);
		auto &queue = senders[sender];
		if (queue.read) {
			return false;
		}
		queue.forgotten = true;
		TakeReplies(queue, replies);
		queue.entries.clear();
		queue.early.clear();
		queue.decoded.clear();
		queued_bytes -= queue.queued_bytes;
		queue.queued_bytes = 0;
		wake.swap(queue.readers);
		for (auto &waiter : queue.waiting_local) {
			wake.push_back(std::move(waiter));
		}
		queue.waiting_local.clear();
	}
	for (auto &reply : replies) {
		reply(true);
	}
	RunCallbacks(wake);
	return true;
}

void ReceiveQueue::NoMoreSenders() {
	vector<std::function<void()>> readers;
	{
		lock_guard<mutex> guard(lock);
		open_senders = 0;
		readers.swap(waiting_readers);
	}
	RunCallbacks(readers);
}

#ifdef SKEIN_TESTING
idx_t ReceiveQueue::ReceivedBytes() {
	lock_guard<mutex> guard(lock);
	return received_bytes;
}

idx_t ReceiveQueue::Decoding() {
	lock_guard<mutex> guard(lock);
	return decoding;
}
#endif

bool ReceiveQueue::IsClosed() const {
	return closed;
}

void ReceiveQueue::MarkReaderDone() {
	reader_done = true;
}

bool ReceiveQueue::ReaderDone() const {
	return reader_done;
}

idx_t ReceiveQueue::QueuedBytes() {
	lock_guard<mutex> guard(lock);
	return queued_bytes;
}

#ifdef SKEIN_TESTING
idx_t ReceiveQueue::OpenSenders() {
	lock_guard<mutex> guard(lock);
	return open_senders;
}
#endif

shared_ptr<ReceiverRegistry> ReceiverRegistry::Get(DatabaseInstance &db) {
	auto result = db.GetObjectCache().GetOrCreate<ReceiverRegistry>(ObjectType());
	if (!result) {
		throw InternalException("skein: the object cache holds something else under \"%s\"", ObjectType());
	}
	return result;
}

void ReceiverRegistry::Register(const ReceiverKey &key, shared_ptr<ReceiveQueue> queue) {
	D_ASSERT(queue);
	lock_guard<mutex> guard(lock);
	if (tombstones.count(key)) {
		throw InvalidInputException("skein: receiver %s of query %s was closed already", key.receiver_id, key.query_id);
	}
	if (!queues.emplace(key, std::move(queue)).second) {
		throw InvalidInputException("skein: receiver %s of query %s is registered already", key.receiver_id,
		                            key.query_id);
	}
}

void ReceiverRegistry::Close(const ReceiverKey &key, const string &reason, bool reader_done) {
	shared_ptr<ReceiveQueue> queue;
	{
		lock_guard<mutex> guard(lock);
		auto entry = queues.find(key);
		if (entry != queues.end()) {
			queue = std::move(entry->second);
			queues.erase(entry);
		}
		if (tombstones.emplace(key, reader_done).second) {
			tombstone_order.push_back(key);
			if (tombstone_order.size() > MAX_TOMBSTONES) {
				tombstones.erase(tombstone_order.front());
				tombstone_order.pop_front();
			}
		}
	}
	if (queue) {
		if (reader_done) {
			queue->MarkReaderDone();
		}
		queue->Close(reason);
	}
}

shared_ptr<ReceiveQueue> ReceiverRegistry::Find(const ReceiverKey &key, bool &closed) {
	bool reader_done;
	return Find(key, closed, reader_done);
}

shared_ptr<ReceiveQueue> ReceiverRegistry::Find(const ReceiverKey &key, bool &closed, bool &reader_done) {
	lock_guard<mutex> guard(lock);
	reader_done = false;
	auto entry = queues.find(key);
	if (entry != queues.end()) {
		closed = false;
		return entry->second;
	}
	auto tombstone = tombstones.find(key);
	closed = tombstone != tombstones.end();
	reader_done = closed && tombstone->second;
	return nullptr;
}

void ReceiverRegistry::CloseAll(const string &reason) {
	vector<ReceiverKey> keys;
	{
		lock_guard<mutex> guard(lock);
		for (auto &entry : queues) {
			keys.push_back(entry.first);
		}
	}
	for (auto &key : keys) {
		Close(key, reason);
	}
}

idx_t ReceiverRegistry::Size() {
	lock_guard<mutex> guard(lock);
	return queues.size();
}

} // namespace skein
