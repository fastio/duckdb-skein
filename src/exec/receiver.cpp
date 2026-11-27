#include "skein/exec/receiver.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/main/database.hpp"

#include <exception>

namespace skein {

using namespace duckdb;

static void RunAll(vector<std::function<void()>> &callbacks) {
	for (auto &callback : callbacks) {
		callback();
	}
}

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

ReceiveQueue::~ReceiveQueue() {
	for (auto &entry : entries) {
		if (entry.reply) {
			entry.reply(true);
		}
	}
	for (auto &sender : by_sender) {
		for (auto &entry : sender.second.entries) {
			if (entry.reply) {
				entry.reply(true);
			}
		}
		for (auto &early : sender.second.early) {
			if (early.second.reply) {
				early.second.reply(true);
			}
		}
	}
}

void ReceiveQueue::Push(Entry entry, vector<std::function<void()>> &readers) {
	queued_bytes += entry.bytes;
	entries.push_back(std::move(entry));
	readers.swap(waiting_readers);
}

void ReceiveQueue::PushOf(SenderQueue &queue, Entry entry, optional_idx seq, vector<std::function<void()>> &readers) {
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
		auto queue = order == ReceiveOrder::PER_SENDER ? &by_sender[sender] : nullptr;
		auto count = ++arrived[sender];
		if (closed || ended.count(sender) || (queue && queue->forgotten)) {
			refused = true;
		} else {
			Entry entry;
			entry.sender = sender;
			entry.encoded = true;
			entry.bytes = batch.data.size();
			entry.batch = std::move(batch);
			if (queue) {
				// (an empty queue takes a batch of any size)
				const bool over = hold_bytes > 0 ? queued_bytes + entry.bytes > hold_bytes
				                                 : queue->queued_bytes + entry.bytes > sender_limit;
				if (queue->queued_bytes > 0 && over) {
					entry.reply = std::move(reply);
					held = true;
				}
				PushOf(*queue, std::move(entry), seq, readers);
			} else {
				if (queued_bytes + entry.bytes > HeldLimit()) {
					entry.reply = std::move(reply);
					held = true;
				}
				Push(std::move(entry), readers);
			}
		}
		// the last batch an end in order waited for: the end follows it
		auto held_end = held_ends.find(sender);
		if (held_end != held_ends.end() && count >= held_end->second.batches) {
			auto end = std::move(held_end->second.end);
			held_ends.erase(held_end);
			EndSender(sender, std::move(end), readers);
		}
	}
	// the reply runs outside the lock: answering may call back into whoever waits for it
	if (!held) {
		reply(refused);
	}
	RunAll(readers);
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
			auto &queue = by_sender[entry.sender];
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
	RunAll(readers);
	return true;
}

void ReceiveQueue::Finish(const string &sender, WorkerEvent end, optional_idx batches) {
	D_ASSERT(end.kind != WorkerEventKind::DATA);
	vector<std::function<void()>> readers;
	{
		lock_guard<mutex> guard(lock);
		if (ended.count(sender) || held_ends.count(sender)) {
			return;
		}
		auto got = arrived.find(sender);
		const idx_t count = got == arrived.end() ? 0 : got->second;
		if (end.kind == WorkerEventKind::END_OF_STREAM && batches.IsValid() && count < batches.GetIndex()) {
			// (an exception ends the sender at once: what it still sends is refused)
			held_ends[sender] = HeldEnd {batches.GetIndex(), std::move(end)};
			return;
		}
		EndSender(sender, std::move(end), readers);
	}
	RunAll(readers);
}

void ReceiveQueue::EndSender(const string &sender, WorkerEvent end, vector<std::function<void()>> &readers) {
	if (!ended.insert(sender).second) {
		return;
	}
	if (open_senders > 0) {
		open_senders--;
	}
	if (closed) {
		return;
	}
	Entry entry;
	entry.sender = sender;
	entry.event = std::move(end);
	if (order == ReceiveOrder::PER_SENDER) {
		auto &queue = by_sender[sender];
		if (!queue.forgotten) {
			queue.entries.push_back(std::move(entry));
			vector<std::function<void()>> waiting;
			waiting.swap(queue.readers);
			for (auto &reader : waiting) {
				readers.push_back(std::move(reader));
			}
		}
	} else {
		vector<std::function<void()>> waiting;
		Push(std::move(entry), waiting);
		for (auto &reader : waiting) {
			readers.push_back(std::move(reader));
		}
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
		for (auto &entry : entries) {
			if (entry.reply) {
				replies.push_back(std::move(entry.reply));
			}
		}
		entries.clear();
		queued_bytes = 0;
		waiters.swap(waiting_readers);
		for (auto &waiter : waiting_local) {
			waiters.push_back(std::move(waiter));
		}
		waiting_local.clear();
		for (auto &sender : by_sender) {
			auto &queue = sender.second;
			for (auto &entry : queue.entries) {
				if (entry.reply) {
					replies.push_back(std::move(entry.reply));
				}
			}
			for (auto &early : queue.early) {
				if (early.second.reply) {
					replies.push_back(std::move(early.second.reply));
				}
			}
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
	RunAll(waiters);
}

bool ReceiveQueue::WaitsForDecode(const Entry &entry) const {
	return !entry.encoded && entry.event.kind != WorkerEventKind::DATA && decoding_senders.count(entry.sender) > 0;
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
			if (!decoded.empty()) {
				result = std::move(decoded.front());
				decoded.pop_front();
				break;
			}
			if (entries.empty() || WaitsForDecode(entries.front())) {
				if (entries.empty() && decoding == 0 && open_senders == 0) {
					poll = StreamPoll::CLOSED;
				} else {
					waiting_readers.push_back(std::move(on_ready));
					poll = StreamPoll::PENDING;
				}
				break;
			}
			entry = std::move(entries.front());
			entries.pop_front();
			queued_bytes -= entry.bytes;
			if (queued_bytes < limit_bytes) {
				for (auto &waiter : waiting_local) {
					wake.push_back(std::move(waiter));
				}
				waiting_local.clear();
			}
			if (entry.encoded) {
				decoding++;
				decoding_senders[entry.sender]++;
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
		idx_t decoded_bytes = 0;
		try {
			DecodeBatch(entry.batch.data, entry.batch.compressed, chunks);
			for (auto &chunk : chunks) {
				decoded_bytes += chunk->GetAllocationSize();
			}
		} catch (...) {
			failure = std::current_exception();
		}
		unique_lock<mutex> guard(lock);
		D_ASSERT(decoding > 0);
		decoding--;
		auto sender = decoding_senders.find(entry.sender);
		D_ASSERT(sender != decoding_senders.end());
		if (--sender->second == 0) {
			decoding_senders.erase(sender);
		}
		// readers parked meanwhile may now find chunks, the end of a sender or the end of the queue
		for (auto &reader : waiting_readers) {
			wake.push_back(std::move(reader));
		}
		waiting_readers.clear();
		if (failure) {
			break;
		}
		if (!closed && OverLimit(decoded_bytes)) {
			// (the reader gets why at its next turn, from the closed queue)
			guard.unlock();
			Close(over_limit_message);
			continue;
		}
		if (closed || chunks.empty()) {
			continue;
		}
		result = WorkerEvent();
		result.node_id = entry.sender;
		result.chunk = std::move(chunks[0]);
		for (idx_t i = 1; i < chunks.size(); i++) {
			WorkerEvent event;
			event.node_id = entry.sender;
			event.chunk = std::move(chunks[i]);
			decoded.push_back(std::move(event));
		}
		break;
	}
	for (auto &reply : replies) {
		reply(false);
	}
	RunAll(wake);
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
			auto &queue = by_sender[sender];
			if (!queue.decoded.empty()) {
				result = std::move(queue.decoded.front());
				queue.decoded.pop_front();
				break;
			}
			if (queue.forgotten || queue.entries.empty()) {
				queue.readers.push_back(std::move(on_ready));
				poll = StreamPoll::PENDING;
				break;
			}
			entry = std::move(queue.entries.front());
			queue.entries.pop_front();
			queue.queued_bytes -= entry.bytes;
			queued_bytes -= entry.bytes;
			if (queue.queued_bytes < sender_limit) {
				for (auto &waiter : queue.waiting_local) {
					wake.push_back(std::move(waiter));
				}
				queue.waiting_local.clear();
			}
			// (from here on the sender cannot be forgotten: the reader has its rows)
			queue.read = queue.read || entry.encoded || entry.event.kind == WorkerEventKind::DATA;
		}
		if (entry.reply) {
			replies.push_back(std::move(entry.reply));
		}
		if (!entry.encoded) {
			result = std::move(entry.event);
			break;
		}
		vector<unique_ptr<DataChunk>> chunks;
		idx_t decoded_bytes = 0;
		try {
			DecodeBatch(entry.batch.data, entry.batch.compressed, chunks);
			for (auto &chunk : chunks) {
				decoded_bytes += chunk->GetAllocationSize();
			}
		} catch (...) {
			failure = std::current_exception();
			break;
		}
		unique_lock<mutex> guard(lock);
		if (!closed && OverLimit(decoded_bytes)) {
			guard.unlock();
			Close(over_limit_message);
			continue;
		}
		if (closed || chunks.empty()) {
			continue;
		}
		result = WorkerEvent();
		result.node_id = sender;
		result.chunk = std::move(chunks[0]);
		auto &queue = by_sender[sender];
		for (idx_t i = 1; i < chunks.size(); i++) {
			WorkerEvent event;
			event.node_id = sender;
			event.chunk = std::move(chunks[i]);
			queue.decoded.push_back(std::move(event));
		}
		break;
	}
	for (auto &reply : replies) {
		reply(false);
	}
	RunAll(wake);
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
		auto &queue = by_sender[sender];
		if (queue.read) {
			return false;
		}
		queue.forgotten = true;
		for (auto &entry : queue.entries) {
			if (entry.reply) {
				replies.push_back(std::move(entry.reply));
			}
		}
		for (auto &early : queue.early) {
			if (early.second.reply) {
				replies.push_back(std::move(early.second.reply));
			}
		}
		queue.entries.clear();
		queue.early.clear();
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
	RunAll(wake);
	return true;
}

void ReceiveQueue::NoMoreSenders() {
	vector<std::function<void()>> readers;
	{
		lock_guard<mutex> guard(lock);
		open_senders = 0;
		readers.swap(waiting_readers);
	}
	RunAll(readers);
}

idx_t ReceiveQueue::ReceivedBytes() {
	lock_guard<mutex> guard(lock);
	return received_bytes;
}

idx_t ReceiveQueue::Decoding() {
	lock_guard<mutex> guard(lock);
	return decoding;
}

bool ReceiveQueue::IsClosed() {
	lock_guard<mutex> guard(lock);
	return closed;
}

idx_t ReceiveQueue::QueuedBytes() {
	lock_guard<mutex> guard(lock);
	return queued_bytes;
}

idx_t ReceiveQueue::OpenSenders() {
	lock_guard<mutex> guard(lock);
	return open_senders;
}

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

void ReceiverRegistry::Close(const ReceiverKey &key, const string &reason) {
	shared_ptr<ReceiveQueue> queue;
	{
		lock_guard<mutex> guard(lock);
		auto entry = queues.find(key);
		if (entry != queues.end()) {
			queue = std::move(entry->second);
			queues.erase(entry);
		}
		if (tombstones.insert(key).second) {
			tombstone_order.push_back(key);
			if (tombstone_order.size() > MAX_TOMBSTONES) {
				tombstones.erase(tombstone_order.front());
				tombstone_order.pop_front();
			}
		}
	}
	if (queue) {
		queue->Close(reason);
	}
}

shared_ptr<ReceiveQueue> ReceiverRegistry::Find(const ReceiverKey &key, bool &closed) {
	lock_guard<mutex> guard(lock);
	auto entry = queues.find(key);
	if (entry != queues.end()) {
		closed = false;
		return entry->second;
	}
	closed = tombstones.count(key) > 0;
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
