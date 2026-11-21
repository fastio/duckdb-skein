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

ReceiveQueue::ReceiveQueue(idx_t senders, idx_t limit_bytes_p) : limit_bytes(limit_bytes_p), open_senders(senders) {
}

ReceiveQueue::~ReceiveQueue() {
	for (auto &entry : entries) {
		if (entry.reply) {
			entry.reply(true);
		}
	}
}

void ReceiveQueue::Push(Entry entry, vector<std::function<void()>> &readers) {
	queued_bytes += entry.bytes;
	entries.push_back(std::move(entry));
	readers.swap(waiting_readers);
}

void ReceiveQueue::Enqueue(const string &sender, ChunkBatch batch, TransmitReply reply) {
	vector<std::function<void()>> readers;
	bool held = false;
	bool refused = false;
	{
		lock_guard<mutex> guard(lock);
		if (closed || ended.count(sender)) {
			refused = true;
		} else {
			Entry entry;
			entry.sender = sender;
			entry.encoded = true;
			entry.bytes = batch.data.size();
			entry.batch = std::move(batch);
			if (queued_bytes + entry.bytes > limit_bytes) {
				entry.reply = std::move(reply);
				held = true;
			}
			Push(std::move(entry), readers);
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
		lock_guard<mutex> guard(lock);
		full = false;
		if (closed) {
			return false;
		}
		Entry entry;
		entry.sender = event.node_id;
		entry.bytes = event.chunk ? event.chunk->GetAllocationSize() : 0;
		entry.event = std::move(event);
		Push(std::move(entry), readers);
		if (queued_bytes >= limit_bytes) {
			full = true;
			waiting_local.push_back(std::move(on_space));
		}
	}
	RunAll(readers);
	return true;
}

void ReceiveQueue::Finish(const string &sender, WorkerEvent end) {
	D_ASSERT(end.kind != WorkerEventKind::DATA);
	vector<std::function<void()>> readers;
	{
		lock_guard<mutex> guard(lock);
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
		Push(std::move(entry), readers);
	}
	RunAll(readers);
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
	}
	for (auto &reply : replies) {
		reply(true);
	}
	RunAll(waiters);
}

bool ReceiveQueue::WaitsForDecode(const Entry &entry) const {
	return !entry.encoded && entry.event.kind != WorkerEventKind::DATA && decoding_senders.count(entry.sender) > 0;
}

StreamPoll ReceiveQueue::TryNext(WorkerEvent &result, std::function<void()> on_ready) {
	vector<std::function<void()>> wake;
	vector<TransmitReply> replies;
	auto poll = StreamPoll::EVENT;
	std::exception_ptr failure;
	while (true) {
		Entry entry;
		{
			lock_guard<mutex> guard(lock);
			if (closed) {
				decoded.clear();
				if (close_reason.empty()) {
					poll = StreamPoll::CLOSED;
					break;
				}
				result = WorkerEvent();
				result.kind = WorkerEventKind::EXCEPTION;
				result.exception_type = EnumUtil::ToString(ExceptionType::IO);
				result.message = close_reason;
				close_reason.clear();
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
		try {
			DecodeBatch(entry.batch.data, entry.batch.compressed, chunks);
		} catch (...) {
			failure = std::current_exception();
		}
		lock_guard<mutex> guard(lock);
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

void ReceiveQueue::NoMoreSenders() {
	vector<std::function<void()>> readers;
	{
		lock_guard<mutex> guard(lock);
		open_senders = 0;
		readers.swap(waiting_readers);
	}
	RunAll(readers);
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
