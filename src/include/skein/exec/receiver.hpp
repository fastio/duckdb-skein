//===----------------------------------------------------------------------===//
// receiver: where the data chunks other nodes transmit to this one wait for their reader
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/plan.hpp"
#include "skein/exec/chunk_batch.hpp"

#include "duckdb/common/map.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/storage/object_cache.hpp"

#include <deque>
#include <functional>

namespace duckdb {
class DatabaseInstance;
} // namespace duckdb

namespace skein {

//! A receiver: the reader of one query that senders address their chunks to
struct ReceiverKey {
	string query_id;
	string receiver_id;

	bool operator<(const ReceiverKey &other) const {
		return query_id < other.query_id || (query_id == other.query_id && receiver_id < other.receiver_id);
	}
};

//! Answers one TransmitChunks call; `closed`: the receiver takes no more chunks
using TransmitReply = std::function<void(bool closed)>;

//! The chunks of `senders` senders for one reader, bounded by `limit_bytes`. A batch that arrives past the limit
//! is kept, but its call is answered only once the reader has taken the batch: a sender keeps a window of bytes in
//! flight, so that is what holds it back. The queue holds up to the limit plus the windows of its senders, which
//! is why each sender's window is its share of the limit (SenderWindow). Batches are decoded in TryNext, on the
//! reader's thread; readers on several threads decode several batches at once.
class ReceiveQueue : public WorkerStream {
public:
	ReceiveQueue(idx_t senders, idx_t limit_bytes);
	//! Answers what it still holds
	~ReceiveQueue() override;

	StreamPoll TryNext(WorkerEvent &result, std::function<void()> on_ready) override;

	//! A batch of `sender`. `reply` is called exactly once, possibly before this returns.
	void Enqueue(const string &sender, ChunkBatch batch, TransmitReply reply);
	//! A DATA event of a sender in this process, taken as it is. False when the queue is closed: the event is
	//! dropped. `full` is set when the queue is at its limit now: `on_space` is then called once there is room.
	bool PushLocal(WorkerEvent event, std::function<void()> on_space, bool &full);
	//! `sender` ended: END_OF_STREAM or EXCEPTION. Only the first end of a sender counts.
	void Finish(const string &sender, WorkerEvent end);
	//! No more chunks are taken; what is queued is dropped and every held call is answered. A non-empty `reason`
	//! is what the reader gets next, as an IO exception.
	void Close(const string &reason);
	//! No sender is waited for any more: the queue ends once its reader has taken what it holds
	void NoMoreSenders();

	bool IsClosed();
	//! Bytes queued and not yet taken by the reader
	idx_t QueuedBytes();
	//! Senders that have not ended
	idx_t OpenSenders();
	//! Batches readers took and are decoding now
	idx_t Decoding();

private:
	struct Entry {
		string sender;
		bool encoded = false;
		ChunkBatch batch;
		WorkerEvent event;
		idx_t bytes = 0;
		//! Held: answered when the reader takes the entry
		TransmitReply reply;
	};

	void Push(Entry entry, vector<std::function<void()>> &readers);
	//! The end of a sender waits until the batches of it that readers took are decoded
	bool WaitsForDecode(const Entry &entry) const;

	const idx_t limit_bytes;
	duckdb::mutex lock;
	std::deque<Entry> entries;
	idx_t queued_bytes = 0;
	idx_t open_senders;
	duckdb::set<string> ended;
	bool closed = false;
	string close_reason;
	vector<std::function<void()>> waiting_readers;
	vector<std::function<void()>> waiting_local;

	//! Chunks of decoded batches that no reader has taken yet
	std::deque<WorkerEvent> decoded;
	//! Batches being decoded, in all and by sender: the queue does not end, nor a sender, while some are
	idx_t decoding = 0;
	duckdb::map<string, idx_t> decoding_senders;
};

//! The receivers of this database, found by the TransmitChunks calls addressed to them. A receiver that was closed
//! leaves a tombstone, so that chunks that arrive late are answered "closed". Lives in the object cache.
class ReceiverRegistry : public duckdb::ObjectCacheEntry {
public:
	static duckdb::shared_ptr<ReceiverRegistry> Get(duckdb::DatabaseInstance &db);

	static string ObjectType() {
		return "skein_receiver_registry";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	duckdb::optional_idx GetEstimatedCacheMemory() const override {
		return duckdb::optional_idx();
	}

	//! Throws InvalidInputException when the key is registered or was closed already
	void Register(const ReceiverKey &key, duckdb::shared_ptr<ReceiveQueue> queue);
	//! Closes the queue (when registered) with `reason` and leaves a tombstone
	void Close(const ReceiverKey &key, const string &reason);
	//! Null when not registered; `closed` then tells whether it was closed
	duckdb::shared_ptr<ReceiveQueue> Find(const ReceiverKey &key, bool &closed);
	//! Closes every registered queue: the node stops serving
	void CloseAll(const string &reason);
	//! Registered queues
	idx_t Size();

private:
	//! Tombstones kept; older ones are forgotten
	static constexpr idx_t MAX_TOMBSTONES = 4096;

	duckdb::mutex lock;
	duckdb::map<ReceiverKey, duckdb::shared_ptr<ReceiveQueue>> queues;
	duckdb::set<ReceiverKey> tombstones;
	std::deque<ReceiverKey> tombstone_order;
};

} // namespace skein
