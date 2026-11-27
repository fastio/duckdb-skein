//===----------------------------------------------------------------------===//
// receiver: where the data chunks other nodes transmit to this one wait for their reader
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/plan.hpp"
#include "skein/exec/chunk_batch.hpp"

#include "duckdb/common/map.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/optional_idx.hpp"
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

//! How a receiver hands out what it takes in
enum class ReceiveOrder : uint8_t {
	//! As it comes, whoever sent it (TryNext)
	ARRIVAL,
	//! Sender by sender, each in the order it sent its batches (TryNextOf); a batch that overtook an earlier one of
	//! its sender waits for it. A sender is held back at its share of the limit, never by what others sent.
	PER_SENDER,
};

//! The chunks of `senders` senders for one reader, bounded by `limit_bytes`. A batch that arrives past the limit
//! is kept, but its call is answered only once the reader has taken the batch: a sender keeps a window of bytes in
//! flight, so that is what holds it back. The queue holds up to the limit plus the windows of its senders, which
//! is why each sender's window is its share of the limit (SenderWindow). Batches are decoded in TryNext, on the
//! reader's thread; readers on several threads decode several batches at once. With `max_decoded_bytes`, the
//! queue closes with `over_limit_message` once the chunks it took in, decoded (DataChunk::GetAllocationSize), add
//! up to more: what its reader keeps of them could not be held.
//! With ReceiveOrder::PER_SENDER each of the `senders` senders has `limit_bytes` / `senders` of the limit, at least
//! one batch, and the reader asks for the next event of a sender it names.
class ReceiveQueue : public WorkerStream {
public:
	ReceiveQueue(idx_t senders, idx_t limit_bytes, idx_t max_decoded_bytes = 0, string over_limit_message = "",
	             ReceiveOrder order = ReceiveOrder::ARRIVAL);
	//! Answers what it still holds
	~ReceiveQueue() override;

	//! ARRIVAL only
	StreamPoll TryNext(WorkerEvent &result, std::function<void()> on_ready) override;
	//! PER_SENDER only, from one reader at a time: the next event of `sender`, its DATA events in the order it sent
	//! them and then its end. PENDING registers `on_ready` for when that sender has one; CLOSED and the reason
	//! of a close as TryNext.
	StreamPoll TryNextOf(const string &sender, WorkerEvent &result, std::function<void()> on_ready);
	//! PER_SENDER only: nothing more of `sender` is taken and what it sent is dropped (its held calls are answered
	//! "closed"); false, and nothing is dropped, when a DATA event of it was read already
	bool Forget(const string &sender);

	//! A batch of `sender`. `reply` is called exactly once, possibly before this returns. `seq`: its position among
	//! the batches of the sender (PER_SENDER only; without it, it is taken as the next one).
	void Enqueue(const string &sender, ChunkBatch batch, TransmitReply reply,
	             duckdb::optional_idx seq = duckdb::optional_idx());
	//! A DATA event of a sender in this process, taken as it is. False when the queue is closed: the event is
	//! dropped. `full` is set when the queue is at its limit now: `on_space` is then called once there is room.
	bool PushLocal(WorkerEvent event, std::function<void()> on_space, bool &full);
	//! `sender` ended: END_OF_STREAM or EXCEPTION. Only the first end of a sender counts. `batches`: of an end in
	//! order, how many batches the sender enqueued before it; the end is held until that many have arrived, so it
	//! follows them all (a sender does not wait for its batches to be answered before it ends). Invalid: at once.
	void Finish(const string &sender, WorkerEvent end, duckdb::optional_idx batches = duckdb::optional_idx());
	//! No more chunks are taken; what is queued is dropped and every held call is answered. A non-empty `reason`
	//! is what the reader gets next, as an IO exception.
	void Close(const string &reason);
	//! No sender is waited for any more: the queue ends once its reader has taken what it holds
	void NoMoreSenders();
	//! Until its reader first asks for an event, the queue answers batches at once and takes local chunks while
	//! it holds at most `bytes`, instead of the limit: the senders can end before the reader starts
	void HoldUpTo(idx_t bytes);

	bool IsClosed();
	//! Bytes queued and not yet taken by the reader
	idx_t QueuedBytes();
	//! Senders that have not ended
	idx_t OpenSenders();
	//! Batches readers took and are decoding now
	idx_t Decoding();
	//! Bytes of the chunks taken in so far, decoded
	idx_t ReceivedBytes();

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

	//! What PER_SENDER keeps of one sender
	struct SenderQueue {
		std::deque<Entry> entries;
		//! Batches that came before one the sender sent earlier, by their position
		duckdb::map<uint64_t, Entry> early;
		uint64_t next_seq = 0;
		idx_t queued_bytes = 0;
		//! Chunks of a decoded batch that the reader has not taken yet
		std::deque<WorkerEvent> decoded;
		//! A DATA event of it was read
		bool read = false;
		bool forgotten = false;
		vector<std::function<void()>> readers;
		vector<std::function<void()>> waiting_local;
	};

	void Push(Entry entry, vector<std::function<void()>> &readers);
	//! PER_SENDER: `entry` joins the queue of its sender; under the lock
	void PushOf(SenderQueue &queue, Entry entry, duckdb::optional_idx seq, vector<std::function<void()>> &readers);
	//! The event a closed queue gives its reader; under the lock
	StreamPoll ClosedPoll(WorkerEvent &result);
	//! The end of a sender waits until the batches of it that readers took are decoded
	bool WaitsForDecode(const Entry &entry) const;
	//! Finish once the end may be queued; under the lock
	void EndSender(const string &sender, WorkerEvent end, vector<std::function<void()>> &readers);
	//! Counts `bytes` more taken in; true when that is more than max_decoded_bytes. Under the lock.
	bool OverLimit(idx_t bytes);
	//! What the queue holds before senders are held back; under the lock
	idx_t HeldLimit() const;
	//! The reader started: HoldUpTo ends; under the lock
	void StartReading();

	const idx_t limit_bytes;
	const ReceiveOrder order;
	//! PER_SENDER: what each sender may have queued before it is held back
	const idx_t sender_limit;
	const idx_t max_decoded_bytes;
	const string over_limit_message;
	idx_t received_bytes = 0;
	//! Set by HoldUpTo until the reader starts; 0: none
	idx_t hold_bytes = 0;
	duckdb::mutex lock;
	std::deque<Entry> entries;
	idx_t queued_bytes = 0;
	idx_t open_senders;
	duckdb::set<string> ended;
	//! Batches Enqueue got of each remote sender
	duckdb::map<string, idx_t> arrived;
	//! Ends in order that came before some of their sender's batches: the batches they wait for, and the end
	struct HeldEnd {
		idx_t batches = 0;
		WorkerEvent end;
	};
	duckdb::map<string, HeldEnd> held_ends;
	bool closed = false;
	string close_reason;
	vector<std::function<void()>> waiting_readers;
	vector<std::function<void()>> waiting_local;

	//! Chunks of decoded batches that no reader has taken yet
	std::deque<WorkerEvent> decoded;
	//! Batches being decoded, in all and by sender: the queue does not end, nor a sender, while some are
	idx_t decoding = 0;
	duckdb::map<string, idx_t> decoding_senders;

	duckdb::map<string, SenderQueue> by_sender;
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
