// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/exec/exchange.hpp"

#include "skein/exec/exec_helpers.hpp"
#include "skein/exec/rpc_worker.hpp"
#include "skein/exec/send_buffer.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/common/types/hash.hpp"
#include "duckdb/common/vector/unified_vector_format.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckdb/parallel/task.hpp"
#include "duckdb/storage/buffer_manager.hpp"

#include <chrono>
#include <deque>

namespace skein {

using namespace duckdb;

namespace {

//! What a row's hash is mixed with before its bucket is taken from it: 2^64 divided by the golden ratio, the odd
//! constant of Fibonacci hashing, which spreads hashes that differ in few bits
constexpr uint64_t BUCKET_HASH_SEED = 0x9E3779B97F4A7C15ULL;

//! Steps `step` with an interrupt that wakes this thread until it is no longer BLOCKED, waiting in between: what a
//! Flush that waits does. `flushing`, under `lock`, is what it waits on, for whoever stops it to let it go
//! (LetGo); STOP once `stopped` is set.
template <class STEP>
ChunkOffer StepUntilDone(mutex &lock, shared_ptr<InterruptDoneSignalState> &flushing, const atomic<bool> &stopped,
                         STEP &&step) {
	while (true) {
		auto signal = make_shared_ptr<InterruptDoneSignalState>();
		{
			lock_guard<mutex> guard(lock);
			flushing = signal;
		}
		if (stopped) {
			return ChunkOffer::STOP;
		}
		InterruptState interrupt {weak_ptr<InterruptDoneSignalState>(signal)};
		auto offered = step(interrupt);
		if (offered != ChunkOffer::BLOCKED) {
			lock_guard<mutex> guard(lock);
			flushing.reset();
			return offered;
		}
		signal->Await();
	}
}

//! A StepUntilDone that waits on `flushing` returns
void LetGo(mutex &lock, const shared_ptr<InterruptDoneSignalState> &flushing) {
	shared_ptr<InterruptDoneSignalState> signal;
	{
		lock_guard<mutex> guard(lock);
		signal = flushing;
	}
	if (signal) {
		signal->Signal();
	}
}

//! A copy of `chunk` in a chunk of its own: its values, strings and nested children included, in its own buffers
unique_ptr<DataChunk> OwnCopy(DataChunk &chunk) {
	auto copy = make_uniq<DataChunk>();
	copy->Initialize(Allocator::DefaultAllocator(), chunk.GetTypes(),
	                 MaxValue<idx_t>(chunk.size(), STANDARD_VECTOR_SIZE));
	copy->Append(chunk);
	return copy;
}

} // namespace

void ExchangeBuckets(DataChunk &chunk, const vector<idx_t> &hash_keys, idx_t bucket_count, Vector &hashes,
                     vector<SelectionVector> &selections, vector<idx_t> &counts, bool by_bucket) {
	if (bucket_count == 0) {
		throw InternalException("skein: an exchange needs at least one bucket");
	}
	auto count = chunk.size();
	selections.resize(bucket_count);
	counts.assign(bucket_count, 0);
	// Every selection can name the whole chunk: a caller that keeps them allocates once, not per chunk.
	for (auto &selection : selections) {
		if (!selection.IsSet() || selection.Capacity() < count) {
			selection.Initialize(MaxValue<idx_t>(count, STANDARD_VECTOR_SIZE));
		}
	}
	if (bucket_count == 1) {
		for (idx_t i = 0; i < count; i++) {
			selections[0].set_index(i, i);
		}
		counts[0] = count;
		return;
	}
	// (the keys come from the initiator; an InternalException in a query would invalidate the database)
	if (hash_keys.empty()) {
		throw InvalidInputException("skein: an exchange of %llu buckets needs a key column", bucket_count);
	}
	for (auto key : hash_keys) {
		if (key >= chunk.ColumnCount()) {
			throw InvalidInputException("skein: an exchange has key column %llu, its rows have %llu columns", key,
			                            chunk.ColumnCount());
		}
	}
	if (by_bucket) {
		auto &numbers = chunk.data[hash_keys[0]];
		if (hash_keys.size() != 1 || numbers.GetType().id() != LogicalTypeId::BIGINT) {
			throw InvalidInputException("skein: an exchange by bucket needs one BIGINT key column");
		}
		UnifiedVectorFormat format;
		numbers.ToUnifiedFormat(count, format);
		auto data = UnifiedVectorFormat::GetData<int64_t>(format);
		for (idx_t i = 0; i < count; i++) {
			const auto index = format.sel->get_index(i);
			const auto bucket =
			    format.validity.RowIsValid(index) ? static_cast<uint64_t>(data[index]) % bucket_count : 0;
			selections[bucket].set_index(counts[bucket]++, i);
		}
		return;
	}
	// the same hash the hash aggregate and the hash join compute over their keys
	VectorOperations::Hash(chunk.data[hash_keys[0]], hashes, count);
	for (idx_t k = 1; k < hash_keys.size(); k++) {
		VectorOperations::CombineHash(hashes, chunk.data[hash_keys[k]], count);
	}
	UnifiedVectorFormat format;
	hashes.ToUnifiedFormat(format);
	auto hash_data = UnifiedVectorFormat::GetData<hash_t>(format);
	for (idx_t i = 0; i < count; i++) {
		auto mixed = duckdb::Hash<uint64_t>(hash_data[format.sel->get_index(i)] ^ BUCKET_HASH_SEED);
		// (upper 32 bits) * n / 2^32: an even split without a division
		auto bucket = ((mixed >> 32) * bucket_count) >> 32;
		selections[bucket].set_index(counts[bucket]++, i);
	}
}

idx_t ExchangeBucketLimit(idx_t per_bucket_bytes, idx_t total_bytes, idx_t bucket_count) {
	auto share = MaxValue<idx_t>(total_bytes / MaxValue<idx_t>(bucket_count, 1), DEFAULT_FRAME_BYTES);
	return MinValue<idx_t>(per_bucket_bytes, share);
}

string ExchangeReceiverId(idx_t exchange, idx_t task) {
	return "ex-" + std::to_string(exchange) + "-task-" + std::to_string(task);
}

string ExchangeSenderId(idx_t task) {
	return "task-" + std::to_string(task);
}

//===--------------------------------------------------------------------===//
// ExchangeRegistry
//===--------------------------------------------------------------------===//
shared_ptr<ExchangeRegistry> ExchangeRegistry::Get(DatabaseInstance &db) {
	auto result = db.GetObjectCache().GetOrCreate<ExchangeRegistry>(ObjectType());
	if (!result) {
		throw InternalException("skein: the object cache holds something else under \"%s\"", ObjectType());
	}
	return result;
}

void ExchangeRegistry::Register(const string &exchange_id, const string &worker_id) {
	lock_guard<mutex> guard(lock);
	if (!open.insert(std::make_pair(exchange_id, worker_id)).second) {
		throw InvalidInputException("skein: worker %s of exchange %s is registered already", worker_id, exchange_id);
	}
}

void ExchangeRegistry::Unregister(const string &exchange_id, const string &worker_id) {
	lock_guard<mutex> guard(lock);
	open.erase(std::make_pair(exchange_id, worker_id));
}

idx_t ExchangeRegistry::Size() {
	lock_guard<mutex> guard(lock);
	return open.size();
}

//===--------------------------------------------------------------------===//
// Bucket sinks
//===--------------------------------------------------------------------===//
namespace {

class LocalSink : public BucketSink {
public:
	LocalSink(shared_ptr<ReceiveQueue> queue_p, string sender_p)
	    : queue(std::move(queue_p)), sender(std::move(sender_p)), room(make_shared_ptr<Room>()) {
	}

	ChunkOffer Ready(const InterruptState &interrupt) override {
		// (without the queue's lock: a close that comes after the look is seen by Add, which drops the chunk)
		if (queue->IsClosed()) {
			return ChunkOffer::STOP;
		}
		lock_guard<mutex> guard(room->lock);
		if (room->closed) {
			return ChunkOffer::STOP;
		}
		if (room->full) {
			room->waiting.push_back(interrupt);
			return ChunkOffer::BLOCKED;
		}
		return ChunkOffer::ACCEPTED;
	}

	void Add(unique_ptr<DataChunk> chunk, optional_ptr<ChunkConsumerLocal>) override {
		WorkerEvent event;
		event.node_id = sender;
		event.kind = WorkerEventKind::DATA;
		event.chunk = std::move(chunk);
		// (the callback holds nothing but the room: no allocation of its own per chunk)
		const idx_t wakes_before = room->wakes;
		auto shared = room;
		bool full = false;
		auto taken = queue->PushLocal(
		    std::move(event),
		    [shared]() {
			    vector<InterruptState> wake;
			    {
				    lock_guard<mutex> guard(shared->lock);
				    shared->wakes++;
				    shared->full = false;
				    wake.swap(shared->waiting);
			    }
			    for (auto &waiter : wake) {
				    waiter.Callback();
			    }
		    },
		    full);
		lock_guard<mutex> guard(room->lock);
		if (!taken) {
			room->closed = true;
		} else if (full && room->wakes == wakes_before) {
			// (unless there was room again before this got here)
			room->full = true;
		}
	}

	bool Flush() override {
		lock_guard<mutex> guard(room->lock);
		return !room->closed && !queue->IsClosed();
	}

	ChunkOffer TryFlush(const InterruptState &) override {
		return Flush() ? ChunkOffer::ACCEPTED : ChunkOffer::STOP;
	}

	void Finish(WorkerEvent end, std::function<void()> on_done) override {
		queue->Finish(sender, std::move(end));
		if (on_done) {
			on_done();
		}
	}

	void Cancel() override {
	}

	string Error() const override {
		return string();
	}

private:
	//! Shared with the callbacks the queue keeps, which may run after the sink is gone
	struct Room {
		mutex lock;
		bool full = false;
		bool closed = false;
		//! How often the queue said there is room again; changed under the lock
		atomic<idx_t> wakes {0};
		vector<InterruptState> waiting;
	};

	shared_ptr<ReceiveQueue> queue;
	const string sender;
	shared_ptr<Room> room;
};

class RemoteSink : public BucketSink {
public:
	explicit RemoteSink(shared_ptr<RpcChunkConsumer> consumer_p) : consumer(std::move(consumer_p)) {
	}

	ChunkOffer Ready(const InterruptState &interrupt) override {
		return consumer->Send(interrupt);
	}

	unique_ptr<ChunkConsumerLocal> MakeLocal() override {
		return consumer->MakeLocal();
	}

	void Add(unique_ptr<DataChunk> chunk, optional_ptr<ChunkConsumerLocal> local) override {
		consumer->Take(std::move(chunk), local);
	}

	void Combine(ChunkConsumerLocal &local) override {
		consumer->Combine(local);
	}

	bool Flush() override {
		return consumer->Flush();
	}

	ChunkOffer TryFlush(const InterruptState &interrupt) override {
		return consumer->TryFlush(interrupt);
	}

	void Finish(WorkerEvent end, std::function<void()> on_done) override {
		consumer->Finish(std::move(end), std::move(on_done));
	}

	void Cancel() override {
		consumer->Cancel();
	}

	string Error() const override {
		return consumer->Error();
	}

private:
	shared_ptr<RpcChunkConsumer> consumer;
};

class FailedSink : public BucketSink {
public:
	explicit FailedSink(string error_p) : error(std::move(error_p)) {
	}

	ChunkOffer Ready(const InterruptState &) override {
		return ChunkOffer::STOP;
	}
	void Add(unique_ptr<DataChunk>, optional_ptr<ChunkConsumerLocal>) override {
	}
	bool Flush() override {
		return false;
	}
	ChunkOffer TryFlush(const InterruptState &) override {
		return ChunkOffer::STOP;
	}
	void Finish(WorkerEvent, std::function<void()> on_done) override {
		if (on_done) {
			on_done();
		}
	}
	void Cancel() override {
	}
	string Error() const override {
		return error;
	}

private:
	const string error;
};

//! A receiver on another node that is sent batches encoded for several receivers: a batch it is given waits until
//! the buffer takes it, as the batches of RpcChunkConsumer do
class BatchSink : public BucketSink {
public:
	BatchSink(shared_ptr<SendBuffer> buffer_p, shared_ptr<ServerCounters> counters_p)
	    : buffer(std::move(buffer_p)), counters(std::move(counters_p)) {
	}

	ChunkOffer Ready(const InterruptState &interrupt) override {
		if (cancelled) {
			return ChunkOffer::STOP;
		}
		return SendReady(interrupt);
	}

	bool TakesBatches() const override {
		return true;
	}

	void AddBatch(ChunkBatch batch, idx_t chunks) override {
		lock_guard<mutex> guard(lock);
		ready.emplace_back(std::move(batch), chunks);
		waiting++;
	}

	void Add(unique_ptr<DataChunk> chunk, optional_ptr<ChunkConsumerLocal>) override {
		if (!chunk || chunk->size() == 0) {
			return;
		}
		vector<unique_ptr<DataChunk>> chunks;
		chunks.push_back(std::move(chunk));
		AddBatch(EncodeBatch(chunks, false), 1);
	}

	bool Flush() override {
		auto sent = StepUntilDone(lock, flushing, cancelled,
		                          [&](const InterruptState &interrupt) { return SendReady(interrupt); });
		return sent == ChunkOffer::ACCEPTED;
	}

	ChunkOffer TryFlush(const InterruptState &interrupt) override {
		if (cancelled) {
			return ChunkOffer::STOP;
		}
		return SendReady(interrupt);
	}

	void Finish(WorkerEvent end, std::function<void()> on_done) override {
		buffer->Finish(std::move(end), std::move(on_done));
	}

	void Cancel() override {
		cancelled = true;
		LetGo(lock, flushing);
	}

	string Error() const override {
		return buffer->Error();
	}

private:
	//! Offers the batches that wait, oldest first, until the buffer is full (BLOCKED) or stopped (STOP)
	ChunkOffer SendReady(const InterruptState &interrupt) {
		while (true) {
			if (waiting == 0) {
				return ChunkOffer::ACCEPTED;
			}
			std::pair<ChunkBatch, idx_t> entry;
			{
				lock_guard<mutex> guard(lock);
				if (ready.empty()) {
					return ChunkOffer::ACCEPTED;
				}
				entry = std::move(ready.front());
				ready.pop_front();
				waiting--;
			}
			// (the buffer empties the batch it takes)
			const auto compressed = entry.first.compressed;
			const auto raw_bytes = entry.first.raw_bytes;
			const auto wire_bytes = entry.first.data.size();
			auto offered = buffer->Offer(entry.first, interrupt);
			if (offered == ChunkOffer::ACCEPTED) {
				counters->data_batches++;
				counters->data_chunks += NumericCast<int64_t>(entry.second);
				counters->data_compressed_batches += compressed ? 1 : 0;
				counters->data_raw_bytes += NumericCast<int64_t>(raw_bytes);
				counters->data_wire_bytes += NumericCast<int64_t>(wire_bytes);
				continue;
			}
			lock_guard<mutex> guard(lock);
			ready.push_front(std::move(entry));
			waiting++;
			return offered;
		}
	}

	shared_ptr<SendBuffer> buffer;
	shared_ptr<ServerCounters> counters;
	atomic<bool> cancelled {false};
	mutex lock;
	std::deque<std::pair<ChunkBatch, idx_t>> ready;
	//! The size of `ready`, changed under the lock and read without it
	atomic<idx_t> waiting {0};
	//! What a Flush waits on, so that Cancel can let it go
	shared_ptr<InterruptDoneSignalState> flushing;
};

} // namespace

shared_ptr<BucketSink> MakeBatchSink(shared_ptr<SendBuffer> buffer, shared_ptr<ServerCounters> counters) {
	return make_shared_ptr<BatchSink>(std::move(buffer), std::move(counters));
}

shared_ptr<BucketSink> MakeLocalSink(shared_ptr<ReceiveQueue> queue, string sender_id) {
	return make_shared_ptr<LocalSink>(std::move(queue), std::move(sender_id));
}

shared_ptr<BucketSink> MakeRemoteSink(shared_ptr<RpcChunkConsumer> consumer) {
	return make_shared_ptr<RemoteSink>(std::move(consumer));
}

shared_ptr<BucketSink> MakeFailedSink(string error) {
	return make_shared_ptr<FailedSink>(std::move(error));
}

//===--------------------------------------------------------------------===//
// SinkOutput
//===--------------------------------------------------------------------===//
SinkOutput::ThreadState::ThreadState(shared_ptr<ThreadStates> owner_p) : owner(std::move(owner_p)) {
	if (owner) {
		lock_guard<mutex> guard(owner->lock);
		owner->live.insert(this);
	}
}

SinkOutput::ThreadState::~ThreadState() {
	Leave();
}

void SinkOutput::ThreadState::Leave() {
	if (owner) {
		lock_guard<mutex> guard(owner->lock);
		owner->live.erase(this);
	}
	owner.reset();
}

SinkOutput::SinkOutput(vector<shared_ptr<BucketSink>> sinks_p)
    : sinks(std::move(sinks_p)), states(make_shared_ptr<ThreadStates>()), gone(sinks.size()), readers(sinks.size()) {
	if (sinks.empty()) {
		throw InternalException("skein: an exchange needs at least one consumer task");
	}
	for (auto &bucket_gone : gone) {
		bucket_gone = false;
	}
}

SinkOutput::~SinkOutput() {
}

void SinkOutput::HandOverAll() {
	{
		lock_guard<mutex> guard(shared->lock);
		HandOver(*shared);
	}
	lock_guard<mutex> guard(states->lock);
	for (auto state : states->live) {
		lock_guard<mutex> state_guard(state->lock);
		HandOver(*state);
	}
}

void SinkOutput::Refuse(idx_t bucket) {
	stopped = true;
	lock_guard<mutex> guard(refused_lock);
	if (!refused) {
		refused = true;
		refused_bucket = bucket;
	}
}

bool SinkOutput::ReaderGone(idx_t bucket) {
	if (!sinks[bucket]->Error().empty()) {
		return false;
	}
	if (!gone[bucket].exchange(true) && --readers == 0) {
		last_gone = bucket;
	}
	return true;
}

bool SinkOutput::Refused(idx_t &bucket, string &error) {
	lock_guard<mutex> guard(refused_lock);
	if (refused) {
		bucket = refused_bucket;
		error = sinks[refused_bucket]->Error();
	}
	return refused;
}

bool SinkOutput::Flush() {
	HandOverAll();
	for (idx_t b = 0; b < sinks.size(); b++) {
		if (stopped) {
			return false;
		}
		if (gone[b] || sinks[b]->Flush()) {
			continue;
		}
		if (stopped) {
			return false;
		}
		if (!ReaderGone(b)) {
			Refuse(b);
			return false;
		}
	}
	return !stopped;
}

ChunkOffer SinkOutput::TryFlush(const InterruptState &interrupt) {
	HandOverAll();
	for (idx_t b = 0; b < sinks.size(); b++) {
		if (stopped) {
			return ChunkOffer::STOP;
		}
		if (gone[b]) {
			continue;
		}
		auto flushed = sinks[b]->TryFlush(interrupt);
		if (flushed == ChunkOffer::ACCEPTED) {
			continue;
		}
		if (flushed == ChunkOffer::BLOCKED) {
			return flushed;
		}
		if (stopped) {
			return ChunkOffer::STOP;
		}
		if (!ReaderGone(b)) {
			Refuse(b);
			return ChunkOffer::STOP;
		}
	}
	return stopped ? ChunkOffer::STOP : ChunkOffer::ACCEPTED;
}

void SinkOutput::Finish(WorkerEvent end, std::function<void()> on_done) {
	D_ASSERT(end.kind != WorkerEventKind::DATA);
	auto left = make_shared_ptr<atomic<idx_t>>(sinks.size());
	for (auto &sink : sinks) {
		sink->Finish(CopyEnd(end), [left, on_done]() {
			if (--*left == 0 && on_done) {
				on_done();
			}
		});
	}
}

void SinkOutput::Stop() {
	stopped = true;
	for (auto &sink : sinks) {
		sink->Cancel();
	}
}

idx_t SinkOutput::RowsOut() const {
	return rows_out;
}

idx_t SinkOutput::BytesOut() const {
	return bytes_out;
}

//===--------------------------------------------------------------------===//
// PartitionConsumer
//===--------------------------------------------------------------------===//
class PartitionConsumer::Local : public SinkOutput::ThreadState {
public:
	Local(shared_ptr<ThreadStates> owner, idx_t bucket_count)
	    : ThreadState(std::move(owner)), hashes(LogicalType::HASH), pending(bucket_count), sink_locals(bucket_count) {
	}
	~Local() override {
		Leave();
	}

	//! What splitting a chunk needs, kept from one chunk to the next
	Vector hashes;
	vector<SelectionVector> selections;
	vector<idx_t> counts;
	//! With one bucket: every row of a chunk in order, made once (ExchangeBuckets would name them chunk by chunk)
	SelectionVector identity;
	//! Per bucket: the rows short of a chunk, and what the bucket's sink keeps for this thread
	vector<unique_ptr<DataChunk>> pending;
	vector<unique_ptr<ChunkConsumerLocal>> sink_locals;
	//! ROUND_ROBIN: the bucket the next chunk of this thread goes to
	idx_t next_bucket = 0;
};

PartitionConsumer::PartitionConsumer(vector<idx_t> hash_keys_p, vector<shared_ptr<BucketSink>> sinks_p,
                                     bool round_robin_p, bool by_bucket_p)
    : SinkOutput(std::move(sinks_p)), hash_keys(std::move(hash_keys_p)), round_robin(round_robin_p),
      by_bucket(by_bucket_p) {
	shared = make_uniq<Local>(nullptr, sinks.size());
}

PartitionConsumer::~PartitionConsumer() {
}

unique_ptr<ChunkConsumerLocal> PartitionConsumer::MakeLocal() {
	auto local = make_uniq<Local>(states, sinks.size());
	for (idx_t b = 0; b < sinks.size(); b++) {
		local->sink_locals[b] = sinks[b]->MakeLocal();
	}
	return std::move(local);
}

ChunkOffer PartitionConsumer::Offer(DataChunk &chunk, const InterruptState &interrupt,
                                    optional_ptr<ChunkConsumerLocal> local_p) {
	if (stopped) {
		return ChunkOffer::STOP;
	}
	auto count = chunk.size();
	if (count == 0) {
		return ChunkOffer::ACCEPTED;
	}
	auto &local = local_p ? local_p->Cast<Local>() : shared->Cast<Local>();
	lock_guard<mutex> guard(local.lock);
	auto &counts = local.counts;
	// (one bucket takes every row in order: a chunk of a vector at most is appended as it is, without a selection)
	const bool whole = sinks.size() == 1 && count <= STANDARD_VECTOR_SIZE;
	if (whole) {
		counts.assign(1, count);
		if (!local.identity.IsSet()) {
			local.identity.Initialize(STANDARD_VECTOR_SIZE);
			for (idx_t i = 0; i < STANDARD_VECTOR_SIZE; i++) {
				local.identity.set_index(i, i);
			}
		}
	} else if (round_robin) {
		// (the whole chunk to one bucket, the next one to the bucket after it)
		const auto bucket = local.next_bucket++ % sinks.size();
		local.selections.resize(sinks.size());
		counts.assign(sinks.size(), 0);
		auto &selection = local.selections[bucket];
		if (!selection.IsSet() || selection.Capacity() < count) {
			selection.Initialize(MaxValue<idx_t>(count, STANDARD_VECTOR_SIZE));
		}
		for (idx_t i = 0; i < count; i++) {
			selection.set_index(i, i);
		}
		counts[bucket] = count;
	} else if (count > STANDARD_VECTOR_SIZE) {
		Vector hashes(LogicalType::HASH, count);
		ExchangeBuckets(chunk, hash_keys, sinks.size(), hashes, local.selections, counts, by_bucket);
	} else {
		ExchangeBuckets(chunk, hash_keys, sinks.size(), local.hashes, local.selections, counts, by_bucket);
	}
	// Every bucket the chunk has rows for has room before any row is taken: after BLOCKED the executor offers the
	// same chunk again, and rows taken now would then be there twice.
	for (idx_t b = 0; b < sinks.size(); b++) {
		if (counts[b] == 0) {
			continue;
		}
		if (!gone[b]) {
			auto ready = sinks[b]->Ready(interrupt);
			if (ready == ChunkOffer::BLOCKED) {
				return ChunkOffer::BLOCKED;
			}
			if (ready != ChunkOffer::STOP) {
				continue;
			}
			if (!ReaderGone(b)) {
				Refuse(b);
				return ChunkOffer::STOP;
			}
		}
		if (readers == 0) {
			Refuse(last_gone);
			return ChunkOffer::STOP;
		}
	}
	for (idx_t b = 0; b < sinks.size(); b++) {
		if (gone[b]) {
			local.pending[b].reset();
			continue;
		}
		auto &sel = whole ? local.identity : local.selections[b];
		auto &pending = local.pending[b];
		idx_t offset = 0;
		while (offset < counts[b]) {
			if (!pending) {
				pending = make_uniq<DataChunk>();
				pending->Initialize(Allocator::DefaultAllocator(), chunk.GetTypes());
			}
			auto take = MinValue<idx_t>(counts[b] - offset, STANDARD_VECTOR_SIZE - pending->size());
			// copies the values, strings and nested children included, into the pending chunk's own buffers
			if (whole && take == count) {
				pending->Append(chunk);
			} else {
				SelectionVector part(sel.data() + offset, take);
				pending->Append(chunk, part, take);
			}
			offset += take;
			if (pending->size() >= STANDARD_VECTOR_SIZE) {
				AddToSink(b, std::move(pending), local);
			}
		}
	}
	rows_out += count;
	return ChunkOffer::ACCEPTED;
}

void PartitionConsumer::AddToSink(idx_t bucket, unique_ptr<DataChunk> chunk, Local &local) {
	bytes_out += chunk->GetAllocationSize();
	sinks[bucket]->Add(std::move(chunk), local.sink_locals[bucket].get());
}

void PartitionConsumer::HandOver(ThreadState &state) {
	auto &local = state.Cast<Local>();
	for (idx_t b = 0; b < sinks.size(); b++) {
		auto rest = std::move(local.pending[b]);
		if (gone[b]) {
			continue;
		}
		if (rest && rest->size() > 0) {
			AddToSink(b, std::move(rest), local);
		}
		if (local.sink_locals[b]) {
			sinks[b]->Combine(*local.sink_locals[b]);
		}
	}
}

void PartitionConsumer::Combine(ChunkConsumerLocal &local_p) {
	auto &local = local_p.Cast<Local>();
	lock_guard<mutex> guard(local.lock);
	HandOver(local);
}

//===--------------------------------------------------------------------===//
// BroadcastConsumer
//===--------------------------------------------------------------------===//
class BroadcastConsumer::Local : public SinkOutput::ThreadState {
public:
	explicit Local(shared_ptr<ThreadStates> owner) : ThreadState(std::move(owner)) {
	}
	~Local() override {
		Leave();
	}

	BatchWriter writer;
	//! When the first chunk of the batch was added
	int64_t since = 0;
};

BroadcastConsumer::BroadcastConsumer(vector<shared_ptr<BucketSink>> sinks_p, WireCompression compression,
                                     idx_t frame_bytes_p, shared_ptr<ServerCounters> counters_p)
    : SinkOutput(std::move(sinks_p)), frame_bytes(frame_bytes_p), counters(std::move(counters_p)),
      chooser(make_uniq<CompressionChooser>(compression)) {
	shared = make_uniq<Local>(nullptr);
	if (!counters) {
		counters = make_shared_ptr<ServerCounters>();
	}
}

BroadcastConsumer::~BroadcastConsumer() {
}

unique_ptr<ChunkConsumerLocal> BroadcastConsumer::MakeLocal() {
	return make_uniq<Local>(states);
}

void BroadcastConsumer::Seal(Local &local) {
	if (local.writer.Empty()) {
		return;
	}
	const auto chunks = local.writer.Chunks();
	auto batch = local.writer.Finish(chooser->Compress());
	chooser->Sampled(batch.compressed, batch.raw_bytes, batch.data.size(), batch.compress_ns);
	counters->data_serialize_ns += batch.serialize_ns;
	counters->data_compress_ns += batch.compress_ns;
#ifdef SKEIN_TESTING
	batches++;
#endif
	// (a copy shares the bytes of the batch: they are encoded once for every receiver)
	for (idx_t b = 0; b < sinks.size(); b++) {
		if (!gone[b] && sinks[b]->TakesBatches()) {
			sinks[b]->AddBatch(batch, chunks);
		}
	}
}

void BroadcastConsumer::HandOver(ThreadState &state) {
	Seal(state.Cast<Local>());
}

ChunkOffer BroadcastConsumer::Offer(DataChunk &chunk, const InterruptState &interrupt,
                                    optional_ptr<ChunkConsumerLocal> local_p) {
	if (stopped) {
		return ChunkOffer::STOP;
	}
	auto &local = local_p ? local_p->Cast<Local>() : shared->Cast<Local>();
	lock_guard<mutex> guard(local.lock);
	if (chunk.size() > 0 && !local.writer.Empty() && NowUs() - local.since >= MAX_PENDING_US) {
		Seal(local);
	}
	// Every sink has room before the chunk is taken: after BLOCKED the executor offers the same chunk again, and a
	// sink that took it now would then have it twice.
	for (idx_t b = 0; b < sinks.size(); b++) {
		if (gone[b]) {
			continue;
		}
		auto ready = sinks[b]->Ready(interrupt);
		if (ready == ChunkOffer::BLOCKED) {
			return ChunkOffer::BLOCKED;
		}
		if (ready != ChunkOffer::STOP) {
			continue;
		}
		if (!ReaderGone(b)) {
			Refuse(b);
			return ChunkOffer::STOP;
		}
		if (readers == 0) {
			Refuse(last_gone);
			return ChunkOffer::STOP;
		}
	}
	if (readers == 0) {
		// (every sink had lost its reader before)
		Refuse(last_gone);
		return ChunkOffer::STOP;
	}
	const auto count = chunk.size();
	if (count == 0) {
		return ChunkOffer::ACCEPTED;
	}
	bool encode = false;
	optional_idx last_local;
	for (idx_t b = 0; b < sinks.size(); b++) {
		if (gone[b]) {
			continue;
		}
		if (sinks[b]->TakesBatches()) {
			encode = true;
		} else {
			last_local = b;
		}
	}
	// A sink in this process keeps the chunk it gets, so each one gets a copy of its own; the batches are encoded
	// from the first copy, or from the chunk itself when no sink here keeps one (BatchWriter::Add keeps nothing).
	unique_ptr<DataChunk> copy;
	if (last_local.IsValid()) {
		copy = OwnCopy(chunk);
		bytes_out += copy->GetAllocationSize();
	} else {
		bytes_out += chunk.GetAllocationSize();
	}
	if (encode) {
		if (local.writer.Empty()) {
			local.since = NowUs();
		}
		if (copy) {
			local.writer.Add(*copy);
		} else {
			local.writer.Add(*SendView(chunk));
		}
		if (local.writer.Bytes() >= frame_bytes) {
			Seal(local);
		}
	}
	for (idx_t b = 0; last_local.IsValid() && b < last_local.GetIndex(); b++) {
		if (!gone[b] && !sinks[b]->TakesBatches()) {
			sinks[b]->Add(OwnCopy(*copy));
		}
	}
	if (last_local.IsValid()) {
		sinks[last_local.GetIndex()]->Add(std::move(copy));
	}
	rows_out += count;
	return ChunkOffer::ACCEPTED;
}

void BroadcastConsumer::Combine(ChunkConsumerLocal &local_p) {
	auto &local = local_p.Cast<Local>();
	lock_guard<mutex> guard(local.lock);
	Seal(local);
}

#ifdef SKEIN_TESTING
idx_t BroadcastConsumer::BatchesEncoded() const {
	return batches;
}
#endif

//===--------------------------------------------------------------------===//
// MultiCastOutput
//===--------------------------------------------------------------------===//
//! What the sinks of the routes of a multicast wake instead of the executor's task. A task woken while it is not
//! blocked keeps the thread that wakes it busy until it blocks (Executor::RescheduleTask), and an offer that
//! leaves a chunk with one route because another took it does not block: the task is woken only once armed.
//! It is a Task only because InterruptState wakes nothing else but a Task (TASK mode, through Reschedule) or a
//! thread blocked on a signal (BLOCKING mode); no scheduler queues it. It has no work of its own: run anyway, it
//! passes the wake on as Reschedule does, rather than lose it.
class InterruptRelay : public Task {
public:
	TaskExecutionResult Execute(TaskExecutionMode) override {
		Reschedule();
		return TaskExecutionResult::TASK_FINISHED;
	}
	void Deschedule() override {
	}
	void Reschedule() override {
		InterruptState wake;
		{
			lock_guard<mutex> guard(lock);
			if (!armed) {
				fired = true;
				return;
			}
			armed = false;
			wake = target;
		}
		wake.Callback();
	}
	string TaskType() const override {
		return "SkeinMulticastRelay";
	}

	//! Before the routes are offered a chunk
	void Reset() {
		lock_guard<mutex> guard(lock);
		armed = false;
		fired = false;
	}
	//! `interrupt` is woken at the next wake; false when a route woke since Reset, which may have room again
	bool Arm(const InterruptState &interrupt) {
		lock_guard<mutex> guard(lock);
		if (fired) {
			return false;
		}
		armed = true;
		target = interrupt;
		return true;
	}
	InterruptState Interrupt() {
		return InterruptState(weak_ptr<Task>(shared_from_this()));
	}

private:
	mutex lock;
	bool armed = false;
	bool fired = false;
	InterruptState target;
};

namespace {

//! Rows a route holds in the buffer manager: appended to until the route starts handing them on, then read to
//! the end and dropped
struct HeldSegment {
	HeldSegment(BufferManager &buffer_manager, const vector<LogicalType> &types)
	    : rows(make_uniq<ColumnDataCollection>(buffer_manager, types)) {
		rows->InitializeAppend(append);
	}

	unique_ptr<ColumnDataCollection> rows;
	ColumnDataAppendState append;
	ColumnDataScanState scan;
	bool reading = false;
	//! Read and not taken by the route yet
	unique_ptr<DataChunk> current;
	idx_t bytes = 0;
};

} // namespace

struct MultiCastOutput::Route {
	explicit Route(shared_ptr<ExchangeOutput> output_p) : output(std::move(output_p)) {
	}

	//! What it holds goes; under `lock`
	void Drop() {
		queue.clear();
		queued_bytes = 0;
		segments.clear();
		segment_bytes = 0;
		held_rows = 0;
	}

	shared_ptr<ExchangeOutput> output;
	mutex lock;
	//! Held in memory, then in the buffer manager; handed on in that order
	std::deque<unique_ptr<DataChunk>> queue;
	idx_t queued_bytes = 0;
	std::deque<unique_ptr<HeldSegment>> segments;
	idx_t segment_bytes = 0;
	//! Of `queue` and `segments`; changed under the lock and read without it
	atomic<idx_t> held_rows {0};
	atomic<bool> gone {false};
	//! Whether it was given its end; touched by the thread that calls Finish and Deliver only
	bool ended = false;
	atomic<idx_t> spill_bytes {0};
};

class MultiCastOutput::Local : public ChunkConsumerLocal {
public:
	//! What each route keeps for the thread
	vector<unique_ptr<ChunkConsumerLocal>> routes;
	shared_ptr<InterruptRelay> relay = make_shared_ptr<InterruptRelay>();
};

MultiCastOutput::MultiCastOutput(DatabaseInstance &db, vector<shared_ptr<ExchangeOutput>> routes_p,
                                 idx_t memory_bytes_p)
    : database(db.shared_from_this()), memory_bytes(memory_bytes_p), live(routes_p.size()),
      shared_relay(make_shared_ptr<InterruptRelay>()) {
	if (routes_p.empty()) {
		throw InternalException("skein: a stage that writes several exchanges needs at least one");
	}
	for (auto &route : routes_p) {
		routes.push_back(make_uniq<Route>(std::move(route)));
	}
}

MultiCastOutput::~MultiCastOutput() {
}

unique_ptr<ChunkConsumerLocal> MultiCastOutput::MakeLocal() {
	auto local = make_uniq<Local>();
	for (auto &route : routes) {
		local->routes.push_back(route->output->MakeLocal());
	}
	return std::move(local);
}

void MultiCastOutput::Fail(idx_t route) {
	stopped = true;
	lock_guard<mutex> guard(lock);
	if (!failed) {
		failed = true;
		failed_route = route;
	}
}

bool MultiCastOutput::RouteGone(idx_t r) {
	auto &route = *routes[r];
	idx_t bucket = 0;
	string error;
	if (route.output->Refused(bucket, error) && error.empty()) {
		if (!route.gone.exchange(true)) {
			--live;
		}
		lock_guard<mutex> guard(route.lock);
		route.Drop();
		return true;
	}
	if (!error.empty()) {
		Fail(r);
	}
	stopped = true;
	return false;
}

ChunkOffer MultiCastOutput::Drain(Route &route, const InterruptState &interrupt) {
	while (true) {
		optional_ptr<DataChunk> next;
		optional_ptr<HeldSegment> segment;
		if (!route.queue.empty()) {
			next = route.queue.front().get();
		} else if (!route.segments.empty()) {
			segment = route.segments.front().get();
			if (!segment->reading) {
				// (what is read is copied out: it stays valid while the route holds it back)
				segment->rows->InitializeScan(segment->scan, ColumnDataScanProperties::DISALLOW_ZERO_COPY);
				segment->reading = true;
			}
			if (!segment->current) {
				segment->current = make_uniq<DataChunk>();
				segment->rows->InitializeScanChunk(segment->scan, *segment->current);
				if (!segment->rows->Scan(segment->scan, *segment->current)) {
					route.segment_bytes -= segment->bytes;
					route.segments.pop_front();
					continue;
				}
			}
			next = segment->current.get();
		} else {
			return ChunkOffer::ACCEPTED;
		}
		auto offered = route.output->Offer(*next, interrupt);
		if (offered != ChunkOffer::ACCEPTED) {
			return offered;
		}
		route.held_rows -= next->size();
		if (segment) {
			segment->current.reset();
		} else {
			route.queued_bytes -= route.queue.front()->GetAllocationSize();
			route.queue.pop_front();
		}
	}
}

void MultiCastOutput::Hold(Route &route, DataChunk &chunk) {
	// What the chunk takes in memory is known once it is copied; a chunk that clearly does not fit any more goes
	// to the buffer manager as it is (ColumnDataCollection::Append copies it), without a copy of its own first.
	unique_ptr<DataChunk> copy;
	if (route.queued_bytes + chunk.GetAllocationSize() <= memory_bytes) {
		copy = OwnCopy(chunk);
		const auto bytes = copy->GetAllocationSize();
		if (route.queued_bytes + bytes <= memory_bytes) {
			route.queued_bytes += bytes;
			route.queue.push_back(std::move(copy));
			route.held_rows += chunk.size();
			return;
		}
	}
	if (route.segments.empty() || route.segments.back()->reading) {
		auto &buffer_manager = BufferManager::GetBufferManager(*database);
		route.segments.push_back(make_uniq<HeldSegment>(buffer_manager, chunk.GetTypes()));
	}
	auto &segment = *route.segments.back();
	const auto before = segment.rows->AllocationSize();
	segment.rows->Append(segment.append, copy ? *copy : chunk);
	const auto added = segment.rows->AllocationSize() - before;
	segment.bytes += added;
	route.segment_bytes += added;
	route.spill_bytes += added;
	route.held_rows += chunk.size();
}

ChunkOffer MultiCastOutput::Offer(DataChunk &chunk, const InterruptState &interrupt,
                                  optional_ptr<ChunkConsumerLocal> local_p) {
	if (stopped) {
		return ChunkOffer::STOP;
	}
	if (chunk.size() == 0) {
		return ChunkOffer::ACCEPTED;
	}
	if (local_p) {
		auto &local = local_p->Cast<Local>();
		return OfferRoutes(chunk, interrupt, &local.routes, *local.relay);
	}
	lock_guard<mutex> guard(shared_lock);
	return OfferRoutes(chunk, interrupt, nullptr, *shared_relay);
}

ChunkOffer MultiCastOutput::OfferRoutes(DataChunk &chunk, const InterruptState &interrupt,
                                        optional_ptr<vector<unique_ptr<ChunkConsumerLocal>>> locals,
                                        InterruptRelay &relay) {
	vector<idx_t> blocked;
	while (true) {
		relay.Reset();
		const auto wake = relay.Interrupt();
		bool taken = false;
		blocked.clear();
		for (idx_t r = 0; r < routes.size(); r++) {
			auto &route = *routes[r];
			if (route.gone) {
				continue;
			}
			optional_ptr<ChunkConsumerLocal> route_local = locals ? (*locals)[r].get() : nullptr;
			auto offered = ChunkOffer::ACCEPTED;
			if (route.held_rows > 0) {
				// (what it holds goes first: a route that cannot take that cannot take this chunk either)
				lock_guard<mutex> guard(route.lock);
				offered = Drain(route, wake);
				if (offered == ChunkOffer::ACCEPTED) {
					offered = route.output->Offer(chunk, wake, route_local);
				}
			} else {
				offered = route.output->Offer(chunk, wake, route_local);
			}
			if (offered == ChunkOffer::ACCEPTED) {
				taken = true;
			} else if (offered == ChunkOffer::BLOCKED) {
				blocked.push_back(r);
			} else if (!RouteGone(r)) {
				return ChunkOffer::STOP;
			}
		}
		if (live == 0) {
			stopped = true;
			return ChunkOffer::STOP;
		}
		if (!taken) {
			// Every route holds it back: the producer waits once even the one that holds least holds its share
			// in memory. Nothing was taken then, and the executor offers the same chunk again.
			idx_t least = NumericLimits<idx_t>::Maximum();
			for (auto r : blocked) {
				auto &route = *routes[r];
				lock_guard<mutex> guard(route.lock);
				least = MinValue<idx_t>(least, route.queued_bytes + route.segment_bytes);
			}
			if (least >= memory_bytes) {
				if (relay.Arm(interrupt)) {
					return ChunkOffer::BLOCKED;
				}
				continue;
			}
		}
		for (auto r : blocked) {
			auto &route = *routes[r];
			lock_guard<mutex> guard(route.lock);
			if (!route.gone) {
				Hold(route, chunk);
			}
		}
		return ChunkOffer::ACCEPTED;
	}
}

void MultiCastOutput::Combine(ChunkConsumerLocal &local_p) {
	auto &local = local_p.Cast<Local>();
	for (idx_t r = 0; r < routes.size(); r++) {
		if (local.routes[r]) {
			routes[r]->output->Combine(*local.routes[r]);
		}
	}
}

ChunkOffer MultiCastOutput::DrainRoute(idx_t r, const InterruptState &interrupt) {
	auto &route = *routes[r];
	if (route.gone) {
		return ChunkOffer::ACCEPTED;
	}
	auto offered = ChunkOffer::ACCEPTED;
	if (route.held_rows > 0) {
		lock_guard<mutex> guard(route.lock);
		offered = Drain(route, interrupt);
	}
	if (offered == ChunkOffer::ACCEPTED) {
		offered = route.output->TryFlush(interrupt);
	}
	if (offered == ChunkOffer::STOP && RouteGone(r)) {
		return ChunkOffer::ACCEPTED;
	}
	return offered;
}

bool MultiCastOutput::Flush() {
	auto drained = StepUntilDone(lock, flushing, stopped, [&](const InterruptState &interrupt) {
		bool waiting = false;
		for (idx_t r = 0; r < routes.size(); r++) {
			auto route_drained = DrainRoute(r, interrupt);
			if (route_drained == ChunkOffer::STOP) {
				return ChunkOffer::STOP;
			}
			waiting = waiting || route_drained == ChunkOffer::BLOCKED;
		}
		return waiting ? ChunkOffer::BLOCKED : ChunkOffer::ACCEPTED;
	});
	return drained == ChunkOffer::ACCEPTED && live > 0 && !stopped;
}

ChunkOffer MultiCastOutput::TryFlush(const InterruptState &) {
	return stopped ? ChunkOffer::STOP : ChunkOffer::ACCEPTED;
}

void MultiCastOutput::EndRoute(Route &route, WorkerEvent route_end) {
	if (route.ended) {
		return;
	}
	route.ended = true;
	{
		lock_guard<mutex> guard(route.lock);
		route.Drop();
	}
	auto left = ending;
	auto done = on_done;
	route.output->Finish(std::move(route_end), [left, done]() {
		if (--*left == 0 && done) {
			done();
		}
	});
}

void MultiCastOutput::Finish(WorkerEvent end_p, std::function<void()> on_done_p) {
	D_ASSERT(end_p.kind != WorkerEventKind::DATA);
	D_ASSERT(!end);
	end = make_uniq<WorkerEvent>(CopyEnd(end_p));
	on_done = std::move(on_done_p);
	ending = make_shared_ptr<atomic<idx_t>>(routes.size());
	for (auto &route : routes) {
		if (end->kind != WorkerEventKind::END_OF_STREAM || route->gone) {
			EndRoute(*route, CopyEnd(*end));
		}
	}
}

ChunkOffer MultiCastOutput::Deliver(const InterruptState &interrupt) {
	if (!end) {
		return ChunkOffer::ACCEPTED;
	}
	if (stopped) {
		// what was not handed on is not all of it
		auto interrupted = CopyEnd(*end);
		interrupted.kind = WorkerEventKind::EXCEPTION;
		interrupted.exception_type = EnumUtil::ToString(ExceptionType::INTERRUPT);
		interrupted.message = EXCHANGE_CANCELLED_MESSAGE;
		for (auto &route : routes) {
			EndRoute(*route, CopyEnd(interrupted));
		}
		return ChunkOffer::ACCEPTED;
	}
	bool waiting = false;
	for (idx_t r = 0; r < routes.size(); r++) {
		auto &route = *routes[r];
		if (route.ended) {
			continue;
		}
		auto drained = DrainRoute(r, interrupt);
		if (drained == ChunkOffer::ACCEPTED) {
			EndRoute(route, CopyEnd(*end));
		} else if (drained == ChunkOffer::BLOCKED) {
			waiting = true;
		} else {
			return ChunkOffer::STOP;
		}
	}
	return waiting ? ChunkOffer::BLOCKED : ChunkOffer::ACCEPTED;
}

void MultiCastOutput::Stop() {
	stopped = true;
	for (auto &route : routes) {
		route->output->Stop();
	}
	LetGo(lock, flushing);
}

bool MultiCastOutput::Refused(idx_t &bucket, string &error) {
	{
		lock_guard<mutex> guard(lock);
		if (failed) {
			return routes[failed_route]->output->Refused(bucket, error);
		}
	}
	if (live == 0) {
		bucket = 0;
		error.clear();
		return true;
	}
	return false;
}

idx_t MultiCastOutput::RefusedOutput() const {
	lock_guard<mutex> guard(lock);
	return failed ? failed_route : 0;
}

idx_t MultiCastOutput::RowsOut() const {
	idx_t result = 0;
	for (auto &route : routes) {
		result += route->output->RowsOut();
	}
	return result;
}

idx_t MultiCastOutput::BytesOut() const {
	idx_t result = 0;
	for (auto &route : routes) {
		result += route->output->BytesOut();
	}
	return result;
}

idx_t MultiCastOutput::SpillBytes() const {
	idx_t result = 0;
	for (auto &route : routes) {
		result += route->spill_bytes;
	}
	return result;
}

idx_t MultiCastOutput::HeldBytes() const {
	idx_t result = 0;
	for (auto &route : routes) {
		lock_guard<mutex> guard(route->lock);
		result += route->queued_bytes + route->segment_bytes;
	}
	return result;
}

} // namespace skein
