#include "skein/exec/exchange.hpp"

#include "skein/exec/rpc_worker.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/common/types/hash.hpp"
#include "duckdb/common/vector/unified_vector_format.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/main/database.hpp"

namespace skein {

using namespace duckdb;

namespace {

//! An end event for one bucket; WorkerEvent cannot be copied because of its chunk
WorkerEvent CopyEnd(const WorkerEvent &end) {
	WorkerEvent result;
	result.node_id = end.node_id;
	result.kind = end.kind;
	result.exception_type = end.exception_type;
	result.message = end.message;
	return result;
}

} // namespace

void ExchangeBuckets(DataChunk &chunk, const vector<idx_t> &hash_keys, idx_t bucket_count, Vector &hashes,
                     vector<SelectionVector> &selections, vector<idx_t> &counts) {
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
	// the same hash the hash aggregate and the hash join compute over their keys
	VectorOperations::Hash(chunk.data[hash_keys[0]], hashes, count);
	for (idx_t k = 1; k < hash_keys.size(); k++) {
		VectorOperations::CombineHash(hashes, chunk.data[hash_keys[k]], count);
	}
	UnifiedVectorFormat format;
	hashes.ToUnifiedFormat(format);
	auto hash_data = UnifiedVectorFormat::GetData<hash_t>(format);
	for (idx_t i = 0; i < count; i++) {
		auto mixed = duckdb::Hash<uint64_t>(hash_data[format.sel->get_index(i)] ^ 0x9E3779B97F4A7C15ULL);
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
		auto fired = make_shared_ptr<bool>(false);
		auto shared = room;
		bool full = false;
		auto taken = queue->PushLocal(
		    std::move(event),
		    [shared, fired]() {
			    vector<InterruptState> wake;
			    {
				    lock_guard<mutex> guard(shared->lock);
				    *fired = true;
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
		} else if (full && !*fired) {
			// (unless there was room again before this got here)
			room->full = true;
		}
	}

	bool Flush() override {
		lock_guard<mutex> guard(room->lock);
		return !room->closed && !queue->IsClosed();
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

} // namespace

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
// PartitionConsumer
//===--------------------------------------------------------------------===//
struct PartitionConsumer::Locals {
	mutex lock;
	set<Local *> live;
};

class PartitionConsumer::Local : public ChunkConsumerLocal {
public:
	Local(shared_ptr<Locals> owner_p, idx_t bucket_count)
	    : hashes(LogicalType::HASH), pending(bucket_count), sink_locals(bucket_count), owner(std::move(owner_p)) {
		if (owner) {
			lock_guard<mutex> guard(owner->lock);
			owner->live.insert(this);
		}
	}
	~Local() override {
		if (owner) {
			lock_guard<mutex> guard(owner->lock);
			owner->live.erase(this);
		}
	}

	//! Uncontended while the thread runs; Flush takes it to hand over what a thread left behind
	mutex lock;
	//! What splitting a chunk needs, kept from one chunk to the next
	Vector hashes;
	vector<SelectionVector> selections;
	vector<idx_t> counts;
	//! Per bucket: the rows short of a chunk, and what the bucket's sink keeps for this thread
	vector<unique_ptr<DataChunk>> pending;
	vector<unique_ptr<ChunkConsumerLocal>> sink_locals;

private:
	shared_ptr<Locals> owner;
};

PartitionConsumer::PartitionConsumer(vector<idx_t> hash_keys_p, vector<shared_ptr<BucketSink>> sinks_p)
    : hash_keys(std::move(hash_keys_p)), sinks(std::move(sinks_p)), locals(make_shared_ptr<Locals>()),
      gone(sinks.size()), readers(sinks.size()) {
	if (sinks.empty()) {
		throw InternalException("skein: an exchange needs at least one bucket");
	}
	for (auto &bucket_gone : gone) {
		bucket_gone = false;
	}
	shared = make_uniq<Local>(nullptr, sinks.size());
}

PartitionConsumer::~PartitionConsumer() {
}

unique_ptr<ChunkConsumerLocal> PartitionConsumer::MakeLocal() {
	auto local = make_uniq<Local>(locals, sinks.size());
	for (idx_t b = 0; b < sinks.size(); b++) {
		local->sink_locals[b] = sinks[b]->MakeLocal();
	}
	return std::move(local);
}

void PartitionConsumer::Refuse(idx_t bucket) {
	stopped = true;
	lock_guard<mutex> guard(refused_lock);
	if (!refused) {
		refused = true;
		refused_bucket = bucket;
	}
}

bool PartitionConsumer::ReaderGone(idx_t bucket) {
	if (!sinks[bucket]->Error().empty()) {
		return false;
	}
	if (!gone[bucket].exchange(true)) {
		--readers;
	}
	return true;
}

bool PartitionConsumer::Refused(idx_t &bucket, string &error) {
	lock_guard<mutex> guard(refused_lock);
	if (refused) {
		bucket = refused_bucket;
		error = sinks[refused_bucket]->Error();
	}
	return refused;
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
	auto &local = local_p ? static_cast<Local &>(*local_p) : *shared;
	lock_guard<mutex> guard(local.lock);
	auto &counts = local.counts;
	if (count > STANDARD_VECTOR_SIZE) {
		Vector hashes(LogicalType::HASH, count);
		ExchangeBuckets(chunk, hash_keys, sinks.size(), hashes, local.selections, counts);
	} else {
		ExchangeBuckets(chunk, hash_keys, sinks.size(), local.hashes, local.selections, counts);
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
			Refuse(b);
			return ChunkOffer::STOP;
		}
	}
	for (idx_t b = 0; b < sinks.size(); b++) {
		if (gone[b]) {
			local.pending[b].reset();
			continue;
		}
		auto &sel = local.selections[b];
		auto &pending = local.pending[b];
		idx_t offset = 0;
		while (offset < counts[b]) {
			if (!pending) {
				pending = make_uniq<DataChunk>();
				pending->Initialize(Allocator::DefaultAllocator(), chunk.GetTypes());
			}
			auto take = MinValue<idx_t>(counts[b] - offset, STANDARD_VECTOR_SIZE - pending->size());
			SelectionVector part(sel.data() + offset, take);
			// copies the values, strings and nested children included, into the pending chunk's own buffers
			pending->Append(chunk, part, take);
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

void PartitionConsumer::HandOver(Local &local) {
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
	auto &local = static_cast<Local &>(local_p);
	lock_guard<mutex> guard(local.lock);
	HandOver(local);
}

bool PartitionConsumer::Flush() {
	{
		lock_guard<mutex> guard(shared->lock);
		HandOver(*shared);
	}
	{
		lock_guard<mutex> guard(locals->lock);
		for (auto local : locals->live) {
			lock_guard<mutex> local_guard(local->lock);
			HandOver(*local);
		}
	}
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

void PartitionConsumer::Finish(WorkerEvent end, std::function<void()> on_done) {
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

void PartitionConsumer::Stop() {
	stopped = true;
	for (auto &sink : sinks) {
		sink->Cancel();
	}
}

idx_t PartitionConsumer::RowsOut() const {
	return rows_out;
}

idx_t PartitionConsumer::BytesOut() const {
	return bytes_out;
}

} // namespace skein
