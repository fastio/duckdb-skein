#include "skein/exec/exchange.hpp"

#include "skein/exec/rpc_worker.hpp"

#include "duckdb/common/exception.hpp"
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

void ExchangeBuckets(DataChunk &chunk, idx_t key_count, idx_t bucket_count, Vector &hashes,
                     vector<SelectionVector> &selections, vector<idx_t> &counts) {
	if (bucket_count == 0) {
		throw InternalException("skein: an exchange needs at least one bucket");
	}
	auto count = chunk.size();
	selections.resize(bucket_count);
	counts.assign(bucket_count, 0);
	if (bucket_count == 1) {
		if (selections[0].Capacity() < count || !selections[0].IsSet()) {
			selections[0].Initialize(MaxValue<idx_t>(count, STANDARD_VECTOR_SIZE));
		}
		for (idx_t i = 0; i < count; i++) {
			selections[0].set_index(i, i);
		}
		counts[0] = count;
		return;
	}
	// (the key count comes from the initiator; an InternalException in a query would invalidate the database)
	if (key_count == 0 || key_count > chunk.ColumnCount()) {
		throw InvalidInputException("skein: an exchange of %llu buckets needs between 1 and %llu key columns, not %llu",
		                            bucket_count, chunk.ColumnCount(), key_count);
	}
	// the same hash the hash aggregate computes over its groups
	VectorOperations::Hash(chunk.data[0], hashes, count);
	for (idx_t c = 1; c < key_count; c++) {
		VectorOperations::CombineHash(hashes, chunk.data[c], count);
	}
	UnifiedVectorFormat format;
	hashes.ToUnifiedFormat(format);
	auto hash_data = UnifiedVectorFormat::GetData<hash_t>(format);
	vector<uint32_t> row_buckets(count);
	for (idx_t i = 0; i < count; i++) {
		auto mixed = duckdb::Hash<uint64_t>(hash_data[format.sel->get_index(i)] ^ 0x9E3779B97F4A7C15ULL);
		// (upper 32 bits) * n / 2^32: an even split without a division
		auto bucket = ((mixed >> 32) * bucket_count) >> 32;
		row_buckets[i] = NumericCast<uint32_t>(bucket);
		counts[bucket]++;
	}
	for (idx_t b = 0; b < bucket_count; b++) {
		if (counts[b] > 0 && (selections[b].Capacity() < counts[b] || !selections[b].IsSet())) {
			selections[b].Initialize(MaxValue<idx_t>(counts[b], STANDARD_VECTOR_SIZE));
		}
	}
	vector<idx_t> next(bucket_count, 0);
	for (idx_t i = 0; i < count; i++) {
		auto bucket = row_buckets[i];
		selections[bucket].set_index(next[bucket]++, i);
	}
}

string ExchangeReceiverId(idx_t bucket) {
	return "bucket-" + std::to_string(bucket);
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

	void Add(unique_ptr<DataChunk> chunk) override {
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

	void Add(unique_ptr<DataChunk> chunk) override {
		consumer->Take(std::move(chunk));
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
	void Add(unique_ptr<DataChunk>) override {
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
PartitionConsumer::PartitionConsumer(idx_t key_count_p, vector<shared_ptr<BucketSink>> sinks_p)
    : key_count(key_count_p), sinks(std::move(sinks_p)) {
	if (sinks.empty()) {
		throw InternalException("skein: an exchange needs at least one bucket");
	}
	for (idx_t b = 0; b < sinks.size(); b++) {
		buckets.push_back(make_uniq<Bucket>());
	}
}

void PartitionConsumer::Refuse(idx_t bucket) {
	stopped = true;
	lock_guard<mutex> guard(refused_lock);
	if (!refused) {
		refused = true;
		refused_bucket = bucket;
	}
}

bool PartitionConsumer::Refused(idx_t &bucket, string &error) {
	lock_guard<mutex> guard(refused_lock);
	if (refused) {
		bucket = refused_bucket;
		error = sinks[refused_bucket]->Error();
	}
	return refused;
}

ChunkOffer PartitionConsumer::Offer(DataChunk &chunk, const InterruptState &interrupt) {
	if (stopped) {
		return ChunkOffer::STOP;
	}
	auto count = chunk.size();
	if (count == 0) {
		return ChunkOffer::ACCEPTED;
	}
	Vector hashes(LogicalType::HASH, MaxValue<idx_t>(count, STANDARD_VECTOR_SIZE));
	vector<SelectionVector> selections;
	vector<idx_t> counts;
	ExchangeBuckets(chunk, key_count, buckets.size(), hashes, selections, counts);
	// Every bucket the chunk has rows for has room before any row is taken: after BLOCKED the executor offers the
	// same chunk again, and rows taken now would then be there twice.
	for (idx_t b = 0; b < buckets.size(); b++) {
		if (counts[b] == 0) {
			continue;
		}
		switch (sinks[b]->Ready(interrupt)) {
		case ChunkOffer::BLOCKED:
			return ChunkOffer::BLOCKED;
		case ChunkOffer::STOP:
			Refuse(b);
			return ChunkOffer::STOP;
		default:
			break;
		}
	}
	for (idx_t b = 0; b < buckets.size(); b++) {
		if (counts[b] == 0) {
			continue;
		}
		auto &bucket = *buckets[b];
		auto &sel = selections[b];
		vector<unique_ptr<DataChunk>> full;
		{
			lock_guard<mutex> guard(bucket.lock);
			idx_t offset = 0;
			while (offset < counts[b]) {
				if (!bucket.pending) {
					bucket.pending = make_uniq<DataChunk>();
					bucket.pending->Initialize(Allocator::DefaultAllocator(), chunk.GetTypes());
				}
				auto take = MinValue<idx_t>(counts[b] - offset, STANDARD_VECTOR_SIZE - bucket.pending->size());
				SelectionVector part(const_cast<sel_t *>(sel.data()) + offset, take);
				// copies the values, strings and nested children included, into the pending chunk's own buffers
				bucket.pending->Append(chunk, part, take);
				offset += take;
				if (bucket.pending->size() >= STANDARD_VECTOR_SIZE) {
					full.push_back(std::move(bucket.pending));
				}
			}
		}
		for (auto &rows : full) {
			sinks[b]->Add(std::move(rows));
		}
	}
	rows_out += count;
	return ChunkOffer::ACCEPTED;
}

bool PartitionConsumer::Flush() {
	for (idx_t b = 0; b < buckets.size(); b++) {
		unique_ptr<DataChunk> rest;
		{
			lock_guard<mutex> guard(buckets[b]->lock);
			rest = std::move(buckets[b]->pending);
		}
		if (rest && rest->size() > 0) {
			sinks[b]->Add(std::move(rest));
		}
	}
	for (idx_t b = 0; b < sinks.size(); b++) {
		if (stopped) {
			return false;
		}
		if (!sinks[b]->Flush()) {
			if (!stopped) {
				Refuse(b);
			}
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

} // namespace skein
