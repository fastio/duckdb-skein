#include "skein/exec/exchange.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/types/hash.hpp"
#include "duckdb/common/vector/unified_vector_format.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/main/database.hpp"

#include <algorithm>
#include <chrono>

namespace skein {

using namespace duckdb;

namespace {

void Run(vector<std::function<void()>> &callbacks) {
	for (auto &callback : callbacks) {
		callback();
	}
	callbacks.clear();
}

void TakeAll(vector<std::function<void()>> &waiting, vector<std::function<void()>> &result) {
	for (auto &callback : waiting) {
		result.push_back(std::move(callback));
	}
	waiting.clear();
}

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

//===--------------------------------------------------------------------===//
// ExchangeOutbox
//===--------------------------------------------------------------------===//
ExchangeOutbox::ExchangeOutbox(idx_t bucket_count, idx_t key_count_p, idx_t limit_bytes_p)
    : key_count(key_count_p), limit_bytes(limit_bytes_p) {
	if (bucket_count == 0) {
		throw InternalException("skein: an exchange needs at least one bucket");
	}
	for (idx_t b = 0; b < bucket_count; b++) {
		buckets.push_back(make_uniq<Bucket>());
	}
}

ExchangeOutbox::Bucket &ExchangeOutbox::GetBucket(idx_t bucket) {
	if (bucket >= buckets.size()) {
		throw InvalidInputException("skein: the exchange has %llu buckets, there is no bucket %llu", buckets.size(),
		                            bucket);
	}
	return *buckets[bucket];
}

bool ExchangeOutbox::OverLimit(const Bucket &bucket) const {
	return bucket.queued_bytes + bucket.pending_bytes > limit_bytes;
}

void ExchangeOutbox::Flush(Bucket &bucket, vector<std::function<void()>> &readers) {
	if (!bucket.pending || bucket.pending->size() == 0) {
		return;
	}
	QueuedEvent queued;
	queued.event.kind = WorkerEventKind::DATA;
	queued.event.chunk = std::move(bucket.pending);
	queued.bytes = bucket.pending_bytes;
	bucket.pending_bytes = 0;
	bucket.queued_bytes += queued.bytes;
	bucket.queue.push_back(std::move(queued));
	TakeAll(bucket.waiting_readers, readers);
}

bool ExchangeOutbox::Append(Bucket &bucket, DataChunk &chunk, const SelectionVector &sel, idx_t count,
                            vector<std::function<void()>> &readers) {
	if (bucket.ended) {
		return false;
	}
	idx_t offset = 0;
	while (offset < count) {
		if (!bucket.pending) {
			bucket.pending = make_uniq<DataChunk>();
			bucket.pending->Initialize(Allocator::DefaultAllocator(), chunk.GetTypes());
		}
		auto take = MinValue<idx_t>(count - offset, STANDARD_VECTOR_SIZE - bucket.pending->size());
		SelectionVector part(const_cast<sel_t *>(sel.data()) + offset, take);
		// copies the values, strings and nested children included, into the pending chunk's own buffers
		bucket.pending->Append(chunk, part, take);
		offset += take;
		bucket.pending_bytes = bucket.pending->GetAllocationSize();
		// A bucket over its limit holds no pending rows: its reader can always empty it, so the producers it
		// holds back are released.
		if (bucket.pending->size() >= STANDARD_VECTOR_SIZE || OverLimit(bucket)) {
			Flush(bucket, readers);
		}
	}
	return true;
}

StreamPush ExchangeOutbox::Offer(DataChunk &chunk, std::function<void()> on_space) {
	if (closed || finished) {
		return StreamPush::CLOSED;
	}
	auto count = chunk.size();
	if (count == 0) {
		return StreamPush::ACCEPTED;
	}
	Vector hashes(LogicalType::HASH, MaxValue<idx_t>(count, STANDARD_VECTOR_SIZE));
	vector<SelectionVector> selections;
	vector<idx_t> counts;
	ExchangeBuckets(chunk, key_count, buckets.size(), hashes, selections, counts);
	// Every bucket the chunk has rows for is checked before any is appended to: after FULL the executor offers
	// the same chunk again, and rows taken now would then be there twice. The check and the registration of
	// `on_space` share the critical section in which a reader frees space, so no wakeup is lost.
	for (idx_t b = 0; b < buckets.size(); b++) {
		if (counts[b] == 0) {
			continue;
		}
		auto &bucket = *buckets[b];
		lock_guard<mutex> guard(bucket.lock);
		if (bucket.ended) {
			return StreamPush::CLOSED;
		}
		if (OverLimit(bucket)) {
			bucket.waiting_writers.push_back(std::move(on_space));
			return StreamPush::FULL;
		}
	}
	vector<std::function<void()>> readers;
	bool open = true;
	for (idx_t b = 0; b < buckets.size() && open; b++) {
		if (counts[b] == 0) {
			continue;
		}
		auto &bucket = *buckets[b];
		lock_guard<mutex> guard(bucket.lock);
		open = Append(bucket, chunk, selections[b], counts[b], readers);
	}
	Run(readers);
	if (!open) {
		return StreamPush::CLOSED;
	}
	rows_out += count;
	return StreamPush::ACCEPTED;
}

void ExchangeOutbox::Finish(WorkerEvent end) {
	if (end.kind == WorkerEventKind::DATA) {
		throw InternalException("skein: an exchange ends with END_OF_STREAM or EXCEPTION");
	}
	if (finished.exchange(true)) {
		return;
	}
	for (auto &entry : buckets) {
		auto &bucket = *entry;
		vector<std::function<void()>> readers;
		vector<std::function<void()>> writers;
		{
			lock_guard<mutex> guard(bucket.lock);
			if (!bucket.ended) {
				Flush(bucket, readers);
				QueuedEvent queued;
				queued.event = CopyEnd(end);
				bucket.queue.push_back(std::move(queued));
				bucket.ended = true;
				TakeAll(bucket.waiting_readers, readers);
			}
			// a producer still waiting for space learns that it is over
			TakeAll(bucket.waiting_writers, writers);
		}
		Run(readers);
		Run(writers);
	}
}

void ExchangeOutbox::Open(idx_t bucket_index) {
	auto &bucket = GetBucket(bucket_index);
	lock_guard<mutex> guard(bucket.lock);
	if (bucket.opened) {
		throw InvalidInputException("skein: bucket %llu of the exchange is read already", bucket_index);
	}
	bucket.opened = true;
}

StreamPoll ExchangeOutbox::TryNext(idx_t bucket_index, WorkerEvent &result, std::function<void()> on_ready) {
	auto &bucket = GetBucket(bucket_index);
	vector<std::function<void()>> writers;
	{
		lock_guard<mutex> guard(bucket.lock);
		if (bucket.queue.empty()) {
			if (bucket.end_read) {
				return StreamPoll::CLOSED;
			}
			bucket.waiting_readers.push_back(std::move(on_ready));
			return StreamPoll::PENDING;
		}
		auto queued = std::move(bucket.queue.front());
		bucket.queue.pop_front();
		if (queued.event.kind == WorkerEventKind::DATA) {
			bucket.queued_bytes -= queued.bytes;
			if (!OverLimit(bucket)) {
				TakeAll(bucket.waiting_writers, writers);
			}
		} else {
			bucket.end_read = true;
			ends_read++;
		}
		result = std::move(queued.event);
	}
	Run(writers);
	if (result.kind != WorkerEventKind::DATA) {
		{
			lock_guard<mutex> guard(read_lock);
		}
		all_read.notify_all();
	}
	return StreamPoll::EVENT;
}

void ExchangeOutbox::WaitUntilRead() {
	unique_lock<mutex> guard(read_lock);
	all_read.wait(guard, [&]() { return closed || ends_read >= buckets.size(); });
}

void ExchangeOutbox::Close() {
	WorkerEvent end;
	end.kind = WorkerEventKind::EXCEPTION;
	end.exception_type = EnumUtil::ToString(ExceptionType::INTERRUPT);
	end.message = "skein: the exchange was cancelled";
	Close(end);
}

void ExchangeOutbox::Close(const WorkerEvent &end) {
	if (end.kind != WorkerEventKind::EXCEPTION) {
		throw InternalException("skein: an exchange is closed with an EXCEPTION");
	}
	if (closed.exchange(true)) {
		return;
	}
	for (auto &entry : buckets) {
		auto &bucket = *entry;
		vector<std::function<void()>> readers;
		vector<std::function<void()>> writers;
		{
			lock_guard<mutex> guard(bucket.lock);
			bucket.pending.reset();
			bucket.pending_bytes = 0;
			bucket.queue.clear();
			bucket.queued_bytes = 0;
			// whatever end was queued is replaced; a reader that had its end gets nothing more
			if (!bucket.end_read) {
				QueuedEvent queued;
				queued.event = CopyEnd(end);
				bucket.queue.push_back(std::move(queued));
			}
			bucket.ended = true;
			TakeAll(bucket.waiting_readers, readers);
			TakeAll(bucket.waiting_writers, writers);
		}
		Run(readers);
		Run(writers);
	}
	{
		lock_guard<mutex> guard(read_lock);
	}
	all_read.notify_all();
}

idx_t ExchangeOutbox::RowsOut() const {
	return rows_out;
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

void ExchangeRegistry::Register(const string &exchange_id, const string &worker_id,
                                shared_ptr<ExchangeOutbox> outbox) {
	auto key = std::make_pair(exchange_id, worker_id);
	unique_ptr<WorkerEvent> end;
	{
		lock_guard<mutex> guard(lock);
		if (!outboxes.emplace(key, outbox).second) {
			throw InvalidInputException("skein: producer %s of exchange %s is registered already", worker_id,
			                            exchange_id);
		}
		auto entry = abandoned.find(key);
		if (entry != abandoned.end()) {
			end = make_uniq<WorkerEvent>(std::move(entry->second));
			abandoned.erase(entry);
			abandoned_order.erase(std::find(abandoned_order.begin(), abandoned_order.end(), key));
		}
	}
	registered.notify_all();
	if (end) {
		// (it stays registered: the run it belongs to unregisters it as always)
		outbox->Close(*end);
	}
}

void ExchangeRegistry::Abandon(const string &exchange_id, const string &worker_id, const WorkerEvent &end) {
	auto key = std::make_pair(exchange_id, worker_id);
	shared_ptr<ExchangeOutbox> outbox;
	{
		lock_guard<mutex> guard(lock);
		auto entry = outboxes.find(key);
		if (entry != outboxes.end()) {
			outbox = entry->second;
		} else if (abandoned.emplace(key, CopyEnd(end)).second) {
			abandoned_order.push_back(key);
			while (abandoned_order.size() > MAX_ABANDONED) {
				abandoned.erase(abandoned_order.front());
				abandoned_order.pop_front();
			}
		}
	}
	if (outbox) {
		outbox->Close(end);
	}
}

void ExchangeRegistry::Unregister(const string &exchange_id, const string &worker_id) {
	lock_guard<mutex> guard(lock);
	outboxes.erase(std::make_pair(exchange_id, worker_id));
}

shared_ptr<ExchangeOutbox> ExchangeRegistry::Find(const string &exchange_id, const string &worker_id,
                                                  idx_t wait_ms, std::function<bool()> stop) {
	auto key = std::make_pair(exchange_id, worker_id);
	auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(wait_ms);
	unique_lock<mutex> guard(lock);
	while (true) {
		auto entry = outboxes.find(key);
		if (entry != outboxes.end()) {
			return entry->second;
		}
		if (stop && stop()) {
			return nullptr;
		}
		if (registered.wait_until(guard, deadline) == std::cv_status::timeout) {
			entry = outboxes.find(key);
			return entry == outboxes.end() ? nullptr : entry->second;
		}
	}
}

void ExchangeRegistry::Wake() {
	{
		lock_guard<mutex> guard(lock);
	}
	registered.notify_all();
}

idx_t ExchangeRegistry::Size() {
	lock_guard<mutex> guard(lock);
	return outboxes.size();
}

//===--------------------------------------------------------------------===//
// PartitionConsumer
//===--------------------------------------------------------------------===//
PartitionConsumer::PartitionConsumer(shared_ptr<ExchangeOutbox> outbox_p) : outbox(std::move(outbox_p)) {
}

ChunkOffer PartitionConsumer::Offer(DataChunk &chunk, const InterruptState &interrupt) {
	if (chunk.size() == 0) {
		return ChunkOffer::ACCEPTED;
	}
	auto state = interrupt;
	switch (outbox->Offer(chunk, [state]() { state.Callback(); })) {
	case StreamPush::FULL:
		return ChunkOffer::BLOCKED;
	case StreamPush::CLOSED:
		return ChunkOffer::STOP;
	default:
		return ChunkOffer::ACCEPTED;
	}
}

} // namespace skein
