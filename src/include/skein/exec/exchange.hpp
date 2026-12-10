// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// exchange: the rows that move between the workers of a distributed scan, from one of its stages to the next
//
// Every worker runs a task of every stage but a SINGLE one, whose one task runs on one of them. A stage that is
// read partitions its output by the hash of the keys of the exchange it writes and pushes each bucket to the
// receiver of the consumer task, which reads what every producing task pushed; the output of a BROADCAST goes to
// the receiver of every consumer task, that of a GATHER to the one task of a SINGLE stage.
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/plan.hpp"
#include "skein/contracts/subquery.hpp"
#include "skein/exec/chunk_collector.hpp"
#include "skein/exec/receiver.hpp"
#include "skein/exec/stage_driver.hpp"
#include "skein/exec/subplan.hpp"
#include "skein/exec/worker_stream.hpp"
#include "skein/planner/session.hpp"

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/common/types/selection_vector.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/storage/object_cache.hpp"

#include <chrono>
#include <condition_variable>
#include <functional>

namespace duckdb {
class DatabaseInstance;
class TableFilterSet;
} // namespace duckdb

namespace skein {

class FilterCollector;
class InterruptRelay;
class RpcChunkConsumer;
class SendBuffer;
struct ServerCounters;
enum class WireCompression : uint8_t;

//! The bucket of each row of `chunk`, from its columns `hash_keys`, in that order. The hash is mixed again and its
//! upper half is used: the hash table that receives a bucket takes its slots from the lower bits of the same hash,
//! and rows chosen by those bits would all collide there. On return `counts[b]` rows go to bucket `b`, and the
//! first `counts[b]` entries of `selections[b]` name them; `hashes` holds the hash of each row (left untouched
//! when `bucket_count` is 1: every row is then in bucket 0 and no hash is computed). With `by_bucket` the one key
//! is a bucket number (BIGINT) and no hash is computed either: the row is in that bucket modulo `bucket_count`,
//! one without a number in bucket 0.
void ExchangeBuckets(duckdb::DataChunk &chunk, const vector<idx_t> &hash_keys, idx_t bucket_count,
                     duckdb::Vector &hashes, vector<duckdb::SelectionVector> &selections, vector<idx_t> &counts,
                     bool by_bucket = false);

//! What a worker buffers per receiving worker: the lower of skein_exchange_buffer_bytes and the total over the
//! buckets. The share of the total is at least a batch, so that many buckets do not send next to nothing per call.
idx_t ExchangeBucketLimit(idx_t per_bucket_bytes, idx_t total_bytes, idx_t bucket_count);

//! The receiver of exchange `exchange` at consumer task `task`, under the graph id: where every producing task
//! sends the rows of the consumer's bucket. `exchange` is its position in StageGraph::exchanges.
string ExchangeReceiverId(idx_t exchange, idx_t task);
//! The name producing task `task` sends under; a receiver counts the ends of its senders by it
string ExchangeSenderId(idx_t task);

//! The shuffled sub-queries of this database whose exchange is open (prepared or running), by (exchange_id,
//! worker_id); what skein_cluster_status() reports as exchange_open. Lives in the database's object cache.
class ExchangeRegistry : public duckdb::ObjectCacheEntry {
public:
	static duckdb::shared_ptr<ExchangeRegistry> Get(duckdb::DatabaseInstance &db);

	static string ObjectType() {
		return "skein_exchange_registry";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	duckdb::optional_idx GetEstimatedCacheMemory() const override {
		return duckdb::optional_idx();
	}

	//! Throws when the pair is registered already
	void Register(const string &exchange_id, const string &worker_id);
	void Unregister(const string &exchange_id, const string &worker_id);
	idx_t Size();

private:
	duckdb::mutex lock;
	duckdb::set<std::pair<string, string>> open;
};

//! Where a producer's rows of one bucket go: the receiver of the worker that finishes the bucket
class BucketSink {
public:
	virtual ~BucketSink() = default;
	//! ACCEPTED: Add may be called. BLOCKED: nothing more is taken until interrupt.Callback() is called. STOP: a
	//! call to the receiver failed (Error), or it takes no more rows (Error is empty: its reader is gone).
	virtual ChunkOffer Ready(const duckdb::InterruptState &interrupt) = 0;
	//! What one producing thread keeps for this bucket; null when the sink keeps nothing per thread
	virtual duckdb::unique_ptr<ChunkConsumerLocal> MakeLocal() {
		return nullptr;
	}
	//! Takes a chunk of rows of the bucket; never holds the caller back. Dropped when the receiver is gone. `local`
	//! is what MakeLocal gave the calling thread, when it did.
	virtual void Add(duckdb::unique_ptr<duckdb::DataChunk> chunk,
	                 duckdb::optional_ptr<ChunkConsumerLocal> local = nullptr) = 0;
	//! The thread adds no more: what `local` holds is the sink's to deliver. Never holds the caller back.
	virtual void Combine(ChunkConsumerLocal &local) {
	}
	//! Whether the sink takes batches that are encoded already (AddBatch) instead of chunks: a receiver on another
	//! node that gets the same rows as others
	virtual bool TakesBatches() const {
		return false;
	}
	//! Takes a batch of `chunks` chunks, which may share its bytes with batches other sinks take; never holds the
	//! caller back. Only when TakesBatches.
	virtual void AddBatch(ChunkBatch batch, idx_t chunks) {
		throw duckdb::InternalException("skein: this sink takes no encoded batches");
	}
	//! Delivers what was taken, waiting on this thread for room; false when the receiver is gone, a call failed or
	//! Cancel was called
	virtual bool Flush() = 0;
	//! Flush without waiting: ACCEPTED once all of it was delivered, BLOCKED until interrupt.Callback() is called
	//! (then again), STOP where Flush returns false
	virtual ChunkOffer TryFlush(const duckdb::InterruptState &interrupt) = 0;
	//! The producer's end (END_OF_STREAM or EXCEPTION), after everything taken; `on_done` is called once when it
	//! was delivered or cannot be any more
	virtual void Finish(WorkerEvent end, std::function<void()> on_done) = 0;
	//! A Flush that waits returns; Finish still delivers the end
	virtual void Cancel() = 0;
	//! Of a call that failed; empty when none did (the receiver may still have refused the rows)
	virtual string Error() const = 0;
};

//! A receiver in this process: chunks are handed over as they are (ReceiveQueue::PushLocal)
duckdb::shared_ptr<BucketSink> MakeLocalSink(duckdb::shared_ptr<ReceiveQueue> queue, string sender_id);
//! A receiver on another node, through `consumer` (TransmitChunks)
duckdb::shared_ptr<BucketSink> MakeRemoteSink(duckdb::shared_ptr<RpcChunkConsumer> consumer);
//! A bucket whose receiver cannot be reached: STOP with `error`
duckdb::shared_ptr<BucketSink> MakeFailedSink(string error);
//! A receiver on another node that takes encoded batches (TakesBatches) through `buffer`; `counters` count what is
//! sent
duckdb::shared_ptr<BucketSink> MakeBatchSink(duckdb::shared_ptr<SendBuffer> buffer,
                                             duckdb::shared_ptr<ServerCounters> counters);

//! The output of a producing stage, whatever the exchange it writes: the rows go to the sinks of the receivers of
//! the consumer tasks
class ExchangeOutput : public ChunkConsumer {
public:
	//! The rows still collected go to their sinks, which deliver what they hold, waiting on this thread. Nothing is
	//! delivered to a sink without a reader, which is no failure: false when a call to a sink failed, Offer
	//! returned STOP or Stop was called.
	virtual bool Flush() = 0;
	//! Flush without waiting: ACCEPTED where Flush returns true, BLOCKED until interrupt.Callback() is called (then
	//! again), STOP where Flush returns false
	virtual ChunkOffer TryFlush(const duckdb::InterruptState &interrupt) = 0;
	//! Every sink ends with `end`; `on_done` once every sink is done with it
	virtual void Finish(WorkerEvent end, std::function<void()> on_done) = 0;
	//! Offers return STOP from now on; a Flush that waits returns
	virtual void Stop() = 0;
	//! Whether the sinks stopped the producer: a call to the sink of `bucket` failed with `error`, or (`error`
	//! empty) `bucket` was the last one to lose its reader
	virtual bool Refused(idx_t &bucket, string &error) = 0;
	//! Rows taken by Offer
	virtual idx_t RowsOut() const = 0;
	//! Bytes of the rows taken, as DataChunk::GetAllocationSize of each chunk handed on
	virtual idx_t BytesOut() const = 0;
	//! After Finish: hands on what was held back for later, and the ends of the exchanges that have all of it.
	//! ACCEPTED once every end was handed on, BLOCKED until interrupt.Callback() is called (then again), STOP when
	//! a call to a sink failed (Refused says which). Called by the one thread that called Finish.
	virtual ChunkOffer Deliver(const duckdb::InterruptState &interrupt) {
		return ChunkOffer::ACCEPTED;
	}
	//! Of the exchanges the output writes, in the order of StageSpec::outputs: the one Refused is about
	virtual idx_t RefusedOutput() const {
		return 0;
	}
	//! Bytes of the rows that waited for a slow reader in memory the buffer manager may write to disk
	virtual idx_t SpillBytes() const {
		return 0;
	}
	//! Bytes of the rows it holds for slow readers now
	virtual idx_t HeldBytes() const {
		return 0;
	}
};

//! What PartitionConsumer and BroadcastConsumer share: a sink per consumer task, which of them lost their reader,
//! why the producer was stopped, and the states of the producing threads, which Flush and TryFlush hand over before
//! they flush the sinks.
//!
//! A sink whose receiver takes no more rows without a call to it having failed has lost its reader: the stage that
//! reads it has what it needs (a LIMIT, a join with nothing on its other side) or failed, which its worker says
//! itself. It gets no more rows from then on and the other sinks get theirs. The producer is stopped only by a call
//! that failed or when no sink has a reader left.
class SinkOutput : public ExchangeOutput {
public:
	//! Threads that have not combined too
	bool Flush() override;
	ChunkOffer TryFlush(const duckdb::InterruptState &interrupt) override;
	void Finish(WorkerEvent end, std::function<void()> on_done) override;
	void Stop() override;
	bool Refused(idx_t &bucket, string &error) override;
	idx_t RowsOut() const override;
	idx_t BytesOut() const override;

protected:
	struct ThreadStates;
	//! What one producing thread keeps; one that has an owner is reachable from Flush until it is destroyed
	class ThreadState : public ChunkConsumerLocal {
	public:
		//! `owner` may be null: the state of the callers without one of their own, which the output holds itself
		explicit ThreadState(duckdb::shared_ptr<ThreadStates> owner);
		~ThreadState() override;

		//! Uncontended while the thread runs; Flush takes it to hand over what a thread left behind
		duckdb::mutex lock;

	protected:
		//! Out of the states Flush reaches, waiting for one that hands this state over. A derived state calls it
		//! first thing in its destructor: Flush hands over what the derived state holds, which is destroyed before
		//! this base is. Once is enough; the base destructor calls it again for an owner left.
		void Leave();

	private:
		duckdb::shared_ptr<ThreadStates> owner;
	};
	//! The states of the threads, for Flush; they may outlive the output
	struct ThreadStates {
		duckdb::mutex lock;
		duckdb::set<ThreadState *> live;
	};

	//! Throws InternalException without a sink
	explicit SinkOutput(vector<duckdb::shared_ptr<BucketSink>> sinks);
	~SinkOutput() override;

	//! What `state` holds goes to the sinks; under its lock
	virtual void HandOver(ThreadState &state) = 0;
	//! HandOver of the shared state and of every thread's
	void HandOverAll();
	//! The producer stops: the first call says why (Refused)
	void Refuse(idx_t bucket);
	//! The sink of `bucket` takes no more rows. True when no call to it failed: the bucket has lost its reader and
	//! gets no more rows from now on.
	bool ReaderGone(idx_t bucket);

	vector<duckdb::shared_ptr<BucketSink>> sinks;
	duckdb::shared_ptr<ThreadStates> states;
	//! Of the callers that have no state of their own; made by the subclass, which knows its type
	duckdb::unique_ptr<ThreadState> shared;
	//! Per bucket: whether it has lost its reader, and how many still have one
	vector<duckdb::atomic<bool>> gone;
	duckdb::atomic<idx_t> readers;
	//! The bucket whose reader went last: the one Refused names once none is left
	duckdb::atomic<idx_t> last_gone {0};
	duckdb::atomic<bool> stopped {false};
	duckdb::atomic<idx_t> rows_out {0};
	duckdb::atomic<idx_t> bytes_out {0};

private:
	duckdb::mutex refused_lock;
	bool refused = false;
	idx_t refused_bucket = 0;
};

//! The output of a producing stage: every chunk is split into the buckets by the hash of its columns `hash_keys`;
//! the rows of a bucket are collected into chunks of a vector and go to its sink. A chunk is taken whole or not at
//! all: when the sink of a bucket it has rows for is full, the offer is BLOCKED. A bucket that has lost its reader
//! (SinkOutput) has its rows dropped. BytesOut: DataChunk::GetAllocationSize of each chunk handed to a sink.
class PartitionConsumer : public SinkOutput {
public:
	//! `round_robin`: without keys, each chunk goes to the next sink in turn (ROUND_ROBIN). `by_bucket`: the key is
	//! a bucket number (ExchangeBuckets)
	PartitionConsumer(vector<idx_t> hash_keys, vector<duckdb::shared_ptr<BucketSink>> sinks, bool round_robin = false,
	                  bool by_bucket = false);
	~PartitionConsumer() override;

	//! Where one execution thread splits and collects its chunks: the threads share only the sinks
	duckdb::unique_ptr<ChunkConsumerLocal> MakeLocal() override;
	//! Without `local` the chunk is split in a state all such callers share, one at a time. ACCEPTED also when
	//! rows of the chunk were dropped for a bucket without a reader; STOP once a call failed, no bucket has a
	//! reader left or Stop was called.
	ChunkOffer Offer(duckdb::DataChunk &chunk, const duckdb::InterruptState &interrupt,
	                 duckdb::optional_ptr<ChunkConsumerLocal> local = nullptr) override;
	//! The rows the thread still collects go to their sinks
	void Combine(ChunkConsumerLocal &local) override;

protected:
	//! The rows the thread collects go to their sinks
	void HandOver(ThreadState &state) override;

private:
	class Local;
	void AddToSink(idx_t bucket, duckdb::unique_ptr<duckdb::DataChunk> chunk, Local &local);

	const vector<idx_t> hash_keys;
	const bool round_robin;
	const bool by_bucket;
};

//! The output of a stage whose rows go to every consumer task (BROADCAST): every sink in this process gets a copy of
//! each chunk of its own; the sinks that take batches (on other nodes) get the same batches, encoded once per thread
//! of the producer and sealed once they reach `frame_bytes` (or have waited a while). A chunk is taken by every sink
//! or by none: when one of them is full, the offer is BLOCKED. A sink that has lost its reader (SinkOutput) gets no
//! more rows. BytesOut: of each chunk taken once, however many sinks get it (DataChunk::GetAllocationSize of the
//! copy the sinks in this process get, or of the chunk itself when none does).
class BroadcastConsumer : public SinkOutput {
public:
	BroadcastConsumer(vector<duckdb::shared_ptr<BucketSink>> sinks, WireCompression compression, idx_t frame_bytes,
	                  duckdb::shared_ptr<ServerCounters> counters);
	~BroadcastConsumer() override;

	duckdb::unique_ptr<ChunkConsumerLocal> MakeLocal() override;
	ChunkOffer Offer(duckdb::DataChunk &chunk, const duckdb::InterruptState &interrupt,
	                 duckdb::optional_ptr<ChunkConsumerLocal> local = nullptr) override;
	//! The batch the thread encodes is sealed and goes to the sinks that take batches
	void Combine(ChunkConsumerLocal &local) override;
#ifdef SKEIN_TESTING
	//! Batches sealed: each went to every sink that takes batches and still had a reader (the selftests)
	idx_t BatchesEncoded() const;
#endif

protected:
	//! The batch the thread encodes is sealed
	void HandOver(ThreadState &state) override;

private:
	class Local;
	//! Rows wait at most this long for their batch to fill up, as long as their thread keeps offering chunks
	static constexpr int64_t MAX_PENDING_US = 5000;

	//! The batch of `local` goes to the sinks that take batches; under the lock of `local`
	void Seal(Local &local);

	const idx_t frame_bytes;
	duckdb::shared_ptr<ServerCounters> counters;
	duckdb::unique_ptr<CompressionChooser> chooser;
#ifdef SKEIN_TESTING
	duckdb::atomic<idx_t> batches {0};
#endif
};

//! The output of a stage that writes several exchanges (`routes`, each a PartitionConsumer or BroadcastConsumer):
//! every chunk goes to each of them. The readers of one exchange do not wait
//! for those of another: a route that holds back a chunk another one takes keeps a copy of it, the first
//! `memory_bytes` in memory and the rest in a ColumnDataCollection of the buffer manager, which writes it to
//! temp_directory when memory runs short. An offer is BLOCKED only when every route holds the chunk back and
//! each of them holds `memory_bytes` already.
//!
//! A route whose readers are all gone (PartitionConsumer) drops what it holds and takes no more; the producer
//! is stopped only by a call that failed or when no route has a reader left. Finish ends each route once it has
//! handed on all it holds: Deliver does that for the routes that still hold rows.
class MultiCastOutput : public ExchangeOutput {
public:
	//! What the routes hold beyond memory goes to the buffer manager of `db`, which the output keeps open
	MultiCastOutput(duckdb::DatabaseInstance &db, vector<duckdb::shared_ptr<ExchangeOutput>> routes,
	                idx_t memory_bytes);
	~MultiCastOutput() override;

	duckdb::unique_ptr<ChunkConsumerLocal> MakeLocal() override;
	ChunkOffer Offer(duckdb::DataChunk &chunk, const duckdb::InterruptState &interrupt,
	                 duckdb::optional_ptr<ChunkConsumerLocal> local = nullptr) override;
	void Combine(ChunkConsumerLocal &local) override;
	//! Waits until every route has handed on what it holds
	bool Flush() override;
	//! Does not wait for the routes that hold rows: ACCEPTED unless stopped or refused. What they hold goes on
	//! after Finish, through Deliver.
	ChunkOffer TryFlush(const duckdb::InterruptState &interrupt) override;
	//! A route that holds nothing more ends now; the others in Deliver. An end other than END_OF_STREAM ends every
	//! route now, dropping what they hold.
	void Finish(WorkerEvent end, std::function<void()> on_done) override;
	ChunkOffer Deliver(const duckdb::InterruptState &interrupt) override;
	//! The routes that have not ended end as interrupted at the next Deliver
	void Stop() override;
	bool Refused(idx_t &bucket, string &error) override;
	idx_t RefusedOutput() const override;
	//! Over the routes: a row counts once per route that took it
	idx_t RowsOut() const override;
	idx_t BytesOut() const override;
	idx_t SpillBytes() const override;
	//! What the routes hold, in memory and in the buffer manager
	idx_t HeldBytes() const override;

private:
	struct Route;
	class Local;
	//! What `route` holds goes on until it is empty (ACCEPTED) or the route holds it back; under its lock
	ChunkOffer Drain(Route &route, const duckdb::InterruptState &interrupt);
	//! Keeps a copy of `chunk` for `route`; under its lock
	void Hold(Route &route, duckdb::DataChunk &chunk);
	//! Offer with the routes' thread states `locals` (null: none); the routes wake `relay`, which wakes
	//! `interrupt` only once the offer is BLOCKED
	ChunkOffer OfferRoutes(duckdb::DataChunk &chunk, const duckdb::InterruptState &interrupt,
	                       duckdb::optional_ptr<vector<duckdb::unique_ptr<ChunkConsumerLocal>>> locals,
	                       InterruptRelay &relay);
	//! Route `route` stopped taking rows: true when its readers are gone (it drops what it holds), false when a
	//! call to its sinks failed or it was stopped
	bool RouteGone(idx_t route);
	void Fail(idx_t route);
	//! Route `route` hands on what it holds, then flushes its sinks: ACCEPTED once it has nothing left to hand on
	//! (its readers may be gone), BLOCKED, or STOP when it failed or was stopped
	ChunkOffer DrainRoute(idx_t route, const duckdb::InterruptState &interrupt);
	void EndRoute(Route &route, WorkerEvent end);

	//! Outlives what the routes hold in its buffer manager
	duckdb::shared_ptr<duckdb::DatabaseInstance> database;
	vector<duckdb::unique_ptr<Route>> routes;
	const idx_t memory_bytes;
	duckdb::atomic<idx_t> live;
	duckdb::atomic<bool> stopped {false};
	//! Of the callers without a thread state of their own, one at a time
	duckdb::mutex shared_lock;
	duckdb::shared_ptr<InterruptRelay> shared_relay;
	mutable duckdb::mutex lock;
	bool failed = false;
	idx_t failed_route = 0;
	//! What a waiting Flush waits on, so that Stop can let it go
	duckdb::shared_ptr<duckdb::InterruptDoneSignalState> flushing;
	//! Set by Finish; what each route ends with, and what is called once all have
	duckdb::unique_ptr<WorkerEvent> end;
	std::function<void()> on_done;
	duckdb::shared_ptr<duckdb::atomic<idx_t>> ending;
};

//! Where a skein_exchange_scan gets its rows: this worker's bucket of the stage it reads, from every producer
class ExchangeInput {
public:
	virtual ~ExchangeInput() = default;
	//! Starts reading; called once, when the scan starts. The stream lives as long as this input.
	virtual WorkerStream &Start(duckdb::ClientContext &context) = 0;
	//! Stops the readers; returns immediately
	virtual void Cancel() = 0;
	virtual idx_t RowsIn() const = 0;
	//! Whether the reader got the end of the stream: every producer ended and it took all they sent
	virtual bool ReadToEnd() const {
		return true;
	}
};

//! The input of a consuming stage: `queue`, the receiver of its bucket, registered under `key` in `receivers`.
//! Cancel closes the receiver, so that producers still sending stop. A producer that ended interrupted (it was
//! cancelled, or no bucket of its output had a reader left) is passed on only once every other producer has
//! ended: the error that caused it, should another producer end with one, comes first. A producer is not
//! interrupted by one reader closing its receiver: it drops the rows of that bucket and ends in order.
//! `workers[t]` runs producing task t: what sender ExchangeSenderId(t) sends is passed on under its name.
duckdb::shared_ptr<ExchangeInput> MakeReceiverInput(duckdb::shared_ptr<ReceiverRegistry> receivers, ReceiverKey key,
                                                    duckdb::shared_ptr<ReceiveQueue> queue, vector<string> workers);
//! The same of an ordered GATHER: `queue` hands out its rows sender by sender (ReceiveOrder::PER_SENDER), each
//! producing task sends its rows in order, and the input returns them merged by column `key_column`, their sort
//! key, without that column. One thread at a time reads it.
duckdb::shared_ptr<ExchangeInput> MakeMergedReceiverInput(duckdb::shared_ptr<ReceiverRegistry> receivers,
                                                          ReceiverKey key, duckdb::shared_ptr<ReceiveQueue> queue,
                                                          vector<string> workers, idx_t key_column);

class StoppableTaskSource;
class LateFilterSlot;

//! What one stage did on one worker
struct StageOutcome {
	SubplanOutcome outcome;
	//! Rows it put into the exchanges and their bytes (PartitionConsumer::BytesOut), a row once per exchange; 0
	//! for the last stage
	idx_t rows_out = 0;
	idx_t bytes_out = 0;
	//! Bytes of its rows that waited for a slow reader in the buffer manager (MultiCastOutput::SpillBytes), and
	//! those its query wrote to temp_directory
	idx_t spill_bytes = 0;
	//! Rows it read from the stages it reads
	idx_t rows_in = 0;
	//! The splits its scan opened with runtime filters that came after it started
	idx_t late_filter_splits = 0;
	//! The splits its scan opened with the bound of its top-n the initiator sent (BoundTopN)
	idx_t topn_filter_splits = 0;
	//! Whether it ran on this worker, and how it started then
	bool ran = false;
	StageStartTimes start;
	//! It ended in order before it was through: the initiator stopped it (ExchangeRun::Stop), or every reader of
	//! its rows was gone. Not a failure.
	bool stopped = false;
};

//! What one worker of a sub-query with an exchange did
struct ExchangeOutcome {
	//! Of the last stage when every stage ended in order. Otherwise of the first stage that failed with an error of
	//! its own: the stages that read it, and those the failure stopped, end with what it caused.
	SubplanOutcome outcome;
	//! As StageGraph::stages
	vector<StageOutcome> stages;
};

//! The tasks of the stages of a sub-query with a stage graph on one worker. A stage that is read pushes each
//! bucket of its exchange to the receiver of the consumer task; a stage that reads exchanges reads this worker's
//! receivers of them, into which every producing task pushes. The same for a worker in the initiator's process and
//! for a node that received the sub-query.
class ExchangeRun {
public:
	//! Checks `graph` (CheckStageGraph) and registers this worker's receivers in `receivers` (the database's when
	//! null) at once: no stage runs before the receiver of every bucket is registered. `session` gives
	//! skein_exchange_buffer_bytes and skein_exchange_total_buffer_bytes, and skein_multicast_memory_bytes when it
	//! has it (the node's otherwise); the node's own settings how rows are sent;
	//! `counters` count what is sent (the node's when null). Throws InvalidInputException when `graph` cannot be run.
	ExchangeRun(duckdb::DatabaseInstance &db, StageGraph graph, const SessionSnapshot &session,
	            duckdb::shared_ptr<ReceiverRegistry> receivers = nullptr,
	            duckdb::shared_ptr<ServerCounters> counters = nullptr);
	//! Closes the receivers (later rows are refused) and unregisters the exchange
	~ExchangeRun();

	//! A connection from `pool` for each stage this worker runs, none for the others, in `connections` as Start
	//! takes them; the time each took goes to the start of its stage
	void TakeConnections(ConnectionPool &pool, vector<duckdb::unique_ptr<duckdb::Connection>> &connections);

	using RunDone = std::function<void(ExchangeOutcome)>;
	//! Starts stage s on connections[s] (null for a stage this worker does not run), every stage on the node's driver
	//! threads (StageDriver), the rows of the last one going to `rows`; as StartSubplan otherwise. `done` is called
	//! once, on whichever thread ends the last stage (on the calling thread when none can start), when all have ended
	//! and the end of every bucket of every stage that is read has been delivered; the run and `connections` live until
	//! then, and nothing of the run is touched after it. A stage that fails stops the others. Called once; never
	//! throws.
	void Start(vector<duckdb::unique_ptr<duckdb::Connection>> &connections, const SessionSnapshot &session,
	           duckdb::shared_ptr<TaskSource> source, duckdb::shared_ptr<SecretSource> secrets,
	           duckdb::shared_ptr<ChunkConsumer> rows, RunDone done);
#ifdef SKEIN_TESTING
	//! Start, then waits on the calling thread for the outcome (the selftests)
	ExchangeOutcome Run(vector<duckdb::unique_ptr<duckdb::Connection>> &connections, const SessionSnapshot &session,
	                    duckdb::shared_ptr<TaskSource> source, duckdb::shared_ptr<SecretSource> secrets,
	                    duckdb::shared_ptr<ChunkConsumer> rows);
#endif
	//! Stops every stage and closes the receivers; from any thread, returns immediately
	void Cancel();
	//! What the receivers of this worker and `outputs` hold now goes to the statement the run is for
	//! (StatementMemory::AddExtra), unless that was done less than sample_ms ago; from any thread
	void ReportBuffered(const vector<duckdb::shared_ptr<ExchangeOutput>> &outputs);

	//! What a task of a stage that writes the exchange of a runtime filter (StageGraph::filters) tells the
	//! initiator once its output has taken all its rows, before what it held back for slow readers is delivered:
	//! the filter, the task, and what it collected of the filter
	using FilterReporter = std::function<void(idx_t filter, idx_t task, const string &values)>;
	//! Called before Run; without one nothing is told
	void SetFilterReporter(FilterReporter reporter);
	//! What a task of a stage that reads exchanges tells the initiator when it ended in order before it had read
	//! all of them (a LIMIT of it is full, a join of it has nothing on one side): the stage and the task
	using StageEndReporter = std::function<void(idx_t stage, idx_t task)>;
	//! Called before Run; without one nothing is told
	void SetStageEndReporter(StageEndReporter reporter);
	//! The stages `stages` stop: no reader needs their rows any more. One that has not ended yet ends in order, its
	//! outputs with an interruption, without stopping the others; one that has ended is left alone. From any thread,
	//! before Run or while it runs.
	void Stop(const vector<idx_t> &stages);
	//! What a task of a stage with a top-n that filters its scan (StageSpec::topn) tells the initiator when the bound
	//! of its top-n got tighter: the stage and the bound
	using TopNReporter = std::function<void(idx_t stage, const duckdb::Value &bound)>;
	//! Called before Run; without one nothing is told
	void SetTopNReporter(TopNReporter reporter);
	//! The tightest bound of the top-n of stage `stage` the initiator knows of, as filters of its scan: they take the
	//! place of those it got before, for the splits the scan opens from then on. From any thread, before Run or while
	//! it runs; a stage without StageSpec::topn ignores it.
	void BoundTopN(idx_t stage, duckdb::unique_ptr<duckdb::TableFilterSet> filters);
	//! Stage `stage` may start; `filters` (may be null) go onto its scan first. From any thread, before Run or while
	//! it runs. A stage that does not wait ignores it. One that no longer does, released by the initiator or because
	//! its wait ran out, gives its scan the filters for the splits it opens from then on.
	void Release(idx_t stage, duckdb::unique_ptr<duckdb::TableFilterSet> filters);

private:
	struct Delivery;
	struct Execution;
	class StageTask;
	//! The body of Start: `execution` is set as soon as it exists (it takes `done` over), and `submitted` once
	//! its stage tasks go to the driver
	void StartStages(vector<duckdb::unique_ptr<duckdb::Connection>> &connections, const SessionSnapshot &session,
	                 duckdb::shared_ptr<TaskSource> source, duckdb::shared_ptr<SecretSource> secrets,
	                 duckdb::shared_ptr<ChunkConsumer> rows, RunDone &done, duckdb::shared_ptr<Execution> &execution,
	                 bool &submitted);
	enum class Gated : uint8_t { RELEASED, WAITING, STOPPED };
	//! Of a stage that starts after runtime filters: whether it was released, or `until` has passed and it starts
	//! without them; STOPPED when the run stops first. `filters` gets what came with the release.
	Gated TryRelease(idx_t stage, std::chrono::steady_clock::time_point until,
	                 duckdb::unique_ptr<duckdb::TableFilterSet> &filters);
#ifdef SKEIN_TESTING
	//! Whether stage `stage`, which ended in order, writes the exchange of a runtime filter: it is then held back
	//! for skein_test_build_delay_ms before it tells the initiator
	bool HoldsBuild(idx_t stage) const;
#endif
	//! Whether the run stops: it was cancelled or a stage failed
	bool Stopping();
	//! Whether stage `stage` was stopped (Stop) before it ended
	bool Halted(idx_t stage);
	//! Stage `stage` ended in order: the initiator learns whether it did so before it read all of its inputs
	void ReportStageEnd(idx_t stage);
	//! What its rows give the runtime filters it writes, to the initiator; `context` is the stage's connection's
	void ReportFilters(idx_t stage, duckdb::ClientContext &context);
	//! Whether this worker runs stage `stage`: one without a task runs only the SOURCE stages, and a SINGLE stage
	//! runs on its node only
	bool Runs(idx_t stage) const;
	//! Whether stage `stage` writes exchange `exchange`
	bool Writes(idx_t stage, idx_t exchange) const;
	//! The worker that runs task `bucket` of the stage that reads exchange `exchange`
	const ExchangeProducer &BucketOwner(idx_t exchange, idx_t bucket) const;
	//! Of stage `stage`: the output of each exchange it writes (MakeRoute), in a MultiCastOutput when there are
	//! several, and that in a FilterCollector when they feed runtime filters (Collect). Null for a SINGLE stage
	//! this worker does not run.
	duckdb::shared_ptr<ExchangeOutput> MakeOutput(idx_t stage);
	//! `output`, which writes `exchanges`, wrapped in a FilterCollector of the runtime filters they feed, which
	//! collectors[exchange] of each of them points to; `output` itself when they feed none
	duckdb::shared_ptr<ExchangeOutput> Collect(duckdb::shared_ptr<ExchangeOutput> output,
	                                           const vector<idx_t> &exchanges);
	//! Of exchange `exchange` that stage `stage` writes: a sink per consumer task, to its receiver; the rows are
	//! split by the keys of a HASH, and go to every one of them for a BROADCAST and to the one of a GATHER
	duckdb::shared_ptr<ExchangeOutput> MakeRoute(idx_t stage, idx_t exchange);
	//! Stage `stage` failed to send: the rows of `bucket` of what `partition` refused cannot reach their worker
	SubplanOutcome SendFailure(idx_t stage, ExchangeOutput &partition, idx_t bucket, const string &error) const;
	//! Stage `stage` ended with `produced`, `flushed` telling whether what was left went out: every bucket gets its
	//! end, and `on_done` is called once they all did
	void EndProduction(idx_t stage, ExchangeOutput &partition, SubplanOutcome &produced, bool flushed,
	                   std::function<void()> on_done);
	//! Every stage task is stepped again
	void WakeStages();
	//! The last stage task has ended: the outcome goes to `done`
	void Complete(Execution &execution);
	//! Stage `stage` failed with `outcome`: the other stages stop, and what they still send to other workers ends
	//! with that
	void StopOthers(idx_t stage, const SubplanOutcome &outcome);
	//! Under `lock`: every stage but `spared` (none when invalid) stops, the run ending with `end` unless it ends
	//! with something already; the outputs to stop go to `stopping` (what Cancel and StopOthers share)
	void HaltStages(duckdb::optional_idx spared, WorkerEvent end, vector<duckdb::shared_ptr<ExchangeOutput>> &stopping);
	//! Outside the lock, after HaltStages: `stopping` stop, the producers sending to this worker learn it is over,
	//! with `release_deliveries` no stage waits for the ends of its buckets any more, and every stage task is woken
	void StopOutputs(const vector<duckdb::shared_ptr<ExchangeOutput>> &stopping, bool release_deliveries);
	//! The constructor's parts: the settings of `session` (the node's where it has none), the per-stage states, and
	//! this worker's receivers of the exchanges its stages read
	void ReadSettings(duckdb::DatabaseInstance &db, const SessionSnapshot &session);
	void InitStageStates();
	void RegisterReceivers();
	//! Of the exchanges `exchanges`: producers still sending to this worker stop
	void CloseReceivers(const vector<idx_t> &exchanges);
	void CloseReceivers();

	//! Not owned: a run that is not started does not keep the database open
	duckdb::weak_ptr<duckdb::DatabaseInstance> database;
	StageGraph graph;
	duckdb::shared_ptr<ReceiverRegistry> receivers;
	duckdb::shared_ptr<ExchangeRegistry> registry;
	duckdb::shared_ptr<ServerCounters> counters;
	//! The task this worker runs of every stage it runs but a SINGLE one: its place among the nodes
	idx_t task = 0;
	idx_t limit_bytes = 0;
	//! What is buffered for a bucket on another node: limit_bytes, or less when the buckets share a lower total
	idx_t send_limit_bytes = 0;
	WireCompression compression;
	idx_t frame_bytes = 0;
	idx_t window_bytes = DEFAULT_WINDOW_BYTES;
	//! This worker's receivers, by the exchange whose rows they take: the inputs of the stages that read them.
	//! Empty for a worker without a task.
	duckdb::map<idx_t, duckdb::shared_ptr<ExchangeInput>> inputs;
	//! Per stage that is read: whether the end of every bucket was delivered
	vector<duckdb::shared_ptr<Delivery>> deliveries;
	duckdb::mutex lock;
	bool cancelled = false;
	bool ran = false;
	//! While Run runs: what to stop. What the stages ask for splits says exhausted once it is stopped.
	duckdb::shared_ptr<StoppableTaskSource> stage_source;
	vector<duckdb::shared_ptr<ExchangeOutput>> outputs;
	vector<duckdb::optional_ptr<duckdb::Connection>> stage_connections;
	//! Per stage: whether its sub-plan has returned, and whether it was stopped before that. The interrupt of a
	//! stage that is stopped can surface as the error of whatever statement it was in.
	vector<bool> stage_returned;
	vector<bool> stage_stopped;
	//! Per stage, under `lock`: stopped by Stop before it ended; it ended (its task is through); every reader of
	//! its rows was gone before it had produced them all
	vector<bool> halted;
	vector<bool> stage_done;
	vector<bool> readers_gone;
	//! The end the buckets of the stages get instead of their own: why another stage or the run stopped
	duckdb::unique_ptr<WorkerEvent> abort_end;
	//! Per stage, under `lock`: whether it may start, and the filters that came with that
	struct Gate {
		bool released = false;
		duckdb::unique_ptr<duckdb::TableFilterSet> filters;
	};
	vector<Gate> gates;
	//! Per stage that waits for runtime filters or has a top-n that filters its scan: where those filters go that
	//! come after it was released, and the bounds of the top-n
	vector<duckdb::shared_ptr<LateFilterSlot>> late_filters;
	//! Per stage, of TakeConnections: how long getting its connection took
	vector<idx_t> connect_us;
	//! How long a stage waits for its release before it starts without its filters: twice
	//! StageGraph::filter_wait_ms, or (testing) skein_test_worker_filter_wait_ms of the initiator's session
	idx_t release_wait_ms = 0;
	//! While Run runs, under `lock`: what wakes the task of each stage
	vector<DrivenTaskWaker> wakers;
	FilterReporter reporter;
	StageEndReporter stage_end_reporter;
	TopNReporter topn_reporter;
	//! Per exchange: what collects the values of the runtime filters it feeds, shared by the exchanges of a stage
	//! that writes several; null when none is
	vector<duckdb::shared_ptr<FilterCollector>> collectors;
	//! skein_multicast_memory_bytes: what a stage that writes several exchanges holds in memory per exchange
	idx_t multicast_memory_bytes = 0;
	//! dynamic_or_filter_threshold of the initiator's session: the distinct values a filter keeps of a key
	idx_t max_in_values = 0;
#ifdef SKEIN_TESTING
	//! skein_test_build_delay_ms of the initiator's session
	idx_t build_delay_ms = 0;
	//! skein_test_deliver_throws of the initiator's session: the stage whose task throws when it first delivers
	//! what its output held back, as reading rows the buffer manager wrote out can
	duckdb::optional_idx deliver_throws_stage;
#endif
	//! StatementMemoryKey of SessionSnapshot::statement_id on this worker, and where what the run buffers counts
	//! toward it (null when the id is empty)
	string statement_id;
	duckdb::shared_ptr<StatementMemory> memory;
	//! This worker's receivers
	vector<duckdb::shared_ptr<ReceiveQueue>> queues;
	//! How often, at most, ReportBuffered tells the statement what the run buffers: StatementMemory::SAMPLE_MS, or
	//! (testing) skein_test_memory_sample_ms of the initiator's session
	idx_t sample_ms = 0;
	//! What ReportBuffered last added, and when
	duckdb::mutex buffered_lock;
	int64_t buffered_bytes = 0;
	std::chrono::steady_clock::time_point buffered_at;
};

//! skein_exchange_scan: a leaf of a stage that reads another, returning the rows of that stage from the
//! WorkerSessionState's exchanges. Only reachable through a deserialized plan, never from SQL.
duckdb::TableFunction GetExchangeScanFunction();
//! A skein_exchange_scan of exchange `exchange`, which returns `types`, every column projected, for the planner to
//! place in the stage that reads it. `ordered`: of an ordered GATHER, whose rows come merged, without their sort
//! key (`types` are those of the other columns); one thread returns them, in that order.
duckdb::unique_ptr<duckdb::LogicalGet> MakeExchangeScan(idx_t exchange, vector<duckdb::LogicalType> types,
                                                        duckdb::TableIndex table_index, bool ordered = false);
//! The exchange `get` reads when it is a skein_exchange_scan; invalid otherwise
duckdb::optional_idx ExchangeScanExchange(const duckdb::LogicalGet &get);

#ifdef SKEIN_TESTING
//! skein_exchange_selftest(): bucketing, the partitioning into local and remote receivers with their limits and
//! ends, many producers at once, the input of a consuming stage, the checks of a run, runs of several stages, and
//! skein_exchange_scan over a scripted input
string RunExchangeSelftest(duckdb::ClientContext &context);
//! skein_exchange_selftest(check): runs of a stage that writes several exchanges. 'self_join': two HASH
//! exchanges read by one join; 'spill': the same, some rows held in the buffer manager; 'limit': one reader stops
//! early; 'filters': a HASH and a BROADCAST that feed runtime filters; 'twice': a graph that is refused.
string RunMulticastSelftest(duckdb::ClientContext &context, const string &check);
#endif

} // namespace skein
