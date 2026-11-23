//===----------------------------------------------------------------------===//
// exchange: the rows of a shuffled aggregate between the workers that produce them and those that finish them
//
// The producing stage of every worker partitions its output by the hash of its leading key columns and pushes each
// bucket to the receiver of the worker that finishes it, which reads what every producer pushed.
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/plan.hpp"
#include "skein/contracts/subquery.hpp"
#include "skein/exec/chunk_collector.hpp"
#include "skein/exec/receiver.hpp"
#include "skein/exec/subplan.hpp"
#include "skein/exec/worker_stream.hpp"
#include "skein/planner/session.hpp"

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/common/types/selection_vector.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/storage/object_cache.hpp"

#include <functional>

namespace duckdb {
class DatabaseInstance;
} // namespace duckdb

namespace skein {

class RpcChunkConsumer;
struct ServerCounters;
enum class WireCompression : uint8_t;

//! The bucket of each row of `chunk`, from its first `key_count` columns. The hash is mixed again and its upper
//! half is used: the hash aggregate that receives a bucket takes its slots from the lower bits of the same hash,
//! and rows chosen by those bits would all collide there. On return `counts[b]` rows go to bucket `b`, and the
//! first `counts[b]` entries of `selections[b]` name them; `hashes` holds the hash of each row (left untouched
//! when `bucket_count` is 1: every row is then in bucket 0 and no hash is computed).
void ExchangeBuckets(duckdb::DataChunk &chunk, idx_t key_count, idx_t bucket_count, duckdb::Vector &hashes,
                     vector<duckdb::SelectionVector> &selections, vector<idx_t> &counts);

//! What a worker buffers per receiving worker: the lower of skein_exchange_buffer_bytes and the total over the
//! buckets. The share of the total is at least a batch, so that many buckets do not send next to nothing per call.
idx_t ExchangeBucketLimit(idx_t per_bucket_bytes, idx_t total_bytes, idx_t bucket_count);

//! The receiver id of `bucket` under the exchange's id: where every producer sends the rows of that bucket
string ExchangeReceiverId(idx_t bucket);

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
	//! ACCEPTED: Add may be called. BLOCKED: nothing more is taken until interrupt.Callback() is called. STOP: the
	//! receiver takes no more rows, or a call to it failed (Error).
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
	//! Delivers what was taken, waiting on this thread for room; false when the receiver is gone, a call failed or
	//! Cancel was called
	virtual bool Flush() = 0;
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

//! The output of a producing stage: every chunk is split into the buckets by the hash of its first `key_count`
//! columns; the rows of a bucket are collected into chunks of a vector and go to its sink. A chunk is taken whole
//! or not at all: when the sink of a bucket it has rows for is full, the offer is BLOCKED.
class PartitionConsumer : public ChunkConsumer {
public:
	PartitionConsumer(idx_t key_count, vector<duckdb::shared_ptr<BucketSink>> sinks);
	~PartitionConsumer() override;

	//! Where one execution thread splits and collects its chunks: the threads share only the sinks
	duckdb::unique_ptr<ChunkConsumerLocal> MakeLocal() override;
	//! Without `local` the chunk is split in a state all such callers share, one at a time
	ChunkOffer Offer(duckdb::DataChunk &chunk, const duckdb::InterruptState &interrupt,
	                 duckdb::optional_ptr<ChunkConsumerLocal> local = nullptr) override;
	//! The rows the thread still collects go to their sinks
	void Combine(ChunkConsumerLocal &local) override;
	//! The rows still collected, by threads that have not combined too, go to their sinks, which deliver what they
	//! hold, waiting on this thread. False when a receiver is gone, a sink failed or Stop was called.
	bool Flush();
	//! Every bucket ends with `end`; `on_done` once every sink is done with it
	void Finish(WorkerEvent end, std::function<void()> on_done);
	//! Offers return STOP from now on; a Flush that waits returns
	void Stop();
	//! Whether a bucket's receiver refused rows or its sink failed; `error` is the sink's (empty: refused)
	bool Refused(idx_t &bucket, string &error);
	//! Rows taken by Offer
	idx_t RowsOut() const;

private:
	class Local;
	struct Locals;
	void Refuse(idx_t bucket);
	//! The rows `local` collects go to their sinks; under the lock of `local`
	void HandOver(Local &local);

	const idx_t key_count;
	vector<duckdb::shared_ptr<BucketSink>> sinks;
	//! The states of the threads, for Flush; they may outlive the consumer
	duckdb::shared_ptr<Locals> locals;
	//! Of the callers that have no state of their own
	duckdb::unique_ptr<Local> shared;
	duckdb::atomic<bool> stopped {false};
	duckdb::atomic<idx_t> rows_out {0};
	duckdb::mutex refused_lock;
	bool refused = false;
	idx_t refused_bucket = 0;
};

//! Where skein_exchange_scan of a consuming stage gets its rows: this worker's bucket of every producer
class ExchangeInput {
public:
	virtual ~ExchangeInput() = default;
	//! Starts reading; called once, when the scan starts. The stream lives as long as this input.
	virtual WorkerStream &Start(duckdb::ClientContext &context) = 0;
	//! Stops the readers; returns immediately
	virtual void Cancel() = 0;
	virtual idx_t RowsIn() const = 0;
};

//! The input of a consuming stage: `queue`, the receiver of its bucket, registered under `key` in `receivers`.
//! Cancel closes the receiver, so that producers still sending stop. A producer that ended interrupted (it was
//! cancelled, or stopped because another bucket's consumer stopped reading) is passed on only once every other
//! producer has ended: the error that caused it, should another producer end with one, comes first.
duckdb::shared_ptr<ExchangeInput> MakeReceiverInput(duckdb::shared_ptr<ReceiverRegistry> receivers, ReceiverKey key,
                                                    duckdb::shared_ptr<ReceiveQueue> queue);

class StoppableTaskSource;

//! What one worker of a shuffled sub-query did
struct ExchangeOutcome {
	//! Of the consuming stage, or of the producing one when that failed or is all there is. Of two errors the
	//! producing stage's is reported (it is the cause), unless it is only the interruption the other caused.
	SubplanOutcome outcome;
	//! Rows the producing stage put into the exchange
	idx_t rows_out = 0;
	//! Rows the consuming stage read from the producers
	idx_t rows_in = 0;
};

//! Both stages of a shuffled sub-query on one worker: the producing stage pushes each bucket of its output to the
//! receiver of the worker that finishes it; the consuming stage (when the worker has a bucket) reads its own
//! receiver, into which every producer pushes, and finishes the groups. The same for a worker in the initiator's
//! process and for a node that received the sub-query.
class ExchangeRun {
public:
	//! Checks `spec` and registers this worker's receiver in `receivers` (the database's when null) at once: no
	//! producer runs before the receiver of every bucket is registered. `session` gives skein_exchange_buffer_bytes
	//! and skein_exchange_total_buffer_bytes; the node's own settings how rows are sent; `counters` count what is
	//! sent (the node's when null). Throws InvalidInputException when `spec` cannot be run.
	ExchangeRun(duckdb::DatabaseInstance &db, ExchangeSpec spec, const SessionSnapshot &session,
	            duckdb::shared_ptr<ReceiverRegistry> receivers = nullptr,
	            duckdb::shared_ptr<ServerCounters> counters = nullptr);
	//! Closes the receiver (later rows are refused) and unregisters the exchange
	~ExchangeRun();

	//! Runs the producing stage `plan` on `producer` (on a thread of its own) and the consuming stage on
	//! `consumer` (on the calling thread), whose rows go to `rows`; as RunSubplan otherwise. Returns when both
	//! have ended and the end of every bucket of the producing stage has been delivered. A failure of either stage
	//! stops the other. Called once; never throws.
	ExchangeOutcome Run(duckdb::Connection &producer, duckdb::Connection &consumer, const SessionSnapshot &session,
	                    const string &plan, const vector<duckdb::LogicalType> &output_types,
	                    duckdb::shared_ptr<TaskSource> source, duckdb::shared_ptr<SecretSource> secrets,
	                    duckdb::shared_ptr<ChunkConsumer> rows);
	//! Stops both stages and closes the receiver; from any thread, returns immediately
	void Cancel();

	const ExchangeSpec &Spec() const {
		return spec;
	}

private:
	struct Delivery;
	//! A sink per bucket, to the receiver of the worker that finishes it
	duckdb::shared_ptr<PartitionConsumer> MakeOutput();
	//! The producing stage ended with `produced`: what is left goes out, then every bucket's end
	void EndProduction(PartitionConsumer &partition, SubplanOutcome &produced);
	//! The consuming stage failed: the producing stage stops, the consumers of other workers get `outcome`
	void StopProducer(const SubplanOutcome &outcome);
	//! The producing stage failed: the consuming stage stops
	void StopConsumer();
	void CloseReceiver();

	ExchangeSpec spec;
	duckdb::shared_ptr<ReceiverRegistry> receivers;
	duckdb::shared_ptr<ExchangeRegistry> registry;
	duckdb::shared_ptr<ServerCounters> counters;
	idx_t limit_bytes = 0;
	//! What is buffered for a bucket on another node: limit_bytes, or less when the buckets share a lower total
	idx_t send_limit_bytes = 0;
	WireCompression compression;
	idx_t frame_bytes = 0;
	idx_t window_bytes = DEFAULT_WINDOW_BYTES;
	//! This worker's receiver, and the input of its consuming stage; null for a worker that only produces
	duckdb::shared_ptr<ReceiveQueue> queue;
	duckdb::shared_ptr<ExchangeInput> input;
	//! What the producing stage asks for splits; says exhausted once it is stopped
	duckdb::shared_ptr<StoppableTaskSource> producer_source;
	duckdb::shared_ptr<Delivery> delivery;
	duckdb::mutex lock;
	bool cancelled = false;
	bool ran = false;
	//! While Run runs: what to stop
	duckdb::shared_ptr<PartitionConsumer> output;
	duckdb::optional_ptr<duckdb::Connection> producer_connection;
	duckdb::optional_ptr<duckdb::Connection> consumer_connection;
	//! The end the producing stage's buckets get instead of its own: why the other stage or the run stopped
	duckdb::unique_ptr<WorkerEvent> abort_end;
};

//! skein_exchange_scan: the leaf of a consuming stage, returning the rows of the WorkerSessionState's exchange.
//! Only reachable through a deserialized plan, never from SQL.
duckdb::TableFunction GetExchangeScanFunction();
//! A skein_exchange_scan returning `types`, every column projected, for the planner to place under a consuming
//! stage
duckdb::unique_ptr<duckdb::LogicalGet> MakeExchangeScan(vector<duckdb::LogicalType> types,
                                                        duckdb::TableIndex table_index);

//! skein_exchange_selftest(): bucketing, the partitioning into local and remote receivers with their limits and
//! ends, many producers at once, the input of a consuming stage, the checks of a run, and skein_exchange_scan over
//! a scripted input
string RunExchangeSelftest(duckdb::ClientContext &context);

} // namespace skein
