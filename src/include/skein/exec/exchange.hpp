//===----------------------------------------------------------------------===//
// exchange: the rows of a shuffled aggregate between the workers that produce them and those that finish them
//
// The producing stage of every worker partitions its output by the hash of its leading key columns into the
// buckets of an outbox; the worker that finishes a bucket reads it from every producer's outbox.
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/plan.hpp"
#include "skein/contracts/subquery.hpp"
#include "skein/exec/chunk_collector.hpp"
#include "skein/exec/subplan.hpp"
#include "skein/exec/worker_stream.hpp"
#include "skein/planner/session.hpp"

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/types/selection_vector.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/storage/object_cache.hpp"

#include <condition_variable>
#include <deque>
#include <functional>

namespace duckdb {
class DatabaseInstance;
} // namespace duckdb

namespace skein {

//! The bucket of each row of `chunk`, from its first `key_count` columns. The hash is mixed again and its upper
//! half is used: the hash aggregate that receives a bucket takes its slots from the lower bits of the same hash,
//! and rows chosen by those bits would all collide there. On return `counts[b]` rows go to bucket `b`, and the
//! first `counts[b]` entries of `selections[b]` name them; `hashes` holds the hash of each row (left untouched
//! when `bucket_count` is 1: every row is then in bucket 0 and no hash is computed).
void ExchangeBuckets(duckdb::DataChunk &chunk, idx_t key_count, idx_t bucket_count, duckdb::Vector &hashes,
                     vector<duckdb::SelectionVector> &selections, vector<idx_t> &counts);

//! The output of one producer, split into `bucket_count` bounded queues, each read by one consumer. Neither side
//! blocks: a producer that finds a bucket over its limit and a reader that finds its bucket empty register a
//! callback and yield their thread.
class ExchangeOutbox {
public:
	//! `limit_bytes`: what a bucket may hold before producers are held back (a soft limit: producers that checked
	//! it at the same time may each still add a chunk)
	ExchangeOutbox(idx_t bucket_count, idx_t key_count, idx_t limit_bytes);

	//! Producer side; called by several threads. Takes the whole chunk or nothing: when a bucket the chunk has
	//! rows for is over its limit, nothing is appended, `on_space` is kept and called once that bucket has room.
	//! CLOSED: the outbox was closed (or finished), the producer should stop. The chunk is only read during the
	//! call; what is taken is copied.
	StreamPush Offer(duckdb::DataChunk &chunk, std::function<void()> on_space);
	//! The producing stage ended. Rows still collected are flushed; every bucket then ends with END_OF_STREAM or
	//! with this EXCEPTION. Only the first call counts.
	void Finish(WorkerEvent end);
	//! Consumer side: claims `bucket` for the one reader it has. A second Open of a bucket throws.
	void Open(idx_t bucket);
	//! The next event of `bucket`, as WorkerStream::TryNext: DATA events, then one END_OF_STREAM or EXCEPTION,
	//! then CLOSED.
	StreamPoll TryNext(idx_t bucket, WorkerEvent &result, std::function<void()> on_ready);
	//! Drops everything; producers get CLOSED, readers that have not had the end of their bucket an EXCEPTION
	//! ("the exchange was cancelled")
	void Close();
	//! The same, the readers getting `end` (an EXCEPTION): a reader that gives up passes on why its consumer did,
	//! so that the consumers of the other buckets fail with the cause and not only with the cancellation. Only the
	//! first Close counts.
	void Close(const WorkerEvent &end);
	//! Blocks until the reader of every bucket has had its end, or the outbox was closed
	void WaitUntilRead();
	//! Rows taken by Offer
	idx_t RowsOut() const;
	idx_t BucketCount() const {
		return buckets.size();
	}
	idx_t KeyCount() const {
		return key_count;
	}

private:
	struct QueuedEvent {
		WorkerEvent event;
		//! Allocation of a DATA event's chunk, counted against the limit
		idx_t bytes = 0;
	};
	struct Bucket {
		duckdb::mutex lock;
		//! Rows collected until there is a full chunk of them, or until the bucket is over its limit
		duckdb::unique_ptr<duckdb::DataChunk> pending;
		idx_t pending_bytes = 0;
		std::deque<QueuedEvent> queue;
		idx_t queued_bytes = 0;
		bool opened = false;
		//! END_OF_STREAM or EXCEPTION is queued or was read: nothing is added any more
		bool ended = false;
		//! The reader has had the end
		bool end_read = false;
		vector<std::function<void()>> waiting_writers;
		vector<std::function<void()>> waiting_readers;
	};

	bool OverLimit(const Bucket &bucket) const;
	//! Moves the pending rows of `bucket` into its queue; returns the reader to wake, if any
	void Flush(Bucket &bucket, vector<std::function<void()>> &readers);
	//! Appends the `count` rows `sel` names; false when the bucket was closed meanwhile
	bool Append(Bucket &bucket, duckdb::DataChunk &chunk, const duckdb::SelectionVector &sel, idx_t count,
	            vector<std::function<void()>> &readers);
	Bucket &GetBucket(idx_t bucket);

	const idx_t key_count;
	const idx_t limit_bytes;
	vector<duckdb::unique_ptr<Bucket>> buckets;
	duckdb::atomic<bool> finished {false};
	duckdb::atomic<bool> closed {false};
	duckdb::atomic<idx_t> rows_out {0};
	//! Buckets whose reader has had the end
	duckdb::atomic<idx_t> ends_read {0};
	duckdb::mutex read_lock;
	std::condition_variable all_read;
};

//! The outboxes of the producers in this process, found by (exchange_id, worker_id) by the consumers that read
//! them. Lives in the database's object cache.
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
	void Register(const string &exchange_id, const string &worker_id, duckdb::shared_ptr<ExchangeOutbox> outbox);
	//! Removes the entry; the outbox lives on while a reader holds it
	void Unregister(const string &exchange_id, const string &worker_id);
	//! Waits up to `wait_ms` for the outbox to be registered; null when it was not. `stop`, when given, is asked
	//! under the registry's lock whenever the waiter wakes: true gives up at once (see Wake).
	duckdb::shared_ptr<ExchangeOutbox> Find(const string &exchange_id, const string &worker_id, idx_t wait_ms,
	                                        std::function<bool()> stop = nullptr);
	//! Wakes every Find that waits, to ask its `stop` again
	void Wake();
	//! A reader of one bucket of the producer's outbox gave up before it had the end of that bucket: nobody will
	//! read the bucket any more, so the outbox is closed with `end`, now when it is registered, else as soon as it
	//! is (the reader may give up while it still waits for the producer to start)
	void Abandon(const string &exchange_id, const string &worker_id, const WorkerEvent &end);
	//! Outboxes registered now (skein_cluster_status)
	idx_t Size();

private:
	//! Outboxes abandoned before they were registered that are remembered; older ones are forgotten (their
	//! producer never started, or the scan that would run it has long been cancelled)
	static constexpr idx_t MAX_ABANDONED = 1024;

	duckdb::mutex lock;
	std::condition_variable registered;
	duckdb::map<std::pair<string, string>, duckdb::shared_ptr<ExchangeOutbox>> outboxes;
	//! Abandoned before they were registered: the end their outbox is closed with, and the order they came in
	duckdb::map<std::pair<string, string>, WorkerEvent> abandoned;
	std::deque<std::pair<string, string>> abandoned_order;
};

//! Delivers the output of a producing stage into its outbox
class PartitionConsumer : public ChunkConsumer {
public:
	explicit PartitionConsumer(duckdb::shared_ptr<ExchangeOutbox> outbox);

	ChunkOffer Offer(duckdb::DataChunk &chunk, const duckdb::InterruptState &interrupt) override;

private:
	duckdb::shared_ptr<ExchangeOutbox> outbox;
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

//! The input of a consuming stage that reads bucket `spec.bucket` of every producer of `spec`: from the outbox in
//! `registry` for a producer of this process, waiting up to `wait_ms` for it to register, else from its node
//! (EXCHANGE_OPEN). A reader that stops before the end of its bucket closes the producer's outbox.
duckdb::shared_ptr<ExchangeInput> MakeOutboxReaders(duckdb::shared_ptr<ExchangeRegistry> registry,
                                                    const ExchangeSpec &spec, idx_t wait_ms);

class StoppableTaskSource;

//! What one worker of a shuffled sub-query did
struct ExchangeOutcome {
	//! Of the consuming stage, or of the producing one when that failed or is all there is. Of two errors the
	//! producing stage's is reported (it is the cause), unless it is only the interruption the other caused.
	SubplanOutcome outcome;
	//! Rows the producing stage put into the outbox
	idx_t rows_out = 0;
	//! Rows the consuming stage read from the producers
	idx_t rows_in = 0;
};

//! Both stages of a shuffled sub-query on one worker: the producing stage runs into the worker's outbox, the
//! consuming stage (when the worker has a bucket) reads that bucket of every producer and finishes the groups.
//! The same for a worker in the initiator's process and for a node that received the sub-query.
class ExchangeRun {
public:
	//! Checks `spec` and registers the outbox at once, so that consumers of other workers find it however late
	//! this worker starts running. `session` gives the exchange settings (skein_exchange_buffer_bytes,
	//! skein_exchange_open_timeout_ms). Throws InvalidInputException when `spec` cannot be run.
	ExchangeRun(duckdb::DatabaseInstance &db, ExchangeSpec spec, const SessionSnapshot &session);
	//! Closes and unregisters the outbox when Run did not run; joins the readers
	~ExchangeRun();

	//! Runs the producing stage `plan` on `producer` (on a thread of its own) and the consuming stage on
	//! `consumer` (on the calling thread), whose rows go to `rows`; as RunSubplan otherwise. Returns when both
	//! have ended and the consumers of the other workers have read their buckets of the outbox, which is then
	//! unregistered. A failure of either stage stops the other. Called once; never throws.
	ExchangeOutcome Run(duckdb::Connection &producer, duckdb::Connection &consumer, const SessionSnapshot &session,
	                    const string &plan, const vector<duckdb::LogicalType> &output_types,
	                    duckdb::shared_ptr<TaskSource> source, duckdb::shared_ptr<SecretSource> secrets,
	                    duckdb::shared_ptr<ChunkConsumer> rows);
	//! Stops both stages and closes the outbox; from any thread, returns immediately
	void Cancel();

	const ExchangeSpec &Spec() const {
		return spec;
	}

private:
	//! The consuming stage failed: the producing stage stops, the consumers of other workers get `outcome`
	void StopProducer(const SubplanOutcome &outcome);
	//! The producing stage failed with `outcome`: the consuming stage stops, and its readers give that error as
	//! the reason to the producers they stop reading
	void StopConsumer(const SubplanOutcome &outcome);

	ExchangeSpec spec;
	duckdb::shared_ptr<ExchangeRegistry> registry;
	duckdb::shared_ptr<ExchangeOutbox> outbox;
	//! Of the consuming stage; null for a worker that only produces
	duckdb::shared_ptr<ExchangeInput> input;
	//! What the producing stage asks for splits; says exhausted once it is stopped
	duckdb::shared_ptr<StoppableTaskSource> producer_source;
	duckdb::mutex lock;
	bool cancelled = false;
	bool ran = false;
	//! While Run runs: the connections to interrupt
	duckdb::optional_ptr<duckdb::Connection> producer_connection;
	duckdb::optional_ptr<duckdb::Connection> consumer_connection;
};

//! skein_exchange_scan: the leaf of a consuming stage, returning the rows of the WorkerSessionState's exchange.
//! Only reachable through a deserialized plan, never from SQL.
duckdb::TableFunction GetExchangeScanFunction();
//! A skein_exchange_scan returning `types`, every column projected, for the planner to place under a consuming
//! stage
duckdb::unique_ptr<duckdb::LogicalGet> MakeExchangeScan(vector<duckdb::LogicalType> types,
                                                        duckdb::TableIndex table_index);

//! skein_exchange_selftest(): bucketing, the outbox's limits and ends, its concurrency, the registry, and
//! skein_exchange_scan over a scripted input
string RunExchangeSelftest(duckdb::ClientContext &context);

} // namespace skein
