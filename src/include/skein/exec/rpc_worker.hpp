// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// rpc-worker: a node running the sub-queries initiators send it over brpc
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/plan.hpp"
#include "skein/contracts/task.hpp"
#include "skein/exec/chunk_batch.hpp"
#include "skein/exec/chunk_collector.hpp"
#include "skein/exec/remote_exec.hpp"

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/set.hpp"

#include <condition_variable>
#include <deque>
#include <functional>

namespace brpc {
class Controller;
} // namespace brpc

namespace google {
namespace protobuf {
class Closure;
} // namespace protobuf
} // namespace google

namespace duckdb {
class DatabaseInstance;
struct InterruptDoneSignalState;
} // namespace duckdb

namespace skein {

namespace rpc {
class CancelRequest;
class ExecRequest;
class ExecResponse;
class PrepareRequest;
class PrepareResponse;
class ReleaseRequest;
class ScanRead;
} // namespace rpc

class SendBuffer;

//! The receiver of a scan's gather on its initiator, under the scan's query id
static constexpr const char *GATHER_RECEIVER_ID = "gather";

//! Raises `counter` to `value` when that is more: the max_ counters of ServerCounters, from any thread
inline void RaiseMax(duckdb::atomic<int64_t> &counter, int64_t value) {
	auto current = counter.load();
	while (value > current && !counter.compare_exchange_weak(current, value)) {
	}
}

//! What travels in the attachments of the calls between initiator and worker, in DuckDB's serialization
string EncodeSecret(const SecretDesc &secret);
SecretDesc DecodeSecret(const string &bytes);
string EncodeSubquery(const SubqueryRequest &request);
SubqueryRequest DecodeSubquery(const string &bytes);

//! The splits of a sub-query, asked from its initiator with RequestSplits and handed to the scan as they came
//! (TaskSourceResult::encoded_splits); what its scans read goes back with
//! ReportProgress, at most every 100 ms per scan, and in full with the answer to ExecSubquery.
class RpcTaskSource : public TaskSource, public duckdb::enable_shared_from_this<RpcTaskSource> {
public:
	//! `on_failure` is called when the initiator could not answer a request: the sub-query must not end as if it
	//! had read everything. `on_lost` when the initiator cannot be reached: nobody wants the result any more
	//! (without one, on_failure is called then too). Both are called on a thread of the rpc pool, before the
	//! request is answered as exhausted; on the thread the call ended on when the pool is full.
	RpcTaskSource(string initiator, string query_id, string worker_id, duckdb::shared_ptr<ServerCounters> counters,
	              std::function<void(const string &)> on_failure, std::function<void()> on_lost = nullptr);

	TaskSourceResult Request(const string &scan_id, idx_t count) override;
	void RequestAsync(const string &scan_id, idx_t count, TaskCallback done) override;
	void SplitRead(const string &scan_id, idx_t rows, idx_t bytes, idx_t output_rows) override;
	//! Goes with the totals of the scan
	void ScanFiltered(const string &scan_id, idx_t columns) override;

	//! What each scan read, as totals
	void Reads(rpc::ExecResponse &response);
	//! No more splits: requests under way and later ones end the scans
	void Cancel();

private:
	//! A scan's totals are reported at most this often while it runs
	static constexpr int64_t PROGRESS_INTERVAL_US = 100000;

	struct ScanRead {
		idx_t splits = 0;
		idx_t rows = 0;
		idx_t bytes = 0;
		idx_t output_rows = 0;
		idx_t runtime_filters = 0;
		int64_t sent_us = 0;
	};
	void Fill(rpc::ScanRead &read, const string &scan_id, const ScanRead &totals);

	const string initiator;
	const string query_id;
	const string worker_id;
	duckdb::shared_ptr<ServerCounters> counters;
	std::function<void(const string &)> on_failure;
	std::function<void()> on_lost;
	duckdb::mutex lock;
	bool cancelled = false;
	//! Calls under way, to cancel with the sub-query
	duckdb::set<uint64_t> calls;
	duckdb::map<string, ScanRead> reads;
};

//! Asks the initiator to renew a secret storage refused (RenewSecret), on the thread whose request was refused.
class RpcSecretSource : public SecretSource {
public:
	RpcSecretSource(string initiator, string query_id, duckdb::shared_ptr<ServerCounters> counters);
	SecretDesc Renew(const string &type, const string &name, const string &fingerprint) override;
	//! Calls under way fail, later ones are not made
	void Cancel();

private:
	const string initiator;
	const string query_id;
	duckdb::shared_ptr<ServerCounters> counters;
	duckdb::mutex lock;
	bool cancelled = false;
	duckdb::set<uint64_t> calls;
};

//! Sends the rows of a sub-query to the initiator's receiver through a SendBuffer. Every execution thread
//! serializes its chunks into a batch of its own, of about `frame_bytes` (0: a batch per chunk); the threads share
//! only the batches that wait to be sent. A batch the full buffer did not take waits for the next offer, which is
//! then held back (BLOCKED) until there is room.
class RpcChunkConsumer : public ChunkConsumer {
public:
	RpcChunkConsumer(duckdb::shared_ptr<SendBuffer> buffer, WireCompression compression, idx_t frame_bytes,
	                 duckdb::shared_ptr<ServerCounters> counters);
	~RpcChunkConsumer() override;

	duckdb::unique_ptr<ChunkConsumerLocal> MakeLocal() override;
	//! Without `local` the chunk goes into a batch all such callers share, one at a time
	ChunkOffer Offer(duckdb::DataChunk &chunk, const duckdb::InterruptState &interrupt,
	                 duckdb::optional_ptr<ChunkConsumerLocal> local = nullptr) override;
	//! The thread's batch waits to be sent, by the next Send, Offer or Flush
	void Combine(ChunkConsumerLocal &local) override;
	//! Takes a chunk that is the caller's to give, into the batch of `local` when given, without sending anything:
	//! it waits for the next Send, Offer or Flush. Never holds the caller back.
	void Take(duckdb::unique_ptr<duckdb::DataChunk> chunk, duckdb::optional_ptr<ChunkConsumerLocal> local = nullptr);
	//! Sends the batches that wait, as Offer does before it takes a chunk
	ChunkOffer Send(const duckdb::InterruptState &interrupt);
	//! Sends what is collected, by threads that have not combined too, waiting on this thread for room. False when
	//! the receiver is gone, a call failed or Cancel was called.
	bool Flush();
	//! Flush without waiting: ACCEPTED once the buffer took everything, BLOCKED until interrupt.Callback() is called
	//! (then again), STOP where Flush returns false
	ChunkOffer TryFlush(const duckdb::InterruptState &interrupt);
	//! The end, after everything sent; `on_done` once the buffer is done (SendBuffer::Finish)
	void Finish(WorkerEvent end, std::function<void()> on_done);
	//! Offers stop; a Flush that waits returns
	void Cancel();
	bool Done() const;
	//! The receiver answered "closed": the initiator takes no more rows
	bool Closed() const;
	//! ... because its reader needs no more of them (SendBuffer::ReaderDone)
	bool ReaderDone() const;
	//! Of the first call that failed
	string Error() const;
	//! That call failed because the initiator's node is gone
	bool PeerGone() const;

	duckdb::atomic<idx_t> rows {0};

private:
	//! Rows wait at most this long for their batch to fill up, as long as their thread keeps offering chunks
	static constexpr int64_t MAX_PENDING_US = 5000;

	class Local;
	struct Locals;
	//! Serializes the chunk into the batch of `local`, which is sealed once full; under the lock of `local`
	void Add(Local &local, duckdb::DataChunk &chunk);
	//! The batch of `local` waits to be sent; under the lock of `local`
	void Seal(Local &local);
	//! The batches of every thread, and of the callers without a state, wait to be sent
	void SealAll();
	//! Offers the batches that wait, oldest first, until the buffer is full (BLOCKED) or stopped (STOP)
	ChunkOffer SendReady(const duckdb::InterruptState &interrupt);

	duckdb::shared_ptr<SendBuffer> buffer;
	const WireCompression compression;
	const idx_t frame_bytes;
	duckdb::shared_ptr<ServerCounters> counters;
	CompressionChooser chooser;
	duckdb::atomic<bool> cancelled {false};
	//! The states of the threads, for Flush; they may outlive the consumer
	duckdb::shared_ptr<Locals> locals;
	//! Of the callers that have no state of their own
	duckdb::unique_ptr<Local> shared;

	duckdb::mutex lock;
	struct Ready {
		ChunkBatch batch;
		idx_t chunks = 0;
	};
	//! Encoded, not taken by the buffer yet
	std::deque<Ready> ready;
	//! The size of `ready`, changed under the lock and read without it
	duckdb::atomic<idx_t> waiting {0};
	//! What a Flush waits on, so that Cancel can let it go
	duckdb::shared_ptr<duckdb::InterruptDoneSignalState> flushing;
};

//! What a node answers PrepareSubquery when it has no place left for the sub-query: of `limit` places for stages
//! (skein_max_stages) when `stages` is set, of sub-queries (skein_max_subqueries) otherwise
string NoPlaceError(const string &node_id, idx_t limit, bool stages);
//! Whether `error` is such an answer: the sub-query may find a place when it is asked again
bool IsNoPlaceError(const string &error);

//! The sub-queries this node runs for initiators: ExecSubquery starts one on the node's driver threads, which it
//! holds only while it has work to do, and is answered when it has ended and its rows have all been answered by
//! the initiator; CancelSubquery and an initiator that goes away (the call is cancelled) stop it. At most
//! skein_max_subqueries hold a place at a time; the others wait for one, without a thread. The sub-query of a
//! shuffled aggregate is prepared first (PrepareSubquery registers the receiver of its bucket); ExecSubquery then
//! runs what was prepared. It takes its place when it is prepared, without waiting, and with it one of
//! skein_max_stages places per stage the node runs of it: a node that has not all of them answers
//! PrepareSubquery with "node ... is busy". The places are given back when the sub-query has ended, or when what was
//! prepared is cancelled or expires. brpc's threads only hand PrepareSubquery, CancelSubquery and the cancellation
//! of a call to the rpc pool; they stop a sub-query themselves only when the pool takes no more.
class SubqueryHost {
public:
	//! How long a prepared sub-query is kept without ExecSubquery
	static constexpr int64_t PREPARED_TTL_MS = 30000;

	SubqueryHost(duckdb::DatabaseInstance &db, string node_id, duckdb::shared_ptr<ServerCounters> counters);
	//! Stop
	~SubqueryHost();

	//! From a brpc thread: only hands the call to the rpc pool, a thread of which reads and checks the sub-query,
	//! takes one of the node's places for it, registers the receiver of its exchange and then answers the call
	//! (`done`), also when it fails. A full pool is answered here, with "node ... is busy".
	void Prepare(brpc::Controller *cntl, const rpc::PrepareRequest *request, rpc::PrepareResponse *response,
	             google::protobuf::Closure *done);
	//! From a brpc thread: registers the sub-query and hands it to the node's driver threads (StageDriver)
	void Exec(brpc::Controller *cntl, const rpc::ExecRequest *request, rpc::ExecResponse *response,
	          google::protobuf::Closure *done);
	//! From a brpc thread: hands the call to the rpc pool, a thread of which stops the running sub-query of that id
	//! or drops the prepared one and answers the call. When the pool is full the calling thread does that itself:
	//! a cancellation is never refused. A sub-query that is not running is remembered as cancelled for as long as
	//! a prepared one is kept: a PrepareSubquery of it that comes later (it may have waited in the pool) is
	//! answered with an error, and an ExecSubquery (it comes on another connection) ends as cancelled without
	//! running or waiting for a place.
	void Cancel(brpc::Controller *cntl, const rpc::CancelRequest *request, google::protobuf::Closure *done);
	//! From a brpc thread: lets the stage of the sub-query that waits for runtime filters run, with the filters of
	//! the call's attachment (read on the rpc pool), prepared or running. A sub-query this node does not have, or
	//! no longer has, is left alone.
	void ReleaseStage(brpc::Controller *cntl, const rpc::ReleaseRequest *request, google::protobuf::Closure *done);
	//! From a brpc thread: ExchangeRun::Stop of the sub-query of that id, prepared or running; returns at once. A
	//! sub-query this node does not have, or no longer has, is left alone.
	void StopStages(const string &subquery_id, const vector<idx_t> &stages);
	//! Cancels every sub-query, drops the prepared ones, waits for the threads and for the calls handed to the rpc
	//! pool to be answered, and answers every ExecSubquery still held; later ones are refused
	void Stop();
	//! Registered with the process the first time a host is made: Stop of every host it still has, waiting only a
	//! moment for the sub-queries to end
	static void StopAtExit();

#ifdef SKEIN_TESTING
	//! Tests shorten how long a prepared sub-query is kept
	void SetPreparedTtl(int64_t ttl_ms);
	//! Prepared sub-queries kept now
	idx_t PreparedCount();
	//! Places of skein_max_subqueries taken now, by sub-queries that run and by prepared ones
	idx_t PlacesTaken();
	//! Sub-queries that have not ended, and calls the rpc pool has not answered yet
	idx_t Unfinished();
#endif

private:
	struct Running;
	struct Prepared;
	class Places;
	struct State;
	class Task;
	struct LiveHosts;
	static LiveHosts &Hosts();
	//! Hands the sub-query to the node's driver threads
	static void Launch(duckdb::shared_ptr<State> state, duckdb::shared_ptr<Running> subquery);
	//! A split request failed: the sub-query stops and fails with `error`, not as if it had read everything
	static void Fail(Running &running, const string &error);

	duckdb::shared_ptr<State> state;
};

} // namespace skein
