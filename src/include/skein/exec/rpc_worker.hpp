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
class ExecRequest;
class ExecResponse;
class PrepareRequest;
class PrepareResponse;
class ScanRead;
} // namespace rpc

class SendBuffer;

//! The receiver of a scan's gather on its initiator, under the scan's query id
static constexpr const char *GATHER_RECEIVER_ID = "gather";

//! What travels in the attachments of the calls between initiator and worker, in DuckDB's serialization
string EncodeSplits(const vector<SplitDesc> &splits);
vector<SplitDesc> DecodeSplits(const string &bytes);
string EncodeSecret(const SecretDesc &secret);
SecretDesc DecodeSecret(const string &bytes);
string EncodeSubquery(const SubqueryRequest &request);
SubqueryRequest DecodeSubquery(const string &bytes);

//! The splits of a sub-query, asked from its initiator with RequestSplits; what its scans read goes back with
//! ReportProgress, at most every 100 ms per scan, and in full with the answer to ExecSubquery.
class RpcTaskSource : public TaskSource, public duckdb::enable_shared_from_this<RpcTaskSource> {
public:
	//! `on_failure` is called when the initiator could not answer a request: the sub-query must not end as if it
	//! had read everything. `on_lost` when the initiator cannot be reached: nobody wants the result any more
	//! (without one, on_failure is called then too).
	RpcTaskSource(string initiator, string query_id, string worker_id, duckdb::shared_ptr<ServerCounters> counters,
	              std::function<void(const string &)> on_failure, std::function<void()> on_lost = nullptr);

	TaskSourceResult Request(const string &scan_id, idx_t count) override;
	void RequestAsync(const string &scan_id, idx_t count, TaskCallback done) override;
	void SplitRead(const string &scan_id, idx_t rows, idx_t bytes) override;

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

//! Sends the rows of a sub-query to the initiator's receiver through a SendBuffer. Chunks are collected into
//! batches of about `frame_bytes` (0: a batch per chunk) and encoded on the execution threads; a batch the full
//! buffer did not take waits for the next offer, which is then held back (BLOCKED) until there is room.
class RpcChunkConsumer : public ChunkConsumer {
public:
	RpcChunkConsumer(duckdb::shared_ptr<SendBuffer> buffer, WireCompression compression, idx_t frame_bytes,
	                 duckdb::shared_ptr<ServerCounters> counters);

	ChunkOffer Offer(duckdb::DataChunk &chunk, const duckdb::InterruptState &interrupt) override;
	//! Takes a chunk that is the caller's to give, without sending anything: it waits for the next Send, Offer or
	//! Flush. Never holds the caller back.
	void Take(duckdb::unique_ptr<duckdb::DataChunk> chunk);
	//! Sends the batches that wait, as Offer does before it takes a chunk
	ChunkOffer Send(const duckdb::InterruptState &interrupt);
	//! Sends what is collected, waiting on this thread for room. False when the receiver is gone, a call failed or
	//! Cancel was called.
	bool Flush();
	//! The end, after everything sent; `on_done` once the buffer is done (SendBuffer::Finish)
	void Finish(WorkerEvent end, std::function<void()> on_done);
	//! Offers stop; a Flush that waits returns
	void Cancel();
	bool Done() const;
	//! The receiver answered "closed": the initiator takes no more rows
	bool Closed() const;
	//! Of the first call that failed
	string Error() const;

	duckdb::atomic<idx_t> rows {0};

private:
	//! Rows wait at most this long for their batch to fill up, as long as chunks keep coming
	static constexpr int64_t MAX_PENDING_US = 5000;

	//! Encodes what is collected into a batch that waits to be sent; under `lock`
	void Seal();
	//! Offers the batches that wait, oldest first, until the buffer is full (BLOCKED) or stopped (STOP)
	ChunkOffer SendReady(const duckdb::InterruptState &interrupt);

	duckdb::shared_ptr<SendBuffer> buffer;
	const WireCompression compression;
	const idx_t frame_bytes;
	duckdb::shared_ptr<ServerCounters> counters;
	CompressionChooser chooser;
	duckdb::atomic<bool> cancelled {false};

	duckdb::mutex lock;
	vector<duckdb::unique_ptr<duckdb::DataChunk>> pending;
	idx_t pending_rows = 0;
	int64_t pending_since = 0;
	//! Serialized bytes per row of the last batch; 0 before the first
	idx_t row_bytes = 0;
	struct Ready {
		ChunkBatch batch;
		idx_t chunks = 0;
	};
	//! Encoded, not taken by the buffer yet
	std::deque<Ready> ready;
	//! What a Flush waits on, so that Cancel can let it go
	duckdb::shared_ptr<duckdb::InterruptDoneSignalState> flushing;
};

//! The sub-queries this node runs for initiators: ExecSubquery starts one on a thread of its own and is answered
//! when it has ended and its rows have all been answered by the initiator; CancelSubquery and an initiator that
//! goes away (the call is cancelled) stop it. At most skein_max_subqueries hold a place at a time; the others wait
//! for one, those of shuffled aggregates excepted. The sub-query of a shuffled aggregate is prepared first
//! (PrepareSubquery registers the receiver of its bucket); ExecSubquery then runs what was prepared.
class SubqueryHost {
public:
	//! How long a prepared sub-query is kept without ExecSubquery
	static constexpr int64_t PREPARED_TTL_MS = 30000;

	SubqueryHost(duckdb::DatabaseInstance &db, string node_id, duckdb::shared_ptr<ServerCounters> counters);
	//! Stop
	~SubqueryHost();

	//! From a brpc thread: checks the sub-query and registers the receiver of its exchange; answered at once
	void Prepare(brpc::Controller *cntl, const rpc::PrepareRequest *request, rpc::PrepareResponse *response);
	//! From a brpc thread: registers the sub-query and starts its thread
	void Exec(brpc::Controller *cntl, const rpc::ExecRequest *request, rpc::ExecResponse *response,
	          google::protobuf::Closure *done);
	//! From a brpc thread: stops a running sub-query, drops a prepared one
	void Cancel(const string &subquery_id);
	//! Cancels every sub-query, drops the prepared ones, waits for the threads and answers every ExecSubquery still
	//! held; later ones are refused
	void Stop();

	//! Tests shorten how long a prepared sub-query is kept
	void SetPreparedTtl(int64_t ttl_ms);
	//! Prepared sub-queries kept now
	idx_t PreparedCount();

private:
	struct Running;
	struct Prepared;
	struct State;
	static void Run(duckdb::shared_ptr<State> state, duckdb::shared_ptr<Running> running);
	//! A split request failed: the sub-query stops and fails with `error`, not as if it had read everything
	static void Fail(Running &running, const string &error);

	duckdb::shared_ptr<State> state;
};

} // namespace skein
