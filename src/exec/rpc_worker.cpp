#include "skein/exec/rpc_worker.hpp"

#include "skein/contracts/contracts.hpp"
#include "skein/exec/exchange.hpp"
#include "skein/exec/send_buffer.hpp"
#include "skein/exec/stage_driver.hpp"
#include "skein/exec/stage_graph.hpp"
#include "skein/exec/subplan.hpp"
#include "skein/planner/runtime_filter.hpp"
#include "skein/rpc/protocol.hpp"
#include "skein/rpc/rpc_channels.hpp"
#include "skein/rpc/rpc_pool.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/vector/constant_vector.hpp"
#include "duckdb/common/vector/dictionary_vector.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/parallel/interrupt.hpp"

#include "skein_rpc.pb.h"

#include <brpc/closure_guard.h>
#include <brpc/controller.h>
#include <bthread/unstable.h>
#include <butil/time.h>

#include <chrono>
#include <thread>

namespace skein {

using namespace duckdb;

static int64_t NowUs() {
	return std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now().time_since_epoch())
	    .count();
}

static void RaiseMax(atomic<int64_t> &counter, int64_t value) {
	auto current = counter.load();
	while (value > current && !counter.compare_exchange_weak(current, value)) {
	}
}

//===--------------------------------------------------------------------===//
// Payloads in attachments
//===--------------------------------------------------------------------===//
string EncodeSplits(const vector<SplitDesc> &splits) {
	MemoryStream stream;
	BinarySerializer serializer(stream);
	serializer.Begin();
	serializer.WriteProperty(100, "splits", splits);
	serializer.End();
	return string(const_char_ptr_cast(stream.GetData()), stream.GetPosition());
}

vector<SplitDesc> DecodeSplits(const string &bytes) {
	if (bytes.empty()) {
		return vector<SplitDesc>();
	}
	string copy = bytes;
	MemoryStream stream(data_ptr_cast(&copy[0]), copy.size());
	BinaryDeserializer deserializer(stream);
	deserializer.Begin();
	auto result = deserializer.ReadProperty<vector<SplitDesc>>(100, "splits");
	deserializer.End();
	return result;
}

string EncodeSecret(const SecretDesc &secret) {
	MemoryStream stream;
	BinarySerializer serializer(stream);
	serializer.Begin();
	serializer.WriteProperty(100, "secret", secret);
	serializer.End();
	return string(const_char_ptr_cast(stream.GetData()), stream.GetPosition());
}

SecretDesc DecodeSecret(const string &bytes) {
	string copy = bytes;
	MemoryStream stream(data_ptr_cast(&copy[0]), copy.size());
	BinaryDeserializer deserializer(stream);
	deserializer.Begin();
	auto result = deserializer.ReadProperty<SecretDesc>(100, "secret");
	deserializer.End();
	return result;
}

string EncodeSubquery(const SubqueryRequest &request) {
	MemoryStream stream;
	BinarySerializer serializer(stream);
	serializer.Begin();
	serializer.WriteProperty(100, "subquery", request);
	serializer.End();
	return string(const_char_ptr_cast(stream.GetData()), stream.GetPosition());
}

SubqueryRequest DecodeSubquery(const string &bytes) {
	if (bytes.empty()) {
		throw InvalidInputException("skein: the sub-query is missing from the call");
	}
	string copy = bytes;
	MemoryStream stream(data_ptr_cast(&copy[0]), copy.size());
	BinaryDeserializer deserializer(stream);
	deserializer.Begin();
	auto result = deserializer.ReadProperty<SubqueryRequest>(100, "subquery");
	deserializer.End();
	return result;
}

//===--------------------------------------------------------------------===//
// RpcTaskSource
//===--------------------------------------------------------------------===//
namespace {

struct SplitsCall : public google::protobuf::Closure {
	shared_ptr<RpcTaskSource> source;
	//! Held until the call's completion callback has run
	shared_ptr<brpc::Channel> channel;
	std::function<void(SplitsCall &)> answered;
	brpc::Controller cntl;
	rpc::SplitsRequest request;
	rpc::SplitsResponse response;

	void Run() override {
		unique_ptr<SplitsCall> self(this);
		answered(*this);
	}
};

//! A call nobody waits for: it owns itself
struct ProgressCall : public google::protobuf::Closure {
	//! Held until the call's completion callback has run
	shared_ptr<brpc::Channel> channel;
	brpc::Controller cntl;
	rpc::ProgressRequest request;
	rpc::ProgressResponse response;

	void Run() override {
		delete this;
	}
};

TaskSourceResult Exhausted() {
	TaskSourceResult result;
	result.exhausted = true;
	return result;
}

//! What a call that came to nothing sets off (a sub-query is stopped or failed) is not for brpc's thread: a
//! thread of the rpc pool does it, or the caller's when the pool takes no more, so that it is never lost
void OffRpcThread(std::function<void()> work) {
	if (!RpcWorkPool::Instance().TryOffer(work)) {
		work();
	}
}

} // namespace

RpcTaskSource::RpcTaskSource(string initiator_p, string query_id_p, string worker_id_p,
                             shared_ptr<ServerCounters> counters_p, std::function<void(const string &)> on_failure_p,
                             std::function<void()> on_lost_p)
    : initiator(std::move(initiator_p)), query_id(std::move(query_id_p)), worker_id(std::move(worker_id_p)),
      counters(std::move(counters_p)), on_failure(std::move(on_failure_p)), on_lost(std::move(on_lost_p)) {
}

TaskSourceResult RpcTaskSource::Request(const string &scan_id, idx_t count) {
	struct Answer {
		mutex lock;
		std::condition_variable ready;
		bool done = false;
		TaskSourceResult result;
	};
	auto answer = make_shared_ptr<Answer>();
	RequestAsync(scan_id, count, [answer](TaskSourceResult result) {
		{
			lock_guard<mutex> guard(answer->lock);
			answer->result = std::move(result);
			answer->done = true;
		}
		answer->ready.notify_all();
	});
	unique_lock<mutex> guard(answer->lock);
	answer->ready.wait(guard, [&]() { return answer->done; });
	return std::move(answer->result);
}

void RpcTaskSource::RequestAsync(const string &scan_id, idx_t count, TaskCallback done) {
	shared_ptr<brpc::Channel> channel;
	try {
		channel = ChannelCache::Get(initiator, ChannelKind::CONTROL);
	} catch (std::exception &ex) {
		on_failure(ErrorData(ex).RawMessage());
		done(Exhausted());
		return;
	}
	auto call = new SplitsCall();
	call->channel = channel;
	call->request.set_query_id(query_id);
	call->request.set_worker_id(worker_id);
	call->request.set_scan_id(scan_id);
	call->request.set_count(count);
	// the initiator answers once there are splits for this worker, however long that takes
	PrepareCall(call->cntl, -1);
	auto id = call->cntl.call_id().value;
	{
		lock_guard<mutex> guard(lock);
		if (cancelled) {
			delete call;
			done(Exhausted());
			return;
		}
		calls.insert(id);
	}
	auto sent = NowUs();
	auto counters_p = counters;
	auto failure = on_failure;
	auto lost = on_lost;
	auto address = initiator;
	// (the source outlives the call: the closure holds it)
	call->answered = [this, id, sent, counters_p, failure, lost, address, done](SplitsCall &answered) {
		bool was_cancelled;
		{
			lock_guard<mutex> guard(lock);
			calls.erase(id);
			was_cancelled = cancelled;
		}
		auto waited = NowUs() - sent;
		counters_p->task_requests++;
		counters_p->task_wait_us += waited;
		RaiseMax(counters_p->max_task_wait_us, waited);
		if (answered.cntl.Failed() && was_cancelled) {
			done(Exhausted());
			return;
		}
		if (answered.cntl.Failed() && lost) {
			// (the scan ends only once the sub-query is stopped)
			OffRpcThread([lost, done]() {
				lost();
				done(Exhausted());
			});
			return;
		}
		if (answered.cntl.Failed() || answered.response.has_error()) {
			auto error = answered.cntl.Failed() ? CallError(answered.cntl, address) : answered.response.error();
			// (the scan ends only once the sub-query has failed: it must not end as if it had read everything)
			OffRpcThread([failure, error, done]() {
				failure(error);
				done(Exhausted());
			});
			return;
		}
		// (on a thread of brpc's: the scan reads the splits)
		TaskSourceResult result;
		result.encoded_splits = answered.cntl.response_attachment().to_string();
		result.exhausted = answered.response.exhausted();
		done(std::move(result));
	};
	// the closure keeps this source alive until it has run
	call->source = shared_from_this();
	rpc::SkeinService_Stub stub(channel.get());
	stub.RequestSplits(&call->cntl, &call->request, &call->response, call);
}

void RpcTaskSource::Fill(rpc::ScanRead &read, const string &scan_id, const ScanRead &totals) {
	read.set_scan_id(scan_id);
	read.set_splits(totals.splits);
	read.set_rows(totals.rows);
	read.set_bytes(totals.bytes);
	read.set_output_rows(totals.output_rows);
	if (totals.runtime_filters > 0) {
		read.set_runtime_filters(totals.runtime_filters);
	}
}

void RpcTaskSource::ScanFiltered(const string &scan_id, idx_t columns) {
	lock_guard<mutex> guard(lock);
	auto &read = reads[scan_id];
	read.runtime_filters = MaxValue<idx_t>(read.runtime_filters, columns);
}

void RpcTaskSource::SplitRead(const string &scan_id, idx_t rows, idx_t bytes, idx_t output_rows) {
	auto call = make_uniq<ProgressCall>();
	{
		lock_guard<mutex> guard(lock);
		auto &read = reads[scan_id];
		read.splits++;
		read.rows += rows;
		read.bytes += bytes;
		read.output_rows += output_rows;
		auto now = NowUs();
		if (cancelled || now - read.sent_us < PROGRESS_INTERVAL_US) {
			return;
		}
		read.sent_us = now;
		Fill(*call->request.mutable_read(), scan_id, read);
	}
	shared_ptr<brpc::Channel> channel;
	try {
		channel = ChannelCache::Get(initiator, ChannelKind::CONTROL);
	} catch (std::exception &) {
		// the totals go with the answer to the sub-query as well
		return;
	}
	call->channel = channel;
	call->request.set_query_id(query_id);
	call->request.set_worker_id(worker_id);
	PrepareCall(call->cntl, RPC_STATUS_TIMEOUT_MS);
	rpc::SkeinService_Stub stub(channel.get());
	auto raw = call.release();
	// (totals sent by two threads can arrive in either order: the initiator keeps the larger ones)
	stub.ReportProgress(&raw->cntl, &raw->request, &raw->response, raw);
}

void RpcTaskSource::Reads(rpc::ExecResponse &response) {
	lock_guard<mutex> guard(lock);
	for (auto &entry : reads) {
		Fill(*response.add_reads(), entry.first, entry.second);
	}
}

void RpcTaskSource::Cancel() {
	duckdb::set<uint64_t> pending;
	{
		lock_guard<mutex> guard(lock);
		cancelled = true;
		pending = calls;
	}
	for (auto id : pending) {
		brpc::StartCancel(brpc::CallId {id});
	}
}

//===--------------------------------------------------------------------===//
// RpcSecretSource
//===--------------------------------------------------------------------===//
RpcSecretSource::RpcSecretSource(string initiator_p, string query_id_p, shared_ptr<ServerCounters> counters_p)
    : initiator(std::move(initiator_p)), query_id(std::move(query_id_p)), counters(std::move(counters_p)) {
}

SecretDesc RpcSecretSource::Renew(const string &type, const string &name, const string &fingerprint) {
	auto channel = ChannelCache::Get(initiator, ChannelKind::CONTROL);
	brpc::Controller cntl;
	// the initiator may have to ask its catalog
	PrepareCall(cntl, -1);
	rpc::RenewSecretRequest request;
	request.set_query_id(query_id);
	request.set_type(type);
	request.set_name(name);
	request.set_fingerprint(fingerprint);
	rpc::RenewSecretResponse response;
	auto id = cntl.call_id().value;
	{
		lock_guard<mutex> guard(lock);
		if (cancelled) {
			throw IOException("skein: the sub-query was cancelled while the %s secret \"%s\" was renewed", type, name);
		}
		calls.insert(id);
	}
	rpc::SkeinService_Stub stub(channel.get());
	stub.RenewSecret(&cntl, &request, &response, nullptr);
	bool was_cancelled;
	{
		lock_guard<mutex> guard(lock);
		calls.erase(id);
		was_cancelled = cancelled;
	}
	if (was_cancelled) {
		throw IOException("skein: the sub-query was cancelled while the %s secret \"%s\" was renewed", type, name);
	}
	if (cntl.Failed()) {
		throw IOException("skein: the initiator is gone, the %s secret \"%s\" cannot be renewed: %s", type, name,
		                  CallError(cntl, initiator));
	}
	if (response.has_error()) {
		throw IOException("skein: the initiator could not renew the %s secret \"%s\": %s", type, name,
		                  response.error());
	}
	auto secret = DecodeSecret(cntl.response_attachment().to_string());
	counters->secret_renewals++;
	return secret;
}

void RpcSecretSource::Cancel() {
	duckdb::set<uint64_t> pending;
	{
		lock_guard<mutex> guard(lock);
		cancelled = true;
		pending = calls;
	}
	for (auto id : pending) {
		brpc::StartCancel(brpc::CallId {id});
	}
}

//===--------------------------------------------------------------------===//
// RpcChunkConsumer
//===--------------------------------------------------------------------===//
namespace {

//! The chunk itself, to be serialized during the call. DuckDB serializes a dictionary vector by
//! remapping its whole dictionary, per chunk. For values of constant size that costs more than writing them
//! out, and a Parquet dictionary that spans a row group costs far more than the rows of the chunk: such columns
//! are sent flat. Flattening the view leaves `chunk` as it is.
unique_ptr<DataChunk> View(DataChunk &chunk) {
	auto view = make_uniq<DataChunk>();
	view->InitializeEmpty(chunk.GetTypes());
	view->Reference(chunk);
	for (auto &column : view->data) {
		if (column.GetVectorType() != VectorType::DICTIONARY_VECTOR) {
			continue;
		}
		if (TypeIsConstantSize(column.GetType().InternalType())) {
			column.Flatten();
			continue;
		}
		auto dictionary_size = DictionaryVector::DictionarySize(column);
		if (dictionary_size.IsValid() && dictionary_size.GetIndex() > chunk.size()) {
			column.Flatten();
		}
	}
	return view;
}

} // namespace

struct RpcChunkConsumer::Locals {
	mutex lock;
	set<Local *> live;
};

class RpcChunkConsumer::Local : public ChunkConsumerLocal {
public:
	explicit Local(shared_ptr<Locals> owner_p) : owner(std::move(owner_p)) {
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

	//! Uncontended while the thread runs; Flush takes it to seal what a thread left behind
	mutex lock;
	BatchWriter writer;
	//! When the first chunk of the batch was added
	int64_t since = 0;

private:
	shared_ptr<Locals> owner;
};

RpcChunkConsumer::RpcChunkConsumer(shared_ptr<SendBuffer> buffer_p, WireCompression compression_p, idx_t frame_bytes_p,
                                   shared_ptr<ServerCounters> counters_p)
    : buffer(std::move(buffer_p)), compression(compression_p), frame_bytes(frame_bytes_p),
      counters(std::move(counters_p)), chooser(compression_p), locals(make_shared_ptr<Locals>()),
      shared(make_uniq<Local>(nullptr)) {
}

RpcChunkConsumer::~RpcChunkConsumer() {
}

unique_ptr<ChunkConsumerLocal> RpcChunkConsumer::MakeLocal() {
	return make_uniq<Local>(locals);
}

void RpcChunkConsumer::Seal(Local &local) {
	if (local.writer.Empty()) {
		return;
	}
	Ready entry;
	entry.chunks = local.writer.Chunks();
	entry.batch = local.writer.Finish(chooser.Compress());
	lock_guard<mutex> guard(lock);
	ready.push_back(std::move(entry));
	waiting++;
}

void RpcChunkConsumer::Add(Local &local, DataChunk &chunk) {
	if (local.writer.Empty()) {
		local.since = NowUs();
	}
	local.writer.Add(chunk);
	rows += chunk.size();
	if (local.writer.Bytes() >= frame_bytes) {
		Seal(local);
	}
}

ChunkOffer RpcChunkConsumer::SendReady(const InterruptState &interrupt) {
	while (true) {
		// Most offers find nothing to send: they must not meet on the lock
		if (waiting == 0) {
			return ChunkOffer::ACCEPTED;
		}
		Ready entry;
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
		auto &batch = entry.batch;
		const auto compressed = batch.compressed;
		const auto raw_bytes = batch.raw_bytes;
		const auto wire_bytes = batch.data.size();
		const auto serialize_ns = batch.serialize_ns;
		const auto compress_ns = batch.compress_ns;
		auto offered = buffer->Offer(batch, interrupt);
		if (offered == ChunkOffer::ACCEPTED) {
			chooser.Sampled(compressed, raw_bytes, wire_bytes, compress_ns);
			counters->data_batches++;
			counters->data_chunks += NumericCast<int64_t>(entry.chunks);
			counters->data_compressed_batches += compressed ? 1 : 0;
			counters->data_raw_bytes += NumericCast<int64_t>(raw_bytes);
			counters->data_wire_bytes += NumericCast<int64_t>(wire_bytes);
			counters->data_serialize_ns += serialize_ns;
			counters->data_compress_ns += compress_ns;
			continue;
		}
		lock_guard<mutex> guard(lock);
		ready.push_front(std::move(entry));
		waiting++;
		return offered;
	}
}

ChunkOffer RpcChunkConsumer::Offer(DataChunk &chunk, const InterruptState &interrupt,
                                   optional_ptr<ChunkConsumerLocal> local_p) {
	if (cancelled) {
		return ChunkOffer::STOP;
	}
	auto &local = local_p ? static_cast<Local &>(*local_p) : *shared;
	if (chunk.size() > 0) {
		lock_guard<mutex> guard(local.lock);
		if (!local.writer.Empty() && NowUs() - local.since >= MAX_PENDING_US) {
			Seal(local);
		}
	}
	// Before the chunk is taken: should the buffer be full, the chunk is offered again, and must not be in a
	// batch already.
	auto sent = SendReady(interrupt);
	if (sent != ChunkOffer::ACCEPTED || chunk.size() == 0) {
		return sent;
	}
	auto view = View(chunk);
	lock_guard<mutex> guard(local.lock);
	Add(local, *view);
	return ChunkOffer::ACCEPTED;
}

void RpcChunkConsumer::Combine(ChunkConsumerLocal &local_p) {
	auto &local = static_cast<Local &>(local_p);
	lock_guard<mutex> guard(local.lock);
	Seal(local);
}

void RpcChunkConsumer::Take(unique_ptr<DataChunk> chunk, optional_ptr<ChunkConsumerLocal> local_p) {
	if (!chunk || chunk->size() == 0) {
		return;
	}
	auto &local = local_p ? static_cast<Local &>(*local_p) : *shared;
	lock_guard<mutex> guard(local.lock);
	Add(local, *chunk);
}

ChunkOffer RpcChunkConsumer::Send(const InterruptState &interrupt) {
	if (cancelled) {
		return ChunkOffer::STOP;
	}
	return SendReady(interrupt);
}

void RpcChunkConsumer::SealAll() {
	{
		lock_guard<mutex> guard(shared->lock);
		Seal(*shared);
	}
	lock_guard<mutex> guard(locals->lock);
	for (auto local : locals->live) {
		lock_guard<mutex> local_guard(local->lock);
		Seal(*local);
	}
}

ChunkOffer RpcChunkConsumer::TryFlush(const InterruptState &interrupt) {
	SealAll();
	if (cancelled) {
		return ChunkOffer::STOP;
	}
	return SendReady(interrupt);
}

bool RpcChunkConsumer::Flush() {
	SealAll();
	while (true) {
		auto signal = make_shared_ptr<InterruptDoneSignalState>();
		{
			lock_guard<mutex> guard(lock);
			flushing = signal;
		}
		if (cancelled) {
			return false;
		}
		InterruptState interrupt {weak_ptr<InterruptDoneSignalState>(signal)};
		auto sent = SendReady(interrupt);
		if (sent != ChunkOffer::BLOCKED) {
			lock_guard<mutex> guard(lock);
			flushing.reset();
			return sent == ChunkOffer::ACCEPTED;
		}
		signal->Await();
	}
}

void RpcChunkConsumer::Finish(WorkerEvent end, std::function<void()> on_done) {
	buffer->Finish(std::move(end), std::move(on_done));
}

void RpcChunkConsumer::Cancel() {
	cancelled = true;
	shared_ptr<InterruptDoneSignalState> signal;
	{
		lock_guard<mutex> guard(lock);
		signal = flushing;
	}
	if (signal) {
		signal->Signal();
	}
}

bool RpcChunkConsumer::Done() const {
	return buffer->Done();
}

bool RpcChunkConsumer::Closed() const {
	return buffer->Closed();
}

string RpcChunkConsumer::Error() const {
	return buffer->Error();
}

bool RpcChunkConsumer::PeerGone() const {
	return buffer->PeerGone();
}

//===--------------------------------------------------------------------===//
// SubqueryHost
//===--------------------------------------------------------------------===//
struct SubqueryHost::Running {
	string subquery_id;
	string worker_id;
	string request_bytes;
	brpc::Controller *cntl = nullptr;
	rpc::ExecResponse *response = nullptr;
	google::protobuf::Closure *done = nullptr;
	atomic<bool> answered {false};
	atomic<bool> cancelled {false};
	atomic<int64_t> cancel_time {0};

	//! Guards what follows: what Cancel stops
	mutex lock;
	//! Where its connections come from and go back to
	shared_ptr<ConnectionPool> pool;
	unique_ptr<Connection> connection;
	//! Of a sub-query with an exchange: a connection per stage it runs here, null for the others
	vector<unique_ptr<Connection>> stage_connections;
	shared_ptr<RpcTaskSource> source;
	shared_ptr<RpcSecretSource> secrets;
	shared_ptr<RpcChunkConsumer> consumer;
	shared_ptr<ExchangeRun> exchange;
	//! Releases that came after the exchange was taken from the prepared ones and before it was set here
	vector<std::pair<idx_t, unique_ptr<TableFilterSet>>> releases;
	//! Why a split request failed; the sub-query fails with it
	string failure;

	//! How it ran, kept for its answer
	SubplanOutcome outcome;
	ExchangeOutcome exchanged;
	//! Its rows went to the initiator's receiver (when it ran to its end)
	bool sent = true;
	//! It never had a place: it has no rows that could fail to reach the initiator
	bool unplaced = false;
	//! It was stopped at the deadline its initiator gave it (SubqueryRequest::deadline_us)
	atomic<bool> expired {false};
	//! Under `lock`: what steps it again, once it runs
	DrivenTaskWaker waker;
};

struct SubqueryHost::Prepared {
	shared_ptr<ExchangeRun> exchange;
	//! The request as it was decoded, without its graph (the exchange's now), and its session: its ExecSubquery
	//! carries the same bytes
	SubqueryRequest request;
	SessionSnapshot session;
	int64_t expires_us = 0;
	//! It holds one of skein_max_subqueries places and `stages` of skein_max_stages, which go to the sub-query
	//! that runs it
	bool holds_place = false;
	idx_t stages = 0;
};

struct SubqueryHost::State {
	State(DatabaseInstance &db, string node_id_p, shared_ptr<ServerCounters> counters_p)
	    : database(db.shared_from_this()), node_id(std::move(node_id_p)), counters(std::move(counters_p)),
	      driver(StageDriver::Get(db)) {
	}

	//! Not owned: the host is part of the database, which it must not keep open
	weak_ptr<DatabaseInstance> database;
	const string node_id;
	shared_ptr<ServerCounters> counters;
	//! Runs the sub-queries
	shared_ptr<StageDriver> driver;

	mutex lock;
	std::condition_variable changed;
	bool stopping = false;
	//! The sub-queries whose ExecSubquery is not answered yet
	map<string, shared_ptr<Running>> running;
	//! Sub-queries that have not ended, and calls handed to the rpc pool that are not answered yet
	idx_t threads = 0;
	//! The sub-queries that wait for a place: woken when one may have come free
	vector<DrivenTaskWaker> place_waiters;
	//! Sub-queries that hold one of skein_max_subqueries places, running or prepared
	idx_t places_taken = 0;
	//! Places of skein_max_stages they hold: the stages the node runs of them
	idx_t stages_taken = 0;
	//! Prepared sub-queries by id; the sweeper drops those that expire
	map<string, shared_ptr<Prepared>> prepared;
	int64_t prepared_ttl_us = PREPARED_TTL_MS * 1000;
	//! Sub-queries CancelSubquery found not running, oldest first, and when each is forgotten: the PrepareSubquery
	//! of one may still wait in the rpc pool, and must not prepare it then; its ExecSubquery may come later still,
	//! and must not run it
	std::deque<std::pair<int64_t, string>> cancelled_order;
	map<string, int64_t> cancelled_until;
	std::thread sweeper;
	std::condition_variable sweep_wake;

	void Cancel(Running &subquery);
	//! Stops the running sub-query of that id, drops the prepared one
	void Cancel(const string &subquery_id);
	//! ExchangeRun::Release of the sub-query of that id, prepared or running
	void ReleaseStage(const string &subquery_id, idx_t stage, unique_ptr<TableFilterSet> filters);
	//! On a pool thread: checks the sub-query, registers the receiver of its exchange, answers the call
	void Prepare(brpc::Controller *cntl, const rpc::PrepareRequest *request, rpc::PrepareResponse *response,
	             google::protobuf::Closure *done);
	//! A call handed to the rpc pool was answered, or was not taken
	void Handled();
	string Busy() const {
		return "skein: node " + node_id + " is busy: its rpc queue is full";
	}
	//! On the sweeper thread until Stop
	void Sweep();
	//! The prepared sub-query, which is no longer kept; null when there is none. Its place is the caller's to
	//! pass on or to give back.
	shared_ptr<Prepared> TakePrepared(const string &subquery_id);
	//! Gives back the place of a prepared sub-query that is no longer kept and will not run; not under `lock`
	void Release(Prepared &entry);
	//! Whether the sub-query was cancelled before it was prepared, not longer ago than a prepared one is kept;
	//! under `lock`
	bool WasCancelled(const string &subquery_id);
	enum class Entry : uint8_t { PLACED, WAITING, REFUSED };
	//! Takes a place without waiting for one: WAITING until `waker` is woken, when one may have come free or the
	//! sub-query was cancelled; REFUSED when it was cancelled, also before it asked, or the node stops. `since`:
	//! when it began to wait, -1 while it does not.
	Entry Enter(Running &subquery, idx_t limit, const DrivenTaskWaker &waker, int64_t &since);
	enum class Admission : uint8_t { ADMITTED, NO_SUBQUERY_PLACE, NO_STAGE_PLACES };
	//! Takes a place of `max_subqueries` and `stages` of `max_stages` at once, without waiting; 0: no limit
	Admission TryEnter(idx_t max_subqueries, idx_t stages, idx_t max_stages);
	//! Gives back a place and `stages` places for stages
	void Leave(idx_t stages = 0);
	//! Answers ExecSubquery once: how the sub-query ended, as it stands now that its rows are answered.
	//! `undelivered`: the node stops serving before they were.
	void Answer(const shared_ptr<Running> &subquery, bool undelivered = false);
	void Conclude(Running &subquery, bool undelivered);
};

namespace {

void SetStart(rpc::StageRows &rows, const StageStartTimes &start) {
	rows.set_start_connect_us(start.connect_us);
	rows.set_start_session_us(start.session_us);
	rows.set_start_plan_us(start.plan_us);
	rows.set_start_join_filter_us(start.join_filter_us);
	rows.set_start_physical_us(start.physical_us);
	rows.set_start_exec_us(start.exec_us);
}

//! Lets a reference to the database go on another thread: closing the database stops this node's host, which
//! waits for the sub-query threads
void ReleaseDatabase(shared_ptr<DatabaseInstance> &db) {
	if (db) {
		auto held = make_shared_ptr<shared_ptr<DatabaseInstance>>(std::move(db));
		RunAside([held]() { held->reset(); });
	}
}

//! Run when the initiator goes away (the call is cancelled), and when the call is answered
struct CancelledByCaller : public google::protobuf::Closure {
	std::function<void()> callback;

	void Run() override {
		unique_ptr<CancelledByCaller> self(this);
		callback();
	}
};

idx_t NodeSetting(DatabaseInstance &db, const char *name, idx_t fallback) {
	Value value;
	if (db.TryGetCurrentSetting(Identifier(name), value) && !value.IsNull()) {
		return UBigIntValue::Get(value.DefaultCastAs(LogicalType::UBIGINT));
	}
	return fallback;
}

//! A call nobody waits for: it owns itself
struct FilterReportCall : public google::protobuf::Closure {
	//! Held until the call's completion callback has run
	shared_ptr<brpc::Channel> channel;
	brpc::Controller cntl;
	rpc::FilterReport request;
	rpc::FilterReportResponse response;

	void Run() override {
		delete this;
	}
};

//! ReportFilter to the initiator, not waited for: when it is lost the initiator stops waiting at its time
void SendFilterReport(const string &initiator, const string &query_id, const string &worker_id, idx_t filter,
                      idx_t task, const string &values) {
	shared_ptr<brpc::Channel> channel;
	try {
		channel = ChannelCache::Get(initiator, ChannelKind::CONTROL);
	} catch (std::exception &) {
		return;
	}
	auto call = new FilterReportCall();
	call->channel = channel;
	call->request.set_query_id(query_id);
	call->request.set_worker_id(worker_id);
	call->request.set_filter(filter);
	call->request.set_task(task);
	if (!values.empty()) {
		call->cntl.request_attachment().append(values);
	}
	PrepareCall(call->cntl, RPC_STATUS_TIMEOUT_MS);
	rpc::SkeinService_Stub stub(channel.get());
	stub.ReportFilter(&call->cntl, &call->request, &call->response, call);
}

//! What the timer of a sub-query's deadline is handed; whoever ends the timer frees it
struct DeadlineTimer {
	std::function<void()> stop;
};

//! On brpc's timer thread, which only hands the stop to the rpc pool
void DeadlinePassed(void *arg) {
	unique_ptr<DeadlineTimer> timer(static_cast<DeadlineTimer *>(arg));
	auto stop = std::move(timer->stop);
	// A full pool must not lose it: nobody else stops a sub-query whose initiator is gone without a word
	if (!RpcWorkPool::Instance().TryOffer(stop)) {
		stop();
	}
}

//! A node runs no sub-query of another build
void CheckBuild(const SubqueryRequest &request, const string &node_id) {
	auto mine = LocalBuild(node_id);
	if (request.protocol_version != mine.protocol_version || request.duckdb_source_id != mine.duckdb_source_id ||
	    request.skein_version != mine.skein_version) {
		throw InvalidInputException(
		    "skein: node %s runs no sub-query of another build: the initiator speaks protocol version %d on "
		    "DuckDB %s with skein %s, this node protocol version %d on DuckDB %s with skein %s",
		    node_id, request.protocol_version, request.duckdb_source_id, request.skein_version, mine.protocol_version,
		    mine.duckdb_source_id, mine.skein_version);
	}
}

SessionSnapshot SessionOf(const SubqueryRequest &request) {
	return SessionSnapshot {request.settings, request.extensions, request.secrets, request.test_expire_secrets,
	                        request.initial_query_id};
}

} // namespace

string NoPlaceError(const string &node_id, idx_t limit, bool stages) {
	return "skein: node " + node_id + " is busy: its " + std::to_string(limit) +
	       (stages ? " places for stages (skein_max_stages) are taken"
	               : " places for sub-queries (skein_max_subqueries) are taken");
}

bool IsNoPlaceError(const string &error) {
	return error.find(" is busy: its ") != string::npos &&
	       (error.find(" places for stages (skein_max_stages) are taken") != string::npos ||
	        error.find(" places for sub-queries (skein_max_subqueries) are taken") != string::npos);
}

void SubqueryHost::State::Sweep() {
	unique_lock<mutex> guard(lock);
	while (!stopping) {
		if (prepared.empty()) {
			sweep_wake.wait(guard, [&]() { return stopping || !prepared.empty(); });
			continue;
		}
		auto now = NowUs();
		auto next = NumericLimits<int64_t>::Maximum();
		vector<shared_ptr<Prepared>> expired;
		for (auto entry = prepared.begin(); entry != prepared.end();) {
			if (entry->second->expires_us <= now) {
				expired.push_back(std::move(entry->second));
				entry = prepared.erase(entry);
			} else {
				next = MinValue(next, entry->second->expires_us);
				entry++;
			}
		}
		if (!expired.empty()) {
			// (dropping one closes its receiver, which answers calls: not under the lock)
			guard.unlock();
			for (auto &entry : expired) {
				Release(*entry);
			}
			expired.clear();
			guard.lock();
			continue;
		}
		sweep_wake.wait_until(guard, std::chrono::steady_clock::time_point(std::chrono::microseconds(next)));
	}
}

shared_ptr<SubqueryHost::Prepared> SubqueryHost::State::TakePrepared(const string &subquery_id) {
	lock_guard<mutex> guard(lock);
	auto entry = prepared.find(subquery_id);
	if (entry == prepared.end()) {
		return nullptr;
	}
	auto taken = std::move(entry->second);
	prepared.erase(entry);
	return taken;
}

void SubqueryHost::State::Release(Prepared &entry) {
	if (entry.holds_place) {
		entry.holds_place = false;
		Leave(entry.stages);
		entry.stages = 0;
	}
}

bool SubqueryHost::State::WasCancelled(const string &subquery_id) {
	auto now = NowUs();
	while (!cancelled_order.empty() && cancelled_order.front().first <= now) {
		auto listed = cancelled_until.find(cancelled_order.front().second);
		// (cancelled again since: the later entry of the list is the one that counts)
		if (listed != cancelled_until.end() && listed->second == cancelled_order.front().first) {
			cancelled_until.erase(listed);
		}
		cancelled_order.pop_front();
	}
	// (one behind another that is kept for longer is still listed when its own time is over)
	auto entry = cancelled_until.find(subquery_id);
	return entry != cancelled_until.end() && entry->second > now;
}

void SubqueryHost::Fail(Running &subquery, const string &error) {
	shared_ptr<ExchangeRun> exchange;
	DrivenTaskWaker waker;
	{
		lock_guard<mutex> guard(subquery.lock);
		if (!subquery.failure.empty()) {
			return;
		}
		subquery.failure = error;
		if (subquery.connection) {
			subquery.connection->Interrupt();
		}
		exchange = subquery.exchange;
		waker = subquery.waker;
	}
	if (exchange) {
		exchange->Cancel();
	}
	waker.Wake();
}

void SubqueryHost::State::Cancel(Running &subquery) {
	if (subquery.answered || subquery.cancelled.exchange(true)) {
		return;
	}
	NoteOffRpcThread();
	subquery.cancel_time = NowUs();
	shared_ptr<RpcTaskSource> source;
	shared_ptr<RpcSecretSource> secrets;
	shared_ptr<RpcChunkConsumer> consumer;
	shared_ptr<ExchangeRun> exchange;
	DrivenTaskWaker waker;
	{
		lock_guard<mutex> guard(subquery.lock);
		source = subquery.source;
		secrets = subquery.secrets;
		consumer = subquery.consumer;
		exchange = subquery.exchange;
		waker = subquery.waker;
		if (subquery.connection) {
			subquery.connection->Interrupt();
		}
		for (auto &stage_connection : subquery.stage_connections) {
			if (stage_connection) {
				stage_connection->Interrupt();
			}
		}
	}
	if (source) {
		source->Cancel();
	}
	if (secrets) {
		secrets->Cancel();
	}
	if (consumer) {
		consumer->Cancel();
	}
	if (exchange) {
		exchange->Cancel();
	}
	// a sub-query that waits for a place leaves the queue, one that waits for its rows to go out stops
	waker.Wake();
}

SubqueryHost::State::Entry SubqueryHost::State::Enter(Running &subquery, idx_t limit, const DrivenTaskWaker &waker,
                                                      int64_t &since) {
	lock_guard<mutex> guard(lock);
	auto stop_waiting = [&]() {
		if (since >= 0) {
			counters->queued--;
			counters->queue_wait_us += NowUs() - since;
			since = -1;
		}
	};
	if (subquery.cancelled || stopping) {
		stop_waiting();
		return Entry::REFUSED;
	}
	if (limit == 0 || places_taken < limit) {
		stop_waiting();
		places_taken++;
		return Entry::PLACED;
	}
	if (since < 0) {
		since = NowUs();
		counters->queued++;
		counters->queued_total++;
	}
	place_waiters.push_back(waker);
	return Entry::WAITING;
}

SubqueryHost::State::Admission SubqueryHost::State::TryEnter(idx_t max_subqueries, idx_t stages, idx_t max_stages) {
	lock_guard<mutex> guard(lock);
	if (max_subqueries > 0 && places_taken >= max_subqueries) {
		return Admission::NO_SUBQUERY_PLACE;
	}
	if (max_stages > 0 && stages_taken + stages > max_stages) {
		return Admission::NO_STAGE_PLACES;
	}
	places_taken++;
	stages_taken += stages;
	counters->stages_running = NumericCast<int64_t>(stages_taken);
	return Admission::ADMITTED;
}

void SubqueryHost::State::Leave(idx_t stages) {
	vector<DrivenTaskWaker> waking;
	{
		lock_guard<mutex> guard(lock);
		D_ASSERT(places_taken > 0 && stages_taken >= stages);
		places_taken--;
		stages_taken -= stages;
		counters->stages_running = NumericCast<int64_t>(stages_taken);
		waking.swap(place_waiters);
	}
	changed.notify_all();
	for (auto &waker : waking) {
		waker.Wake();
	}
}

void SubqueryHost::State::Conclude(Running &subquery, bool undelivered) {
	auto &response = *subquery.response;
	string failure;
	shared_ptr<RpcChunkConsumer> consumer;
	shared_ptr<RpcTaskSource> source;
	{
		lock_guard<mutex> guard(subquery.lock);
		failure = subquery.failure;
		consumer = subquery.consumer;
		source = subquery.source;
	}
	auto &outcome = subquery.outcome;
	// The initiator refused its rows, or is gone: it reads no more (a LIMIT it has, its query failed or was
	// cancelled, its process ended). Only known for certain once the end was answered, which is now; the cancel
	// that says so may come later, or never.
	const bool refused = consumer && (consumer->Closed() || consumer->PeerGone());
	// A call that failed on an initiator that is there (a batch no call carries, an overcrowded connection, a
	// receiver it does not have): it waits for the rows, and learns here why they did not come.
	const auto send_error = consumer ? consumer->Error() : string();
	if (undelivered) {
		counters->failed++;
		response.set_error_type(EnumUtil::ToString(ExceptionType::IO));
		response.set_error("skein: node " + node_id + " stopped serving before its rows reached the initiator");
	} else if (subquery.expired) {
		// (stopped like one that is cancelled; whoever still reads the answer learns why)
		counters->failed++;
		response.set_error_type(EnumUtil::ToString(ExceptionType::IO));
		response.set_error("skein: node " + node_id +
		                   " stopped the sub-query at the deadline its initiator gave it: the statement's time "
		                   "(skein_query_timeout_ms) was up and nobody had cancelled it");
	} else if (subquery.cancelled || (refused && outcome.ok)) {
		// (a receiver the initiator closed once the failed sub-query's end reached it refuses nothing: the failure
		// is what it reads, whichever of the end and this answer comes first)
		if (subquery.cancelled) {
			RaiseMax(counters->max_cancel_us, NowUs() - subquery.cancel_time);
		}
		counters->cancelled++;
		response.set_error_type("INTERRUPT");
		response.set_error("Interrupted!");
	} else if (!failure.empty()) {
		counters->failed++;
		response.set_error_type(EnumUtil::ToString(ExceptionType::IO));
		response.set_error(failure);
	} else if (!outcome.ok) {
		// (what failed it comes before what became of its end)
		counters->failed++;
		response.set_error_type(outcome.exception_type);
		response.set_error(outcome.message);
	} else if (!subquery.sent || !send_error.empty()) {
		// (a call can fail after the last rows were taken: they are not all there either)
		counters->failed++;
		response.set_error_type(EnumUtil::ToString(ExceptionType::IO));
		response.set_error("skein: the rows of the sub-query did not reach the initiator: " + send_error);
	} else {
		counters->completed++;
		response.set_rows(consumer ? consumer->rows.load() : 0);
		idx_t exchange_rows_out = 0;
		idx_t exchange_rows_in = 0;
		for (auto &stage : subquery.exchanged.stages) {
			exchange_rows_out += stage.rows_out;
			exchange_rows_in += stage.rows_in;
			auto rows = response.add_stages();
			rows->set_rows_out(stage.rows_out);
			rows->set_rows_in(stage.rows_in);
			rows->set_bytes_out(stage.bytes_out);
			rows->set_spill_bytes(stage.spill_bytes);
			rows->set_late_filter_splits(stage.late_filter_splits);
			if (stage.ran) {
				SetStart(*rows, stage.start);
			}
		}
		if (subquery.exchanged.stages.empty()) {
			// (a sub-query of one stage, which ran here)
			auto only = response.add_stages();
			SetStart(*only, outcome.start);
			only->set_spill_bytes(outcome.spill_bytes);
		}
		response.set_peak_memory_bytes(outcome.peak_memory_bytes);
		response.set_exchange_rows_out(exchange_rows_out);
		response.set_exchange_rows_in(exchange_rows_in);
		if (source) {
			source->Reads(response);
		}
	}
	counters->running--;
}

void SubqueryHost::State::Answer(const shared_ptr<Running> &subquery, bool undelivered) {
	if (subquery->answered.exchange(true)) {
		return;
	}
	Conclude(*subquery, undelivered);
	{
		lock_guard<mutex> guard(lock);
		running.erase(subquery->subquery_id);
	}
	auto connections = make_shared_ptr<vector<unique_ptr<Connection>>>();
	shared_ptr<ConnectionPool> pool;
	{
		lock_guard<mutex> guard(subquery->lock);
		pool = std::move(subquery->pool);
		connections->push_back(std::move(subquery->connection));
		for (auto &stage_connection : subquery->stage_connections) {
			connections->push_back(std::move(stage_connection));
		}
		subquery->stage_connections.clear();
	}
	// brpc runs the call's cancel callback right here, on this thread: no lock is held
	subquery->done->Run();
	// The database stays open until the rows have reached the initiator: closing it while they are on their way
	// would fail the sub-query. A connection the pool does not keep may hold the last reference to it, which goes
	// on another thread: closing the database stops this node's host, which waits for the sub-query threads.
	RunAside([pool, connections]() {
		for (auto &connection : *connections) {
			if (pool) {
				pool->Give(std::move(connection));
			} else {
				connection.reset();
			}
		}
	});
}

SubqueryHost::SubqueryHost(DatabaseInstance &db, string node_id, shared_ptr<ServerCounters> counters)
    : state(make_shared_ptr<State>(db, std::move(node_id), std::move(counters))) {
}

SubqueryHost::~SubqueryHost() {
	Stop();
}

void SubqueryHost::Exec(brpc::Controller *cntl, const rpc::ExecRequest *request, rpc::ExecResponse *response,
                        google::protobuf::Closure *done) {
	brpc::ClosureGuard guard(done);
	cntl->set_response_checksum_type(brpc::CHECKSUM_TYPE_CRC32C);
	auto subquery = make_shared_ptr<Running>();
	subquery->subquery_id = request->subquery_id();
	subquery->worker_id = request->worker_id();
	subquery->request_bytes = cntl->request_attachment().to_string();
	subquery->cntl = cntl;
	subquery->response = response;
	subquery->done = done;
	{
		lock_guard<mutex> lock(state->lock);
		if (state->stopping) {
			cntl->SetFailed(ECANCELED, "skein: node %s stopped serving", state->node_id.c_str());
			return;
		}
		// CancelSubquery travels on another connection and may come first: the sub-query is stopped before it
		// starts, and waits for no place
		if (state->WasCancelled(subquery->subquery_id)) {
			subquery->cancel_time = NowUs();
			subquery->cancelled = true;
		}
		if (!state->running.emplace(subquery->subquery_id, subquery).second) {
			cntl->SetFailed(EINVAL, "skein: node %s runs sub-query %s already", state->node_id.c_str(),
			                subquery->subquery_id.c_str());
			return;
		}
		state->threads++;
		state->counters->running++;
	}
	guard.release();
	// The initiator went away: nobody wants the result. brpc's thread only hands the cancellation on.
	auto on_cancel = new CancelledByCaller();
	auto shared = state;
	on_cancel->callback = [shared, subquery]() {
		// (brpc also runs this when the call is answered: nothing is left to stop then)
		if (subquery->answered) {
			return;
		}
		auto stop = [shared, subquery]() {
			shared->Cancel(*subquery);
		};
		// A full pool must not lose it: the sub-query would run on for an initiator that is gone
		if (!RpcWorkPool::Instance().TryOffer(stop)) {
			stop();
		}
	};
	cntl->NotifyOnCancel(on_cancel);
	Launch(shared, subquery);
}

void SubqueryHost::State::Handled() {
	{
		lock_guard<mutex> guard(lock);
		threads--;
	}
	changed.notify_all();
}

void SubqueryHost::Prepare(brpc::Controller *cntl, const rpc::PrepareRequest *request, rpc::PrepareResponse *response,
                           google::protobuf::Closure *done) {
	brpc::ClosureGuard guard(done);
	cntl->set_response_checksum_type(brpc::CHECKSUM_TYPE_CRC32C);
	{
		lock_guard<mutex> lock(state->lock);
		if (state->stopping) {
			response->set_error_type(EnumUtil::ToString(ExceptionType::IO));
			response->set_error("skein: node " + state->node_id + " stopped serving");
			return;
		}
		state->threads++;
	}
	// (the request and the controller live until the call is answered)
	auto shared = state;
	auto prepare = [shared, cntl, request, response, done]() {
		shared->Prepare(cntl, request, response, done);
	};
	if (!RpcWorkPool::Instance().TryOffer(std::move(prepare))) {
		state->Handled();
		response->set_error_type(EnumUtil::ToString(ExceptionType::IO));
		response->set_error(state->Busy());
		return;
	}
	guard.release();
}

void SubqueryHost::State::Prepare(brpc::Controller *cntl, const rpc::PrepareRequest *request,
                                  rpc::PrepareResponse *response, google::protobuf::Closure *done) {
	NoteOffRpcThread();
	auto db = database.lock();
	shared_ptr<Prepared> entry;
	bool kept = false;
	try {
		if (!db) {
			throw IOException("skein: node %s stopped serving", node_id);
		}
		auto check_cancelled = [&]() {
			if (WasCancelled(request->subquery_id())) {
				throw IOException("skein: sub-query %s was cancelled before node %s prepared it",
				                  request->subquery_id(), node_id);
			}
		};
		{
			// (before its receiver is registered: no producer may find it)
			lock_guard<mutex> guard(lock);
			check_cancelled();
		}
		auto decoded = DecodeSubquery(cntl->request_attachment().to_string());
		CheckBuild(decoded, node_id);
		if (!decoded.graph) {
			throw InvalidInputException("skein: sub-query %s has no stage graph to prepare", request->subquery_id());
		}
		auto session = SessionOf(decoded);
		entry = make_shared_ptr<Prepared>();
		// Not waited for: the other workers of its scan read what it produces, and two scans whose sub-queries
		// each hold a place on one node and wait for one on the other would wait forever. Taken before its
		// receiver is registered: a sub-query the node has no place for leaves nothing behind.
		auto max_subqueries = NodeSetting(*db, "skein_max_subqueries", 0);
		auto max_stages = NodeSetting(*db, "skein_max_stages", 0);
		auto stages = StagesRunBy(*decoded.graph, decoded.graph->task);
		switch (TryEnter(max_subqueries, stages, max_stages)) {
		case Admission::NO_SUBQUERY_PLACE:
			throw IOException(NoPlaceError(node_id, max_subqueries, false));
		case Admission::NO_STAGE_PLACES:
			throw IOException(NoPlaceError(node_id, max_stages, true));
		case Admission::ADMITTED:
			break;
		}
		entry->holds_place = true;
		entry->stages = stages;
		// registers the receiver of its bucket: once every worker has, the producers may push to it
		entry->exchange = make_shared_ptr<ExchangeRun>(*db, std::move(*decoded.graph), session, nullptr, counters);
		decoded.graph.reset();
		entry->request = std::move(decoded);
		entry->session = std::move(session);
		{
			lock_guard<mutex> guard(lock);
			if (stopping) {
				throw IOException("skein: node %s stopped serving", node_id);
			}
			// (cancelled while it was read and checked)
			check_cancelled();
			entry->expires_us = NowUs() + prepared_ttl_us;
			if (running.count(request->subquery_id()) || !prepared.emplace(request->subquery_id(), entry).second) {
				throw InvalidInputException("skein: node %s has sub-query %s already", node_id, request->subquery_id());
			}
			kept = true;
			if (!sweeper.joinable()) {
				sweeper = std::thread([this]() { Sweep(); });
			}
		}
		sweep_wake.notify_all();
	} catch (std::exception &ex) {
		ErrorData error(ex);
		response->set_error_type(EnumUtil::ToString(error.Type()));
		response->set_error(error.RawMessage());
		if (entry && !kept) {
			// (its receiver is gone before the call is answered)
			Release(*entry);
			entry.reset();
		}
	}
	ReleaseDatabase(db);
	// answered only now that the receiver is registered; no lock is held (brpc may run callbacks right here)
	done->Run();
	Handled();
}

void SubqueryHost::SetPreparedTtl(int64_t ttl_ms) {
	{
		lock_guard<mutex> guard(state->lock);
		state->prepared_ttl_us = ttl_ms * 1000;
		for (auto &entry : state->prepared) {
			entry.second->expires_us = MinValue(entry.second->expires_us, NowUs() + state->prepared_ttl_us);
		}
	}
	state->sweep_wake.notify_all();
}

idx_t SubqueryHost::PreparedCount() {
	lock_guard<mutex> guard(state->lock);
	return state->prepared.size();
}

idx_t SubqueryHost::PlacesTaken() {
	lock_guard<mutex> guard(state->lock);
	return state->places_taken;
}

idx_t SubqueryHost::StagesTaken() {
	lock_guard<mutex> guard(state->lock);
	return state->stages_taken;
}

idx_t SubqueryHost::Unfinished() {
	lock_guard<mutex> guard(state->lock);
	return state->threads;
}

void SubqueryHost::State::Cancel(const string &subquery_id) {
	shared_ptr<Running> subquery;
	shared_ptr<Prepared> dropped;
	{
		// One hold of the lock: a PrepareSubquery that keeps it in between would
		// find it neither kept nor cancelled, and hold its place until it expires
		lock_guard<mutex> guard(lock);
		auto kept = prepared.find(subquery_id);
		if (kept != prepared.end()) {
			dropped = std::move(kept->second);
			prepared.erase(kept);
		}
		auto entry = running.find(subquery_id);
		if (entry != running.end()) {
			subquery = entry->second;
		}
		// (a prepared one too: its ExecSubquery may still come, and must end as cancelled)
		if (!subquery && !stopping && !WasCancelled(subquery_id)) {
			auto until = NowUs() + prepared_ttl_us;
			cancelled_until[subquery_id] = until;
			cancelled_order.emplace_back(until, subquery_id);
		}
	}
	// (a prepared one closes its receiver as it goes)
	if (dropped) {
		Release(*dropped);
		dropped.reset();
	}
	if (subquery) {
		Cancel(*subquery);
	}
}

void SubqueryHost::Cancel(brpc::Controller *cntl, const rpc::CancelRequest *request, google::protobuf::Closure *done) {
	brpc::ClosureGuard guard(done);
	cntl->set_response_checksum_type(brpc::CHECKSUM_TYPE_CRC32C);
	{
		lock_guard<mutex> lock(state->lock);
		if (state->stopping) {
			// (a node that stops cancels every sub-query itself)
			return;
		}
		state->threads++;
	}
	guard.release();
	auto shared = state;
	auto cancel = [shared, request, done]() {
		NoteOffRpcThread();
		// (answered whatever happens: the call would wait for its timeout, and Stop for the call)
		try {
			shared->Cancel(request->subquery_id());
		} catch (...) { // NOLINT
		}
		done->Run();
		shared->Handled();
	};
	// A full pool must not lose it: the sub-query would run on for an initiator that gave it up. brpc's thread
	// stops it then, as it does for a call that is cancelled.
	if (!RpcWorkPool::Instance().TryOffer(cancel)) {
		cancel();
	}
}

void SubqueryHost::State::ReleaseStage(const string &subquery_id, idx_t stage, unique_ptr<TableFilterSet> filters) {
	shared_ptr<ExchangeRun> exchange;
	shared_ptr<Running> subquery;
	{
		lock_guard<mutex> guard(lock);
		auto kept = prepared.find(subquery_id);
		if (kept != prepared.end()) {
			exchange = kept->second->exchange;
		} else {
			auto entry = running.find(subquery_id);
			if (entry != running.end()) {
				subquery = entry->second;
			}
		}
	}
	if (subquery) {
		lock_guard<mutex> guard(subquery->lock);
		exchange = subquery->exchange;
		if (!exchange) {
			// (taken from the prepared ones and not set yet: Run passes it on when it sets it)
			subquery->releases.emplace_back(stage, std::move(filters));
			return;
		}
	}
	if (exchange) {
		exchange->Release(stage, std::move(filters));
	}
}

void SubqueryHost::ReleaseStage(brpc::Controller *cntl, const rpc::ReleaseRequest *request,
                                google::protobuf::Closure *done) {
	brpc::ClosureGuard guard(done);
	cntl->set_response_checksum_type(brpc::CHECKSUM_TYPE_CRC32C);
	if (cntl->request_attachment().empty()) {
		state->ReleaseStage(request->subquery_id(), request->stage(), nullptr);
		return;
	}
	{
		lock_guard<mutex> lock(state->lock);
		if (state->stopping) {
			return;
		}
		state->threads++;
	}
	guard.release();
	auto shared = state;
	auto release = [shared, cntl, request, done]() {
		NoteOffRpcThread();
		unique_ptr<TableFilterSet> filters;
		auto db = shared->database.lock();
		if (db) {
			// (an optimization: the stage runs without the filters when they cannot be read)
			try {
				Connection connection(*db);
				auto &context = *connection.context;
				auto bytes = cntl->request_attachment().to_string();
				context.RunFunctionInTransaction([&]() { filters = DecodeFilters(context, bytes); });
			} catch (std::exception &) {
				filters.reset();
			}
		}
		ReleaseDatabase(db);
		shared->ReleaseStage(request->subquery_id(), request->stage(), std::move(filters));
		done->Run();
		shared->Handled();
	};
	if (!RpcWorkPool::Instance().TryOffer(release)) {
		release();
	}
}

void SubqueryHost::Stop() {
	vector<shared_ptr<Running>> subqueries;
	map<string, shared_ptr<Prepared>> dropped;
	std::thread sweeper;
	{
		lock_guard<mutex> guard(state->lock);
		state->stopping = true;
		for (auto &entry : state->running) {
			subqueries.push_back(entry.second);
		}
		dropped.swap(state->prepared);
		sweeper.swap(state->sweeper);
	}
	state->sweep_wake.notify_all();
	if (sweeper.joinable()) {
		sweeper.join();
	}
	for (auto &entry : dropped) {
		state->Release(*entry.second);
	}
	dropped.clear();
	for (auto &subquery : subqueries) {
		state->Cancel(*subquery);
	}
	{
		unique_lock<mutex> guard(state->lock);
		state->changed.notify_all();
		state->changed.wait(guard, [&]() { return state->threads == 0; });
		subqueries.clear();
		for (auto &entry : state->running) {
			subqueries.push_back(entry.second);
		}
	}
	// What is left waits for the initiator to take its rows; the server is about to stop.
	for (auto &subquery : subqueries) {
		shared_ptr<RpcChunkConsumer> consumer;
		{
			lock_guard<mutex> guard(subquery->lock);
			consumer = subquery->consumer;
		}
		state->Answer(subquery, consumer && !consumer->Done() && !subquery->unplaced);
	}
}

//! A sub-query on the node's driver threads: reads its request, takes its place, runs its plan or its stages,
//! sends what is left of its rows and its end
class SubqueryHost::Task : public DrivenTask {
public:
	Task(shared_ptr<State> state_p, shared_ptr<Running> subquery_p)
	    : state(std::move(state_p)), subquery(std::move(subquery_p)) {
	}

	Progress Step() override;

	DrivenTaskWaker waker;

private:
	enum class Phase : uint8_t { SETUP, ENTER, START, RUN_PLAN, RUN_EXCHANGE, FLUSH };
	struct Exchanged {
		mutex lock;
		bool done = false;
		ExchangeOutcome outcome;
	};

	//! Reads the request and sets up what the sub-query needs; throws when it cannot run
	void Setup();
	void Start();
	//! It ran, or could not: the place and the exchange go
	void Ended();
	//! Its rows are out as far as they get (`sent`): the end follows them, and the call is answered after it
	void Finish(bool sent);

	shared_ptr<State> state;
	shared_ptr<Running> subquery;
	Phase phase = Phase::SETUP;
	SubqueryRequest request;
	SessionSnapshot session;
	idx_t max_subqueries = 0;
	SubplanOutcome outcome;
	ExchangeOutcome exchanged;
	shared_ptr<RpcTaskSource> source;
	shared_ptr<RpcSecretSource> secrets;
	shared_ptr<RpcChunkConsumer> consumer;
	shared_ptr<ExchangeRun> exchange;
	//! The sub-query holds one of the node's places, and `stages` of its places for stages
	bool placed = false;
	idx_t stages = 0;
	int64_t queued_since = -1;
	bthread_timer_t deadline_timer = 0;
	DeadlineTimer *deadline_arg = nullptr;
	unique_ptr<SubplanRun> plan_run;
	//! Of a sub-query of one stage: how long getting its connection took
	idx_t connect_us = 0;
	shared_ptr<Exchanged> exchange_end;
	//! Whether what is left of its rows goes out before its end
	bool flushes = false;
};

void SubqueryHost::Task::Setup() {
	auto db = state->database.lock();
	if (!db) {
		throw IOException("skein: node %s stopped serving", state->node_id);
	}
	try {
		// (the node's drivers follow skein_stage_drivers)
		StageDriver::Get(*db);
		// A sub-query with an exchange was decoded and checked when it was prepared; its receiver was registered
		// then, before any producer of the scan ran
		auto taken = state->TakePrepared(subquery->subquery_id);
		if (taken && taken->exchange) {
			request = std::move(taken->request);
			session = std::move(taken->session);
			exchange = std::move(taken->exchange);
			placed = taken->holds_place;
			stages = taken->stages;
			taken->holds_place = false;
			taken->stages = 0;
		} else {
			if (taken) {
				state->Release(*taken);
			}
			request = DecodeSubquery(subquery->request_bytes);
			CheckBuild(request, state->node_id);
			session = SessionOf(request);
		}
		auto compression = WireCompression::NONE;
		Value setting;
		if (db->TryGetCurrentSetting(Identifier("skein_wire_compression"), setting) && !setting.IsNull()) {
			compression = ParseWireCompression(setting.ToString());
		}
		auto frame_bytes = NodeSetting(*db, "skein_wire_max_frame_bytes", DEFAULT_FRAME_BYTES);
		auto window_bytes = NodeSetting(*db, "skein_wire_window_bytes", DEFAULT_WINDOW_BYTES);
		max_subqueries = NodeSetting(*db, "skein_max_subqueries", 0);
		// the initiator's session decides what its workers buffer per destination
		idx_t buffer_bytes = NodeSetting(*db, "skein_exchange_buffer_bytes", 32ULL * 1024 * 1024);
		auto asked = request.settings.find("skein_exchange_buffer_bytes");
		if (asked != request.settings.end() && !asked->second.IsNull()) {
			buffer_bytes = UBigIntValue::Get(asked->second.DefaultCastAs(LogicalType::UBIGINT));
		}

		if (request.graph) {
			if (!exchange) {
				throw InvalidInputException("skein: node %s has no prepared sub-query %s: it was never prepared, was "
				                            "cancelled, or expired after %lld ms",
				                            state->node_id, subquery->subquery_id, PREPARED_TTL_MS);
			}
		}
		weak_ptr<Running> weak = subquery;
		weak_ptr<State> weak_state = state;
		auto on_failure = [weak](const string &error) {
			auto failed = weak.lock();
			if (failed) {
				Fail(*failed, error);
			}
		};
		// as when the initiator's ExecSubquery call is cancelled: it is gone
		auto on_lost = [weak, weak_state]() {
			auto gone = weak.lock();
			auto owner = weak_state.lock();
			if (gone && owner) {
				owner->Cancel(*gone);
			}
		};
		source = make_shared_ptr<RpcTaskSource>(request.reply_address, request.query_id, subquery->worker_id,
		                                        state->counters, std::move(on_failure), std::move(on_lost));
		secrets = make_shared_ptr<RpcSecretSource>(request.reply_address, request.query_id, state->counters);
		// every remote worker of the scan sends to the initiator's receiver: together they stay within its limit
		auto gather_window = SenderWindow(window_bytes, request.gather_buffer_bytes,
		                                  request.gather_buffer_bytes == 0 ? 0 : request.gather_senders);
		auto buffer =
		    make_shared_ptr<SendBuffer>(request.reply_address, ReceiverKey {request.query_id, GATHER_RECEIVER_ID},
		                                subquery->subquery_id, buffer_bytes, gather_window);
		consumer = make_shared_ptr<RpcChunkConsumer>(buffer, compression, frame_bytes, state->counters);
		if (exchange) {
			auto initiator = request.reply_address;
			auto query_id = request.query_id;
			auto worker_id = subquery->worker_id;
			exchange->SetFilterReporter(
			    [initiator, query_id, worker_id](idx_t filter, idx_t task, const string &values) {
				    SendFilterReport(initiator, query_id, worker_id, filter, task, values);
			    });
		}
		vector<std::pair<idx_t, unique_ptr<TableFilterSet>>> releases;
		auto pool = ConnectionPool::Get(*db);
		{
			lock_guard<mutex> guard(subquery->lock);
			subquery->pool = pool;
			if (exchange) {
				exchange->TakeConnections(*pool, subquery->stage_connections);
			} else {
				auto taken_at = std::chrono::steady_clock::now();
				subquery->connection = pool->Take();
				connect_us = NumericCast<idx_t>(
				    std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - taken_at)
				        .count());
			}
			subquery->source = source;
			subquery->secrets = secrets;
			subquery->consumer = consumer;
			subquery->exchange = exchange;
			releases.swap(subquery->releases);
		}
		for (auto &release : releases) {
			if (exchange) {
				exchange->Release(release.first, std::move(release.second));
			}
		}
	} catch (...) {
		ReleaseDatabase(db);
		throw;
	}
	ReleaseDatabase(db);
	if (subquery->cancelled) {
		// cancelled before there was anything to stop
		source->Cancel();
		secrets->Cancel();
		consumer->Cancel();
		if (exchange) {
			exchange->Cancel();
		}
	}
	// The initiator cancels the sub-query when its statement's time is up. One that is held up or cut off then
	// tells nobody: the sub-query stops by itself at the deadline it was given.
	if (request.deadline_us > 0) {
		if (Timestamp::GetCurrentTimestamp().value >= request.deadline_us) {
			throw IOException("skein: the deadline of the sub-query had passed when node %s got it: the statement's "
			                  "time (skein_query_timeout_ms) was up, or the clocks of the nodes differ by more than "
			                  "half a minute",
			                  state->node_id);
		}
		weak_ptr<Running> weak = subquery;
		weak_ptr<State> weak_state = state;
		auto timer = new DeadlineTimer();
		timer->stop = [weak, weak_state]() {
			auto late = weak.lock();
			auto owner = weak_state.lock();
			if (late && owner && !late->answered) {
				late->expired = true;
				owner->Cancel(*late);
			}
		};
		if (bthread_timer_add(&deadline_timer, butil::microseconds_to_timespec(request.deadline_us), DeadlinePassed,
		                      timer) == 0) {
			deadline_arg = timer;
		} else {
			delete timer;
		}
	}
}

void SubqueryHost::Task::Start() {
	if (exchange) {
		exchange_end = make_shared_ptr<Exchanged>();
		auto end = exchange_end;
		auto wake = waker;
		exchange->Start(subquery->stage_connections, session, source, secrets, consumer,
		                [end, wake](ExchangeOutcome ended) {
			                {
				                lock_guard<mutex> guard(end->lock);
				                end->outcome = std::move(ended);
				                end->done = true;
			                }
			                wake.Wake();
		                });
		phase = Phase::RUN_EXCHANGE;
		return;
	}
	plan_run = StartSubplan(*subquery->connection, state->node_id, session, request.plan, request.output_types, source,
	                        secrets, consumer, {}, !request.output_order.empty());
	phase = Phase::RUN_PLAN;
}

void SubqueryHost::Task::Ended() {
	if (placed) {
		placed = false;
		state->Leave(stages);
		stages = 0;
	}
	{
		lock_guard<mutex> guard(subquery->lock);
		subquery->exchange.reset();
	}
	exchange.reset();
	// (a timer that has not run is taken back with what it was handed; one that runs or has run frees it itself)
	if (deadline_arg && bthread_timer_del(deadline_timer) == 0) {
		delete deadline_arg;
	}
	deadline_arg = nullptr;
	state->counters->scan_idle_us += outcome.scan_idle_us;
	string failure;
	{
		lock_guard<mutex> guard(subquery->lock);
		failure = subquery->failure;
	}
	// (the rows that are left go out before the sub-query counts as ended)
	flushes = !subquery->cancelled && failure.empty() && outcome.ok;
}

void SubqueryHost::Task::Finish(bool sent) {
	subquery->sent = sent;
	subquery->outcome = outcome;
	subquery->exchanged = exchanged;
	// The end the receiver gets after the rows; the initiator goes by the answer to ExecSubquery
	WorkerEvent end;
	end.node_id = subquery->worker_id;
	end.kind = WorkerEventKind::END_OF_STREAM;
	if (!outcome.ok) {
		end.kind = WorkerEventKind::EXCEPTION;
		end.exception_type = outcome.exception_type;
		end.message = outcome.message;
	}
	if (consumer) {
		// answered once every batch is: the initiator has all the rows when it learns of the end
		auto owner = state;
		auto answered = subquery;
		consumer->Finish(std::move(end), [owner, answered]() { owner->Answer(answered); });
	} else {
		state->Answer(subquery);
	}
	{
		lock_guard<mutex> guard(state->lock);
		state->threads--;
	}
	state->changed.notify_all();
}

void SubqueryHost::Launch(shared_ptr<State> state, shared_ptr<Running> subquery) {
	auto task = make_shared_ptr<Task>(state, subquery);
	task->waker = DrivenTaskWaker(state->driver, task);
	{
		lock_guard<mutex> lock(subquery->lock);
		subquery->waker = task->waker;
	}
	state->driver->Submit(std::move(task));
}

DrivenTask::Progress SubqueryHost::Task::Step() {
	while (true) {
		switch (phase) {
		case Phase::SETUP:
			try {
				Setup();
				// A sub-query that is cancelled while it waits for its turn never runs. A shuffled one has the place
				// it was prepared with.
				phase = exchange ? Phase::START : Phase::ENTER;
			} catch (std::exception &ex) {
				ErrorData error(ex);
				outcome = FailedOutcome(EnumUtil::ToString(error.Type()), error.RawMessage());
				Ended();
				phase = Phase::FLUSH;
			}
			break;
		case Phase::ENTER:
			switch (state->Enter(*subquery, max_subqueries, waker, queued_since)) {
			case State::Entry::WAITING:
				return Progress::WAITING;
			case State::Entry::REFUSED:
				// (it read nothing: its end is not the end of its rows)
				outcome = FailedOutcome("INTERRUPT", "Interrupted!");
				subquery->unplaced = true;
				Ended();
				phase = Phase::FLUSH;
				break;
			case State::Entry::PLACED:
				placed = true;
				phase = Phase::START;
				break;
			}
			break;
		case Phase::START:
			if (!placed) {
				Ended();
				phase = Phase::FLUSH;
				break;
			}
			Start();
			break;
		case Phase::RUN_PLAN: {
			auto poll = PollSubplan(*plan_run, outcome);
			if (poll == SubplanPoll::RUNNING) {
				return Progress::POLL;
			}
			if (poll == SubplanPoll::PROGRESSED) {
				return Progress::BUSY;
			}
			plan_run.reset();
			outcome.start.connect_us = connect_us;
			Ended();
			phase = Phase::FLUSH;
			break;
		}
		case Phase::RUN_EXCHANGE: {
			{
				lock_guard<mutex> guard(exchange_end->lock);
				if (!exchange_end->done) {
					return Progress::WAITING;
				}
				exchanged = std::move(exchange_end->outcome);
			}
			exchange_end.reset();
			outcome = exchanged.outcome;
			for (auto &stage : exchanged.stages) {
				state->counters->exchange_rows_out += NumericCast<int64_t>(stage.rows_out);
				state->counters->exchange_rows_in += NumericCast<int64_t>(stage.rows_in);
			}
			Ended();
			phase = Phase::FLUSH;
			break;
		}
		case Phase::FLUSH: {
			bool sent = true;
			if (flushes) {
				auto flushed = consumer->TryFlush(waker.Interrupt());
				if (flushed == ChunkOffer::BLOCKED) {
					return Progress::WAITING;
				}
				sent = flushed == ChunkOffer::ACCEPTED;
			}
			Finish(sent);
			return Progress::DONE;
		}
		}
	}
}

} // namespace skein
