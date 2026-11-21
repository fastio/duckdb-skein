#include "skein/exec/rpc_worker.hpp"

#include "skein/contracts/contracts.hpp"
#include "skein/exec/exchange.hpp"
#include "skein/exec/send_buffer.hpp"
#include "skein/exec/subplan.hpp"
#include "skein/rpc/protocol.hpp"
#include "skein/rpc/rpc_channels.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/vector/constant_vector.hpp"
#include "duckdb/common/vector/dictionary_vector.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/parallel/interrupt.hpp"

#include "skein_rpc.pb.h"

#include <brpc/closure_guard.h>
#include <brpc/controller.h>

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
		channel = ChannelCache::Get(initiator);
	} catch (std::exception &ex) {
		on_failure(ErrorData(ex).RawMessage());
		done(Exhausted());
		return;
	}
	auto call = new SplitsCall();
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
		if (answered.cntl.Failed()) {
			if (!was_cancelled && lost) {
				lost();
			} else if (!was_cancelled) {
				failure(CallError(answered.cntl, address));
			}
			done(Exhausted());
			return;
		}
		if (answered.response.has_error()) {
			failure(answered.response.error());
			done(Exhausted());
			return;
		}
		TaskSourceResult result;
		try {
			result.splits = DecodeSplits(answered.cntl.response_attachment().to_string());
		} catch (std::exception &ex) {
			failure("skein: the splits from the initiator cannot be read: " + ErrorData(ex).RawMessage());
			done(Exhausted());
			return;
		}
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
}

void RpcTaskSource::SplitRead(const string &scan_id, idx_t rows, idx_t bytes) {
	auto call = make_uniq<ProgressCall>();
	{
		lock_guard<mutex> guard(lock);
		auto &read = reads[scan_id];
		read.splits++;
		read.rows += rows;
		read.bytes += bytes;
		auto now = NowUs();
		if (cancelled || now - read.sent_us < PROGRESS_INTERVAL_US) {
			return;
		}
		read.sent_us = now;
		Fill(*call->request.mutable_read(), scan_id, read);
	}
	shared_ptr<brpc::Channel> channel;
	try {
		channel = ChannelCache::Get(initiator);
	} catch (std::exception &) {
		// the totals go with the answer to the sub-query as well
		return;
	}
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
	auto channel = ChannelCache::Get(initiator);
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

//! The chunk itself, for a batch that is encoded during the call. DuckDB serializes a dictionary vector by
//! remapping its whole dictionary, per chunk: a Parquet dictionary that spans a row group costs far more than the
//! rows of the chunk, so such a column is sent flat. Flattening the view leaves `chunk` as it is.
unique_ptr<DataChunk> View(DataChunk &chunk) {
	auto view = make_uniq<DataChunk>();
	view->InitializeEmpty(chunk.GetTypes());
	view->Reference(chunk);
	for (auto &column : view->data) {
		if (column.GetVectorType() != VectorType::DICTIONARY_VECTOR) {
			continue;
		}
		auto dictionary_size = DictionaryVector::DictionarySize(column);
		if (dictionary_size.IsValid() && dictionary_size.GetIndex() > chunk.size()) {
			column.Flatten();
		}
	}
	return view;
}

//! A copy that outlives the call. Constant columns stay constant, everything else becomes flat.
unique_ptr<DataChunk> Copy(DataChunk &chunk) {
	auto count = chunk.size();
	auto copy = make_uniq<DataChunk>();
	copy->Initialize(Allocator::DefaultAllocator(), chunk.GetTypes(), count);
	for (idx_t i = 0; i < chunk.ColumnCount(); i++) {
		if (chunk.data[i].GetVectorType() == VectorType::CONSTANT_VECTOR) {
			ConstantVector::Reference(copy->data[i], chunk.data[i].GetValue(0), count_t(count));
		} else {
			VectorOperations::Copy(chunk.data[i], copy->data[i], count, 0, 0);
		}
	}
	copy->SetChildCardinality(count);
	return copy;
}

//! Before the first batch was encoded: a guess from the types
idx_t EstimateRowBytes(DataChunk &chunk) {
	idx_t bytes = 0;
	for (auto &type : chunk.GetTypes()) {
		bytes += TypeIsConstantSize(type.InternalType()) ? GetTypeIdSize(type.InternalType()) : 32;
	}
	return MaxValue<idx_t>(bytes, 1);
}

} // namespace

RpcChunkConsumer::RpcChunkConsumer(shared_ptr<SendBuffer> buffer_p, WireCompression compression_p, idx_t frame_bytes_p,
                                   shared_ptr<ServerCounters> counters_p)
    : buffer(std::move(buffer_p)), compression(compression_p), frame_bytes(frame_bytes_p),
      counters(std::move(counters_p)), chooser(compression_p) {
}

void RpcChunkConsumer::Seal() {
	if (pending.empty()) {
		return;
	}
	vector<unique_ptr<DataChunk>> chunks;
	chunks.swap(pending);
	pending_rows = 0;
	Ready entry;
	entry.chunks = chunks.size();
	entry.batch = EncodeBatch(chunks, chooser.Compress());
	if (entry.batch.rows > 0) {
		row_bytes = MaxValue<idx_t>(entry.batch.raw_bytes / entry.batch.rows, 1);
	}
	ready.push_back(std::move(entry));
}

ChunkOffer RpcChunkConsumer::SendReady(const InterruptState &interrupt) {
	while (true) {
		Ready entry;
		{
			lock_guard<mutex> guard(lock);
			if (ready.empty()) {
				return ChunkOffer::ACCEPTED;
			}
			entry = std::move(ready.front());
			ready.pop_front();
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
		return offered;
	}
}

ChunkOffer RpcChunkConsumer::Offer(DataChunk &chunk, const InterruptState &interrupt) {
	if (cancelled) {
		return ChunkOffer::STOP;
	}
	if (chunk.size() > 0 && frame_bytes > 0) {
		// A batch that this chunk would fill is sealed without it: should the buffer be full, the chunk is offered
		// again, and must not be in a batch already.
		lock_guard<mutex> guard(lock);
		if (row_bytes == 0) {
			row_bytes = EstimateRowBytes(chunk);
		}
		if (!pending.empty() &&
		    ((pending_rows + chunk.size()) * row_bytes > frame_bytes || NowUs() - pending_since >= MAX_PENDING_US)) {
			Seal();
		}
	}
	auto sent = SendReady(interrupt);
	if (sent != ChunkOffer::ACCEPTED || chunk.size() == 0) {
		return sent;
	}
	if (frame_bytes == 0) {
		vector<unique_ptr<DataChunk>> chunks;
		chunks.push_back(View(chunk));
		Ready entry;
		entry.chunks = 1;
		entry.batch = EncodeBatch(chunks, chooser.Compress());
		lock_guard<mutex> guard(lock);
		ready.push_back(std::move(entry));
	} else {
		auto copy = Copy(chunk);
		lock_guard<mutex> guard(lock);
		if (pending.empty()) {
			pending_since = NowUs();
		}
		pending_rows += chunk.size();
		pending.push_back(std::move(copy));
		if (pending_rows * row_bytes >= frame_bytes) {
			Seal();
		}
	}
	rows += chunk.size();
	return ChunkOffer::ACCEPTED;
}

void RpcChunkConsumer::Take(unique_ptr<DataChunk> chunk) {
	if (!chunk || chunk->size() == 0) {
		return;
	}
	auto count = chunk->size();
	if (frame_bytes == 0) {
		vector<unique_ptr<DataChunk>> chunks;
		chunks.push_back(std::move(chunk));
		Ready entry;
		entry.chunks = 1;
		entry.batch = EncodeBatch(chunks, chooser.Compress());
		lock_guard<mutex> guard(lock);
		ready.push_back(std::move(entry));
	} else {
		lock_guard<mutex> guard(lock);
		if (row_bytes == 0) {
			row_bytes = EstimateRowBytes(*chunk);
		}
		if (!pending.empty() && (pending_rows + count) * row_bytes > frame_bytes) {
			Seal();
		}
		if (pending.empty()) {
			pending_since = NowUs();
		}
		pending_rows += count;
		pending.push_back(std::move(chunk));
		if (pending_rows * row_bytes >= frame_bytes) {
			Seal();
		}
	}
	rows += count;
}

ChunkOffer RpcChunkConsumer::Send(const InterruptState &interrupt) {
	if (cancelled) {
		return ChunkOffer::STOP;
	}
	return SendReady(interrupt);
}

bool RpcChunkConsumer::Flush() {
	{
		lock_guard<mutex> guard(lock);
		Seal();
	}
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
		// The sub-query's own thread, after its plan ran: the receiver's late answers hold it here, as a slow
		// reader held it in a socket write before.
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
	unique_ptr<Connection> connection;
	unique_ptr<Connection> producer_connection;
	shared_ptr<RpcTaskSource> source;
	shared_ptr<RpcSecretSource> secrets;
	shared_ptr<RpcChunkConsumer> consumer;
	shared_ptr<ExchangeRun> exchange;
	//! Why a split request failed; the sub-query fails with it
	string failure;

	//! How it ran, kept for its answer
	SubplanOutcome outcome;
	ExchangeOutcome exchanged;
	//! Its rows went to the initiator's receiver (when it ran to its end)
	bool sent = true;
};

struct SubqueryHost::Prepared {
	shared_ptr<ExchangeRun> exchange;
	int64_t expires_us = 0;
};

struct SubqueryHost::State {
	State(DatabaseInstance &db, string node_id_p, shared_ptr<ServerCounters> counters_p)
	    : database(db.shared_from_this()), node_id(std::move(node_id_p)), counters(std::move(counters_p)) {
	}

	//! Not owned: the host is part of the database, which it must not keep open
	weak_ptr<DatabaseInstance> database;
	const string node_id;
	shared_ptr<ServerCounters> counters;

	mutex lock;
	std::condition_variable changed;
	bool stopping = false;
	//! The sub-queries whose ExecSubquery is not answered yet
	map<string, shared_ptr<Running>> running;
	//! Threads of sub-queries that have not ended
	idx_t threads = 0;
	//! Sub-queries that hold one of skein_max_subqueries places
	idx_t places_taken = 0;
	//! Prepared sub-queries by id; the sweeper drops those that expire
	map<string, shared_ptr<Prepared>> prepared;
	int64_t prepared_ttl_us = PREPARED_TTL_MS * 1000;
	std::thread sweeper;
	std::condition_variable sweep_wake;

	void Cancel(Running &subquery);
	//! On the sweeper thread until Stop
	void Sweep();
	//! The prepared sub-query, which is no longer kept; null when there is none
	shared_ptr<ExchangeRun> TakePrepared(const string &subquery_id);
	//! Takes a place, waiting for one unless `wait` is false; false when the sub-query was cancelled first
	bool Enter(Running &subquery, idx_t limit, bool wait);
	void Leave();
	//! Answers ExecSubquery once: how the sub-query ended, as it stands now that its rows are answered.
	//! `undelivered`: the node stops serving before they were.
	void Answer(const shared_ptr<Running> &subquery, bool undelivered = false);
	void Conclude(Running &subquery, bool undelivered);
};

namespace {

//! Lets an object that may hold the last reference to the database go on a thread of its own: closing the
//! database stops this node's host, which waits for the sub-query threads
template <class T>
void ReleaseAside(unique_ptr<T> object) {
	if (object) {
		std::thread([held = std::move(object)]() mutable { held.reset(); }).detach();
	}
}

void ReleaseDatabase(shared_ptr<DatabaseInstance> &db) {
	if (db) {
		std::thread([held = std::move(db)]() mutable { held.reset(); }).detach();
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
	return SessionSnapshot {request.settings, request.extensions, request.secrets, request.test_expire_secrets};
}

} // namespace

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
			expired.clear();
			guard.lock();
			continue;
		}
		sweep_wake.wait_until(guard, std::chrono::steady_clock::time_point(std::chrono::microseconds(next)));
	}
}

shared_ptr<ExchangeRun> SubqueryHost::State::TakePrepared(const string &subquery_id) {
	lock_guard<mutex> guard(lock);
	auto entry = prepared.find(subquery_id);
	if (entry == prepared.end()) {
		return nullptr;
	}
	auto exchange = std::move(entry->second->exchange);
	prepared.erase(entry);
	return exchange;
}

void SubqueryHost::Fail(Running &subquery, const string &error) {
	shared_ptr<ExchangeRun> exchange;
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
	}
	if (exchange) {
		exchange->Cancel();
	}
}

void SubqueryHost::State::Cancel(Running &subquery) {
	if (subquery.answered || subquery.cancelled.exchange(true)) {
		return;
	}
	subquery.cancel_time = NowUs();
	shared_ptr<RpcTaskSource> source;
	shared_ptr<RpcSecretSource> secrets;
	shared_ptr<RpcChunkConsumer> consumer;
	shared_ptr<ExchangeRun> exchange;
	{
		lock_guard<mutex> guard(subquery.lock);
		source = subquery.source;
		secrets = subquery.secrets;
		consumer = subquery.consumer;
		exchange = subquery.exchange;
		if (subquery.connection) {
			subquery.connection->Interrupt();
		}
		if (subquery.producer_connection) {
			subquery.producer_connection->Interrupt();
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
	// a sub-query that waits for a place leaves the queue
	{ lock_guard<mutex> guard(lock); }
	changed.notify_all();
}

bool SubqueryHost::State::Enter(Running &subquery, idx_t limit, bool wait) {
	unique_lock<mutex> guard(lock);
	if (wait && limit > 0 && places_taken >= limit) {
		auto since = NowUs();
		counters->queued++;
		counters->queued_total++;
		changed.wait(guard, [&]() { return places_taken < limit || subquery.cancelled || stopping; });
		counters->queued--;
		counters->queue_wait_us += NowUs() - since;
		if (subquery.cancelled || stopping) {
			return false;
		}
	}
	places_taken++;
	return true;
}

void SubqueryHost::State::Leave() {
	{
		lock_guard<mutex> guard(lock);
		places_taken--;
	}
	changed.notify_all();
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
	const bool refused = consumer && (consumer->Closed() || !consumer->Error().empty());
	if (undelivered) {
		counters->failed++;
		response.set_error_type(EnumUtil::ToString(ExceptionType::IO));
		response.set_error("skein: node " + node_id + " stopped serving before its rows reached the initiator");
	} else if (subquery.cancelled || refused) {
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
	} else if (!subquery.sent) {
		counters->failed++;
		response.set_error_type(EnumUtil::ToString(ExceptionType::IO));
		response.set_error("skein: the rows of the sub-query did not reach the initiator: " +
		                   (consumer ? consumer->Error() : string()));
	} else if (outcome.ok) {
		counters->completed++;
		response.set_rows(consumer ? consumer->rows.load() : 0);
		response.set_exchange_rows_out(subquery.exchanged.rows_out);
		response.set_exchange_rows_in(subquery.exchanged.rows_in);
		if (source) {
			source->Reads(response);
		}
	} else {
		counters->failed++;
		response.set_error_type(outcome.exception_type);
		response.set_error(outcome.message);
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
	unique_ptr<Connection> connection;
	unique_ptr<Connection> producer_connection;
	{
		lock_guard<mutex> guard(subquery->lock);
		connection = std::move(subquery->connection);
		producer_connection = std::move(subquery->producer_connection);
	}
	// brpc runs the call's cancel callback right here, on this thread: no lock is held
	subquery->done->Run();
	// The database stays open until the rows have reached the initiator: closing it while they are on their way
	// would fail the sub-query.
	ReleaseAside(std::move(connection));
	ReleaseAside(std::move(producer_connection));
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
		if (!state->running.emplace(subquery->subquery_id, subquery).second) {
			cntl->SetFailed(EINVAL, "skein: node %s runs sub-query %s already", state->node_id.c_str(),
			                subquery->subquery_id.c_str());
			return;
		}
		state->threads++;
		state->counters->running++;
	}
	guard.release();
	// The initiator went away: nobody wants the result (brpc also runs this when the call is answered)
	auto on_cancel = new CancelledByCaller();
	auto shared = state;
	on_cancel->callback = [shared, subquery]() {
		shared->Cancel(*subquery);
	};
	cntl->NotifyOnCancel(on_cancel);
	std::thread([shared, subquery]() { Run(shared, subquery); }).detach();
}

void SubqueryHost::Prepare(brpc::Controller *cntl, const rpc::PrepareRequest *request, rpc::PrepareResponse *response) {
	cntl->set_response_checksum_type(brpc::CHECKSUM_TYPE_CRC32C);
	auto db = state->database.lock();
	try {
		if (!db) {
			throw IOException("skein: node %s stopped serving", state->node_id);
		}
		auto decoded = DecodeSubquery(cntl->request_attachment().to_string());
		CheckBuild(decoded, state->node_id);
		if (!decoded.exchange) {
			throw InvalidInputException("skein: sub-query %s has no exchange to prepare", request->subquery_id());
		}
		auto session = SessionOf(decoded);
		auto entry = make_shared_ptr<Prepared>();
		// registers the receiver of its bucket: once every worker has, the producers may push to it
		entry->exchange =
		    make_shared_ptr<ExchangeRun>(*db, std::move(*decoded.exchange), session, nullptr, state->counters);
		{
			lock_guard<mutex> guard(state->lock);
			if (state->stopping) {
				throw IOException("skein: node %s stopped serving", state->node_id);
			}
			entry->expires_us = NowUs() + state->prepared_ttl_us;
			if (state->running.count(request->subquery_id()) ||
			    !state->prepared.emplace(request->subquery_id(), entry).second) {
				throw InvalidInputException("skein: node %s has sub-query %s already", state->node_id,
				                            request->subquery_id());
			}
			if (!state->sweeper.joinable()) {
				auto owner = state.get();
				state->sweeper = std::thread([owner]() { owner->Sweep(); });
			}
		}
		state->sweep_wake.notify_all();
	} catch (std::exception &ex) {
		ErrorData error(ex);
		response->set_error_type(EnumUtil::ToString(error.Type()));
		response->set_error(error.RawMessage());
	}
	ReleaseDatabase(db);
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

void SubqueryHost::Cancel(const string &subquery_id) {
	shared_ptr<Running> subquery;
	shared_ptr<ExchangeRun> dropped = state->TakePrepared(subquery_id);
	{
		lock_guard<mutex> guard(state->lock);
		auto entry = state->running.find(subquery_id);
		if (entry != state->running.end()) {
			subquery = entry->second;
		}
	}
	// (a prepared one closes its receiver as it goes)
	dropped.reset();
	if (subquery) {
		state->Cancel(*subquery);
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
		state->Answer(subquery, consumer && !consumer->Done());
	}
}

void SubqueryHost::Run(shared_ptr<State> state, shared_ptr<Running> subquery) {
	auto &counters = *state->counters;
	SubplanOutcome outcome;
	ExchangeOutcome exchanged;
	shared_ptr<RpcTaskSource> source;
	shared_ptr<RpcChunkConsumer> consumer;
	auto db = state->database.lock();
	try {
		if (!db) {
			throw IOException("skein: node %s stopped serving", state->node_id);
		}
		auto request = DecodeSubquery(subquery->request_bytes);
		CheckBuild(request, state->node_id);
		auto session = SessionOf(request);
		auto compression = WireCompression::NONE;
		Value setting;
		if (db->TryGetCurrentSetting(Identifier("skein_wire_compression"), setting) && !setting.IsNull()) {
			compression = ParseWireCompression(setting.ToString());
		}
		auto frame_bytes = NodeSetting(*db, "skein_wire_max_frame_bytes", DEFAULT_FRAME_BYTES);
		auto max_subqueries = NodeSetting(*db, "skein_max_subqueries", 0);
		// the initiator's session decides what its workers buffer per destination
		idx_t buffer_bytes = NodeSetting(*db, "skein_exchange_buffer_bytes", 32ULL * 1024 * 1024);
		auto asked = request.settings.find("skein_exchange_buffer_bytes");
		if (asked != request.settings.end() && !asked->second.IsNull()) {
			buffer_bytes = UBigIntValue::Get(asked->second.DefaultCastAs(LogicalType::UBIGINT));
		}

		shared_ptr<ExchangeRun> exchange;
		if (request.exchange) {
			// its receiver was registered when it was prepared, before any producer of the scan ran
			exchange = state->TakePrepared(subquery->subquery_id);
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
		auto secrets = make_shared_ptr<RpcSecretSource>(request.reply_address, request.query_id, state->counters);
		auto buffer =
		    make_shared_ptr<SendBuffer>(request.reply_address, ReceiverKey {request.query_id, GATHER_RECEIVER_ID},
		                                subquery->subquery_id, buffer_bytes);
		consumer = make_shared_ptr<RpcChunkConsumer>(buffer, compression, frame_bytes, state->counters);
		{
			lock_guard<mutex> guard(subquery->lock);
			subquery->connection = make_uniq<Connection>(*db);
			if (exchange) {
				subquery->producer_connection = make_uniq<Connection>(*db);
			}
			subquery->source = source;
			subquery->secrets = secrets;
			subquery->consumer = consumer;
			subquery->exchange = exchange;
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
		// A sub-query that is cancelled while it waits for its turn never runs. A shuffled one does not wait: its
		// producing stage is read by the other workers of its scan, and two such scans whose sub-queries each hold
		// a place on one node and wait for one on the other would wait forever.
		if (state->Enter(*subquery, max_subqueries, !exchange)) {
			if (exchange) {
				exchanged = exchange->Run(*subquery->producer_connection, *subquery->connection, session, request.plan,
				                          request.output_types, source, secrets, consumer);
				outcome = exchanged.outcome;
				counters.exchange_rows_out += NumericCast<int64_t>(exchanged.rows_out);
				counters.exchange_rows_in += NumericCast<int64_t>(exchanged.rows_in);
			} else {
				outcome = RunSubplan(*subquery->connection, state->node_id, session, request.plan, request.output_types,
				                     source, secrets, consumer);
			}
			state->Leave();
		}
		{
			// (its readers are joined here, on this thread)
			lock_guard<mutex> guard(subquery->lock);
			subquery->exchange.reset();
		}
		exchange.reset();
	} catch (std::exception &ex) {
		ErrorData error(ex);
		outcome = FailedOutcome(EnumUtil::ToString(error.Type()), error.RawMessage());
	}
	ReleaseDatabase(db);
	counters.scan_idle_us += outcome.scan_idle_us;

	string failure;
	{
		lock_guard<mutex> guard(subquery->lock);
		failure = subquery->failure;
	}
	// (the rows that are left go out before the sub-query counts as ended)
	subquery->sent = subquery->cancelled || !failure.empty() || !outcome.ok || consumer->Flush();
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
		consumer->Finish(std::move(end), [state, subquery]() { state->Answer(subquery); });
	} else {
		state->Answer(subquery);
	}
	{
		lock_guard<mutex> guard(state->lock);
		state->threads--;
	}
	state->changed.notify_all();
}

} // namespace skein
