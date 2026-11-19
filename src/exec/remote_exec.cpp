#include "skein/exec/remote_exec.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/vector/constant_vector.hpp"
#include "duckdb/common/vector/dictionary_vector.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"

#include "skein/contracts/contracts.hpp"
#include "skein/exec/exchange.hpp"
#include "skein/exec/subplan.hpp"
#include "skein/wire/link.hpp"

#include <chrono>
#include <condition_variable>

namespace skein {

using namespace duckdb;

static int64_t NowUs() {
	return std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now().time_since_epoch())
	    .count();
}

vector<std::pair<string, int64_t>> ServerCounters::Snapshot() const {
	return {{"running", running},
	        {"completed", completed},
	        {"failed", failed},
	        {"cancelled", cancelled},
	        {"queued", queued},
	        {"queued_total", queued_total},
	        {"queue_wait_us", queue_wait_us},
	        {"max_cancel_us", max_cancel_us},
	        {"task_requests", task_requests},
	        {"task_wait_us", task_wait_us},
	        {"max_task_wait_us", max_task_wait_us},
	        {"scan_idle_us", scan_idle_us},
	        {"secret_renewals", secret_renewals},
	        {"data_frames", data_frames},
	        {"data_chunks", data_chunks},
	        {"data_compressed_frames", data_compressed_frames},
	        {"data_raw_bytes", data_raw_bytes},
	        {"data_wire_bytes", data_wire_bytes},
	        {"data_serialize_us", data_serialize_ns / 1000},
	        {"data_checksum_us", data_checksum_ns / 1000},
	        {"data_compress_us", data_compress_ns / 1000},
	        {"data_wait_us", data_wait_ns / 1000},
	        {"data_send_us", data_send_ns / 1000},
	        {"connections", connections},
	        {"exchange_open", exchange_open},
	        {"exchange_rows_out", exchange_rows_out},
	        {"exchange_rows_in", exchange_rows_in}};
}

vector<string> ServerCounters::Names() {
	vector<string> names;
	for (auto &counter : ServerCounters().Snapshot()) {
		names.push_back(counter.first);
	}
	return names;
}

WireCompression ParseWireCompression(const string &value) {
	auto name = StringUtil::Lower(value);
	if (name == "auto") {
		return WireCompression::AUTO;
	}
	if (name == "lz4") {
		return WireCompression::LZ4;
	}
	if (name == "none") {
		return WireCompression::NONE;
	}
	throw InvalidInputException("skein_wire_compression must be auto, lz4 or none, not '%s'", value);
}

static mutex test_version_lock;
static string test_version;

void SetTestSkeinVersion(const string &version) {
	lock_guard<mutex> guard(test_version_lock);
	test_version = version;
}

HelloFrame LocalHello(const string &node_id) {
	HelloFrame hello;
	hello.protocol_version = SKEIN_PROTOCOL_VERSION;
	hello.duckdb_version = DuckDB::LibraryVersion();
	hello.duckdb_source_id = DuckDB::SourceID();
	hello.skein_version = SKEIN_VERSION;
	{
		lock_guard<mutex> guard(test_version_lock);
		if (!test_version.empty()) {
			hello.skein_version = test_version;
		}
	}
	hello.node_id = node_id;
	return hello;
}

string HelloMismatch(const HelloFrame &peer) {
	auto mine = LocalHello("");
	if (peer.protocol_version != mine.protocol_version) {
		return "it speaks protocol version " + std::to_string(peer.protocol_version) + ", this node " +
		       std::to_string(mine.protocol_version);
	}
	// Sub-plans are serialized DuckDB plans: they are only valid between identical builds.
	if (peer.duckdb_source_id != mine.duckdb_source_id || peer.duckdb_version != mine.duckdb_version) {
		return "it is built on DuckDB " + peer.duckdb_version + " (" + peer.duckdb_source_id + "), this node on " +
		       mine.duckdb_version + " (" + mine.duckdb_source_id + ")";
	}
	if (peer.skein_version != mine.skein_version) {
		return "it runs skein " + peer.skein_version + ", this node " + mine.skein_version;
	}
	return string();
}

namespace {

//! The splits of a sub-query, asked from the initiator over the sub-query's connection. A request is one frame;
//! the answer arrives on the thread that reads the connection.
class LinkTaskSource : public TaskSource {
public:
	LinkTaskSource(Link &link_p, ServerCounters &counters_p) : link(link_p), counters(counters_p) {
	}

	TaskSourceResult Request(const string &scan_id, idx_t count) override {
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

	void RequestAsync(const string &scan_id, idx_t count, TaskCallback done) override {
		TaskRequestFrame request;
		request.scan_id = scan_id;
		request.count = count;
		{
			lock_guard<mutex> guard(lock);
			if (!cancelled) {
				request.request_id = next_request++;
				pending[request.request_id] = Pending {std::move(done), NowUs()};
			}
		}
		if (request.request_id == 0) {
			done(Exhausted());
			return;
		}
		if (!link.Write(FrameType::TASK_REQUEST, request)) {
			Cancel();
		}
	}

	void OnResponse(TaskResponseFrame response) {
		Pending request;
		{
			lock_guard<mutex> guard(lock);
			auto entry = pending.find(response.request_id);
			if (entry == pending.end()) {
				return;
			}
			request = std::move(entry->second);
			pending.erase(entry);
		}
		auto waited = NowUs() - request.sent;
		counters.task_requests++;
		counters.task_wait_us += waited;
		auto longest = counters.max_task_wait_us.load();
		while (waited > longest && !counters.max_task_wait_us.compare_exchange_weak(longest, waited)) {
		}
		TaskSourceResult result;
		result.splits = std::move(response.splits);
		result.exhausted = response.exhausted;
		request.done(std::move(result));
	}

	void SplitRead(const string &scan_id, idx_t rows, idx_t bytes) override {
		ProgressFrame progress;
		{
			lock_guard<mutex> guard(lock);
			auto &read = reads[scan_id];
			read.splits++;
			read.rows += rows;
			read.bytes += bytes;
			auto now = NowUs();
			if (now - read.sent_us < PROGRESS_INTERVAL_US) {
				read.unsent = true;
				return;
			}
			read.sent_us = now;
			read.unsent = false;
			progress = read.Frame(scan_id);
		}
		// (frames written by two threads can arrive in either order: the initiator keeps the larger totals)
		link.Write(FrameType::PROGRESS, progress);
	}

	//! Sends what was read and not reported yet; before the last frame of the sub-query
	void FlushProgress() {
		vector<ProgressFrame> frames;
		{
			lock_guard<mutex> guard(lock);
			for (auto &entry : reads) {
				if (entry.second.unsent) {
					entry.second.unsent = false;
					frames.push_back(entry.second.Frame(entry.first));
				}
			}
		}
		for (auto &frame : frames) {
			link.Write(FrameType::PROGRESS, frame);
		}
	}

	//! No more splits: pending and later requests end the scan
	void Cancel() {
		map<uint64_t, Pending> unanswered;
		{
			lock_guard<mutex> guard(lock);
			cancelled = true;
			unanswered.swap(pending);
		}
		for (auto &entry : unanswered) {
			entry.second.done(Exhausted());
		}
	}

private:
	//! A scan's totals are sent at most this often while it runs
	static constexpr int64_t PROGRESS_INTERVAL_US = 100000;

	struct Pending {
		TaskCallback done;
		int64_t sent = 0;
	};

	//! What the sub-query read of one scan
	struct ScanRead {
		idx_t splits = 0;
		idx_t rows = 0;
		idx_t bytes = 0;
		int64_t sent_us = 0;
		//! Read since the last frame
		bool unsent = false;

		ProgressFrame Frame(const string &scan_id) const {
			return ProgressFrame {splits, rows, bytes, scan_id};
		}
	};

	static TaskSourceResult Exhausted() {
		TaskSourceResult result;
		result.exhausted = true;
		return result;
	}

	Link &link;
	ServerCounters &counters;
	mutex lock;
	//! Request ids start at 1
	uint64_t next_request = 1;
	map<uint64_t, Pending> pending;
	bool cancelled = false;
	map<string, ScanRead> reads;
};

//! Replaces a secret storage refused by asking the initiator over the sub-query's connection. Called on the
//! thread whose request was refused; the answer arrives on the thread that reads the connection.
class LinkSecretSource : public SecretSource {
public:
	LinkSecretSource(Link &link_p, ServerCounters &counters_p) : link(link_p), counters(counters_p) {
	}

	SecretDesc Renew(const string &type, const string &name, const string &fingerprint) override {
		auto answer = make_shared_ptr<Answer>();
		SecretRequestFrame request;
		request.type = type;
		request.name = name;
		request.fingerprint = fingerprint;
		{
			lock_guard<mutex> guard(lock);
			if (!cancelled) {
				request.request_id = next_request++;
				pending[request.request_id] = answer;
			}
		}
		if (request.request_id == 0 || !link.Write(FrameType::SECRET_REQUEST, request)) {
			Cancel();
			throw IOException("skein: the initiator is gone, the %s secret \"%s\" cannot be renewed", type, name);
		}
		unique_lock<mutex> guard(answer->lock);
		answer->ready.wait(guard, [&]() { return answer->done; });
		if (!answer->response.error.empty()) {
			throw IOException("skein: the initiator could not renew the %s secret \"%s\": %s", type, name,
			                  answer->response.error);
		}
		if (answer->response.secrets.empty()) {
			throw IOException("skein: the sub-query was cancelled while the %s secret \"%s\" was renewed", type, name);
		}
		counters.secret_renewals++;
		return std::move(answer->response.secrets[0]);
	}

	void OnResponse(SecretResponseFrame response) {
		shared_ptr<Answer> answer;
		{
			lock_guard<mutex> guard(lock);
			auto entry = pending.find(response.request_id);
			if (entry == pending.end()) {
				return;
			}
			answer = std::move(entry->second);
			pending.erase(entry);
		}
		Finish(*answer, std::move(response));
	}

	//! Nothing will be answered any more: the threads that wait give up
	void Cancel() {
		map<uint64_t, shared_ptr<Answer>> unanswered;
		{
			lock_guard<mutex> guard(lock);
			cancelled = true;
			unanswered.swap(pending);
		}
		for (auto &entry : unanswered) {
			Finish(*entry.second, SecretResponseFrame());
		}
	}

private:
	struct Answer {
		mutex lock;
		std::condition_variable ready;
		bool done = false;
		SecretResponseFrame response;
	};

	static void Finish(Answer &answer, SecretResponseFrame response) {
		{
			lock_guard<mutex> guard(answer.lock);
			answer.response = std::move(response);
			answer.done = true;
		}
		answer.ready.notify_all();
	}

	Link &link;
	ServerCounters &counters;
	mutex lock;
	//! Request ids start at 1
	uint64_t next_request = 1;
	map<uint64_t, shared_ptr<Answer>> pending;
	bool cancelled = false;
};

//! Sends the rows of the sub-query as Data frames, from the execution threads.
//!
//! Chunks are collected until a frame holds about `frame_bytes`: a frame per chunk costs a system call, a turn on
//! the connection and a wake-up of the initiator for as little as a few rows. What is collected leaves when the
//! frame is full, when it has waited MAX_PENDING_US at the next chunk, and when the sub-query ends.
//!
//! The same sends the rows of a bucket of an exchange to the consumer that asked for them; its frames then carry
//! the bucket.
class LinkConsumer : public ChunkConsumer {
public:
	LinkConsumer(Link &link_p, atomic<bool> &cancelled_p, ServerCounters &counters_p, WireCompression compression_p,
	             idx_t frame_bytes_p, int64_t bucket_p = -1)
	    : link(link_p), cancelled(cancelled_p), counters(counters_p), compression(compression_p),
	      frame_bytes(frame_bytes_p), bucket(bucket_p) {
	}

	ChunkOffer Offer(DataChunk &chunk, const InterruptState &) override {
		if (cancelled) {
			return ChunkOffer::STOP;
		}
		if (chunk.size() == 0) {
			return ChunkOffer::ACCEPTED;
		}
		DataFrame frame;
		if (frame_bytes == 0) {
			frame.chunks.push_back(View(chunk));
		} else {
			auto copy = Copy(chunk);
			lock_guard<mutex> guard(lock);
			if (row_bytes == 0) {
				row_bytes = EstimateRowBytes(chunk);
			}
			if (pending.empty()) {
				pending_since = NowUs();
			}
			pending.push_back(std::move(copy));
			pending_rows += chunk.size();
			if (pending_rows * row_bytes >= frame_bytes || NowUs() - pending_since >= MAX_PENDING_US) {
				frame.chunks.swap(pending);
				pending_rows = 0;
			}
		}
		rows += chunk.size();
		if (frame.chunks.empty()) {
			return ChunkOffer::ACCEPTED;
		}
		return Send(frame) ? ChunkOffer::ACCEPTED : ChunkOffer::STOP;
	}

	//! Sends what is still collected. False when the connection is gone.
	bool Flush() {
		DataFrame frame;
		{
			lock_guard<mutex> guard(lock);
			frame.chunks.swap(pending);
			pending_rows = 0;
		}
		return frame.chunks.empty() || Send(frame);
	}

	atomic<idx_t> rows {0};

private:
	//! Rows wait at most this long for their frame to fill up, as long as chunks keep coming
	static constexpr int64_t MAX_PENDING_US = 5000;
	//! auto compression: frames measured per mode, and frames sent with the faster mode before measuring again
	static constexpr idx_t SAMPLE_FRAMES = 8;
	static constexpr idx_t RUN_FRAMES = 256;

	//! The chunk itself, for a frame that leaves during the call.
	static unique_ptr<DataChunk> View(DataChunk &chunk) {
		auto view = make_uniq<DataChunk>();
		view->InitializeEmpty(chunk.GetTypes());
		view->Reference(chunk);
		// DuckDB serializes a dictionary vector by remapping its whole dictionary, per chunk. A Parquet dictionary
		// spans a row group: when it is larger than the chunk, the remap costs far more than the rows it describes
		// (measured: 100 us per chunk), so such a column is sent flat. Flattening the view leaves `chunk` as it is.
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
	static unique_ptr<DataChunk> Copy(DataChunk &chunk) {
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

	//! Before the first frame was serialized: a guess from the types
	static idx_t EstimateRowBytes(DataChunk &chunk) {
		idx_t bytes = 0;
		for (auto &type : chunk.GetTypes()) {
			bytes += TypeIsConstantSize(type.InternalType()) ? GetTypeIdSize(type.InternalType()) : 32;
		}
		return MaxValue<idx_t>(bytes, 1);
	}

	bool Send(DataFrame &frame) {
		frame.bucket = bucket;
		idx_t frame_rows = 0;
		for (auto &chunk : frame.chunks) {
			frame_rows += chunk->size();
		}
		auto started = std::chrono::steady_clock::now();
		auto payload = EncodePayload(frame);
		auto serialize_ns =
		    std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - started).count();
		LinkWriteStats stats;
		auto compress = ShouldCompress();
		// A slow initiator holds this thread in the socket write: TCP is the backpressure.
		if (!link.Write(FrameType::DATA, payload, &stats, compress)) {
			return false;
		}
		Sent(compress, payload.size(), frame_rows,
		     stats.encode.checksum_ns + stats.encode.compress_ns + stats.wait_ns + stats.send_ns);
		counters.data_frames++;
		counters.data_chunks += NumericCast<int64_t>(frame.chunks.size());
		counters.data_compressed_frames += stats.encode.compressed ? 1 : 0;
		counters.data_raw_bytes += NumericCast<int64_t>(payload.size());
		counters.data_wire_bytes += NumericCast<int64_t>(stats.wire_bytes);
		counters.data_serialize_ns += serialize_ns;
		counters.data_checksum_ns += stats.encode.checksum_ns;
		counters.data_compress_ns += stats.encode.compress_ns;
		counters.data_wait_ns += stats.wait_ns;
		counters.data_send_ns += stats.send_ns;
		return true;
	}

	bool ShouldCompress() {
		if (compression != WireCompression::AUTO) {
			return compression == WireCompression::LZ4;
		}
		lock_guard<mutex> guard(lock);
		return phase == Phase::RUN ? compress_pays : phase == Phase::SAMPLE_LZ4;
	}

	//! A frame left. auto compares what it costs a sending thread to get a byte of rows to the initiator with and
	//! without compression, the wait for the connection and for the peer included: on a fast link compressing is
	//! the larger part of that cost, on a slow one the smaller frames win.
	void Sent(bool compressed, idx_t raw_bytes, idx_t frame_rows, int64_t nanos) {
		lock_guard<mutex> guard(lock);
		row_bytes = MaxValue<idx_t>(raw_bytes / MaxValue<idx_t>(frame_rows, 1), 1);
		if (compression != WireCompression::AUTO) {
			return;
		}
		if (phase == Phase::RUN) {
			if (++phase_frames >= RUN_FRAMES) {
				phase = Phase::SAMPLE_LZ4;
				phase_frames = 0;
				sample_nanos[0] = sample_nanos[1] = 0;
				sample_bytes[0] = sample_bytes[1] = 0;
			}
			return;
		}
		// frames of other threads that were on their way when the phase changed do not count
		if (compressed != (phase == Phase::SAMPLE_LZ4)) {
			return;
		}
		sample_nanos[compressed] += nanos;
		sample_bytes[compressed] += NumericCast<int64_t>(raw_bytes);
		if (++phase_frames < SAMPLE_FRAMES) {
			return;
		}
		phase_frames = 0;
		if (phase == Phase::SAMPLE_LZ4) {
			phase = Phase::SAMPLE_NONE;
			return;
		}
		// nanoseconds per byte: lz4 / none < 1
		compress_pays =
		    double(sample_nanos[1]) * double(sample_bytes[0]) < double(sample_nanos[0]) * double(sample_bytes[1]);
		phase = Phase::RUN;
	}

	enum class Phase : uint8_t { SAMPLE_LZ4, SAMPLE_NONE, RUN };

	Link &link;
	atomic<bool> &cancelled;
	ServerCounters &counters;
	const WireCompression compression;
	//! 0: every chunk is its own frame
	const idx_t frame_bytes;
	//! The bucket of the exchange the rows are of; -1: the rows of a sub-query
	const int64_t bucket;

	mutex lock;
	vector<unique_ptr<DataChunk>> pending;
	idx_t pending_rows = 0;
	int64_t pending_since = 0;
	//! Serialized bytes per row of the last frame; 0 before the first chunk
	idx_t row_bytes = 0;
	Phase phase = Phase::SAMPLE_LZ4;
	idx_t phase_frames = 0;
	bool compress_pays = true;
	//! By mode: [0] uncompressed, [1] lz4
	int64_t sample_nanos[2] = {0, 0};
	int64_t sample_bytes[2] = {0, 0};
};

//! How this node sends rows: its own settings, as a sub-query's connection starts with them
void WireSettings(DatabaseInstance &db, WireCompression &compression, idx_t &frame_bytes) {
	compression = WireCompression::AUTO;
	frame_bytes = DEFAULT_FRAME_BYTES;
	Value setting;
	if (db.TryGetCurrentSetting(Identifier("skein_wire_compression"), setting) && !setting.IsNull()) {
		compression = ParseWireCompression(setting.ToString());
	}
	if (db.TryGetCurrentSetting(Identifier("skein_wire_max_frame_bytes"), setting) && !setting.IsNull()) {
		frame_bytes = UBigIntValue::Get(setting.DefaultCastAs(LogicalType::UBIGINT));
	}
}

//! EXCHANGE_OPEN: serves one bucket of a producer's outbox to the consumer that asked for it, on the consumer's
//! connection: the rows go out through a LinkConsumer, then the bucket's end. Holds no connection of the
//! database and takes no place of skein_max_subqueries.
//!
//! When the consumer goes away (its connection closes, or it sends CANCEL) before the pump has had the end of the
//! bucket, nobody will read the bucket any more: the outbox is closed, so that the producer stops and its run does
//! not wait for the bucket to be read. After the end nothing is closed. A consumer that gives up sends an EXCEPTION
//! frame with its reason before it closes the connection: the outbox is closed with that reason, which the
//! consumers of the other buckets then fail with, instead of the bare news that this consumer went away.
class ExchangePump {
public:
	ExchangePump(Link &link_p, ServerCounters &counters_p, shared_ptr<ExchangeRegistry> registry_p,
	             ExchangeOpenFrame open_p, string node_id_p, WireCompression compression_p, idx_t frame_bytes_p)
	    : link(link_p), counters(counters_p), registry(std::move(registry_p)), open(std::move(open_p)),
	      node_id(std::move(node_id_p)), compression(compression_p), frame_bytes(frame_bytes_p) {
	}

	//! On the session's thread for it. `serving` is cleared before the last frame goes out: the consumer may send
	//! its next request on the connection as soon as it has that frame.
	void Run(atomic<bool> &serving) {
		try {
			Serve(serving);
		} catch (std::exception &ex) {
			// (a frame that cannot be made, say: the consumer gets the error, the producer is not read any further)
			ErrorData error(ex);
			if (outbox && !end_read) {
				outbox->Close(Gone());
			}
			if (serving) {
				Last(serving, EnumUtil::ToString(error.Type()), error.RawMessage());
			}
		}
	}

	//! The consumer is gone or asked to stop; from the session's read loop, returns at once
	void Cancel() {
		Stop(nullptr);
	}

	//! The consumer gave up for `reason` (it closes the connection next); as Cancel
	void Cancel(const ExceptionFrame &reason) {
		Stop(&reason);
	}

private:
	static constexpr const char *INTERRUPT_NAME = "INTERRUPT";

	void Stop(const ExceptionFrame *reason) {
		{
			lock_guard<mutex> guard(waiting->lock);
			if (reason && !cancelled && !said) {
				said = make_uniq<ExceptionFrame>(*reason);
			}
			cancelled = true;
		}
		waiting->wake.notify_all();
		// the pump may wait for the producer to register
		registry->Wake();
	}

	void Serve(atomic<bool> &serving) {
		auto stop = [this]() {
			return cancelled.load();
		};
		auto found = registry->Find(open.exchange_id, open.producer_id, open.wait_ms, stop);
		if (!found) {
			auto end = Gone();
			if (!cancelled) {
				end.exception_type = EnumUtil::ToString(ExceptionType::IO);
				end.message = StringUtil::Format("skein: no producer %s of exchange %s on node %s", open.producer_id,
				                                 open.exchange_id, node_id);
			}
			// should the producer start after all, nobody reads this bucket of it
			registry->Abandon(open.exchange_id, open.producer_id, end);
			Last(serving, end.exception_type, end.message);
			return;
		}
		try {
			found->Open(open.bucket);
		} catch (std::exception &ex) {
			// (another consumer reads the bucket: it is not this one's to close)
			ErrorData error(ex);
			Last(serving, EnumUtil::ToString(error.Type()), error.RawMessage());
			return;
		}
		outbox = std::move(found);
		LinkConsumer consumer(link, cancelled, counters, compression, frame_bytes, NumericCast<int64_t>(open.bucket));
		while (true) {
			if (cancelled) {
				outbox->Close(Gone());
				Last(serving, INTERRUPT_NAME, "Interrupted!");
				return;
			}
			WorkerEvent event;
			// (the outbox may keep the callback after this pump has ended: it holds only what it shares)
			auto ready = make_shared_ptr<bool>(false);
			auto state = waiting;
			auto poll = outbox->TryNext(open.bucket, event, [state, ready]() {
				{
					lock_guard<mutex> guard(state->lock);
					*ready = true;
				}
				state->wake.notify_all();
			});
			if (poll == StreamPoll::PENDING) {
				unique_lock<mutex> guard(waiting->lock);
				waiting->wake.wait(guard, [&]() { return *ready || cancelled; });
				continue;
			}
			if (poll == StreamPoll::CLOSED) {
				Last(serving, EnumUtil::ToString(ExceptionType::INVALID_INPUT),
				     StringUtil::Format("skein: bucket %llu of producer %s has ended already", open.bucket,
				                        open.producer_id));
				return;
			}
			if (event.kind == WorkerEventKind::DATA) {
				// (the consumer collects the rows into frames; a write that fails or a cancel stops it)
				if (event.chunk && consumer.Offer(*event.chunk, InterruptState()) == ChunkOffer::STOP) {
					if (!cancelled) {
						// The connection is gone. The read loop learns that too, after the frames that arrived
						// before, and cancels the pump: the reason of a consumer that gave up is known then.
						unique_lock<mutex> guard(waiting->lock);
						waiting->wake.wait(guard, [&]() { return cancelled.load(); });
					}
					outbox->Close(Gone());
					Last(serving, INTERRUPT_NAME, "Interrupted!");
					return;
				}
				continue;
			}
			// The end of the bucket was read: whatever happens to the connection now closes nothing.
			end_read = true;
			if (event.kind == WorkerEventKind::END_OF_STREAM) {
				if (!consumer.Flush()) {
					serving = false;
					return;
				}
				serving = false;
				link.Write(FrameType::END_OF_STREAM, EndOfStreamFrame {consumer.rows.load()});
				return;
			}
			Last(serving, event.exception_type, event.message);
			return;
		}
	}

	//! What the readers of the other buckets get when this consumer went away: the reason it gave, else that it
	//! went away
	WorkerEvent Gone() const {
		WorkerEvent end;
		end.node_id = open.producer_id;
		end.kind = WorkerEventKind::EXCEPTION;
		lock_guard<mutex> guard(waiting->lock);
		if (said) {
			end.exception_type = said->exception_type;
			end.message = said->message;
			return end;
		}
		end.exception_type = INTERRUPT_NAME;
		end.message =
		    StringUtil::Format("skein: the exchange was cancelled: the consumer of bucket %llu went away", open.bucket);
		return end;
	}

	void Last(atomic<bool> &serving, const string &type, const string &message) {
		serving = false;
		link.Write(FrameType::EXCEPTION, ExceptionFrame {type, message});
	}

	Link &link;
	ServerCounters &counters;
	shared_ptr<ExchangeRegistry> registry;
	const ExchangeOpenFrame open;
	const string node_id;
	const WireCompression compression;
	const idx_t frame_bytes;
	//! The outbox once its bucket is this pump's, and whether the pump has had the end of the bucket
	shared_ptr<ExchangeOutbox> outbox;
	bool end_read = false;
	struct Waiting {
		mutex lock;
		std::condition_variable wake;
	};
	//! What the pump waits on: the outbox's callback or Cancel
	shared_ptr<Waiting> waiting = make_shared_ptr<Waiting>();
	atomic<bool> cancelled {false};
	//! Why the consumer gave up, when it said so before it was gone; under waiting->lock
	unique_ptr<ExceptionFrame> said;
};

} // namespace

//! A sub-query's connection keeps the database open, so it is let go as soon as the sub-query ends. When the
//! database was closed meanwhile this is the last reference, and closing the database stops this server, which
//! joins the threads of its sessions: it happens on a thread of its own.
static void ReleaseConnection(mutex &lock, unique_ptr<Connection> &connection) {
	unique_ptr<Connection> released;
	{
		lock_guard<mutex> guard(lock);
		released = std::move(connection);
	}
	if (released) {
		std::thread([released = std::move(released)]() mutable { released.reset(); }).detach();
	}
}

//! One accepted connection: at most one sub-query at a time
struct SkeinServer::Session {
	unique_ptr<Link> link;
	std::thread thread;
	atomic<bool> finished {false};
};

SkeinServer::SkeinServer(DatabaseInstance &db_p, const string &address, int port, string node_id_p)
    : exchanges(ExchangeRegistry::Get(db_p)), db(db_p), node_id(std::move(node_id_p)), listen_address(address),
      listener(make_uniq<Listener>(address, port)) {
	if (node_id.empty()) {
		node_id = "node-" + std::to_string(listener->Port());
	}
	acceptor = std::thread([this]() { AcceptLoop(); });
}

SkeinServer::~SkeinServer() {
	listener->Close();
	if (acceptor.joinable()) {
		acceptor.join();
	}
	vector<unique_ptr<Session>> remaining;
	{
		lock_guard<mutex> guard(lock);
		stopping = true;
		remaining.swap(sessions);
	}
	for (auto &session : remaining) {
		session->link->Shutdown();
	}
	for (auto &session : remaining) {
		if (session->thread.joinable()) {
			session->thread.join();
		}
	}
}

string SkeinServer::Address() const {
	return listen_address + ":" + std::to_string(listener->Port());
}

shared_ptr<SkeinServer> SkeinServer::Get(DatabaseInstance &db) {
	return db.GetObjectCache().Get<SkeinServer>(ObjectType());
}

int SkeinServer::Port() const {
	return listener->Port();
}

void SkeinServer::AcceptLoop() {
	while (true) {
		auto link = listener->Accept();
		if (!link) {
			return;
		}
		lock_guard<mutex> guard(lock);
		// Reap the sessions that ended since the last connection.
		for (idx_t i = 0; i < sessions.size();) {
			if (sessions[i]->finished) {
				sessions[i]->thread.join();
				sessions.erase_at(i);
			} else {
				i++;
			}
		}
		counters.connections++;
		auto session = make_uniq<Session>();
		session->link = std::move(link);
		auto &ref = *session;
		session->thread = std::thread([this, &ref]() {
			Serve(ref);
			ref.finished = true;
		});
		sessions.push_back(std::move(session));
	}
}

bool SkeinServer::EnterSubquery(idx_t limit, const atomic<bool> &cancelled, bool wait) {
	unique_lock<mutex> guard(places_lock);
	if (wait && limit > 0 && places_taken >= limit) {
		auto since = NowUs();
		counters.queued++;
		counters.queued_total++;
		while (places_taken >= limit && !cancelled) {
			// (a cancel does not notify: it is looked for)
			places_free.wait_for(guard, std::chrono::milliseconds(20));
		}
		counters.queued--;
		counters.queue_wait_us += NowUs() - since;
		if (cancelled) {
			return false;
		}
	}
	places_taken++;
	return true;
}

void SkeinServer::LeaveSubquery() {
	{
		lock_guard<mutex> guard(places_lock);
		places_taken--;
	}
	places_free.notify_one();
}

void SkeinServer::Serve(Session &session) {
	auto &link = *session.link;
	// State of the sub-query this connection runs; the executor lets `connection` go when it ends
	unique_ptr<Connection> connection;
	mutex connection_lock;
	shared_ptr<LinkTaskSource> source;
	shared_ptr<LinkSecretSource> secrets;
	//! Of a shuffled sub-query: both its stages; the producing one runs on a connection of its own
	shared_ptr<ExchangeRun> exchange;
	unique_ptr<Connection> producer_connection;
	//! The thread of the sub-query, or of the bucket this connection serves (EXCHANGE_OPEN)
	std::thread executor;
	atomic<bool> running {false};
	atomic<bool> cancelled {false};
	atomic<int64_t> cancel_time {0};
	shared_ptr<ExchangePump> pump;
	atomic<bool> pumping {false};

	//! How the build of the peer differs from this one, as its Hello said; empty: it does not
	string other_build;

	auto cancel = [&]() {
		if (pump) {
			pump->Cancel();
		}
		if (!running || cancelled.exchange(true)) {
			return;
		}
		cancel_time = NowUs();
		source->Cancel();
		secrets->Cancel();
		if (exchange) {
			exchange->Cancel();
		}
		lock_guard<mutex> guard(connection_lock);
		if (connection) {
			connection->Interrupt();
		}
	};

	try {
		WireFrame frame;
		while (link.Read(frame)) {
			switch (frame.type) {
			case FrameType::HELLO: {
				// A peer of another build still learns which build this is (skein_cluster_status() shows it during
				// an upgrade); it gets no sub-query run.
				other_build = HelloMismatch(DecodePayload<HelloFrame>(frame.payload));
				link.Write(FrameType::HELLO_ACK, LocalHello(node_id));
				break;
			}
			case FrameType::PING: {
				ProfileInfoFrame status;
				counters.exchange_open = NumericCast<int64_t>(exchanges->Size());
				for (auto &counter : counters.Snapshot()) {
					status.counters[counter.first] = counter.second;
				}
				link.Write(FrameType::PONG, status);
				break;
			}
			case FrameType::QUERY: {
				if (!other_build.empty()) {
					link.Write(
					    FrameType::EXCEPTION,
					    ExceptionFrame {"Invalid Input",
					                    "node " + node_id + " runs no sub-query of another build: " + other_build});
					break;
				}
				if (executor.joinable()) {
					if (running || pumping) {
						link.Write(
						    FrameType::EXCEPTION,
						    ExceptionFrame {"Invalid Input", "a sub-query is already running on this connection"});
						break;
					}
					// The sub-query before this one has sent its last frame; its thread is on its way out.
					executor.join();
				}
				auto request = make_shared_ptr<SubqueryRequest>(DecodePayload<SubqueryRequest>(frame.payload));
				auto session_snapshot = make_shared_ptr<SessionSnapshot>(SessionSnapshot {
				    request->settings, request->extensions, request->secrets, request->test_expire_secrets});
				exchange.reset();
				pump.reset();
				if (request->exchange) {
					// Before the sub-query starts: the outbox is registered at once, so that the consumers of the
					// other workers find it however long this node takes to get going. A spec that cannot run
					// fails this sub-query only.
					try {
						exchange = make_shared_ptr<ExchangeRun>(db, std::move(*request->exchange), *session_snapshot);
					} catch (std::exception &ex) {
						ErrorData error(ex);
						link.Write(FrameType::EXCEPTION,
						           ExceptionFrame {EnumUtil::ToString(error.Type()), error.RawMessage()});
						break;
					}
				}
				{
					lock_guard<mutex> guard(connection_lock);
					connection = make_uniq<Connection>(db);
					if (exchange) {
						producer_connection = make_uniq<Connection>(db);
					}
				}
				auto compression = WireCompression::AUTO;
				Value setting;
				if (connection->context->TryGetCurrentSetting("skein_wire_compression", setting) && !setting.IsNull()) {
					compression = ParseWireCompression(setting.ToString());
				}
				idx_t frame_bytes = DEFAULT_FRAME_BYTES;
				if (connection->context->TryGetCurrentSetting("skein_wire_max_frame_bytes", setting) &&
				    !setting.IsNull()) {
					frame_bytes = UBigIntValue::Get(setting.DefaultCastAs(LogicalType::UBIGINT));
				}
				idx_t max_subqueries = 0;
				if (connection->context->TryGetCurrentSetting("skein_max_subqueries", setting) && !setting.IsNull()) {
					max_subqueries = UBigIntValue::Get(setting.DefaultCastAs(LogicalType::UBIGINT));
				}
				source = make_shared_ptr<LinkTaskSource>(link, counters);
				secrets = make_shared_ptr<LinkSecretSource>(link, counters);
				cancelled = false;
				running = true;
				counters.running++;
				executor = std::thread([&, request, session_snapshot, run = exchange, compression, frame_bytes,
				                        max_subqueries]() {
					auto consumer = make_shared_ptr<LinkConsumer>(link, cancelled, counters, compression, frame_bytes);
					SubplanOutcome outcome;
					ExchangeOutcome exchanged;
					// (a sub-query that is cancelled while it waits for its turn never runs). A shuffled one does not
					// wait: its producing stage is read by the other workers of its scan, and two such scans whose
					// sub-queries each hold a place on one node and wait for one on the other would wait forever.
					if (EnterSubquery(max_subqueries, cancelled, !run)) {
						if (run) {
							exchanged = run->Run(*producer_connection, *connection, *session_snapshot, request->plan,
							                     request->output_types, source, secrets, consumer);
							outcome = exchanged.outcome;
							counters.exchange_rows_out += NumericCast<int64_t>(exchanged.rows_out);
							counters.exchange_rows_in += NumericCast<int64_t>(exchanged.rows_in);
						} else {
							outcome = RunSubplan(*connection, node_id, *session_snapshot, request->plan,
							                     request->output_types, source, secrets, consumer);
						}
						LeaveSubquery();
					}
					counters.scan_idle_us += outcome.scan_idle_us;
					// The initiator may send the next sub-query on this connection as soon as it has the last
					// frame of this one, so the sub-query is over before that frame goes out.
					auto finish = [&](atomic<int64_t> &counter) {
						counter++;
						counters.running--;
						running = false;
					};
					if (cancelled) {
						auto took = NowUs() - cancel_time;
						auto longest = counters.max_cancel_us.load();
						while (took > longest && !counters.max_cancel_us.compare_exchange_weak(longest, took)) {
						}
						finish(counters.cancelled);
						link.Write(FrameType::EXCEPTION, ExceptionFrame {"INTERRUPT", "Interrupted!"});
					} else if (outcome.ok && !consumer->Flush()) {
						// the initiator is gone; the read loop notices too
						finish(counters.failed);
					} else if (outcome.ok) {
						source->FlushProgress();
						auto rows = consumer->rows.load();
						finish(counters.completed);
						link.Write(FrameType::END_OF_STREAM,
						           EndOfStreamFrame {rows, exchanged.rows_out, exchanged.rows_in});
					} else {
						finish(counters.failed);
						link.Write(FrameType::EXCEPTION, ExceptionFrame {outcome.exception_type, outcome.message});
					}
					// after the last frame: a database closed meanwhile closes now, and stops this server
					ReleaseConnection(connection_lock, connection);
					ReleaseConnection(connection_lock, producer_connection);
				});
				break;
			}
			case FrameType::EXCHANGE_OPEN: {
				const auto invalid = EnumUtil::ToString(ExceptionType::INVALID_INPUT);
				if (!other_build.empty()) {
					link.Write(FrameType::EXCEPTION,
					           ExceptionFrame {invalid, "skein: node " + node_id +
					                                        " serves no exchange to another build: " + other_build});
					break;
				}
				if (executor.joinable()) {
					if (running || pumping) {
						link.Write(FrameType::EXCEPTION,
						           ExceptionFrame {invalid, "skein: node " + node_id +
						                                        " already serves a sub-query or an exchange on this "
						                                        "connection"});
						break;
					}
					executor.join();
				}
				auto open = DecodePayload<ExchangeOpenFrame>(frame.payload);
				auto compression = WireCompression::AUTO;
				idx_t frame_bytes = DEFAULT_FRAME_BYTES;
				WireSettings(db, compression, frame_bytes);
				exchange.reset();
				pump = make_shared_ptr<ExchangePump>(link, counters, exchanges, std::move(open), node_id, compression,
				                                     frame_bytes);
				pumping = true;
				executor = std::thread([&pumping, served = pump]() { served->Run(pumping); });
				break;
			}
			case FrameType::TASK_RESPONSE:
				if (source) {
					source->OnResponse(DecodePayload<TaskResponseFrame>(frame.payload));
				}
				break;
			case FrameType::SECRET_RESPONSE:
				if (secrets) {
					secrets->OnResponse(DecodePayload<SecretResponseFrame>(frame.payload));
				}
				break;
			case FrameType::CANCEL:
				cancel();
				break;
			case FrameType::EXCEPTION:
				// a consumer that gives up on the bucket this connection serves says why, then closes the connection
				if (pump) {
					pump->Cancel(DecodePayload<ExceptionFrame>(frame.payload));
				}
				break;
			default:
				break;
			}
		}
	} catch (std::exception &) {
		// A corrupt frame: the connection cannot be trusted any further.
	}
	// The initiator is gone (or stopped talking sense): nobody wants the result of the sub-query.
	cancel();
	link.Shutdown();
	if (executor.joinable()) {
		executor.join();
	}
	// (when no executor started for it)
	ReleaseConnection(connection_lock, connection);
	ReleaseConnection(connection_lock, producer_connection);
}

} // namespace skein
