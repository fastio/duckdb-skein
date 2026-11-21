#include "skein/rpc/transport_selftest.hpp"

#include "skein/exec/chunk_batch.hpp"
#include "skein/exec/exchange.hpp"
#include "skein/exec/receiver.hpp"
#include "skein/exec/remote_worker.hpp"
#include "skein/exec/rpc_worker.hpp"
#include "skein/exec/scheduler.hpp"
#include "skein/exec/send_buffer.hpp"
#include "skein/planner/plan_codec.hpp"
#include "skein/split/split_scan.hpp"
#include "skein/rpc/node_health.hpp"
#include "skein/rpc/protocol.hpp"
#include "skein/rpc/rpc_auth.hpp"
#include "skein/rpc/rpc_channels.hpp"
#include "skein/rpc/rpc_server.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

#include "skein_rpc.pb.h"

#include "butil/crc32c.h"

#include <chrono>
#include <atomic>
#include <condition_variable>
#include <future>
#include <random>
#include <thread>

namespace skein {

using namespace duckdb;

namespace {

struct Checks {
	idx_t passed = 0;

	void Expect(bool ok, const string &what) {
		if (!ok) {
			throw InternalException("skein transport selftest: %s", what);
		}
		passed++;
	}
};

// The CRC32C brpc puts on every attachment, bit by bit: what the table and instruction paths must agree with.
uint32_t BitwiseCrc32c(uint32_t crc, const uint8_t *data, size_t size) {
	crc = ~crc;
	for (size_t i = 0; i < size; i++) {
		crc ^= data[i];
		for (int bit = 0; bit < 8; bit++) {
			crc = (crc >> 1) ^ ((crc & 1) ? 0x82F63B78u : 0);
		}
	}
	return ~crc;
}

void CheckCrc32c(Checks &checks) {
	checks.Expect(butil::crc32c::Value("123456789", 9) == 0xE3069283u, "the CRC32C of \"123456789\" is wrong");
	checks.Expect(butil::crc32c::Value("", 0) == 0, "the CRC32C of nothing is not 0");
#if defined(__aarch64__) && (defined(__APPLE__) || defined(__linux__))
	checks.Expect(butil::crc32c::IsFastCrc32Supported(), "brpc computes CRC32C in software on arm64");
#endif
	vector<uint8_t> buffer(100000 + 16);
	std::mt19937 random(42);
	for (auto &byte : buffer) {
		byte = static_cast<uint8_t>(random());
	}
	bool all_equal = true;
	for (size_t offset = 0; offset < 9; offset++) {
		for (size_t size : std::initializer_list<size_t> {1, 2, 3, 7, 8, 9, 15, 31, 32, 33, 1535, 1536, 1537, 3079,
		                                                  4097, 8192, 100000}) {
			auto data = buffer.data() + offset;
			all_equal = all_equal && butil::crc32c::Value(reinterpret_cast<const char *>(data), size) ==
			                             BitwiseCrc32c(0, data, size);
		}
	}
	checks.Expect(all_equal, "the CRC32C of an unaligned or odd-sized buffer differs from the bitwise one");
	auto whole = butil::crc32c::Value(reinterpret_cast<const char *>(buffer.data()), buffer.size());
	auto first = butil::crc32c::Value(reinterpret_cast<const char *>(buffer.data()), 12345);
	auto extended =
	    butil::crc32c::Extend(first, reinterpret_cast<const char *>(buffer.data()) + 12345, buffer.size() - 12345);
	checks.Expect(whole == extended, "a CRC32C extended piece by piece differs from the CRC32C of the whole");
}

void CheckCredentials(Checks &checks) {
	const int64_t now = 1700000000;
	auto credential = MakeCredential("s3cret", "node-a", now);
	checks.Expect(CheckCredential("s3cret", credential, now), "a credential is refused by its own secret");
	checks.Expect(!CheckCredential("other", credential, now), "a credential passes under another secret");
	checks.Expect(!CheckCredential("", credential, now), "a credential passes without the secret");
	checks.Expect(CheckCredential("s3cret", credential, now + CREDENTIAL_MAX_SKEW_SECONDS),
	              "a credential just within the clock skew is refused");
	checks.Expect(CheckCredential("s3cret", credential, now - CREDENTIAL_MAX_SKEW_SECONDS),
	              "a credential from just within the clock skew ahead is refused");
	checks.Expect(!CheckCredential("s3cret", credential, now + CREDENTIAL_MAX_SKEW_SECONDS + 1),
	              "a credential older than the clock skew passes");
	checks.Expect(!CheckCredential("s3cret", credential, now - CREDENTIAL_MAX_SKEW_SECONDS - 1),
	              "a credential further ahead than the clock skew passes");

	auto forged = credential;
	forged.replace(forged.find("node-a"), 6, "node-b");
	checks.Expect(!CheckCredential("s3cret", forged, now), "a credential with another node id passes");
	auto later = credential;
	later.replace(3, 10, std::to_string(now + 1));
	checks.Expect(!CheckCredential("s3cret", later, now), "a credential with another time passes");
	for (auto &malformed : {string(), string("v5"), string("v5:::"), string("v4") + credential.substr(2),
	                        string("v5:x:node-a:00"), credential.substr(0, credential.size() - 1)}) {
		checks.Expect(!CheckCredential("s3cret", malformed, now), "a malformed credential passes: " + malformed);
	}
	checks.Expect(CheckCredential("s3cret", MakeCredential("s3cret", "host:4:7", now), now),
	              "a credential of a node id with ':' is refused");
	checks.Expect(CheckCredential("", MakeCredential("", "node-a", now), now),
	              "a credential is refused when neither side has a secret");
}

void CheckHealth(Checks &checks) {
	NodeHealth health;
	const int64_t t0 = 1000000;
	checks.Expect(!health.ShouldSkip("a:1", t0), "a node that never failed is skipped");
	health.Failed("a:1", t0);
	checks.Expect(health.ShouldSkip("a:1", t0 + NodeHealth::FIRST_BACKOFF_MS - 1),
	              "a node that failed is not skipped at first");
	checks.Expect(!health.ShouldSkip("a:1", t0 + NodeHealth::FIRST_BACKOFF_MS),
	              "a node that failed once is skipped past its backoff");
	checks.Expect(!health.ShouldSkip("b:1", t0), "a failure is counted on another node");

	// The backoff doubles with each failure in a row, up to its limit.
	int64_t now = t0;
	int64_t expected = NodeHealth::FIRST_BACKOFF_MS;
	for (idx_t failure = 2; failure <= 6; failure++) {
		now += 1000;
		health.Failed("a:1", now);
		expected = MinValue<int64_t>(expected * 2, NodeHealth::MAX_BACKOFF_MS);
		checks.Expect(health.ShouldSkip("a:1", now + expected - 1) && !health.ShouldSkip("a:1", now + expected),
		              "failure " + std::to_string(failure) + " does not back off " + std::to_string(expected) + " ms");
	}

	health.Succeeded("a:1");
	checks.Expect(!health.ShouldSkip("a:1", now) && health.Size(now) == 0, "a success does not clear a node");
	health.Failed("a:1", now);
	checks.Expect(!health.ShouldSkip("a:1", now + NodeHealth::FIRST_BACKOFF_MS),
	              "the failures before a success still count");

	health.Failed("c:1", now);
	checks.Expect(health.Size(now + NodeHealth::FORGET_AFTER_MS - 1) == 2, "a recent failure is forgotten");
	checks.Expect(health.Size(now + NodeHealth::FORGET_AFTER_MS) == 0, "an old failure is kept");
	health.Failed("c:1", now + NodeHealth::FORGET_AFTER_MS);
	checks.Expect(!health.ShouldSkip("c:1", now + NodeHealth::FORGET_AFTER_MS + NodeHealth::FIRST_BACKOFF_MS),
	              "the failures of a forgotten node still count");
}

bool CallStatus(brpc::Channel &channel, rpc::StatusResponse &response, brpc::Controller &cntl) {
	rpc::SkeinService_Stub stub(&channel);
	PrepareCall(cntl, RPC_STATUS_TIMEOUT_MS);
	rpc::StatusRequest request;
	stub.Status(&cntl, &request, &response, nullptr);
	return !cntl.Failed();
}

void CheckServer(ClientContext &context, Checks &checks) {
	auto &db = DatabaseInstance::GetDatabase(context);
	RpcServer server(
	    db, "127.0.0.1", 0, "selftest-node",
	    []() {
		    vector<std::pair<string, int64_t>> counters {{"running", 7}};
		    return counters;
	    },
	    make_shared_ptr<ReceiverRegistry>());
	checks.Expect(server.Port() > 0, "the server has no port");

	// Through the channel every call of this process uses, under the cluster's secret
	auto channel = ChannelCache::Get(server.Address());
	checks.Expect(channel == ChannelCache::Get(server.Address()), "a node gets a second channel");
	rpc::StatusResponse response;
	brpc::Controller cntl;
	checks.Expect(CallStatus(*channel, response, cntl), "Status fails: " + cntl.ErrorText());
	checks.Expect(response.node_id() == "selftest-node" && response.counters_size() == 1 &&
	                  response.counters(0).name() == "running" && response.counters(0).value() == 7,
	              "Status does not say what the node is");

	// A connection under another secret is refused
	auto secret = ClusterSecret::Get();
	SecretAuthenticator stranger("stranger", make_shared_ptr<const string>(*secret + "-not"));
	brpc::ChannelOptions options;
	options.protocol = "baidu_std";
	options.connection_type = "single";
	options.connect_timeout_ms = RPC_CONNECT_TIMEOUT_MS;
	options.max_retry = 0;
	options.auth = &stranger;
	brpc::Channel other;
	checks.Expect(other.Init(server.Address().c_str(), &options) == 0, "a channel cannot be opened");
	rpc::StatusResponse refused_response;
	brpc::Controller refused;
	checks.Expect(!CallStatus(other, refused_response, refused), "a connection with another secret is served");
	auto error = CallError(refused, "selftest-node");
	checks.Expect(error.find("refused") != string::npos, "a connection with another secret fails with: " + error);
}

//! Waits up to `timeout_ms` for `done`
bool WaitUntil(const std::function<bool()> &done, int64_t timeout_ms = 10000) {
	auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
	while (!done()) {
		if (std::chrono::steady_clock::now() >= deadline) {
			return false;
		}
		std::this_thread::sleep_for(std::chrono::milliseconds(1));
	}
	return true;
}

//! What an interrupt of a blocked offer signals
struct Wakeup : public InterruptDoneSignalState {
	bool Fired() {
		annotated_lock_guard<annotated_mutex> guard(lock);
		return done;
	}
};

//! A reader's wake-up, as the gather's would be
struct ReadySignal {
	mutex lock;
	std::condition_variable ready;
	bool fired = false;
};

//! The next event of `queue`, waiting up to 10 s for one
StreamPoll NextEvent(ReceiveQueue &queue, WorkerEvent &event) {
	auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
	while (true) {
		auto signal = make_shared_ptr<ReadySignal>();
		auto poll = queue.TryNext(event, [signal]() {
			lock_guard<mutex> guard(signal->lock);
			signal->fired = true;
			signal->ready.notify_all();
		});
		if (poll != StreamPoll::PENDING) {
			return poll;
		}
		unique_lock<mutex> guard(signal->lock);
		if (!signal->ready.wait_until(guard, deadline, [&]() { return signal->fired; })) {
			return StreamPoll::PENDING;
		}
	}
}

unique_ptr<DataChunk> NumberChunk(idx_t rows, int64_t first) {
	auto chunk = make_uniq<DataChunk>();
	chunk->Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT}, rows);
	{
		auto writer = FlatVector::Writer<int64_t>(chunk->data[0], rows);
		for (idx_t i = 0; i < rows; i++) {
			writer.WriteValue(first + int64_t(i));
		}
	}
	chunk->CheckCardinality(rows);
	return chunk;
}

ChunkBatch NumberBatch(idx_t rows, int64_t first) {
	vector<unique_ptr<DataChunk>> chunks;
	chunks.push_back(NumberChunk(rows, first));
	return EncodeBatch(chunks, false);
}

//! The bytes of `data` in blocks of `block_bytes` each (the last one shorter); one block when 0
butil::IOBuf Reblock(const butil::IOBuf &data, idx_t block_bytes) {
	string bytes;
	data.copy_to(&bytes);
	auto step = block_bytes == 0 ? bytes.size() : block_bytes;
	butil::IOBuf result;
	for (idx_t at = 0; at < bytes.size(); at += step) {
		// a block of its own each: appended bytes would fill up the block before
		auto piece = make_shared_ptr<string>(bytes.substr(at, MinValue<idx_t>(step, bytes.size() - at)));
		result.append_user_data(&(*piece)[0], piece->size(), [piece](void *) {});
	}
	return result;
}

WorkerEvent EndEvent(const string &sender) {
	WorkerEvent end;
	end.node_id = sender;
	end.kind = WorkerEventKind::END_OF_STREAM;
	return end;
}

void CheckRoundTrip(Checks &checks) {
	child_list_t<LogicalType> fields {{"a", LogicalType::INTEGER}, {"b", LogicalType::VARCHAR}};
	vector<LogicalType> types {LogicalType::INTEGER,        LogicalType::BIGINT,
	                           LogicalType::DOUBLE,         LogicalType::VARCHAR,
	                           LogicalType::BOOLEAN,        LogicalType::DATE,
	                           LogicalType::DECIMAL(18, 3), LogicalType::LIST(LogicalType::INTEGER),
	                           LogicalType::STRUCT(fields)};
	const idx_t rows = 300;
	vector<unique_ptr<DataChunk>> chunks;
	for (idx_t c = 0; c < 2; c++) {
		auto chunk = make_uniq<DataChunk>();
		chunk->Initialize(Allocator::DefaultAllocator(), types, rows);
		for (idx_t r = 0; r < rows; r++) {
			auto n = int64_t(c * rows + r);
			auto null = r % 7 == 3;
			auto text = string(r % 40, 'x') + std::to_string(n);
			vector<Value> row {Value::INTEGER(int32_t(n)),
			                   Value::BIGINT(n * 1000003),
			                   Value::DOUBLE(double(n) / 3),
			                   Value(text),
			                   Value::BOOLEAN(n % 2 == 0),
			                   Value::DATE(date_t(int32_t(n))),
			                   Value::DECIMAL(n * 7, 18, 3),
			                   Value::LIST(LogicalType::INTEGER, {Value::INTEGER(int32_t(n)), Value()}),
			                   Value::STRUCT({{"a", Value::INTEGER(int32_t(n))}, {"b", Value(text)}})};
			for (idx_t col = 0; col < types.size(); col++) {
				chunk->data[col].Append(null ? Value(types[col]) : row[col]);
			}
		}
		chunk->CheckCardinality(rows);
		chunks.push_back(std::move(chunk));
	}
	for (auto compress : {false, true}) {
		auto batch = EncodeBatch(chunks, compress);
		checks.Expect(batch.rows == 2 * rows && batch.compressed == compress,
		              "a batch does not say what it holds, compress = " + std::to_string(compress));
		// as it was made, in one block, and in many blocks of odd sizes as a socket delivers them
		vector<butil::IOBuf> shapes {batch.data, Reblock(batch.data, 0), Reblock(batch.data, 7),
		                             Reblock(batch.data, 1000)};
		checks.Expect(shapes[1].backing_block_num() == 1 && shapes[2].backing_block_num() > 1 &&
		                  shapes[3].backing_block_num() > 1,
		              "a batch is not cut into the blocks asked for");
		for (auto &data : shapes) {
			auto what =
			    "compress = " + std::to_string(compress) + ", " + std::to_string(data.backing_block_num()) + " blocks";
			vector<unique_ptr<DataChunk>> decoded;
			DecodeBatch(data, batch.compressed, decoded);
			bool same = decoded.size() == chunks.size();
			for (idx_t c = 0; same && c < chunks.size(); c++) {
				same = decoded[c]->size() == rows && decoded[c]->GetTypes() == types;
				for (idx_t col = 0; same && col < types.size(); col++) {
					for (idx_t r = 0; same && r < rows; r++) {
						same = Value::NotDistinctFrom(decoded[c]->GetValue(col, r), chunks[c]->GetValue(col, r));
					}
				}
			}
			checks.Expect(same, "chunks of many types and NULLs change in a batch, " + what);
		}
	}
	auto batch = EncodeBatch(chunks, true);
	string corrupt;
	batch.data.copy_to(&corrupt);
	corrupt.resize(corrupt.size() / 2);
	butil::IOBuf truncated;
	truncated.append(corrupt);
	vector<unique_ptr<DataChunk>> decoded;
	bool refused = false;
	try {
		DecodeBatch(truncated, true, decoded);
	} catch (std::exception &) {
		refused = true;
	}
	checks.Expect(refused, "a truncated batch decodes");
}

//! Readers on several threads decode the batches of a queue at once, as the threads of a gather do
void CheckParallelReaders(Checks &checks) {
	const idx_t senders = 3;
	const idx_t batches = 24;
	const idx_t chunks_per_batch = 8;
	const idx_t rows = STANDARD_VECTOR_SIZE;
	const idx_t readers = 4;
	auto queue = make_shared_ptr<ReceiveQueue>(senders, idx_t(1) << 32);
	int64_t expected_sum = 0;
	int64_t first = 0;
	for (idx_t s = 0; s < senders; s++) {
		auto sender = "sender-" + std::to_string(s);
		for (idx_t b = 0; b < batches; b++) {
			vector<unique_ptr<DataChunk>> chunks;
			for (idx_t c = 0; c < chunks_per_batch; c++) {
				chunks.push_back(NumberChunk(rows, first));
				for (idx_t r = 0; r < rows; r++) {
					expected_sum += first + int64_t(r);
				}
				first += int64_t(rows);
			}
			queue->Enqueue(sender, EncodeBatch(chunks, b % 2 == 1), [](bool) {});
		}
		queue->Finish(sender, EndEvent(sender));
	}
	std::atomic<idx_t> taken_rows {0};
	std::atomic<int64_t> sum {0};
	std::atomic<idx_t> ends {0};
	std::atomic<idx_t> clean_ends {0};
	std::atomic<idx_t> stuck {0};
	vector<std::thread> threads;
	for (idx_t t = 0; t < readers; t++) {
		threads.emplace_back([&]() {
			while (true) {
				WorkerEvent event;
				auto poll = NextEvent(*queue, event);
				if (poll == StreamPoll::PENDING) {
					stuck++;
					return;
				}
				if (poll == StreamPoll::CLOSED) {
					// no batch another reader took may still be on its way out of the decoder
					if (queue->Decoding() == 0 && queue->QueuedBytes() == 0) {
						clean_ends++;
					}
					return;
				}
				if (event.kind != WorkerEventKind::DATA) {
					ends++;
					continue;
				}
				taken_rows += event.chunk->size();
				int64_t chunk_sum = 0;
				for (auto value : event.chunk->data[0].ValidValues<int64_t>()) {
					chunk_sum += value.GetValue();
				}
				sum += chunk_sum;
			}
		});
	}
	for (auto &thread : threads) {
		thread.join();
	}
	const auto total = senders * batches * chunks_per_batch * rows;
	checks.Expect(stuck == 0, "a reader of a queue that several threads read waits for nothing");
	checks.Expect(taken_rows == total && sum == expected_sum && ends == senders,
	              "readers on " + std::to_string(readers) + " threads got " + std::to_string(taken_rows.load()) +
	                  " rows and " + std::to_string(ends.load()) + " ends, not " + std::to_string(total) + " and " +
	                  std::to_string(senders));
	checks.Expect(clean_ends == readers, "a reader saw the end while a batch was still being decoded");
}

//! auto over 8 batches of `chunks` and what it chooses for the batches after them
bool ChooseFor(vector<unique_ptr<DataChunk>> &chunks) {
	CompressionChooser chooser(WireCompression::AUTO);
	for (idx_t i = 0; i < CompressionChooser::SAMPLE_BATCHES; i++) {
		auto compress = chooser.Compress();
		auto batch = EncodeBatch(chunks, compress);
		chooser.Sampled(batch.compressed, batch.raw_bytes, batch.data.size(), batch.compress_ns);
	}
	return chooser.Compress();
}

void CheckCompressionChoice(Checks &checks) {
	const idx_t rows = STANDARD_VECTOR_SIZE;
	std::mt19937_64 random(42);
	vector<unique_ptr<DataChunk>> noise;
	vector<unique_ptr<DataChunk>> repeated;
	for (idx_t c = 0; c < 8; c++) {
		auto chunk = make_uniq<DataChunk>();
		chunk->Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT, LogicalType::DOUBLE}, rows);
		auto same = make_uniq<DataChunk>();
		same->Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT, LogicalType::VARCHAR}, rows);
		{
			auto numbers = FlatVector::Writer<int64_t>(chunk->data[0], rows);
			auto doubles = FlatVector::Writer<double>(chunk->data[1], rows);
			auto same_numbers = FlatVector::Writer<int64_t>(same->data[0], rows);
			auto same_text = FlatVector::Writer<string_t>(same->data[1], rows);
			for (idx_t r = 0; r < rows; r++) {
				numbers.WriteValue(int64_t(random()));
				doubles.WriteValue(double(random()) / 7.0);
				same_numbers.WriteValue(42);
				same_text.WriteValue(string_t("the same text on every row of the column"));
			}
		}
		chunk->CheckCardinality(rows);
		same->CheckCardinality(rows);
		noise.push_back(std::move(chunk));
		repeated.push_back(std::move(same));
	}
	checks.Expect(!ChooseFor(noise), "auto compresses random data");
	checks.Expect(ChooseFor(repeated), "auto does not compress repeated data");

	CompressionChooser chooser(WireCompression::AUTO);
	for (idx_t i = 0; i < CompressionChooser::SAMPLE_BATCHES; i++) {
		chooser.Compress();
		auto batch = EncodeBatch(noise, true);
		chooser.Sampled(batch.compressed, batch.raw_bytes, batch.data.size(), batch.compress_ns);
	}
	bool kept = true;
	for (idx_t i = 1; i < CompressionChooser::RUN_BATCHES; i++) {
		kept = kept && !chooser.Compress();
	}
	checks.Expect(kept && chooser.Compress(), "auto does not sample again after its run of batches");
	CompressionChooser lz4(WireCompression::LZ4);
	CompressionChooser none(WireCompression::NONE);
	checks.Expect(lz4.Compress() && !none.Compress(), "lz4 or none is not what it says");
}

//! Offers batches of `rows` rows until one is not taken; returns the rows taken
idx_t FillUp(SendBuffer &buffer, const InterruptState &interrupt, ChunkBatch &batch, idx_t rows, ChunkOffer &last) {
	idx_t sent = 0;
	for (idx_t i = 0; i < 64; i++) {
		batch = NumberBatch(rows, int64_t(sent));
		last = buffer.Offer(batch, interrupt);
		if (last != ChunkOffer::ACCEPTED) {
			break;
		}
		sent += rows;
	}
	return sent;
}

void CheckStream(ClientContext &context, Checks &checks) {
	auto &db = DatabaseInstance::GetDatabase(context);
	auto registry = make_shared_ptr<ReceiverRegistry>();
	auto server = make_uniq<RpcServer>(
	    db, "127.0.0.1", 0, "selftest-node", []() { return vector<std::pair<string, int64_t>>(); }, registry);
	auto address = server->Address();
	const idx_t rows = 1000;
	const idx_t batch_bytes = NumberBatch(rows, 0).data.size();

	// Backpressure: the reader takes nothing, so its node answers late and the sender's buffer fills up
	ReceiverKey key {"selftest-query", "reader-1"};
	auto queue = make_shared_ptr<ReceiveQueue>(1, 1);
	registry->Register(key, queue);
	const idx_t limit = 3 * batch_bytes + batch_bytes / 2;
	auto buffer = make_shared_ptr<SendBuffer>(address, key, "sender-1", limit);
	auto wakeup = make_shared_ptr<Wakeup>();
	shared_ptr<InterruptDoneSignalState> signal_state = wakeup;
	InterruptState interrupt {weak_ptr<InterruptDoneSignalState>(signal_state)};
	ChunkBatch batch;
	auto last = ChunkOffer::ACCEPTED;
	auto sent = FillUp(*buffer, interrupt, batch, rows, last);
	checks.Expect(last == ChunkOffer::BLOCKED, "a full buffer takes another batch");
	checks.Expect(sent == 3 * rows && buffer->QueuedBytes() <= limit,
	              "the buffer holds " + std::to_string(buffer->QueuedBytes()) + " bytes, over its limit");
	checks.Expect(WaitUntil([&]() { return queue->QueuedBytes() == 3 * batch_bytes; }),
	              "the batches in flight do not reach the receiver");
	std::this_thread::sleep_for(std::chrono::milliseconds(20));
	checks.Expect(!wakeup->Fired() && buffer->Offer(batch, interrupt) == ChunkOffer::BLOCKED,
	              "a sender is let go while its receiver takes nothing");

	WorkerEvent event;
	checks.Expect(NextEvent(*queue, event) == StreamPoll::EVENT && event.chunk && event.chunk->size() == rows,
	              "the receiver does not give the first batch");
	idx_t received = rows;
	checks.Expect(WaitUntil([&]() { return wakeup->Fired(); }), "a blocked sender is not woken once there is room");
	checks.Expect(buffer->Offer(batch, interrupt) == ChunkOffer::ACCEPTED, "a woken sender cannot send");
	sent += rows;

	// The end leaves only after every batch in flight is answered
	buffer->Finish(EndEvent("sender-1"));
	checks.Expect(buffer->Offer(batch, interrupt) == ChunkOffer::STOP, "a finished buffer takes another batch");
	std::this_thread::sleep_for(std::chrono::milliseconds(20));
	checks.Expect(queue->OpenSenders() == 1 && !buffer->Done(), "the end overtakes batches in flight");
	bool ended = false;
	bool data_after_end = false;
	while (true) {
		auto poll = NextEvent(*queue, event);
		if (poll != StreamPoll::EVENT) {
			checks.Expect(poll == StreamPoll::CLOSED, "the receiver does not end");
			break;
		}
		if (event.kind == WorkerEventKind::DATA) {
			data_after_end = data_after_end || ended;
			received += event.chunk->size();
		} else {
			ended = event.kind == WorkerEventKind::END_OF_STREAM && event.node_id == "sender-1";
		}
	}
	checks.Expect(ended && !data_after_end && received == sent, "the receiver had " + std::to_string(received) +
	                                                                " of " + std::to_string(sent) +
	                                                                " rows, then the end: " + std::to_string(ended));
	checks.Expect(WaitUntil([&]() { return buffer->Done(); }) && !buffer->Closed() && buffer->Error().empty(),
	              "a buffer is not done after its end: " + buffer->Error());

	// Chunks that arrive after the receiver closed are answered "closed"
	ReceiverKey late_key {"selftest-query", "reader-2"};
	registry->Register(late_key, make_shared_ptr<ReceiveQueue>(1, 1 << 20));
	registry->Close(late_key, "");
	bool closed = false;
	checks.Expect(!registry->Find(late_key, closed) && closed, "a closed receiver leaves no tombstone");
	auto late = make_shared_ptr<SendBuffer>(address, late_key, "sender-2", limit);
	batch = NumberBatch(rows, 0);
	checks.Expect(late->Offer(batch, interrupt) == ChunkOffer::ACCEPTED, "an empty buffer does not take a batch");
	checks.Expect(WaitUntil([&]() { return late->Done(); }) && late->Closed() && late->Error().empty(),
	              "a batch for a closed receiver is not answered \"closed\": " + late->Error());
	batch = NumberBatch(rows, 0);
	checks.Expect(late->Offer(batch, interrupt) == ChunkOffer::STOP, "a closed buffer takes another batch");
	auto unknown = make_shared_ptr<SendBuffer>(address, ReceiverKey {"selftest-query", "nobody"}, "sender-3", limit);
	batch = NumberBatch(rows, 0);
	unknown->Offer(batch, interrupt);
	checks.Expect(WaitUntil([&]() { return unknown->Done(); }) &&
	                  unknown->Error().find("has no receiver") != string::npos,
	              "a batch for an unknown receiver fails with: " + unknown->Error());

	// A sender of this process hands its chunks over as they are
	ReceiveQueue local(1, 1);
	auto chunk = NumberChunk(rows, 0);
	auto chunk_address = chunk.get();
	WorkerEvent data;
	data.node_id = "local";
	data.chunk = std::move(chunk);
	auto room = make_shared_ptr<std::atomic<bool>>(false);
	bool full = false;
	checks.Expect(local.PushLocal(
	                  std::move(data), [room]() { *room = true; }, full) &&
	                  full,
	              "a full queue takes no more of a local sender, or says nothing");
	checks.Expect(NextEvent(local, event) == StreamPoll::EVENT && event.chunk.get() == chunk_address,
	              "a chunk of this process is copied on its way");
	checks.Expect(*room, "a local sender is not told there is room");
	local.Finish("local", EndEvent("local"));
	checks.Expect(NextEvent(local, event) == StreamPoll::EVENT && event.kind == WorkerEventKind::END_OF_STREAM &&
	                  NextEvent(local, event) == StreamPoll::CLOSED,
	              "a local sender's end does not end the queue");

	// A reader cancels from the wake-up the arriving batch causes, which answers the held call on the spot
	ReceiverKey cancel_key {"selftest-query", "reader-3"};
	auto cancelled = make_shared_ptr<ReceiveQueue>(1, 1);
	registry->Register(cancel_key, cancelled);
	auto fired = make_shared_ptr<std::atomic<bool>>(false);
	auto weak_registry = weak_ptr<ReceiverRegistry>(registry);
	checks.Expect(cancelled->TryNext(event,
	                                 [weak_registry, cancel_key, fired]() {
		                                 auto owner = weak_registry.lock();
		                                 if (owner) {
			                                 owner->Close(cancel_key, "cancelled by the reader");
			                                 bool gone = false;
			                                 owner->Find(cancel_key, gone);
		                                 }
		                                 *fired = true;
	                                 }) == StreamPoll::PENDING,
	              "an empty queue has an event");
	auto cancel_sender = make_shared_ptr<SendBuffer>(address, cancel_key, "sender-4", limit);
	batch = NumberBatch(rows, 0);
	cancel_sender->Offer(batch, interrupt);
	checks.Expect(WaitUntil([&]() { return cancel_sender->Done(); }) && *fired && cancel_sender->Closed(),
	              "a cancel from the reader's wake-up does not answer the held call");
	checks.Expect(NextEvent(*cancelled, event) == StreamPoll::EVENT && event.kind == WorkerEventKind::EXCEPTION &&
	                  event.message == "cancelled by the reader" && NextEvent(*cancelled, event) == StreamPoll::CLOSED,
	              "a cancelled receiver does not say why");

	// A server that stops answers the calls it holds first
	ReceiverKey stop_key {"selftest-query", "reader-4"};
	auto stopped = make_shared_ptr<ReceiveQueue>(1, 1);
	registry->Register(stop_key, stopped);
	auto held = make_shared_ptr<SendBuffer>(address, stop_key, "sender-5", limit);
	FillUp(*held, interrupt, batch, rows, last);
	checks.Expect(WaitUntil([&]() { return stopped->QueuedBytes() == 3 * batch_bytes; }),
	              "the batches for a stopping server do not arrive");
	server.reset();
	checks.Expect(WaitUntil([&]() { return held->Done(); }) && held->Closed(),
	              "the calls a stopping server held are not answered \"closed\": " + held->Error());
	checks.Expect(NextEvent(*stopped, event) == StreamPoll::EVENT && event.kind == WorkerEventKind::EXCEPTION &&
	                  event.message.find("stopped serving") != string::npos,
	              "the reader of a stopping server is not told");
}

//! The plans of a few statements, as workers would get them: a worker runs the shapes the planner cuts and
//! refuses anything else
void CheckWorkerPlans(ClientContext &context, Checks &checks) {
	Connection connection(DatabaseInstance::GetDatabase(context));
	auto created = connection.Query("CREATE TEMP TABLE skein_selftest_plans (i INTEGER)");
	checks.Expect(!created->HasError(), "test setup: " + created->GetError());
	// a worker reads splits or files instead of a table: the scans of these plans are made such scans
	auto as_scans = [](LogicalOperator &op) {
		std::function<void(LogicalOperator &)> visit = [&](LogicalOperator &node) {
			if (node.type == LogicalOperatorType::LOGICAL_GET) {
				node.Cast<LogicalGet>().function = BoundTableFunction(GetSplitScanFunction());
			}
			for (auto &child : node.children) {
				visit(*child);
			}
		};
		visit(op);
	};
	auto refusal = [&](LogicalOperator &plan) {
		try {
			CheckWorkerPlan(plan, "selftest-node");
		} catch (std::exception &ex) {
			return ErrorData(ex).RawMessage();
		}
		return string();
	};
	for (auto &sql : {string("SELECT i FROM range(100) t(i) WHERE i % 7 = 3"),
	                  string("SELECT i % 3 AS k, sum(i), count(*) FROM range(100) t(i) WHERE i > 5 GROUP BY k"),
	                  string("SELECT DISTINCT i % 5 FROM range(100) t(i)"),
	                  string("SELECT i FROM range(100) t(i) ORDER BY i DESC LIMIT 3")}) {
		auto plan = connection.context->ExtractPlan(sql);
		as_scans(*plan);
		auto error = refusal(*plan);
		checks.Expect(error.empty(), "a worker refuses the plan of " + sql + ": " + error);
		auto table_function = connection.context->ExtractPlan(sql);
		checks.Expect(refusal(*table_function).find("does not run a sub-plan with table function range") !=
		                  string::npos,
		              "a worker runs a plan with another table function: " + sql);
	}
	for (auto &sql : {string("INSERT INTO skein_selftest_plans SELECT i FROM range(3) t(i)"),
	                  string("CREATE TABLE skein_selftest_created AS SELECT i FROM range(3) t(i)")}) {
		auto plan = connection.context->ExtractPlan(sql);
		as_scans(*plan);
		auto error = refusal(*plan);
		checks.Expect(error.find("skein: node selftest-node does not run a sub-plan with") != string::npos,
		              "a worker runs " + sql + ": " + error);
	}
}

//! Tells every node to wait until Release(), then hands out one split; fails once Break() was called. Keeps what
//! the nodes reported they read.
class HeldDistributor : public SplitDistributor {
public:
	TaskReply OnTaskRequest(const string &, const string &scan_id, idx_t) override {
		if (broken) {
			throw IOException("boom: the manifests cannot be read");
		}
		TaskReply reply;
		if (!released) {
			reply.status = TaskReplyStatus::WAIT;
			return reply;
		}
		if (!handed.exchange(true)) {
			SplitDesc split;
			split.split_id = 7;
			split.scan_id = scan_id;
			split.file_path = "s3://lake/t/data/7.parquet";
			reply.splits.push_back(std::move(split));
			reply.status = TaskReplyStatus::SPLITS;
		}
		return reply;
	}
	void OnNodeSeen(const string &) override {
	}
	void OnNodeBusy(const string &) override {
	}
	void Drain() override {
	}
	void OnNodeRead(const string &node_id, const string &scan_id, idx_t rows, idx_t bytes) override {
		lock_guard<mutex> guard(lock);
		read = node_id + " " + scan_id + " " + std::to_string(rows) + " " + std::to_string(bytes);
	}
	void OnChange(std::function<void()> callback) override {
		lock_guard<mutex> guard(lock);
		on_change = std::move(callback);
	}
	void Release() {
		released = true;
		Changed();
	}
	void Break() {
		broken = true;
		Changed();
	}
	string Read() {
		lock_guard<mutex> guard(lock);
		return read;
	}

private:
	void Changed() {
		std::function<void()> callback;
		{
			lock_guard<mutex> guard(lock);
			callback = on_change;
		}
		if (callback) {
			callback();
		}
	}

	std::atomic<bool> released {false};
	std::atomic<bool> broken {false};
	std::atomic<bool> handed {false};
	mutex lock;
	string read;
	std::function<void()> on_change;
};

//! Renews the secret of a worker that holds the "expired" credentials, and no other
class RenewingSecrets : public SecretSource {
public:
	SecretDesc Renew(const string &type, const string &name, const string &fingerprint) override {
		if (fingerprint != "expired") {
			throw InvalidInputException("the catalog refuses to renew %s", name);
		}
		SecretDesc secret;
		secret.type = type;
		secret.name = name;
		secret.scopes = {"s3://lake"};
		secret.options["key_id"] = Value("renewed");
		return secret;
	}
};

//! A worker's calls to its initiator: a split request the initiator cannot answer yet is held, while what the
//! worker reports it read arrives; it is answered once the distributor has something. A scan that is over says
//! it has nothing; a distributor that fails fails the worker; a cancelled worker stops waiting. Secrets are renewed.
void CheckWorkerCalls(ClientContext &context, Checks &checks) {
	auto &db = DatabaseInstance::GetDatabase(context);
	auto scans = make_shared_ptr<ScanRegistry>();
	RpcServer server(
	    db, "127.0.0.1", 0, "selftest-node", []() { return vector<std::pair<string, int64_t>>(); },
	    make_shared_ptr<ReceiverRegistry>(), nullptr, scans);
	auto distributor = make_shared_ptr<HeldDistributor>();
	auto service = make_shared_ptr<SplitService>(distributor);
	scans->Register("selftest-scan",
	                make_shared_ptr<ScanEndpoint>(distributor, service, make_shared_ptr<RenewingSecrets>()));
	auto counters = make_shared_ptr<ServerCounters>();
	auto failures = make_shared_ptr<std::atomic<int>>(0);
	auto failure = make_shared_ptr<string>();
	auto source = make_shared_ptr<RpcTaskSource>(server.Address(), "selftest-scan", "w1", counters,
	                                             [failures, failure](const string &error) {
		                                             *failure = error;
		                                             (*failures)++;
	                                             });
	auto ask = [](RpcTaskSource &from, std::promise<TaskSourceResult> &promise) {
		from.RequestAsync("scan", 1, [&promise](TaskSourceResult result) { promise.set_value(std::move(result)); });
		return promise.get_future();
	};

	std::promise<TaskSourceResult> held;
	auto held_answer = ask(*source, held);
	auto waited = held_answer.wait_for(std::chrono::milliseconds(50)) == std::future_status::timeout;
	checks.Expect(waited, "a split request the initiator cannot answer yet is answered at once");
	source->SplitRead("scan", 10, 100);
	checks.Expect(WaitUntil([&]() { return distributor->Read() == "w1 scan 10 100"; }),
	              "what a waiting worker read does not reach its initiator: " + distributor->Read());
	distributor->Release();
	checks.Expect(held_answer.wait_for(std::chrono::seconds(10)) == std::future_status::ready,
	              "a held split request is not answered once there are splits");
	auto result = held_answer.get();
	checks.Expect(result.splits.size() == 1 && result.splits[0].split_id == 7 && !result.exhausted &&
	                  result.splits[0].file_path == "s3://lake/t/data/7.parquet",
	              "a held split request does not get the split");
	std::promise<TaskSourceResult> last;
	auto last_answer = ask(*source, last);
	checks.Expect(last_answer.wait_for(std::chrono::seconds(10)) == std::future_status::ready &&
	                  last_answer.get().exhausted && *failures == 0,
	              "a worker is not told the scan is exhausted");
	rpc::ExecResponse response;
	source->Reads(response);
	checks.Expect(response.reads_size() == 1 && response.reads(0).rows() == 10 && response.reads(0).splits() == 1,
	              "a worker does not keep what it read for its answer");

	// a scan that is over
	auto over = make_shared_ptr<RpcTaskSource>(server.Address(), "no-such-scan", "w1", counters,
	                                           [failures](const string &) { (*failures)++; });
	std::promise<TaskSourceResult> nothing;
	auto nothing_answer = ask(*over, nothing);
	checks.Expect(nothing_answer.wait_for(std::chrono::seconds(10)) == std::future_status::ready &&
	                  nothing_answer.get().exhausted && *failures == 0,
	              "a worker of a scan that is over is not told it is exhausted");

	// a cancelled worker stops waiting, and does not fail
	auto stuck = make_shared_ptr<HeldDistributor>();
	auto stuck_service = make_shared_ptr<SplitService>(stuck);
	scans->Register("stuck-scan", make_shared_ptr<ScanEndpoint>(stuck, stuck_service, nullptr));
	auto cancelled = make_shared_ptr<RpcTaskSource>(server.Address(), "stuck-scan", "w2", counters,
	                                                [failures](const string &) { (*failures)++; });
	std::promise<TaskSourceResult> given_up;
	auto given_up_answer = ask(*cancelled, given_up);
	checks.Expect(given_up_answer.wait_for(std::chrono::milliseconds(50)) == std::future_status::timeout,
	              "test setup: the request was not held");
	cancelled->Cancel();
	checks.Expect(given_up_answer.wait_for(std::chrono::seconds(10)) == std::future_status::ready &&
	                  given_up_answer.get().exhausted && *failures == 0,
	              "a cancelled worker goes on waiting for splits, or fails");

	// a distributor that fails fails the worker, which must not end as if it had read everything
	distributor->Break();
	std::promise<TaskSourceResult> broken;
	auto broken_answer = ask(*source, broken);
	checks.Expect(broken_answer.wait_for(std::chrono::seconds(10)) == std::future_status::ready &&
	                  broken_answer.get().exhausted && *failures == 1 &&
	                  failure->find("boom: the manifests cannot be read") != string::npos,
	              "a failed split request does not fail the worker: " + *failure);

	// secrets
	RpcSecretSource secrets(server.Address(), "selftest-scan", counters);
	auto renewed = secrets.Renew("s3", "lake", "expired");
	checks.Expect(renewed.name == "lake" && renewed.options["key_id"] == Value("renewed") &&
	                  counters->secret_renewals == 1,
	              "a secret is not renewed through the initiator");
	string refused;
	try {
		secrets.Renew("s3", "lake", "current");
	} catch (std::exception &ex) {
		refused = ErrorData(ex).RawMessage();
	}
	checks.Expect(refused.find("could not renew the s3 secret \"lake\"") != string::npos &&
	                  refused.find("the catalog refuses to renew lake") != string::npos,
	              "a secret the initiator cannot renew fails with: " + refused);

	stuck_service->Stop();
	service->Stop();
	scans->Unregister("selftest-scan");
	scans->Unregister("stuck-scan");
}

//! A shuffled sub-query is prepared before it runs: its receiver is registered at once, and dropped again when
//! ExecSubquery does not come in time or CancelSubquery comes instead. A sub-query that cannot run is not kept,
//! and ExecSubquery does not run one that was not prepared.
void CheckPrepared(ClientContext &context, Checks &checks) {
	auto &db = DatabaseInstance::GetDatabase(context);
	auto counters = make_shared_ptr<ServerCounters>();
	auto host = make_shared_ptr<SubqueryHost>(db, "selftest-node", counters);
	RpcServer server(
	    db, "127.0.0.1", 0, "selftest-node", []() { return vector<std::pair<string, int64_t>>(); },
	    make_shared_ptr<ReceiverRegistry>(), host);
	auto channel = ChannelCache::Get(server.Address());
	// (where a prepared sub-query registers its receiver: the database's)
	auto receivers = ReceiverRegistry::Get(db);
	auto exchanges = ExchangeRegistry::Get(db);
	auto open_before = exchanges->Size();

	auto request_of = [&](const string &exchange_id, bool twice) {
		SubqueryRequest request;
		request.query_id = UUID::ToString(UUID::GenerateRandomUUID());
		request.plan = "plan";
		request.output_types = {LogicalType::BIGINT};
		auto build = LocalBuild(string());
		request.protocol_version = build.protocol_version;
		request.duckdb_source_id = build.duckdb_source_id;
		request.skein_version = build.skein_version;
		request.reply_address = server.Address();
		request.exchange = make_uniq<ExchangeSpec>();
		auto &spec = *request.exchange;
		spec.exchange_id = exchange_id;
		spec.worker_id = "selftest-node";
		spec.key_count = 1;
		spec.bucket_count = 1;
		spec.bucket = 0;
		spec.stage_types = {LogicalType::BIGINT};
		spec.final_plan = "final";
		spec.producers.push_back({"selftest-node", server.Address()});
		if (twice) {
			spec.producers.push_back({"selftest-node", server.Address()});
		}
		return EncodeSubquery(request);
	};
	auto prepare = [&](const string &subquery_id, const string &request, rpc::PrepareResponse &response) {
		brpc::Controller cntl;
		PrepareCall(cntl, RPC_STATUS_TIMEOUT_MS);
		rpc::PrepareRequest call;
		call.set_subquery_id(subquery_id);
		call.set_worker_id("selftest-node");
		cntl.request_attachment().append(request);
		rpc::SkeinService_Stub stub(channel.get());
		stub.PrepareSubquery(&cntl, &call, &response, nullptr);
		return cntl.Failed() ? cntl.ErrorText() : string();
	};
	auto registered = [&](const string &exchange_id) {
		bool closed = false;
		return receivers->Find(ReceiverKey {exchange_id, ExchangeReceiverId(0)}, closed) != nullptr;
	};

	// prepared and never run: dropped once it expires
	host->SetPreparedTtl(100);
	auto expiring = UUID::ToString(UUID::GenerateRandomUUID());
	rpc::PrepareResponse response;
	auto failed = prepare("expiring/0/selftest-node", request_of(expiring, false), response);
	checks.Expect(failed.empty() && !response.has_error_type() && host->PreparedCount() == 1 && registered(expiring) &&
	                  exchanges->Size() == open_before + 1,
	              "a prepared sub-query did not register its receiver: " + failed + response.error());
	checks.Expect(WaitUntil([&]() { return host->PreparedCount() == 0; }),
	              "a prepared sub-query that never ran did not expire");
	bool closed = false;
	// (the expired one is dropped just after it leaves the list)
	checks.Expect(WaitUntil([&]() {
		              return !receivers->Find(ReceiverKey {expiring, ExchangeReceiverId(0)}, closed) && closed &&
		                     exchanges->Size() == open_before;
	              }),
	              "an expired sub-query left its receiver or its exchange open");

	// prepared, then cancelled
	host->SetPreparedTtl(SubqueryHost::PREPARED_TTL_MS);
	auto cancelled = UUID::ToString(UUID::GenerateRandomUUID());
	rpc::PrepareResponse kept;
	failed = prepare("cancelled/0/selftest-node", request_of(cancelled, false), kept);
	checks.Expect(failed.empty() && !kept.has_error_type() && registered(cancelled),
	              "a sub-query was not prepared: " + failed + kept.error());
	CancelRemoteSubquery(server.Address(), "cancelled/0/selftest-node");
	checks.Expect(WaitUntil([&]() {
		              return host->PreparedCount() == 0 && !registered(cancelled) && exchanges->Size() == open_before;
	              }),
	              "CancelSubquery did not drop a prepared sub-query");

	// one that cannot run is not kept
	rpc::PrepareResponse refused;
	failed = prepare("twice/0/selftest-node", request_of(UUID::ToString(UUID::GenerateRandomUUID()), true), refused);
	checks.Expect(failed.empty() && refused.has_error_type() &&
	                  refused.error().find("lists producer selftest-node twice") != string::npos &&
	                  host->PreparedCount() == 0 && exchanges->Size() == open_before,
	              "a sub-query that cannot run was prepared: " + refused.error());

	// ExecSubquery runs no shuffled sub-query that was not prepared
	{
		brpc::Controller cntl;
		PrepareCall(cntl, -1);
		rpc::ExecRequest call;
		call.set_subquery_id("unprepared/0/selftest-node");
		call.set_worker_id("selftest-node");
		cntl.request_attachment().append(request_of(UUID::ToString(UUID::GenerateRandomUUID()), false));
		rpc::ExecResponse answer;
		rpc::SkeinService_Stub stub(channel.get());
		stub.ExecSubquery(&cntl, &call, &answer, nullptr);
		checks.Expect(!cntl.Failed() && answer.has_error_type() &&
		                  answer.error().find("has no prepared sub-query unprepared/0/selftest-node") != string::npos,
		              "a shuffled sub-query ran without being prepared: " + cntl.ErrorText() + answer.error());
	}
	host->Stop();
}

} // namespace

string RunTransportSelftest(ClientContext &context) {
	Checks checks;
	CheckCrc32c(checks);
	CheckCredentials(checks);
	CheckHealth(checks);
	CheckServer(context, checks);
	CheckRoundTrip(checks);
	CheckCompressionChoice(checks);
	CheckParallelReaders(checks);
	CheckStream(context, checks);
	CheckWorkerPlans(context, checks);
	CheckWorkerCalls(context, checks);
	CheckPrepared(context, checks);
	return "ok: " + std::to_string(checks.passed) + " checks";
}

} // namespace skein
