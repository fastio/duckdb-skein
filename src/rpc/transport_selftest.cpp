// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/rpc/transport_selftest.hpp"

#include "skein/errors.hpp"
#include "skein/exec/chunk_batch.hpp"
#include "skein/exec/exchange.hpp"
#include "skein/exec/receiver.hpp"
#include "skein/exec/remote_worker.hpp"
#include "skein/exec/rpc_worker.hpp"
#include "skein/exec/scheduler.hpp"
#include "skein/exec/send_buffer.hpp"
#include "skein/exec/subplan.hpp"
#include "skein/exec/worker_stream.hpp"
#include "skein/planner/plan_codec.hpp"
#include "skein/split/split_scan.hpp"
#include "skein/rpc/node_health.hpp"
#include "skein/rpc/protocol.hpp"
#include "skein/rpc/rpc_auth.hpp"
#include "skein/rpc/rpc_channels.hpp"
#include "skein/rpc/rpc_pool.hpp"
#include "skein/rpc/rpc_server.hpp"
#include "skein/rpc/rpc_tls.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/parser/statement/logical_plan_statement.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

#include "skein_rpc.pb.h"

#include "butil/crc32c.h"
#include <brpc/errno.pb.h>
#include <bthread/bthread.h>
#include <gflags/gflags.h>
#include <lz4.h>

#include <chrono>
#include <cstdlib>
#include <unistd.h>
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

//! Two nodes of a scan under one name are refused, and so is a node named as the workers of this process are
void CheckNodeNames(Checks &checks) {
	auto named = [](const string &host, const string &node_id) {
		NodeStatus status;
		status.address.host = host;
		status.address.port = 47900;
		status.node_id = node_id;
		return status;
	};
	auto refused = [](const vector<NodeStatus> &nodes) {
		try {
			CheckNodeIds(nodes);
		} catch (InvalidInputException &ex) {
			return string(ErrorData(ex).RawMessage());
		}
		return string();
	};
	checks.Expect(refused({}).empty() && refused({named("a", "node-47900"), named("b", "b")}).empty(),
	              "nodes with names of their own are refused");
	auto twice = refused({named("a", "node-47900"), named("b", "b"), named("c", "node-47900")});
	checks.Expect(twice.find("a:47900 and c:47900 are both named node-47900") != string::npos,
	              "two nodes under one name are taken for one: " + twice);
	auto local = refused({named("a", "local-0")});
	checks.Expect(local.find("a:47900 is named local-0") != string::npos,
	              "a node named as a worker of this process is taken for one: " + local);
}

//! The error of another node is thrown with its type, but for a FATAL one, which would close this database too
void CheckRemoteErrors(Checks &checks) {
	auto thrown = [](ExceptionType type, string &message) {
		try {
			ThrowRemoteError(EnumUtil::ToString(type), "boom");
		} catch (std::exception &ex) {
			ErrorData error(ex);
			message = error.RawMessage();
			return error.Type();
		}
		return ExceptionType::INVALID;
	};
	string message;
	checks.Expect(thrown(ExceptionType::OUT_OF_MEMORY, message) == ExceptionType::OUT_OF_MEMORY && message == "boom",
	              "the error of another node changes its type");
	checks.Expect(thrown(ExceptionType::INTERRUPT, message) == ExceptionType::INTERRUPT,
	              "the interrupt of another node changes its type");
	checks.Expect(thrown(ExceptionType::FATAL, message) == ExceptionType::IO &&
	                  message.find("fatal error") != string::npos && message.find("boom") != string::npos,
	              "the fatal error of another node invalidates this database: " + message);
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
	auto channel = ChannelCache::Get(server.Address(), ChannelKind::CONTROL);
	checks.Expect(channel == ChannelCache::Get(server.Address(), ChannelKind::CONTROL), "a node gets a second channel");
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

//! The TLS files of this process for as long as it lives, then none again
struct TlsForNow {
	TlsForNow(const string &cert, const string &key, const string &ca) {
		ClusterTls::Set(TlsFile::CERT, cert);
		ClusterTls::Set(TlsFile::KEY, key);
		ClusterTls::Set(TlsFile::CA, ca);
	}
	~TlsForNow() {
		ClusterTls::Set(TlsFile::CERT, string());
		ClusterTls::Set(TlsFile::KEY, string());
		ClusterTls::Set(TlsFile::CA, string());
	}
};

string CheckedTlsError() {
	try {
		ClusterTls::Checked();
	} catch (std::exception &ex) {
		return ErrorData(ex).RawMessage();
	}
	return string();
}

//! Whether a Status call to `address` is served over a connection of its own with these TLS files (none: no TLS)
bool StatusOver(const string &address, const TlsFiles *files, string &error) {
	SecretAuthenticator self("selftest-client");
	brpc::ChannelOptions options;
	options.protocol = "baidu_std";
	options.connection_type = "single";
	options.connection_group = "tls-selftest-" + UUID::ToString(UUID::GenerateRandomUUID());
	options.connect_timeout_ms = RPC_CONNECT_TIMEOUT_MS;
	options.timeout_ms = 5000;
	options.max_retry = 0;
	options.auth = &self;
	if (files) {
		ApplyTls(options, *files);
	}
	brpc::Channel channel;
	if (channel.Init(address.c_str(), &options) != 0) {
		error = "the channel cannot be opened";
		return false;
	}
	rpc::StatusResponse response;
	brpc::Controller cntl;
	const bool served = CallStatus(channel, response, cntl);
	error = served ? string() : CallError(cntl, address);
	return served;
}

void CheckTls(ClientContext &context, Checks &checks) {
	auto &db = DatabaseInstance::GetDatabase(context);
	auto &fs = FileSystem::GetFileSystem(db);
	auto tmp = getenv("TMPDIR");
	auto directory = string(tmp && *tmp ? tmp : "/tmp") + "/skein_tls_selftest_XXXXXX";
	checks.Expect(mkdtemp(&directory[0]) != nullptr, "no directory for the certificates under " + directory);
	WriteTestCertificates(directory);
	const auto node = directory + "/node.pem", node_key = directory + "/node.key";
	const auto ca = directory + "/node_ca.pem", stranger_ca = directory + "/stranger_ca.pem";
	const auto stranger = directory + "/stranger.pem", stranger_key = directory + "/stranger.key";
	string error;
	try {
		// Half of the settings, and files that do not belong together, are said before anything connects
		{
			TlsForNow some(node, string(), ca);
			checks.Expect(CheckedTlsError().find("skein_tls_key_file is not set") != string::npos,
			              "TLS without a key says: " + CheckedTlsError());
		}
		{
			TlsForNow mixed(node, stranger_key, ca);
			checks.Expect(CheckedTlsError().find("is not the one of the certificate") != string::npos,
			              "a key of another certificate says: " + CheckedTlsError());
		}
		{
			TlsForNow missing(node, node_key, directory + "/none.pem");
			checks.Expect(CheckedTlsError().find("skein_tls_ca_file") != string::npos,
			              "a CA file that is not there says: " + CheckedTlsError());
		}
		checks.Expect(ClusterTls::Checked() == nullptr, "TLS is left on");

		TlsForNow tls(node, node_key, ca);
		RpcServer server(
		    db, "127.0.0.1", 0, "selftest-tls",
		    []() {
			    vector<std::pair<string, int64_t>> counters;
			    return counters;
		    },
		    make_shared_ptr<ReceiverRegistry>());
		// Through the channel every call of this process uses
		auto channel = ChannelCache::Get(server.Address(), ChannelKind::CONTROL);
		rpc::StatusResponse response;
		brpc::Controller cntl;
		checks.Expect(CallStatus(*channel, response, cntl), "Status over TLS fails: " + cntl.ErrorText());
		checks.Expect(response.node_id() == "selftest-tls", "Status over TLS comes from another node");

		TlsFiles own {node, node_key, ca};
		checks.Expect(StatusOver(server.Address(), &own, error), "a connection with the node's files fails: " + error);
		// Not without TLS, with the right secret or not
		checks.Expect(!StatusOver(server.Address(), nullptr, error), "a connection without TLS is served");
		// Not with a certificate of another CA
		TlsFiles other_cert {stranger, stranger_key, ca};
		checks.Expect(!StatusOver(server.Address(), &other_cert, error),
		              "a peer with a certificate of another CA is served");
		// And a node does not talk to a server whose certificate its CA did not sign
		TlsFiles other_ca {node, node_key, stranger_ca};
		checks.Expect(!StatusOver(server.Address(), &other_ca, error),
		              "a server with a certificate of another CA is trusted");
		checks.Expect(error.find("TLS") != string::npos, "a server that is not trusted fails with: " + error);
	} catch (...) {
		fs.RemoveDirectory(directory);
		throw;
	}
	fs.RemoveDirectory(directory);
	// A server without TLS does not serve a node that uses it
	RpcServer plain(
	    db, "127.0.0.1", 0, "selftest-plain",
	    []() {
		    vector<std::pair<string, int64_t>> counters;
		    return counters;
	    },
	    make_shared_ptr<ReceiverRegistry>());
	checks.Expect(StatusOver(plain.Address(), nullptr, error), "a connection without TLS fails: " + error);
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

//! An end in order that arrives before some of its sender's batches is held until they are there: the reader gets
//! them all, in either order of the queue, and the end after them
void CheckHeldEnd(Checks &checks) {
	const idx_t rows = 100;
	for (auto order : {ReceiveOrder::ARRIVAL, ReceiveOrder::PER_SENDER}) {
		const string name = order == ReceiveOrder::ARRIVAL ? "arrival" : "per sender";
		ReceiveQueue queue(2, 1 << 20, 0, "", order);
		// "a" sent two batches and ended; its second batch and then its end overtake its first one
		queue.Enqueue("a", NumberBatch(rows, 100), [](bool) {}, optional_idx(1));
		queue.Finish("a", EndEvent("a"), optional_idx(2));
		checks.Expect(queue.OpenSenders() == 2, name + ": an end is taken before the batches it counts");
		queue.Enqueue("a", NumberBatch(rows, 0), [](bool) {}, optional_idx(0));
		checks.Expect(queue.OpenSenders() == 1, name + ": an end is not taken once its batches are there");
		// "b" sent none: its end counts at once; a second end of a sender is ignored
		queue.Finish("b", EndEvent("b"), optional_idx(0));
		queue.Finish("a", EndEvent("a"), optional_idx(2));
		checks.Expect(queue.OpenSenders() == 0, name + ": an end of no batches is held");
		idx_t a_rows = 0;
		bool a_ended = false;
		bool data_after_end = false;
		WorkerEvent event;
		auto next = [&](const string &sender) {
			if (order == ReceiveOrder::ARRIVAL) {
				return NextEvent(queue, event);
			}
			return queue.TryNextOf(sender, event, []() {});
		};
		// (with ARRIVAL the end of "b" is among them)
		for (idx_t i = 0; i < 4 && !a_ended; i++) {
			if (next("a") != StreamPoll::EVENT) {
				break;
			}
			if (event.node_id != "a") {
				continue;
			}
			if (event.kind == WorkerEventKind::DATA) {
				data_after_end = data_after_end || a_ended;
				a_rows += event.chunk->size();
			} else {
				a_ended = event.kind == WorkerEventKind::END_OF_STREAM;
			}
		}
		checks.Expect(a_ended && !data_after_end && a_rows == 2 * rows,
		              name + ": the reader had " + std::to_string(a_rows) + " rows of a, then its end: " +
		                  std::to_string(a_ended));
		// an exception is not held: it ends the sender at once, and what it still sends is refused
		ReceiveQueue failing(1, 1 << 20, 0, "", order);
		WorkerEvent error;
		error.node_id = "c";
		error.kind = WorkerEventKind::EXCEPTION;
		error.exception_type = "IO";
		error.message = "selftest";
		failing.Finish("c", std::move(error), optional_idx(3));
		bool refused = false;
		failing.Enqueue("c", NumberBatch(rows, 0), [&](bool closed) { refused = closed; }, optional_idx(0));
		checks.Expect(failing.OpenSenders() == 0 && refused, name + ": an exception waits for the batches before it");
	}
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
	{
		// what is sent compressed is the size of the bytes, then exactly what lz4 makes of them
		string raw;
		EncodeBatch(chunks, false).data.copy_to(&raw);
		auto packed = EncodeBatch(chunks, true);
		string sent;
		packed.data.copy_to(&sent);
		const idx_t size_bytes = 4;
		uint32_t claimed = 0;
		for (idx_t i = 0; i < size_bytes && i < sent.size(); i++) {
			claimed |= uint32_t(uint8_t(sent[i])) << (8 * i);
		}
		checks.Expect(packed.compressed && packed.raw_bytes == raw.size() && sent.size() > size_bytes &&
		                  claimed == raw.size(),
		              "a compressed batch does not start with the size of its bytes");
		string expected(NumericCast<idx_t>(LZ4_compressBound(NumericCast<int>(raw.size()))), '\0');
		auto written = LZ4_compress_default(raw.data(), &expected[0], NumericCast<int>(raw.size()),
		                                    NumericCast<int>(expected.size()));
		expected.resize(NumericCast<idx_t>(MaxValue<int>(written, 0)));
		checks.Expect(written > 0 && sent.size() > size_bytes && sent.substr(size_bytes) == expected,
		              "a compressed batch is not what lz4 makes of its bytes");
	}
	{
		// bytes that lz4 cannot make smaller go out as they are
		const idx_t noise_rows = 300;
		std::mt19937_64 noise(42);
		auto chunk = make_uniq<DataChunk>();
		chunk->Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT}, noise_rows);
		{
			auto writer = FlatVector::Writer<int64_t>(chunk->data[0], noise_rows);
			for (idx_t i = 0; i < noise_rows; i++) {
				writer.WriteValue(int64_t(noise()));
			}
		}
		chunk->CheckCardinality(noise_rows);
		vector<unique_ptr<DataChunk>> noisy;
		noisy.push_back(std::move(chunk));
		auto plain = EncodeBatch(noisy, false);
		auto tried = EncodeBatch(noisy, true);
		checks.Expect(!tried.compressed && tried.compress_ns > 0 && tried.raw_bytes == plain.raw_bytes &&
		                  tried.data.equals(plain.data),
		              "a batch that does not compress is not sent as it is");
		vector<unique_ptr<DataChunk>> back;
		DecodeBatch(tried.data, tried.compressed, back);
		bool same = back.size() == 1 && back[0]->size() == noise_rows;
		for (idx_t r = 0; same && r < noise_rows; r++) {
			same = Value::NotDistinctFrom(back[0]->GetValue(0, r), noisy[0]->GetValue(0, r));
		}
		checks.Expect(same, "a batch that does not compress changes on the way");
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

	// The end leaves with batches in flight, and the receiver gives it after them; the buffer is done only once
	// they are answered
	buffer->Finish(EndEvent("sender-1"));
	checks.Expect(buffer->Offer(batch, interrupt) == ChunkOffer::STOP, "a finished buffer takes another batch");
	std::this_thread::sleep_for(std::chrono::milliseconds(20));
	checks.Expect(!buffer->Done(), "a buffer is done while its batches are not answered");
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

//! Offers `count` batches of `rows` rows each, numbered on from `first`; false when one is not taken
bool OfferBatches(SendBuffer &buffer, const InterruptState &interrupt, idx_t count, idx_t rows, idx_t &first) {
	for (idx_t i = 0; i < count; i++) {
		auto batch = NumberBatch(rows, int64_t(first));
		if (buffer.Offer(batch, interrupt) != ChunkOffer::ACCEPTED) {
			return false;
		}
		first += rows;
	}
	return true;
}

//! Reads `queue` to its end, adding its rows to `received`: whether the end of `sender` came after all of them.
//! Calls in flight together arrive in any order, so the order of the batches is not looked at.
bool DrainToEnd(ReceiveQueue &queue, const string &sender, idx_t &received) {
	bool ended = false;
	bool data_after_end = false;
	WorkerEvent event;
	while (NextEvent(queue, event) == StreamPoll::EVENT) {
		if (event.kind == WorkerEventKind::DATA) {
			data_after_end = data_after_end || ended;
			received += event.chunk->size();
		} else {
			ended = event.kind == WorkerEventKind::END_OF_STREAM && event.node_id == sender;
		}
	}
	return ended && !data_after_end;
}

//! What a sender has in calls that are not answered is bounded by bytes, not by a number of calls
void CheckSendWindow(ClientContext &context, Checks &checks) {
	auto &db = DatabaseInstance::GetDatabase(context);
	auto registry = make_shared_ptr<ReceiverRegistry>();
	RpcServer server(
	    db, "127.0.0.1", 0, "selftest-node", []() { return vector<std::pair<string, int64_t>>(); }, registry);
	shared_ptr<InterruptDoneSignalState> signal_state = make_shared_ptr<Wakeup>();
	InterruptState interrupt {weak_ptr<InterruptDoneSignalState>(signal_state)};
	const idx_t buffer_limit = 64ULL * 1024 * 1024;
	const idx_t megabyte = 1024 * 1024;
	// batches of about 256 KB, of which four fit into a megabyte and five do not
	const idx_t rows = 32000;
	const idx_t batch_bytes = NumberBatch(rows, 0).data.size();
	checks.Expect(4 * batch_bytes <= megabyte && 5 * batch_bytes > megabyte,
	              "test setup: a batch of " + std::to_string(batch_bytes) + " bytes");
	WorkerEvent event;

	// The readers take nothing, so every call is held: what is in flight is what the window lets through
	auto held_in_flight = [&](const string &name, idx_t window, idx_t offered, idx_t expected) {
		ReceiverKey key {"selftest-window", name};
		auto queue = make_shared_ptr<ReceiveQueue>(1, 1);
		registry->Register(key, queue);
		auto buffer = make_shared_ptr<SendBuffer>(server.Address(), key, name, buffer_limit, window);
		idx_t sent = 0;
		checks.Expect(OfferBatches(*buffer, interrupt, offered, rows, sent),
		              "a buffer far from its limit refuses a batch");
		checks.Expect(WaitUntil([&]() { return queue->QueuedBytes() == expected * batch_bytes; }),
		              "with a window of " + std::to_string(window) + " bytes " +
		                  std::to_string(queue->QueuedBytes() / batch_bytes) + " batches reach a receiver that " +
		                  "answers none, not " + std::to_string(expected));
		std::this_thread::sleep_for(std::chrono::milliseconds(20));
		checks.Expect(queue->QueuedBytes() == expected * batch_bytes &&
		                  buffer->InFlightBytes() == expected * batch_bytes &&
		                  buffer->QueuedBytes() == offered * batch_bytes,
		              "with a window of " + std::to_string(window) + " bytes " +
		                  std::to_string(buffer->InFlightBytes()) + " bytes are in flight");

		// The end leaves once every batch has left, those that wait for the window too; the receiver gives it after
		// them
		buffer->Finish(EndEvent(name));
		std::this_thread::sleep_for(std::chrono::milliseconds(20));
		checks.Expect(!buffer->Done(), "a buffer is done while its batches are not answered");
		checks.Expect(offered == expected || queue->OpenSenders() == 1,
		              "the end leaves before the batches that wait for the window");
		checks.Expect(NextEvent(*queue, event) == StreamPoll::EVENT && event.kind == WorkerEventKind::DATA,
		              "the receiver does not give the first batch");
		idx_t received = event.chunk->size();
		if (offered > expected) {
			// one answer makes room for one batch, and the end still waits behind it
			checks.Expect(WaitUntil([&]() { return queue->QueuedBytes() == expected * batch_bytes; }),
			              "an answered call does not let the next batch through");
			checks.Expect(buffer->InFlightBytes() == expected * batch_bytes && queue->OpenSenders() == 1,
			              "more than the window is in flight after an answer, or the end is");
		}
		checks.Expect(DrainToEnd(*queue, name, received) && received == sent,
		              "the receiver had " + std::to_string(received) + " of " + std::to_string(sent) +
		                  " rows, and the end not after them");
		checks.Expect(WaitUntil([&]() { return buffer->Done(); }) && buffer->Error().empty() &&
		                  buffer->InFlightBytes() == 0 && buffer->QueuedBytes() == 0,
		              "a buffer is not done after its end: " + buffer->Error());
		registry->Close(key, "");
	};

	const idx_t default_fit = DEFAULT_WINDOW_BYTES / batch_bytes;
	checks.Expect(default_fit > 4 && default_fit * batch_bytes <= DEFAULT_WINDOW_BYTES,
	              "test setup: the default window holds " + std::to_string(default_fit) + " batches");
	held_in_flight("default", DEFAULT_WINDOW_BYTES, default_fit + 8, default_fit);
	// four calls of 256 KB, as before the window was counted in bytes
	held_in_flight("megabyte", megabyte, 12, 4);
	// a window smaller than a batch: an empty one still takes a batch, one at a time
	held_in_flight("small", batch_bytes / 2, 3, 1);
	held_in_flight("one", 1, 3, 1);

	// The senders of one receiver share what it takes: each has the lower of the window and its share, which is
	// never less than a batch; a sender that does not know how many they are keeps the window
	const idx_t mib = megabyte;
	checks.Expect(SenderWindow(8 * mib, 32 * mib, 4) == 8 * mib, "four senders did not keep their window");
	checks.Expect(SenderWindow(8 * mib, 32 * mib, 16) == 2 * mib, "16 senders did not share the receiver's limit");
	checks.Expect(SenderWindow(8 * mib, 32 * mib, 1000) == DEFAULT_FRAME_BYTES &&
	                  SenderWindow(8 * mib, 1, 2) == DEFAULT_FRAME_BYTES,
	              "the share of a sender is less than a batch");
	checks.Expect(SenderWindow(8 * mib, 32 * mib, 0) == 8 * mib && SenderWindow(1, 32 * mib, 0) == 1 &&
	                  SenderWindow(1, 32 * mib, 4) == 1,
	              "a window was not left as it is");
	const idx_t shared = SenderWindow(DEFAULT_WINDOW_BYTES, 32 * mib, 32);
	checks.Expect(shared == megabyte, "test setup: a share of " + std::to_string(shared) + " bytes");
	held_in_flight("shared", shared, 12, 4);
}

//! Offers `chunk` until it is taken, waiting for room when it is held back: how often it was, -1 when refused
int64_t OfferUntilTaken(RpcChunkConsumer &consumer, DataChunk &chunk, optional_ptr<ChunkConsumerLocal> local) {
	int64_t blocked = 0;
	while (true) {
		auto signal = make_shared_ptr<InterruptDoneSignalState>();
		InterruptState interrupt {weak_ptr<InterruptDoneSignalState>(signal)};
		auto offered = consumer.Offer(chunk, interrupt, local);
		if (offered == ChunkOffer::ACCEPTED) {
			return blocked;
		}
		if (offered == ChunkOffer::STOP) {
			return -1;
		}
		blocked++;
		signal->Await();
	}
}

//! What a reader of numbered rows got
struct NumbersRead {
	idx_t rows = 0;
	idx_t batches = 0;
	int64_t sum = 0;
	//! Wrapping: only compared with the same sum over the rows sent
	uint64_t squares = 0;
	bool ended = false;
	bool data_after_end = false;
};

//! Reads `queue` to its end
NumbersRead ReadNumbers(ReceiveQueue &queue) {
	NumbersRead read;
	WorkerEvent event;
	while (NextEvent(queue, event) == StreamPoll::EVENT) {
		if (event.kind != WorkerEventKind::DATA) {
			read.ended = event.kind == WorkerEventKind::END_OF_STREAM;
			continue;
		}
		read.data_after_end = read.data_after_end || read.ended;
		read.rows += event.chunk->size();
		read.batches++;
		for (auto value : event.chunk->data[0].ValidValues<int64_t>()) {
			auto n = value.GetValue();
			read.sum += n;
			read.squares += uint64_t(n) * uint64_t(n);
		}
	}
	return read;
}

//! Flush on a thread of its own: whether it returned in time, and with what. A Flush that does not return is let
//! go by closing its receiver.
bool FlushReturns(RpcChunkConsumer &consumer, ReceiverRegistry &registry, const ReceiverKey &key,
                  const std::function<void()> &while_waiting, bool &flushed) {
	std::atomic<int> result {-1};
	std::thread thread([&]() { result = consumer.Flush() ? 1 : 0; });
	if (while_waiting) {
		while_waiting();
	}
	auto returned = WaitUntil([&]() { return result.load() >= 0; });
	if (!returned) {
		registry.Close(key, "");
	}
	thread.join();
	flushed = result.load() == 1;
	return returned;
}

//! The execution threads of a sub-query each serialize their chunks into a batch of their own
void CheckParallelEncoding(ClientContext &context, Checks &checks) {
	auto &db = DatabaseInstance::GetDatabase(context);
	auto registry = make_shared_ptr<ReceiverRegistry>();
	RpcServer server(
	    db, "127.0.0.1", 0, "selftest-node", []() { return vector<std::pair<string, int64_t>>(); }, registry);
	const idx_t rows = 1000;
	const idx_t chunk_bytes = NumberBatch(rows, 0).data.size();
	idx_t next_reader = 0;
	auto make_key = [&]() {
		return ReceiverKey {"selftest-encoding", "reader-" + std::to_string(next_reader++)};
	};

	// A writer gives the batch EncodeBatch gives, and is empty again
	{
		vector<unique_ptr<DataChunk>> chunks;
		chunks.push_back(NumberChunk(rows, 0));
		chunks.push_back(NumberChunk(7, 5000));
		for (auto compress : {false, true}) {
			BatchWriter writer;
			checks.Expect(writer.Empty() && writer.Rows() == 0 && writer.Bytes() == 0, "a new writer holds something");
			writer.Add(*chunks[0]);
			auto one_chunk = writer.Bytes();
			writer.Add(*chunks[1]);
			checks.Expect(!writer.Empty() && writer.Rows() == rows + 7 && writer.Chunks() == 2 && one_chunk > 0 &&
			                  writer.Bytes() > one_chunk,
			              "a writer does not say what was added");
			auto batch = writer.Finish(compress);
			auto expected = EncodeBatch(chunks, compress);
			checks.Expect(batch.data.equals(expected.data) && batch.rows == rows + 7 &&
			                  batch.raw_bytes == expected.raw_bytes && batch.compressed == expected.compressed,
			              "a writer's batch is not the batch of its chunks, compress = " + std::to_string(compress));
			checks.Expect(writer.Empty() && writer.Rows() == 0 && writer.Bytes() == 0,
			              "a writer is not empty after its batch");
			writer.Add(*chunks[1]);
			vector<unique_ptr<DataChunk>> decoded;
			auto second = writer.Finish(compress);
			DecodeBatch(second.data, second.compressed, decoded);
			checks.Expect(decoded.size() == 1 && decoded[0]->size() == 7 &&
			                  decoded[0]->GetValue(0, 6) == Value::BIGINT(5006),
			              "a writer's second batch holds something else than what was added");
		}
	}

	// Many threads offer at once into a buffer that keeps filling up: every row arrives once. One thread does
	// not hand its state over, so that its last rows leave with Flush.
	struct Shape {
		idx_t frame_bytes;
		WireCompression compression;
	};
	for (auto shape : {Shape {0, WireCompression::NONE}, Shape {8 * chunk_bytes, WireCompression::NONE},
	                   Shape {8 * chunk_bytes, WireCompression::LZ4}, Shape {idx_t(1) << 30, WireCompression::AUTO}}) {
		auto what = "frames of " + std::to_string(shape.frame_bytes) + " bytes";
		const idx_t threads = 8;
		const idx_t chunks_per_thread = 200;
		auto key = make_key();
		auto queue = make_shared_ptr<ReceiveQueue>(1, 4 * chunk_bytes);
		registry->Register(key, queue);
		auto counters = make_shared_ptr<ServerCounters>();
		auto buffer = make_shared_ptr<SendBuffer>(server.Address(), key, "sender", 2 * chunk_bytes);
		auto consumer = make_shared_ptr<RpcChunkConsumer>(buffer, shape.compression, shape.frame_bytes, counters);
		NumbersRead read;
		std::thread reader([&]() { read = ReadNumbers(*queue); });
		std::atomic<idx_t> refused {0};
		std::atomic<int64_t> blocked {0};
		vector<unique_ptr<ChunkConsumerLocal>> states;
		for (idx_t t = 0; t < threads; t++) {
			states.push_back(consumer->MakeLocal());
		}
		vector<std::thread> producers;
		for (idx_t t = 0; t < threads; t++) {
			producers.emplace_back([&, t]() {
				for (idx_t c = 0; c < chunks_per_thread; c++) {
					auto chunk = NumberChunk(rows, int64_t((t * chunks_per_thread + c) * rows));
					auto waited = OfferUntilTaken(*consumer, *chunk, states[t].get());
					if (waited < 0) {
						refused++;
						return;
					}
					blocked += waited;
				}
				if (t != 0) {
					consumer->Combine(*states[t]);
				}
			});
		}
		for (auto &producer : producers) {
			producer.join();
		}
		auto flushed = consumer->Flush();
		consumer->Finish(EndEvent("sender"), nullptr);
		reader.join();
		states.clear();
		const idx_t total = threads * chunks_per_thread * rows;
		int64_t sum = 0;
		uint64_t squares = 0;
		for (idx_t n = 0; n < total; n++) {
			sum += int64_t(n);
			squares += uint64_t(n) * uint64_t(n);
		}
		checks.Expect(refused == 0 && flushed, "offers of many threads are refused, " + what);
		// (batches that never fill up all leave with Flush, which then is what waits for room)
		checks.Expect(blocked > 0 || shape.frame_bytes > total * sizeof(int64_t),
		              "test setup: no offer of many threads was held back, " + what);
		checks.Expect(read.rows == total && consumer->rows == total && read.sum == sum && read.squares == squares,
		              "the receiver of " + std::to_string(threads) + " threads had " + std::to_string(read.rows) +
		                  " of " + std::to_string(total) + " rows, or other rows, " + what);
		checks.Expect(read.ended && !read.data_after_end, "the end does not follow the rows of many threads, " + what);
		checks.Expect(counters->data_chunks == int64_t(threads * chunks_per_thread) &&
		                  (shape.frame_bytes == 0 ? counters->data_batches == counters->data_chunks
		                                          : counters->data_batches < counters->data_chunks),
		              "chunks of many threads are not counted, or not batched, " + what);
		checks.Expect(WaitUntil([&]() { return consumer->Done(); }) && consumer->Error().empty(),
		              "a consumer is not done after its end: " + consumer->Error());
		registry->Close(key, "");
	}

	// A chunk that was held back and is offered again is there once
	{
		auto key = make_key();
		auto queue = make_shared_ptr<ReceiveQueue>(1, 1);
		registry->Register(key, queue);
		auto buffer = make_shared_ptr<SendBuffer>(server.Address(), key, "sender", 3 * chunk_bytes + chunk_bytes / 2);
		auto consumer =
		    make_shared_ptr<RpcChunkConsumer>(buffer, WireCompression::NONE, 0, make_shared_ptr<ServerCounters>());
		auto state = consumer->MakeLocal();
		auto wakeup = make_shared_ptr<Wakeup>();
		shared_ptr<InterruptDoneSignalState> signal_state = wakeup;
		InterruptState interrupt {weak_ptr<InterruptDoneSignalState>(signal_state)};
		idx_t taken = 0;
		auto last = ChunkOffer::ACCEPTED;
		auto chunk = NumberChunk(rows, 0);
		for (idx_t i = 0; i < 64; i++) {
			chunk = NumberChunk(rows, int64_t(taken * rows));
			last = consumer->Offer(*chunk, interrupt, state.get());
			if (last != ChunkOffer::ACCEPTED) {
				break;
			}
			taken++;
		}
		checks.Expect(last == ChunkOffer::BLOCKED && taken > 0 && consumer->rows == taken * rows,
		              "a consumer whose receiver takes nothing takes every chunk");
		std::this_thread::sleep_for(std::chrono::milliseconds(20));
		checks.Expect(!wakeup->Fired() && consumer->Offer(*chunk, interrupt, state.get()) == ChunkOffer::BLOCKED &&
		                  consumer->rows == taken * rows,
		              "a chunk is taken while the receiver takes nothing");
		NumbersRead read;
		std::thread reader([&]() { read = ReadNumbers(*queue); });
		auto waited = OfferUntilTaken(*consumer, *chunk, state.get());
		taken++;
		auto flushed = consumer->Flush();
		consumer->Finish(EndEvent("sender"), nullptr);
		reader.join();
		int64_t sum = 0;
		for (idx_t n = 0; n < taken * rows; n++) {
			sum += int64_t(n);
		}
		checks.Expect(waited >= 0 && flushed, "a chunk that was held back is refused once there is room");
		checks.Expect(read.rows == taken * rows && read.sum == sum && read.batches == taken && read.ended,
		              "a chunk offered again after it was held back arrives " + std::to_string(read.rows) +
		                  " rows in " + std::to_string(read.batches) + " chunks, not " + std::to_string(taken * rows));
		registry->Close(key, "");
	}

	// Rows whose batch does not fill up leave with the next chunk their thread offers after 5 ms
	{
		auto key = make_key();
		auto queue = make_shared_ptr<ReceiveQueue>(1, idx_t(1) << 30);
		registry->Register(key, queue);
		auto buffer = make_shared_ptr<SendBuffer>(server.Address(), key, "sender", idx_t(1) << 30);
		auto consumer = make_shared_ptr<RpcChunkConsumer>(buffer, WireCompression::NONE, idx_t(1) << 30,
		                                                  make_shared_ptr<ServerCounters>());
		auto state = consumer->MakeLocal();
		auto first = NumberChunk(11, 0);
		auto second = NumberChunk(13, 11);
		checks.Expect(OfferUntilTaken(*consumer, *first, state.get()) == 0, "a consumer refuses its first chunk");
		std::this_thread::sleep_for(std::chrono::milliseconds(20));
		checks.Expect(buffer->QueuedBytes() == 0 && queue->QueuedBytes() == 0,
		              "a batch that is not full is sent while its thread offers nothing");
		checks.Expect(OfferUntilTaken(*consumer, *second, state.get()) == 0, "a consumer refuses its second chunk");
		WorkerEvent event;
		checks.Expect(NextEvent(*queue, event) == StreamPoll::EVENT && event.kind == WorkerEventKind::DATA &&
		                  event.chunk->size() == 11,
		              "rows that waited longer than 5 ms for their batch to fill up are not sent");
		std::this_thread::sleep_for(std::chrono::milliseconds(20));
		checks.Expect(queue->QueuedBytes() == 0, "a chunk leaves in the batch that was sealed before it came");
		consumer->Combine(*state);
		checks.Expect(consumer->Flush(), "Flush fails on a receiver that is there");
		consumer->Finish(EndEvent("sender"), nullptr);
		auto read = ReadNumbers(*queue);
		checks.Expect(read.rows == 13 && read.ended, "the rows a thread handed over at its end do not arrive");
		registry->Close(key, "");
	}

	// A dictionary of values of constant size is sent as the values themselves, however small it is; one of
	// strings that is smaller than its chunk stays a dictionary
	{
		auto key = make_key();
		auto queue = make_shared_ptr<ReceiveQueue>(1, idx_t(1) << 30);
		registry->Register(key, queue);
		auto buffer = make_shared_ptr<SendBuffer>(server.Address(), key, "sender", idx_t(1) << 30);
		auto consumer =
		    make_shared_ptr<RpcChunkConsumer>(buffer, WireCompression::NONE, 0, make_shared_ptr<ServerCounters>());
		auto state = consumer->MakeLocal();
		const idx_t entries = 4;
		Vector numbers(LogicalType::DOUBLE, entries);
		Vector texts(LogicalType::VARCHAR, entries);
		{
			auto number_writer = FlatVector::Writer<double>(numbers, entries);
			auto text_writer = FlatVector::Writer<string_t>(texts, entries);
			for (idx_t i = 0; i < entries; i++) {
				number_writer.WriteValue(double(i) / 7.0);
				text_writer.WriteValue(string_t("one of the few texts of a dictionary"));
			}
		}
		SelectionVector sel(rows);
		for (idx_t i = 0; i < rows; i++) {
			sel.set_index(i, i % entries);
		}
		DataChunk chunk;
		chunk.InitializeEmpty({LogicalType::DOUBLE, LogicalType::VARCHAR});
		chunk.data[0].Dictionary(numbers, entries, sel, rows);
		chunk.data[1].Dictionary(texts, entries, sel, rows);
		chunk.CheckCardinality(rows);
		checks.Expect(OfferUntilTaken(*consumer, chunk, state.get()) == 0,
		              "a consumer refuses a chunk of dictionaries");
		checks.Expect(chunk.data[0].GetVectorType() == VectorType::DICTIONARY_VECTOR,
		              "an offered chunk is not left as it was");
		consumer->Combine(*state);
		checks.Expect(consumer->Flush(), "Flush fails on a chunk of dictionaries");
		consumer->Finish(EndEvent("sender"), nullptr);
		WorkerEvent event;
		auto arrived = NextEvent(*queue, event) == StreamPoll::EVENT && event.kind == WorkerEventKind::DATA &&
		               event.chunk->size() == rows && event.chunk->ColumnCount() == 2;
		checks.Expect(arrived, "a chunk of dictionaries does not arrive");
		if (arrived) {
			checks.Expect(event.chunk->data[0].GetVectorType() == VectorType::FLAT_VECTOR,
			              "a dictionary of doubles is sent as a dictionary");
			checks.Expect(event.chunk->data[1].GetVectorType() == VectorType::DICTIONARY_VECTOR,
			              "a small dictionary of strings is not sent as one");
			bool same = true;
			for (idx_t i = 0; i < rows; i++) {
				same = same && event.chunk->GetValue(0, i) == Value::DOUBLE(double(i % entries) / 7.0) &&
				       event.chunk->GetValue(1, i) == Value("one of the few texts of a dictionary");
			}
			checks.Expect(same, "the rows of a chunk of dictionaries arrive changed");
		}
		registry->Close(key, "");
	}

	// Flush gives up, and says so: when the consumer is cancelled while it waits for room ...
	{
		auto key = make_key();
		auto queue = make_shared_ptr<ReceiveQueue>(1, 1);
		registry->Register(key, queue);
		auto buffer = make_shared_ptr<SendBuffer>(server.Address(), key, "sender", chunk_bytes);
		auto consumer =
		    make_shared_ptr<RpcChunkConsumer>(buffer, WireCompression::NONE, 0, make_shared_ptr<ServerCounters>());
		auto state = consumer->MakeLocal();
		shared_ptr<InterruptDoneSignalState> signal_state = make_shared_ptr<Wakeup>();
		InterruptState interrupt {weak_ptr<InterruptDoneSignalState>(signal_state)};
		auto last = ChunkOffer::ACCEPTED;
		for (idx_t i = 0; i < 64 && last == ChunkOffer::ACCEPTED; i++) {
			auto chunk = NumberChunk(rows, 0);
			last = consumer->Offer(*chunk, interrupt, state.get());
		}
		checks.Expect(last == ChunkOffer::BLOCKED, "test setup: the consumer to cancel is not full");
		bool flushed = true;
		bool still_waiting = false;
		auto returned = FlushReturns(
		    *consumer, *registry, key,
		    [&]() {
			    std::this_thread::sleep_for(std::chrono::milliseconds(20));
			    still_waiting = buffer->QueuedBytes() > 0 && !consumer->Done();
			    consumer->Cancel();
		    },
		    flushed);
		checks.Expect(still_waiting, "test setup: a Flush has nothing to wait for");
		checks.Expect(returned && !flushed, "a cancelled Flush keeps waiting, or says it sent everything");
		auto chunk = NumberChunk(rows, 0);
		checks.Expect(consumer->Offer(*chunk, interrupt, state.get()) == ChunkOffer::STOP,
		              "a cancelled consumer takes a chunk");
		registry->Close(key, "");
	}
	// ... when the receiver closed, with rows still in the state of a thread ...
	{
		auto key = make_key();
		registry->Register(key, make_shared_ptr<ReceiveQueue>(1, 1 << 20));
		registry->Close(key, "");
		auto buffer = make_shared_ptr<SendBuffer>(server.Address(), key, "sender", idx_t(1) << 30);
		auto consumer = make_shared_ptr<RpcChunkConsumer>(buffer, WireCompression::NONE, idx_t(1) << 30,
		                                                  make_shared_ptr<ServerCounters>());
		auto state = consumer->MakeLocal();
		auto chunk = NumberChunk(rows, 0);
		bool flushed = false;
		checks.Expect(OfferUntilTaken(*consumer, *chunk, state.get()) == 0 &&
		                  FlushReturns(*consumer, *registry, key, nullptr, flushed) && flushed,
		              "a batch cannot be sent to a receiver that is closed");
		checks.Expect(WaitUntil([&]() { return consumer->Closed(); }), "a closed receiver is not noticed");
		checks.Expect(OfferUntilTaken(*consumer, *chunk, state.get()) == 0,
		              "a thread's batch that is not full was offered to the buffer");
		checks.Expect(FlushReturns(*consumer, *registry, key, nullptr, flushed) && !flushed,
		              "Flush to a closed receiver keeps waiting, or says it sent everything");
	}
	// ... and when a call failed
	{
		auto key = make_key();
		auto buffer = make_shared_ptr<SendBuffer>(server.Address(), key, "sender", idx_t(1) << 30);
		auto consumer = make_shared_ptr<RpcChunkConsumer>(buffer, WireCompression::NONE, idx_t(1) << 30,
		                                                  make_shared_ptr<ServerCounters>());
		auto state = consumer->MakeLocal();
		auto chunk = NumberChunk(rows, 0);
		bool flushed = false;
		checks.Expect(OfferUntilTaken(*consumer, *chunk, state.get()) == 0 &&
		                  FlushReturns(*consumer, *registry, key, nullptr, flushed) && flushed,
		              "a batch cannot be sent to a receiver nobody registered");
		checks.Expect(WaitUntil([&]() { return consumer->Done(); }) &&
		                  consumer->Error().find("has no receiver") != string::npos,
		              "a batch for an unknown receiver fails with: " + consumer->Error());
		checks.Expect(OfferUntilTaken(*consumer, *chunk, state.get()) == 0,
		              "a thread's batch that is not full was offered to the buffer");
		checks.Expect(FlushReturns(*consumer, *registry, key, nullptr, flushed) && !flushed,
		              "Flush after a call failed keeps waiting, or says it sent everything");
	}
}

//! The plans of a few statements, as workers would get them: a worker runs the shapes the planner cuts and
//! refuses anything else
void CheckWorkerPlans(ClientContext &context, Checks &checks) {
	Connection connection(DatabaseInstance::GetDatabase(context));
	auto created = connection.Query("CREATE TEMP TABLE skein_selftest_plans (i INTEGER)");
	// (a result without an error has no error text to give)
	checks.Expect(!created->HasError(), "test setup: " + (created->HasError() ? created->GetError() : string()));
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
	void Drain() override {
	}
	void OnNodeRead(const string &node_id, const string &scan_id, idx_t rows, idx_t bytes, idx_t output_rows) override {
		lock_guard<mutex> guard(lock);
		read = node_id + " " + scan_id + " " + std::to_string(rows) + " " + std::to_string(bytes) + " " +
		       std::to_string(output_rows);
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
	source->SplitRead("scan", 10, 100, 4);
	checks.Expect(WaitUntil([&]() { return distributor->Read() == "w1 scan 10 100 4"; }),
	              "what a waiting worker read does not reach its initiator: " + distributor->Read());
	distributor->Release();
	checks.Expect(held_answer.wait_for(std::chrono::seconds(10)) == std::future_status::ready,
	              "a held split request is not answered once there are splits");
	auto result = held_answer.get();
	// (as they came: the answer arrives on a thread of brpc's, the scan reads them)
	auto got = DecodeSplits(result.encoded_splits);
	checks.Expect(result.splits.empty() && got.size() == 1 && got[0].split_id == 7 && !result.exhausted &&
	                  got[0].file_path == "s3://lake/t/data/7.parquet",
	              "a held split request does not get the split");
	std::promise<TaskSourceResult> last;
	auto last_answer = ask(*source, last);
	checks.Expect(last_answer.wait_for(std::chrono::seconds(10)) == std::future_status::ready &&
	                  last_answer.get().exhausted && *failures == 0,
	              "a worker is not told the scan is exhausted");
	rpc::ExecResponse response;
	source->Reads(response);
	checks.Expect(response.reads_size() == 1 && response.reads(0).rows() == 10 && response.reads(0).splits() == 1 &&
	                  response.reads(0).output_rows() == 4,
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

//! Whether the scheduler has threads of its own, besides those that run queries
bool HasBackgroundThreads(DatabaseInstance &db) {
	auto external = Settings::Get<ExternalThreadsSetting>(DBConfig::GetConfig(db));
	return TaskScheduler::GetScheduler(db).NumberOfThreads() > external;
}

//! Holds every thread of the rpc pool until Open()
struct PoolGate {
	PoolGate() : opened(open.get_future().share()) {
		auto &pool = RpcWorkPool::Instance();
		auto entered = make_shared_ptr<std::atomic<idx_t>>(0);
		auto wait = opened;
		idx_t taken = 0;
		// (the queue may still be full of what a gate before this one held back: each task waits for room)
		for (idx_t i = 0; i < pool.Threads(); i++) {
			taken += WaitUntil([&]() {
				return pool.TryOffer([entered, wait]() {
					(*entered)++;
					wait.wait();
				});
			});
		}
		holds = taken == pool.Threads() && WaitUntil([&]() { return *entered == pool.Threads(); });
	}
	~PoolGate() {
		Open();
	}
	void Open() {
		if (!is_open) {
			is_open = true;
			open.set_value();
		}
	}

	std::promise<void> open;
	std::shared_future<void> opened;
	bool is_open = false;
	//! Every thread of the pool waits at the gate
	bool holds = false;
};

//! Fills the queue of the rpc pool, whose threads are held, with tasks that do nothing; how many it took
idx_t FillPool() {
	auto &pool = RpcWorkPool::Instance();
	idx_t queued = 0;
	while (queued <= RpcWorkPool::QUEUE_LIMIT && pool.TryOffer([]() {})) {
		queued++;
	}
	return queued;
}

//! A task that throws does not take its thread, or the process, with it
void CheckPool(Checks &checks) {
	auto &pool = RpcWorkPool::Instance();
	idx_t thrown = 0;
	for (idx_t i = 0; i < pool.Threads(); i++) {
		thrown += pool.TryOffer([]() { throw IOException("boom: a task of the rpc pool fails"); });
		// NOLINTNEXTLINE: what a task throws need not be an exception of the standard library
		thrown += pool.TryOffer([]() { throw 7; });
	}
	// (each thread of the pool has to come to the gate)
	PoolGate gate;
	checks.Expect(thrown == 2 * pool.Threads() && gate.holds,
	              "a task that throws takes a thread of the rpc pool with it");
	gate.Open();
	auto ran = make_shared_ptr<std::atomic<bool>>(false);
	checks.Expect(pool.TryOffer([ran]() { *ran = true; }) && WaitUntil([&]() { return ran->load(); }),
	              "the rpc pool does not go on after a task threw");

	// What is run aside never runs on the thread that asks: on a thread of the pool while that takes tasks (one
	// of a single thread is not asked), on a thread of its own once it takes no more
	auto caller = std::this_thread::get_id();
	auto run_aside = [caller]() {
		// 1: on another thread, 2: on the caller's
		auto where = make_shared_ptr<std::atomic<idx_t>>(0);
		RunAside([where, caller]() { *where = std::this_thread::get_id() == caller ? 2 : 1; });
		return WaitUntil([&]() { return where->load() != 0; }) ? where->load() : 0;
	};
	auto started = ThreadsStartedAside();
	checks.Expect(run_aside() == 1 && (pool.Threads() == 1 || ThreadsStartedAside() == started),
	              "a task run aside starts a thread while the rpc pool has room, or does not run off the caller");
	started = ThreadsStartedAside();
	bool holds = false;
	bool full = false;
	idx_t where = 0;
	{
		PoolGate held;
		holds = held.holds;
		FillPool();
		full = !pool.TryOffer([]() {});
		// (it has run while the pool is still held)
		where = run_aside();
	}
	checks.Expect(holds && full, "test setup: the rpc pool is not full");
	checks.Expect(where == 1 && ThreadsStartedAside() > started,
	              "a task run aside is lost, or waits for the rpc pool, when the pool takes no more");
	// However many tasks the pool does not take, a few threads run them, one after the other
	static constexpr idx_t ASIDE_TASKS = 4 * MAX_ASIDE_THREADS;
	auto entered = make_shared_ptr<std::atomic<idx_t>>(0);
	auto done = make_shared_ptr<std::atomic<idx_t>>(0);
	std::promise<void> let_go;
	auto go = let_go.get_future().share();
	started = ThreadsStartedAside();
	idx_t waiting_aside = 0;
	{
		PoolGate held;
		FillPool();
		checks.Expect(held.holds && !pool.TryOffer([]() {}),
		              "test setup: the rpc pool is not full for the tasks run aside");
		for (idx_t i = 0; i < ASIDE_TASKS; i++) {
			RunAside([entered, done, go]() {
				(*entered)++;
				go.wait();
				(*done)++;
			});
		}
		waiting_aside = WaitUntil([&]() { return entered->load() >= MAX_ASIDE_THREADS; }) ? entered->load() : 0;
		const auto threads = ThreadsStartedAside() - started;
		checks.Expect(waiting_aside == MAX_ASIDE_THREADS && threads >= 1 && threads <= MAX_ASIDE_THREADS,
		              "tasks the rpc pool does not take each start a thread: " + std::to_string(threads) +
		                  " threads, " + std::to_string(waiting_aside) + " tasks at once");
		let_go.set_value();
		checks.Expect(WaitUntil([&]() { return done->load() == ASIDE_TASKS; }),
		              "a task run aside is lost when others wait before it");
	}
	auto drained = make_shared_ptr<std::atomic<bool>>(false);
	checks.Expect(WaitUntil([&]() { return pool.TryOffer([drained]() { *drained = true; }); }) &&
	                  WaitUntil([&]() { return drained->load(); }),
	              "the rpc pool does not go on once its threads are free");
}

void *NoteOnBthread(void *) {
	NoteOffRpcThread();
	return nullptr;
}

//! Answers the first request of a scan with `bytes` as its encoded splits, from a thread of brpc's, and says the
//! scan is exhausted
class EncodedSource : public TaskSource {
public:
	explicit EncodedSource(string bytes_p) : bytes(std::move(bytes_p)) {
	}
	~EncodedSource() override {
		Join();
	}

	TaskSourceResult Request(const string &, idx_t) override {
		TaskSourceResult result;
		result.exhausted = true;
		return result;
	}
	void RequestAsync(const string &scan_id, idx_t count, TaskCallback done) override {
		if (asked.exchange(true)) {
			done(Request(scan_id, count));
			return;
		}
		auto answer = new Answer();
		answer->source = this;
		answer->done = std::move(done);
		bthread_t thread;
		if (bthread_start_background(&thread, nullptr, Deliver, answer) != 0) {
			delete answer;
			throw IOException("test setup: no bthread");
		}
		lock_guard<mutex> guard(lock);
		threads.push_back(thread);
	}
	void Join() {
		vector<bthread_t> started;
		{
			lock_guard<mutex> guard(lock);
			started.swap(threads);
		}
		for (auto thread : started) {
			bthread_join(thread, nullptr);
		}
	}

	//! The answer was given on a thread of brpc's
	std::atomic<bool> on_rpc_thread {false};

private:
	struct Answer {
		EncodedSource *source;
		TaskCallback done;
	};
	static void *Deliver(void *arg) {
		unique_ptr<Answer> answer(static_cast<Answer *>(arg));
		answer->source->on_rpc_thread = bthread_self() != 0;
		TaskSourceResult result;
		result.encoded_splits = answer->source->bytes;
		result.exhausted = true;
		answer->done(std::move(result));
		return nullptr;
	}

	const string bytes;
	std::atomic<bool> asked {false};
	mutex lock;
	vector<bthread_t> threads;
};

//! The plan of a scan of files that returns one BIGINT column, as a worker gets it
unique_ptr<LogicalGet> FileScanPlan() {
	ScanBinding binding;
	binding.scan_id = "scan";
	binding.format = ScanFormat::FILES;
	binding.files.function = "parquet_scan";
	binding.files.types = {LogicalType::BIGINT};
	binding.files.names = {"i"};
	vector<Identifier> names;
	names.emplace_back("i");
	auto get =
	    make_uniq<LogicalGet>(TableIndex(1), BoundTableFunction(GetFileScanFunction()), MakeSplitScanBindData(binding),
	                          vector<LogicalType> {LogicalType::BIGINT}, std::move(names));
	get->AddColumnId(0);
	get->ResolveOperatorTypes();
	return get;
}

//! Runs a scan of files as a worker does, with `source` for its splits. Returns the error, or the number of rows.
string RunFileScan(DatabaseInstance &db, shared_ptr<TaskSource> source, idx_t &rows) {
	rows = 0;
	auto get = FileScanPlan();
	Connection connection(db);
	ConfigureWorkerSession(connection);
	auto session = make_shared_ptr<WorkerSessionState>();
	session->node_id = "w1";
	session->source = std::move(source);
	connection.context->registered_state->Insert(WorkerSessionState::KEY, session);
	connection.BeginTransaction();
	auto result = connection.Query(make_uniq<LogicalPlanStatement>(std::move(get)));
	if (result->HasError()) {
		auto message = result->GetErrorObject().RawMessage();
		connection.Rollback();
		return message;
	}
	while (true) {
		auto chunk = result->FetchRaw();
		if (!chunk || chunk->size() == 0) {
			break;
		}
		rows += chunk->size();
	}
	connection.Commit();
	return string();
}

//! The splits of an answer are read by the scan, not by the thread of brpc's the answer arrives on; a scan whose
//! answer cannot be read fails
void CheckSplitAnswers(ClientContext &context, Checks &checks) {
	auto &db = DatabaseInstance::GetDatabase(context);
	// what tells the two kinds of thread apart does
	auto before = WorkOnRpcThreads();
	bthread_t thread;
	checks.Expect(bthread_start_background(&thread, nullptr, NoteOnBthread, nullptr) == 0, "test setup: no bthread");
	bthread_join(thread, nullptr);
	NoteOffRpcThread();
	checks.Expect(WorkOnRpcThreads() == before + 1, "work on a thread of brpc's is not counted, or other work is");
	before = WorkOnRpcThreads();

	auto none = make_shared_ptr<EncodedSource>(EncodeSplits(vector<SplitDesc>()));
	idx_t rows = 0;
	auto error = RunFileScan(db, none, rows);
	none->Join();
	checks.Expect(error.empty() && rows == 0 && none->on_rpc_thread, "a scan without splits fails: " + error);
	checks.Expect(WorkOnRpcThreads() == before, "the splits of an answer are read on a thread of brpc's");

	auto unreadable = make_shared_ptr<EncodedSource>("not splits");
	error = RunFileScan(db, unreadable, rows);
	unreadable->Join();
	checks.Expect(error.find("skein: the splits from the initiator cannot be read") != string::npos &&
	                  unreadable->on_rpc_thread && WorkOnRpcThreads() == before,
	              "a scan whose splits cannot be read ends with: " + error);
}

//! A sub-query of this build that the node at `reply_address` asks for
SubqueryRequest SubqueryOf(const string &reply_address) {
	SubqueryRequest request;
	request.query_id = UUID::ToString(UUID::GenerateRandomUUID());
	request.output_types = {LogicalType::BIGINT};
	auto build = LocalBuild(string());
	request.protocol_version = build.protocol_version;
	request.duckdb_source_id = build.duckdb_source_id;
	request.skein_version = build.skein_version;
	request.reply_address = reply_address;
	return request;
}

//! The graph of a shuffled aggregate on `nodes`: a SOURCE stage hashed by its column 0 to a FIXED stage that
//! gathers. `worker_id` runs `task`.
unique_ptr<StageGraph> AggregateGraph(const string &graph_id, vector<ExchangeProducer> nodes, const string &worker_id,
                                      int64_t task) {
	auto graph = make_uniq<StageGraph>();
	graph->graph_id = graph_id;
	graph->worker_id = worker_id;
	graph->task = task;
	graph->nodes = std::move(nodes);
	graph->stages.resize(2);
	graph->exchanges.resize(2);
	for (idx_t s = 0; s < 2; s++) {
		auto &stage = graph->stages[s];
		stage.plan = s == 0 ? "plan" : "final";
		stage.output_types = {LogicalType::BIGINT};
		stage.placement = s == 0 ? Placement::SOURCE : Placement::FIXED;
		stage.task_count = graph->nodes.size();
		stage.outputs = {s};
		auto &exchange = graph->exchanges[s];
		exchange.id = s;
		exchange.producer = s;
	}
	graph->stages[1].inputs = {0};
	graph->exchanges[0].kind = ExchangeKind::HASH;
	graph->exchanges[0].consumer = 1;
	graph->exchanges[0].keys = {0};
	graph->exchanges[1].kind = ExchangeKind::GATHER;
	graph->exchanges[1].consumer = INITIATOR_STAGE;
	return graph;
}

//! The encoded sub-query of a shuffled aggregate with one task, run by the node at `address` (listed twice with
//! `twice`, which no node prepares)
string ShuffledSubquery(const string &graph_id, const string &address, bool twice) {
	auto request = SubqueryOf(address);
	vector<ExchangeProducer> nodes {{"selftest-node", address}};
	if (twice) {
		nodes.push_back({"selftest-node", address});
	}
	request.graph = AggregateGraph(graph_id, std::move(nodes), "selftest-node", 0);
	return EncodeSubquery(request);
}

//! A shuffled sub-query is prepared before it runs: its receiver is registered when the call is answered, by a
//! thread of the rpc pool and not by brpc's, and dropped again when ExecSubquery does not come in time or
//! CancelSubquery comes instead, which a thread of the pool handles too. A sub-query that cannot run or cannot be
//! read is not kept, and ExecSubquery does not run one that was not prepared. A node whose pool takes no more
//! answers "busy" at once; one that stops answers the calls its pool still holds, and stops only then.
void CheckPrepared(ClientContext &context, Checks &checks) {
	auto &db = DatabaseInstance::GetDatabase(context);
	auto counters = make_shared_ptr<ServerCounters>();
	auto host = make_shared_ptr<SubqueryHost>(db, "selftest-node", counters);
	RpcServer server(
	    db, "127.0.0.1", 0, "selftest-node", []() { return vector<std::pair<string, int64_t>>(); },
	    make_shared_ptr<ReceiverRegistry>(), host);
	auto channel = ChannelCache::Get(server.Address(), ChannelKind::CONTROL);
	// (where a prepared sub-query registers its receiver: the database's)
	auto receivers = ReceiverRegistry::Get(db);
	auto exchanges = ExchangeRegistry::Get(db);
	auto open_before = exchanges->Size();

	auto request_of = [&](const string &exchange_id, bool twice) {
		return ShuffledSubquery(exchange_id, server.Address(), twice);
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
	// (the receiver of exchange 0 at consumer task 0, as senders on other nodes name it)
	auto registered = [&](const string &exchange_id) {
		bool closed = false;
		return receivers->Find(ReceiverKey {exchange_id, "ex-0-task-0"}, closed) != nullptr;
	};

	// prepared and never run: dropped once it expires
	host->SetPreparedTtl(100);
	auto expiring = UUID::ToString(UUID::GenerateRandomUUID());
	rpc::PrepareResponse response;
	auto on_rpc_threads = WorkOnRpcThreads();
	auto failed = prepare("expiring/0/selftest-node", request_of(expiring, false), response);
	checks.Expect(WorkOnRpcThreads() == on_rpc_threads, "a sub-query is read and prepared on a thread of brpc's");
	checks.Expect(failed.empty() && !response.has_error_type() && host->PreparedCount() == 1 && registered(expiring) &&
	                  exchanges->Size() == open_before + 1,
	              "a prepared sub-query did not register its receiver: " + failed + response.error());
	checks.Expect(WaitUntil([&]() { return host->PreparedCount() == 0; }),
	              "a prepared sub-query that never ran did not expire");
	bool closed = false;
	// (the expired one is dropped just after it leaves the list)
	checks.Expect(WaitUntil([&]() {
		              return !receivers->Find(ReceiverKey {expiring, ExchangeReceiverId(0, 0)}, closed) && closed &&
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
	checks.Expect(WorkOnRpcThreads() == on_rpc_threads, "a prepared sub-query is dropped on a thread of brpc's");

	// one that cannot run is not kept
	rpc::PrepareResponse refused;
	failed = prepare("twice/0/selftest-node", request_of(UUID::ToString(UUID::GenerateRandomUUID()), true), refused);
	checks.Expect(failed.empty() && refused.has_error_type() &&
	                  refused.error().find("lists producer selftest-node twice") != string::npos &&
	                  host->PreparedCount() == 0 && exchanges->Size() == open_before,
	              "a sub-query that cannot run was prepared: " + refused.error());
	// nor is one of an initiator that speaks the protocol before the stage graph
	auto old = DecodeSubquery(request_of(UUID::ToString(UUID::GenerateRandomUUID()), false));
	old.protocol_version = 8;
	rpc::PrepareResponse outdated;
	failed = prepare("outdated/0/selftest-node", EncodeSubquery(old), outdated);
	checks.Expect(
	    failed.empty() && outdated.has_error_type() && outdated.error().find("protocol version 8") != string::npos &&
	        outdated.error().find("protocol version " + std::to_string(SKEIN_PROTOCOL_VERSION)) != string::npos &&
	        host->PreparedCount() == 0 && exchanges->Size() == open_before,
	    "a sub-query of protocol version 8 was prepared: " + failed + outdated.error());

	// one that cannot be read is answered with the error, as is a call without one
	rpc::PrepareResponse unreadable;
	failed = prepare("unreadable/0/selftest-node", "not a sub-query", unreadable);
	checks.Expect(failed.empty() && unreadable.has_error_type() && !unreadable.error().empty() &&
	                  host->PreparedCount() == 0 && exchanges->Size() == open_before,
	              "a sub-query that cannot be read was prepared: " + failed);
	rpc::PrepareResponse missing;
	failed = prepare("missing/0/selftest-node", string(), missing);
	checks.Expect(failed.empty() && missing.error().find("the sub-query is missing from the call") != string::npos,
	              "a call without a sub-query was prepared: " + failed + missing.error());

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

	auto exec_unprepared = [&](const string &subquery_id, rpc::ExecResponse &answer) {
		brpc::Controller cntl;
		PrepareCall(cntl, -1);
		rpc::ExecRequest call;
		call.set_subquery_id(subquery_id);
		call.set_worker_id("selftest-node");
		cntl.request_attachment().append(request_of(UUID::ToString(UUID::GenerateRandomUUID()), false));
		rpc::SkeinService_Stub stub(channel.get());
		stub.ExecSubquery(&cntl, &call, &answer, nullptr);
		return cntl.Failed() ? cntl.ErrorText() : string();
	};

	// CancelSubquery, waited for; why it failed
	auto cancel = [&](const string &subquery_id) {
		brpc::Controller cntl;
		PrepareCall(cntl, RPC_STATUS_TIMEOUT_MS);
		rpc::CancelRequest call;
		call.set_subquery_id(subquery_id);
		rpc::CancelResponse answer;
		rpc::SkeinService_Stub stub(channel.get());
		stub.CancelSubquery(&cntl, &call, &answer, nullptr);
		return cntl.Failed() ? cntl.ErrorText() : string();
	};

	// The ExecSubquery of a sub-query that was prepared and then cancelled (it comes on another connection, and
	// may come after the cancel) ends as cancelled, not as one that was never prepared
	{
		rpc::ExecResponse answer;
		auto exec_failure = exec_unprepared("cancelled/0/selftest-node", answer);
		checks.Expect(exec_failure.empty() && answer.error_type() == "INTERRUPT" && host->PreparedCount() == 0 &&
		                  host->PlacesTaken() == 0,
		              "the ExecSubquery of a prepared sub-query that was cancelled ended with: " + exec_failure + " " +
		                  answer.error_type() + " " + answer.error());
	}

	// A pool whose queue is full takes no more: PrepareSubquery is answered "busy" at once, by brpc's thread.
	// CancelSubquery is not refused: brpc's thread does it then. One that comes before the PrepareSubquery of its
	// sub-query has left the queue is remembered, and the sub-query is not prepared. An ExecSubquery is still
	// answered: the cancellation brpc reports with the answer needs no thread of the pool, and does not wait for
	// one.
	{
		auto &pool = RpcWorkPool::Instance();
		auto idle = WaitUntil([&]() { return host->Unfinished() == 0; });
		PoolGate gate;
		auto late = UUID::ToString(UUID::GenerateRandomUUID());
		auto late_request = request_of(late, false);
		rpc::PrepareResponse late_answer;
		string late_failure;
		std::thread caller([&]() { late_failure = prepare("late/0/selftest-node", late_request, late_answer); });
		auto waits = WaitUntil([&]() { return host->Unfinished() == 1; });
		auto queued = FillPool();
		auto full = !pool.TryOffer([]() {});
		rpc::PrepareResponse busy;
		auto busy_failure =
		    prepare("busy/0/selftest-node", request_of(UUID::ToString(UUID::GenerateRandomUUID()), false), busy);
		auto before_cancel = WorkOnRpcThreads();
		auto cancel_failure = cancel("late/0/selftest-node");
		auto cancelled_here = WorkOnRpcThreads() > before_cancel;
		rpc::ExecResponse answer;
		auto exec_failure = exec_unprepared("unprepared-busy/0/selftest-node", answer);
		gate.Open();
		caller.join();
		checks.Expect(gate.holds && idle && waits,
		              "test setup: the rpc pool does not run a task on each of its threads");
		checks.Expect(queued > 0 && queued <= RpcWorkPool::QUEUE_LIMIT && full,
		              "the rpc pool queued " + std::to_string(queued) + " tasks with every thread held");
		checks.Expect(busy_failure.empty() &&
		                  busy.error().find("node selftest-node is busy: its rpc queue is full") != string::npos,
		              "a node whose rpc queue is full prepares a sub-query: " + busy_failure + busy.error());
		checks.Expect(cancel_failure.empty() && cancelled_here,
		              "a node whose rpc queue is full refuses a CancelSubquery: " + cancel_failure);
		checks.Expect(exec_failure.empty() && answer.error().find("has no prepared sub-query") != string::npos,
		              "a node whose rpc queue is full does not answer ExecSubquery: " + exec_failure + answer.error());
		checks.Expect(late_failure.empty() &&
		                  late_answer.error().find("was cancelled before node selftest-node prepared it") !=
		                      string::npos &&
		                  !registered(late),
		              "a sub-query that was cancelled while its PrepareSubquery waited was prepared: " + late_failure +
		                  late_answer.error());
		auto drained = make_shared_ptr<std::atomic<bool>>(false);
		checks.Expect(WaitUntil([&]() { return pool.TryOffer([drained]() { *drained = true; }); }) &&
		                  WaitUntil([&]() { return drained->load(); }),
		              "the rpc pool does not go on once its threads are free");
		checks.Expect(host->PreparedCount() == 0 && exchanges->Size() == open_before,
		              "a sub-query the node was too busy for, or one that was cancelled, was prepared");
		// (the cancel the full pool did not take was done by a thread of brpc's)
		on_rpc_threads = WorkOnRpcThreads();
	}

	// A sub-query that was cancelled stays cancelled for as long as a prepared one is kept, and not longer
	{
		rpc::PrepareResponse again;
		failed = prepare("late/0/selftest-node", request_of(UUID::ToString(UUID::GenerateRandomUUID()), false), again);
		checks.Expect(failed.empty() && again.error().find("was cancelled before node") != string::npos &&
		                  host->PreparedCount() == 0 && exchanges->Size() == open_before,
		              "a sub-query that was cancelled is prepared: " + failed + again.error());
		host->SetPreparedTtl(500);
		auto cancel_failure = cancel("forgotten/0/selftest-node");
		rpc::PrepareResponse early;
		failed =
		    prepare("forgotten/0/selftest-node", request_of(UUID::ToString(UUID::GenerateRandomUUID()), false), early);
		checks.Expect(cancel_failure.empty() && failed.empty() &&
		                  early.error().find("was cancelled before node") != string::npos,
		              "a sub-query that was cancelled a moment ago is prepared: " + cancel_failure + failed);
		std::this_thread::sleep_for(std::chrono::milliseconds(600));
		rpc::PrepareResponse later;
		failed =
		    prepare("forgotten/0/selftest-node", request_of(UUID::ToString(UUID::GenerateRandomUUID()), false), later);
		checks.Expect(failed.empty() && !later.has_error_type(),
		              "a cancellation is remembered for longer than a prepared sub-query is kept: " + failed +
		                  later.error());
		checks.Expect(WaitUntil([&]() { return host->PreparedCount() == 0 && exchanges->Size() == open_before; }),
		              "a prepared sub-query that never ran did not expire");
		host->SetPreparedTtl(SubqueryHost::PREPARED_TTL_MS);
	}

	// A node that stops while its pool holds a PrepareSubquery waits for the call to be answered, and stops then
	{
		PoolGate gate;
		checks.Expect(gate.holds, "test setup: the rpc pool does not run a task on each of its threads");
		auto pending = UUID::ToString(UUID::GenerateRandomUUID());
		auto pending_request = request_of(pending, false);
		rpc::PrepareResponse stopped;
		string stopped_failure;
		// (the threads of the sub-queries above have ended)
		auto idle = WaitUntil([&]() { return host->Unfinished() == 0; });
		std::thread caller([&]() { stopped_failure = prepare("pending/0/selftest-node", pending_request, stopped); });
		auto held = WaitUntil([&]() { return host->Unfinished() == 1; });
		std::atomic<bool> stop_returned {false};
		std::thread stopper([&]() {
			host->Stop();
			stop_returned = true;
		});
		std::this_thread::sleep_for(std::chrono::milliseconds(50));
		auto waited = !stop_returned;
		gate.Open();
		stopper.join();
		caller.join();
		checks.Expect(idle && held && waited, "a stopping node does not wait for the calls its rpc pool holds");
		checks.Expect(stopped_failure.empty() && stopped.error().find("stopped serving") != string::npos &&
		                  host->PreparedCount() == 0 && !registered(pending) && exchanges->Size() == open_before,
		              "a stopping node does not answer the sub-query it prepares: " + stopped_failure +
		                  stopped.error());
	}
	checks.Expect(WorkOnRpcThreads() == on_rpc_threads, "a call of a sub-query was handled on a thread of brpc's");
}

//! An ExecSubquery call under way; it keeps itself until it is answered
struct ExecUnderWay : public google::protobuf::Closure {
	shared_ptr<ExecUnderWay> self;
	shared_ptr<brpc::Channel> channel;
	brpc::Controller cntl;
	rpc::ExecRequest request;
	rpc::ExecResponse response;
	std::promise<void> answer;
	std::future<void> answered = answer.get_future();

	void Run() override {
		auto keep = std::move(self);
		answer.set_value();
	}
	//! Waits for the answer: the error type the sub-query ended with (empty: it ran to its end), or why the call
	//! has no answer
	string End() {
		if (answered.wait_for(std::chrono::seconds(10)) != std::future_status::ready) {
			return "not answered";
		}
		return cntl.Failed() ? cntl.ErrorText() : response.error_type();
	}
};

shared_ptr<ExecUnderWay> StartSubquery(const string &address, const string &subquery_id, const string &request) {
	auto exec = make_shared_ptr<ExecUnderWay>();
	exec->self = exec;
	exec->channel = ChannelCache::Get(address, ChannelKind::DATA);
	exec->request.set_subquery_id(subquery_id);
	exec->request.set_worker_id("selftest-node");
	exec->cntl.request_attachment().append(request);
	PrepareCall(exec->cntl, -1);
	rpc::SkeinService_Stub stub(exec->channel.get());
	stub.ExecSubquery(&exec->cntl, &exec->request, &exec->response, exec.get());
	return exec;
}

//! The scans of an initiator whose workers wait for splits they never get; the requests it holds are answered
//! when this goes, before the server that took them
struct WaitingScans {
	explicit WaitingScans(shared_ptr<ScanRegistry> scans_p) : scans(std::move(scans_p)) {
	}
	~WaitingScans() {
		for (auto &service : services) {
			service->Stop();
		}
	}
	//! The encoded sub-query of a scan of files whose splits the node at `initiator` hands out, which it does not
	string Add(const string &initiator) {
		auto request = SubqueryOf(initiator);
		request.plan = SerializePlan(*FileScanPlan());
		auto distributor = make_shared_ptr<HeldDistributor>();
		services.push_back(make_shared_ptr<SplitService>(distributor));
		scans->Register(request.query_id, make_shared_ptr<ScanEndpoint>(distributor, services.back(), nullptr));
		return EncodeSubquery(request);
	}
	//! The worker of the scan added last waits for its splits
	bool Waits() {
		auto &service = services.back();
		return WaitUntil([&]() { return service->Held() == 1; });
	}

	shared_ptr<ScanRegistry> scans;
	vector<shared_ptr<SplitService>> services;
};

//! A running sub-query is stopped by CancelSubquery, and when its initiator cannot be reached for splits: on a
//! thread of the rpc pool both times. A node whose pool takes no more stops it all the same, on the thread of
//! brpc's the call came in on, and answers the call.
void CheckCancellation(ClientContext &context, Checks &checks) {
	auto &db = DatabaseInstance::GetDatabase(context);
	auto none = []() {
		return vector<std::pair<string, int64_t>>();
	};
	auto counters = make_shared_ptr<ServerCounters>();
	auto host = make_shared_ptr<SubqueryHost>(db, "selftest-node", counters);
	RpcServer worker(db, "127.0.0.1", 0, "selftest-node", none, make_shared_ptr<ReceiverRegistry>(), host);
	auto scans = make_shared_ptr<ScanRegistry>();
	RpcServer initiator(db, "127.0.0.1", 0, "selftest-initiator", none, make_shared_ptr<ReceiverRegistry>(), nullptr,
	                    scans);
	WaitingScans waiting(scans);
	auto channel = ChannelCache::Get(worker.Address(), ChannelKind::CONTROL);
	auto before = WorkOnRpcThreads();
	const bool background = HasBackgroundThreads(db);
	auto driven = TasksRunByDrivers();
	auto aside = ThreadsStartedAside();

	auto running = StartSubquery(worker.Address(), "running/0/selftest-node", waiting.Add(initiator.Address()));
	auto waits = waiting.Waits();
	CancelRemoteSubquery(worker.Address(), "running/0/selftest-node");
	auto end = running->End();
	checks.Expect(waits && end == "INTERRUPT" && counters->cancelled == 1,
	              "CancelSubquery does not stop a running sub-query, which ended with: " + end);
	checks.Expect(WorkOnRpcThreads() == before, "a running sub-query is stopped on a thread of brpc's");

	// its initiator is gone: nothing listens where its splits are asked for
	string gone;
	{
		RpcServer ended(db, "127.0.0.1", 0, "selftest-gone", none, make_shared_ptr<ReceiverRegistry>());
		gone = ended.Address();
	}
	auto orphan = SubqueryOf(gone);
	orphan.plan = SerializePlan(*FileScanPlan());
	auto lost = StartSubquery(worker.Address(), "lost/0/selftest-node", EncodeSubquery(orphan));
	end = lost->End();
	checks.Expect(end == "INTERRUPT" && counters->cancelled == 2,
	              "a sub-query whose initiator cannot be reached for splits ended with: " + end);
	checks.Expect(WorkOnRpcThreads() == before,
	              "a sub-query whose initiator cannot be reached is stopped on a thread of brpc's");

	// its initiator is there but has no receiver for its rows: it fails with what the call said, not as cancelled
	auto unread = SubqueryOf(initiator.Address());
	unread.plan = SerializePlan(*FileScanPlan());
	auto refused = StartSubquery(worker.Address(), "unread/0/selftest-node", EncodeSubquery(unread));
	end = refused->End();
	auto refusal = end == "IO" ? refused->response.error() : string();
	checks.Expect(refusal.find("did not reach the initiator") != string::npos &&
	                  refusal.find("has no receiver") != string::npos && counters->cancelled == 2 &&
	                  counters->failed == 1,
	              "a sub-query whose initiator has no receiver for its rows ended with: " + end + " " + refusal);
	// The threads of the two sub-queries only waited for them, and what they held went on threads of the pool
	checks.Expect(WaitUntil([&]() { return host->Unfinished() == 0; }), "the sub-queries of the node do not end");
	checks.Expect(!background || TasksRunByDrivers() == driven,
	              "the thread that waits for a sub-query ran its tasks, which the scheduler has threads for");
	checks.Expect(RpcWorkPool::Instance().Threads() == 1 || ThreadsStartedAside() == aside,
	              "a sub-query that ended started a thread to let go of its connection");

	// every thread of the pool held, its queue full
	auto busy = StartSubquery(worker.Address(), "busy/0/selftest-node", waiting.Add(initiator.Address()));
	waits = waiting.Waits();
	string cancel_failure;
	bool full = false;
	bool holds = false;
	{
		PoolGate gate;
		holds = gate.holds;
		FillPool();
		full = !RpcWorkPool::Instance().TryOffer([]() {});
		brpc::Controller cntl;
		PrepareCall(cntl, RPC_STATUS_TIMEOUT_MS);
		rpc::CancelRequest call;
		call.set_subquery_id("busy/0/selftest-node");
		rpc::CancelResponse answer;
		rpc::SkeinService_Stub stub(channel.get());
		stub.CancelSubquery(&cntl, &call, &answer, nullptr);
		cancel_failure = cntl.Failed() ? cntl.ErrorText() : string();
		// (answered while the pool is still held: nothing of it waits for the pool)
		end = busy->End();
	}
	checks.Expect(waits && holds && full, "test setup: the rpc pool is not full");
	checks.Expect(cancel_failure.empty() && end == "INTERRUPT" && counters->cancelled == 3,
	              "a node whose rpc queue is full does not stop a sub-query: " + cancel_failure + " " + end);
	checks.Expect(WorkOnRpcThreads() > before,
	              "a sub-query stopped by a thread of brpc's is not counted as stopped there");
	auto drained = make_shared_ptr<std::atomic<bool>>(false);
	checks.Expect(WaitUntil([&]() { return RpcWorkPool::Instance().TryOffer([drained]() { *drained = true; }); }) &&
	                  WaitUntil([&]() { return drained->load(); }),
	              "the rpc pool does not go on once its threads are free");

	// CancelSubquery comes on another connection than ExecSubquery, and may come first: the sub-query does not run
	// then (it asks for no split) and ends as cancelled
	{
		brpc::Controller cntl;
		PrepareCall(cntl, RPC_STATUS_TIMEOUT_MS);
		rpc::CancelRequest call;
		call.set_subquery_id("early/0/selftest-node");
		rpc::CancelResponse answer;
		rpc::SkeinService_Stub stub(channel.get());
		stub.CancelSubquery(&cntl, &call, &answer, nullptr);
		cancel_failure = cntl.Failed() ? cntl.ErrorText() : string();
	}
	auto early = StartSubquery(worker.Address(), "early/0/selftest-node", waiting.Add(initiator.Address()));
	end = early->End();
	checks.Expect(cancel_failure.empty() && end == "INTERRUPT" && counters->cancelled == 4 &&
	                  waiting.services.back()->Held() == 0,
	              "a sub-query whose CancelSubquery came before its ExecSubquery ran, and ended with: " +
	                  cancel_failure + " " + end);
	checks.Expect(WaitUntil([&]() { return host->Unfinished() == 0 && host->PlacesTaken() == 0; }),
	              "a sub-query cancelled before it came holds a place or a thread");
}

//! The sub-query of a shuffled aggregate takes one of the node's skein_max_subqueries places when it is prepared,
//! without waiting: a node that has none answers "busy" and registers nothing. The place is given back when what
//! was prepared expires or is cancelled, and when the sub-query that ran it has ended. Any other sub-query waits
//! for a place; without a limit nothing is refused.
void CheckPlaces(ClientContext &context, Checks &checks) {
	auto &db = DatabaseInstance::GetDatabase(context);
	idx_t limit_before = 0;
	Value setting;
	if (db.TryGetCurrentSetting(Identifier("skein_max_subqueries"), setting) && !setting.IsNull()) {
		limit_before = UBigIntValue::Get(setting.DefaultCastAs(LogicalType::UBIGINT));
	}
	auto set_limit = [&](idx_t limit) {
		Connection connection(db);
		auto result = connection.Query("SET GLOBAL skein_max_subqueries = " + std::to_string(limit));
		return !result->HasError();
	};
	auto counters = make_shared_ptr<ServerCounters>();
	auto host = make_shared_ptr<SubqueryHost>(db, "selftest-node", counters);
	RpcServer server(
	    db, "127.0.0.1", 0, "selftest-node", []() { return vector<std::pair<string, int64_t>>(); },
	    make_shared_ptr<ReceiverRegistry>(), host);
	auto channel = ChannelCache::Get(server.Address(), ChannelKind::CONTROL);
	auto receivers = ReceiverRegistry::Get(db);
	auto exchanges = ExchangeRegistry::Get(db);
	auto open_before = exchanges->Size();

	// why the node did not prepare the shuffled sub-query of that id; empty when it did
	auto prepare = [&](const string &subquery_id, const string &request) {
		brpc::Controller cntl;
		PrepareCall(cntl, RPC_STATUS_TIMEOUT_MS);
		rpc::PrepareRequest call;
		call.set_subquery_id(subquery_id);
		call.set_worker_id("selftest-node");
		cntl.request_attachment().append(request);
		rpc::PrepareResponse response;
		rpc::SkeinService_Stub stub(channel.get());
		stub.PrepareSubquery(&cntl, &call, &response, nullptr);
		if (cntl.Failed()) {
			return "call failed: " + cntl.ErrorText();
		}
		return response.has_error_type() ? response.error_type() + ": " + response.error() : string();
	};
	// (the receiver of exchange 0 at consumer task 0, as senders on other nodes name it)
	auto registered = [&](const string &exchange_id) {
		bool closed = false;
		return receivers->Find(ReceiverKey {exchange_id, "ex-0-task-0"}, closed) != nullptr;
	};
	auto new_id = []() {
		return UUID::ToString(UUID::GenerateRandomUUID());
	};
	auto idle = [&]() {
		return WaitUntil([&]() {
			return host->PlacesTaken() == 0 && host->PreparedCount() == 0 && exchanges->Size() == open_before;
		});
	};

	// one place: the first sub-query prepared has it, the second is refused and leaves nothing behind
	auto limited = set_limit(1);
	checks.Expect(limited, "test setup: skein_max_subqueries cannot be set");
	auto first = new_id();
	auto second = new_id();
	auto failed = prepare("first/0/selftest-node", ShuffledSubquery(first, server.Address(), false));
	checks.Expect(failed.empty() && registered(first) && host->PlacesTaken() == 1,
	              "a prepared sub-query holds " + std::to_string(host->PlacesTaken()) + " places: " + failed);
	failed = prepare("second/0/selftest-node", ShuffledSubquery(second, server.Address(), false));
	checks.Expect(failed.find("IO") == 0 &&
	                  failed.find("node selftest-node is busy: its 1 places for sub-queries (skein_max_subqueries) "
	                              "are taken") != string::npos,
	              "a node without a place prepared a sub-query: " + failed);
	checks.Expect(!registered(second) && host->PreparedCount() == 1 && host->PlacesTaken() == 1 &&
	                  exchanges->Size() == open_before + 1,
	              "a sub-query the node had no place for left its receiver or a place taken");

	// a sub-query that is not shuffled waits for the place, and has it once the prepared one is cancelled
	auto plain = SubqueryOf(server.Address());
	plain.plan = "plan";
	auto waiting = StartSubquery(server.Address(), "waiting/0/selftest-node", EncodeSubquery(plain));
	auto queued = WaitUntil([&]() { return counters->queued == 1; });
	std::this_thread::sleep_for(std::chrono::milliseconds(50));
	auto still_queued = counters->queued == 1 && host->PlacesTaken() == 1 &&
	                    waiting->answered.wait_for(std::chrono::seconds(0)) != std::future_status::ready;
	CancelRemoteSubquery(server.Address(), "first/0/selftest-node");
	auto end = waiting->End();
	checks.Expect(queued && still_queued && end != "not answered" && counters->queued == 0 &&
	                  counters->queued_total == 1,
	              "a sub-query that is not shuffled did not wait for a place, or never got it: " + end);
	checks.Expect(idle() && !registered(first), "a prepared sub-query that was cancelled kept its place");

	// prepared and never run: its place is free once it expires
	host->SetPreparedTtl(100);
	auto expiring = new_id();
	failed = prepare("expiring/0/selftest-node", ShuffledSubquery(expiring, server.Address(), false));
	checks.Expect(failed.empty() && host->PlacesTaken() == 1, "a sub-query was not prepared: " + failed);
	checks.Expect(idle() && !registered(expiring), "a prepared sub-query that expired kept its place");
	host->SetPreparedTtl(SubqueryHost::PREPARED_TTL_MS);

	// prepared and run: the place is the sub-query's until it has ended, and the next one's then
	auto ran = new_id();
	auto ran_request = ShuffledSubquery(ran, server.Address(), false);
	failed = prepare("ran/0/selftest-node", ran_request);
	auto held = host->PlacesTaken();
	auto running = StartSubquery(server.Address(), "ran/0/selftest-node", ran_request);
	end = running->End();
	checks.Expect(failed.empty() && held == 1 && end != "not answered",
	              "a prepared sub-query did not run to an end: " + failed + " " + end);
	checks.Expect(idle() && counters->queued_total == 1, "a shuffled sub-query that ended kept its place");
	auto next = new_id();
	failed = prepare("next/0/selftest-node", ShuffledSubquery(next, server.Address(), false));
	checks.Expect(failed.empty() && host->PlacesTaken() == 1,
	              "a place that was given back is not the next sub-query's: " + failed);
	CancelRemoteSubquery(server.Address(), "next/0/selftest-node");
	checks.Expect(idle(), "a prepared sub-query that was cancelled kept its place");

	// no limit: nothing is refused
	auto unlimited = set_limit(0);
	failed = prepare("free-a/0/selftest-node", ShuffledSubquery(new_id(), server.Address(), false));
	failed += prepare("free-b/0/selftest-node", ShuffledSubquery(new_id(), server.Address(), false));
	checks.Expect(unlimited && failed.empty() && host->PreparedCount() == 2 && host->PlacesTaken() == 2,
	              "a node without a limit refused a sub-query: " + failed);
	CancelRemoteSubquery(server.Address(), "free-a/0/selftest-node");
	CancelRemoteSubquery(server.Address(), "free-b/0/selftest-node");
	checks.Expect(idle(), "prepared sub-queries that were cancelled kept their places");

	// Still waiting for a place when the node stops, it has read nothing: it ends
	// as interrupted, for the initiator's call and for the receiver of its rows
	limited = set_limit(1);
	failed = prepare("holder/0/selftest-node", ShuffledSubquery(new_id(), server.Address(), false));
	auto gather = make_shared_ptr<ReceiverRegistry>();
	RpcServer initiator(
	    db, "127.0.0.1", 0, "selftest-initiator", []() { return vector<std::pair<string, int64_t>>(); }, gather);
	auto unplaced = SubqueryOf(initiator.Address());
	unplaced.plan = "plan";
	ReceiverKey gather_key {unplaced.query_id, GATHER_RECEIVER_ID};
	auto rows = make_shared_ptr<ReceiveQueue>(1, 1 << 20);
	gather->Register(gather_key, rows);
	auto stopped = StartSubquery(server.Address(), "stopped/0/selftest-node", EncodeSubquery(unplaced));
	queued = WaitUntil([&]() { return counters->queued == 1; });
	checks.Expect(limited && failed.empty() && queued && host->PlacesTaken() == 1,
	              "test setup: no sub-query waits for a place: " + failed);
	host->Stop();
	end = stopped->End();
	checks.Expect(end == "INTERRUPT" && counters->queued == 0,
	              "a sub-query that waited for a place when its node stopped ended with: " + end + " " +
	                  stopped->response.error());
	WorkerEvent last;
	auto polled = NextEvent(*rows, last);
	checks.Expect(polled == StreamPoll::EVENT && last.kind == WorkerEventKind::EXCEPTION &&
	                  last.exception_type == "INTERRUPT",
	              "a sub-query that never had a place ended its rows as if it had sent them all");
	gather->Close(gather_key, "done");
	checks.Expect(idle(), "a node that stopped kept a place");

	auto restored = set_limit(limit_before);
	checks.Expect(restored && WaitUntil([&]() { return host->Unfinished() == 0; }),
	              "the sub-queries of the node do not end");
}

//! `rows` BIGINT values that do not compress, so that a batch of them has the size of its rows
unique_ptr<DataChunk> NoiseChunk(idx_t rows, std::mt19937_64 &random) {
	auto chunk = make_uniq<DataChunk>();
	chunk->Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT}, rows);
	{
		auto writer = FlatVector::Writer<int64_t>(chunk->data[0], rows);
		for (idx_t i = 0; i < rows; i++) {
			writer.WriteValue(int64_t(random() >> 1));
		}
	}
	chunk->CheckCardinality(rows);
	return chunk;
}

//! A sub-query says how many workers send to the initiator's receiver and what that receiver takes: the worker
//! keeps its share of it in calls the initiator has not answered. One that is not told keeps what the window of
//! its node lets through.
void CheckGatherWindow(ClientContext &context, Checks &checks) {
	auto &db = DatabaseInstance::GetDatabase(context);
	auto none = []() {
		return vector<std::pair<string, int64_t>>();
	};
	auto counters = make_shared_ptr<ServerCounters>();
	auto host = make_shared_ptr<SubqueryHost>(db, "selftest-node", counters);
	RpcServer worker(db, "127.0.0.1", 0, "selftest-node", none, make_shared_ptr<ReceiverRegistry>(), host);
	auto gather = make_shared_ptr<ReceiverRegistry>();
	RpcServer initiator(db, "127.0.0.1", 0, "selftest-initiator", none, gather, nullptr,
	                    make_shared_ptr<ScanRegistry>());
	auto channel = ChannelCache::Get(worker.Address(), ChannelKind::CONTROL);
	// (where a prepared sub-query registers the receiver of its bucket: the database's)
	auto buckets = ReceiverRegistry::Get(db);

	const idx_t mib = 1024 * 1024;
	const idx_t senders = 4;
	const idx_t gather_limit = 4 * mib;
	idx_t window = DEFAULT_WINDOW_BYTES;
	Value setting;
	if (db.TryGetCurrentSetting(Identifier("skein_wire_window_bytes"), setting) && !setting.IsNull()) {
		window = UBigIntValue::Get(setting.DefaultCastAs(LogicalType::UBIGINT));
	}
	const idx_t share = SenderWindow(window, gather_limit, senders);
	const idx_t chunks = 4 * mib / (STANDARD_VECTOR_SIZE * sizeof(int64_t));
	checks.Expect(share == mib && share < window, "test setup: a share of " + std::to_string(share) + " bytes");
	const vector<LogicalType> types {LogicalType::BIGINT};
	std::mt19937_64 random(42);

	// The sub-query is one side of a shuffle whose bucket also has a producer this test plays: the rows it puts
	// into the bucket are what the consuming stage returns to the initiator, whose reader takes nothing.
	for (bool told : {true, false}) {
		const string subquery_id = string(told ? "told" : "untold") + "/0/selftest-node";
		auto request = SubqueryOf(initiator.Address());
		request.graph =
		    AggregateGraph(UUID::ToString(UUID::GenerateRandomUUID()),
		                   {{"selftest-node", worker.Address()}, {"feeder", worker.Address()}}, "selftest-node", 0);
		auto &spec = *request.graph;
		spec.stages[0].plan = SerializePlan(*FileScanPlan());
		spec.stages[1].plan = SerializePlan(*MakeExchangeScan(0, types, TableIndex(7)));
		// the feeder's task reads nothing of this test: the rows of its bucket are dropped
		buckets->Close(ReceiverKey {spec.graph_id, ExchangeReceiverId(0, 1)}, "");
		if (told) {
			request.gather_senders = senders;
			request.gather_buffer_bytes = gather_limit;
		}
		const auto bytes = EncodeSubquery(request);
		if (told) {
			auto decoded = DecodeSubquery(bytes);
			checks.Expect(decoded == request && decoded.gather_senders == senders &&
			                  decoded.gather_buffer_bytes == gather_limit,
			              "a sub-query does not carry the senders and the limit of the initiator's receiver");
		} else {
			checks.Expect(DecodeSubquery(bytes).gather_senders == 0 && DecodeSubquery(bytes).gather_buffer_bytes == 0,
			              "a sub-query that does not say them carries senders or a limit");
		}

		ReceiverKey gather_key {request.query_id, GATHER_RECEIVER_ID};
		auto rows = make_shared_ptr<ReceiveQueue>(1, 1);
		gather->Register(gather_key, rows);
		string failed;
		{
			brpc::Controller cntl;
			PrepareCall(cntl, RPC_STATUS_TIMEOUT_MS);
			rpc::PrepareRequest call;
			call.set_subquery_id(subquery_id);
			call.set_worker_id("selftest-node");
			cntl.request_attachment().append(bytes);
			rpc::PrepareResponse response;
			rpc::SkeinService_Stub stub(channel.get());
			stub.PrepareSubquery(&cntl, &call, &response, nullptr);
			failed = cntl.Failed() ? cntl.ErrorText() : response.error();
		}
		bool closed = false;
		auto bucket = buckets->Find(ReceiverKey {spec.graph_id, ExchangeReceiverId(0, 0)}, closed);
		checks.Expect(failed.empty() && bucket, "test setup: the sub-query was not prepared: " + failed);
		if (!bucket) {
			gather->Close(gather_key, "");
			continue;
		}
		idx_t sent = 0;
		for (idx_t i = 0; i < chunks; i++) {
			WorkerEvent event;
			event.node_id = "feeder";
			event.kind = WorkerEventKind::DATA;
			event.chunk = NoiseChunk(STANDARD_VECTOR_SIZE, random);
			bool full = false;
			if (bucket->PushLocal(
			        std::move(event), []() {}, full)) {
				sent += STANDARD_VECTOR_SIZE;
			}
		}
		bucket->Finish("feeder", EndEvent("feeder"));

		auto exec = StartSubquery(worker.Address(), subquery_id, bytes);
		if (told) {
			// what arrives is held, so it is what the worker has in flight: watched for a while once rows came
			idx_t most = 0;
			auto arrived = WaitUntil([&]() { return rows->QueuedBytes() > 0; });
			for (idx_t i = 0; i < 300; i++) {
				most = MaxValue<idx_t>(most, rows->QueuedBytes());
				std::this_thread::sleep_for(std::chrono::milliseconds(1));
			}
			checks.Expect(arrived && most > 0 && most <= share,
			              "a worker that is one of " + std::to_string(senders) + " senders to a receiver of " +
			                  std::to_string(gather_limit) + " bytes has " + std::to_string(most) + " bytes in flight");
		} else {
			checks.Expect(WaitUntil([&]() { return rows->QueuedBytes() > share; }),
			              "a worker that is not told of the other senders has only " +
			                  std::to_string(rows->QueuedBytes()) + " bytes in flight");
		}
		idx_t received = 0;
		auto drained = DrainToEnd(*rows, subquery_id, received);
		auto end = exec->End();
		checks.Expect(drained && received == sent && sent == chunks * STANDARD_VECTOR_SIZE && end.empty(),
		              "the initiator had " + std::to_string(received) + " of " + std::to_string(sent) +
		                  " rows of a sub-query that ended with: " + end + " " + exec->response.error());
		gather->Close(gather_key, "");
	}
	checks.Expect(WaitUntil([&]() { return host->Unfinished() == 0; }), "the sub-queries of the node do not end");
}

//! The input of a consuming stage that has every row of its only producer, and its end, from the start
class ReadyInput : public ExchangeInput {
public:
	explicit ReadyInput(idx_t chunks) : stream(make_shared_ptr<QueueWorkerStream>(1, chunks + 1)) {
		for (idx_t i = 0; i < chunks; i++) {
			WorkerEvent event;
			event.node_id = "producer";
			event.kind = WorkerEventKind::DATA;
			event.chunk = NumberChunk(STANDARD_VECTOR_SIZE, int64_t(i * STANDARD_VECTOR_SIZE));
			if (stream->TryPush(event, nullptr) != StreamPush::ACCEPTED) {
				throw InternalException("test setup: the stream does not take its rows");
			}
			rows += STANDARD_VECTOR_SIZE;
		}
		stream->Finish(EndEvent("producer"));
	}

	WorkerStream &Start(ClientContext &) override {
		return *stream;
	}
	void Cancel() override {
		stream->Close();
	}
	idx_t RowsIn() const override {
		return rows;
	}

private:
	shared_ptr<QueueWorkerStream> stream;
	idx_t rows = 0;
};

//! Counts the rows it is offered; while held it takes none and keeps what wakes the threads that offered them
class HeldConsumer : public ChunkConsumer {
public:
	explicit HeldConsumer(bool held_p) : held(held_p) {
	}

	ChunkOffer Offer(DataChunk &chunk, const InterruptState &interrupt, optional_ptr<ChunkConsumerLocal>) override {
		lock_guard<mutex> guard(lock);
		if (held) {
			waiting.push_back(interrupt);
			refused++;
			return ChunkOffer::BLOCKED;
		}
		rows += chunk.size();
		return ChunkOffer::ACCEPTED;
	}
	void Release() {
		vector<InterruptState> wake;
		{
			lock_guard<mutex> guard(lock);
			held = false;
			wake.swap(waiting);
		}
		for (auto &waiter : wake) {
			waiter.Callback();
		}
	}
	idx_t Rows() {
		lock_guard<mutex> guard(lock);
		return rows;
	}
	idx_t Refused() {
		lock_guard<mutex> guard(lock);
		return refused;
	}

private:
	mutex lock;
	bool held;
	idx_t rows = 0;
	idx_t refused = 0;
	vector<InterruptState> waiting;
};

//! The thread that runs a sub-plan waits for it while the scheduler's threads run its tasks: to its end, while its
//! consumer takes no rows, and when it is interrupted then. It runs the tasks itself only where the scheduler has
//! no thread of its own.
void CheckDrivers(ClientContext &context, Checks &checks) {
	auto &db = DatabaseInstance::GetDatabase(context);
	const bool background = HasBackgroundThreads(db);
	const vector<LogicalType> types {LogicalType::BIGINT};
	const auto plan = SerializePlan(*MakeExchangeScan(0, types, TableIndex(7)));
	const SessionSnapshot session;
	const idx_t chunks = 64;
	const idx_t total = chunks * STANDARD_VECTOR_SIZE;
	const auto before = TasksRunByDrivers();

	struct Run {
		explicit Run(DatabaseInstance &db) : connection(db) {
		}
		// (a connection of its own, as a node gives every sub-query)
		Connection connection;
		SubplanOutcome outcome;
		std::atomic<bool> done {false};
		std::thread thread;
	};
	auto start = [&](shared_ptr<HeldConsumer> consumer, const string &bytes, const vector<LogicalType> &declared) {
		auto run = make_uniq<Run>(db);
		auto &started = *run;
		// (on a thread of its own, as a node runs it, not inside the query of this function)
		run->thread = std::thread([&started, &session, consumer, bytes, declared, chunks]() {
			map<idx_t, shared_ptr<ExchangeInput>> inputs;
			inputs[0] = make_shared_ptr<ReadyInput>(chunks);
			started.outcome = RunSubplan(started.connection, "selftest-node", session, bytes, declared, nullptr,
			                             nullptr, consumer, std::move(inputs));
			started.done = true;
		});
		return run;
	};
	auto text = [](Run &run, HeldConsumer &consumer) {
		auto &outcome = run.outcome;
		return (outcome.ok ? string("ok") : outcome.exception_type + ": " + outcome.message) + ", " +
		       std::to_string(consumer.Rows()) + " rows taken, " + std::to_string(consumer.Refused()) + " refused";
	};

	auto taking = make_shared_ptr<HeldConsumer>(false);
	auto run = start(taking, plan, types);
	run->thread.join();
	checks.Expect(run->outcome.ok && taking->Rows() == total, "a sub-plan ended with " + text(*run, *taking));

	// its consumer takes nothing: the sub-plan waits, and goes on to its end once the consumer does
	auto held = make_shared_ptr<HeldConsumer>(true);
	run = start(held, plan, types);
	auto refused = WaitUntil([&]() { return held->Refused() > 0 || run->done.load(); }) && held->Refused() > 0;
	std::this_thread::sleep_for(std::chrono::milliseconds(50));
	auto waits = !run->done && held->Rows() == 0;
	held->Release();
	run->thread.join();
	checks.Expect(refused && waits,
	              "a sub-plan whose consumer takes no rows does not wait for it: " + text(*run, *held));
	checks.Expect(run->outcome.ok && held->Rows() == total,
	              "a sub-plan whose consumer held it back ended with " + text(*run, *held));

	// interrupted while every task of it waits: no task is left to notice, the thread that waits for them does
	auto stuck = make_shared_ptr<HeldConsumer>(true);
	run = start(stuck, plan, types);
	refused = WaitUntil([&]() { return stuck->Refused() > 0 || run->done.load(); }) && stuck->Refused() > 0;
	run->connection.Interrupt();
	auto stopped = WaitUntil([&]() { return run->done.load(); });
	stuck->Release();
	run->thread.join();
	checks.Expect(refused && stopped,
	              "a sub-plan that waits for its consumer is not stopped by an interrupt: " + text(*run, *stuck));
	checks.Expect(!run->outcome.ok && run->outcome.exception_type == "INTERRUPT" && stuck->Rows() == 0,
	              "an interrupted sub-plan ended with " + text(*run, *stuck));

	// a sub-plan that does not start
	auto none = make_shared_ptr<HeldConsumer>(false);
	run = start(none, plan, {LogicalType::VARCHAR});
	run->thread.join();
	checks.Expect(!run->outcome.ok && none->Rows() == 0 &&
	                  run->outcome.message.find("does not produce the types the initiator declared") != string::npos,
	              "a sub-plan of other types than declared ended with " + text(*run, *none));
	run = start(none, "not a plan", types);
	run->thread.join();
	checks.Expect(!run->outcome.ok && none->Rows() == 0,
	              "a sub-plan that cannot be read ended with " + text(*run, *none));

	auto ran = TasksRunByDrivers() - before;
	checks.Expect(background ? ran == 0 : ran > 0, "the threads that waited for sub-plans ran " + std::to_string(ran) +
	                                                   " steps of them, with " + std::string(background ? "" : "no ") +
	                                                   "threads of the scheduler to run them");
}

//! A database that closes while the rpc pool holds a PrepareSubquery of its node waits for the call to be
//! answered, and closes then
void CheckClose(Checks &checks) {
	auto other = make_uniq<DuckDB>(nullptr);
	string address;
	{
		auto server = make_shared_ptr<SkeinServer>(*other->instance, "127.0.0.1", 0, string());
		address = server->Address();
		// (as SET skein_port does: the server goes with the database)
		other->instance->GetObjectCache().Put(SkeinServer::ObjectType(), server);
	}
	auto channel = ChannelCache::Get(address, ChannelKind::CONTROL);
	auto request = ShuffledSubquery(UUID::ToString(UUID::GenerateRandomUUID()), address, false);
	auto &pool = RpcWorkPool::Instance();
	auto idle = WaitUntil([&]() { return pool.Queued() == 0; });
	PoolGate gate;
	rpc::PrepareResponse answer;
	string failure;
	std::thread caller([&]() {
		brpc::Controller cntl;
		PrepareCall(cntl, RPC_STATUS_TIMEOUT_MS);
		rpc::PrepareRequest call;
		call.set_subquery_id("closing/0/selftest-node");
		call.set_worker_id("selftest-node");
		cntl.request_attachment().append(request);
		rpc::SkeinService_Stub stub(channel.get());
		stub.PrepareSubquery(&cntl, &call, &answer, nullptr);
		failure = cntl.Failed() ? cntl.ErrorText() : string();
	});
	auto held = WaitUntil([&]() { return pool.Queued() == 1; });
	auto closed = make_shared_ptr<std::atomic<bool>>(false);
	std::thread closer([&other, closed]() {
		other.reset();
		*closed = true;
	});
	std::this_thread::sleep_for(std::chrono::milliseconds(100));
	auto waited = !closed->load();
	gate.Open();
	auto ended = WaitUntil([&]() { return closed->load(); });
	caller.join();
	if (ended) {
		closer.join();
	} else {
		// (it hangs: the check fails, and must not wait for it as well)
		closer.detach();
	}
	checks.Expect(gate.holds && idle && held, "test setup: the rpc pool does not hold the call");
	checks.Expect(waited, "a database closes before the call its rpc pool holds is answered");
	checks.Expect(ended && failure.empty() && answer.error().find("stopped serving") != string::npos,
	              "a database that closes does not answer the sub-query it prepares: " + failure + answer.error());
}

//! The clock of the channel cache, stopped and moved ahead by `ahead_ms` only; the real one again when this goes
struct ChannelClock {
	shared_ptr<std::atomic<int64_t>> ahead_ms = make_shared_ptr<std::atomic<int64_t>>(0);

	ChannelClock() {
		auto ahead = ahead_ms;
		auto now = std::chrono::steady_clock::now().time_since_epoch();
		auto start = std::chrono::duration_cast<std::chrono::milliseconds>(now).count();
		ChannelCache::SetClock([ahead, start]() { return start + ahead->load(); });
	}
	~ChannelClock() {
		ChannelCache::SetClock(nullptr);
	}
};

void CheckRuntimeLimits(ClientContext &context, Checks &checks) {
	InitRpcRuntime();
	string value;
	checks.Expect(GFLAGS_NAMESPACE::GetCommandLineOption("max_body_size", &value) &&
	                  value == std::to_string(RPC_MAX_BODY_BYTES),
	              "brpc reads messages up to " + value + " bytes");
	checks.Expect(GFLAGS_NAMESPACE::GetCommandLineOption("socket_max_unwritten_bytes", &value) &&
	                  value == std::to_string(RPC_MAX_UNWRITTEN_BYTES),
	              "brpc lets " + value + " bytes wait on a connection");

	brpc::Controller overcrowded;
	overcrowded.SetFailed(brpc::EOVERCROWDED, "The server is overcrowded");
	auto error = CallError(overcrowded, "selftest-node");
	checks.Expect(error.find("skein: the connection to node selftest-node is overcrowded") != string::npos,
	              "a call on an overcrowded connection fails with: " + error);

	auto &db = DatabaseInstance::GetDatabase(context);
	auto registry = make_shared_ptr<ReceiverRegistry>();
	RpcServer server(
	    db, "127.0.0.1", 0, "selftest-node", []() { return vector<std::pair<string, int64_t>>(); }, registry);
	shared_ptr<InterruptDoneSignalState> signal_state = make_shared_ptr<Wakeup>();
	InterruptState interrupt {weak_ptr<InterruptDoneSignalState>(signal_state)};

	// One chunk that is larger than brpc's own 64 MiB arrives
	const idx_t rows = 9000000;
	ReceiverKey key {"selftest-query", "reader-large"};
	auto queue = make_shared_ptr<ReceiveQueue>(1, 1);
	registry->Register(key, queue);
	auto buffer = make_shared_ptr<SendBuffer>(server.Address(), key, "sender-large", 1);
	auto batch = NumberBatch(rows, 0);
	const idx_t batch_bytes = batch.data.size();
	checks.Expect(batch_bytes > 64 * 1024 * 1024, "the large batch has " + std::to_string(batch_bytes) + " bytes");
	checks.Expect(buffer->Offer(batch, interrupt) == ChunkOffer::ACCEPTED, "an empty buffer refuses a large batch");
	buffer->Finish(EndEvent("sender-large"));
	idx_t received = 0;
	int64_t last = -1;
	bool ended = false;
	WorkerEvent event;
	while (NextEvent(*queue, event) == StreamPoll::EVENT) {
		if (event.kind == WorkerEventKind::DATA) {
			received += event.chunk->size();
			last = event.chunk->GetValue(0, event.chunk->size() - 1).GetValue<int64_t>();
		} else {
			ended = event.kind == WorkerEventKind::END_OF_STREAM;
		}
	}
	checks.Expect(received == rows && last == int64_t(rows) - 1 && ended && buffer->Error().empty(),
	              "a batch of " + std::to_string(batch_bytes) + " bytes arrives with " + std::to_string(received) +
	                  " rows: " + buffer->Error());
	checks.Expect(WaitUntil([&]() { return buffer->Done(); }), "the buffer of a large batch is not done");

	// A batch no call carries fails where it is sent, with the reason, and nothing of it leaves
	ReceiverKey huge_key {"selftest-query", "reader-huge"};
	auto huge_queue = make_shared_ptr<ReceiveQueue>(1, 1);
	registry->Register(huge_key, huge_queue);
	auto huge = make_shared_ptr<SendBuffer>(server.Address(), huge_key, "sender-huge", 1);
	// the same block over and over: the bytes are counted, not held. One byte more than a call carries.
	const idx_t block_bytes = 16 * 1024 * 1024;
	auto block = make_shared_ptr<string>(block_bytes, '\0');
	const idx_t limit = SendBuffer::MaxBatchBytes();
	ChunkBatch too_large;
	too_large.rows = 1;
	while (too_large.data.size() <= limit) {
		auto bytes = MinValue<idx_t>(block->size(), limit + 1 - too_large.data.size());
		too_large.data.append_user_data(&(*block)[0], bytes, [block](void *) {});
	}
	checks.Expect(limit < RPC_MAX_BODY_BYTES && too_large.data.size() == limit + 1 &&
	                  huge->Offer(too_large, interrupt) == ChunkOffer::STOP,
	              "a batch over the limit of a call is taken");
	error = huge->Error();
	// the limit it names is the one it was refused for, not the larger one brpc reads up to
	checks.Expect(error.find("skein: a batch of " + std::to_string(limit + 1) + " bytes for node") != string::npos &&
	                  error.find("is larger than a call between nodes carries (" + std::to_string(limit) + " bytes)") !=
	                      string::npos &&
	                  error.find(std::to_string(RPC_MAX_BODY_BYTES)) == string::npos,
	              "a batch over the limit of a call fails with: " + error);
	checks.Expect(huge->QueuedBytes() == 0 && huge_queue->QueuedBytes() == 0 && huge->Done(),
	              "a batch over the limit of a call is sent");
	registry->Close(key, "");
	registry->Close(huge_key, "");
}

void CheckIdleChannels(ClientContext &context, Checks &checks) {
	auto &db = DatabaseInstance::GetDatabase(context);
	auto make_server = [&]() {
		return make_uniq<RpcServer>(
		    db, "127.0.0.1", 0, "selftest-node", []() { return vector<std::pair<string, int64_t>>(); },
		    make_shared_ptr<ReceiverRegistry>());
	};
	auto held_server = make_server();
	auto idle_server = make_server();
	auto other_server = make_server();
	auto held_address = held_server->Address();
	auto idle_address = idle_server->Address();
	auto other_address = other_server->Address();

	ChannelClock clock;
	auto held = ChannelCache::Get(held_address, ChannelKind::CONTROL);
	ChannelCache::Get(idle_address, ChannelKind::CONTROL);
	checks.Expect(ChannelCache::Holds(held_address, ChannelKind::CONTROL) &&
	                  ChannelCache::Holds(idle_address, ChannelKind::CONTROL),
	              "a channel is gone right after it was asked for");

	// Channels are looked over when one is asked for and the last time is long enough ago
	*clock.ahead_ms = CHANNEL_IDLE_EXPIRE_MS - 60 * 1000;
	ChannelCache::Get(other_address, ChannelKind::CONTROL);
	checks.Expect(ChannelCache::Holds(idle_address, ChannelKind::CONTROL),
	              "a channel is dropped before it was idle for long enough");

	*clock.ahead_ms = CHANNEL_IDLE_EXPIRE_MS + 1000;
	ChannelCache::Get(other_address, ChannelKind::CONTROL);
	checks.Expect(!ChannelCache::Holds(idle_address, ChannelKind::CONTROL),
	              "a channel nobody holds outlives its idle time");
	checks.Expect(ChannelCache::Holds(held_address, ChannelKind::CONTROL),
	              "a channel somebody holds is dropped for being idle");
	checks.Expect(ChannelCache::Holds(other_address, ChannelKind::CONTROL),
	              "a channel that was asked for meanwhile is dropped");

	// Asking for it starts its idle time anew; once nobody holds it, it goes like the others
	*clock.ahead_ms = 2 * CHANNEL_IDLE_EXPIRE_MS;
	checks.Expect(ChannelCache::Get(held_address, ChannelKind::CONTROL) == held,
	              "a held channel is replaced by another");
	held.reset();
	*clock.ahead_ms = 3 * CHANNEL_IDLE_EXPIRE_MS - 60 * 1000;
	ChannelCache::Get(other_address, ChannelKind::CONTROL);
	checks.Expect(ChannelCache::Holds(held_address, ChannelKind::CONTROL),
	              "a channel is dropped although it was asked for lately");
	*clock.ahead_ms = 3 * CHANNEL_IDLE_EXPIRE_MS + 1000;
	ChannelCache::Get(other_address, ChannelKind::CONTROL);
	checks.Expect(!ChannelCache::Holds(held_address, ChannelKind::CONTROL),
	              "a channel that was let go outlives its idle time");

	// A call under way holds its channel, which nothing else does here: the channel stays until the call ended
	auto scans = make_shared_ptr<ScanRegistry>();
	RpcServer busy_server(
	    db, "127.0.0.1", 0, "selftest-node", []() { return vector<std::pair<string, int64_t>>(); },
	    make_shared_ptr<ReceiverRegistry>(), nullptr, scans);
	auto busy_address = busy_server.Address();
	auto distributor = make_shared_ptr<HeldDistributor>();
	auto service = make_shared_ptr<SplitService>(distributor);
	scans->Register("idle-scan", make_shared_ptr<ScanEndpoint>(distributor, service, nullptr));
	auto source = make_shared_ptr<RpcTaskSource>(busy_address, "idle-scan", "w1", make_shared_ptr<ServerCounters>(),
	                                             [](const string &) {});
	auto answer = make_shared_ptr<std::promise<void>>();
	auto answered = answer->get_future();
	source->RequestAsync("scan", 1, [answer](TaskSourceResult) { answer->set_value(); });
	auto under_way = WaitUntil([&]() { return service->Held() == 1; });
	*clock.ahead_ms = 4 * CHANNEL_IDLE_EXPIRE_MS + 2000;
	ChannelCache::Get(other_address, ChannelKind::CONTROL);
	auto kept = ChannelCache::Holds(busy_address, ChannelKind::CONTROL);
	distributor->Release();
	auto ended = answered.wait_for(std::chrono::seconds(10)) == std::future_status::ready;
	// (the call lets go of the channel just after its answer was handed on)
	auto dropped = WaitUntil([&]() {
		*clock.ahead_ms += CHANNEL_SWEEP_INTERVAL_MS;
		ChannelCache::Get(other_address, ChannelKind::CONTROL);
		return !ChannelCache::Holds(busy_address, ChannelKind::CONTROL);
	});
	service->Stop();
	scans->Unregister("idle-scan");
	checks.Expect(under_way && kept, "a channel is dropped for being idle while a call on it is under way");
	checks.Expect(ended && dropped, "a channel outlives its idle time and the call that held it");
}

//! A node has a channel for batches of rows and sub-queries and one for every other call, each with a connection
//! of its own, so that a small call does not wait behind batches. Asking for a channel looks at that channel
//! only; the others are looked over for broken and idle ones once in a while.
void CheckChannelKinds(ClientContext &context, Checks &checks) {
	auto &db = DatabaseInstance::GetDatabase(context);
	auto registry = make_shared_ptr<ReceiverRegistry>();
	auto none = []() {
		return vector<std::pair<string, int64_t>>();
	};
	RpcServer server(db, "127.0.0.1", 0, "selftest-node", none, registry);
	auto address = server.Address();

	ChannelClock clock;
	auto size_before = ChannelCache::Size();
	auto data = ChannelCache::Get(address, ChannelKind::DATA);
	auto control = ChannelCache::Get(address, ChannelKind::CONTROL);
	checks.Expect(data != control, "the calls of both kinds to a node share a channel");
	checks.Expect(data == ChannelCache::Get(address, ChannelKind::DATA) &&
	                  control == ChannelCache::Get(address, ChannelKind::CONTROL),
	              "a node gets a second channel of a kind");
	checks.Expect(ChannelCache::Holds(address, ChannelKind::DATA) &&
	                  ChannelCache::Holds(address, ChannelKind::CONTROL) && ChannelCache::Size() == size_before + 2,
	              "a node does not have two channels");

	// A call on each: they leave this process from two ports
	rpc::StatusResponse response;
	brpc::Controller over_data;
	brpc::Controller over_control;
	checks.Expect(CallStatus(*data, response, over_data) && CallStatus(*control, response, over_control),
	              "Status fails: " + over_data.ErrorText() + over_control.ErrorText());
	checks.Expect(over_data.local_side().port != 0 && over_control.local_side().port != 0 &&
	                  over_data.local_side().port != over_control.local_side().port,
	              "the channels of both kinds to a node share a connection");

	// Many batches in calls the receiver holds, all of them on the data channel: Status is answered meanwhile
	shared_ptr<InterruptDoneSignalState> signal_state = make_shared_ptr<Wakeup>();
	InterruptState interrupt {weak_ptr<InterruptDoneSignalState>(signal_state)};
	const idx_t window = 64ULL * 1024 * 1024;
	const idx_t rows = 32000;
	const idx_t batches = 40;
	const idx_t batch_bytes = NumberBatch(rows, 0).data.size();
	ReceiverKey key {"selftest-kinds", "reader"};
	auto queue = make_shared_ptr<ReceiveQueue>(1, 1);
	registry->Register(key, queue);
	auto data_holders = data.use_count();
	auto control_holders = control.use_count();
	auto buffer = make_shared_ptr<SendBuffer>(address, key, "sender", window, window);
	checks.Expect(data.use_count() == data_holders + 1 && control.use_count() == control_holders,
	              "a send buffer does not keep the data channel of its node");
	idx_t sent = 0;
	checks.Expect(OfferBatches(*buffer, interrupt, batches, rows, sent), "a buffer far from its limit refuses a batch");
	checks.Expect(WaitUntil([&]() { return queue->QueuedBytes() == batches * batch_bytes; }) &&
	                  buffer->InFlightBytes() == batches * batch_bytes,
	              "test setup: the receiver holds " + std::to_string(queue->QueuedBytes()) + " bytes");
	brpc::Controller behind;
	auto asked = std::chrono::steady_clock::now();
	auto answered = CallStatus(*ChannelCache::Get(address, ChannelKind::CONTROL), response, behind);
	auto took = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - asked);
	checks.Expect(answered && took.count() < RPC_STATUS_TIMEOUT_MS && response.node_id() == "selftest-node",
	              "Status is not answered while batches are held on the data connection: " + behind.ErrorText());
	checks.Expect(buffer->InFlightBytes() == batches * batch_bytes, "the held batches were answered meanwhile");
	buffer->Finish(EndEvent("sender"));
	idx_t received = 0;
	checks.Expect(DrainToEnd(*queue, "sender", received) && received == sent, "the held batches do not arrive");
	checks.Expect(WaitUntil([&]() { return buffer->Done(); }) && buffer->Error().empty(),
	              "a buffer is not done after its end: " + buffer->Error());
	registry->Close(key, "");
	buffer.reset();

	// Asking for channels, of many nodes too, does not look the others over: only once the interval has passed
	const idx_t many = 64;
	for (idx_t i = 0; i < many; i++) {
		ChannelCache::Get("127.0.0.1:" + std::to_string(20000 + i), ChannelKind::DATA);
	}
	auto kept = [&]() {
		idx_t count = 0;
		for (idx_t i = 0; i < many; i++) {
			count += ChannelCache::Holds("127.0.0.1:" + std::to_string(20000 + i), ChannelKind::DATA) ? 1 : 0;
		}
		return count;
	};
	checks.Expect(kept() == many && ChannelCache::Size() >= many + 2, "the channels of many nodes are not kept");
	auto sweeps = ChannelCache::Sweeps();
	for (idx_t i = 0; i < 1000; i++) {
		ChannelCache::Get(address, i % 2 == 0 ? ChannelKind::DATA : ChannelKind::CONTROL);
		ChannelCache::Get("127.0.0.1:" + std::to_string(20000 + i % many), ChannelKind::DATA);
	}
	*clock.ahead_ms = CHANNEL_SWEEP_INTERVAL_MS - 1;
	ChannelCache::Get(address, ChannelKind::CONTROL);
	checks.Expect(ChannelCache::Sweeps() == sweeps, "asking for a channel looks the others over " +
	                                                    std::to_string(ChannelCache::Sweeps() - sweeps) +
	                                                    " times before the interval has passed");
	*clock.ahead_ms = CHANNEL_SWEEP_INTERVAL_MS;
	ChannelCache::Get(address, ChannelKind::CONTROL);
	ChannelCache::Get(address, ChannelKind::DATA);
	checks.Expect(ChannelCache::Sweeps() == sweeps + 1, "the channels are not looked over once per interval");
	// (never called, so neither broken nor idle for long)
	checks.Expect(kept() == many, "a sweep drops channels that are in order");

	// A broken channel stays until the next sweep, and beyond it while somebody holds it
	string gone;
	shared_ptr<brpc::Channel> held;
	bool broken = false;
	{
		auto ended =
		    make_uniq<RpcServer>(db, "127.0.0.1", 0, "selftest-gone", none, make_shared_ptr<ReceiverRegistry>());
		gone = ended->Address();
		held = ChannelCache::Get(gone, ChannelKind::DATA);
		auto unheld = ChannelCache::Get(gone, ChannelKind::CONTROL);
		brpc::Controller first;
		brpc::Controller second;
		auto connected = CallStatus(*held, response, first) && CallStatus(*unheld, response, second);
		checks.Expect(connected, "Status fails: " + first.ErrorText() + second.ErrorText());
		ended.reset();
		broken = WaitUntil([&]() { return held->CheckHealth() != 0 && unheld->CheckHealth() != 0; });
	}
	checks.Expect(broken, "test setup: the connections to a server that stopped are in order");
	sweeps = ChannelCache::Sweeps();
	ChannelCache::Get(address, ChannelKind::CONTROL);
	checks.Expect(ChannelCache::Sweeps() == sweeps && ChannelCache::Holds(gone, ChannelKind::CONTROL),
	              "a broken channel is dropped between two sweeps");
	*clock.ahead_ms = 2 * CHANNEL_SWEEP_INTERVAL_MS;
	ChannelCache::Get(address, ChannelKind::CONTROL);
	checks.Expect(ChannelCache::Sweeps() == sweeps + 1 && !ChannelCache::Holds(gone, ChannelKind::CONTROL),
	              "a broken channel nobody holds outlives a sweep");
	checks.Expect(ChannelCache::Holds(gone, ChannelKind::DATA), "a broken channel somebody holds is dropped");
	held.reset();
	*clock.ahead_ms = 3 * CHANNEL_SWEEP_INTERVAL_MS;
	ChannelCache::Get(address, ChannelKind::CONTROL);
	checks.Expect(!ChannelCache::Holds(gone, ChannelKind::DATA), "a broken channel that was let go outlives a sweep");

	// The channels nobody called go when they were idle for long enough, those of the node still asked for stay
	data.reset();
	control.reset();
	*clock.ahead_ms = CHANNEL_IDLE_EXPIRE_MS - 60 * 1000;
	ChannelCache::Get(address, ChannelKind::CONTROL);
	ChannelCache::Get(address, ChannelKind::DATA);
	*clock.ahead_ms = CHANNEL_IDLE_EXPIRE_MS + 1000;
	ChannelCache::Get(address, ChannelKind::CONTROL);
	checks.Expect(kept() == 0, "after their idle time " + std::to_string(kept()) + " idle channels are left");
	checks.Expect(ChannelCache::Holds(address, ChannelKind::DATA) && ChannelCache::Holds(address, ChannelKind::CONTROL),
	              "the channels that were asked for meanwhile are dropped with the idle ones");
}

} // namespace

string RunTransportSelftest(ClientContext &context) {
	Checks checks;
	CheckCrc32c(checks);
	CheckPool(checks);
	CheckCredentials(checks);
	CheckHealth(checks);
	CheckNodeNames(checks);
	CheckRemoteErrors(checks);
	CheckServer(context, checks);
	CheckTls(context, checks);
	CheckRoundTrip(checks);
	CheckCompressionChoice(checks);
	CheckParallelReaders(checks);
	CheckHeldEnd(checks);
	CheckStream(context, checks);
	CheckSendWindow(context, checks);
	CheckParallelEncoding(context, checks);
	CheckRuntimeLimits(context, checks);
	CheckIdleChannels(context, checks);
	CheckChannelKinds(context, checks);
	CheckWorkerPlans(context, checks);
	CheckWorkerCalls(context, checks);
	CheckSplitAnswers(context, checks);
	CheckPrepared(context, checks);
	CheckCancellation(context, checks);
	CheckPlaces(context, checks);
	CheckGatherWindow(context, checks);
	CheckDrivers(context, checks);
	CheckClose(checks);
	return "ok: " + std::to_string(checks.passed) + " checks";
}

} // namespace skein
