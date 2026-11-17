//===----------------------------------------------------------------------===//
// remote-exec: a node serving sub-queries to initiators
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/frame.hpp"

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/storage/object_cache.hpp"

#include <thread>

namespace duckdb {
class DatabaseInstance;
} // namespace duckdb

namespace skein {

class Link;
class Listener;

//! What this build says in Hello; nodes only work together when all of it matches
HelloFrame LocalHello(const string &node_id);
//! Empty when `peer` is a node this build can work with, otherwise how the two differ, the peer's side first
string HelloMismatch(const HelloFrame &peer);
//! skein_test_version: the skein version this process claims in Hello from now on; empty: its own
void SetTestSkeinVersion(const string &version);

//! skein_wire_compression: whether a node compresses the data frames it sends
enum class WireCompression : uint8_t {
	AUTO = 0, //!< lz4 when that gets the rows of a connection to the initiator faster than sending them as they are
	LZ4 = 1,
	NONE = 2,
};
//! Throws InvalidInputException for anything but auto, lz4 or none
WireCompression ParseWireCompression(const string &value);

//! skein_wire_max_frame_bytes: rows are collected into data frames of about this size
static constexpr idx_t DEFAULT_FRAME_BYTES = 256 * 1024;
//! Above this a data frame would hold up control frames for too long
static constexpr idx_t MAX_FRAME_BYTES = 1024 * 1024;

//! Counters of a serving node, reported in Pong
struct ServerCounters {
	duckdb::atomic<int64_t> running {0};
	duckdb::atomic<int64_t> completed {0};
	duckdb::atomic<int64_t> failed {0};
	duckdb::atomic<int64_t> cancelled {0};
	//! Longest time between a cancel (or the initiator going away) and the end of the sub-query
	duckdb::atomic<int64_t> max_cancel_us {0};
	//! Split requests this node sent to initiators, and how long it waited for the answers
	duckdb::atomic<int64_t> task_requests {0};
	duckdb::atomic<int64_t> task_wait_us {0};
	duckdb::atomic<int64_t> max_task_wait_us {0};
	//! Time scan threads spent parked because the scan had no split to start and no file to join; the thread
	//! that is asking the initiator is counted in task_wait_us instead
	duckdb::atomic<int64_t> scan_idle_us {0};
	//! Secrets this node asked an initiator to renew because storage refused them
	duckdb::atomic<int64_t> secret_renewals {0};
	//! Data frames sent to initiators: how many, the chunks and bytes in them, and where the time of the sending
	//! threads went (summed over threads; kept in nanoseconds, a frame takes microseconds, and reported in
	//! microseconds)
	duckdb::atomic<int64_t> data_frames {0};
	duckdb::atomic<int64_t> data_chunks {0};
	duckdb::atomic<int64_t> data_compressed_frames {0};
	duckdb::atomic<int64_t> data_raw_bytes {0};
	duckdb::atomic<int64_t> data_wire_bytes {0};
	duckdb::atomic<int64_t> data_serialize_ns {0};
	duckdb::atomic<int64_t> data_checksum_ns {0};
	duckdb::atomic<int64_t> data_compress_ns {0};
	duckdb::atomic<int64_t> data_wait_ns {0};
	duckdb::atomic<int64_t> data_send_ns {0};
	//! Connections this node accepted. Initiators keep theirs for further sub-queries, so this grows slower
	//! than the sub-queries do.
	duckdb::atomic<int64_t> connections {0};

	//! Name and value of every counter, in the order skein_cluster_status() shows them
	vector<std::pair<string, int64_t>> Snapshot() const;
	static vector<string> Names();
};

//! The listener of a node and the connections it serves. Lives in the database's object cache, so it stops when
//! the database shuts down.
class SkeinServer : public duckdb::ObjectCacheEntry {
public:
	SkeinServer(duckdb::DatabaseInstance &db, const string &address, int port, string node_id);
	~SkeinServer() override;

	static string ObjectType() {
		return "skein_server";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	duckdb::optional_idx GetEstimatedCacheMemory() const override {
		return duckdb::optional_idx();
	}

	int Port() const;
	const string &NodeId() const {
		return node_id;
	}
	ServerCounters counters;

private:
	struct Session;
	void AcceptLoop();
	void Serve(Session &session);

	duckdb::DatabaseInstance &db;
	string node_id;
	unique_ptr<Listener> listener;
	std::thread acceptor;
	duckdb::mutex lock;
	vector<unique_ptr<Session>> sessions;
	bool stopping = false;
};

} // namespace skein
