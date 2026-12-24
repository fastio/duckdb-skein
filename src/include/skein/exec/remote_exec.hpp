// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// remote-exec: a node serving sub-queries to initiators
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/string.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/vector.hpp"

#include "duckdb/common/atomic.hpp"
#include "duckdb/storage/object_cache.hpp"

#include <utility>

namespace duckdb {
class DatabaseInstance;
} // namespace duckdb

namespace skein {

using duckdb::idx_t;
using duckdb::string;
using duckdb::unique_ptr;
using duckdb::vector;

class ExchangeRegistry;
class StageDriver;
class RpcServer;
class SubqueryHost;

//! skein_wire_compression: whether a node compresses the batches of rows it sends
enum class WireCompression : uint8_t {
	AUTO = 0, //!< lz4 while sampled batches shrink to 85 % or less at 300 MB/s or more (CompressionChooser)
	LZ4 = 1,
	NONE = 2,
};
//! Throws InvalidInputException for anything but auto, lz4 or none
WireCompression ParseWireCompression(const string &value);

//! skein_wire_max_frame_bytes: rows are collected into batches of about this size
static constexpr idx_t DEFAULT_FRAME_BYTES = 256 * 1024;
//! The largest batch skein_wire_max_frame_bytes allows: a larger one would hold the rows back for too long
static constexpr idx_t MAX_FRAME_BYTES = 1024 * 1024;
//! skein_wire_window_bytes: bytes of batches one sender keeps in calls that are not answered yet
static constexpr idx_t DEFAULT_WINDOW_BYTES = 8ULL * 1024 * 1024;
//! The window of one of `senders` senders to a receiver that holds calls back past `receiver_limit_bytes`: the
//! lower of `window_bytes` and its share of that limit, so that the senders together stay within it. The share is
//! at least a batch (DEFAULT_FRAME_BYTES): with very many senders they exceed the limit rather than send next to
//! nothing per call. `window_bytes` when `senders` is 0.
idx_t SenderWindow(idx_t window_bytes, idx_t receiver_limit_bytes, idx_t senders);

//! Counters of a serving node, reported in Status
struct ServerCounters {
	//! 1 while the node drains (skein_drain): it takes no new statements of other nodes, which hear of it here
	duckdb::atomic<int64_t> draining {0};
	duckdb::atomic<int64_t> running {0};
	duckdb::atomic<int64_t> completed {0};
	duckdb::atomic<int64_t> failed {0};
	duckdb::atomic<int64_t> cancelled {0};
	//! Of `running`, the sub-queries that wait for one of the node's skein_max_subqueries places; how many ever
	//! had to wait, and for how long together
	duckdb::atomic<int64_t> queued {0};
	duckdb::atomic<int64_t> queued_total {0};
	duckdb::atomic<int64_t> queue_wait_us {0};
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
	//! Batches of rows this node sent, to initiators and to the receivers of exchanges: how many, the chunks and
	//! bytes in them, and the time the sending threads spent serializing and compressing them (summed over
	//! threads; kept in nanoseconds, a batch takes microseconds, and reported in microseconds)
	duckdb::atomic<int64_t> data_batches {0};
	duckdb::atomic<int64_t> data_chunks {0};
	duckdb::atomic<int64_t> data_compressed_batches {0};
	duckdb::atomic<int64_t> data_raw_bytes {0};
	duckdb::atomic<int64_t> data_wire_bytes {0};
	duckdb::atomic<int64_t> data_serialize_ns {0};
	duckdb::atomic<int64_t> data_compress_ns {0};
	//! Shuffled sub-queries of this node whose exchange is open now, prepared or running (the registry's, when the
	//! counters are read)
	duckdb::atomic<int64_t> exchange_open {0};
	//! Rows the producing stages of shuffled sub-queries put into their exchanges, and rows their consuming
	//! stages read from the producers, since the node started
	duckdb::atomic<int64_t> exchange_rows_out {0};
	duckdb::atomic<int64_t> exchange_rows_in {0};
	//! The stages of shuffled sub-queries the node's driver threads drive now, and the most they ever drove at
	//! once: every stage of a sub-query's part, from its start to the end of its buckets
	duckdb::atomic<int64_t> stage_threads {0};
	duckdb::atomic<int64_t> stage_threads_peak {0};
	//! The node's driver threads (skein_stage_drivers), when the counters are read
	duckdb::atomic<int64_t> stage_driver_threads {0};
	//! Places of skein_max_stages the prepared and running sub-queries of this node hold now
	duckdb::atomic<int64_t> stages_running {0};
	//! Times the statements of this initiator found a node without a place for a sub-query (skein_max_stages,
	//! skein_max_subqueries) and asked all the nodes of the scan again
	duckdb::atomic<int64_t> admission_retries {0};
	//! Of the statements of this initiator (StatementAdmission, when the counters are read): those that hold one
	//! of its skein_max_statements places now, those that wait for one, and how many ever had to wait
	duckdb::atomic<int64_t> statements_running {0};
	duckdb::atomic<int64_t> statements_queued {0};
	duckdb::atomic<int64_t> statements_queued_total {0};
	// (Snapshot ends with swallowed_errors: the errors the process swallowed where failing only costs an
	// optimization, SwallowedErrors when the counters are read)

	//! Adds `delta` (negative when they end) to stage_threads, and raises stage_threads_peak to it
	void AddStageThreads(int64_t delta);
	//! Name and value of every counter, in the order skein_cluster_status() shows them
	vector<std::pair<string, int64_t>> Snapshot() const;
	static vector<string> Names();
};

//! The brpc server of a node: it runs sub-queries for initiators, takes the buckets of exchanges and answers
//! Status, on skein_port. Lives in the database's object cache, so it stops when the database shuts down.
class SkeinServer : public duckdb::ObjectCacheEntry {
public:
	//! Throws IOException when it cannot listen. Without `node_id` the node is named node-<port>.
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
	//! host:port the other nodes of a cluster connect to: the address the server is bound to
	string Address() const;
	//! The server of this process; null when it has none (skein_port is not set)
	static duckdb::shared_ptr<SkeinServer> Get(duckdb::DatabaseInstance &db);
	const string &NodeId() const {
		return node_id;
	}
	//! The listener takes TLS connections only (the skein_tls_* files were set when it started)
	bool Tls() const {
		return tls;
	}

	//! Shared with the sub-queries and their calls, which may end after the server
	const duckdb::shared_ptr<ServerCounters> counters;
	//! The counters as Status answers them: those that are read from elsewhere are brought up to date first
	vector<std::pair<string, int64_t>> Counters();

private:
	//! The open exchanges of the shuffled sub-queries of this node, for exchange_open
	duckdb::shared_ptr<ExchangeRegistry> exchanges;
	//! Runs the sub-queries of this node; held until they have all ended
	duckdb::shared_ptr<StageDriver> driver;
	duckdb::DatabaseInstance &db;
	string node_id;
	bool tls = false;
	duckdb::shared_ptr<SubqueryHost> host;
	unique_ptr<RpcServer> rpc;
};

} // namespace skein
