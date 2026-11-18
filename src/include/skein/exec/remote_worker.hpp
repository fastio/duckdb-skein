//===----------------------------------------------------------------------===//
// The initiator's side of a sub-query that runs on another node
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/frame.hpp"
#include "skein/contracts/plan.hpp"
#include "skein/contracts/subquery.hpp"
#include "skein/contracts/task.hpp"
#include "skein/exec/scan_worker.hpp"
#include "skein/planner/session.hpp"
#include "skein/membership/nodes.hpp"

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/function/table_function.hpp"

#include <thread>

namespace skein {

class Link;
class QueueWorkerStream;

//! Connects to a node and exchanges Hello. Throws IOException when the node cannot be reached or refuses this
//! build. `peer` receives what the node said about itself.
unique_ptr<Link> ConnectNode(const NodeAddress &address, HelloFrame &peer, bool same_build = true);

//! A connection to a node, past Hello, that no sub-query uses
struct NodeLink {
	unique_ptr<Link> link;
	//! What the node said about itself
	HelloFrame peer;
	//! Taken from the pool, not connected for this use
	bool reused = false;
};

//! The idle connections of this process to other nodes. A sub-query that ends in order leaves its connection
//! here for the next one; a connection that was cancelled, broke or carried a protocol error is closed instead.
class NodePool {
public:
	//! How long a connection may sit idle before it is no longer reused, from skein_pool_idle_seconds; 0: the
	//! pool is off
	static int64_t IdleLimitUs(duckdb::ClientContext &context);
	//! Whether an idle connection is checked for a close by its peer before it is used again; off only in tests
	//! (skein_test_pool_skip_probe), to use connections that are already gone
	static bool ProbeIdle(duckdb::ClientContext &context);
	//! An idle connection to the node that is still open and young enough, else a new one (ConnectNode)
	static NodeLink Acquire(const NodeAddress &address, int64_t idle_limit_us, bool probe = true);
	//! Keeps a connection whose last exchange is complete
	static void Release(const NodeAddress &address, NodeLink link, int64_t idle_limit_us);
};

class RemoteWorker : public ScanWorker {
public:
	//! `link` is connected and past Hello; it goes back to the pool when the sub-query ends in order. Sends `plan` (the scan's sub-plan as this execution runs it) and serves
	//! the connection until the sub-query ends.
	//! `nodes`: the nodes of the scan; one of them takes over when this one is lost before any of its rows
	//! arrived, at most `max_takeovers` times.
	//! With `exchange` (a shuffled aggregate), `plan` is the producing stage and the rows are those of the
	//! consuming stage the node runs, none for a node that only produces.
	RemoteWorker(NodeAddress address, NodeLink link, int64_t idle_limit_us, vector<NodeAddress> nodes,
	             idx_t max_takeovers, string query_id, duckdb::shared_ptr<DistributedScan> scan,
	             string plan, duckdb::shared_ptr<QueueWorkerStream> stream, duckdb::shared_ptr<SplitDistributor> distributor,
	             duckdb::shared_ptr<SecretSource> secrets, duckdb::shared_ptr<const SessionSnapshot> session,
	             duckdb::unique_ptr<ExchangeSpec> exchange = nullptr);
	~RemoteWorker() override;

	void Cancel() override;
	idx_t Rows() const override {
		return rows;
	}
	//! As the node reported them
	idx_t ExchangeRowsOut() const override {
		return exchange_rows_out;
	}
	idx_t ExchangeRowsIn() const override {
		return exchange_rows_in;
	}
	string NodeId() override;
	vector<string> Lost() override;

private:
	void Run();
	//! Waits for room in the stream. Returns false when the reader is gone.
	bool Push(WorkerEvent &event);
	//! Replaces a connection from the pool that turned out to be gone by a new one. Returns false when cancelled
	//! meanwhile; throws when the node cannot be reached.
	bool Reconnect();
	//! One sub-query on the current connection, to its end. Returns whether it ended in order (the node sent its
	//! last frame); `delivered`: rows of it have arrived.
	bool Serve(SubqueryRequest &request, WorkerEvent &end, bool &delivered);
	//! After the node was lost with none of its rows here: gives back what it was handed and connects to a node
	//! that runs the sub-query again. Returns false when cancelled or when no node can be reached (said in `end`).
	bool TakeOver(WorkerEvent &end);

	NodeAddress address;
	//! The link is used by the thread that serves it and by Cancel; `link_lock` guards its hand-over to the pool
	NodeLink link;
	duckdb::mutex link_lock;
	int64_t idle_limit_us;
	vector<NodeAddress> nodes;
	idx_t max_takeovers;
	//! The node the sub-query runs on, and the name it asks for splits under; `link_lock` guards both
	string node_id;
	string worker_id;
	vector<string> lost;
	string query_id;
	duckdb::shared_ptr<DistributedScan> scan;
	string plan;
	duckdb::shared_ptr<QueueWorkerStream> stream;
	duckdb::shared_ptr<SplitDistributor> distributor;
	//! Renews a secret of this session when the worker's copy is refused
	duckdb::shared_ptr<SecretSource> secrets;
	duckdb::shared_ptr<const SessionSnapshot> session;
	//! This node's side of a shuffled aggregate; sent with the sub-query
	duckdb::unique_ptr<ExchangeSpec> exchange;
	duckdb::atomic<idx_t> rows {0};
	duckdb::atomic<idx_t> exchange_rows_out {0};
	duckdb::atomic<idx_t> exchange_rows_in {0};
	duckdb::atomic<bool> cancelled {false};
	std::thread thread;
};

//! skein_cluster_status(): one row per node of skein_cluster_nodes: reachable or why not, and its counters.
duckdb::TableFunction GetClusterStatusFunction();

} // namespace skein
