//===----------------------------------------------------------------------===//
// The initiator's side of a sub-query that runs on another node
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/frame.hpp"
#include "skein/contracts/plan.hpp"
#include "skein/contracts/task.hpp"
#include "skein/exec/scan_worker.hpp"
#include "skein/planner/session.hpp"
#include "skein/membership/nodes.hpp"

#include "duckdb/common/atomic.hpp"
#include "duckdb/function/table_function.hpp"

#include <thread>

namespace skein {

class Link;
class QueueWorkerStream;

//! Connects to a node and exchanges Hello. Throws IOException when the node cannot be reached or refuses this
//! build. `peer` receives what the node said about itself.
unique_ptr<Link> ConnectNode(const NodeAddress &address, HelloFrame &peer);

class RemoteWorker : public ScanWorker {
public:
	//! `link` is connected and past Hello. Sends `plan` (the scan's sub-plan as this execution runs it) and serves
	//! the connection until the sub-query ends.
	RemoteWorker(unique_ptr<Link> link, string node_id, string query_id, duckdb::shared_ptr<DistributedScan> scan,
	             string plan, duckdb::shared_ptr<QueueWorkerStream> stream, duckdb::shared_ptr<SplitDistributor> distributor,
	             duckdb::shared_ptr<SecretSource> secrets, duckdb::shared_ptr<const SessionSnapshot> session);
	~RemoteWorker() override;

	void Cancel() override;
	idx_t Rows() const override {
		return rows;
	}
	const string &NodeId() const override {
		return node_id;
	}

private:
	void Run();
	//! Waits for room in the stream. Returns false when the reader is gone.
	bool Push(WorkerEvent &event);

	unique_ptr<Link> link;
	string node_id;
	string query_id;
	duckdb::shared_ptr<DistributedScan> scan;
	string plan;
	duckdb::shared_ptr<QueueWorkerStream> stream;
	duckdb::shared_ptr<SplitDistributor> distributor;
	//! Renews a secret of this session when the worker's copy is refused
	duckdb::shared_ptr<SecretSource> secrets;
	duckdb::shared_ptr<const SessionSnapshot> session;
	duckdb::atomic<idx_t> rows {0};
	duckdb::atomic<bool> cancelled {false};
	std::thread thread;
};

//! skein_cluster_status(): one row per node of skein_cluster_nodes: reachable or why not, and its counters.
duckdb::TableFunction GetClusterStatusFunction();

} // namespace skein
