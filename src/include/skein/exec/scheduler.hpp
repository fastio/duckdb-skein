//===----------------------------------------------------------------------===//
// scheduler: hands out the splits of a scan to the workers that ask for them
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/task.hpp"

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/shared_ptr.hpp"

#include <deque>
#include <functional>

namespace skein {

//! What one node took from a scan
struct NodeScanStats {
	idx_t requests = 0;
	idx_t splits = 0;
	//! Of `splits`, those taken from the queue of another node
	idx_t stolen = 0;
	//! What the files of `splits` hold according to the manifests: rows (before deletes) and bytes
	idx_t split_rows = 0;
	idx_t split_bytes = 0;
};

struct DistributorOptions {
	//! Give a file to the node its path hashes to, so that the node's file cache is hit by every query and from
	//! every initiator. Off: splits go to whoever asks first, in the order the iterator produces them.
	bool affinity = true;
	//! How long the queue of a node that has not asked for work yet is safe from stealing, counted from the first
	//! attempt to steal
	int64_t steal_wait_us = 0;
	//! Splits a node's queue holds before further splits of that node go to whoever reads them from the iterator.
	//! A node that asks before the others reads the iterator ahead and fills their queues; this bounds what a scan
	//! over very many files keeps in memory that way (a split is 1-2 KB), at the price of affinity beyond it.
	idx_t max_queued = 16384;
	//! Remember what a node was handed until its first rows arrive, so that it can be given out again when the
	//! node is lost before that (OnNodeLost). A split is 1-2 KB.
	bool remember_handed = false;
	//! Microseconds; the steady clock unless a test supplies its own
	std::function<int64_t()> clock;
};

//! Hands out the splits of one scan, as ClickHouse's StorageObjectStorageStableTaskDistributor does:
//!   1. a node first gets the splits waiting in its own queue;
//!   2. then the iterator is read on: a split whose file belongs to the node is handed out, any other is queued
//!      for its owner;
//!   3. once the iterator is exhausted the node steals, one split per request, from the queue with the most
//!      bytes left.
//! The owner of a file is the node with the highest hash of (node id, file path) among the nodes of the scan
//! (rendezvous hashing): it does not depend on which node is the initiator, and adding or removing a node moves
//! only that node's share.
class AffinityDistributor : public SplitDistributor {
public:
	AffinityDistributor(unique_ptr<SplitIterator> iterator, vector<string> node_ids,
	                    DistributorOptions options = DistributorOptions());

	TaskReply OnTaskRequest(const string &node_id, const string &scan_id, idx_t count) override;
	void OnNodeSeen(const string &node_id) override;
	void OnNodeBusy(const string &node_id) override;
	void Drain() override;
	void OnNodeDelivered(const string &node_id) override;
	void OnNodeLost(const string &node_id) override;

	duckdb::map<string, NodeScanStats> Stats();
	//! How far the scan is, from 0 to 1, by the rows of the splits the nodes are through with: a node is taken
	//! to be reading what it was handed last. Negative while there is nothing to go by.
	double Progress();
	//! The node a file belongs to among `node_ids`
	static const string &Owner(const vector<string> &node_ids, const string &file_path);

private:
	struct Node {
		std::deque<SplitDesc> queue;
		idx_t queued_bytes = 0;
		//! Asked for work at least once
		bool seen = false;
		bool busy = false;
		//! Its rows have started to arrive
		bool delivered = false;
		//! What it was handed, while that can still be given out again (DistributorOptions::remember_handed)
		vector<SplitDesc> handed;
		//! Rows of the splits of its last answer
		idx_t last_rows = 0;
		NodeScanStats stats;
	};

	duckdb::mutex lock;
	unique_ptr<SplitIterator> iterator;
	vector<string> node_ids;
	DistributorOptions options;
	duckdb::map<string, Node> nodes;
	bool drained = false;
	bool iterator_done = false;
	//! Rows of the splits the iterator has produced so far
	idx_t listed_rows = 0;
	//! What Progress() said last
	duckdb::atomic<double> last_progress {-1};
	//! When a node first found nothing but queues it may not steal from yet; -1: not yet
	int64_t first_steal_attempt = -1;
};

//! The splits of a sub-plan with more than one scan. Those of the scan the workers share come from `shared`; every
//! other scan is read in full by each worker, which is handed all of its splits (the small side of a join the
//! workers run).
class BroadcastRouter : public SplitDistributor {
public:
	explicit BroadcastRouter(duckdb::shared_ptr<SplitDistributor> shared);
	//! Adds a scan every node reads in full. Its splits are listed when the first node asks for them.
	void AddBroadcast(const string &scan_id, unique_ptr<SplitIterator> iterator);

	TaskReply OnTaskRequest(const string &node_id, const string &scan_id, idx_t count) override;
	void OnNodeSeen(const string &node_id) override;
	void OnNodeBusy(const string &node_id) override;
	void Drain() override;
	void OnNodeDelivered(const string &node_id) override;
	void OnNodeLost(const string &node_id) override;

private:
	struct Broadcast {
		unique_ptr<SplitIterator> iterator;
		bool listed = false;
		vector<SplitDesc> splits;
		//! How many of the splits each node has been handed
		duckdb::map<string, idx_t> handed;
	};

	duckdb::shared_ptr<SplitDistributor> shared;
	duckdb::mutex lock;
	duckdb::map<string, Broadcast> broadcasts;
	bool drained = false;
};

//! A TaskSource that asks a distributor in the same process (the initiator's own worker).
class LocalTaskSource : public TaskSource {
public:
	LocalTaskSource(SplitDistributor &distributor, string node_id);
	TaskSourceResult Request(const string &scan_id, idx_t count) override;

private:
	SplitDistributor &distributor;
	string node_id;
};

//! Deterministic checks of the distributor with a list of splits and scripted workers. Returns a one-line report
//! ("ok: ..."); throws InternalException on the first failure.
duckdb::string RunSchedulerSelftest();

} // namespace skein
