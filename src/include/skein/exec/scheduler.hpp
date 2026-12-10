// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// scheduler: hands out the splits of a scan to the workers that ask for them
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/task.hpp"

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/shared_ptr.hpp"

#include <condition_variable>
#include <deque>
#include <chrono>
#include <functional>
#include <thread>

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
	//! What the node reported it read to the end, of this scan and of those its sub-plan reads in full (the small
	//! side of a join): rows (before deletes and filters) and bytes
	idx_t read_rows = 0;
	idx_t read_bytes = 0;
	//! The rows its scans returned of what it read: after deletes and the filters pushed into the scan
	idx_t scan_rows_out = 0;
	//! Columns of its scans that the joins of its own sub-query filtered while it ran
	idx_t runtime_filters = 0;
};

//! What a node reported it read of one scan, as totals
struct ScanReadTotals {
	idx_t rows = 0;
	idx_t bytes = 0;
	idx_t output_rows = 0;
	idx_t runtime_filters = 0;
};

struct DistributorOptions {
	//! Give a file to the node its path hashes to, so that the node's file cache is hit by every query and from
	//! every initiator. Off: splits go to whoever asks first, in the order the iterator produces them.
	bool affinity = true;
	//! The scan is read by the buckets of a column (SplitDesc::bucket): a split goes to the node of its bucket,
	//! the bucket modulo the number of nodes in their order, and to no other, whatever that node does. Two scans
	//! with the same nodes then have equal buckets on the same node. A split without a bucket goes to the first.
	bool by_bucket = false;
	//! How long the queue of a node that has not asked for work yet is safe from stealing, counted from the first
	//! attempt to steal
	int64_t steal_wait_us = 0;
	//! How long a node that has nothing left to read waits for the splits of a node that keeps up: after that it
	//! takes one, whatever the owner does, so that no wait depends on a node that has stopped taking its splits.
	//! Negative: it waits as long as the owner keeps up.
	int64_t wait_timeout_us = -1;
	//! Splits a node's queue holds before further splits of that node go to whoever reads them from the iterator.
	//! A node that asks before the others reads the iterator ahead and fills their queues; this bounds what a scan
	//! over very many files keeps in memory that way (a split is 1-2 KB), at the price of affinity beyond it.
	idx_t max_queued = 16384;
	//! Remember what a node was handed until its first rows arrive, so that it can be given out again when the
	//! node is lost before that (OnNodeLost). A split is 1-2 KB.
	bool remember_handed = false;
	//! Called with what a node read since its previous report (OnNodeRead), of any scan, without the lock held
	std::function<void(idx_t rows, idx_t bytes)> on_read;
	//! Microseconds; the steady clock unless a test supplies its own
	std::function<int64_t()> clock;
};

//! Hands out the splits of one scan:
//!   1. a node first gets the splits waiting in its own queue;
//!   2. then the iterator is read on: a split whose file belongs to the node is handed out, any other is queued
//!      for its owner;
//!   3. once the iterator is exhausted the node steals, one split per request, from the queue with the most
//!      bytes left among those it may steal from: of a node that ended, was lost or has not asked for work by
//!      the end of the steal window, or of a node that would read its queue later than the thief would read the
//!      split it takes. A queue whose owner keeps up stays with it, as its files are in its cache, for as long
//!      as a node waits for one (DistributorOptions::wait_timeout_us).
//! The owner of a file is the node with the highest hash of (node id, file path) among the nodes of the scan
//! (rendezvous hashing): it does not depend on which node is the initiator, and adding or removing a node moves
//! only that node's share.
class AffinityDistributor : public SplitDistributor {
public:
	AffinityDistributor(unique_ptr<SplitIterator> iterator, vector<string> node_ids,
	                    DistributorOptions options = DistributorOptions());
	//! Of a scan whose stage starts later (after runtime filters): the nodes are told to WAIT until Release, and
	//! the iterator is made by `make_iterator` when the first of them asks after that
	AffinityDistributor(std::function<unique_ptr<SplitIterator>()> make_iterator, vector<string> node_ids,
	                    DistributorOptions options = DistributorOptions());

	TaskReply OnTaskRequest(const string &node_id, const string &scan_id, idx_t count) override;
	void OnNodeSeen(const string &node_id) override;
	void Drain() override;
	void OnNodeDelivered(const string &node_id) override;
	void OnNodeLost(const string &node_id) override;
	void OnNodeRead(const string &node_id, const string &scan_id, idx_t rows, idx_t bytes, idx_t output_rows) override;
	void OnNodeFiltered(const string &node_id, const string &scan_id, idx_t columns) override;
	void OnNodeFinished(const string &node_id) override;
	void OnChange(std::function<void()> callback) override;
	int64_t WaitBoundUs() override;
	string DescribeQueues(const string &scan_id) override;

	duckdb::map<string, NodeScanStats> Stats();
	//! How far the scan is, from 0 to 1: the rows the nodes read of it over those of its splits, or the bytes when
	//! the splits do not say how many rows they have. Reads of other scans of the sub-plan do not count. Negative
	//! while there is nothing to go by.
	double Progress();
	//! The node a file belongs to among `node_ids`
	static const string &Owner(const vector<string> &node_ids, const string &file_path);
	//! Lists no more splits and lets the iterator go now: it may use the session of the query, which the calls of
	//! workers that still hold the distributor can outlive
	void ReleaseIterator();
	//! The splits may be handed out (a distributor made with an iterator is released from the start)
	void Release();
	//! Lists the splits again with `make_iterator` (built with filters that came after the release) and hands out
	//! only those of them it has not handed out; returns how many it no longer hands out. Does nothing once the
	//! iterator was let go (ReleaseIterator) or the scan drained.
	idx_t Refine(std::function<unique_ptr<SplitIterator>()> make_iterator);

private:
	struct Node {
		std::deque<SplitDesc> queue;
		idx_t queued_bytes = 0;
		//! Asked for work at least once
		bool seen = false;
		//! When it was first told to WAIT since it last got an answer; -1: it is not waiting
		int64_t waiting_since = -1;
		//! It was last told to WAIT before its wait was over (DistributorOptions::wait_timeout_us): time alone
		//! gives it another answer
		bool wait_ends = false;
		//! Its rows have started to arrive
		bool delivered = false;
		//! Its sub-query ended: it asks for nothing more
		bool finished = false;
		//! When it first asked for work; -1: not yet
		int64_t first_request_us = -1;
		//! What it was handed, while that can still be given out again (DistributorOptions::remember_handed)
		vector<SplitDesc> handed;
		//! What it read, by scan
		duckdb::map<string, ScanReadTotals> reads;
		NodeScanStats stats;
	};

	//! Whether `thief` may take the last split of the queue of `victim` now
	bool MayStealFrom(const Node &thief, const Node &victim, int64_t now) const;
	//! Whether `node` has waited as long as a node waits for one that keeps up
	bool WaitIsOver(const Node &node, int64_t now) const;
	//! Calls the OnChange callback; without `lock` held
	void Changed();

	duckdb::mutex lock;
	//! Held while the iterator is read; `lock` is not, so that nodes with splits of their own are served meanwhile.
	//! Taken before `lock` when both are held.
	duckdb::mutex iterator_lock;
	unique_ptr<SplitIterator> iterator;
	//! Makes the iterator, once released; under `iterator_lock`
	std::function<unique_ptr<SplitIterator>()> make_iterator;
	//! Set with both locks held, so either one is enough to read it
	bool released = true;
	vector<string> node_ids;
	DistributorOptions options;
	duckdb::map<string, Node> nodes;
	bool drained = false;
	//! Set with both locks held, so either one is enough to read it
	bool iterator_done = false;
	//! ReleaseIterator was called: nothing is listed any more, not even by Refine; under `iterator_lock`
	bool listing_ended = false;
	//! Rows and bytes of the splits the iterator has produced so far
	idx_t listed_rows = 0;
	idx_t listed_bytes = 0;
	//! The scan of the splits the iterator produces
	string scan_id;
	//! SplitIterator::EstimatedRecords(), once it could be asked without waiting for the iterator
	idx_t estimated_records = 0;
	bool estimated = false;
	//! When a node first found nothing but queues it may not steal from yet; -1: not yet
	int64_t first_steal_attempt = -1;
	std::function<void()> on_change;
};

//! The splits of a distributed scan whose stages have more than one scan, each found by its scan id. The scans the
//! workers share have a distributor each; every other scan is read in full by each worker, which is handed all of
//! its splits (the small side of a join the workers run).
class ScanRouter : public SplitDistributor {
public:
	//! Adds a scan the workers share. What a node read of a scan that was not added counts with the first of these.
	void AddShared(const string &scan_id, duckdb::shared_ptr<AffinityDistributor> distributor);
	//! Adds a scan every node reads in full. Its splits are listed when the first node asks for them.
	void AddBroadcast(const string &scan_id, unique_ptr<SplitIterator> iterator);
	//! As AffinityDistributor::ReleaseIterator, for the scans read in full
	void ReleaseIterators();

	TaskReply OnTaskRequest(const string &node_id, const string &scan_id, idx_t count) override;
	void OnNodeSeen(const string &node_id) override;
	void Drain() override;
	void OnNodeDelivered(const string &node_id) override;
	void OnNodeLost(const string &node_id) override;
	void OnNodeRead(const string &node_id, const string &scan_id, idx_t rows, idx_t bytes, idx_t output_rows) override;
	void OnNodeFiltered(const string &node_id, const string &scan_id, idx_t columns) override;
	void OnNodeFinished(const string &node_id) override;
	void OnChange(std::function<void()> callback) override;
	int64_t WaitBoundUs() override;
	string DescribeQueues(const string &scan_id) override;

private:
	struct Broadcast {
		unique_ptr<SplitIterator> iterator;
		bool listed = false;
		vector<SplitDesc> splits;
		//! How many of the splits each node has been handed
		duckdb::map<string, idx_t> handed;
	};

	//! The distributor of `scan_id`; null when it is no shared scan
	duckdb::shared_ptr<AffinityDistributor> Shared(const string &scan_id);
	//! The distributor of `scan_id`, or for a scan read in full the first one, where what a node reads of it counts
	//! once; null when there is none
	duckdb::shared_ptr<AffinityDistributor> SharedOrFirst(const string &scan_id);

	duckdb::mutex lock;
	//! In the order they were added; not changed once a node asks
	vector<std::pair<string, duckdb::shared_ptr<AffinityDistributor>>> shared;
	duckdb::map<string, Broadcast> broadcasts;
	bool drained = false;
};

//! The answer to a split request a SplitService held: `error` is set when the distributor failed
using SplitAnswer = std::function<void(TaskReply reply, const string &error)>;

//! The thread of one scan on the initiator that does what must not run on a thread of the network: it answers the
//! split requests of the workers, holding those the distributor tells to WAIT until it says something changed
//! (OnChange) or a steal window ends, and runs the jobs it is given (renewing a secret). Requests of a node for
//! one scan are answered in the order they came; those for different scans do not wait for each other.
class SplitService {
public:
	//! Told what the service holds (Describe) when it has held requests for `stall_after_ms` in which nothing
	//! changed, once each time that happens: a statement that does not go on says so long before its time is up
	using StallReport = std::function<void(const string &held)>;

	explicit SplitService(duckdb::shared_ptr<SplitDistributor> distributor, StallReport on_stall = nullptr,
	                      idx_t stall_after_ms = 30000);
	//! Stops
	~SplitService();

	//! `done` is called once, on the service's thread
	void Request(const string &node_id, const string &scan_id, idx_t count, SplitAnswer done);
	//! `job(true)` runs on the service's thread; once stopped, `job(false)` runs instead, on the caller's
	void Post(std::function<void(bool run)> job);
	//! Answers what it holds with EXHAUSTED, gives the jobs that wait `false`, and joins the thread
	void Stop();
	//! Requests held now (for tests)
	idx_t Held();
	//! The requests held now, how long each has waited, and the queues their scans still have splits in; empty
	//! when nothing is held
	string Describe();

private:
	struct Pending {
		string node_id;
		string scan_id;
		idx_t count;
		SplitAnswer done;
		std::chrono::steady_clock::time_point since;
	};
	//! A request that is held, for Describe
	struct HeldRequest {
		string node_id;
		string scan_id;
		std::chrono::steady_clock::time_point since;
	};
	struct State {
		duckdb::mutex lock;
		std::condition_variable wake;
		std::deque<Pending> incoming;
		std::deque<std::function<void(bool)>> jobs;
		bool changed = false;
		bool stopping = false;
		vector<HeldRequest> held;
	};
	void Run();
	string Describe(const vector<HeldRequest> &held);

	duckdb::shared_ptr<SplitDistributor> distributor;
	StallReport on_stall;
	std::chrono::milliseconds stall_after;
	duckdb::shared_ptr<State> state;
	std::thread thread;
};

//! A TaskSource that asks a distributor in the same process (the initiator's own worker). A request the
//! distributor tells to wait goes to `service`, which answers it later.
class LocalTaskSource : public TaskSource {
public:
	LocalTaskSource(SplitDistributor &distributor, string node_id, duckdb::shared_ptr<SplitService> service);
	TaskSourceResult Request(const string &scan_id, idx_t count) override;
	void RequestAsync(const string &scan_id, idx_t count, TaskCallback done) override;
	void SplitRead(const string &scan_id, idx_t rows, idx_t bytes, idx_t output_rows) override;
	void ScanFiltered(const string &scan_id, idx_t columns) override;
	void Finish() override;
	//! Why the distributor could not answer a request the service held; empty when nothing went wrong. The scan
	//! was told it is exhausted then: the worker fails with this.
	string Error();

private:
	SplitDistributor &distributor;
	string node_id;
	duckdb::shared_ptr<SplitService> service;
	duckdb::mutex lock;
	//! What was read, by scan
	duckdb::map<string, ScanReadTotals> reads;
	//! Shared with the answers the service still owes, which may come after this source is gone
	struct Failure {
		duckdb::mutex lock;
		string error;
	};
	duckdb::shared_ptr<Failure> failure;
};

#ifdef SKEIN_TESTING
//! Deterministic checks of the distributor with a list of splits and scripted workers. Returns a one-line report
//! ("ok: ..."); throws InternalException on the first failure.
duckdb::string RunSchedulerSelftest();
#endif

} // namespace skein
