// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// The initiator's side of a sub-query that runs on another node
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/plan.hpp"
#include "skein/contracts/subquery.hpp"
#include "skein/contracts/task.hpp"
#include "skein/exec/scan_worker.hpp"
#include "skein/exec/scheduler.hpp"
#include "skein/planner/session.hpp"
#include "skein/membership/nodes.hpp"

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/storage/object_cache.hpp"

#include <condition_variable>
#include <functional>

namespace skein {

class GatherStream;

//! A node of skein_cluster_nodes as a scan found it
struct NodeStatus {
	NodeAddress address;
	//! The name it gave
	string node_id;
	//! Why the scan does not use it; empty when it can
	string error;
};

//! Asks the nodes for their Status, all at once, and returns them in the same order. A node that does not answer
//! or runs another build has an error; so does one that failed lately (NodeHealth), which is not asked.
vector<NodeStatus> ProbeNodes(duckdb::ClientContext &context, const vector<NodeAddress> &addresses);

//! Throws when two of `nodes` gave the same name. Splits are handed out, and the rows of a node told apart, by
//! that name: two nodes under one would be taken for one.
void CheckNodeIds(const vector<NodeStatus> &nodes);

//! Lets another thread give up the calls of the PingNodesAsync rounds that are under way
class PingCancel {
public:
	//! The calls under way fail now, and later ones are not made
	void Cancel();

private:
	friend struct PingRound;
	friend void PingNodesAsync(const vector<string> &addresses, int timeout_ms,
	                           const duckdb::shared_ptr<PingCancel> &cancel,
	                           std::function<void(vector<string> errors)> answered);
	duckdb::mutex lock;
	bool cancelled = false;
	vector<uint64_t> calls;
};

//! Asks the nodes (host:port) for their Status, all at once, and waits at most `timeout_ms` for the answers. Per
//! node, in the same order: empty when it answered, else why it did not. Says nothing to NodeHealth: whoever asks
//! decides what a node that does not answer means.
vector<string> PingNodes(const vector<string> &addresses, int timeout_ms);
//! PingNodes without waiting: no thread is held while the nodes are asked. `answered(errors)` runs once, when every
//! node answered or failed: on a thread of the rpc pool (OfferOrRun), or on the calling thread before this returns
//! when no call could be made, so the caller must not hold a lock `answered` takes. What `answered` touches, it
//! holds itself (a weak_ptr): it may run after whoever asked is gone. `cancel` (may be null) gives up the calls.
void PingNodesAsync(const vector<string> &addresses, int timeout_ms, const duckdb::shared_ptr<PingCancel> &cancel,
                    std::function<void(vector<string> errors)> answered);

//! What a task of a stage whose rows give another stage a runtime filter reports once it has written them all:
//! the filter, the task, and what it collected of it
using FilterReportCallback = std::function<void(idx_t filter, idx_t task, const string &values)>;
//! What a task of a stage that reads exchanges reports when it ended before it had read all of them: the stage and
//! the task
using StageEndCallback = std::function<void(idx_t stage, idx_t task)>;
//! What a task of a stage with a top-n that filters its scan reports when the bound of the top-n got tighter: the
//! stage and the bound (EncodeTopNBound)
using TopNReportCallback = std::function<void(idx_t stage, const string &bound)>;

//! The initiator's side of a running scan, which the calls of its workers reach: RequestSplits, ReportProgress,
//! RenewSecret, ReportFilter, ReportStageEnd and ReportTopN. What runs DuckDB code (listing splits, renewing a
//! secret) runs on the scan's SplitService.
class ScanEndpoint {
public:
	ScanEndpoint(duckdb::shared_ptr<SplitDistributor> distributor, duckdb::shared_ptr<SplitService> service,
	             duckdb::shared_ptr<SecretSource> secrets, FilterReportCallback on_filter = nullptr,
	             StageEndCallback on_stage_end = nullptr, TopNReportCallback on_topn = nullptr);

	void RequestSplits(const string &worker_id, const string &scan_id, idx_t count, SplitAnswer done);
	//! On the calling thread: the totals of what a worker read
	void Progress(const string &worker_id, const string &scan_id, idx_t rows, idx_t bytes, idx_t output_rows);
	//! `done` gets the renewed secret (EncodeSecret), or why there is none
	void RenewSecret(const string &type, const string &name, const string &fingerprint,
	                 std::function<void(const string &secret, const string &error)> done);
	//! On the calling thread: a worker's task reported a runtime filter
	void ReportFilter(const string &worker_id, idx_t filter, idx_t task, const string &values);
	//! On the calling thread: a worker's task of a stage ended before it read all of its inputs
	void ReportStageEnd(const string &worker_id, idx_t stage, idx_t task);
	//! On the calling thread: the bound of the top-n of a stage got tighter on a worker's task
	void ReportTopN(const string &worker_id, idx_t stage, const string &bound);

private:
	duckdb::shared_ptr<SplitDistributor> distributor;
	duckdb::shared_ptr<SplitService> service;
	duckdb::shared_ptr<SecretSource> secrets;
	FilterReportCallback on_filter;
	StageEndCallback on_stage_end;
	TopNReportCallback on_topn;
};

//! The scans of this database that run now, by their query id. Lives in the object cache.
class ScanRegistry : public duckdb::ObjectCacheEntry {
public:
	static duckdb::shared_ptr<ScanRegistry> Get(duckdb::DatabaseInstance &db);

	static string ObjectType() {
		return "skein_scan_registry";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	duckdb::optional_idx GetEstimatedCacheMemory() const override {
		return duckdb::optional_idx();
	}

	void Register(const string &query_id, duckdb::shared_ptr<ScanEndpoint> endpoint);
	void Unregister(const string &query_id);
	//! Null when the scan is over, or never was
	duckdb::shared_ptr<ScanEndpoint> Find(const string &query_id);

private:
	duckdb::mutex lock;
	duckdb::map<string, duckdb::shared_ptr<ScanEndpoint>> scans;
};

//! The id of one run of a scan's sub-query on a node: `slot` tells the workers of a scan apart
string RemoteSubqueryId(const string &query_id, idx_t slot, const string &worker_id);

//! A sub-query of a shuffled aggregate to prepare on a node
struct PrepareTarget {
	//! The node, host:port of its brpc server
	string address;
	string subquery_id;
	string worker_id;
	//! The encoded SubqueryRequest, with its exchange
	string request;
};

//! PrepareSubquery on every node at once: each registers the receiver of its bucket. True when all of them did;
//! otherwise the prepared ones are dropped again (CancelSubquery) and `error_type` and `error` say why the first
//! that failed did. `busy` is set when every failure was a node without a place, so the caller may try again.
bool PrepareSubqueries(const vector<PrepareTarget> &targets, string &error_type, string &error, bool &busy);

//! CancelSubquery without waiting for the answer: stops a running sub-query, drops a prepared one
void CancelRemoteSubquery(const string &address, const string &subquery_id);

//! A sub-query on another node, run with ExecSubquery: its rows arrive in the scan's GatherStream on their own,
//! the answer to the call ends it there. No thread waits for it.
class RemoteWorker : public ScanWorker {
public:
	//! Starts the sub-query (`request`, an encoded SubqueryRequest) on `node`, named after `query_id`
	//! (RemoteSubqueryId). When the node is lost before any of its rows were read, what it was handed is given out
	//! again and the next of `nodes` that can be reached runs it, at most `max_takeovers` times. `slot` tells the
	//! workers of a scan apart, also when a node is listed twice.
	RemoteWorker(NodeStatus node, vector<NodeStatus> nodes, idx_t max_takeovers, string query_id, idx_t slot,
	             string request, duckdb::shared_ptr<GatherStream> stream,
	             duckdb::shared_ptr<SplitDistributor> distributor);
	//! Waits until the sub-query has ended
	~RemoteWorker() override;

	//! CancelSubquery, and the call is given up on
	void Cancel() override;
	void Wait() override;
	bool WaitUntil(std::chrono::steady_clock::time_point until) override;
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
	string Address() override;
	void Abandon(const string &address, const string &error) override;
	//! ReleaseStage on the node, not waited for
	void ReleaseStage(idx_t stage, duckdb::shared_ptr<const duckdb::TableFilterSet> filters) override;
	//! StopStages on the node, not waited for; when the call fails the sub-query is cancelled instead
	void StopStages(const vector<idx_t> &stages) override;
	//! ReleaseStage on the node with the bound of the top-n, not waited for
	void BoundTopN(idx_t stage, duckdb::shared_ptr<const duckdb::TableFilterSet> filters) override;

private:
	struct ExecCall;
	//! ReleaseStage on the node, not waited for; `topn`: `filters` are the bound of the stage's top-n
	void SendRelease(idx_t stage, const duckdb::shared_ptr<const duckdb::TableFilterSet> &filters, bool topn);
	//! The ExecSubquery call that runs the sub-query on `candidate` (of `nodes`); under `lock`
	ExecCall *Prepare(idx_t candidate);
	//! Sends it; without `lock`, which its answer takes
	void Issue(ExecCall *call);
	void Answered(ExecCall &call);
	//! After a loss: the next node to run the sub-query, or false when none is left (said in `failures`)
	bool TakeOver(string &failures);
	void End(WorkerEvent end);

	vector<NodeStatus> nodes;
	idx_t max_takeovers;
	string query_id;
	idx_t slot;
	string request;
	duckdb::shared_ptr<GatherStream> stream;
	duckdb::shared_ptr<SplitDistributor> distributor;

	duckdb::mutex lock;
	std::condition_variable ended_changed;
	bool ended = false;
	bool cancelled = false;
	//! Why the call was given up on a node that stopped answering (Abandon); empty when it was not
	string abandoned;
	//! The node the sub-query runs on now (index into `nodes`), and the name it runs under
	idx_t current = 0;
	string worker_id;
	string subquery_id;
	uint64_t call_id = 0;
	idx_t takeovers = 0;
	//! Candidates tried since the last loss
	idx_t tried = 0;
	vector<string> lost;
	duckdb::atomic<idx_t> rows {0};
	duckdb::atomic<idx_t> exchange_rows_out {0};
	duckdb::atomic<idx_t> exchange_rows_in {0};
};

} // namespace skein
