// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// skein shared contracts: TaskSource, SplitDistributor
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/split.hpp"
#include "skein/contracts/subquery.hpp"

#include <functional>

namespace skein {

//! Splits as they travel in the answer to a worker's request, in DuckDB's serialization. Decoding throws when
//! the bytes are not that; no bytes are no splits.
string EncodeSplits(const vector<SplitDesc> &splits);
vector<SplitDesc> DecodeSplits(const string &bytes);

//! Result of TaskSource::Request
struct TaskSourceResult {
	vector<SplitDesc> splits;
	//! Further splits, as EncodeSplits made them: a source whose answer arrives on a thread that must not be held
	//! up leaves reading them to the scan
	string encoded_splits;
	//! The scan has no more splits for this worker; no further requests will return any
	bool exhausted = false;
};

//! Receives the answer to TaskSource::RequestAsync
using TaskCallback = std::function<void(TaskSourceResult)>;

//! Worker-side interface for obtaining splits. Called by split-scan's refill logic outside the scan's global lock;
//! the scan threads only read the local buffer.
//! Implementations: over the network via TaskRequest (remote-exec), in-process against the scheduler for the
//! initiator's local worker (coordinator), and an in-memory queue for tests (test-harness).
class TaskSource {
public:
	virtual ~TaskSource() = default;
	//! Requests up to `count` splits of scan `scan_id`. May block until the initiator answers. Returns at least one
	//! split (read or still encoded), or no splits with exhausted = true.
	virtual TaskSourceResult Request(const string &scan_id, idx_t count) = 0;
	//! Request without waiting for the answer: `done` is called exactly once, from any thread, possibly before
	//! this returns. A source that answers at once does the latter.
	virtual void RequestAsync(const string &scan_id, idx_t count, TaskCallback done) {
		done(Request(scan_id, count));
	}
	//! A split of `scan_id` was read to its end: its rows (before deletes) and bytes, as the split described them,
	//! and `output_rows`, the rows the scan returned of it (after deletes and the filters pushed into the scan)
	virtual void SplitRead(const string &scan_id, idx_t rows, idx_t bytes, idx_t output_rows) {
	}
	//! The joins of the sub-query filter `columns` columns of `scan_id` while it runs
	virtual void ScanFiltered(const string &scan_id, idx_t columns) {
	}
	//! The sub-query that reads from this source has ended: it will ask for no more splits
	virtual void Finish() {
	}
};

//! Worker-side interface for replacing a secret that storage refused. Only the initiator can renew credentials
//! (it holds the catalog connection and the user's own secrets), so a worker asks it.
//! Implementations: over the network via SecretRequest (remote-exec) and in-process (coordinator).
class SecretSource {
public:
	virtual ~SecretSource() = default;
	//! The secret of `type` the initiator would use now for the table of the sub-query. `fingerprint` is that of
	//! the credentials the worker holds: when the initiator's are the same, it renews them first if it can. May
	//! block until the initiator answers. Throws when the initiator has no such secret or cannot renew it.
	virtual SecretDesc Renew(const string &type, const string &name, const string &fingerprint) = 0;
};

enum class TaskReplyStatus : uint8_t {
	SPLITS = 0,    //!< splits are returned
	WAIT = 1,      //!< nothing for this node now, but other queues may yet be stolen from; ask again later
	EXHAUSTED = 2, //!< the scan is drained for this node
};

struct TaskReply {
	TaskReplyStatus status = TaskReplyStatus::EXHAUSTED;
	vector<SplitDesc> splits;
};

//! Initiator-side scheduler interface (scheduler).
class SplitDistributor {
public:
	virtual ~SplitDistributor() = default;
	//! A worker asks for up to `count` splits of scan `scan_id`
	virtual TaskReply OnTaskRequest(const string &node_id, const string &scan_id, idx_t count) = 0;
	//! A worker connected and its sub-query started
	virtual void OnNodeSeen(const string &node_id) = 0;
	//! Drops every remaining split: LIMIT satisfied, query cancelled, or a worker failed
	virtual void Drain() = 0;
	//! The first rows of a worker have arrived: what it was handed can no longer be run again elsewhere
	virtual void OnNodeDelivered(const string &node_id) {
	}
	//! A worker is gone before any of its rows arrived: what it was handed is given out again
	virtual void OnNodeLost(const string &node_id) {
	}
	//! What a node has read of `scan_id` so far (totals, not increments); `output_rows`: what its scan returned
	virtual void OnNodeRead(const string &node_id, const string &scan_id, idx_t rows, idx_t bytes, idx_t output_rows) {
	}
	//! The joins of a node's sub-query filter `columns` columns of `scan_id` while it runs (TaskSource::ScanFiltered)
	virtual void OnNodeFiltered(const string &node_id, const string &scan_id, idx_t columns) {
	}
	//! The sub-query of a node ended (it will ask for no more splits); what is left in its queue goes to others
	virtual void OnNodeFinished(const string &node_id) {
	}
	//! For a statement that does not go on: the nodes whose queues still hold splits of `scan_id`, which is what a
	//! node told to WAIT waits for
	virtual string DescribeQueues(const string &scan_id) {
		return string();
	}
	//! `callback` is called, with no lock of the distributor held, whenever something changed that may answer a
	//! request it told to WAIT. One callback at a time; a later call replaces it, an empty one removes it.
	virtual void OnChange(std::function<void()> callback) {
	}
	//! Microseconds from now after which a request told to WAIT may be answered by time alone (a steal window
	//! ends); negative when only a change can answer it
	virtual int64_t WaitBoundUs() {
		return -1;
	}
};

} // namespace skein
