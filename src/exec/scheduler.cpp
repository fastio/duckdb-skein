// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/exec/scheduler.hpp"

#include "skein/exec/exec_helpers.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/common/types/hash.hpp"

#include <algorithm>
#include <chrono>

namespace skein {

using duckdb::lock_guard;
using duckdb::make_uniq;
using duckdb::mutex;
using duckdb::shared_ptr;
using duckdb::unique_lock;

static int64_t SteadyMicros() {
	return std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now().time_since_epoch())
	    .count();
}

AffinityDistributor::AffinityDistributor(unique_ptr<SplitIterator> iterator_p, vector<string> node_ids_p,
                                         DistributorOptions options_p)
    : iterator(std::move(iterator_p)), node_ids(std::move(node_ids_p)), options(std::move(options_p)) {
	if (!options.clock) {
		options.clock = SteadyMicros;
	}
	for (auto &node_id : node_ids) {
		nodes[node_id];
	}
}

AffinityDistributor::AffinityDistributor(std::function<unique_ptr<SplitIterator>()> make_iterator_p,
                                         vector<string> node_ids_p, DistributorOptions options_p)
    : AffinityDistributor(unique_ptr<SplitIterator>(), std::move(node_ids_p), std::move(options_p)) {
	make_iterator = std::move(make_iterator_p);
	released = false;
}

void AffinityDistributor::Release() {
	{
		lock_guard<mutex> listing(iterator_lock);
		lock_guard<mutex> guard(lock);
		if (released) {
			return;
		}
		released = true;
	}
	Changed();
}

const string &AffinityDistributor::Owner(const vector<string> &node_ids, const string &file_path) {
	return node_ids[RendezvousPick(node_ids.size(), file_path, [&](idx_t i) -> const string & { return node_ids[i]; })];
}

TaskReply AffinityDistributor::OnTaskRequest(const string &node_id, const string &, idx_t count) {
	unique_lock<mutex> guard(lock);
	auto &node = nodes[node_id];
	// whether a request told to wait may get another answer now
	bool changed = !node.seen;
	node.seen = true;
	if (node.first_request_us < 0) {
		node.first_request_us = options.clock();
	}
	TaskReply reply;
	if (!released && !drained && !node.finished) {
		// (the stage of the scan was let run on this node before the initiator let it: its time ran out there)
		if (node.waiting_since < 0) {
			node.waiting_since = options.clock();
		}
		reply.status = TaskReplyStatus::WAIT;
		guard.unlock();
		if (changed) {
			Changed();
		}
		return reply;
	}
	// A node that ended or was lost is handed nothing: its answer would reach no one, and what is in its queue is
	// for the others to take.
	while (!drained && !node.finished && reply.splits.size() < count) {
		if (!node.queue.empty()) {
			node.queued_bytes -= node.queue.back().weight;
			reply.splits.push_back(std::move(node.queue.back()));
			node.queue.pop_back();
			changed = true;
			continue;
		}
		if (!iterator_done) {
			// Reading the iterator can mean fetching manifests: the others go on taking from their queues meanwhile.
			guard.unlock();
			SplitDesc split;
			bool listed = false;
			{
				lock_guard<mutex> listing(iterator_lock);
				// whoever read the iterator while this one waited may have queued splits for it, or ended the scan
				guard.lock();
				if (drained || node.finished || iterator_done || !node.queue.empty()) {
					continue;
				}
				guard.unlock();
				if (!iterator && make_iterator) {
					// (made by the first request once the stage may run, on the thread that asks: a node's call, the
					// scan's SplitService, or a scan thread of a worker of this process. Making it may read manifests)
					iterator = make_iterator();
					make_iterator = nullptr;
				}
				listed = iterator && iterator->Next(split);
				// relocked before the iterator is let go, so that no one reads it again once it has ended
				guard.lock();
				if (!listed) {
					iterator_done = true;
				}
				changed = true;
			}
			if (!listed) {
				continue;
			}
			if (drained) {
				continue;
			}
			listed_rows += split.record_count;
			listed_bytes += split.weight;
			if (scan_id.empty()) {
				scan_id = split.scan_id;
			}
			if (options.by_bucket && !node_ids.empty()) {
				auto &owner_id = node_ids[split.bucket.IsValid() ? split.bucket.GetIndex() % node_ids.size() : 0];
				if (owner_id != node_id) {
					// (also of a node that ended: nobody else may read what is in its bucket)
					auto &owner = nodes[owner_id];
					owner.queued_bytes += split.weight;
					owner.queue.push_back(std::move(split));
					continue;
				}
			} else if (options.affinity && !node_ids.empty()) {
				auto &owner_id = Owner(node_ids, split.file_path);
				if (owner_id != node_id) {
					auto &owner = nodes[owner_id];
					if (!owner.finished && owner.queue.size() < options.max_queued) {
						owner.queued_bytes += split.weight;
						owner.queue.push_back(std::move(split));
						continue;
					}
				}
			}
			reply.splits.push_back(std::move(split));
			continue;
		}
		// Stealing: only when there is nothing else, and one split at a time, so that what is left stays with its
		// owner as long as the owner keeps up.
		if (!reply.splits.empty() || options.by_bucket) {
			break;
		}
		Node *victim = nullptr;
		bool waiting = false;
		// The steal window is for nodes that have not shown up: one that keeps up does not start it.
		bool only_unseen = true;
		const auto now = options.clock();
		for (auto &entry : nodes) {
			auto &other = entry.second;
			if (other.queue.empty()) {
				continue;
			}
			if (!MayStealFrom(node, other, now)) {
				waiting = true;
				only_unseen = only_unseen && !other.seen;
				continue;
			}
			if (!victim || other.queued_bytes > victim->queued_bytes ||
			    (other.queued_bytes == victim->queued_bytes && other.queue.size() > victim->queue.size())) {
				victim = &other;
			}
		}
		if (victim) {
			victim->queued_bytes -= victim->queue.back().weight;
			reply.splits.push_back(std::move(victim->queue.back()));
			victim->queue.pop_back();
			node.stats.stolen++;
			changed = true;
		} else if (waiting) {
			if (only_unseen && first_steal_attempt < 0) {
				first_steal_attempt = now;
			}
			if (node.waiting_since < 0) {
				node.waiting_since = now;
			}
			// (once its wait is over, what it still waits for is not a matter of time: a node that has not shown up)
			node.wait_ends = options.wait_timeout_us >= 0 && !WaitIsOver(node, now);
			reply.status = TaskReplyStatus::WAIT;
			guard.unlock();
			if (changed) {
				Changed();
			}
			return reply;
		}
		break;
	}
	if (node.finished && !reply.splits.empty()) {
		// it ended while this request read the iterator: what the request holds stays for the others
		for (auto &split : reply.splits) {
			node.queued_bytes += split.weight;
			node.queue.push_back(std::move(split));
		}
		reply.splits.clear();
		changed = true;
	}
	// (a request told to wait is asked again: it counts once, when it is answered)
	node.waiting_since = -1;
	node.wait_ends = false;
	node.stats.requests++;
	node.stats.splits += reply.splits.size();
	for (auto &split : reply.splits) {
		node.stats.split_rows += split.record_count;
		node.stats.split_bytes += split.weight;
		if (options.remember_handed && !node.delivered) {
			node.handed.push_back(split);
		}
	}
	reply.status = reply.splits.empty() ? TaskReplyStatus::EXHAUSTED : TaskReplyStatus::SPLITS;
	guard.unlock();
	if (changed) {
		Changed();
	}
	return reply;
}

void AffinityDistributor::ReleaseIterator() {
	unique_ptr<SplitIterator> released_iterator;
	{
		lock_guard<mutex> listing(iterator_lock);
		lock_guard<mutex> guard(lock);
		iterator_done = true;
		estimated = true;
		released_iterator = std::move(iterator);
		make_iterator = nullptr;
		listing_ended = true;
	}
}

namespace {

//! Hands out `listed`, then what `rest` still produces, if any
class ListedSplits : public SplitIterator {
public:
	ListedSplits(vector<SplitDesc> listed_p, unique_ptr<SplitIterator> rest_p)
	    : listed(std::move(listed_p)), rest(std::move(rest_p)) {
	}
	bool Next(SplitDesc &result) override {
		if (next < listed.size()) {
			result = std::move(listed[next++]);
			return true;
		}
		return rest && rest->Next(result);
	}

private:
	vector<SplitDesc> listed;
	idx_t next = 0;
	unique_ptr<SplitIterator> rest;
};

//! What a split reads: the same under another listing, whose split ids may differ
string SplitKey(const SplitDesc &split) {
	return split.file_path + '\n' + std::to_string(split.row_begin) + '\n' + std::to_string(split.row_end);
}

} // namespace

idx_t AffinityDistributor::Refine(std::function<unique_ptr<SplitIterator>()> make_refined) {
	{
		lock_guard<mutex> guard(lock);
		if (listing_ended || drained) {
			return 0;
		}
	}
	// Listed first, and without the lock of the iterator: listing can read manifests, and the nodes take splits
	// meanwhile. When it fails, nothing has changed.
	duckdb::unordered_set<string> kept;
	auto refined = make_refined();
	if (refined) {
		SplitDesc split;
		while (refined->Next(split)) {
			kept.insert(SplitKey(split));
		}
	}
	refined.reset();
	idx_t pruned = 0;
	{
		lock_guard<mutex> listing(iterator_lock);
		bool done;
		{
			lock_guard<mutex> guard(lock);
			if (listing_ended || drained) {
				return 0;
			}
			done = iterator_done;
		}
		// What the iterator has not produced yet, so that it can be checked against `kept`
		vector<SplitDesc> rest;
		if (!done) {
			if (!iterator && make_iterator) {
				iterator = make_iterator();
				make_iterator = nullptr;
			}
			try {
				SplitDesc split;
				while (iterator && iterator->Next(split)) {
					rest.push_back(std::move(split));
				}
			} catch (...) {
				// (what was listed so far is still handed out; the failure is met again by whoever reads on)
				iterator = make_uniq<ListedSplits>(std::move(rest), std::move(iterator));
				throw;
			}
		}
		vector<SplitDesc> left;
		for (auto &split : rest) {
			if (kept.count(SplitKey(split))) {
				left.push_back(std::move(split));
			} else {
				pruned++;
			}
		}
		lock_guard<mutex> guard(lock);
		if (!done) {
			iterator = make_uniq<ListedSplits>(std::move(left), nullptr);
		}
		for (auto &entry : nodes) {
			auto &node = entry.second;
			std::deque<SplitDesc> queue;
			for (auto &split : node.queue) {
				if (kept.count(SplitKey(split))) {
					queue.push_back(std::move(split));
					continue;
				}
				pruned++;
				node.queued_bytes -= split.weight;
				listed_rows -= split.record_count;
				listed_bytes -= split.weight;
			}
			node.queue = std::move(queue);
		}
	}
	// (a node waiting for a queue that is now empty may be told the scan is exhausted)
	Changed();
	return pruned;
}

void AffinityDistributor::Changed() {
	std::function<void()> callback;
	{
		lock_guard<mutex> guard(lock);
		callback = on_change;
	}
	if (callback) {
		callback();
	}
}

void AffinityDistributor::OnChange(std::function<void()> callback) {
	lock_guard<mutex> guard(lock);
	on_change = std::move(callback);
}

int64_t AffinityDistributor::WaitBoundUs() {
	lock_guard<mutex> guard(lock);
	const auto now = options.clock();
	int64_t bound = -1;
	if (first_steal_attempt >= 0 && options.steal_wait_us > 0) {
		auto left = first_steal_attempt + options.steal_wait_us - now;
		bound = left > 0 ? left : -1;
	}
	// A node that was told to wait before its wait was over is answered when it is: at once when that is past by
	// now, which it can be by the time this is asked.
	for (auto &entry : nodes) {
		auto &node = entry.second;
		if (!node.wait_ends) {
			continue;
		}
		auto left = duckdb::MaxValue<int64_t>(node.waiting_since + options.wait_timeout_us - now, 0);
		if (bound < 0 || left < bound) {
			bound = left;
		}
	}
	return bound;
}

bool AffinityDistributor::WaitIsOver(const Node &node, int64_t now) const {
	if (options.wait_timeout_us < 0) {
		return false;
	}
	// (a node that is asking for the first time since its last answer has waited no time at all)
	return (node.waiting_since < 0 ? 0 : now - node.waiting_since) >= options.wait_timeout_us;
}

bool AffinityDistributor::MayStealFrom(const Node &thief, const Node &victim, int64_t now) const {
	if (victim.finished) {
		return true;
	}
	if (!victim.seen) {
		return options.steal_wait_us <= 0 ||
		       (first_steal_attempt >= 0 && now - first_steal_attempt >= options.steal_wait_us);
	}
	// The victim keeps the split when it empties its queue before the thief would have read that split, going by
	// the bytes each read per microsecond since it first asked. Without reads to go by, both are taken as fast.
	auto rate = [now](const Node &of) {
		if (of.first_request_us < 0 || of.stats.read_bytes == 0) {
			return 0.0;
		}
		return double(of.stats.read_bytes) / double(duckdb::MaxValue<int64_t>(now - of.first_request_us, 1));
	};
	if (WaitIsOver(thief, now)) {
		return true;
	}
	double thief_rate = rate(thief);
	double victim_rate = rate(victim);
	if (thief_rate <= 0 || victim_rate <= 0) {
		thief_rate = 1;
		victim_rate = 1;
	}
	double split = double(victim.queue.back().weight);
	double left = double(victim.queued_bytes);
	if (victim.queued_bytes == 0) {
		// (splits that say nothing of their size: by their number)
		split = 1;
		left = double(victim.queue.size());
	}
	return split * victim_rate < left * thief_rate;
}

string AffinityDistributor::DescribeQueues(const string &) {
	lock_guard<mutex> guard(lock);
	string result;
	for (auto &entry : nodes) {
		auto &node = entry.second;
		if (node.queue.empty()) {
			continue;
		}
		result += result.empty() ? "" : ", ";
		result += entry.first + " " + std::to_string(node.queue.size());
		result += node.queue.size() == 1 ? " split" : " splits";
		if (!node.seen) {
			result += " (has not asked)";
		} else if (node.finished) {
			result += " (ended)";
		}
	}
	return result.empty() ? "none" : result;
}

void AffinityDistributor::OnNodeSeen(const string &node_id) {
	lock_guard<mutex> guard(lock);
	nodes[node_id];
}

void AffinityDistributor::Drain() {
	{
		lock_guard<mutex> guard(lock);
		drained = true;
	}
	Changed();
}

void AffinityDistributor::OnNodeDelivered(const string &node_id) {
	lock_guard<mutex> guard(lock);
	auto &node = nodes[node_id];
	node.delivered = true;
	node.handed.clear();
	node.handed.shrink_to_fit();
}

void AffinityDistributor::OnNodeLost(const string &node_id) {
	unique_lock<mutex> guard(lock);
	auto &node = nodes[node_id];
	// Back into its queue, which is open to every node from now on: whoever has nothing else takes them.
	for (auto &split : node.handed) {
		node.queued_bytes += split.weight;
		node.queue.push_back(std::move(split));
	}
	node.handed.clear();
	// (nothing of what it was handed counts as read: whoever takes it over reads it again)
	node.reads.clear();
	node.stats.read_rows = 0;
	node.stats.read_bytes = 0;
	node.stats.scan_rows_out = 0;
	node.stats.runtime_filters = 0;
	node.seen = true;
	node.wait_ends = false;
	// Whatever takes over runs under another name: a request of this one that is still held must not get the
	// splits back.
	node.finished = true;
	guard.unlock();
	Changed();
}

void AffinityDistributor::OnNodeFiltered(const string &node_id, const string &filtered_scan_id, idx_t columns) {
	lock_guard<mutex> guard(lock);
	auto &node = nodes[node_id];
	auto &read = node.reads[filtered_scan_id];
	read.runtime_filters = duckdb::MaxValue<idx_t>(read.runtime_filters, columns);
	node.stats.runtime_filters = 0;
	for (auto &entry : node.reads) {
		node.stats.runtime_filters += entry.second.runtime_filters;
	}
}

void AffinityDistributor::OnNodeFinished(const string &node_id) {
	{
		lock_guard<mutex> guard(lock);
		nodes[node_id].finished = true;
		// (it is answered now: no time is waited for)
		nodes[node_id].wait_ends = false;
	}
	Changed();
}

double AffinityDistributor::Progress() {
	lock_guard<mutex> guard(lock);
	if (!iterator_done && !estimated) {
		// The iterator may be busy reading manifests: whoever draws a progress bar is not made to wait for it.
		unique_lock<mutex> listing(iterator_lock, std::try_to_lock);
		if (listing.owns_lock() && iterator) {
			estimated_records = iterator->EstimatedRecords();
			estimated = true;
		}
	}
	idx_t total = listed_rows;
	if (!iterator_done) {
		total = duckdb::MaxValue<idx_t>(total, estimated_records);
	}
	// (the splits of a scan of files say how large they are, not how many rows they have)
	const bool by_rows = total > 0;
	if (!by_rows) {
		total = listed_bytes;
	}
	if (total == 0) {
		return -1;
	}
	idx_t done = 0;
	for (auto &entry : nodes) {
		auto read = entry.second.reads.find(scan_id);
		if (read != entry.second.reads.end()) {
			done += by_rows ? read->second.rows : read->second.bytes;
		}
	}
	return duckdb::MinValue<double>(1.0, double(done) / double(total));
}

void AffinityDistributor::OnNodeRead(const string &node_id, const string &read_scan_id, idx_t rows, idx_t bytes,
                                     idx_t output_rows) {
	idx_t added_rows = 0;
	idx_t added_bytes = 0;
	{
		lock_guard<mutex> guard(lock);
		auto &node = nodes[node_id];
		auto &read = node.reads[read_scan_id];
		// The totals of a node only grow; a report that was overtaken by a later one changes nothing.
		added_rows = rows > read.rows ? rows - read.rows : 0;
		added_bytes = bytes > read.bytes ? bytes - read.bytes : 0;
		read.rows += added_rows;
		read.bytes += added_bytes;
		read.output_rows = duckdb::MaxValue<idx_t>(read.output_rows, output_rows);
		node.stats.read_rows = 0;
		node.stats.read_bytes = 0;
		node.stats.scan_rows_out = 0;
		for (auto &entry : node.reads) {
			node.stats.read_rows += entry.second.rows;
			node.stats.read_bytes += entry.second.bytes;
			node.stats.scan_rows_out += entry.second.output_rows;
		}
	}
	if (options.on_read && (added_rows > 0 || added_bytes > 0)) {
		options.on_read(added_rows, added_bytes);
	}
	if (added_rows > 0 || added_bytes > 0) {
		// how fast the nodes read decides what may be stolen
		Changed();
	}
}

duckdb::map<string, NodeScanStats> AffinityDistributor::Stats() {
	lock_guard<mutex> guard(lock);
	duckdb::map<string, NodeScanStats> result;
	for (auto &entry : nodes) {
		result[entry.first] = entry.second.stats;
	}
	return result;
}

void ScanRouter::AddShared(const string &scan_id, shared_ptr<AffinityDistributor> distributor) {
	lock_guard<mutex> guard(lock);
	shared.emplace_back(scan_id, std::move(distributor));
}

void ScanRouter::AddBroadcast(const string &scan_id, unique_ptr<SplitIterator> iterator) {
	lock_guard<mutex> guard(lock);
	broadcasts[scan_id].iterator = std::move(iterator);
}

void ScanRouter::ReleaseIterators() {
	vector<unique_ptr<SplitIterator>> released;
	lock_guard<mutex> guard(lock);
	drained = true;
	for (auto &entry : broadcasts) {
		if (entry.second.iterator) {
			released.push_back(std::move(entry.second.iterator));
		}
	}
}

shared_ptr<AffinityDistributor> ScanRouter::Shared(const string &scan_id) {
	lock_guard<mutex> guard(lock);
	for (auto &entry : shared) {
		if (entry.first == scan_id) {
			return entry.second;
		}
	}
	return nullptr;
}

TaskReply ScanRouter::OnTaskRequest(const string &node_id, const string &scan_id, idx_t count) {
	unique_lock<mutex> guard(lock);
	auto entry = broadcasts.find(scan_id);
	if (entry == broadcasts.end()) {
		guard.unlock();
		auto distributor = Shared(scan_id);
		// (a scan nobody added has no splits)
		return distributor ? distributor->OnTaskRequest(node_id, scan_id, count) : TaskReply();
	}
	TaskReply reply;
	if (drained) {
		return reply;
	}
	auto &broadcast = entry->second;
	if (!broadcast.listed) {
		// The scan is small: its splits are listed in one go, by whichever node asks first.
		SplitDesc split;
		while (broadcast.iterator->Next(split)) {
			broadcast.splits.push_back(std::move(split));
		}
		broadcast.iterator.reset();
		broadcast.listed = true;
	}
	auto &handed = broadcast.handed[node_id];
	while (handed < broadcast.splits.size() && reply.splits.size() < duckdb::MaxValue<idx_t>(count, 1)) {
		reply.splits.push_back(broadcast.splits[handed++]);
	}
	reply.status = reply.splits.empty() ? TaskReplyStatus::EXHAUSTED : TaskReplyStatus::SPLITS;
	return reply;
}

void ScanRouter::OnNodeSeen(const string &node_id) {
	for (auto &entry : shared) {
		entry.second->OnNodeSeen(node_id);
	}
}

void ScanRouter::OnNodeDelivered(const string &node_id) {
	for (auto &entry : shared) {
		entry.second->OnNodeDelivered(node_id);
	}
}

void ScanRouter::OnNodeLost(const string &node_id) {
	for (auto &entry : shared) {
		entry.second->OnNodeLost(node_id);
	}
}

shared_ptr<AffinityDistributor> ScanRouter::SharedOrFirst(const string &scan_id) {
	auto distributor = Shared(scan_id);
	if (distributor) {
		return distributor;
	}
	lock_guard<mutex> guard(lock);
	return shared.empty() ? nullptr : shared.front().second;
}

void ScanRouter::OnNodeRead(const string &node_id, const string &scan_id, idx_t rows, idx_t bytes, idx_t output_rows) {
	auto distributor = SharedOrFirst(scan_id);
	if (distributor) {
		distributor->OnNodeRead(node_id, scan_id, rows, bytes, output_rows);
	}
}

void ScanRouter::OnNodeFiltered(const string &node_id, const string &scan_id, idx_t columns) {
	auto distributor = SharedOrFirst(scan_id);
	if (distributor) {
		distributor->OnNodeFiltered(node_id, scan_id, columns);
	}
}

void ScanRouter::OnNodeFinished(const string &node_id) {
	for (auto &entry : shared) {
		entry.second->OnNodeFinished(node_id);
	}
}

void ScanRouter::OnChange(std::function<void()> callback) {
	// (a scan read in full is answered at once: only the shared ones wait)
	for (auto &entry : shared) {
		entry.second->OnChange(callback);
	}
}

int64_t ScanRouter::WaitBoundUs() {
	int64_t bound = -1;
	for (auto &entry : shared) {
		auto left = entry.second->WaitBoundUs();
		if (left >= 0 && (bound < 0 || left < bound)) {
			bound = left;
		}
	}
	return bound;
}

string ScanRouter::DescribeQueues(const string &scan_id) {
	auto distributor = Shared(scan_id);
	return distributor ? distributor->DescribeQueues(scan_id) : string();
}

void ScanRouter::Drain() {
	{
		lock_guard<mutex> guard(lock);
		drained = true;
	}
	for (auto &entry : shared) {
		entry.second->Drain();
	}
}

LocalTaskSource::LocalTaskSource(SplitDistributor &distributor_p, string node_id_p, shared_ptr<SplitService> service_p)
    : distributor(distributor_p), node_id(std::move(node_id_p)), service(std::move(service_p)),
      failure(duckdb::make_shared_ptr<Failure>()) {
}

TaskSourceResult LocalTaskSource::Request(const string &scan_id, idx_t count) {
	struct Answer {
		mutex lock;
		std::condition_variable ready;
		bool done = false;
		TaskSourceResult result;
	};
	auto answer = duckdb::make_shared_ptr<Answer>();
	RequestAsync(scan_id, count, [answer](TaskSourceResult result) {
		{
			lock_guard<mutex> guard(answer->lock);
			answer->result = std::move(result);
			answer->done = true;
		}
		answer->ready.notify_all();
	});
	unique_lock<mutex> guard(answer->lock);
	answer->ready.wait(guard, [&]() { return answer->done; });
	return std::move(answer->result);
}

static TaskSourceResult ToSourceResult(TaskReply reply) {
	TaskSourceResult result;
	result.splits = std::move(reply.splits);
	result.exhausted = reply.status != TaskReplyStatus::SPLITS;
	return result;
}

void LocalTaskSource::RequestAsync(const string &scan_id, idx_t count, TaskCallback done) {
	auto reply = distributor.OnTaskRequest(node_id, scan_id, count);
	if (reply.status != TaskReplyStatus::WAIT || !service) {
		done(ToSourceResult(std::move(reply)));
		return;
	}
	auto failed = failure;
	service->Request(node_id, scan_id, count, [failed, done](TaskReply answer, const string &error) {
		if (!error.empty()) {
			lock_guard<mutex> guard(failed->lock);
			if (failed->error.empty()) {
				failed->error = error;
			}
		}
		done(ToSourceResult(std::move(answer)));
	});
}

string LocalTaskSource::Error() {
	lock_guard<mutex> guard(failure->lock);
	return failure->error;
}

void LocalTaskSource::SplitRead(const string &scan_id, idx_t rows, idx_t bytes, idx_t output_rows) {
	lock_guard<mutex> guard(lock);
	auto &read = reads[scan_id];
	read.rows += rows;
	read.bytes += bytes;
	read.output_rows += output_rows;
	// (under the lock, so that the distributor gets the totals in the order they grow)
	distributor.OnNodeRead(node_id, scan_id, read.rows, read.bytes, read.output_rows);
}

void LocalTaskSource::ScanFiltered(const string &scan_id, idx_t columns) {
	distributor.OnNodeFiltered(node_id, scan_id, columns);
}

void LocalTaskSource::Finish() {
	distributor.OnNodeFinished(node_id);
}

//===--------------------------------------------------------------------===//
// SplitService
//===--------------------------------------------------------------------===//
SplitService::SplitService(shared_ptr<SplitDistributor> distributor_p, StallReport on_stall_p, idx_t stall_after_ms)
    : distributor(std::move(distributor_p)), state(duckdb::make_shared_ptr<State>()), on_stall(std::move(on_stall_p)),
      stall_after(stall_after_ms) {
	auto shared = state;
	distributor->OnChange([shared]() {
		{
			lock_guard<mutex> guard(shared->lock);
			shared->changed = true;
		}
		shared->wake.notify_all();
	});
	thread = std::thread([this]() { Run(); });
}

SplitService::~SplitService() {
	Stop();
}

void SplitService::Request(const string &node_id, const string &scan_id, idx_t count, SplitAnswer done) {
	{
		lock_guard<mutex> guard(state->lock);
		if (!state->stopping) {
			state->incoming.push_back(
			    Pending {node_id, scan_id, count, std::move(done), std::chrono::steady_clock::now()});
			state->wake.notify_all();
			return;
		}
	}
	done(TaskReply(), string());
}

void SplitService::Post(std::function<void(bool run)> job) {
	{
		lock_guard<mutex> guard(state->lock);
		if (!state->stopping) {
			state->jobs.push_back(std::move(job));
			state->wake.notify_all();
			return;
		}
	}
	job(false);
}

idx_t SplitService::Held() {
	lock_guard<mutex> guard(state->lock);
	return state->held.size() + state->incoming.size();
}

string SplitService::Describe() {
	vector<HeldRequest> held;
	{
		lock_guard<mutex> guard(state->lock);
		held = state->held;
	}
	return Describe(held);
}

string SplitService::Describe(const vector<HeldRequest> &held) {
	// (a statement can hold a request of every thread of every node: the first ones say what it waits for)
	static constexpr idx_t LISTED = 16;
	if (held.empty()) {
		return string();
	}
	const auto now = std::chrono::steady_clock::now();
	string result;
	vector<string> scans;
	for (idx_t i = 0; i < held.size() && i < LISTED; i++) {
		auto &request = held[i];
		auto seconds = std::chrono::duration_cast<std::chrono::seconds>(now - request.since).count();
		result += i == 0 ? "" : ", ";
		result += request.node_id + " for " + request.scan_id + " (" + std::to_string(seconds) + " s)";
		if (std::find(scans.begin(), scans.end(), request.scan_id) == scans.end()) {
			scans.push_back(request.scan_id);
		}
	}
	if (held.size() > LISTED) {
		result += " and " + std::to_string(held.size() - LISTED) + " more";
	}
	for (auto &scan_id : scans) {
		result += "; queues of " + scan_id + " with splits: " + distributor->DescribeQueues(scan_id);
	}
	return result;
}

void SplitService::Stop() {
	{
		lock_guard<mutex> guard(state->lock);
		if (state->stopping) {
			return;
		}
		state->stopping = true;
	}
	state->wake.notify_all();
	if (thread.joinable()) {
		thread.join();
	}
	distributor->OnChange(nullptr);
}

void SplitService::Run() {
	// The requests this thread holds, in the order they came
	std::deque<Pending> waiting;
	bool timed = false;
	std::chrono::steady_clock::time_point deadline;
	// Since when nothing has changed for what is held, and whether that was reported
	auto quiet_since = std::chrono::steady_clock::now();
	bool stall_reported = false;
	unique_lock<mutex> guard(state->lock);
	while (true) {
		auto ready = [&]() {
			return state->stopping || state->changed || !state->incoming.empty() || !state->jobs.empty();
		};
		if (timed) {
			state->wake.wait_until(guard, deadline, ready);
		} else {
			state->wake.wait(guard, ready);
		}
		if (state->stopping) {
			break;
		}
		// (not when only the time of a wait was up)
		const bool event = state->changed || !state->incoming.empty();
		auto jobs = std::move(state->jobs);
		state->jobs.clear();
		for (auto &request : state->incoming) {
			waiting.push_back(std::move(request));
		}
		state->incoming.clear();
		state->changed = false;
		guard.unlock();

		for (auto &job : jobs) {
			job(true);
		}
		// A node that waits for a scan is answered in the order it asked for it: its later requests for that scan
		// wait behind the first. What it asks of another scan is not kept back: that scan may have to end before
		// the one it waits for can go on.
		duckdb::set<std::pair<string, string>> held_scans;
		for (auto entry = waiting.begin(); entry != waiting.end();) {
			if (held_scans.count(std::make_pair(entry->node_id, entry->scan_id))) {
				++entry;
				continue;
			}
			TaskReply reply;
			string error;
			try {
				reply = distributor->OnTaskRequest(entry->node_id, entry->scan_id, entry->count);
			} catch (std::exception &ex) {
				error = duckdb::ErrorData(ex).RawMessage();
				reply = TaskReply();
			}
			if (error.empty() && reply.status == TaskReplyStatus::WAIT) {
				held_scans.insert(std::make_pair(entry->node_id, entry->scan_id));
				++entry;
				continue;
			}
			entry->done(std::move(reply), error);
			entry = waiting.erase(entry);
		}
		const auto now = std::chrono::steady_clock::now();
		auto bound = waiting.empty() ? -1 : distributor->WaitBoundUs();
		timed = bound >= 0;
		if (timed) {
			deadline = now + std::chrono::microseconds(bound);
		}
		vector<HeldRequest> held;
		for (auto &request : waiting) {
			held.push_back(HeldRequest {request.node_id, request.scan_id, request.since});
		}
		if (event || waiting.empty()) {
			quiet_since = now;
			stall_reported = false;
		}
		if (on_stall && !waiting.empty() && !stall_reported) {
			const auto stalled_at = quiet_since + stall_after;
			if (now >= stalled_at) {
				stall_reported = true;
				on_stall(Describe(held));
			} else if (!timed || stalled_at < deadline) {
				timed = true;
				deadline = stalled_at;
			}
		}
		guard.lock();
		state->held = std::move(held);
	}
	auto jobs = std::move(state->jobs);
	state->jobs.clear();
	for (auto &request : state->incoming) {
		waiting.push_back(std::move(request));
	}
	state->incoming.clear();
	state->held.clear();
	guard.unlock();
	for (auto &job : jobs) {
		job(false);
	}
	for (auto &request : waiting) {
		request.done(TaskReply(), string());
	}
}

} // namespace skein
