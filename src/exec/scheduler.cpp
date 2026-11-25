#include "skein/exec/scheduler.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/common/types/hash.hpp"

#include <chrono>

namespace skein {

using duckdb::lock_guard;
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

const string &AffinityDistributor::Owner(const vector<string> &node_ids, const string &file_path) {
	idx_t best = 0;
	duckdb::hash_t best_hash = 0;
	for (idx_t i = 0; i < node_ids.size(); i++) {
		auto key = node_ids[i] + '\n' + file_path;
		auto hash = duckdb::Hash(key.c_str(), key.size());
		if (i == 0 || hash > best_hash) {
			best = i;
			best_hash = hash;
		}
	}
	return node_ids[best];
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
				listed = iterator->Next(split);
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
			if (options.affinity && !node_ids.empty()) {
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
		if (!reply.splits.empty()) {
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
	unique_ptr<SplitIterator> released;
	{
		lock_guard<mutex> listing(iterator_lock);
		lock_guard<mutex> guard(lock);
		iterator_done = true;
		estimated = true;
		released = std::move(iterator);
	}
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
	if (first_steal_attempt < 0 || options.steal_wait_us <= 0) {
		return -1;
	}
	auto left = first_steal_attempt + options.steal_wait_us - options.clock();
	return left > 0 ? left : -1;
}

bool AffinityDistributor::MayStealFrom(const Node &thief, const Node &victim, int64_t now) const {
	if (victim.finished || victim.busy) {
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

void AffinityDistributor::OnNodeSeen(const string &node_id) {
	lock_guard<mutex> guard(lock);
	nodes[node_id];
}

void AffinityDistributor::OnNodeBusy(const string &node_id) {
	{
		lock_guard<mutex> guard(lock);
		nodes[node_id].busy = true;
	}
	Changed();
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
	node.busy = true;
	node.seen = true;
	// Whatever takes over runs under another name: a request of this one that is still held must not get the
	// splits back.
	node.finished = true;
	guard.unlock();
	Changed();
}

void AffinityDistributor::OnNodeFinished(const string &node_id) {
	{
		lock_guard<mutex> guard(lock);
		nodes[node_id].finished = true;
	}
	Changed();
}

double AffinityDistributor::Progress() {
	lock_guard<mutex> guard(lock);
	if (!iterator_done && !estimated) {
		// The iterator may be busy reading manifests: whoever draws a progress bar is not made to wait for it.
		unique_lock<mutex> listing(iterator_lock, std::try_to_lock);
		if (listing.owns_lock()) {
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
			done += by_rows ? read->second.first : read->second.second;
		}
	}
	return duckdb::MinValue<double>(1.0, double(done) / double(total));
}

void AffinityDistributor::OnNodeRead(const string &node_id, const string &read_scan_id, idx_t rows, idx_t bytes) {
	idx_t added_rows = 0;
	idx_t added_bytes = 0;
	{
		lock_guard<mutex> guard(lock);
		auto &node = nodes[node_id];
		auto &read = node.reads[read_scan_id];
		// The totals of a node only grow; a report that was overtaken by a later one changes nothing.
		added_rows = rows > read.first ? rows - read.first : 0;
		added_bytes = bytes > read.second ? bytes - read.second : 0;
		read.first += added_rows;
		read.second += added_bytes;
		node.stats.read_rows = 0;
		node.stats.read_bytes = 0;
		for (auto &entry : node.reads) {
			node.stats.read_rows += entry.second.first;
			node.stats.read_bytes += entry.second.second;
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

void ScanRouter::OnNodeBusy(const string &node_id) {
	for (auto &entry : shared) {
		entry.second->OnNodeBusy(node_id);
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

void ScanRouter::OnNodeRead(const string &node_id, const string &scan_id, idx_t rows, idx_t bytes) {
	auto distributor = Shared(scan_id);
	if (!distributor && !shared.empty()) {
		// of a scan read in full: counted for the node, once
		distributor = shared.front().second;
	}
	if (distributor) {
		distributor->OnNodeRead(node_id, scan_id, rows, bytes);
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

void LocalTaskSource::SplitRead(const string &scan_id, idx_t rows, idx_t bytes) {
	lock_guard<mutex> guard(lock);
	auto &read = reads[scan_id];
	read.first += rows;
	read.second += bytes;
	// (under the lock, so that the distributor gets the totals in the order they grow)
	distributor.OnNodeRead(node_id, scan_id, read.first, read.second);
}

void LocalTaskSource::Finish() {
	distributor.OnNodeFinished(node_id);
}

//===--------------------------------------------------------------------===//
// SplitService
//===--------------------------------------------------------------------===//
SplitService::SplitService(shared_ptr<SplitDistributor> distributor_p)
    : distributor(std::move(distributor_p)), state(duckdb::make_shared_ptr<State>()) {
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
			state->incoming.push_back(Pending {node_id, scan_id, count, std::move(done)});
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
	return state->held + state->incoming.size();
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
		// A node that waits is answered in the order it asked: its later requests wait behind the first.
		duckdb::set<string> held_nodes;
		for (auto entry = waiting.begin(); entry != waiting.end();) {
			if (held_nodes.count(entry->node_id)) {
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
				held_nodes.insert(entry->node_id);
				++entry;
				continue;
			}
			entry->done(std::move(reply), error);
			entry = waiting.erase(entry);
		}
		auto bound = waiting.empty() ? -1 : distributor->WaitBoundUs();
		timed = bound >= 0;
		if (timed) {
			deadline = std::chrono::steady_clock::now() + std::chrono::microseconds(bound);
		}
		guard.lock();
		state->held = waiting.size();
	}
	auto jobs = std::move(state->jobs);
	state->jobs.clear();
	for (auto &request : state->incoming) {
		waiting.push_back(std::move(request));
	}
	state->incoming.clear();
	state->held = 0;
	guard.unlock();
	for (auto &job : jobs) {
		job(false);
	}
	for (auto &request : waiting) {
		request.done(TaskReply(), string());
	}
}

} // namespace skein
