#include "skein/exec/scheduler.hpp"

#include "duckdb/common/types/hash.hpp"

#include <chrono>
#include <thread>

namespace skein {

using duckdb::lock_guard;
using duckdb::mutex;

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
	lock_guard<mutex> guard(lock);
	auto &node = nodes[node_id];
	node.seen = true;
	node.stats.requests++;
	TaskReply reply;
	while (!drained && reply.splits.size() < count) {
		if (!node.queue.empty()) {
			node.queued_bytes -= node.queue.back().weight;
			reply.splits.push_back(std::move(node.queue.back()));
			node.queue.pop_back();
			continue;
		}
		if (!iterator_done) {
			SplitDesc split;
			if (!iterator->Next(split)) {
				iterator_done = true;
				continue;
			}
			if (options.affinity && !node_ids.empty()) {
				auto &owner_id = Owner(node_ids, split.file_path);
				if (owner_id != node_id) {
					auto &owner = nodes[owner_id];
					if (owner.queue.size() < options.max_queued) {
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
		auto window_over = [&]() {
			return first_steal_attempt >= 0 && options.clock() - first_steal_attempt >= options.steal_wait_us;
		};
		for (auto &entry : nodes) {
			auto &other = entry.second;
			if (other.queue.empty()) {
				continue;
			}
			if (!other.seen && !other.busy && options.steal_wait_us > 0 && !window_over()) {
				waiting = true;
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
		} else if (waiting) {
			if (first_steal_attempt < 0) {
				first_steal_attempt = options.clock();
			}
			reply.status = TaskReplyStatus::WAIT;
			return reply;
		}
		break;
	}
	node.stats.splits += reply.splits.size();
	for (auto &split : reply.splits) {
		node.stats.split_rows += split.record_count;
		node.stats.split_bytes += split.weight;
	}
	reply.status = reply.splits.empty() ? TaskReplyStatus::EXHAUSTED : TaskReplyStatus::SPLITS;
	return reply;
}

void AffinityDistributor::OnNodeSeen(const string &node_id) {
	lock_guard<mutex> guard(lock);
	nodes[node_id];
}

void AffinityDistributor::OnNodeBusy(const string &node_id) {
	lock_guard<mutex> guard(lock);
	nodes[node_id].busy = true;
}

void AffinityDistributor::Drain() {
	lock_guard<mutex> guard(lock);
	drained = true;
}

duckdb::map<string, NodeScanStats> AffinityDistributor::Stats() {
	lock_guard<mutex> guard(lock);
	duckdb::map<string, NodeScanStats> result;
	for (auto &entry : nodes) {
		result[entry.first] = entry.second.stats;
	}
	return result;
}

LocalTaskSource::LocalTaskSource(SplitDistributor &distributor_p, string node_id_p)
    : distributor(distributor_p), node_id(std::move(node_id_p)) {
}

TaskSourceResult LocalTaskSource::Request(const string &scan_id, idx_t count) {
	while (true) {
		auto reply = distributor.OnTaskRequest(node_id, scan_id, count);
		if (reply.status == TaskReplyStatus::WAIT) {
			std::this_thread::sleep_for(std::chrono::milliseconds(1));
			continue;
		}
		TaskSourceResult result;
		result.splits = std::move(reply.splits);
		result.exhausted = reply.status == TaskReplyStatus::EXHAUSTED;
		return result;
	}
}

} // namespace skein
