// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/exec/scheduler.hpp"
#include "skein/exec/statement_admission.hpp"

#include "skein/membership/nodes.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/set.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <future>
#include <mutex>

namespace skein {

using namespace duckdb;

namespace {

class ListIterator : public SplitIterator {
public:
	explicit ListIterator(vector<SplitDesc> splits_p) : splits(std::move(splits_p)) {
	}
	bool Next(SplitDesc &result) override {
		if (next >= splits.size()) {
			return false;
		}
		result = splits[next++];
		return true;
	}

private:
	vector<SplitDesc> splits;
	idx_t next = 0;
};

//! A ListIterator whose Next() stops before the split at `block_at` until Open() is called
class GateIterator : public SplitIterator {
public:
	GateIterator(vector<SplitDesc> splits_p, idx_t block_at_p) : splits(std::move(splits_p)), block_at(block_at_p) {
	}
	bool Next(SplitDesc &result) override {
		calls++;
		if (next == block_at) {
			unique_lock<mutex> guard(gate_lock);
			entered = true;
			changed.notify_all();
			changed.wait(guard, [&]() { return open; });
		}
		if (next >= splits.size()) {
			return false;
		}
		result = splits[next++];
		return true;
	}
	//! Whether Next() reached the gate within a few seconds
	bool WaitEntered() {
		unique_lock<mutex> guard(gate_lock);
		return changed.wait_for(guard, std::chrono::seconds(5), [&]() { return entered; });
	}
	void Open() {
		lock_guard<mutex> guard(gate_lock);
		open = true;
		changed.notify_all();
	}
	//! How many times Next() was called (read once the readers are done)
	idx_t Calls() const {
		return calls;
	}

private:
	vector<SplitDesc> splits;
	idx_t block_at;
	idx_t calls = 0;
	idx_t next = 0;
	mutex gate_lock;
	std::condition_variable changed;
	bool entered = false;
	bool open = false;
};

vector<SplitDesc> MakeSplits(idx_t count, idx_t weight = 100) {
	vector<SplitDesc> result;
	for (idx_t i = 0; i < count; i++) {
		SplitDesc split;
		split.split_id = i;
		split.scan_id = "scan";
		split.file_path = "s3://lake/t/data/file-" + std::to_string(i) + ".parquet";
		split.weight = weight;
		result.push_back(std::move(split));
	}
	return result;
}

void Require(bool condition, const string &what) {
	if (!condition) {
		throw InternalException("scheduler selftest: %s", what);
	}
}

//! Lets the nodes ask in turn, `count` splits at a time, until every one is told there is nothing left. A node
//! told to wait asks again in the next round. Returns which node got which split.
map<uint64_t, string> RunToEnd(AffinityDistributor &distributor, const vector<string> &askers, idx_t count) {
	map<uint64_t, string> taken;
	set<string> finished;
	while (finished.size() < askers.size()) {
		bool moved = false;
		for (auto &node : askers) {
			if (finished.count(node)) {
				continue;
			}
			auto reply = distributor.OnTaskRequest(node, "scan", count);
			if (reply.status == TaskReplyStatus::WAIT) {
				continue;
			}
			moved = true;
			if (reply.status == TaskReplyStatus::EXHAUSTED) {
				finished.insert(node);
				continue;
			}
			for (auto &split : reply.splits) {
				Require(taken.emplace(split.split_id, node).second, "a split was handed out twice");
			}
		}
		Require(moved, "every node was told to wait");
	}
	return taken;
}

//! `per_node` splits whose files belong to each of `node_ids`, the files of the first node first
vector<SplitDesc> OwnedSplits(const vector<string> &node_ids, const vector<idx_t> &per_node) {
	vector<vector<SplitDesc>> owned(node_ids.size());
	for (auto &split : MakeSplits(1000)) {
		auto &owner = AffinityDistributor::Owner(node_ids, split.file_path);
		for (idx_t i = 0; i < node_ids.size(); i++) {
			if (node_ids[i] == owner && owned[i].size() < per_node[i]) {
				owned[i].push_back(split);
			}
		}
	}
	vector<SplitDesc> result;
	for (idx_t i = 0; i < node_ids.size(); i++) {
		Require(owned[i].size() == per_node[i], "test setup: too few files of " + node_ids[i]);
		result.insert(result.end(), owned[i].begin(), owned[i].end());
	}
	return result;
}

} // namespace

//! The places of skein_max_statements: who holds one, who waits, in which order, and who is called back
static idx_t CheckStatementAdmission() {
	StatementAdmission admission;
	idx_t called_b = 0;
	idx_t called_c = 0;
	auto count_b = [&]() {
		called_b++;
	};
	auto count_c = [&]() {
		called_c++;
	};
	Require(admission.TryEnter("a", 1) && admission.TryEnter("a", 1) && admission.Running() == 1,
	        "a statement does not keep its place for its next scan");
	Require(!admission.TryEnter("b", 1, count_b) && !admission.TryEnter("c", 1, count_c) &&
	            !admission.TryEnter("b", 1, count_b) && admission.Queued() == 2 && admission.QueuedTotal() == 2,
	        "a statement without a place does not wait, or waits twice");
	Require(called_b == 0 && called_c == 0, "a statement that waits was called back while no place was free");
	// the time of one to wait is up: only it is called back, once for each of its threads
	admission.Wake("b");
	Require(called_b == 2 && called_c == 0, "a statement whose time is up was not called back");
	Require(!admission.TryEnter("b", 1, count_b), "a statement got a place that was taken");
	// a place is free: everybody asks again, and it goes to the first in line
	admission.Leave("a");
	Require(called_b == 3 && called_c == 1 && admission.Running() == 0, "a free place called nobody back");
	Require(!admission.TryEnter("c", 1, count_c) && !admission.TryEnter("d", 1), "a statement jumped the queue");
	Require(admission.TryEnter("b", 1, count_b) && called_b == 3, "the first in line got no place, or a call for it");
	Require(called_c == 2 && admission.Queued() == 2 && admission.Running() == 1,
	        "the statements behind the one that got a place were not called back");
	// one that waits ends (it was cancelled): it leaves the line, and what it was to be called with is dropped
	Require(!admission.TryEnter("c", 1, count_c), "a statement got a place that was taken");
	admission.Leave("c");
	Require(called_c == 2 && admission.Queued() == 1, "a statement that ended still waits");
	admission.Leave("b");
	Require(admission.TryEnter("d", 1) && admission.Queued() == 0, "the next in line got no place");
	// more places, and no limit: nobody waits
	Require(admission.TryEnter("e", 2) && !admission.TryEnter("f", 2) && admission.TryEnter("g", 0) &&
	            admission.Running() == 3 && admission.QueuedTotal() == 4,
	        "the limit is not the one asked with");
	admission.Leave("unknown");
	return 12;
}

string RunSchedulerSelftest() {
	idx_t checks = CheckStatementAdmission();
	vector<string> three {"n1", "n2", "n3"};

	// Every split once; without stealing a split goes to its owner; the owner does not depend on who asks first
	// or on the order of the node list.
	{
		auto splits = MakeSplits(300);
		AffinityDistributor forward(make_uniq<ListIterator>(splits), three);
		auto first = RunToEnd(forward, three, 1);
		Require(first.size() == 300, "splits were lost");
		idx_t elsewhere = 0;
		for (auto &split : splits) {
			if (first[split.split_id] != AffinityDistributor::Owner(three, split.file_path)) {
				elsewhere++;
			}
		}
		idx_t stolen = 0;
		for (auto &entry : forward.Stats()) {
			stolen += entry.second.stolen;
			Require(entry.second.splits > 50, "a node got too small a share: the hash does not spread");
		}
		Require(elsewhere == stolen, "a split went to another node without being stolen");
		vector<string> reversed {"n3", "n2", "n1"};
		for (auto &split : splits) {
			Require(AffinityDistributor::Owner(three, split.file_path) ==
			            AffinityDistributor::Owner(reversed, split.file_path),
			        "the owner depends on the order of the nodes");
		}
		// removing a node moves only its files
		vector<string> two {"n1", "n2"};
		for (auto &split : splits) {
			auto &before = AffinityDistributor::Owner(three, split.file_path);
			Require(before == "n3" || before == AffinityDistributor::Owner(two, split.file_path),
			        "a file of a remaining node changed its owner");
		}
		checks += 4;
	}

	// A node that never asks: the others steal its queue, one split per request, and nothing is lost.
	{
		AffinityDistributor distributor(make_uniq<ListIterator>(MakeSplits(300)), three);
		auto taken = RunToEnd(distributor, {"n1", "n2"}, 4);
		Require(taken.size() == 300, "the splits of an idle node were not stolen");
		auto stats = distributor.Stats();
		Require(stats["n3"].splits == 0 && stats["n1"].stolen + stats["n2"].stolen > 50, "nothing was stolen");
		checks += 2;
	}

	// A scan read by the buckets of a column: a split goes to the node of its bucket and to no other, also when
	// that node never asks, and whichever node reads the iterator. One without a bucket is the first node's.
	{
		vector<string> three {"n1", "n2", "n3"};
		DistributorOptions options;
		options.by_bucket = true;
		auto bucketed = [&]() {
			auto splits = MakeSplits(60);
			for (idx_t i = 0; i < splits.size(); i++) {
				splits[i].bucket = i % 10 == 9 ? optional_idx() : optional_idx(i % 8);
			}
			return splits;
		};
		for (auto &first : three) {
			AffinityDistributor distributor(make_uniq<ListIterator>(bucketed()), three, options);
			// (the node that asks first reads the iterator to its end)
			vector<string> order {first};
			for (auto &node : three) {
				if (node != first && node != "n3") {
					order.push_back(node);
				}
			}
			idx_t taken = 0;
			for (auto &node : order) {
				while (true) {
					auto reply = distributor.OnTaskRequest(node, "scan", 7);
					if (reply.status != TaskReplyStatus::SPLITS) {
						Require(reply.status == TaskReplyStatus::EXHAUSTED, "a node waits for the buckets of another");
						break;
					}
					for (auto &split : reply.splits) {
						const auto owner = split.bucket.IsValid() ? split.bucket.GetIndex() % 3 : 0;
						Require(three[owner] == node, "a split went to a node that its bucket is not of");
						taken++;
					}
				}
			}
			// (what is of n3, which has not asked unless it was the first, is left for it)
			idx_t of_n3 = 0;
			for (auto &split : bucketed()) {
				of_n3 += split.bucket.IsValid() && split.bucket.GetIndex() % 3 == 2;
			}
			Require(taken == 60 - (first == "n3" ? 0 : of_n3), "the buckets of a node were taken by another");
			auto stats = distributor.Stats();
			Require(stats["n1"].stolen + stats["n2"].stolen + stats["n3"].stolen == 0, "a bucket was stolen");
		}
		checks += 3;
	}

	// The steal window: the queue of a node that has not shown up is safe until the window is over, a node that
	// shows up can be stolen from at once.
	{
		int64_t now = 0;
		DistributorOptions options;
		options.steal_wait_us = 1000;
		options.clock = [&]() {
			return now;
		};
		auto drain_own = [&](AffinityDistributor &distributor) {
			while (true) {
				auto reply = distributor.OnTaskRequest("n1", "scan", 8);
				if (reply.status != TaskReplyStatus::SPLITS) {
					return reply.status;
				}
			}
		};
		AffinityDistributor waiting(make_uniq<ListIterator>(MakeSplits(60)), {"n1", "n2"}, options);
		Require(drain_own(waiting) == TaskReplyStatus::WAIT, "stole inside the window");
		now = 999;
		Require(waiting.OnTaskRequest("n1", "scan", 1).status == TaskReplyStatus::WAIT, "stole inside the window");
		now = 1000;
		Require(waiting.OnTaskRequest("n1", "scan", 1).status == TaskReplyStatus::SPLITS, "window did not end");

		now = 0;
		AffinityDistributor shows_up(make_uniq<ListIterator>(MakeSplits(60)), {"n1", "n2"}, options);
		Require(drain_own(shows_up) == TaskReplyStatus::WAIT, "stole inside the window");
		Require(shows_up.OnTaskRequest("n2", "scan", 1).status == TaskReplyStatus::SPLITS, "owner got nothing");
		Require(shows_up.OnTaskRequest("n1", "scan", 1).status == TaskReplyStatus::SPLITS,
		        "cannot steal from a node that showed up");
		checks += 2;
	}

	// Stealing from a node that asked for work: only when it would empty its queue later than the thief would read
	// the split it takes, by the bytes each read since it first asked; as fast as each other while there are no
	// reads to go by. From a node that ended or was lost, whatever is left. "a" reads the iterator first, taking
	// its own split and queueing those of "b"; "b" then takes one of its queue.
	{
		vector<string> two {"a", "b"};
		int64_t now = 0;
		DistributorOptions options;
		options.clock = [&]() {
			return now;
		};
		auto start = [&](idx_t of_b) {
			now = 0;
			auto distributor =
			    make_uniq<AffinityDistributor>(make_uniq<ListIterator>(OwnedSplits(two, {1, of_b})), two, options);
			Require(distributor->OnTaskRequest("a", "scan", 100).splits.size() == 1,
			        "test setup: a did not get its own split");
			Require(distributor->OnTaskRequest("b", "scan", 1).splits.size() == 1,
			        "test setup: b did not get its own split");
			now = 1000000;
			return distributor;
		};
		auto stolen = [](AffinityDistributor &distributor) {
			return distributor.Stats()["a"].stolen;
		};
		auto steal_all = [](AffinityDistributor &distributor) {
			idx_t got = 0;
			while (true) {
				auto reply = distributor.OnTaskRequest("a", "scan", 4);
				if (reply.status != TaskReplyStatus::SPLITS) {
					return reply.status == TaskReplyStatus::EXHAUSTED ? got : idx_t(0);
				}
				Require(reply.splits.size() == 1, "stole more than one split at a time");
				got++;
			}
		};

		// "b" reads a tenth as fast as "a" with 5 splits left: "a" takes one
		auto slow = start(6);
		slow->OnNodeRead("a", "scan", 10, 1000, 5);
		slow->OnNodeRead("b", "scan", 10, 100, 5);
		auto reply = slow->OnTaskRequest("a", "scan", 4);
		Require(reply.status == TaskReplyStatus::SPLITS && reply.splits.size() == 1 && stolen(*slow) == 1,
		        "did not steal one split from a node that falls behind");

		// "b" reads ten times as fast: it keeps its 5 splits until it ends, then "a" takes them all
		auto ends = start(6);
		ends->OnNodeRead("a", "scan", 10, 100, 5);
		ends->OnNodeRead("b", "scan", 10, 1000, 5);
		Require(ends->OnTaskRequest("a", "scan", 4).status == TaskReplyStatus::WAIT && stolen(*ends) == 0,
		        "stole from a node that keeps up");
		ends->OnNodeFinished("b");
		Require(steal_all(*ends) == 5 && stolen(*ends) == 5, "the queue of a node that ended was not taken over");

		auto lost = start(6);
		lost->OnNodeRead("a", "scan", 10, 100, 5);
		lost->OnNodeRead("b", "scan", 10, 1000, 5);
		Require(lost->OnTaskRequest("a", "scan", 4).status == TaskReplyStatus::WAIT, "stole from a node that keeps up");
		Require(lost->Stats()["b"].scan_rows_out == 5, "test setup: the rows b's scan returned were not kept");
		lost->OnNodeLost("b");
		Require(lost->Stats()["b"].read_rows == 0 && lost->Stats()["b"].scan_rows_out == 0,
		        "what a lost node read still counts");
		Require(steal_all(*lost) == 5, "the queue of a lost node was not taken over");

		// no reads yet: "a" takes one while "b" has two left, then waits for "b" to read its last one
		auto unknown = start(3);
		reply = unknown->OnTaskRequest("a", "scan", 4);
		Require(reply.status == TaskReplyStatus::SPLITS && reply.splits.size() == 1,
		        "did not steal from a node with two splits left, without reads");
		Require(unknown->OnTaskRequest("a", "scan", 4).status == TaskReplyStatus::WAIT && stolen(*unknown) == 1,
		        "stole the last split of a node, without reads");
		Require(unknown->OnTaskRequest("b", "scan", 4).splits.size() == 1, "the owner did not get its last split");
		Require(unknown->OnTaskRequest("a", "scan", 4).status == TaskReplyStatus::EXHAUSTED, "not exhausted");

		// as fast as each other, "b" with its last split: "a" is not given it
		auto even = start(2);
		even->OnNodeRead("a", "scan", 10, 500, 5);
		even->OnNodeRead("b", "scan", 10, 500, 5);
		auto status = even->OnTaskRequest("a", "scan", 4).status;
		Require(status == TaskReplyStatus::WAIT && stolen(*even) == 0, "stole the last split of a node that keeps up");

		// the splits of a node that ended go straight to whoever reads them from the iterator
		auto iterator = make_uniq<ListIterator>(OwnedSplits(two, {1, 3}));
		AffinityDistributor after_end(std::move(iterator), two, options);
		after_end.OnNodeFinished("b");
		Require(after_end.OnTaskRequest("a", "scan", 100).splits.size() == 4,
		        "splits were queued for a node that ended");
		checks += 8;
	}

	// Waiting for a node that keeps up does not start the steal window: it starts once only the queue of a node
	// that has not shown up is left. "a" queues those of "b" and "c"; "b" reads ten times as fast as "a".
	{
		vector<string> three_named {"a", "b", "c"};
		int64_t now = 0;
		DistributorOptions options;
		options.steal_wait_us = 1000;
		options.clock = [&]() {
			return now;
		};
		AffinityDistributor distributor(make_uniq<ListIterator>(OwnedSplits(three_named, {1, 3, 2})), three_named,
		                                options);
		Require(distributor.OnTaskRequest("a", "scan", 100).splits.size() == 1,
		        "test setup: a did not get its own split");
		Require(distributor.OnTaskRequest("b", "scan", 1).splits.size() == 1,
		        "test setup: b did not get its own split");
		now = 1000000;
		distributor.OnNodeRead("a", "scan", 10, 100, 5);
		distributor.OnNodeRead("b", "scan", 10, 1000, 5);
		Require(distributor.OnTaskRequest("a", "scan", 1).status == TaskReplyStatus::WAIT,
		        "stole from a node that keeps up or from one inside the window");
		Require(distributor.OnTaskRequest("b", "scan", 2).splits.size() == 2, "b did not get its last splits");
		now = 1000500;
		Require(distributor.OnTaskRequest("a", "scan", 1).status == TaskReplyStatus::WAIT, "stole inside the window");
		now = 1001000;
		auto status = distributor.OnTaskRequest("a", "scan", 1).status;
		now = 1001500;
		auto reply = distributor.OnTaskRequest("a", "scan", 1);
		Require(status == TaskReplyStatus::WAIT && reply.status == TaskReplyStatus::SPLITS &&
		            distributor.Stats()["a"].stolen == 1,
		        "the steal window started while a node that keeps up was waited for");
		checks += 2;
	}

	// The victim is the queue with the most bytes left.
	{
		vector<string> four {"n1", "n2", "n3", "thief"};
		auto splits = MakeSplits(200);
		map<string, idx_t> bytes;
		for (auto &split : splits) {
			auto &owner = AffinityDistributor::Owner(four, split.file_path);
			split.weight = owner == "n2" ? 1000 : 10;
			bytes[owner] += split.weight;
		}
		Require(bytes["n2"] > bytes["n1"] && bytes["n2"] > bytes["n3"], "test setup: n2 is not the largest queue");
		AffinityDistributor distributor(make_uniq<ListIterator>(splits), four);
		// the thief drains the iterator (keeping its own splits), then steals once
		idx_t own = bytes["thief"] / 10;
		for (idx_t i = 0; i < own; i++) {
			auto reply = distributor.OnTaskRequest("thief", "scan", 1);
			Require(reply.splits.size() == 1 && reply.splits[0].weight == 10, "the thief did not get its own split");
		}
		auto reply = distributor.OnTaskRequest("thief", "scan", 3);
		Require(reply.splits.size() == 1 && reply.splits[0].weight == 1000, "did not steal one split from n2");
		checks++;
	}

	// Without affinity: the order of the iterator, to whoever asks.
	{
		DistributorOptions options;
		options.affinity = false;
		AffinityDistributor distributor(make_uniq<ListIterator>(MakeSplits(10)), {"n1", "n2"}, options);
		auto a = distributor.OnTaskRequest("n1", "scan", 3);
		auto b = distributor.OnTaskRequest("n2", "scan", 3);
		Require(a.splits.size() == 3 && a.splits[0].split_id == 0 && a.splits[2].split_id == 2 &&
		            b.splits.size() == 3 && b.splits[0].split_id == 3,
		        "not in iterator order");
		distributor.Drain();
		Require(distributor.OnTaskRequest("n1", "scan", 3).status == TaskReplyStatus::EXHAUSTED, "splits after Drain");
		checks += 2;
	}

	// A full queue: further splits of that node go to the node that reads them.
	{
		DistributorOptions options;
		options.max_queued = 5;
		AffinityDistributor distributor(make_uniq<ListIterator>(MakeSplits(300)), three, options);
		idx_t got = 0;
		while (true) {
			auto reply = distributor.OnTaskRequest("n1", "scan", 16);
			if (reply.status != TaskReplyStatus::SPLITS) {
				break;
			}
			got += reply.splits.size();
		}
		Require(got == 300, "a node reading alone did not get every split");
		Require(distributor.Stats()["n1"].stolen == 10, "more than the two full queues was stolen");
		checks++;
	}

	// Progress: unknown before anything is listed, then the rows the nodes reported read over those of all splits.
	// The totals only grow, whatever order the reports arrive in; reads of a broadcast scan count for the node but
	// not for the progress of the scan.
	{
		auto splits = MakeSplits(10);
		for (auto &split : splits) {
			split.record_count = 50;
		}
		DistributorOptions options;
		options.affinity = false;
		auto distributor = make_shared_ptr<AffinityDistributor>(make_uniq<ListIterator>(std::move(splits)),
		                                                        vector<string> {"n1", "n2"}, options);
		ScanRouter router;
		router.AddShared("scan", distributor);
		router.AddBroadcast("small", make_uniq<ListIterator>(MakeSplits(2)));
		Require(distributor->Progress() < 0, "progress before any split is listed");
		router.OnTaskRequest("n1", "scan", 4);
		Require(distributor->Progress() == 0, "progress before anything was read");
		router.OnTaskRequest("n2", "scan", 4);
		router.OnTaskRequest("n1", "scan", 2);
		Require(router.OnTaskRequest("n1", "scan", 1).status == TaskReplyStatus::EXHAUSTED, "not exhausted");
		router.OnNodeRead("n1", "small", 1000, 2000, 100);
		Require(distributor->Progress() == 0, "the reads of a broadcast scan counted for the progress");
		router.OnNodeRead("n1", "scan", 100, 200, 40);
		auto first = distributor->Progress();
		router.OnNodeRead("n2", "scan", 150, 300, 60);
		auto second = distributor->Progress();
		router.OnNodeRead("n1", "scan", 50, 100, 20);
		Require(first == 0.2 && second == 0.5 && distributor->Progress() == 0.5,
		        "progress does not follow the totals the nodes reported");
		router.OnNodeRead("n1", "scan", 300, 600, 90);
		router.OnNodeRead("n2", "scan", 200, 400, 70);
		Require(distributor->Progress() == 1.0, "progress is not 1 once every split is read");
		auto stats = distributor->Stats();
		Require(stats["n1"].read_rows == 1300 && stats["n1"].read_bytes == 2600 && stats["n2"].read_rows == 200,
		        "the reads of a node are not those it reported, of every scan");
		Require(stats["n1"].scan_rows_out == 190 && stats["n2"].scan_rows_out == 70,
		        "the rows the scans of a node returned are not those it reported last, of every scan");
		checks += 6;
	}

	// Splits that do not say how many rows they have (files): the progress goes by bytes.
	{
		DistributorOptions options;
		options.affinity = false;
		AffinityDistributor distributor(make_uniq<ListIterator>(MakeSplits(4, 250)), {"n1"}, options);
		while (distributor.OnTaskRequest("n1", "scan", 4).status == TaskReplyStatus::SPLITS) {
		}
		distributor.OnNodeRead("n1", "scan", 7, 250, 3);
		Require(distributor.Progress() == 0.25, "the progress of a scan of files is not by bytes");
		checks++;
	}

	// The initiator's own worker reports what it read split by split; the distributor gets the totals.
	{
		DistributorOptions options;
		options.affinity = false;
		AffinityDistributor distributor(make_uniq<ListIterator>(MakeSplits(2)), {"n1"}, options);
		LocalTaskSource source(distributor, "n1", nullptr);
		source.SplitRead("scan", 100, 1000, 30);
		source.SplitRead("scan", 100, 1000, 0);
		source.SplitRead("scan", 50, 500, 12);
		auto stats = distributor.Stats()["n1"];
		Require(stats.read_rows == 250 && stats.read_bytes == 2500 && stats.scan_rows_out == 42,
		        "the rows the scan of the initiator's worker returned do not add up");
		checks++;
	}

	// While one node reads the iterator, another is served from its queue and the stats can be read; once the
	// iterator goes on, every split is still handed out once.
	{
		vector<string> two {"n1", "n2"};
		vector<SplitDesc> of_n1;
		vector<SplitDesc> rest;
		for (auto &split : MakeSplits(40)) {
			if (of_n1.size() < 3 && AffinityDistributor::Owner(two, split.file_path) == "n1") {
				of_n1.push_back(std::move(split));
			} else {
				rest.push_back(std::move(split));
			}
		}
		Require(of_n1.size() == 3, "test setup: too few files of n1");
		vector<SplitDesc> splits = of_n1;
		splits.insert(splits.end(), rest.begin(), rest.end());
		auto iterator = make_uniq<GateIterator>(std::move(splits), 3);
		auto &gate = *iterator;
		AffinityDistributor distributor(std::move(iterator), two);
		// n2 queues the three files of n1, then waits at the gate for the fourth split
		auto lister = std::async(std::launch::async, [&]() { return distributor.OnTaskRequest("n2", "scan", 1); });
		bool entered = gate.WaitEntered();
		auto served = std::async(std::launch::async, [&]() {
			auto reply = distributor.OnTaskRequest("n1", "scan", 2);
			distributor.Stats();
			distributor.Progress();
			return reply;
		});
		bool in_time = entered && served.wait_for(std::chrono::seconds(5)) == std::future_status::ready;
		gate.Open();
		auto first = served.get();
		auto listed = lister.get();
		Require(entered, "the iterator was not read");
		Require(in_time, "a node with splits in its queue waited for the iterator");
		Require(first.status == TaskReplyStatus::SPLITS && first.splits.size() == 2,
		        "the queue of a node was not served while the iterator was read");
		map<uint64_t, string> taken;
		for (auto &split : first.splits) {
			taken.emplace(split.split_id, "n1");
		}
		for (auto &split : listed.splits) {
			Require(taken.emplace(split.split_id, "n2").second, "a split was handed out twice");
		}
		for (auto &entry : RunToEnd(distributor, two, 1)) {
			Require(taken.insert(entry).second, "a split was handed out twice");
		}
		Require(taken.size() == 40, "splits were lost");
		checks += 3;
	}

	// Drain() while the iterator is read: Drain() does not wait for it, and the split read is not handed out.
	{
		auto iterator = make_uniq<GateIterator>(MakeSplits(10), 0);
		auto &gate = *iterator;
		AffinityDistributor distributor(std::move(iterator), {"n1", "n2"});
		auto lister = std::async(std::launch::async, [&]() { return distributor.OnTaskRequest("n1", "scan", 4); });
		bool entered = gate.WaitEntered();
		auto drain = std::async(std::launch::async, [&]() { distributor.Drain(); });
		bool in_time = entered && drain.wait_for(std::chrono::seconds(5)) == std::future_status::ready;
		gate.Open();
		drain.get();
		auto reply = lister.get();
		Require(entered && in_time, "Drain() waited for the iterator");
		Require(reply.status == TaskReplyStatus::EXHAUSTED && reply.splits.empty(),
		        "a split was handed out after Drain");
		Require(distributor.OnTaskRequest("n2", "scan", 4).status == TaskReplyStatus::EXHAUSTED, "splits after Drain");
		checks++;
	}

	// A node that waited for the iterator while another read a split of its own into its queue takes that split
	// and does not read the iterator further.
	{
		vector<string> two {"a", "b"};
		auto iterator = make_uniq<GateIterator>(OwnedSplits({"b", "a"}, {1, 1}), 0);
		auto &gate = *iterator;
		AffinityDistributor distributor(std::move(iterator), two);
		auto lister = std::async(std::launch::async, [&]() { return distributor.OnTaskRequest("a", "scan", 1); });
		bool entered = gate.WaitEntered();
		auto waiter = std::async(std::launch::async, [&]() { return distributor.OnTaskRequest("b", "scan", 1); });
		bool waited = waiter.wait_for(std::chrono::milliseconds(100)) == std::future_status::timeout;
		gate.Open();
		auto of_a = lister.get();
		auto of_b = waiter.get();
		Require(entered && waited, "test setup: b did not wait for the iterator");
		Require(of_a.splits.size() == 1 && of_b.splits.size() == 1 &&
		            of_b.splits[0].split_id != of_a.splits[0].split_id,
		        "each node did not get its own split");
		Require(AffinityDistributor::Owner(two, of_b.splits[0].file_path) == "b",
		        "b did not get the split of its queue");
		Require(gate.Calls() == 2, "a node with a split in its queue read the iterator");
		checks += 3;
	}

	// The order a scan prefers the nodes in depends on the key, not on the order the nodes are listed in
	{
		auto nodes = ParseNodeList("10.0.0.1:4000, 10.0.0.2:4000, 10.0.0.3:4000, 10.0.0.4:4000, 10.0.0.5:4000");
		auto addresses = [](const vector<NodeAddress> &ranked) {
			vector<string> result;
			for (auto &node : ranked) {
				result.push_back(node.ToString());
			}
			return result;
		};
		auto ranked = addresses(RankNodes(nodes, "s3://lake/t"));
		Require(ranked.size() == nodes.size(), "a node was lost in ranking");
		auto reversed = nodes;
		std::reverse(reversed.begin(), reversed.end());
		Require(addresses(RankNodes(reversed, "s3://lake/t")) == ranked, "the order of the list changed the ranking");
		set<string> firsts;
		for (idx_t i = 0; i < 20; i++) {
			firsts.insert(addresses(RankNodes(nodes, "s3://lake/t" + std::to_string(i)))[0]);
		}
		Require(firsts.size() > 1, "every table prefers the same node");
		for (idx_t removed = 0; removed < nodes.size(); removed++) {
			vector<NodeAddress> fewer;
			for (idx_t i = 0; i < nodes.size(); i++) {
				if (i != removed) {
					fewer.push_back(nodes[i]);
				}
			}
			auto expected = ranked;
			expected.erase(std::find(expected.begin(), expected.end(), nodes[removed].ToString()));
			Require(addresses(RankNodes(fewer, "s3://lake/t")) == expected,
			        "removing a node changed the order of the others");
		}
		checks += 3;
	}

	// A request told to WAIT gets another answer only once something changed: the distributor says so (OnChange)
	// when a node takes splits or ends, not when it tells a node to wait again; time alone changes the answer only
	// when a steal window ends (WaitBoundUs). "a" steals one of "b"'s two splits, then waits for "b".
	{
		vector<string> two {"a", "b"};
		int64_t now = 0;
		DistributorOptions options;
		options.clock = [&]() {
			return now;
		};
		AffinityDistributor distributor(make_uniq<ListIterator>(OwnedSplits(two, {1, 3})), two, options);
		std::atomic<idx_t> changes {0};
		distributor.OnChange([&]() { changes++; });
		Require(distributor.OnTaskRequest("a", "scan", 100).splits.size() == 1,
		        "test setup: a did not get its own split");
		Require(distributor.OnTaskRequest("b", "scan", 1).splits.size() == 1,
		        "test setup: b did not get its own split");
		now = 1000000;
		Require(distributor.OnTaskRequest("a", "scan", 4).splits.size() == 1, "test setup: a did not steal");
		auto before = changes.load();
		Require(distributor.OnTaskRequest("a", "scan", 4).status == TaskReplyStatus::WAIT,
		        "test setup: a did not wait");
		Require(changes == before && distributor.WaitBoundUs() < 0,
		        "a node told to wait again, for a node that keeps up, says something changed or ends by time");
		Require(distributor.OnTaskRequest("b", "scan", 4).splits.size() == 1 && changes > before,
		        "a node that takes its last split says nothing");
		before = changes.load();
		distributor.OnNodeFinished("b");
		Require(changes > before && distributor.OnTaskRequest("a", "scan", 4).status == TaskReplyStatus::EXHAUSTED,
		        "a node that ends says nothing");

		AffinityDistributor window(make_uniq<ListIterator>(MakeSplits(60)), {"n1", "n2"}, [&]() {
			DistributorOptions windowed;
			windowed.steal_wait_us = 1000;
			windowed.clock = [&]() {
				return now;
			};
			return windowed;
		}());
		now = 0;
		while (window.OnTaskRequest("n1", "scan", 8).status == TaskReplyStatus::SPLITS) {
		}
		now = 400;
		auto bound = window.WaitBoundUs();
		now = 1000;
		Require(bound == 600 && window.WaitBoundUs() < 0, "the end of a steal window is not when time answers a node");
		checks += 4;
	}

	// A node waits for the last split of one that keeps up only so long (wait_timeout_us): then it takes it. The
	// wait starts when it is first told to wait and again with every answer; a node that has not shown up is
	// waited for as long as its steal window says; no time at all is no wait.
	{
		vector<string> two {"a", "b"};
		int64_t now = 0;
		auto timed = [&](int64_t wait_us, int64_t steal_wait_us) {
			DistributorOptions options;
			options.wait_timeout_us = wait_us;
			options.steal_wait_us = steal_wait_us;
			options.clock = [&]() {
				return now;
			};
			return options;
		};
		AffinityDistributor distributor(make_uniq<ListIterator>(OwnedSplits(two, {1, 4})), two, timed(500, 0));
		Require(distributor.OnTaskRequest("a", "scan", 100).splits.size() == 1 &&
		            distributor.OnTaskRequest("b", "scan", 1).splits.size() == 1 &&
		            distributor.OnTaskRequest("a", "scan", 4).splits.size() == 1 &&
		            distributor.OnTaskRequest("a", "scan", 4).splits.size() == 1,
		        "test setup: a did not get its own split and two of b");
		now = 1000;
		Require(distributor.OnTaskRequest("a", "scan", 4).status == TaskReplyStatus::WAIT &&
		            distributor.WaitBoundUs() == 500,
		        "a node is not told to wait for the last split of one that keeps up, or not for how long");
		now = 1400;
		Require(distributor.OnTaskRequest("a", "scan", 4).status == TaskReplyStatus::WAIT &&
		            distributor.WaitBoundUs() == 100,
		        "a wait starts again when the node is told to wait again");
		now = 1700;
		Require(distributor.WaitBoundUs() == 0, "a wait that is over is not answered at once");
		auto taken = distributor.OnTaskRequest("a", "scan", 4);
		Require(taken.splits.size() == 1 && distributor.Stats()["a"].stolen == 3 && distributor.WaitBoundUs() < 0,
		        "a node did not take the last split of another when its wait was over");
		Require(distributor.OnTaskRequest("b", "scan", 4).status == TaskReplyStatus::EXHAUSTED,
		        "a split that was taken is still handed to its owner");

		// (b never asks: its splits are kept for it by the steal window alone)
		AffinityDistributor unseen(make_uniq<ListIterator>(OwnedSplits(two, {1, 2})), two, timed(500, 5000));
		now = 0;
		Require(unseen.OnTaskRequest("a", "scan", 100).splits.size() == 1 &&
		            unseen.OnTaskRequest("a", "scan", 4).status == TaskReplyStatus::WAIT && unseen.WaitBoundUs() == 500,
		        "test setup: a does not wait for a node that has not shown up");
		now = 600;
		Require(unseen.OnTaskRequest("a", "scan", 4).status == TaskReplyStatus::WAIT && unseen.WaitBoundUs() == 4400,
		        "the wait for a node that keeps up ended the steal window of one that has not shown up, or is "
		        "still waited for by time");
		now = 5000;
		Require(unseen.OnTaskRequest("a", "scan", 4).splits.size() == 1, "the steal window did not end");

		AffinityDistributor at_once(make_uniq<ListIterator>(OwnedSplits(two, {1, 2})), two, timed(0, 0));
		Require(at_once.OnTaskRequest("a", "scan", 100).splits.size() == 1 &&
		            at_once.OnTaskRequest("b", "scan", 1).splits.size() == 1 &&
		            at_once.OnTaskRequest("a", "scan", 4).splits.size() == 1 &&
		            at_once.OnTaskRequest("a", "scan", 4).status == TaskReplyStatus::EXHAUSTED,
		        "a node that waits no time did not take the last split of another at once");

		// The service answers a request it holds when the wait is over, with nothing else changing.
		DistributorOptions real;
		real.wait_timeout_us = 30000;
		auto held = make_shared_ptr<AffinityDistributor>(make_uniq<ListIterator>(OwnedSplits(two, {1, 3})), two, real);
		Require(held->OnTaskRequest("a", "scan", 100).splits.size() == 1 &&
		            held->OnTaskRequest("b", "scan", 1).splits.size() == 1 &&
		            held->OnTaskRequest("a", "scan", 4).splits.size() == 1 &&
		            held->OnTaskRequest("a", "scan", 4).status == TaskReplyStatus::WAIT,
		        "test setup: a is not told to wait for the last split of b");
		auto service = make_shared_ptr<SplitService>(held);
		std::promise<TaskReply> answer;
		service->Request("a", "scan", 4, [&answer](TaskReply reply, const string &) { answer.set_value(reply); });
		auto answered = answer.get_future();
		bool in_time = answered.wait_for(std::chrono::seconds(5)) == std::future_status::ready &&
		               answered.get().splits.size() == 1;
		service->Stop();
		Require(in_time, "a request held for a node that keeps up was not answered when its wait was over");
		checks += 8;
	}

	// SplitService holds the requests the distributor tells to WAIT and answers them when it says something changed,
	// or when the steal window ends with nothing changed; on Stop, with EXHAUSTED.
	{
		auto answer = [](std::promise<TaskReply> &promise) {
			return [&promise](TaskReply reply, const string &) {
				promise.set_value(std::move(reply));
			};
		};
		vector<string> two {"a", "b"};
		auto changed = make_shared_ptr<AffinityDistributor>(make_uniq<ListIterator>(OwnedSplits(two, {1, 3})), two);
		Require(changed->OnTaskRequest("a", "scan", 100).splits.size() == 1 &&
		            changed->OnTaskRequest("b", "scan", 1).splits.size() == 1 &&
		            changed->OnTaskRequest("a", "scan", 4).splits.size() == 1,
		        "test setup: a did not get its own split and one of b");
		auto service = make_shared_ptr<SplitService>(changed);
		std::promise<TaskReply> held;
		service->Request("a", "scan", 4, answer(held));
		auto held_answer = held.get_future();
		bool waited =
		    held_answer.wait_for(std::chrono::milliseconds(50)) == std::future_status::timeout && service->Held() == 1;
		changed->OnTaskRequest("b", "scan", 4);
		changed->OnNodeFinished("b");
		bool answered = held_answer.wait_for(std::chrono::seconds(5)) == std::future_status::ready &&
		                held_answer.get().status == TaskReplyStatus::EXHAUSTED;
		service->Stop();
		Require(waited, "a request the distributor told to wait was answered at once");
		Require(answered, "a held request was not answered once the node it waited for ended");

		DistributorOptions windowed;
		windowed.steal_wait_us = 30000;
		auto window = make_shared_ptr<AffinityDistributor>(make_uniq<ListIterator>(MakeSplits(60)),
		                                                   vector<string> {"n1", "n2"}, windowed);
		while (window->OnTaskRequest("n1", "scan", 8).status == TaskReplyStatus::SPLITS) {
		}
		auto timed = make_shared_ptr<SplitService>(window);
		std::promise<TaskReply> stolen;
		timed->Request("n1", "scan", 1, answer(stolen));
		auto stolen_answer = stolen.get_future();
		bool in_time = stolen_answer.wait_for(std::chrono::seconds(5)) == std::future_status::ready &&
		               stolen_answer.get().status == TaskReplyStatus::SPLITS;
		timed->Stop();
		Require(in_time, "a request held for a steal window was not answered when the window ended");

		DistributorOptions forever;
		forever.steal_wait_us = 3600LL * 1000000;
		auto stuck = make_shared_ptr<AffinityDistributor>(make_uniq<ListIterator>(MakeSplits(60)),
		                                                  vector<string> {"n1", "n2"}, forever);
		while (stuck->OnTaskRequest("n1", "scan", 8).status == TaskReplyStatus::SPLITS) {
		}
		auto stopping = make_shared_ptr<SplitService>(stuck);
		std::promise<TaskReply> last;
		stopping->Request("n1", "scan", 1, answer(last));
		auto last_answer = last.get_future();
		stopping->Stop();
		Require(last_answer.wait_for(std::chrono::seconds(5)) == std::future_status::ready &&
		            last_answer.get().status == TaskReplyStatus::EXHAUSTED,
		        "a stopped service did not answer what it held");
		checks += 4;
	}

	// A request of a node that is held for one scan does not keep back what it asks of another scan.
	{
		vector<string> two {"a", "b"};
		auto probe = make_shared_ptr<AffinityDistributor>(make_uniq<ListIterator>(OwnedSplits(two, {1, 3})), two);
		Require(probe->OnTaskRequest("a", "probe", 100).splits.size() == 1 &&
		            probe->OnTaskRequest("b", "probe", 1).splits.size() == 1 &&
		            probe->OnTaskRequest("a", "probe", 4).splits.size() == 1 &&
		            probe->OnTaskRequest("a", "probe", 4).status == TaskReplyStatus::WAIT,
		        "test setup: a is not told to wait for the last split of b");
		auto build = make_shared_ptr<AffinityDistributor>(make_uniq<ListIterator>(OwnedSplits(two, {1, 1})), two);
		Require(build->OnTaskRequest("a", "build", 100).splits.size() == 1 &&
		            build->OnTaskRequest("b", "build", 100).splits.size() == 1,
		        "test setup: the nodes did not get their own splits");
		auto router = make_shared_ptr<ScanRouter>();
		router->AddShared("probe", probe);
		router->AddShared("build", build);
		auto service = make_shared_ptr<SplitService>(router);
		std::promise<TaskReply> first;
		std::promise<TaskReply> second;
		service->Request("a", "probe", 4, [&first](TaskReply reply, const string &) { first.set_value(reply); });
		auto first_answer = first.get_future();
		bool waited =
		    first_answer.wait_for(std::chrono::milliseconds(50)) == std::future_status::timeout && service->Held() == 1;
		service->Request("a", "build", 1, [&second](TaskReply reply, const string &) { second.set_value(reply); });
		auto second_answer = second.get_future();
		bool answered = second_answer.wait_for(std::chrono::seconds(2)) == std::future_status::ready;
		bool still_held = service->Held() == 1;
		service->Stop();
		Require(waited, "test setup: the request for the probe side was not held");
		Require(answered && second_answer.get().status == TaskReplyStatus::EXHAUSTED && still_held,
		        "a request was kept behind one the same node waits with for another scan");
		checks += 3;
	}

	// What is held with nothing changing is reported, once, with the queues it waits for; so is it to whoever asks.
	{
		vector<string> two {"a", "b"};
		auto probe = make_shared_ptr<AffinityDistributor>(make_uniq<ListIterator>(OwnedSplits(two, {1, 3})), two);
		Require(probe->OnTaskRequest("a", "probe", 100).splits.size() == 1 &&
		            probe->OnTaskRequest("b", "probe", 1).splits.size() == 1 &&
		            probe->OnTaskRequest("a", "probe", 4).splits.size() == 1,
		        "test setup: a did not get its own split and one of b");
		struct Reports {
			mutex lock;
			vector<string> texts;
		};
		auto reports = make_shared_ptr<Reports>();
		auto service = make_shared_ptr<SplitService>(
		    probe,
		    [reports](const string &held) {
			    lock_guard<mutex> guard(reports->lock);
			    reports->texts.push_back(held);
		    },
		    50);
		Require(service->Describe().empty(), "a service that holds nothing describes something");
		std::promise<TaskReply> held;
		service->Request("a", "probe", 4, [&held](TaskReply reply, const string &) { held.set_value(reply); });
		auto held_answer = held.get_future();
		auto reported = [&]() {
			lock_guard<mutex> guard(reports->lock);
			return reports->texts;
		};
		for (idx_t i = 0; i < 200 && reported().empty(); i++) {
			std::this_thread::sleep_for(std::chrono::milliseconds(10));
		}
		// (as long again: nothing changed, so it is not said twice)
		std::this_thread::sleep_for(std::chrono::milliseconds(150));
		auto texts = reported();
		auto described = service->Describe();
		probe->OnNodeFinished("b");
		bool answered = held_answer.wait_for(std::chrono::seconds(5)) == std::future_status::ready;
		for (idx_t i = 0; i < 200 && service->Held() > 0; i++) {
			std::this_thread::sleep_for(std::chrono::milliseconds(10));
		}
		auto after = service->Describe();
		service->Stop();
		Require(texts.size() == 1 && texts[0].find("a for probe") != string::npos &&
		            texts[0].find("queues of probe with splits: b 1 split") != string::npos,
		        "a request held with nothing changing was not reported once, with the queue it waits for");
		Require(described.find("a for probe") != string::npos, "a held request is not described");
		Require(answered && after.empty(), "a request that was answered is still described");
		checks += 3;
	}

	// A node that is lost is handed nothing more. What it was handed goes back into its queue for the others, also
	// when a request of it is still held, or is reading the iterator, at that moment.
	{
		vector<string> two {"a", "b"};
		DistributorOptions remembered;
		remembered.remember_handed = true;
		remembered.steal_wait_us = 3600LL * 1000000;
		auto take_all = [](AffinityDistributor &distributor, const string &node) {
			set<uint64_t> taken;
			while (true) {
				auto reply = distributor.OnTaskRequest(node, "scan", 100);
				if (reply.status != TaskReplyStatus::SPLITS) {
					return taken;
				}
				for (auto &split : reply.splits) {
					Require(taken.insert(split.split_id).second, "a split was handed out twice");
				}
			}
		};

		auto held =
		    make_shared_ptr<AffinityDistributor>(make_uniq<ListIterator>(OwnedSplits(two, {2, 3})), two, remembered);
		Require(held->OnTaskRequest("a", "scan", 100).splits.size() == 2, "test setup: a did not get its own splits");
		auto service = make_shared_ptr<SplitService>(held);
		std::promise<TaskReply> promise;
		service->Request("a", "scan", 4,
		                 [&promise](TaskReply reply, const string &) { promise.set_value(std::move(reply)); });
		auto answer = promise.get_future();
		bool waited =
		    answer.wait_for(std::chrono::milliseconds(50)) == std::future_status::timeout && service->Held() == 1;
		held->OnNodeLost("a");
		bool answered = answer.wait_for(std::chrono::seconds(5)) == std::future_status::ready;
		auto last = answered ? answer.get() : TaskReply();
		service->Stop();
		Require(waited, "test setup: the request of a was not held");
		Require(answered && last.status == TaskReplyStatus::EXHAUSTED && last.splits.empty(),
		        "the held request of a lost node was handed splits");
		Require(take_all(*held, "b").size() == 5, "what a lost node was handed did not reach the other node");

		auto gate = make_uniq<GateIterator>(OwnedSplits(two, {2, 3}), 0);
		auto &gate_ref = *gate;
		AffinityDistributor listing(std::move(gate), two, remembered);
		auto asking = std::async(std::launch::async, [&]() { return listing.OnTaskRequest("a", "scan", 100); });
		bool entered = gate_ref.WaitEntered();
		listing.OnNodeLost("a");
		gate_ref.Open();
		auto late = asking.get();
		Require(entered, "test setup: a did not read the iterator");
		Require(late.status == TaskReplyStatus::EXHAUSTED && late.splits.empty(),
		        "a node lost while it read the iterator was handed splits");
		Require(take_all(listing, "b").size() == 5, "the split a lost node read from the iterator was dropped");
		checks += 2;
	}

	// Splits travel to a worker encoded, and its scan reads them: what was sent comes back, no bytes are no
	// splits, and bytes that are not splits are refused, not read as none.
	{
		auto splits = MakeSplits(3);
		splits[1].record_count = 50;
		auto read = DecodeSplits(EncodeSplits(splits));
		Require(read.size() == 3 && read[0].split_id == 0 && read[2].file_path == splits[2].file_path &&
		            read[1].record_count == 50 && read[1].weight == splits[1].weight,
		        "encoded splits came back different");
		Require(DecodeSplits(string()).empty() && DecodeSplits(EncodeSplits(vector<SplitDesc>())).empty(),
		        "no splits were read as some");
		bool refused = false;
		try {
			DecodeSplits("not splits");
		} catch (std::exception &) {
			refused = true;
		}
		Require(refused, "bytes that are not splits were read");
		checks += 3;
	}

	// A scan whose stage waits for runtime filters: its iterator is made once it is released, not before, and the
	// nodes that ask before that are told to wait, then get every split; a drained scan answers that it is over.
	{
		idx_t made = 0;
		AffinityDistributor later(std::function<unique_ptr<SplitIterator>()>([&made]() -> unique_ptr<SplitIterator> {
			                          made++;
			                          return make_uniq<ListIterator>(MakeSplits(6));
		                          }),
		                          {"n1", "n2"});
		idx_t told = 0;
		later.OnChange([&told]() { told++; });
		auto early = later.OnTaskRequest("n1", "scan", 10);
		Require(early.status == TaskReplyStatus::WAIT && early.splits.empty() && made == 0,
		        "a scan that was not released handed out splits or made its iterator");
		Require(later.Progress() < 0, "a scan that was not released told how far it is");
		const auto before = told;
		later.Release();
		Require(told > before, "releasing a scan did not tell the nodes that wait");
		idx_t handed = 0;
		for (auto &node : {"n1", "n2", "n1", "n2"}) {
			auto reply = later.OnTaskRequest(node, "scan", 10);
			Require(reply.status != TaskReplyStatus::WAIT || reply.splits.empty(), "a WAIT with splits");
			handed += reply.splits.size();
		}
		Require(handed == 6 && made == 1, "a released scan did not hand out every split of one iterator");
		AffinityDistributor drained(std::function<unique_ptr<SplitIterator>()>([]() -> unique_ptr<SplitIterator> {
			                            return make_uniq<ListIterator>(MakeSplits(6));
		                            }),
		                            {"n1"});
		drained.Drain();
		Require(drained.OnTaskRequest("n1", "scan", 10).status == TaskReplyStatus::EXHAUSTED,
		        "a drained scan that was never released told a node to wait");
		checks += 5;
	}

	// Filters that come after the scan was released: what was handed out stays handed out, of the rest only what
	// the second listing has is handed out, once each, whether it waited in a queue or in the iterator.
	{
		auto splits = MakeSplits(40);
		AffinityDistributor refined(make_uniq<ListIterator>(splits), three);
		set<string> handed;
		for (idx_t i = 0; i < 3; i++) {
			for (auto &split : refined.OnTaskRequest("n1", "scan", 2).splits) {
				Require(handed.insert(split.file_path).second, "a split was handed out twice before refining");
			}
		}
		Require(!handed.empty() && handed.size() < 40, "test setup: nothing or everything was handed out");
		// the second listing keeps every third file, under other split ids
		vector<SplitDesc> kept;
		set<string> kept_files;
		for (idx_t i = 0; i < splits.size(); i += 3) {
			auto split = splits[i];
			split.split_id += 1000;
			kept.push_back(split);
			kept_files.insert(split.file_path);
		}
		idx_t expected_pruned = 0;
		for (auto &split : splits) {
			if (!handed.count(split.file_path) && !kept_files.count(split.file_path)) {
				expected_pruned++;
			}
		}
		idx_t told = 0;
		refined.OnChange([&told]() { told++; });
		auto pruned = refined.Refine([&kept]() -> unique_ptr<SplitIterator> { return make_uniq<ListIterator>(kept); });
		Require(pruned == expected_pruned, "refining did not count what it no longer hands out");
		Require(told > 0, "refining did not tell the nodes that wait");
		set<string> after;
		set<string> finished;
		while (finished.size() < three.size()) {
			for (auto &node : three) {
				if (finished.count(node)) {
					continue;
				}
				auto reply = refined.OnTaskRequest(node, "scan", 3);
				if (reply.status == TaskReplyStatus::EXHAUSTED) {
					finished.insert(node);
				}
				for (auto &split : reply.splits) {
					Require(!handed.count(split.file_path) && after.insert(split.file_path).second,
					        "a split was handed out again after refining");
					Require(kept_files.count(split.file_path) > 0,
					        "a split the refined listing left out was handed out");
				}
			}
		}
		for (auto &file : kept_files) {
			Require(handed.count(file) || after.count(file), "a split the refined listing kept was lost");
		}
		// a listing without splits: nothing more is handed out, and the nodes are told so
		AffinityDistributor emptied(make_uniq<ListIterator>(MakeSplits(20)), three);
		idx_t first = emptied.OnTaskRequest("n2", "scan", 2).splits.size();
		auto none =
		    emptied.Refine([]() -> unique_ptr<SplitIterator> { return make_uniq<ListIterator>(vector<SplitDesc>()); });
		Require(none == 20 - first, "a listing without splits did not leave out every split not handed out");
		for (auto &node : three) {
			Require(emptied.OnTaskRequest(node, "scan", 5).status == TaskReplyStatus::EXHAUSTED,
			        "a node was handed a split after a listing without splits");
		}
		// once the iterator is let go, nothing is listed again
		AffinityDistributor ended(make_uniq<ListIterator>(MakeSplits(5)), three);
		ended.ReleaseIterator();
		bool listed = false;
		Require(ended.Refine([&listed]() -> unique_ptr<SplitIterator> {
			listed = true;
			return make_uniq<ListIterator>(vector<SplitDesc>());
		}) == 0 && !listed,
		        "a scan whose iterator was let go listed its splits again");
		checks += 6;
	}

	return "ok: " + std::to_string(checks) + " scheduler checks";
}

} // namespace skein
