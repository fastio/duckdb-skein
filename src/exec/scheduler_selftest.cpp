#include "skein/exec/scheduler.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/set.hpp"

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

//! Lets the nodes ask in turn, `count` splits at a time, until every one is told there is nothing left. Returns
//! which node got which split.
map<uint64_t, string> RunToEnd(AffinityDistributor &distributor, const vector<string> &askers, idx_t count) {
	map<uint64_t, string> taken;
	set<string> finished;
	while (finished.size() < askers.size()) {
		for (auto &node : askers) {
			if (finished.count(node)) {
				continue;
			}
			auto reply = distributor.OnTaskRequest(node, "scan", count);
			Require(reply.status != TaskReplyStatus::WAIT, "unexpected WAIT");
			if (reply.status == TaskReplyStatus::EXHAUSTED) {
				finished.insert(node);
				continue;
			}
			for (auto &split : reply.splits) {
				Require(taken.emplace(split.split_id, node).second, "a split was handed out twice");
			}
		}
	}
	return taken;
}

} // namespace

string RunSchedulerSelftest() {
	idx_t checks = 0;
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

	// The steal window: the queue of a node that has not shown up is safe until the window is over, a node that
	// shows up or reports busy can be stolen from at once.
	{
		int64_t now = 0;
		DistributorOptions options;
		options.steal_wait_us = 1000;
		options.clock = [&]() { return now; };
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

		AffinityDistributor busy(make_uniq<ListIterator>(MakeSplits(60)), {"n1", "n2"}, options);
		Require(drain_own(busy) == TaskReplyStatus::WAIT, "stole inside the window");
		busy.OnNodeBusy("n2");
		Require(busy.OnTaskRequest("n1", "scan", 1).status == TaskReplyStatus::SPLITS,
		        "cannot steal from a busy node");
		checks += 3;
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
		Require(distributor.OnTaskRequest("n1", "scan", 3).status == TaskReplyStatus::EXHAUSTED,
		        "splits after Drain");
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

	// Progress: unknown before anything is listed, then the rows of the splits the nodes are through with over
	// those of all splits; what a node was handed last counts as being read.
	{
		auto splits = MakeSplits(10);
		for (auto &split : splits) {
			split.record_count = 50;
		}
		DistributorOptions options;
		options.affinity = false;
		AffinityDistributor distributor(make_uniq<ListIterator>(std::move(splits)), {"n1", "n2"}, options);
		Require(distributor.Progress() < 0, "progress before any split is listed");
		distributor.OnTaskRequest("n1", "scan", 4);
		Require(distributor.Progress() == 0, "progress while the first splits are read");
		distributor.OnTaskRequest("n2", "scan", 4);
		distributor.OnTaskRequest("n1", "scan", 2);
		// n1 is through with 4 splits; all 10 are listed only once the iterator has ended
		Require(distributor.OnTaskRequest("n1", "scan", 1).status == TaskReplyStatus::EXHAUSTED, "not exhausted");
		Require(distributor.Progress() == 0.4, "progress after a node came back for more");
		checks += 3;
	}

	return "ok: " + std::to_string(checks) + " scheduler checks";
}

} // namespace skein
