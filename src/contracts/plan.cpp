// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/contracts/plan.hpp"

namespace skein {

using namespace duckdb;

optional_ptr<const StageScan> DistributedScan::FirstScan() const {
	// (every stage reads only stages before it: from the last one down, a stage knows whether its readers' rows
	// are broadcast before its own inputs are looked at. A stage that writes several exchanges is bound only when
	// every one of them is.)
	vector<bool> broadcast_bound(stages.size(), false);
	for (idx_t s = stages.size(); s-- > 0;) {
		bool bound = !stages[s].outputs.empty();
		for (auto output : stages[s].outputs) {
			auto &exchange = exchanges[output];
			bound =
			    bound &&
			    (exchange.kind == ExchangeKind::BROADCAST ||
			     (exchange.consumer != INITIATOR_STAGE && exchange.consumer > s && broadcast_bound[exchange.consumer]));
		}
		broadcast_bound[s] = bound;
	}
	optional_ptr<const StageScan> broadcast;
	for (idx_t s = 0; s < stages.size(); s++) {
		auto &stage = stages[s];
		if (stage.scan && !broadcast_bound[s]) {
			return stage.scan.get();
		}
		if (stage.scan && !broadcast) {
			broadcast = stage.scan.get();
		}
	}
	return broadcast;
}

idx_t AddExchange(DistributedScan &scan, idx_t producer, idx_t consumer, ExchangeKind kind, vector<idx_t> keys,
                  vector<string> key_names, idx_t max_bytes) {
	D_ASSERT(producer < scan.stages.size());
	D_ASSERT(key_names.size() == keys.size());
	PlanExchange exchange;
	exchange.producer = producer;
	exchange.consumer = consumer;
	exchange.kind = kind;
	exchange.keys = std::move(keys);
	exchange.key_names = std::move(key_names);
	exchange.max_bytes = max_bytes;
	const idx_t index = scan.exchanges.size();
	scan.exchanges.push_back(std::move(exchange));
	scan.stages[producer].outputs.push_back(index);
	return index;
}

idx_t AddStage(DistributedScan &scan, PlanStage stage) {
	const idx_t index = scan.stages.size();
	for (auto input : stage.inputs) {
		D_ASSERT(input < scan.exchanges.size() && scan.exchanges[input].producer < index);
		auto &exchange = scan.exchanges[input];
		exchange.consumer = index;
		if (stage.single && (exchange.kind == ExchangeKind::HASH || exchange.kind == ExchangeKind::FORWARD ||
		                     exchange.kind == ExchangeKind::ROUND_ROBIN)) {
			exchange.kind = ExchangeKind::GATHER;
			exchange.keys.clear();
			exchange.key_names.clear();
		}
	}
	scan.stages.push_back(std::move(stage));
	return index;
}

} // namespace skein
