// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// Runtime filters between the stages of a distributed scan
//
// DuckDB's optimizer links a join to the scans of its probe side it can filter (JoinFilterPushdownOptimizer). Once
// the plan is cut, such a scan may run in another stage than the join, and the rows of the join's build side reach
// the join through an exchange. The stage that writes that exchange then has what the filter needs once all its
// tasks have produced their rows, and the stage of the scan can wait for that before it runs. It waits only when
// the build side is small enough for the filter to be likely to pay off, and when the stage that writes the
// exchange can produce its rows while it waits: the stage that reads the exchange is not the waiting one, and does
// not wait for it in turn. A waiting stage takes in all of a BROADCAST it reads before it runs, so that one may be
// its own. The other exchanges the stage may write do not matter: what their readers do not take yet is kept for
// them, and the stage tells the filters before it delivers that.
//
// The build side may also be the distinct keys of what the exchange brings (an IN or EXISTS sub-query), which make
// the same filter. A side every worker reads in full in the join's stage reaches it through no exchange: when the
// scan the join filters is in another stage, PlaceStage makes that side a stage of its own whose rows are broadcast
// (MayBroadcastForFilters), and the scan's stage waits for it as for any other.
//===----------------------------------------------------------------------===//
#include "skein/planner/cutter.hpp"

#include "skein/errors.hpp"
#include "skein/exec/bloom.hpp"
#include "skein/exec/exchange.hpp"
#include "skein/settings.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_distinct.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"

#include <algorithm>

namespace skein {

using namespace duckdb;

namespace {

void CollectFilteringJoins(LogicalOperator &op, duckdb::unordered_set<const LogicalOperator *> &seen,
                           vector<reference<LogicalComparisonJoin>> &result) {
	if (!seen.insert(&op).second) {
		return;
	}
	if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		auto &join = op.Cast<LogicalComparisonJoin>();
		if (join.filter_pushdown && !join.filter_pushdown->probe_info.empty() && join.children.size() == 2) {
			result.push_back(join);
		}
	}
	for (auto &child : op.children) {
		if (child) {
			CollectFilteringJoins(*child, seen, result);
		}
	}
}

//! Whether `binding` is a column `op` returns
bool Returns(LogicalOperator &op, const ColumnBinding &binding) {
	auto bindings = op.GetColumnBindings();
	return std::find(bindings.begin(), bindings.end(), binding) != bindings.end();
}

//! The exchange that the column `binding` of `op` comes from, and the column of the output of the stage that writes
//! it, when `op` returns the rows of that exchange up to duplicates and order: down through projections of columns,
//! aggregates of groups only, DISTINCT and ORDER BY to the skein_exchange_scan that reads it. A filter made of the
//! exchange then is the one a join with `op` as its side makes, as when the side reads the exchange itself (an IN or
//! EXISTS sub-query is such a side: the distinct keys of what it reads). False otherwise: an operator that drops
//! rows would leave the exchange with more keys than the join, and one that computes values (an aggregate, a window)
//! makes another relation, whose keys a filter seldom pays waiting for.
bool TraceExchangeColumn(LogicalOperator &op, ColumnBinding binding, idx_t &exchange, idx_t &column) {
	reference<LogicalOperator> current = op;
	while (true) {
		auto &node = current.get();
		if (!Returns(node, binding)) {
			return false;
		}
		switch (node.type) {
		case LogicalOperatorType::LOGICAL_GET: {
			auto &get = node.Cast<LogicalGet>();
			auto read = ExchangeScanExchange(get);
			if (!read.IsValid()) {
				return false;
			}
			auto &ids = get.GetColumnIds();
			auto bindings = get.GetColumnBindings();
			if (bindings.size() != ids.size()) {
				return false;
			}
			for (idx_t i = 0; i < bindings.size(); i++) {
				if (bindings[i] == binding) {
					exchange = read.GetIndex();
					column = ids[i].GetPrimaryIndex();
					return true;
				}
			}
			return false;
		}
		case LogicalOperatorType::LOGICAL_PROJECTION: {
			auto &projection = node.Cast<LogicalProjection>();
			if (binding.table_index != projection.table_index ||
			    binding.column_index >= projection.expressions.size()) {
				return false;
			}
			auto &expr = *projection.expressions[binding.column_index];
			if (expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
				return false;
			}
			binding = expr.Cast<BoundColumnRefExpression>().Binding();
			current = *node.children[0];
			break;
		}
		case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
			auto &aggr = node.Cast<LogicalAggregate>();
			// (of several grouping sets, one without the group has NULL in its place)
			if (binding.table_index != aggr.group_index || binding.column_index >= aggr.groups.size() ||
			    !aggr.expressions.empty() || aggr.grouping_sets.size() > 1 || !aggr.grouping_functions.empty()) {
				return false;
			}
			auto &group = *aggr.groups[binding.column_index];
			if (group.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
				return false;
			}
			binding = group.Cast<BoundColumnRefExpression>().Binding();
			current = *node.children[0];
			break;
		}
		case LogicalOperatorType::LOGICAL_DISTINCT:
			// (DISTINCT ON keeps one row of those with equal targets: the other columns may lose values)
			if (node.Cast<LogicalDistinct>().distinct_type != DistinctType::DISTINCT) {
				return false;
			}
			current = *node.children[0];
			break;
		case LogicalOperatorType::LOGICAL_ORDER_BY:
			current = *node.children[0];
			break;
		default:
			return false;
		}
	}
}

void AddWithInputs(const DistributedScan &scan, idx_t stage, duckdb::set<idx_t> &result) {
	if (stage >= scan.stages.size() || !result.insert(stage).second) {
		return;
	}
	for (auto input : scan.stages[stage].inputs) {
		AddWithInputs(scan, scan.exchanges[input].producer, result);
	}
}

//! The stages whose rows reach `op` through exchanges, directly or through the stages between
void ReadStages(LogicalOperator &op, const DistributedScan &scan, duckdb::set<idx_t> &result) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto exchange = ExchangeScanExchange(op.Cast<LogicalGet>());
		if (exchange.IsValid() && exchange.GetIndex() < scan.exchanges.size()) {
			AddWithInputs(scan, scan.exchanges[exchange.GetIndex()].producer, result);
		}
	}
	for (auto &child : op.children) {
		if (child) {
			ReadStages(*child, scan, result);
		}
	}
}

bool Contains(const LogicalOperator &op, const LogicalOperator &target) {
	if (&op == &target) {
		return true;
	}
	for (auto &child : op.children) {
		if (child && Contains(*child, target)) {
			return true;
		}
	}
	return false;
}

//! A scan DuckDB linked runtime filters to, as the stage that runs it has it
struct Target {
	idx_t stage;
	//! Its table index, and the columns it reads: what a link to it refers to (the scan of a stage keeps both of
	//! the scan it stands for)
	TableIndex table_index;
	reference<const vector<ColumnIndex>> column_ids;
	//! What stands in for it in the plan; null when it is in the plan of another stage than the join's
	optional_ptr<LogicalOperator> scan;
};

//! The condition of `join` that `column`, a link of it to a scan, filters by: an equality whose right side, the key
//! of the build side, is a column of the type the scan stores; null otherwise
optional_ptr<const JoinCondition> FilterCondition(const LogicalComparisonJoin &join,
                                                  const JoinFilterPushdownColumn &column) {
	auto &pushdown = *join.filter_pushdown;
	if (column.join_filter_idx >= pushdown.join_condition.size() || !column.runtime_filter_casts.empty()) {
		return nullptr;
	}
	auto condition_index = pushdown.join_condition[column.join_filter_idx];
	if (condition_index >= join.conditions.size()) {
		return nullptr;
	}
	auto &condition = join.conditions[condition_index];
	if (!condition.IsComparison() || condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL) {
		return nullptr;
	}
	auto &key = condition.GetRHS();
	if (key.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF || key.GetReturnType() != column.storage_type) {
		return nullptr;
	}
	return &condition;
}

using Targets = duckdb::unordered_map<const DynamicTableFilterSet *, Target>;

struct Candidate {
	RuntimeFilterSpec spec;
	//! The join's link to the scan
	const JoinFilterPushdownFilter *probe = nullptr;
	//! The join's side, by the optimizer's estimate
	optional_idx build_rows;
	//! The probe side's keys, as the statement has them
	vector<string> keys;
};

//! Who waits for whom while the stages run
class Waits {
public:
	explicit Waits(const DistributedScan &scan_p) : scan(scan_p), builders(scan_p.stages.size()) {
	}

	//! `stage` waits for the stage that writes exchange `exchange` to have produced its rows. False, and nothing
	//! changed, when that could hold up the builder itself or one that waits for it: then nobody would end before
	//! the wait is given up.
	bool Add(idx_t stage, idx_t exchange) {
		builders[stage].push_back(exchange);
		for (idx_t s = 0; s < builders.size(); s++) {
			for (auto e : builders[s]) {
				if (!Holds(s, e)) {
					builders[stage].pop_back();
					return false;
				}
			}
		}
		return true;
	}

	//! `stage` waits for the builder of `exchange` already: a wait that held in the scan it was assigned in
	void Keep(idx_t stage, idx_t exchange) {
		builders[stage].push_back(exchange);
	}

private:
	//! The wait of `stage` for the builder of `exchange` cannot keep the builder from producing its rows: it reads
	//! none of what `stage` returns and waits for nothing that does, and the stage that reads `exchange` neither is
	//! `stage` nor waits for it. A BROADCAST to `stage` is taken in whole while it waits (ReceiveQueue::HoldUpTo).
	//!
	//! The builder's other readers do not matter: a stage that writes several exchanges keeps what one of them
	//! holds back while another takes it (MultiCastOutput), and tells the filters once it has produced its rows,
	//! before it delivers what it kept (ExchangeRun::StageTask).
	bool Holds(idx_t stage, idx_t exchange) {
		auto &sent = scan.exchanges[exchange];
		const auto builder = sent.producer;
		if (sent.consumer >= scan.stages.size()) {
			return false;
		}
		duckdb::set<idx_t> visited;
		if (EndNeeds(builder, stage, visited)) {
			return false;
		}
		if (sent.consumer == stage) {
			return sent.kind == ExchangeKind::BROADCAST && sent.max_bytes > 0;
		}
		visited.clear();
		return !StartNeeds(sent.consumer, stage, visited);
	}

	//! Whether `stage` cannot end before `target` started
	bool EndNeeds(idx_t stage, idx_t target, duckdb::set<idx_t> &visited) {
		if (stage == target) {
			return true;
		}
		if (!visited.insert(stage).second) {
			return false;
		}
		for (auto input : scan.stages[stage].inputs) {
			if (EndNeeds(scan.exchanges[input].producer, target, visited)) {
				return true;
			}
		}
		return StartNeeds(stage, target, visited);
	}

	//! Whether `stage` cannot start before `target` started
	bool StartNeeds(idx_t stage, idx_t target, duckdb::set<idx_t> &visited) {
		for (auto exchange : builders[stage]) {
			if (EndNeeds(scan.exchanges[exchange].producer, target, visited)) {
				return true;
			}
		}
		return false;
	}

	const DistributedScan &scan;
	//! Per stage: the exchanges whose builders it waits for
	vector<vector<idx_t>> builders;
};

idx_t MaxBuildRows(ClientContext &context) {
	return UBigIntSetting(context, "skein_runtime_filter_max_build_rows", DEFAULT_RUNTIME_FILTER_MAX_BUILD_ROWS);
}

//! skein_runtime_filter_bloom_max_bytes, as a size a bloom filter can have: 0 when it is below the smallest
idx_t MaxBloomBytes(ClientContext &context) {
	auto bytes =
	    UBigIntSetting(context, "skein_runtime_filter_bloom_max_bytes", DEFAULT_RUNTIME_FILTER_BLOOM_MAX_BYTES);
	return bytes < SkeinBloom::MIN_BYTES ? 0 : MinValue<idx_t>(PreviousPowerOfTwo(bytes), SkeinBloom::MAX_BYTES);
}

//! Sets the size of the bloom filter of each key of `spec`, whose build side has `build_rows` rows by the
//! estimate: SkeinBloom::BITS_PER_KEY a row or more, the rows standing for the keys, of which no estimate is at hand
//! here; `max_bytes` without an estimate. One that would be larger than `max_bytes` is not collected, and the spec
//! says why. What the tasks collect is given up by how full it is (SkeinBloom::TooFull), not by its rows.
void SetBloomBytes(RuntimeFilterSpec &spec, const optional_idx &build_rows, idx_t max_bytes) {
	spec.bloom_bytes = 0;
	spec.bloom_over_limit = false;
	if (max_bytes == 0) {
		return;
	}
	if (!build_rows.IsValid()) {
		spec.bloom_bytes = max_bytes;
		return;
	}
	const auto rows = build_rows.GetIndex();
	// (more rows than bytes is over the limit at any BITS_PER_KEY above 8; below MAX_BYTES rows, the product does
	// not overflow)
	static_assert(SkeinBloom::BITS_PER_KEY > 8, "a bloom filter of a byte a row would be over the limit");
	if (rows >= max_bytes) {
		spec.bloom_over_limit = true;
		return;
	}
	auto wanted = MaxValue<idx_t>(NextPowerOfTwo(rows * SkeinBloom::BITS_PER_KEY / 8 + 1), SkeinBloom::MIN_BYTES);
	if (wanted > max_bytes) {
		spec.bloom_over_limit = true;
		return;
	}
	spec.bloom_bytes = wanted;
}

//! The scans of the stages, by the set of runtime filters DuckDB linked each to; the scans the stages run now stand
//! in for them
Targets FindTargets(const DistributedScan &scan, StageBuild &build) {
	Targets targets;
	for (auto &swapped : build.swapped) {
		if (!swapped.original || swapped.original->type != LogicalOperatorType::LOGICAL_GET || !swapped.slot.get()) {
			continue;
		}
		auto &get = swapped.original->Cast<LogicalGet>();
		if (!get.dynamic_filters) {
			continue;
		}
		for (idx_t s = 0; s < scan.stages.size(); s++) {
			auto &stage_scan = scan.stages[s].scan;
			if (stage_scan && stage_scan->scan_table_index == get.table_index.index) {
				targets.emplace(get.dynamic_filters.get(),
				                Target {s, get.table_index, get.GetColumnIds(), swapped.slot.get().get()});
			}
		}
	}
	return targets;
}

//! The joins of the stages that DuckDB linked to scans they filter
vector<reference<LogicalComparisonJoin>> FilteringJoins(StageBuild &build, LogicalOperator &last) {
	vector<reference<LogicalComparisonJoin>> joins;
	duckdb::unordered_set<const LogicalOperator *> seen;
	CollectFilteringJoins(last, seen, joins);
	for (auto &kept : build.taken) {
		if (*kept) {
			CollectFilteringJoins(**kept, seen, joins);
		}
	}
	return joins;
}

vector<Candidate> FindCandidates(const DistributedScan &scan, const Targets &targets,
                                 const vector<reference<LogicalComparisonJoin>> &joins) {
	vector<Candidate> result;
	for (auto &entry : joins) {
		auto &join = entry.get();
		// (what DuckDB found below the probe side is there still, in a stage the probe side reads)
		duckdb::set<idx_t> probe_stages;
		ReadStages(*join.children[0], scan, probe_stages);
		auto &pushdown = *join.filter_pushdown;
		for (auto &probe : pushdown.probe_info) {
			auto target = targets.find(probe.dynamic_filters.get());
			if (target == targets.end()) {
				continue;
			}
			const auto stage = target->second.stage;
			const auto table_index = target->second.table_index;
			auto &column_ids = target->second.column_ids.get();
			// The build side may be the rows of an exchange as they are, or their distinct keys (TraceExchangeColumn)
			Candidate candidate;
			for (auto &column : probe.columns) {
				if (column.probe_column_index.table_index != table_index ||
				    column.probe_column_index.column_index.GetIndex() >= column_ids.size()) {
					continue;
				}
				auto filtered = FilterCondition(join, column);
				if (!filtered) {
					continue;
				}
				auto &condition = *filtered;
				auto &key = condition.GetRHS();
				idx_t exchange = 0;
				idx_t exchange_column = 0;
				if (!TraceExchangeColumn(*join.children[1], key.Cast<BoundColumnRefExpression>().Binding(), exchange,
				                         exchange_column) ||
				    exchange >= scan.exchanges.size()) {
					continue;
				}
				auto &build_exchange = scan.exchanges[exchange];
				const auto builder = build_exchange.producer;
				if (builder >= scan.stages.size() || exchange_column >= scan.stages[builder].output_types.size() ||
				    scan.stages[builder].output_types[exchange_column] != key.GetReturnType()) {
					continue;
				}
				// (or it runs in the join's own stage, which then takes in all of a BROADCAST build side first)
				const bool own_stage = build_exchange.kind == ExchangeKind::BROADCAST && target->second.scan &&
				                       Contains(*join.children[0], *target->second.scan);
				if (stage == builder || (!probe_stages.count(stage) && !own_stage)) {
					continue;
				}
				if (!candidate.probe) {
					candidate.probe = &probe;
					candidate.spec.exchange = exchange;
					candidate.spec.stage = stage;
					candidate.spec.scan_table_index = table_index.index;
				} else if (candidate.spec.exchange != exchange) {
					continue;
				}
				candidate.spec.columns.push_back(exchange_column);
				candidate.spec.scan_columns.push_back(column_ids[column.probe_column_index.column_index.GetIndex()]);
				candidate.spec.scan_positions.push_back(column.probe_column_index.column_index.GetIndex());
				candidate.keys.push_back(condition.GetLHS().ToString());
			}
			if (!candidate.probe) {
				continue;
			}
			candidate.build_rows = EstimatedRows(*join.children[1]);
			result.push_back(std::move(candidate));
		}
	}
	return result;
}

//! The first LogicalGet of `op` with table index `table_index`
optional_ptr<LogicalGet> FindScan(LogicalOperator &op, idx_t table_index) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = op.Cast<LogicalGet>();
		if (get.table_index.index == table_index) {
			return &get;
		}
	}
	for (auto &child : op.children) {
		auto found = child ? FindScan(*child, table_index) : nullptr;
		if (found) {
			return found;
		}
	}
	return nullptr;
}

//! Adds to `trial` the joins of `joins` whose filters reach every distributed scan they filter: the scan is in the
//! join's own plan, where the workers link the join to it (the scan of the join's stage, or one each of its tasks
//! reads in full), or the candidate for it is in `waited`
void AddKeptJoins(FilterTrial &trial, const vector<reference<LogicalComparisonJoin>> &joins,
                  const duckdb::unordered_set<const JoinFilterPushdownFilter *> &waited) {
	for (auto &entry : joins) {
		auto &join = entry.get();
		auto tag = trial.joins.find(join.filter_pushdown.get());
		if (tag == trial.joins.end()) {
			continue;
		}
		bool kept = true;
		for (auto &probe : join.filter_pushdown->probe_info) {
			if (!probe.dynamic_filters || !trial.scan_filters.count(probe.dynamic_filters.get())) {
				continue;
			}
			if (waited.count(&probe)) {
				continue;
			}
			// (a scan in a stage plan keeps the table index of the scan it stands for)
			if (probe.columns.empty() ||
			    !FindScan(*join.children[0], probe.columns[0].probe_column_index.table_index.index)) {
				kept = false;
				break;
			}
		}
		if (kept) {
			trial.kept.insert(tag->second);
		} else {
			trial.lost.insert(tag->second);
		}
	}
}

//! Gives `scan` the filters of `candidates` behind those it has, and has a stage wait for one where that holds
//! (Waits); `waited` gets the links of those it waits for. Says in `notes` which stages wait.
void AddFilters(ClientContext &context, DistributedScan &scan, vector<Candidate> &candidates,
                duckdb::unordered_set<const JoinFilterPushdownFilter *> &waited, vector<CutNote> &notes) {
	const auto max_build_rows = MaxBuildRows(context);
	const auto max_bloom_bytes = MaxBloomBytes(context);
	Waits waits(scan);
	for (idx_t s = 0; s < scan.stages.size(); s++) {
		for (auto f : scan.stages[s].start_after) {
			waits.Keep(s, scan.filters[f].exchange);
		}
	}
	duckdb::map<idx_t, vector<string>> waiting;
	for (auto &candidate : candidates) {
		const idx_t f = scan.filters.size();
		candidate.spec.id = f;
		SetBloomBytes(candidate.spec, candidate.build_rows, max_bloom_bytes);
		const auto stage = candidate.spec.stage;
		const auto builder = scan.exchanges[candidate.spec.exchange].producer;
		const bool small = max_build_rows == 0 ||
		                   (candidate.build_rows.IsValid() && candidate.build_rows.GetIndex() <= max_build_rows);
		if (small && waits.Add(stage, candidate.spec.exchange)) {
			scan.stages[stage].start_after.push_back(f);
			waited.insert(candidate.probe);
			waiting[stage].push_back(
			    StringUtil::Format("stage %llu on %s", builder, StringUtil::Join(candidate.keys, ", ")));
		}
		scan.filters.push_back(std::move(candidate.spec));
	}
	for (auto &entry : waiting) {
		auto &stage = scan.stages[entry.first];
		CutNote note;
		note.kind = "stage-start-after";
		note.detail = StringUtil::Format("%s stage %llu: after the runtime filters of %s", stage.scan->scan_id,
		                                 entry.first, StringUtil::Join(entry.second, "; "));
		notes.push_back(std::move(note));
	}
}

//! Of `join`, the columns of its build side its links to scans filter by equality: what a filter collected from
//! that side, were it read through an exchange as it is, would be made of (FindCandidates)
bool HasFilterKey(LogicalComparisonJoin &join) {
	const auto build_bindings = join.children[1]->GetColumnBindings();
	for (auto &probe : join.filter_pushdown->probe_info) {
		if (!probe.dynamic_filters) {
			continue;
		}
		for (auto &column : probe.columns) {
			auto condition = FilterCondition(join, column);
			if (!condition) {
				continue;
			}
			auto &binding = condition->GetRHS().Cast<BoundColumnRefExpression>().Binding();
			if (std::find(build_bindings.begin(), build_bindings.end(), binding) != build_bindings.end()) {
				return true;
			}
		}
	}
	return false;
}

} // namespace

bool Cutter::MayBroadcastForFilters(LogicalOperator &op, idx_t side, StageBuild &build) {
	if (!build.scan.join_filters || side != 1 || op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
	    op.children.size() != 2) {
		return false;
	}
	auto &join = op.Cast<LogicalComparisonJoin>();
	// (a side without a filter has every key of its table: the filter would keep the rows of the scan)
	if (!join.filter_pushdown || join.filter_pushdown->probe_info.empty() ||
	    !join.filter_pushdown->build_side_has_filter) {
		return false;
	}
	// (a join BroadcastIntoUnion put in place of another has no filters once it is cut for real)
	if (filter_trial && filter_trial->copies.count(join.filter_pushdown.get())) {
		return false;
	}
	if (!HasFilterKey(join)) {
		return false;
	}
	const auto max_build_rows = MaxBuildRows(context);
	if (max_build_rows > 0) {
		auto rows = EstimatedRows(*join.children[1]);
		if (!rows.IsValid() || rows.GetIndex() > max_build_rows) {
			return false;
		}
	}
	return FitsBroadcastExchange(*join.children[1]);
}

bool Cutter::FiltersStagedScan(LogicalComparisonJoin &join, StageBuild &build) {
	if (!join.filter_pushdown) {
		return false;
	}
	for (auto &probe : join.filter_pushdown->probe_info) {
		if (!probe.dynamic_filters || probe.columns.empty()) {
			continue;
		}
		const auto table_index = probe.columns[0].probe_column_index.table_index.index;
		for (auto &stage : build.scan.stages) {
			if (stage.scan && stage.scan->scan_table_index == table_index) {
				return true;
			}
		}
	}
	return false;
}

void Cutter::AssignRuntimeFilters(DistributedScan &scan, StageBuild &build, LogicalOperator &last) {
	scan.filters.clear();
	for (auto &stage : scan.stages) {
		stage.start_after.clear();
	}
	if (!scan.join_filters || !scan.Exchanges()) {
		return;
	}
	Targets targets;
	vector<reference<LogicalComparisonJoin>> joins;
	vector<Candidate> candidates;
	try {
		targets = FindTargets(scan, build);
		// (all of them: those that filter only the scans of their own plans keep their filters too)
		joins = FilteringJoins(build, last);
		if (!targets.empty()) {
			vector<reference<LogicalComparisonJoin>> waiting_joins;
			for (auto &join : joins) {
				if (!filter_trial || !filter_trial->copies.count(join.get().filter_pushdown.get())) {
					waiting_joins.push_back(join);
				}
			}
			candidates = FindCandidates(scan, targets, waiting_joins);
		}
	} catch (std::exception &ex) {
		RethrowIfFatal(ex);
		LogSwallowed(context, "finding the runtime filters of a stage graph", ex);
		// (an optimization: without it the stages run as they did)
		return;
	}
	duckdb::unordered_set<const JoinFilterPushdownFilter *> waited;
	AddFilters(context, scan, candidates, waited, notes);
	if (filter_trial) {
		AddKeptJoins(*filter_trial, joins, waited);
	}
}

void Cutter::AssignRuntimeFilters(DistributedScan &scan, LogicalComparisonJoin &join, LogicalOperator &join_plan,
                                  idx_t join_stage) {
	if (!scan.join_filters || !scan.Exchanges() || !join.filter_pushdown) {
		return;
	}
	Targets targets;
	vector<reference<LogicalComparisonJoin>> joins {join};
	vector<Candidate> candidates;
	try {
		for (auto &probe : join.filter_pushdown->probe_info) {
			if (!probe.dynamic_filters || probe.columns.empty()) {
				continue;
			}
			const auto table_index = probe.columns[0].probe_column_index.table_index.index;
			for (idx_t s = 0; s < scan.stages.size(); s++) {
				auto &stage_scan = scan.stages[s].scan;
				if (!stage_scan || stage_scan->scan_table_index != table_index) {
					continue;
				}
				if (s == join_stage) {
					auto get = FindScan(join_plan, table_index);
					if (get) {
						targets.emplace(probe.dynamic_filters.get(),
						                Target {s, get->table_index, get->GetColumnIds(), get.get()});
					}
				} else {
					// (what the scan of another stage reads is known without its plan, StageScan::column_ids)
					targets.emplace(probe.dynamic_filters.get(),
					                Target {s, TableIndex(table_index), stage_scan->column_ids, nullptr});
				}
				break;
			}
		}
		if (!targets.empty() && (!filter_trial || !filter_trial->copies.count(join.filter_pushdown.get()))) {
			candidates = FindCandidates(scan, targets, joins);
		}
	} catch (std::exception &ex) {
		RethrowIfFatal(ex);
		LogSwallowed(context, "finding the runtime filters of a stage graph", ex);
		// (an optimization: without it the stages run as they would)
		return;
	}
	duckdb::unordered_set<const JoinFilterPushdownFilter *> waited;
	AddFilters(context, scan, candidates, waited, notes);
	if (filter_trial) {
		AddKeptJoins(*filter_trial, joins, waited);
	}
}

} // namespace skein
