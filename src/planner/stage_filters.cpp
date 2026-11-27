//===----------------------------------------------------------------------===//
// Runtime filters between the stages of a distributed scan
//
// DuckDB's optimizer links a join to the scans of its probe side it can filter (JoinFilterPushdownOptimizer). Once
// the plan is cut, such a scan may run in another stage than the join, and the rows of the join's build side reach
// the join through an exchange. The stage that writes that exchange then has what the filter needs once all its
// tasks have written their rows, and the stage of the scan can wait for that before it runs. It waits only when
// the build side is small enough for the filter to be likely to pay off, and when the stage that writes the
// exchange can end while it waits: the stage that reads the exchange is not the waiting one, and does not wait for
// it in turn. A waiting stage takes in all of a BROADCAST it reads before it runs, so that one may be its own.
//===----------------------------------------------------------------------===//
#include "skein/planner/cutter.hpp"

#include "skein/exec/exchange.hpp"
#include "skein/planner/plan_codec.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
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

//! Of a side of a join that is what an exchange brings, as it is or through a projection: the exchange it reads,
//! and per column of the side the column of the output of the stage that writes it (invalid for a computed column)
bool ReadsExchange(LogicalOperator &side, idx_t &exchange, vector<optional_idx> &columns) {
	reference<LogicalOperator> op = side;
	optional_ptr<LogicalProjection> projection;
	if (op.get().type == LogicalOperatorType::LOGICAL_PROJECTION && op.get().children.size() == 1) {
		projection = &op.get().Cast<LogicalProjection>();
		op = *op.get().children[0];
	}
	if (op.get().type != LogicalOperatorType::LOGICAL_GET) {
		return false;
	}
	auto &get = op.get().Cast<LogicalGet>();
	auto read = ExchangeScanExchange(get);
	if (!read.IsValid()) {
		return false;
	}
	exchange = read.GetIndex();
	auto &ids = get.GetColumnIds();
	auto bindings = get.GetColumnBindings();
	if (bindings.size() != ids.size()) {
		return false;
	}
	columns.clear();
	if (!projection) {
		for (auto &id : ids) {
			columns.emplace_back(id.GetPrimaryIndex());
		}
		return true;
	}
	for (auto &expr : projection->expressions) {
		optional_idx column;
		if (expr->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			auto &binding = expr->Cast<BoundColumnRefExpression>().Binding();
			for (idx_t i = 0; i < bindings.size(); i++) {
				if (bindings[i] == binding) {
					column = ids[i].GetPrimaryIndex();
				}
			}
		}
		columns.push_back(column);
	}
	return true;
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
	reference<LogicalGet> original;
	//! What stands in for it in the plan
	reference<LogicalOperator> scan;
};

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
		consumers.resize(scan.stages.size());
		readers.resize(scan.stages.size());
		for (idx_t s = 0; s < scan.stages.size(); s++) {
			for (auto input : scan.stages[s].inputs) {
				auto producer = scan.exchanges[input].producer;
				consumers[producer] = s;
				if (std::find(readers[producer].begin(), readers[producer].end(), s) == readers[producer].end()) {
					readers[producer].push_back(s);
				}
			}
		}
	}

	//! `stage` waits for the stage `builder` to end. False, and nothing changed, when that could hold up `builder`
	//! itself or one that waits for it: then nobody would end before the wait is given up.
	bool Add(idx_t stage, idx_t builder) {
		builders[stage].push_back(builder);
		for (idx_t s = 0; s < builders.size(); s++) {
			for (auto b : builders[s]) {
				if (!Holds(s, b)) {
					builders[stage].pop_back();
					return false;
				}
			}
		}
		return true;
	}

	//! `stage` waits for `builder` already: a wait that held in the scan it was assigned in
	void Keep(idx_t stage, idx_t builder) {
		builders[stage].push_back(builder);
	}

private:
	//! The wait of `stage` for `builder` cannot keep `builder` from ending: it reads none of what `stage` returns
	//! and waits for nothing that does, and the stage that reads it neither is `stage` nor waits for it. A
	//! BROADCAST to `stage` is taken in whole while it waits (ReceiveQueue::HoldUpTo).
	bool Holds(idx_t stage, idx_t builder) {
		// (a builder that several stages read ends once each of them has taken what it holds for it: one that
		// waits for it may be among them, or wait for one of them)
		if (readers[builder].size() > 1) {
			return false;
		}
		duckdb::set<idx_t> visited;
		if (EndNeeds(builder, stage, visited)) {
			return false;
		}
		auto reader = consumers[builder];
		if (!reader.IsValid()) {
			return false;
		}
		if (reader.GetIndex() == stage) {
			for (auto output : scan.stages[builder].outputs) {
				auto &sent = scan.exchanges[output];
				if (sent.consumer == stage) {
					return sent.kind == ExchangeKind::BROADCAST && sent.max_bytes > 0;
				}
			}
			return false;
		}
		visited.clear();
		return !StartNeeds(reader.GetIndex(), stage, visited);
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
		for (auto builder : builders[stage]) {
			if (EndNeeds(builder, target, visited)) {
				return true;
			}
		}
		return false;
	}

	const DistributedScan &scan;
	vector<optional_idx> consumers;
	//! The stages that read each stage
	vector<vector<idx_t>> readers;
	vector<vector<idx_t>> builders;
};

idx_t MaxBuildRows(ClientContext &context) {
	Value value;
	if (!context.TryGetCurrentSetting("skein_runtime_filter_max_build_rows", value) || value.IsNull()) {
		return 0;
	}
	return UBigIntValue::Get(value.DefaultCastAs(LogicalType::UBIGINT));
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
				targets.emplace(get.dynamic_filters.get(), Target {s, get, *swapped.slot.get()});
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
		idx_t exchange = 0;
		vector<optional_idx> build_columns;
		if (!ReadsExchange(*join.children[1], exchange, build_columns) || exchange >= scan.exchanges.size()) {
			continue;
		}
		auto &build_exchange = scan.exchanges[exchange];
		const auto builder = build_exchange.producer;
		auto build_bindings = join.children[1]->GetColumnBindings();
		if (build_bindings.size() != build_columns.size()) {
			continue;
		}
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
			auto &get = target->second.original.get();
			// (or it runs in the join's own stage, which then takes in all of a BROADCAST build side first)
			const bool own_stage = build_exchange.kind == ExchangeKind::BROADCAST &&
			                       Contains(*join.children[0], target->second.scan.get());
			if (stage == builder || (!probe_stages.count(stage) && !own_stage)) {
				continue;
			}
			Candidate candidate;
			candidate.probe = &probe;
			candidate.spec.exchange = exchange;
			candidate.spec.stage = stage;
			candidate.spec.scan_table_index = get.table_index.index;
			for (auto &column : probe.columns) {
				if (column.join_filter_idx >= pushdown.join_condition.size() ||
				    column.probe_column_index.table_index != get.table_index || !column.runtime_filter_casts.empty()) {
					continue;
				}
				auto condition_index = pushdown.join_condition[column.join_filter_idx];
				if (condition_index >= join.conditions.size()) {
					continue;
				}
				auto &condition = join.conditions[condition_index];
				if (!condition.IsComparison() || condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL) {
					continue;
				}
				auto &key = condition.GetRHS();
				if (key.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
				    key.GetReturnType() != column.storage_type) {
					continue;
				}
				auto &binding = key.Cast<BoundColumnRefExpression>().Binding();
				optional_idx exchange_column;
				for (idx_t i = 0; i < build_bindings.size(); i++) {
					if (build_bindings[i] == binding) {
						exchange_column = build_columns[i];
					}
				}
				if (!exchange_column.IsValid()) {
					continue;
				}
				candidate.spec.columns.push_back(exchange_column.GetIndex());
				candidate.spec.scan_columns.push_back(get.GetColumnIndex(column.probe_column_index));
				candidate.spec.scan_positions.push_back(column.probe_column_index.column_index.GetIndex());
				candidate.keys.push_back(condition.GetLHS().ToString());
			}
			if (candidate.spec.columns.empty()) {
				continue;
			}
			candidate.build_rows = EstimatedRows(*join.children[1]);
			result.push_back(std::move(candidate));
		}
	}
	return result;
}

//! Adds to `trial` the joins of `joins` whose filters reach every distributed scan they filter: the scan runs in the
//! join's own stage, or the candidate for it is in `waited`
void AddKeptJoins(FilterTrial &trial, const Targets &targets, const vector<reference<LogicalComparisonJoin>> &joins,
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
			auto target = targets.find(probe.dynamic_filters.get());
			if (target == targets.end() || !Contains(*join.children[0], target->second.scan.get())) {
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

//! Gives `scan` the filters of `candidates` behind those it has, and has a stage wait for one where that holds
//! (Waits); `waited` gets the links of those it waits for. Says in `notes` which stages wait.
void AddFilters(ClientContext &context, DistributedScan &scan, vector<Candidate> &candidates,
                duckdb::unordered_set<const JoinFilterPushdownFilter *> &waited, vector<CutNote> &notes) {
	const auto max_build_rows = MaxBuildRows(context);
	Waits waits(scan);
	for (idx_t s = 0; s < scan.stages.size(); s++) {
		for (auto f : scan.stages[s].start_after) {
			waits.Keep(s, scan.exchanges[scan.filters[f].exchange].producer);
		}
	}
	duckdb::map<idx_t, vector<string>> waiting;
	for (auto &candidate : candidates) {
		const idx_t f = scan.filters.size();
		candidate.spec.id = f;
		const auto stage = candidate.spec.stage;
		const auto builder = scan.exchanges[candidate.spec.exchange].producer;
		const bool small = max_build_rows == 0 ||
		                   (candidate.build_rows.IsValid() && candidate.build_rows.GetIndex() <= max_build_rows);
		if (small && waits.Add(stage, builder)) {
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

} // namespace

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
		if (!targets.empty()) {
			joins = FilteringJoins(build, last);
			vector<reference<LogicalComparisonJoin>> waiting_joins;
			for (auto &join : joins) {
				if (!filter_trial || !filter_trial->copies.count(join.get().filter_pushdown.get())) {
					waiting_joins.push_back(join);
				}
			}
			candidates = FindCandidates(scan, targets, waiting_joins);
		}
	} catch (std::exception &) {
		// (an optimization: without it the stages run as they did)
		return;
	}
	duckdb::unordered_set<const JoinFilterPushdownFilter *> waited;
	AddFilters(context, scan, candidates, waited, notes);
	if (filter_trial) {
		AddKeptJoins(*filter_trial, targets, joins, waited);
	}
}

void Cutter::AssignRuntimeFilters(DistributedScan &scan, LogicalComparisonJoin &join, LogicalOperator &join_plan,
                                  idx_t join_stage) {
	if (!scan.join_filters || !scan.Exchanges() || !join.filter_pushdown) {
		return;
	}
	// The scans of the other stages are those of their plans as the workers get them
	vector<unique_ptr<LogicalOperator>> plans;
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
				optional_ptr<LogicalGet> get;
				if (s == join_stage) {
					get = FindScan(join_plan, table_index);
				} else {
					plans.push_back(DeserializePlan(context, scan.stages[s].serialized_plan));
					get = FindScan(*plans.back(), table_index);
				}
				if (get) {
					targets.emplace(probe.dynamic_filters.get(), Target {s, *get, *get});
				}
				break;
			}
		}
		if (!targets.empty() && (!filter_trial || !filter_trial->copies.count(join.filter_pushdown.get()))) {
			candidates = FindCandidates(scan, targets, joins);
		}
	} catch (std::exception &) {
		// (an optimization: without it the stages run as they would)
		return;
	}
	duckdb::unordered_set<const JoinFilterPushdownFilter *> waited;
	AddFilters(context, scan, candidates, waited, notes);
	if (filter_trial) {
		AddKeptJoins(*filter_trial, targets, joins, waited);
	}
}

} // namespace skein
