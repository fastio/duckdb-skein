//===----------------------------------------------------------------------===//
// The gate of skein_stage_graph
//
// What skein_stage_graph adds (windows, set operations, aggregates without group keys and joins of one worker in
// stages of their own, the bodies of CTEs in the stages of their readers, and what they draw in with them) does not
// pay off everywhere. A statement keeps the cuts it has with the setting off when:
//   - one worker would run it: the exchanges cost and nothing runs side by side;
//   - its stages would exchange few rows, by the optimizer's estimate (skein_stage_graph_min_rows): what the stages
//     cost to start and to wait for outweighs what the initiator saves;
//   - it would have many stages (skein_stage_graph_max_stages): each takes a thread and a connection on a worker;
//   - a join that stays on the initiator with the setting off, and that hands the scan of its probe side what its
//     build side holds while the statement runs (runtime filters, which prune the files and filter the rows of a
//     distributed scan), would run in a stage that neither runs the scan (as its own scan, or one each of its tasks
//     reads in full) nor has the stage of the scan wait for the filter (skein_runtime_filter_max_build_rows): the
//     scan would exchange all its rows.
// To find out, the cuts are tried on copies of the plan, with the setting on and, for the last test, off. The plan
// itself is then cut once, the one way or the other.
//===----------------------------------------------------------------------===//
#include "skein/planner/cutter.hpp"

#include "skein/exec/gather.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

#include <algorithm>

namespace skein {

using namespace duckdb;

optional_idx EstimatedRows(LogicalOperator &op) {
	if (op.has_estimated_cardinality) {
		return op.estimated_cardinality;
	}
	if (op.children.empty()) {
		return optional_idx();
	}
	// (an operator the cutter put in has no estimate: the largest of what it reads)
	idx_t most = 0;
	for (auto &child : op.children) {
		auto rows = EstimatedRows(*child);
		if (!rows.IsValid()) {
			return optional_idx();
		}
		most = MaxValue(most, rows.GetIndex());
	}
	return most;
}

optional_idx MostEstimatedRows(const LogicalOperator &op) {
	optional_idx most;
	if (op.has_estimated_cardinality) {
		most = op.estimated_cardinality;
	}
	for (auto &child : op.children) {
		auto rows = MostEstimatedRows(*child);
		if (rows.IsValid() && (!most.IsValid() || rows.GetIndex() > most.GetIndex())) {
			most = rows;
		}
	}
	return most;
}

namespace {

//! The cut notes that only skein_stage_graph makes: the statement has something of it in stages
bool IsStageGraphNote(const CutNote &note) {
	if (note.kind == "exchange-elided") {
		// (a window or a set operation that runs where its input is spread as it needs: skein_exchange_elimination)
		for (auto prefix : {"window:", "UNION", "INTERSECT", "EXCEPT"}) {
			if (StringUtil::StartsWith(note.detail, prefix)) {
				return true;
			}
		}
		return false;
	}
	// (a CTE whose body runs in stages: skein_stage_graph_cte)
	return note.kind == "window-shuffle" || note.kind == "setop-shuffle" || note.kind == "single-stage" ||
	       note.kind == "merge" || note.kind == "cte";
}

//! A boolean setting, `otherwise` when it has no value
bool BoolSetting(ClientContext &context, const char *name, bool otherwise) {
	Value value;
	if (!context.TryGetCurrentSetting(name, value) || value.IsNull()) {
		return otherwise;
	}
	return BooleanValue::Get(value.DefaultCastAs(LogicalType::BOOLEAN));
}

idx_t SettingOr(ClientContext &context, const char *name, idx_t otherwise) {
	Value value;
	if (!context.TryGetCurrentSetting(name, value) || value.IsNull()) {
		return otherwise;
	}
	return UBigIntValue::Get(value.DefaultCastAs(LogicalType::UBIGINT));
}

//! The runtime filters of the distributed scans of `op`
void CollectScanFilters(LogicalOperator &op, duckdb::unordered_set<const DynamicTableFilterSet *> &result) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = op.Cast<LogicalGet>();
		if (IsClusterScan(get) && get.dynamic_filters) {
			result.insert(get.dynamic_filters.get());
		}
	}
	for (auto &child : op.children) {
		CollectScanFilters(*child, result);
	}
}

//! The joins of `op` that hand a distributed scan runtime filters
void CollectFilteringJoins(LogicalOperator &op, const duckdb::unordered_set<const DynamicTableFilterSet *> &filters,
                           duckdb::unordered_set<const LogicalOperator *> &result) {
	if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		auto &join = op.Cast<LogicalComparisonJoin>();
		if (join.filter_pushdown) {
			for (auto &probe : join.filter_pushdown->probe_info) {
				if (probe.dynamic_filters && filters.count(probe.dynamic_filters.get())) {
					result.insert(&op);
					break;
				}
			}
		}
	}
	for (auto &child : op.children) {
		CollectFilteringJoins(*child, filters, result);
	}
}

string DescribeJoin(const LogicalComparisonJoin &join) {
	string keys;
	for (auto &condition : join.conditions) {
		if (!condition.IsComparison()) {
			continue;
		}
		keys += keys.empty() ? "" : " AND ";
		keys += condition.GetLHS().ToString() + " " + ExpressionTypeToOperator(condition.GetComparisonType()) + " " +
		        condition.GetRHS().ToString();
	}
	return EnumUtil::ToString(join.join_type) + " join on " + keys;
}

//! What a copy of the plan is tried for. The joins of the copy that stand for those of `filtering` carry a copy of
//! their filter pushdown, by which `filters` knows them: a copy has none otherwise (it is not serialized), and the
//! cutter makes none. Unlike the address of a join, it cannot be mistaken for an operator the cutter made after
//! freeing the join. The scans they filter share the runtime filters of the plan.
struct TrialCopy {
	unique_ptr<LogicalOperator> plan;
	//! What the note says of each of those joins, by its position in `filters`
	vector<string> described;
	FilterTrial filters;
};

//! Gives `copy` the estimates of `original`, of which it is a copy (the estimates are not serialized), the joins of
//! `filtering` their filter pushdown and the distributed scans their runtime filters (TrialCopy)
void Annotate(const LogicalOperator &original, LogicalOperator &copy,
              const duckdb::unordered_set<const LogicalOperator *> &filtering, TrialCopy &trial) {
	if (original.type != copy.type || original.children.size() != copy.children.size()) {
		throw InternalException("skein: a copy of the plan is not of the same shape");
	}
	if (original.has_estimated_cardinality) {
		copy.SetEstimatedCardinality(original.estimated_cardinality);
	}
	if (filtering.count(&original)) {
		auto &join = original.Cast<LogicalComparisonJoin>();
		auto pushdown = make_uniq<JoinFilterPushdownInfo>();
		pushdown->join_condition = join.filter_pushdown->join_condition;
		pushdown->probe_info = join.filter_pushdown->probe_info;
		pushdown->build_side_has_filter = join.filter_pushdown->build_side_has_filter;
		trial.filters.joins.emplace(pushdown.get(), trial.described.size());
		trial.described.push_back(DescribeJoin(join));
		copy.Cast<LogicalComparisonJoin>().filter_pushdown = std::move(pushdown);
	}
	if (original.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = original.Cast<LogicalGet>();
		if (get.dynamic_filters && trial.filters.scan_filters.count(get.dynamic_filters.get())) {
			copy.Cast<LogicalGet>().dynamic_filters = get.dynamic_filters;
		}
	}
	for (idx_t i = 0; i < original.children.size(); i++) {
		Annotate(*original.children[i], *copy.children[i], filtering, trial);
	}
}

//! The positions of the joins of `filters` that are still in `op`, the part of a plan the initiator runs
void CollectTags(const LogicalOperator &op, const FilterTrial &filters, duckdb::unordered_set<idx_t> &result) {
	if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		auto &join = op.Cast<LogicalComparisonJoin>();
		auto entry = join.filter_pushdown ? filters.joins.find(join.filter_pushdown.get()) : filters.joins.end();
		if (entry != filters.joins.end()) {
			result.insert(entry->second);
		}
	}
	for (auto &child : op.children) {
		CollectTags(*child, filters, result);
	}
}

//! What the cuts of a copy of the plan come to
struct TrialResult {
	//! Something of skein_stage_graph is in stages
	bool staged = false;
	//! The stages of all the distributed scans
	idx_t stages = 0;
	//! The rows that cross an exchange between two stages, a broadcast one counted once per worker, by the
	//! optimizer's estimate; invalid when a stage that sends to another has none
	optional_idx exchanged_rows;
	//! The joins of the copy (TrialCopy::described) that are not left to the initiator
	duckdb::unordered_set<idx_t> moved;
};

TrialResult Try(Cutter &real, TrialCopy &copy, bool stage_graph) {
	auto plan = std::move(copy.plan);
	copy.filters.kept.clear();
	copy.filters.lost.clear();
	Cutter trial(real.input);
	trial.stage_graph = stage_graph;
	trial.filter_trial = &copy.filters;
	// (what the files of a scan add up to is found once: the copies have the table indexes of the plan)
	trial.scan_file_bytes = real.scan_file_bytes;
	// (a copy of a scan of files is bound again and has lost its mark)
	MarkFileScans(real.context, *plan, nullptr);
	trial.order_top = FindOrderTop(*plan);
	if (stage_graph && trial.exchange_elimination == ExchangeElimination::ON) {
		trial.BroadcastIntoUnions(plan);
	}
	trial.Visit(plan);
	if (trial.cuts > 0) {
		// (the stages and the joins they take in once the gathers are merged)
		trial.replacer.VisitOperator(*plan);
		trial.MergeGathers(plan);
	}
	real.scan_file_bytes = trial.scan_file_bytes;

	TrialResult result;
	for (auto &note : trial.notes) {
		result.staged = result.staged || IsStageGraphNote(note);
	}
	vector<shared_ptr<DistributedScan>> scans;
	CollectDistributedScans(*plan, scans);
	idx_t rows = 0;
	bool rows_known = true;
	for (auto &scan : scans) {
		result.stages += scan->stages.size();
		for (auto &exchange : scan->exchanges) {
			if (exchange.consumer == INITIATOR_STAGE) {
				continue;
			}
			auto &stage = scan->stages[exchange.producer];
			if (!stage.estimated_rows.IsValid()) {
				rows_known = false;
				continue;
			}
			auto sent = stage.estimated_rows.GetIndex();
			if (exchange.kind == ExchangeKind::BROADCAST) {
				sent = sent > NumericLimits<idx_t>::Maximum() / 2 / real.worker_count
				           ? NumericLimits<idx_t>::Maximum() / 2
				           : sent * real.worker_count;
			}
			rows =
			    rows > NumericLimits<idx_t>::Maximum() / 2 - sent ? NumericLimits<idx_t>::Maximum() / 2 : rows + sent;
		}
	}
	if (rows_known) {
		result.exchanged_rows = rows;
	}
	duckdb::unordered_set<idx_t> kept;
	CollectTags(*plan, copy.filters, kept);
	for (idx_t tag = 0; tag < copy.described.size(); tag++) {
		if (!kept.count(tag)) {
			result.moved.insert(tag);
		}
	}
	return result;
}

//! `plan`, or the operator below it through operators with one child, the highest that can be copied: a copy of it
//! with the estimates of the plan, and the joins of `filtering` and the scans with `scan_filters` as TrialCopy has
//! them. Throws when none can be.
TrialCopy CopyForTrial(ClientContext &context, LogicalOperator &plan,
                       const duckdb::unordered_set<const LogicalOperator *> &filtering,
                       const duckdb::unordered_set<const DynamicTableFilterSet *> &scan_filters) {
	// (EXPLAIN, INSERT, CREATE TABLE AS and the like are above the part that is cut, and may not be serializable)
	reference<LogicalOperator> op = plan;
	while (true) {
		try {
			TrialCopy result;
			result.filters.scan_filters = scan_filters;
			result.plan = op.get().Copy(context);
			Annotate(op.get(), *result.plan, filtering, result);
			return result;
		} catch (std::exception &ex) {
			if (op.get().children.size() != 1) {
				throw;
			}
			op = *op.get().children[0];
		}
	}
}

string FormatCount(idx_t count) {
	auto digits = std::to_string(count);
	string result;
	for (idx_t i = 0; i < digits.size(); i++) {
		if (i > 0 && (digits.size() - i) % 3 == 0) {
			result += ',';
		}
		result += digits[i];
	}
	return result;
}

} // namespace

bool Cutter::StageGraphGate(LogicalOperator &plan) {
	if (!stage_graph || !BoolSetting(context, "skein_stage_graph_gate", true)) {
		return stage_graph;
	}
	duckdb::unordered_set<const LogicalOperator *> filtering;
	duckdb::unordered_set<const DynamicTableFilterSet *> filters;
	if (BoolSetting(context, "skein_runtime_filters", true)) {
		CollectScanFilters(plan, filters);
		if (!filters.empty()) {
			CollectFilteringJoins(plan, filters, filtering);
		}
	}
	TrialCopy on_copy;
	TrialResult on;
	try {
		on_copy = CopyForTrial(context, plan, filtering, filters);
		on = Try(*this, on_copy, true);
	} catch (std::exception &ex) {
		Note("no-stage-graph",
		     "statement: its cuts cannot be tried on a copy of the plan: " + ErrorData(ex).RawMessage());
		return false;
	}
	if (!on.staged) {
		// (nothing of the setting in stages: the cuts are those it has off)
		return true;
	}
	const auto rows = on.exchanged_rows.IsValid() ? FormatCount(on.exchanged_rows.GetIndex()) : string("unknown");
	const auto shape = FormatCount(on.stages) + " stages, an estimated " + rows + " rows through exchanges";
	auto refuse = [&](const string &why) {
		Note("no-stage-graph", "statement: " + why + " (" + shape + ")");
		return false;
	};
	if (worker_count <= 1) {
		return refuse("one worker would run it");
	}
	const auto max_stages = SettingOr(context, "skein_stage_graph_max_stages", 0);
	if (max_stages > 0 && on.stages > max_stages) {
		return refuse("more stages than skein_stage_graph_max_stages (" + FormatCount(max_stages) + ")");
	}
	const auto min_rows = SettingOr(context, "skein_stage_graph_min_rows", 0);
	if (min_rows > 0 && on.exchanged_rows.IsValid() && on.exchanged_rows.GetIndex() < min_rows) {
		return refuse("fewer rows through exchanges than skein_stage_graph_min_rows (" + FormatCount(min_rows) + ")");
	}
	if (!on.moved.empty()) {
		// Which of them the cuts without the setting move off the initiator too
		TrialResult off;
		try {
			auto off_copy = CopyForTrial(context, plan, filtering, filters);
			off = Try(*this, off_copy, false);
		} catch (std::exception &ex) {
			return refuse("its cuts without the setting cannot be tried on a copy of the plan: " +
			              ErrorData(ex).RawMessage());
		}
		vector<string> drawn;
		for (auto tag : on.moved) {
			// (a stage of its own may still filter the scan, or have the scan's stage wait for its filter)
			if (!off.moved.count(tag) && !on_copy.filters.Kept(tag)) {
				drawn.push_back(on_copy.described[tag]);
			}
		}
		if (!drawn.empty()) {
			std::sort(drawn.begin(), drawn.end());
			return refuse("a join that filters a distributed scan while the statement runs would leave the initiator "
			              "for a stage, where its filters do not reach the scan: " +
			              StringUtil::Join(drawn, "; "));
		}
	}
	Note("stage-graph", shape);
	return true;
}

} // namespace skein
