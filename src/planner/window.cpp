//===----------------------------------------------------------------------===//
// Windows the workers run on rows they exchange
//
// A window computes each of its partitions from the rows of that partition only. When every expression of it is
// partitioned by some of the same columns, the rows with equal values in those columns are of the same partition of
// every expression: sent to the worker those columns hash to, they meet there, and each worker's window over its
// share is a part of the whole window. Otherwise all rows go to one worker, which runs the whole window.
//===----------------------------------------------------------------------===//
#include "skein/planner/cutter.hpp"

#include "skein/exec/exchange.hpp"
#include "skein/exec/gather.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_top_n.hpp"

#include <algorithm>

namespace skein {

using namespace duckdb;

namespace {

bool ReadsClusterScan(const LogicalOperator &op) {
	if (IsClusterScan(op)) {
		return true;
	}
	for (auto &child : op.children) {
		if (ReadsClusterScan(*child)) {
			return true;
		}
	}
	return false;
}

//! The columns `expr` partitions by; a computed partition key is none of them
vector<ColumnBinding> PartitionColumns(const BoundWindowExpression &expr) {
	vector<ColumnBinding> result;
	for (auto &partition : expr.Partitions()) {
		if (partition->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			result.push_back(partition->Cast<BoundColumnRefExpression>().Binding());
		}
	}
	return result;
}

//! Whether the rank `window` computes is one PruneRanks may compute over a part of its rows first: one rank(),
//! dense_rank() or row_number(), without FILTER, IGNORE NULLS, DISTINCT or an ORDER BY of its arguments
bool IsRankWindow(const LogicalWindow &window) {
	if (window.expressions.size() != 1 || window.children.size() != 1 ||
	    window.expressions[0]->GetExpressionClass() != ExpressionClass::BOUND_WINDOW) {
		return false;
	}
	auto &expr = window.expressions[0]->Cast<BoundWindowExpression>();
	switch (expr.GetExpressionType()) {
	case ExpressionType::WINDOW_ROW_NUMBER:
	case ExpressionType::WINDOW_RANK:
	case ExpressionType::WINDOW_RANK_DENSE:
		break;
	default:
		return false;
	}
	return !expr.Filter() && !expr.IgnoreNulls() && !expr.Distinct() && expr.ArgOrders().empty();
}

//! The rank window `binding`, a column of `op`, is the rank of, through projections of columns; null otherwise
optional_ptr<LogicalWindow> RankWindow(LogicalOperator &op, ColumnBinding binding) {
	reference<LogicalOperator> current = op;
	while (current.get().type == LogicalOperatorType::LOGICAL_PROJECTION && current.get().children.size() == 1) {
		auto &projection = current.get().Cast<LogicalProjection>();
		if (binding.table_index != projection.table_index ||
		    binding.column_index.GetIndex() >= projection.expressions.size()) {
			return nullptr;
		}
		auto &expr = *projection.expressions[binding.column_index.GetIndex()];
		if (expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
			return nullptr;
		}
		binding = expr.Cast<BoundColumnRefExpression>().Binding();
		current = *current.get().children[0];
	}
	if (current.get().type != LogicalOperatorType::LOGICAL_WINDOW) {
		return nullptr;
	}
	auto &window = current.get().Cast<LogicalWindow>();
	if (!IsRankWindow(window) || binding != ColumnBinding(window.window_index, ProjectionIndex(0))) {
		return nullptr;
	}
	return &window;
}

//! A positive integer constant; invalid otherwise
optional_idx PositiveConstant(const Expression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
		return optional_idx();
	}
	auto &value = expr.Cast<BoundConstantExpression>().GetValue();
	if (value.IsNull() || !value.type().IsIntegral()) {
		return optional_idx();
	}
	auto bigint = value.DefaultTryCastAs(LogicalType::BIGINT);
	if (!bigint || bigint->GetValue<int64_t>() < 1) {
		return optional_idx();
	}
	return optional_idx(NumericCast<idx_t>(bigint->GetValue<int64_t>()));
}

//! The rank window `filter` keeps up to a rank with `conjunct`, and that rank; null otherwise
optional_ptr<LogicalWindow> FilterBound(LogicalFilter &filter, const Expression &conjunct, idx_t &bound) {
	if (!BoundComparisonExpression::IsComparison(conjunct) ||
	    conjunct.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return nullptr;
	}
	auto &comparison = conjunct.Cast<BoundFunctionExpression>();
	reference<const Expression> column = BoundComparisonExpression::Left(comparison);
	reference<const Expression> constant = BoundComparisonExpression::Right(comparison);
	auto type = conjunct.GetExpressionType();
	if (column.get().GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
		std::swap(column, constant);
		type = FlipComparisonExpression(type);
	}
	if (column.get().GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
		return nullptr;
	}
	auto value = PositiveConstant(constant.get());
	if (!value.IsValid()) {
		return nullptr;
	}
	switch (type) {
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		bound = value.GetIndex();
		break;
	case ExpressionType::COMPARE_LESSTHAN:
		bound = value.GetIndex() - 1;
		break;
	case ExpressionType::COMPARE_EQUAL:
		if (value.GetIndex() != 1) {
			return nullptr;
		}
		bound = 1;
		break;
	default:
		return nullptr;
	}
	if (bound == 0) {
		return nullptr;
	}
	return RankWindow(*filter.children[0], column.get().Cast<BoundColumnRefExpression>().Binding());
}

} // namespace

void Cutter::FindRankBounds(LogicalOperator &plan) {
	for (auto &child : plan.children) {
		FindRankBounds(*child);
	}
	if (plan.children.size() != 1) {
		return;
	}
	auto keep = [&](LogicalWindow &window, idx_t bound) {
		// (a rank fits a BIGINT: a bound beyond that keeps every row)
		if (bound > idx_t(NumericLimits<int64_t>::Maximum())) {
			return;
		}
		auto entry = rank_bounds.find(&window);
		if (entry == rank_bounds.end() || bound < entry->second) {
			rank_bounds[&window] = bound;
		}
	};
	if (plan.type == LogicalOperatorType::LOGICAL_FILTER) {
		auto &filter = plan.Cast<LogicalFilter>();
		for (auto &conjunct : filter.expressions) {
			idx_t bound = 0;
			auto window = FilterBound(filter, *conjunct, bound);
			if (window) {
				keep(*window, bound);
			}
		}
		return;
	}
	if (plan.type == LogicalOperatorType::LOGICAL_TOP_N) {
		auto &top = plan.Cast<LogicalTopN>();
		if (top.orders.empty() || top.orders[0].type != OrderType::ASCENDING ||
		    top.orders[0].expression->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF || top.limit == 0 ||
		    top.limit > NumericLimits<idx_t>::Maximum() - top.offset) {
			return;
		}
		// (a row of a higher rank has as many rows of lower ranks before it in its partition)
		auto window =
		    RankWindow(*top.children[0], top.orders[0].expression->Cast<BoundColumnRefExpression>().Binding());
		if (window) {
			keep(*window, top.limit + top.offset);
		}
	}
}

void Cutter::PruneRanks(LogicalWindow &window, idx_t bound, StageBuild &build) {
	D_ASSERT(IsRankWindow(window));
	auto &child = window.children[0];
	child->ResolveOperatorTypes();
	const idx_t columns = child->types.size();
	const bool has_cardinality = child->has_estimated_cardinality;
	const idx_t cardinality = child->estimated_cardinality;
	auto &expr = window.expressions[0]->Cast<BoundWindowExpression>();
	auto local = make_uniq<LogicalWindow>(input.optimizer.binder.GenerateTableIndex());
	local->expressions.push_back(expr.Copy());
	local->children.push_back(std::move(child));
	auto rank = make_uniq<BoundColumnRefExpression>(expr.GetReturnType(),
	                                                ColumnBinding(local->window_index, ProjectionIndex(0)));
	auto limit = BoundComparisonExpression::Create(
	    ExpressionType::COMPARE_LESSTHANOREQUALTO, std::move(rank),
	    make_uniq<BoundConstantExpression>(Value::BIGINT(NumericCast<int64_t>(bound))));
	auto filter = make_uniq<LogicalFilter>(std::move(limit));
	// (what is exchanged is the columns of the input as they were)
	for (idx_t i = 0; i < columns; i++) {
		filter->projection_map.push_back(ProjectionIndex(i));
	}
	// (the estimate stays that of the input: the stages are chosen as without it)
	if (has_cardinality) {
		local->SetEstimatedCardinality(cardinality);
		filter->SetEstimatedCardinality(cardinality);
	}
	const auto placed = local.get();
	filter->children.push_back(std::move(local));
	filter->ResolveOperatorTypes();
	rank_prunes.insert(placed);
	window.children[0] = std::move(filter);
	auto window_ptr = &window;
	build.undo.push_back([this, window_ptr, placed]() {
		rank_prunes.erase(placed);
		auto &slot = window_ptr->children[0];
		D_ASSERT(slot->children.size() == 1 && slot->children[0].get() == placed);
		auto pruned = std::move(slot);
		slot = std::move(pruned->children[0]->children[0]);
	});
	build.shuffles.push_back({"rank-pruned", StringUtil::Format("window: %s <= %llu", expr.ToString(), bound)});
}

vector<ColumnBinding> Cutter::WindowKeys(LogicalWindow &window) {
	vector<ColumnBinding> keys;
	for (idx_t i = 0; i < window.expressions.size(); i++) {
		auto &expr = *window.expressions[i];
		if (expr.GetExpressionClass() != ExpressionClass::BOUND_WINDOW) {
			return vector<ColumnBinding>();
		}
		auto columns = PartitionColumns(expr.Cast<BoundWindowExpression>());
		if (i == 0) {
			for (auto &column : columns) {
				if (std::find(keys.begin(), keys.end(), column) == keys.end()) {
					keys.push_back(column);
				}
			}
			continue;
		}
		vector<ColumnBinding> shared;
		for (auto &key : keys) {
			if (std::find(columns.begin(), columns.end(), key) != columns.end()) {
				shared.push_back(key);
			}
		}
		keys = std::move(shared);
	}
	return keys;
}

bool Cutter::CanStageWindow(LogicalWindow &window, string &why) {
	if (!stage_graph) {
		why = "skein_stage_graph is off";
		return false;
	}
	if (window.children.size() != 1) {
		why = "a window without one input";
		return false;
	}
	string reason;
	if (!IsStageSide(*window.children[0], reason)) {
		why = "its input: " + reason;
		return false;
	}
	// Every worker evaluates the keys the same way: a row has to go where the rows of its partition go.
	if (!WorkersCanEvaluate(window, false, reason)) {
		why = reason;
		return false;
	}
	if (!WorkersCanEvaluateTree(*window.children[0], false, true, reason)) {
		why = "its input: " + reason;
		return false;
	}
	return true;
}

Partitioning Cutter::PlaceWindow(unique_ptr<LogicalOperator> &root, unique_ptr<LogicalOperator> &slot, PlanStage &stage,
                                 StageBuild &build, const vector<ColumnBinding> &required) {
	auto &window = slot->Cast<LogicalWindow>();
	auto keys = WindowKeys(window);
	PlanStage below;
	CutNote note;
	if (keys.empty()) {
		// The rows of a partition are anywhere: the window runs on one worker, which gets all of them
		stage.single = true;
		note = {"single-stage", "window: " + SingleWindowReason(window)};
		auto bound = rank_bounds.find(&window);
		if (bound != rank_bounds.end()) {
			PruneRanks(window, bound->second, build);
		}
		stage.inputs.push_back(PlaceInput(root, window, 0, std::move(below), build));
		build.shuffles.push_back(std::move(note));
		return Partitioning::Single();
	}
	const bool on = exchange_elimination == ExchangeElimination::ON;
	const bool predicting = exchange_elimination != ExchangeElimination::OFF;
	WindowPlan plan;
	if (predicting) {
		plan = PlanWindow(window, required);
	}
	auto bound = rank_bounds.find(&window);
	if (on && plan.kept) {
		// Its input is spread by some of its partition keys already: it runs where its input does
		if (bound != rank_bounds.end()) {
			build.shuffles.push_back({"no-rank-prune", "window: its input is not exchanged"});
		}
		auto spread = PlaceStage(root, window.children[0], stage, build, plan.keys);
		CheckElided(spread, WindowKeys(window), "window");
		build.shuffles.push_back({"exchange-elided", "window: its input is spread by its partition keys"});
		return spread.Restrict(window.GetColumnBindings());
	}
	// (hashed on the partition keys the operator above asks for, when it asks for some)
	const auto hashed = on ? plan.keys : keys;
	auto &child = window.children[0];
	const auto bindings = child->GetColumnBindings();
	// A row goes where the columns it is partitioned by hash to
	auto &first = window.expressions[0]->Cast<BoundWindowExpression>();
	for (auto &key : hashed) {
		optional_idx column;
		for (idx_t i = 0; i < bindings.size() && !column.IsValid(); i++) {
			if (bindings[i] == key) {
				column = i;
			}
		}
		if (!column.IsValid()) {
			throw InternalException("a partition key of the window is no column of its input");
		}
		below.hash_keys.push_back(column.GetIndex());
		bool named = false;
		for (auto &partition : first.Partitions()) {
			if (partition->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
			    partition->Cast<BoundColumnRefExpression>().Binding() == key) {
				below.hash_key_names.push_back(partition->ToString());
				named = true;
				break;
			}
		}
		if (!named) {
			below.hash_key_names.push_back(key.ToString());
		}
	}
	note = {"window-shuffle", StringUtil::Join(below.hash_key_names, ", ")};
	if (on && hashed.size() < keys.size()) {
		build.shuffles.push_back({"hash-aligned", "window: hashed on " + StringUtil::Join(below.hash_key_names, ", ") +
		                                              " of its " + std::to_string(keys.size()) + " partition keys"});
	}
	// An input that is a UNION ALL sends the rows of its own inputs here
	vector<idx_t> union_keys;
	auto union_all = on ? nullptr : FindUnionAll(child, keys, union_keys);
	const auto positions = below.hash_keys;
	if (union_all && bound != rank_bounds.end()) {
		build.shuffles.push_back({"no-rank-prune", "window: its input is a UNION ALL whose inputs are exchanged"});
	}
	if (union_all) {
		vector<ColumnBinding> union_required;
		if (predicting) {
			auto own = union_all->get()->GetColumnBindings();
			for (auto key : union_keys) {
				union_required.push_back(own[key]);
			}
		}
		PlaceUnionAll(root, *union_all, union_keys, stage, build, union_required);
	} else {
		if (bound != rank_bounds.end()) {
			PruneRanks(window, bound->second, build);
		}
		const auto index = PlaceInput(root, window, 0, std::move(below), build, plan.keys);
		stage.inputs.push_back(index);
		if (plan.kept) {
			NoteElidable(build, index, "window");
		}
	}
	build.shuffles.push_back(std::move(note));
	if (!on) {
		return Partitioning();
	}
	// (what reads the exchange in the place of its input returns its columns in their order)
	const auto now = window.children[0]->GetColumnBindings();
	vector<ColumnBinding> result;
	for (auto position : positions) {
		result.push_back(now[position]);
	}
	return Partitioning::Hash(result);
}

string Cutter::SingleWindowReason(LogicalWindow &window) {
	for (auto &expr : window.expressions) {
		if (expr->GetExpressionClass() == ExpressionClass::BOUND_WINDOW &&
		    expr->Cast<BoundWindowExpression>().Partitions().empty()) {
			return "no PARTITION BY";
		}
	}
	return "no partition key all its expressions share";
}

bool Cutter::TryCutWindow(unique_ptr<LogicalOperator> &op) {
	if (!stage_graph || !ReadsClusterScan(*op)) {
		return false;
	}
	string why;
	if (!CanStageWindow(op->Cast<LogicalWindow>(), why)) {
		Note("no-stage-graph", "window: " + why);
		return false;
	}
	// (with no partition key the window is the one task of the last stage)
	if (!CutStages(op, WindowKeys(op->Cast<LogicalWindow>()).empty() ? "single" : "window")) {
		return false;
	}
	// What is above the window may join its stage (ExtendShuffles), unlike what is above a join that is cut.
	reference<LogicalOperator> gather = *op;
	while (gather.get().type == LogicalOperatorType::LOGICAL_PROJECTION) {
		gather = *gather.get().children[0];
	}
	auto scan = GatherScan(gather.get().Cast<LogicalGet>());
	if (scan) {
		extended_scans.erase(scan.get());
	}
	return true;
}

} // namespace skein
