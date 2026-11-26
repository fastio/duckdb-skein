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
#include "duckdb/planner/expression/bound_window_expression.hpp"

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

} // namespace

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

Partitioning Cutter::PlaceWindow(unique_ptr<LogicalOperator> &root, unique_ptr<LogicalOperator> &slot,
                                 PlanStage &stage, StageBuild &build, const vector<ColumnBinding> &required) {
	auto &window = slot->Cast<LogicalWindow>();
	auto keys = WindowKeys(window);
	PlanStage below;
	CutNote note;
	if (keys.empty()) {
		// The rows of a partition are anywhere: the window runs on one worker, which gets all of them
		stage.single = true;
		note = {"single-stage", "window: " + SingleWindowReason(window)};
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
	if (on && plan.kept) {
		// Its input is spread by some of its partition keys already: it runs where its input does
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
