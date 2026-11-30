//===----------------------------------------------------------------------===//
// planner-shuffle-extend: what is above a shuffled aggregate joins its final stage
//
// The workers finish the groups of a shuffled aggregate, so each of them can also run what the plan does with
// those groups next: the filters and projections above the gather, and the part of a top-n, LIMIT or DISTINCT on
// top of them that a worker can run on the rows it has. The initiator keeps that operator and gathers fewer rows.
// Of an aggregate on top of them the workers run the part that exports states; the initiator merges the states.
// With skein_ordered_gather, an ORDER BY that is the order of the result is run there too, and the gather merges
// the sorted rows of the workers. Where no such operator is on top, or it cannot go, the chain still goes up to its
// highest filter.
//===----------------------------------------------------------------------===//
#include "skein/planner/cutter.hpp"

#include "skein/exec/gather.hpp"
#include "skein/planner/plan_codec.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_order.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"

namespace skein {

using namespace duckdb;

namespace {

bool IsChainLink(const LogicalOperator &op) {
	return (op.type == LogicalOperatorType::LOGICAL_FILTER || op.type == LogicalOperatorType::LOGICAL_PROJECTION) &&
	       op.children.size() == 1;
}

//! `link` without its child: the plan keeps the original until the final stage is known to take the copy
unique_ptr<LogicalOperator> CopyLink(LogicalOperator &link) {
	vector<unique_ptr<Expression>> expressions;
	for (auto &expression : link.expressions) {
		expressions.push_back(expression->Copy());
	}
	unique_ptr<LogicalOperator> copy;
	if (link.type == LogicalOperatorType::LOGICAL_PROJECTION) {
		copy = make_uniq<LogicalProjection>(link.Cast<LogicalProjection>().table_index, std::move(expressions));
	} else {
		auto filter = make_uniq<LogicalFilter>();
		filter->expressions = std::move(expressions);
		filter->projection_map = link.Cast<LogicalFilter>().projection_map;
		copy = std::move(filter);
	}
	if (link.has_estimated_cardinality) {
		copy->SetEstimatedCardinality(link.estimated_cardinality);
	}
	return copy;
}

string PartName(const LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_FILTER:
		return "filter";
	case LogicalOperatorType::LOGICAL_PROJECTION:
		return "projection";
	case LogicalOperatorType::LOGICAL_DISTINCT:
		return "distinct";
	case LogicalOperatorType::LOGICAL_TOP_N:
		return "topn";
	case LogicalOperatorType::LOGICAL_ORDER_BY:
		return "order";
	default:
		return "limit";
	}
}

} // namespace

bool Cutter::ExtendStage(PlanStage &stage, TableIndex gather_index, vector<unique_ptr<LogicalOperator>> chain,
                         unique_ptr<LogicalOperator> top, string &why) {
	try {
		auto plan = DeserializePlan(context, stage.serialized_plan, true);
		// What read column i of the gather reads column i of the stage as it was.
		ColumnBindingReplacer to_stage;
		auto stage_bindings = plan->GetColumnBindings();
		for (idx_t i = 0; i < stage_bindings.size(); i++) {
			to_stage.replacement_bindings.emplace_back(ColumnBinding(gather_index, ProjectionIndex(i)),
			                                           stage_bindings[i]);
		}
		to_stage.stop_operator = plan.get();
		chain.push_back(std::move(top));
		for (auto &link : chain) {
			link->children.push_back(std::move(plan));
			plan = std::move(link);
		}
		to_stage.VisitOperator(*plan);
		plan->ResolveOperatorTypes();
		auto serialized = SerializePlan(*plan);
		// What the worker will see: the stage has to survive the round trip with its types.
		auto copy = DeserializePlan(context, serialized);
		if (copy->types != plan->types) {
			throw InvalidInputException("the final stage changes its types when serialized");
		}
		vector<std::pair<string, string>> summary;
		SummarizePlan(*plan, 0, summary);
		auto text = plan->ToString();
		stage.serialized_plan = std::move(serialized);
		stage.plan_text = std::move(text);
		stage.plan_summary = std::move(summary);
		stage.output_types = plan->types;
		stage.handled_rows = MostEstimatedRows(*plan);
		stage.topn = TopNFilterOf(*plan);
		return true;
	} catch (std::exception &ex) {
		why = "cannot serialize the final stage: " + ErrorData(ex).RawMessage();
		return false;
	}
}

bool Cutter::TryExtendShuffle(unique_ptr<LogicalOperator> &op) {
	if (op->children.size() != 1) {
		return false;
	}
	string part_detail;
	auto worker_part = WorkerPart(*op, part_detail);
	if (!worker_part) {
		return false;
	}
	// from the top of the chain down to the gather
	vector<reference<LogicalOperator>> links;
	reference<LogicalOperator> below = *op->children[0];
	while (IsChainLink(below.get())) {
		links.push_back(below);
		below = *below.get().children[0];
	}
	if (below.get().type != LogicalOperatorType::LOGICAL_GET) {
		return false;
	}
	auto &gather = below.get().Cast<LogicalGet>();
	auto scan = GatherScan(gather);
	if (!scan || !scan->Exchanges() || extended_scans.count(scan.get()) > 0) {
		return false;
	}
	// Only copies are prepared for the workers and handed to the stage: when one of them cannot go there, the plan
	// and the stage are what they were.
	string why;
	string detail;
	vector<unique_ptr<LogicalOperator>> chain;
	for (auto link = links.rbegin(); link != links.rend(); ++link) {
		auto copy = CopyLink(link->get());
		if (!WorkersCanEvaluate(*copy, false, why)) {
			Note("no-shuffle-extend", PartName(*copy) + ": " + why);
			return false;
		}
		detail += PartName(*copy) + ", ";
		chain.push_back(std::move(copy));
	}
	if (!WorkersCanEvaluate(*worker_part, false, why)) {
		Note("no-shuffle-extend", PartName(*worker_part) + ": " + why);
		return false;
	}
	detail += PartName(*worker_part) + (part_detail.empty() ? "" : " " + part_detail);
	if (!ExtendStage(scan->stages.back(), gather.table_index, std::move(chain), std::move(worker_part), why)) {
		Note("no-shuffle-extend", why);
		return false;
	}
	// The gather returns what the top of the chain returned, and `op` finishes it as before.
	auto &top = *op->children[0];
	auto old_bindings = top.GetColumnBindings();
	auto extended = MakeGather(scan, scan->Root().output_types, input.optimizer.binder.GenerateTableIndex());
	if (top.has_estimated_cardinality) {
		extended->SetEstimatedCardinality(top.estimated_cardinality);
	}
	auto new_bindings = extended->GetColumnBindings();
	D_ASSERT(old_bindings.size() == new_bindings.size());
	extended_scans.insert(scan.get());
	op->children[0] = std::move(extended);
	// Right away: what is extended next may copy operators that refer to the chain that is gone.
	ColumnBindingReplacer bindings;
	bindings.AddReplacements(old_bindings, new_bindings);
	bindings.VisitOperator(*extend_plan);
	Note("shuffle-extended", detail);
	return true;
}

bool Cutter::TryExtendShuffleAggregate(unique_ptr<LogicalOperator> &op) {
	if (op->type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY || op->children.size() != 1) {
		return false;
	}
	auto &aggr = op->Cast<LogicalAggregate>();
	// from the top of the chain down to the gather
	vector<reference<LogicalOperator>> links;
	reference<LogicalOperator> below = *aggr.children[0];
	while (IsChainLink(below.get())) {
		links.push_back(below);
		below = *below.get().children[0];
	}
	if (below.get().type != LogicalOperatorType::LOGICAL_GET) {
		return false;
	}
	auto &gather = below.get().Cast<LogicalGet>();
	auto scan = GatherScan(gather);
	if (!scan || !scan->Exchanges() || extended_scans.count(scan.get()) > 0) {
		return false;
	}
	if (ExportsEveryState(aggr)) {
		Note("no-shuffle-extend", "aggregate: it already exports its states");
		return false;
	}
	string why;
	string detail;
	vector<unique_ptr<LogicalOperator>> chain;
	for (auto link = links.rbegin(); link != links.rend(); ++link) {
		auto copy = CopyLink(link->get());
		if (!WorkersCanEvaluate(*copy, false, why)) {
			Note("no-shuffle-extend", PartName(*copy) + ": " + why);
			return false;
		}
		detail += PartName(*copy) + ", ";
		chain.push_back(std::move(copy));
	}
	AggregateSplit split;
	if (!SplitAggregate(aggr, split)) {
		return false;
	}
	// (the copy the split made: the aggregate of the plan stays as it is until the stage has taken its part)
	if (!WorkersCanEvaluate(*split.worker, false, why)) {
		Note("no-shuffle-extend", "aggregate: " + why);
		return false;
	}
	detail += "aggregate " + split.detail;
	if (!ExtendStage(scan->stages.back(), gather.table_index, std::move(chain), std::move(split.worker), why)) {
		Note("no-shuffle-extend", why);
		return false;
	}
	// The states cross the wire as their layouts, which is what the merge reads from the gather.
	auto extended = MakeGather(scan, split.gather_types, split.gather_index);
	if (aggr.has_estimated_cardinality) {
		extended->SetEstimatedCardinality(aggr.estimated_cardinality);
	}
	extended_scans.insert(scan.get());
	auto merged = split.merge(std::move(extended));
	auto new_bindings = merged->GetColumnBindings();
	D_ASSERT(split.old_bindings.size() == new_bindings.size());
	const bool is_root = extend_plan.get() == op.get();
	op = std::move(merged);
	if (is_root) {
		extend_plan = op.get();
	}
	ColumnBindingReplacer bindings;
	bindings.AddReplacements(split.old_bindings, new_bindings);
	bindings.VisitOperator(*extend_plan);
	Note("shuffle-extended", detail);
	return true;
}

bool Cutter::TryExtendOrdered(unique_ptr<LogicalOperator> &op) {
	if (!ordered_gather || op.get() != order_top.get() || op->type != LogicalOperatorType::LOGICAL_ORDER_BY ||
	    op->children.size() != 1) {
		return false;
	}
	// from the top of the chain down to the gather
	vector<reference<LogicalOperator>> links;
	reference<LogicalOperator> below = *op->children[0];
	while (IsChainLink(below.get())) {
		links.push_back(below);
		below = *below.get().children[0];
	}
	if (below.get().type != LogicalOperatorType::LOGICAL_GET) {
		return false;
	}
	auto &gather = below.get().Cast<LogicalGet>();
	auto scan = GatherScan(gather);
	if (!scan || !scan->Exchanges() || extended_scans.count(scan.get()) > 0) {
		return false;
	}
	idx_t limit;
	idx_t offset;
	auto order = OrderedWorkerPart(*op, limit, offset);
	string why;
	string detail;
	vector<unique_ptr<LogicalOperator>> chain;
	for (auto link = links.rbegin(); link != links.rend(); ++link) {
		auto copy = CopyLink(link->get());
		if (!WorkersCanEvaluate(*copy, false, why)) {
			Note("no-shuffle-extend", PartName(*copy) + ": " + why);
			return false;
		}
		detail += PartName(*copy) + ", ";
		chain.push_back(std::move(copy));
	}
	if (!WorkersCanEvaluate(*order, false, why)) {
		Note("no-shuffle-extend", "order: " + why);
		return false;
	}
	// (of the copy: its expressions are those prepared for the workers)
	auto key = TryMakeSortKey(context, order->Cast<LogicalOrder>().orders);
	if (!key) {
		return false;
	}
	op->ResolveOperatorTypes();
	auto old_bindings = op->GetColumnBindings();
	auto types = op->types;
	// The worker's rows: the columns of `op`, then the key they are merged by
	vector<unique_ptr<Expression>> columns;
	for (idx_t i = 0; i < old_bindings.size(); i++) {
		columns.push_back(make_uniq<BoundColumnRefExpression>(types[i], old_bindings[i]));
	}
	const auto key_column = columns.size();
	columns.push_back(std::move(key));
	auto keyed = make_uniq<LogicalProjection>(input.optimizer.binder.GenerateTableIndex(), std::move(columns));
	chain.push_back(std::move(order));
	if (!ExtendStage(scan->stages.back(), gather.table_index, std::move(chain), std::move(keyed), why)) {
		Note("no-shuffle-extend", why);
		return false;
	}
	OrderSpec by_key;
	by_key.column = key_column;
	scan->gather_order = {by_key};
	scan->gather_limit = 0;
	scan->gather_offset = 0;
	// (`op` is replaced below: what is noted about its orders is taken now)
	const auto &orders = op->Cast<LogicalOrder>().orders;
	string order_text;
	for (auto &node : orders) {
		order_text += (order_text.empty() ? "" : ", ") + node.ToString();
	}
	const auto gather_detail = OrderedGatherDetail(orders, 0, 0);
	scan->gather_order_text = order_text;
	auto extended = MakeGather(scan, std::move(types), input.optimizer.binder.GenerateTableIndex());
	extended->function.order_preservation_type = OrderPreservationType::FIXED_ORDER;
	if (op->has_estimated_cardinality) {
		extended->SetEstimatedCardinality(op->estimated_cardinality);
	}
	auto new_bindings = extended->GetColumnBindings();
	D_ASSERT(old_bindings.size() == new_bindings.size());
	extended_scans.insert(scan.get());
	const bool is_root = extend_plan.get() == op.get();
	op = std::move(extended);
	if (is_root) {
		extend_plan = op.get();
	}
	ColumnBindingReplacer bindings;
	bindings.AddReplacements(old_bindings, new_bindings);
	bindings.VisitOperator(*extend_plan);
	Note("shuffle-extended", detail + "order");
	Note("ordered-gather", gather_detail);
	return true;
}

bool Cutter::TryExtendShuffleChain(unique_ptr<LogicalOperator> &top) {
	// from the top of the chain down to the gather
	vector<reference<unique_ptr<LogicalOperator>>> slots;
	reference<unique_ptr<LogicalOperator>> below = top;
	while (IsChainLink(*below.get())) {
		slots.push_back(below);
		below = below.get()->children[0];
	}
	if (slots.empty() || below.get()->type != LogicalOperatorType::LOGICAL_GET) {
		return false;
	}
	auto &gather = below.get()->Cast<LogicalGet>();
	auto scan = GatherScan(gather);
	if (!scan || !scan->Exchanges() || extended_scans.count(scan.get()) > 0) {
		return false;
	}
	// The operator on this chain may have said the same when it could not take the chain along.
	auto note_once = [&](const string &detail) {
		for (auto &note : notes) {
			if (note.kind == "no-shuffle-extend" && note.detail == detail) {
				return;
			}
		}
		Note("no-shuffle-extend", detail);
	};
	string why;
	vector<unique_ptr<LogicalOperator>> chain;
	// how many links, from the gather, end in the highest filter the workers can run
	idx_t keep = 0;
	for (idx_t i = slots.size(); i-- > 0;) {
		auto copy = CopyLink(*slots[i].get());
		if (!WorkersCanEvaluate(*copy, false, why)) {
			if (keep > 0) {
				break;
			}
			// Nothing goes to the workers: worth a word only when a filter stays here because of this link.
			for (idx_t above = 0; above <= i; above++) {
				if (slots[above].get()->type == LogicalOperatorType::LOGICAL_FILTER) {
					note_once(PartName(*copy) + ": " + why);
					break;
				}
			}
			return false;
		}
		chain.push_back(std::move(copy));
		if (chain.back()->type == LogicalOperatorType::LOGICAL_FILTER) {
			keep = chain.size();
		}
	}
	if (keep == 0) {
		return false;
	}
	chain.erase(chain.begin() + NumericCast<int64_t>(keep), chain.end());
	string detail;
	for (auto &link : chain) {
		detail += (detail.empty() ? "" : ", ") + PartName(*link);
	}
	auto filter = std::move(chain.back());
	chain.pop_back();
	if (!ExtendStage(scan->stages.back(), gather.table_index, std::move(chain), std::move(filter), why)) {
		note_once(why);
		return false;
	}
	// The gather returns what that filter returned; the links above it stay where they are.
	auto &slot = slots[slots.size() - keep].get();
	auto old_bindings = slot->GetColumnBindings();
	auto extended = MakeGather(scan, scan->Root().output_types, input.optimizer.binder.GenerateTableIndex());
	if (slot->has_estimated_cardinality) {
		extended->SetEstimatedCardinality(slot->estimated_cardinality);
	}
	auto new_bindings = extended->GetColumnBindings();
	D_ASSERT(old_bindings.size() == new_bindings.size());
	extended_scans.insert(scan.get());
	const bool is_root = extend_plan.get() == slot.get();
	slot = std::move(extended);
	if (is_root) {
		extend_plan = slot.get();
	}
	ColumnBindingReplacer bindings;
	bindings.AddReplacements(old_bindings, new_bindings);
	bindings.VisitOperator(*extend_plan);
	Note("shuffle-extended", detail);
	return true;
}

namespace {

//! Children first: the chain an operator sits on is then what the extensions below it left
void ExtendBottomUp(Cutter &cutter, unique_ptr<LogicalOperator> &op) {
	for (auto &child : op->children) {
		ExtendBottomUp(cutter, child);
	}
	bool extended;
	if (op->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		extended = cutter.TryExtendShuffleAggregate(op);
	} else if (op->type == LogicalOperatorType::LOGICAL_ORDER_BY) {
		extended = cutter.TryExtendOrdered(op);
	} else {
		extended = cutter.TryExtendShuffle(op);
	}
	// A link is part of the chain of what is above it; any other operator is where the chains below it end.
	if (extended || IsChainLink(*op)) {
		return;
	}
	for (auto &child : op->children) {
		cutter.TryExtendShuffleChain(child);
	}
}

} // namespace

void Cutter::ExtendShuffles(unique_ptr<LogicalOperator> &plan) {
	if (!shuffle_aggregate && !stage_graph) {
		return;
	}
	extend_plan = plan.get();
	ExtendBottomUp(*this, plan);
	TryExtendShuffleChain(plan);
	extend_plan = nullptr;
}

} // namespace skein
