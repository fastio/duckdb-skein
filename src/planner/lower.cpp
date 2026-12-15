// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// The plan the search chose, put back together as a plan of DuckDB.
//
// The operators of the statement are taken apart, and the chosen plan is walked from its leaves up: a node that came
// from an operator gets that operator back, with what its inputs became below it; a node a rule made (the halves of
// a two-phase aggregate, the part of a top-n the workers run) is built here. An exchange ends a region of the plan:
// the region at the root stays on this node, every other one is the plan of a stage, and the exchange is the leaf
// that reads the stage where its rows go. A gather into the region at the root is the leaf of a distributed scan
// with all the stages below it.
//
// What a leaf that reads a stage returns has other bindings than what the stage computed. Every subtree carries
// the bindings its columns have now by those they had in the statement, and an operator is rebound when it is put
// above its inputs.
//===----------------------------------------------------------------------===//

#include "duckdb/common/enums/join_type.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/column_binding_map.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_distinct.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_order.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"
#include "duckdb/planner/operator/logical_top_n.hpp"
#include "duckdb/planner/operator/logical_window.hpp"
#include "skein/errors.hpp"
#include "skein/exec/exchange.hpp"
#include "skein/planner/cascades.hpp"
#include "skein/planner/aggregate_split.hpp"
#include "skein/planner/planning.hpp"
#include "skein/planner/rank_prune.hpp"
#include "skein/planner/scans.hpp"
#include "skein/planner/stages.hpp"
#include "skein/planner/plan_codec.hpp"
#include "skein/planner/plan_helpers.hpp"
#include "skein/settings.hpp"

namespace skein {

using namespace duckdb; // NOLINT

namespace {

//! What a task that reads a BROADCAST takes of it while it waits for a runtime filter of that side, so that the
//! stage that sends it can end. Past it the senders wait, and the task runs without the filter once its wait is over.
constexpr idx_t BROADCAST_HOLD_BYTES = idx_t(2) * 1024 * 1024 * 1024;

idx_t BroadcastHoldBytes(ClientContext &context) {
	const auto testing = UBigIntSetting(context, "skein_test_broadcast_hold_bytes", 0);
	return testing > 0 ? testing : BROADCAST_HOLD_BYTES;
}

//! The binding a column has now, by the one it had in the statement
using BindingMap = column_binding_map_t<ColumnBinding>;

//! Rebinds the expressions of one operator, not those of its inputs
class MapReplacer : public LogicalOperatorVisitor {
public:
	explicit MapReplacer(const BindingMap &map_p) : map(map_p) {
	}

	void Apply(LogicalOperator &op) {
		if (!map.empty()) {
			VisitOperatorExpressions(op);
		}
	}
	void Apply(unique_ptr<Expression> &expr) {
		if (!map.empty()) {
			VisitExpression(&expr);
		}
	}

protected:
	unique_ptr<Expression> VisitReplace(BoundColumnRefExpression &expr, unique_ptr<Expression> *) override {
		auto entry = map.find(expr.Binding());
		if (entry != map.end()) {
			expr.BindingMutable() = entry->second;
		}
		return nullptr;
	}

private:
	const BindingMap &map;
};

//! Puts what a projection computes in the place of the references to its columns
class ProjectionInliner : public LogicalOperatorVisitor {
public:
	explicit ProjectionInliner(const LogicalProjection &projection_p) : projection(projection_p) {
	}

	void Apply(LogicalOperator &op) {
		VisitOperatorExpressions(op);
	}

protected:
	unique_ptr<Expression> VisitReplace(BoundColumnRefExpression &expr, unique_ptr<Expression> *) override {
		auto &binding = expr.Binding();
		if (binding.table_index != projection.table_index ||
		    binding.column_index.GetIndex() >= projection.expressions.size()) {
			return nullptr;
		}
		return projection.expressions[binding.column_index.GetIndex()]->Copy();
	}

private:
	const LogicalProjection &projection;
};

//! A window whose rank is bounded, and the exchange that brings its rows
struct RankPrune {
	const LogicalWindow *window = nullptr;
	idx_t bound = 0;
	//! The projections between the two, the one right below the window first
	vector<const LogicalProjection *> projections;
};

//! A part of the plan that is put together
struct Lowered {
	unique_ptr<LogicalOperator> op;
	BindingMap map;
	//! Not 0: what `op` returns is what the worker half of the aggregate of this origin does, the states and all
	uint64_t partial = 0;
};

//! The nodes of the chosen plan between exchanges: what runs in one place
struct Region {
	//! The region at the root: it stays on this node
	bool initiator = false;
	//! One task runs it
	bool single = false;
	//! The distributed scan its stage is of; none for the region at the root
	shared_ptr<DistributedScan> scan;
	PlanStage stage;
};

optional_idx PositionOf(const vector<ColumnBinding> &bindings, const ColumnBinding &binding) {
	for (idx_t i = 0; i < bindings.size(); i++) {
		if (bindings[i] == binding) {
			return i;
		}
	}
	return optional_idx();
}

//! The columns `from` are `to` from here on: `map` leads to the new ones, and loses what is returned no more
void Rebind(BindingMap &map, const vector<ColumnBinding> &from, const vector<ColumnBinding> &to) {
	BindingMap forward;
	for (idx_t i = 0; i < from.size(); i++) {
		forward.emplace(from[i], to[i]);
	}
	BindingMap result;
	for (auto &entry : map) {
		auto moved = forward.find(entry.second);
		if (moved != forward.end()) {
			result[entry.first] = moved->second;
		}
	}
	for (auto &entry : forward) {
		result[entry.first] = entry.second;
	}
	map = std::move(result);
}

void MergeMaps(BindingMap &into, const BindingMap &from) {
	for (auto &entry : from) {
		into[entry.first] = entry.second;
	}
}

//! The join with its inputs the other way around, as DuckDB's optimizer turns one (FlipChildren)
void FlipJoin(LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
		std::swap(op.children[0], op.children[1]);
		return;
	}
	auto &join = op.Cast<LogicalComparisonJoin>();
	if (join.join_type != JoinType::INNER && !HasInverseJoinType(join.join_type)) {
		// (the join stays as it is: what the search swapped is which side is read first, and a join that cannot
		// be turned returns the same rows either way)
		return;
	}
	std::swap(op.children[0], op.children[1]);
	join.join_type = InverseJoinType(join.join_type);
	for (idx_t i = 0; i < join.conditions.size(); i++) {
		auto &condition = join.conditions[i];
		if (condition.IsComparison()) {
			auto left = condition.RightReference()->Copy();
			auto right = condition.LeftReference()->Copy();
			const auto comparison = FlipComparisonExpression(condition.GetComparisonType());
			join.conditions[i] = JoinCondition(std::move(left), std::move(right), comparison);
		}
	}
	std::swap(join.left_projection_map, join.right_projection_map);
	// (what the join would tell the scans of its probe side was found for the other side)
	join.filter_pushdown.reset();
}

const char *KindName(ExchangeKind kind) {
	switch (kind) {
	case ExchangeKind::HASH:
		return "HASH";
	case ExchangeKind::BROADCAST:
		return "BROADCAST";
	case ExchangeKind::GATHER:
		return "GATHER";
	case ExchangeKind::FORWARD:
		return "FORWARD";
	case ExchangeKind::ROUND_ROBIN:
		return "ROUND_ROBIN";
	default:
		return "?";
	}
}

class Lowering {
public:
	Lowering(OptimizerExtensionInput &input_p, Planning &planning_p, const Ingestion &ingestion_p)
	    : input(input_p), context(input_p.context), planning(planning_p), ingestion(ingestion_p) {
		for (idx_t i = 0; i < ingestion.Operators().size(); i++) {
			auto &origin = ingestion.Operators()[i];
			if (origin.opaque) {
				opaque.insert(&origin.op.get());
			}
		}
		for (auto &synthetic : ingestion.Synthetics()) {
			for (idx_t i = 0; i < synthetic.bindings.size(); i++) {
				computed.emplace(synthetic.bindings[i], synthetic.expressions[i].get());
			}
		}
	}

	//! Takes the operators below `slot` apart: each is kept on its own, without its inputs. What a leaf of the
	//! steps stands for stays whole.
	void Disassemble(unique_ptr<LogicalOperator> &slot) {
		auto &op = *slot;
		if (!opaque.count(&op)) {
			for (auto &child : op.children) {
				Disassemble(child);
			}
			op.children.clear();
		}
		parts[&op] = std::move(slot);
	}

	//! The body of the CTE `cte_index`, `name`, runs as stages of the distributed scan that reads it
	void StageCte(idx_t cte_index, const string &name, const LoweringInput &body) {
		auto &cte = ctes[cte_index];
		cte.name = name;
		cte.body = &body;
	}

	//! The plan of DuckDB for `root`, which returns the columns of the header of `root` in their order
	unique_ptr<LogicalOperator> LowerPlan(const cascades::PlanNode &root, const cascades::Memo &memo_p,
	                                      BindingMap &map) {
		memo = &memo_p;
		Region region;
		region.initiator = true;
		auto lowered = Lower(root, region);
		if (lowered.partial != 0) {
			throw CutRefusedException("the plan returns the states of an aggregate");
		}
		Conform(lowered, root.step->output_header);
		MergeMaps(map, lowered.map);
		return std::move(lowered.op);
	}

	unique_ptr<LogicalOperator> Take(LogicalOperator &op) {
		auto entry = parts.find(&op);
		if (entry == parts.end() || !entry->second) {
			throw InternalException("skein cascades: the operator %s is in the chosen plan twice", op.GetName());
		}
		auto result = std::move(entry->second);
		parts.erase(entry);
		return result;
	}

	//! What says how the statement runs, for skein_last_cuts()
	vector<CutNote> notes;

private:
	//===--------------------------------------------------------------------===//
	// The chosen plan
	//===--------------------------------------------------------------------===//
	cascades::GroupExpressionPtr ExpressionOf(const cascades::PlanNode &node) const {
		if (node.group_id == cascades::INVALID_GROUP_ID) {
			return nullptr;
		}
		auto group = memo->GetGroup(node.group_id);
		return node.physical_index < group->physical_expressions.size()
		           ? group->physical_expressions[node.physical_index]
		           : nullptr;
	}

	//! The properties of the node, or of the first one below it that has some (plan extraction adds nodes without)
	const cascades::ExpressionProperties &PropertiesOf(const cascades::PlanNode &node) const {
		reference<const cascades::PlanNode> current(node);
		while (true) {
			auto expression = ExpressionOf(current.get());
			if (expression) {
				return expression->properties;
			}
			if (current.get().children.size() != 1) {
				throw InternalException("skein cascades: a node of the chosen plan has no properties");
			}
			current = *current.get().children[0];
		}
	}

	bool IsClusterRead(const cascades::PlanNode &node) const {
		if (node.step->kind != cascades::StepKind::READ) {
			return false;
		}
		auto origin = ingestion.FindOperator(node.step->origin);
		return origin && origin->op.get().type == LogicalOperatorType::LOGICAL_GET && IsClusterScan(origin->op.get());
	}

	//! A read whose splits the tasks of its stage share
	bool IsParallelRead(const cascades::PlanNode &node) const {
		if (!IsClusterRead(node)) {
			return false;
		}
		auto &distribution = PropertiesOf(node).distribution;
		return distribution.node_count > 1 && !distribution.is_replicated;
	}

	void Describe(const cascades::PlanNode &node) {
		auto &step = *node.step;
		auto expression = ExpressionOf(node);
		CutNote note;
		note.kind = "cascades-" + StringUtil::Lower(step.serialization_name);
		note.detail = step.description.empty() ? step.serialization_name : step.description;
		if (expression && expression->strategy && !StringUtil::StartsWith(note.detail, expression->strategy->name)) {
			note.detail = string(expression->strategy->name) + " " + note.detail;
		}
		if (expression) {
			note.detail += " " + expression->properties.Dump();
		}
		note.detail = ingestion.WithDisplayNames(note.detail);
		notes.push_back(std::move(note));
	}

	//===--------------------------------------------------------------------===//
	// Columns
	//===--------------------------------------------------------------------===//
	ColumnBinding BindingOf(const string &name) const {
		ColumnBinding binding;
		if (!ingestion.FindBinding(name, binding)) {
			throw InternalException("skein cascades: the column %s of the chosen plan has no binding", name);
		}
		return binding;
	}

	static ColumnBinding Current(const BindingMap &map, const ColumnBinding &binding) {
		auto entry = map.find(binding);
		return entry == map.end() ? binding : entry->second;
	}

	//! Makes `lowered` return the columns of `header`, in their order. A column of the header that is computed
	//! where it is used (a key of a join or of an aggregate) is none of them.
	void Conform(Lowered &lowered, const cascades::Header &header) {
		if (lowered.partial != 0) {
			return;
		}
		lowered.op->ResolveOperatorTypes();
		const auto bindings = lowered.op->GetColumnBindings();
		vector<idx_t> positions;
		for (auto &column : header) {
			const auto binding = BindingOf(column.name);
			const auto position = PositionOf(bindings, Current(lowered.map, binding));
			if (!position.IsValid()) {
				if (computed.count(binding)) {
					continue;
				}
				throw CutRefusedException("the column %s is not returned where the chosen plan reads it",
				                          ingestion.DisplayName(column.name));
			}
			positions.push_back(position.GetIndex());
		}
		bool same = positions.size() == bindings.size();
		for (idx_t i = 0; same && i < positions.size(); i++) {
			same = positions[i] == i;
		}
		if (same) {
			return;
		}
		vector<unique_ptr<Expression>> select_list;
		vector<ColumnBinding> from;
		for (auto position : positions) {
			select_list.push_back(make_uniq<BoundColumnRefExpression>(lowered.op->types[position], bindings[position]));
			from.push_back(bindings[position]);
		}
		auto projection =
		    make_uniq<LogicalProjection>(input.optimizer.binder.GenerateTableIndex(), std::move(select_list));
		if (lowered.op->has_estimated_cardinality) {
			projection->SetEstimatedCardinality(lowered.op->estimated_cardinality);
		}
		projection->children.push_back(std::move(lowered.op));
		projection->ResolveOperatorTypes();
		Rebind(lowered.map, from, projection->GetColumnBindings());
		lowered.op = std::move(projection);
	}

	//===--------------------------------------------------------------------===//
	// Stages
	//===--------------------------------------------------------------------===//
	//! An operator that a stage runs: the workers have to be able to
	void Shipped(LogicalOperator &op, const Region &region) {
		if (region.initiator) {
			return;
		}
		string why;
		if (!WorkersCanEvaluate(planning, op, false, why)) {
			throw CutRefusedException(why);
		}
	}

	//! Finds the reads of the region below `node` whose splits the tasks share. A stage has one such scan, and
	//! then reads nothing but what is broadcast to it: every other one becomes a stage of its own, with the
	//! filters and projections right above it, that hands its rows on task by task.
	void FindReads(const cascades::PlanNode &node, optional_ptr<const cascades::PlanNode> chain,
	               vector<const cascades::PlanNode *> &reads, bool &other_inputs) const {
		auto &step = *node.step;
		if (step.kind == cascades::StepKind::EXCHANGE) {
			other_inputs = other_inputs || step.exchange.kind != cascades::ExchangeKind::BROADCAST;
			return;
		}
		if (IsParallelRead(node)) {
			reads.push_back(chain ? chain.get() : &node);
			return;
		}
		if (StagedCteOf(node)) {
			// (what the stage of the CTE's body hands its tasks)
			other_inputs = true;
			return;
		}
		const bool link = node.children.size() == 1 &&
		                  (step.kind == cascades::StepKind::FILTER || step.kind == cascades::StepKind::EXPRESSION);
		for (auto &child : node.children) {
			FindReads(*child, link ? (chain ? chain.get() : &node) : nullptr, reads, other_inputs);
		}
	}

	void PrepareRegion(const cascades::PlanNode &top) {
		vector<const cascades::PlanNode *> reads;
		bool other_inputs = false;
		FindReads(top, nullptr, reads, other_inputs);
		if (reads.size() > 1 || (reads.size() == 1 && other_inputs)) {
			for (auto read : reads) {
				// (a region that is such a read and no more is its stage already)
				if (read != &top) {
					forwarded.insert(read);
				}
			}
		}
	}

	shared_ptr<DistributedScan> NewScan() {
		auto scan = make_shared_ptr<DistributedScan>();
		// (the workers link the joins of a stage to the scans they filter)
		scan->join_filters = planning.runtime_filters;
		return scan;
	}

	//! What runs once the stages of `scan` are known: the filters that a join gives the scan of another stage while
	//! the statement runs, and the stages that wait for them
	void AssignFilters(DistributedScan &scan) {
		auto plans = stage_plans.find(&scan);
		vector<reference<LogicalOperator>> of_stages;
		if (plans != stage_plans.end()) {
			for (auto &plan : plans->second) {
				of_stages.push_back(*plan);
			}
		}
		AssignRuntimeFilters(planning, scan, staged, of_stages);
		// The joins of this node tell the scan of the last stage what they know when it starts, when that is the
		// scan the gather starts with (DistributedScan::FirstScan)
		auto &last = scan.stages.back();
		if (planning.runtime_filters && last.scan && scan.FirstScan().get() == last.scan.get()) {
			for (auto &entry : staged) {
				auto &get = entry.original.get();
				if (get.table_index.index == last.scan->scan_table_index) {
					last.scan->runtime_filters = get.dynamic_filters;
				}
			}
		}
		stage_plans.erase(&scan);
	}

	//! The distributed scan is complete: its last stage returns to this node
	void FinishScan(DistributedScan &scan) {
		scan.cut_kind = "cascades";
		auto first = scan.FirstScan();
		scan.scan_id = first ? first->scan_id : "cascades-" + std::to_string(scans);
		scans++;
		AssignFilters(scan);
		for (idx_t s = 0; s < scan.stages.size(); s++) {
			auto &stage = scan.stages[s];
			string detail = scan.scan_id + " stage " + std::to_string(s) + ": ";
			detail += stage.single ? "one task" : "a task per node";
			if (stage.scan) {
				detail += ", shares the splits of " + stage.scan->table_location;
			}
			for (auto &broadcast : stage.broadcasts) {
				detail += ", reads all of " + broadcast.table_location;
			}
			CutNote note;
			note.kind = "cascades-stage";
			note.detail = std::move(detail);
			notes.push_back(std::move(note));
		}
		for (auto &exchange : scan.exchanges) {
			string detail = scan.scan_id + " " + KindName(exchange.kind);
			if (!exchange.key_names.empty()) {
				detail += " by " + StringUtil::Join(exchange.key_names, ", ");
			}
			detail +=
			    ": stage " + std::to_string(exchange.producer) + " to " +
			    (exchange.consumer == INITIATOR_STAGE ? "this node" : "stage " + std::to_string(exchange.consumer));
			if (exchange.consumer == INITIATOR_STAGE && !scan.gather_order.empty()) {
				detail += ", merged by " + scan.gather_order_text;
			} else if (!exchange.order.empty()) {
				detail += ", merged by " + exchange.order_text;
			}
			CutNote note;
			note.kind = "cascades-exchange";
			note.detail = std::move(detail);
			notes.push_back(std::move(note));
		}
		NoteBroadcasts(planning, scan);
		planning.cuts++;
	}

	//! Whether a stage that a task per node runs gives each of them rows of its own
	bool IsPartitioned(const Region &region) const {
		if (region.stage.scan) {
			return true;
		}
		for (auto exchange : region.stage.inputs) {
			const auto kind = region.scan->exchanges[exchange].kind;
			if (kind == ExchangeKind::HASH || kind == ExchangeKind::FORWARD || kind == ExchangeKind::ROUND_ROBIN) {
				return true;
			}
		}
		return false;
	}

	//! The bucket that Iceberg puts the value of `key` in, for the buckets called `hash` (BucketHashName), as a
	//! BIGINT: what an exchange by bucket spreads the rows by
	unique_ptr<Expression> IcebergBucketOf(unique_ptr<Expression> key, const string &hash) {
		const auto close = hash.find("]:");
		if (!StringUtil::StartsWith(hash, "iceberg_bucket[") || close == string::npos ||
		    hash.substr(close + 2) != key->GetReturnType().ToString()) {
			throw CutRefusedException("the rows of a stage are spread by %s of a %s", hash,
			                          key->GetReturnType().ToString());
		}
		const auto count = std::stoll(hash.substr(15, close - 15));
		vector<unique_ptr<Expression>> children;
		children.push_back(make_uniq<BoundConstantExpression>(Value::INTEGER(NumericCast<int32_t>(count))));
		children.push_back(std::move(key));
		ErrorData error;
		FunctionBinder binder(context);
		auto bucket =
		    binder.BindScalarFunction(Identifier::DefaultSchema(), "iceberg_bucket", std::move(children), error);
		if (!bucket) {
			throw CutRefusedException("the rows of a stage are spread by %s: %s", hash, error.RawMessage());
		}
		return BoundCastExpression::AddCastToType(context, std::move(bucket), LogicalType::BIGINT);
	}

	//! `lowered` is all of a stage: seals it, and returns what reads it in `consumer`
	//! `merged_by`: its last column is the key its rows are sorted by (OrderForMerge), and what reads the stage
	//! (this node, or the one task of a stage) merges what the tasks return by it; the text says the order
	Lowered FinishStage(Lowered lowered, Region &producer, Region &consumer, ExchangeKind kind,
	                    const cascades::ExchangeInfo *info, double rows, const string *merged_by = nullptr) {
		auto &top = lowered.op;
		top->ResolveOperatorTypes();
		const auto bindings = top->GetColumnBindings();
		const idx_t column_count = bindings.size() - (merged_by ? 1 : 0);

		// The columns the rows are spread by. One that is computed where it is used, or hashed as another type,
		// is computed here as a column more, which the reader drops.
		vector<idx_t> keys;
		vector<string> key_names;
		bool by_bucket = false;
		if (kind == ExchangeKind::HASH) {
			vector<unique_ptr<Expression>> added;
			for (idx_t k = 0; k < info->keys.size(); k++) {
				auto &name = info->keys[k];
				const auto binding = BindingOf(name);
				const auto position = PositionOf(bindings, Current(lowered.map, binding));
				unique_ptr<Expression> key;
				if (position.IsValid()) {
					key = make_uniq<BoundColumnRefExpression>(top->types[position.GetIndex()],
					                                          bindings[position.GetIndex()]);
				} else {
					auto expression = computed.find(binding);
					if (expression == computed.end()) {
						throw CutRefusedException("the rows of a stage are spread by %s, which it does not return",
						                          ingestion.DisplayName(name));
					}
					key = expression->second->Copy();
					MapReplacer(lowered.map).Apply(key);
				}
				if (k < info->hash_types.size() && StringUtil::StartsWith(info->hash_types[k], "iceberg_")) {
					// The rows go where the files of their bucket are read: the key is the bucket Iceberg puts
					// the value in
					key = IcebergBucketOf(std::move(key), info->hash_types[k]);
					by_bucket = true;
				} else if (k < info->hash_types.size() && !info->hash_types[k].empty() &&
				           info->hash_types[k] != key->GetReturnType().ToString()) {
					key = BoundCastExpression::AddCastToType(
					    context, std::move(key), TransformStringToLogicalType(info->hash_types[k], context));
				}
				key_names.push_back(ingestion.DisplayName(name));
				if (key->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
					keys.push_back(position.GetIndex());
				} else {
					keys.push_back(column_count + added.size());
					added.push_back(std::move(key));
				}
			}
			if (!added.empty()) {
				if (lowered.partial != 0) {
					throw CutRefusedException("the states of an aggregate are spread by a key that is computed");
				}
				vector<unique_ptr<Expression>> select_list;
				for (idx_t i = 0; i < column_count; i++) {
					select_list.push_back(make_uniq<BoundColumnRefExpression>(top->types[i], bindings[i]));
				}
				for (auto &key : added) {
					select_list.push_back(std::move(key));
				}
				auto projection =
				    make_uniq<LogicalProjection>(input.optimizer.binder.GenerateTableIndex(), std::move(select_list));
				projection->children.push_back(std::move(top));
				top = std::move(projection);
				Shipped(*top, producer);
				top->ResolveOperatorTypes();
			}
		}

		producer.stage.single = producer.single;
		if (!producer.single && !IsPartitioned(producer)) {
			throw CutRefusedException("every task of a stage would return all of its rows");
		}
		// (what a worker would refuse is refused here, where the statement can still run on this node)
		CheckWorkerPlan(*top, "a worker");
		SealStage(planning, *top, producer.stage);
		if (!producer.single) {
			// (a task per node, whatever it returns)
			producer.stage.estimated_rows = optional_idx();
		}
		const auto types = top->types;
		auto &scan = *producer.scan;
		// (kept until the scan is complete: the joins of the stages are looked at then)
		stage_plans[&scan].push_back(std::move(lowered.op));
		const idx_t stage_index = AddStage(scan, std::move(producer.stage));

		// What reads it. The states of an aggregate cross as their layouts: what merges them reads those, under
		// the table index it was made for; anything else gets them back as states.
		auto &binder = input.optimizer.binder;
		TableIndex reader_index;
		if (lowered.partial != 0) {
			auto &split = splits[lowered.partial];
			if (split.crossed) {
				throw CutRefusedException("the states of an aggregate cross two exchanges");
			}
			split.crossed = true;
			reader_index = split.split->gather_index;
		} else {
			reader_index = binder.GenerateTableIndex();
		}
		unique_ptr<LogicalOperator> reader;
		if (consumer.initiator) {
			AddExchange(scan, stage_index, INITIATOR_STAGE, ExchangeKind::GATHER);
			auto gathered = types;
			if (merged_by) {
				// (the gather returns the columns before the key)
				OrderSpec by_key;
				by_key.column = column_count;
				scan.gather_order = {by_key};
				scan.gather_order_text = *merged_by;
				gathered.resize(column_count);
			}
			FinishScan(scan);
			auto gather = MakeGather(planning, producer.scan, StateLayouts(gathered), reader_index);
			if (merged_by) {
				gather->function.order_preservation_type = OrderPreservationType::FIXED_ORDER;
			}
			reader = std::move(gather);
		} else {
			const auto keys_count = keys.size();
			const auto exchange =
			    AddExchange(scan, stage_index, INITIATOR_STAGE, kind, std::move(keys), std::move(key_names),
			                kind == ExchangeKind::BROADCAST ? BroadcastHoldBytes(context) : 0);
			consumer.stage.inputs.push_back(exchange);
			if (by_bucket) {
				if (keys_count != 1) {
					throw CutRefusedException("the rows of a stage are spread by the buckets of several keys");
				}
				scan.exchanges[exchange].by_bucket = true;
			}
			auto read = types;
			if (merged_by) {
				// (the scan returns the columns before the key)
				OrderSpec by_key;
				by_key.column = column_count;
				scan.exchanges[exchange].order = {by_key};
				scan.exchanges[exchange].order_text = *merged_by;
				read.resize(column_count);
			}
			reader = MakeExchangeScan(exchange, StateLayouts(read), reader_index, merged_by != nullptr);
		}
		const auto cardinality = rows >= 0 && rows < 1e18 ? static_cast<idx_t>(rows) : idx_t(0);
		reader->SetEstimatedCardinality(cardinality);

		Lowered result;
		result.partial = lowered.partial;
		if (lowered.partial == 0) {
			vector<LogicalType> returned(types.begin(), types.begin() + NumericCast<int64_t>(column_count));
			auto restorer = StateRestorer(planning, returned, reader_index, !merged_by && types.size() > column_count);
			if (restorer) {
				restorer->children.push_back(std::move(reader));
				restorer->SetEstimatedCardinality(cardinality);
				restorer->ResolveOperatorTypes();
				reader = std::move(restorer);
			}
		}
		auto returned_bindings = reader->GetColumnBindings();
		returned_bindings.resize(column_count);
		result.map = std::move(lowered.map);
		vector<ColumnBinding> returned_from(bindings.begin(), bindings.begin() + NumericCast<int64_t>(column_count));
		Rebind(result.map, returned_from, returned_bindings);
		result.op = std::move(reader);
		return result;
	}

	Lowered LowerExchange(const cascades::PlanNode &node, Region &consumer) {
		// An exchange right above another: the stage below writes what the upper one asks for
		reference<const cascades::PlanNode> below = *node.children[0];
		while (below.get().step->kind == cascades::StepKind::EXCHANGE) {
			below = *below.get().children[0];
		}
		auto &info = node.step->exchange;
		if (consumer.initiator && IsLocalCteRead(below.get())) {
			// The search had the rows of the CTE on the nodes and gathered them for this reader; they come to this
			// node once, for all its readers (PlaceCtes)
			return Lower(below.get(), consumer);
		}
		ExchangeKind kind;
		if (consumer.initiator || consumer.single) {
			// (one reader, which gets every row)
			kind = ExchangeKind::GATHER;
		} else {
			switch (info.kind) {
			case cascades::ExchangeKind::BROADCAST:
				kind = ExchangeKind::BROADCAST;
				break;
			case cascades::ExchangeKind::SHUFFLE:
			case cascades::ExchangeKind::SCATTER:
				kind = info.keys.empty() ? ExchangeKind::ROUND_ROBIN : ExchangeKind::HASH;
				break;
			default:
				throw CutRefusedException("a gather into a stage that a task per node runs");
			}
		}
		// The order the exchange keeps is that of an ORDER BY. What reads all of its rows merges what the tasks
		// return sorted: this node, or the one task of a stage.
		const bool ordered =
		    info.maintains_sort && !PropertiesOf(node).sorting_for_window && &node != sorted_above.get();
		if (ordered && kind != ExchangeKind::GATHER) {
			throw CutRefusedException("an exchange that keeps the order of its rows goes to a stage that a task "
			                          "per node runs");
		}
		if (!ordered && StagedCteOf(below.get())) {
			// The last stage of the CTE's body writes what the exchange asks for
			Lowered direct;
			if (ReadCteThrough(below.get(), node, consumer, kind, direct)) {
				return direct;
			}
		}
		Region producer;
		producer.scan = consumer.initiator ? NewScan() : consumer.scan;
		auto &distribution = PropertiesOf(below.get()).distribution;
		// (of rows every node has, one task returns them all)
		producer.single = distribution.node_count <= 1 || distribution.is_replicated;
		PrepareRegion(below.get());
		auto lowered = Lower(below.get(), producer);
		PruneRanks(node, lowered, producer);
		string order_text;
		const bool merged = ordered && lowered.partial == 0 &&
		                    OrderForMerge(lowered, info.maintain_sort, producer, consumer, order_text);
		auto result =
		    FinishStage(std::move(lowered), producer, consumer, kind, &info, node.rows, merged ? &order_text : nullptr);
		if (ordered && !merged && result.partial == 0) {
			// (no key to merge by: the rows are sorted where they arrive)
			AddOrder(result, info.maintain_sort, consumer, true);
		}
		return result;
	}

	//! A read that is a stage of its own, which hands its rows to `consumer` task by task
	Lowered LowerForwarded(const cascades::PlanNode &node, Region &consumer) {
		Region producer;
		producer.scan = consumer.scan;
		auto lowered = Lower(node, producer);
		return FinishStage(std::move(lowered), producer, consumer, ExchangeKind::FORWARD, nullptr, node.rows);
	}

	//===--------------------------------------------------------------------===//
	// Operators
	//===--------------------------------------------------------------------===//
	//! An ORDER BY by `sorting` above `lowered`: the search asked for the rows in that order where an ORDER BY of
	//! the statement was
	void AddOrder(Lowered &lowered, const cascades::SortDescription &sorting, const Region &region, bool gathered) {
		auto order = make_uniq<LogicalOrder>(MakeOrders(lowered, sorting));
		if (lowered.op->has_estimated_cardinality) {
			order->SetEstimatedCardinality(lowered.op->estimated_cardinality);
		}
		order->children.push_back(std::move(lowered.op));
		Shipped(*order, region);
		lowered.op = std::move(order);
		CutNote note;
		note.kind = "cascades-sorting";
		note.detail = "ORDER BY " + ingestion.WithDisplayNames(cascades::DumpSortDescription(sorting)) +
		              (region.initiator ? " on this node" : " in a stage") +
		              (gathered ? ", of rows a gather brings" : "");
		notes.push_back(std::move(note));
	}

	//! The rows of `lowered` sorted by `sorting`, with a column more that they compare by as by `sorting`: what a
	//! task returns of a stage whose rows this node merges. False, and nothing changed, when there is no such key
	//! or the workers cannot compute it. `text` gets the order as the statement would have it.
	bool OrderForMerge(Lowered &lowered, const cascades::SortDescription &sorting, const Region &region,
	                   const Region &consumer, string &text) {
		auto orders = MakeOrders(lowered, sorting);
		auto key = TryMakeSortKey(context, orders);
		if (!key) {
			return false;
		}
		const auto bindings = lowered.op->GetColumnBindings();
		vector<unique_ptr<Expression>> columns;
		for (idx_t i = 0; i < bindings.size(); i++) {
			columns.push_back(make_uniq<BoundColumnRefExpression>(lowered.op->types[i], bindings[i]));
		}
		columns.push_back(std::move(key));
		text = ingestion.WithDisplayNames(cascades::DumpSortDescription(sorting));
		auto order = make_uniq<LogicalOrder>(std::move(orders));
		auto keyed = make_uniq<LogicalProjection>(input.optimizer.binder.GenerateTableIndex(), std::move(columns));
		string why;
		if (!WorkersCanEvaluate(planning, *order, false, why) || !WorkersCanEvaluate(planning, *keyed, false, why)) {
			text.clear();
			return false;
		}
		if (lowered.op->has_estimated_cardinality) {
			order->SetEstimatedCardinality(lowered.op->estimated_cardinality);
			keyed->SetEstimatedCardinality(lowered.op->estimated_cardinality);
		}
		order->children.push_back(std::move(lowered.op));
		keyed->children.push_back(std::move(order));
		keyed->ResolveOperatorTypes();
		auto returned = keyed->GetColumnBindings();
		returned.resize(bindings.size());
		Rebind(lowered.map, bindings, returned);
		lowered.op = std::move(keyed);
		CutNote note;
		note.kind = "cascades-sorting";
		note.detail = "ORDER BY " + ingestion.WithDisplayNames(cascades::DumpSortDescription(sorting)) +
		              (region.single ? " in a stage" : " by every task of a stage") +
		              (consumer.initiator ? ", merged on this node" : ", merged by the task of a stage");
		notes.push_back(std::move(note));
		return true;
	}

	//! The rows of a stage below a window that computes a rank of which only the first are kept (skein_rank_prune):
	//! the stage returns those whose rank among its own rows is that low, the others have a higher one among all
	void PruneRanks(const cascades::PlanNode &exchange, Lowered &lowered, const Region &region) {
		auto prune = rank_prunes.find(&exchange);
		if (prune == rank_prunes.end() || lowered.partial != 0) {
			return;
		}
		auto &window = *prune->second.window;
		string why;
		if (!WorkersCanEvaluate(planning, const_cast<LogicalWindow &>(window), false, why)) {
			return;
		}
		auto pruned = MakeRankPrune(planning, window, prune->second.bound, std::move(lowered.op));
		// The copy of the window refers to the columns as the statement has them, above the projections that are
		// between the window and the exchange: it computes here what they compute there
		auto &local = *pruned->children[0];
		for (auto projection : prune->second.projections) {
			ProjectionInliner(*projection).Apply(local);
		}
		MapReplacer(lowered.map).Apply(local);
		pruned->ResolveOperatorTypes();
		lowered.op = std::move(pruned);
		CutNote note;
		note.kind = "cascades-rank-pruned";
		note.detail =
		    StringUtil::Format("window: %s <= %llu, %s", window.expressions[0]->ToString(), prune->second.bound,
		                       region.single ? "in a stage" : "by every task of a stage");
		notes.push_back(std::move(note));
	}

	//! Remembers the exchange that brings the rows of a window whose rank is bounded (Planning::FindRankBounds)
	void MarkRankPrune(const cascades::PlanNode &node, LogicalOperator &op) {
		if (op.type != LogicalOperatorType::LOGICAL_WINDOW || node.children.size() != 1) {
			return;
		}
		auto &window = op.Cast<LogicalWindow>();
		auto bound = planning.rank_bounds.find(&window);
		if (bound == planning.rank_bounds.end()) {
			return;
		}
		// Through what puts the columns in another order, the sorting that is added for the window, and
		// projections: an operator that drops rows there would give the rows that are left other ranks
		RankPrune prune;
		prune.window = &window;
		prune.bound = bound->second;
		reference<const cascades::PlanNode> below = *node.children[0];
		while (below.get().step->kind != cascades::StepKind::EXCHANGE) {
			auto &step = *below.get().step;
			if (below.get().children.size() != 1) {
				return;
			}
			const bool added =
			    below.get().group_id == cascades::INVALID_GROUP_ID ||
			    (step.origin == 0 && step.kind == cascades::StepKind::SORTING && step.sorting.limit == 0);
			if (!added) {
				auto origin =
				    step.kind == cascades::StepKind::EXPRESSION ? ingestion.FindOperator(step.origin) : nullptr;
				if (!origin || origin->opaque || origin->op.get().type != LogicalOperatorType::LOGICAL_PROJECTION) {
					return;
				}
				auto &projection = origin->op.get().Cast<LogicalProjection>();
				for (auto &expression : projection.expressions) {
					if (expression->IsVolatile()) {
						return;
					}
				}
				prune.projections.push_back(&projection);
			}
			below = *below.get().children[0];
		}
		rank_prunes[&below.get()] = std::move(prune);
	}

	//! `sorting` as the orders of an ORDER BY above `lowered`
	vector<BoundOrderByNode> MakeOrders(Lowered &lowered, const cascades::SortDescription &sorting) {
		lowered.op->ResolveOperatorTypes();
		const auto bindings = lowered.op->GetColumnBindings();
		vector<BoundOrderByNode> orders;
		for (auto &column : sorting) {
			const auto position = PositionOf(bindings, Current(lowered.map, BindingOf(column.column)));
			if (!position.IsValid()) {
				throw CutRefusedException("the rows are sorted by %s, which is not returned where they are",
				                          ingestion.DisplayName(column.column));
			}
			// (as ingestion read the ORDER BY: the nulls direction is that of the comparison)
			const bool descending = column.direction < 0;
			const bool nulls_first = (column.nulls_direction > 0) == descending;
			orders.emplace_back(descending ? OrderType::DESCENDING : OrderType::ASCENDING,
			                    nulls_first ? OrderByNullType::NULLS_FIRST : OrderByNullType::NULLS_LAST,
			                    make_uniq<BoundColumnRefExpression>(lowered.op->types[position.GetIndex()],
			                                                        bindings[position.GetIndex()]));
		}
		return orders;
	}

	//! The groups of an aggregate are known above it by the columns they are computed from too
	void AddGroupNames(BindingMap &map, uint64_t origin, const vector<ColumnBinding> &groups) {
		auto keys = ingestion.aggregate_keys.find(origin);
		if (keys == ingestion.aggregate_keys.end()) {
			return;
		}
		for (idx_t i = 0; i < keys->second.size() && i < groups.size(); i++) {
			const auto key = BindingOf(keys->second[i]);
			if (key != groups[i]) {
				map[key] = groups[i];
			}
		}
	}

	Lowered LowerRead(const cascades::PlanNode &node, LogicalOperator &op, Region &region) {
		Lowered result;
		result.op = Take(op);
		Describe(node);
		if (!IsClusterRead(node)) {
			// Rows that are part of the plan
			Shipped(*result.op, region);
			return result;
		}
		if (region.initiator) {
			if (!BoolSetting(context, "skein_require_distributed", false)) {
				return result;
			}
			// (the session has no scan run here: the workers share this one, and its rows come back)
			Region producer;
			producer.scan = NewScan();
			PlaceSplitScan(result.op, producer.stage, true, swapped);
			staged.push_back({swapped.back().original->Cast<LogicalGet>(), *result.op});
			return FinishStage(std::move(result), producer, region, ExchangeKind::GATHER, nullptr, node.rows);
		}
		auto &distribution = PropertiesOf(node).distribution;
		const bool shared = distribution.node_count > 1 && !distribution.is_replicated;
		// A read by the buckets of a column: its split is that of the buckets of the table's files
		optional<IcebergBucketColumn> bucket_column;
		auto buckets = ingestion.read_buckets.find(node.step->origin);
		if (shared && buckets != ingestion.read_buckets.end() && distribution.columns.size() == 1 &&
		    distribution.hash_type_names.size() == 1 &&
		    StringUtil::StartsWith(distribution.hash_type_names[0], "iceberg_")) {
			auto &hash = distribution.hash_type_names[0];
			for (auto &bucket : buckets->second) {
				if (!distribution.columns[0].count(bucket.first)) {
					continue;
				}
				if (BucketHashName(bucket.second, bucket.second.count) == hash) {
					bucket_column = bucket.second;
					break;
				}
				// (the buckets of a divisor of the table's count: Ingestion::FoldReadBuckets)
				const auto close = hash.find(']');
				if (bucket.second.identity || close == string::npos || close < 16) {
					continue;
				}
				const auto divisor = std::stoull(hash.substr(15, close - 15));
				if (divisor > 0 && bucket.second.count % divisor == 0 &&
				    BucketHashName(bucket.second, divisor) == hash) {
					bucket_column = bucket.second;
					bucket_column->fold = divisor;
					break;
				}
			}
			if (!bucket_column) {
				throw InternalException("skein cascades: a read is split by buckets its table does not have");
			}
		}
		if (shared && region.stage.scan) {
			throw InternalException("skein cascades: two scans of a stage share their splits");
		}
		PlaceSplitScan(result.op, region.stage, shared, swapped, bucket_column);
		staged.push_back({swapped.back().original->Cast<LogicalGet>(), *result.op});
		return result;
	}

	//! The operator of the statement, above what the inputs of `node` became
	Lowered LowerOperator(const cascades::PlanNode &node, LogicalOperator &op, Region &region) {
		auto &step = *node.step;
		vector<Lowered> inputs;
		for (auto &child : node.children) {
			inputs.push_back(Lower(*child, region));
		}
		// (the search swapped the inputs of the step; the operator has them as the statement does)
		// (once per time: a join that a rule made of a swapped one may be swapped back)
		bool swapped_join = false;
		if (step.kind == cascades::StepKind::JOIN && inputs.size() == 2) {
			const string suffix = " swapped";
			for (idx_t end = step.description.size();
			     end >= suffix.size() && step.description.compare(end - suffix.size(), suffix.size(), suffix) == 0;
			     end -= suffix.size()) {
				swapped_join = !swapped_join;
			}
		}
		auto input_headers = step.input_headers;
		if (swapped_join) {
			std::swap(inputs[0], inputs[1]);
			std::swap(input_headers[0], input_headers[1]);
		}
		Lowered result;
		result.op = Take(op);
		if (result.op->children.size() != 0) {
			throw InternalException("skein cascades: the operator %s was not taken apart", op.GetName());
		}
		// An operator that reads its inputs by position gets them as the statement has them
		const bool positional = step.kind == cascades::StepKind::OTHER || step.kind == cascades::StepKind::UNION ||
		                        step.kind == cascades::StepKind::INTERSECT_OR_EXCEPT || op.HasProjectionMap();
		for (idx_t i = 0; i < inputs.size(); i++) {
			if (inputs[i].partial != 0) {
				throw CutRefusedException("the states of an aggregate are read by %s", op.GetName());
			}
			if (positional && i < input_headers.size()) {
				Conform(inputs[i], input_headers[i]);
			}
			MergeMaps(result.map, inputs[i].map);
			result.op->children.push_back(std::move(inputs[i].op));
		}
		MapReplacer(result.map).Apply(*result.op);
		if (step.kind == cascades::StepKind::JOIN) {
			DropStaleProjectionMaps(step, input_headers, *result.op);
		}
		if (swapped_join) {
			FlipJoin(*result.op);
		}
		Shipped(*result.op, region);
		return result;
	}

	//! A join that a rule gave another input (an aggregation that was above it) returns all of that input: the
	//! columns its projection map picked are those of the input the statement has there
	void DropStaleProjectionMaps(const cascades::Step &step, const std::vector<cascades::Header> &input_headers,
	                             LogicalOperator &op) {
		auto original = ingestion.join_inputs.find(step.origin);
		if (original == ingestion.join_inputs.end() || op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
			return;
		}
		auto &join = op.Cast<LogicalJoin>();
		for (idx_t side = 0; side < 2 && side < input_headers.size() && side < original->second.size(); side++) {
			auto &names = original->second[side];
			bool same = names.size() == input_headers[side].size();
			for (idx_t i = 0; same && i < names.size(); i++) {
				same = names[i] == input_headers[side][i].name;
			}
			if (same) {
				continue;
			}
			(side == 0 ? join.left_projection_map : join.right_projection_map).clear();
			// (what the join would tell the scans below was found for the rows the statement has there)
			if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
				op.Cast<LogicalComparisonJoin>().filter_pushdown.reset();
			}
		}
	}

	Lowered LowerAggregate(const cascades::PlanNode &node, LogicalOperator &op, Region &region, bool topmost) {
		auto &step = *node.step;
		auto &aggregate = op.Cast<LogicalAggregate>();
		vector<ColumnBinding> groups;
		for (idx_t i = 0; i < aggregate.groups.size(); i++) {
			groups.emplace_back(aggregate.group_index, ProjectionIndex(i));
		}
		Describe(node);
		if (step.kind == cascades::StepKind::AGGREGATING && step.aggregation.only_merge) {
			return LowerPushedMerge(node, aggregate, region);
		}
		if (topmost && step.aggregation.below_join) {
			NotePushdown(aggregate, "the aggregate, whole");
		}
		if (step.kind == cascades::StepKind::AGGREGATING && !step.aggregation.final && pushed.count(step.origin)) {
			return LowerPushedPartial(node, aggregate, region);
		}
		if (step.kind == cascades::StepKind::AGGREGATING && step.aggregation.final) {
			auto result = LowerOperator(node, op, region);
			AddGroupNames(result.map, step.origin, groups);
			return result;
		}
		if (step.kind == cascades::StepKind::AGGREGATING) {
			// The half that the rows are aggregated by: it returns the states
			if (topmost || splits.count(step.origin)) {
				throw CutRefusedException("an aggregate that returns its states has nothing that merges them");
			}
			auto child = Lower(*node.children[0], region);
			if (child.partial != 0) {
				throw CutRefusedException("the states of an aggregate are aggregated");
			}
			auto &split = splits[step.origin];
			split.split = make_uniq<AggregateSplit>();
			if (!SplitAggregate(planning, aggregate, *split.split)) {
				throw CutRefusedException("the aggregate cannot be split into two phases");
			}
			Lowered result;
			result.op = std::move(split.split->worker);
			result.map = std::move(child.map);
			result.op->children.push_back(std::move(child.op));
			MapReplacer(result.map).Apply(*result.op);
			Shipped(*result.op, region);
			split.input_map = result.map;
			AddGroupNames(result.map, step.origin, groups);
			result.partial = step.origin;
			return result;
		}
		// The half that merges the states
		auto child = Lower(*node.children[0], region);
		auto split = splits.find(step.origin);
		if (child.partial != step.origin || split == splits.end()) {
			throw CutRefusedException("what merges the states of an aggregate does not read them");
		}
		Lowered result;
		if (!split->second.crossed) {
			// Both halves in one place, with no exchange between them: the aggregate as the statement has it
			if (child.op->type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY ||
			    child.op->children.size() != 1) {
				throw CutRefusedException("what merges the states of an aggregate does not read them");
			}
			result.op = Take(op);
			result.map = std::move(split->second.input_map);
			result.op->children.push_back(std::move(child.op->children[0]));
			MapReplacer(result.map).Apply(*result.op);
			Shipped(*result.op, region);
			AddGroupNames(result.map, step.origin, groups);
			return result;
		}
		result.op = split->second.split->merge(std::move(child.op));
		// (the aggregate that combines, below the projection that finalizes)
		Shipped(*result.op->children[0], region);
		Shipped(*result.op, region);
		const auto returned = result.op->GetColumnBindings();
		auto &old_bindings = split->second.split->old_bindings;
		for (idx_t i = 0; i < old_bindings.size() && i < returned.size(); i++) {
			result.map[old_bindings[i]] = returned[i];
		}
		vector<ColumnBinding> merged_groups(returned.begin(), returned.begin() + NumericCast<int64_t>(groups.size()));
		AddGroupNames(result.map, step.origin, merged_groups);
		return result;
	}

	void NotePushdown(const LogicalAggregate &aggregate, const char *what) {
		string text;
		for (auto &expression : aggregate.expressions) {
			text += (text.empty() ? "" : ", ") + expression->ToString();
		}
		CutNote note;
		note.kind = "cascades-aggregation-pushdown";
		note.detail = StringUtil::Format("below a join: %s (%s)", what, text);
		notes.push_back(std::move(note));
	}

	//! An aggregation that was put below a join in part: the half that merges the states, above the join. The
	//! states come as columns through the join and whatever exchanges there are, under the bindings the results
	//! of the aggregate have in the statement.
	Lowered LowerPushedMerge(const cascades::PlanNode &node, LogicalAggregate &aggregate, Region &region) {
		auto &step = *node.step;
		if (pushed.count(step.origin)) {
			throw CutRefusedException("the states of an aggregate are merged twice");
		}
		pushed[step.origin] = false;
		auto child = Lower(*node.children[0], region);
		if (child.partial != 0 || !pushed[step.origin]) {
			throw CutRefusedException("what merges the states of an aggregate does not read them");
		}
		child.op->ResolveOperatorTypes();
		const auto bindings = child.op->GetColumnBindings();
		vector<unique_ptr<Expression>> groups;
		for (auto &group : aggregate.groups) {
			groups.push_back(group->Copy());
			MapReplacer(child.map).Apply(groups.back());
		}
		vector<unique_ptr<Expression>> states;
		for (idx_t j = 0; j < aggregate.expressions.size(); j++) {
			const auto position =
			    PositionOf(bindings, Current(child.map, ColumnBinding(aggregate.aggregate_index, ProjectionIndex(j))));
			if (!position.IsValid()) {
				throw CutRefusedException("what merges the states of an aggregate does not read them");
			}
			states.push_back(make_uniq<BoundColumnRefExpression>(child.op->types[position.GetIndex()],
			                                                     bindings[position.GetIndex()]));
		}
		Lowered result;
		result.op = MergeStates(planning, std::move(child.op), std::move(groups), std::move(states));
		// (the aggregate that combines, below the projection that finalizes)
		Shipped(*result.op->children[0], region);
		Shipped(*result.op, region);
		const auto returned = result.op->GetColumnBindings();
		const idx_t group_count = aggregate.groups.size();
		vector<ColumnBinding> merged_groups(returned.begin(), returned.begin() + NumericCast<int64_t>(group_count));
		for (idx_t i = 0; i < group_count; i++) {
			result.map[ColumnBinding(aggregate.group_index, ProjectionIndex(i))] = returned[i];
		}
		for (idx_t j = 0; j < aggregate.expressions.size(); j++) {
			result.map[ColumnBinding(aggregate.aggregate_index, ProjectionIndex(j))] = returned[group_count + j];
		}
		AddGroupNames(result.map, step.origin, merged_groups);
		return result;
	}

	//! The other half, below the join: the aggregate by the keys of its side and the columns the join compares,
	//! every function exporting its state
	Lowered LowerPushedPartial(const cascades::PlanNode &node, LogicalAggregate &aggregate, Region &region) {
		auto &step = *node.step;
		if (pushed[step.origin]) {
			throw CutRefusedException("an aggregate returns its states twice");
		}
		pushed[step.origin] = true;
		NotePushdown(aggregate, "the states of the aggregate, merged above the join");
		auto child = Lower(*node.children[0], region);
		if (child.partial != 0) {
			throw CutRefusedException("the states of an aggregate are aggregated");
		}
		AggregateSplit split;
		if (!SplitAggregate(planning, aggregate, split)) {
			throw CutRefusedException("the aggregate cannot be split into two phases");
		}
		child.op->ResolveOperatorTypes();
		const auto bindings = child.op->GetColumnBindings();
		auto worker = std::move(split.worker);
		worker->groups.clear();
		worker->group_stats.clear();
		worker->grouping_sets.clear();
		GroupingSet all_groups;
		vector<ColumnBinding> keys;
		for (auto &name : step.aggregation.keys) {
			const auto key = BindingOf(name);
			const auto position = PositionOf(bindings, Current(child.map, key));
			if (!position.IsValid()) {
				throw CutRefusedException("an aggregate below a join groups by %s, which is not returned there",
				                          ingestion.DisplayName(name));
			}
			all_groups.insert(ProjectionIndex(worker->groups.size()));
			// (under the binding of the statement: the aggregate is rebound as a whole)
			worker->groups.push_back(make_uniq<BoundColumnRefExpression>(child.op->types[position.GetIndex()], key));
			worker->group_stats.push_back(nullptr);
			keys.push_back(key);
		}
		worker->grouping_sets.push_back(std::move(all_groups));
		// The groups are other columns than those of the aggregate of the statement
		worker->group_index = input.optimizer.binder.GenerateTableIndex();
		Lowered result;
		if (node.rows >= 0 && node.rows < 1e18) {
			worker->SetEstimatedCardinality(static_cast<idx_t>(node.rows));
		}
		worker->children.push_back(std::move(child.op));
		MapReplacer(child.map).Apply(*worker);
		worker->ResolveOperatorTypes();
		Shipped(*worker, region);
		for (idx_t i = 0; i < keys.size(); i++) {
			result.map[keys[i]] = ColumnBinding(worker->group_index, ProjectionIndex(i));
		}
		result.op = std::move(worker);
		return result;
	}

	//! A copy of a top-n, LIMIT or DISTINCT for the rows of one task, below the operator itself
	Lowered LowerWorkerPart(const cascades::PlanNode &node, LogicalOperator &op, Region &region) {
		auto child = Lower(*node.children[0], region);
		if (child.partial != 0) {
			throw CutRefusedException("the states of an aggregate are read by %s", op.GetName());
		}
		string detail;
		auto part = WorkerPart(op, detail);
		if (!part) {
			throw CutRefusedException("%s has no part that the workers run", op.GetName());
		}
		Lowered result;
		result.map = std::move(child.map);
		if (child.op->has_estimated_cardinality) {
			part->SetEstimatedCardinality(child.op->estimated_cardinality);
		}
		part->children.push_back(std::move(child.op));
		MapReplacer(result.map).Apply(*part);
		Shipped(*part, region);
		result.op = std::move(part);
		return result;
	}

	//! The DISTINCT that a UNION is: over all the columns of what is below
	Lowered LowerUnionDistinct(const cascades::PlanNode &node, Region &region) {
		auto child = Lower(*node.children[0], region);
		if (child.partial != 0) {
			throw CutRefusedException("the states of an aggregate are read by a UNION");
		}
		child.op->ResolveOperatorTypes();
		const auto bindings = child.op->GetColumnBindings();
		vector<unique_ptr<Expression>> targets;
		for (auto &column : node.step->output_header) {
			const auto position = PositionOf(bindings, Current(child.map, BindingOf(column.name)));
			if (!position.IsValid()) {
				throw CutRefusedException("a column of a UNION is not returned where the chosen plan reads it");
			}
			targets.push_back(make_uniq<BoundColumnRefExpression>(child.op->types[position.GetIndex()],
			                                                      bindings[position.GetIndex()]));
		}
		auto distinct = make_uniq<LogicalDistinct>(std::move(targets), DistinctType::DISTINCT);
		if (child.op->has_estimated_cardinality) {
			distinct->SetEstimatedCardinality(child.op->estimated_cardinality);
		}
		distinct->children.push_back(std::move(child.op));
		Shipped(*distinct, region);
		Lowered result;
		result.map = std::move(child.map);
		result.op = std::move(distinct);
		return result;
	}

	//===--------------------------------------------------------------------===//
	// Materialized CTEs in stages
	//===--------------------------------------------------------------------===//
	struct StagedCte {
		string name;
		//! The chosen plan of its body
		const LoweringInput *body = nullptr;
		//! Once a reader was come by: the distributed scan its body is a stage of, that stage and what it returns
		shared_ptr<DistributedScan> scan;
		idx_t stage = 0;
		vector<LogicalType> types;
		bool single = false;
		idx_t readers = 0;
	};

	//! The CTE that `node` reads, when its body runs in stages; null otherwise
	StagedCte *StagedCteOf(const cascades::PlanNode &node) {
		if (ctes.empty() || !ingestion.cte_reads.count(node.step->origin)) {
			return nullptr;
		}
		auto reader = ingestion.cte_readers.find(node.step->origin);
		auto cte = reader == ingestion.cte_readers.end() ? ctes.end() : ctes.find(reader->second);
		return cte == ctes.end() ? nullptr : &cte->second;
	}
	const StagedCte *StagedCteOf(const cascades::PlanNode &node) const {
		return const_cast<Lowering *>(this)->StagedCteOf(node);
	}

	//! A read of a CTE whose rows come to this node
	bool IsLocalCteRead(const cascades::PlanNode &node) const {
		return ingestion.cte_readers.count(node.step->origin) && !StagedCteOf(node);
	}

	//! The body of `cte` as stages of `scan`: lowered when its first reader is come by. Its last stage returns the
	//! columns of the CTE in their order, and is given an exchange per reader.
	StagedCte &BodyStage(StagedCte &cte, const shared_ptr<DistributedScan> &scan) {
		if (cte.scan) {
			if (cte.scan.get() != scan.get()) {
				throw CutRefusedException("the readers of the CTE %s are in two distributed scans", cte.name);
			}
			return cte;
		}
		auto &body = *cte.body;
		reference<const cascades::PlanNode> top(body.plan);
		while (top.get().step->kind == cascades::StepKind::EXCHANGE) {
			top = *top.get().children[0];
		}
		// (the plan of the body is of another search)
		auto outer_memo = memo;
		memo = &body.memo;
		Region producer;
		producer.scan = scan;
		auto &distribution = PropertiesOf(top.get()).distribution;
		producer.single = distribution.node_count <= 1 || distribution.is_replicated;
		PrepareRegion(top.get());
		auto lowered = Lower(top.get(), producer);
		if (lowered.partial != 0) {
			throw CutRefusedException("the CTE %s returns the states of an aggregate", cte.name);
		}
		Conform(lowered, body.plan.step->output_header);
		memo = outer_memo;

		producer.stage.single = producer.single;
		if (!producer.single && !IsPartitioned(producer)) {
			throw CutRefusedException("every task of a stage would return all of its rows");
		}
		lowered.op->ResolveOperatorTypes();
		CheckWorkerPlan(*lowered.op, "a worker");
		SealStage(planning, *lowered.op, producer.stage);
		if (!producer.single) {
			producer.stage.estimated_rows = optional_idx();
		}
		cte.types = lowered.op->types;
		cte.single = producer.single;
		stage_plans[scan.get()].push_back(std::move(lowered.op));
		cte.stage = AddStage(*scan, std::move(producer.stage));
		cte.scan = scan;
		CutNote note;
		note.kind = "cascades-cte";
		note.detail = cte.name.substr(cte.name.find(' ') + 1) + ": its body runs in stages, the last of which writes " +
		              "an exchange for each of its readers";
		notes.push_back(std::move(note));
		return cte;
	}

	//! What reads the exchange `exchange` of the last stage of the body of `cte` in the place of the reader `node`
	Lowered CteReader(const cascades::PlanNode &node, StagedCte &cte, unique_ptr<LogicalOperator> reader,
	                  TableIndex reader_index, double rows) {
		auto origin = ingestion.FindOperator(node.step->origin);
		auto &reference = origin->op.get().Cast<LogicalCTERef>();
		if (reference.chunk_types.size() != cte.types.size()) {
			throw CutRefusedException("a reader of the CTE %s has other columns than its body returns", cte.name);
		}
		Describe(node);
		cte.readers++;
		const auto cardinality = rows >= 0 && rows < 1e18 ? static_cast<idx_t>(rows) : idx_t(0);
		reader->SetEstimatedCardinality(cardinality);
		// (a CTE may return the states of aggregates: those that DuckDB makes of grouping sets do)
		auto restorer = StateRestorer(planning, cte.types, reader_index, false);
		if (restorer) {
			restorer->children.push_back(std::move(reader));
			restorer->SetEstimatedCardinality(cardinality);
			reader = std::move(restorer);
		}
		reader->ResolveOperatorTypes();
		Lowered result;
		const auto returned = reader->GetColumnBindings();
		for (idx_t i = 0; i < returned.size(); i++) {
			result.map[ColumnBinding(reference.table_index, ProjectionIndex(i))] = returned[i];
		}
		result.op = std::move(reader);
		return result;
	}

	//! A reader of a CTE in a stage: it reads what the task of the body's last stage on its node wrote, or, as
	//! the one task of its stage, all of it
	Lowered ReadCte(const cascades::PlanNode &node, Region &region) {
		auto &staged = *StagedCteOf(node);
		if (region.initiator) {
			throw CutRefusedException("the CTE %s runs in stages, and is read on this node", staged.name);
		}
		auto &cte = BodyStage(staged, region.scan);
		if (cte.single && !region.single) {
			throw CutRefusedException("one task returns the CTE %s, and a task per node reads it", cte.name);
		}
		const auto exchange = AddExchange(*region.scan, cte.stage, INITIATOR_STAGE,
		                                  region.single ? ExchangeKind::GATHER : ExchangeKind::FORWARD);
		region.stage.inputs.push_back(exchange);
		const auto reader_index = input.optimizer.binder.GenerateTableIndex();
		auto reader = MakeExchangeScan(exchange, StateLayouts(cte.types), reader_index, false);
		return CteReader(node, cte, std::move(reader), reader_index, node.rows);
	}

	//! A reader of a CTE right below the exchange `exchange`: the last stage of the body writes that exchange
	//! itself. False, and nothing done, when the exchange spreads the rows by what is no column of the CTE as it
	//! is: a stage of its own computes that then.
	bool ReadCteThrough(const cascades::PlanNode &node, const cascades::PlanNode &exchange_node, Region &consumer,
	                    ExchangeKind kind, Lowered &result) {
		auto &staged = *StagedCteOf(node);
		auto &info = exchange_node.step->exchange;
		auto origin = ingestion.FindOperator(node.step->origin);
		auto &reference = origin->op.get().Cast<LogicalCTERef>();
		vector<idx_t> keys;
		vector<string> key_names;
		if (kind == ExchangeKind::HASH) {
			for (idx_t k = 0; k < info.keys.size(); k++) {
				ColumnBinding binding;
				if (!ingestion.FindBinding(info.keys[k], binding) || binding.table_index != reference.table_index ||
				    binding.column_index.GetIndex() >= reference.chunk_types.size()) {
					return false;
				}
				const auto column = binding.column_index.GetIndex();
				if (k < info.hash_types.size() && !info.hash_types[k].empty() &&
				    info.hash_types[k] != reference.chunk_types[column].ToString()) {
					return false;
				}
				keys.push_back(column);
				key_names.push_back(ingestion.DisplayName(info.keys[k]));
			}
		}
		auto scan = consumer.initiator ? NewScan() : consumer.scan;
		auto &cte = BodyStage(staged, scan);
		if (cte.single && kind == ExchangeKind::FORWARD) {
			return false;
		}
		const auto reader_index = input.optimizer.binder.GenerateTableIndex();
		unique_ptr<LogicalOperator> reader;
		if (consumer.initiator) {
			AddExchange(*scan, cte.stage, INITIATOR_STAGE, ExchangeKind::GATHER);
			FinishScan(*scan);
			reader = MakeGather(planning, scan, StateLayouts(cte.types), reader_index);
		} else {
			const auto exchange =
			    AddExchange(*scan, cte.stage, INITIATOR_STAGE, kind, std::move(keys), std::move(key_names),
			                kind == ExchangeKind::BROADCAST ? BroadcastHoldBytes(context) : 0);
			consumer.stage.inputs.push_back(exchange);
			reader = MakeExchangeScan(exchange, StateLayouts(cte.types), reader_index, false);
		}
		result = CteReader(node, cte, std::move(reader), reader_index, exchange_node.rows);
		return true;
	}

	Lowered Lower(const cascades::PlanNode &node, Region &region) {
		if (forwarded.erase(&node)) {
			return LowerForwarded(node, region);
		}
		auto &step = *node.step;
		if (step.kind == cascades::StepKind::EXCHANGE) {
			return LowerExchange(node, region);
		}
		if (node.group_id == cascades::INVALID_GROUP_ID) {
			// What plan extraction added: the columns of its input in the order its parent expects
			auto child = Lower(*node.children[0], region);
			Conform(child, step.output_header);
			return child;
		}
		if (step.origin == 0) {
			if (step.kind != cascades::StepKind::SORTING || step.sorting.limit != 0 || node.children.size() != 1) {
				throw CutRefusedException("the chosen plan has a step %s that no operator stands for",
				                          step.serialization_name);
			}
			// A sorting that was added for what is above. One task has all the rows: the ORDER BY that asked
			// for it sorts them. A task of several sorts for an exchange that keeps the order, and the rows are
			// sorted where that brings them.
			auto child = Lower(*node.children[0], region);
			if (child.partial == 0 && PropertiesOf(node).distribution.node_count <= 1 && !step.sorting.window_sorting) {
				AddOrder(child, step.sorting.sort_description, region, false);
			}
			return child;
		}
		auto synthetic = ingestion.FindSynthetic(step.origin);
		if (synthetic) {
			switch (synthetic->kind) {
			case SyntheticKind::JOIN_KEY_PROJECTION:
			case SyntheticKind::GROUP_KEY_PROJECTION:
			case SyntheticKind::AGGREGATE_RENAME:
				// (the keys are computed where they are used, and the groups have their names already)
				return Lower(*node.children[0], region);
			case SyntheticKind::ORDER_PROJECTION: {
				auto child = Lower(*node.children[0], region);
				Conform(child, step.output_header);
				return child;
			}
			case SyntheticKind::DISTINCT_UNION: {
				// The UNION as the UNION ALL it is the DISTINCT of
				auto &op = synthetic->op.get();
				auto result = LowerOperator(node, op, region);
				result.op->Cast<LogicalSetOperation>().setop_all = true;
				return result;
			}
			default:
				throw InternalException("skein cascades: a step of the chosen plan was made up as nothing known");
			}
		}
		auto origin = ingestion.FindOperator(step.origin);
		if (!origin) {
			throw InternalException("skein cascades: a step of the chosen plan has an origin that is none");
		}
		auto &op = origin->op.get();
		// (the plan is walked from its root: the first step of an origin is the topmost one)
		const bool topmost = uses[step.origin]++ == 0;
		if (origin->opaque) {
			if (StagedCteOf(node)) {
				return ReadCte(node, region);
			}
			if (origin->initiator_only && !region.initiator) {
				throw CutRefusedException("only this node can run %s, which the chosen plan has in a stage",
				                          op.GetName());
			}
			Lowered result;
			result.op = Take(op);
			Shipped(*result.op, region);
			return result;
		}
		switch (step.kind) {
		case cascades::StepKind::READ:
			return LowerRead(node, op, region);
		case cascades::StepKind::AGGREGATING:
		case cascades::StepKind::MERGING_AGGREGATED:
			if (op.type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
				break;
			}
			return LowerAggregate(node, op, region, topmost);
		case cascades::StepKind::DISTINCT:
			Describe(node);
			if (op.type != LogicalOperatorType::LOGICAL_DISTINCT) {
				return LowerUnionDistinct(node, region);
			}
			return topmost ? LowerOperator(node, op, region) : LowerWorkerPart(node, op, region);
		case cascades::StepKind::SORTING:
		case cascades::StepKind::LIMIT:
		case cascades::StepKind::OFFSET:
			Describe(node);
			if (op.type == LogicalOperatorType::LOGICAL_TOP_N && node.children.size() == 1) {
				// (a top-n sorts what it reads: the order a gather below it keeps is not made again)
				sorted_above = node.children[0].get();
			}
			return topmost ? LowerOperator(node, op, region) : LowerWorkerPart(node, op, region);
		case cascades::StepKind::WINDOW:
			MarkRankPrune(node, op);
			Describe(node);
			break;
		case cascades::StepKind::JOIN:
		case cascades::StepKind::UNION:
		case cascades::StepKind::INTERSECT_OR_EXCEPT:
			Describe(node);
			break;
		default:
			break;
		}
		if (!topmost) {
			throw CutRefusedException("the chosen plan has %s twice", op.GetName());
		}
		return LowerOperator(node, op, region);
	}

	struct SplitState {
		unique_ptr<AggregateSplit> split;
		//! Its states were read from an exchange
		bool crossed = false;
		//! The bindings of what the half that aggregates the rows reads
		BindingMap input_map;
	};

	OptimizerExtensionInput &input;
	ClientContext &context;
	Planning &planning;
	const Ingestion &ingestion;
	optional_ptr<const cascades::Memo> memo;

	//! The operators of the statement, each without its inputs
	unordered_map<LogicalOperator *, unique_ptr<LogicalOperator>> parts;
	unordered_set<LogicalOperator *> opaque;
	//! The keys that a projection computes in the steps, and that the operators of DuckDB compute themselves
	column_binding_map_t<const Expression *> computed;
	//! How many steps of each origin the walk has come by
	unordered_map<uint64_t, idx_t> uses;
	unordered_map<uint64_t, SplitState> splits;
	//! The aggregates that are put below a join in part, by origin: whether the half below was come by
	unordered_map<uint64_t, bool> pushed;
	//! The CTEs whose bodies run in stages, by index
	unordered_map<idx_t, StagedCte> ctes;
	//! The input of a top-n: an exchange that keeps an order there gets no ORDER BY above it
	optional_ptr<const cascades::PlanNode> sorted_above;
	//! The nodes that are the top of a stage that hands its rows on task by task
	unordered_set<const cascades::PlanNode *> forwarded;
	//! The scans of the statement that the workers have theirs in place of
	vector<SwappedScan> swapped;
	//! The same, each with the scan that a stage runs in its place
	vector<StagedScan> staged;
	//! Per distributed scan that is being put together: the plans of the stages it has so far
	unordered_map<const DistributedScan *, vector<unique_ptr<LogicalOperator>>> stage_plans;
	//! The exchanges below a window whose rank is bounded, with the window and the bound
	unordered_map<const cascades::PlanNode *, RankPrune> rank_prunes;
	idx_t scans = 0;
};

} // namespace

namespace {

//! Where the readers of one CTE are
struct CteReaders {
	idx_t count = 0;
	//! Some are on this node, or are all that a gather to this node brings
	bool here = false;
	//! The others: the exchange that begins the distributed scan each is in
	vector<const cascades::PlanNode *> scans;
};

//! `scan`: the exchange that begins the distributed scan `node` is in, null on this node
void FindCteReaders(const cascades::PlanNode &node, const cascades::PlanNode *scan, const Ingestion &ingestion,
                    unordered_map<idx_t, CteReaders> &readers) {
	if (ingestion.cte_reads.count(node.step->origin)) {
		auto &found = readers[ingestion.cte_readers.at(node.step->origin)];
		found.count++;
		if (scan) {
			found.scans.push_back(scan);
		} else {
			found.here = true;
		}
		return;
	}
	if (!scan && node.step->kind == cascades::StepKind::EXCHANGE) {
		reference<const cascades::PlanNode> below = *node.children[0];
		while (below.get().step->kind == cascades::StepKind::EXCHANGE) {
			below = *below.get().children[0];
		}
		// (a gather of the CTE and no more: the reader is on this node)
		scan = ingestion.cte_reads.count(below.get().step->origin) ? nullptr : &node;
	}
	for (auto &child : node.children) {
		FindCteReaders(*child, scan, ingestion, readers);
	}
}

} // namespace

vector<idx_t> PlaceCtes(const Ingestion &ingestion, vector<LoweringInput> &plans) {
	vector<idx_t> undecided;
	if (plans.size() != ingestion.plans.size()) {
		return undecided;
	}
	unordered_map<idx_t, CteReaders> readers;
	// From the statement down: a CTE is read by the plans after it, and where those run is known by then
	for (idx_t i = plans.size(); i-- > 0;) {
		auto &ingested = ingestion.plans[i];
		const cascades::PlanNode *scan = nullptr;
		plans[i].staged = false;
		if (ingested.is_cte) {
			const auto index = ingested.cte_index.index;
			auto found = readers.find(index);
			// (a CTE that has to stay here has no reader the search placed: KeepCteLocal)
			bool placed = found != readers.end() && found->second.count > 0;
			for (auto &reader : ingestion.cte_readers) {
				auto origin = ingestion.FindOperator(reader.first);
				placed = placed && (reader.second != index || (origin && !origin->initiator_only));
			}
			if (placed && !found->second.scans.empty()) {
				auto &scans = found->second.scans;
				bool one = !found->second.here;
				for (auto other : scans) {
					one = one && other == scans[0];
				}
				if (one) {
					plans[i].staged = true;
					scan = scans[0];
				} else {
					undecided.push_back(index);
				}
			}
		}
		FindCteReaders(plans[i].Runs(), scan, ingestion, readers);
	}
	return undecided;
}

void LowerCascadesPlans(OptimizerExtensionInput &input, Planning &planning, const Ingestion &ingestion,
                        const vector<LoweringInput> &plans, unique_ptr<LogicalOperator> &root,
                        const vector<reference<LogicalOperator>> &above) {
	if (plans.empty() || plans.size() != ingestion.plans.size()) {
		throw InternalException("skein cascades: a plan was not searched");
	}
	Lowering lowering(input, planning, ingestion);
	if (planning.rank_prune) {
		// (before the operators are taken apart: a bound is a filter or a top-n above its window)
		FindRankBounds(planning, *root);
	}
	lowering.Disassemble(root);

	// Each plan on its own (a reader of a CTE knows its columns by their position); the materialized CTEs then
	// above the statement, each above what reads it
	// (a body that runs in stages is put together where its first reader is)
	BindingMap map;
	vector<unique_ptr<LogicalOperator>> lowered;
	for (idx_t i = 0; i < plans.size(); i++) {
		if (plans[i].staged) {
			lowering.StageCte(ingestion.plans[i].cte_index.index, ingestion.plans[i].name, plans[i]);
		}
	}
	for (idx_t i = 0; i < plans.size(); i++) {
		map.clear();
		lowered.push_back(plans[i].staged ? nullptr : lowering.LowerPlan(plans[i].Runs(), plans[i].memo, map));
	}
	auto result = std::move(lowered.back());
	for (idx_t i = plans.size() - 1; i-- > 0;) {
		auto &ingested = ingestion.plans[i];
		if (!ingested.is_cte || !ingested.cte) {
			throw InternalException("skein cascades: a plan that is no CTE and not the statement");
		}
		if (plans[i].staged) {
			continue;
		}
		auto cte = lowering.Take(const_cast<LogicalOperator &>(*ingested.cte));
		cte->children.push_back(std::move(lowered[i]));
		cte->children.push_back(std::move(result));
		result = std::move(cte);
	}
	root = std::move(result);
	root->ResolveOperatorTypes();
	// (what writes the rows of the statement somewhere may name its columns)
	for (auto &op : above) {
		MapReplacer(map).Apply(op.get());
	}
	for (auto &note : lowering.notes) {
		planning.notes.push_back(std::move(note));
	}
}

} // namespace skein
