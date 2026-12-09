// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// planner-agg: two-phase aggregation
//
// The workers run the aggregate with every function exporting its state. The initiator merges the states per group
// with combine_aggr and a projection on top turns them into the values with finalize.
//===----------------------------------------------------------------------===//
#include "skein/planner/aggregate_split.hpp"
#include "skein/planner/planning.hpp"

#include "skein/errors.hpp"
#include "skein/exec/exchange.hpp"
#include "skein/exec/gather.hpp"
#include "skein/planner/plan_helpers.hpp"

#include "duckdb/common/extension_type_info.hpp"
#include "duckdb/function/aggregate/distributive_functions.hpp"
#include "duckdb/function/builtin_function_lookup.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/function/scalar/generic_common.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"

namespace skein {

using namespace duckdb;

namespace {

//! Aggregates whose merged result is not the single-node result. approx_count_distinct is not one of them: merging
//! its registers gives what a single run gives.
bool MergesApproximately(const string &name) {
	return name == "approx_quantile" || name == "approx_top_k" || name == "reservoir_quantile";
}

bool CanExport(const BoundAggregateExpression &aggr, bool allow_approx, string &reason) {
	auto name = aggr.Function().GetName().GetIdentifierName();
	// Exporting drops DISTINCT without an error at this level (the check is in the SQL binder only), and the merged
	// result would count a value once per worker.
	if (aggr.IsDistinct()) {
		reason = "DISTINCT aggregate " + name;
		return false;
	}
	if (aggr.StateExportMode() != AggregateStateExportMode::NONE) {
		reason = "aggregate " + name + " already exports its state";
		return false;
	}
	if (!aggr.Function().HasStateCombineCallback()) {
		reason = "no combine callback: " + name;
		return false;
	}
	if (!aggr.Function().HasGetStateTypeCallback()) {
		reason = "no state type callback: " + name;
		return false;
	}
	if (!allow_approx && MergesApproximately(name)) {
		reason = "merging " + name + " states is approximate (skein_allow_approx is off)";
		return false;
	}
	return true;
}

//! Layout type of an AGGREGATE_STATE type: the same structure without alias and extension info
LogicalType StripState(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::STRUCT: {
		child_list_t<LogicalType> children;
		for (auto &child : StructType::GetChildTypes(type)) {
			children.emplace_back(child.first, child.second);
		}
		return LogicalType::STRUCT(std::move(children));
	}
	case LogicalTypeId::LIST:
		return LogicalType::LIST(ListType::GetChildType(type));
	case LogicalTypeId::DECIMAL:
		return LogicalType::DECIMAL(DecimalType::GetWidth(type), DecimalType::GetScale(type));
	default:
		return LogicalType(type.id());
	}
}

//! to_aggregate_state(col, name, signature [, constants [, order_bys]]), taken from the state type. The function
//! name and signature are those of the aggregate as it was bound in the plan (sum may be sum_no_overflow there).
unique_ptr<Expression> RestoreState(ClientContext &context, unique_ptr<Expression> layout_ref,
                                    const LogicalType &state_type) {
	auto info = state_type.GetExtensionInfo();
	auto &name = info->properties.at("function_name");
	auto &parameters = info->properties.at("parameters");
	vector<unique_ptr<Expression>> children;
	children.push_back(std::move(layout_ref));
	children.push_back(make_uniq<BoundConstantExpression>(name));
	auto orders = info->properties.find("order_bys");
	if (ListType::GetChildType(parameters.type()).id() == LogicalTypeId::TYPE) {
		children.push_back(make_uniq<BoundConstantExpression>(parameters));
		if (orders != info->properties.end()) {
			vector<Value> constants;
			for (idx_t i = 0; i < ListValue::GetChildren(parameters).size(); i++) {
				constants.emplace_back(Value(LogicalType::VARIANT()));
			}
			children.push_back(
			    make_uniq<BoundConstantExpression>(Value::LIST(LogicalType::VARIANT(), std::move(constants))));
		}
	} else {
		// (type, value) pairs: split into the signature and the constant parameters
		vector<Value> signature;
		vector<Value> constants;
		for (auto &entry : ListValue::GetChildren(parameters)) {
			auto &fields = StructValue::GetChildren(entry);
			signature.push_back(fields[0]);
			constants.push_back(fields[1]);
		}
		children.push_back(make_uniq<BoundConstantExpression>(Value::LIST(LogicalType::TYPE(), std::move(signature))));
		children.push_back(
		    make_uniq<BoundConstantExpression>(Value::LIST(LogicalType::VARIANT(), std::move(constants))));
	}
	if (orders != info->properties.end()) {
		children.push_back(make_uniq<BoundConstantExpression>(orders->second));
	}
	return BindBuiltinScalarExpression(context, "to_aggregate_state", std::move(children));
}

//! combine_aggr over a state column of the gather. The column has the layout type (that is what crosses the wire),
//! so the state is restored first.
unique_ptr<Expression> CombineState(ClientContext &context, TableIndex gather_index, idx_t column,
                                    const LogicalType &layout_type, const LogicalType &state_type) {
	unique_ptr<Expression> ref =
	    make_uniq<BoundColumnRefExpression>(layout_type, ColumnBinding(gather_index, ProjectionIndex(column)));
	ref = RestoreState(context, std::move(ref), state_type);
	auto argument_type = ref->GetReturnType();
	vector<unique_ptr<Expression>> arguments;
	arguments.push_back(std::move(ref));
	auto combine = GetBuiltinAggregateFunction(context, CombineAggrFun::Name, {argument_type});
	FunctionBinder function_binder(context);
	return function_binder.BindAggregateFunction(combine, std::move(arguments));
}

//! combine_aggr per state of `aggr`, an aggregate that already exports its states, over a leaf `gather_index` that
//! returns `gather_types`: its columns, each state as its layout. False with `why` when the states cannot be merged.
bool MergeExportedStates(ClientContext &context, bool allow_approx, LogicalAggregate &aggr, TableIndex gather_index,
                         vector<LogicalType> &gather_types, vector<unique_ptr<Expression>> &merged, string &detail,
                         string &why) {
	const idx_t group_count = aggr.groups.size();
	aggr.ResolveOperatorTypes();
	gather_types = aggr.types;
	try {
		for (idx_t j = 0; j < aggr.expressions.size(); j++) {
			auto &bound = aggr.expressions[j]->Cast<BoundAggregateExpression>();
			if (bound.IsDistinct()) {
				why = "DISTINCT aggregate " + bound.Function().GetName().GetIdentifierName();
				return false;
			}
			auto state_type = bound.GetReturnType();
			if (!state_type.IsAggregateState()) {
				why = "exporting aggregate does not return a state";
				return false;
			}
			auto name = state_type.GetExtensionInfo()->properties.at("function_name").ToString();
			if (!allow_approx && MergesApproximately(name)) {
				why = "merging " + name + " states is approximate (skein_allow_approx is off)";
				return false;
			}
			detail += name + "; ";
			gather_types[group_count + j] = StripState(state_type);
			auto combined =
			    CombineState(context, gather_index, group_count + j, gather_types[group_count + j], state_type);
			if (combined->GetReturnType() != state_type) {
				why = "combine_aggr does not return the exported state type";
				return false;
			}
			// (what reads the merged states from another stage restores them from their layout the same way)
			auto restored = RestoreState(
			    context, make_uniq<BoundColumnRefExpression>(gather_types[group_count + j], ColumnBinding()),
			    state_type);
			if (restored->GetReturnType() != state_type) {
				why = "to_aggregate_state does not return the exported state type";
				return false;
			}
			merged.push_back(std::move(combined));
		}
	} catch (std::exception &ex) {
		RethrowIfFatal(ex);
		why = "cannot merge the exported states: " + ErrorData(ex).RawMessage();
		return false;
	}
	return true;
}

} // namespace

bool CanExportAggregate(const BoundAggregateExpression &aggr, bool allow_approx, string &reason) {
	return CanExport(aggr, allow_approx, reason);
}

vector<LogicalType> StateLayouts(const vector<LogicalType> &types) {
	vector<LogicalType> result;
	for (auto &type : types) {
		result.push_back(type.IsAggregateState() ? StripState(type) : type);
	}
	return result;
}

unique_ptr<LogicalProjection> StateRestorer(Planning &planning, const vector<LogicalType> &types, TableIndex leaf_index,
                                            bool always) {
	bool has_state = false;
	for (auto &type : types) {
		has_state = has_state || type.IsAggregateState();
	}
	if (!has_state && !always) {
		return nullptr;
	}
	vector<unique_ptr<Expression>> select_list;
	for (idx_t i = 0; i < types.size(); i++) {
		unique_ptr<Expression> ref = make_uniq<BoundColumnRefExpression>(StateLayouts({types[i]})[0],
		                                                                 ColumnBinding(leaf_index, ProjectionIndex(i)));
		if (types[i].IsAggregateState()) {
			ref = RestoreState(planning.context, std::move(ref), types[i]);
			if (ref->GetReturnType() != types[i]) {
				throw CutRefusedException("the state %s cannot be restored from its layout", types[i].ToString());
			}
		}
		select_list.push_back(std::move(ref));
	}
	return make_uniq<LogicalProjection>(planning.input.optimizer.binder.GenerateTableIndex(), std::move(select_list));
}

unique_ptr<LogicalOperator> MergeStates(Planning &planning, unique_ptr<LogicalOperator> input,
                                        vector<unique_ptr<Expression>> groups, vector<unique_ptr<Expression>> states) {
	auto &binder = planning.input.optimizer.binder;
	vector<unique_ptr<Expression>> aggregates;
	for (auto &state : states) {
		const auto state_type = state->GetReturnType();
		if (!state_type.IsAggregateState()) {
			throw CutRefusedException("what merges the states of an aggregate reads %s", state_type.ToString());
		}
		vector<unique_ptr<Expression>> arguments;
		arguments.push_back(std::move(state));
		auto combine = GetBuiltinAggregateFunction(planning.context, CombineAggrFun::Name, {state_type});
		FunctionBinder function_binder(planning.context);
		aggregates.push_back(function_binder.BindAggregateFunction(combine, std::move(arguments)));
	}
	const idx_t group_count = groups.size();
	const idx_t aggregate_count = aggregates.size();
	const auto group_index = binder.GenerateTableIndex();
	const auto aggregate_index = binder.GenerateTableIndex();
	auto upper = make_uniq<LogicalAggregate>(group_index, aggregate_index, std::move(aggregates));
	upper->groups = std::move(groups);
	const bool has_cardinality = input->has_estimated_cardinality;
	const idx_t cardinality = input->estimated_cardinality;
	upper->children.push_back(std::move(input));
	upper->ResolveOperatorTypes();

	vector<unique_ptr<Expression>> select_list;
	for (idx_t i = 0; i < group_count; i++) {
		select_list.push_back(
		    make_uniq<BoundColumnRefExpression>(upper->types[i], ColumnBinding(group_index, ProjectionIndex(i))));
	}
	for (idx_t j = 0; j < aggregate_count; j++) {
		unique_ptr<Expression> ref = make_uniq<BoundColumnRefExpression>(
		    upper->types[group_count + j], ColumnBinding(aggregate_index, ProjectionIndex(j)));
		select_list.push_back(planning.input.optimizer.BindScalarFunction("finalize", std::move(ref)));
	}
	auto projection = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(select_list));
	if (has_cardinality) {
		upper->SetEstimatedCardinality(cardinality);
		projection->SetEstimatedCardinality(cardinality);
	}
	projection->children.push_back(std::move(upper));
	projection->ResolveOperatorTypes();
	return std::move(projection);
}

namespace {

//! What every aggregate of an aggregate the workers split exports: the aggregates that export, the state each
//! returns and the layout that crosses the wire, in the order of the aggregate's expressions
struct ExportedStates {
	vector<unique_ptr<Expression>> aggregates;
	vector<LogicalType> state_types;
	vector<LogicalType> layout_types;
	//! What the note of the cut says about them
	string detail;
};

//! Exports every aggregate of `aggr` (CanExport), and checks what merges the states: combine_aggr binds to them,
//! and finalize(combine_aggr(state)) gives back the type of the aggregate. False with `why` otherwise.
bool ExportStates(ClientContext &context, Optimizer &optimizer, bool allow_approx, const LogicalAggregate &aggr,
                  ExportedStates &result, string &why) {
	for (auto &expr : aggr.expressions) {
		if (expr->GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) {
			why = "not an aggregate expression";
			return false;
		}
		if (!CanExport(expr->Cast<BoundAggregateExpression>(), allow_approx, why)) {
			return false;
		}
	}
	vector<LogicalType> original_types;
	try {
		for (auto &expr : aggr.expressions) {
			auto &bound = expr->Cast<BoundAggregateExpression>();
			auto name = bound.Function().GetName().GetIdentifierName();
			original_types.push_back(bound.GetReturnType());
			auto copy = unique_ptr_cast<Expression, BoundAggregateExpression>(expr->Copy());
			if (name == "sum_no_overflow" && bound.GetReturnType().id() == LogicalTypeId::DECIMAL &&
			    !bound.GetFilter()) {
				// Statistics propagation swapped in the int64 implementation. Its exported state records the
				// physical argument type, and finalize would return HUGEINT instead of the DECIMAL.
				vector<unique_ptr<Expression>> children;
				vector<LogicalType> child_types;
				for (auto &child : bound.GetChildren()) {
					children.push_back(child->Copy());
					child_types.push_back(child->GetReturnType());
				}
				auto sum = GetBuiltinAggregateFunction(context, "sum", child_types);
				FunctionBinder rebind(context);
				copy = rebind.BindAggregateFunction(sum, std::move(children));
				result.detail += "[sum_no_overflow(DECIMAL) bound again as sum] ";
			}
			// The layout has to be taken before the export: afterwards the function returns the state type.
			const bool ordered = copy->GetOrderBys() && !copy->GetOrderBys()->orders.empty();
			LogicalType layout_type;
			if (!ordered) {
				layout_type = copy->Function().GetStateType(copy->BindInfo().get()).type;
			}
			auto exported = ExportAggregateFunction::Bind(std::move(copy));
			if (ordered) {
				layout_type = LogicalType::LIST(ListType::GetChildType(exported->GetReturnType()));
			}
			if (!exported->GetReturnType().IsAggregateState()) {
				why = "exporting " + name + " does not give a state";
				return false;
			}
			result.detail += name + " -> " + layout_type.ToString() + "; ";
			result.state_types.push_back(exported->GetReturnType());
			result.layout_types.push_back(layout_type);
			result.aggregates.push_back(std::move(exported));
		}
		// finalize(combine_aggr(state)) must give back the type of the original aggregate. Checked before anything
		// is moved out of the plan.
		for (idx_t j = 0; j < result.state_types.size(); j++) {
			auto probe = optimizer.BindScalarFunction(
			    "finalize", make_uniq<BoundColumnRefExpression>(result.state_types[j], ColumnBinding()));
			if (probe->GetReturnType() != original_types[j]) {
				why = "finalize of the " +
				      aggr.expressions[j]->Cast<BoundAggregateExpression>().Function().GetName().GetIdentifierName() +
				      " state returns " + probe->GetReturnType().ToString() + ", the aggregate returns " +
				      original_types[j].ToString();
				return false;
			}
		}
	} catch (std::exception &ex) {
		RethrowIfFatal(ex);
		why = "export failed: " + ErrorData(ex).RawMessage();
		return false;
	}
	try {
		// (what binds combine_aggr is the type of the column, not where it is: a probe reads no table)
		for (idx_t j = 0; j < result.state_types.size(); j++) {
			CombineState(context, TableIndex(), j, result.layout_types[j], result.state_types[j]);
		}
	} catch (std::exception &ex) {
		RethrowIfFatal(ex);
		why = "cannot merge the states: " + ErrorData(ex).RawMessage();
		return false;
	}
	return true;
}

} // namespace

bool SplitAggregate(Planning &planning, LogicalAggregate &aggr, AggregateSplit &split) {
	ExportedStates states;
	string why;
	if (!ExportStates(planning.context, planning.input.optimizer, planning.allow_approx, aggr, states, why)) {
		planning.Note("no-agg-cut", why);
		return false;
	}
	const idx_t group_count = aggr.groups.size();
	const idx_t aggr_count = aggr.expressions.size();
	const idx_t user_grouping_count = aggr.grouping_functions.size();
	const bool multi_set = aggr.grouping_sets.size() > 1;
	const auto state_types = std::move(states.state_types);
	string detail = std::move(states.detail);

	// Worker aggregate: the same groups and grouping sets, every aggregate exports its state.
	auto worker = make_uniq<LogicalAggregate>(aggr.group_index, aggr.aggregate_index, std::move(states.aggregates));
	worker->groupings_index = aggr.groupings_index;
	for (auto &group : aggr.groups) {
		worker->groups.push_back(group->Copy());
	}
	worker->grouping_sets = aggr.grouping_sets;
	worker->grouping_functions = aggr.grouping_functions;
	worker->distinct_validity = aggr.distinct_validity;
	for (auto &stats : aggr.group_stats) {
		worker->group_stats.push_back(stats ? stats->ToUnique() : nullptr);
	}
	if (multi_set) {
		// An extra GROUPING(all groups) column tells the grouping sets apart. Without it a detail row with a NULL
		// key and a subtotal row would be merged into one group.
		unsafe_vector<ProjectionIndex> all_groups;
		for (idx_t i = 0; i < group_count; i++) {
			all_groups.push_back(ProjectionIndex(i));
		}
		worker->grouping_functions.push_back(std::move(all_groups));
		if (!worker->groupings_index.IsValid()) {
			worker->groupings_index = planning.input.optimizer.binder.GenerateTableIndex();
		}
		detail += "grouping id column appended; ";
	}
	const idx_t worker_grouping_count = worker->grouping_functions.size();
	// (an aggregate's types are those of its own expressions: it needs no child for them)
	worker->ResolveOperatorTypes();
	if (aggr.has_estimated_cardinality) {
		worker->SetEstimatedCardinality(aggr.estimated_cardinality);
	}

	// What reads the worker's output: its columns, the state columns as their layout types.
	vector<LogicalType> gather_types = worker->types;
	for (idx_t j = 0; j < aggr_count; j++) {
		gather_types[group_count + j] = states.layout_types[j];
	}
	auto gather_index = planning.input.optimizer.binder.GenerateTableIndex();
	// What referred to the aggregate: its groups, its aggregates, the query's GROUPING() columns
	vector<ColumnBinding> old_bindings;
	for (idx_t i = 0; i < group_count; i++) {
		old_bindings.emplace_back(aggr.group_index, ProjectionIndex(i));
	}
	for (idx_t j = 0; j < aggr_count; j++) {
		old_bindings.emplace_back(aggr.aggregate_index, ProjectionIndex(j));
	}
	for (idx_t m = 0; m < user_grouping_count; m++) {
		old_bindings.emplace_back(aggr.groupings_index, ProjectionIndex(m));
	}
	const bool has_cardinality = aggr.has_estimated_cardinality;
	const idx_t cardinality = aggr.estimated_cardinality;
	// combine_aggr per state, grouped by the keys and the grouping columns, and a projection of the groups,
	// finalize(state) and the query's GROUPING() columns, in the order of old_bindings. Whoever merges builds it
	// here, so that it is the same above a gather and above an exchange scan.
	split.merge = [&planning, group_count, aggr_count, user_grouping_count, worker_grouping_count, gather_types,
	               gather_index, state_types, has_cardinality,
	               cardinality](unique_ptr<LogicalOperator> leaf) -> unique_ptr<LogicalOperator> {
		vector<unique_ptr<Expression>> aggregates;
		for (idx_t j = 0; j < aggr_count; j++) {
			aggregates.push_back(CombineState(planning.context, gather_index, group_count + j,
			                                  gather_types[group_count + j], state_types[j]));
		}
		auto upper_group_index = planning.input.optimizer.binder.GenerateTableIndex();
		auto upper_aggregate_index = planning.input.optimizer.binder.GenerateTableIndex();
		auto upper = make_uniq<LogicalAggregate>(upper_group_index, upper_aggregate_index, std::move(aggregates));
		for (idx_t i = 0; i < group_count; i++) {
			upper->groups.push_back(
			    make_uniq<BoundColumnRefExpression>(gather_types[i], ColumnBinding(gather_index, ProjectionIndex(i))));
		}
		for (idx_t m = 0; m < worker_grouping_count; m++) {
			auto column = group_count + aggr_count + m;
			upper->groups.push_back(make_uniq<BoundColumnRefExpression>(
			    gather_types[column], ColumnBinding(gather_index, ProjectionIndex(column))));
		}
		upper->children.push_back(std::move(leaf));
		upper->ResolveOperatorTypes();
		if (has_cardinality) {
			upper->SetEstimatedCardinality(cardinality);
		}

		auto proj_index = planning.input.optimizer.binder.GenerateTableIndex();
		vector<unique_ptr<Expression>> select_list;
		for (idx_t i = 0; i < group_count; i++) {
			select_list.push_back(make_uniq<BoundColumnRefExpression>(
			    upper->types[i], ColumnBinding(upper_group_index, ProjectionIndex(i))));
		}
		const idx_t upper_group_count = upper->groups.size();
		for (idx_t j = 0; j < aggr_count; j++) {
			unique_ptr<Expression> ref = make_uniq<BoundColumnRefExpression>(
			    upper->types[upper_group_count + j], ColumnBinding(upper_aggregate_index, ProjectionIndex(j)));
			select_list.push_back(planning.input.optimizer.BindScalarFunction("finalize", std::move(ref)));
		}
		for (idx_t m = 0; m < user_grouping_count; m++) {
			select_list.push_back(make_uniq<BoundColumnRefExpression>(
			    upper->types[group_count + m], ColumnBinding(upper_group_index, ProjectionIndex(group_count + m))));
		}
		auto projection = make_uniq<LogicalProjection>(proj_index, std::move(select_list));
		if (has_cardinality) {
			projection->SetEstimatedCardinality(cardinality);
		}
		projection->children.push_back(std::move(upper));
		projection->ResolveOperatorTypes();
		return std::move(projection);
	};
	for (idx_t g = 0; g < group_count; g++) {
		split.shuffle_keys.push_back(g);
		split.shuffle_key_names.push_back(aggr.groups[g]->ToString());
	}
	if (multi_set) {
		// A subtotal row goes where its keys and its grouping set hash to, apart from detail rows with NULL keys
		split.shuffle_keys.push_back(group_count + aggr_count + worker_grouping_count - 1);
		split.shuffle_key_names.push_back("grouping id");
	}
	split.worker = std::move(worker);
	split.gather_types = std::move(gather_types);
	split.gather_index = gather_index;
	split.old_bindings = std::move(old_bindings);
	split.detail = std::move(detail);
	return true;
}

} // namespace skein
