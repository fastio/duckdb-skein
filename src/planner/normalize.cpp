// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/planner/normalize.hpp"

#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/parser/qualified_name.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_cte.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_distinct.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/transaction/meta_transaction.hpp"

#include "skein/errors.hpp"
#include "skein/planner/scans.hpp"

#include <mutex>

namespace skein {

using namespace duckdb;

namespace {

bool OneOf(const string &name, const char *const *names, idx_t count) {
	for (idx_t i = 0; i < count; i++) {
		if (name == names[i]) {
			return true;
		}
	}
	return false;
}

//===--------------------------------------------------------------------===//
// Function classes
//===--------------------------------------------------------------------===//
// CONSISTENT_WITHIN_QUERY functions whose result depends on the input and on the session's TimeZone / Calendar
// only: the date arithmetic of the ICU extension. The workers take those settings over, so they compute the same.
// Every other function of that stability is taken to read the initiator's session or transaction; a function
// nobody classified stays here instead of being silently different on a worker. test/sql/skein.test holds the
// full list of both groups, so a DuckDB upgrade that adds a function fails there.
const char *const SESSION_SETTING_FUNCTIONS[] = {
    // a cast is as stable as the cast function behind it; of the built-in casts only the time zone ones are not
    // CONSISTENT
    "__cast",
    "+",
    "-",
    "age",
    "century",
    "date_diff",
    "date_part",
    "date_sub",
    "date_trunc",
    "datediff",
    "datepart",
    "datesub",
    "datetrunc",
    "day",
    "dayname",
    "dayofmonth",
    "dayofweek",
    "dayofyear",
    "decade",
    "epoch",
    "epoch_ms",
    "epoch_ns",
    "epoch_us",
    "era",
    "generate_series",
    "hour",
    "isodow",
    "isoyear",
    "julian",
    "last_day",
    "make_timestamptz",
    "microsecond",
    "millennium",
    "millisecond",
    "minute",
    "month",
    "monthname",
    "nanosecond",
    "quarter",
    "range",
    "second",
    "strftime",
    "strptime",
    "time_bucket",
    "timezone",
    "timezone_hour",
    "timezone_minute",
    "try_strptime",
    "week",
    "weekday",
    "weekofyear",
    "year",
    "yearweek",
};

// VOLATILE functions with no state behind them: a worker may evaluate them wherever they are.
const char *const STATELESS_VOLATILE_FUNCTIONS[] = {
    "error",
#ifdef SKEIN_TESTING
    "skein_test_concurrent_evaluations",
    "skein_test_operator_memory_limit",
#endif
};

// VOLATILE functions that give an independent value per row.
const char *const PER_ROW_FUNCTIONS[] = {"random", "uuid", "uuidv4", "uuidv7", "gen_random_uuid"};

template <idx_t N>
bool OneOf(const string &name, const char *const (&names)[N]) {
	return OneOf(name, names, N);
}

string NameOf(const BoundFunctionExpression &function) {
	return function.Function().GetName().GetIdentifierName();
}

//! age(x): the age at the date of the current transaction. Neither a constant nor the same on a worker, whose
//! transaction starts later. (The TIMESTAMP overload is marked CONSISTENT although it reads the transaction.)
bool IsUnaryAge(const Expression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return false;
	}
	auto &function = expr.Cast<BoundFunctionExpression>();
	return function.GetChildren().size() == 1 && NameOf(function) == "age";
}

//! The scalar and aggregate functions a node of this build has when it starts: those of DuckDB and of the
//! extensions linked into it. Read once from a database of its own, which is what a node is before anybody
//! registers anything. Empty when that could not be done; nothing is then taken for a session function.
const duckdb::unordered_set<string> &FunctionsOfTheBuild() {
	static std::once_flag once;
	static duckdb::unordered_set<string> names;
	std::call_once(once, []() {
		try {
			DBConfig config;
			config.SetOptionByName("threads", Value::BIGINT(1));
			DuckDB database(nullptr, &config);
			Connection connection(database);
			auto result = connection.Query("SELECT DISTINCT lower(function_name) FROM duckdb_functions() "
			                               "WHERE function_type IN ('scalar', 'aggregate')");
			if (result->HasError()) {
				return;
			}
			for (auto &row : *result) {
				names.insert(row.GetValue<string>(0));
			}
		} catch (std::exception &ex) {
			RethrowIfFatal(ex);
			names.clear();
		}
	});
	return names;
}

//! Whether `function` was registered in this process by a client (a UDF) rather than by DuckDB or an extension:
//! the other nodes do not have it. The catalog does not tell the two apart, so what tells is that a node that
//! just started has no function of that name. (The function of an extension loaded later is not one: the
//! workers load the extensions of the initiator's session.)
template <class ENTRY>
bool IsSessionFunction(ClientContext &context, const BoundSimpleFunction &function) {
	try {
		auto entry = Catalog::GetEntry<ENTRY>(
		    context, QualifiedName(Identifier::InvalidCatalog(), function.GetSchemaName(), function.GetName()),
		    OnEntryNotFound::RETURN_NULL);
		if (!entry || !entry->extension_name.empty()) {
			return false;
		}
		auto &known = FunctionsOfTheBuild();
		return !known.empty() && !known.count(StringUtil::Lower(function.GetName().GetIdentifierName()));
	} catch (std::exception &ex) {
		RethrowIfFatal(ex);
		// not a function of the catalog (an operator DuckDB binds by itself)
		return false;
	}
}

//===--------------------------------------------------------------------===//
// Normalizer
//===--------------------------------------------------------------------===//
struct Normalizer {
	Optimizer &optimizer;
	ClientContext &context;
	Reach reach = Reach::WORKER;
	string what;
	//! Functions of that stability seen in the expression that is being classified
	bool saw_volatile = false;
	bool saw_query_value = false;

	void Restrict(Reach to, const string &name) {
		if (to > reach) {
			reach = to;
			what = name;
		}
	}

	//! age(x) -> age(midnight of this transaction's date, x)
	void PinAge(unique_ptr<Expression> &expr) {
		auto &function = expr->Cast<BoundFunctionExpression>();
		auto &argument = function.GetChildren()[0];
		auto start = MetaTransaction::Get(context).start_timestamp;
		try {
			Value midnight;
			switch (argument->GetReturnType().id()) {
			case LogicalTypeId::TIMESTAMP:
				midnight = Value::TIMESTAMP(Timestamp::FromDatetime(Timestamp::GetDate(start), dtime_t(0)));
				break;
			case LogicalTypeId::TIMESTAMP_TZ: {
				// midnight in the session's time zone and calendar
				auto truncated = optimizer.BindScalarFunction(
				    "date_trunc", make_uniq<BoundConstantExpression>(Value("day")),
				    make_uniq<BoundConstantExpression>(Value::TIMESTAMPTZ(timestamp_tz_t(start))));
				midnight = ExpressionExecutor::EvaluateScalar(context, *truncated);
				break;
			}
			default:
				return;
			}
			if (midnight.type() != argument->GetReturnType()) {
				return;
			}
			auto pinned =
			    optimizer.BindScalarFunction("age", make_uniq<BoundConstantExpression>(midnight), argument->Copy());
			if (pinned->GetReturnType() != expr->GetReturnType()) {
				return;
			}
			pinned->SetAlias(expr->GetAlias());
			expr = std::move(pinned);
		} catch (std::exception &ex) {
			RethrowIfFatal(ex);
			// left as it is: the operator then stays on the initiator
		}
	}

	//! Replaces the parts of `expr` that have no input but a value of their own in this query by that value
	void Fold(unique_ptr<Expression> &expr) {
		if (expr->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
			return;
		}
		if (IsUnaryAge(*expr)) {
			PinAge(expr);
		}
		if (expr->GetExpressionClass() != ExpressionClass::BOUND_LAMBDA && expr->IsFoldable() &&
		    expr->RequiresRebind()) {
			Value value;
			if (ExpressionExecutor::TryEvaluateScalar(context, *expr, value) && value.type() == expr->GetReturnType()) {
				auto constant = make_uniq<BoundConstantExpression>(std::move(value));
				constant->SetAlias(expr->GetAlias());
				expr = std::move(constant);
				return;
			}
		}
		ExpressionIterator::EnumerateChildren(*expr, [&](unique_ptr<Expression> &child) { Fold(child); });
	}

	void Classify(const Expression &expr) {
		switch (expr.GetExpressionClass()) {
		case ExpressionClass::BOUND_FUNCTION: {
			auto &function = expr.Cast<BoundFunctionExpression>();
			auto name = NameOf(function);
			switch (function.Function().GetStability()) {
			case FunctionStability::VOLATILE:
				saw_volatile = true;
				if (OneOf(name, PER_ROW_FUNCTIONS)) {
					Restrict(Reach::WORKER_BELOW_AGGREGATE, name);
				} else if (!OneOf(name, STATELESS_VOLATILE_FUNCTIONS)) {
					Restrict(Reach::INITIATOR, name);
				}
				break;
			case FunctionStability::CONSISTENT_WITHIN_QUERY:
				saw_query_value = true;
				if (!OneOf(name, SESSION_SETTING_FUNCTIONS)) {
					Restrict(Reach::INITIATOR, name);
				}
				break;
			default:
				break;
			}
			if (IsUnaryAge(expr)) {
				Restrict(Reach::INITIATOR, name);
			}
			if (IsSessionFunction<ScalarFunctionCatalogEntry>(context, function.Function())) {
				Restrict(Reach::INITIATOR,
				         name + " (a function registered in this session, which workers do not have)");
			}
			break;
		}
		case ExpressionClass::BOUND_AGGREGATE: {
			auto &aggregate = expr.Cast<BoundAggregateExpression>();
			if (aggregate.Function().GetStability() == FunctionStability::VOLATILE) {
				saw_volatile = true;
				Restrict(Reach::INITIATOR, aggregate.Function().GetName().GetIdentifierName());
			}
			if (IsSessionFunction<AggregateFunctionCatalogEntry>(context, aggregate.Function())) {
				Restrict(Reach::INITIATOR, aggregate.Function().GetName().GetIdentifierName() +
				                               " (a function registered in this session, which workers do not have)");
			}
			break;
		}
		default:
			break;
		}
		ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) { Classify(child); });
	}

	void Visit(unique_ptr<Expression> &expr) {
		Fold(expr);
		saw_volatile = false;
		saw_query_value = false;
		Classify(*expr);
		// What the walk above does not reach (the body of a lambda lives in the bind data of its function)
		if ((expr->IsVolatile() && !saw_volatile) || (expr->RequiresRebind() && !saw_query_value)) {
			Restrict(Reach::INITIATOR, "a lambda");
		}
	}

	//! The runtime parts of a pushed-down filter never reach a worker (see StaticFilters)
	void VisitFilter(unique_ptr<Expression> &expr) {
		if (expr->GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
			for (auto &child : expr->Cast<BoundConjunctionExpression>().GetChildrenMutable()) {
				VisitFilter(child);
			}
			return;
		}
		if (!IsRuntimeFilter(*expr)) {
			Visit(expr);
		}
	}
};

} // namespace

Reach NormalizeOperator(Optimizer &optimizer, LogicalOperator &op, string &what) {
	Normalizer normalizer {optimizer, optimizer.context};
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *expr) { normalizer.Visit(*expr); });
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto &filters = op.Cast<LogicalGet>().table_filters;
		for (auto &&entry : filters) {
			normalizer.VisitFilter(ExpressionFilter::GetExpressionFilter(entry.Filter(), "skein").expr);
		}
		for (auto &filter : filters.GetMultiColumnFilters()) {
			normalizer.VisitFilter(ExpressionFilter::GetExpressionFilter(*filter, "skein").expr);
		}
	}
	what = normalizer.what;
	return normalizer.reach;
}

//===--------------------------------------------------------------------===//
// Order-dependent constructs
//===--------------------------------------------------------------------===//
namespace {

// Aggregates that return whichever input row comes first, last, or in the order the rows come
const char *const ORDER_SENSITIVE_AGGREGATES[] = {"first",     "last",       "any_value",    "arbitrary", "list",
                                                  "array_agg", "string_agg", "group_concat", "listagg"};

// Aggregates that pick one of several rows when their key ties. arg_min_null / arg_max_null are not listed: they
// are what the optimizer turns first(x ORDER BY y) / last(x ORDER BY y) into, and ties under an ORDER BY are not
// reported anywhere else either.
const char *const TIE_BREAKING_AGGREGATES[] = {"arg_max", "arg_min", "max_by", "min_by", "argmax", "argmin", "mode"};

void Add(vector<string> &found, string construct) {
	for (auto &existing : found) {
		if (existing == construct) {
			return;
		}
	}
	found.push_back(std::move(construct));
}

void FindInAggregate(const BoundAggregateExpression &aggregate, vector<string> &found) {
	if (aggregate.GetOrderBys() && !aggregate.GetOrderBys()->orders.empty()) {
		return;
	}
	auto name = aggregate.Function().GetName().GetIdentifierName();
	if (aggregate.GetAlias().GetIdentifierName() == "__collated_group") {
		Add(found, "the value shown for a group of a collated GROUP BY is any value of the group");
	} else if (OneOf(name, ORDER_SENSITIVE_AGGREGATES)) {
		Add(found, name + " without ORDER BY");
	} else if (OneOf(name, TIE_BREAKING_AGGREGATES)) {
		Add(found, name + " returns any of the rows that tie");
	}
}

bool IsRowsFrame(WindowBoundary boundary) {
	return boundary == WindowBoundary::CURRENT_ROW_ROWS || boundary == WindowBoundary::EXPR_PRECEDING_ROWS ||
	       boundary == WindowBoundary::EXPR_FOLLOWING_ROWS;
}

void FindInWindow(const BoundWindowExpression &window, vector<string> &found) {
	if (!window.OrderBy().empty()) {
		return;
	}
	switch (window.GetExpressionType()) {
	case ExpressionType::WINDOW_ROW_NUMBER:
	case ExpressionType::WINDOW_NTILE:
	case ExpressionType::WINDOW_FIRST_VALUE:
	case ExpressionType::WINDOW_LAST_VALUE:
	case ExpressionType::WINDOW_NTH_VALUE:
	case ExpressionType::WINDOW_LEAD:
	case ExpressionType::WINDOW_LAG:
	case ExpressionType::WINDOW_FILL:
		if (window.ArgOrders().empty()) {
			Add(found, StringUtil::Lower(ExpressionTypeToString(window.GetExpressionType())) +
			               " over a window without ORDER BY");
		}
		break;
	case ExpressionType::WINDOW_AGGREGATE: {
		if (IsRowsFrame(window.WindowStart()) || IsRowsFrame(window.WindowEnd())) {
			Add(found, "window aggregate with a ROWS frame and no ORDER BY");
			break;
		}
		if (window.AggregateFunction() && window.ArgOrders().empty()) {
			auto name = window.AggregateFunction()->GetName().GetIdentifierName();
			if (OneOf(name, ORDER_SENSITIVE_AGGREGATES)) {
				Add(found, name + " over a window without ORDER BY");
			} else if (OneOf(name, TIE_BREAKING_AGGREGATES)) {
				Add(found, name + " returns any of the rows that tie");
			}
		}
		break;
	}
	default:
		break;
	}
}

bool IsPlainAggregate(const Expression &expr, const char *name) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) {
		return false;
	}
	auto &aggregate = expr.Cast<BoundAggregateExpression>();
	return aggregate.Function().GetName().GetIdentifierName() == name && !aggregate.IsDistinct() &&
	       !aggregate.GetFilter() && (!aggregate.GetOrderBys() || aggregate.GetOrderBys()->orders.empty());
}

bool IsColumn(const Expression &expr, const ColumnBinding &binding) {
	return expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
	       expr.Cast<BoundColumnRefExpression>().Binding() == binding;
}

//! CASE WHEN <count> > 1 THEN error(...) ELSE <first> END
bool IsSingleRowGuard(const Expression &expr, const ColumnBinding &count, const ColumnBinding &first) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_CASE) {
		return false;
	}
	auto &guard = expr.Cast<BoundCaseExpression>();
	if (guard.CaseChecks().size() != 1 || !IsColumn(guard.Else(), first)) {
		return false;
	}
	auto &check = guard.CaseChecks()[0];
	auto &when = *check.when_expr;
	reference<const Expression> then = *check.then_expr;
	while (BoundCastExpression::IsCast(then.get())) {
		then = BoundCastExpression::Child(then.get().Cast<BoundFunctionExpression>());
	}
	if (when.GetExpressionType() != ExpressionType::COMPARE_GREATERTHAN ||
	    when.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION ||
	    then.get().GetExpressionClass() != ExpressionClass::BOUND_FUNCTION ||
	    NameOf(then.get().Cast<BoundFunctionExpression>()) != "error") {
		return false;
	}
	auto &comparison = when.Cast<BoundFunctionExpression>();
	auto &right = BoundComparisonExpression::Right(comparison);
	return IsColumn(BoundComparisonExpression::Left(comparison), count) &&
	       right.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
	       right.Cast<BoundConstantExpression>().GetValue() == Value::BIGINT(1);
}

//! Whether `expr` reads `first` anywhere but in the ELSE of a single-row guard
bool ReadsUnguarded(const Expression &expr, const ColumnBinding &count, const ColumnBinding &first) {
	if (IsSingleRowGuard(expr, count, first)) {
		return false;
	}
	if (IsColumn(expr, first)) {
		return true;
	}
	bool reads = false;
	ExpressionIterator::EnumerateChildren(
	    expr, [&](const Expression &child) { reads = reads || ReadsUnguarded(child, count, first); });
	return reads;
}

//! An ungrouped first(x), count_star() whose first is only read when the count is at most 1: the shape of an
//! uncorrelated scalar subquery (scalar_subquery_error_on_multiple_rows). Its first sees at most one row.
bool IsGuardedFirst(const LogicalProjection &projection, const LogicalOperator &child) {
	if (child.type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		return false;
	}
	auto &aggregate = child.Cast<LogicalAggregate>();
	if (!aggregate.groups.empty() || aggregate.grouping_sets.size() > 1 || aggregate.expressions.size() != 2) {
		return false;
	}
	for (idx_t f = 0; f < 2; f++) {
		if (!IsPlainAggregate(*aggregate.expressions[f], "first") ||
		    !IsPlainAggregate(*aggregate.expressions[1 - f], "count_star")) {
			continue;
		}
		ColumnBinding first(aggregate.aggregate_index, ProjectionIndex(f));
		ColumnBinding count(aggregate.aggregate_index, ProjectionIndex(1 - f));
		for (auto &expr : projection.expressions) {
			if (ReadsUnguarded(*expr, count, first)) {
				return false;
			}
		}
		return true;
	}
	return false;
}

struct OrderDependentFinder {
	const std::function<bool(const LogicalOperator &)> &is_distributed;
	vector<string> found;
	//! Table indexes of the CTEs that are computed from distributed rows
	duckdb::set<idx_t> distributed_ctes;
	//! Aggregate indexes of the guarded first(x), count_star() aggregates (FindGuardedFirsts)
	const duckdb::set<idx_t> &guarded_firsts;

	//! Returns whether `op` reads distributed rows
	bool Find(LogicalOperator &op);
};

bool OrderDependentFinder::Find(LogicalOperator &op) {
	bool distributed = is_distributed(op);
	if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
		distributed = distributed_ctes.count(op.Cast<LogicalCTERef>().cte_index.index) > 0;
	}
	for (idx_t i = 0; i < op.children.size(); i++) {
		distributed = Find(*op.children[i]) || distributed;
		// The first child of a CTE is its definition; what follows reads it through CTE scans.
		if (i == 0 && distributed &&
		    (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE ||
		     op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE)) {
			distributed_ctes.insert(op.Cast<LogicalCTE>().table_index.index);
		}
	}
	if (!distributed) {
		return false;
	}
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
		if (guarded_firsts.count(op.Cast<LogicalAggregate>().aggregate_index.index)) {
			break;
		}
		for (auto &expr : op.expressions) {
			if (expr->GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE) {
				FindInAggregate(expr->Cast<BoundAggregateExpression>(), found);
			}
		}
		break;
	case LogicalOperatorType::LOGICAL_WINDOW:
		for (auto &expr : op.expressions) {
			if (expr->GetExpressionClass() == ExpressionClass::BOUND_WINDOW) {
				FindInWindow(expr->Cast<BoundWindowExpression>(), found);
			}
		}
		break;
	case LogicalOperatorType::LOGICAL_DISTINCT: {
		auto &distinct = op.Cast<LogicalDistinct>();
		if (distinct.distinct_type == DistinctType::DISTINCT_ON &&
		    (!distinct.order_by || distinct.order_by->orders.empty())) {
			Add(found, "DISTINCT ON without ORDER BY");
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_LIMIT: {
		auto &limit = op.Cast<LogicalLimit>();
		if (limit.limit_val.Type() == LimitNodeType::CONSTANT_VALUE && limit.limit_val.GetConstantValue() == 0) {
			break;
		}
		reference<LogicalOperator> input = *op.children[0];
		while (input.get().type == LogicalOperatorType::LOGICAL_PROJECTION) {
			input = *input.get().children[0];
		}
		if (input.get().type != LogicalOperatorType::LOGICAL_ORDER_BY) {
			Add(found, "LIMIT without ORDER BY");
		}
		break;
	}
	default:
		break;
	}
	return true;
}

void FindGuardedFirsts(LogicalOperator &op, duckdb::set<idx_t> &found) {
	if (op.type == LogicalOperatorType::LOGICAL_PROJECTION && op.children.size() == 1 &&
	    IsGuardedFirst(op.Cast<LogicalProjection>(), *op.children[0])) {
		found.insert(op.children[0]->Cast<LogicalAggregate>().aggregate_index.index);
	}
	for (auto &child : op.children) {
		FindGuardedFirsts(*child, found);
	}
}

} // namespace

duckdb::set<idx_t> FindGuardedFirsts(LogicalOperator &plan) {
	duckdb::set<idx_t> found;
	FindGuardedFirsts(plan, found);
	return found;
}

vector<string> FindOrderDependent(LogicalOperator &plan,
                                  const std::function<bool(const LogicalOperator &)> &is_distributed,
                                  const duckdb::set<idx_t> &guarded_firsts) {
	OrderDependentFinder finder {is_distributed, {}, {}, guarded_firsts};
	finder.Find(plan);
	return std::move(finder.found);
}

} // namespace skein
