// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/exec/topn_bounds.hpp"

#include "skein/exec/scan_worker.hpp"

#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/table_filter_set.hpp"

#include <algorithm>

namespace skein {

using namespace duckdb;

//! The tightest bound the tasks of a stage reported for its top-n: a row of its scan ordered after the bound of any
//! task is not among the top n rows, which that task holds n rows before
class TopNBounds::Threshold {
public:
	//! `nulls_first`: NULL is before every value, and passes the filter; `single_key`: the top-n orders by the
	//! column only, so that a row equal to the bound is not needed either
	Threshold(LogicalType type, bool descending, bool nulls_first = false, bool single_key = false);

	//! Returns whether `value` is tighter than what was known
	bool Report(const Value &value);
	//! The filter of the bound, of the column at `scan_position` of the scan; null while there is none
	unique_ptr<TableFilterSet> Filters(idx_t scan_position) const;

private:
	LogicalType type;
	bool descending;
	bool nulls_first;
	bool single_key;
	//! NULL while no task reported a bound
	Value bound;
};

//===--------------------------------------------------------------------===//
// TopNBounds::Threshold
//===--------------------------------------------------------------------===//
TopNBounds::Threshold::Threshold(LogicalType type_p, bool descending_p, bool nulls_first_p, bool single_key_p)
    : type(std::move(type_p)), descending(descending_p), nulls_first(nulls_first_p), single_key(single_key_p),
      bound(type) {
}

bool TopNBounds::Threshold::Report(const Value &value) {
	if (value.IsNull()) {
		return false;
	}
	auto cast = value.DefaultTryCastAs(type);
	if (!cast || cast->IsNull()) {
		return false;
	}
	if (!bound.IsNull() && (descending ? *cast <= bound : *cast >= bound)) {
		return false;
	}
	bound = *cast;
	return true;
}

unique_ptr<TableFilterSet> TopNBounds::Threshold::Filters(idx_t scan_position) const {
	if (bound.IsNull()) {
		return nullptr;
	}
	ExpressionType comparison;
	if (descending) {
		comparison = single_key ? ExpressionType::COMPARE_GREATERTHAN : ExpressionType::COMPARE_GREATERTHANOREQUALTO;
	} else {
		comparison = single_key ? ExpressionType::COMPARE_LESSTHAN : ExpressionType::COMPARE_LESSTHANOREQUALTO;
	}
	auto filter = BoundComparisonExpression::Create(comparison, make_uniq<BoundReferenceExpression>(type, 0),
	                                                make_uniq<BoundConstantExpression>(bound));
	if (nulls_first) {
		vector<unique_ptr<Expression>> either;
		either.push_back(ExpressionFilter::CreateNullCheckExpression(make_uniq<BoundReferenceExpression>(type, 0),
		                                                             ExpressionType::OPERATOR_IS_NULL));
		either.push_back(std::move(filter));
		filter = BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_OR, std::move(either));
	}
	auto result = make_uniq<TableFilterSet>();
	result->PushFilter(ProjectionIndex(scan_position), make_uniq<ExpressionFilter>(std::move(filter)));
	return result;
}

//===--------------------------------------------------------------------===//
// TopNBounds
//===--------------------------------------------------------------------===//
TopNBounds::TopNBounds(const StageGraph &graph) {
	for (auto &stage : graph.stages) {
		if (!stage.topn) {
			thresholds.emplace_back();
			positions.push_back(0);
			continue;
		}
		auto &spec = *stage.topn;
		thresholds.push_back(make_uniq<Threshold>(spec.type, spec.descending, spec.nulls_first, spec.single_key));
		positions.push_back(spec.scan_position);
	}
	pending.assign(thresholds.size(), false);
}

TopNBounds::~TopNBounds() {
}

bool TopNBounds::Needed(const StageGraph &graph) {
	return std::any_of(graph.stages.begin(), graph.stages.end(),
	                   [](const StageSpec &stage) { return stage.topn.has_value(); });
}

void TopNBounds::Report(idx_t stage, const Value &value) {
	lock_guard<mutex> guard(lock);
	if (disarmed || stage >= thresholds.size() || !thresholds[stage] || !thresholds[stage]->Report(value)) {
		return;
	}
	if (!armed) {
		pending[stage] = true;
		return;
	}
	Send(stage);
}

void TopNBounds::Arm(vector<ScanWorker *> workers) {
	lock_guard<mutex> guard(lock);
	if (disarmed) {
		return;
	}
	targets = std::move(workers);
	armed = true;
	for (idx_t s = 0; s < pending.size(); s++) {
		if (pending[s]) {
			pending[s] = false;
			Send(s);
		}
	}
}

void TopNBounds::Disarm() {
	lock_guard<mutex> guard(lock);
	disarmed = true;
	armed = false;
	targets.clear();
}

void TopNBounds::Send(idx_t stage) {
	auto filters = thresholds[stage]->Filters(positions[stage]);
	if (!filters) {
		return;
	}
	shared_ptr<const TableFilterSet> shared(std::move(filters));
	for (auto worker : targets) {
		worker->BoundTopN(stage, shared);
	}
}

} // namespace skein
