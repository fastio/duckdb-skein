// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/planner/runtime_filter.hpp"

#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/function/scalar/tablefilter_functions.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

#include "skein/contracts/binary_codec.hpp"
#include "skein/exec/bloom.hpp"
#include "skein/exec/filter_collector.hpp"
#include "skein/planner/cutter.hpp"
#include "skein/planner/plan_codec.hpp"

namespace skein {

using namespace duckdb;

namespace {

//! `input BETWEEN lowest key AND highest key` for a prefix range filter, the form a join's key filter takes for
//! integer keys: a bitmap in this process's memory. Its bounds are found through its range lookup, which answers
//! "no key in this range" only when that is certain, so the bounds found never exclude a key.
unique_ptr<Expression> KeyRange(const PrefixRangeFilter &filter, const LogicalType &key_type, const Expression &input) {
	switch (key_type.id()) {
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:
		break;
	default:
		return nullptr;
	}
	if (input.GetReturnType() != key_type || !filter.IsInitialized()) {
		return nullptr;
	}
	auto lowest = Value::MinimumValue(key_type).GetValue<hugeint_t>();
	auto highest = Value::MaximumValue(key_type).GetValue<hugeint_t>();
	auto key = [&](hugeint_t value) {
		return Value::HUGEINT(value).DefaultCastAs(key_type);
	};
	auto has_keys = [&](hugeint_t from, hugeint_t to) {
		return filter.LookupRange(key(from), key(to)) != FilterPropagateResult::FILTER_ALWAYS_FALSE;
	};
	if (!has_keys(lowest, highest)) {
		return nullptr;
	}
	// the smallest x with a key in [lowest, x]
	auto low = lowest;
	auto high = highest;
	while (low < high) {
		auto middle = low + (high - low) / 2;
		if (has_keys(lowest, middle)) {
			high = middle;
		} else {
			low = middle + 1;
		}
	}
	auto min = low;
	// the largest x with a key in [x, highest]
	high = highest;
	while (low < high) {
		auto middle = low + (high - low + 1) / 2;
		if (has_keys(middle, highest)) {
			low = middle;
		} else {
			high = middle - 1;
		}
	}
	vector<unique_ptr<Expression>> bounds;
	bounds.push_back(BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHANOREQUALTO, input.Copy(),
	                                                   make_uniq<BoundConstantExpression>(key(min))));
	bounds.push_back(BoundComparisonExpression::Create(ExpressionType::COMPARE_LESSTHANOREQUALTO, input.Copy(),
	                                                   make_uniq<BoundConstantExpression>(key(low))));
	return BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_AND, std::move(bounds));
}

//! The part of a runtime filter that is an ordinary expression now, or nullptr
unique_ptr<Expression> Materialize(const Expression &expr) {
	if (expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
		vector<unique_ptr<Expression>> kept;
		for (auto &child : expr.Cast<BoundConjunctionExpression>().GetChildren()) {
			auto part = Materialize(*child);
			if (part) {
				kept.push_back(std::move(part));
			}
		}
		if (kept.empty()) {
			return nullptr;
		}
		if (kept.size() == 1) {
			return std::move(kept[0]);
		}
		return BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_AND, std::move(kept));
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
		auto &function = expr.Cast<BoundFunctionExpression>();
		auto name = function.Function().GetName().GetIdentifierName();
		// "optional" marks a filter a scan may skip; what it wraps is the filter itself
		if (name == TableFilterOptionalFun::Name && function.BindInfo()) {
			auto &child = function.BindInfo()->Cast<OptionalFilterFunctionData>().child_filter_expr;
			return child ? Materialize(*child) : nullptr;
		}
		if (name == TableFilterSelectivityOptionalFun::Name && function.BindInfo()) {
			auto &child = function.BindInfo()->Cast<SelectivityOptionalFilterFunctionData>().child_filter_expr;
			return child ? Materialize(*child) : nullptr;
		}
		// a comparison with a value the join sets: taken as it is now
		if (name == TableFilterDynamicFun::Name) {
			if (!function.BindInfo() || function.GetChildren().size() != 1) {
				return nullptr;
			}
			auto &data = function.BindInfo()->Cast<DynamicFilterFunctionData>().filter_data;
			if (!data || !data->initialized) {
				return nullptr;
			}
			return data->ToExpression(*function.GetChildren()[0]);
		}
		if (name == TableFilterPrefixRangeFun::Name) {
			if (!function.BindInfo() || function.GetChildren().size() != 1) {
				return nullptr;
			}
			auto &data = function.BindInfo()->Cast<PrefixRangeFunctionData>();
			return data.filter ? KeyRange(*data.filter, data.key_type, *function.GetChildren()[0]) : nullptr;
		}
	}
	// whatever else refers to runtime state (a bloom filter, anything nested) stays here
	return IsRuntimeFilter(expr) ? nullptr : expr.Copy();
}

optional_ptr<LogicalGet> FindScan(LogicalOperator &op, idx_t table_index) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = op.Cast<LogicalGet>();
		return get.table_index.index == table_index ? &get : nullptr;
	}
	for (auto &child : op.children) {
		auto found = FindScan(*child, table_index);
		if (found) {
			return found;
		}
	}
	return nullptr;
}

//! The scan of a sub-plan whose splits the workers share
LogicalGet &SplitScanOf(LogicalOperator &plan, idx_t table_index) {
	auto scan = FindScan(plan, table_index);
	if (!scan) {
		throw InternalException("skein: a sub-plan has lost its scan");
	}
	return *scan;
}

} // namespace

unique_ptr<TableFilterSet> MaterializeRuntimeFilters(const TableFilterSet &filters) {
	auto result = make_uniq<TableFilterSet>();
	bool any = false;
	for (auto &entry : filters) {
		auto part = Materialize(*ExpressionFilter::GetExpressionFilter(entry.Filter(), "skein").expr);
		if (part) {
			result->PushFilter(entry.GetIndex(), make_uniq<ExpressionFilter>(std::move(part)));
			any = true;
		}
	}
	// filters over several columns are not produced by joins
	return any ? std::move(result) : nullptr;
}

unique_ptr<TableFilterSet> CopyFilters(const TableFilterSet &filters) {
	auto result = make_uniq<TableFilterSet>();
	for (auto &entry : filters) {
		result->PushFilter(entry.GetIndex(), ExpressionFilter::GetExpressionFilter(entry.Filter(), "skein").Copy());
	}
	for (auto &filter : filters.GetMultiColumnFilters()) {
		result->PushMultiColumnFilter(ExpressionFilter::GetExpressionFilter(*filter, "skein").Copy());
	}
	return result;
}

void AddScanFilters(LogicalOperator &plan, idx_t scan_table_index, const TableFilterSet &filters) {
	auto &scan = SplitScanOf(plan, scan_table_index);
	auto column_count = scan.GetColumnIds().size();
	// (all are checked and copied before the first is added: a plan whose filters cannot be added stays as it was)
	vector<std::pair<ProjectionIndex, unique_ptr<TableFilter>>> copies;
	for (auto &entry : filters) {
		if (entry.GetIndex().GetIndex() >= column_count) {
			throw InternalException("skein: a runtime filter refers to a column the scan does not read");
		}
		auto &filter = ExpressionFilter::GetExpressionFilter(entry.Filter(), "skein");
		if (!filter.column_indexes.empty()) {
			throw InternalException("skein: a runtime filter of one column refers to several");
		}
		copies.emplace_back(entry.GetIndex(), filter.Copy());
	}
	for (auto &copy : copies) {
		scan.table_filters.PushFilter(copy.first, std::move(copy.second));
	}
}

string AddScanFilters(ClientContext &context, const string &plan_bytes, idx_t scan_table_index,
                      const TableFilterSet &filters) {
	auto plan = DeserializePlan(context, plan_bytes, true);
	auto types = plan->types;
	AddScanFilters(*plan, scan_table_index, filters);
	auto result = SerializePlan(*plan);
	if (DeserializePlan(context, result)->types != types) {
		throw InternalException("skein: the sub-plan changes its types with the runtime filters");
	}
	return result;
}

string EncodeFilters(const TableFilterSet &filters) {
	// (as their expressions: TableFilterSet writes the legacy filters, which need the types of the columns back.
	// Written where they are: serializing does not change them)
	vector<std::pair<idx_t, reference<const unique_ptr<Expression>>>> entries;
	for (auto &entry : filters) {
		auto &filter = ExpressionFilter::GetExpressionFilter(entry.Filter(), "skein");
		entries.emplace_back(entry.GetIndex().GetIndex(), filter.expr);
	}
	MemoryStream stream;
	SerializationOptions options;
	options.storage_compatibility = StorageCompatibility::Latest();
	BinarySerializer serializer(stream, options);
	serializer.Begin();
	serializer.WriteList(100, "filters", entries.size(), [&](Serializer::List &list, idx_t i) {
		list.WriteObject([&](Serializer &object) {
			object.WriteProperty<idx_t>(100, "column", entries[i].first);
			object.WriteProperty(101, "expression", entries[i].second.get());
		});
	});
	serializer.End();
	return string(const_char_ptr_cast(stream.GetData()), stream.GetPosition());
}

unique_ptr<TableFilterSet> DecodeFilters(ClientContext &context, const string &bytes) {
	if (bytes.empty()) {
		throw InvalidInputException("skein: the runtime filters are missing from the call");
	}
	bound_parameter_map_t parameters;
	return DecodeBinary(bytes, [&](Deserializer &deserializer) {
		deserializer.Set<ClientContext &>(context);
		deserializer.Set<bound_parameter_map_t &>(parameters);
		auto result = make_uniq<TableFilterSet>();
		deserializer.ReadList(100, "filters", [&](Deserializer::List &list, idx_t) {
			list.ReadObject([&](Deserializer &object) {
				auto column = object.ReadProperty<idx_t>(100, "column");
				auto expression = object.ReadProperty<unique_ptr<Expression>>(101, "expression");
				result->PushFilter(ProjectionIndex(column), make_uniq<ExpressionFilter>(std::move(expression)));
			});
		});
		return result;
	});
}

unique_ptr<TableFilterSet> FiltersOf(const RuntimeFilterSpec &spec, const CollectedFilter &collected,
                                     const vector<LogicalType> &types, bool bloom) {
	if (spec.scan_positions.size() != spec.columns.size() || types.size() != spec.columns.size() ||
	    collected.min.size() != spec.columns.size() || spec.columns.empty()) {
		throw InternalException("skein: the values collected for runtime filter %llu do not match its keys", spec.id);
	}
	auto result = make_uniq<TableFilterSet>();
	if (collected.rows == 0) {
		// no row of the build side has a key that can match
		auto &type = types[0];
		vector<unique_ptr<Expression>> never;
		never.push_back(ExpressionFilter::CreateNullCheckExpression(make_uniq<BoundReferenceExpression>(type, 0),
		                                                            ExpressionType::OPERATOR_IS_NULL));
		never.push_back(ExpressionFilter::CreateNullCheckExpression(make_uniq<BoundReferenceExpression>(type, 0),
		                                                            ExpressionType::OPERATOR_IS_NOT_NULL));
		result->PushFilter(ProjectionIndex(spec.scan_positions[0]),
		                   make_uniq<ExpressionFilter>(
		                       BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_AND, std::move(never))));
		return result;
	}
	const bool use_bloom = bloom && collected.in_overflow && collected.bloom.size() == spec.columns.size();
	for (idx_t k = 0; k < spec.columns.size(); k++) {
		auto &type = types[k];
		if (collected.min[k].IsNull() || collected.max[k].IsNull()) {
			continue;
		}
		auto low_cast = collected.min[k].DefaultTryCastAs(type);
		auto high_cast = collected.max[k].DefaultTryCastAs(type);
		if (!low_cast || !high_cast) {
			continue;
		}
		auto low = *low_cast;
		auto high = *high_cast;
		auto column = make_uniq<BoundReferenceExpression>(type, 0);
		unique_ptr<Expression> filter;
		if (Value::NotDistinctFrom(low, high)) {
			filter = BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL, column->Copy(),
			                                           make_uniq<BoundConstantExpression>(low));
		} else {
			vector<unique_ptr<Expression>> parts;
			parts.push_back(BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHANOREQUALTO,
			                                                  column->Copy(), make_uniq<BoundConstantExpression>(low)));
			parts.push_back(BoundComparisonExpression::Create(ExpressionType::COMPARE_LESSTHANOREQUALTO, column->Copy(),
			                                                  make_uniq<BoundConstantExpression>(high)));
			vector<Value> values;
			if (!collected.in_overflow && k < collected.in.size()) {
				for (auto &value : collected.in[k]) {
					auto cast = value.IsNull() ? optional<Value>() : value.DefaultTryCastAs(type);
					if (cast) {
						values.push_back(*cast);
					}
				}
				if (values.size() != collected.in[k].size()) {
					values.clear();
				}
			}
			if (!values.empty()) {
				parts.push_back(ExpressionFilter::CreateInExpression(column->Copy(), std::move(values)));
			} else if (use_bloom && collected.bloom[k]) {
				parts.push_back(
				    BloomProbe(make_shared_ptr<const SkeinBloom>(*collected.bloom[k]), type, column->Copy()));
			}
			filter = BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_AND, std::move(parts));
		}
		result->PushFilter(ProjectionIndex(spec.scan_positions[k]), make_uniq<ExpressionFilter>(std::move(filter)));
	}
	return result->HasFilters() ? std::move(result) : nullptr;
}

} // namespace skein
