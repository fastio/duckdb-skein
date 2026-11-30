// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// Questions about a logical plan that the cuts of several planner files ask alike
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/exception.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/planner/joinside.hpp"
#include "duckdb/planner/logical_operator.hpp"

namespace duckdb {
class LogicalComparisonJoin;
} // namespace duckdb

namespace skein {

using duckdb::unique_ptr;

//! What putting a sub-plan into stages throws when the workers cannot run a part of it as it is: whoever puts it
//! into stages catches it, puts the plan back and notes why (a no-cut, a no-merge). Neither an error of the
//! statement (InvalidInputException) nor a broken invariant (InternalException, which MustPropagate lets through).
class CutRefusedException : public duckdb::Exception {
public:
	explicit CutRefusedException(const duckdb::string &msg) : Exception(duckdb::ExceptionType::NOT_IMPLEMENTED, msg) {
	}
	template <typename... ARGS>
	explicit CutRefusedException(const duckdb::string &msg, ARGS &&...params)
	    : CutRefusedException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}
};

//! Gives `target` `value` for as long as it lives, and puts back what it had, also when what runs meanwhile throws
template <class T>
class ScopedValue {
public:
	ScopedValue(T &target_p, T value) : target(target_p), previous(std::move(target_p)) {
		target = std::move(value);
	}
	~ScopedValue() {
		target = std::move(previous);
	}
	ScopedValue(const ScopedValue &) = delete;
	ScopedValue &operator=(const ScopedValue &) = delete;

private:
	T &target;
	T previous;
};

//! Where an estimate of rows or bytes stops growing: below the largest idx_t, which optional_idx takes for no value
inline constexpr duckdb::idx_t SATURATED_ESTIMATE = duckdb::NumericLimits<duckdb::idx_t>::Maximum() - 1;

//! a + b, or SATURATED_ESTIMATE when that is more
inline duckdb::idx_t SaturatingAdd(duckdb::idx_t a, duckdb::idx_t b) {
	return a > SATURATED_ESTIMATE - b ? SATURATED_ESTIMATE : a + b;
}

//! a * b, or SATURATED_ESTIMATE when that is more
inline duckdb::idx_t SaturatingMultiply(duckdb::idx_t a, duckdb::idx_t b) {
	return b != 0 && a > SATURATED_ESTIMATE / b ? SATURATED_ESTIMATE : a * b;
}

//! What a note calls side 0 and side 1 of a join
inline constexpr const char *SIDE_NAMES[2] = {"left", "right"};

//! An equality a join can spread its rows by: = or IS NOT DISTINCT FROM
bool IsEquality(const duckdb::JoinCondition &condition);
//! A filter or a projection with one child: what a chain above a scan, a gather or a CTE leaf is made of
bool IsChainLink(const duckdb::LogicalOperator &op);
//! `link`, a filter or a projection (IsChainLink), without its child, under its own table index: the plan keeps
//! the original until whoever takes the copy is known to keep it
unique_ptr<duckdb::LogicalOperator> CopyLink(const duckdb::LogicalOperator &link);
bool IsUnionAll(const duckdb::LogicalOperator &op);
//! Whether `op` has a scan workers read the splits of (IsClusterScan) in it
bool HasClusterScan(const duckdb::LogicalOperator &op);
//! Whether `op` reads what the workers produce: a scan of the cluster (IsClusterScan), or a CTE leaf, whose CTE
//! runs in stages (IsCteLeaf)
bool ReadsDistributed(const duckdb::LogicalOperator &op);
//! The slots of the scans (LOGICAL_GET) of `op`, left to right; what is below a scan is not looked at
void CollectScanSlots(unique_ptr<duckdb::LogicalOperator> &op,
                      duckdb::vector<duckdb::reference<unique_ptr<duckdb::LogicalOperator>>> &slots);
//! "INNER join on a = b AND c >= d": the type of `join` and its conditions at `chosen`, or else those that compare
//! its sides (`equalities`: only those it can spread its rows by, IsEquality)
duckdb::string DescribeJoin(const duckdb::LogicalComparisonJoin &join, bool equalities,
                            duckdb::optional_ptr<const duckdb::vector<duckdb::idx_t>> chosen = nullptr);

} // namespace skein
