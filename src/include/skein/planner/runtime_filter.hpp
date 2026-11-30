// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// Runtime filters of a distributed scan
//
// A join hands the scan on its probe side filters once its build side is complete: the range of the join keys and,
// for a small build side, the keys themselves. They hold while the query runs and never decide its result (the
// join does). When a distributed scan starts, the values they have then become ordinary filters: the initiator
// prunes files with them and the workers apply them to the rows they read.
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/split.hpp"
#include "skein/contracts/subquery.hpp"

#include "duckdb/planner/table_filter_set.hpp"

namespace duckdb {
class ClientContext;
class LogicalOperator;
} // namespace duckdb

namespace skein {

struct CollectedFilter;

//! What of `filters` can leave this process, with the values the filters have now: comparisons with constants
//! and IN lists. A prefix range of integer keys, a bitmap in this process's memory, leaves as the range of its keys
//! (BETWEEN its lowest and its highest key); other filters that refer to memory of this process (bloom filters)
//! and filters that have no value yet are left out. Keyed like `filters`, by position in the scan's columns.
//! nullptr when nothing is left.
unique_ptr<duckdb::TableFilterSet> MaterializeRuntimeFilters(const duckdb::TableFilterSet &filters);

//! Adds `filters` to the skein_split_scan of table index `scan_table_index` of `plan`, which a worker has read
//! already and runs as it is (no round trip to check). Throws when they cannot be added, and leaves `plan` as it
//! was then.
void AddScanFilters(duckdb::LogicalOperator &plan, idx_t scan_table_index, const duckdb::TableFilterSet &filters);
//! The serialized sub-plan `plan` with `filters` added to its skein_split_scan, for a plan that is sent on.
//! Checks that the result survives the round trip a worker puts it through; throws when it does not.
string AddScanFilters(duckdb::ClientContext &context, const string &plan, idx_t scan_table_index,
                      const duckdb::TableFilterSet &filters);

//! A copy of `filters`
unique_ptr<duckdb::TableFilterSet> CopyFilters(const duckdb::TableFilterSet &filters);

//! `filters` as they travel to a worker, in DuckDB's serialization
string EncodeFilters(const duckdb::TableFilterSet &filters);
//! What EncodeFilters made, read in `context` (inside a transaction); throws when the bytes are not that
unique_ptr<duckdb::TableFilterSet> DecodeFilters(duckdb::ClientContext &context, const string &bytes);

//! The table filters of the scan columns `spec.scan_columns` for `collected`, keyed by `spec.scan_positions`: the
//! range of each key, and its values when they did not overflow, or else its bloom filter when there is one and
//! `bloom` (an always-false filter when no row). `types`: of each key.
duckdb::unique_ptr<duckdb::TableFilterSet> FiltersOf(const RuntimeFilterSpec &spec, const CollectedFilter &collected,
                                                     const vector<duckdb::LogicalType> &types, bool bloom = true);

} // namespace skein
