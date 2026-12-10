// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// What stages are made with: the scan a worker runs in place of a scan of the statement, the plan of a stage as
// it is shipped, the gather that reads the last stage
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/planner/bound_result_modifier.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "skein/contracts/plan.hpp"
#include "skein/iceberg/backend.hpp"
#include "skein/planner/planning.hpp"

namespace skein {

//! How many times their files the rows of a scan are taken to be once decoded, measured on the TPC-H and TPC-DS
//! tables (median)
inline constexpr idx_t FILE_DECODE_FACTOR = 4;

//! A scan of a sub-plan that was swapped for the scan a worker runs in its place
struct SwappedScan {
	duckdb::reference<unique_ptr<duckdb::LogicalOperator>> slot;
	unique_ptr<duckdb::LogicalOperator> original;
};

//! A scan of the statement, and the scan a stage runs in its place, in the plan of that stage
struct StagedScan {
	duckdb::reference<duckdb::LogicalGet> original;
	duckdb::reference<duckdb::LogicalOperator> current;
};

//! PlanStage::plan_summary of `op`, its operators from depth `depth` on
void SummarizePlan(const duckdb::LogicalOperator &op, idx_t depth, vector<std::pair<string, string>> &result);
//! The rows `op` returns by the optimizer's estimate; an operator without one, the most of its children. Invalid
//! when there is none.
duckdb::optional_idx EstimatedRows(duckdb::LogicalOperator &op);
//! Of the top-n of a stage's plan nearest to its root, when it orders first by a column of a scan of splits of the
//! plan that only projections of columns, filters and the left sides of joins that keep no unmatched right row are
//! between: what a filter of that scan made of its bound is (TopNFilterSpec)
duckdb::optional<TopNFilterSpec> TopNFilterOf(duckdb::LogicalOperator &plan);
//! What a row of these types takes once decoded: the size of each fixed-width value, an assumed length for strings
//! and lists
idx_t EstimateRowWidth(const vector<duckdb::LogicalType> &types);
//! create_sort_key of the expressions of `orders` with their modifiers: one value per row, BLOB or BIGINT, whose
//! bytes compare as the rows do. Null when an order has no explicit direction or NULL placement.
unique_ptr<duckdb::Expression> MakeSortKey(duckdb::ClientContext &context,
                                           const vector<duckdb::BoundOrderByNode> &orders);
//! MakeSortKey, null instead of an error
unique_ptr<duckdb::Expression> TryMakeSortKey(duckdb::ClientContext &context,
                                              const vector<duckdb::BoundOrderByNode> &orders);

//! The pruned file bytes of a scan of the cluster (scan_file_bytes)
duckdb::optional_idx ScanFileBytes(Planning &planning, duckdb::LogicalGet &get);
//! Whether workers may evaluate the expressions of `op`, which are prepared for them on the way (constants
//! for what only this query knows). `below_aggregate`: the workers aggregate what `op` produces. Otherwise
//! `why` says what keeps it here.
bool WorkersCanEvaluate(Planning &planning, duckdb::LogicalOperator &op, bool below_aggregate, string &why);
//! Swaps the scan in `slot` for the scan a worker runs in its place and tells `stage` what it reads: as the
//! scan its workers share the splits of (`shared`), or as one each of them reads in full. With `bucket_column`,
//! a column the files of the table are in buckets by, a shared scan is read by those buckets: a bucket by one
//! worker, the same one for every such scan of the statement.
void PlaceSplitScan(unique_ptr<duckdb::LogicalOperator> &slot, PlanStage &stage, bool shared,
                    vector<SwappedScan> &swapped, optional<IcebergBucketColumn> bucket_column = duckdb::nullopt);
//! Says in the notes what every worker reads in full in the stages of `scan`: `broadcast` per scan each of them
//! reads itself, `broadcast-exchange` per stage whose rows go to every worker
void NoteBroadcasts(Planning &planning, const DistributedScan &scan);
//! The runtime filters the joins of the stages of `scan` give the scan of another stage, from what reaches them
//! through an exchange (DistributedScan::filters), and the stages that wait for them before they run
//! (PlanStage::start_after, noted stage-start-after). A stage waits only when the join's side is estimated at no more
//! than skein_runtime_filter_max_build_rows and the stage that writes the exchange can end while it waits. `scans`
//! are the scans of the statement that the stages run, `plans` the plans of all the stages. Leaves `scan` without
//! filters when they cannot be told.
void AssignRuntimeFilters(Planning &planning, DistributedScan &scan, const vector<StagedScan> &scans,
                          const vector<duckdb::reference<duckdb::LogicalOperator>> &plans);
//! Serializes `plan` as the plan of `stage` and checks that it survives the round trip with its types: only
//! then writes the plan, its text and summary, its types, rows and top-n into `stage`. Throws when it does not
//! (InternalException when the round trip changes its types), `stage` left as it was.
void SealStage(Planning &planning, duckdb::LogicalOperator &plan, PlanStage &stage);
//! Puts `chain` (bottom first) and `top`, copies that still refer to the gather `gather_index`, on top of the
//! deserialized plan of `stage`, the last stage of a scan, and seals it again (SealStage); false leaves `stage`
//! untouched and says `why`.
bool ExtendStage(Planning &planning, PlanStage &stage, duckdb::TableIndex gather_index,
                 vector<unique_ptr<duckdb::LogicalOperator>> chain, unique_ptr<duckdb::LogicalOperator> top,
                 string &why);
unique_ptr<duckdb::LogicalGet> MakeGather(Planning &planning, duckdb::shared_ptr<DistributedScan> scan,
                                          vector<duckdb::LogicalType> types, duckdb::TableIndex table_index);
//! The worker part of `op` (TOP_N: limit + offset, no offset; LIMIT: likewise; DISTINCT: a copy), without a
//! child; null when workers cannot run a part of it (DISTINCT ON, a LIMIT that is not constant) or `op` is
//! another operator. `detail`: what the note of the cut says about it.
unique_ptr<duckdb::LogicalOperator> WorkerPart(duckdb::LogicalOperator &op, string &detail);

} // namespace skein
