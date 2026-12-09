// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// The scans of a statement the workers can read: which they are, and what is done to them before the plan is chosen
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "skein/contracts/cut_note.hpp"
#include "skein/contracts/plan.hpp"

namespace skein {

//! A scan workers can read the splits of: iceberg_cluster, or a marked scan of files (MarkFileScans)
bool IsClusterScan(const duckdb::LogicalOperator &op);
//! Whether `op` has such a scan in it
bool HasClusterScan(const duckdb::LogicalOperator &op);
//! A filter / projection chain that ends in an iceberg_cluster scan. Says nothing about its expressions: see
//! WorkersCanEvaluate.
bool IsScanChain(const duckdb::LogicalOperator &op);
//! A pushed-down filter that gets its value while the query runs (join and top-n pushdown)
bool IsRuntimeFilter(const duckdb::Expression &expr);
//! Whether the sub-plan refers to a prepared statement parameter: its value lives in the statement, not in the plan
bool HasParameter(duckdb::LogicalOperator &op);

//! planner-catalog: turns the scans of tables of an attached Iceberg catalog into iceberg_cluster scans of the same
//! snapshot, before DuckDB's optimizers run. Notes each as `catalog-scan`, or as `no-catalog-scan` with what keeps
//! it on this node (skein_distribute_catalog_tables off notes nothing). With skein_distribute_files, does the same
//! to iceberg_scan('<location>') and notes it as `file-scan` or `no-file-scan`.
void RewriteCatalogScans(duckdb::ClientContext &context, duckdb::LogicalOperator &plan, vector<CutNote> &notes);
//! skein_distribute_catalog_tables
bool CatalogTablesEnabled(duckdb::ClientContext &context);
//! skein_distribute_files
bool FileScansEnabled(duckdb::ClientContext &context);

//! planner-files: read_parquet of several files, which stays the scan DuckDB bound. Both do nothing without
//! skein_distribute_files.
//! Before DuckDB's optimizers run: keeps them from planning such a scan in a way workers cannot run.
void PrepareFileScans(duckdb::ClientContext &context, duckdb::LogicalOperator &plan);
//! After they have run: marks each such scan that workers can run, and notes it as `file-scan`, or as
//! `no-file-scan` with what keeps it on this node. A scan that is marked already is left alone, so this can run
//! again on a plan that got copies of scans. `notes` may be null.
void MarkFileScans(duckdb::ClientContext &context, duckdb::LogicalOperator &plan,
                   duckdb::optional_ptr<vector<CutNote>> notes);
//! Whether MarkFileScans marked `get`
bool IsMarkedFileScan(const duckdb::LogicalGet &get);
//! Whether `get` is such a scan: with it in the plan, the statement reads several Parquet files on this node
bool IsLocalFileScan(const duckdb::LogicalGet &get);

//! The Iceberg tables `plan` reads on this node: scans of iceberg_cluster and of tables of an attached catalog that
//! are still in it, by the name the statement gave them. The table an UPDATE, DELETE or MERGE changes is not one.
//! `by_location`: iceberg_scan('<location>') counts too, and so does read_parquet of several files.
vector<string> FindLocalLakeScans(duckdb::LogicalOperator &plan, bool by_location);

//! Puts a distributed scan that aggregates share through a materialized CTE (DISTINCT aggregates next to other
//! aggregates) in place of each reference to it, when the workers can then run every one of those aggregates.
//! Says in `notes` what it did, or why not.
void InlineSharedScans(duckdb::OptimizerExtensionInput &input, unique_ptr<duckdb::LogicalOperator> &plan,
                       vector<CutNote> &notes);

} // namespace skein
