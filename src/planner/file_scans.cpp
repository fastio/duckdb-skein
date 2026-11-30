// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// planner-files: Parquet and CSV files a statement names by where they are
//
// read_parquet or read_csv of several files stays the scan DuckDB bound, so that its optimizers prune the files and
// estimate the rows as they do without skein. Once they have run, each such scan that workers can run is marked;
// the cutter takes a marked scan for a distributed scan like iceberg_cluster and gives the workers a
// skein_file_scan in its place. A scan workers cannot run is left as it is, with a note.
//===----------------------------------------------------------------------===//
#include "skein/planner/cutter.hpp"

#include "duckdb/main/client_context.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

#include "skein/split/file_scan.hpp"

namespace skein {

using namespace duckdb;

namespace {

//! A Parquet or CSV scan of several files that a statement names: what skein_distribute_files is about
bool IsCandidate(const LogicalGet &get) {
	return (IsParquetScan(get) || IsCsvScan(get)) && get.parameters.size() == 1 && get.children.empty() &&
	       !get.function.get_multi_file_reader && ReadsSeveralFiles(get);
}

} // namespace

bool IsMarkedFileScan(const LogicalGet &get) {
	auto info = FileScanInfoOf(get);
	return info && info->marked;
}

bool IsLocalFileScan(const LogicalGet &get) {
	return IsCandidate(get);
}

static void PrepareScans(LogicalOperator &plan) {
	if (plan.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = plan.Cast<LogicalGet>();
		if (IsCandidate(get)) {
			// Late materialization reads the rows a LIMIT keeps a second time, found by the index of their file in
			// the scan and their position in it: neither means anything to a worker that reads some of the files.
			get.function.late_materialization = false;
			// (takes the files a CSV scan read its schema from, while the list still begins with them)
			AttachFileScanInfo(get);
		}
	}
	for (auto &child : plan.children) {
		PrepareScans(*child);
	}
}

void PrepareFileScans(ClientContext &context, LogicalOperator &plan) {
	if (FileScansEnabled(context)) {
		PrepareScans(plan);
	}
}

static void MarkScans(ClientContext &context, LogicalOperator &plan, optional_ptr<vector<CutNote>> notes) {
	if (plan.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = plan.Cast<LogicalGet>();
		auto info = FileScanInfoOf(get);
		if (IsCandidate(get) && !(info && info->marked)) {
			auto why = FileScanBlocker(context, get);
			if (why.empty()) {
				// (a copy of the scan was bound again and has nothing attached yet)
				info = AttachFileScanInfo(get);
				if (info) {
					info->marked = true;
				} else {
					why = "the scan is not DuckDB's own";
				}
			}
			if (notes) {
				CutNote note;
				note.kind = why.empty() ? "file-scan" : "no-file-scan";
				note.detail = why.empty() ? FileScanName(get) : FileScanName(get) + ": " + why;
				notes->push_back(std::move(note));
			}
		}
	}
	for (auto &child : plan.children) {
		MarkScans(context, *child, notes);
	}
}

void MarkFileScans(ClientContext &context, LogicalOperator &plan, optional_ptr<vector<CutNote>> notes) {
	if (FileScansEnabled(context)) {
		MarkScans(context, plan, notes);
	}
}

} // namespace skein
