// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// query history: the distributed statements this process ran last, across its sessions
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/function/table_function.hpp"

namespace skein {

using duckdb::idx_t;
using duckdb::string;
using duckdb::vector;

//! One statement with distributed scans, summed over its scans
struct QueryRecord {
	//! Counts the statements recorded by this process
	uint64_t id = 0;
	uint64_t connection_id = 0;
	string query;
	duckdb::timestamp_t started;
	int64_t elapsed_us = 0;
	//! Empty: the statement completed
	string error;
	//! Where its plan was cut, a kind per distributed scan
	string modes;
	idx_t scans = 0;
	//! The most workers a scan of it ran on
	idx_t nodes = 0;
	//! Nodes that were left out, with the reasons
	string skipped_nodes;
	idx_t splits = 0;
	idx_t split_bytes = 0;
	idx_t returned_rows = 0;
	idx_t returned_bytes = 0;
	//! What the workers read to the end: rows (before deletes and filters) and bytes
	idx_t read_rows = 0;
	idx_t read_bytes = 0;
	//! The most the statement held on one node (ScanNodeReport::peak_memory_bytes), and what its stages wrote to
	//! temp_directory on all of them (ScanNodeReport::spill_bytes)
	idx_t peak_memory_bytes = 0;
	idx_t spill_bytes = 0;

	//! One line of JSON, for the query log
	string ToJSON() const;
};

//! Gives the record its id and keeps it among the last `keep` records (skein_query_history_size); 0 keeps none
void AddQueryRecord(QueryRecord &record, idx_t keep);
//! Oldest first
vector<QueryRecord> ListQueryRecords();

//! Sums over every record this process was given, whether it kept the record or not
struct QueryTotalCounts {
	idx_t statements = 0;
	idx_t failed = 0;
	idx_t elapsed_us = 0;
	idx_t read_rows = 0;
	idx_t read_bytes = 0;
	idx_t returned_rows = 0;
	idx_t returned_bytes = 0;
	idx_t spill_bytes = 0;
};
QueryTotalCounts QueryTotals();

//! skein_query_history()
duckdb::TableFunction GetQueryHistoryFunction();

} // namespace skein
