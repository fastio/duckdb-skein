// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// The distinct values of the columns of an Iceberg table
//
// A writer may leave a statistics file with a snapshot: a puffin file of theta sketches, one per column, each with
// the count it estimates as a property of the blob. The Cascades optimizer reads the counts for the statistics of
// its leaves. Nothing of it is reported to DuckDB's optimizer.
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/unordered_map.hpp"

#include <list>

namespace skein {

using duckdb::idx_t;
using duckdb::string;

//! The type of the blobs that are read
extern const char *const THETA_SKETCH_BLOB_TYPE;

//! How many values the compact theta sketch of Apache DataSketches at `data` has seen, as a blob of a statistics
//! file holds it uncompressed (serial version 3). None for bytes that are something else.
duckdb::optional<double> ThetaSketchEstimate(duckdb::const_data_ptr_t data, idx_t size);

//! The count a blob states as its property `ndv`; none for a text that is no count
duckdb::optional<idx_t> ParseDistinctCount(const string &text);

//! The distinct counts of one snapshot by the field id of the column
using FieldDistinctCounts = duckdb::unordered_map<int32_t, idx_t>;

//! What was read of the statistics of snapshots, for every statement of the process: planning a statement reads
//! nothing that an earlier one read. A metadata file never changes and a snapshot has its statistics file named
//! in it, so an entry by the two is good for as long as it is kept; a table that gets a snapshot, or statistics
//! for the one it has, gets a metadata file too.
class DistinctCountCache {
public:
	static DistinctCountCache &Get();

	static string Key(const string &metadata_file, int64_t snapshot_id);
	//! False when nothing is kept for `key`
	bool Find(const string &key, FieldDistinctCounts &result);
	void Put(const string &key, FieldDistinctCounts counts);
	//! "entries=.. hits=.. misses=..", for skein_iceberg_ndv_cache()
	string Describe();

private:
	//! The entries kept: one is a few numbers per column
	static constexpr idx_t CAPACITY = 1024;

	duckdb::mutex lock;
	//! The most recently used first
	std::list<std::pair<string, FieldDistinctCounts>> entries;
	duckdb::unordered_map<string, std::list<std::pair<string, FieldDistinctCounts>>::iterator> by_key;
	idx_t hits = 0;
	idx_t misses = 0;
};

} // namespace skein
