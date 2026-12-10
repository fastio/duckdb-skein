// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// skein shared contracts: SplitDesc, SplitIterator
//
// Produced by split-source, consumed by scheduler and split-scan, carried by the TaskResponse frame.
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/optional_idx.hpp"

namespace duckdb {
class Serializer;
class Deserializer;
} // namespace duckdb

namespace skein {

using duckdb::idx_t;
using duckdb::string;
using duckdb::unique_ptr;
using duckdb::vector;

//! One unit of scan work. skein reads only the scheduling fields; everything a worker needs to read the file
//! (format, sizes, sequence numbers, partition constants, delete files) is in `payload`, written and read by the
//! table format's own task codec.
struct SplitDesc {
	//! Unique within one scan
	uint64_t split_id = 0;
	//! The distributed scan this split belongs to (matches ScanBinding::scan_id)
	string scan_id;
	//! Data file path: the key of the affinity hash
	string file_path;
	//! Scheduling weight: bytes covered by this split
	idx_t weight = 0;
	//! Number of rows of the data file this split covers, before deletes
	idx_t record_count = 0;
	//! The rows of the file this split covers, by their position in the file: [row_begin, row_end). Both 0: the
	//! whole file. A large file is handed out as several splits (skein_split_max_bytes); the worker reads the row
	//! groups that begin in the range, so the rows a split yields are not exactly those of the range.
	idx_t row_begin = 0;
	idx_t row_end = 0;
	//! The format's description of the task. Iceberg: IcebergFileTask::Encode. Opaque to the scheduler and the wire.
	string payload;
	//! Of a scan that is read by the buckets of a column (DistributorOptions::by_bucket): the bucket the file is
	//! in; invalid for a file whose rows have no value of the column. Only the initiator's scheduler reads it: it
	//! is not sent, and no part of what a split is equal by.
	duckdb::optional_idx bucket;

	//! Short description for logs and execution reports; the payload is reported by size only
	string ToString() const;

	void Serialize(duckdb::Serializer &serializer) const;
	static SplitDesc Deserialize(duckdb::Deserializer &deserializer);
	bool operator==(const SplitDesc &other) const;
	bool operator!=(const SplitDesc &other) const {
		return !(*this == other);
	}
};

//! Lazy split iterator. Called by the scheduler under its own lock; not required to be thread-safe.
class SplitIterator {
public:
	virtual ~SplitIterator() = default;
	//! Produces the next split. Returns false when there are no more splits.
	virtual bool Next(SplitDesc &result) = 0;
	//! About how many rows all splits cover together, known before any is produced; 0: unknown. Pruning is not
	//! accounted for, so it can be far too high.
	virtual idx_t EstimatedRecords() {
		return 0;
	}
	//! The splits the filters it was made with left out, as far as it can tell without listing them: 0 when it
	//! cannot tell
	virtual idx_t PrunedSplits() {
		return 0;
	}
};

} // namespace skein
