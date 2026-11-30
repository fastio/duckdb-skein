// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// chunk-batch: data chunks as the attachment of a call
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/exec/remote_exec.hpp"

#include "duckdb/common/mutex.hpp"
#include "duckdb/common/types/data_chunk.hpp"

#include <butil/iobuf.h>

namespace skein {

//! One batch: data chunks serialized with BinarySerializer, optionally lz4-compressed
struct ChunkBatch {
	butil::IOBuf data;
	bool compressed = false;
	idx_t rows = 0;
	//! Serialized bytes before compression
	idx_t raw_bytes = 0;
	int64_t serialize_ns = 0;
	//! Time in the compressor, whether or not its output was used
	int64_t compress_ns = 0;
};

//! Whether the next batch is compressed. auto compresses 8 batches, then uses lz4 for the next 256 when it got
//! them to at most 85% of their size at 300 MB/s or more, and samples again. Safe to call from many threads.
class CompressionChooser {
public:
	static constexpr idx_t SAMPLE_BATCHES = 8;
	static constexpr idx_t RUN_BATCHES = 256;
	static constexpr double MAX_RATIO = 0.85;
	static constexpr double MIN_BYTES_PER_SECOND = 300.0 * 1000 * 1000;

	explicit CompressionChooser(WireCompression mode);

	bool Compress();
	//! A batch was encoded: what the compressor made of `raw_bytes`, when it ran
	void Sampled(bool compressed, idx_t raw_bytes, idx_t out_bytes, int64_t compress_ns);

private:
	const WireCompression mode;
	duckdb::mutex lock;
	bool sampling = true;
	idx_t batches = 0;
	idx_t sample_raw = 0;
	idx_t sample_out = 0;
	int64_t sample_ns = 0;
	bool use_lz4 = false;
};

//! `chunk` as it is best serialized for another node, sharing its buffers: DuckDB serializes a dictionary vector by
//! remapping its whole dictionary, per chunk. For values of constant size that costs more than writing them out,
//! and a Parquet dictionary that spans a row group costs far more than the rows of the chunk: such columns are
//! flattened in the view. `chunk` itself is left as it is.
duckdb::unique_ptr<duckdb::DataChunk> SendView(duckdb::DataChunk &chunk);

//! Serializes chunks one after the other into one batch
class BatchWriter {
public:
	BatchWriter();
	~BatchWriter();

	//! The chunk is serialized during the call and not kept
	void Add(duckdb::DataChunk &chunk);
	idx_t Rows() const {
		return rows;
	}
	idx_t Chunks() const {
		return chunks;
	}
	//! Serialized bytes of the chunks added
	idx_t Bytes() const;
	bool Empty() const {
		return chunks == 0;
	}
	//! The batch of what was added, lz4 when `compress` and the result is smaller; the writer is empty afterwards
	ChunkBatch Finish(bool compress);

private:
	struct Body;
	duckdb::unique_ptr<Body> body;
	idx_t rows = 0;
	idx_t chunks = 0;
	int64_t serialize_ns = 0;
};

//! Serializes `chunks` into one batch; lz4 when `compress` and the result is smaller
ChunkBatch EncodeBatch(vector<unique_ptr<duckdb::DataChunk>> &chunks, bool compress);
//! Appends the chunks of a batch to `out`. Throws IOException when the batch is corrupt.
void DecodeBatch(const butil::IOBuf &data, bool compressed, vector<unique_ptr<duckdb::DataChunk>> &out);

} // namespace skein
