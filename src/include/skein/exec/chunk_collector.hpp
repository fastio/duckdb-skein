//===----------------------------------------------------------------------===//
// A result collector that hands the chunks of a query to a consumer instead of materializing them
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/parallel/interrupt.hpp"

namespace skein {

enum class ChunkOffer : uint8_t {
	ACCEPTED = 0,
	BLOCKED = 1, //!< not taken; the consumer calls interrupt.Callback() when the same chunk can be offered again
	STOP = 2,    //!< the consumer wants no more chunks
};

//! Receives the output of a query. Offer is called from the execution threads, in parallel.
class ChunkConsumer {
public:
	virtual ~ChunkConsumer() = default;
	//! The chunk is only valid during the call.
	virtual ChunkOffer Offer(duckdb::DataChunk &chunk, const duckdb::InterruptState &interrupt) = 0;
};

//! While alive, queries of `connection` that return rows deliver them to `consumer`; their own result is empty.
class ScopedChunkCollector {
public:
	ScopedChunkCollector(duckdb::Connection &connection, duckdb::shared_ptr<ChunkConsumer> consumer);
	~ScopedChunkCollector();

private:
	duckdb::ClientContext &context;
};

} // namespace skein
