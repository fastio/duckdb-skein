//===----------------------------------------------------------------------===//
// A result collector that hands the chunks of a query to a consumer instead of materializing them
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/parallel/interrupt.hpp"

#include <functional>

namespace skein {

enum class ChunkOffer : uint8_t {
	ACCEPTED = 0,
	BLOCKED = 1, //!< not taken; the consumer calls interrupt.Callback() when the same chunk can be offered again
	STOP = 2,    //!< the consumer wants no more chunks
};

//! What one execution thread keeps between its offers to a consumer
class ChunkConsumerLocal {
public:
	virtual ~ChunkConsumerLocal() = default;
};

//! Receives the output of a query. Offer is called from the execution threads, in parallel.
class ChunkConsumer {
public:
	virtual ~ChunkConsumer() = default;
	//! Null: the consumer keeps nothing per thread
	virtual duckdb::unique_ptr<ChunkConsumerLocal> MakeLocal() {
		return nullptr;
	}
	//! The chunk is only valid during the call. `local` is what MakeLocal gave the calling thread, when it did.
	virtual ChunkOffer Offer(duckdb::DataChunk &chunk, const duckdb::InterruptState &interrupt,
	                         duckdb::optional_ptr<ChunkConsumerLocal> local = nullptr) = 0;
	//! The thread is done: what its state still holds is handed over. Never holds the caller back.
	virtual void Combine(ChunkConsumerLocal &local) {
	}
};

//! While alive, queries of `connection` that return rows deliver them to `consumer`; their own result is empty.
//! `ordered`: the chunks are offered one at a time, in the order the plan returns them (one thread sinks them).
//! `planned` (may be empty) is called when such a query has its physical plan, before its executor is set up.
class ScopedChunkCollector {
public:
	ScopedChunkCollector(duckdb::Connection &connection, duckdb::shared_ptr<ChunkConsumer> consumer,
	                     bool ordered = false, std::function<void()> planned = nullptr);
	~ScopedChunkCollector();

private:
	duckdb::ClientContext &context;
};

} // namespace skein
