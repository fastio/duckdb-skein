// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/exec/chunk_collector.hpp"

#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/execution/operator/helper/physical_result_sink.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/prepared_statement_data.hpp"
#include "duckdb/main/query_result.hpp"

namespace skein {

using namespace duckdb;

namespace {

class ChunkCollectorGlobalState : public GlobalSinkState {
public:
	ClientProperties client_properties;
};

class ChunkCollectorLocalState : public LocalSinkState {
public:
	unique_ptr<ChunkConsumerLocal> local;
};

//! A result sink rather than a collector with a result of its own: DuckDB runs a query of the latter to its end
//! on the thread that submits it, and one of the former on its scheduler's threads
class ChunkCollector : public PhysicalResultSink {
public:
	ChunkCollector(PhysicalPlan &physical_plan, PreparedStatementData &data, shared_ptr<ChunkConsumer> consumer_p,
	               bool ordered_p, std::function<void()> finalized_p)
	    : PhysicalResultSink(physical_plan, data,
	                         ordered_p ? ResultOrdering::SOURCE_ORDERED : ResultOrdering::UNORDERED),
	      consumer(std::move(consumer_p)), ordered(ordered_p), finalized(std::move(finalized_p)) {
	}

	shared_ptr<ChunkConsumer> consumer;
	//! The plan's rows go to the consumer in its order: one thread sinks them
	bool ordered;
	//! ScopedChunkCollector's `finalized`; may be empty
	std::function<void()> finalized;

public:
	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override {
		auto state = make_uniq<ChunkCollectorGlobalState>();
		state->client_properties = context.GetClientProperties();
		return std::move(state);
	}

	unique_ptr<LocalSinkState> GetLocalSinkState(ExecutionContext &) const override {
		auto state = make_uniq<ChunkCollectorLocalState>();
		state->local = consumer->MakeLocal();
		return std::move(state);
	}

	SinkResultType Sink(ExecutionContext &, DataChunk &chunk, OperatorSinkInput &input) const override {
		auto &lstate = input.local_state.Cast<ChunkCollectorLocalState>();
		switch (consumer->Offer(chunk, input.interrupt_state, lstate.local.get())) {
		case ChunkOffer::BLOCKED:
			return SinkResultType::BLOCKED;
		case ChunkOffer::STOP:
			return SinkResultType::FINISHED;
		default:
			return SinkResultType::NEED_MORE_INPUT;
		}
	}

	SinkCombineResultType Combine(ExecutionContext &, OperatorSinkCombineInput &input) const override {
		auto &lstate = input.local_state.Cast<ChunkCollectorLocalState>();
		if (lstate.local) {
			consumer->Combine(*lstate.local);
		}
		return SinkCombineResultType::FINISHED;
	}

	SinkFinalizeType Finalize(Pipeline &, Event &, ClientContext &, OperatorSinkFinalizeInput &) const override {
		if (finalized) {
			finalized();
		}
		return SinkFinalizeType::READY;
	}

	SinkNextBatchType NextBatch(ExecutionContext &, OperatorSinkNextBatchInput &) const override {
		return SinkNextBatchType::READY;
	}

	SinkNextBatchType UpdateMinBatchIndex(ExecutionContext &, OperatorSinkNextBatchInput &) const override {
		return SinkNextBatchType::READY;
	}

	unique_ptr<QueryResult> GetResult(GlobalSinkState &state) const override {
		// The rows left through the consumer; the statement's own result is empty.
		auto &gstate = state.Cast<ChunkCollectorGlobalState>();
		auto collection = make_uniq<ColumnDataCollection>(Allocator::DefaultAllocator(), types);
		return make_uniq<QueryResult>(statement_type, properties, names, std::move(collection),
		                              gstate.client_properties);
	}

	bool ParallelSink() const override {
		return !ordered;
	}

	bool SinkOrderDependent() const override {
		return ordered;
	}

	//! Nothing waits in the buffer of the result: a consumer that holds a chunk back wakes the task itself
	bool IsStreaming() const override {
		return false;
	}

	string GetName() const override {
		return "SKEIN_CHUNK_COLLECTOR";
	}
};

} // namespace

ScopedChunkCollector::ScopedChunkCollector(Connection &connection, shared_ptr<ChunkConsumer> consumer, bool ordered,
                                           std::function<void()> planned, std::function<void()> finalized)
    : context(*connection.context) {
	ClientConfig::GetConfig(context).get_result_collector = [consumer, ordered, planned,
	                                                         finalized](ClientContext &ctx, PreparedStatementData &data)
	    -> unique_ptr<PhysicalOperator> {
		if (planned) {
			planned();
		}
		if (data.properties.return_type != StatementReturnType::QUERY_RESULT) {
			return PhysicalResultCollector::GetResultCollector(ctx, data);
		}
		return make_uniq<ChunkCollector>(*data.physical_plan, data, consumer, ordered, finalized);
	};
}

ScopedChunkCollector::~ScopedChunkCollector() {
	ClientConfig::GetConfig(context).get_result_collector = nullptr;
}

} // namespace skein
