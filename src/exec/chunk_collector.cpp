#include "skein/exec/chunk_collector.hpp"

#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/execution/operator/helper/physical_result_collector.hpp"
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

class ChunkCollector : public PhysicalResultCollector {
public:
	ChunkCollector(PhysicalPlan &physical_plan, PreparedStatementData &data, shared_ptr<ChunkConsumer> consumer_p)
	    : PhysicalResultCollector(physical_plan, data), consumer(std::move(consumer_p)) {
	}

	shared_ptr<ChunkConsumer> consumer;

public:
	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override {
		auto state = make_uniq<ChunkCollectorGlobalState>();
		state->client_properties = context.GetClientProperties();
		return std::move(state);
	}

	SinkResultType Sink(ExecutionContext &, DataChunk &chunk, OperatorSinkInput &input) const override {
		switch (consumer->Offer(chunk, input.interrupt_state)) {
		case ChunkOffer::BLOCKED:
			return SinkResultType::BLOCKED;
		case ChunkOffer::STOP:
			return SinkResultType::FINISHED;
		default:
			return SinkResultType::NEED_MORE_INPUT;
		}
	}

	unique_ptr<QueryResult> GetResult(GlobalSinkState &state) const override {
		// The rows left through the consumer; the statement's own result is empty.
		auto &gstate = state.Cast<ChunkCollectorGlobalState>();
		auto collection = make_uniq<ColumnDataCollection>(Allocator::DefaultAllocator(), types);
		return make_uniq<QueryResult>(statement_type, properties, names, std::move(collection),
		                              gstate.client_properties);
	}

	bool ParallelSink() const override {
		return true;
	}

	string GetName() const override {
		return "SKEIN_CHUNK_COLLECTOR";
	}
};

} // namespace

ScopedChunkCollector::ScopedChunkCollector(Connection &connection, shared_ptr<ChunkConsumer> consumer)
    : context(*connection.context) {
	ClientConfig::GetConfig(context).get_result_collector =
	    [consumer](ClientContext &ctx, PreparedStatementData &data) -> unique_ptr<PhysicalOperator> {
		if (data.properties.return_type != StatementReturnType::QUERY_RESULT) {
			return PhysicalResultCollector::GetResultCollector(ctx, data);
		}
		return make_uniq<ChunkCollector>(*data.physical_plan, data, consumer);
	};
}

ScopedChunkCollector::~ScopedChunkCollector() {
	ClientConfig::GetConfig(context).get_result_collector = nullptr;
}

} // namespace skein
