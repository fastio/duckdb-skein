#include "skein/exec/local_worker.hpp"

#include "duckdb/main/client_context.hpp"

#include "skein/exec/exchange.hpp"
#include "skein/exec/subplan.hpp"
#include "skein/exec/worker_stream.hpp"

namespace skein {

using namespace duckdb;

namespace {

//! Copies each chunk of the sub-query into the stream of its scan.
class StreamConsumer : public ChunkConsumer {
public:
	StreamConsumer(string node_id_p, shared_ptr<QueueWorkerStream> stream_p, atomic<idx_t> &rows_p)
	    : node_id(std::move(node_id_p)), stream(std::move(stream_p)), rows(rows_p) {
	}

	ChunkOffer Offer(DataChunk &chunk, const InterruptState &interrupt) override {
		if (chunk.size() == 0) {
			return ChunkOffer::ACCEPTED;
		}
		WorkerEvent event;
		event.node_id = node_id;
		event.kind = WorkerEventKind::DATA;
		event.chunk = make_uniq<DataChunk>();
		event.chunk->Initialize(Allocator::DefaultAllocator(), chunk.GetTypes(), chunk.size());
		chunk.Copy(*event.chunk);
		auto state = interrupt;
		switch (stream->TryPush(event, [state]() { state.Callback(); })) {
		case StreamPush::FULL:
			return ChunkOffer::BLOCKED;
		case StreamPush::CLOSED:
			return ChunkOffer::STOP;
		default:
			rows += chunk.size();
			return ChunkOffer::ACCEPTED;
		}
	}

private:
	string node_id;
	shared_ptr<QueueWorkerStream> stream;
	atomic<idx_t> &rows;
};

} // namespace

LocalWorker::LocalWorker(DatabaseInstance &db, string node_id_p, shared_ptr<DistributedScan> scan_p, string plan_p,
                         shared_ptr<QueueWorkerStream> stream_p, shared_ptr<TaskSource> source_p,
                         shared_ptr<SecretSource> secrets_p, shared_ptr<const SessionSnapshot> session_p,
                         unique_ptr<ExchangeSpec> exchange_p)
    : node_id(std::move(node_id_p)), scan(std::move(scan_p)), plan(std::move(plan_p)), stream(std::move(stream_p)),
      source(std::move(source_p)), secrets(std::move(secrets_p)), session(std::move(session_p)),
      connection(make_uniq<Connection>(db)) {
	if (exchange_p) {
		exchange = make_uniq<ExchangeRun>(db, std::move(*exchange_p), *session);
		producer_connection = make_uniq<Connection>(db);
	}
	thread = std::thread([this]() { Run(); });
}

LocalWorker::~LocalWorker() {
	if (thread.joinable()) {
		thread.join();
	}
}

void LocalWorker::Cancel() {
	connection->Interrupt();
	if (exchange) {
		exchange->Cancel();
	}
}

void LocalWorker::Run() {
	auto consumer = make_shared_ptr<StreamConsumer>(node_id, stream, rows);
	SubplanOutcome outcome;
	if (exchange) {
		auto exchanged = exchange->Run(*producer_connection, *connection, *session, plan, scan->shuffle->output_types,
		                               source, secrets, std::move(consumer));
		outcome = exchanged.outcome;
		// (as a node, which reports them with the end of a sub-query that ended in order)
		if (outcome.ok) {
			exchange_rows_out = exchanged.rows_out;
			exchange_rows_in = exchanged.rows_in;
		}
	} else {
		outcome =
		    RunSubplan(*connection, node_id, *session, plan, scan->output_types, source, secrets, std::move(consumer));
	}
	source->Finish();
	WorkerEvent end;
	end.node_id = node_id;
	end.kind = outcome.ok ? WorkerEventKind::END_OF_STREAM : WorkerEventKind::EXCEPTION;
	end.exception_type = outcome.exception_type;
	end.message = outcome.message;
	stream->Finish(std::move(end));
}

} // namespace skein
