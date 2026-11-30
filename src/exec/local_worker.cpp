// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/exec/local_worker.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/main/client_context.hpp"

#include "skein/exec/exchange.hpp"
#include "skein/exec/scheduler.hpp"
#include "skein/exec/stage_driver.hpp"
#include "skein/exec/subplan.hpp"
#include "skein/exec/worker_stream.hpp"

#include <chrono>

namespace skein {

using namespace duckdb;

namespace {

//! Hands each chunk of the sub-query to the stream of its scan, copied. A stream at its limit holds the next offer
//! back until the reader has made room.
class StreamConsumer : public ChunkConsumer {
public:
	StreamConsumer(string node_id_p, shared_ptr<GatherStream> stream_p, atomic<idx_t> &rows_p)
	    : node_id(std::move(node_id_p)), stream(std::move(stream_p)), rows(rows_p), room(make_shared_ptr<Room>()) {
	}

	ChunkOffer Offer(DataChunk &chunk, const InterruptState &interrupt, optional_ptr<ChunkConsumerLocal>) override {
		if (chunk.size() == 0) {
			return ChunkOffer::ACCEPTED;
		}
		{
			lock_guard<mutex> guard(room->lock);
			if (room->full) {
				room->waiting.push_back(interrupt);
				return ChunkOffer::BLOCKED;
			}
		}
		WorkerEvent event;
		event.node_id = node_id;
		event.kind = WorkerEventKind::DATA;
		event.chunk = make_uniq<DataChunk>();
		event.chunk->Initialize(Allocator::DefaultAllocator(), chunk.GetTypes(), chunk.size());
		chunk.Copy(*event.chunk);
		auto fired = make_shared_ptr<bool>(false);
		auto shared = room;
		bool full = false;
		auto taken = stream->PushLocal(
		    std::move(event),
		    [shared, fired]() {
			    vector<InterruptState> wake;
			    {
				    lock_guard<mutex> guard(shared->lock);
				    *fired = true;
				    shared->full = false;
				    wake.swap(shared->waiting);
			    }
			    for (auto &waiter : wake) {
				    waiter.Callback();
			    }
		    },
		    full);
		if (!taken) {
			return ChunkOffer::STOP;
		}
		rows += chunk.size();
		if (full) {
			// (unless there was room again before this got here)
			lock_guard<mutex> guard(room->lock);
			if (!*fired) {
				room->full = true;
			}
		}
		return ChunkOffer::ACCEPTED;
	}

private:
	struct Room {
		mutex lock;
		bool full = false;
		vector<InterruptState> waiting;
	};

	string node_id;
	shared_ptr<GatherStream> stream;
	atomic<idx_t> &rows;
	shared_ptr<Room> room;
};

} // namespace

//! Runs the sub-plan of a worker without an exchange on the node's driver threads
class LocalWorker::Task : public DrivenTask {
public:
	explicit Task(LocalWorker &worker_p) : worker(worker_p) {
	}

	Progress Step() override {
		if (!run) {
			auto consumer = make_shared_ptr<StreamConsumer>(worker.node_id, worker.stream, worker.rows);
			auto wake = worker.waker;
			run = StartSubplan(*worker.connection, worker.node_id, *worker.session, worker.plan,
			                   worker.scan->Root().output_types, worker.source, worker.secrets, std::move(consumer), {},
			                   !worker.scan->gather_order.empty(), false, nullptr, 1, nullptr,
			                   [wake]() { wake.Wake(); });
		}
		SubplanOutcome outcome;
		auto poll = PollSubplan(*run, outcome);
		if (poll == SubplanPoll::RUNNING) {
			// (its end wakes it, and so does Cancel, which interrupts it)
			return WaitUntil(run->PollBy());
		}
		if (poll == SubplanPoll::IDLE) {
			return Progress::POLL;
		}
		if (poll == SubplanPoll::PROGRESSED) {
			return Progress::BUSY;
		}
		run.reset();
		ended = true;
		// (the worker may be gone once it has ended)
		worker.End(std::move(outcome));
		return Progress::DONE;
	}

	//! The worker ends with what threw, as with a sub-plan that failed
	Progress StepThrew(const ErrorData &error) override {
		run.reset();
		if (!ended) {
			ended = true;
			worker.End(FailedOutcome(EnumUtil::ToString(error.Type()), error.RawMessage()));
		}
		return Progress::DONE;
	}

private:
	LocalWorker &worker;
	unique_ptr<SubplanRun> run;
	//! The worker was told it ended: it is not touched again
	bool ended = false;
};

LocalWorker::LocalWorker(DatabaseInstance &db, string node_id_p, shared_ptr<DistributedScan> scan_p, string plan_p,
                         shared_ptr<GatherStream> stream_p, shared_ptr<LocalTaskSource> source_p,
                         shared_ptr<SecretSource> secrets_p, shared_ptr<const SessionSnapshot> session_p,
                         unique_ptr<ExchangeRun> exchange_p)
    : node_id(std::move(node_id_p)), scan(std::move(scan_p)), plan(std::move(plan_p)), stream(std::move(stream_p)),
      source(std::move(source_p)), secrets(std::move(secrets_p)), session(std::move(session_p)),
      pool(ConnectionPool::Get(db)), exchange(std::move(exchange_p)), ended(make_shared_ptr<Ended>()) {
	if (!exchange) {
		auto taken = std::chrono::steady_clock::now();
		connection = pool->Take();
		connect_us = NumericCast<idx_t>(
		    std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - taken).count());
		auto driver = StageDriver::Get(db);
		driver->Configure(db);
		auto task = make_shared_ptr<Task>(*this);
		// (before the task can run: it hands the waker to its sub-plan)
		waker = DrivenTaskWaker(driver, task);
		driver->Submit(std::move(task));
		return;
	}
	exchange->TakeConnections(*pool, stage_connections);
	auto consumer = make_shared_ptr<StreamConsumer>(node_id, stream, rows);
	exchange->Start(stage_connections, *session, source, secrets, std::move(consumer),
	                [this](ExchangeOutcome exchanged) {
		                // (as a node, which reports them with the end of a sub-query that ended in order)
		                if (exchanged.outcome.ok) {
			                vector<StageRows> stage_rows;
			                for (auto &stage : exchanged.stages) {
				                exchange_rows_out += stage.rows_out;
				                exchange_rows_in += stage.rows_in;
				                StageRows exchanged_rows;
				                exchanged_rows.out = stage.rows_out;
				                exchanged_rows.in = stage.rows_in;
				                exchanged_rows.bytes_out = stage.bytes_out;
				                exchanged_rows.spill_bytes = stage.spill_bytes;
				                exchanged_rows.late_filter_splits = stage.late_filter_splits;
				                exchanged_rows.topn_filter_splits = stage.topn_filter_splits;
				                exchanged_rows.has_start = stage.ran;
				                exchanged_rows.start = stage.start;
				                exchanged_rows.stopped = stage.stopped;
				                stage_rows.push_back(exchanged_rows);
			                }
			                SetStages(std::move(stage_rows));
		                }
		                End(std::move(exchanged.outcome));
	                });
}

LocalWorker::~LocalWorker() {
	Wait();
	pool->Give(std::move(connection));
	for (auto &stage_connection : stage_connections) {
		pool->Give(std::move(stage_connection));
	}
}

void LocalWorker::Wait() {
	unique_lock<mutex> guard(ended->lock);
	ended->changed.wait(guard, [&]() { return ended->ended; });
}

bool LocalWorker::WaitUntil(std::chrono::steady_clock::time_point until) {
	unique_lock<mutex> guard(ended->lock);
	return ended->changed.wait_until(guard, until, [&]() { return ended->ended; });
}

void LocalWorker::Cancel() {
	if (connection) {
		connection->Interrupt();
		// (the task waits for its sub-plan: it finds the interrupt once stepped)
		waker.Wake();
	}
	if (exchange) {
		exchange->Cancel();
	}
}

void LocalWorker::ReleaseStage(idx_t stage, shared_ptr<const TableFilterSet> filters) {
	if (exchange) {
		exchange->Release(stage, filters ? filters->Copy() : nullptr);
	}
}

void LocalWorker::BoundTopN(idx_t stage, shared_ptr<const TableFilterSet> filters) {
	if (exchange && filters) {
		exchange->BoundTopN(stage, filters->Copy());
	}
}

void LocalWorker::StopStages(const vector<idx_t> &stages) {
	if (exchange) {
		exchange->Stop(stages);
	}
}

void LocalWorker::End(SubplanOutcome outcome) {
	if (!exchange && outcome.ok) {
		StageRows only;
		only.has_start = true;
		only.start = outcome.start;
		only.start.connect_us = connect_us;
		only.spill_bytes = outcome.spill_bytes;
		SetStages({only});
	}
	if (outcome.ok) {
		SetPeakMemoryBytes(outcome.peak_memory_bytes);
	}
	if (outcome.ok && !source->Error().empty()) {
		// the scan was told it had read everything, which it had not
		outcome = FailedOutcome(EnumUtil::ToString(ExceptionType::IO), source->Error());
	}
	source->Finish();
	WorkerEvent end;
	end.node_id = node_id;
	end.kind = outcome.ok ? WorkerEventKind::END_OF_STREAM : WorkerEventKind::EXCEPTION;
	end.exception_type = outcome.exception_type;
	end.message = outcome.message;
	stream->Finish(std::move(end));
	// (nothing of the worker is touched from here on)
	auto state = ended;
	{
		lock_guard<mutex> guard(state->lock);
		state->ended = true;
	}
	state->changed.notify_all();
}

} // namespace skein
