#include "skein/exec/exchange.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"

#include "skein/exec/remote_exec.hpp"
#include "skein/exec/rpc_worker.hpp"
#include "skein/exec/send_buffer.hpp"

#include <condition_variable>
#include <thread>

namespace skein {

using namespace duckdb;

//! A TaskSource that says the scans are exhausted once it is stopped: a producing stage that nobody needs any
//! more ends after the splits it holds, however its interruption fared
class StoppableTaskSource : public TaskSource {
public:
	explicit StoppableTaskSource(shared_ptr<TaskSource> inner_p) : inner(std::move(inner_p)) {
	}

	TaskSourceResult Request(const string &scan_id, idx_t count) override {
		if (stopped || !inner) {
			return Exhausted();
		}
		return inner->Request(scan_id, count);
	}

	void RequestAsync(const string &scan_id, idx_t count, TaskCallback done) override {
		if (stopped || !inner) {
			done(Exhausted());
			return;
		}
		inner->RequestAsync(scan_id, count, std::move(done));
	}

	void SplitRead(const string &scan_id, idx_t rows, idx_t bytes) override {
		if (inner) {
			inner->SplitRead(scan_id, rows, bytes);
		}
	}

	void Stop() {
		stopped = true;
	}

private:
	static TaskSourceResult Exhausted() {
		TaskSourceResult result;
		result.exhausted = true;
		return result;
	}

	shared_ptr<TaskSource> inner;
	atomic<bool> stopped {false};
};

namespace {

const string INTERRUPT_TYPE = EnumUtil::ToString(ExceptionType::INTERRUPT);
const string CANCELLED_MESSAGE = "skein: the exchange was cancelled";

//! A setting of the initiator's session, or this node's value when the session did not send it
idx_t ExchangeSetting(DatabaseInstance &db, const SessionSnapshot &session, const string &name) {
	Value value;
	auto entry = session.settings.find(name);
	if (entry != session.settings.end()) {
		value = entry->second;
	} else if (!db.TryGetCurrentSetting(Identifier(name), value)) {
		throw InvalidInputException("skein: the setting %s is not known", name);
	}
	if (value.IsNull()) {
		throw InvalidInputException("skein: the setting %s is NULL", name);
	}
	return UBigIntValue::Get(value.DefaultCastAs(LogicalType::UBIGINT));
}

void CheckSpec(const ExchangeSpec &spec) {
	if (spec.exchange_id.empty()) {
		throw InvalidInputException("skein: a shuffled sub-query without an exchange id");
	}
	if (spec.bucket_count == 0) {
		throw InvalidInputException("skein: exchange %s has no buckets", spec.exchange_id);
	}
	if (spec.bucket < -1 || spec.bucket >= NumericCast<int64_t>(spec.bucket_count)) {
		throw InvalidInputException("skein: exchange %s has %llu buckets, worker %s cannot finish bucket %lld",
		                            spec.exchange_id, spec.bucket_count, spec.worker_id, spec.bucket);
	}
	// the receiver of bucket b is that of producers[b]: a bucket without a producer has nowhere to go
	if (spec.bucket_count > spec.producers.size()) {
		throw InvalidInputException("skein: exchange %s has %llu buckets but only %llu workers to finish them",
		                            spec.exchange_id, spec.bucket_count, spec.producers.size());
	}
	if (spec.key_count == 0 || spec.key_count > spec.stage_types.size()) {
		throw InvalidInputException("skein: exchange %s needs between 1 and %llu key columns, not %llu",
		                            spec.exchange_id, spec.stage_types.size(), spec.key_count);
	}
	bool found = false;
	for (idx_t i = 0; i < spec.producers.size(); i++) {
		found = found || spec.producers[i].worker_id == spec.worker_id;
		for (idx_t j = 0; j < i; j++) {
			if (spec.producers[j].worker_id == spec.producers[i].worker_id) {
				throw InvalidInputException("skein: exchange %s lists producer %s twice", spec.exchange_id,
				                            spec.producers[i].worker_id);
			}
		}
	}
	if (!found) {
		throw InvalidInputException("skein: exchange %s does not list worker %s among its producers", spec.exchange_id,
		                            spec.worker_id);
	}
	if (spec.bucket >= 0 && spec.producers[NumericCast<idx_t>(spec.bucket)].worker_id != spec.worker_id) {
		throw InvalidInputException("skein: exchange %s has bucket %lld finished by %s, not by worker %s",
		                            spec.exchange_id, spec.bucket,
		                            spec.producers[NumericCast<idx_t>(spec.bucket)].worker_id, spec.worker_id);
	}
	if (spec.bucket >= 0 && spec.final_plan.empty()) {
		throw InvalidInputException("skein: exchange %s has no final stage for worker %s", spec.exchange_id,
		                            spec.worker_id);
	}
}

SubplanOutcome Interrupted() {
	return FailedOutcome(INTERRUPT_TYPE, "Interrupted!");
}

bool IsInterrupt(const SubplanOutcome &outcome) {
	return outcome.exception_type == INTERRUPT_TYPE;
}

//! An end event for another bucket or reader; WorkerEvent cannot be copied because of its chunk
WorkerEvent CopyEnd(const WorkerEvent &end) {
	WorkerEvent result;
	result.node_id = end.node_id;
	result.kind = end.kind;
	result.exception_type = end.exception_type;
	result.message = end.message;
	return result;
}

WorkerEvent ExceptionEnd(const string &worker_id, const string &type, const string &message) {
	WorkerEvent end;
	end.node_id = worker_id;
	end.kind = WorkerEventKind::EXCEPTION;
	end.exception_type = type;
	end.message = message;
	return end;
}

//! The receiver of a consuming stage as the stream its skein_exchange_scan reads
class ReceiverStream : public WorkerStream {
public:
	explicit ReceiverStream(shared_ptr<ReceiveQueue> queue_p) : queue(std::move(queue_p)) {
	}

	StreamPoll TryNext(WorkerEvent &result, std::function<void()> on_ready) override {
		while (true) {
			WorkerEvent event;
			auto poll = queue->TryNext(event, on_ready);
			if (poll == StreamPoll::PENDING) {
				return poll;
			}
			if (poll == StreamPoll::CLOSED) {
				lock_guard<mutex> guard(lock);
				if (held) {
					result = std::move(*held);
					held.reset();
					return StreamPoll::EVENT;
				}
				return poll;
			}
			switch (event.kind) {
			case WorkerEventKind::DATA: {
				{
					// (the stage fails: the rows would be thrown away with it)
					lock_guard<mutex> guard(lock);
					if (held) {
						continue;
					}
				}
				rows_in += event.chunk ? event.chunk->size() : 0;
				result = std::move(event);
				return StreamPoll::EVENT;
			}
			case WorkerEventKind::END_OF_STREAM:
				continue;
			case WorkerEventKind::EXCEPTION:
				if (event.exception_type == INTERRUPT_TYPE) {
					lock_guard<mutex> guard(lock);
					if (!held) {
						held = make_uniq<WorkerEvent>(std::move(event));
					}
					continue;
				}
				result = std::move(event);
				return StreamPoll::EVENT;
			}
		}
	}

	atomic<idx_t> rows_in {0};

private:
	shared_ptr<ReceiveQueue> queue;
	mutex lock;
	//! An interruption a producer ended with, passed on when nothing better comes
	unique_ptr<WorkerEvent> held;
};

class ReceiverInput : public ExchangeInput {
public:
	ReceiverInput(shared_ptr<ReceiverRegistry> receivers_p, ReceiverKey key_p, shared_ptr<ReceiveQueue> queue)
	    : receivers(std::move(receivers_p)), key(std::move(key_p)), stream(make_shared_ptr<ReceiverStream>(queue)) {
	}

	WorkerStream &Start(ClientContext &) override {
		if (started.exchange(true)) {
			throw InvalidInputException("skein: the exchange input of %s was started twice", key.receiver_id);
		}
		return *stream;
	}

	void Cancel() override {
		// a reader that is still at it fails, instead of ending as if every producer had ended
		receivers->Close(key, CANCELLED_MESSAGE);
	}

	idx_t RowsIn() const override {
		return stream->rows_in;
	}

private:
	shared_ptr<ReceiverRegistry> receivers;
	const ReceiverKey key;
	shared_ptr<ReceiverStream> stream;
	atomic<bool> started {false};
};

} // namespace

shared_ptr<ExchangeInput> MakeReceiverInput(shared_ptr<ReceiverRegistry> receivers, ReceiverKey key,
                                            shared_ptr<ReceiveQueue> queue) {
	return make_shared_ptr<ReceiverInput>(std::move(receivers), std::move(key), std::move(queue));
}

//===--------------------------------------------------------------------===//
// ExchangeRun
//===--------------------------------------------------------------------===//
//! Whether the end of every bucket of the producing stage was delivered; shared with the sinks' callbacks, which
//! may run after the run is gone
struct ExchangeRun::Delivery {
	mutex lock;
	std::condition_variable changed;
	bool delivered = false;
	bool released = false;
};

ExchangeRun::ExchangeRun(DatabaseInstance &db, ExchangeSpec spec_p, const SessionSnapshot &session,
                         shared_ptr<ReceiverRegistry> receivers_p, shared_ptr<ServerCounters> counters_p)
    : spec(std::move(spec_p)), receivers(std::move(receivers_p)), counters(std::move(counters_p)),
      compression(WireCompression::NONE), delivery(make_shared_ptr<Delivery>()) {
	CheckSpec(spec);
	limit_bytes = ExchangeSetting(db, session, "skein_exchange_buffer_bytes");
	send_limit_bytes = ExchangeBucketLimit(
	    limit_bytes, ExchangeSetting(db, session, "skein_exchange_total_buffer_bytes"), spec.bucket_count);
	// how rows leave this node is its own choice, as for the rows of a sub-query
	Value setting;
	if (db.TryGetCurrentSetting(Identifier("skein_wire_compression"), setting) && !setting.IsNull()) {
		compression = ParseWireCompression(setting.ToString());
	}
	frame_bytes = DEFAULT_FRAME_BYTES;
	if (db.TryGetCurrentSetting(Identifier("skein_wire_max_frame_bytes"), setting) && !setting.IsNull()) {
		frame_bytes = UBigIntValue::Get(setting.DefaultCastAs(LogicalType::UBIGINT));
	}
	if (db.TryGetCurrentSetting(Identifier("skein_wire_window_bytes"), setting) && !setting.IsNull()) {
		window_bytes = UBigIntValue::Get(setting.DefaultCastAs(LogicalType::UBIGINT));
	}
	if (!receivers) {
		receivers = ReceiverRegistry::Get(db);
	}
	if (!counters) {
		auto server = SkeinServer::Get(db);
		counters = server ? server->counters : make_shared_ptr<ServerCounters>();
	}
	registry = ExchangeRegistry::Get(db);
	registry->Register(spec.exchange_id, spec.worker_id);
	if (spec.bucket >= 0) {
		ReceiverKey key {spec.exchange_id, ExchangeReceiverId(NumericCast<idx_t>(spec.bucket))};
		queue = make_shared_ptr<ReceiveQueue>(spec.producers.size(), limit_bytes);
		try {
			receivers->Register(key, queue);
		} catch (...) {
			registry->Unregister(spec.exchange_id, spec.worker_id);
			throw;
		}
		input = MakeReceiverInput(receivers, key, queue);
	}
}

ExchangeRun::~ExchangeRun() {
	CloseReceiver();
	registry->Unregister(spec.exchange_id, spec.worker_id);
}

void ExchangeRun::CloseReceiver() {
	if (input) {
		input->Cancel();
	}
}

shared_ptr<PartitionConsumer> ExchangeRun::MakeOutput() {
	vector<shared_ptr<BucketSink>> sinks;
	for (idx_t b = 0; b < spec.bucket_count; b++) {
		auto &owner = spec.producers[b];
		ReceiverKey key {spec.exchange_id, ExchangeReceiverId(b)};
		// The receiver of every bucket is registered before any producer runs: one that is not here is on the node
		// of the worker that finishes the bucket.
		bool closed = false;
		auto local = receivers->Find(key, closed);
		if (local) {
			sinks.push_back(MakeLocalSink(std::move(local), spec.worker_id));
			continue;
		}
		if (closed) {
			sinks.push_back(MakeFailedSink(string()));
			continue;
		}
		if (owner.address.empty()) {
			sinks.push_back(MakeFailedSink(StringUtil::Format(
			    "skein: worker %s, which finishes bucket %llu, is not in this process and has no address",
			    owner.worker_id, b)));
			continue;
		}
		try {
			// every producer sends to that receiver: together they stay within what it takes before it holds
			// their calls back (this worker is counted too when the receiver is its own, which errs low)
			auto window = SenderWindow(window_bytes, limit_bytes, spec.producers.size());
			auto buffer = make_shared_ptr<SendBuffer>(owner.address, key, spec.worker_id, send_limit_bytes, window);
			sinks.push_back(
			    MakeRemoteSink(make_shared_ptr<RpcChunkConsumer>(buffer, compression, frame_bytes, counters)));
		} catch (std::exception &ex) {
			sinks.push_back(MakeFailedSink(ErrorData(ex).RawMessage()));
		}
	}
	return make_shared_ptr<PartitionConsumer>(spec.key_count, std::move(sinks));
}

void ExchangeRun::Cancel() {
	shared_ptr<PartitionConsumer> stopping;
	{
		lock_guard<mutex> guard(lock);
		if (cancelled) {
			return;
		}
		cancelled = true;
		if (!abort_end) {
			abort_end = make_uniq<WorkerEvent>(ExceptionEnd(spec.worker_id, INTERRUPT_TYPE, CANCELLED_MESSAGE));
		}
		if (producer_source) {
			producer_source->Stop();
		}
		if (producer_connection) {
			producer_connection->Interrupt();
		}
		if (consumer_connection) {
			consumer_connection->Interrupt();
		}
		stopping = output;
	}
	if (stopping) {
		stopping->Stop();
	}
	// producers still sending to this worker learn that it is over
	CloseReceiver();
	{
		lock_guard<mutex> guard(delivery->lock);
		delivery->released = true;
	}
	delivery->changed.notify_all();
}

void ExchangeRun::StopProducer(const SubplanOutcome &outcome) {
	// The consumers of the other workers fail with what failed here, and the producing stage, whose rows nobody
	// takes any more, stops at its next chunk.
	shared_ptr<PartitionConsumer> stopping;
	{
		lock_guard<mutex> guard(lock);
		if (!abort_end) {
			abort_end = make_uniq<WorkerEvent>(ExceptionEnd(spec.worker_id, outcome.exception_type, outcome.message));
		}
		if (producer_source) {
			producer_source->Stop();
		}
		if (producer_connection) {
			producer_connection->Interrupt();
		}
		stopping = output;
	}
	if (stopping) {
		stopping->Stop();
	}
}

void ExchangeRun::StopConsumer() {
	CloseReceiver();
	lock_guard<mutex> guard(lock);
	if (consumer_connection) {
		consumer_connection->Interrupt();
	}
}

void ExchangeRun::EndProduction(PartitionConsumer &partition, SubplanOutcome &produced) {
	auto flushed = produced.ok && partition.Flush();
	unique_ptr<WorkerEvent> end;
	{
		lock_guard<mutex> guard(lock);
		if (abort_end) {
			end = make_uniq<WorkerEvent>(CopyEnd(*abort_end));
		}
	}
	idx_t bucket = 0;
	string error;
	if (end) {
		// stopped for the other stage or the run: the reason is theirs
	} else if (!produced.ok) {
		end = make_uniq<WorkerEvent>(ExceptionEnd(spec.worker_id, produced.exception_type, produced.message));
	} else if (partition.Refused(bucket, error) || !flushed) {
		if (!error.empty()) {
			// the rows of a bucket cannot reach its worker: this stage failed
			produced =
			    FailedOutcome(EnumUtil::ToString(ExceptionType::IO),
			                  StringUtil::Format("skein: the rows of bucket %llu of exchange %s cannot be sent "
			                                     "to worker %s: %s",
			                                     bucket, spec.exchange_id, spec.producers[bucket].worker_id, error));
			end = make_uniq<WorkerEvent>(ExceptionEnd(spec.worker_id, produced.exception_type, produced.message));
		} else {
			// A consumer stopped reading (a LIMIT it has, or it failed): what this stage would still produce is not
			// complete for the other buckets either.
			end = make_uniq<WorkerEvent>(
			    ExceptionEnd(spec.worker_id, INTERRUPT_TYPE,
			                 StringUtil::Format("%s: the worker that finishes bucket %llu stopped reading",
			                                    CANCELLED_MESSAGE, bucket)));
		}
	} else {
		end = make_uniq<WorkerEvent>();
		end->node_id = spec.worker_id;
		end->kind = WorkerEventKind::END_OF_STREAM;
	}
	auto done = delivery;
	partition.Finish(std::move(*end), [done]() {
		{
			lock_guard<mutex> guard(done->lock);
			done->delivered = true;
		}
		done->changed.notify_all();
	});
	// The run is over for the other workers once they have this worker's end of their bucket
	unique_lock<mutex> guard(delivery->lock);
	delivery->changed.wait(guard, [&]() { return delivery->delivered || delivery->released; });
}

ExchangeOutcome ExchangeRun::Run(Connection &producer, Connection &consumer, const SessionSnapshot &session,
                                 const string &plan, const vector<LogicalType> &output_types,
                                 shared_ptr<TaskSource> source, shared_ptr<SecretSource> secrets,
                                 shared_ptr<ChunkConsumer> rows) {
	ExchangeOutcome result;
	{
		lock_guard<mutex> guard(lock);
		if (ran) {
			result.outcome = FailedOutcome(EnumUtil::ToString(ExceptionType::INVALID_INPUT),
			                               "skein: the exchange of worker " + spec.worker_id + " ran already");
			return result;
		}
		ran = true;
	}
	SubplanOutcome produced;
	shared_ptr<PartitionConsumer> partition;
	try {
		partition = MakeOutput();
	} catch (std::exception &ex) {
		ErrorData error(ex);
		produced = FailedOutcome(EnumUtil::ToString(error.Type()), error.RawMessage());
	}
	{
		lock_guard<mutex> guard(lock);
		if (cancelled) {
			CloseReceiver();
			if (partition) {
				// the other workers' consumers learn that this producer is not coming
				partition->Finish(CopyEnd(*abort_end), nullptr);
			}
			result.outcome = Interrupted();
			return result;
		}
		output = partition;
		producer_source = make_shared_ptr<StoppableTaskSource>(source);
		producer_connection = &producer;
		consumer_connection = &consumer;
	}
	SubplanOutcome consumed;
	auto produce = [&]() {
		if (partition) {
			produced = RunSubplan(producer, spec.worker_id, session, plan, spec.stage_types, producer_source, secrets,
			                      partition);
			EndProduction(*partition, produced);
		}
		if (!produced.ok) {
			StopConsumer();
		}
	};
	std::thread producing;
	try {
		producing = std::thread(produce);
	} catch (std::exception &ex) {
		ErrorData error(ex);
		produced = FailedOutcome(EnumUtil::ToString(error.Type()), error.RawMessage());
		if (partition) {
			partition->Stop();
			EndProduction(*partition, produced);
		}
		StopConsumer();
	}
	// The consuming stage does not wait for the producing stage of this worker: the producers of every worker
	// push into its receiver at once, this one among them.
	if (input) {
		consumed =
		    RunSubplan(consumer, spec.worker_id, session, spec.final_plan, output_types, source, secrets, rows, input);
		if (!consumed.ok) {
			StopProducer(consumed);
		}
		// (its producers have all ended unless the stage stopped early: those still sending stop now)
		CloseReceiver();
	}
	if (producing.joinable()) {
		producing.join();
	}
	bool was_cancelled;
	{
		lock_guard<mutex> guard(lock);
		producer_connection = nullptr;
		consumer_connection = nullptr;
		output = nullptr;
		was_cancelled = cancelled;
	}

	if (!produced.ok && !consumed.ok) {
		result.outcome = IsInterrupt(produced) && !IsInterrupt(consumed) ? consumed : produced;
	} else if (!produced.ok) {
		result.outcome = produced;
	} else if (!consumed.ok) {
		result.outcome = consumed;
	} else if (was_cancelled) {
		result.outcome = Interrupted();
	} else {
		result.outcome = input ? consumed : produced;
	}
	result.outcome.scan_idle_us = produced.scan_idle_us;
	result.rows_out = partition ? partition->RowsOut() : 0;
	result.rows_in = input ? input->RowsIn() : 0;
	return result;
}

} // namespace skein
