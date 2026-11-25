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

	void SplitRead(const string &scan_id, idx_t rows, idx_t bytes, idx_t output_rows) override {
		if (inner) {
			inner->SplitRead(scan_id, rows, bytes, output_rows);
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

void CheckPlan(const ExchangePlan &plan) {
	if (plan.exchange_id.empty()) {
		throw InvalidInputException("skein: a sub-query with an exchange without an exchange id");
	}
	if (plan.bucket_count == 0) {
		throw InvalidInputException("skein: exchange %s has no buckets", plan.exchange_id);
	}
	if (plan.bucket < -1 || plan.bucket >= NumericCast<int64_t>(plan.bucket_count)) {
		throw InvalidInputException("skein: exchange %s has %llu buckets, worker %s cannot finish bucket %lld",
		                            plan.exchange_id, plan.bucket_count, plan.worker_id, plan.bucket);
	}
	// the receiver of bucket b is that of producers[b]: a bucket without a producer has nowhere to go
	if (plan.bucket_count > plan.producers.size()) {
		throw InvalidInputException("skein: exchange %s has %llu buckets but only %llu workers to finish them",
		                            plan.exchange_id, plan.bucket_count, plan.producers.size());
	}
	bool found = false;
	for (idx_t i = 0; i < plan.producers.size(); i++) {
		found = found || plan.producers[i].worker_id == plan.worker_id;
		for (idx_t j = 0; j < i; j++) {
			if (plan.producers[j].worker_id == plan.producers[i].worker_id) {
				throw InvalidInputException("skein: exchange %s lists producer %s twice", plan.exchange_id,
				                            plan.producers[i].worker_id);
			}
		}
	}
	if (!found) {
		throw InvalidInputException("skein: exchange %s does not list worker %s among its producers", plan.exchange_id,
		                            plan.worker_id);
	}
	if (plan.bucket >= 0 && plan.producers[NumericCast<idx_t>(plan.bucket)].worker_id != plan.worker_id) {
		throw InvalidInputException("skein: exchange %s has bucket %lld finished by %s, not by worker %s",
		                            plan.exchange_id, plan.bucket,
		                            plan.producers[NumericCast<idx_t>(plan.bucket)].worker_id, plan.worker_id);
	}
	const auto count = plan.stages.size();
	if (count < 2) {
		throw InvalidInputException("skein: exchange %s has %llu stages: it needs one that produces rows and one "
		                            "that reads them",
		                            plan.exchange_id, count);
	}
	// A tree: every stage but the last is read once, by a later stage.
	vector<idx_t> readers(count, 0);
	for (idx_t s = 0; s < count; s++) {
		auto &stage = plan.stages[s];
		for (auto input : stage.inputs) {
			if (input >= s) {
				throw InvalidInputException("skein: stage %llu of exchange %s reads stage %llu, which is not before it",
				                            s, plan.exchange_id, input);
			}
			readers[input]++;
		}
		const bool last = s + 1 == count;
		if (last && !stage.hash_keys.empty()) {
			throw InvalidInputException("skein: the last stage of exchange %s has hash keys, but no stage reads it",
			                            plan.exchange_id);
		}
		if (!last && stage.hash_keys.empty()) {
			throw InvalidInputException("skein: stage %llu of exchange %s has no hash keys", s, plan.exchange_id);
		}
		for (auto key : stage.hash_keys) {
			if (key >= stage.output_types.size()) {
				throw InvalidInputException("skein: stage %llu of exchange %s has hash key %llu and %llu columns", s,
				                            plan.exchange_id, key, stage.output_types.size());
			}
		}
		if (stage.plan.empty() && (plan.bucket >= 0 || stage.inputs.empty())) {
			throw InvalidInputException("skein: exchange %s has no plan of stage %llu for worker %s", plan.exchange_id,
			                            s, plan.worker_id);
		}
	}
	for (idx_t s = 0; s + 1 < count; s++) {
		if (readers[s] != 1) {
			throw InvalidInputException("skein: stage %llu of exchange %s is read by %llu stages, not by one", s,
			                            plan.exchange_id, readers[s]);
		}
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
//! Whether the end of every bucket of a stage was delivered; shared with the sinks' callbacks, which may run after
//! the run is gone
struct ExchangeRun::Delivery {
	mutex lock;
	std::condition_variable changed;
	bool delivered = false;
	bool released = false;
};

ExchangeRun::ExchangeRun(DatabaseInstance &db, ExchangePlan plan_p, const SessionSnapshot &session,
                         shared_ptr<ReceiverRegistry> receivers_p, shared_ptr<ServerCounters> counters_p)
    : plan(std::move(plan_p)), receivers(std::move(receivers_p)), counters(std::move(counters_p)),
      compression(WireCompression::NONE) {
	CheckPlan(plan);
	const auto read_stages = plan.stages.size() - 1;
	limit_bytes = ExchangeSetting(db, session, "skein_exchange_buffer_bytes");
	// (the total is over everything the worker buffers to send: the buckets of every stage that is read)
	send_limit_bytes =
	    ExchangeBucketLimit(limit_bytes, ExchangeSetting(db, session, "skein_exchange_total_buffer_bytes"),
	                        plan.bucket_count * read_stages);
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
	for (idx_t s = 0; s < read_stages; s++) {
		deliveries.push_back(make_shared_ptr<Delivery>());
	}
	registry = ExchangeRegistry::Get(db);
	registry->Register(plan.exchange_id, plan.worker_id);
	if (plan.bucket < 0) {
		return;
	}
	try {
		for (idx_t s = 0; s < read_stages; s++) {
			ReceiverKey key {plan.exchange_id, ExchangeReceiverId(s, NumericCast<idx_t>(plan.bucket))};
			auto queue = make_shared_ptr<ReceiveQueue>(plan.producers.size(), limit_bytes);
			receivers->Register(key, queue);
			inputs[s] = MakeReceiverInput(receivers, key, std::move(queue));
		}
	} catch (...) {
		CloseReceivers();
		registry->Unregister(plan.exchange_id, plan.worker_id);
		throw;
	}
}

ExchangeRun::~ExchangeRun() {
	CloseReceivers();
	registry->Unregister(plan.exchange_id, plan.worker_id);
}

bool ExchangeRun::Runs(idx_t stage) const {
	return plan.bucket >= 0 || plan.stages[stage].inputs.empty();
}

void ExchangeRun::CloseReceivers(const vector<idx_t> &stages) {
	for (auto stage : stages) {
		auto entry = inputs.find(stage);
		if (entry != inputs.end()) {
			entry->second->Cancel();
		}
	}
}

void ExchangeRun::CloseReceivers() {
	for (auto &entry : inputs) {
		entry.second->Cancel();
	}
}

shared_ptr<PartitionConsumer> ExchangeRun::MakeOutput(idx_t stage) {
	vector<shared_ptr<BucketSink>> sinks;
	for (idx_t b = 0; b < plan.bucket_count; b++) {
		auto &owner = plan.producers[b];
		ReceiverKey key {plan.exchange_id, ExchangeReceiverId(stage, b)};
		// The receiver of every bucket is registered before any stage runs: one that is not here is on the node of
		// the worker that reads the bucket.
		bool closed = false;
		auto local = receivers->Find(key, closed);
		if (local) {
			sinks.push_back(MakeLocalSink(std::move(local), plan.worker_id));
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
			auto window = SenderWindow(window_bytes, limit_bytes, plan.producers.size());
			auto buffer = make_shared_ptr<SendBuffer>(owner.address, key, plan.worker_id, send_limit_bytes, window);
			sinks.push_back(
			    MakeRemoteSink(make_shared_ptr<RpcChunkConsumer>(buffer, compression, frame_bytes, counters)));
		} catch (std::exception &ex) {
			sinks.push_back(MakeFailedSink(ErrorData(ex).RawMessage()));
		}
	}
	return make_shared_ptr<PartitionConsumer>(plan.stages[stage].hash_keys, std::move(sinks));
}

void ExchangeRun::Cancel() {
	vector<shared_ptr<PartitionConsumer>> stopping;
	{
		lock_guard<mutex> guard(lock);
		if (cancelled) {
			return;
		}
		cancelled = true;
		if (!abort_end) {
			abort_end = make_uniq<WorkerEvent>(ExceptionEnd(plan.worker_id, INTERRUPT_TYPE, CANCELLED_MESSAGE));
		}
		if (stage_source) {
			stage_source->Stop();
		}
		for (idx_t s = 0; s < stage_stopped.size(); s++) {
			stage_stopped[s] = stage_stopped[s] || !stage_returned[s];
		}
		for (auto &connection : stage_connections) {
			if (connection) {
				connection->Interrupt();
			}
		}
		stopping = outputs;
	}
	for (auto &output : stopping) {
		if (output) {
			output->Stop();
		}
	}
	// producers still sending to this worker learn that it is over
	CloseReceivers();
	for (auto &delivery : deliveries) {
		{
			lock_guard<mutex> guard(delivery->lock);
			delivery->released = true;
		}
		delivery->changed.notify_all();
	}
}

void ExchangeRun::StopOthers(idx_t stage, const SubplanOutcome &outcome) {
	// The stages that read this worker's rows on other workers fail with what failed here. A stage whose rows
	// nobody takes any more stops at its next chunk, one that reads at its next read; one that had not begun its
	// query when it was interrupted ends that way too.
	vector<shared_ptr<PartitionConsumer>> stopping;
	{
		lock_guard<mutex> guard(lock);
		if (!abort_end) {
			abort_end = make_uniq<WorkerEvent>(ExceptionEnd(plan.worker_id, outcome.exception_type, outcome.message));
		}
		if (stage_source) {
			stage_source->Stop();
		}
		for (idx_t s = 0; s < stage_stopped.size(); s++) {
			stage_stopped[s] = stage_stopped[s] || (s != stage && !stage_returned[s]);
		}
		for (idx_t s = 0; s < stage_connections.size(); s++) {
			if (s != stage && stage_connections[s]) {
				stage_connections[s]->Interrupt();
			}
		}
		for (idx_t s = 0; s < outputs.size(); s++) {
			if (s != stage && outputs[s]) {
				stopping.push_back(outputs[s]);
			}
		}
	}
	for (auto &output : stopping) {
		output->Stop();
	}
	CloseReceivers();
}

void ExchangeRun::EndProduction(idx_t stage, PartitionConsumer &partition, SubplanOutcome &produced) {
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
		// stopped for another stage or the run: the reason is theirs
	} else if (!produced.ok) {
		end = make_uniq<WorkerEvent>(ExceptionEnd(plan.worker_id, produced.exception_type, produced.message));
	} else if (partition.Refused(bucket, error) || !flushed) {
		if (!error.empty()) {
			// the rows of a bucket cannot reach its worker: this stage failed
			produced =
			    FailedOutcome(EnumUtil::ToString(ExceptionType::IO),
			                  StringUtil::Format("skein: the rows of bucket %llu of exchange %s cannot be sent "
			                                     "to worker %s: %s",
			                                     bucket, plan.exchange_id, plan.producers[bucket].worker_id, error));
			end = make_uniq<WorkerEvent>(ExceptionEnd(plan.worker_id, produced.exception_type, produced.message));
		} else {
			// No bucket has a reader left (each has what it needs, or failed and says so itself), or the stage was
			// stopped: nobody is there to read this end, and what the stage produced is not all of it.
			end = make_uniq<WorkerEvent>(
			    ExceptionEnd(plan.worker_id, INTERRUPT_TYPE,
			                 CANCELLED_MESSAGE + ": the workers that finish its buckets stopped reading"));
		}
	} else {
		end = make_uniq<WorkerEvent>();
		end->node_id = plan.worker_id;
		end->kind = WorkerEventKind::END_OF_STREAM;
	}
	auto done = deliveries[stage];
	partition.Finish(std::move(*end), [done]() {
		{
			lock_guard<mutex> guard(done->lock);
			done->delivered = true;
		}
		done->changed.notify_all();
	});
	// The stage is over for the other workers once they have this worker's end of their bucket
	unique_lock<mutex> guard(done->lock);
	done->changed.wait(guard, [&]() { return done->delivered || done->released; });
}

ExchangeOutcome ExchangeRun::Run(vector<unique_ptr<Connection>> &connections, const SessionSnapshot &session,
                                 shared_ptr<TaskSource> source, shared_ptr<SecretSource> secrets,
                                 shared_ptr<ChunkConsumer> rows) {
	ExchangeOutcome result;
	const auto count = plan.stages.size();
	const auto last = count - 1;
	{
		lock_guard<mutex> guard(lock);
		if (ran) {
			result.outcome = FailedOutcome(EnumUtil::ToString(ExceptionType::INVALID_INPUT),
			                               "skein: the exchange of worker " + plan.worker_id + " ran already");
			return result;
		}
		ran = true;
	}
	// (never a vector of bool: the threads of the stages each write their own)
	vector<SubplanOutcome> outcomes(count);
	vector<shared_ptr<PartitionConsumer>> partitions(count);
	for (idx_t s = 0; s < last; s++) {
		try {
			partitions[s] = MakeOutput(s);
		} catch (std::exception &ex) {
			ErrorData error(ex);
			outcomes[s] = FailedOutcome(EnumUtil::ToString(error.Type()), error.RawMessage());
		}
	}
	if (connections.size() != count) {
		for (auto &outcome : outcomes) {
			outcome = FailedOutcome(EnumUtil::ToString(ExceptionType::INVALID_INPUT),
			                        StringUtil::Format("skein: the exchange of worker %s has %llu stages and %llu "
			                                           "connections to run them on",
			                                           plan.worker_id, count, connections.size()));
		}
	}
	{
		lock_guard<mutex> guard(lock);
		if (cancelled) {
			CloseReceivers();
			for (auto &partition : partitions) {
				if (partition) {
					// the stages that read it on other workers learn that this producer is not coming
					partition->Finish(CopyEnd(*abort_end), nullptr);
				}
			}
			result.outcome = Interrupted();
			return result;
		}
		outputs = partitions;
		stage_source = make_shared_ptr<StoppableTaskSource>(source);
		stage_connections.clear();
		stage_connections.resize(count);
		stage_returned.assign(count, false);
		stage_stopped.assign(count, false);
		for (idx_t s = 0; s < MinValue<idx_t>(count, connections.size()); s++) {
			stage_connections[s] = connections[s].get();
		}
	}
	auto stage_source_now = stage_source;
	auto run_stage = [&](idx_t s) {
		auto &stage = plan.stages[s];
		auto &outcome = outcomes[s];
		if (outcome.ok && Runs(s)) {
			map<idx_t, shared_ptr<ExchangeInput>> stage_inputs;
			for (auto input : stage.inputs) {
				stage_inputs[input] = inputs.find(input)->second;
			}
			auto consumer = s == last ? rows : shared_ptr<ChunkConsumer>(partitions[s]);
			outcome = RunSubplan(*connections[s], plan.worker_id, session, stage.plan, stage.output_types,
			                     stage_source_now, secrets, std::move(consumer), std::move(stage_inputs));
			lock_guard<mutex> guard(lock);
			stage_returned[s] = true;
			if (!outcome.ok && stage_stopped[s] && !IsInterrupt(outcome)) {
				// Stopped before it was through: its interrupt can come back as the error of the statement it
				// was in, and what stopped it is the cause either way.
				auto idle = outcome.scan_idle_us;
				outcome = Interrupted();
				outcome.scan_idle_us = idle;
			}
		}
		if (!stage.inputs.empty()) {
			// The stages it reads do not wait for it, on any worker: one that failed stops them at once.
			if (!outcome.ok) {
				StopOthers(s, outcome);
			}
			// (their producers have all ended unless the stage stopped early: those still sending stop now)
			CloseReceivers(stage.inputs);
		}
		if (partitions[s]) {
			EndProduction(s, *partitions[s], outcome);
		}
		if (!outcome.ok) {
			StopOthers(s, outcome);
		}
	};
	// A stage does not wait for the stages it reads on this worker: those of every worker push into its receivers
	// at once, these among them.
	vector<std::thread> threads;
	threads.reserve(count);
	for (idx_t s = 0; s < last; s++) {
		if (!Runs(s)) {
			continue;
		}
		try {
			threads.emplace_back(run_stage, s);
		} catch (std::exception &ex) {
			ErrorData error(ex);
			outcomes[s] = FailedOutcome(EnumUtil::ToString(error.Type()), error.RawMessage());
			if (partitions[s]) {
				partitions[s]->Stop();
			}
			run_stage(s);
		}
	}
	// A worker without a bucket: the readers of the stages it does not run get its end of them all the same
	for (idx_t s = 0; s < last; s++) {
		if (!Runs(s)) {
			run_stage(s);
		}
	}
	run_stage(last);
	for (auto &thread : threads) {
		thread.join();
	}
	bool was_cancelled;
	{
		lock_guard<mutex> guard(lock);
		stage_connections.clear();
		stage_returned.clear();
		stage_stopped.clear();
		outputs.clear();
		stage_source.reset();
		was_cancelled = cancelled;
	}

	// Of several errors the one of the stage furthest from the gather is the cause, unless it is only the
	// interruption another one caused.
	optional_idx cause;
	for (idx_t s = 0; s < count; s++) {
		if (outcomes[s].ok) {
			continue;
		}
		if (!cause.IsValid() || (IsInterrupt(outcomes[cause.GetIndex()]) && !IsInterrupt(outcomes[s]))) {
			cause = s;
		}
	}
	if (cause.IsValid()) {
		result.outcome = outcomes[cause.GetIndex()];
	} else if (was_cancelled) {
		result.outcome = Interrupted();
	}
	result.outcome.scan_idle_us = 0;
	result.stages.resize(count);
	for (idx_t s = 0; s < count; s++) {
		result.outcome.scan_idle_us += outcomes[s].scan_idle_us;
		auto &stage = result.stages[s];
		stage.outcome = outcomes[s];
		stage.rows_out = partitions[s] ? partitions[s]->RowsOut() : 0;
		stage.bytes_out = partitions[s] ? partitions[s]->BytesOut() : 0;
		for (auto input : plan.stages[s].inputs) {
			auto entry = inputs.find(input);
			stage.rows_in += entry == inputs.end() ? 0 : entry->second->RowsIn();
		}
	}
	return result;
}

} // namespace skein
