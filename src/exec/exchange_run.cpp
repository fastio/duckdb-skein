#include "skein/exec/exchange.hpp"
#include "skein/exec/filter_collector.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"

#include "skein/exec/remote_exec.hpp"
#include "skein/exec/rpc_worker.hpp"
#include "skein/exec/send_buffer.hpp"
#include "skein/exec/stage_graph.hpp"
#include "skein/planner/runtime_filter.hpp"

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

	void ScanFiltered(const string &scan_id, idx_t columns) override {
		if (inner) {
			inner->ScanFiltered(scan_id, columns);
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
	ReceiverStream(shared_ptr<ReceiveQueue> queue_p, const vector<string> &workers) : queue(std::move(queue_p)) {
		for (idx_t t = 0; t < workers.size(); t++) {
			names[ExchangeSenderId(t)] = workers[t];
		}
	}

	StreamPoll TryNext(WorkerEvent &result, std::function<void()> on_ready) override {
		while (true) {
			WorkerEvent event;
			auto poll = queue->TryNext(event, on_ready);
			if (poll == StreamPoll::PENDING) {
				return poll;
			}
			// errors name the worker the producer ran on, not the task it sends as
			auto name = names.find(event.node_id);
			if (poll == StreamPoll::EVENT && name != names.end()) {
				event.node_id = name->second;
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
	//! The worker of each sender
	unordered_map<string, string> names;
	mutex lock;
	//! An interruption a producer ended with, passed on when nothing better comes
	unique_ptr<WorkerEvent> held;
};

class ReceiverInput : public ExchangeInput {
public:
	ReceiverInput(shared_ptr<ReceiverRegistry> receivers_p, ReceiverKey key_p, shared_ptr<ReceiveQueue> queue,
	              const vector<string> &workers)
	    : receivers(std::move(receivers_p)), key(std::move(key_p)),
	      stream(make_shared_ptr<ReceiverStream>(std::move(queue), workers)) {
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
                                            shared_ptr<ReceiveQueue> queue, vector<string> workers) {
	return make_shared_ptr<ReceiverInput>(std::move(receivers), std::move(key), std::move(queue), workers);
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

ExchangeRun::ExchangeRun(DatabaseInstance &db, StageGraph graph_p, const SessionSnapshot &session,
                         shared_ptr<ReceiverRegistry> receivers_p, shared_ptr<ServerCounters> counters_p)
    : graph(std::move(graph_p)), receivers(std::move(receivers_p)), counters(std::move(counters_p)),
      compression(WireCompression::NONE) {
	CheckStageGraph(graph);
	while (graph.nodes[task].worker_id != graph.worker_id) {
		task++;
	}
	limit_bytes = ExchangeSetting(db, session, "skein_exchange_buffer_bytes");
	// (the total is over everything the worker buffers to send: the buckets of every exchange a stage reads)
	idx_t bucket_count = 0;
	for (auto &exchange : graph.exchanges) {
		if (exchange.consumer != INITIATOR_STAGE) {
			bucket_count += graph.stages[exchange.consumer].task_count;
		}
	}
	send_limit_bytes = ExchangeBucketLimit(
	    limit_bytes, ExchangeSetting(db, session, "skein_exchange_total_buffer_bytes"), bucket_count);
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
	for (idx_t s = 0; s + 1 < graph.stages.size(); s++) {
		deliveries.push_back(make_shared_ptr<Delivery>());
	}
	gates.resize(graph.stages.size());
	collectors.resize(graph.stages.size());
	if (!graph.filters.empty()) {
		auto threshold = session.settings.find("dynamic_or_filter_threshold");
		Value value;
		if (threshold != session.settings.end()) {
			value = threshold->second;
		} else {
			db.TryGetCurrentSetting(Identifier("dynamic_or_filter_threshold"), value);
		}
		max_in_values = value.IsNull() ? 50 : UBigIntValue::Get(value.DefaultCastAs(LogicalType::UBIGINT));
	}
	auto delay = session.settings.find("skein_test_build_delay_ms");
	if (delay != session.settings.end() && !delay->second.IsNull()) {
		build_delay_ms = UBigIntValue::Get(delay->second.DefaultCastAs(LogicalType::UBIGINT));
	}
	registry = ExchangeRegistry::Get(db);
	registry->Register(graph.graph_id, graph.worker_id);
	if (graph.task < 0) {
		return;
	}
	vector<string> workers;
	for (auto &node : graph.nodes) {
		workers.push_back(node.worker_id);
	}
	try {
		// a receiver waits for the end of every task of the stage that writes the exchange; the one of a SINGLE
		// stage is on its node only
		for (idx_t s = 0; s < graph.stages.size(); s++) {
			auto &stage = graph.stages[s];
			if (!Runs(s)) {
				continue;
			}
			const auto receiving_task =
			    stage.placement == Placement::SINGLE ? idx_t(0) : NumericCast<idx_t>(graph.task);
			for (auto input : stage.inputs) {
				auto &exchange = graph.exchanges[input];
				ReceiverKey key {graph.graph_id, ExchangeReceiverId(input, receiving_task)};
				// What a task receives of a BROADCAST is all of it: its own share is what the stage keeps.
				string over_limit;
				if (exchange.kind == ExchangeKind::BROADCAST && exchange.max_bytes > 0) {
					over_limit = StringUtil::Format(
					    "skein: the broadcast side of exchange %llu sent more than %llu bytes to task %lld, more than "
					    "the planner estimated for it; lower skein_broadcast_max_bytes or force a shuffle "
					    "(skein_broadcast_max_bytes = 0)",
					    input, exchange.max_bytes, graph.task);
				}
				auto &producer = graph.stages[exchange.producer];
				auto queue = make_shared_ptr<ReceiveQueue>(producer.task_count, limit_bytes,
				                                           over_limit.empty() ? 0 : exchange.max_bytes, over_limit);
				if (!over_limit.empty() && !stage.start_after.empty()) {
					// (the stage that sends it may be what this one waits for: it has to end meanwhile)
					queue->HoldUpTo(exchange.max_bytes);
				}
				receivers->Register(key, queue);
				// (the one task of a SINGLE stage sends as task 0)
				auto senders = producer.placement == Placement::SINGLE
				                   ? vector<string> {graph.nodes[producer.node].worker_id}
				                   : workers;
				inputs[input] = MakeReceiverInput(receivers, key, std::move(queue), std::move(senders));
			}
		}
	} catch (...) {
		CloseReceivers();
		registry->Unregister(graph.graph_id, graph.worker_id);
		throw;
	}
}

ExchangeRun::~ExchangeRun() {
	CloseReceivers();
	registry->Unregister(graph.graph_id, graph.worker_id);
}

bool ExchangeRun::Runs(idx_t stage) const {
	auto &spec = graph.stages[stage];
	switch (spec.placement) {
	case Placement::SOURCE:
		return true;
	case Placement::SINGLE:
		return task == spec.node;
	default:
		return graph.task >= 0;
	}
}

const ExchangeProducer &ExchangeRun::BucketOwner(idx_t exchange, idx_t bucket) const {
	auto &consumer = graph.stages[graph.exchanges[exchange].consumer];
	return graph.nodes[consumer.placement == Placement::SINGLE ? consumer.node : bucket];
}

void ExchangeRun::CloseReceivers(const vector<idx_t> &exchanges) {
	for (auto exchange : exchanges) {
		auto entry = inputs.find(exchange);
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

shared_ptr<ExchangeOutput> ExchangeRun::MakeOutput(idx_t stage) {
	auto &spec = graph.stages[stage];
	// (the workers that do not run a SINGLE stage send nothing of it, not even an end)
	if (spec.placement == Placement::SINGLE && !Runs(stage)) {
		return nullptr;
	}
	const auto output = spec.outputs[0];
	auto &exchange = graph.exchanges[output];
	const bool broadcast = exchange.kind == ExchangeKind::BROADCAST;
	const auto sender = ExchangeSenderId(spec.placement == Placement::SINGLE ? 0 : task);
	vector<shared_ptr<BucketSink>> sinks;
	for (idx_t b = 0; b < graph.stages[exchange.consumer].task_count; b++) {
		auto &owner = BucketOwner(output, b);
		ReceiverKey key {graph.graph_id, ExchangeReceiverId(output, b)};
		// The receiver of every bucket is registered before any stage runs: one that is not here is on the node of
		// the worker that reads the bucket.
		bool closed = false;
		auto local = receivers->Find(key, closed);
		if (local) {
			sinks.push_back(MakeLocalSink(std::move(local), sender));
			continue;
		}
		if (closed) {
			sinks.push_back(MakeFailedSink(string()));
			continue;
		}
		if (owner.address.empty()) {
			sinks.push_back(MakeFailedSink(StringUtil::Format("skein: worker %s, which runs task %llu that reads the "
			                                                  "bucket, is not in this process and has no address",
			                                                  owner.worker_id, b)));
			continue;
		}
		try {
			// every producing task sends to that receiver: together they stay within what it takes before it holds
			// their calls back (this worker is counted too when the receiver is its own, which errs low)
			auto window = SenderWindow(window_bytes, limit_bytes, spec.task_count);
			auto buffer = make_shared_ptr<SendBuffer>(owner.address, key, sender, send_limit_bytes, window);
			if (broadcast) {
				// (the batches are encoded once, for every receiver on another node)
				sinks.push_back(MakeBatchSink(std::move(buffer), counters));
				continue;
			}
			sinks.push_back(
			    MakeRemoteSink(make_shared_ptr<RpcChunkConsumer>(buffer, compression, frame_bytes, counters)));
		} catch (std::exception &ex) {
			sinks.push_back(MakeFailedSink(ErrorData(ex).RawMessage()));
		}
	}
	shared_ptr<ExchangeOutput> result;
	if (broadcast) {
		result = make_shared_ptr<BroadcastConsumer>(std::move(sinks), compression, frame_bytes, counters);
	} else {
		result = make_shared_ptr<PartitionConsumer>(exchange.keys, std::move(sinks));
	}
	vector<RuntimeFilterSpec> fed;
	for (auto &filter : graph.filters) {
		if (filter.exchange == output) {
			fed.push_back(filter);
		}
	}
	if (fed.empty()) {
		return result;
	}
	auto collector = make_shared_ptr<FilterCollector>(std::move(result), std::move(fed), max_in_values);
	collectors[stage] = collector;
	return std::move(collector);
}

void ExchangeRun::Cancel() {
	vector<shared_ptr<ExchangeOutput>> stopping;
	{
		lock_guard<mutex> guard(lock);
		if (cancelled) {
			return;
		}
		cancelled = true;
		if (!abort_end) {
			abort_end = make_uniq<WorkerEvent>(ExceptionEnd(graph.worker_id, INTERRUPT_TYPE, CANCELLED_MESSAGE));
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
	gate_changed.notify_all();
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
	vector<shared_ptr<ExchangeOutput>> stopping;
	{
		lock_guard<mutex> guard(lock);
		if (!abort_end) {
			abort_end = make_uniq<WorkerEvent>(ExceptionEnd(graph.worker_id, outcome.exception_type, outcome.message));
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
	gate_changed.notify_all();
	for (auto &output : stopping) {
		output->Stop();
	}
	CloseReceivers();
}

void ExchangeRun::SetFilterReporter(FilterReporter reporter_p) {
	reporter = std::move(reporter_p);
}

void ExchangeRun::Release(idx_t stage, unique_ptr<TableFilterSet> filters) {
	{
		lock_guard<mutex> guard(lock);
		if (stage >= gates.size() || gates[stage].released) {
			return;
		}
		gates[stage].released = true;
		gates[stage].filters = std::move(filters);
	}
	gate_changed.notify_all();
}

bool ExchangeRun::AwaitRelease(idx_t stage, std::chrono::steady_clock::time_point until,
                               unique_ptr<TableFilterSet> &filters) {
	unique_lock<mutex> guard(lock);
	gate_changed.wait_until(guard, until, [&]() { return gates[stage].released || cancelled || abort_end; });
	if (cancelled || abort_end) {
		return false;
	}
	// (a release that comes after this finds the stage running without it)
	gates[stage].released = true;
	filters = std::move(gates[stage].filters);
	return true;
}

void ExchangeRun::HoldBuild(idx_t stage) {
	if (build_delay_ms == 0) {
		return;
	}
	const auto output = graph.stages[stage].outputs[0];
	bool builds = false;
	for (auto &filter : graph.filters) {
		builds = builds || filter.exchange == output;
	}
	if (!builds) {
		return;
	}
	unique_lock<mutex> guard(lock);
	gate_changed.wait_for(guard, std::chrono::milliseconds(build_delay_ms),
	                      [&]() { return cancelled || abort_end != nullptr; });
}

void ExchangeRun::ReportFilters(idx_t stage) {
	if (!reporter) {
		return;
	}
	auto &spec = graph.stages[stage];
	const auto output = spec.outputs[0];
	const idx_t stage_task = spec.placement == Placement::SINGLE ? 0 : task;
	auto &collector = collectors[stage];
	for (auto &filter : graph.filters) {
		if (filter.exchange == output) {
			// (without values the initiator lets the stage run without this filter)
			string values;
			if (collector) {
				try {
					values = collector->Collected(filter.id);
				} catch (std::exception &) {
					values.clear();
				}
			}
			reporter(filter.id, stage_task, values);
		}
	}
}

void ExchangeRun::EndProduction(idx_t stage, ExchangeOutput &partition, SubplanOutcome &produced) {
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
		end = make_uniq<WorkerEvent>(ExceptionEnd(graph.worker_id, produced.exception_type, produced.message));
	} else if (partition.Refused(bucket, error) || !flushed) {
		if (!error.empty()) {
			// the rows of a bucket cannot reach its worker: this stage failed
			produced =
			    FailedOutcome(EnumUtil::ToString(ExceptionType::IO),
			                  StringUtil::Format("skein: the rows of bucket %llu of exchange %llu of graph %s cannot "
			                                     "be sent to worker %s: %s",
			                                     bucket, graph.stages[stage].outputs[0], graph.graph_id,
			                                     BucketOwner(graph.stages[stage].outputs[0], bucket).worker_id, error));
			end = make_uniq<WorkerEvent>(ExceptionEnd(graph.worker_id, produced.exception_type, produced.message));
		} else {
			// No bucket has a reader left (each has what it needs, or failed and says so itself), or the stage was
			// stopped: nobody is there to read this end, and what the stage produced is not all of it.
			end = make_uniq<WorkerEvent>(
			    ExceptionEnd(graph.worker_id, INTERRUPT_TYPE,
			                 CANCELLED_MESSAGE + ": the workers that finish its buckets stopped reading"));
		}
	} else {
		end = make_uniq<WorkerEvent>();
		end->node_id = graph.worker_id;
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
	const auto count = graph.stages.size();
	const auto last = count - 1;
	{
		lock_guard<mutex> guard(lock);
		if (ran) {
			result.outcome = FailedOutcome(EnumUtil::ToString(ExceptionType::INVALID_INPUT),
			                               "skein: the exchange of worker " + graph.worker_id + " ran already");
			return result;
		}
		ran = true;
	}
	// (never a vector of bool: the threads of the stages each write their own)
	vector<SubplanOutcome> outcomes(count);
	vector<shared_ptr<ExchangeOutput>> partitions(count);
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
			                                           graph.worker_id, count, connections.size()));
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
	// (a stage the initiator does not release, the message lost, starts without its filters at some point)
	const auto release_by = std::chrono::steady_clock::now() + std::chrono::milliseconds(2 * graph.filter_wait_ms);
	auto run_stage = [&](idx_t s) {
		auto &stage = graph.stages[s];
		auto &outcome = outcomes[s];
		unique_ptr<TableFilterSet> released_filters;
		if (outcome.ok && Runs(s) && !stage.start_after.empty() && !AwaitRelease(s, release_by, released_filters)) {
			outcome = Interrupted();
		}
		if (outcome.ok && Runs(s)) {
			map<idx_t, shared_ptr<ExchangeInput>> stage_inputs;
			for (auto input : stage.inputs) {
				stage_inputs[input] = inputs.find(input)->second;
			}
			auto consumer = s == last ? rows : shared_ptr<ChunkConsumer>(partitions[s]);
			// (the initiator merges what the last stage of each worker returns by the order of its exchange)
			const bool ordered = !graph.exchanges[s].order.empty();
			auto plan = stage.plan;
			if (released_filters && released_filters->HasFilters()) {
				// (an optimization: the stage runs as it was planned when they cannot be added)
				try {
					auto &context = *connections[s]->context;
					auto table_index = graph.filters[stage.start_after[0]].scan_table_index;
					context.RunFunctionInTransaction(
					    [&]() { plan = AddScanFilters(context, stage.plan, table_index, *released_filters); });
				} catch (std::exception &) {
					plan = stage.plan;
				}
			}
			outcome = RunSubplan(*connections[s], graph.worker_id, session, plan, stage.output_types, stage_source_now,
			                     secrets, std::move(consumer), std::move(stage_inputs), ordered, graph.join_filters);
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
		const bool built = outcome.ok && Runs(s) && partitions[s];
		if (built) {
			HoldBuild(s);
		}
		if (partitions[s]) {
			EndProduction(s, *partitions[s], outcome);
		}
		if (built && outcome.ok) {
			ReportFilters(s);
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
		counters->AddStageThreads(1);
		try {
			threads.emplace_back(run_stage, s);
		} catch (std::exception &ex) {
			counters->AddStageThreads(-1);
			ErrorData error(ex);
			outcomes[s] = FailedOutcome(EnumUtil::ToString(error.Type()), error.RawMessage());
			if (partitions[s]) {
				partitions[s]->Stop();
			}
			run_stage(s);
		}
	}
	// A worker without a task: the readers of the stages it does not run get its end of them all the same
	for (idx_t s = 0; s < last; s++) {
		if (!Runs(s)) {
			run_stage(s);
		}
	}
	run_stage(last);
	for (auto &thread : threads) {
		thread.join();
	}
	counters->AddStageThreads(-NumericCast<int64_t>(threads.size()));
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
		for (auto input : graph.stages[s].inputs) {
			auto entry = inputs.find(input);
			stage.rows_in += entry == inputs.end() ? 0 : entry->second->RowsIn();
		}
	}
	return result;
}

} // namespace skein
