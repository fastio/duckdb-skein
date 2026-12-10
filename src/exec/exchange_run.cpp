// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/exec/exchange.hpp"
#include "skein/errors.hpp"
#include "skein/exec/exec_helpers.hpp"
#include "skein/exec/filter_collector.hpp"
#include "skein/exec/late_filter.hpp"
#include "skein/exec/ordered_merge.hpp"
#include "skein/exec/statement_memory.hpp"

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
#include "skein/settings.hpp"

#include <algorithm>
#include <condition_variable>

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
const string IO_TYPE = EnumUtil::ToString(ExceptionType::IO);
//! The registered default of DuckDB's dynamic_or_filter_threshold, for a session that has it NULL
constexpr idx_t DEFAULT_MAX_IN_VALUES = 50;
//! How much longer than the initiator a stage waits for its runtime filters before it starts without them: the
//! initiator releases it once its own wait (StageGraph::filter_wait_ms) is over, so only a lost release gets here
constexpr idx_t RELEASE_WAIT_FACTOR = 2;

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

#ifdef SKEIN_TESTING
//! A UBIGINT setting the initiator's session sent: false, and `value` untouched, when it did not or it is NULL
bool SessionUBigInt(const SessionSnapshot &session, const string &name, idx_t &value) {
	auto entry = session.settings.find(name);
	if (entry == session.settings.end() || entry->second.IsNull()) {
		return false;
	}
	value = UBigIntValue::Get(entry->second.DefaultCastAs(LogicalType::UBIGINT));
	return true;
}
#endif

SubplanOutcome Interrupted() {
	return FailedOutcome(INTERRUPT_TYPE, "Interrupted!");
}

bool IsInterrupt(const SubplanOutcome &outcome) {
	return outcome.exception_type == INTERRUPT_TYPE;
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
			// Errors name the worker the producer ran on, not the task it sends as: also the one the exchange scan
			// raises for a chunk of the wrong columns, which is why a DATA event is renamed too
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
				closed = true;
				return poll;
			}
			switch (event.kind) {
			case WorkerEventKind::DATA: {
				// (the stage fails: the rows would be thrown away with it; looked at without the lock, per chunk)
				if (holds) {
					continue;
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
						holds = true;
					}
					continue;
				}
				result = std::move(event);
				return StreamPoll::EVENT;
			}
		}
	}

	atomic<idx_t> rows_in {0};
	//! It returned the end of the stream
	atomic<bool> closed {false};

private:
	shared_ptr<ReceiveQueue> queue;
	//! The worker of each sender
	unordered_map<string, string> names;
	mutex lock;
	//! An interruption a producer ended with, passed on when nothing better comes
	unique_ptr<WorkerEvent> held;
	//! Whether `held` was set, for the reader of a DATA event to see without the lock (it is never reset before
	//! the stream ends)
	atomic<bool> holds {false};
};

//! The receiver of the one task of a SINGLE stage that reads an ordered GATHER: the rows of the producing tasks,
//! each of which sends its own in order, merged by their sort key, which the stream drops. Read by one thread at
//! a time. The queue hands out the rows sender by sender (ReceiveOrder::PER_SENDER).
class MergedReceiverStream : public WorkerStream {
public:
	MergedReceiverStream(shared_ptr<ReceiveQueue> queue_p, const vector<string> &workers, idx_t key_column)
	    : queue(std::move(queue_p)) {
		vector<string> senders;
		for (idx_t t = 0; t < workers.size(); t++) {
			senders.push_back(ExchangeSenderId(t));
			names[senders.back()] = workers[t];
		}
		merge = make_uniq<OrderedMerge>(std::move(senders), key_column, 0, 0);
		merge->OnTaken([this](const string &, const DataChunk &chunk) { rows_in += chunk.size(); });
	}

	StreamPoll TryNext(WorkerEvent &result, std::function<void()> on_ready) override {
		while (true) {
			WorkerEvent event;
			auto poll = merge->Next(*queue, event, on_ready);
			if (poll == StreamPoll::PENDING) {
				return poll;
			}
			if (poll == StreamPoll::CLOSED) {
				if (held) {
					result = std::move(*held);
					held.reset();
					return StreamPoll::EVENT;
				}
				closed = true;
				return poll;
			}
			if (event.kind == WorkerEventKind::DATA) {
				result = std::move(event);
				return StreamPoll::EVENT;
			}
			// (an error names the worker the producer ran on, not the task it sends as)
			auto name = names.find(event.node_id);
			if (name != names.end()) {
				event.node_id = name->second;
			}
			if (event.exception_type == INTERRUPT_TYPE && name != names.end()) {
				// A producer that was interrupted: the error that caused it, should another producer end with
				// one, comes first. The rows of the others are of no use without this one's.
				if (!held) {
					held = make_uniq<WorkerEvent>(std::move(event));
				}
				merge->Discard();
				continue;
			}
			result = std::move(event);
			return StreamPoll::EVENT;
		}
	}

	atomic<idx_t> rows_in {0};
	//! It returned the end of the stream
	atomic<bool> closed {false};

private:
	shared_ptr<ReceiveQueue> queue;
	unique_ptr<OrderedMerge> merge;
	//! The worker of each sender
	unordered_map<string, string> names;
	//! An interruption a producer ended with, passed on when nothing better comes
	unique_ptr<WorkerEvent> held;
};

template <class STREAM>
class ReceiverInputOf : public ExchangeInput {
public:
	ReceiverInputOf(shared_ptr<ReceiverRegistry> receivers_p, ReceiverKey key_p, shared_ptr<STREAM> stream_p)
	    : receivers(std::move(receivers_p)), key(std::move(key_p)), stream(std::move(stream_p)) {
	}

	WorkerStream &Start(ClientContext &) override {
		if (started.exchange(true)) {
			throw InvalidInputException("skein: the exchange input of %s was started twice", key.receiver_id);
		}
		return *stream;
	}

	void Cancel() override {
		// a reader that is still at it fails, instead of ending as if every producer had ended
		receivers->Close(key, EXCHANGE_CANCELLED_MESSAGE);
	}

	idx_t RowsIn() const override {
		return stream->rows_in;
	}

	bool ReadToEnd() const override {
		return stream->closed;
	}

private:
	shared_ptr<ReceiverRegistry> receivers;
	const ReceiverKey key;
	shared_ptr<STREAM> stream;
	atomic<bool> started {false};
};

} // namespace

shared_ptr<ExchangeInput> MakeReceiverInput(shared_ptr<ReceiverRegistry> receivers, ReceiverKey key,
                                            shared_ptr<ReceiveQueue> queue, vector<string> workers) {
	return make_shared_ptr<ReceiverInputOf<ReceiverStream>>(std::move(receivers), std::move(key),
	                                                        make_shared_ptr<ReceiverStream>(std::move(queue), workers));
}

shared_ptr<ExchangeInput> MakeMergedReceiverInput(shared_ptr<ReceiverRegistry> receivers, ReceiverKey key,
                                                  shared_ptr<ReceiveQueue> queue, vector<string> workers,
                                                  idx_t key_column) {
	return make_shared_ptr<ReceiverInputOf<MergedReceiverStream>>(
	    std::move(receivers), std::move(key),
	    make_shared_ptr<MergedReceiverStream>(std::move(queue), workers, key_column));
}

//===--------------------------------------------------------------------===//
// ExchangeRun
//===--------------------------------------------------------------------===//
//! Whether the end of every bucket of a stage was delivered; shared with the sinks' callbacks, which may run after
//! the run is gone
struct ExchangeRun::Delivery {
	mutex lock;
	bool delivered = false;
	bool released = false;
};

ExchangeRun::ExchangeRun(DatabaseInstance &db, StageGraph graph_p, const SessionSnapshot &session,
                         shared_ptr<ReceiverRegistry> receivers_p, shared_ptr<ServerCounters> counters_p)
    : database(db.shared_from_this()), graph(std::move(graph_p)), receivers(std::move(receivers_p)),
      counters(std::move(counters_p)), compression(WireCompression::NONE) {
	CheckStageGraph(graph);
	while (graph.nodes[task].worker_id != graph.worker_id) {
		task++;
	}
	ReadSettings(db, session);
	if (!receivers) {
		receivers = ReceiverRegistry::Get(db);
	}
	if (!counters) {
		auto server = SkeinServer::Get(db);
		counters = server ? server->counters : make_shared_ptr<ServerCounters>();
	}
	InitStageStates();
	statement_id = StatementMemoryKey(session.statement_id, graph.worker_id);
	if (!statement_id.empty()) {
		memory = StatementMemory::Get(db);
		sample_ms = StatementMemory::SAMPLE_MS;
#ifdef SKEIN_TESTING
		SessionUBigInt(session, "skein_test_memory_sample_ms", sample_ms);
#endif
	}
	registry = ExchangeRegistry::Get(db);
	registry->Register(graph.graph_id, graph.worker_id);
	if (graph.task < 0) {
		return;
	}
	try {
		RegisterReceivers();
	} catch (...) {
		CloseReceivers();
		registry->Unregister(graph.graph_id, graph.worker_id);
		throw;
	}
}

void ExchangeRun::ReadSettings(DatabaseInstance &db, const SessionSnapshot &session) {
	limit_bytes = ExchangeSetting(db, session, "skein_exchange_buffer_bytes");
	multicast_memory_bytes = ExchangeSetting(db, session, "skein_multicast_memory_bytes");
	// (the total is over everything the worker buffers to send: the buckets of every exchange a stage reads)
	idx_t bucket_count = 0;
	for (auto &exchange : graph.exchanges) {
		if (exchange.consumer != INITIATOR_STAGE) {
			bucket_count += exchange.kind == ExchangeKind::FORWARD ? 1 : graph.stages[exchange.consumer].task_count;
		}
	}
	send_limit_bytes = ExchangeBucketLimit(
	    limit_bytes, ExchangeSetting(db, session, "skein_exchange_total_buffer_bytes"), bucket_count);
	// how rows leave this node is its own choice, as for the rows of a sub-query
	compression = ParseWireCompression(StringSetting(db, "skein_wire_compression", DEFAULT_WIRE_COMPRESSION));
	frame_bytes = UBigIntSetting(db, "skein_wire_max_frame_bytes", DEFAULT_FRAME_BYTES);
	window_bytes = UBigIntSetting(db, "skein_wire_window_bytes", DEFAULT_WINDOW_BYTES);
	if (!graph.filters.empty()) {
		auto threshold = session.settings.find("dynamic_or_filter_threshold");
		Value value;
		if (threshold != session.settings.end()) {
			value = threshold->second;
		} else {
			db.TryGetCurrentSetting(Identifier("dynamic_or_filter_threshold"), value);
		}
		max_in_values =
		    value.IsNull() ? DEFAULT_MAX_IN_VALUES : UBigIntValue::Get(value.DefaultCastAs(LogicalType::UBIGINT));
	}
	release_wait_ms = RELEASE_WAIT_FACTOR * graph.filter_wait_ms;
#ifdef SKEIN_TESTING
	SessionUBigInt(session, "skein_test_build_delay_ms", build_delay_ms);
	idx_t worker_wait = 0;
	if (SessionUBigInt(session, "skein_test_worker_filter_wait_ms", worker_wait) && worker_wait > 0) {
		release_wait_ms = worker_wait;
	}
	auto deliver_throws = session.settings.find("skein_test_deliver_throws");
	if (deliver_throws != session.settings.end() && !deliver_throws->second.IsNull()) {
		auto stage = deliver_throws->second.DefaultTryCastAs(LogicalType::UBIGINT);
		if (stage && !stage->IsNull()) {
			deliver_throws_stage = UBigIntValue::Get(*stage);
		}
	}
#endif
}

void ExchangeRun::InitStageStates() {
	for (idx_t s = 0; s + 1 < graph.stages.size(); s++) {
		deliveries.push_back(make_shared_ptr<Delivery>());
	}
	gates.resize(graph.stages.size());
	halted.assign(graph.stages.size(), false);
	stage_done.assign(graph.stages.size(), false);
	readers_gone.assign(graph.stages.size(), false);
	late_filters.resize(graph.stages.size());
	for (idx_t s = 0; s < graph.stages.size(); s++) {
		auto &start_after = graph.stages[s].start_after;
		auto &topn = graph.stages[s].topn;
		if (!start_after.empty()) {
			late_filters[s] = make_shared_ptr<LateFilterSlot>(graph.filters[start_after[0]].scan_table_index);
		} else if (topn) {
			late_filters[s] = make_shared_ptr<LateFilterSlot>(topn->scan_table_index);
		}
	}
	collectors.resize(graph.exchanges.size());
}

void ExchangeRun::RegisterReceivers() {
	vector<string> workers;
	for (auto &node : graph.nodes) {
		workers.push_back(node.worker_id);
	}
	// a receiver waits for the end of every task of the stage that writes the exchange; the one of a SINGLE stage
	// is on its node only
	for (idx_t s = 0; s < graph.stages.size(); s++) {
		auto &stage = graph.stages[s];
		if (!Runs(s)) {
			continue;
		}
		const auto receiving_task = stage.placement == Placement::SINGLE ? idx_t(0) : NumericCast<idx_t>(graph.task);
		for (auto input : stage.inputs) {
			auto &exchange = graph.exchanges[input];
			ReceiverKey key {graph.graph_id, ExchangeReceiverId(input, receiving_task)};
			// What a task receives of a BROADCAST is all of it: its own share is what the stage keeps.
			string over_limit;
			if (exchange.kind == ExchangeKind::BROADCAST && exchange.max_bytes > 0) {
				over_limit = StringUtil::Format(
				    "skein: the broadcast side of exchange %llu sent more than %llu bytes to task %lld, more than "
				    "a task takes of a side every task reads; the search took the side for smaller (its statistics: "
				    "skein_cascades_stat_hints)",
				    input, exchange.max_bytes, graph.task);
			}
			auto &producer = graph.stages[exchange.producer];
			// (of a FORWARD only the producer's task on this node sends)
			const auto sender_count = exchange.kind == ExchangeKind::FORWARD ? idx_t(1) : producer.task_count;
			// (the rows of an ordered GATHER are taken sender by sender, to be merged)
			const bool merged = !exchange.order.empty();
			auto queue =
			    make_shared_ptr<ReceiveQueue>(sender_count, limit_bytes, over_limit.empty() ? 0 : exchange.max_bytes,
			                                  over_limit, merged ? ReceiveOrder::PER_SENDER : ReceiveOrder::ARRIVAL);
			if (!over_limit.empty() && !stage.start_after.empty()) {
				// (the stage that sends it may be what this one waits for: it has to end meanwhile)
				queue->HoldUpTo(exchange.max_bytes);
			}
			receivers->Register(key, queue);
			queues.push_back(queue);
			// (the one task of a SINGLE stage sends as task 0; the tasks of another, on the first nodes)
			auto senders =
			    producer.placement == Placement::SINGLE
			        ? vector<string> {graph.nodes[producer.node].worker_id}
			        : vector<string>(workers.begin(), workers.begin() + NumericCast<int64_t>(producer.task_count));
			inputs[input] = merged ? MakeMergedReceiverInput(receivers, key, std::move(queue), std::move(senders),
			                                                 exchange.order[0].column)
			                       : MakeReceiverInput(receivers, key, std::move(queue), std::move(senders));
		}
	}
}

ExchangeRun::~ExchangeRun() {
	if (memory && buffered_bytes != 0) {
		memory->AddExtra(statement_id, -buffered_bytes);
	}
	CloseReceivers();
	registry->Unregister(graph.graph_id, graph.worker_id);
}

void ExchangeRun::ReportBuffered(const vector<shared_ptr<ExchangeOutput>> &held_by) {
	if (!memory) {
		return;
	}
	lock_guard<mutex> guard(buffered_lock);
	const auto now = std::chrono::steady_clock::now();
	if (sample_ms > 0 && now - buffered_at < std::chrono::milliseconds(sample_ms)) {
		return;
	}
	buffered_at = now;
	idx_t bytes = 0;
	for (auto &queue : queues) {
		bytes += queue->QueuedBytes();
	}
	for (auto &output : held_by) {
		if (output) {
			bytes += output->HeldBytes();
		}
	}
	const auto now_bytes = NumericCast<int64_t>(bytes);
	memory->AddExtra(statement_id, now_bytes - buffered_bytes);
	buffered_bytes = now_bytes;
}

bool ExchangeRun::Runs(idx_t stage) const {
	return RunsStage(graph, stage, task);
}

void ExchangeRun::TakeConnections(ConnectionPool &pool, vector<unique_ptr<Connection>> &connections) {
	const auto count = graph.stages.size();
	connections.resize(count);
	connect_us.assign(count, 0);
	for (idx_t s = 0; s < count; s++) {
		if (!Runs(s)) {
			continue;
		}
		auto taken = std::chrono::steady_clock::now();
		connections[s] = pool.Take();
		connect_us[s] = NumericCast<idx_t>(
		    std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - taken).count());
	}
}

bool ExchangeRun::Writes(idx_t stage, idx_t exchange) const {
	auto &outputs = graph.stages[stage].outputs;
	return std::find(outputs.begin(), outputs.end(), exchange) != outputs.end();
}

const ExchangeProducer &ExchangeRun::BucketOwner(idx_t exchange, idx_t bucket) const {
	if (graph.exchanges[exchange].kind == ExchangeKind::FORWARD) {
		return graph.nodes[task];
	}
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
	// (the workers that have no task of a stage send nothing of it, not even an end)
	if (spec.placement == Placement::SINGLE ? !Runs(stage) : task >= spec.task_count) {
		return nullptr;
	}
	if (spec.outputs.size() == 1) {
		return Collect(MakeRoute(stage, spec.outputs[0]), spec.outputs);
	}
	vector<shared_ptr<ExchangeOutput>> routes;
	for (auto output : spec.outputs) {
		routes.push_back(MakeRoute(stage, output));
	}
	auto db = database.lock();
	if (!db) {
		throw IOException("skein: the database of worker %s is closing", graph.worker_id);
	}
	// Every route gets the same rows, the stage's own: one collector outside the routes sees each chunk once the
	// output took it, also one a route holds back for a slow reader, so that what it collected is all of them once
	// the stage has produced its rows, before what was held back is delivered.
	return Collect(make_shared_ptr<MultiCastOutput>(*db, std::move(routes), multicast_memory_bytes), spec.outputs);
}

shared_ptr<ExchangeOutput> ExchangeRun::Collect(shared_ptr<ExchangeOutput> output, const vector<idx_t> &exchanges) {
	vector<RuntimeFilterSpec> fed;
	for (auto &filter : graph.filters) {
		if (std::find(exchanges.begin(), exchanges.end(), filter.exchange) != exchanges.end()) {
			fed.push_back(filter);
		}
	}
	if (fed.empty()) {
		return output;
	}
	auto collector = make_shared_ptr<FilterCollector>(std::move(output), std::move(fed), max_in_values);
	for (auto exchange : exchanges) {
		collectors[exchange] = collector;
	}
	return std::move(collector);
}

shared_ptr<ExchangeOutput> ExchangeRun::MakeRoute(idx_t stage, idx_t output) {
	auto &spec = graph.stages[stage];
	auto &exchange = graph.exchanges[output];
	const bool broadcast = exchange.kind == ExchangeKind::BROADCAST;
	const bool forward = exchange.kind == ExchangeKind::FORWARD;
	const auto sender = ExchangeSenderId(spec.placement == Placement::SINGLE ? 0 : task);
	vector<shared_ptr<BucketSink>> sinks;
	// (a FORWARD has one bucket here: that of the consumer's task on this node)
	const idx_t first = forward ? task : 0;
	const idx_t end = forward ? task + 1 : graph.stages[exchange.consumer].task_count;
	for (idx_t b = first; b < end; b++) {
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
	if (broadcast) {
		return make_shared_ptr<BroadcastConsumer>(std::move(sinks), compression, frame_bytes, counters);
	}
	return make_shared_ptr<PartitionConsumer>(exchange.keys, std::move(sinks),
	                                          exchange.kind == ExchangeKind::ROUND_ROBIN, exchange.by_bucket);
}

//! What the stage tasks of a run share; outlives the run when the last of them lets go of it after the run ended
struct ExchangeRun::Execution {
	vector<unique_ptr<Connection>> *connections = nullptr;
	SessionSnapshot session;
	shared_ptr<TaskSource> stage_source;
	shared_ptr<SecretSource> secrets;
	shared_ptr<ChunkConsumer> rows;
	//! Per stage; each written by its own task only
	vector<SubplanOutcome> outcomes;
	vector<shared_ptr<ExchangeOutput>> partitions;
	//! A stage the initiator does not release, the message lost, starts without its filters then
	std::chrono::steady_clock::time_point release_by;
	atomic<idx_t> remaining {0};
	RunDone done;
};

//! One stage of a run on this worker: waits to be released, runs its sub-plan, tells the initiator what its rows
//! give the runtime filters once they all went out or were held back for later, then delivers what is left of them
//! and the end of every bucket
class ExchangeRun::StageTask : public DrivenTask {
public:
	StageTask(ExchangeRun &run_p, shared_ptr<Execution> execution_p, idx_t stage_p)
	    : run(run_p), execution(std::move(execution_p)), stage(stage_p), runs(run_p.Runs(stage_p)) {
	}

	Progress Step() override;
	Progress StepThrew(const ErrorData &error) override;

	DrivenTaskWaker waker;

private:
	//! (HOLD: testing, held back for ExchangeRun::build_delay_ms)
	enum class Phase : uint8_t {
		GATE,
		START,
		RUNNING,
		ENDED,
#ifdef SKEIN_TESTING
		HOLD,
#endif
		FLUSH,
		DELIVER,
		REPORT,
		COMPLETE
	};

	//! Step without the exceptions, which Step turns into Failed
	Progress StepPhases();
	//! The phases of StepPhases. One that returns true (or that has no result) has set how the task goes on in
	//! `progress`; one that returns false has moved on to the next phase, which is stepped at once.
	bool StepGate(Progress &progress);
	void StepStart();
	bool StepRunning(Progress &progress);
	void StepEnded();
#ifdef SKEIN_TESTING
	bool StepHold(Progress &progress);
#endif
	bool StepFlush(Progress &progress);
	bool StepDeliver(Progress &progress);
	//! Ends the task: the step returns DONE
	void StepReport();
	const StageSpec &Spec() const {
		return run.graph.stages[stage];
	}
	SubplanOutcome &Outcome() {
		return execution->outcomes[stage];
	}
	//! A phase threw `error`: the stage fails with it, and goes on to where it can end from
	void Failed(const ErrorData &error);
	void StartPlan();
	//! The bound of its top-n, when it has one that filters its scan, goes to the initiator once it got tighter,
	//! at most every TOPN_REPORT_MS
	void ReportTopN();
	//! (nothing tells the task the bound changed: a running stage with one is polled that often)
	static constexpr int64_t TOPN_REPORT_MS = 5;

	//! Touched until the last stage task completes the run, never after
	ExchangeRun &run;
	shared_ptr<Execution> execution;
	const idx_t stage;
	//! Whether this worker runs the stage (ExchangeRun::Runs)
	const bool runs;
	Phase phase = Phase::GATE;
	unique_ptr<TableFilterSet> released_filters;
	unique_ptr<SubplanRun> subplan;
	bool built = false;
	//! It told the initiator what its rows give the runtime filters: once it produced them all, or in REPORT
	bool reported = false;
	idx_t report_failures = 0;
#ifdef SKEIN_TESTING
	//! Testing: it threw in DELIVER already (ExchangeRun::deliver_throws_stage)
	bool threw_on_purpose = false;
	//! Testing: until when it is held back in HOLD (ExchangeRun::build_delay_ms)
	std::chrono::steady_clock::time_point hold_until;
#endif
	//! The bound of its top-n it reported last, and when
	Value topn_reported;
	std::chrono::steady_clock::time_point topn_reported_at;
};

void ExchangeRun::StageTask::ReportTopN() {
	if (!subplan || !subplan->topn_bound || !run.topn_reporter) {
		return;
	}
	Value bound;
	if (!TopNBound(*subplan->topn_bound, bound) ||
	    (!topn_reported.IsNull() && Value::NotDistinctFrom(bound, topn_reported))) {
		return;
	}
	auto now = std::chrono::steady_clock::now();
	if (!topn_reported.IsNull() && now - topn_reported_at < std::chrono::milliseconds(TOPN_REPORT_MS)) {
		return;
	}
	topn_reported = bound;
	topn_reported_at = now;
	run.topn_reporter(stage, bound);
}

void ExchangeRun::StageTask::StartPlan() {
	auto &graph = run.graph;
	auto &spec = graph.stages[stage];
	const auto last = graph.stages.size() - 1;
	map<idx_t, shared_ptr<ExchangeInput>> stage_inputs;
	for (auto input : spec.inputs) {
		stage_inputs[input] = run.inputs.find(input)->second;
	}
	auto consumer = stage == last ? execution->rows : shared_ptr<ChunkConsumer>(execution->partitions[stage]);
	// (the initiator merges what the last stage of each worker returns by the order of its exchange)
	bool ordered = false;
	for (auto output : spec.outputs) {
		ordered = ordered || !graph.exchanges[output].order.empty();
	}
	auto &connection = *(*execution->connections)[stage];
	// (the filters it was let run with go into the plan StartSubplan reads, which runs as planned when they cannot)
	idx_t filters_table_index = 0;
	if (released_filters && released_filters->HasFilters()) {
		filters_table_index = graph.filters[spec.start_after[0]].scan_table_index;
	}
	auto wake = waker;
	subplan = StartSubplan(
	    connection, graph.worker_id, execution->session, spec.plan, spec.output_types, execution->stage_source,
	    execution->secrets, std::move(consumer), std::move(stage_inputs), ordered, graph.join_filters,
	    run.late_filters[stage], StagesRunBy(graph, graph.task), spec.topn ? &*spec.topn : nullptr,
	    [wake]() { wake.Wake(); }, released_filters.get(), filters_table_index);
	released_filters.reset();
}

DrivenTask::Progress ExchangeRun::StageTask::Step() {
	try {
		return StepPhases();
	} catch (std::exception &ex) {
		Failed(ErrorData(ex));
		return Progress::BUSY;
	}
}

DrivenTask::Progress ExchangeRun::StageTask::StepThrew(const ErrorData &error) {
	Failed(error);
	return Progress::BUSY;
}

void ExchangeRun::StageTask::Failed(const ErrorData &error) {
	auto &outcome = execution->outcomes[stage];
	if (outcome.ok) {
		auto idle = outcome.scan_idle_us;
		outcome = FailedOutcome(EnumUtil::ToString(error.Type()), error.RawMessage());
		outcome.scan_idle_us = idle;
	}
	switch (phase) {
	case Phase::GATE:
	case Phase::START:
	case Phase::RUNNING:
		subplan.reset();
		{
			lock_guard<mutex> guard(run.lock);
			run.stage_returned[stage] = true;
		}
		// (its readers learn of the failure from the end of their buckets)
		phase = Phase::ENDED;
		break;
	case Phase::ENDED:
#ifdef SKEIN_TESTING
	case Phase::HOLD:
#endif
		phase = Phase::FLUSH;
		break;
	case Phase::FLUSH:
	case Phase::DELIVER: {
		// The ends of the buckets may not go out: the readers stop now, and fail with this stage's error
		auto &partition = execution->partitions[stage];
		if (partition) {
			try {
				partition->Stop();
			} catch (std::exception &stop_error) {
				// (the readers are told by StopOthers all the same; the stage fails with `error` already, so this one
				// is not thrown in its place)
				auto &connection = (*execution->connections)[stage];
				LogSwallowed(connection ? connection->context->db.get() : nullptr,
				             "stopping the output of a failed stage", stop_error);
			}
		}
		phase = Phase::REPORT;
		break;
	}
	case Phase::REPORT:
		// What threw is left out the next time: the filters the stage would have reported, then telling the
		// readers on the other workers (their buckets end without this worker's end all the same)
		report_failures++;
		built = false;
		break;
	case Phase::COMPLETE:
		break;
	}
}

DrivenTask::Progress ExchangeRun::StageTask::StepPhases() {
	// Each phase either moves on to the next one, which is stepped at once, or says how the task goes on
	auto progress = Progress::BUSY;
	while (true) {
		bool yield = false;
		switch (phase) {
		case Phase::GATE:
			yield = StepGate(progress);
			break;
		case Phase::START:
			StepStart();
			break;
		case Phase::RUNNING:
			yield = StepRunning(progress);
			break;
		case Phase::ENDED:
			StepEnded();
			break;
#ifdef SKEIN_TESTING
		case Phase::HOLD:
			yield = StepHold(progress);
			break;
#endif
		case Phase::FLUSH:
			yield = StepFlush(progress);
			break;
		case Phase::DELIVER:
			yield = StepDeliver(progress);
			break;
		case Phase::REPORT:
			StepReport();
			return Progress::DONE;
		case Phase::COMPLETE:
			return Progress::DONE;
		}
		if (yield) {
			return progress;
		}
	}
}

bool ExchangeRun::StageTask::StepGate(Progress &progress) {
	auto &outcome = Outcome();
	if (outcome.ok && runs && !Spec().start_after.empty() && !run.Halted(stage)) {
		auto gated = run.TryRelease(stage, execution->release_by, released_filters);
		if (gated == Gated::WAITING) {
			// (Release, Stop and what stops the run wake it; otherwise it starts without its filters then)
			progress = WaitUntil(execution->release_by);
			return true;
		}
		if (gated == Gated::STOPPED) {
			outcome = Interrupted();
		}
	}
	phase = Phase::START;
	return false;
}

void ExchangeRun::StageTask::StepStart() {
	if (!Outcome().ok || !runs || run.Halted(stage)) {
		phase = Phase::ENDED;
		return;
	}
	StartPlan();
	phase = Phase::RUNNING;
}

bool ExchangeRun::StageTask::StepRunning(Progress &progress) {
	auto &outcome = Outcome();
	run.ReportBuffered(execution->partitions);
	ReportTopN();
	SubplanOutcome ended;
	auto poll = PollSubplan(*subplan, ended);
	if (poll == SubplanPoll::RUNNING) {
		// Its end wakes it, as do Stop and what stops the run (they interrupt it); what goes on meanwhile without
		// an event (a failure of a task, the memory it holds, the bound of its top-n) is looked at by then
		auto poll_by = subplan->PollBy();
		if (subplan->topn_bound && run.topn_reporter) {
			poll_by = MinValue(poll_by, std::chrono::steady_clock::now() + std::chrono::milliseconds(TOPN_REPORT_MS));
		}
		progress = WaitUntil(poll_by);
		return true;
	}
	if (poll == SubplanPoll::IDLE) {
		progress = Progress::POLL;
		return true;
	}
	if (poll == SubplanPoll::PROGRESSED) {
		progress = Progress::BUSY;
		return true;
	}
	subplan.reset();
	outcome = std::move(ended);
	lock_guard<mutex> guard(run.lock);
	run.stage_returned[stage] = true;
	if (run.halted[stage]) {
		// Nobody needs its rows any more: whatever the interrupt made of its end is no failure
		outcome.ok = true;
		outcome.exception_type.clear();
		outcome.message.clear();
	} else if (!outcome.ok && run.stage_stopped[stage] && !IsInterrupt(outcome)) {
		// Stopped before it was through: its interrupt can come back as the error of the statement it
		// was in, and what stopped it is the cause either way.
		auto idle = outcome.scan_idle_us;
		outcome = Interrupted();
		outcome.scan_idle_us = idle;
	}
	phase = Phase::ENDED;
	return false;
}

void ExchangeRun::StageTask::StepEnded() {
	auto &spec = Spec();
	auto &outcome = Outcome();
	const bool halted = run.Halted(stage);
	if (halted && execution->partitions[stage]) {
		// (its buckets end interrupted: what it produced is not all of it)
		execution->partitions[stage]->Stop();
	}
	if (!spec.inputs.empty()) {
		// The stages it reads do not wait for it, on any worker: one that failed stops them at once.
		if (!outcome.ok) {
			run.StopOthers(stage, outcome);
		} else if (runs && !halted) {
			run.ReportStageEnd(stage);
		}
		// (their producers have all ended unless the stage stopped early: those still sending stop now)
		run.CloseReceivers(spec.inputs);
	}
	// (a stage that was stopped has not collected all its rows: its filters would drop rows they must keep)
	built = outcome.ok && runs && execution->partitions[stage] && !halted;
	phase = Phase::FLUSH;
#ifdef SKEIN_TESTING
	if (built && run.HoldsBuild(stage)) {
		hold_until = std::chrono::steady_clock::now() + std::chrono::milliseconds(run.build_delay_ms);
		phase = Phase::HOLD;
	}
#endif
}

#ifdef SKEIN_TESTING
bool ExchangeRun::StageTask::StepHold(Progress &progress) {
	if (std::chrono::steady_clock::now() < hold_until && !run.Stopping() && !run.Halted(stage)) {
		// (what stops the run or the stage wakes it before then)
		progress = WaitUntil(hold_until);
		return true;
	}
	phase = Phase::FLUSH;
	return false;
}
#endif

bool ExchangeRun::StageTask::StepFlush(Progress &progress) {
	auto &outcome = Outcome();
	auto &partition = execution->partitions[stage];
	if (!partition) {
		phase = Phase::REPORT;
		return false;
	}
	bool flushed = false;
	if (outcome.ok) {
		auto sent = partition->TryFlush(waker.Interrupt());
		if (sent == ChunkOffer::BLOCKED) {
			progress = Progress::WAITING;
			return true;
		}
		flushed = sent == ChunkOffer::ACCEPTED;
	}
	// Every row was taken: the filters are whole now (FilterCollector), and a stage that waits for them
	// starts before what the output held back for slow readers is delivered, which one of those readers
	// may wait for in turn
	if (flushed && built && !reported) {
		reported = true;
		run.ReportFilters(stage, *(*execution->connections)[stage]->context);
	}
	auto delivery = run.deliveries[stage];
	auto wake = waker;
	phase = Phase::DELIVER;
	run.EndProduction(stage, *partition, outcome, flushed, [delivery, wake]() {
		{
			lock_guard<mutex> guard(delivery->lock);
			delivery->delivered = true;
		}
		wake.Wake();
	});
	return false;
}

bool ExchangeRun::StageTask::StepDeliver(Progress &progress) {
	auto &outcome = Outcome();
	// What the output held back for slow readers goes on before their ends
	auto &partition = *execution->partitions[stage];
#ifdef SKEIN_TESTING
	if (run.deliver_throws_stage.IsValid() && run.deliver_throws_stage.GetIndex() == stage && !threw_on_purpose) {
		threw_on_purpose = true;
		throw IOException("skein: stage %llu failed on purpose while it delivered its rows", stage);
	}
#endif
	if (partition.Deliver(waker.Interrupt()) == ChunkOffer::STOP) {
		idx_t bucket = 0;
		string error;
		if (outcome.ok && partition.Refused(bucket, error) && !error.empty()) {
			outcome = run.SendFailure(stage, partition, bucket, error);
		}
		// (the next call ends what has not ended yet)
		return false;
	}
	// The stage is over for the other workers once they have this worker's end of their bucket
	auto &delivery = *run.deliveries[stage];
	lock_guard<mutex> guard(delivery.lock);
	if (!delivery.delivered && !delivery.released) {
		progress = Progress::WAITING;
		return true;
	}
	phase = Phase::REPORT;
	return false;
}

void ExchangeRun::StageTask::StepReport() {
	auto &outcome = Outcome();
	if (built && outcome.ok && !reported && !run.Halted(stage)) {
		reported = true;
		run.ReportFilters(stage, *(*execution->connections)[stage]->context);
	}
	if (!outcome.ok && report_failures < 2) {
		run.StopOthers(stage, outcome);
	}
	if (runs) {
		run.counters->AddStageThreads(-1);
	}
	{
		lock_guard<mutex> guard(run.lock);
		run.stage_done[stage] = true;
	}
	// (once only, should what follows throw and the step come here again)
	phase = Phase::COMPLETE;
	if (--execution->remaining == 0) {
		run.Complete(*execution);
	}
}

void ExchangeRun::WakeStages() {
	vector<DrivenTaskWaker> waking;
	{
		lock_guard<mutex> guard(lock);
		waking = wakers;
	}
	for (auto &waker : waking) {
		waker.Wake();
	}
}

void ExchangeRun::Cancel() {
	vector<shared_ptr<ExchangeOutput>> stopping;
	{
		lock_guard<mutex> guard(lock);
		if (cancelled) {
			return;
		}
		cancelled = true;
		HaltStages(optional_idx(), ExceptionEnd(graph.worker_id, INTERRUPT_TYPE, EXCHANGE_CANCELLED_MESSAGE), stopping);
	}
	// (every stage ends now: none waits for the ends of its buckets to be delivered)
	StopOutputs(stopping, true);
}

void ExchangeRun::StopOthers(idx_t stage, const SubplanOutcome &outcome) {
	// The stages that read this worker's rows on other workers fail with what failed here. A stage whose rows
	// nobody takes any more stops at its next chunk, one that reads at its next read; one that had not begun its
	// query when it was interrupted ends that way too.
	vector<shared_ptr<ExchangeOutput>> stopping;
	{
		lock_guard<mutex> guard(lock);
		HaltStages(stage, ExceptionEnd(graph.worker_id, outcome.exception_type, outcome.message), stopping);
	}
	StopOutputs(stopping, false);
}

void ExchangeRun::HaltStages(optional_idx spared, WorkerEvent end, vector<shared_ptr<ExchangeOutput>> &stopping) {
	if (!abort_end) {
		abort_end = make_uniq<WorkerEvent>(std::move(end));
	}
	if (stage_source) {
		stage_source->Stop();
	}
	const auto halts = [&](idx_t s) {
		return !spared.IsValid() || s != spared.GetIndex();
	};
	for (idx_t s = 0; s < stage_stopped.size(); s++) {
		stage_stopped[s] = stage_stopped[s] || (halts(s) && !stage_returned[s]);
	}
	for (idx_t s = 0; s < stage_connections.size(); s++) {
		if (halts(s) && stage_connections[s]) {
			stage_connections[s]->Interrupt();
		}
	}
	for (idx_t s = 0; s < outputs.size(); s++) {
		if (halts(s) && outputs[s]) {
			stopping.push_back(outputs[s]);
		}
	}
}

void ExchangeRun::StopOutputs(const vector<shared_ptr<ExchangeOutput>> &stopping, bool release_deliveries) {
	for (auto &output : stopping) {
		output->Stop();
	}
	// producers still sending to this worker learn that it is over
	CloseReceivers();
	if (release_deliveries) {
		for (auto &delivery : deliveries) {
			lock_guard<mutex> guard(delivery->lock);
			delivery->released = true;
		}
	}
	WakeStages();
}

void ExchangeRun::SetFilterReporter(FilterReporter reporter_p) {
	reporter = std::move(reporter_p);
}

void ExchangeRun::SetStageEndReporter(StageEndReporter reporter_p) {
	stage_end_reporter = std::move(reporter_p);
}

void ExchangeRun::SetTopNReporter(TopNReporter reporter_p) {
	topn_reporter = std::move(reporter_p);
}

void ExchangeRun::BoundTopN(idx_t stage, unique_ptr<TableFilterSet> filters) {
	if (!filters || stage >= graph.stages.size() || !graph.stages[stage].topn || !late_filters[stage]) {
		return;
	}
	late_filters[stage]->Bound(*filters);
}

void ExchangeRun::ReportStageEnd(idx_t stage) {
	if (!stage_end_reporter) {
		return;
	}
	auto &spec = graph.stages[stage];
	for (auto input : spec.inputs) {
		auto entry = inputs.find(input);
		if (entry != inputs.end() && !entry->second->ReadToEnd()) {
			stage_end_reporter(stage, spec.placement == Placement::SINGLE ? 0 : task);
			return;
		}
	}
}

bool ExchangeRun::Halted(idx_t stage) {
	lock_guard<mutex> guard(lock);
	return stage < halted.size() && halted[stage];
}

void ExchangeRun::Stop(const vector<idx_t> &stages) {
	vector<shared_ptr<ExchangeOutput>> stopping;
	vector<DrivenTaskWaker> waking;
	vector<idx_t> stopped;
	{
		lock_guard<mutex> guard(lock);
		for (auto stage : stages) {
			if (stage >= halted.size() || halted[stage] || stage_done[stage]) {
				continue;
			}
			halted[stage] = true;
			stopped.push_back(stage);
			if (stage < stage_connections.size() && stage_connections[stage] && !stage_returned[stage]) {
				stage_connections[stage]->Interrupt();
			}
			if (stage < outputs.size() && outputs[stage]) {
				stopping.push_back(outputs[stage]);
			}
			if (stage < wakers.size()) {
				waking.push_back(wakers[stage]);
			}
		}
		bool all = true;
		for (idx_t s = 0; s < halted.size(); s++) {
			all = all && (halted[s] || stage_done[s]);
		}
		if (all && stage_source) {
			stage_source->Stop();
		}
	}
	for (auto &output : stopping) {
		output->Stop();
	}
	for (auto stage : stopped) {
		if (stage < deliveries.size()) {
			lock_guard<mutex> guard(deliveries[stage]->lock);
			deliveries[stage]->released = true;
		}
	}
	for (auto &waker : waking) {
		waker.Wake();
	}
}

void ExchangeRun::Release(idx_t stage, unique_ptr<TableFilterSet> filters) {
	DrivenTaskWaker waker;
	{
		lock_guard<mutex> guard(lock);
		if (stage >= gates.size()) {
			return;
		}
		if (gates[stage].released) {
			// It runs already, released without these: its scan takes them for the splits it opens from now on
			if (filters && late_filters[stage]) {
				late_filters[stage]->Merge(*filters);
			}
			return;
		}
		gates[stage].released = true;
		gates[stage].filters = std::move(filters);
		if (stage < wakers.size()) {
			waker = wakers[stage];
		}
	}
	waker.Wake();
}

ExchangeRun::Gated ExchangeRun::TryRelease(idx_t stage, std::chrono::steady_clock::time_point until,
                                           unique_ptr<TableFilterSet> &filters) {
	lock_guard<mutex> guard(lock);
	if (cancelled || abort_end) {
		return Gated::STOPPED;
	}
	if (!gates[stage].released && std::chrono::steady_clock::now() < until) {
		return Gated::WAITING;
	}
	// (a release that comes after this finds the stage running without it)
	gates[stage].released = true;
	filters = std::move(gates[stage].filters);
	return Gated::RELEASED;
}

bool ExchangeRun::Stopping() {
	lock_guard<mutex> guard(lock);
	return cancelled || abort_end;
}

#ifdef SKEIN_TESTING
bool ExchangeRun::HoldsBuild(idx_t stage) const {
	if (build_delay_ms == 0) {
		return false;
	}
	for (auto &filter : graph.filters) {
		if (Writes(stage, filter.exchange)) {
			return true;
		}
	}
	return false;
}
#endif

void ExchangeRun::ReportFilters(idx_t stage, ClientContext &context) {
	if (!reporter) {
		return;
	}
	auto &spec = graph.stages[stage];
	const idx_t stage_task = spec.placement == Placement::SINGLE ? 0 : task;
	for (auto &filter : graph.filters) {
		if (Writes(stage, filter.exchange)) {
			auto &collector = collectors[filter.exchange];
			// (without values the initiator lets the stage run without this filter)
			string values;
			if (collector) {
				try {
					values = collector->Collected(filter.id);
				} catch (std::exception &ex) {
					RethrowIfFatal(ex);
					LogSwallowed(context, "collecting the values of a runtime filter", ex);
					values.clear();
				}
			}
			reporter(filter.id, stage_task, values);
		}
	}
}

SubplanOutcome ExchangeRun::SendFailure(idx_t stage, ExchangeOutput &partition, idx_t bucket,
                                        const string &error) const {
	auto &outputs = graph.stages[stage].outputs;
	const auto refused = partition.RefusedOutput();
	const auto exchange = outputs[refused < outputs.size() ? refused : 0];
	if (graph.exchanges[exchange].kind == ExchangeKind::FORWARD) {
		// (its one bucket here is that of the consumer's task on this node)
		bucket = task;
	}
	return FailedOutcome(
	    EnumUtil::ToString(ExceptionType::IO),
	    StringUtil::Format("skein: the rows of bucket %llu of exchange %llu of graph %s cannot be sent "
	                       "to worker %s: %s",
	                       bucket, exchange, graph.graph_id, BucketOwner(exchange, bucket).worker_id, error));
}

void ExchangeRun::EndProduction(idx_t stage, ExchangeOutput &partition, SubplanOutcome &produced, bool flushed,
                                std::function<void()> on_done) {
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
			produced = SendFailure(stage, partition, bucket, error);
			end = make_uniq<WorkerEvent>(ExceptionEnd(graph.worker_id, produced.exception_type, produced.message));
		} else {
			// No bucket has a reader left (each has what it needs, or failed and says so itself), or the stage was
			// stopped: nobody is there to read this end, and what the stage produced is not all of it.
			{
				lock_guard<mutex> guard(lock);
				readers_gone[stage] = true;
			}
			end = make_uniq<WorkerEvent>(ExceptionEnd(graph.worker_id, INTERRUPT_TYPE,
			                                          string(EXCHANGE_CANCELLED_MESSAGE) +
			                                              ": the workers that finish its buckets stopped reading"));
		}
	} else {
		end = make_uniq<WorkerEvent>();
		end->node_id = graph.worker_id;
		end->kind = WorkerEventKind::END_OF_STREAM;
	}
	partition.Finish(std::move(*end), std::move(on_done));
}

void ExchangeRun::Start(vector<unique_ptr<Connection>> &connections, const SessionSnapshot &session,
                        shared_ptr<TaskSource> source, shared_ptr<SecretSource> secrets, shared_ptr<ChunkConsumer> rows,
                        RunDone done) {
	ExchangeOutcome result;
	{
		lock_guard<mutex> guard(lock);
		if (ran) {
			result.outcome = FailedOutcome(EnumUtil::ToString(ExceptionType::INVALID_INPUT),
			                               "skein: the exchange of worker " + graph.worker_id + " ran already");
			done(std::move(result));
			return;
		}
		ran = true;
	}
	// Until its stage tasks are submitted, nothing but this call can end the run: a throw before then (an
	// allocation) ends it here, as a cancelled run is, or its done would never be called
	shared_ptr<Execution> execution;
	bool submitted = false;
	try {
		StartStages(connections, session, std::move(source), std::move(secrets), std::move(rows), done, execution,
		            submitted);
	} catch (std::exception &ex) {
		if (submitted) {
			throw;
		}
		// (not thrown on, a fatal error either: done carries it, and a run without its done would never end)
		ErrorData error(ex);
		RunDone finished;
		{
			lock_guard<mutex> guard(lock);
			if (!abort_end) {
				abort_end = make_uniq<WorkerEvent>(
				    ExceptionEnd(graph.worker_id, EnumUtil::ToString(error.Type()), error.RawMessage()));
			}
			CloseReceivers();
			if (execution) {
				for (auto &partition : execution->partitions) {
					if (partition) {
						partition->Finish(CopyEnd(*abort_end), nullptr);
					}
				}
				finished = std::move(execution->done);
			}
			if (!finished) {
				// (it threw before the run took it)
				finished = std::move(done);
			}
		}
		if (finished) {
			ExchangeOutcome failed;
			failed.outcome = FailedOutcome(EnumUtil::ToString(error.Type()), error.RawMessage());
			finished(std::move(failed));
		}
	}
}

void ExchangeRun::StartStages(vector<unique_ptr<Connection>> &connections, const SessionSnapshot &session,
                              shared_ptr<TaskSource> source, shared_ptr<SecretSource> secrets,
                              shared_ptr<ChunkConsumer> rows, RunDone &done, shared_ptr<Execution> &execution,
                              bool &submitted) {
	ExchangeOutcome result;
	const auto count = graph.stages.size();
	const auto last = count - 1;
	execution = make_shared_ptr<Execution>();
	execution->connections = &connections;
	execution->session = session;
	execution->secrets = std::move(secrets);
	execution->rows = std::move(rows);
	execution->done = std::move(done);
	auto &outcomes = execution->outcomes;
	auto &partitions = execution->partitions;
	outcomes.resize(count);
	partitions.resize(count);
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
	shared_ptr<StageDriver> driver;
	string no_driver;
	try {
		auto db = database.lock();
		if (!db) {
			throw IOException("skein: the database of worker %s is closing", graph.worker_id);
		}
		driver = StageDriver::Get(*db);
		driver->Configure(*db);
	} catch (std::exception &ex) {
		no_driver = ErrorData(ex).RawMessage();
	}
	vector<shared_ptr<StageTask>> tasks;
	{
		lock_guard<mutex> guard(lock);
		if (!driver && !abort_end) {
			abort_end = make_uniq<WorkerEvent>(ExceptionEnd(graph.worker_id, IO_TYPE, no_driver));
		}
		if (cancelled || !driver) {
			CloseReceivers();
			for (auto &partition : partitions) {
				if (partition) {
					// the stages that read it on other workers learn that this producer is not coming
					partition->Finish(CopyEnd(*abort_end), nullptr);
				}
			}
			result.outcome = cancelled ? Interrupted() : FailedOutcome(IO_TYPE, no_driver);
			auto finished = std::move(execution->done);
			finished(std::move(result));
			return;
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
		execution->stage_source = stage_source;
		execution->release_by = std::chrono::steady_clock::now() + std::chrono::milliseconds(release_wait_ms);
		execution->remaining = count;
		wakers.clear();
		// A stage does not wait for the stages it reads on this worker: those of every worker push into its
		// receivers at once, these among them. A worker without a task runs no stage but the SOURCE ones; the
		// readers of the others get its end of them all the same.
		for (idx_t s = 0; s < count; s++) {
			auto stage_task = make_shared_ptr<StageTask>(*this, execution, s);
			stage_task->waker = DrivenTaskWaker(driver, stage_task);
			wakers.push_back(stage_task->waker);
			tasks.push_back(std::move(stage_task));
		}
	}
	for (idx_t s = 0; s < count; s++) {
		if (Runs(s)) {
			counters->AddStageThreads(1);
		}
	}
	submitted = true;
	for (auto &stage_task : tasks) {
		driver->Submit(std::move(stage_task));
	}
}

void ExchangeRun::Complete(Execution &execution) {
	const auto count = graph.stages.size();
	auto &outcomes = execution.outcomes;
	auto &partitions = execution.partitions;
	ExchangeOutcome result;
	bool was_cancelled;
	{
		lock_guard<mutex> guard(lock);
		stage_connections.clear();
		stage_returned.clear();
		stage_stopped.clear();
		outputs.clear();
		stage_source.reset();
		wakers.clear();
		was_cancelled = cancelled;
	}
	execution.stage_source.reset();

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
		stage.spill_bytes = (partitions[s] ? partitions[s]->SpillBytes() : 0) + outcomes[s].spill_bytes;
		result.outcome.peak_memory_bytes = MaxValue(result.outcome.peak_memory_bytes, outcomes[s].peak_memory_bytes);
		stage.late_filter_splits = outcomes[s].late_filter_splits;
		stage.topn_filter_splits = outcomes[s].topn_filter_splits;
		stage.ran = Runs(s);
		{
			lock_guard<mutex> guard(lock);
			stage.stopped = stage.ran && outcomes[s].ok && (halted[s] || readers_gone[s]);
		}
		stage.start = outcomes[s].start;
		stage.start.connect_us = s < connect_us.size() ? connect_us[s] : 0;
		for (auto input : graph.stages[s].inputs) {
			auto entry = inputs.find(input);
			stage.rows_in += entry == inputs.end() ? 0 : entry->second->RowsIn();
		}
	}
	{
		lock_guard<mutex> guard(buffered_lock);
		if (memory && buffered_bytes != 0) {
			memory->AddExtra(statement_id, -buffered_bytes);
		}
		buffered_bytes = 0;
	}
	// (nothing of the run is touched from here on: whoever waits for it may let go of it)
	auto done = std::move(execution.done);
	done(std::move(result));
}

#ifdef SKEIN_TESTING
ExchangeOutcome ExchangeRun::Run(vector<unique_ptr<Connection>> &connections, const SessionSnapshot &session,
                                 shared_ptr<TaskSource> source, shared_ptr<SecretSource> secrets,
                                 shared_ptr<ChunkConsumer> rows) {
	struct Waiter {
		mutex lock;
		std::condition_variable changed;
		bool done = false;
		ExchangeOutcome outcome;
	};
	auto waiter = make_shared_ptr<Waiter>();
	Start(connections, session, std::move(source), std::move(secrets), std::move(rows),
	      [waiter](ExchangeOutcome outcome) {
		      {
			      lock_guard<mutex> guard(waiter->lock);
			      waiter->outcome = std::move(outcome);
			      waiter->done = true;
		      }
		      waiter->changed.notify_all();
	      });
	unique_lock<mutex> guard(waiter->lock);
	waiter->changed.wait(guard, [&]() { return waiter->done; });
	return std::move(waiter->outcome);
}
#endif

} // namespace skein
