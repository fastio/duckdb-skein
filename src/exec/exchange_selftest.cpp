// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/exec/exchange.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/vector/unified_vector_format.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/parser/statement/logical_plan_statement.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"

#include "skein/exec/bloom.hpp"
#include "skein/exec/coordinator.hpp"
#include "skein/exec/stage_stops.hpp"
#include "skein/exec/filter_collector.hpp"
#include "skein/exec/ordered_merge.hpp"
#include "skein/exec/remote_exec.hpp"
#include "skein/exec/rpc_worker.hpp"
#include "skein/exec/send_buffer.hpp"
#include "skein/exec/stage_graph.hpp"
#include "skein/exec/worker_stream.hpp"
#include "skein/planner/plan_codec.hpp"
#include "skein/planner/runtime_filter.hpp"
#include "skein/rpc/rpc_server.hpp"
#include "skein/split/file_scan.hpp"
#include "skein/split/split_scan.hpp"

#include <algorithm>
#include <chrono>
#include <thread>

namespace skein {

using namespace duckdb;

namespace {

//! `stage_count` stages run on `nodes`: those before the last scan and write a HASH of their column 0 that the
//! last reads, whose rows go to the initiator
StageGraph SampleGraph(idx_t stage_count, vector<ExchangeProducer> nodes, const string &worker_id, int64_t task) {
	StageGraph graph;
	graph.graph_id = UUID::ToString(UUID::GenerateRandomUUID());
	graph.worker_id = worker_id;
	graph.task = task;
	graph.nodes = std::move(nodes);
	const idx_t last = stage_count - 1;
	for (idx_t s = 0; s < stage_count; s++) {
		StageSpec stage;
		stage.plan = s == last ? "final" : "plan";
		stage.output_types = {LogicalType::BIGINT};
		stage.placement = s == last ? Placement::FIXED : Placement::SOURCE;
		stage.task_count = graph.nodes.size();
		stage.outputs = {s};
		graph.stages.push_back(std::move(stage));
		ExchangeSpec exchange;
		exchange.id = s;
		exchange.producer = s;
		if (s == last) {
			exchange.kind = ExchangeKind::GATHER;
			exchange.consumer = INITIATOR_STAGE;
		} else {
			exchange.kind = ExchangeKind::HASH;
			exchange.consumer = last;
			exchange.keys = {0};
		}
		graph.exchanges.push_back(std::move(exchange));
	}
	for (idx_t s = 0; s < last; s++) {
		graph.stages[last].inputs.push_back(s);
	}
	return graph;
}

void Require(bool condition, const string &what) {
	if (!condition) {
		throw InternalException("exchange selftest: %s", what);
	}
}

//! One column per type; row r of column c is values[c][r]
unique_ptr<DataChunk> MakeChunk(const vector<LogicalType> &types, const vector<vector<Value>> &values) {
	auto chunk = make_uniq<DataChunk>();
	chunk->Initialize(Allocator::DefaultAllocator(), types);
	for (idx_t c = 0; c < types.size(); c++) {
		for (auto &value : values[c]) {
			chunk->data[c].Append(value);
		}
	}
	chunk->CheckCardinality(values.empty() ? 0 : values[0].size());
	return chunk;
}

//! BIGINT keys first..first+count-1 and a VARCHAR column naming them
unique_ptr<DataChunk> MakeKeys(int64_t first, idx_t count) {
	vector<vector<Value>> values(2);
	for (idx_t i = 0; i < count; i++) {
		auto key = first + int64_t(i);
		values[0].push_back(Value::BIGINT(key));
		values[1].push_back(Value("value of key " + std::to_string(key)));
	}
	return MakeChunk({LogicalType::BIGINT, LogicalType::VARCHAR}, values);
}

//! The bucket of each row
vector<idx_t> BucketsOf(DataChunk &chunk, const vector<idx_t> &hash_keys, idx_t bucket_count) {
	Vector hashes(LogicalType::HASH);
	vector<SelectionVector> selections;
	vector<idx_t> counts;
	ExchangeBuckets(chunk, hash_keys, bucket_count, hashes, selections, counts);
	vector<idx_t> result(chunk.size(), DConstants::INVALID_INDEX);
	idx_t total = 0;
	for (idx_t b = 0; b < bucket_count; b++) {
		for (idx_t i = 0; i < counts[b]; i++) {
			auto row = selections[b].get_index(i);
			Require(row < chunk.size() && result[row] == DConstants::INVALID_INDEX, "a row is in two buckets");
			result[row] = b;
		}
		total += counts[b];
	}
	Require(total == chunk.size(), "the buckets do not add up to the rows of the chunk");
	return result;
}

//! A callback that counts its calls and wakes whoever waits for the first one
struct Gate {
	mutex lock;
	std::condition_variable opened;
	idx_t calls = 0;

	std::function<void()> Callback(shared_ptr<Gate> self) {
		return [self]() {
			{
				lock_guard<mutex> guard(self->lock);
				self->calls++;
			}
			self->opened.notify_all();
		};
	}
	idx_t Calls() {
		lock_guard<mutex> guard(lock);
		return calls;
	}
	//! False when the deadline passed first
	bool Wait(std::chrono::steady_clock::time_point deadline) {
		unique_lock<mutex> guard(lock);
		return opened.wait_until(guard, deadline, [this]() { return calls > 0; });
	}
};

//! What an interrupt of a blocked offer signals
struct ProbeSignal : public InterruptDoneSignalState {
	bool Fired() {
		annotated_lock_guard<annotated_mutex> guard(lock);
		return done;
	}
	//! False when the deadline passed first
	bool WaitFired(std::chrono::steady_clock::time_point deadline) {
		while (!Fired()) {
			if (std::chrono::steady_clock::now() >= deadline) {
				return false;
			}
			std::this_thread::sleep_for(std::chrono::microseconds(100));
		}
		return true;
	}
};

//! The next event of `stream`, waiting up to 60 s; PENDING when none came
StreamPoll NextEvent(WorkerStream &stream, WorkerEvent &event) {
	auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
	while (true) {
		auto gate = make_shared_ptr<Gate>();
		auto poll = stream.TryNext(event, gate->Callback(gate));
		if (poll != StreamPoll::PENDING || !gate->Wait(deadline)) {
			return poll;
		}
	}
}

//! The next event of `sender` in `queue`, waiting up to 60 s; PENDING when none came
StreamPoll NextEventOf(ReceiveQueue &queue, const string &sender, WorkerEvent &event) {
	auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
	while (true) {
		auto gate = make_shared_ptr<Gate>();
		auto poll = queue.TryNextOf(sender, event, gate->Callback(gate));
		if (poll != StreamPoll::PENDING || !gate->Wait(deadline)) {
			return poll;
		}
	}
}

//! A chunk of a worker that returns its rows in order: "row <key>", then the key as the column they are merged by
unique_ptr<DataChunk> MakeOrderedRows(const vector<int64_t> &keys) {
	vector<vector<Value>> values(2);
	for (auto key : keys) {
		values[0].push_back(Value("row " + std::to_string(key)));
		values[1].push_back(Value::BIGINT(key));
	}
	return MakeChunk({LogicalType::VARCHAR, LogicalType::BIGINT}, values);
}

//! Reads a gather until it ends: the first column of its rows. False when it did not end in order.
bool DrainMerged(WorkerStream &stream, vector<string> &rows) {
	while (true) {
		WorkerEvent event;
		auto poll = NextEvent(stream, event);
		if (poll == StreamPoll::CLOSED) {
			return true;
		}
		if (poll == StreamPoll::PENDING || event.kind != WorkerEventKind::DATA || event.chunk->ColumnCount() != 1) {
			return false;
		}
		for (idx_t row = 0; row < event.chunk->size(); row++) {
			rows.push_back(event.chunk->GetValue(0, row).ToString());
		}
	}
}

//! Reads `queue` until it ends: its rows and the ends of its senders. False when it did not end.
bool DrainQueue(WorkerStream &queue, idx_t &rows, vector<WorkerEvent> &ends) {
	while (true) {
		WorkerEvent event;
		auto poll = NextEvent(queue, event);
		if (poll == StreamPoll::CLOSED) {
			return true;
		}
		if (poll == StreamPoll::PENDING) {
			return false;
		}
		if (event.kind == WorkerEventKind::DATA) {
			rows += event.chunk->size();
		} else {
			ends.push_back(std::move(event));
		}
	}
}

//! Offers `chunk` until it is taken, waiting while the consumer holds it back; false when the consumer stopped or
//! never resumed
bool OfferUntilTaken(ChunkConsumer &partition, DataChunk &chunk, optional_ptr<ChunkConsumerLocal> local) {
	auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
	while (true) {
		auto signal = make_shared_ptr<ProbeSignal>();
		auto offer = partition.Offer(chunk, InterruptState(weak_ptr<InterruptDoneSignalState>(signal)), local);
		if (offer == ChunkOffer::ACCEPTED) {
			return true;
		}
		if (offer == ChunkOffer::STOP || !signal->WaitFired(deadline)) {
			return false;
		}
	}
}

//! Reads `queue` until it ends: the keys (first column) of its rows. False when it did not end in order.
bool DrainKeys(WorkerStream &queue, vector<int64_t> &keys) {
	while (true) {
		WorkerEvent event;
		auto poll = NextEvent(queue, event);
		if (poll == StreamPoll::CLOSED) {
			return true;
		}
		if (poll == StreamPoll::PENDING || event.kind == WorkerEventKind::EXCEPTION) {
			return false;
		}
		if (event.kind != WorkerEventKind::DATA) {
			continue;
		}
		for (idx_t row = 0; row < event.chunk->size(); row++) {
			keys.push_back(event.chunk->GetValue(0, row).GetValue<int64_t>());
		}
	}
}

//! Distinct BIGINT keys 0..9999 in chunks of a vector
vector<unique_ptr<DataChunk>> TenThousandKeys() {
	vector<unique_ptr<DataChunk>> result;
	for (int64_t first = 0; first < 10000; first += STANDARD_VECTOR_SIZE) {
		result.push_back(MakeKeys(first, MinValue<idx_t>(STANDARD_VECTOR_SIZE, idx_t(10000 - first))));
	}
	return result;
}

WorkerEvent EndEvent(WorkerEventKind kind, const string &message = string()) {
	WorkerEvent end;
	end.node_id = "w1";
	end.kind = kind;
	if (kind == WorkerEventKind::EXCEPTION) {
		end.exception_type = "INVALID_INPUT";
		end.message = message;
	}
	return end;
}

//! Hands out its splits once, all of them
class ListSource : public TaskSource {
public:
	explicit ListSource(vector<SplitDesc> splits_p) : splits(std::move(splits_p)) {
	}

	TaskSourceResult Request(const string &, idx_t) override {
		lock_guard<mutex> guard(lock);
		TaskSourceResult result;
		result.splits = std::move(splits);
		splits.clear();
		result.exhausted = result.splits.empty();
		return result;
	}

private:
	mutex lock;
	vector<SplitDesc> splits;
};

//! Hands out the splits of each scan once, all of them, to whoever asks for that scan
class ScanSource : public TaskSource {
public:
	explicit ScanSource(map<string, vector<SplitDesc>> splits_p) : splits(std::move(splits_p)) {
	}

	TaskSourceResult Request(const string &scan_id, idx_t) override {
		lock_guard<mutex> guard(lock);
		TaskSourceResult result;
		auto entry = splits.find(scan_id);
		if (entry != splits.end()) {
			result.splits = std::move(entry->second);
			splits.erase(entry);
		}
		result.exhausted = result.splits.empty();
		return result;
	}

private:
	mutex lock;
	map<string, vector<SplitDesc>> splits;
};

//! Counts the rows it is offered
class CountingConsumer : public ChunkConsumer {
public:
	ChunkOffer Offer(DataChunk &chunk, const InterruptState &, optional_ptr<ChunkConsumerLocal>) override {
		rows += chunk.size();
		return ChunkOffer::ACCEPTED;
	}

	atomic<idx_t> rows {0};
};

//! Takes one chunk and no more, like the sub-query of a statement whose LIMIT is met
class OneChunkConsumer : public ChunkConsumer {
public:
	ChunkOffer Offer(DataChunk &chunk, const InterruptState &, optional_ptr<ChunkConsumerLocal>) override {
		if (taken.exchange(true)) {
			return ChunkOffer::STOP;
		}
		rows += chunk.size();
		return ChunkOffer::ACCEPTED;
	}

	atomic<bool> taken {false};
	atomic<idx_t> rows {0};
};

//! Holds back whoever offers it rows, for good: its sub-query runs until it is stopped
class HoldingConsumer : public ChunkConsumer {
public:
	ChunkOffer Offer(DataChunk &, const InterruptState &, optional_ptr<ChunkConsumerLocal>) override {
		offered = true;
		return ChunkOffer::BLOCKED;
	}

	atomic<bool> offered {false};
};

//! An inner join of what exchanges `left` and `right` bring, a BIGINT column each, on those columns, scanned as
//! tables 7 and 8
unique_ptr<LogicalComparisonJoin> MakeJoin(idx_t left = 0, idx_t right = 1) {
	const vector<LogicalType> types {LogicalType::BIGINT};
	auto join = make_uniq<LogicalComparisonJoin>(JoinType::INNER);
	join->children.push_back(MakeExchangeScan(left, types, TableIndex(7)));
	join->children.push_back(MakeExchangeScan(right, types, TableIndex(8)));
	join->conditions.emplace_back(
	    make_uniq<BoundColumnRefExpression>(LogicalType::BIGINT, ColumnBinding(TableIndex(7), ProjectionIndex(0))),
	    make_uniq<BoundColumnRefExpression>(LogicalType::BIGINT, ColumnBinding(TableIndex(8), ProjectionIndex(0))),
	    ExpressionType::COMPARE_EQUAL);
	join->ResolveOperatorTypes();
	return join;
}

//! MakeJoin as the plan of a stage that reads two others
string JoinStage(idx_t left = 0, idx_t right = 1) {
	return SerializePlan(*MakeJoin(left, right));
}

//! A Parquet file of `rows` BIGINT values that do not compress, in the directory for temporary files; removed
//! when this goes
struct NoiseFile {
	//! Row i of column i is `value`, an expression of i
	NoiseFile(DatabaseInstance &db, idx_t rows, const string &value = "(hash(i) >> 1)::BIGINT")
	    : fs(FileSystem::GetFileSystem(db)) {
		auto directory = FileSystem::GetEnvVariable("TMPDIR");
		path = fs.JoinPath(directory.empty() ? "/tmp" : directory,
		                   "skein-selftest-" + UUID::ToString(UUID::GenerateRandomUUID()) + ".parquet");
		Connection connection(db);
		auto written = connection.Query("COPY (SELECT " + value + " AS i FROM range(" + std::to_string(rows) +
		                                ") t(i)) TO '" + path + "' (FORMAT parquet)");
		Require(!written->HasError(), "test setup: " + (written->HasError() ? written->GetError() : string()));
	}
	~NoiseFile() {
		fs.TryRemoveFile(path);
	}

	FileSystem &fs;
	string path;
};

//! The scan of `path` as a worker gets it, as its serialized plan, and the splits of the file
string FileStage(DatabaseInstance &db, const string &path, vector<SplitDesc> &splits, const string &scan_id = "scan",
                 idx_t table_index = 1) {
	Connection connection(db);
	auto plan = connection.context->ExtractPlan("SELECT i FROM read_parquet('" + path + "')");
	optional_ptr<LogicalOperator> node = plan.get();
	while (node->type != LogicalOperatorType::LOGICAL_GET) {
		Require(node->children.size() == 1, "test setup: the plan of a scan of one file is not a scan");
		node = node->children[0].get();
	}
	auto &scan = node->Cast<LogicalGet>();
	ScanBinding binding;
	binding.scan_id = scan_id;
	binding.format = ScanFormat::FILES;
	binding.files = MakeFileScanBinding(scan);
	auto iterator = MakeFileSplitIterator(*connection.context, binding.scan_id, MakeFileScanSource(scan), nullptr);
	SplitDesc split;
	while (iterator->Next(split)) {
		splits.push_back(split);
	}
	vector<Identifier> names;
	names.emplace_back("i");
	auto get = make_uniq<LogicalGet>(TableIndex(table_index), BoundTableFunction(GetFileScanFunction()),
	                                 MakeSplitScanBindData(binding), vector<LogicalType> {LogicalType::BIGINT},
	                                 std::move(names));
	get->AddColumnId(0);
	get->ResolveOperatorTypes();
	return SerializePlan(*get);
}

//! An exchange input that plays producers: after a pause (so that the scan finds nothing and waits), each sends
//! `chunks` chunks of keys and ends. With `fail_first` the first one ends with an exception and the last one only
//! ends once the input is cancelled, so the stream cannot end before the scan stops it.
class ScriptedInput : public ExchangeInput {
public:
	ScriptedInput(vector<string> producers_p, idx_t chunks_p, bool fail_first_p)
	    : producers(std::move(producers_p)), chunks(chunks_p), fail_first(fail_first_p),
	      stream(make_shared_ptr<QueueWorkerStream>(producers.size(), 2)) {
	}
	~ScriptedInput() override {
		if (thread.joinable()) {
			thread.join();
		}
	}

	WorkerStream &Start(ClientContext &) override {
		starts++;
		thread = std::thread([this]() { Produce(); });
		return *stream;
	}
	void Cancel() override {
		cancelled = true;
		stream->Close();
	}
	idx_t RowsIn() const override {
		return rows_in;
	}

	atomic<idx_t> starts {0};
	atomic<bool> cancelled {false};

private:
	void Produce() {
		std::this_thread::sleep_for(std::chrono::milliseconds(20));
		auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
		int64_t next_key = 0;
		for (idx_t p = 0; p < producers.size(); p++) {
			for (idx_t c = 0; c < chunks; c++) {
				WorkerEvent event;
				event.node_id = producers[p];
				event.chunk = MakeKeys(next_key, STANDARD_VECTOR_SIZE);
				next_key += STANDARD_VECTOR_SIZE;
				while (true) {
					auto gate = make_shared_ptr<Gate>();
					auto push = stream->TryPush(event, gate->Callback(gate));
					if (push == StreamPush::ACCEPTED) {
						rows_in += STANDARD_VECTOR_SIZE;
						break;
					}
					if (push == StreamPush::CLOSED || !gate->Wait(deadline)) {
						return;
					}
				}
			}
			bool fail = fail_first && p == 0;
			if (fail_first && p + 1 == producers.size()) {
				while (!cancelled && std::chrono::steady_clock::now() < deadline) {
					std::this_thread::sleep_for(std::chrono::milliseconds(1));
				}
			}
			WorkerEvent end;
			end.node_id = producers[p];
			end.kind = fail ? WorkerEventKind::EXCEPTION : WorkerEventKind::END_OF_STREAM;
			if (fail) {
				end.exception_type = "INVALID_INPUT";
				end.message = "boom";
			}
			stream->Finish(std::move(end));
		}
	}

	vector<string> producers;
	idx_t chunks;
	bool fail_first;
	shared_ptr<QueueWorkerStream> stream;
	atomic<idx_t> rows_in {0};
	std::thread thread;
};

//! Runs the serialized plan `bytes` as a worker runs a consuming stage, with `input` as its exchange. Returns the
//! error, or the number of rows and the sum of their first column.
string RunStage(DatabaseInstance &db, const string &bytes, const vector<LogicalType> &types,
                shared_ptr<ExchangeInput> input, idx_t &rows, hugeint_t &sum) {
	rows = 0;
	sum = 0;
	Connection connection(db);
	ConfigureWorkerSession(connection);
	auto session = make_shared_ptr<WorkerSessionState>();
	session->node_id = "w1";
	if (input) {
		session->exchanges[3] = std::move(input);
	}
	connection.context->registered_state->Insert(WorkerSessionState::KEY, session);
	connection.BeginTransaction();
	auto plan = DeserializePlan(*connection.context, bytes);
	Require(plan->types == types, "the exchange scan came back with other types");
	Require(plan->type == LogicalOperatorType::LOGICAL_GET &&
	            plan->Cast<LogicalGet>().function.GetName().GetIdentifierName() == "skein_exchange_scan",
	        "the exchange scan came back as something else");
	auto result = connection.Query(make_uniq<LogicalPlanStatement>(std::move(plan)));
	if (result->HasError()) {
		auto message = result->GetErrorObject().RawMessage();
		connection.Rollback();
		return message;
	}
	while (true) {
		auto chunk = result->FetchRaw();
		if (!chunk || chunk->size() == 0) {
			break;
		}
		for (idx_t row = 0; row < chunk->size(); row++) {
			sum += chunk->GetValue(0, row).GetValue<int64_t>();
		}
		rows += chunk->size();
	}
	connection.Commit();
	return string();
}

//! A worker of a run of a whole graph in this process
struct GraphWorker {
	unique_ptr<ExchangeRun> run;
	vector<unique_ptr<Connection>> connections;
	shared_ptr<CountingConsumer> rows;
	ExchangeOutcome outcome;
	std::thread thread;
};

//! Runs `spec` on each of its nodes in this process, the first of them handed every split of `splits`, until
//! every worker has ended; `reporter` hears of the runtime filters. Worker w returns its rows to `rows[w]` when
//! given, to a consumer of its own otherwise.
vector<unique_ptr<GraphWorker>> RunGraph(DatabaseInstance &db, const StageGraph &spec, const SessionSnapshot &session,
                                         shared_ptr<ReceiverRegistry> receivers,
                                         const map<string, vector<SplitDesc>> &splits,
                                         ExchangeRun::FilterReporter reporter = nullptr,
                                         const vector<shared_ptr<CountingConsumer>> &rows = {}) {
	vector<unique_ptr<GraphWorker>> workers;
	for (idx_t w = 0; w < spec.nodes.size(); w++) {
		auto own = spec;
		own.worker_id = spec.nodes[w].worker_id;
		own.task = NumericCast<int64_t>(w);
		auto worker = make_uniq<GraphWorker>();
		worker->run = make_uniq<ExchangeRun>(db, std::move(own), session, receivers);
		worker->run->SetFilterReporter(reporter);
		for (idx_t s = 0; s < spec.stages.size(); s++) {
			worker->connections.push_back(make_uniq<Connection>(db));
		}
		worker->rows = w < rows.size() ? rows[w] : make_shared_ptr<CountingConsumer>();
		workers.push_back(std::move(worker));
	}
	for (idx_t w = 0; w < workers.size(); w++) {
		auto source = make_shared_ptr<ScanSource>(w == 0 ? splits : map<string, vector<SplitDesc>>());
		auto &worker = *workers[w];
		worker.thread = std::thread([&worker, &session, source]() {
			worker.outcome = worker.run->Run(worker.connections, session, source, nullptr, worker.rows);
		});
	}
	for (auto &worker : workers) {
		worker->thread.join();
	}
	return workers;
}

//! The one BIGINT `sql` returns
idx_t CountOf(DatabaseInstance &db, const string &sql) {
	Connection connection(db);
	auto counted = connection.Query(sql);
	Require(!counted->HasError(), "test setup: " + (counted->HasError() ? counted->GetError() : string()));
	auto chunk = counted->FetchRaw();
	Require(chunk && chunk->size() == 1, "test setup: a count without a row");
	return chunk->GetValue(0, 0).GetValue<idx_t>();
}

//! Whether no receiver of `exchanges` of `spec` is left open on any of its nodes
bool ReceiversClosed(ReceiverRegistry &receivers, const StageGraph &spec, const vector<idx_t> &exchanges) {
	for (idx_t w = 0; w < spec.nodes.size(); w++) {
		for (auto e : exchanges) {
			bool closed = false;
			if (receivers.Find(ReceiverKey {spec.graph_id, ExchangeReceiverId(e, w)}, closed) || !closed) {
				return false;
			}
		}
	}
	return true;
}

ExchangeSpec MakeEdge(idx_t id, idx_t producer, idx_t consumer, ExchangeKind kind) {
	ExchangeSpec exchange;
	exchange.id = id;
	exchange.producer = producer;
	exchange.consumer = consumer;
	exchange.kind = kind;
	if (kind == ExchangeKind::HASH) {
		exchange.keys = {0};
	}
	return exchange;
}

//! What a run of several exchanges of one stage is given: receivers that take little, so that a reader that
//! does not read soon holds its producer back, and the session's skein_multicast_memory_bytes
SessionSnapshot MulticastSession(ClientContext &context) {
	SessionSnapshot session;
	session.settings["skein_exchange_buffer_bytes"] = Value::UBIGINT(64 * 1024);
	Value memory;
	if (context.TryGetCurrentSetting(Identifier("skein_multicast_memory_bytes"), memory) && !memory.IsNull()) {
		session.settings["skein_multicast_memory_bytes"] = memory;
	}
	return session;
}

//! Of `rows` rows: NULL for every tenth row, otherwise one of 50000 keys, each of them twice
const char *const MULTICAST_KEYS = "CASE WHEN i % 10 = 0 THEN NULL ELSE i % 50000 END::BIGINT";

} // namespace

string RunExchangeSelftest(ClientContext &context) {
	idx_t checks = 0;

	// Bucketing is a function of the key values and the bucket count: the same twice, every row in one bucket,
	// a key in the same bucket whatever chunk it is in and however its vector is represented, NULL in a fixed one.
	{
		vector<vector<Value>> first(2), second(2);
		for (idx_t i = 0; i < 1000; i++) {
			first[0].push_back(i % 5 == 0 ? Value(LogicalType::BIGINT) : Value::BIGINT(int64_t(i % 100)));
			first[1].push_back(Value("row " + std::to_string(i)));
			// the same keys in another order and with other neighbours
			auto j = 999 - i;
			second[0].push_back(j % 7 == 0 ? Value(LogicalType::BIGINT) : Value::BIGINT(int64_t(j % 100)));
			second[1].push_back(Value("other row " + std::to_string(j)));
		}
		auto a = MakeChunk({LogicalType::BIGINT, LogicalType::VARCHAR}, first);
		auto b = MakeChunk({LogicalType::BIGINT, LogicalType::VARCHAR}, second);
		auto buckets_a = BucketsOf(*a, {0}, 4);
		Require(buckets_a == BucketsOf(*a, {0}, 4), "bucketing the same chunk twice differed");
		auto buckets_b = BucketsOf(*b, {0}, 4);
		map<string, idx_t> bucket_of_key;
		for (auto pair : {std::make_pair(a.get(), &buckets_a), std::make_pair(b.get(), &buckets_b)}) {
			for (idx_t row = 0; row < pair.first->size(); row++) {
				auto key = pair.first->GetValue(0, row).ToString();
				auto entry = bucket_of_key.emplace(key, (*pair.second)[row]);
				Require(entry.first->second == (*pair.second)[row], "rows of key " + key + " are in two buckets");
			}
		}
		Require(bucket_of_key.count("NULL") == 1, "no NULL key was bucketed");
		// a constant key vector goes where the same key goes in a flat one
		auto constant = make_uniq<DataChunk>();
		constant->Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT});
		constant->data[0].Reference(Value::BIGINT(42), count_t(10));
		constant->CheckCardinality(10);
		for (auto bucket : BucketsOf(*constant, {0}, 4)) {
			Require(bucket == bucket_of_key["42"], "a constant key went to another bucket than the same flat key");
		}
		// two key columns: the second one counts
		Require(BucketsOf(*a, {0, 1}, 4) == BucketsOf(*a, {0, 1}, 4), "bucketing by two columns is not repeatable");
		Require(BucketsOf(*a, {0, 1}, 4) != buckets_a, "the second key column made no difference");
		checks += 5;
	}

	// The keys are columns by position, in the order given: a key that is not the first column goes where it goes
	// as the first; two keys go where they go in a chunk that has them the other way round; NULL keys of a column
	// that is not the first share a bucket. A key the chunk does not have, or none, is refused.
	{
		vector<vector<Value>> values(3);
		for (idx_t i = 0; i < 1000; i++) {
			values[0].push_back(Value("payload " + std::to_string(i)));
			values[1].push_back(i % 5 == 0 ? Value(LogicalType::BIGINT) : Value::BIGINT(int64_t(i % 100)));
			values[2].push_back(i % 3 == 0 ? Value(LogicalType::VARCHAR) : Value("name " + std::to_string(i % 7)));
		}
		const vector<LogicalType> types {LogicalType::VARCHAR, LogicalType::BIGINT, LogicalType::VARCHAR};
		auto chunk = MakeChunk(types, values);
		auto leading = MakeChunk({LogicalType::BIGINT, LogicalType::VARCHAR}, {values[1], values[0]});
		auto by_second = BucketsOf(*chunk, {1}, 4);
		Require(by_second == BucketsOf(*leading, {0}, 4),
		        "a key in the second column went elsewhere than as the first");
		Require(by_second != BucketsOf(*chunk, {0}, 4), "the rows were bucketed by a column that is no key");
		optional_idx null_bucket;
		for (idx_t row = 0; row < chunk->size(); row++) {
			if (!values[1][row].IsNull()) {
				continue;
			}
			Require(!null_bucket.IsValid() || null_bucket.GetIndex() == by_second[row],
			        "NULL keys of the second column are in two buckets");
			null_bucket = by_second[row];
		}
		Require(null_bucket.IsValid(), "no NULL key was bucketed");
		auto swapped = MakeChunk({LogicalType::VARCHAR, LogicalType::BIGINT}, {values[2], values[1]});
		auto by_two = BucketsOf(*chunk, {2, 1}, 4);
		Require(by_two == BucketsOf(*swapped, {0, 1}, 4), "two keys that are not leading columns went elsewhere");
		Require(by_two != by_second && by_two != BucketsOf(*chunk, {2}, 4), "one of two keys made no difference");
		auto refused = [&](const vector<idx_t> &hash_keys) {
			try {
				BucketsOf(*chunk, hash_keys, 4);
			} catch (std::exception &ex) {
				return ErrorData(ex).Type() == ExceptionType::INVALID_INPUT;
			}
			return false;
		};
		Require(refused({3}) && refused({1, 7}) && refused({}), "a key the rows do not have, or none, was taken");
		checks += 6;
	}

	// Every bucket gets a share of 10000 distinct keys, none more than twice the average.
	{
		auto chunks = TenThousandKeys();
		for (idx_t bucket_count : {1, 2, 3, 4, 7}) {
			vector<idx_t> totals(bucket_count, 0);
			for (auto &chunk : chunks) {
				for (auto bucket : BucketsOf(*chunk, {0}, bucket_count)) {
					totals[bucket]++;
				}
			}
			for (idx_t b = 0; b < bucket_count; b++) {
				Require(totals[b] > 0,
				        "bucket " + std::to_string(b) + " of " + std::to_string(bucket_count) + " got no key");
				Require(totals[b] <= 2 * 10000 / bucket_count, "bucket " + std::to_string(b) + " of " +
				                                                   std::to_string(bucket_count) + " got " +
				                                                   std::to_string(totals[b]) + " of 10000 keys");
			}
			checks++;
		}
	}

	// By bucket: the key is the number of a bucket, and the row goes to that bucket modulo their count; a row
	// without a number to bucket 0.
	{
		auto numbers = MakeKeys(0, 100);
		numbers->data[0].SetValue(7, Value(LogicalType::BIGINT));
		Vector hashes(LogicalType::HASH);
		vector<SelectionVector> selections;
		vector<idx_t> counts;
		ExchangeBuckets(*numbers, {0}, 3, hashes, selections, counts, true);
		Require(counts.size() == 3 && counts[0] + counts[1] + counts[2] == 100, "by bucket: rows are lost");
		for (idx_t b = 0; b < 3; b++) {
			for (idx_t i = 0; i < counts[b]; i++) {
				const auto row = selections[b].get_index(i);
				Require(b == (row == 7 ? 0 : row % 3), "by bucket: a row is not in the bucket of its number");
			}
		}
		checks++;
	}

	// The bucket does not fix the low bits of the hash the receiving aggregate takes its slots from.
	{
		set<idx_t> low_bits;
		for (auto &chunk : TenThousandKeys()) {
			Vector hashes(LogicalType::HASH);
			vector<SelectionVector> selections;
			vector<idx_t> counts;
			ExchangeBuckets(*chunk, {0}, 4, hashes, selections, counts);
			UnifiedVectorFormat format;
			hashes.ToUnifiedFormat(format);
			auto data = UnifiedVectorFormat::GetData<hash_t>(format);
			for (idx_t i = 0; i < counts[0]; i++) {
				low_bits.insert(data[format.sel->get_index(selections[0].get_index(i))] & 3);
			}
		}
		Require(low_bits.size() == 4, "the keys of bucket 0 of 4 share the low bits of their hash");
		checks++;
	}

	// A local receiver: a chunk is taken whole while the receiver has room, then the producer is held back until
	// its reader took something; rows are collected into chunks of a vector, the rest goes out with Flush, then
	// the end. Every row offered is counted once.
	{
		auto queue = make_shared_ptr<ReceiveQueue>(1, 1);
		vector<shared_ptr<BucketSink>> sinks {MakeLocalSink(queue, "w1")};
		PartitionConsumer partition({0}, sinks);
		auto signal = make_shared_ptr<ProbeSignal>();
		InterruptState interrupt {weak_ptr<InterruptDoneSignalState>(signal)};
		auto full = MakeKeys(0, STANDARD_VECTOR_SIZE);
		Require(partition.Offer(*full, interrupt) == ChunkOffer::ACCEPTED, "the first chunk was not taken");
		Require(partition.Offer(*full, interrupt) == ChunkOffer::BLOCKED, "a full receiver did not hold back");
		Require(partition.RowsOut() == STANDARD_VECTOR_SIZE, "a chunk that was held back was counted");
		WorkerEvent event;
		Require(NextEvent(*queue, event) == StreamPoll::EVENT && event.kind == WorkerEventKind::DATA &&
		            event.chunk->size() == STANDARD_VECTOR_SIZE && event.node_id == "w1",
		        "the first chunk was not read back whole, under its producer");
		Require(signal->Fired(), "reading did not resume the producer that was held back");
		Require(partition.Offer(*full, interrupt) == ChunkOffer::ACCEPTED, "a receiver with room refused");
		Require(NextEvent(*queue, event) == StreamPoll::EVENT && event.chunk->size() == STANDARD_VECTOR_SIZE,
		        "the second chunk was lost");
		auto few = MakeKeys(STANDARD_VECTOR_SIZE, 5);
		Require(partition.Offer(*few, interrupt) == ChunkOffer::ACCEPTED, "five rows were not taken");
		auto reader = make_shared_ptr<Gate>();
		Require(queue->TryNext(event, reader->Callback(reader)) == StreamPoll::PENDING,
		        "rows short of a chunk went out before Flush");
		Require(partition.Flush(), "Flush failed on a receiver that is there");
		auto done = make_shared_ptr<Gate>();
		partition.Finish(EndEvent(WorkerEventKind::END_OF_STREAM), done->Callback(done));
		Require(done->Calls() == 1, "the end to a local receiver was not done at once");
		idx_t rows = 0;
		vector<WorkerEvent> ends;
		Require(DrainQueue(*queue, rows, ends) && rows == 5 && ends.size() == 1 &&
		            ends[0].kind == WorkerEventKind::END_OF_STREAM,
		        "the rows Flush sent or the end were lost");
		Require(partition.RowsOut() == 2 * STANDARD_VECTOR_SIZE + 5, "the rows taken were miscounted");
		checks += 10;
	}

	// What a bucket holds is its own: strings, lists and structs read back after the offered chunk is gone, from
	// receivers of this process and from one behind a server (TransmitChunks).
	{
		auto list_type = LogicalType::LIST(LogicalType::VARCHAR);
		auto struct_type = LogicalType::STRUCT({{"name", LogicalType::VARCHAR}, {"n", LogicalType::INTEGER}});
		vector<vector<Value>> values(4);
		for (idx_t i = 0; i < 300; i++) {
			auto text = "a string longer than the inlined prefix, number " + std::to_string(i);
			values[0].push_back(Value::BIGINT(int64_t(i)));
			values[1].push_back(i % 11 == 0 ? Value(LogicalType::VARCHAR) : Value(text));
			values[2].push_back(Value::LIST(LogicalType::VARCHAR, {Value(text), Value("x" + text)}));
			values[3].push_back(Value::STRUCT({{"name", Value(text)}, {"n", Value::INTEGER(int32_t(i))}}));
		}
		vector<LogicalType> types {LogicalType::BIGINT, LogicalType::VARCHAR, list_type, struct_type};
		auto check_rows = [&](ReceiveQueue &queue, idx_t &rows) {
			while (true) {
				WorkerEvent event;
				auto poll = NextEvent(queue, event);
				if (poll == StreamPoll::CLOSED) {
					return true;
				}
				if (poll != StreamPoll::EVENT || event.kind == WorkerEventKind::EXCEPTION) {
					return false;
				}
				if (event.kind != WorkerEventKind::DATA) {
					continue;
				}
				for (idx_t row = 0; row < event.chunk->size(); row++) {
					auto key = idx_t(event.chunk->GetValue(0, row).GetValue<int64_t>());
					for (idx_t c = 1; c < types.size(); c++) {
						Require(Value::NotDistinctFrom(event.chunk->GetValue(c, row), values[c][key]),
						        "column " + std::to_string(c) + " of key " + std::to_string(key) + " changed");
					}
					rows++;
				}
			}
		};
		auto offer_and_spoil = [&](PartitionConsumer &partition) {
			auto chunk = MakeChunk(types, values);
			auto signal = make_shared_ptr<ProbeSignal>();
			Require(partition.Offer(*chunk, InterruptState(weak_ptr<InterruptDoneSignalState>(signal))) ==
			            ChunkOffer::ACCEPTED,
			        "the nested chunk was not taken");
			// replace the strings in the offered chunk, then free it with what they were
			for (idx_t i = 0; i < chunk->size(); i++) {
				chunk->data[1].SetValue(i, Value(string(70, 'z')));
			}
		};

		vector<shared_ptr<ReceiveQueue>> queues;
		vector<shared_ptr<BucketSink>> sinks;
		for (idx_t b = 0; b < 3; b++) {
			queues.push_back(make_shared_ptr<ReceiveQueue>(1, 1 << 20));
			sinks.push_back(MakeLocalSink(queues.back(), "w1"));
		}
		PartitionConsumer local({0}, sinks);
		offer_and_spoil(local);
		Require(local.Flush(), "Flush failed");
		local.Finish(EndEvent(WorkerEventKind::END_OF_STREAM), nullptr);
		idx_t rows = 0;
		for (auto &queue : queues) {
			Require(check_rows(*queue, rows), "a local bucket did not end in order");
		}
		Require(rows == 300, "rows of the nested chunk were lost here");

		auto &db = DatabaseInstance::GetDatabase(context);
		auto registry = make_shared_ptr<ReceiverRegistry>();
		RpcServer server(
		    db, "127.0.0.1", 0, "selftest-receiver", []() { return vector<std::pair<string, int64_t>>(); }, registry);
		ReceiverKey key {UUID::ToString(UUID::GenerateRandomUUID()), ExchangeReceiverId(0, 0)};
		auto remote_queue = make_shared_ptr<ReceiveQueue>(1, 1 << 20);
		registry->Register(key, remote_queue);
		auto counters = make_shared_ptr<ServerCounters>();
		auto buffer = make_shared_ptr<SendBuffer>(server.Address(), key, "w1", 1 << 20);
		vector<shared_ptr<BucketSink>> remote_sinks {
		    MakeRemoteSink(make_shared_ptr<RpcChunkConsumer>(buffer, WireCompression::LZ4, 4096, counters))};
		PartitionConsumer remote({0}, remote_sinks);
		offer_and_spoil(remote);
		Require(remote.Flush(), "Flush to a receiver behind a server failed");
		auto done = make_shared_ptr<Gate>();
		remote.Finish(EndEvent(WorkerEventKind::END_OF_STREAM), done->Callback(done));
		Require(done->Wait(std::chrono::steady_clock::now() + std::chrono::seconds(60)),
		        "the end to a receiver behind a server was not answered");
		rows = 0;
		Require(check_rows(*remote_queue, rows) && rows == 300 && counters->data_compressed_batches > 0,
		        "rows of the nested chunk were lost on the way, or not compressed: " + std::to_string(rows));
		registry->Close(key, string());
		checks += 3;
	}

	// Ends: Finish(EXCEPTION) ends every bucket, empty ones too, with it, after the rows taken before.
	{
		vector<shared_ptr<ReceiveQueue>> queues;
		vector<shared_ptr<BucketSink>> sinks;
		for (idx_t b = 0; b < 3; b++) {
			queues.push_back(make_shared_ptr<ReceiveQueue>(1, 1 << 20));
			sinks.push_back(MakeLocalSink(queues.back(), "w1"));
		}
		PartitionConsumer partition({0}, sinks);
		auto signal = make_shared_ptr<ProbeSignal>();
		Require(partition.Offer(*MakeKeys(0, 2), InterruptState(weak_ptr<InterruptDoneSignalState>(signal))) ==
		            ChunkOffer::ACCEPTED,
		        "two keys were not taken");
		Require(partition.Flush(), "Flush failed");
		partition.Finish(EndEvent(WorkerEventKind::EXCEPTION, "boom"), nullptr);
		idx_t rows = 0;
		for (idx_t b = 0; b < 3; b++) {
			vector<WorkerEvent> ends;
			Require(DrainQueue(*queues[b], rows, ends) && ends.size() == 1 &&
			            ends[0].kind == WorkerEventKind::EXCEPTION && ends[0].message == "boom" &&
			            ends[0].node_id == "w1",
			        "bucket " + std::to_string(b) + " did not end with the producer's exception");
		}
		Require(rows == 2, "rows taken before the exception were lost");
		checks += 2;
	}

	// A receiver that takes no more, also one the producer waits for, gets no more rows: those of its bucket are
	// dropped, and the other bucket still gets its own. Once no bucket has a reader the producer stops, and the
	// bucket is known. A bucket that cannot be reached stops it at once, with the error.
	{
		auto open = make_shared_ptr<ReceiveQueue>(1, 1);
		auto closing = make_shared_ptr<ReceiveQueue>(1, 1);
		vector<shared_ptr<BucketSink>> sinks {MakeLocalSink(open, "w1"), MakeLocalSink(closing, "w1")};
		PartitionConsumer partition({0}, sinks);
		// keys of bucket 1 only, a vector's worth
		vector<vector<Value>> one(2);
		for (int64_t first = 0; one[0].size() < STANDARD_VECTOR_SIZE; first += STANDARD_VECTOR_SIZE) {
			auto candidates = MakeKeys(first, STANDARD_VECTOR_SIZE);
			auto buckets = BucketsOf(*candidates, {0}, 2);
			for (idx_t row = 0; row < candidates->size() && one[0].size() < STANDARD_VECTOR_SIZE; row++) {
				if (buckets[row] == 1) {
					one[0].push_back(candidates->GetValue(0, row));
					one[1].push_back(candidates->GetValue(1, row));
				}
			}
		}
		auto chunk = MakeChunk({LogicalType::BIGINT, LogicalType::VARCHAR}, one);
		auto signal = make_shared_ptr<ProbeSignal>();
		InterruptState interrupt {weak_ptr<InterruptDoneSignalState>(signal)};
		Require(partition.Offer(*chunk, interrupt) == ChunkOffer::ACCEPTED, "bucket 1 refused its first chunk");
		Require(partition.Offer(*chunk, interrupt) == ChunkOffer::BLOCKED, "bucket 1 is not full");
		closing->Close(string());
		Require(signal->Fired(), "closing the receiver did not resume the producer that waited for it");
		idx_t bucket = 9;
		string error = "?";
		Require(partition.Offer(*chunk, interrupt) == ChunkOffer::ACCEPTED && !partition.Refused(bucket, error),
		        "a receiver that closed stopped the producer of a bucket that is still read");
		auto mixed = MakeKeys(0, 100);
		auto mixed_buckets = BucketsOf(*mixed, {0}, 2);
		auto expected = NumericCast<idx_t>(std::count(mixed_buckets.begin(), mixed_buckets.end(), idx_t(0)));
		Require(expected > 0 && expected < 100, "test setup: 100 keys in one bucket");
		Require(partition.Offer(*mixed, interrupt) == ChunkOffer::ACCEPTED && partition.Flush(),
		        "the bucket that is still read did not get its rows after the other one closed");
		idx_t rows = 0;
		WorkerEvent event;
		while (open->TryNext(event, []() {}) == StreamPoll::EVENT) {
			rows += event.chunk ? event.chunk->size() : 0;
		}
		Require(rows == expected,
		        "the bucket that is still read got " + std::to_string(rows) + " rows, not " + std::to_string(expected));
		open->Close(string());
		Require(partition.Offer(*mixed, interrupt) == ChunkOffer::STOP,
		        "a producer whose receivers have all closed was not stopped");
		Require(partition.Refused(bucket, error) && bucket == 0 && error.empty(),
		        "the bucket that stopped the producer is not known: " + std::to_string(bucket) + " " + error);
		Require(!partition.Flush(), "Flush after every receiver closed succeeded");

		vector<shared_ptr<BucketSink>> failing {MakeFailedSink("skein: no such node")};
		PartitionConsumer unreachable({0}, failing);
		Require(unreachable.Offer(*chunk, interrupt) == ChunkOffer::STOP && unreachable.Refused(bucket, error) &&
		            bucket == 0 && error == "skein: no such node",
		        "a bucket that cannot be reached did not stop the producer with the error: " + error);
		checks += 10;
	}

	// Four producers and four receivers at once, with a limit that holds the producers back: every row arrives
	// once, nobody waits forever, every receiver ends once all producers have.
	{
		const idx_t threads = 4;
		const idx_t chunks_per_producer = 40;
		auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
		vector<shared_ptr<ReceiveQueue>> queues;
		for (idx_t r = 0; r < threads; r++) {
			queues.push_back(make_shared_ptr<ReceiveQueue>(threads, 64 * 1024));
		}
		atomic<idx_t> consumed {0};
		atomic<idx_t> taken {0};
		atomic<bool> hung {false};
		atomic<bool> failed {false};
		vector<std::thread> producers;
		vector<std::thread> readers;
		for (idx_t r = 0; r < threads; r++) {
			readers.emplace_back([&, r]() {
				idx_t rows = 0;
				vector<WorkerEvent> ends;
				if (!DrainQueue(*queues[r], rows, ends)) {
					hung = true;
				}
				consumed += rows;
				for (auto &end : ends) {
					failed = failed || end.kind != WorkerEventKind::END_OF_STREAM;
				}
				failed = failed || ends.size() != threads;
			});
		}
		for (idx_t p = 0; p < threads; p++) {
			producers.emplace_back([&, p]() {
				vector<shared_ptr<BucketSink>> sinks;
				for (auto &queue : queues) {
					sinks.push_back(MakeLocalSink(queue, "p" + std::to_string(p)));
				}
				PartitionConsumer partition({0}, sinks);
				for (idx_t c = 0; c < chunks_per_producer && !hung; c++) {
					auto chunk =
					    MakeKeys(int64_t((p * chunks_per_producer + c) * STANDARD_VECTOR_SIZE), STANDARD_VECTOR_SIZE);
					while (true) {
						auto signal = make_shared_ptr<ProbeSignal>();
						auto offer =
						    partition.Offer(*chunk, InterruptState(weak_ptr<InterruptDoneSignalState>(signal)));
						if (offer == ChunkOffer::ACCEPTED) {
							break;
						}
						if (offer == ChunkOffer::STOP || !signal->WaitFired(deadline)) {
							hung = true;
							break;
						}
					}
				}
				if (!partition.Flush()) {
					hung = true;
				}
				taken += partition.RowsOut();
				WorkerEvent end;
				end.node_id = "p" + std::to_string(p);
				end.kind = WorkerEventKind::END_OF_STREAM;
				partition.Finish(std::move(end), nullptr);
			});
		}
		for (auto &thread : producers) {
			thread.join();
		}
		for (auto &thread : readers) {
			thread.join();
		}
		Require(!hung, "producers or readers waited forever");
		Require(!failed, "a receiver did not end once with the end of every producer");
		Require(consumed == threads * chunks_per_producer * STANDARD_VECTOR_SIZE && taken == consumed,
		        "rows were lost or duplicated: " + std::to_string(consumed.load()));
		checks += 3;
	}

	// What a worker buffers per receiving worker: the session's limit per bucket while the buckets together stay
	// within the total, their share of the total otherwise, which is never less than a batch.
	{
		const idx_t mib = 1024 * 1024;
		Require(ExchangeBucketLimit(32 * mib, 1024 * mib, 4) == 32 * mib, "four buckets did not keep their limit");
		Require(ExchangeBucketLimit(32 * mib, 1024 * mib, 64) == 16 * mib, "64 buckets did not share the total");
		for (idx_t bucket_count : {1, 4, 64, 100000}) {
			Require(ExchangeBucketLimit(32 * mib, mib, bucket_count) >= DEFAULT_FRAME_BYTES &&
			            ExchangeBucketLimit(32 * mib, 1, bucket_count) == DEFAULT_FRAME_BYTES,
			        "a share of a small total is less than a batch");
		}
		Require(ExchangeBucketLimit(1, 1024 * mib, 4) == 1 && ExchangeBucketLimit(1, 1, 64) == 1,
		        "a limit per bucket below a batch was raised");
		checks += 4;
	}

	// A thread's own state: a chunk that is held back is not taken, and is taken once when offered again; rows
	// short of a chunk stay with the thread until it combines, or until Flush takes them from a thread that did not.
	{
		auto queue = make_shared_ptr<ReceiveQueue>(1, 1);
		vector<shared_ptr<BucketSink>> sinks {MakeLocalSink(queue, "w1")};
		PartitionConsumer partition({0}, sinks);
		auto first = partition.MakeLocal();
		auto second = partition.MakeLocal();
		Require(first && second && first.get() != second.get(), "threads did not get states of their own");
		auto signal = make_shared_ptr<ProbeSignal>();
		InterruptState interrupt {weak_ptr<InterruptDoneSignalState>(signal)};
		auto full = MakeKeys(0, STANDARD_VECTOR_SIZE);
		Require(partition.Offer(*full, interrupt, first.get()) == ChunkOffer::ACCEPTED,
		        "the first chunk was not taken");
		Require(partition.Offer(*full, interrupt, first.get()) == ChunkOffer::BLOCKED &&
		            partition.Offer(*full, interrupt, second.get()) == ChunkOffer::BLOCKED &&
		            partition.RowsOut() == STANDARD_VECTOR_SIZE,
		        "a full receiver did not hold back every thread, or a chunk held back was counted");
		WorkerEvent event;
		Require(NextEvent(*queue, event) == StreamPoll::EVENT && event.chunk->size() == STANDARD_VECTOR_SIZE &&
		            signal->Fired(),
		        "reading did not resume the threads that were held back");
		auto few = MakeKeys(STANDARD_VECTOR_SIZE, 5);
		auto more = MakeKeys(STANDARD_VECTOR_SIZE + 5, 7);
		Require(partition.Offer(*few, interrupt, first.get()) == ChunkOffer::ACCEPTED &&
		            partition.Offer(*more, interrupt, second.get()) == ChunkOffer::ACCEPTED,
		        "rows short of a chunk were not taken");
		auto reader = make_shared_ptr<Gate>();
		Require(queue->TryNext(event, reader->Callback(reader)) == StreamPoll::PENDING,
		        "rows short of a chunk left their thread before it combined");
		partition.Combine(*first);
		Require(NextEvent(*queue, event) == StreamPoll::EVENT && event.chunk->size() == 5,
		        "Combine did not hand over the rows of its thread, and only those");
		// the second thread never combines, and its state may be gone before the consumer is
		Require(partition.Flush(), "Flush failed on a receiver that is there");
		first.reset();
		second.reset();
		partition.Finish(EndEvent(WorkerEventKind::END_OF_STREAM), nullptr);
		vector<int64_t> keys;
		Require(DrainKeys(*queue, keys) && keys.size() == 7 && keys[0] == int64_t(STANDARD_VECTOR_SIZE) + 5,
		        "Flush did not hand over the rows of a thread that did not combine");
		Require(partition.RowsOut() == STANDARD_VECTOR_SIZE + 12, "the rows taken were miscounted");
		checks += 7;
	}

	// Four threads, each with a state of its own, split their chunks at once, into receivers that hold them back:
	// every bucket gets the rows it gets from one thread without a state, once each. The same with a bucket behind a
	// server, whose batches the threads encode themselves. A thread that does not combine loses nothing.
	{
		const idx_t threads = 4;
		const idx_t chunks_per_thread = 30;
		const idx_t rows_per_chunk = 1000;
		const idx_t bucket_count = 3;
		auto split = [&](vector<shared_ptr<ReceiveQueue>> &queues, vector<shared_ptr<BucketSink>> sinks, bool parallel,
		                 vector<vector<int64_t>> &keys) {
			PartitionConsumer partition({0}, std::move(sinks));
			keys.assign(bucket_count, vector<int64_t>());
			atomic<bool> failed {false};
			vector<std::thread> readers;
			for (idx_t b = 0; b < bucket_count; b++) {
				readers.emplace_back([&, b]() {
					if (!DrainKeys(*queues[b], keys[b])) {
						failed = true;
					}
				});
			}
			vector<unique_ptr<ChunkConsumerLocal>> states(threads);
			auto produce = [&](idx_t t) {
				if (parallel) {
					states[t] = partition.MakeLocal();
				}
				for (idx_t c = 0; c < chunks_per_thread && !failed; c++) {
					auto chunk = MakeKeys(int64_t((t * chunks_per_thread + c) * rows_per_chunk), rows_per_chunk);
					if (!OfferUntilTaken(partition, *chunk, states[t].get())) {
						failed = true;
					}
				}
				if (states[t] && t > 0) {
					partition.Combine(*states[t]);
				}
			};
			if (parallel) {
				vector<std::thread> producers;
				for (idx_t t = 0; t < threads; t++) {
					producers.emplace_back(produce, t);
				}
				for (auto &thread : producers) {
					thread.join();
				}
			} else {
				for (idx_t t = 0; t < threads; t++) {
					produce(t);
				}
			}
			auto flushed = partition.Flush();
			if (!flushed) {
				// (the readers wait for the end of their only sender)
				for (auto &queue : queues) {
					queue->Close(string());
				}
			}
			partition.Finish(EndEvent(WorkerEventKind::END_OF_STREAM), nullptr);
			for (auto &thread : readers) {
				thread.join();
			}
			for (auto &bucket : keys) {
				std::sort(bucket.begin(), bucket.end());
			}
			return flushed && !failed && partition.RowsOut() == threads * chunks_per_thread * rows_per_chunk;
		};
		auto local_buckets = [&](vector<shared_ptr<ReceiveQueue>> &queues, idx_t count) {
			vector<shared_ptr<BucketSink>> sinks;
			for (idx_t b = 0; b < count; b++) {
				queues.push_back(make_shared_ptr<ReceiveQueue>(1, 64 * 1024));
				sinks.push_back(MakeLocalSink(queues.back(), "w1"));
			}
			return sinks;
		};

		vector<vector<int64_t>> expected;
		{
			vector<shared_ptr<ReceiveQueue>> queues;
			auto sinks = local_buckets(queues, bucket_count);
			Require(split(queues, std::move(sinks), false, expected), "one thread did not deliver its rows");
		}
		idx_t total = 0;
		for (auto &bucket : expected) {
			Require(!bucket.empty(), "a bucket got no key");
			total += bucket.size();
		}
		Require(total == threads * chunks_per_thread * rows_per_chunk, "one thread lost or duplicated rows");

		vector<vector<int64_t>> got;
		{
			vector<shared_ptr<ReceiveQueue>> queues;
			auto sinks = local_buckets(queues, bucket_count);
			Require(split(queues, std::move(sinks), true, got), "threads with states did not deliver their rows");
		}
		Require(got == expected, "the buckets of threads with states are not those of one thread");

		auto &db = DatabaseInstance::GetDatabase(context);
		auto registry = make_shared_ptr<ReceiverRegistry>();
		RpcServer server(
		    db, "127.0.0.1", 0, "selftest-receiver", []() { return vector<std::pair<string, int64_t>>(); }, registry);
		ReceiverKey key {UUID::ToString(UUID::GenerateRandomUUID()), ExchangeReceiverId(0, bucket_count - 1)};
		auto counters = make_shared_ptr<ServerCounters>();
		{
			vector<shared_ptr<ReceiveQueue>> queues;
			auto sinks = local_buckets(queues, bucket_count - 1);
			queues.push_back(make_shared_ptr<ReceiveQueue>(1, 64 * 1024));
			registry->Register(key, queues.back());
			auto buffer = make_shared_ptr<SendBuffer>(server.Address(), key, "w1", 64 * 1024);
			sinks.push_back(
			    MakeRemoteSink(make_shared_ptr<RpcChunkConsumer>(buffer, WireCompression::NONE, 4096, counters)));
			Require(split(queues, std::move(sinks), true, got), "threads did not deliver their rows behind a server");
		}
		registry->Close(key, string());
		Require(got == expected && counters->data_batches > 1,
		        "the buckets are not those of one thread when one of them is behind a server");
		checks += 4;
	}

	// A receiver with a limit on what it takes in, decoded: chunks within it are read, the one that goes past it
	// closes the receiver, whose reader then gets the message; from a sender of this process and from a batch.
	{
		const auto chunk_bytes = MakeKeys(0, STANDARD_VECTOR_SIZE)->GetAllocationSize();
		// (chunks of the same keys: of the same size)
		auto local_event = []() {
			WorkerEvent event;
			event.node_id = "w1";
			event.chunk = MakeKeys(0, STANDARD_VECTOR_SIZE);
			return event;
		};
		ReceiveQueue within(1, 1 << 20, 2 * chunk_bytes, "too much");
		bool full = false;
		Require(within.PushLocal(
		            local_event(), [] {}, full) &&
		            within.PushLocal(
		                local_event(), [] {}, full),
		        "chunks within the limit were refused");
		within.Finish("w1", EndEvent(WorkerEventKind::END_OF_STREAM));
		idx_t rows = 0;
		vector<WorkerEvent> ends;
		Require(DrainQueue(within, rows, ends) && rows == 2 * STANDARD_VECTOR_SIZE && ends.size() == 1 &&
		            ends[0].kind == WorkerEventKind::END_OF_STREAM && within.ReceivedBytes() == 2 * chunk_bytes,
		        "a receiver within its limit did not end in order");

		ReceiveQueue local(1, 1 << 20, 2 * chunk_bytes, "too much");
		Require(local.PushLocal(
		            local_event(), [] {}, full) &&
		            local.PushLocal(
		                local_event(), [] {}, full) &&
		            !local.PushLocal(
		                local_event(), [] {}, full) &&
		            local.IsClosed(),
		        "a chunk past the limit was taken");
		WorkerEvent event;
		Require(NextEvent(local, event) == StreamPoll::EVENT && event.kind == WorkerEventKind::EXCEPTION &&
		            event.message == "too much" && event.exception_type == "IO",
		        "the reader of a receiver past its limit did not get why: " + event.message);
		Require(NextEvent(local, event) == StreamPoll::CLOSED, "a receiver past its limit did not end");

		ReceiveQueue batched(1, 1 << 20, chunk_bytes, "too much");
		vector<unique_ptr<DataChunk>> chunks;
		for (idx_t c = 0; c < 3; c++) {
			chunks.push_back(MakeKeys(int64_t(c * STANDARD_VECTOR_SIZE), STANDARD_VECTOR_SIZE));
		}
		auto answered = make_shared_ptr<Gate>();
		auto callback = answered->Callback(answered);
		batched.Enqueue("w1", EncodeBatch(chunks, false), [callback](bool) { callback(); });
		Require(NextEvent(batched, event) == StreamPoll::EVENT && event.kind == WorkerEventKind::EXCEPTION &&
		            event.message == "too much" && batched.IsClosed() && answered->Calls() == 1,
		        "a batch past the limit was read: " + event.message);
		checks += 6;
	}

	// A receiver held up to a number of bytes answers the batches of its senders at once, and takes local chunks
	// without holding them back, until it holds that much; past it, and once its reader started, the calls wait
	// for the reader as with its limit.
	{
		// (keys of as many digits: batches of the same size)
		auto batch_of = [](int64_t first) {
			vector<unique_ptr<DataChunk>> chunks;
			chunks.push_back(MakeKeys(1000 + first, 10));
			return EncodeBatch(chunks, false);
		};
		const auto batch_bytes = batch_of(0).data.size();
		auto answered = make_shared_ptr<Gate>();
		auto callback = answered->Callback(answered);
		ReceiveQueue held(1, 1);
		held.HoldUpTo(3 * batch_bytes);
		for (int64_t b = 0; b < 3; b++) {
			held.Enqueue("w1", batch_of(b * 10), [callback](bool) { callback(); });
		}
		Require(answered->Calls() == 3 && held.QueuedBytes() == 3 * batch_bytes,
		        "a held receiver did not answer the batches within its hold at once");
		held.Enqueue("w1", batch_of(30), [callback](bool) { callback(); });
		Require(answered->Calls() == 3, "a held receiver answered a batch past its hold");
		WorkerEvent event;
		Require(NextEvent(held, event) == StreamPoll::EVENT && event.kind == WorkerEventKind::DATA &&
		            answered->Calls() == 3,
		        "reading the first batch answered a call past the hold");
		held.Enqueue("w1", batch_of(40), [callback](bool) { callback(); });
		Require(answered->Calls() == 3, "a receiver whose reader started answered a batch past its limit");
		held.Finish("w1", EndEvent(WorkerEventKind::END_OF_STREAM));
		idx_t rows = event.chunk->size();
		vector<WorkerEvent> ends;
		Require(DrainQueue(held, rows, ends) && rows == 50 && ends.size() == 1 && answered->Calls() == 5,
		        "a held receiver did not hand out every batch and answer every call");

		const auto chunk_bytes = MakeKeys(0, 10)->GetAllocationSize();
		auto local_event = []() {
			WorkerEvent event;
			event.node_id = "w1";
			event.chunk = MakeKeys(0, 10);
			return event;
		};
		ReceiveQueue local(1, 1);
		local.HoldUpTo(2 * chunk_bytes);
		bool full = false;
		Require(local.PushLocal(
		            local_event(), [] {}, full) &&
		            !full,
		        "a held receiver held back a local chunk within its hold");
		auto space = make_shared_ptr<Gate>();
		Require(local.PushLocal(local_event(), space->Callback(space), full) && full,
		        "a held receiver did not hold back a local chunk at its hold");
		Require(NextEvent(local, event) == StreamPoll::EVENT && space->Calls() == 0,
		        "a receiver over its limit let a local sender go on");
		Require(NextEvent(local, event) == StreamPoll::EVENT && space->Calls() == 1,
		        "an emptied receiver did not let a local sender go on");
		checks += 8;
	}

	// A receiver that keeps the batches of each sender in order: a batch that overtook an earlier one of its sender
	// waits for it, and its reader is woken once that one is in; each sender is held back at its share of the
	// limit, never by what another sent; a sender none of whose rows were read can be forgotten, one whose rows
	// were cannot. Behind a server the batches of a sender are numbered as they leave and read in that order.
	{
		auto first_key = [](WorkerEvent &event) {
			return event.chunk ? event.chunk->GetValue(0, 0).GetValue<int64_t>() : int64_t(-1);
		};
		auto batch_of = [](int64_t first, idx_t count) {
			vector<unique_ptr<DataChunk>> chunks;
			chunks.push_back(MakeKeys(first, count));
			return EncodeBatch(chunks, false);
		};
		ReceiveQueue ordered(1, 1 << 20, 0, string(), ReceiveOrder::PER_SENDER);
		ordered.Enqueue(
		    "a", batch_of(10, 10), [](bool) {}, optional_idx(1));
		WorkerEvent event;
		auto woken = make_shared_ptr<Gate>();
		Require(ordered.TryNextOf("a", event, woken->Callback(woken)) == StreamPoll::PENDING,
		        "a batch was read before the one its sender sent first");
		ordered.Enqueue(
		    "a", batch_of(0, 10), [](bool) {}, optional_idx(0));
		Require(woken->Calls() == 1, "the reader was not woken by the batch it waited for");
		Require(NextEventOf(ordered, "a", event) == StreamPoll::EVENT && first_key(event) == 0 &&
		            NextEventOf(ordered, "a", event) == StreamPoll::EVENT && first_key(event) == 10,
		        "the batches of a sender were not read in the order it sent them");
		ordered.Finish("a", EndEvent(WorkerEventKind::END_OF_STREAM));
		Require(NextEventOf(ordered, "a", event) == StreamPoll::EVENT && event.kind == WorkerEventKind::END_OF_STREAM,
		        "the end of a sender did not follow its rows");

		const auto chunk_bytes = MakeKeys(0, STANDARD_VECTOR_SIZE)->GetAllocationSize();
		ReceiveQueue shares(2, 4 * chunk_bytes, 0, string(), ReceiveOrder::PER_SENDER);
		auto local = [](const string &sender, int64_t first) {
			WorkerEvent pushed;
			pushed.node_id = sender;
			pushed.chunk = MakeKeys(first, STANDARD_VECTOR_SIZE);
			return pushed;
		};
		auto space = make_shared_ptr<Gate>();
		bool full_first = true, full_second = false, full_other = true;
		Require(shares.PushLocal(
		            local("a", 0), [] {}, full_first) &&
		            !full_first &&
		            shares.PushLocal(local("a", STANDARD_VECTOR_SIZE), space->Callback(space), full_second) &&
		            full_second,
		        "a sender was not held back at its share of the limit");
		Require(shares.PushLocal(
		            local("b", 0), [] {}, full_other) &&
		            !full_other,
		        "a sender was held back by the rows of another");
		Require(NextEventOf(shares, "b", event) == StreamPoll::EVENT && space->Calls() == 0,
		        "a sender was let go when the rows of another were read");
		Require(NextEventOf(shares, "a", event) == StreamPoll::EVENT && first_key(event) == 0 && space->Calls() == 1,
		        "a sender held back was not let go when its rows were read");

		ReceiveQueue forget(2, 1 << 20, 0, string(), ReceiveOrder::PER_SENDER);
		forget.Enqueue(
		    "old", batch_of(0, 10), [](bool) {}, optional_idx(0));
		bool refused = false;
		Require(forget.Forget("old"), "a sender none of whose rows were read was not forgotten");
		forget.Enqueue(
		    "old", batch_of(10, 10), [&refused](bool closed) { refused = closed; }, optional_idx(1));
		Require(refused && forget.QueuedBytes() == 0, "a forgotten sender had rows taken");
		forget.Enqueue(
		    "kept", batch_of(0, 10), [](bool) {}, optional_idx(0));
		Require(NextEventOf(forget, "kept", event) == StreamPoll::EVENT && !forget.Forget("kept"),
		        "a sender whose rows were read was forgotten");

		auto &db = DatabaseInstance::GetDatabase(context);
		auto registry = make_shared_ptr<ReceiverRegistry>();
		RpcServer server(
		    db, "127.0.0.1", 0, "selftest-ordered", []() { return vector<std::pair<string, int64_t>>(); }, registry);
		ReceiverKey key {UUID::ToString(UUID::GenerateRandomUUID()), "gather"};
		auto received = make_shared_ptr<ReceiveQueue>(1, 1 << 20, 0, string(), ReceiveOrder::PER_SENDER);
		registry->Register(key, received);
		auto buffer = make_shared_ptr<SendBuffer>(server.Address(), key, "w1", 1 << 20);
		const idx_t batches = 64;
		vector<int64_t> keys;
		bool ended = false;
		std::thread reader([&]() {
			while (true) {
				WorkerEvent read;
				if (NextEventOf(*received, "w1", read) != StreamPoll::EVENT) {
					return;
				}
				if (read.kind != WorkerEventKind::DATA) {
					ended = read.kind == WorkerEventKind::END_OF_STREAM;
					return;
				}
				for (idx_t row = 0; row < read.chunk->size(); row++) {
					keys.push_back(read.chunk->GetValue(0, row).GetValue<int64_t>());
				}
			}
		});
		bool sent = true;
		for (idx_t b = 0; b < batches && sent; b++) {
			auto batch = batch_of(int64_t(b * 100), 100);
			auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
			while (true) {
				auto signal = make_shared_ptr<ProbeSignal>();
				auto offer = buffer->Offer(batch, InterruptState(weak_ptr<InterruptDoneSignalState>(signal)));
				if (offer == ChunkOffer::ACCEPTED) {
					break;
				}
				if (offer == ChunkOffer::STOP || !signal->WaitFired(deadline)) {
					sent = false;
					break;
				}
			}
		}
		buffer->Finish(EndEvent(WorkerEventKind::END_OF_STREAM));
		reader.join();
		registry->Close(key, string());
		bool in_order = keys.size() == batches * 100;
		for (idx_t i = 0; in_order && i < keys.size(); i++) {
			in_order = keys[i] == int64_t(i);
		}
		Require(sent && ended && in_order, "the batches of a sender behind a server were not read in the order it "
		                                   "sent them");
		checks += 12;
	}

	// A gather that merges what two workers of this process return in order: by the column they are ordered by,
	// which it leaves out, from the offset on and up to the limit, after which it closes its receiver; without a
	// limit, every row once each workers has ended. A worker lost before any of its rows was read is replaced in its
	// slot by the one that runs it again: the rows of the lost one are not merged.
	{
		auto merged = [&](idx_t limit, idx_t offset, vector<string> &rows, bool &receiver_closed) {
			GatherStream stream(2, 1 << 20,
			                    make_uniq<OrderedMerge>(vector<string> {"local-0", "local-1"}, 1, limit, offset));
			vector<int64_t> even, odd;
			for (int64_t k = 0; k < 5000; k += 2) {
				even.push_back(k);
				odd.push_back(k + 1);
			}
			auto push = [&](const string &worker, const vector<int64_t> &keys) {
				for (idx_t begin = 0; begin < keys.size(); begin += STANDARD_VECTOR_SIZE) {
					vector<int64_t> part;
					for (idx_t i = begin; i < MinValue<idx_t>(begin + STANDARD_VECTOR_SIZE, keys.size()); i++) {
						part.push_back(keys[i]);
					}
					WorkerEvent event;
					event.node_id = worker;
					event.chunk = MakeOrderedRows(part);
					bool full = false;
					if (!stream.PushLocal(
					        std::move(event), [] {}, full)) {
						return;
					}
				}
				WorkerEvent end;
				end.node_id = worker;
				end.kind = WorkerEventKind::END_OF_STREAM;
				stream.Finish(std::move(end));
			};
			push("local-0", even);
			push("local-1", odd);
			auto ok = DrainMerged(stream, rows);
			receiver_closed = stream.Receiver()->IsClosed();
			return ok;
		};
		vector<string> all;
		bool closed = false;
		Require(merged(0, 0, all, closed) && all.size() == 5000 && !closed,
		        "a merge without a limit did not end in order");
		bool in_order = true;
		for (idx_t i = 0; i < all.size(); i++) {
			in_order = in_order && all[i] == "row " + std::to_string(i);
		}
		Require(in_order, "the rows of two workers were not merged in the order of their keys");
		vector<string> page;
		Require(merged(5, 2999, page, closed) &&
		            page == vector<string> {"row 2999", "row 3000", "row 3001", "row 3002", "row 3003"} && closed,
		        "a merge with a limit and an offset returned other rows, or did not close its receiver");

		GatherStream stream(2, 1 << 20, make_uniq<OrderedMerge>(vector<string> {"q/0/n1", "local-0"}, 1, 0, 0));
		stream.NameSender("q/0/n1", "n1", optional_idx(0));
		auto encoded = [](const vector<int64_t> &keys) {
			vector<unique_ptr<DataChunk>> chunks;
			chunks.push_back(MakeOrderedRows(keys));
			return EncodeBatch(chunks, false);
		};
		stream.Receiver()->Enqueue(
		    "q/0/n1", encoded({100}), [](bool) {}, optional_idx(0));
		Require(stream.ForgetIfUndelivered("q/0/n1"), "a worker none of whose rows were read could not be replaced");
		stream.NameSender("q/0/n2~1", "n2~1", optional_idx(0));
		stream.Receiver()->Enqueue(
		    "q/0/n2~1", encoded({0, 2}), [](bool) {}, optional_idx(0));
		WorkerEvent end;
		end.node_id = "q/0/n2~1";
		end.kind = WorkerEventKind::END_OF_STREAM;
		stream.Receiver()->Finish("q/0/n2~1", std::move(end));
		WorkerEvent local;
		local.node_id = "local-0";
		local.chunk = MakeOrderedRows({1, 3});
		bool full = false;
		stream.PushLocal(
		    std::move(local), [] {}, full);
		for (auto worker : {"n2~1", "local-0"}) {
			WorkerEvent worker_end;
			worker_end.node_id = worker;
			worker_end.kind = WorkerEventKind::END_OF_STREAM;
			stream.Finish(std::move(worker_end));
		}
		vector<string> taken_over;
		Require(DrainMerged(stream, taken_over) && taken_over == vector<string> {"row 0", "row 1", "row 2", "row 3"},
		        "the slot of a lost worker was not read from the one that took over");
		checks += 5;
	}

	// BROADCAST: every receiver gets every row, from four threads at once, two in this process and two behind a
	// server; the batches are encoded once and sent to each of those two. A receiver that closes gets no more rows
	// and the others go on; once none is left the producer stops.
	{
		const idx_t threads = 4;
		const idx_t chunks_per_thread = 20;
		const idx_t rows_per_chunk = 1000;
		const idx_t total = threads * chunks_per_thread * rows_per_chunk;
		auto &db = DatabaseInstance::GetDatabase(context);
		auto registry = make_shared_ptr<ReceiverRegistry>();
		RpcServer server(
		    db, "127.0.0.1", 0, "selftest-receiver", []() { return vector<std::pair<string, int64_t>>(); }, registry);
		auto counters = make_shared_ptr<ServerCounters>();
		const auto graph_id = UUID::ToString(UUID::GenerateRandomUUID());
		vector<shared_ptr<ReceiveQueue>> queues;
		vector<shared_ptr<BucketSink>> sinks;
		vector<ReceiverKey> keys;
		for (idx_t t = 0; t < 4; t++) {
			queues.push_back(make_shared_ptr<ReceiveQueue>(1, 64 * 1024));
			if (t < 2) {
				sinks.push_back(MakeLocalSink(queues[t], "w1"));
				continue;
			}
			keys.push_back({graph_id, ExchangeReceiverId(0, t)});
			registry->Register(keys.back(), queues[t]);
			auto buffer = make_shared_ptr<SendBuffer>(server.Address(), keys.back(), "w1", 64 * 1024);
			sinks.push_back(MakeBatchSink(std::move(buffer), counters));
		}
		Require(!sinks[0]->TakesBatches() && sinks[2]->TakesBatches(), "a sink takes what it should not");
		BroadcastConsumer broadcast(sinks, WireCompression::LZ4, 4096, counters);
		vector<vector<int64_t>> keys_read(queues.size());
		atomic<bool> failed {false};
		vector<std::thread> readers;
		for (idx_t t = 0; t < queues.size(); t++) {
			readers.emplace_back([&, t]() {
				if (!DrainKeys(*queues[t], keys_read[t])) {
					failed = true;
				}
			});
		}
		vector<std::thread> producers;
		for (idx_t p = 0; p < threads; p++) {
			producers.emplace_back([&, p]() {
				auto state = broadcast.MakeLocal();
				for (idx_t c = 0; c < chunks_per_thread && !failed; c++) {
					auto chunk = MakeKeys(int64_t((p * chunks_per_thread + c) * rows_per_chunk), rows_per_chunk);
					if (!OfferUntilTaken(broadcast, *chunk, state.get())) {
						failed = true;
					}
				}
				broadcast.Combine(*state);
			});
		}
		for (auto &thread : producers) {
			thread.join();
		}
		auto flushed = broadcast.Flush();
		if (!flushed) {
			for (auto &queue : queues) {
				queue->Close(string());
			}
		}
		auto done = make_shared_ptr<Gate>();
		broadcast.Finish(EndEvent(WorkerEventKind::END_OF_STREAM), done->Callback(done));
		for (auto &thread : readers) {
			thread.join();
		}
		Require(done->Wait(std::chrono::steady_clock::now() + std::chrono::seconds(60)),
		        "the end of a broadcast was not delivered");
		for (auto &key : keys) {
			registry->Close(key, string());
		}
		Require(flushed && !failed && broadcast.RowsOut() == total, "a broadcast did not deliver its rows");
		for (auto &read : keys_read) {
			std::sort(read.begin(), read.end());
			bool every = read.size() == total;
			for (idx_t i = 0; every && i < total; i++) {
				every = read[i] == int64_t(i);
			}
			Require(every,
			        "a receiver of a broadcast got " + std::to_string(read.size()) + " rows, not every row once");
		}
		Require(broadcast.BatchesEncoded() > 1 && counters->data_batches == int64_t(2 * broadcast.BatchesEncoded()),
		        "the batches of a broadcast were not encoded once for the receivers behind a server: " +
		            std::to_string(broadcast.BatchesEncoded()) + " encoded, " +
		            std::to_string(counters->data_batches.load()) + " sent");
		Require(broadcast.BytesOut() >= total * sizeof(int64_t), "the bytes of a broadcast were not counted once");

		auto open = make_shared_ptr<ReceiveQueue>(1, 1 << 20);
		auto closing = make_shared_ptr<ReceiveQueue>(1, 1 << 20);
		vector<shared_ptr<BucketSink>> two {MakeLocalSink(open, "w1"), MakeLocalSink(closing, "w1")};
		BroadcastConsumer partial(two, WireCompression::NONE, 4096, nullptr);
		closing->Close(string());
		auto signal = make_shared_ptr<ProbeSignal>();
		InterruptState interrupt {weak_ptr<InterruptDoneSignalState>(signal)};
		idx_t bucket = 9;
		string error = "?";
		Require(partial.Offer(*MakeKeys(0, 100), interrupt) == ChunkOffer::ACCEPTED && partial.Flush() &&
		            !partial.Refused(bucket, error),
		        "a receiver of a broadcast that closed stopped the producer");
		WorkerEvent event;
		Require(open->TryNext(event, [] {}) == StreamPoll::EVENT && event.chunk && event.chunk->size() == 100,
		        "the receiver that is still read did not get its rows");
		open->Close(string());
		Require(partial.Offer(*MakeKeys(0, 100), interrupt) == ChunkOffer::STOP && partial.Refused(bucket, error) &&
		            error.empty(),
		        "a broadcast whose receivers have all closed was not stopped");
		checks += 8;
	}

	// The input of a consuming stage: an interruption a producer ended with waits for the error that may have
	// caused it, and comes when every producer has ended without one; rows are counted; Cancel closes the
	// receiver, which then refuses rows and leaves a tombstone.
	{
		auto registry = make_shared_ptr<ReceiverRegistry>();
		auto interrupted = [](const string &sender) {
			WorkerEvent end;
			end.node_id = sender;
			end.kind = WorkerEventKind::EXCEPTION;
			end.exception_type = EnumUtil::ToString(ExceptionType::INTERRUPT);
			end.message = "skein: the exchange was cancelled";
			return end;
		};
		auto push = [](ReceiveQueue &queue, const string &sender, idx_t rows) {
			WorkerEvent event;
			event.node_id = sender;
			event.kind = WorkerEventKind::DATA;
			event.chunk = MakeKeys(0, rows);
			bool full;
			return queue.PushLocal(
			    std::move(event), [] {}, full);
		};
		for (bool cause : {true, false}) {
			ReceiverKey key {UUID::ToString(UUID::GenerateRandomUUID()), ExchangeReceiverId(0, 0)};
			auto queue = make_shared_ptr<ReceiveQueue>(3, 1 << 20);
			registry->Register(key, queue);
			auto input = MakeReceiverInput(registry, key, queue, {"w0", "w1", "w2"});
			auto &stream = input->Start(context);
			queue->Finish("a", interrupted("a"));
			push(*queue, "b", 10);
			if (cause) {
				queue->Finish("c", EndEvent(WorkerEventKind::EXCEPTION, "boom"));
			} else {
				queue->Finish("c", EndEvent(WorkerEventKind::END_OF_STREAM));
				queue->Finish("b", EndEvent(WorkerEventKind::END_OF_STREAM));
			}
			WorkerEvent event;
			Require(NextEvent(stream, event) == StreamPoll::EVENT && event.kind == WorkerEventKind::EXCEPTION,
			        "the input did not fail");
			if (cause) {
				Require(event.message == "boom", "an interruption came before its cause: " + event.message);
			} else {
				Require(event.message == "skein: the exchange was cancelled" &&
				            NextEvent(stream, event) == StreamPoll::CLOSED,
				        "the interruption did not come once every producer had ended: " + event.message);
			}
			input->Cancel();
			bool closed = false;
			Require(!registry->Find(key, closed) && closed && queue->IsClosed() && !push(*queue, "b", 1),
			        "Cancel did not close the receiver");
		}

		ReceiverKey key {UUID::ToString(UUID::GenerateRandomUUID()), ExchangeReceiverId(0, 0)};
		auto queue = make_shared_ptr<ReceiveQueue>(2, 1 << 20);
		registry->Register(key, queue);
		auto input = MakeReceiverInput(registry, key, queue, {"w0", "w1"});
		auto &stream = input->Start(context);
		push(*queue, "a", 7);
		push(*queue, "b", 5);
		queue->Finish("a", EndEvent(WorkerEventKind::END_OF_STREAM));
		queue->Finish("b", EndEvent(WorkerEventKind::END_OF_STREAM));
		idx_t rows = 0;
		while (true) {
			WorkerEvent event;
			auto poll = NextEvent(stream, event);
			if (poll != StreamPoll::EVENT) {
				Require(poll == StreamPoll::CLOSED, "the input did not end");
				break;
			}
			Require(event.kind == WorkerEventKind::DATA, "an end in order reached the stage");
			rows += event.chunk->size();
		}
		Require(rows == 12 && input->RowsIn() == 12, "the input lost or miscounted rows");
		input->Cancel();
		checks += 7;
	}

	// A receiver is named by the exchange and the consumer task, a producer sends as its task. The receiver of an
	// exchange two tasks produce ends once both have ended, a second end of one task not counting; the stage that
	// reads it sees each task as the worker that runs it.
	{
		Require(ExchangeReceiverId(0, 1) == "ex-0-task-1" && ExchangeReceiverId(3, 0) == "ex-3-task-0" &&
		            ExchangeSenderId(2) == "task-2",
		        "a receiver or sender is named " + ExchangeReceiverId(0, 1) + ", " + ExchangeSenderId(2));
		auto registry = make_shared_ptr<ReceiverRegistry>();
		ReceiverKey key {UUID::ToString(UUID::GenerateRandomUUID()), ExchangeReceiverId(0, 1)};
		auto queue = make_shared_ptr<ReceiveQueue>(2, 1 << 20);
		registry->Register(key, queue);
		auto input = MakeReceiverInput(registry, key, queue, {"w0", "w1"});
		auto &stream = input->Start(context);
		auto end = [](idx_t task, WorkerEventKind kind) {
			auto event = EndEvent(kind, "boom");
			event.node_id = ExchangeSenderId(task);
			return event;
		};
		queue->Finish(ExchangeSenderId(0), end(0, WorkerEventKind::END_OF_STREAM));
		queue->Finish(ExchangeSenderId(0), end(0, WorkerEventKind::END_OF_STREAM));
		WorkerEvent event;
		Require(queue->OpenSenders() == 1 && stream.TryNext(event, [] {}) == StreamPoll::PENDING,
		        "two ends of one task ended a receiver of two");
		queue->Finish(ExchangeSenderId(1), end(1, WorkerEventKind::EXCEPTION));
		Require(NextEvent(stream, event) == StreamPoll::EVENT && event.kind == WorkerEventKind::EXCEPTION &&
		            event.node_id == "w1",
		        "the end of task 1 did not come as worker w1: " + event.node_id);
		Require(queue->OpenSenders() == 0 && NextEvent(stream, event) == StreamPoll::CLOSED,
		        "the receiver did not end once both tasks had");
		input->Cancel();
		checks += 4;
	}

	// A stage graph that this build cannot run, or that does not hold together, is refused before anything is
	// registered: the fields of a later build, placements other than SOURCE, FIXED and SINGLE, a SINGLE stage that
	// is not one task on one of the nodes or reads a HASH, and exchanges that do not agree with the stages that
	// write and read them.
	{
		auto base = SampleGraph(3, {{"w0", string()}, {"w1", string()}}, "w0", 0);
		CheckStageGraph(base);
		auto refused = [&](const StageGraph &bad) {
			try {
				CheckStageGraph(bad);
			} catch (InvalidInputException &ex) {
				return ErrorData(ex).RawMessage();
			}
			return string("it was taken");
		};
		auto expect = [&](const StageGraph &bad, const string &message, const string &what) {
			auto got = refused(bad);
			Require(got.find(message) != string::npos, what + ": " + got);
		};
		auto graph = base;
		graph.exchanges[0].kind = ExchangeKind::BROADCAST;
		expect(graph, "exchange 0 of graph " + graph.graph_id + " is a BROADCAST with keys",
		       "a BROADCAST with keys was taken");
		graph.exchanges[0].keys.clear();
		graph.exchanges[0].max_bytes = 1000;
		CheckStageGraph(graph);
		// a SOURCE stage reads a BROADCAST: stage 1 scans and joins what stage 0 sends every task
		graph = base;
		graph.exchanges[0].kind = ExchangeKind::BROADCAST;
		graph.exchanges[0].keys.clear();
		graph.exchanges[0].consumer = 1;
		graph.exchanges[0].max_bytes = 1000;
		graph.stages[1].inputs = {0};
		graph.stages[2].inputs = {1};
		CheckStageGraph(graph);
		auto source_reads = graph;
		source_reads.task = -1;
		expect(source_reads, "stage 1 of graph " + graph.graph_id + " is a SOURCE that reads an exchange",
		       "a worker without a task took a SOURCE stage that reads an exchange");
		// and not a HASH, of which a task gets the rows of a part of the workers
		graph.exchanges[0].kind = ExchangeKind::HASH;
		graph.exchanges[0].keys = {0};
		graph.exchanges[0].max_bytes = 0;
		expect(graph, "stage 1 of graph " + graph.graph_id + " is a SOURCE and reads exchange 0, a HASH",
		       "a SOURCE stage read a HASH");
		graph = base;
		graph.exchanges[0].max_bytes = 1;
		expect(graph, "exchange 0 of graph " + graph.graph_id + " is a HASH with a size limit",
		       "a HASH with a size limit was taken");
		graph = base;
		graph.exchanges[1].order = {{0, OrderType::ASCENDING, OrderByNullType::NULLS_LAST}};
		expect(graph, "is a HASH that keeps an order: this build keeps the order of the GATHER only",
		       "an order was taken");
		graph = base;
		graph.exchanges[0].limit = 10;
		expect(graph, "this build stops early only on an ordered GATHER", "a limit was taken");
		graph = base;
		graph.exchanges[0].offset = 1;
		expect(graph, "this build stops early only on an ordered GATHER", "an offset was taken");
		// the GATHER keeps an order, and stops at its limit, of a column the last stage has
		graph = base;
		graph.exchanges[2].limit = 10;
		expect(graph, "this build stops early only on an ordered GATHER", "a limit of an unordered GATHER was taken");
		graph.exchanges[2].order = {{0, OrderType::ASCENDING, OrderByNullType::NULLS_LAST}};
		graph.exchanges[2].offset = 5;
		CheckStageGraph(graph);
		graph.exchanges[2].order[0].column = 9;
		expect(graph, "is ordered by column 9 and has 1 columns", "an order by a column the stage lacks was taken");
		graph = base;
		graph.exchanges[2].max_bytes = 1;
		expect(graph, "is a GATHER with a size limit: this build limits BROADCAST exchanges only",
		       "a size limit was taken");
		// a SINGLE stage on w1 reads a GATHER of each SOURCE stage
		graph = base;
		graph.stages[2].placement = Placement::SINGLE;
		graph.stages[2].task_count = 1;
		graph.stages[2].node = 1;
		for (idx_t e = 0; e < 2; e++) {
			graph.exchanges[e].kind = ExchangeKind::GATHER;
			graph.exchanges[e].keys.clear();
		}
		CheckStageGraph(graph);
		auto single = graph;
		// such a GATHER keeps an order too, by one column the stage that writes it has; it stops at no limit
		graph.exchanges[0].order = {{0, OrderType::ASCENDING, OrderByNullType::NULLS_LAST}};
		CheckStageGraph(graph);
		graph.exchanges[0].limit = 10;
		expect(graph, "this build stops early only on an ordered GATHER to the initiator",
		       "a limit of an ordered GATHER to a stage was taken");
		graph.exchanges[0].limit = 0;
		graph.exchanges[0].order[0].column = 9;
		expect(graph, "is ordered by column 9 and has 1 columns",
		       "an order of a GATHER to a stage by a column its producer lacks was taken");
		graph.exchanges[0].order = {{0, OrderType::ASCENDING, OrderByNullType::NULLS_LAST},
		                            {0, OrderType::DESCENDING, OrderByNullType::NULLS_LAST}};
		expect(graph, "is ordered by 2 columns", "an order by two columns was taken");
		graph = single;
		graph.stages[2].node = 2;
		expect(graph, "stage 2 of graph " + graph.graph_id + " is a SINGLE on node 2, and the graph has 2 nodes",
		       "a SINGLE stage on a node the graph does not have was taken");
		graph = single;
		graph.stages[2].task_count = 2;
		expect(graph, "stage 2 of graph " + graph.graph_id + " is a SINGLE of 2 tasks, not one",
		       "a SINGLE stage of two tasks was taken");
		graph = single;
		graph.exchanges[0].kind = ExchangeKind::HASH;
		graph.exchanges[0].keys = {0};
		expect(graph, "stage 2 of graph " + graph.graph_id + " is a SINGLE and reads exchange 0, a HASH",
		       "a SINGLE stage read a HASH");
		graph = single;
		graph.exchanges[0].keys = {0};
		expect(graph, "exchange 0 of graph " + graph.graph_id + " is a GATHER with keys",
		       "a GATHER with keys was taken");
		graph = single;
		graph.stages[2].node = 0;
		graph.task = -1;
		expect(graph, "stage 2 of graph " + graph.graph_id + " is a SINGLE on worker w0, which runs no task",
		       "a SINGLE stage on a worker without a task was taken");
		// (a BROADCAST to the one task is all of it too)
		graph = single;
		graph.exchanges[1].kind = ExchangeKind::BROADCAST;
		CheckStageGraph(graph);
		graph = base;
		graph.stages[0].placement = Placement::INITIATOR;
		expect(graph, "runs on INITIATOR: this build runs SOURCE, FIXED and SINGLE stages only",
		       "an INITIATOR stage was taken");
		graph = base;
		graph.stages[0].outputs.clear();
		expect(graph, "stage 0 of graph " + graph.graph_id + " writes no exchange",
		       "a stage that writes nothing was taken");
		graph = base;
		graph.stages[1].outputs = {1, 1};
		expect(graph, "stage 1 of graph " + graph.graph_id + " writes exchange 1 twice",
		       "a stage that writes an exchange twice was taken");
		// the exchanges and the stages tell the same: who writes it, who reads it
		graph = base;
		graph.stages[1].outputs = {0};
		expect(graph, "stage 1 of graph " + graph.graph_id + " writes exchange 0, which another stage writes",
		       "a stage wrote the exchange of another");
		graph = base;
		graph.exchanges[0].consumer = 1;
		expect(graph, "stage 2 of graph " + graph.graph_id + " reads exchange 0, which goes elsewhere",
		       "a stage read an exchange that goes to another");
		graph = base;
		graph.stages[2].inputs = {1};
		expect(graph, "exchange 0 of graph " + graph.graph_id + " is read by stage 2, which does not read it once",
		       "an exchange its consumer does not read was taken");
		// an exchange is numbered apart from the stage that writes it
		graph = base;
		graph.stages[0].outputs = {1};
		graph.stages[1].outputs = {0};
		graph.exchanges[0].producer = 1;
		graph.exchanges[1].producer = 0;
		CheckStageGraph(graph);
		graph.exchanges[1].producer = 1;
		expect(graph, "stage 0 of graph " + graph.graph_id + " writes exchange 1, which another stage writes",
		       "an exchange written by a stage that does not list it was taken");
		// stage 0 reads what stage 1 writes
		graph = base;
		graph.stages[0].placement = Placement::FIXED;
		graph.stages[0].inputs = {1};
		graph.stages[2].inputs = {0};
		graph.exchanges[1].consumer = 0;
		expect(graph, "exchange 1 of graph " + graph.graph_id + " is read by stage 0, which is not after stage 1",
		       "a stage read a later one");
		graph = base;
		graph.exchanges[0].keys.clear();
		expect(graph, "exchange 0 of graph " + graph.graph_id + " is a HASH: one a stage reads is a HASH with keys",
		       "an exchange without keys was read");
		graph = base;
		graph.exchanges[1].kind = ExchangeKind::GATHER;
		graph.exchanges[1].keys.clear();
		expect(graph,
		       "exchange 1 of graph " + graph.graph_id +
		           " is a GATHER to stage 2, a FIXED stage: a GATHER goes to the initiator or to a SINGLE stage",
		       "a GATHER was read by a FIXED stage");
		graph = base;
		graph.exchanges[2].kind = ExchangeKind::HASH;
		graph.exchanges[2].keys = {0};
		expect(graph,
		       "exchange 2 of graph " + graph.graph_id +
		           " goes to the initiator from stage 2: only the GATHER of the last stage does",
		       "the last stage wrote a HASH");
		graph = base;
		graph.exchanges[2].consumer = 1;
		expect(graph, "graph " + graph.graph_id + " has 0 exchanges to the initiator, not one",
		       "the rows of the last stage went to a stage");
		// only the last stage writes to the initiator
		graph = base;
		graph.exchanges[1].kind = ExchangeKind::GATHER;
		graph.exchanges[1].keys.clear();
		graph.exchanges[1].consumer = INITIATOR_STAGE;
		graph.stages[2].inputs = {0};
		graph.stages[2].outputs = {2};
		expect(graph, "graph " + graph.graph_id + " has 2 exchanges to the initiator, not one",
		       "two exchanges to the initiator were taken");
		graph = base;
		graph.exchanges[0].keys = {1};
		expect(graph, "exchange 0 of graph " + graph.graph_id + " has key 1 and 1 columns",
		       "a key the stage does not return was taken");
		graph = base;
		graph.stages[1].task_count = 1;
		expect(graph,
		       "stage 1 of graph " + graph.graph_id +
		           " is a SOURCE of 1 tasks and the graph has 2 nodes: a SOURCE "
		           "stage runs a task on every node",
		       "a SOURCE stage with fewer tasks than nodes was taken");
		// a FIXED stage runs on the first nodes, as many as it has tasks
		graph = base;
		graph.stages[2].task_count = 1;
		CheckStageGraph(graph);
		Require(RunsStage(graph, 2, 0) && StagesRunBy(graph, 0) == 3 && StagesRunBy(graph, 1) == 2,
		        "a FIXED stage of one task did not run on the first node only");
		graph.task = 1;
		graph.worker_id = "w1";
		CheckStageGraph(graph);
		Require(!RunsStage(graph, 2, 1) && RunsStage(graph, 0, 1), "the second node ran a FIXED stage of one task");
		graph = base;
		graph.stages[2].task_count = 3;
		expect(graph,
		       "stage 2 of graph " + graph.graph_id +
		           " has 3 tasks and the graph 2 nodes: a FIXED stage runs in 1 "
		           "to 2 tasks",
		       "a FIXED stage with more tasks than nodes was taken");
		graph.stages[2].task_count = 0;
		expect(graph, "stage 2 of graph " + graph.graph_id + " has 0 tasks", "a FIXED stage of no task was taken");
		graph = base;
		graph.stages[0].inputs = {0};
		expect(graph, "stage 0 of graph " + graph.graph_id + " reads exchange 0, which goes elsewhere",
		       "a SOURCE stage read its own exchange");
		graph = base;
		graph.nodes.push_back({"w1", string()});
		expect(graph, "lists producer w1 twice", "a node listed twice was taken");
		graph = base;
		graph.task = 1;
		expect(graph, "has task 1 run by w1, not by worker w0", "a worker ran the task of another");
		graph = base;
		graph.stages.pop_back();
		expect(graph, "exchange 0 of graph " + graph.graph_id + " is read by no stage",
		       "an exchange of a stage the graph does not have was taken");
		graph = SampleGraph(1, {{"w0", string()}}, "w0", 0);
		expect(graph, "has 1 stages", "a graph of one stage was taken");
		checks += 45;
	}

	// Whether the stages link their joins to their scans travels with the graph, and is written only when set: a
	// graph without it reads as it did before there was one.
	{
		SubqueryRequest request;
		request.query_id = "q";
		request.initial_query_id = "q";
		request.graph = make_uniq<StageGraph>(SampleGraph(2, {{"w0", string()}, {"w1", string()}}, "w0", 0));
		const auto without = EncodeSubquery(request);
		auto back = DecodeSubquery(without);
		Require(back.graph && !back.graph->join_filters && *back.graph == *request.graph,
		        "a graph without join filters did not come back as it was");
		request.graph->join_filters = true;
		const auto with = EncodeSubquery(request);
		back = DecodeSubquery(with);
		Require(back.graph && back.graph->join_filters && *back.graph == *request.graph,
		        "a graph with join filters did not come back with them");
		Require(with.size() > without.size(), "a graph without join filters wrote them");
		auto unset = *request.graph;
		unset.join_filters = false;
		Require(!(unset == *request.graph), "graphs that differ in their join filters compared equal");
		checks += 4;
	}

	// The runtime filters of a graph and the stages that wait for them travel with it, and are written only when
	// set: a graph without them reads as it did before there were any.
	{
		SubqueryRequest request;
		request.query_id = "q";
		request.initial_query_id = "q";
		request.graph = make_uniq<StageGraph>(SampleGraph(3, {{"w0", string()}, {"w1", string()}}, "w0", 0));
		const auto without = EncodeSubquery(request);
		auto back = DecodeSubquery(without);
		Require(back.graph && back.graph->filters.empty() && back.graph->filter_wait_ms == 0 &&
		            back.graph->stages[0].start_after.empty() && *back.graph == *request.graph,
		        "a graph without runtime filters did not come back as it was");
		RuntimeFilterSpec filter;
		filter.exchange = 1;
		filter.columns = {0};
		filter.stage = 0;
		filter.scan_table_index = 7;
		filter.scan_columns = {ColumnIndex(3, {ColumnIndex(1)})};
		filter.scan_positions = {2};
		request.graph->filters.push_back(filter);
		request.graph->stages[0].start_after = {0};
		request.graph->filter_wait_ms = 250;
		CheckStageGraph(*request.graph);
		const auto with = EncodeSubquery(request);
		back = DecodeSubquery(with);
		Require(back.graph && *back.graph == *request.graph && back.graph->filters.size() == 1 &&
		            back.graph->filters[0].scan_columns[0] == ColumnIndex(3, {ColumnIndex(1)}) &&
		            back.graph->filters[0].scan_table_index == 7 &&
		            back.graph->filters[0].scan_positions == vector<idx_t> {2} &&
		            back.graph->stages[0].start_after == vector<idx_t> {0} && back.graph->filter_wait_ms == 250,
		        "a graph with runtime filters did not come back with them");
		Require(with.size() > without.size(), "a graph without runtime filters wrote them");
		auto other = *request.graph;
		other.filters[0].scan_columns = {ColumnIndex(3)};
		Require(!(other == *request.graph), "graphs that differ in the columns of a filter compared equal");
		other = *request.graph;
		other.filters[0].scan_positions = {1};
		Require(!(other == *request.graph), "graphs that differ in the positions of a filter compared equal");
		other = *request.graph;
		other.stages[0].start_after.clear();
		Require(!(other == *request.graph), "graphs that differ in what a stage waits for compared equal");
		checks += 6;
	}

	// A filter that is not one of the graph, or does not go from an exchange a stage reads to the scan of another
	// SOURCE stage, and a stage that waits for a filter that is not there or is not its own, are refused.
	{
		auto base = SampleGraph(3, {{"w0", string()}, {"w1", string()}}, "w0", 0);
		RuntimeFilterSpec filter;
		filter.exchange = 1;
		filter.columns = {0};
		filter.stage = 0;
		filter.scan_columns = {ColumnIndex(2)};
		filter.scan_positions = {0};
		base.filters.push_back(filter);
		base.stages[0].start_after = {0};
		CheckStageGraph(base);
		auto expect = [&](const StageGraph &bad, const string &message, const string &what) {
			string got = "it was taken";
			try {
				CheckStageGraph(bad);
			} catch (InvalidInputException &ex) {
				got = ErrorData(ex).RawMessage();
			}
			Require(got.find(message) != string::npos, what + ": " + got);
		};
		const auto id = base.graph_id;
		auto graph = base;
		graph.stages[0].start_after = {1};
		expect(graph, "stage 0 of graph " + id + " starts after filter 1, and the graph has 1 filters",
		       "a stage that waits for a filter that is not there was taken");
		graph = base;
		graph.stages[0].start_after = {0, 0};
		expect(graph, "stage 0 of graph " + id + " starts after filter 0 twice", "a stage that waits twice was taken");
		graph = base;
		graph.stages[1].start_after = {0};
		expect(graph, "stage 1 of graph " + id + " starts after filter 0, which filters stage 0",
		       "a stage that waits for the filter of another was taken");
		graph = base;
		graph.filters[0].exchange = 2;
		expect(graph, "filter 0 of graph " + id + " is collected from exchange 2, which no stage of the 3 reads",
		       "a filter from the exchange to the initiator was taken");
		graph.filters[0].exchange = 5;
		expect(graph, "filter 0 of graph " + id + " is collected from exchange 5",
		       "a filter from an exchange that is not there was taken");
		graph = base;
		graph.filters[0].stage = 1;
		graph.stages[0].start_after.clear();
		graph.stages[1].start_after = {0};
		expect(graph, "filter 0 of graph " + id + " filters stage 1: a filter goes to a SOURCE stage other than",
		       "a filter of the stage that writes its exchange was taken");
		graph.filters[0].stage = 2;
		graph.stages[1].start_after.clear();
		graph.stages[2].start_after = {0};
		expect(graph, "filter 0 of graph " + id + " filters stage 2", "a filter of a FIXED stage was taken");
		graph = base;
		graph.filters[0].columns = {3};
		expect(graph, "filter 0 of graph " + id + " has key 3", "a filter of a key that is not there was taken");
		graph.filters[0].columns = {0, 0};
		expect(graph, "filter 0 of graph " + id + " has 2 keys and 1 columns of the scan",
		       "a filter whose keys are not those of the scan was taken");
		graph = base;
		graph.filters[0].scan_positions = {0, 1};
		expect(graph, "filter 0 of graph " + id + " has 1 keys and 1 columns of the scan",
		       "a filter whose keys are not at as many positions of the scan was taken");
		graph = base;
		graph.filters[0].id = 4;
		expect(graph, "filter 4 of graph " + id + " is at position 0", "a filter out of place was taken");
		checks += 11;
	}

	// The filters a stage is released with survive their encoding; bytes that are none are refused.
	{
		Connection connection(DatabaseInstance::GetDatabase(context));
		auto &own = *connection.context;
		TableFilterSet filters;
		filters.PushFilter(ProjectionIndex(1), ExpressionFilter::CreateComparisonFilter(
		                                           ExpressionType::COMPARE_GREATERTHANOREQUALTO, Value::BIGINT(40)));
		filters.PushFilter(ProjectionIndex(2), ExpressionFilter::CreateComparisonFilter(
		                                           ExpressionType::COMPARE_LESSTHANOREQUALTO, Value("zz")));
		unique_ptr<TableFilterSet> decoded;
		own.RunFunctionInTransaction([&]() { decoded = DecodeFilters(own, EncodeFilters(filters)); });
		auto describe = [](const TableFilterSet &set) {
			string result;
			for (auto &entry : set) {
				result += std::to_string(entry.GetIndex().GetIndex()) + ": " +
				          ExpressionFilter::GetExpressionFilter(entry.Filter(), "selftest").expr->ToString() + "; ";
			}
			return result;
		};
		Require(decoded && decoded->FilterCount() == 2 && describe(*decoded) == describe(filters),
		        "the filters of a release did not survive their encoding: " + describe(filters) + "became " +
		            (decoded ? describe(*decoded) : string("nothing")));
		bool refused = false;
		try {
			own.RunFunctionInTransaction([&]() { DecodeFilters(own, string()); });
		} catch (std::exception &) {
			refused = true;
		}
		Require(refused, "no filters were read from nothing");
		checks += 2;
	}

	// What the rows of a build side give a filter: the range of each key and its values, only of rows whose keys are
	// all there; what several tasks collected is merged, the values given up once there are too many; it survives
	// its encoding; the filters made of it keep the rows of the range or of the values, none when there was no row.
	{
		auto ints = [](const vector<Value> &values) {
			return MakeChunk({LogicalType::INTEGER}, {values});
		};
		auto a = CollectedFilter::Empty(1, 3);
		a.Add(*ints({Value::INTEGER(5), Value(LogicalType::INTEGER), Value::INTEGER(3), Value::INTEGER(9),
		             Value::INTEGER(3)}),
		      {0});
		Require(a.rows == 4 && a.min[0] == Value::INTEGER(3) && a.max[0] == Value::INTEGER(9) && !a.in_overflow &&
		            a.in.size() == 1 && a.in[0].size() == 3,
		        "the values of a key were not collected: " + std::to_string(a.rows) + " rows, " + a.min[0].ToString() +
		            " to " + a.max[0].ToString());
		auto b = CollectedFilter::Empty(1, 3);
		b.Add(*ints({Value::INTEGER(-2), Value::INTEGER(5)}), {0});
		auto merged = a;
		merged.Merge(b);
		Require(merged.rows == 6 && merged.min[0] == Value::INTEGER(-2) && merged.max[0] == Value::INTEGER(9) &&
		            merged.in_overflow && merged.in.empty(),
		        "the values of two tasks did not merge into a range without values past the limit");
		auto few = CollectedFilter::Empty(1, 3);
		few.Add(*ints({Value::INTEGER(5), Value::INTEGER(3)}), {0});
		few.Merge(a);
		Require(!few.in_overflow && few.in[0].size() == 3 && few.rows == 6,
		        "values both tasks have were counted twice against the limit");
		auto none = CollectedFilter::Empty(2, 3);
		none.Merge(CollectedFilter::Empty(2, 3));
		none.Add(
		    *MakeChunk({LogicalType::INTEGER, LogicalType::VARCHAR},
		               {{Value(LogicalType::INTEGER), Value::INTEGER(1)}, {Value("x"), Value(LogicalType::VARCHAR)}}),
		    {0, 1});
		Require(none.rows == 0 && !none.in_overflow && none.min[0] == Value::INTEGER(1) && none.max[1] == Value("x"),
		        "a row with a NULL key counted, or a key's values were lost with it");
		auto empty = CollectedFilter::Empty(1, 3);
		empty.Merge(CollectedFilter::Empty(1, 3));
		Require(empty.rows == 0 && empty.min[0].IsNull() && !empty.in_overflow,
		        "tasks without rows merged into something");
		auto mixed = CollectedFilter::Empty(2, 50);
		mixed.Add(*MakeChunk({LogicalType::VARCHAR, LogicalType::DATE},
		                     {{Value("pear"), Value("apple")}, {Value::DATE(2024, 3, 1), Value::DATE(2023, 1, 2)}}),
		          {0, 1});
		auto back = CollectedFilter::Decode(mixed.Encode());
		Require(back.rows == 2 && back.min == mixed.min && back.max == mixed.max && back.in == mixed.in &&
		            back.max_in == 50 && back.min[1] == Value::DATE(2023, 1, 2),
		        "collected values did not survive their encoding");
		bool refused = false;
		try {
			CollectedFilter::Decode(string());
		} catch (std::exception &) {
			refused = true;
		}
		Require(refused, "collected values were read from nothing");
		RuntimeFilterSpec spec;
		spec.columns = {0};
		spec.scan_columns = {ColumnIndex(4)};
		spec.scan_positions = {2};
		auto keep = [&](const CollectedFilter &collected, const Value &value) {
			auto filters = FiltersOf(spec, collected, {LogicalType::INTEGER});
			Require(filters && filters->FilterCount() == 1, "not one filter was made of the values of a key");
			bool kept = false;
			for (auto &entry : *filters) {
				Require(entry.GetIndex().GetIndex() == 2, "the filter is not on the position of the scan's column");
				kept = ExpressionFilter::GetExpressionFilter(entry.Filter(), "selftest")
				           .EvaluateWithConstant(context, value);
			}
			return kept;
		};
		Require(keep(a, Value::INTEGER(5)) && !keep(a, Value::INTEGER(4)) && !keep(a, Value::INTEGER(10)) &&
		            !keep(a, Value(LogicalType::INTEGER)),
		        "the filter of a few values keeps others");
		Require(keep(merged, Value::INTEGER(4)) && keep(merged, Value::INTEGER(-2)) &&
		            !keep(merged, Value::INTEGER(10)),
		        "the filter of a range does not keep what is in it");
		Require(!keep(empty, Value::INTEGER(1)) && !keep(empty, Value(LogicalType::INTEGER)),
		        "the filter of a build side without rows keeps a row");
		checks += 10;
	}

	// Merging the values of tasks takes time linear in their number; the values of one task overflowing leave the
	// range of all of them, and the values of the keys of the others are given up with them.
	{
		auto distinct = [](idx_t from, idx_t count) {
			auto result = CollectedFilter::Empty(2, 1000000);
			for (idx_t i = from; i < from + count; i++) {
				result.in[0].insert(Value::BIGINT(NumericCast<int64_t>(i)));
				result.in[1].insert(Value::BIGINT(NumericCast<int64_t>(i % 7)));
			}
			result.rows = count;
			result.min = {Value::BIGINT(NumericCast<int64_t>(from)), Value::BIGINT(0)};
			result.max = {Value::BIGINT(NumericCast<int64_t>(from + count - 1)), Value::BIGINT(6)};
			return result;
		};
		// the fastest of a few merges of two tasks of `count` values each, half of them in both
		auto merge_us = [&](idx_t count) {
			auto left = distinct(0, count);
			auto right = distinct(count / 2, count);
			int64_t best = NumericLimits<int64_t>::Maximum();
			for (idx_t attempt = 0; attempt < 3; attempt++) {
				auto merged = left;
				auto start = std::chrono::steady_clock::now();
				merged.Merge(right);
				auto took =
				    std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - start);
				Require(!merged.in_overflow && merged.in[0].size() == count + count / 2 && merged.in[1].size() == 7,
				        "the values of two tasks did not merge into their union");
				best = MinValue<int64_t>(best, MaxValue<int64_t>(took.count(), 1));
			}
			return best;
		};
		auto small_us = merge_us(20000);
		auto large_us = merge_us(200000);
		// (linear: about 10 times; the merge of lists that compared every value with every other was 100 times)
		Require(large_us < 40 * MaxValue<int64_t>(small_us, 50), "merging 200000 values took " +
		                                                             std::to_string(large_us) + " us, 20000 took " +
		                                                             std::to_string(small_us) + " us");
		auto kept = distinct(0, 5);
		auto overflowed = CollectedFilter::Empty(2, 3);
		overflowed.Add(*MakeChunk({LogicalType::BIGINT, LogicalType::BIGINT},
		                          {{Value::BIGINT(-4), Value::BIGINT(1), Value::BIGINT(2), Value::BIGINT(30)},
		                           {Value::BIGINT(0), Value::BIGINT(1), Value::BIGINT(1), Value::BIGINT(1)}}),
		               {0, 1});
		Require(overflowed.in_overflow && overflowed.rows == 4, "four distinct values of a key fit a limit of three");
		auto back = CollectedFilter::Decode(overflowed.Encode());
		kept.Merge(back);
		Require(kept.in_overflow && kept.in.empty() && kept.rows == 9 && kept.min[0] == Value::BIGINT(-4) &&
		            kept.max[0] == Value::BIGINT(30) && kept.min[1] == Value::BIGINT(0) &&
		            kept.max[1] == Value::BIGINT(6),
		        "the range of the keys was lost with the values of a task that overflowed");
		RuntimeFilterSpec spec;
		spec.columns = {0, 1};
		spec.scan_columns = {ColumnIndex(0), ColumnIndex(1)};
		spec.scan_positions = {0, 1};
		auto filters = FiltersOf(spec, kept, {LogicalType::BIGINT, LogicalType::BIGINT});
		Require(filters && filters->FilterCount() == 2, "no range was made of the keys whose values overflowed");
		for (auto &entry : *filters) {
			auto &filter = ExpressionFilter::GetExpressionFilter(entry.Filter(), "selftest");
			auto low = entry.GetIndex().GetIndex() == 0 ? -4 : 0;
			auto high = entry.GetIndex().GetIndex() == 0 ? 30 : 6;
			Require(filter.EvaluateWithConstant(context, Value::BIGINT(low + 1)) &&
			            filter.EvaluateWithConstant(context, Value::BIGINT(high)) &&
			            !filter.EvaluateWithConstant(context, Value::BIGINT(high + 1)),
			        "the range of a key whose values overflowed does not keep what is in it");
		}
		checks += 5;
	}

	// A bloom filter hits every hash inserted in it; ORed with another it hits those of both; it survives its
	// serialization; one of another size is not ORed in, and a size that is no power of two is refused.
	{
		auto hashes_of = [](const vector<Value> &values) {
			auto chunk = MakeChunk({LogicalType::BIGINT}, {values});
			Vector hashes(LogicalType::HASH, STANDARD_VECTOR_SIZE);
			VectorOperations::Hash(chunk->data[0], hashes, chunk->size());
			return hashes;
		};
		vector<Value> left;
		vector<Value> right;
		vector<Value> absent;
		for (int64_t i = 0; i < 500; i++) {
			left.push_back(Value::BIGINT(i * 7));
			right.push_back(Value::BIGINT(i * 7 + 3));
			absent.push_back(Value::BIGINT(100000 + i));
		}
		auto left_hashes = hashes_of(left);
		auto right_hashes = hashes_of(right);
		auto absent_hashes = hashes_of(absent);
		SelectionVector sel(STANDARD_VECTOR_SIZE);
		idx_t found = 0;
		SkeinBloom a(2048);
		a.Insert(left_hashes, left.size());
		a.Probe(left_hashes, left.size(), sel, found);
		Require(found == left.size() && sel.get_index(0) == 0 && sel.get_index(found - 1) == left.size() - 1,
		        "a bloom filter missed " + std::to_string(left.size() - found) + " of the values inserted in it");
		a.Probe(absent_hashes, absent.size(), sel, found);
		Require(found < absent.size() / 10 && a.FalsePositiveRate(left.size()) < 0.1,
		        "a bloom filter of 32 bits per value took " + std::to_string(found) + " of 500 others for present");
		SkeinBloom b(2048);
		b.Insert(right_hashes, right.size());
		a.Or(b);
		a.Probe(left_hashes, left.size(), sel, found);
		idx_t found_right = 0;
		a.Probe(right_hashes, right.size(), sel, found_right);
		Require(found == left.size() && found_right == right.size(), "two bloom filters ORed missed values of either");
		MemoryStream stream;
		BinarySerializer serializer(stream);
		serializer.Begin();
		a.Serialize(serializer);
		serializer.End();
		stream.Rewind();
		BinaryDeserializer deserializer(stream);
		deserializer.Begin();
		auto back = SkeinBloom::Deserialize(deserializer);
		deserializer.End();
		Require(back == a && back.Bytes() == 2048, "a bloom filter did not survive its serialization");
		bool refused = false;
		try {
			a.Or(SkeinBloom(4096));
		} catch (std::exception &) {
			refused = true;
		}
		Require(refused, "bloom filters of different sizes were ORed");
		refused = false;
		try {
			SkeinBloom odd(100);
		} catch (std::exception &) {
			refused = true;
		}
		Require(refused, "a bloom filter of 100 bytes was made");
		SkeinBloom full(64);
		full.Insert(hashes_of(absent), absent.size());
		Require(full.FalsePositiveRate(absent.size()) > 0.9, "a bloom filter of 64 bytes and 500 values is not full");
		checks += 7;
	}

	// The values a build side gives a filter, once too many, give it bloom filters: of the tasks whose values
	// overflowed, and of those of the others; they survive their encoding; the filter keeps each value and leaves
	// out most others, and survives its encoding to a worker.
	{
		auto ints = [](int64_t from, int64_t count, int64_t step) {
			vector<Value> values;
			for (int64_t i = 0; i < count; i++) {
				values.push_back(Value::INTEGER(NumericCast<int32_t>(from + i * step)));
			}
			return MakeChunk({LogicalType::INTEGER}, {values});
		};
		// (as a FilterCollector reports a task whose values overflowed: the bloom filter has every key besides)
		auto with_bloom = [](DataChunk &rows, idx_t bytes) {
			auto result = CollectedFilter::Empty(1, 10);
			result.Add(rows, {0});
			result.bloom_bytes = bytes;
			result.bloom.push_back(make_shared_ptr<SkeinBloom>(bytes));
			Vector hashes(LogicalType::HASH, MaxValue<idx_t>(rows.size(), STANDARD_VECTOR_SIZE));
			VectorOperations::Hash(rows.data[0], hashes, rows.size());
			result.bloom.back()->Insert(hashes, rows.size());
			return result;
		};
		auto many = with_bloom(*ints(0, 100, 10), 1024);
		Require(many.in_overflow && many.bloom.size() == 1 && !many.bloom_overflow,
		        "the values of a key past the limit gave no bloom filter");
		// (Add collects no bloom filter: rows past the limit are in none, and those of the collection are given up)
		auto added = CollectedFilter::Empty(1, 10, 1024);
		added.Add(*ints(0, 100, 10), {0});
		Require(added.in_overflow && added.bloom_overflow && added.bloom.empty(),
		        "rows in no bloom filter left the bloom filter of their collection standing");
		auto few = CollectedFilter::Empty(1, 10, 1024);
		few.Add(*ints(5, 3, 1000), {0});
		Require(!few.in_overflow && few.bloom.empty(), "the few values of a key gave a bloom filter besides");
		auto merged = CollectedFilter::Decode(few.Encode());
		merged.Merge(CollectedFilter::Decode(many.Encode()));
		Require(merged.in_overflow && merged.bloom.size() == 1 && merged.rows == 103,
		        "the values of two tasks did not merge into a bloom filter");
		// (a copy shares the bloom filters, as a released filter does: a later merge writes to a copy of its own)
		{
			auto shared = merged;
			const SkeinBloom before(*merged.bloom[0]);
			shared.Merge(CollectedFilter::Decode(with_bloom(*ints(5000, 20, 1), 1024).Encode()));
			Require(shared.bloom.size() == 1 && shared.bloom[0] != merged.bloom[0] && *merged.bloom[0] == before &&
			            !(*shared.bloom[0] == before),
			        "a merge wrote to a bloom filter it shared");
		}
		// (a task collects its values without bloom filters and is sent with the size of the filter's)
		auto task = CollectedFilter::Empty(1, 10);
		task.Add(*ints(5, 3, 1000), {0});
		Require(!task.bloom_overflow, "the few values of a task gave up its bloom filter");
		task.bloom_bytes = 1024;
		auto either = CollectedFilter::Decode(task.Encode());
		either.Merge(CollectedFilter::Decode(many.Encode()));
		Require(either.in_overflow && !either.bloom_overflow && either.bloom.size() == 1,
		        "the few values of a task left the bloom filter of the others out");
		RuntimeFilterSpec spec;
		spec.columns = {0};
		spec.scan_columns = {ColumnIndex(0)};
		spec.scan_positions = {0};
		spec.bloom_bytes = 1024;
		auto filters = FiltersOf(spec, merged, {LogicalType::INTEGER});
		Require(filters && filters->FilterCount() == 1, "no filter was made of a bloom filter");
		Connection connection(DatabaseInstance::GetDatabase(context));
		auto &own = *connection.context;
		unique_ptr<TableFilterSet> decoded;
		own.RunFunctionInTransaction([&]() { decoded = DecodeFilters(own, EncodeFilters(*filters)); });
		Require(decoded && decoded->FilterCount() == 1, "the filter of a bloom filter did not survive its encoding");
		idx_t kept_others = 0;
		for (auto &entry : *decoded) {
			auto &filter = ExpressionFilter::GetExpressionFilter(entry.Filter(), "selftest");
			for (int32_t i = 0; i < 1000; i++) {
				const bool present = i % 10 == 0 || i == 5;
				const bool kept = filter.EvaluateWithConstant(own, Value::INTEGER(i));
				Require(kept || !present, "the filter of a bloom filter left out " + std::to_string(i));
				kept_others += kept && !present ? 1 : 0;
			}
		}
		Require(kept_others < 50,
		        "the filter of a bloom filter kept " + std::to_string(kept_others) + " of 899 others");
		auto lost = CollectedFilter::Empty(1, 10, 64);
		lost.Merge(CollectedFilter::Decode(with_bloom(*ints(0, 1000, 1), 64).Encode()));
		Require(lost.in_overflow && lost.bloom_overflow && lost.bloom.empty(),
		        "1000 keys fit a bloom filter of 64 bytes");
		auto back = CollectedFilter::Decode(lost.Encode());
		Require(back.bloom_overflow && back.bloom_bytes == 64, "a bloom filter given up came back");
		checks += 12;
	}

	// A run checks its graph, registers its receiver and the exchange, and gives both up when it goes; a run that
	// is cancelled before it ran does not run.
	{
		auto &db = DatabaseInstance::GetDatabase(context);
		auto receivers = make_shared_ptr<ReceiverRegistry>();
		auto exchanges = ExchangeRegistry::Get(db);
		Require(exchanges.get() == ExchangeRegistry::Get(db).get(), "two exchange registries");
		auto spec = SampleGraph(2, {{"w0", string()}, {"w1", string()}}, "w0", 0);
		SessionSnapshot session;
		ReceiverKey key {spec.graph_id, ExchangeReceiverId(0, 0)};
		auto open_before = exchanges->Size();
		auto twice = spec;
		twice.nodes.push_back({"w1", string()});
		bool refused = false;
		try {
			ExchangeRun run(db, std::move(twice), session, receivers);
		} catch (InvalidInputException &ex) {
			refused = ErrorData(ex).RawMessage().find("lists producer w1 twice") != string::npos;
		}
		bool closed = false;
		Require(refused && exchanges->Size() == open_before && !receivers->Find(key, closed) && !closed,
		        "a run of a graph that cannot run registered something");
		{
			ExchangeRun run(db, spec, session, receivers);
			bool closed = true;
			Require(receivers->Find(key, closed) && !closed && exchanges->Size() == open_before + 1,
			        "the run did not register its receiver and its exchange");
			run.Cancel();
			vector<unique_ptr<Connection>> connections;
			connections.push_back(make_uniq<Connection>(db));
			connections.push_back(make_uniq<Connection>(db));
			auto outcome = run.Run(connections, session, nullptr, nullptr, nullptr);
			Require(!outcome.outcome.ok && outcome.outcome.exception_type == "INTERRUPT",
			        "a cancelled run ran: " + outcome.outcome.message);
		}
		Require(!receivers->Find(key, closed) && closed && exchanges->Size() == open_before,
		        "a run that went left its receiver or its exchange open");
		checks += 4;
	}

	// A SINGLE stage runs as one task on the node the graph names: only that node registers the receiver of the
	// GATHER it reads, and the other workers neither run it nor send anything of it. As the last stage it returns
	// every row from that node; before a FIXED stage it spreads them over its tasks by a HASH. When it fails, every
	// worker ends and nothing stays registered.
	{
		auto &db = DatabaseInstance::GetDatabase(context);
		const idx_t row_count = 30000;
		NoiseFile file(db, row_count);
		vector<SplitDesc> splits;
		auto scan_plan = FileStage(db, file.path, splits);
		Require(!splits.empty(), "test setup: a file without splits");
		const vector<LogicalType> types {LogicalType::BIGINT};
		const vector<ExchangeProducer> nodes {{"w0", string()}, {"w1", string()}, {"w2", string()}};
		const idx_t single_node = 1;
		auto exchanges = ExchangeRegistry::Get(db);
		const auto open_before = exchanges->Size();
		SessionSnapshot session;
		struct SingleWorker {
			unique_ptr<ExchangeRun> run;
			vector<unique_ptr<Connection>> connections;
			shared_ptr<CountingConsumer> rows;
			ExchangeOutcome outcome;
			std::thread thread;
		};
		for (idx_t variant = 0; variant < 3; variant++) {
			// 0: SOURCE -> SINGLE (last); 1: SOURCE -> SINGLE -> FIXED; 2: as 0, the SINGLE stage fails
			const idx_t stage_count = variant == 1 ? 3 : 2;
			StageGraph plan;
			plan.graph_id = UUID::ToString(UUID::GenerateRandomUUID());
			plan.nodes = nodes;
			for (idx_t s = 0; s < stage_count; s++) {
				StageSpec stage;
				stage.plan = s == 0 ? scan_plan : SerializePlan(*MakeExchangeScan(s - 1, types, TableIndex(7)));
				stage.output_types = types;
				stage.placement = s == 0 ? Placement::SOURCE : s == 1 ? Placement::SINGLE : Placement::FIXED;
				stage.task_count = s == 1 ? 1 : nodes.size();
				stage.node = s == 1 ? single_node : 0;
				if (s > 0) {
					stage.inputs = {s - 1};
				}
				stage.outputs = {s};
				plan.stages.push_back(std::move(stage));
				ExchangeSpec exchange;
				exchange.id = s;
				exchange.producer = s;
				if (s + 1 == stage_count) {
					exchange.kind = ExchangeKind::GATHER;
					exchange.consumer = INITIATOR_STAGE;
				} else if (s == 0) {
					exchange.kind = ExchangeKind::GATHER;
					exchange.consumer = 1;
				} else {
					exchange.kind = ExchangeKind::HASH;
					exchange.keys = {0};
					exchange.consumer = s + 1;
				}
				plan.exchanges.push_back(std::move(exchange));
			}
			auto receivers = make_shared_ptr<ReceiverRegistry>();
			vector<unique_ptr<SingleWorker>> workers;
			for (idx_t w = 0; w < nodes.size(); w++) {
				auto own = plan;
				own.worker_id = nodes[w].worker_id;
				own.task = NumericCast<int64_t>(w);
				if (variant == 2 && w == single_node) {
					own.stages[1].output_types[0] = LogicalType::VARCHAR;
				}
				auto worker = make_uniq<SingleWorker>();
				worker->run = make_uniq<ExchangeRun>(db, std::move(own), session, receivers);
				for (idx_t s = 0; s < stage_count; s++) {
					worker->connections.push_back(make_uniq<Connection>(db));
				}
				worker->rows = make_shared_ptr<CountingConsumer>();
				workers.push_back(std::move(worker));
			}
			// one receiver of the GATHER, on the node of the SINGLE stage, and one per task of a FIXED stage
			bool closed = false;
			Require(receivers->Size() == (stage_count == 3 ? 4 : 1) &&
			            receivers->Find(ReceiverKey {plan.graph_id, ExchangeReceiverId(0, 0)}, closed) &&
			            exchanges->Size() == open_before + nodes.size(),
			        "the receivers of a SINGLE stage are not those of its node: " + std::to_string(receivers->Size()));
			for (idx_t w = 0; w < nodes.size(); w++) {
				auto &worker = *workers[w];
				auto source = make_shared_ptr<ListSource>(w == 0 ? splits : vector<SplitDesc>());
				worker.thread = std::thread([&worker, &session, source]() {
					worker.outcome = worker.run->Run(worker.connections, session, source, nullptr, worker.rows);
				});
			}
			for (auto &worker : workers) {
				worker->thread.join();
			}
			idx_t rows = 0;
			idx_t returning = 0;
			for (idx_t w = 0; w < nodes.size(); w++) {
				auto &outcome = workers[w]->outcome;
				const bool single_here = w == single_node;
				rows += workers[w]->rows->rows;
				returning += workers[w]->rows->rows > 0 ? 1 : 0;
				if (variant == 2) {
					Require(!single_here || !outcome.outcome.ok, "a SINGLE stage of other types than it says ran");
					continue;
				}
				Require(outcome.outcome.ok && outcome.stages.size() == stage_count,
				        "a worker of a SINGLE stage failed: " + outcome.outcome.message);
				Require(outcome.stages[1].rows_in == (single_here ? row_count : 0) &&
				            outcome.stages[1].rows_out == (single_here && stage_count == 3 ? row_count : 0),
				        "a worker that does not run the SINGLE stage ran it, or the one that does missed rows: " +
				            std::to_string(outcome.stages[1].rows_in));
			}
			if (variant == 0) {
				Require(rows == row_count && workers[single_node]->rows->rows == row_count,
				        "the SINGLE stage did not return every row from its node: " + std::to_string(rows));
			} else if (variant == 1) {
				Require(rows == row_count && returning > 1,
				        "the FIXED stage after a SINGLE one did not get every row, spread over its tasks: " +
				            std::to_string(rows));
			} else {
				Require(rows == 0, "a failed SINGLE stage returned rows");
			}
			workers.clear();
			Require(receivers->Size() == 0 && exchanges->Size() == open_before,
			        "a run of a SINGLE stage left its receiver or its exchange open");
		}
		checks += 8;
	}

	// The producers of an exchange share what the receiver of a bucket takes: with four of them and a receiver
	// that takes 2 MiB, a producer has no more than 512 KB of a bucket on another node in calls not answered yet,
	// though its node's window and what it buffers for the bucket would let more through.
	{
		auto &db = DatabaseInstance::GetDatabase(context);
		const idx_t mib = 1024 * 1024;
		const idx_t task_count = 4;
		const idx_t row_count = 1200000;
		NoiseFile file(db, row_count);
		vector<SplitDesc> splits;
		auto plan = FileStage(db, file.path, splits);
		Require(!splits.empty(), "test setup: a file without splits");

		auto remote = make_shared_ptr<ReceiverRegistry>();
		RpcServer server(
		    db, "127.0.0.1", 0, "selftest-receiver", []() { return vector<std::pair<string, int64_t>>(); }, remote);
		// every consumer task is on that node; w1 runs no task of the stage that reads
		vector<ExchangeProducer> nodes;
		for (idx_t t = 0; t < task_count; t++) {
			nodes.push_back({"w" + std::to_string(t), server.Address()});
		}
		auto spec = SampleGraph(2, nodes, "w1", -1);
		spec.stages[0].plan = plan;
		spec.stages[1].plan.clear();
		SessionSnapshot session;
		session.settings["skein_exchange_buffer_bytes"] = Value::UBIGINT(2 * mib);
		idx_t window = DEFAULT_WINDOW_BYTES;
		Value setting;
		if (db.TryGetCurrentSetting(Identifier("skein_wire_window_bytes"), setting) && !setting.IsNull()) {
			window = UBigIntValue::Get(setting.DefaultCastAs(LogicalType::UBIGINT));
		}
		const idx_t share = SenderWindow(window, 2 * mib, task_count);
		Require(share == mib / 2 && share < window && row_count * sizeof(int64_t) / task_count > 2 * mib,
		        "test setup: a share of " + std::to_string(share) + " bytes");
		// the readers of the buckets take nothing: what arrives is what the producer has in flight
		vector<ReceiverKey> keys;
		vector<shared_ptr<ReceiveQueue>> queues;
		for (idx_t t = 0; t < task_count; t++) {
			keys.push_back({spec.graph_id, ExchangeReceiverId(0, t)});
			queues.push_back(make_shared_ptr<ReceiveQueue>(task_count, 1));
			remote->Register(keys[t], queues[t]);
		}
		auto &queue = queues[0];

		vector<unique_ptr<Connection>> connections;
		connections.push_back(make_uniq<Connection>(db));
		connections.push_back(make_uniq<Connection>(db));
		ExchangeRun run(db, spec, session, make_shared_ptr<ReceiverRegistry>());
		ExchangeOutcome outcome;
		std::thread runner([&]() {
			outcome = run.Run(connections, session, make_shared_ptr<ListSource>(std::move(splits)), nullptr, nullptr);
		});
		idx_t most = 0;
		auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
		while (queue->QueuedBytes() == 0 && std::chrono::steady_clock::now() < deadline) {
			std::this_thread::sleep_for(std::chrono::milliseconds(1));
		}
		for (idx_t i = 0; i < 300; i++) {
			most = MaxValue<idx_t>(most, queue->QueuedBytes());
			std::this_thread::sleep_for(std::chrono::milliseconds(1));
		}
		// the producer ends once its end of every bucket is answered, which is after its rows: the buckets are
		// read at once, as the consumer tasks do
		vector<idx_t> rows(task_count, 0);
		vector<char> ended(task_count, false);
		vector<std::thread> readers;
		for (idx_t t = 0; t < task_count; t++) {
			readers.emplace_back([&, t]() {
				while (true) {
					WorkerEvent event;
					if (NextEvent(*queues[t], event) != StreamPoll::EVENT) {
						return;
					}
					if (event.kind == WorkerEventKind::DATA) {
						rows[t] += event.chunk->size();
						continue;
					}
					ended[t] = event.kind == WorkerEventKind::END_OF_STREAM && event.node_id == ExchangeSenderId(1);
					return;
				}
			});
		}
		for (auto &reader : readers) {
			reader.join();
		}
		idx_t total = 0;
		bool all_ended = true;
		for (idx_t t = 0; t < task_count; t++) {
			total += rows[t];
			all_ended = all_ended && ended[t];
		}
		if (!all_ended) {
			run.Cancel();
		}
		for (auto &key : keys) {
			remote->Close(key, string());
		}
		runner.join();
		Require(most > 0 && most <= share, "one of four producers to a receiver of 2 MiB has " + std::to_string(most) +
		                                       " bytes of its bucket in flight");
		Require(all_ended && total == row_count && outcome.outcome.ok && outcome.stages.size() == 2 &&
		            outcome.stages[0].rows_out == row_count && outcome.stages[1].rows_out == 0,
		        "the buckets had " + std::to_string(total) +
		            " rows of a producer that ended with: " + outcome.outcome.message);
		checks += 2;
	}

	// skein_exchange_scan in a consuming stage: its plan survives a round trip; it waits for its input, returns
	// every row of every producer and ends when all of them have; a producer's error is the stage's, naming the
	// producer, and stops the input; a stage without an exchange refuses to run.
	{
		auto &db = DatabaseInstance::GetDatabase(context);
		vector<LogicalType> types {LogicalType::BIGINT, LogicalType::VARCHAR};
		auto bytes = SerializePlan(*MakeExchangeScan(3, types, TableIndex(7)));
		// the work runs on a thread of its own, as a worker's stage does, not inside this function's query
		string failure;
		std::thread runner([&]() {
			try {
				idx_t rows;
				hugeint_t sum;
				auto input = make_shared_ptr<ScriptedInput>(vector<string> {"p1", "p2"}, 3, false);
				auto error = RunStage(db, bytes, types, input, rows, sum);
				const idx_t total = 6 * STANDARD_VECTOR_SIZE;
				Require(error.empty(), "the stage failed: " + error);
				Require(rows == total && sum == hugeint_t(int64_t(total * (total - 1) / 2)),
				        "the scan did not return every row once: " + std::to_string(rows));
				Require(input->starts == 1 && !input->cancelled && input->RowsIn() == total,
				        "the input was not started once, or was cancelled after it ended");

				auto failing = make_shared_ptr<ScriptedInput>(vector<string> {"p1", "p2"}, 1, true);
				error = RunStage(db, bytes, types, failing, rows, sum);
				Require(error.find("boom (on producer p1)") != string::npos,
				        "a producer's error did not fail the stage: " + error);
				Require(failing->cancelled, "a failed scan did not cancel its input");

				error = RunStage(db, bytes, types, nullptr, rows, sum);
				Require(error.find("this session has no rows of exchange 3 to read") != string::npos,
				        "a stage without an exchange ran: " + error);
				// (the rows of another stage are not those the scan asks for)
				auto other_bytes = SerializePlan(*MakeExchangeScan(4, types, TableIndex(7)));
				auto other = make_shared_ptr<ScriptedInput>(vector<string> {"p1"}, 1, false);
				error = RunStage(db, other_bytes, types, other, rows, sum);
				Require(error.find("this session has no rows of exchange 4 to read") != string::npos &&
				            other->starts == 0,
				        "a scan read the rows of another stage than its own: " + error);
			} catch (std::exception &ex) {
				failure = ErrorData(ex).RawMessage();
			}
		});
		runner.join();
		Require(failure.empty(), failure);
		checks += 5;
	}

	// Three stages: two that scan a file each, and one that joins what it reads of both. On one worker, and on two
	// that share the buckets, the join returns the rows it returns here: a key is in the same bucket on both sides.
	// Every row a stage put into the exchange was read by the stage that reads it.
	{
		auto &db = DatabaseInstance::GetDatabase(context);
		const idx_t row_count = 30000;
		NoiseFile file(db, row_count);
		idx_t expected = 0;
		{
			Connection connection(db);
			auto counted = connection.Query("SELECT count(*) FROM read_parquet('" + file.path +
			                                "') a JOIN read_parquet('" + file.path + "') b USING (i)");
			Require(!counted->HasError(), "test setup: " + (counted->HasError() ? counted->GetError() : string()));
			auto chunk = counted->FetchRaw();
			Require(chunk && chunk->size() == 1, "test setup: a count without a row");
			expected = chunk->GetValue(0, 0).GetValue<idx_t>();
			Require(expected >= row_count, "test setup: a join of " + std::to_string(expected) + " rows");
		}
		vector<SplitDesc> left_splits;
		vector<SplitDesc> right_splits;
		auto spec = SampleGraph(3, {{"w0", string()}}, "w0", 0);
		spec.stages[0].plan = FileStage(db, file.path, left_splits, "left", 1);
		spec.stages[1].plan = FileStage(db, file.path, right_splits, "right", 2);
		spec.stages[2].plan = JoinStage();
		spec.stages[2].output_types = {LogicalType::BIGINT, LogicalType::BIGINT};
		Require(!left_splits.empty() && !right_splits.empty(), "test setup: a file without splits");
		SessionSnapshot session;

		struct Worker {
			unique_ptr<ExchangeRun> run;
			vector<unique_ptr<Connection>> connections;
			shared_ptr<CountingConsumer> rows;
			//! Where the rows of the last stage go; `rows` unless the test says otherwise
			shared_ptr<ChunkConsumer> consumer;
			ExchangeOutcome outcome;
			std::thread thread;
		};
		// `failing`: the stage that fails on the last worker, by returning other types than it declares
		auto make_workers = [&](idx_t worker_count, optional_idx failing, shared_ptr<ReceiverRegistry> receivers,
		                        string &exchange_id, const SessionSnapshot &settings) {
			auto plan = spec;
			plan.graph_id = UUID::ToString(UUID::GenerateRandomUUID());
			exchange_id = plan.graph_id;
			plan.nodes.clear();
			for (idx_t w = 0; w < worker_count; w++) {
				plan.nodes.push_back({"w" + std::to_string(w), string()});
			}
			for (auto &stage : plan.stages) {
				stage.task_count = worker_count;
			}
			vector<unique_ptr<Worker>> workers;
			// the receivers of every worker are there before a stage of any runs
			for (idx_t w = 0; w < worker_count; w++) {
				auto own = plan;
				own.worker_id = plan.nodes[w].worker_id;
				own.task = NumericCast<int64_t>(w);
				if (failing.IsValid() && w + 1 == worker_count) {
					own.stages[failing.GetIndex()].output_types[0] = LogicalType::VARCHAR;
				}
				auto worker = make_uniq<Worker>();
				worker->run = make_uniq<ExchangeRun>(db, std::move(own), settings, receivers);
				for (idx_t s = 0; s < plan.stages.size(); s++) {
					worker->connections.push_back(make_uniq<Connection>(db));
				}
				worker->rows = make_shared_ptr<CountingConsumer>();
				worker->consumer = worker->rows;
				workers.push_back(std::move(worker));
			}
			return workers;
		};
		auto start_workers = [&](vector<unique_ptr<Worker>> &workers, const SessionSnapshot &settings) {
			for (idx_t w = 0; w < workers.size(); w++) {
				// the first worker reads both files, the others only what is pushed to them
				map<string, vector<SplitDesc>> splits;
				if (w == 0) {
					splits["left"] = left_splits;
					splits["right"] = right_splits;
				}
				auto source = make_shared_ptr<ScanSource>(std::move(splits));
				auto &worker = *workers[w];
				worker.thread = std::thread([&worker, &settings, source]() {
					worker.outcome = worker.run->Run(worker.connections, settings, source, nullptr, worker.consumer);
				});
			}
		};
		auto run_workers = [&](idx_t worker_count, optional_idx failing, shared_ptr<ReceiverRegistry> receivers,
		                       string &exchange_id) {
			auto workers = make_workers(worker_count, failing, receivers, exchange_id, session);
			start_workers(workers, session);
			for (auto &worker : workers) {
				worker->thread.join();
			}
			return workers;
		};
		auto receivers_closed = [&](ReceiverRegistry &receivers, const string &exchange_id, idx_t worker_count) {
			for (idx_t w = 0; w < worker_count; w++) {
				for (idx_t s = 0; s < 2; s++) {
					bool closed = false;
					if (receivers.Find(ReceiverKey {exchange_id, ExchangeReceiverId(s, w)}, closed) || !closed) {
						return false;
					}
				}
			}
			return receivers.Size() == 0;
		};
		// what each of two workers returns of the join, and reads for it
		idx_t rows_of_two[2] = {0, 0};
		idx_t read_by_two[2] = {0, 0};
		// receivers of one byte: a producer is held back at every chunk until its reader took the one before
		SessionSnapshot held_back;
		held_back.settings["skein_exchange_buffer_bytes"] = Value::UBIGINT(1);

		for (idx_t worker_count : {1, 2}) {
			auto receivers = make_shared_ptr<ReceiverRegistry>();
			string exchange_id;
			auto workers = run_workers(worker_count, optional_idx(), receivers, exchange_id);
			idx_t rows = 0;
			idx_t out[2] = {0, 0};
			idx_t in = 0;
			for (auto &worker : workers) {
				auto &outcome = worker->outcome;
				Require(outcome.outcome.ok, "a worker of three stages failed: " + outcome.outcome.message);
				Require(outcome.stages.size() == 3 && outcome.stages[2].rows_out == 0 &&
				            outcome.stages[0].rows_in == 0 && outcome.stages[1].rows_in == 0,
				        "a stage that only scans read rows, or the last one put rows into the exchange");
				Require(worker_count == 1 || worker->rows->rows > 0, "a worker of two finished no row of the join");
				rows += worker->rows->rows;
				out[0] += outcome.stages[0].rows_out;
				out[1] += outcome.stages[1].rows_out;
				in += outcome.stages[2].rows_in;
			}
			Require(rows == expected, std::to_string(worker_count) + " workers of three stages returned " +
			                              std::to_string(rows) + " rows, not " + std::to_string(expected));
			Require(out[0] == row_count && out[1] == row_count && in == 2 * row_count,
			        "the rows two stages pushed are not the rows the third read: " + std::to_string(in));
			for (idx_t w = 0; worker_count == 2 && w < 2; w++) {
				rows_of_two[w] = workers[w]->rows->rows;
				read_by_two[w] = workers[w]->outcome.stages[2].rows_in;
			}
			checks += 4;
		}

		// A stage that fails on one worker: that worker ends with its error, and that stage says so. The other one
		// ends with the error too, never with the interruption it caused, or in order when the stage was the last.
		// No receiver is left open. Several times: which stage of which worker ends first is not fixed.
		for (idx_t round = 0; round < 5; round++) {
			for (idx_t failing : {0, 1, 2}) {
				auto receivers = make_shared_ptr<ReceiverRegistry>();
				string exchange_id;
				auto workers = run_workers(2, failing, receivers, exchange_id);
				const string declared = "does not produce the types the initiator declared";
				auto &failed = workers[1]->outcome;
				Require(!failed.outcome.ok && failed.outcome.message.find(declared) != string::npos,
				        "a worker whose stage " + std::to_string(failing) + " failed ended with \"" +
				            failed.outcome.message + "\"");
				Require(failed.stages.size() == 3 && !failed.stages[failing].outcome.ok &&
				            failed.stages[failing].outcome.exception_type != "INTERRUPT",
				        "the stage that failed is not the one that says so");
				auto &other = workers[0]->outcome.outcome;
				const bool with_error =
				    !other.ok && other.exception_type != "INTERRUPT" && other.message.find(declared) != string::npos;
				Require(with_error || (failing == 2 && other.ok),
				        "the other worker ended with " + other.exception_type + " \"" + other.message +
				            "\" when stage " + std::to_string(failing) + " failed");
				Require(receivers_closed(*receivers, exchange_id, workers.size()),
				        "a receiver was left open or registered when stage " + std::to_string(failing) + " failed");
			}
		}
		checks += 12;

		// A worker whose last stage needs no more rows (the LIMIT of its statement is met), with receivers of one
		// byte, so that the stages it reads may still have rows for it: it ends in order, its receivers close,
		// and the other worker gets every row of its own bucket and returns what it returns when nobody stops early.
		{
			auto receivers = make_shared_ptr<ReceiverRegistry>();
			string exchange_id;
			auto workers = make_workers(2, optional_idx(), receivers, exchange_id, held_back);
			auto early = make_shared_ptr<OneChunkConsumer>();
			workers[1]->consumer = early;
			start_workers(workers, held_back);
			for (auto &worker : workers) {
				worker->thread.join();
			}
			auto &stopped = workers[1]->outcome;
			Require(stopped.outcome.ok && early->rows > 0 && early->rows < rows_of_two[1],
			        "a worker whose last stage stopped early ended with \"" + stopped.outcome.message + "\" after " +
			            std::to_string(early->rows.load()) + " rows");
			Require(stopped.stages.size() == 3 && stopped.stages[2].rows_in <= read_by_two[1],
			        "a worker that stopped early read more rows than there are for it");
			auto &other = workers[0]->outcome;
			Require(other.outcome.ok, "the worker next to one that stopped early ended with " +
			                              other.outcome.exception_type + " \"" + other.outcome.message + "\"");
			Require(workers[0]->rows->rows == rows_of_two[0], "the worker next to one that stopped early returned " +
			                                                      std::to_string(workers[0]->rows->rows.load()) +
			                                                      " rows, not " + std::to_string(rows_of_two[0]));
			Require(receivers_closed(*receivers, exchange_id, workers.size()),
			        "a receiver was left open or registered after a worker stopped early");
			checks += 4;
		}

		// Cancel while the three stages of two workers run: the last one of each is held back by whoever takes its
		// rows, the others by its receivers of one byte. Both end interrupted with every stage ended, their
		// receivers closed, and no exchange of theirs open once the runs are gone.
		{
			auto exchanges = ExchangeRegistry::Get(db);
			const auto open_before = exchanges->Size();
			auto receivers = make_shared_ptr<ReceiverRegistry>();
			string exchange_id;
			auto workers = make_workers(2, optional_idx(), receivers, exchange_id, held_back);
			vector<shared_ptr<HoldingConsumer>> holding;
			for (auto &worker : workers) {
				holding.push_back(make_shared_ptr<HoldingConsumer>());
				worker->consumer = holding.back();
			}
			Require(exchanges->Size() == open_before + 2, "two runs did not open two exchanges");
			start_workers(workers, held_back);
			auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
			while (!(holding[0]->offered && holding[1]->offered) && std::chrono::steady_clock::now() < deadline) {
				std::this_thread::sleep_for(std::chrono::milliseconds(1));
			}
			const bool running = holding[0]->offered && holding[1]->offered;
			for (auto &worker : workers) {
				worker->run->Cancel();
			}
			for (auto &worker : workers) {
				worker->thread.join();
			}
			Require(running, "test setup: the last stages of two workers were not both held back");
			for (auto &worker : workers) {
				auto &outcome = worker->outcome;
				Require(!outcome.outcome.ok && outcome.outcome.exception_type == "INTERRUPT",
				        "a cancelled worker of three stages ended with " + outcome.outcome.exception_type + " \"" +
				            outcome.outcome.message + "\"");
				Require(outcome.stages.size() == 3 && !outcome.stages[2].outcome.ok,
				        "the last stage of a cancelled worker did not end interrupted");
			}
			Require(receivers_closed(*receivers, exchange_id, workers.size()),
			        "a cancelled run left a receiver open or registered");
			workers.clear();
			Require(exchanges->Size() == open_before, "cancelled runs left their exchanges open");
			checks += 5;
		}

		// A stage that was stopped because another one failed, and then fails itself: the worker ends with the error
		// that stopped it, though the stopped stage comes first. Stage 0, which declares other types than it returns,
		// cannot start (its connection is held) until stage 1 has failed for want of splits and stopped it; what it
		// then ends with counts as its interruption.
		{
			struct BrokenSource : public TaskSource {
				TaskSourceResult Request(const string &scan_id, idx_t) override {
					throw IOException("the splits of %s are gone", scan_id);
				}
			};
			auto receivers = make_shared_ptr<ReceiverRegistry>();
			auto plan = spec;
			plan.graph_id = UUID::ToString(UUID::GenerateRandomUUID());
			plan.worker_id = "w0";
			plan.task = 0;
			plan.nodes = {{"w0", string()}};
			for (auto &stage : plan.stages) {
				stage.task_count = 1;
			}
			plan.stages[0].output_types[0] = LogicalType::VARCHAR;
			const ReceiverKey key {plan.graph_id, ExchangeReceiverId(0, 0)};
			ExchangeRun run(db, std::move(plan), session, receivers);
			vector<unique_ptr<Connection>> connections;
			for (idx_t s = 0; s < 3; s++) {
				connections.push_back(make_uniq<Connection>(db));
			}
			atomic<bool> holding {false};
			atomic<bool> stopped {false};
			string holder_error;
			std::thread holder([&]() {
				try {
					// (no statement of the connection begins while this runs)
					connections[0]->context->RunFunctionInTransaction([&]() {
						holding = true;
						auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
						while (std::chrono::steady_clock::now() < deadline) {
							bool closed = false;
							if (!receivers->Find(key, closed) && closed) {
								stopped = true;
								return;
							}
							std::this_thread::sleep_for(std::chrono::milliseconds(1));
						}
					});
				} catch (std::exception &ex) {
					holder_error = ErrorData(ex).RawMessage();
				}
				holding = true;
			});
			while (!holding) {
				std::this_thread::sleep_for(std::chrono::milliseconds(1));
			}
			auto outcome = run.Run(connections, session, make_shared_ptr<BrokenSource>(), nullptr,
			                       make_shared_ptr<CountingConsumer>());
			holder.join();
			Require(stopped && holder_error.empty(),
			        "test setup: the stage without splits did not stop the one that waited: " + holder_error);
			Require(!outcome.outcome.ok && outcome.outcome.message.find("the splits of right are gone") != string::npos,
			        "a worker with a stage that failed after it was stopped ended with \"" + outcome.outcome.message +
			            "\"");
			Require(outcome.stages.size() == 3 && !outcome.stages[0].outcome.ok &&
			            outcome.stages[0].outcome.exception_type == "INTERRUPT" && !outcome.stages[1].outcome.ok &&
			            outcome.stages[1].outcome.exception_type != "INTERRUPT",
			        "a stage that failed after it was stopped ended with " + outcome.stages[0].outcome.exception_type +
			            " \"" + outcome.stages[0].outcome.message + "\"");
			checks += 3;
		}

		// One row on the right side of the join, so in one bucket: the worker of the other bucket has nothing to
		// join with and ends while rows of its left side wait behind a receiver of one byte. They are dropped; the
		// stage that produced them ends in order, and the worker of the row's bucket returns the join.
		{
			NoiseFile one(db, 1);
			const auto threads = NumericCast<idx_t>(TaskScheduler::GetScheduler(db).NumberOfThreads());
			const idx_t left_count = MaxValue<idx_t>(row_count, threads * STANDARD_VECTOR_SIZE * 4);
			NoiseFile left(db, left_count);
			idx_t matches = 0;
			{
				Connection connection(db);
				auto counted = connection.Query("SELECT count(*) FROM read_parquet('" + left.path +
				                                "') a JOIN read_parquet('" + one.path + "') b USING (i)");
				Require(!counted->HasError(), "test setup: " + (counted->HasError() ? counted->GetError() : string()));
				auto chunk = counted->FetchRaw();
				Require(chunk && chunk->size() == 1, "test setup: a count without a row");
				matches = chunk->GetValue(0, 0).GetValue<idx_t>();
				Require(matches >= 1, "test setup: the single row joins with nothing");
			}
			left_splits.clear();
			right_splits.clear();
			spec.stages[0].plan = FileStage(db, left.path, left_splits, "left", 1);
			spec.stages[1].plan = FileStage(db, one.path, right_splits, "right", 2);
			Require(!left_splits.empty() && !right_splits.empty(), "test setup: a file without splits");
			auto receivers = make_shared_ptr<ReceiverRegistry>();
			string exchange_id;
			auto workers = make_workers(2, optional_idx(), receivers, exchange_id, held_back);
			start_workers(workers, held_back);
			for (auto &worker : workers) {
				worker->thread.join();
			}
			idx_t rows = 0;
			idx_t empty = 0;
			idx_t read = 0;
			idx_t sent = 0;
			for (auto &worker : workers) {
				auto &outcome = worker->outcome;
				Require(outcome.outcome.ok, "a worker of a join with one bucket empty on one side ended with " +
				                                outcome.outcome.exception_type + " \"" + outcome.outcome.message +
				                                "\"");
				Require(outcome.stages.size() == 3 && outcome.stages[0].outcome.ok && outcome.stages[1].outcome.ok,
				        "a stage whose rows a worker did not read did not end in order");
				rows += worker->rows->rows;
				empty += worker->rows->rows == 0 ? 1 : 0;
				read += outcome.stages[2].rows_in;
				sent += outcome.stages[0].rows_out + outcome.stages[1].rows_out;
			}
			Require(rows == matches && empty == 1, "a join with one bucket empty on one side returned " +
			                                           std::to_string(rows) + " rows, not " + std::to_string(matches));
			Require(sent == left_count + 1 && read < sent,
			        "test setup: the worker with nothing to join read all of its left side: " + std::to_string(read) +
			            " of " + std::to_string(sent) + " rows were read");
			Require(receivers_closed(*receivers, exchange_id, workers.size()),
			        "a receiver was left open or registered after a worker ended without reading");
			checks += 5;
		}
	}

	// A run of two stages on two workers: stage 0 scans a file and broadcasts its rows, stage 1 returns what it
	// reads. Each worker returns every row; with a limit below what a task receives, both fail with what says so,
	// and no receiver is left open.
	{
		auto &db = DatabaseInstance::GetDatabase(context);
		const idx_t row_count = 20000;
		NoiseFile file(db, row_count);
		vector<SplitDesc> splits;
		auto scan_plan = FileStage(db, file.path, splits);
		Require(!splits.empty(), "test setup: a file without splits");
		const vector<LogicalType> types {LogicalType::BIGINT};
		auto read_plan = SerializePlan(*MakeExchangeScan(0, types, TableIndex(7)));
		SessionSnapshot session;
		for (idx_t max_bytes : {idx_t(1) << 40, idx_t(64 * 1024)}) {
			auto spec = SampleGraph(2, {{"w0", string()}, {"w1", string()}}, "w0", 0);
			spec.stages[0].plan = scan_plan;
			spec.stages[1].plan = read_plan;
			spec.exchanges[0].kind = ExchangeKind::BROADCAST;
			spec.exchanges[0].keys.clear();
			spec.exchanges[0].max_bytes = max_bytes;
			auto receivers = make_shared_ptr<ReceiverRegistry>();
			struct BroadcastWorker {
				unique_ptr<ExchangeRun> run;
				vector<unique_ptr<Connection>> connections;
				shared_ptr<CountingConsumer> rows;
				ExchangeOutcome outcome;
				std::thread thread;
			};
			vector<unique_ptr<BroadcastWorker>> workers;
			for (idx_t w = 0; w < 2; w++) {
				auto own = spec;
				own.worker_id = spec.nodes[w].worker_id;
				own.task = NumericCast<int64_t>(w);
				auto worker = make_uniq<BroadcastWorker>();
				worker->run = make_uniq<ExchangeRun>(db, std::move(own), session, receivers);
				worker->connections.push_back(make_uniq<Connection>(db));
				worker->connections.push_back(make_uniq<Connection>(db));
				worker->rows = make_shared_ptr<CountingConsumer>();
				workers.push_back(std::move(worker));
			}
			for (idx_t w = 0; w < 2; w++) {
				// the first worker reads the file, the other one only what it is sent
				map<string, vector<SplitDesc>> owned;
				if (w == 0) {
					owned["scan"] = splits;
				}
				auto source = make_shared_ptr<ScanSource>(std::move(owned));
				auto &worker = *workers[w];
				worker.thread = std::thread([&worker, &session, source]() {
					worker.outcome = worker.run->Run(worker.connections, session, source, nullptr, worker.rows);
				});
			}
			for (auto &worker : workers) {
				worker->thread.join();
			}
			const bool limited = max_bytes < (idx_t(1) << 40);
			idx_t sent = 0;
			bool said = false;
			for (auto &worker : workers) {
				auto &outcome = worker->outcome;
				if (!limited) {
					Require(outcome.outcome.ok, "a worker of a broadcast failed: " + outcome.outcome.message);
					Require(worker->rows->rows == row_count && outcome.stages.size() == 2 &&
					            outcome.stages[1].rows_in == row_count,
					        "a worker of a broadcast returned " + std::to_string(worker->rows->rows.load()) +
					            " rows, not every row of the side");
					sent += outcome.stages[0].rows_out;
					continue;
				}
				Require(!outcome.outcome.ok, "a worker that received more than the limit of a broadcast succeeded");
				said = said || outcome.outcome.message.find("the broadcast side of exchange 0 sent more than 65536 "
				                                            "bytes") != string::npos;
			}
			Require(limited ? said : sent == row_count,
			        limited
			            ? "no worker said that a broadcast went past its limit: " + workers[0]->outcome.outcome.message
			            : "the rows broadcast were not those of the side: " + std::to_string(sent));
			for (idx_t w = 0; w < 2; w++) {
				bool closed = false;
				Require(!receivers->Find(ReceiverKey {spec.graph_id, ExchangeReceiverId(0, w)}, closed) && closed,
				        "a receiver of a broadcast was left open");
			}
			checks += 3;
		}
	}

	// Three stages whose exchanges are numbered apart from them: exchange 0 is the GATHER of the join stage, the
	// left side comes through exchange 2 and the right one through exchange 1. Two workers return the rows of the
	// join as one does here.
	{
		auto &db = DatabaseInstance::GetDatabase(context);
		const idx_t row_count = 20000;
		NoiseFile file(db, row_count);
		idx_t expected = 0;
		{
			Connection connection(db);
			auto counted = connection.Query("SELECT count(*) FROM read_parquet('" + file.path +
			                                "') a JOIN read_parquet('" + file.path + "') b USING (i)");
			Require(!counted->HasError(), "test setup: " + (counted->HasError() ? counted->GetError() : string()));
			auto chunk = counted->FetchRaw();
			Require(chunk && chunk->size() == 1, "test setup: a count without a row");
			expected = chunk->GetValue(0, 0).GetValue<idx_t>();
		}
		vector<SplitDesc> left_splits;
		vector<SplitDesc> right_splits;
		auto spec = SampleGraph(3, {{"w0", string()}, {"w1", string()}}, "w0", 0);
		spec.stages[0].plan = FileStage(db, file.path, left_splits, "left", 1);
		spec.stages[1].plan = FileStage(db, file.path, right_splits, "right", 2);
		spec.stages[2].plan = JoinStage(2, 1);
		spec.stages[2].output_types = {LogicalType::BIGINT, LogicalType::BIGINT};
		spec.stages[0].outputs = {2};
		spec.stages[1].outputs = {1};
		spec.stages[2].inputs = {2, 1};
		spec.stages[2].outputs = {0};
		spec.exchanges.clear();
		const idx_t producers[3] = {2, 1, 0};
		for (idx_t e = 0; e < 3; e++) {
			ExchangeSpec exchange;
			exchange.id = e;
			exchange.producer = producers[e];
			exchange.kind = e == 0 ? ExchangeKind::GATHER : ExchangeKind::HASH;
			exchange.consumer = e == 0 ? INITIATOR_STAGE : 2;
			if (e != 0) {
				exchange.keys = {0};
			}
			spec.exchanges.push_back(std::move(exchange));
		}
		CheckStageGraph(spec);
		SessionSnapshot session;
		auto receivers = make_shared_ptr<ReceiverRegistry>();
		struct Worker {
			unique_ptr<ExchangeRun> run;
			vector<unique_ptr<Connection>> connections;
			shared_ptr<CountingConsumer> rows;
			ExchangeOutcome outcome;
			std::thread thread;
		};
		vector<unique_ptr<Worker>> workers;
		for (idx_t w = 0; w < 2; w++) {
			auto own = spec;
			own.worker_id = spec.nodes[w].worker_id;
			own.task = NumericCast<int64_t>(w);
			auto worker = make_uniq<Worker>();
			worker->run = make_uniq<ExchangeRun>(db, std::move(own), session, receivers);
			for (idx_t s = 0; s < 3; s++) {
				worker->connections.push_back(make_uniq<Connection>(db));
			}
			worker->rows = make_shared_ptr<CountingConsumer>();
			workers.push_back(std::move(worker));
		}
		for (idx_t w = 0; w < 2; w++) {
			map<string, vector<SplitDesc>> splits;
			if (w == 0) {
				splits["left"] = left_splits;
				splits["right"] = right_splits;
			}
			auto source = make_shared_ptr<ScanSource>(std::move(splits));
			auto &worker = *workers[w];
			worker.thread = std::thread([&worker, &session, source]() {
				worker.outcome = worker.run->Run(worker.connections, session, source, nullptr, worker.rows);
			});
		}
		idx_t rows = 0;
		idx_t out = 0;
		idx_t in = 0;
		for (auto &worker : workers) {
			worker->thread.join();
			Require(worker->outcome.outcome.ok, "a worker of exchanges numbered apart from their stages failed: " +
			                                        worker->outcome.outcome.message);
			rows += worker->rows->rows;
			out += worker->outcome.stages[0].rows_out + worker->outcome.stages[1].rows_out;
			in += worker->outcome.stages[2].rows_in;
		}
		Require(rows == expected, "exchanges numbered apart from their stages joined " + std::to_string(rows) +
		                              " rows, not " + std::to_string(expected));
		Require(out == 2 * row_count && in == out,
		        "the rows the sides pushed through exchanges 2 and 1 are not those the join read: " +
		            std::to_string(in));
		for (idx_t w = 0; w < 2; w++) {
			for (idx_t e = 1; e < 3; e++) {
				bool closed = false;
				Require(!receivers->Find(ReceiverKey {spec.graph_id, ExchangeReceiverId(e, w)}, closed) && closed,
				        "a receiver of exchanges numbered apart from their stages was left open");
			}
		}
		checks += 3;
	}

	// The estimated cardinality of each operator travels with the plan, in pre-order, and comes back only when asked
	// for: an operator without one stays without one.
	{
		const vector<LogicalType> types {LogicalType::BIGINT};
		auto join = make_uniq<LogicalComparisonJoin>(JoinType::INNER);
		join->children.push_back(MakeExchangeScan(0, types, TableIndex(7)));
		join->children.push_back(MakeExchangeScan(1, types, TableIndex(8)));
		join->conditions.emplace_back(
		    make_uniq<BoundColumnRefExpression>(LogicalType::BIGINT, ColumnBinding(TableIndex(7), ProjectionIndex(0))),
		    make_uniq<BoundColumnRefExpression>(LogicalType::BIGINT, ColumnBinding(TableIndex(8), ProjectionIndex(0))),
		    ExpressionType::COMPARE_EQUAL);
		join->SetEstimatedCardinality(500);
		join->children[0]->SetEstimatedCardinality(100000);
		join->ResolveOperatorTypes();
		const auto bytes = SerializePlan(*join);
		Connection connection(DatabaseInstance::GetDatabase(context));
		connection.BeginTransaction();
		auto with = DeserializePlan(*connection.context, bytes, true);
		Require(with->has_estimated_cardinality && with->estimated_cardinality == 500 &&
		            with->children[0]->has_estimated_cardinality && with->children[0]->estimated_cardinality == 100000,
		        "a plan did not come back with the estimated cardinalities of its operators");
		Require(!with->children[1]->has_estimated_cardinality,
		        "an operator without an estimated cardinality came back with one");
		auto without = DeserializePlan(*connection.context, bytes);
		Require(!without->has_estimated_cardinality && !without->children[0]->has_estimated_cardinality &&
		            !without->children[1]->has_estimated_cardinality,
		        "a plan came back with estimated cardinalities it was not asked for");
		// as a plan the initiator deserializes, changes and serializes again
		auto again = DeserializePlan(*connection.context, SerializePlan(*with), true);
		Require(again->estimated_cardinality == 500 && again->children[0]->estimated_cardinality == 100000 &&
		            !again->children[1]->has_estimated_cardinality,
		        "a plan serialized again lost the estimated cardinalities of its operators");
		connection.Commit();
		checks += 4;
	}

	// StageStopper: a stage stops once every task of every stage that reads it has ended before its inputs were
	// closed (or was stopped), and that goes on up its inputs; a stage with a reader still at it, or read by the
	// initiator, goes on. Each stage is stopped once.
	{
		auto make_stage = [](Placement placement, idx_t tasks, vector<idx_t> inputs, vector<idx_t> outputs) {
			StageSpec stage;
			stage.placement = placement;
			stage.task_count = tasks;
			stage.inputs = std::move(inputs);
			stage.outputs = std::move(outputs);
			return stage;
		};
		using list = vector<idx_t>;
		// a chain: 0 -> 1 -> 2 (two tasks each) -> the initiator
		StageGraph chain;
		chain.stages = {make_stage(Placement::SOURCE, 2, {}, {1}), make_stage(Placement::FIXED, 2, {1}, {2}),
		                make_stage(Placement::FIXED, 2, {2}, {0})};
		chain.exchanges = {MakeEdge(0, 2, INITIATOR_STAGE, ExchangeKind::GATHER), MakeEdge(1, 0, 1, ExchangeKind::HASH),
		                   MakeEdge(2, 1, 2, ExchangeKind::HASH)};
		StageStopper stopper(chain);
		Require(stopper.ReaderEnded(2, 0).empty() && stopper.ReaderEnded(2, 0).empty(),
		        "a stage was stopped while a task of the stage that reads it was still at it");
		Require(stopper.ReaderEnded(2, 1) == list({1, 0}),
		        "the stages up a chain were not stopped once its last stage ended");
		Require(stopper.ReaderEnded(1, 0).empty() && stopper.ReaderEnded(2, 1).empty() && stopper.All().empty(),
		        "a stage was stopped twice, or one the initiator reads was stopped");
		// the initiator stops before the end: every stage that has not ended
		StageStopper whole(chain);
		Require(whole.ReaderEnded(1, 0).empty() && whole.All() == list({0, 1, 2}) && whole.ReaderEnded(1, 1).empty(),
		        "stopping the whole graph missed a stage or stopped one twice");
		// a diamond: 0 writes to 1 and to 2, which both write to 3, a SINGLE stage of one task
		StageGraph diamond;
		diamond.stages = {make_stage(Placement::SOURCE, 3, {}, {1, 2}), make_stage(Placement::FIXED, 3, {1}, {3}),
		                  make_stage(Placement::FIXED, 3, {2}, {4}), make_stage(Placement::SINGLE, 0, {3, 4}, {0})};
		diamond.exchanges = {MakeEdge(0, 3, INITIATOR_STAGE, ExchangeKind::GATHER),
		                     MakeEdge(1, 0, 1, ExchangeKind::HASH), MakeEdge(2, 0, 2, ExchangeKind::HASH),
		                     MakeEdge(3, 1, 3, ExchangeKind::GATHER), MakeEdge(4, 2, 3, ExchangeKind::GATHER)};
		StageStopper diamond_stopper(diamond);
		Require(diamond_stopper.ReaderEnded(3, 0) == list({1, 2, 0}),
		        "the stages of a diamond were not stopped once its SINGLE stage ended");
		// the same graph: one reader of 0 ends early, the other reads on; 0 stops once both have ended
		StageStopper multi(diamond);
		Require(multi.ReaderEnded(1, 0).empty() && multi.ReaderEnded(1, 1).empty() && multi.ReaderEnded(1, 2).empty(),
		        "a stage that writes two exchanges was stopped while a reader of one of them still read it");
		Require(multi.ReaderEnded(2, 0).empty() && multi.ReaderEnded(2, 1).empty() &&
		            multi.ReaderEnded(2, 2) == list({0}),
		        "a stage that writes two exchanges was not stopped once the readers of both had ended");
		checks += 7;
	}

	return "ok: " + std::to_string(checks) + " exchange checks";
}

string RunMulticastSelftest(ClientContext &context, const string &check) {
	auto &db = DatabaseInstance::GetDatabase(context);
	// A check holds the thread that runs it until its stages are through, and the stages leave their tasks to the
	// scheduler's own threads when it has any: with only one, the check may hold it and the stages never run
	auto external = Settings::Get<ExternalThreadsSetting>(DBConfig::GetConfig(db));
	auto threads = TaskScheduler::GetScheduler(db).NumberOfThreads();
	if (threads == external + 1) {
		throw InvalidInputException("skein: a multicast check needs threads = %llu or at least %llu threads, not %llu",
		                            external, external + 2, external + 1);
	}
	const idx_t row_count = 100000;
	const vector<ExchangeProducer> nodes {{"w0", string()}, {"w1", string()}};
	const vector<LogicalType> one {LogicalType::BIGINT};
	const vector<LogicalType> two {LogicalType::BIGINT, LogicalType::BIGINT};
	auto session = MulticastSession(context);

	// One stage writes two HASH exchanges of the same rows, the build and the probe side of a join that reads
	// both: the join reads its build side to the end before it reads a row of the other, which its producers
	// hold meanwhile, in memory up to skein_multicast_memory_bytes and in the buffer manager past that. The join
	// returns what it returns here.
	if (check == "self_join" || check == "spill") {
		NoiseFile file(db, row_count, MULTICAST_KEYS);
		const auto expected = CountOf(db, "SELECT count(*) FROM read_parquet('" + file.path +
		                                      "') a JOIN read_parquet('" + file.path + "') b USING (i)");
		vector<SplitDesc> splits;
		auto spec = SampleGraph(2, nodes, "w0", 0);
		spec.stages[0].plan = FileStage(db, file.path, splits);
		spec.stages[0].outputs = {1, 2};
		spec.stages[1].plan = JoinStage(1, 2);
		spec.stages[1].output_types = two;
		spec.stages[1].inputs = {1, 2};
		spec.stages[1].outputs = {0};
		spec.exchanges = {MakeEdge(0, 1, INITIATOR_STAGE, ExchangeKind::GATHER), MakeEdge(1, 0, 1, ExchangeKind::HASH),
		                  MakeEdge(2, 0, 1, ExchangeKind::HASH)};
		CheckStageGraph(spec);
		auto receivers = make_shared_ptr<ReceiverRegistry>();
		const auto started = std::chrono::steady_clock::now();
		auto workers = RunGraph(db, spec, session, receivers, {{"scan", splits}});
		const auto elapsed = std::chrono::steady_clock::now() - started;
		idx_t rows = 0, out = 0, in = 0, spilled = 0;
		for (auto &worker : workers) {
			Require(worker->outcome.outcome.ok, "a worker of a self join failed: " + worker->outcome.outcome.message);
			rows += worker->rows->rows;
			out += worker->outcome.stages[0].rows_out;
			spilled += worker->outcome.stages[0].spill_bytes;
			in += worker->outcome.stages[1].rows_in;
		}
		Require(elapsed < std::chrono::seconds(10), "a self join through two exchanges took 10 seconds or more");
		Require(rows == expected, "a self join through two exchanges returned " + std::to_string(rows) + " rows, not " +
		                              std::to_string(expected));
		Require(out == 2 * row_count && in == out, "a stage that writes two exchanges sent " + std::to_string(out) +
		                                               " rows and its reader read " + std::to_string(in));
		Require(check != "spill" || spilled > 0, "a slow reader got nothing through the buffer manager");
		Require(ReceiversClosed(*receivers, spec, {1, 2}), "a receiver of a self join was left open");
		return StringUtil::Format("ok: %llu rows joined, %llu bytes held in the buffer manager", rows, spilled);
	}

	// As self_join, but the task of the stage that writes both exchanges throws when it delivers what it held back
	// for the slow reader: the run fails with that error instead of waiting for the task forever.
	if (check == "deliver_throws") {
		NoiseFile file(db, row_count, MULTICAST_KEYS);
		vector<SplitDesc> splits;
		auto spec = SampleGraph(2, nodes, "w0", 0);
		spec.stages[0].plan = FileStage(db, file.path, splits);
		spec.stages[0].outputs = {1, 2};
		spec.stages[1].plan = JoinStage(1, 2);
		spec.stages[1].output_types = two;
		spec.stages[1].inputs = {1, 2};
		spec.stages[1].outputs = {0};
		spec.exchanges = {MakeEdge(0, 1, INITIATOR_STAGE, ExchangeKind::GATHER), MakeEdge(1, 0, 1, ExchangeKind::HASH),
		                  MakeEdge(2, 0, 1, ExchangeKind::HASH)};
		CheckStageGraph(spec);
		auto throwing = session;
		throwing.settings["skein_test_deliver_throws"] = Value("0");
		auto receivers = make_shared_ptr<ReceiverRegistry>();
		auto workers = RunGraph(db, spec, throwing, receivers, {{"scan", splits}});
		idx_t failed = 0;
		for (auto &worker : workers) {
			auto &outcome = worker->outcome.outcome;
			if (outcome.ok) {
				continue;
			}
			Require(StringUtil::Contains(outcome.message, "failed on purpose while it delivered"),
			        "a worker whose stage threw while it delivered failed otherwise: " + outcome.message);
			failed++;
		}
		Require(failed == workers.size(), "a stage that threw while it delivered failed " + std::to_string(failed) +
		                                      " of " + std::to_string(workers.size()) + " workers");
		Require(ReceiversClosed(*receivers, spec, {1, 2}), "a receiver of a stage that threw was left open");
		return StringUtil::Format("ok: %llu workers failed with the error of the stage that threw", failed);
	}

	// One stage writes two HASH exchanges: a stage that keeps 10 rows of the first stops reading it, the join that
	// reads the second still reads all of it.
	if (check == "limit") {
		NoiseFile file(db, row_count, MULTICAST_KEYS);
		vector<SplitDesc> splits;
		auto spec = SampleGraph(3, nodes, "w0", 0);
		spec.stages[0].plan = FileStage(db, file.path, splits);
		spec.stages[0].outputs = {1, 2};
		auto limit = make_uniq<LogicalLimit>(BoundLimitNode::ConstantValue(10), BoundLimitNode());
		limit->children.push_back(MakeExchangeScan(1, one, TableIndex(7)));
		limit->ResolveOperatorTypes();
		spec.stages[1].plan = SerializePlan(*limit);
		spec.stages[1].placement = Placement::FIXED;
		spec.stages[1].inputs = {1};
		spec.stages[1].outputs = {3};
		spec.stages[2].plan = JoinStage(2, 3);
		spec.stages[2].output_types = two;
		spec.stages[2].inputs = {2, 3};
		spec.stages[2].outputs = {0};
		spec.exchanges = {MakeEdge(0, 2, INITIATOR_STAGE, ExchangeKind::GATHER), MakeEdge(1, 0, 1, ExchangeKind::HASH),
		                  MakeEdge(2, 0, 2, ExchangeKind::HASH), MakeEdge(3, 1, 2, ExchangeKind::HASH)};
		CheckStageGraph(spec);
		auto receivers = make_shared_ptr<ReceiverRegistry>();
		auto workers = RunGraph(db, spec, session, receivers, {{"scan", splits}});
		idx_t limited = 0, in = 0;
		for (auto &worker : workers) {
			Require(worker->outcome.outcome.ok,
			        "a worker of a reader that stops early failed: " + worker->outcome.outcome.message);
			limited += worker->outcome.stages[1].rows_out;
			in += worker->outcome.stages[2].rows_in;
		}
		Require(limited <= 2 * 10, "a stage that keeps 10 rows sent " + std::to_string(limited));
		Require(in == row_count + limited, "the other reader of a stage one of whose readers stopped early read " +
		                                       std::to_string(in - limited) + " of its " + std::to_string(row_count) +
		                                       " rows");
		Require(ReceiversClosed(*receivers, spec, {1, 2, 3}), "a receiver of a reader that stops early was left open");
		return StringUtil::Format("ok: %llu rows read past a reader that kept %llu", in - limited, limited);
	}

	// One stage writes a HASH and a BROADCAST, each of which feeds a runtime filter: every task tells each filter
	// what it collected of all its rows.
	if (check == "filters") {
		NoiseFile file(db, row_count, MULTICAST_KEYS);
		const auto keys = CountOf(db, "SELECT count(i) FROM read_parquet('" + file.path + "')");
		const auto expected = CountOf(db, "SELECT count(*) FROM read_parquet('" + file.path +
		                                      "') a JOIN read_parquet('" + file.path + "') b USING (i)");
		vector<SplitDesc> splits;
		auto spec = SampleGraph(3, nodes, "w0", 0);
		spec.stages[0].plan = FileStage(db, file.path, splits);
		spec.stages[0].outputs = {1, 2};
		// (a SOURCE stage, every task of which reads the whole BROADCAST)
		spec.stages[1].plan = SerializePlan(*MakeExchangeScan(2, one, TableIndex(7)));
		spec.stages[1].inputs = {2};
		spec.stages[1].outputs = {3};
		spec.stages[2].plan = JoinStage(1, 3);
		spec.stages[2].output_types = two;
		spec.stages[2].inputs = {1, 3};
		spec.stages[2].outputs = {0};
		spec.exchanges = {MakeEdge(0, 2, INITIATOR_STAGE, ExchangeKind::GATHER), MakeEdge(1, 0, 2, ExchangeKind::HASH),
		                  MakeEdge(2, 0, 1, ExchangeKind::BROADCAST), MakeEdge(3, 1, 2, ExchangeKind::HASH)};
		for (idx_t f = 0; f < 2; f++) {
			RuntimeFilterSpec filter;
			filter.id = f;
			filter.exchange = f + 1;
			filter.columns = {0};
			filter.stage = 1;
			filter.scan_table_index = 7;
			filter.scan_columns = {ColumnIndex(0)};
			filter.scan_positions = {0};
			spec.filters.push_back(std::move(filter));
		}
		CheckStageGraph(spec);
		mutex lock;
		map<std::pair<idx_t, idx_t>, string> reported;
		auto receivers = make_shared_ptr<ReceiverRegistry>();
		auto workers = RunGraph(db, spec, session, receivers, {{"scan", splits}},
		                        [&](idx_t filter, idx_t task, const string &values) {
			                        lock_guard<mutex> guard(lock);
			                        reported[std::make_pair(filter, task)] = values;
		                        });
		idx_t rows = 0;
		for (auto &worker : workers) {
			Require(worker->outcome.outcome.ok,
			        "a worker of a HASH and a BROADCAST of one stage failed: " + worker->outcome.outcome.message);
			rows += worker->rows->rows;
		}
		// (every task of stage 1 reads all of the BROADCAST: the join gets each of its rows once per task)
		Require(rows == 2 * expected, "a join of a HASH and a BROADCAST of one stage returned " + std::to_string(rows) +
		                                  " rows, not " + std::to_string(2 * expected));
		for (idx_t f = 0; f < 2; f++) {
			idx_t collected = 0;
			for (idx_t task = 0; task < 2; task++) {
				auto entry = reported.find(std::make_pair(f, task));
				Require(entry != reported.end() && !entry->second.empty(),
				        StringUtil::Format("task %llu did not report filter %llu of exchange %llu", task, f, f + 1));
				collected += CollectedFilter::Decode(entry->second).rows;
			}
			Require(collected == keys,
			        StringUtil::Format("filter %llu collected %llu rows, not %llu", f, collected, keys));
		}
		Require(ReceiversClosed(*receivers, spec, {1, 2, 3}),
		        "a receiver of a HASH and a BROADCAST of one stage was left open");
		return StringUtil::Format("ok: filters of a HASH and a BROADCAST each collected %llu rows", keys);
	}

	// As self_join, each of the two exchanges feeding a runtime filter of another scan (stage 1, which is given no
	// split; an ANTI join with its rows keeps every row of the self join): the probe side is held back while the
	// join reads its build side. Every task reports each filter once it has produced its rows, before it delivers
	// what it held back (nothing is joined yet then), and what it reports is all of its rows, also those of the
	// route that held them back. The join gets every row afterwards.
	if (check == "filters_held") {
		NoiseFile file(db, row_count, MULTICAST_KEYS);
		const auto keys = CountOf(db, "SELECT count(i) FROM read_parquet('" + file.path + "')");
		const auto expected = CountOf(db, "SELECT count(*) FROM read_parquet('" + file.path +
		                                      "') a JOIN read_parquet('" + file.path + "') b USING (i)");
		// (the splits of stage 1 are not handed out)
		vector<SplitDesc> splits, none;
		auto spec = SampleGraph(3, nodes, "w0", 0);
		spec.stages[0].plan = FileStage(db, file.path, splits);
		spec.stages[0].outputs = {1, 2};
		spec.stages[1].plan = FileStage(db, file.path, none, "filtered");
		spec.stages[1].outputs = {3};
		{
			auto anti = make_uniq<LogicalComparisonJoin>(JoinType::ANTI);
			anti->children.push_back(MakeJoin(1, 2));
			anti->children.push_back(MakeExchangeScan(3, one, TableIndex(9)));
			const ColumnBinding probe(TableIndex(7), ProjectionIndex(0));
			const ColumnBinding build(TableIndex(9), ProjectionIndex(0));
			anti->conditions.emplace_back(make_uniq<BoundColumnRefExpression>(LogicalType::BIGINT, probe),
			                              make_uniq<BoundColumnRefExpression>(LogicalType::BIGINT, build),
			                              ExpressionType::COMPARE_EQUAL);
			anti->ResolveOperatorTypes();
			spec.stages[2].plan = SerializePlan(*anti);
		}
		spec.stages[2].output_types = two;
		spec.stages[2].inputs = {1, 2, 3};
		spec.stages[2].outputs = {0};
		spec.exchanges = {MakeEdge(0, 2, INITIATOR_STAGE, ExchangeKind::GATHER), MakeEdge(1, 0, 2, ExchangeKind::HASH),
		                  MakeEdge(2, 0, 2, ExchangeKind::HASH), MakeEdge(3, 1, 2, ExchangeKind::BROADCAST)};
		for (idx_t f = 0; f < 2; f++) {
			RuntimeFilterSpec filter;
			filter.id = f;
			filter.exchange = f + 1;
			filter.columns = {0};
			filter.stage = 1;
			filter.scan_table_index = 7;
			filter.scan_columns = {ColumnIndex(0)};
			filter.scan_positions = {0};
			spec.filters.push_back(std::move(filter));
		}
		CheckStageGraph(spec);
		vector<shared_ptr<CountingConsumer>> returned;
		for (idx_t w = 0; w < nodes.size(); w++) {
			returned.push_back(make_shared_ptr<CountingConsumer>());
		}
		mutex lock;
		map<std::pair<idx_t, idx_t>, string> reported;
		idx_t joined_when_reported = 0;
		auto receivers = make_shared_ptr<ReceiverRegistry>();
		auto workers = RunGraph(
		    db, spec, session, receivers, {{"scan", splits}},
		    [&](idx_t filter, idx_t task, const string &values) {
			    idx_t joined = 0;
			    for (auto &consumer : returned) {
				    joined += consumer->rows;
			    }
			    lock_guard<mutex> guard(lock);
			    reported[std::make_pair(filter, task)] = values;
			    joined_when_reported = MaxValue(joined_when_reported, joined);
		    },
		    returned);
		idx_t rows = 0;
		for (auto &worker : workers) {
			Require(worker->outcome.outcome.ok,
			        "a worker of a stage that holds back filtered rows failed: " + worker->outcome.outcome.message);
			rows += worker->rows->rows;
		}
		Require(rows == expected, "a self join whose probe side was held back returned " + std::to_string(rows) +
		                              " rows, not " + std::to_string(expected));
		Require(joined_when_reported == 0,
		        StringUtil::Format("the filters were reported after the join returned %llu rows: after what was held "
		                           "back went out",
		                           joined_when_reported));
		for (idx_t f = 0; f < 2; f++) {
			idx_t collected = 0;
			for (idx_t task = 0; task < 2; task++) {
				auto entry = reported.find(std::make_pair(f, task));
				Require(entry != reported.end() && !entry->second.empty(),
				        StringUtil::Format("task %llu did not report filter %llu of exchange %llu", task, f, f + 1));
				collected += CollectedFilter::Decode(entry->second).rows;
			}
			Require(collected == keys,
			        StringUtil::Format("filter %llu collected %llu rows, not %llu", f, collected, keys));
		}
		Require(ReceiversClosed(*receivers, spec, {1, 2, 3}),
		        "a receiver of a stage that held back rows was left open");
		return StringUtil::Format("ok: filters reported before the held rows went out each collected %llu rows", keys);
	}

	// A FORWARD hands the rows of each task to the task of its reader on the same node: the worker that scans
	// every split reads every row, the other one none
	if (check == "forward") {
		NoiseFile file(db, row_count, MULTICAST_KEYS);
		vector<SplitDesc> splits;
		auto spec = SampleGraph(2, nodes, "w0", 0);
		spec.stages[0].plan = FileStage(db, file.path, splits);
		spec.stages[0].outputs = {1};
		spec.stages[1].plan = SerializePlan(*MakeExchangeScan(1, one, TableIndex(7)));
		spec.stages[1].inputs = {1};
		spec.stages[1].outputs = {0};
		spec.exchanges = {MakeEdge(0, 1, INITIATOR_STAGE, ExchangeKind::GATHER),
		                  MakeEdge(1, 0, 1, ExchangeKind::FORWARD)};
		CheckStageGraph(spec);
		auto receivers = make_shared_ptr<ReceiverRegistry>();
		auto workers = RunGraph(db, spec, session, receivers, {{"scan", splits}});
		idx_t rows = 0;
		for (idx_t w = 0; w < workers.size(); w++) {
			auto &outcome = workers[w]->outcome;
			Require(outcome.outcome.ok, "a worker of a FORWARD failed: " + outcome.outcome.message);
			Require(outcome.stages[1].rows_in == outcome.stages[0].rows_out,
			        StringUtil::Format("task %llu of a FORWARD wrote %llu rows and its reader read %llu", w,
			                           outcome.stages[0].rows_out, outcome.stages[1].rows_in));
			rows += workers[w]->rows->rows;
		}
		Require(workers[0]->rows->rows == row_count && rows == row_count,
		        StringUtil::Format("the worker that scanned every row returned %llu of %llu through a FORWARD",
		                           workers[0]->rows->rows.load(), row_count));
		Require(ReceiversClosed(*receivers, spec, {1}), "a receiver of a FORWARD was left open");
		return StringUtil::Format("ok: %llu rows forwarded", rows);
	}

	// A FORWARD whose reader is a SINGLE stage is refused
	if (check == "forward_single") {
		auto spec = SampleGraph(2, nodes, "w0", 0);
		spec.stages[1].placement = Placement::SINGLE;
		spec.stages[1].task_count = 1;
		spec.stages[1].inputs = {1};
		spec.stages[0].outputs = {1};
		spec.stages[1].outputs = {0};
		spec.exchanges = {MakeEdge(0, 1, INITIATOR_STAGE, ExchangeKind::GATHER),
		                  MakeEdge(1, 0, 1, ExchangeKind::FORWARD)};
		CheckStageGraph(spec);
		return "a graph with a FORWARD to a SINGLE stage was accepted";
	}

	// A worker without a task has no reader of the rows it would forward
	if (check == "forward_no_task") {
		auto spec = SampleGraph(2, nodes, "w0", -1);
		spec.stages[1].inputs = {1};
		spec.stages[0].outputs = {1};
		spec.stages[1].outputs = {0};
		spec.exchanges = {MakeEdge(0, 1, INITIATOR_STAGE, ExchangeKind::GATHER),
		                  MakeEdge(1, 0, 1, ExchangeKind::FORWARD)};
		CheckStageGraph(spec);
		return "a graph with a FORWARD to a worker without a task was accepted";
	}

	// A FIXED stage of fewer tasks than nodes runs on the first of them: every row of the HASH goes to its tasks,
	// and only the producers that have a task of a stage send its readers an end
	if (check == "partial_nodes") {
		NoiseFile file(db, row_count, MULTICAST_KEYS);
		vector<SplitDesc> splits;
		auto spec = SampleGraph(2, nodes, "w0", 0);
		spec.stages[0].plan = FileStage(db, file.path, splits);
		spec.stages[1].plan = SerializePlan(*MakeExchangeScan(0, one, TableIndex(7)));
		spec.stages[1].task_count = 1;
		CheckStageGraph(spec);
		auto receivers = make_shared_ptr<ReceiverRegistry>();
		auto workers = RunGraph(db, spec, session, receivers, {{"scan", splits}});
		idx_t sent = 0;
		for (idx_t w = 0; w < workers.size(); w++) {
			auto &outcome = workers[w]->outcome;
			Require(outcome.outcome.ok, "a worker of a stage on part of the nodes failed: " + outcome.outcome.message);
			Require(outcome.stages[1].ran == (w == 0), StringUtil::Format("worker %llu ran a stage of one task", w));
			sent += outcome.stages[0].rows_out;
		}
		Require(sent == row_count && workers[0]->outcome.stages[1].rows_in == row_count &&
		            workers[0]->rows->rows == row_count && workers[1]->rows->rows == 0,
		        StringUtil::Format("of %llu rows %llu were sent, %llu read by the one task and %llu returned by the "
		                           "node without one",
		                           row_count, sent, workers[0]->outcome.stages[1].rows_in,
		                           workers[1]->rows->rows.load()));
		bool closed = false;
		Require(!receivers->Find(ReceiverKey {spec.graph_id, ExchangeReceiverId(0, 0)}, closed) && closed,
		        "the receiver of the one task was left open");
		closed = false;
		Require(!receivers->Find(ReceiverKey {spec.graph_id, ExchangeReceiverId(0, 1)}, closed) && !closed,
		        "the node without a task of the stage had a receiver of it");
		return StringUtil::Format("ok: %llu rows to 1 of %llu tasks", workers[0]->rows->rows.load(), nodes.size());
	}

	// A FIXED stage of no task is refused
	if (check == "task_count_zero") {
		auto spec = SampleGraph(2, nodes, "w0", 0);
		spec.stages[1].task_count = 0;
		CheckStageGraph(spec);
		return "a graph with a FIXED stage of no task was accepted";
	}

	// A stage that names one exchange twice among those it writes is refused
	if (check == "twice") {
		auto spec = SampleGraph(2, nodes, "w0", 0);
		spec.stages[0].outputs = {0, 0};
		CheckStageGraph(spec);
		return "a graph whose stage writes an exchange twice was accepted";
	}
	throw InvalidInputException("skein_exchange_selftest: no check named '%s'", check);
}

} // namespace skein
