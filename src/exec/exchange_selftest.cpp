#include "skein/exec/exchange.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/vector/unified_vector_format.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/parser/statement/logical_plan_statement.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

#include "skein/exec/remote_exec.hpp"
#include "skein/exec/rpc_worker.hpp"
#include "skein/exec/send_buffer.hpp"
#include "skein/exec/stage_graph.hpp"
#include "skein/planner/plan_codec.hpp"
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
bool OfferUntilTaken(PartitionConsumer &partition, DataChunk &chunk, optional_ptr<ChunkConsumerLocal> local) {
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

//! An inner join of what stages 0 and 1 return, a BIGINT column each, on those columns: the plan of a stage that
//! reads two others
string JoinStage() {
	const vector<LogicalType> types {LogicalType::BIGINT};
	auto join = make_uniq<LogicalComparisonJoin>(JoinType::INNER);
	join->children.push_back(MakeExchangeScan(0, types, TableIndex(7)));
	join->children.push_back(MakeExchangeScan(1, types, TableIndex(8)));
	join->conditions.emplace_back(
	    make_uniq<BoundColumnRefExpression>(LogicalType::BIGINT, ColumnBinding(TableIndex(7), ProjectionIndex(0))),
	    make_uniq<BoundColumnRefExpression>(LogicalType::BIGINT, ColumnBinding(TableIndex(8), ProjectionIndex(0))),
	    ExpressionType::COMPARE_EQUAL);
	join->ResolveOperatorTypes();
	return SerializePlan(*join);
}

//! A Parquet file of `rows` BIGINT values that do not compress, in the directory for temporary files; removed
//! when this goes
struct NoiseFile {
	NoiseFile(DatabaseInstance &db, idx_t rows) : fs(FileSystem::GetFileSystem(db)) {
		auto directory = FileSystem::GetEnvVariable("TMPDIR");
		path = fs.JoinPath(directory.empty() ? "/tmp" : directory,
		                   "skein-selftest-" + UUID::ToString(UUID::GenerateRandomUUID()) + ".parquet");
		Connection connection(db);
		auto written = connection.Query("COPY (SELECT (hash(i) >> 1)::BIGINT AS i FROM range(" + std::to_string(rows) +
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
	// registered: the fields of a later build, placements other than SOURCE and FIXED, and exchanges that do not
	// agree with the stages that write and read them.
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
		expect(graph, "this build does not run BROADCAST exchanges", "a BROADCAST was taken");
		graph = base;
		graph.exchanges[1].order = {{0, OrderType::ASCENDING, OrderByNullType::NULLS_LAST}};
		expect(graph, "this build does not run ordered exchanges", "an order was taken");
		graph = base;
		graph.exchanges[0].limit = 10;
		expect(graph, "this build does not run exchanges that stop early", "a limit was taken");
		graph = base;
		graph.exchanges[0].offset = 1;
		expect(graph, "this build does not run exchanges that stop early", "an offset was taken");
		graph = base;
		graph.exchanges[2].max_bytes = 1;
		expect(graph, "this build does not run exchanges with a size limit", "a size limit was taken");
		graph = base;
		graph.stages[2].placement = Placement::SINGLE;
		expect(graph, "runs on SINGLE: this build runs SOURCE and FIXED stages only", "a SINGLE stage was taken");
		graph = base;
		graph.stages[0].placement = Placement::INITIATOR;
		expect(graph, "runs on INITIATOR: this build runs SOURCE and FIXED stages only",
		       "an INITIATOR stage was taken");
		graph = base;
		graph.stages[0].outputs.clear();
		expect(graph, "stage 0 of graph " + graph.graph_id + " writes 0 exchanges, not one",
		       "a stage that writes nothing was taken");
		graph = base;
		graph.stages[1].outputs = {1, 0};
		expect(graph, "stage 1 of graph " + graph.graph_id + " writes 2 exchanges, not one",
		       "a stage that writes two exchanges was taken");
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
		graph = base;
		graph.stages[0].outputs = {1};
		graph.stages[1].outputs = {0};
		graph.exchanges[0].producer = 1;
		graph.exchanges[1].producer = 0;
		expect(graph, "this build numbers an exchange as the stage that writes it",
		       "an exchange numbered apart from its producer was taken");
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
		expect(graph, "exchange 1 of graph " + graph.graph_id + " is a GATHER: one a stage reads is a HASH",
		       "a GATHER was read by a stage");
		graph = base;
		graph.exchanges[2].kind = ExchangeKind::HASH;
		graph.exchanges[2].keys = {0};
		expect(graph, "exchange 2 of graph " + graph.graph_id + ", of its last stage, is not the GATHER",
		       "the last stage wrote a HASH");
		graph = base;
		graph.exchanges[2].consumer = 1;
		expect(graph, "exchange 2 of graph " + graph.graph_id + ", of its last stage, is not the GATHER",
		       "the rows of the last stage went to a stage");
		graph = base;
		graph.exchanges[0].keys = {1};
		expect(graph, "exchange 0 of graph " + graph.graph_id + " has key 1 and 1 columns",
		       "a key the stage does not return was taken");
		graph = base;
		graph.stages[1].task_count = 1;
		expect(graph, "stage 1 of graph " + graph.graph_id + " has 1 tasks and the graph 2 nodes",
		       "a stage with other tasks than nodes was taken");
		graph = base;
		graph.stages[0].inputs = {0};
		expect(graph, "stage 0 of graph " + graph.graph_id + " is a SOURCE and reads an exchange",
		       "a SOURCE stage read an exchange");
		graph = base;
		graph.nodes.push_back({"w1", string()});
		expect(graph, "lists producer w1 twice", "a node listed twice was taken");
		graph = base;
		graph.task = 1;
		expect(graph, "has task 1 run by w1, not by worker w0", "a worker ran the task of another");
		graph = base;
		graph.stages.pop_back();
		expect(graph, "has 2 stages and 3 exchanges", "a graph of more exchanges than stages was taken");
		graph = SampleGraph(1, {{"w0", string()}}, "w0", 0);
		expect(graph, "has 1 stages", "a graph of one stage was taken");
		checks += 25;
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
				Require(error.find("this session has no rows of stage 3 to read") != string::npos,
				        "a stage without an exchange ran: " + error);
				// (the rows of another stage are not those the scan asks for)
				auto other_bytes = SerializePlan(*MakeExchangeScan(4, types, TableIndex(7)));
				auto other = make_shared_ptr<ScriptedInput>(vector<string> {"p1"}, 1, false);
				error = RunStage(db, other_bytes, types, other, rows, sum);
				Require(error.find("this session has no rows of stage 4 to read") != string::npos && other->starts == 0,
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

	return "ok: " + std::to_string(checks) + " exchange checks";
}

} // namespace skein
