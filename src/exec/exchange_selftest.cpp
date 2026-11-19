#include "skein/exec/exchange.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/vector/unified_vector_format.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/parser/statement/logical_plan_statement.hpp"

#include "skein/exec/remote_exec.hpp"
#include "skein/exec/remote_worker.hpp"
#include "skein/membership/nodes.hpp"
#include "skein/planner/plan_codec.hpp"
#include "skein/split/split_scan.hpp"
#include "skein/wire/link.hpp"

#include <chrono>
#include <thread>

namespace skein {

using namespace duckdb;

namespace {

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
vector<idx_t> BucketsOf(DataChunk &chunk, idx_t key_count, idx_t bucket_count) {
	Vector hashes(LogicalType::HASH);
	vector<SelectionVector> selections;
	vector<idx_t> counts;
	ExchangeBuckets(chunk, key_count, bucket_count, hashes, selections, counts);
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

//! Reads `bucket` to its end without waiting; returns the rows, and the end event in `end`
idx_t Drain(ExchangeOutbox &outbox, idx_t bucket, WorkerEvent &end) {
	idx_t rows = 0;
	while (true) {
		WorkerEvent event;
		auto gate = make_shared_ptr<Gate>();
		auto poll = outbox.TryNext(bucket, event, gate->Callback(gate));
		Require(poll == StreamPoll::EVENT, "a finished bucket was not readable to its end");
		if (event.kind == WorkerEventKind::DATA) {
			rows += event.chunk->size();
			continue;
		}
		end = std::move(event);
		WorkerEvent after;
		Require(outbox.TryNext(bucket, after, gate->Callback(gate)) == StreamPoll::CLOSED,
		        "a bucket had something after its end");
		return rows;
	}
}

//! Reads `bucket` to its end, waiting for it; returns the rows, and the end event in `end`
idx_t WaitForEnd(ExchangeOutbox &outbox, idx_t bucket, WorkerEvent &end) {
	auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
	idx_t rows = 0;
	while (true) {
		WorkerEvent event;
		auto gate = make_shared_ptr<Gate>();
		auto poll = outbox.TryNext(bucket, event, gate->Callback(gate));
		if (poll == StreamPoll::PENDING) {
			Require(gate->Wait(deadline), "a bucket did not end");
			continue;
		}
		Require(poll == StreamPoll::EVENT, "a bucket ended without its end");
		if (event.kind == WorkerEventKind::DATA) {
			rows += event.chunk->size();
			continue;
		}
		end = std::move(event);
		return rows;
	}
}

//! Two ends of a connection on this machine
void ConnectPair(unique_ptr<Link> &near, unique_ptr<Link> &far) {
	Listener listener("127.0.0.1", 0);
	std::thread accepting([&]() { far = listener.Accept(); });
	near = Link::Connect("127.0.0.1", listener.Port(), 2000);
	accepting.join();
	Require(near && far, "no connection on this machine");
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
	session->exchange = std::move(input);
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

//! Tells a node to wait until Release(), then hands it one split; keeps what the node reported it read
class HeldDistributor : public SplitDistributor {
public:
	TaskReply OnTaskRequest(const string &, const string &scan_id, idx_t) override {
		TaskReply reply;
		asked++;
		if (!released) {
			reply.status = TaskReplyStatus::WAIT;
			return reply;
		}
		if (!handed.exchange(true)) {
			SplitDesc split;
			split.split_id = 7;
			split.scan_id = scan_id;
			reply.splits.push_back(std::move(split));
			reply.status = TaskReplyStatus::SPLITS;
		}
		return reply;
	}
	void OnNodeSeen(const string &) override {
	}
	void OnNodeBusy(const string &) override {
	}
	void Drain() override {
	}
	void OnNodeRead(const string &, const string &scan_id, idx_t rows, idx_t bytes) override {
		{
			lock_guard<mutex> guard(lock);
			read = scan_id + " " + std::to_string(rows) + " " + std::to_string(bytes);
		}
		reported->Callback(reported)();
	}
	string Read() {
		lock_guard<mutex> guard(lock);
		return read;
	}

	atomic<bool> released {false};
	atomic<bool> handed {false};
	atomic<idx_t> asked {0};
	shared_ptr<Gate> reported = make_shared_ptr<Gate>();

private:
	mutex lock;
	string read;
};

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
		auto buckets_a = BucketsOf(*a, 1, 4);
		Require(buckets_a == BucketsOf(*a, 1, 4), "bucketing the same chunk twice differed");
		auto buckets_b = BucketsOf(*b, 1, 4);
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
		for (auto bucket : BucketsOf(*constant, 1, 4)) {
			Require(bucket == bucket_of_key["42"], "a constant key went to another bucket than the same flat key");
		}
		// two key columns: the second one counts
		Require(BucketsOf(*a, 2, 4) == BucketsOf(*a, 2, 4), "bucketing by two columns is not repeatable");
		Require(BucketsOf(*a, 2, 4) != buckets_a, "the second key column made no difference");
		checks += 5;
	}

	// Every bucket gets a share of 10000 distinct keys, none more than twice the average.
	{
		auto chunks = TenThousandKeys();
		for (idx_t bucket_count : {1, 2, 3, 4, 7}) {
			vector<idx_t> totals(bucket_count, 0);
			for (auto &chunk : chunks) {
				for (auto bucket : BucketsOf(*chunk, 1, bucket_count)) {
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
			ExchangeBuckets(*chunk, 1, 4, hashes, selections, counts);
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

	// The limit: a bucket over it takes nothing, not even the rows of other buckets; reading frees it and calls
	// the waiting producer once. Finish flushes the rows still collected.
	{
		auto outbox = make_shared_ptr<ExchangeOutbox>(1, 1, 1);
		auto first = MakeKeys(0, 10);
		auto second = MakeKeys(10, 5);
		Require(outbox->Offer(*first, [] {}) == StreamPush::ACCEPTED, "the first chunk was not taken");
		auto gate = make_shared_ptr<Gate>();
		Require(outbox->Offer(*second, gate->Callback(gate)) == StreamPush::FULL, "a full bucket took a chunk");
		Require(outbox->RowsOut() == 10, "a refused chunk was counted");
		outbox->Open(0);
		bool second_open_threw = false;
		try {
			outbox->Open(0);
		} catch (std::exception &) {
			second_open_threw = true;
		}
		Require(second_open_threw, "a bucket was opened twice");
		WorkerEvent event;
		Require(outbox->TryNext(0, event, [] {}) == StreamPoll::EVENT && event.kind == WorkerEventKind::DATA &&
		            event.chunk->size() == 10,
		        "the first chunk was not read back whole");
		Require(gate->Calls() == 1, "reading a full bucket did not call the waiting producer once");
		Require(outbox->Offer(*second, gate->Callback(gate)) == StreamPush::ACCEPTED, "a freed bucket refused");
		outbox->Finish(EndEvent(WorkerEventKind::END_OF_STREAM));
		WorkerEvent end;
		Require(Drain(*outbox, 0, end) == 5 && end.kind == WorkerEventKind::END_OF_STREAM,
		        "the rows of the second chunk or the end were lost");
		Require(gate->Calls() == 1 && outbox->RowsOut() == 15, "the producer was called again or rows were lost");
		checks += 5;

		// with room to spare a reader waits until a chunk is full or the producer ends
		auto roomy = make_shared_ptr<ExchangeOutbox>(1, 1, 1 << 20);
		roomy->Open(0);
		auto reader = make_shared_ptr<Gate>();
		Require(roomy->TryNext(0, event, reader->Callback(reader)) == StreamPoll::PENDING, "an empty bucket read");
		Require(roomy->Offer(*first, [] {}) == StreamPush::ACCEPTED, "a roomy bucket refused");
		Require(reader->Calls() == 0, "a reader was woken before a chunk was complete");
		roomy->Finish(EndEvent(WorkerEventKind::END_OF_STREAM));
		Require(reader->Calls() == 1, "the end did not wake the reader once");
		Require(Drain(*roomy, 0, end) == 10, "Finish did not flush the rows collected");
		checks += 2;
	}

	// What a bucket holds is its own: strings, lists and structs read back after the offered chunk is gone.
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
		auto outbox = make_shared_ptr<ExchangeOutbox>(3, 1, 1 << 20);
		{
			auto chunk = MakeChunk(types, values);
			Require(outbox->Offer(*chunk, [] {}) == StreamPush::ACCEPTED, "the nested chunk was not taken");
			// replace the strings in the offered chunk, then free it with what they were
			for (idx_t i = 0; i < chunk->size(); i++) {
				chunk->data[1].SetValue(i, Value(string(70, 'z')));
			}
		}
		outbox->Finish(EndEvent(WorkerEventKind::END_OF_STREAM));
		idx_t rows = 0;
		for (idx_t b = 0; b < 3; b++) {
			outbox->Open(b);
			while (true) {
				WorkerEvent event;
				Require(outbox->TryNext(b, event, [] {}) == StreamPoll::EVENT, "a nested bucket did not end");
				if (event.kind != WorkerEventKind::DATA) {
					break;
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
		}
		Require(rows == 300, "rows of the nested chunk were lost");
		checks++;
	}

	// Ends: Finish(EXCEPTION) ends every bucket, empty ones too, with it once; a second Finish adds nothing;
	// Close after the end leaves the readers alone and refuses producers.
	{
		auto outbox = make_shared_ptr<ExchangeOutbox>(3, 1, 1 << 20);
		Require(outbox->Offer(*MakeKeys(0, 2), [] {}) == StreamPush::ACCEPTED, "two keys were not taken");
		outbox->Finish(EndEvent(WorkerEventKind::EXCEPTION, "boom"));
		outbox->Finish(EndEvent(WorkerEventKind::END_OF_STREAM));
		Require(outbox->Offer(*MakeKeys(2, 2), [] {}) == StreamPush::CLOSED, "a finished outbox took rows");
		idx_t rows = 0;
		for (idx_t b = 0; b < 3; b++) {
			outbox->Open(b);
			WorkerEvent end;
			rows += Drain(*outbox, b, end);
			Require(end.kind == WorkerEventKind::EXCEPTION && end.message == "boom" && end.node_id == "w1",
			        "bucket " + std::to_string(b) + " did not end with the producer's exception");
		}
		Require(rows == 2, "rows collected before the exception were lost");
		outbox->Close();
		WorkerEvent event;
		Require(outbox->TryNext(0, event, [] {}) == StreamPoll::CLOSED, "Close after the end added an event");
		checks += 3;
	}

	// Close: waiting producers and readers are called once, readers get one EXCEPTION, producers CLOSED.
	{
		auto outbox = make_shared_ptr<ExchangeOutbox>(2, 1, 1);
		// keys that all go to bucket 0
		auto candidates = MakeKeys(0, 100);
		auto buckets = BucketsOf(*candidates, 1, 2);
		vector<vector<Value>> zero(2);
		for (idx_t row = 0; row < candidates->size(); row++) {
			if (buckets[row] == 0) {
				zero[0].push_back(candidates->GetValue(0, row));
				zero[1].push_back(candidates->GetValue(1, row));
			}
		}
		auto chunk = MakeChunk({LogicalType::BIGINT, LogicalType::VARCHAR}, zero);
		Require(outbox->Offer(*chunk, [] {}) == StreamPush::ACCEPTED, "bucket 0 refused its first chunk");
		auto writer = make_shared_ptr<Gate>();
		Require(outbox->Offer(*chunk, writer->Callback(writer)) == StreamPush::FULL, "bucket 0 is not full");
		outbox->Open(0);
		outbox->Open(1);
		auto reader = make_shared_ptr<Gate>();
		WorkerEvent event;
		Require(outbox->TryNext(1, event, reader->Callback(reader)) == StreamPoll::PENDING, "bucket 1 is not empty");
		outbox->Close();
		outbox->Close();
		Require(writer->Calls() == 1 && reader->Calls() == 1, "Close did not call the waiting sides once");
		Require(outbox->Offer(*chunk, [] {}) == StreamPush::CLOSED, "a closed outbox took rows");
		for (idx_t b = 0; b < 2; b++) {
			WorkerEvent end;
			Require(Drain(*outbox, b, end) == 0, "a closed bucket returned rows");
			Require(end.kind == WorkerEventKind::EXCEPTION &&
			            end.message.find("the exchange was cancelled") != string::npos,
			        "a closed bucket did not end with the cancellation");
		}
		outbox->Finish(EndEvent(WorkerEventKind::END_OF_STREAM));
		Require(outbox->TryNext(0, event, [] {}) == StreamPoll::CLOSED, "Finish after Close added an end");
		checks += 4;
	}

	// PartitionConsumer: FULL holds the executor back until the bucket has room, CLOSED stops it.
	{
		struct ProbeSignal : public InterruptDoneSignalState {
			bool Done() {
				return done;
			}
		};
		auto outbox = make_shared_ptr<ExchangeOutbox>(1, 1, 1);
		PartitionConsumer consumer(outbox);
		auto chunk = MakeKeys(0, 3);
		auto signal = make_shared_ptr<ProbeSignal>();
		InterruptState interrupt {weak_ptr<InterruptDoneSignalState>(signal)};
		Require(consumer.Offer(*chunk, interrupt) == ChunkOffer::ACCEPTED, "the consumer refused the first chunk");
		Require(consumer.Offer(*chunk, interrupt) == ChunkOffer::BLOCKED, "the consumer did not block");
		outbox->Open(0);
		WorkerEvent event;
		outbox->TryNext(0, event, [] {});
		Require(signal->Done(), "the blocked executor was not resumed when the bucket had room");
		outbox->Close();
		Require(consumer.Offer(*chunk, interrupt) == ChunkOffer::STOP, "the consumer did not stop");
		checks += 2;
	}

	// Four producers and four readers at once, with a limit that holds the producers back: every row arrives,
	// nobody waits forever, no callback is called twice.
	{
		const idx_t threads = 4;
		const idx_t chunks_per_producer = 40;
		auto outbox = make_shared_ptr<ExchangeOutbox>(threads, 1, 64 * 1024);
		auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
		atomic<idx_t> consumed {0};
		atomic<bool> hung {false};
		atomic<bool> called_twice {false};
		atomic<bool> failed {false};
		vector<std::thread> producers;
		vector<std::thread> readers;
		for (idx_t r = 0; r < threads; r++) {
			outbox->Open(r);
			readers.emplace_back([&, r]() {
				while (true) {
					WorkerEvent event;
					auto gate = make_shared_ptr<Gate>();
					auto poll = outbox->TryNext(r, event, gate->Callback(gate));
					if (poll == StreamPoll::CLOSED) {
						return;
					}
					if (poll == StreamPoll::PENDING) {
						if (!gate->Wait(deadline)) {
							hung = true;
							outbox->Close();
						}
						continue;
					}
					if (event.kind == WorkerEventKind::DATA) {
						consumed += event.chunk->size();
					} else if (event.kind == WorkerEventKind::EXCEPTION) {
						failed = true;
					}
				}
			});
		}
		for (idx_t p = 0; p < threads; p++) {
			producers.emplace_back([&, p]() {
				for (idx_t c = 0; c < chunks_per_producer; c++) {
					auto chunk =
					    MakeKeys(int64_t((p * chunks_per_producer + c) * STANDARD_VECTOR_SIZE), STANDARD_VECTOR_SIZE);
					while (true) {
						auto gate = make_shared_ptr<Gate>();
						auto push = outbox->Offer(*chunk, gate->Callback(gate));
						if (push == StreamPush::ACCEPTED) {
							break;
						}
						if (push == StreamPush::CLOSED) {
							return;
						}
						if (!gate->Wait(deadline)) {
							hung = true;
							outbox->Close();
							return;
						}
						// the callback is spent; a second call would be a bug
						std::this_thread::sleep_for(std::chrono::microseconds(50));
						if (gate->Calls() > 1) {
							called_twice = true;
						}
					}
				}
			});
		}
		for (auto &thread : producers) {
			thread.join();
		}
		outbox->Finish(EndEvent(WorkerEventKind::END_OF_STREAM));
		for (auto &thread : readers) {
			thread.join();
		}
		Require(!hung, "producers or readers waited forever");
		Require(!failed, "a bucket ended with an exception");
		Require(!called_twice, "a producer was called twice for one FULL");
		Require(consumed == threads * chunks_per_producer * STANDARD_VECTOR_SIZE && outbox->RowsOut() == consumed,
		        "rows were lost or duplicated: " + std::to_string(consumed.load()));
		checks += 2;
	}

	// The registry: a consumer that looks before the producer registered waits for it; one that waits in vain
	// gets nothing; Unregister empties it. Each database has one.
	{
		auto &db = DatabaseInstance::GetDatabase(context);
		Require(ExchangeRegistry::Get(db).get() == ExchangeRegistry::Get(db).get(), "two registries");
		auto registry = make_shared_ptr<ExchangeRegistry>();
		auto outbox = make_shared_ptr<ExchangeOutbox>(1, 1, 1);
		shared_ptr<ExchangeOutbox> found;
		std::thread consumer([&]() { found = registry->Find("x1", "w1", 20000); });
		std::this_thread::sleep_for(std::chrono::milliseconds(50));
		registry->Register("x1", "w1", outbox);
		consumer.join();
		Require(found == outbox, "Find did not wait for the outbox to be registered");
		bool twice_threw = false;
		try {
			registry->Register("x1", "w1", outbox);
		} catch (std::exception &) {
			twice_threw = true;
		}
		Require(twice_threw, "a producer was registered twice");
		auto start = std::chrono::steady_clock::now();
		Require(!registry->Find("x1", "w2", 50), "Find returned an outbox nobody registered");
		Require(std::chrono::steady_clock::now() - start >= std::chrono::milliseconds(50), "Find did not wait");
		Require(registry->Size() == 1, "the registry does not hold the outbox");
		registry->Unregister("x1", "w1");
		Require(registry->Size() == 0, "Unregister left the outbox");
		checks += 4;

		// A reader that gives up closes the outbox with its reason: at once when it is registered, at registration
		// when it is not yet. Another producer of the exchange is left alone.
		WorkerEvent cause;
		cause.node_id = "w9";
		cause.kind = WorkerEventKind::EXCEPTION;
		cause.exception_type = EnumUtil::ToString(ExceptionType::INVALID_INPUT);
		cause.message = "gave up";
		auto early = make_shared_ptr<ExchangeOutbox>(2, 1, 1 << 20);
		auto late = make_shared_ptr<ExchangeOutbox>(2, 1, 1 << 20);
		auto other = make_shared_ptr<ExchangeOutbox>(2, 1, 1 << 20);
		registry->Register("x2", "w1", early);
		registry->Register("x2", "w3", other);
		registry->Abandon("x2", "w1", cause);
		registry->Abandon("x2", "w2", cause);
		registry->Register("x2", "w2", late);
		for (auto &closed : {early, late}) {
			WorkerEvent end;
			Require(Drain(*closed, 1, end) == 0 && end.kind == WorkerEventKind::EXCEPTION && end.message == "gave up" &&
			            end.node_id == "w9",
			        "an abandoned outbox did not end its buckets with the reason: " + end.message);
			auto chunk = MakeKeys(0, 10);
			Require(closed->Offer(*chunk, nullptr) == StreamPush::CLOSED, "an abandoned outbox took rows");
		}
		auto chunk = MakeKeys(0, 10);
		Require(other->Offer(*chunk, nullptr) == StreamPush::ACCEPTED, "abandoning one producer closed another");
		Require(registry->Size() == 3, "an abandoned outbox was unregistered");
		registry->Unregister("x2", "w1");
		registry->Unregister("x2", "w2");
		registry->Unregister("x2", "w3");
		checks += 4;
	}

	// The readers of a consuming stage that is stopped close what they have not read to its end, with the first
	// error a producer ended with as the reason; the producer whose end they had is left alone.
	{
		auto registry = make_shared_ptr<ExchangeRegistry>();
		ExchangeSpec spec;
		spec.exchange_id = "x3";
		spec.worker_id = "p0";
		spec.bucket = 0;
		spec.bucket_count = 2;
		auto running = make_shared_ptr<ExchangeOutbox>(2, 1, 1 << 20);
		auto failed = make_shared_ptr<ExchangeOutbox>(2, 1, 1 << 20);
		auto ended = make_shared_ptr<ExchangeOutbox>(2, 1, 1 << 20);
		for (auto &name : {"p0", "p1", "p2"}) {
			spec.producers.push_back({name, string()});
		}
		registry->Register("x3", "p0", running);
		registry->Register("x3", "p1", failed);
		registry->Register("x3", "p2", ended);
		auto chunk = MakeKeys(0, 100);
		Require(running->Offer(*chunk, nullptr) == StreamPush::ACCEPTED, "the running producer took no rows");
		auto boom = EndEvent(WorkerEventKind::EXCEPTION, "boom");
		boom.node_id = "p1";
		failed->Finish(std::move(boom));
		ended->Finish(EndEvent(WorkerEventKind::END_OF_STREAM));
		auto input = MakeOutboxReaders(registry, spec, 10000);
		auto &stream = input->Start(context);
		// both ends arrive; the running producer's reader then waits for more
		auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
		idx_t ends = 0;
		while (ends < 2) {
			WorkerEvent event;
			auto gate = make_shared_ptr<Gate>();
			auto poll = stream.TryNext(event, gate->Callback(gate));
			if (poll == StreamPoll::PENDING) {
				Require(gate->Wait(deadline), "the readers did not deliver the ends of their producers");
				continue;
			}
			Require(poll == StreamPoll::EVENT, "the stream ended before the running producer");
			ends += event.kind == WorkerEventKind::DATA ? 0 : 1;
		}
		input->Cancel();
		input.reset();
		WorkerEvent end;
		Drain(*running, 1, end);
		Require(end.kind == WorkerEventKind::EXCEPTION && end.message == "boom" && end.node_id == "p1",
		        "a reader that stopped did not close its producer with the reason: " + end.message);
		Require(running->Offer(*chunk, nullptr) == StreamPush::CLOSED, "the producer a reader left still takes rows");
		running->WaitUntilRead();
		Require(Drain(*ended, 1, end) == 0 && end.kind == WorkerEventKind::END_OF_STREAM,
		        "a reader that had the end of its bucket closed the producer");
		checks += 3;
	}

	// A last frame before a connection closes goes out when it can at once, and never waits: not for a writer that
	// holds the connection, not for a peer that does not read.
	{
		unique_ptr<Link> near, far;
		ConnectPair(near, far);
		Require(near->ShutdownAfter(FrameType::EXCEPTION, EncodePayload(ExceptionFrame {"IO", "bye"})),
		        "the last frame did not go out on an idle connection");
		WireFrame frame;
		Require(far->Read(frame) && frame.type == FrameType::EXCEPTION &&
		            DecodePayload<ExceptionFrame>(frame.payload).message == "bye",
		        "the peer did not get the last frame");
		Require(!far->Read(frame), "the connection stayed open after the last frame");

		ConnectPair(near, far);
		atomic<idx_t> written {0};
		std::thread writer([&]() {
			string payload(64 * 1024, 'x');
			while (near->Write(FrameType::DATA, payload)) {
				written++;
			}
		});
		// the peer reads nothing: the writer ends up waiting in the socket, holding the connection
		idx_t last = 0;
		for (idx_t i = 0; i < 100; i++) {
			std::this_thread::sleep_for(std::chrono::milliseconds(50));
			if (written > 0 && written == last) {
				break;
			}
			last = written;
		}
		auto start = std::chrono::steady_clock::now();
		Require(!near->ShutdownAfter(FrameType::EXCEPTION, EncodePayload(ExceptionFrame {"IO", "bye"})),
		        "a last frame went out while another was being written");
		Require(std::chrono::steady_clock::now() - start < std::chrono::seconds(1), "the last frame waited");
		writer.join();
		checks += 5;
	}

	// Readers of producers on other nodes that are stopped tell each node why before they close the connection:
	// the first error a producer ended with, else that the exchange was cancelled.
	for (bool failed : {true, false}) {
		auto registry = make_shared_ptr<ExchangeRegistry>();
		Listener listener("127.0.0.1", 0);
		ExchangeSpec spec;
		spec.exchange_id = failed ? "x4" : "x5";
		spec.worker_id = "p0";
		spec.bucket = 0;
		spec.bucket_count = 1;
		spec.producers.push_back({"p0", string()});
		spec.producers.push_back({"p1", "127.0.0.1:" + std::to_string(listener.Port())});
		auto own = make_shared_ptr<ExchangeOutbox>(1, 1, 1 << 20);
		registry->Register(spec.exchange_id, "p0", own);
		if (failed) {
			auto boom = EndEvent(WorkerEventKind::EXCEPTION, "boom");
			boom.node_id = "p0";
			own->Finish(std::move(boom));
		}
		// the node of p1: answers Hello, takes the request, sends nothing
		auto opened = make_shared_ptr<Gate>();
		string request, last_type, last_message, after;
		std::thread node([&]() {
			auto link = listener.Accept();
			WireFrame frame;
			if (!link->Read(frame) || frame.type != FrameType::HELLO) {
				return;
			}
			link->Write(FrameType::HELLO_ACK, LocalHello("p1"));
			if (!link->Read(frame) || frame.type != FrameType::EXCHANGE_OPEN) {
				return;
			}
			auto open = DecodePayload<ExchangeOpenFrame>(frame.payload);
			request = open.exchange_id + "/" + open.producer_id + "/" + std::to_string(open.bucket);
			opened->Callback(opened)();
			if (link->Read(frame)) {
				last_type = FrameTypeToString(frame.type);
				if (frame.type == FrameType::EXCEPTION) {
					last_message = DecodePayload<ExceptionFrame>(frame.payload).message;
				}
			}
			after = link->Read(frame) ? "another frame" : "closed";
		});
		auto input = MakeOutboxReaders(registry, spec, 10000);
		auto &stream = input->Start(context);
		auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
		bool asked = opened->Wait(deadline);
		// p0's end, when it failed, is in the stream before the readers are stopped
		while (failed) {
			WorkerEvent event;
			auto gate = make_shared_ptr<Gate>();
			auto poll = stream.TryNext(event, gate->Callback(gate));
			if (poll == StreamPoll::PENDING) {
				Require(gate->Wait(deadline), "the end of the failed producer did not arrive");
				continue;
			}
			Require(poll == StreamPoll::EVENT, "the stream ended before the remote producer");
			if (event.kind == WorkerEventKind::EXCEPTION) {
				break;
			}
		}
		input->Cancel();
		node.join();
		input.reset();
		listener.Close();
		Require(asked && request == spec.exchange_id + "/p1/0", "the node was not asked for the bucket: " + request);
		auto expected = failed ? string("boom") : string("skein: the exchange was cancelled");
		Require(last_type == "EXCEPTION" && last_message == expected && after == "closed",
		        "a stopped reader did not tell the node why: " + last_type + " " + last_message + " " + after);
		registry->Unregister(spec.exchange_id, "p0");
		checks += 2;
	}

	// A node closes the outbox a consumer gave up on with the reason the consumer sent, also while it is held up
	// writing rows the consumer no longer reads; without a reason, with the news that the consumer went away.
	{
		auto &db = DatabaseInstance::GetDatabase(context);
		auto registry = ExchangeRegistry::Get(db);
		SkeinServer server(db, "127.0.0.1", 0, "selftest-node");
		NodeAddress address;
		address.host = "127.0.0.1";
		address.port = server.Port();
		for (bool reason : {true, false}) {
			auto exchange_id = UUID::ToString(UUID::GenerateRandomUUID());
			auto outbox = make_shared_ptr<ExchangeOutbox>(2, 1, idx_t(1) << 30);
			registry->Register(exchange_id, "selftest-node", outbox);
			// more rows than the connection holds: the node waits in a write once the consumer stops reading
			for (int64_t first = 0; first < 400 * int64_t(STANDARD_VECTOR_SIZE); first += STANDARD_VECTOR_SIZE) {
				auto chunk = MakeKeys(first, STANDARD_VECTOR_SIZE);
				Require(outbox->Offer(*chunk, nullptr) == StreamPush::ACCEPTED, "the outbox took no rows");
			}
			outbox->Open(1);
			HelloFrame peer;
			auto link = ConnectNode(address, peer);
			ExchangeOpenFrame open;
			open.exchange_id = exchange_id;
			open.producer_id = "selftest-node";
			open.bucket = 0;
			open.wait_ms = 10000;
			Require(link->Write(FrameType::EXCHANGE_OPEN, open), "the request did not go out");
			WireFrame frame;
			Require(link->Read(frame) && frame.type == FrameType::DATA, "the node served no rows of the bucket");
			if (reason) {
				Require(link->ShutdownAfter(FrameType::EXCEPTION,
				                            EncodePayload(ExceptionFrame {"Invalid Input", "gave up: boom"})),
				        "the reason did not go out");
			} else {
				link->Shutdown();
			}
			link.reset();
			WorkerEvent end;
			WaitForEnd(*outbox, 1, end);
			if (reason) {
				Require(end.kind == WorkerEventKind::EXCEPTION && end.exception_type == "Invalid Input" &&
				            end.message == "gave up: boom",
				        "the node did not close the outbox with the consumer's reason: " + end.message);
			} else {
				Require(end.kind == WorkerEventKind::EXCEPTION &&
				            end.message.find("the consumer of bucket 0 went away") != string::npos,
				        "the node did not close the outbox when the consumer went away: " + end.message);
			}
			registry->Unregister(exchange_id, "selftest-node");
			checks += 2;
		}
	}

	// skein_exchange_scan in a consuming stage: its plan survives a round trip; it waits for its input, returns
	// every row of every producer and ends when all of them have; a producer's error is the stage's, naming the
	// producer, and stops the input; a stage without an exchange refuses to run.
	{
		auto &db = DatabaseInstance::GetDatabase(context);
		vector<LogicalType> types {LogicalType::BIGINT, LogicalType::VARCHAR};
		auto bytes = SerializePlan(*MakeExchangeScan(types, TableIndex(7)));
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
				Require(error.find("skein_exchange_scan runs only in the final stage") != string::npos,
				        "a stage without an exchange ran: " + error);
			} catch (std::exception &ex) {
				failure = ErrorData(ex).RawMessage();
			}
		});
		runner.join();
		Require(failure.empty(), failure);
		checks += 4;
	}

	// A node told to wait for splits goes on sending: its rows reach the stream and what it read reaches the
	// distributor meanwhile. It gets its answer once there are splits for it.
	{
		Listener listener("127.0.0.1", 0);
		NodeAddress address;
		address.host = "127.0.0.1";
		address.port = listener.Port();
		auto distributor = make_shared_ptr<HeldDistributor>();
		auto answered = make_shared_ptr<Gate>();
		string failed_at;
		TaskResponseFrame response;
		std::thread node([&]() {
			auto link = listener.Accept();
			WireFrame frame;
			if (!link || !link->Read(frame) || frame.type != FrameType::HELLO) {
				failed_at = "Hello";
				return;
			}
			link->Write(FrameType::HELLO_ACK, LocalHello("w1"));
			if (!link->Read(frame) || frame.type != FrameType::QUERY) {
				failed_at = "the sub-query";
				return;
			}
			link->Write(FrameType::TASK_REQUEST, TaskRequestFrame {1, "scan", 1});
			DataFrame data;
			data.chunks.push_back(MakeKeys(0, 10));
			link->Write(FrameType::DATA, data);
			ProgressFrame progress;
			progress.splits_done = 1;
			progress.rows_scanned = 10;
			progress.bytes_scanned = 100;
			progress.scan_id = "scan";
			link->Write(FrameType::PROGRESS, progress);
			if (!link->Read(frame) || frame.type != FrameType::TASK_RESPONSE) {
				failed_at = "the answer";
				return;
			}
			response = DecodePayload<TaskResponseFrame>(frame.payload);
			answered->Callback(answered)();
			EndOfStreamFrame eos;
			eos.rows = 10;
			link->Write(FrameType::END_OF_STREAM, eos);
			// until the initiator closes the connection
			link->Read(frame);
		});
		NodeLink link;
		link.link = ConnectNode(address, link.peer);
		auto scan = make_shared_ptr<DistributedScan>();
		scan->scan_id = "scan";
		scan->output_types = {LogicalType::BIGINT, LogicalType::VARCHAR};
		auto stream = make_shared_ptr<QueueWorkerStream>(1, 16);
		shared_ptr<const SessionSnapshot> session = make_shared_ptr<SessionSnapshot>();
		auto worker = make_uniq<RemoteWorker>(address, std::move(link), 0, vector<NodeAddress> {address}, 0, "q1", scan,
		                                      string(), stream, distributor, nullptr, session);
		auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
		auto next = [&](WorkerEvent &event) {
			while (true) {
				auto gate = make_shared_ptr<Gate>();
				auto poll = stream->TryNext(event, gate->Callback(gate));
				if (poll != StreamPoll::PENDING) {
					return poll == StreamPoll::EVENT;
				}
				if (!gate->Wait(deadline)) {
					return false;
				}
			}
		};
		WorkerEvent event;
		bool rows_arrived = next(event) && event.kind == WorkerEventKind::DATA && event.chunk->size() == 10;
		bool read_arrived = distributor->reported->Wait(deadline) && distributor->Read() == "scan 10 100";
		bool waited = distributor->asked > 0 && answered->Calls() == 0;
		distributor->released = true;
		bool got_answer = answered->Wait(deadline);
		WorkerEvent end;
		bool ended = next(end);
		if (!ended) {
			worker->Cancel();
		}
		worker.reset();
		node.join();
		listener.Close();
		Require(failed_at.empty(), "the node did not get " + failed_at);
		Require(waited, "test setup: the node was not told to wait");
		Require(rows_arrived && read_arrived, "what the node sent while it waited for splits did not arrive");
		Require(got_answer && response.request_id == 1 && response.splits.size() == 1 &&
		            response.splits[0].split_id == 7 && !response.exhausted,
		        "the node did not get its splits once there were some");
		Require(ended && end.kind == WorkerEventKind::END_OF_STREAM, "the sub-query did not end in order");
		checks += 4;
	}

	return "ok: " + std::to_string(checks) + " exchange checks";
}

} // namespace skein
