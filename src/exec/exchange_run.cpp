#include "skein/exec/exchange.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"

#include "skein/exec/remote_worker.hpp"
#include "skein/membership/nodes.hpp"
#include "skein/wire/link.hpp"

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

//! The consuming stage's input: a thread per producer reads this worker's bucket of that producer's outbox into
//! one stream, from the outbox itself when the producer runs in this process, else over a connection to its node
//! (EXCHANGE_OPEN). Every producer ends in the stream exactly once: with the end its outbox gave, or with an
//! EXCEPTION when it cannot be read or the input is cancelled.
//!
//! A reader that stops before it has had the end of its bucket leaves the producer with a bucket nobody empties:
//! the producer would wait for room, and its run for the bucket to be read, until the initiator cancels the scan.
//! So such a reader closes the outbox it read, here directly and over the network by closing its connection
//! (the node that serves it closes the outbox then). A reader that has had the end closes nothing.
//!
//! The outbox is closed with the reason the stage gives up (Cause), so that the consumers of the other buckets
//! fail with it and not only with the cancellation, which could reach the initiator first. Over the network the
//! reason is an EXCEPTION frame written on the connection just before it is closed.
class OutboxReaders : public ExchangeInput {
public:
	OutboxReaders(shared_ptr<ExchangeRegistry> registry_p, const ExchangeSpec &spec, idx_t wait_ms_p)
	    : registry(std::move(registry_p)), exchange_id(spec.exchange_id), worker_id(spec.worker_id),
	      bucket(NumericCast<idx_t>(spec.bucket)), producers(spec.producers), wait_ms(wait_ms_p),
	      shared(make_shared_ptr<Shared>()),
	      stream(make_shared_ptr<QueueWorkerStream>(producers.size(), producers.size() * CHUNKS_PER_PRODUCER)) {
		for (auto &producer : producers) {
			if (producer.worker_id == worker_id) {
				own_address = producer.address;
			}
		}
	}

	~OutboxReaders() override {
		Cancel();
		Join();
	}

	WorkerStream &Start(ClientContext &context) override {
		lock_guard<mutex> guard(threads_lock);
		if (started) {
			throw InvalidInputException("skein: the exchange input of worker %s was started twice", worker_id);
		}
		started = true;
		// (the stage's connection runs in the initiator's session: these are its settings where it sent them)
		idle_limit_us = NodePool::IdleLimitUs(context);
		probe_idle = NodePool::ProbeIdle(context);
		for (idx_t i = 0; i < producers.size(); i++) {
			if (shared->cancelled) {
				EndCancelled(i);
				continue;
			}
			try {
				readers.emplace_back([this, i]() { Read(i); });
			} catch (std::exception &ex) {
				EndProducer(i, EnumUtil::ToString(ExceptionType::IO),
				            "skein: cannot start a reader of producer " + producers[i].worker_id + ": " + ex.what());
			}
		}
		return *stream;
	}

	void Cancel() override {
		{
			lock_guard<mutex> guard(shared->lock);
			if (shared->cancelled) {
				return;
			}
			shared->cancelled = true;
			// A reader of another node waits in a read of its connection: it is closed under the reader, after the
			// reason. The reason is written without waiting (Link::ShutdownAfter), so this returns at once. The
			// reader writes nothing but its request: while that is being written, or when the reason does not fit
			// into the socket at once, only the close goes out, and the node closes the outbox as for a connection
			// that broke.
			if (!shared->links.empty()) {
				auto reason = Farewell(CauseLocked());
				for (auto &entry : shared->links) {
					entry.second->ShutdownAfter(FrameType::EXCEPTION, reason);
				}
			}
		}
		shared->wake.notify_all();
		// a reader may still wait for its producer to register
		registry->Wake();
	}

	//! Cancel, `cause` being why the stage stops unless a producer has ended with an error already: this worker's
	//! own producing stage failed, and its readers may not have read that yet
	void Cancel(const WorkerEvent &cause) {
		{
			lock_guard<mutex> guard(shared->lock);
			if (!shared->cause && !shared->cancelled) {
				shared->cause = make_uniq<WorkerEvent>(CopyEnd(cause));
			}
		}
		Cancel();
	}

	idx_t RowsIn() const override {
		return rows_in;
	}

	//! Waits for the reader threads; they have ended, or end soon after Cancel
	void Join() {
		vector<std::thread> joined;
		{
			lock_guard<mutex> guard(threads_lock);
			joined.swap(readers);
		}
		for (auto &thread : joined) {
			thread.join();
		}
	}

private:
	//! Events of a producer the stream holds before its reader waits
	static constexpr idx_t CHUNKS_PER_PRODUCER = 4;

	//! What the readers wait on: a callback of the outbox or the stream, or Cancel
	struct Shared {
		mutex lock;
		std::condition_variable wake;
		atomic<bool> cancelled {false};
		//! The connections of the readers of other nodes, by producer, while they read them: Cancel shuts them
		map<idx_t, Link *> links;
		//! The first error a producer ended with: why the consuming stage gives up, most likely
		unique_ptr<WorkerEvent> cause;
	};
	struct Signal {
		bool done = false;
	};

	std::function<void()> Notifier(const shared_ptr<Signal> &signal) {
		auto state = shared;
		return [state, signal]() {
			{
				lock_guard<mutex> guard(state->lock);
				signal->done = true;
			}
			state->wake.notify_all();
		};
	}

	//! Waits for `signal`; false when the input was cancelled
	bool Wait(const shared_ptr<Signal> &signal) {
		unique_lock<mutex> guard(shared->lock);
		shared->wake.wait(guard, [&]() { return signal->done || shared->cancelled; });
		return !shared->cancelled;
	}

	//! A producer's end: the stream learns of it, and an error is kept as the reason to give to the producers
	//! this input stops reading
	void Finish(WorkerEvent event) {
		if (event.kind == WorkerEventKind::EXCEPTION) {
			lock_guard<mutex> guard(shared->lock);
			if (!shared->cause) {
				shared->cause = make_uniq<WorkerEvent>(CopyEnd(event));
			}
		}
		stream->Finish(std::move(event));
	}

	void EndProducer(idx_t index, const string &type, const string &message) {
		WorkerEvent event;
		event.node_id = producers[index].worker_id;
		event.kind = WorkerEventKind::EXCEPTION;
		event.exception_type = type;
		event.message = message;
		Finish(std::move(event));
	}

	//! The input was cancelled before the producer's end was read. Not a reason for the others.
	void EndCancelled(idx_t index) {
		WorkerEvent event;
		event.node_id = producers[index].worker_id;
		event.kind = WorkerEventKind::EXCEPTION;
		event.exception_type = INTERRUPT_TYPE;
		event.message = CANCELLED_MESSAGE;
		stream->Finish(std::move(event));
	}

	//! What a producer this input stops reading ends its buckets with: the first error a producer ended with, as
	//! the consuming stage most likely failed with it, else the cancellation
	WorkerEvent Cause() {
		lock_guard<mutex> guard(shared->lock);
		return CauseLocked();
	}

	WorkerEvent CauseLocked() {
		if (shared->cause) {
			return CopyEnd(*shared->cause);
		}
		WorkerEvent cancelled;
		cancelled.node_id = worker_id;
		cancelled.kind = WorkerEventKind::EXCEPTION;
		cancelled.exception_type = INTERRUPT_TYPE;
		cancelled.message = CANCELLED_MESSAGE;
		return cancelled;
	}

	//! The payload of the EXCEPTION frame that tells the node of a producer why its bucket is no longer read
	static string Farewell(const WorkerEvent &cause) {
		return EncodePayload(ExceptionFrame {cause.exception_type, cause.message});
	}

	//! Puts a DATA event into the stream, waiting for room; false when the input was cancelled meanwhile
	bool Push(WorkerEvent &event) {
		while (true) {
			auto space = make_shared_ptr<Signal>();
			switch (stream->TryPush(event, Notifier(space))) {
			case StreamPush::ACCEPTED:
				return true;
			case StreamPush::CLOSED:
				return false;
			case StreamPush::FULL:
				if (!Wait(space)) {
					return false;
				}
				break;
			}
		}
	}

	void Read(idx_t index) {
		auto &producer = producers[index];
		// A producer of this process registers its outbox when its worker starts: this worker itself, and the
		// workers that share its address (those of an initiator's process).
		if (producer.address.empty() || producer.worker_id == worker_id || producer.address == own_address) {
			ReadHere(index);
		} else {
			ReadRemote(index);
		}
	}

	void ReadHere(idx_t index) {
		auto &producer = producers[index];
		auto state = shared;
		auto outbox =
		    registry->Find(exchange_id, producer.worker_id, wait_ms, [state]() { return state->cancelled.load(); });
		if (!outbox) {
			if (shared->cancelled) {
				EndCancelled(index);
			} else {
				EndProducer(index, EnumUtil::ToString(ExceptionType::IO),
				            StringUtil::Format("skein: producer %s of exchange %s did not start within %llu ms "
				                               "(skein_exchange_open_timeout_ms)",
				                               producer.worker_id, exchange_id, wait_ms));
			}
			// should it start after all, its outbox is closed at once
			registry->Abandon(exchange_id, producer.worker_id, Cause());
			return;
		}
		try {
			outbox->Open(bucket);
		} catch (std::exception &ex) {
			// (another reader has the bucket: it is not this one's to close)
			ErrorData error(ex);
			EndProducer(index, EnumUtil::ToString(error.Type()), error.RawMessage());
			return;
		}
		while (true) {
			if (shared->cancelled) {
				outbox->Close(Cause());
				EndCancelled(index);
				return;
			}
			WorkerEvent event;
			auto ready = make_shared_ptr<Signal>();
			auto poll = outbox->TryNext(bucket, event, Notifier(ready));
			if (poll == StreamPoll::PENDING) {
				Wait(ready);
				continue;
			}
			if (poll == StreamPoll::CLOSED) {
				// (the reader returns at the end, so this would be a second reader of the bucket)
				EndProducer(index, EnumUtil::ToString(ExceptionType::INVALID_INPUT),
				            "skein: bucket " + std::to_string(bucket) + " of producer " + producer.worker_id +
				                " has ended already");
				return;
			}
			// An outbox does not know the name of its worker: what it sends is named here, so that an error of
			// the consuming stage can say which producer it came from.
			if (event.node_id.empty()) {
				event.node_id = producer.worker_id;
			}
			if (event.kind != WorkerEventKind::DATA) {
				Finish(std::move(event));
				return;
			}
			auto rows = event.chunk ? event.chunk->size() : 0;
			if (!Push(event)) {
				outbox->Close(Cause());
				EndCancelled(index);
				return;
			}
			rows_in += rows;
		}
	}

	//! While `link` is read for producer `index`, Cancel shuts it (after the reason). False when the input is
	//! cancelled already.
	bool Attach(idx_t index, Link &link) {
		lock_guard<mutex> guard(shared->lock);
		if (shared->cancelled) {
			return false;
		}
		shared->links[index] = &link;
		return true;
	}

	//! Ends Attach; false when Cancel has shut the connection meanwhile (it shuts every attached one at once)
	bool Detach(idx_t index) {
		lock_guard<mutex> guard(shared->lock);
		shared->links.erase(index);
		return !shared->cancelled;
	}

	//! A producer on another node: its node serves the bucket on a connection of the pool, which goes back to the
	//! pool once the bucket has ended in order.
	void ReadRemote(idx_t index) {
		auto &producer = producers[index];
		NodeAddress address;
		try {
			auto parsed = ParseNodeList(producer.address);
			if (parsed.size() != 1) {
				throw InvalidInputException("skein: \"%s\" is not the address of one node", producer.address);
			}
			address = parsed[0];
		} catch (std::exception &ex) {
			ErrorData error(ex);
			EndProducer(index, EnumUtil::ToString(error.Type()), error.RawMessage());
			return;
		}
		ExchangeOpenFrame open;
		open.exchange_id = exchange_id;
		open.producer_id = producer.worker_id;
		open.bucket = bucket;
		open.wait_ms = wait_ms;
		// A connection from the pool may be gone although it looked open. While the node has sent nothing it has
		// served no row of the bucket, so the request goes once more on a new connection.
		for (bool retried = false;; retried = true) {
			NodeLink node;
			try {
				node = NodePool::Acquire(address, idle_limit_us, probe_idle);
			} catch (std::exception &ex) {
				if (shared->cancelled) {
					EndCancelled(index);
				} else {
					EndProducer(index, EnumUtil::ToString(ExceptionType::IO),
					            StringUtil::Format("skein: cannot connect to producer %s at %s: %s", producer.worker_id,
					                               producer.address, ErrorData(ex).RawMessage()));
				}
				return;
			}
			if (!Attach(index, *node.link)) {
				// (nothing was asked: the connection just closes)
				EndCancelled(index);
				return;
			}
			auto &link = *node.link;
			bool received = false;
			bool stopped = false;
			string failure;
			try {
				bool alive = link.Write(FrameType::EXCHANGE_OPEN, open);
				WireFrame frame;
				while (alive && !stopped && link.Read(frame)) {
					received = true;
					if (frame.type == FrameType::DATA) {
						auto data = DecodePayload<DataFrame>(frame.payload);
						if (data.bucket != NumericCast<int64_t>(bucket)) {
							throw IOException("skein: producer %s sent rows of bucket %lld for bucket %llu",
							                  producer.worker_id, data.bucket, bucket);
						}
						for (auto &chunk : data.chunks) {
							if (chunk->size() == 0) {
								continue;
							}
							WorkerEvent event;
							event.node_id = producer.worker_id;
							event.kind = WorkerEventKind::DATA;
							auto rows = chunk->size();
							event.chunk = std::move(chunk);
							if (!Push(event)) {
								stopped = true;
								break;
							}
							rows_in += rows;
						}
					} else if (frame.type == FrameType::END_OF_STREAM || frame.type == FrameType::EXCEPTION) {
						// The node has sent its last frame for the bucket: the connection can carry the next request.
						// Before the stream learns of the end: the stage may be torn down right after.
						WorkerEvent end;
						end.node_id = producer.worker_id;
						end.kind = WorkerEventKind::END_OF_STREAM;
						if (frame.type == FrameType::EXCEPTION) {
							auto exception = DecodePayload<ExceptionFrame>(frame.payload);
							end.kind = WorkerEventKind::EXCEPTION;
							end.exception_type = exception.exception_type;
							end.message = "producer " + producer.worker_id + ": " + exception.message;
						}
						if (Detach(index)) {
							NodePool::Release(address, std::move(node), idle_limit_us);
						} else {
							// (Cancel has closed it meanwhile)
							link.Shutdown();
						}
						Finish(std::move(end));
						return;
					} else {
						throw IOException("skein: producer %s answered with a %s frame", producer.worker_id,
						                  FrameTypeToString(frame.type));
					}
				}
			} catch (std::exception &ex) {
				failure = ErrorData(ex).RawMessage();
			}
			// Given up before the end: the connection is not used again, and its close tells the node that nobody
			// reads the bucket any more. A reader that gives up says why first, as Cancel does for the readers it
			// stops; one whose connection broke or carried nonsense has nothing to say.
			bool mine = Detach(index);
			if (mine && (stopped || shared->cancelled)) {
				link.ShutdownAfter(FrameType::EXCEPTION, Farewell(Cause()));
			} else {
				link.Shutdown();
			}
			if (stopped || shared->cancelled) {
				EndCancelled(index);
				return;
			}
			if (!failure.empty()) {
				EndProducer(index, EnumUtil::ToString(ExceptionType::IO),
				            "skein: protocol error with producer " + producer.worker_id + ": " + failure);
				return;
			}
			if (!received && node.reused && !retried) {
				continue;
			}
			EndProducer(index, EnumUtil::ToString(ExceptionType::IO),
			            "skein: lost the connection to producer " + producer.worker_id);
			return;
		}
	}

	shared_ptr<ExchangeRegistry> registry;
	const string exchange_id;
	const string worker_id;
	const idx_t bucket;
	const vector<ExchangeProducer> producers;
	const idx_t wait_ms;
	//! Where this worker's own node is reached; empty for a worker of a process without a listener
	string own_address;
	shared_ptr<Shared> shared;
	shared_ptr<QueueWorkerStream> stream;
	//! Of the connections to the nodes of other producers (NodePool), from the stage's session
	int64_t idle_limit_us = 0;
	bool probe_idle = true;
	mutex threads_lock;
	bool started = false;
	vector<std::thread> readers;
	atomic<idx_t> rows_in {0};
};

} // namespace

shared_ptr<ExchangeInput> MakeOutboxReaders(shared_ptr<ExchangeRegistry> registry, const ExchangeSpec &spec,
                                            idx_t wait_ms) {
	return make_shared_ptr<OutboxReaders>(std::move(registry), spec, wait_ms);
}

//===--------------------------------------------------------------------===//
// ExchangeRun
//===--------------------------------------------------------------------===//
ExchangeRun::ExchangeRun(DatabaseInstance &db, ExchangeSpec spec_p, const SessionSnapshot &session)
    : spec(std::move(spec_p)) {
	CheckSpec(spec);
	auto limit_bytes = ExchangeSetting(db, session, "skein_exchange_buffer_bytes");
	auto wait_ms = ExchangeSetting(db, session, "skein_exchange_open_timeout_ms");
	registry = ExchangeRegistry::Get(db);
	outbox = make_shared_ptr<ExchangeOutbox>(spec.bucket_count, spec.key_count, limit_bytes);
	if (spec.bucket >= 0) {
		input = make_shared_ptr<OutboxReaders>(registry, spec, wait_ms);
	}
	registry->Register(spec.exchange_id, spec.worker_id, outbox);
}

ExchangeRun::~ExchangeRun() {
	if (!ran) {
		// nobody will produce: readers that found the outbox get an end
		outbox->Close();
	}
	registry->Unregister(spec.exchange_id, spec.worker_id);
	if (input) {
		input->Cancel();
		static_cast<OutboxReaders &>(*input).Join();
	}
}

void ExchangeRun::Cancel() {
	{
		lock_guard<mutex> guard(lock);
		if (cancelled) {
			return;
		}
		cancelled = true;
		if (producer_source) {
			producer_source->Stop();
		}
		if (producer_connection) {
			producer_connection->Interrupt();
		}
		if (consumer_connection) {
			consumer_connection->Interrupt();
		}
	}
	// producers waiting for room and readers of other workers learn that it is over
	outbox->Close();
	if (input) {
		input->Cancel();
	}
}

void ExchangeRun::StopProducer(const SubplanOutcome &outcome) {
	// The end of every bucket: the consumers of the other workers fail with what failed here, and the producing
	// stage, whose rows nobody takes any more, stops at its next chunk.
	WorkerEvent end;
	end.node_id = spec.worker_id;
	end.kind = WorkerEventKind::EXCEPTION;
	end.exception_type = outcome.exception_type;
	end.message = outcome.message;
	outbox->Finish(std::move(end));
	lock_guard<mutex> guard(lock);
	if (producer_source) {
		producer_source->Stop();
	}
	if (producer_connection) {
		producer_connection->Interrupt();
	}
}

void ExchangeRun::StopConsumer(const SubplanOutcome &outcome) {
	if (input) {
		// the readers give the producers they stop reading this error as the reason
		WorkerEvent cause;
		cause.node_id = spec.worker_id;
		cause.kind = WorkerEventKind::EXCEPTION;
		cause.exception_type = outcome.exception_type;
		cause.message = outcome.message;
		static_cast<OutboxReaders &>(*input).Cancel(cause);
	}
	lock_guard<mutex> guard(lock);
	if (consumer_connection) {
		consumer_connection->Interrupt();
	}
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
		if (cancelled) {
			outbox->Close();
			registry->Unregister(spec.exchange_id, spec.worker_id);
			result.outcome = Interrupted();
			return result;
		}
		producer_source = make_shared_ptr<StoppableTaskSource>(source);
		producer_connection = &producer;
		consumer_connection = &consumer;
	}
	SubplanOutcome produced;
	SubplanOutcome consumed;
	auto produce = [&]() {
		produced = RunSubplan(producer, spec.worker_id, session, plan, spec.stage_types, producer_source, secrets,
		                      make_shared_ptr<PartitionConsumer>(outbox));
		WorkerEvent end;
		end.node_id = spec.worker_id;
		end.kind = produced.ok ? WorkerEventKind::END_OF_STREAM : WorkerEventKind::EXCEPTION;
		end.exception_type = produced.exception_type;
		end.message = produced.message;
		outbox->Finish(std::move(end));
		if (!produced.ok) {
			StopConsumer(produced);
		}
	};
	std::thread producing;
	try {
		producing = std::thread(produce);
	} catch (std::exception &ex) {
		ErrorData error(ex);
		produced = FailedOutcome(EnumUtil::ToString(error.Type()), error.RawMessage());
		WorkerEvent end;
		end.node_id = spec.worker_id;
		end.kind = WorkerEventKind::EXCEPTION;
		end.exception_type = produced.exception_type;
		end.message = produced.message;
		outbox->Finish(std::move(end));
		StopConsumer(produced);
	}
	// The consuming stage does not wait for the producing stage of this worker: the producers of every worker
	// are read at once, this one among them.
	if (input) {
		consumed =
		    RunSubplan(consumer, spec.worker_id, session, spec.final_plan, output_types, source, secrets, rows, input);
		if (!consumed.ok) {
			StopProducer(consumed);
		}
		// (they have ended unless the stage stopped early)
		input->Cancel();
		static_cast<OutboxReaders &>(*input).Join();
	}
	if (producing.joinable()) {
		producing.join();
	}
	bool was_cancelled;
	{
		lock_guard<mutex> guard(lock);
		producer_connection = nullptr;
		consumer_connection = nullptr;
		was_cancelled = cancelled;
	}
	if (produced.ok && consumed.ok && !was_cancelled) {
		// The consumers of the other workers may not have found the outbox yet. It goes from the registry once
		// each of them has had the end of its bucket, or when the scan is cancelled.
		outbox->WaitUntilRead();
	}
	registry->Unregister(spec.exchange_id, spec.worker_id);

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
	result.rows_out = outbox->RowsOut();
	result.rows_in = input ? input->RowsIn() : 0;
	return result;
}

} // namespace skein
