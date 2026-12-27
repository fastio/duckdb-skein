// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/exec/rpc_worker.hpp"

#include "skein/contracts/binary_codec.hpp"
#include "skein/contracts/contracts.hpp"
#include "skein/errors.hpp"
#include "skein/exec/exchange.hpp"
#include "skein/exec/exec_helpers.hpp"
#include "skein/exec/late_filter.hpp"
#include "skein/exec/send_buffer.hpp"
#include "skein/exec/stage_driver.hpp"
#include "skein/exec/stage_graph.hpp"
#include "skein/exec/subplan.hpp"
#include "skein/planner/runtime_filter.hpp"
#include "skein/rpc/protocol.hpp"
#include "skein/rpc/rpc_call.hpp"
#include "skein/rpc/rpc_channels.hpp"
#include "skein/rpc/rpc_pool.hpp"
#include "skein/settings.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/vector/constant_vector.hpp"
#include "duckdb/common/vector/dictionary_vector.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/parallel/interrupt.hpp"

#include "skein_rpc.pb.h"

#include <brpc/closure_guard.h>
#include <brpc/controller.h>

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <mutex>
#include <thread>

namespace skein {

using namespace duckdb;

//===--------------------------------------------------------------------===//
// Payloads in attachments
//===--------------------------------------------------------------------===//
string EncodeSplits(const vector<SplitDesc> &splits) {
	return EncodeBinary([&](Serializer &serializer) { serializer.WriteProperty(100, "splits", splits); });
}

vector<SplitDesc> DecodeSplits(const string &bytes) {
	if (bytes.empty()) {
		return vector<SplitDesc>();
	}
	return DecodeBinary(bytes, [](Deserializer &deserializer) {
		return deserializer.ReadProperty<vector<SplitDesc>>(100, "splits");
	});
}

string EncodeSecret(const SecretDesc &secret) {
	return EncodeBinary([&](Serializer &serializer) { serializer.WriteProperty(100, "secret", secret); });
}

SecretDesc DecodeSecret(const string &bytes) {
	return DecodeBinary(bytes,
	                    [](Deserializer &deserializer) { return deserializer.ReadProperty<SecretDesc>(100, "secret"); });
}

string EncodeSubquery(const SubqueryRequest &request) {
	return EncodeBinary([&](Serializer &serializer) { serializer.WriteProperty(100, "subquery", request); });
}

SubqueryRequest DecodeSubquery(const string &bytes) {
	if (bytes.empty()) {
		throw InvalidInputException("skein: the sub-query is missing from the call");
	}
	return DecodeBinary(bytes, [](Deserializer &deserializer) {
		return deserializer.ReadProperty<SubqueryRequest>(100, "subquery");
	});
}

//===--------------------------------------------------------------------===//
// SubqueryHost
//===--------------------------------------------------------------------===//
struct SubqueryHost::Running {
	string subquery_id;
	string worker_id;
	//! Until the call is answered; its attachment is the request, read only by a sub-query that was not prepared
	brpc::Controller *cntl = nullptr;
	rpc::ExecResponse *response = nullptr;
	google::protobuf::Closure *done = nullptr;
	atomic<bool> answered {false};
	atomic<bool> cancelled {false};
	atomic<int64_t> cancel_time {0};

	//! Guards what follows: what Cancel stops
	mutex lock;
	//! Where its connections come from and go back to
	shared_ptr<ConnectionPool> pool;
	unique_ptr<Connection> connection;
	//! Of a sub-query with an exchange: a connection per stage it runs here, null for the others
	vector<unique_ptr<Connection>> stage_connections;
	shared_ptr<RpcTaskSource> source;
	shared_ptr<RpcSecretSource> secrets;
	shared_ptr<RpcChunkConsumer> consumer;
	shared_ptr<ExchangeRun> exchange;
	//! Releases that came after the exchange was taken from the prepared ones and before it was set here
	vector<std::pair<idx_t, unique_ptr<TableFilterSet>>> releases;
	//! The same of the bounds of top-ns, and of the stages to stop
	vector<std::pair<idx_t, unique_ptr<TableFilterSet>>> bounds;
	vector<idx_t> stops;
	//! Why a split request failed; the sub-query fails with it
	string failure;

	//! How it ran, kept for its answer
	SubplanOutcome outcome;
	ExchangeOutcome exchanged;
	//! Its rows went to the initiator's receiver (when it ran to its end)
	bool sent = true;
	//! It never had a place: it has no rows that could fail to reach the initiator
	bool unplaced = false;
	//! It was stopped at the deadline its initiator gave it (SubqueryRequest::deadline_us)
	atomic<bool> expired {false};
	//! Under `lock`: what steps it again, once it runs
	DrivenTaskWaker waker;
};

struct SubqueryHost::Prepared {
	shared_ptr<ExchangeRun> exchange;
	//! The request as it was decoded, without its graph (the exchange's now), and its session: its ExecSubquery
	//! carries the same bytes
	SubqueryRequest request;
	SessionSnapshot session;
	int64_t expires_us = 0;
	//! It holds one of skein_max_subqueries places and `stages` of skein_max_stages, which go to the sub-query
	//! that runs it
	bool holds_place = false;
	idx_t stages = 0;
	//! Drops it at expires_us (State::ArmExpiry) while it is kept; taken back with it
	unique_ptr<TimedTask> expiry;
};

//! The places of the node: skein_max_subqueries for the sub-queries that run or are prepared, skein_max_stages for
//! the stages they run here, and the sub-queries that wait for one. Under a lock of its own, which is taken under
//! State::lock (Stop) and never the other way round.
class SubqueryHost::Places {
public:
	explicit Places(shared_ptr<ServerCounters> counters_p) : counters(std::move(counters_p)) {
	}

	enum class Entry : uint8_t { PLACED, WAITING, REFUSED };
	//! Takes a place without waiting for one: WAITING until `waker` is woken, when one may have come free or the
	//! sub-query was cancelled; REFUSED when it was cancelled, also before it asked, or the node stops. `since`:
	//! when it began to wait, -1 while it does not.
	Entry Enter(Running &subquery, idx_t limit, const DrivenTaskWaker &waker, int64_t &since);
	enum class Admission : uint8_t { ADMITTED, NO_SUBQUERY_PLACE, NO_STAGE_PLACES };
	//! Takes a place of `max_subqueries` and `stages` of `max_stages` at once, without waiting; 0: no limit
	Admission TryEnter(idx_t max_subqueries, idx_t stages, idx_t max_stages);
	//! Gives back a place and `stages` places for stages
	void Leave(idx_t stages = 0);
	//! The node stops: no sub-query takes a place from now on
	void Stop();
	//! Places of skein_max_subqueries taken now
	idx_t Taken();

private:
	shared_ptr<ServerCounters> counters;
	mutex lock;
	bool stopping = false;
	//! The sub-queries that wait for a place, in the order they came, each once: the first is woken when a place
	//! comes free (Leave), one at a time, not all of them to find one place. Whoever leaves the queue takes itself
	//! out (Enter), and hands the wake on while places are left, so that no free place waits for a sub-query that
	//! will not come for it.
	std::deque<std::pair<Running *, DrivenTaskWaker>> waiters;
	//! Sub-queries that hold one of skein_max_subqueries places, running or prepared
	idx_t places_taken = 0;
	//! Places of skein_max_stages they hold: the stages the node runs of them
	idx_t stages_taken = 0;
};

struct SubqueryHost::State : public enable_shared_from_this<SubqueryHost::State> {
	State(DatabaseInstance &db, string node_id_p, shared_ptr<ServerCounters> counters_p)
	    : database(db.shared_from_this()), node_id(std::move(node_id_p)), counters(std::move(counters_p)),
	      driver(StageDriver::Get(db)), places(counters) {
		// (the tasks of the sub-queries set themselves up on it: it has its threads before the first comes)
		driver->Configure(db);
	}

	//! Not owned: the host is part of the database, which it must not keep open
	weak_ptr<DatabaseInstance> database;
	const string node_id;
	shared_ptr<ServerCounters> counters;
	//! Runs the sub-queries
	shared_ptr<StageDriver> driver;
	//! What the sub-queries take before they run
	Places places;

	mutex lock;
	std::condition_variable changed;
	bool stopping = false;
	//! The sub-queries whose ExecSubquery is not answered yet
	map<string, shared_ptr<Running>> running;
	//! Sub-queries that have not ended, and calls handed to the rpc pool that are not answered yet
	idx_t threads = 0;
	//! Prepared sub-queries by id; each is dropped when it expires (ArmExpiry)
	map<string, shared_ptr<Prepared>> prepared;
	int64_t prepared_ttl_us = PREPARED_TTL_MS * 1000;
	//! Sub-queries CancelSubquery found not running, oldest first, and when each is forgotten: the PrepareSubquery
	//! of one may still wait in the rpc pool, and must not prepare it then; its ExecSubquery may come later still,
	//! and must not run it
	std::deque<std::pair<int64_t, string>> cancelled_order;
	map<string, int64_t> cancelled_until;

	void Cancel(Running &subquery);
	//! SubqueryHost::Stop. With `wait_ms`, the process exits: it waits no longer than that for the sub-queries it
	//! cancelled, and leaves the calls still held unanswered (the thread that exits has lost what is kept per
	//! thread, the settings DuckDB reads among it, and the calls end with the process).
	void Stop(int64_t wait_ms = 0);
	//! Stops the running sub-query of that id, drops the prepared one
	void Cancel(const string &subquery_id);
	//! The exchange of the sub-query of that id, prepared or running; null when there is none. One that runs but has
	//! not set its exchange yet gets what is meant for it through `park`, under its lock, and null is returned.
	shared_ptr<ExchangeRun> ExchangeOf(const string &subquery_id, const std::function<void(Running &)> &park);
	//! ExchangeRun::Release of the sub-query of that id, prepared or running; ExchangeRun::BoundTopN when `topn`
	void ReleaseStage(const string &subquery_id, idx_t stage, unique_ptr<TableFilterSet> filters, bool topn);
	//! ExchangeRun::Stop of the sub-query of that id, prepared or running
	void StopStages(const string &subquery_id, const vector<idx_t> &stages);
	//! On a pool thread: checks the sub-query, registers the receiver of its exchange, answers the call
	void Prepare(brpc::Controller *cntl, const rpc::PrepareRequest *request, rpc::PrepareResponse *response,
	             google::protobuf::Closure *done);
	//! A call handed to the rpc pool was answered, or was not taken; or a sub-query ended (Task::Finish): one fewer
	//! of `threads`, which Stop waits for
	void Handled();
	string Busy() const {
		return "skein: node " + node_id + " is busy: its rpc queue is full";
	}
	//! Under `lock`: `entry`, kept under `subquery_id`, is dropped at its expires_us, on a thread of the rpc pool
	//! (Expire), unless it is taken first; a timer it had is taken back
	void ArmExpiry(const string &subquery_id, const shared_ptr<Prepared> &entry);
	//! The time of `entry` came: it is dropped, and its place given back, unless it was taken meanwhile
	void Expire(const string &subquery_id, const shared_ptr<Prepared> &entry);
	//! The prepared sub-query, which is no longer kept; null when there is none. Its place is the caller's to
	//! pass on or to give back.
	shared_ptr<Prepared> TakePrepared(const string &subquery_id);
	//! Gives back the place of a prepared sub-query that is no longer kept and will not run; not under `lock`
	void Release(Prepared &entry);
	//! Whether the sub-query was cancelled before it was prepared, not longer ago than a prepared one is kept;
	//! under `lock`
	bool WasCancelled(const string &subquery_id);
	//! Answers ExecSubquery once: how the sub-query ended, as it stands now that its rows are answered.
	//! `undelivered`: the node stops serving before they were.
	void Answer(const shared_ptr<Running> &subquery, bool undelivered = false);
	void Conclude(Running &subquery, bool undelivered);
#ifdef SKEIN_TESTING
	//! skein_test_hold_answer_ms of the node: the answer waits that long, or until the call is given up or the node
	//! stops serving, as if the node did not answer
	void HoldAnswer(Running &subquery);
#endif
};

namespace {

void SetStart(rpc::StageRows &rows, const StageStartTimes &start) {
	rows.set_start_connect_us(start.connect_us);
	rows.set_start_session_us(start.session_us);
	rows.set_start_plan_us(start.plan_us);
	rows.set_start_join_filter_us(start.join_filter_us);
	rows.set_start_physical_us(start.physical_us);
	rows.set_start_exec_us(start.exec_us);
}

//! Lets a reference to the database go on another thread: closing the database stops this node's host, which
//! waits for the sub-query threads
void ReleaseDatabase(shared_ptr<DatabaseInstance> &db) {
	if (db) {
		auto held = make_shared_ptr<shared_ptr<DatabaseInstance>>(std::move(db));
		RunAside([held]() { held->reset(); });
	}
}

//! Run when the initiator goes away (the call is cancelled), and when the call is answered
struct CancelledByCaller : public google::protobuf::Closure {
	std::function<void()> callback;

	void Run() override {
		unique_ptr<CancelledByCaller> self(this);
		callback();
	}
};


//! ReportFilter to the initiator, not waited for: when it is lost the initiator stops waiting at its time
void SendFilterReport(const string &initiator, const string &query_id, const string &worker_id, idx_t filter,
                      idx_t task, const string &values) {
	using Call = UnansweredCall<rpc::FilterReport, rpc::FilterReportResponse>;
	SendUnanswered<rpc::FilterReport, rpc::FilterReportResponse>(
	    initiator,
	    [&](Call &call) {
		    call.request.set_query_id(query_id);
		    call.request.set_worker_id(worker_id);
		    call.request.set_filter(filter);
		    call.request.set_task(task);
		    if (!values.empty()) {
			    call.cntl.request_attachment().append(values);
		    }
	    },
	    [](brpc::Channel &channel, Call *call) {
		    rpc::SkeinService_Stub(&channel).ReportFilter(&call->cntl, &call->request, &call->response, call);
	    });
}

//! ReportStageEnd to the initiator, not waited for: when it is lost the stages it reads run on as before
void SendStageEnd(const string &initiator, const string &query_id, const string &worker_id, idx_t stage, idx_t task) {
	using Call = UnansweredCall<rpc::StageEndReport, rpc::StageEndResponse>;
	SendUnanswered<rpc::StageEndReport, rpc::StageEndResponse>(
	    initiator,
	    [&](Call &call) {
		    call.request.set_query_id(query_id);
		    call.request.set_worker_id(worker_id);
		    call.request.set_stage(stage);
		    call.request.set_task(task);
	    },
	    [](brpc::Channel &channel, Call *call) {
		    rpc::SkeinService_Stub(&channel).ReportStageEnd(&call->cntl, &call->request, &call->response, call);
	    });
}

//! ReportTopN to the initiator, not waited for: when it is lost the other tasks go on without the bound
void SendTopN(const string &initiator, const string &query_id, const string &worker_id, idx_t stage,
              const Value &bound) {
	using Call = UnansweredCall<rpc::TopNReport, rpc::TopNReportResponse>;
	SendUnanswered<rpc::TopNReport, rpc::TopNReportResponse>(
	    initiator,
	    [&](Call &call) {
		    call.request.set_query_id(query_id);
		    call.request.set_worker_id(worker_id);
		    call.request.set_stage(stage);
		    call.request.set_bound(EncodeTopNBound(bound));
	    },
	    [](brpc::Channel &channel, Call *call) {
		    rpc::SkeinService_Stub(&channel).ReportTopN(&call->cntl, &call->request, &call->response, call);
	    });
}

//! A node runs no sub-query of another build
void CheckBuild(const SubqueryRequest &request, const string &node_id) {
	auto mine = LocalBuild(node_id);
	if (request.protocol_version != mine.protocol_version || request.duckdb_source_id != mine.duckdb_source_id ||
	    request.skein_version != mine.skein_version) {
		throw InvalidInputException(
		    "skein: node %s runs no sub-query of another build: the initiator speaks protocol version %d on "
		    "DuckDB %s with skein %s, this node protocol version %d on DuckDB %s with skein %s",
		    node_id, request.protocol_version, request.duckdb_source_id, request.skein_version, mine.protocol_version,
		    mine.duckdb_source_id, mine.skein_version);
	}
}

SessionSnapshot SessionOf(const SubqueryRequest &request) {
	return SessionSnapshot {request.settings, request.extensions, request.secrets, request.test_expire_secrets,
	                        request.initial_query_id};
}

} // namespace

string NoPlaceError(const string &node_id, idx_t limit, bool stages) {
	return "skein: node " + node_id + " is busy: its " + std::to_string(limit) +
	       (stages ? " places for stages (skein_max_stages) are taken"
	               : " places for sub-queries (skein_max_subqueries) are taken");
}

bool IsNoPlaceError(const string &error) {
	return error.find(" is busy: its ") != string::npos &&
	       (error.find(" places for stages (skein_max_stages) are taken") != string::npos ||
	        error.find(" places for sub-queries (skein_max_subqueries) are taken") != string::npos);
}

void SubqueryHost::State::ArmExpiry(const string &subquery_id, const shared_ptr<Prepared> &entry) {
	weak_ptr<State> owner = shared_from_this();
	weak_ptr<Prepared> weak_entry = entry;
	const auto until = std::chrono::steady_clock::now() +
	                   std::chrono::microseconds(MaxValue<int64_t>(entry->expires_us - NowUs(), 0));
	// (holds neither the host nor the entry: a timer that comes after either is gone does nothing)
	entry->expiry = make_uniq<TimedTask>(until, [owner, subquery_id, weak_entry]() {
		auto state = owner.lock();
		auto expired = weak_entry.lock();
		if (state && expired) {
			state->Expire(subquery_id, expired);
		}
	});
}

void SubqueryHost::State::Expire(const string &subquery_id, const shared_ptr<Prepared> &entry) {
	{
		lock_guard<mutex> guard(lock);
		auto kept = prepared.find(subquery_id);
		if (kept == prepared.end() || kept->second != entry) {
			// (taken by its ExecSubquery, cancelled, or dropped by Stop)
			return;
		}
		if (entry->expires_us > NowUs()) {
			// (brpc's timers go by the wall clock, which may have been set back meanwhile)
			ArmExpiry(subquery_id, entry);
			return;
		}
		prepared.erase(kept);
	}
	// (dropping it closes its receiver, which answers calls: not under the lock)
	Release(*entry);
}

shared_ptr<SubqueryHost::Prepared> SubqueryHost::State::TakePrepared(const string &subquery_id) {
	lock_guard<mutex> guard(lock);
	auto entry = prepared.find(subquery_id);
	if (entry == prepared.end()) {
		return nullptr;
	}
	auto taken = std::move(entry->second);
	prepared.erase(entry);
	return taken;
}

void SubqueryHost::State::Release(Prepared &entry) {
	if (entry.holds_place) {
		entry.holds_place = false;
		places.Leave(entry.stages);
		entry.stages = 0;
	}
}

bool SubqueryHost::State::WasCancelled(const string &subquery_id) {
	auto now = NowUs();
	while (!cancelled_order.empty() && cancelled_order.front().first <= now) {
		auto listed = cancelled_until.find(cancelled_order.front().second);
		// (cancelled again since: the later entry of the list is the one that counts)
		if (listed != cancelled_until.end() && listed->second == cancelled_order.front().first) {
			cancelled_until.erase(listed);
		}
		cancelled_order.pop_front();
	}
	// (one behind another that is kept for longer is still listed when its own time is over)
	auto entry = cancelled_until.find(subquery_id);
	return entry != cancelled_until.end() && entry->second > now;
}

void SubqueryHost::Fail(Running &subquery, const string &error) {
	shared_ptr<ExchangeRun> exchange;
	DrivenTaskWaker waker;
	{
		lock_guard<mutex> guard(subquery.lock);
		if (!subquery.failure.empty()) {
			return;
		}
		subquery.failure = error;
		if (subquery.connection) {
			subquery.connection->Interrupt();
		}
		exchange = subquery.exchange;
		waker = subquery.waker;
	}
	if (exchange) {
		exchange->Cancel();
	}
	waker.Wake();
}

void SubqueryHost::State::Cancel(Running &subquery) {
	if (subquery.answered || subquery.cancelled.exchange(true)) {
		return;
	}
	NoteOffRpcThread();
	subquery.cancel_time = NowUs();
	shared_ptr<RpcTaskSource> source;
	shared_ptr<RpcSecretSource> secrets;
	shared_ptr<RpcChunkConsumer> consumer;
	shared_ptr<ExchangeRun> exchange;
	DrivenTaskWaker waker;
	{
		lock_guard<mutex> guard(subquery.lock);
		source = subquery.source;
		secrets = subquery.secrets;
		consumer = subquery.consumer;
		exchange = subquery.exchange;
		waker = subquery.waker;
		if (subquery.connection) {
			subquery.connection->Interrupt();
		}
		for (auto &stage_connection : subquery.stage_connections) {
			if (stage_connection) {
				stage_connection->Interrupt();
			}
		}
	}
	if (source) {
		source->Cancel();
	}
	if (secrets) {
		secrets->Cancel();
	}
	if (consumer) {
		consumer->Cancel();
	}
	if (exchange) {
		exchange->Cancel();
	}
	// a sub-query that waits for a place leaves the queue, one that waits for its rows to go out stops
	waker.Wake();
}

SubqueryHost::Places::Entry SubqueryHost::Places::Enter(Running &subquery, idx_t limit, const DrivenTaskWaker &waker,
                                                        int64_t &since) {
	DrivenTaskWaker next;
	bool wake_next = false;
	auto entry = Entry::WAITING;
	{
		lock_guard<mutex> guard(lock);
		auto queued = waiters.begin();
		while (queued != waiters.end() && queued->first != &subquery) {
			queued++;
		}
		if (subquery.cancelled || stopping) {
			entry = Entry::REFUSED;
		} else if (limit == 0 || places_taken < limit) {
			places_taken++;
			entry = Entry::PLACED;
		}
		if (entry == Entry::WAITING) {
			if (since < 0) {
				since = NowUs();
				counters->queued++;
				counters->queued_total++;
			}
			if (queued == waiters.end()) {
				waiters.emplace_back(&subquery, waker);
			}
			return entry;
		}
		if (since >= 0) {
			counters->queued--;
			counters->queue_wait_us += NowUs() - since;
			since = -1;
		}
		if (queued != waiters.end()) {
			waiters.erase(queued);
		}
		// (it may have been woken for a place it does not take, or there are more places than it takes)
		if (!waiters.empty() && (limit == 0 || places_taken < limit)) {
			next = waiters.front().second;
			waiters.pop_front();
			wake_next = true;
		}
	}
	if (wake_next) {
		next.Wake();
	}
	return entry;
}

SubqueryHost::Places::Admission SubqueryHost::Places::TryEnter(idx_t max_subqueries, idx_t stages,
                                                               idx_t max_stages) {
	lock_guard<mutex> guard(lock);
	if (max_subqueries > 0 && places_taken >= max_subqueries) {
		return Admission::NO_SUBQUERY_PLACE;
	}
	if (max_stages > 0 && stages_taken + stages > max_stages) {
		return Admission::NO_STAGE_PLACES;
	}
	places_taken++;
	stages_taken += stages;
	counters->stages_running = NumericCast<int64_t>(stages_taken);
	return Admission::ADMITTED;
}

void SubqueryHost::Places::Leave(idx_t stages) {
	DrivenTaskWaker next;
	bool wake_next = false;
	{
		lock_guard<mutex> guard(lock);
		D_ASSERT(places_taken > 0 && stages_taken >= stages);
		places_taken--;
		stages_taken -= stages;
		counters->stages_running = NumericCast<int64_t>(stages_taken);
		// (one place came free: the first that waits; it hands the wake on when it does not take the place)
		if (!waiters.empty()) {
			next = waiters.front().second;
			waiters.pop_front();
			wake_next = true;
		}
	}
	if (wake_next) {
		next.Wake();
	}
}

void SubqueryHost::Places::Stop() {
	lock_guard<mutex> guard(lock);
	stopping = true;
}

idx_t SubqueryHost::Places::Taken() {
	lock_guard<mutex> guard(lock);
	return places_taken;
}

void SubqueryHost::State::Conclude(Running &subquery, bool undelivered) {
	auto &response = *subquery.response;
	string failure;
	shared_ptr<RpcChunkConsumer> consumer;
	shared_ptr<RpcTaskSource> source;
	{
		lock_guard<mutex> guard(subquery.lock);
		failure = subquery.failure;
		consumer = subquery.consumer;
		source = subquery.source;
	}
	auto &outcome = subquery.outcome;
	// The initiator refused its rows, or is gone: it reads no more (a LIMIT it has, its query failed or was
	// cancelled, its process ended). Only known for certain once the end was answered, which is now; the cancel
	// that says so may come later, or never.
	const bool refused = consumer && (consumer->Closed() || consumer->PeerGone());
	// The initiator's reader stopped before the end and stopped every stage: the rows it did not take are no loss.
	// Its refusal says so itself: the stop of the last stage comes on another connection, and may come after the
	// stage ended on its own (a LIMIT of it was full) and its rows were refused.
	const bool stopped = (!subquery.exchanged.stages.empty() && subquery.exchanged.stages.back().stopped) ||
	                     (consumer && consumer->ReaderDone());
	// A call that failed on an initiator that is there (a batch no call carries, an overcrowded connection, a
	// receiver it does not have): it waits for the rows, and learns here why they did not come.
	const auto send_error = consumer ? consumer->Error() : string();
	if (undelivered) {
		counters->failed++;
		response.set_error_type(EnumUtil::ToString(ExceptionType::IO));
		response.set_error("skein: node " + node_id + " stopped serving before its rows reached the initiator");
	} else if (subquery.expired) {
		// (stopped like one that is cancelled; whoever still reads the answer learns why)
		counters->failed++;
		response.set_error_type(EnumUtil::ToString(ExceptionType::IO));
		response.set_error("skein: node " + node_id +
		                   " stopped the sub-query at the deadline its initiator gave it: the statement's time "
		                   "(skein_query_timeout_ms) was up and nobody had cancelled it");
	} else if (subquery.cancelled || (refused && outcome.ok && !stopped)) {
		// (a receiver the initiator closed once the failed sub-query's end reached it refuses nothing: the failure
		// is what it reads, whichever of the end and this answer comes first)
		if (subquery.cancelled) {
			RaiseMax(counters->max_cancel_us, NowUs() - subquery.cancel_time);
		}
		counters->cancelled++;
		response.set_error_type("INTERRUPT");
		response.set_error("Interrupted!");
	} else if (!failure.empty()) {
		counters->failed++;
		response.set_error_type(EnumUtil::ToString(ExceptionType::IO));
		response.set_error(failure);
	} else if (!outcome.ok) {
		// (what failed it comes before what became of its end)
		counters->failed++;
		response.set_error_type(outcome.exception_type);
		response.set_error(outcome.message);
	} else if ((!subquery.sent || !send_error.empty()) && !stopped) {
		// (a call can fail after the last rows were taken: they are not all there either)
		counters->failed++;
		response.set_error_type(EnumUtil::ToString(ExceptionType::IO));
		response.set_error("skein: the rows of the sub-query did not reach the initiator: " + send_error);
	} else {
		counters->completed++;
		response.set_rows(consumer ? consumer->rows.load() : 0);
		idx_t exchange_rows_out = 0;
		idx_t exchange_rows_in = 0;
		for (auto &stage : subquery.exchanged.stages) {
			exchange_rows_out += stage.rows_out;
			exchange_rows_in += stage.rows_in;
			auto rows = response.add_stages();
			rows->set_rows_out(stage.rows_out);
			rows->set_rows_in(stage.rows_in);
			rows->set_bytes_out(stage.bytes_out);
			rows->set_spill_bytes(stage.spill_bytes);
			rows->set_late_filter_splits(stage.late_filter_splits);
			rows->set_topn_filter_splits(stage.topn_filter_splits);
			rows->set_stopped(stage.stopped);
			if (stage.ran) {
				SetStart(*rows, stage.start);
			}
		}
		if (subquery.exchanged.stages.empty()) {
			// (a sub-query of one stage, which ran here)
			auto only = response.add_stages();
			SetStart(*only, outcome.start);
			only->set_spill_bytes(outcome.spill_bytes);
		}
		response.set_peak_memory_bytes(outcome.peak_memory_bytes);
		response.set_exchange_rows_out(exchange_rows_out);
		response.set_exchange_rows_in(exchange_rows_in);
		if (source) {
			source->Reads(response);
		}
	}
	counters->running--;
}

#ifdef SKEIN_TESTING
void SubqueryHost::State::HoldAnswer(Running &subquery) {
	auto db = database.lock();
	const auto hold_ms = db ? UBigIntSetting(*db, "skein_test_hold_answer_ms", 0) : 0;
	db.reset();
	if (hold_ms == 0) {
		return;
	}
	const auto until = std::chrono::steady_clock::now() + std::chrono::milliseconds(hold_ms);
	while (std::chrono::steady_clock::now() < until && !subquery.cntl->IsCanceled()) {
		{
			lock_guard<mutex> guard(lock);
			if (stopping) {
				return;
			}
		}
		std::this_thread::sleep_for(std::chrono::milliseconds(10));
	}
}
#endif

void SubqueryHost::State::Answer(const shared_ptr<Running> &subquery, bool undelivered) {
	if (subquery->answered.exchange(true)) {
		return;
	}
	try {
		Conclude(*subquery, undelivered);
	} catch (std::exception &ex) {
		// (the call is answered all the same, as a failed one: the initiator would otherwise wait for it until its
		// own timeout)
		LogSwallowed(nullptr, "putting together the answer of a sub-query", ex);
		subquery->cntl->SetFailed("skein: node " + node_id + " could not answer the sub-query: " +
		                          ErrorData(ex).RawMessage());
	}
	{
		lock_guard<mutex> guard(lock);
		running.erase(subquery->subquery_id);
	}
	auto connections = make_shared_ptr<vector<unique_ptr<Connection>>>();
	shared_ptr<ConnectionPool> pool;
	{
		lock_guard<mutex> guard(subquery->lock);
		pool = std::move(subquery->pool);
		connections->push_back(std::move(subquery->connection));
		for (auto &stage_connection : subquery->stage_connections) {
			connections->push_back(std::move(stage_connection));
		}
		subquery->stage_connections.clear();
	}
#ifdef SKEIN_TESTING
	HoldAnswer(*subquery);
#endif
	// brpc runs the call's cancel callback right here, on this thread: no lock is held
	subquery->done->Run();
	// The database stays open until the rows have reached the initiator: closing it while they are on their way
	// would fail the sub-query. A connection the pool does not keep may hold the last reference to it, which goes
	// on another thread: closing the database stops this node's host, which waits for the sub-query threads.
	RunAside([pool, connections]() {
		for (auto &connection : *connections) {
			if (pool) {
				pool->Give(std::move(connection));
			} else {
				connection.reset();
			}
		}
	});
}

namespace {

//! How long the end of the process waits for the sub-queries it cancelled
constexpr int64_t EXIT_WAIT_MS = 5000;

} // namespace

//! The hosts of the process. Never destroyed: read when the process exits.
struct SubqueryHost::LiveHosts {
	mutex lock;
	vector<weak_ptr<State>> states;
};

SubqueryHost::LiveHosts &SubqueryHost::Hosts() {
	static auto hosts = new LiveHosts();
	return *hosts;
}

//! When the process exits: a sub-query keeps its database open, and its threads would run on while the process
//! destroys what they use. They are cancelled here and given a moment to end, before anything is destroyed that
//! was there when the first host was made.
void SubqueryHost::StopAtExit() {
	vector<shared_ptr<State>> states;
	{
		lock_guard<mutex> guard(Hosts().lock);
		for (auto &entry : Hosts().states) {
			if (auto live = entry.lock()) {
				states.push_back(std::move(live));
			}
		}
	}
	for (auto &live : states) {
		live->Stop(EXIT_WAIT_MS);
	}
}

SubqueryHost::SubqueryHost(DatabaseInstance &db, string node_id, shared_ptr<ServerCounters> counters)
    : state(make_shared_ptr<State>(db, std::move(node_id), std::move(counters))) {
	static std::once_flag registered;
	std::call_once(registered, []() { std::atexit(StopAtExit); });
	lock_guard<mutex> guard(Hosts().lock);
	auto &states = Hosts().states;
	states.erase(std::remove_if(states.begin(), states.end(),
	                            [](const weak_ptr<State> &entry) { return entry.expired(); }),
	             states.end());
	states.push_back(state);
}

SubqueryHost::~SubqueryHost() {
	Stop();
}

void SubqueryHost::Exec(brpc::Controller *cntl, const rpc::ExecRequest *request, rpc::ExecResponse *response,
                        google::protobuf::Closure *done) {
	brpc::ClosureGuard guard(done);
	cntl->set_response_checksum_type(brpc::CHECKSUM_TYPE_CRC32C);
	auto subquery = make_shared_ptr<Running>();
	subquery->subquery_id = request->subquery_id();
	subquery->worker_id = request->worker_id();
	subquery->cntl = cntl;
	subquery->response = response;
	subquery->done = done;
	{
		lock_guard<mutex> lock(state->lock);
		if (state->stopping) {
			cntl->SetFailed(ECANCELED, "skein: node %s stopped serving", state->node_id.c_str());
			return;
		}
		// CancelSubquery travels on another connection and may come first: the sub-query is stopped before it
		// starts, and waits for no place
		if (state->WasCancelled(subquery->subquery_id)) {
			subquery->cancel_time = NowUs();
			subquery->cancelled = true;
		}
		if (!state->running.emplace(subquery->subquery_id, subquery).second) {
			cntl->SetFailed(EINVAL, "skein: node %s runs sub-query %s already", state->node_id.c_str(),
			                subquery->subquery_id.c_str());
			return;
		}
		state->threads++;
		state->counters->running++;
	}
	guard.release();
	// The initiator went away: nobody wants the result. brpc's thread only hands the cancellation on.
	auto on_cancel = new CancelledByCaller();
	auto shared = state;
	on_cancel->callback = [shared, subquery]() {
		// (brpc also runs this when the call is answered: nothing is left to stop then)
		if (subquery->answered) {
			return;
		}
		auto stop = [shared, subquery]() {
			shared->Cancel(*subquery);
		};
		// A full pool must not lose it: the sub-query would run on for an initiator that is gone
		OfferOrRun(stop);
	};
	cntl->NotifyOnCancel(on_cancel);
	Launch(shared, subquery);
}

void SubqueryHost::State::Handled() {
	{
		lock_guard<mutex> guard(lock);
		threads--;
	}
	changed.notify_all();
}

void SubqueryHost::Prepare(brpc::Controller *cntl, const rpc::PrepareRequest *request, rpc::PrepareResponse *response,
                           google::protobuf::Closure *done) {
	brpc::ClosureGuard guard(done);
	cntl->set_response_checksum_type(brpc::CHECKSUM_TYPE_CRC32C);
	{
		lock_guard<mutex> lock(state->lock);
		if (state->stopping) {
			response->set_error_type(EnumUtil::ToString(ExceptionType::IO));
			response->set_error("skein: node " + state->node_id + " stopped serving");
			return;
		}
		state->threads++;
	}
	// (the request and the controller live until the call is answered)
	auto shared = state;
	auto prepare = [shared, cntl, request, response, done]() {
		shared->Prepare(cntl, request, response, done);
	};
	if (!RpcWorkPool::Instance().TryOffer(std::move(prepare))) {
		state->Handled();
		response->set_error_type(EnumUtil::ToString(ExceptionType::IO));
		response->set_error(state->Busy());
		return;
	}
	guard.release();
}

void SubqueryHost::State::Prepare(brpc::Controller *cntl, const rpc::PrepareRequest *request,
                                  rpc::PrepareResponse *response, google::protobuf::Closure *done) {
	NoteOffRpcThread();
	auto db = database.lock();
	shared_ptr<Prepared> entry;
	bool kept = false;
	try {
		if (!db) {
			throw IOException("skein: node %s stopped serving", node_id);
		}
		auto check_cancelled = [&]() {
			if (WasCancelled(request->subquery_id())) {
				throw IOException("skein: sub-query %s was cancelled before node %s prepared it",
				                  request->subquery_id(), node_id);
			}
		};
		{
			// (before its receiver is registered: no producer may find it)
			lock_guard<mutex> guard(lock);
			check_cancelled();
		}
		auto decoded = DecodeSubquery(cntl->request_attachment().to_string());
		CheckBuild(decoded, node_id);
		if (!decoded.graph) {
			throw InvalidInputException("skein: sub-query %s has no stage graph to prepare", request->subquery_id());
		}
		auto session = SessionOf(decoded);
		entry = make_shared_ptr<Prepared>();
		// Not waited for: the other workers of its scan read what it produces, and two scans whose sub-queries
		// each hold a place on one node and wait for one on the other would wait forever. Taken before its
		// receiver is registered: a sub-query the node has no place for leaves nothing behind.
		auto max_subqueries = UBigIntSetting(*db, "skein_max_subqueries", DEFAULT_MAX_SUBQUERIES);
		auto max_stages = UBigIntSetting(*db, "skein_max_stages", DEFAULT_MAX_STAGES);
		auto stages = StagesRunBy(*decoded.graph, decoded.graph->task);
		switch (places.TryEnter(max_subqueries, stages, max_stages)) {
		case Places::Admission::NO_SUBQUERY_PLACE:
			throw IOException(NoPlaceError(node_id, max_subqueries, false));
		case Places::Admission::NO_STAGE_PLACES:
			throw IOException(NoPlaceError(node_id, max_stages, true));
		case Places::Admission::ADMITTED:
			break;
		}
		entry->holds_place = true;
		entry->stages = stages;
		// registers the receiver of its bucket: once every worker has, the producers may push to it
		entry->exchange = make_shared_ptr<ExchangeRun>(*db, std::move(*decoded.graph), session, nullptr, counters);
		decoded.graph.reset();
		entry->request = std::move(decoded);
		entry->session = std::move(session);
		{
			lock_guard<mutex> guard(lock);
			if (stopping) {
				throw IOException("skein: node %s stopped serving", node_id);
			}
			// (cancelled while it was read and checked)
			check_cancelled();
			entry->expires_us = NowUs() + prepared_ttl_us;
			if (running.count(request->subquery_id()) || !prepared.emplace(request->subquery_id(), entry).second) {
				throw InvalidInputException("skein: node %s has sub-query %s already", node_id, request->subquery_id());
			}
			kept = true;
			ArmExpiry(request->subquery_id(), entry);
		}
	} catch (std::exception &ex) {
		ErrorData error(ex);
		response->set_error_type(EnumUtil::ToString(error.Type()));
		response->set_error(error.RawMessage());
		if (entry && !kept) {
			// (its receiver is gone before the call is answered)
			Release(*entry);
			entry.reset();
		}
	}
	ReleaseDatabase(db);
	// answered only now that the receiver is registered; no lock is held (brpc may run callbacks right here)
	done->Run();
	Handled();
}

#ifdef SKEIN_TESTING
void SubqueryHost::SetPreparedTtl(int64_t ttl_ms) {
	{
		lock_guard<mutex> guard(state->lock);
		state->prepared_ttl_us = ttl_ms * 1000;
		for (auto &entry : state->prepared) {
			entry.second->expires_us = MinValue(entry.second->expires_us, NowUs() + state->prepared_ttl_us);
			state->ArmExpiry(entry.first, entry.second);
		}
	}
}

idx_t SubqueryHost::PreparedCount() {
	lock_guard<mutex> guard(state->lock);
	return state->prepared.size();
}

idx_t SubqueryHost::PlacesTaken() {
	return state->places.Taken();
}
#endif

#ifdef SKEIN_TESTING
idx_t SubqueryHost::Unfinished() {
	lock_guard<mutex> guard(state->lock);
	return state->threads;
}
#endif

void SubqueryHost::State::Cancel(const string &subquery_id) {
	shared_ptr<Running> subquery;
	shared_ptr<Prepared> dropped;
	{
		// One hold of the lock: a PrepareSubquery that keeps it in between would
		// find it neither kept nor cancelled, and hold its place until it expires
		lock_guard<mutex> guard(lock);
		auto kept = prepared.find(subquery_id);
		if (kept != prepared.end()) {
			dropped = std::move(kept->second);
			prepared.erase(kept);
		}
		auto entry = running.find(subquery_id);
		if (entry != running.end()) {
			subquery = entry->second;
		}
		// (a prepared one too: its ExecSubquery may still come, and must end as cancelled)
		if (!subquery && !stopping && !WasCancelled(subquery_id)) {
			auto until = NowUs() + prepared_ttl_us;
			cancelled_until[subquery_id] = until;
			cancelled_order.emplace_back(until, subquery_id);
		}
	}
	// (a prepared one closes its receiver as it goes)
	if (dropped) {
		Release(*dropped);
		dropped.reset();
	}
	if (subquery) {
		Cancel(*subquery);
	}
}

void SubqueryHost::Cancel(brpc::Controller *cntl, const rpc::CancelRequest *request, google::protobuf::Closure *done) {
	brpc::ClosureGuard guard(done);
	cntl->set_response_checksum_type(brpc::CHECKSUM_TYPE_CRC32C);
	{
		lock_guard<mutex> lock(state->lock);
		if (state->stopping) {
			// (a node that stops cancels every sub-query itself)
			return;
		}
		state->threads++;
	}
	guard.release();
	auto shared = state;
	auto cancel = [shared, request, done]() {
		NoteOffRpcThread();
		// (answered whatever happens: the call would wait for its timeout, and Stop for the call)
		try {
			shared->Cancel(request->subquery_id());
		} catch (...) {
			// (not logged: the database is not held on this thread, see ReleaseDatabase)
			CountSwallowed();
		}
		done->Run();
		shared->Handled();
	};
	// A full pool must not lose it: the sub-query would run on for an initiator that gave it up. brpc's thread
	// stops it then, as it does for a call that is cancelled.
	OfferOrRun(cancel);
}

shared_ptr<ExchangeRun> SubqueryHost::State::ExchangeOf(const string &subquery_id,
                                                       const std::function<void(Running &)> &park) {
	shared_ptr<Running> subquery;
	{
		lock_guard<mutex> guard(lock);
		auto kept = prepared.find(subquery_id);
		if (kept != prepared.end()) {
			return kept->second->exchange;
		}
		auto entry = running.find(subquery_id);
		if (entry == running.end()) {
			return nullptr;
		}
		subquery = entry->second;
	}
	lock_guard<mutex> guard(subquery->lock);
	if (!subquery->exchange) {
		// (taken from the prepared ones and not set yet: Setup passes on what was parked when it sets it)
		park(*subquery);
	}
	return subquery->exchange;
}

void SubqueryHost::State::ReleaseStage(const string &subquery_id, idx_t stage, unique_ptr<TableFilterSet> filters,
                                       bool topn) {
	auto exchange = ExchangeOf(subquery_id, [&](Running &subquery) {
		(topn ? subquery.bounds : subquery.releases).emplace_back(stage, std::move(filters));
	});
	if (exchange && topn) {
		exchange->BoundTopN(stage, std::move(filters));
	} else if (exchange) {
		exchange->Release(stage, std::move(filters));
	}
}

void SubqueryHost::State::StopStages(const string &subquery_id, const vector<idx_t> &stages) {
	auto exchange = ExchangeOf(subquery_id, [&](Running &subquery) {
		subquery.stops.insert(subquery.stops.end(), stages.begin(), stages.end());
	});
	if (exchange) {
		exchange->Stop(stages);
	}
}

void SubqueryHost::StopStages(const string &subquery_id, const vector<idx_t> &stages) {
	state->StopStages(subquery_id, stages);
}

void SubqueryHost::ReleaseStage(brpc::Controller *cntl, const rpc::ReleaseRequest *request,
                                google::protobuf::Closure *done) {
	brpc::ClosureGuard guard(done);
	cntl->set_response_checksum_type(brpc::CHECKSUM_TYPE_CRC32C);
	if (cntl->request_attachment().empty()) {
		state->ReleaseStage(request->subquery_id(), request->stage(), nullptr, request->topn());
		return;
	}
	{
		lock_guard<mutex> lock(state->lock);
		if (state->stopping) {
			return;
		}
		state->threads++;
	}
	guard.release();
	auto shared = state;
	auto release = [shared, cntl, request, done]() {
		NoteOffRpcThread();
		unique_ptr<TableFilterSet> filters;
		auto db = shared->database.lock();
		if (db) {
			// (an optimization: the stage runs without the filters when they cannot be read)
			try {
				// (a connection of the node's pool, as the sub-queries take theirs: a new one would set up a whole
				// client context only to read the filters)
				auto pool = ConnectionPool::Get(*db);
				auto connection = pool->Take();
				auto &context = *connection->context;
				auto bytes = cntl->request_attachment().to_string();
				try {
					context.RunFunctionInTransaction([&]() { filters = DecodeFilters(context, bytes); });
				} catch (...) {
					pool->Give(std::move(connection));
					throw;
				}
				pool->Give(std::move(connection));
			} catch (std::exception &ex) {
				LogSwallowed(*db, "decoding the runtime filters a stage was released with", ex);
				filters.reset();
			}
		}
		ReleaseDatabase(db);
		shared->ReleaseStage(request->subquery_id(), request->stage(), std::move(filters), request->topn());
		done->Run();
		shared->Handled();
	};
	OfferOrRun(release);
}

void SubqueryHost::State::Stop(int64_t wait_ms) {
	vector<shared_ptr<Running>> subqueries;
	map<string, shared_ptr<Prepared>> dropped;
	{
		lock_guard<mutex> guard(lock);
		stopping = true;
		// (in the same hold of the lock: a sub-query that asks for a place once the node stops is refused)
		places.Stop();
		for (auto &entry : running) {
			subqueries.push_back(entry.second);
		}
		// (their timers go with them; one that runs already finds none of them kept)
		dropped.swap(prepared);
	}
	for (auto &entry : dropped) {
		Release(*entry.second);
	}
	dropped.clear();
	for (auto &subquery : subqueries) {
		Cancel(*subquery);
	}
	{
		unique_lock<mutex> guard(lock);
		changed.notify_all();
		auto ended = [&]() { return threads == 0; };
		if (wait_ms > 0) {
			changed.wait_for(guard, std::chrono::milliseconds(wait_ms), ended);
			return;
		}
		changed.wait(guard, ended);
		subqueries.clear();
		for (auto &entry : running) {
			subqueries.push_back(entry.second);
		}
	}
	// What is left waits for the initiator to take its rows; the server is about to stop.
	for (auto &subquery : subqueries) {
		shared_ptr<RpcChunkConsumer> consumer;
		{
			lock_guard<mutex> guard(subquery->lock);
			consumer = subquery->consumer;
		}
		Answer(subquery, consumer && !consumer->Done() && !subquery->unplaced);
	}
}

void SubqueryHost::Stop() {
	state->Stop();
}

//! A sub-query on the node's driver threads: reads its request, takes its place, runs its plan or its stages,
//! sends what is left of its rows and its end
class SubqueryHost::Task : public DrivenTask {
public:
	Task(shared_ptr<State> state_p, shared_ptr<Running> subquery_p)
	    : state(std::move(state_p)), subquery(std::move(subquery_p)) {
	}

	Progress Step() override;
	//! What threw fails the sub-query: it ends, and its end is sent and the call answered as for any failure
	Progress StepThrew(const ErrorData &error) override;

	DrivenTaskWaker waker;

private:
	enum class Phase : uint8_t { SETUP, ENTER, START, RUN_PLAN, RUN_EXCHANGE, FLUSH };
	struct Exchanged {
		mutex lock;
		bool done = false;
		ExchangeOutcome outcome;
	};

	//! Reads the request and sets up what the sub-query needs; throws when it cannot run
	void Setup();
	void Start();
	//! It ran, or could not: the place and the exchange go
	void Ended();
	//! Its rows are out as far as they get (`sent`): the end follows them, and the call is answered after it
	void Finish(bool sent);

	shared_ptr<State> state;
	shared_ptr<Running> subquery;
	Phase phase = Phase::SETUP;
	SubqueryRequest request;
	SessionSnapshot session;
	idx_t max_subqueries = 0;
	SubplanOutcome outcome;
	ExchangeOutcome exchanged;
	shared_ptr<RpcTaskSource> source;
	shared_ptr<RpcSecretSource> secrets;
	shared_ptr<RpcChunkConsumer> consumer;
	shared_ptr<ExchangeRun> exchange;
	//! The sub-query holds one of the node's places, and `stages` of its places for stages
	bool placed = false;
	idx_t stages = 0;
	int64_t queued_since = -1;
	//! Stops the sub-query at the deadline its initiator gave it, until it has ended
	unique_ptr<TimedTask> deadline;
	unique_ptr<SubplanRun> plan_run;
	//! Of a sub-query of one stage: how long getting its connection took
	idx_t connect_us = 0;
	shared_ptr<Exchanged> exchange_end;
	//! Whether what is left of its rows goes out before its end
	bool flushes = false;
};

void SubqueryHost::Task::Setup() {
	auto db = state->database.lock();
	if (!db) {
		throw IOException("skein: node %s stopped serving", state->node_id);
	}
	try {
		// (the node's drivers follow skein_stage_drivers)
		state->driver->Configure(*db);
		// A sub-query with an exchange was decoded and checked when it was prepared; its receiver was registered
		// then, before any producer of the scan ran
		auto taken = state->TakePrepared(subquery->subquery_id);
		if (taken && taken->exchange) {
			request = std::move(taken->request);
			session = std::move(taken->session);
			exchange = std::move(taken->exchange);
			placed = taken->holds_place;
			stages = taken->stages;
			taken->holds_place = false;
			taken->stages = 0;
		} else {
			if (taken) {
				state->Release(*taken);
			}
			// (a prepared one was read when it was prepared: its plan is not copied out of the call again)
			request = DecodeSubquery(subquery->cntl->request_attachment().to_string());
			CheckBuild(request, state->node_id);
			session = SessionOf(request);
		}
		auto compression =
		    ParseWireCompression(StringSetting(*db, "skein_wire_compression", DEFAULT_WIRE_COMPRESSION));
		auto frame_bytes = UBigIntSetting(*db, "skein_wire_max_frame_bytes", DEFAULT_FRAME_BYTES);
		auto window_bytes = UBigIntSetting(*db, "skein_wire_window_bytes", DEFAULT_WINDOW_BYTES);
		max_subqueries = UBigIntSetting(*db, "skein_max_subqueries", DEFAULT_MAX_SUBQUERIES);
		// the initiator's session decides what its workers buffer per destination
		idx_t buffer_bytes = UBigIntSetting(*db, "skein_exchange_buffer_bytes", DEFAULT_EXCHANGE_BUFFER_BYTES);
		auto asked = request.settings.find("skein_exchange_buffer_bytes");
		if (asked != request.settings.end() && !asked->second.IsNull()) {
			buffer_bytes = UBigIntValue::Get(asked->second.DefaultCastAs(LogicalType::UBIGINT));
		}

		if (request.graph) {
			if (!exchange) {
				throw InvalidInputException("skein: node %s has no prepared sub-query %s: it was never prepared, was "
				                            "cancelled, or expired after %lld ms",
				                            state->node_id, subquery->subquery_id, PREPARED_TTL_MS);
			}
		}
		weak_ptr<Running> weak = subquery;
		weak_ptr<State> weak_state = state;
		auto on_failure = [weak](const string &error) {
			auto failed = weak.lock();
			if (failed) {
				Fail(*failed, error);
			}
		};
		// as when the initiator's ExecSubquery call is cancelled: it is gone
		auto on_lost = [weak, weak_state]() {
			auto gone = weak.lock();
			auto owner = weak_state.lock();
			if (gone && owner) {
				owner->Cancel(*gone);
			}
		};
		source = make_shared_ptr<RpcTaskSource>(request.reply_address, request.query_id, subquery->worker_id,
		                                        state->counters, std::move(on_failure), std::move(on_lost));
		secrets = make_shared_ptr<RpcSecretSource>(request.reply_address, request.query_id, state->counters);
		// every remote worker of the scan sends to the initiator's receiver: together they stay within its limit
		auto gather_window = SenderWindow(window_bytes, request.gather_buffer_bytes,
		                                  request.gather_buffer_bytes == 0 ? 0 : request.gather_senders);
		auto buffer =
		    make_shared_ptr<SendBuffer>(request.reply_address, ReceiverKey {request.query_id, GATHER_RECEIVER_ID},
		                                subquery->subquery_id, buffer_bytes, gather_window);
		consumer = make_shared_ptr<RpcChunkConsumer>(buffer, compression, frame_bytes, state->counters);
		if (exchange) {
			auto initiator = request.reply_address;
			auto query_id = request.query_id;
			auto worker_id = subquery->worker_id;
			exchange->SetFilterReporter(
			    [initiator, query_id, worker_id](idx_t filter, idx_t task, const string &values) {
				    SendFilterReport(initiator, query_id, worker_id, filter, task, values);
			    });
			exchange->SetStageEndReporter([initiator, query_id, worker_id](idx_t stage, idx_t task) {
				SendStageEnd(initiator, query_id, worker_id, stage, task);
			});
			exchange->SetTopNReporter([initiator, query_id, worker_id](idx_t stage, const Value &bound) {
				SendTopN(initiator, query_id, worker_id, stage, bound);
			});
		}
		vector<std::pair<idx_t, unique_ptr<TableFilterSet>>> releases;
		vector<std::pair<idx_t, unique_ptr<TableFilterSet>>> bounds;
		vector<idx_t> stops;
		auto pool = ConnectionPool::Get(*db);
		{
			lock_guard<mutex> guard(subquery->lock);
			subquery->pool = pool;
			if (exchange) {
				exchange->TakeConnections(*pool, subquery->stage_connections);
			} else {
				auto taken_at = std::chrono::steady_clock::now();
				subquery->connection = pool->Take();
				connect_us = NumericCast<idx_t>(
				    std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - taken_at)
				        .count());
			}
			subquery->source = source;
			subquery->secrets = secrets;
			subquery->consumer = consumer;
			subquery->exchange = exchange;
			releases.swap(subquery->releases);
			bounds.swap(subquery->bounds);
			stops.swap(subquery->stops);
		}
		for (auto &release : releases) {
			if (exchange) {
				exchange->Release(release.first, std::move(release.second));
			}
		}
		for (auto &bound : bounds) {
			if (exchange) {
				exchange->BoundTopN(bound.first, std::move(bound.second));
			}
		}
		if (exchange && !stops.empty()) {
			exchange->Stop(stops);
		}
	} catch (...) {
		ReleaseDatabase(db);
		throw;
	}
	ReleaseDatabase(db);
	if (subquery->cancelled) {
		// cancelled before there was anything to stop
		source->Cancel();
		secrets->Cancel();
		consumer->Cancel();
		if (exchange) {
			exchange->Cancel();
		}
	}
	// The initiator cancels the sub-query when its statement's time is up. One that is held up or cut off then
	// tells nobody: the sub-query stops by itself at the deadline it was given.
	if (request.deadline_us > 0) {
		if (Timestamp::GetCurrentTimestamp().value >= request.deadline_us) {
			throw IOException("skein: the deadline of the sub-query had passed when node %s got it: the statement's "
			                  "time (skein_query_timeout_ms) was up, or the clocks of the nodes differ by more than "
			                  "half a minute",
			                  state->node_id);
		}
		weak_ptr<Running> weak = subquery;
		weak_ptr<State> weak_state = state;
		// (the deadline is a time of the initiator's wall clock: what is left of it is counted from now)
		const auto left_us = request.deadline_us - Timestamp::GetCurrentTimestamp().value;
		auto stop = [weak, weak_state]() {
			auto late = weak.lock();
			auto owner = weak_state.lock();
			if (late && owner && !late->answered) {
				late->expired = true;
				owner->Cancel(*late);
			}
		};
		deadline =
		    make_uniq<TimedTask>(std::chrono::steady_clock::now() + std::chrono::microseconds(left_us), std::move(stop));
	}
}

void SubqueryHost::Task::Start() {
	if (exchange) {
		exchange_end = make_shared_ptr<Exchanged>();
		auto end = exchange_end;
		auto wake = waker;
		exchange->Start(subquery->stage_connections, session, source, secrets, consumer,
		                [end, wake](ExchangeOutcome ended) {
			                {
				                lock_guard<mutex> guard(end->lock);
				                end->outcome = std::move(ended);
				                end->done = true;
			                }
			                wake.Wake();
		                });
		phase = Phase::RUN_EXCHANGE;
		return;
	}
	auto wake = waker;
	plan_run = StartSubplan(*subquery->connection, state->node_id, session, request.plan, request.output_types, source,
	                        secrets, consumer, {}, !request.output_order.empty(), false, nullptr, 1, nullptr,
	                        [wake]() { wake.Wake(); });
	phase = Phase::RUN_PLAN;
}

void SubqueryHost::Task::Ended() {
	if (placed) {
		placed = false;
		state->places.Leave(stages);
		stages = 0;
	}
	{
		lock_guard<mutex> guard(subquery->lock);
		subquery->exchange.reset();
	}
	exchange.reset();
	// (a timer that runs already finds the sub-query answered, or cancels what is left of it)
	deadline.reset();
	state->counters->scan_idle_us += outcome.scan_idle_us;
	string failure;
	{
		lock_guard<mutex> guard(subquery->lock);
		failure = subquery->failure;
	}
	// (the rows that are left go out before the sub-query counts as ended)
	flushes = !subquery->cancelled && failure.empty() && outcome.ok;
}

void SubqueryHost::Task::Finish(bool sent) {
	subquery->sent = sent;
	subquery->outcome = outcome;
	subquery->exchanged = exchanged;
	// The end the receiver gets after the rows; the initiator goes by the answer to ExecSubquery
	WorkerEvent end;
	end.node_id = subquery->worker_id;
	end.kind = WorkerEventKind::END_OF_STREAM;
	if (!outcome.ok) {
		end.kind = WorkerEventKind::EXCEPTION;
		end.exception_type = outcome.exception_type;
		end.message = outcome.message;
	}
	if (consumer) {
		// answered once every batch is: the initiator has all the rows when it learns of the end
		auto owner = state;
		auto answered = subquery;
		consumer->Finish(std::move(end), [owner, answered]() { owner->Answer(answered); });
	} else {
		state->Answer(subquery);
	}
	state->Handled();
}

void SubqueryHost::Launch(shared_ptr<State> state, shared_ptr<Running> subquery) {
	auto task = make_shared_ptr<Task>(state, subquery);
	task->waker = DrivenTaskWaker(state->driver, task);
	{
		lock_guard<mutex> lock(subquery->lock);
		subquery->waker = task->waker;
	}
	state->driver->Submit(std::move(task));
}

DrivenTask::Progress SubqueryHost::Task::StepThrew(const ErrorData &error) {
	if (exchange_end) {
		// Its exchange was started and runs on what the sub-query holds: it is cancelled with the error, and the
		// sub-query ends once the exchange has
		SubqueryHost::Fail(*subquery, error.RawMessage());
		phase = Phase::RUN_EXCHANGE;
		return Progress::BUSY;
	}
	if (outcome.ok) {
		outcome = FailedOutcome(EnumUtil::ToString(error.Type()), error.RawMessage());
	}
	if (phase != Phase::FLUSH) {
		plan_run.reset();
		Ended();
		phase = Phase::FLUSH;
		return Progress::BUSY;
	}
	// (the end goes out without the rows that are left)
	Finish(false);
	return Progress::DONE;
}

DrivenTask::Progress SubqueryHost::Task::Step() {
	while (true) {
		switch (phase) {
		case Phase::SETUP:
			try {
				Setup();
				// A sub-query that is cancelled while it waits for its turn never runs. A shuffled one has the place
				// it was prepared with.
				phase = exchange ? Phase::START : Phase::ENTER;
			} catch (std::exception &ex) {
				ErrorData error(ex);
				outcome = FailedOutcome(EnumUtil::ToString(error.Type()), error.RawMessage());
				Ended();
				phase = Phase::FLUSH;
			}
			break;
		case Phase::ENTER:
			switch (state->places.Enter(*subquery, max_subqueries, waker, queued_since)) {
			case Places::Entry::WAITING:
				return Progress::WAITING;
			case Places::Entry::REFUSED:
				// (it read nothing: its end is not the end of its rows)
				outcome = FailedOutcome("INTERRUPT", "Interrupted!");
				subquery->unplaced = true;
				Ended();
				phase = Phase::FLUSH;
				break;
			case Places::Entry::PLACED:
				placed = true;
				phase = Phase::START;
				break;
			}
			break;
		case Phase::START:
			// (ENTER comes here only once PLACED; a prepared sub-query holds its place from when it was prepared to
			// when Setup takes it: TakePrepared and every Release take it out of `prepared` first)
			D_ASSERT(placed);
			Start();
			break;
		case Phase::RUN_PLAN: {
			auto poll = PollSubplan(*plan_run, outcome);
			if (poll == SubplanPoll::RUNNING) {
				// (its end wakes it; so do Cancel and Fail, which interrupt it)
				return WaitUntil(plan_run->PollBy());
			}
			if (poll == SubplanPoll::IDLE) {
				return Progress::POLL;
			}
			if (poll == SubplanPoll::PROGRESSED) {
				return Progress::BUSY;
			}
			plan_run.reset();
			outcome.start.connect_us = connect_us;
			Ended();
			phase = Phase::FLUSH;
			break;
		}
		case Phase::RUN_EXCHANGE: {
			{
				lock_guard<mutex> guard(exchange_end->lock);
				if (!exchange_end->done) {
					return Progress::WAITING;
				}
				exchanged = std::move(exchange_end->outcome);
			}
			exchange_end.reset();
			outcome = exchanged.outcome;
			for (auto &stage : exchanged.stages) {
				state->counters->exchange_rows_out += NumericCast<int64_t>(stage.rows_out);
				state->counters->exchange_rows_in += NumericCast<int64_t>(stage.rows_in);
			}
			Ended();
			phase = Phase::FLUSH;
			break;
		}
		case Phase::FLUSH: {
			bool sent = true;
			if (flushes) {
				auto flushed = consumer->TryFlush(waker.Interrupt());
				if (flushed == ChunkOffer::BLOCKED) {
					return Progress::WAITING;
				}
				sent = flushed == ChunkOffer::ACCEPTED;
			}
			Finish(sent);
			return Progress::DONE;
		}
		}
	}
}

} // namespace skein
