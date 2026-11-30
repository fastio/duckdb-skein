// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/exec/subplan.hpp"

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/enums/query_result_state.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection_manager.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/profiler/metrics.hpp"
#include "duckdb/main/query_profiler.hpp"
#include "duckdb/main/query_result.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/optimizer/join_filter_pushdown_optimizer.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/execution/operator/join/join_filter_pushdown.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/parser/statement/logical_plan_statement.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/extension_callback.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_top_n.hpp"

#include "skein/contracts/subquery.hpp"
#include "skein/errors.hpp"
#include "skein/exec/late_filter.hpp"
#include "skein/exec/statement_memory.hpp"
#include "skein/planner/cutter.hpp"
#include "skein/planner/plan_codec.hpp"
#include "skein/planner/runtime_filter.hpp"
#include "skein/settings.hpp"
#include "skein/split/split_scan.hpp"

#include <chrono>
#include <thread>

namespace skein {

using namespace duckdb;

SubplanOutcome FailedOutcome(const string &exception_type, const string &message) {
	SubplanOutcome outcome;
	outcome.ok = false;
	outcome.exception_type = exception_type;
	outcome.message = message;
	return outcome;
}

namespace {

//! The value of a memory setting of the session, in bytes; invalid when it is not set
optional_idx MemorySetting(ClientContext &context, const char *name) {
	auto limit = StringSetting(context, name, string());
	if (limit.empty()) {
		return optional_idx();
	}
	return DBConfig::ParseMemoryLimit(limit);
}

//! What the operators of the sub-query (hash tables, sorts) may hold in memory before they spill
//! (StageOperatorMemory). DuckDB keeps this limit per connection.
void LimitOperatorMemory(ClientContext &context, idx_t bytes) {
	try {
		if (bytes != NumericLimits<idx_t>::Maximum()) {
			SetSessionValue(context, "operator_memory_limit", Value(to_string(bytes) + "B"));
		} else {
			ResetSessionValue(context, "operator_memory_limit");
		}
	} catch (std::exception &ex) {
		ErrorData error(ex);
		if (error.Type() == ExceptionType::INTERRUPT) {
			// (the sub-query was stopped, which is not a failure of the statement)
			throw;
		}
		throw InvalidInputException("skein: cannot limit the memory of the sub-query: %s", error.RawMessage());
	}
}

//! StatementMemory::SAMPLE_MS, or (testing) skein_test_memory_sample_ms of the session
idx_t MemorySampleMs(ClientContext &context) {
#ifdef SKEIN_TESTING
	return UBigIntSetting(context, "skein_test_memory_sample_ms", StatementMemory::SAMPLE_MS);
#else
	return StatementMemory::SAMPLE_MS;
#endif
}

//! What the query running on `context` wrote to temp_directory so far
idx_t SpilledBytes(ClientContext &context) {
	auto metrics = QueryProfiler::Get(context).GetLiveMetrics();
	auto entry = metrics.find(MetricSystemTotalBytesSpilled::Name);
	if (entry == metrics.end() || entry->second.IsNull()) {
		return 0;
	}
	return UBigIntValue::Get(entry->second.DefaultCastAs(LogicalType::UBIGINT));
}

idx_t MicrosSince(std::chrono::steady_clock::time_point since, std::chrono::steady_clock::time_point until) {
	auto us = std::chrono::duration_cast<std::chrono::microseconds>(until - since).count();
	return us < 0 ? 0 : NumericCast<idx_t>(us);
}

#ifdef SKEIN_TESTING
atomic<idx_t> tasks_run_by_drivers {0};
#endif

idx_t FilteredColumns(const LogicalOperator &op) {
	idx_t columns = 0;
	if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		auto &join = op.Cast<LogicalComparisonJoin>();
		if (join.filter_pushdown) {
			for (auto &probe : join.filter_pushdown->probe_info) {
				columns += probe.columns.size();
			}
		}
	}
	for (auto &child : op.children) {
		columns += FilteredColumns(*child);
	}
	return columns;
}

template <class T>
optional_ptr<T> FindOperator(LogicalOperator &op, const std::function<bool(T &)> &match) {
	if (op.type == T::TYPE && match(op.Cast<T>())) {
		return &op.Cast<T>();
	}
	for (auto &child : op.children) {
		auto found = FindOperator<T>(*child, match);
		if (found) {
			return found;
		}
	}
	return nullptr;
}

//! What DuckDB's optimizer gives a top-n over a scan, which a worker does not run: a bound the top-n keeps of the
//! rows it holds, and a filter of the scan of `spec` by that bound. Null when the plan has not the two.
shared_ptr<DynamicFilterData> AddTopNFilter(LogicalOperator &plan, const TopNFilterSpec &spec) {
	auto top = FindOperator<LogicalTopN>(plan, [](LogicalTopN &) { return true; });
	auto get = FindOperator<LogicalGet>(
	    plan, [&](LogicalGet &candidate) { return candidate.table_index.index == spec.scan_table_index; });
	if (!top || !get || top->dynamic_filter) {
		return nullptr;
	}
	auto &columns = get->GetColumnIds();
	if (spec.scan_position >= columns.size() || columns[spec.scan_position].IsVirtualColumn() ||
	    get->GetColumnType(columns[spec.scan_position]) != spec.type) {
		return nullptr;
	}
	// (as TopN::PushdownDynamicFilters: rows equal to the bound may be needed when more keys follow)
	ExpressionType comparison;
	if (spec.descending) {
		comparison =
		    spec.single_key ? ExpressionType::COMPARE_GREATERTHAN : ExpressionType::COMPARE_GREATERTHANOREQUALTO;
	} else {
		comparison = spec.single_key ? ExpressionType::COMPARE_LESSTHAN : ExpressionType::COMPARE_LESSTHANOREQUALTO;
	}
	auto minimum = spec.type.InternalType() == PhysicalType::VARCHAR ? Value("") : Value::MinimumValue(spec.type);
	auto bound = make_shared_ptr<DynamicFilterData>(comparison, std::move(minimum));
	auto filter = CreateDynamicFilterExpression(bound, spec.type);
	if (spec.nulls_first) {
		vector<unique_ptr<Expression>> either;
		either.push_back(ExpressionFilter::CreateNullCheckExpression(make_uniq<BoundReferenceExpression>(spec.type, 0),
		                                                             ExpressionType::OPERATOR_IS_NULL));
		either.push_back(std::move(filter));
		filter = BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_OR, std::move(either));
	}
	get->table_filters.PushFilter(
	    ProjectionIndex(spec.scan_position),
	    make_uniq<ExpressionFilter>(CreateOptionalFilterExpression(std::move(filter), spec.type)));
	top->dynamic_filter = bound;
	return bound;
}

//! Whether the scheduler has threads of its own: its count includes those it expects callers to bring
bool HasBackgroundThreads(ClientContext &context) {
	auto external = Settings::Get<ExternalThreadsSetting>(DBConfig::GetConfig(context));
	return TaskScheduler::GetScheduler(context).NumberOfThreads() > external;
}

} // namespace

#ifdef SKEIN_TESTING
idx_t TasksRunByDrivers() {
	return tasks_run_by_drivers;
}
#endif

idx_t StageOperatorMemory(ClientContext &context, idx_t statement_limit, idx_t stages) {
	auto result = statement_limit;
	if (result != NumericLimits<idx_t>::Maximum()) {
		result /= MaxValue<idx_t>(stages, 1);
	}
	// what the initiator's session asks for, applied with its settings, and what this node grants a sub-query
	for (auto name : {"skein_worker_memory_limit", "skein_max_subquery_memory"}) {
		auto setting = MemorySetting(context, name);
		if (setting.IsValid()) {
			result = MinValue<idx_t>(result, setting.GetIndex());
		}
	}
	return result;
}

idx_t AddJoinFilters(ClientContext &context, LogicalOperator &plan) {
	auto binder = Binder::CreateBinder(context);
	Optimizer optimizer(*binder, context);
	JoinFilterPushdownOptimizer pushdown(optimizer);
	pushdown.VisitOperator(plan);
	return FilteredColumns(plan);
}

SubplanRun::SubplanRun(Connection &connection_p)
    : connection(connection_p), session(make_shared_ptr<WorkerSessionState>()) {
}

SubplanRun::~SubplanRun() {
	if (memory) {
		memory->Detach(memory_key, *connection.context);
	}
}

std::chrono::steady_clock::time_point SubplanRun::PollBy() const {
	// (a sample interval of 0 samples at every poll: the poll still waits a millisecond between them)
	const auto interval_ms = memory ? sample_ms : StatementMemory::SAMPLE_MS;
	return std::chrono::steady_clock::now() + std::chrono::milliseconds(MaxValue<idx_t>(interval_ms, 1));
}

void SubplanRun::SampleMemory() {
	if (!memory) {
		return;
	}
	memory->Sample(sample_ms);
	// (from the usage it attached to: no lookup under the lock of every statement on the node at each poll)
	auto held = usage->held.load();
	if (held > memory_limit) {
		throw OutOfMemoryException("skein: statement %s used %s of memory on node %s, over "
		                           "skein_statement_memory_limit (%s)",
		                           statement_id, StringUtil::BytesToHumanReadableString(held), node_id,
		                           StringUtil::BytesToHumanReadableString(memory_limit));
	}
}

void SubplanRun::End(SubplanOutcome ended_with) {
	// (before the commit, which is a query of its own: the profiler counts for one query at a time)
	idx_t spilled = 0;
	if (result) {
		try {
			spilled = SpilledBytes(*connection.context);
		} catch (std::exception &ex) {
			// (an outcome without it: the sub-query has ended already, and its outcome is what the caller needs)
			LogSwallowed(*connection.context, "reading the bytes a sub-query spilled", ex);
		}
	}
	if (memory) {
		memory->Sample();
	}
	if (in_transaction) {
		in_transaction = false;
		try {
			if (ended_with.ok) {
				connection.Commit();
			} else {
				connection.Rollback();
			}
		} catch (std::exception &ex) {
			if (ended_with.ok) {
				ErrorData error(ex);
				ended_with = FailedOutcome(EnumUtil::ToString(error.Type()), error.RawMessage());
			}
		}
	}
	result.reset();
	collector.reset();
	ended_with.scan_idle_us = session->scan_idle_us;
	ended_with.late_filter_splits = session->late_filter_splits;
	ended_with.topn_filter_splits = session->topn_filter_splits;
	ended_with.start = start;
	ended_with.spill_bytes = spilled;
	if (memory) {
		ended_with.peak_memory_bytes = usage->peak.load();
		memory->Detach(memory_key, *connection.context);
		memory.reset();
		usage.reset();
	}
	// (the state stays registered with the connection until it goes back to its pool or runs its next sub-plan;
	// the inputs are the caller's)
	session->exchanges.clear();
	session->late_filters.reset();
	outcome = std::move(ended_with);
	ended = true;
}

void SubplanRun::Fail(std::exception &ex) {
	ErrorData error(ex);
	End(FailedOutcome(EnumUtil::ToString(error.Type()), error.RawMessage()));
}

unique_ptr<SubplanRun> StartSubplan(Connection &connection, const string &node_id, const SessionSnapshot &initiator,
                                    const string &plan_bytes, const vector<LogicalType> &output_types,
                                    shared_ptr<TaskSource> source, shared_ptr<SecretSource> secrets,
                                    shared_ptr<ChunkConsumer> consumer, map<idx_t, shared_ptr<ExchangeInput>> exchanges,
                                    bool ordered, bool join_filters, shared_ptr<LateFilterSlot> late_filters,
                                    idx_t stages, optional_ptr<const TopNFilterSpec> topn,
                                    std::function<void()> wake, optional_ptr<const TableFilterSet> scan_filters,
                                    idx_t scan_filters_table_index) {
	auto run = make_uniq<SubplanRun>(connection);
	run->finalized = make_shared_ptr<atomic<bool>>(false);
	auto &session = run->session;
	auto &context = *connection.context;
	auto &start = run->start;
	auto lap = std::chrono::steady_clock::now();
	auto next_lap = [&](idx_t &segment) {
		auto now = std::chrono::steady_clock::now();
		segment = MicrosSince(lap, now);
		lap = now;
	};
	try {
		// Deserializing looks up catalog entries, so it runs inside the transaction that executes the plan; the
		// settings are applied in it too, as SET would be
		connection.BeginTransaction();
		run->in_transaction = true;
		ApplySession(connection, initiator);
		const auto statement_limit = StatementMemoryLimit(*context.db);
		if (!initiator.statement_id.empty()) {
			run->sample_ms = MemorySampleMs(context);
			run->statement_id = initiator.statement_id;
			run->node_id = node_id;
			run->memory_key = StatementMemoryKey(initiator.statement_id, node_id);
			run->memory_limit = statement_limit;
			run->memory = StatementMemory::Get(*context.db);
			run->usage = run->memory->Attach(run->memory_key, context);
		}
		// (the stages of the statement's other scans on this node share the limit too)
		const auto statement_stages = run->memory ? MaxValue(stages, run->memory->Attached(*run->usage)) : stages;
		LimitOperatorMemory(context, StageOperatorMemory(context, statement_limit, statement_stages));
		ConfigureWorkerSession(connection);
		session->node_id = node_id;
		session->source = std::move(source);
		session->secrets = std::move(secrets);
		session->exchanges = std::move(exchanges);
		context.registered_state->Remove(WorkerSessionState::KEY);
		context.registered_state->Insert(WorkerSessionState::KEY, session);
		auto planned = [session]() {
			session->prepared_at = std::chrono::steady_clock::now();
		};
		// (holds no reference to the run: it is called on an execution thread, which the run does not wait for)
		auto finalized = [flag = run->finalized, wake]() {
			flag->store(true);
			if (wake) {
				wake();
			}
		};
		run->collector =
		    make_uniq<ScopedChunkCollector>(connection, std::move(consumer), ordered, planned, std::move(finalized));
		next_lap(start.session_us);

#ifdef SKEIN_TESTING
		ApplySecrets(context, initiator.secrets, initiator.test_expire_secrets);
#else
		// (test_expire_secrets is a test hook: an initiator that sets it does not spoil this node's credentials)
		ApplySecrets(context, initiator.secrets);
#endif
		auto plan = DeserializePlan(context, plan_bytes, join_filters);
		CheckWorkerPlan(*plan, node_id);
		if (plan->types != output_types) {
			throw InvalidInputException("skein: the sub-plan does not produce the types the initiator declared");
		}
		if (scan_filters && scan_filters->HasFilters()) {
			// (an optimization: the plan runs as it was planned when they cannot be added, which AddScanFilters leaves
			// it as. Added to the plan as read, in the transaction that runs it: no round trip of the plan for them)
			try {
				AddScanFilters(*plan, scan_filters_table_index, *scan_filters);
			} catch (std::exception &ex) {
				RethrowIfFatal(ex);
				LogSwallowed(context, "adding the late runtime filters to a stage", ex);
			}
		}
		NameWorkerFiles(*plan, node_id);
		if (late_filters) {
			session->late_filter_scan = SplitScanIdOf(*plan, late_filters->scan_table_index);
			session->late_filters = std::move(late_filters);
		}
		if (topn) {
			run->topn_bound = AddTopNFilter(*plan, *topn);
		}
		next_lap(start.plan_us);

		if (join_filters) {
			AddJoinFilters(context, *plan);
		}
		next_lap(start.join_filter_us);

		const auto submitted = lap;
		run->result = connection.Submit(make_uniq<LogicalPlanStatement>(std::move(plan)));
		const auto now = std::chrono::steady_clock::now();
		const auto prepared = session->prepared_at;
		if (prepared >= submitted && prepared <= now) {
			start.physical_us = MicrosSince(submitted, prepared);
			start.exec_us = MicrosSince(prepared, now);
		} else {
			start.physical_us = MicrosSince(submitted, now);
		}
	} catch (std::exception &ex) {
		run->Fail(ex);
	}
	return run;
}

//===--------------------------------------------------------------------===//
// ConnectionPool
//===--------------------------------------------------------------------===//
ConnectionPool::ConnectionPool(DatabaseInstance &db, idx_t capacity_p)
    : database(db.shared_from_this()), capacity(capacity_p) {
}

ConnectionPool::~ConnectionPool() {
	for (auto &connection : idle) {
		Discard(std::move(connection));
	}
}

shared_ptr<ConnectionPool> ConnectionPool::Get(DatabaseInstance &db) {
	const auto capacity = UBigIntSetting(db, "skein_connection_pool_size", DEFAULT_CONNECTION_POOL_SIZE);
	auto pool = db.GetObjectCache().GetOrCreate<ConnectionPool>(ObjectType(), db, capacity);
	if (!pool) {
		throw InternalException("skein: the object cache holds something else under \"%s\"", ObjectType());
	}
	vector<unique_ptr<Connection>> surplus;
	{
		lock_guard<mutex> guard(pool->lock);
		pool->capacity = capacity;
		while (pool->idle.size() > capacity) {
			surplus.push_back(std::move(pool->idle.back()));
			pool->idle.pop_back();
		}
	}
	for (auto &connection : surplus) {
		Discard(std::move(connection));
	}
	return pool;
}

unique_ptr<Connection> ConnectionPool::Take() {
	unique_ptr<Connection> connection;
	{
		lock_guard<mutex> guard(lock);
		if (!idle.empty()) {
			connection = std::move(idle.back());
			idle.pop_back();
		}
	}
	if (connection) {
		auto &context = *connection->context;
		ConnectionManager::Get(*context.db).AddConnection(context);
		context.ClearInterrupt();
		return connection;
	}
	auto db = database.lock();
	if (!db) {
		throw IOException("skein: the database is closing");
	}
	return make_uniq<Connection>(*db);
}

void ConnectionPool::Give(unique_ptr<Connection> connection) {
	if (!connection || !connection->context) {
		return;
	}
	auto &context = *connection->context;
	bool reusable = false;
	try {
		// (a connection whose transaction did not end is not handed out again)
		if (!context.transaction.HasActiveTransaction()) {
			context.registered_state->Remove(WorkerSessionState::KEY);
			ResetSessionValues(context);
			context.ClearInterrupt();
			reusable = true;
		}
	} catch (std::exception &ex) {
		// (closed instead)
		LogSwallowed(context, "resetting a connection for the pool", ex);
	}
	if (!reusable) {
		connection.reset();
		return;
	}
	// Off the database's connection list while it is kept: the database counts it as open no more
	ConnectionManager::Get(*context.db).RemoveConnection(context);
	{
		lock_guard<mutex> guard(lock);
		if (!closed && idle.size() < capacity) {
			idle.push_back(std::move(connection));
			return;
		}
	}
	Discard(std::move(connection));
}

void ConnectionPool::ConnectionClosed(idx_t remaining) {
	if (remaining > 1) {
		return;
	}
	vector<unique_ptr<Connection>> dropped;
	{
		lock_guard<mutex> guard(lock);
		closed = true;
		dropped.swap(idle);
	}
	// (the connection that closes still holds the database: it is not closed here)
	for (auto &connection : dropped) {
		Discard(std::move(connection));
	}
}

void ConnectionPool::ConnectionOpened() {
	lock_guard<mutex> guard(lock);
	closed = false;
}

void ConnectionPool::Discard(unique_ptr<Connection> connection) {
	if (!connection) {
		return;
	}
	// ~Connection would take it off the connection list, which it is not on, and the list may be locked
	auto context = std::move(connection->context);
	connection.reset();
	context.reset();
}

namespace {

class ConnectionPoolCallback : public ExtensionCallback {
public:
	void OnConnectionOpened(ClientContext &context) override {
		auto pool = context.db->GetObjectCache().Get<ConnectionPool>(ConnectionPool::ObjectType());
		if (pool) {
			pool->ConnectionOpened();
		}
	}
	void OnConnectionClosed(ClientContext &context) override {
		auto pool = context.db->GetObjectCache().Get<ConnectionPool>(ConnectionPool::ObjectType());
		if (pool) {
			pool->ConnectionClosed(ConnectionManager::Get(*context.db).GetConnectionCount());
		}
	}
};

} // namespace

void RegisterConnectionPoolCallback(DBConfig &config) {
	ExtensionCallback::Register(config, make_shared_ptr<ConnectionPoolCallback>());
}

SubplanPoll PollSubplan(SubplanRun &run, SubplanOutcome &outcome) {
	if (!run.ended) {
		try {
			run.SampleMemory();
			auto &result = *run.result;
			auto &context = *run.connection.context;
			auto state = result.Poll();
			if (state == QueryResultState::FINISHED) {
				// (every task has run: this ends the query)
				result.ExecuteTask();
			} else if (state != QueryResultState::EXECUTION_ERROR) {
				if (context.IsInterrupted()) {
					// Tasks that wait never see the interrupt, and polling does not look for it: this step fails
					// the query with it before it runs anything
					result.ExecuteTask();
					return SubplanPoll::PROGRESSED;
				}
				if (HasBackgroundThreads(context)) {
					// (once its sink has all its rows nothing is left to wake the caller for: the query ends any
					// moment, and the poll that finds it is short)
					return run.finalized->load() ? SubplanPoll::IDLE : SubplanPoll::RUNNING;
				}
#ifdef SKEIN_TESTING
				tasks_run_by_drivers++;
#endif
				state = result.ExecuteTask();
				if (!IsTerminal(state)) {
					// (what unblocks one of its tasks puts it back in the scheduler's queue, which only a poll
					// looks at)
					return state == QueryResultState::NOT_READY ? SubplanPoll::PROGRESSED : SubplanPoll::IDLE;
				}
			}
			if (result.HasError()) {
				run.End(FailedOutcome(EnumUtil::ToString(result.GetErrorType()), result.GetErrorObject().RawMessage()));
			} else {
				run.End(SubplanOutcome());
			}
		} catch (std::exception &ex) {
			run.Fail(ex);
		}
	}
	outcome = run.outcome;
	return SubplanPoll::ENDED;
}

#ifdef SKEIN_TESTING
SubplanOutcome RunSubplan(Connection &connection, const string &node_id, const SessionSnapshot &initiator,
                          const string &plan_bytes, const vector<LogicalType> &output_types,
                          shared_ptr<TaskSource> source, shared_ptr<SecretSource> secrets,
                          shared_ptr<ChunkConsumer> consumer, map<idx_t, shared_ptr<ExchangeInput>> exchanges,
                          bool ordered, bool join_filters) {
	static constexpr std::chrono::microseconds SHORTEST_PAUSE {50};
	static constexpr std::chrono::microseconds LONGEST_PAUSE {1000};
	auto run = StartSubplan(connection, node_id, initiator, plan_bytes, output_types, std::move(source),
	                        std::move(secrets), std::move(consumer), std::move(exchanges), ordered, join_filters);
	auto pause = SHORTEST_PAUSE;
	SubplanOutcome outcome;
	while (true) {
		auto poll = PollSubplan(*run, outcome);
		if (poll == SubplanPoll::ENDED) {
			return outcome;
		}
		if (poll == SubplanPoll::PROGRESSED) {
			pause = SHORTEST_PAUSE;
			continue;
		}
		std::this_thread::sleep_for(pause);
		pause = MinValue(pause * 2, LONGEST_PAUSE);
	}
}
#endif

} // namespace skein
