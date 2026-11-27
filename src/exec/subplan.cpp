#include "skein/exec/subplan.hpp"

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/enums/query_result_state.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/query_result.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/optimizer/join_filter_pushdown_optimizer.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/execution/operator/join/join_filter_pushdown.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/parser/statement/logical_plan_statement.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"

#include "skein/planner/cutter.hpp"
#include "skein/planner/plan_codec.hpp"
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
	Value value;
	if (!context.TryGetCurrentSetting(name, value) || value.IsNull() || value.ToString().empty()) {
		return optional_idx();
	}
	return DBConfig::ParseMemoryLimit(value.ToString());
}

//! What the operators of the sub-query (hash tables, sorts) may hold in memory before they spill: the lower of
//! what the initiator's session asks for (skein_worker_memory_limit, applied with its settings) and what this
//! node grants a sub-query (skein_max_subquery_memory). DuckDB keeps this limit per connection.
void LimitOperatorMemory(Connection &connection) {
	auto &context = *connection.context;
	auto asked = MemorySetting(context, "skein_worker_memory_limit");
	auto granted = MemorySetting(context, "skein_max_subquery_memory");
	string statement = "RESET SESSION operator_memory_limit";
	if (asked.IsValid() || granted.IsValid()) {
		auto bytes = MinValue<idx_t>(asked.IsValid() ? asked.GetIndex() : granted.GetIndex(),
		                             granted.IsValid() ? granted.GetIndex() : asked.GetIndex());
		statement = "SET SESSION operator_memory_limit = '" + to_string(bytes) + "B'";
	}
	auto result = connection.Query(statement);
	if (result->HasError()) {
		if (result->GetErrorType() == ExceptionType::INTERRUPT) {
			// (the sub-query was stopped, which is not a failure of the statement)
			result->ThrowError();
		}
		throw InvalidInputException("skein: cannot limit the memory of the sub-query: %s",
		                            result->GetErrorObject().RawMessage());
	}
}

atomic<idx_t> tasks_run_by_drivers {0};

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

//! Whether the scheduler has threads of its own: its count includes those it expects callers to bring
bool HasBackgroundThreads(ClientContext &context) {
	auto external = Settings::Get<ExternalThreadsSetting>(DBConfig::GetConfig(context));
	return TaskScheduler::GetScheduler(context).NumberOfThreads() > external;
}

//! Waits for a submitted query to end, which the handle then reports. The scheduler's threads run its tasks; the
//! calling thread only runs them while the scheduler has no thread of its own, where nobody else would.
void AwaitQuery(ClientContext &context, QueryResult &result) {
	static constexpr std::chrono::microseconds SHORTEST_PAUSE {50};
	static constexpr std::chrono::microseconds LONGEST_PAUSE {1000};
	auto pause = SHORTEST_PAUSE;
	while (true) {
		auto state = result.Poll();
		if (state == QueryResultState::EXECUTION_ERROR) {
			return;
		}
		if (state == QueryResultState::FINISHED) {
			// (every task has run: this ends the query)
			result.ExecuteTask();
			return;
		}
		if (context.IsInterrupted()) {
			// Tasks that wait never see the interrupt, and polling does not look for it: this step fails the
			// query with it before it runs anything
			result.ExecuteTask();
			continue;
		}
		if (!HasBackgroundThreads(context)) {
			tasks_run_by_drivers++;
			state = result.ExecuteTask();
			if (IsTerminal(state)) {
				return;
			}
			if (state == QueryResultState::NOT_READY) {
				continue;
			}
		}
		auto begin = std::chrono::steady_clock::now();
		result.WaitForTask();
		// DuckDB does not wait while tasks of the query are queued for a thread, which they are whenever every
		// thread of the scheduler is busy: the pause keeps this thread from spinning until one is free
		if (std::chrono::steady_clock::now() - begin >= pause) {
			pause = SHORTEST_PAUSE;
			continue;
		}
		std::this_thread::sleep_for(pause);
		pause = MinValue(pause * 2, LONGEST_PAUSE);
	}
}

} // namespace

idx_t TasksRunByDrivers() {
	return tasks_run_by_drivers;
}

idx_t AddJoinFilters(ClientContext &context, LogicalOperator &plan) {
	auto binder = Binder::CreateBinder(context);
	Optimizer optimizer(*binder, context);
	JoinFilterPushdownOptimizer pushdown(optimizer);
	pushdown.VisitOperator(plan);
	return FilteredColumns(plan);
}

SubplanOutcome RunSubplan(Connection &connection, const string &node_id, const SessionSnapshot &initiator,
                          const string &plan_bytes, const vector<LogicalType> &output_types,
                          shared_ptr<TaskSource> source, shared_ptr<SecretSource> secrets,
                          shared_ptr<ChunkConsumer> consumer, map<idx_t, shared_ptr<ExchangeInput>> exchanges,
                          bool ordered, bool join_filters) {
	auto session = make_shared_ptr<WorkerSessionState>();
	auto finish = [&](SubplanOutcome outcome) {
		outcome.scan_idle_us = session->scan_idle_us;
		// (the state stays registered with the connection until its next sub-plan; the inputs are the caller's)
		session->exchanges.clear();
		return outcome;
	};
	try {
		ApplySession(connection, initiator);
		LimitOperatorMemory(connection);
		ConfigureWorkerSession(connection);
		session->node_id = node_id;
		session->source = std::move(source);
		session->secrets = std::move(secrets);
		session->exchanges = std::move(exchanges);
		connection.context->registered_state->Insert(WorkerSessionState::KEY, session);

		ScopedChunkCollector collector(connection, std::move(consumer), ordered);
		// Deserializing looks up catalog entries, so it runs inside the transaction that executes the plan.
		connection.BeginTransaction();
		unique_ptr<QueryResult> result;
		try {
			ApplySecrets(*connection.context, initiator.secrets, initiator.test_expire_secrets);
			auto plan = DeserializePlan(*connection.context, plan_bytes, join_filters);
			CheckWorkerPlan(*plan, node_id);
			if (plan->types != output_types) {
				throw InvalidInputException("skein: the sub-plan does not produce the types the initiator declared");
			}
			NameWorkerFiles(*plan, node_id);
			if (join_filters) {
				AddJoinFilters(*connection.context, *plan);
			}
			result = connection.Submit(make_uniq<LogicalPlanStatement>(std::move(plan)));
			AwaitQuery(*connection.context, *result);
		} catch (...) {
			connection.Rollback();
			throw;
		}
		if (result->HasError()) {
			auto outcome =
			    FailedOutcome(EnumUtil::ToString(result->GetErrorType()), result->GetErrorObject().RawMessage());
			connection.Rollback();
			return finish(std::move(outcome));
		}
		connection.Commit();
		return finish(SubplanOutcome());
	} catch (std::exception &ex) {
		ErrorData error(ex);
		return finish(FailedOutcome(EnumUtil::ToString(error.Type()), error.RawMessage()));
	}
}

} // namespace skein
