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

#include "skein/exec/late_filter.hpp"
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

SubplanRun::SubplanRun(Connection &connection_p)
    : connection(connection_p), session(make_shared_ptr<WorkerSessionState>()) {
}

void SubplanRun::End(SubplanOutcome ended_with) {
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
	// (the state stays registered with the connection until its next sub-plan; the inputs are the caller's)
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
                                    bool ordered, bool join_filters, shared_ptr<LateFilterSlot> late_filters) {
	auto run = make_uniq<SubplanRun>(connection);
	auto &session = run->session;
	try {
		ApplySession(connection, initiator);
		LimitOperatorMemory(connection);
		ConfigureWorkerSession(connection);
		session->node_id = node_id;
		session->source = std::move(source);
		session->secrets = std::move(secrets);
		session->exchanges = std::move(exchanges);
		connection.context->registered_state->Insert(WorkerSessionState::KEY, session);

		run->collector = make_uniq<ScopedChunkCollector>(connection, std::move(consumer), ordered);
		// Deserializing looks up catalog entries, so it runs inside the transaction that executes the plan.
		connection.BeginTransaction();
		run->in_transaction = true;
		ApplySecrets(*connection.context, initiator.secrets, initiator.test_expire_secrets);
		auto plan = DeserializePlan(*connection.context, plan_bytes, join_filters);
		CheckWorkerPlan(*plan, node_id);
		if (plan->types != output_types) {
			throw InvalidInputException("skein: the sub-plan does not produce the types the initiator declared");
		}
		NameWorkerFiles(*plan, node_id);
		if (late_filters) {
			session->late_filter_scan = SplitScanIdOf(*plan, late_filters->scan_table_index);
			session->late_filters = std::move(late_filters);
		}
		if (join_filters) {
			AddJoinFilters(*connection.context, *plan);
		}
		run->result = connection.Submit(make_uniq<LogicalPlanStatement>(std::move(plan)));
	} catch (std::exception &ex) {
		run->Fail(ex);
	}
	return run;
}

SubplanPoll PollSubplan(SubplanRun &run, SubplanOutcome &outcome) {
	if (!run.ended) {
		try {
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
					return SubplanPoll::RUNNING;
				}
				tasks_run_by_drivers++;
				state = result.ExecuteTask();
				if (!IsTerminal(state)) {
					return state == QueryResultState::NOT_READY ? SubplanPoll::PROGRESSED : SubplanPoll::RUNNING;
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

} // namespace skein
