#include "skein/exec/subplan.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/statement/logical_plan_statement.hpp"

#include "skein/planner/cutter.hpp"
#include "skein/planner/plan_codec.hpp"
#include "skein/split/split_scan.hpp"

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
		throw InvalidInputException("skein: cannot limit the memory of the sub-query: %s",
		                            result->GetErrorObject().RawMessage());
	}
}

} // namespace

SubplanOutcome RunSubplan(Connection &connection, const string &node_id, const SessionSnapshot &initiator,
                          const string &plan_bytes,
                          const vector<LogicalType> &output_types, shared_ptr<TaskSource> source,
                          shared_ptr<SecretSource> secrets, shared_ptr<ChunkConsumer> consumer,
                          shared_ptr<ExchangeInput> exchange) {
	auto session = make_shared_ptr<WorkerSessionState>();
	auto finish = [&](SubplanOutcome outcome) {
		outcome.scan_idle_us = session->scan_idle_us;
		// (the state stays registered with the connection until its next sub-plan; the input is the caller's)
		session->exchange.reset();
		return outcome;
	};
	try {
		ApplySession(connection, initiator);
		LimitOperatorMemory(connection);
		ConfigureWorkerSession(connection);
		session->node_id = node_id;
		session->source = std::move(source);
		session->secrets = std::move(secrets);
		session->exchange = std::move(exchange);
		connection.context->registered_state->Insert(WorkerSessionState::KEY, session);

		ScopedChunkCollector collector(connection, std::move(consumer));
		// Deserializing looks up catalog entries, so it runs inside the transaction that executes the plan.
		connection.BeginTransaction();
		unique_ptr<QueryResult> result;
		try {
			ApplySecrets(*connection.context, initiator.secrets, initiator.test_expire_secrets);
			auto plan = DeserializePlan(*connection.context, plan_bytes);
			if (plan->types != output_types) {
				throw InvalidInputException("skein: the sub-plan does not produce the types the initiator declared");
			}
			NameWorkerFiles(*plan, node_id);
			result = connection.Query(make_uniq<LogicalPlanStatement>(std::move(plan)));
		} catch (...) {
			connection.Rollback();
			throw;
		}
		if (result->HasError()) {
			auto outcome = FailedOutcome(EnumUtil::ToString(result->GetErrorType()),
			                             result->GetErrorObject().RawMessage());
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
