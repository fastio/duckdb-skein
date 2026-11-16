#include "skein/exec/subplan.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/statement/logical_plan_statement.hpp"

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

SubplanOutcome RunSubplan(Connection &connection, const string &node_id, const SessionSnapshot &initiator,
                          const string &plan_bytes,
                          const vector<LogicalType> &output_types, shared_ptr<TaskSource> source,
                          shared_ptr<SecretSource> secrets, shared_ptr<ChunkConsumer> consumer) {
	auto session = make_shared_ptr<WorkerSessionState>();
	auto finish = [&](SubplanOutcome outcome) {
		outcome.scan_idle_us = session->scan_idle_us;
		return outcome;
	};
	try {
		ApplySession(connection, initiator);
		ConfigureWorkerSession(connection);
		session->node_id = node_id;
		session->source = std::move(source);
		session->secrets = std::move(secrets);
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
