// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/exec/running_statements.hpp"

#include "skein/exec/query_history.hpp"
#include "skein/exec/remote_exec.hpp"
#include "skein/exec/statement_admission.hpp"

#include "duckdb/common/mutex.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"

#include <chrono>

namespace skein {

using namespace duckdb;

namespace {

struct Entry {
	RunningStatement statement;
	std::chrono::steady_clock::time_point since;
	weak_ptr<ClientContext> context;
	//! The order they came in
	uint64_t sequence = 0;
};

struct RunningState {
	mutex lock;
	unordered_map<string, Entry> statements;
	uint64_t next_sequence = 0;
};

//! Never destroyed: a scan may report its end while the process exits
RunningState &Running() {
	static auto state = new RunningState();
	return *state;
}

} // namespace

void RunningStatements::Seen(const string &id, ClientContext &context, bool queued) {
	auto &state = Running();
	// (outside the lock of the statements: the text is the context's)
	auto query = context.GetCurrentQuery();
	StringUtil::Trim(query);
	lock_guard<mutex> guard(state.lock);
	auto found = state.statements.find(id);
	if (found != state.statements.end()) {
		// a statement that has a place keeps it: only its first scan can wait for one
		found->second.statement.queued = found->second.statement.queued && queued;
		return;
	}
	Entry entry;
	entry.statement.id = id;
	entry.statement.connection_id = context.GetConnectionId();
	entry.statement.query = std::move(query);
	entry.statement.started = Timestamp::GetCurrentTimestamp();
	entry.statement.queued = queued;
	entry.since = std::chrono::steady_clock::now();
	entry.context = context.shared_from_this();
	entry.sequence = state.next_sequence++;
	state.statements.emplace(id, std::move(entry));
}

void RunningStatements::ScanStarted(const string &id) {
	auto &state = Running();
	lock_guard<mutex> guard(state.lock);
	auto found = state.statements.find(id);
	if (found != state.statements.end()) {
		found->second.statement.queued = false;
		found->second.statement.scans++;
		found->second.statement.scans_running++;
	}
}

void RunningStatements::ScanEnded(const string &id) {
	auto &state = Running();
	lock_guard<mutex> guard(state.lock);
	auto found = state.statements.find(id);
	if (found != state.statements.end() && found->second.statement.scans_running > 0) {
		found->second.statement.scans_running--;
	}
}

void RunningStatements::Read(const string &id, idx_t rows, idx_t bytes) {
	auto &state = Running();
	lock_guard<mutex> guard(state.lock);
	auto found = state.statements.find(id);
	if (found != state.statements.end()) {
		found->second.statement.read_rows += rows;
		found->second.statement.read_bytes += bytes;
	}
}

void RunningStatements::Ended(const string &id) {
	auto &state = Running();
	lock_guard<mutex> guard(state.lock);
	state.statements.erase(id);
}

vector<RunningStatement> RunningStatements::List() {
	auto &state = Running();
	vector<std::pair<uint64_t, RunningStatement>> ordered;
	{
		lock_guard<mutex> guard(state.lock);
		const auto now = std::chrono::steady_clock::now();
		for (auto &entry : state.statements) {
			auto statement = entry.second.statement;
			statement.elapsed_us =
			    std::chrono::duration_cast<std::chrono::microseconds>(now - entry.second.since).count();
			ordered.emplace_back(entry.second.sequence, std::move(statement));
		}
	}
	std::sort(ordered.begin(), ordered.end(),
	          [](const std::pair<uint64_t, RunningStatement> &a, const std::pair<uint64_t, RunningStatement> &b) {
		          return a.first < b.first;
	          });
	vector<RunningStatement> result;
	for (auto &entry : ordered) {
		result.push_back(std::move(entry.second));
	}
	return result;
}

bool RunningStatements::Cancel(const string &id) {
	auto &state = Running();
	// Under the lock: the statement is still the one its context runs. It leaves this list before its context
	// goes on to the next statement, and that waits for the lock.
	lock_guard<mutex> guard(state.lock);
	auto found = state.statements.find(id);
	if (found == state.statements.end()) {
		return false;
	}
	auto context = found->second.context.lock();
	if (!context) {
		return false;
	}
	context->Interrupt();
	return true;
}

namespace {

//===--------------------------------------------------------------------===//
// skein_running_statements()
//===--------------------------------------------------------------------===//
struct RunningStatementsState : public GlobalTableFunctionState {
	vector<RunningStatement> statements;
	idx_t next = 0;
};

unique_ptr<FunctionData> RunningStatementsBind(ClientContext &, TableFunctionBindInput &, vector<LogicalType> &types,
                                               vector<Identifier> &names) {
	const child_list_t<LogicalType> columns {
	    {"statement_id", LogicalType::VARCHAR}, {"connection_id", LogicalType::UBIGINT},
	    {"started", LogicalType::TIMESTAMP_TZ}, {"elapsed_us", LogicalType::BIGINT},
	    {"state", LogicalType::VARCHAR},        {"query", LogicalType::VARCHAR},
	    {"scans", LogicalType::BIGINT},         {"scans_running", LogicalType::BIGINT},
	    {"read_rows", LogicalType::BIGINT},     {"read_bytes", LogicalType::BIGINT}};
	for (auto &column : columns) {
		names.emplace_back(column.first);
		types.push_back(column.second);
	}
	return make_uniq<TableFunctionData>();
}

unique_ptr<GlobalTableFunctionState> RunningStatementsInit(ClientContext &, TableFunctionInitInput &) {
	auto state = make_uniq<RunningStatementsState>();
	state->statements = RunningStatements::List();
	return std::move(state);
}

void RunningStatementsFunction(ClientContext &, TableFunctionInput &data, DataChunk &output) {
	auto &state = data.global_state->Cast<RunningStatementsState>();
	auto number = [](idx_t value) {
		return Value::BIGINT(NumericCast<int64_t>(value));
	};
	idx_t count = 0;
	for (; state.next < state.statements.size() && count < STANDARD_VECTOR_SIZE; state.next++, count++) {
		auto &statement = state.statements[state.next];
		output.SetValue(0, count, Value(statement.id));
		output.SetValue(1, count, Value::UBIGINT(statement.connection_id));
		output.SetValue(2, count, Value::TIMESTAMPTZ(timestamp_tz_t(statement.started)));
		output.SetValue(3, count, Value::BIGINT(statement.elapsed_us));
		output.SetValue(4, count, Value(statement.queued ? "queued" : "running"));
		output.SetValue(5, count, Value(statement.query));
		output.SetValue(6, count, number(statement.scans));
		output.SetValue(7, count, number(statement.scans_running));
		output.SetValue(8, count, number(statement.read_rows));
		output.SetValue(9, count, number(statement.read_bytes));
	}
	output.SetChildCardinality(count);
}

//===--------------------------------------------------------------------===//
// skein_cancel_statement(id)
//===--------------------------------------------------------------------===//
void CancelStatementFunction(DataChunk &args, ExpressionState &, Vector &result) {
	// (it acts: once per row, whatever the vectors are)
	result.SetVectorType(VectorType::FLAT_VECTOR);
	for (idx_t row = 0; row < args.size(); row++) {
		auto id = args.GetValue(0, row);
		if (id.IsNull()) {
			result.SetValue(row, Value(LogicalType::BOOLEAN));
		} else {
			result.SetValue(row, Value::BOOLEAN(RunningStatements::Cancel(id.ToString())));
		}
	}
}

//===--------------------------------------------------------------------===//
// skein_metrics()
//===--------------------------------------------------------------------===//
struct Metric {
	string name;
	bool counter;
	int64_t value;
	string description;
};

struct MetricsState : public GlobalTableFunctionState {
	vector<Metric> metrics;
	idx_t next = 0;
};

//! The counters of ServerCounters::Snapshot that are states and not sums
bool IsGauge(const string &name) {
	static const char *const GAUGES[] = {"running",
	                                     "queued",
	                                     "max_cancel_us",
	                                     "max_task_wait_us",
	                                     "exchange_open",
	                                     "stage_threads_peak",
	                                     "stage_driver_threads",
	                                     "stages_running",
	                                     "statements_running",
	                                     "statements_queued"};
	for (auto gauge : GAUGES) {
		if (name == gauge) {
			return true;
		}
	}
	return false;
}

unique_ptr<FunctionData> MetricsBind(ClientContext &, TableFunctionBindInput &, vector<LogicalType> &types,
                                     vector<Identifier> &names) {
	const child_list_t<LogicalType> columns {{"name", LogicalType::VARCHAR},
	                                         {"kind", LogicalType::VARCHAR},
	                                         {"value", LogicalType::BIGINT},
	                                         {"description", LogicalType::VARCHAR}};
	for (auto &column : columns) {
		names.emplace_back(column.first);
		types.push_back(column.second);
	}
	return make_uniq<TableFunctionData>();
}

unique_ptr<GlobalTableFunctionState> MetricsInit(ClientContext &context, TableFunctionInitInput &) {
	auto state = make_uniq<MetricsState>();
	auto &metrics = state->metrics;
	auto &db = DatabaseInstance::GetDatabase(context);
	auto gauge = [&](const string &name, idx_t value, const string &description) {
		metrics.push_back(Metric {name, false, NumericCast<int64_t>(value), description});
	};
	auto counter = [&](const string &name, idx_t value, const string &description) {
		metrics.push_back(Metric {name, true, NumericCast<int64_t>(value), description});
	};

	// What this node does for the statements it was sent: of the process, since it started
	idx_t queued = 0;
	int64_t longest_us = 0;
	auto running = RunningStatements::List();
	for (auto &statement : running) {
		queued += statement.queued ? 1 : 0;
		longest_us = MaxValue(longest_us, statement.elapsed_us);
	}
	gauge("skein_initiator_statements_running", running.size() - queued,
	      "Distributed statements of this process that run now (skein_running_statements())");
	gauge("skein_initiator_statements_queued", queued,
	      "Distributed statements of this process that wait for a place (skein_max_statements)");
	gauge("skein_initiator_statement_longest_us", NumericCast<idx_t>(longest_us),
	      "How long the oldest of those statements has been there, in microseconds");
	auto totals = QueryTotals();
	counter("skein_initiator_statements_total", totals.statements,
	        "Distributed statements of this process that ended (skein_query_history() keeps the last of them)");
	counter("skein_initiator_statements_failed_total", totals.failed, "Of those, the ones that ended with an error");
	counter("skein_initiator_statement_elapsed_us_total", totals.elapsed_us, "Their time, in microseconds");
	counter("skein_initiator_read_rows_total", totals.read_rows, "Rows their workers read, before deletes and filters");
	counter("skein_initiator_read_bytes_total", totals.read_bytes, "Bytes of the splits their workers read");
	counter("skein_initiator_returned_rows_total", totals.returned_rows, "Rows their workers returned to this node");
	counter("skein_initiator_returned_bytes_total", totals.returned_bytes,
	        "Bytes of the rows their workers returned to this node");
	counter("skein_initiator_spill_bytes_total", totals.spill_bytes,
	        "Bytes their stages wrote to temp_directory on the nodes");

	// What this node does for other nodes, when it listens (skein_port): the counters of skein_cluster_status()
	auto server = SkeinServer::Get(db);
	gauge("skein_node_listening", server ? 1 : 0, "1 when this process serves sub-queries (skein_port is set)");
	if (server) {
		for (auto &entry : server->Counters()) {
			const bool is_gauge = IsGauge(entry.first);
			metrics.push_back(Metric {"skein_node_" + entry.first + (is_gauge ? "" : "_total"), !is_gauge, entry.second,
			                          "skein_cluster_status()." + entry.first + " of this node"});
		}
	}
	return std::move(state);
}

void MetricsFunction(ClientContext &, TableFunctionInput &data, DataChunk &output) {
	auto &state = data.global_state->Cast<MetricsState>();
	idx_t count = 0;
	for (; state.next < state.metrics.size() && count < STANDARD_VECTOR_SIZE; state.next++, count++) {
		auto &metric = state.metrics[state.next];
		output.SetValue(0, count, Value(metric.name));
		output.SetValue(1, count, Value(metric.counter ? "counter" : "gauge"));
		output.SetValue(2, count, Value::BIGINT(metric.value));
		output.SetValue(3, count, Value(metric.description));
	}
	output.SetChildCardinality(count);
}

} // namespace

TableFunction GetRunningStatementsFunction() {
	return TableFunction("skein_running_statements", {}, RunningStatementsFunction, RunningStatementsBind,
	                     RunningStatementsInit);
}

ScalarFunction GetCancelStatementFunction() {
	ScalarFunction function("skein_cancel_statement", {LogicalType::VARCHAR}, LogicalType::BOOLEAN,
	                        CancelStatementFunction);
	function.SetStability(FunctionStability::VOLATILE);
	function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	return function;
}

TableFunction GetMetricsFunction() {
	return TableFunction("skein_metrics", {}, MetricsFunction, MetricsBind, MetricsInit);
}

} // namespace skein
