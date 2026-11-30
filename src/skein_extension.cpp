// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#define DUCKDB_EXTENSION_MAIN

#include "skein_extension.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/vector_operations/unary_executor.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "skein/planner/session.hpp"
#include "skein/contracts/contracts.hpp"
#include "skein/exec/bloom.hpp"
#include "skein/exec/scheduler.hpp"
#include "skein/dev/plan_roundtrip.hpp"
#include "skein/exec/coordinator.hpp"
#include "skein/exec/exchange.hpp"
#include "skein/exec/gather.hpp"
#include "skein/exec/query_history.hpp"
#include "skein/exec/remote_exec.hpp"
#include "skein/exec/remote_worker.hpp"
#include "skein/exec/statement_admission.hpp"
#include "skein/exec/statement_memory.hpp"
#include "skein/exec/subplan.hpp"
#include "skein/membership/nodes.hpp"
#include "skein/iceberg/iceberg_cluster.hpp"
#include "skein/iceberg/backend.hpp"
#include "skein/iceberg/row_groups.hpp"
#include "skein/planner/planner.hpp"
#include "skein/rpc/cluster_status.hpp"
#include "skein/rpc/protocol.hpp"
#include "skein/planner/cutter.hpp"
#include "skein/rpc/rpc_auth.hpp"
#include "skein/settings.hpp"
#include "skein/split/split_scan.hpp"

#ifdef SKEIN_TESTING
#include "skein/contracts/selftest.hpp"
#include "skein/rpc/transport_selftest.hpp"
#endif

namespace duckdb {

//! The result of a function that looks at no rows: `text`, as a constant
static void SetConstantString(Vector &result, const string &text) {
	result.SetVectorType(VectorType::CONSTANT_VECTOR);
	ConstantVector::GetData<string_t>(result)[0] = StringVector::AddString(result, text);
}

static void SkeinVersionFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	SetConstantString(result, skein::SKEIN_VERSION);
}

#ifdef SKEIN_TESTING
static void SkeinContractsSelftestFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	SetConstantString(result, skein::RunContractsSelftest());
}

static void SkeinSchedulerSelftestFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	SetConstantString(result, skein::RunSchedulerSelftest());
}

static void SkeinExchangeSelftestFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	SetConstantString(result, skein::RunExchangeSelftest(state.GetContext()));
}

static void SkeinMulticastSelftestFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	SetConstantString(result, skein::RunMulticastSelftest(state.GetContext(), args.data[0].GetValue(0).ToString()));
}

static void SkeinTransportSelftestFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	SetConstantString(result, skein::RunTransportSelftest(state.GetContext()));
}
#endif

#ifdef SKEIN_TESTING
//! Testing: takes (true) or gives back (false) a place of skein_max_statements under a name, as a statement that
//! runs would; whether the name holds a place afterwards
static void SkeinTestStatementPlaceFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &db = *state.GetContext().db;
	auto admission = skein::StatementAdmission::Get(db);
	auto name = "test-" + args.data[0].GetValue(0).ToString();
	bool holds = false;
	if (BooleanValue::Get(args.data[1].GetValue(0))) {
		holds = admission->TryEnter(name, skein::UBigIntSetting(db, "skein_max_statements",
		                                                        skein::DEFAULT_MAX_STATEMENTS));
	}
	if (!holds) {
		// (one that got no place does not wait in line either)
		admission->Leave(name);
	}
	result.SetVectorType(VectorType::CONSTANT_VECTOR);
	ConstantVector::GetData<bool>(result)[0] = holds;
}
#endif

static void SkeinParquetRowGroupsFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &context = state.GetContext();
	for (idx_t row = 0; row < args.size(); row++) {
		auto path = args.data[0].GetValue(row);
		if (path.IsNull()) {
			result.SetValue(row, Value(result.GetType()));
			continue;
		}
		vector<Value> rows;
		for (auto count : skein::ParquetRowGroupRows(context, OpenFileInfo(StringValue::Get(path)))) {
			rows.push_back(Value::UBIGINT(count));
		}
		result.SetValue(row, Value::LIST(LogicalType::UBIGINT, std::move(rows)));
	}
}

static void SkeinIcebergLinkProbeFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	SetConstantString(result, skein::IcebergBackend::Get().Describe());
}

static bool IsLoopbackAddress(const string &address) {
	auto host = StringUtil::Lower(address);
	return host == "localhost" || host == "::1" || host == "[::1]" || StringUtil::StartsWith(host, "127.");
}

static void SetClusterSecret(ClientContext &, SetScope, Value &parameter) {
	skein::ClusterSecret::Set(parameter.IsNull() ? string() : parameter.ToString());
}

//! A node that serves sub-queries runs them on all of `threads`: external_threads goes to 0 unless it was set.
//! DuckDB's default of 1 leaves one of `threads` to the client thread, which works on the tasks of its own query
//! while it waits for them. The threads that drive the sub-queries of a node (StageDriver, the rpc pool) do not:
//! they poll their plans and go on to others (PollSubplan), so with the default one core of the node would stay idle
//! under every sub-query. Said in the description of skein_port; SET external_threads, before or after, wins.
static void GiveSchedulerEveryThread(DatabaseInstance &db) {
	auto &config = DBConfig::GetConfig(db);
	if (!config.user_settings.IsSet(ExternalThreadsSetting::SettingIndex)) {
		config.SetOption(&db, *DBConfig::GetOptionByName(ExternalThreadsSetting::Name), Value::UBIGINT(0));
	}
}

//! SET skein_port starts this node's listener: from then on it serves sub-queries to initiators.
static void SetSkeinPort(ClientContext &context, SetScope, Value &parameter) {
	if (parameter.IsNull()) {
		return;
	}
	auto port = IntegerValue::Get(parameter);
	if (port < 0 || port > 65535) {
		throw InvalidInputException("skein_port must be between 0 and 65535");
	}
	auto &db = DatabaseInstance::GetDatabase(context);
	auto &cache = db.GetObjectCache();
	if (cache.Get<skein::SkeinServer>(skein::SkeinServer::ObjectType())) {
		throw InvalidInputException("skein: this node already listens; the port cannot change while it runs");
	}
	Value address("127.0.0.1");
	Value node_id("");
	context.TryGetCurrentSetting("skein_listen_address", address);
	context.TryGetCurrentSetting("skein_node_id", node_id);
	if (!IsLoopbackAddress(address.ToString()) && skein::ClusterSecret::Get()->empty()) {
		throw InvalidInputException("skein: listening on %s needs skein_cluster_secret: without it every host that "
		                            "reaches the port could run sub-queries on this node",
		                            address.ToString());
	}
	cache.Put(skein::SkeinServer::ObjectType(),
	          make_shared_ptr<skein::SkeinServer>(db, address.ToString(), port, node_id.ToString()));
	GiveSchedulerEveryThread(db);
}

static void CheckWireCompression(ClientContext &, SetScope, Value &parameter) {
	if (!parameter.IsNull()) {
		skein::ParseWireCompression(parameter.ToString());
	}
}

static void CheckWireFrameBytes(ClientContext &, SetScope, Value &parameter) {
	if (!parameter.IsNull() && UBigIntValue::Get(parameter) > skein::MAX_FRAME_BYTES) {
		throw InvalidInputException("skein_wire_max_frame_bytes cannot exceed %llu", skein::MAX_FRAME_BYTES);
	}
}

static void CheckWireWindowBytes(ClientContext &, SetScope, Value &parameter) {
	if (parameter.IsNull() || UBigIntValue::Get(parameter) == 0) {
		throw InvalidInputException("skein_wire_window_bytes must be at least 1");
	}
}

static void CheckExchangeTotalBufferBytes(ClientContext &, SetScope, Value &parameter) {
	if (parameter.IsNull() || UBigIntValue::Get(parameter) == 0) {
		throw InvalidInputException("skein_exchange_total_buffer_bytes must be at least 1");
	}
}

#ifdef SKEIN_TESTING
//! skein_test_session_function: registers skein_test_session_udf(BIGINT) -> BIGINT (x + 1) the way a client
//! registers a UDF, which SQL alone cannot do
static void RegisterTestSessionFunction(ClientContext &context, SetScope, Value &parameter) {
	if (parameter.IsNull() || !BooleanValue::Get(parameter)) {
		return;
	}
	ScalarFunction function("skein_test_session_udf", {LogicalType::BIGINT}, LogicalType::BIGINT,
	                        [](DataChunk &args, ExpressionState &, Vector &result) {
		                        UnaryExecutor::Execute<int64_t, int64_t>(args.data[0], result, args.size(),
		                                                                 [](int64_t x) { return x + 1; });
	                        });
	CreateScalarFunctionInfo info(std::move(function));
	info.on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
	Catalog::GetSystemCatalog(context).CreateFunction(CatalogTransaction::GetSystemTransaction(*context.db), info);
}

static void SetTestVersion(ClientContext &, SetScope, Value &parameter) {
	skein::SetTestSkeinVersion(parameter.IsNull() ? string() : parameter.ToString());
}
#endif

static void CheckFallback(ClientContext &, SetScope, Value &parameter) {
	if (parameter.IsNull()) {
		return;
	}
	auto mode = StringUtil::Lower(parameter.ToString());
	if (mode != "scan" && mode != "local") {
		throw InvalidInputException("skein_fallback must be scan or local");
	}
}

static void CheckOrderDependent(ClientContext &, SetScope, Value &parameter) {
	if (parameter.IsNull()) {
		return;
	}
	auto mode = StringUtil::Lower(parameter.ToString());
	if (mode != "allow" && mode != "local") {
		throw InvalidInputException("skein_order_dependent must be allow or local");
	}
}

static void CheckShuffleAggregate(ClientContext &, SetScope, Value &parameter) {
	if (parameter.IsNull()) {
		return;
	}
	auto mode = StringUtil::Lower(parameter.ToString());
	if (mode != "off" && mode != "on") {
		throw InvalidInputException("skein_shuffle_aggregate must be off or on");
	}
}

static void CheckExchangeElimination(ClientContext &, SetScope, Value &parameter) {
	if (parameter.IsNull()) {
		return;
	}
	auto mode = StringUtil::Lower(parameter.ToString());
	if (mode != "off" && mode != "report" && mode != "on") {
		throw InvalidInputException("skein_exchange_elimination must be off, report or on");
	}
}

#ifdef SKEIN_TESTING
static void CheckTestBroadcastChoice(ClientContext &, SetScope, Value &parameter) {
	if (parameter.IsNull() || (!parameter.ToString().empty() && parameter.ToString() != "exchange")) {
		throw InvalidInputException("skein_test_broadcast_choice must be '' or 'exchange'");
	}
}

static void CheckTestSingleNode(ClientContext &, SetScope, Value &parameter) {
	if (parameter.IsNull() ||
	    (!parameter.ToString().empty() && parameter.ToString() != "local" && parameter.ToString() != "remote")) {
		throw InvalidInputException("skein_test_single_node must be '', 'local' or 'remote'");
	}
}

static void CheckTestFilterReportCorrupt(ClientContext &, SetScope, Value &parameter) {
	idx_t filter;
	idx_t task;
	if (parameter.IsNull() ||
	    (!parameter.ToString().empty() && !skein::ParseFilterReportCorrupt(parameter.ToString(), filter, task))) {
		throw InvalidInputException("skein_test_filter_report_corrupt must be '' or '<filter>:<task>'");
	}
}
#endif

//! Refuses NULL for a BOOLEAN setting of skein. Its readers fall back on the registered default for NULL
//! (BoolSetting), so `SET x = NULL` would quietly mean the default; every boolean says so the same way, with its
//! name, which a set callback is not given (hence an ExtensionOptionInfo, which holds it).
class BooleanOptionInfo : public ExtensionOptionInfo {
public:
	explicit BooleanOptionInfo(string name_p) : name(std::move(name_p)) {
	}

	void OnSet(ClientContext &, SetScope, Value &parameter, bool is_reset) const override {
		if (!is_reset && parameter.IsNull()) {
			throw InvalidInputException("%s must be true or false", name);
		}
	}

private:
	const string name;
};

static void AddBooleanOption(DBConfig &config, const string &name, string description, bool default_value) {
	ExtensionOption option(std::move(description), LogicalType::BOOLEAN, nullptr, Value::BOOLEAN(default_value),
	                       SetScope::SESSION, false, false);
	option.info = make_shared_ptr<BooleanOptionInfo>(name);
	config.AddExtensionOption(Identifier(name), std::move(option));
}

static void CheckMemoryLimit(ClientContext &, SetScope, Value &parameter) {
	if (!parameter.IsNull() && !parameter.ToString().empty()) {
		DBConfig::ParseMemoryLimit(parameter.ToString());
	}
}

static void CheckStatementMemoryLimitSetting(ClientContext &, SetScope, Value &parameter) {
	if (!parameter.IsNull()) {
		skein::CheckStatementMemoryLimit(parameter.ToString());
	}
}

#ifdef SKEIN_TESTING
//! Testing: what the operators of the connection that evaluates it may hold in memory, in bytes
static void SkeinTestOperatorMemoryLimitFunction(DataChunk &, ExpressionState &state, Vector &result) {
	result.SetVectorType(VectorType::CONSTANT_VECTOR);
	ConstantVector::GetData<uint64_t>(result)[0] =
	    BufferManager::GetBufferManager(state.GetContext()).GetOperatorMemoryLimit();
}
#endif

static void CheckClusterNodes(ClientContext &, SetScope, Value &parameter) {
	if (!parameter.IsNull()) {
		skein::ParseNodeList(parameter.ToString());
	}
}

static void LoadInternal(ExtensionLoader &loader) {
	loader.SetDescription("skein: distributed query execution across peer DuckDB nodes");

	ScalarFunction version("skein_version", {}, LogicalType::VARCHAR, SkeinVersionFunction);
	loader.RegisterFunction(version);

	// What the plans of the workers carry the bloom filters of runtime filters as
	loader.RegisterFunction(skein::GetBloomProbeFunction());

#ifdef SKEIN_TESTING
	// Internal: round-trips every shared contract through BinarySerializer; used by the tests.
	ScalarFunction selftest("skein_contracts_selftest", {}, LogicalType::VARCHAR, SkeinContractsSelftestFunction);
	selftest.SetStability(FunctionStability::VOLATILE);
	loader.RegisterFunction(selftest);

	// Internal: the split distributor with scripted workers; used by the tests.
	ScalarFunction scheduler_selftest("skein_scheduler_selftest", {}, LogicalType::VARCHAR,
	                                  SkeinSchedulerSelftestFunction);
	scheduler_selftest.SetStability(FunctionStability::VOLATILE);
	loader.RegisterFunction(scheduler_selftest);

	// Internal: the buckets of an exchange, where they go, their limits and ends; used by the tests.
	ScalarFunctionSet exchange_selftests("skein_exchange_selftest");
	ScalarFunction exchange_selftest(vector<LogicalType> {}, LogicalType::VARCHAR, SkeinExchangeSelftestFunction);
	exchange_selftest.SetStability(FunctionStability::VOLATILE);
	exchange_selftests.AddFunction(exchange_selftest);
	// (one check of the runs of a stage that writes several exchanges, by name)
	ScalarFunction multicast_selftest(vector<LogicalType> {LogicalType::VARCHAR}, LogicalType::VARCHAR,
	                                  SkeinMulticastSelftestFunction);
	multicast_selftest.SetStability(FunctionStability::VOLATILE);
	multicast_selftest.SetFallible();
	exchange_selftests.AddFunction(multicast_selftest);
	loader.RegisterFunction(exchange_selftests);

	// Internal: credentials, the node health table and the brpc server of a node; used by the tests.
	ScalarFunction transport_selftest("skein_transport_selftest", {}, LogicalType::VARCHAR,
	                                  SkeinTransportSelftestFunction);
	transport_selftest.SetStability(FunctionStability::VOLATILE);
	loader.RegisterFunction(transport_selftest);

	// Internal: holds a place of skein_max_statements as a running statement would; used by the tests.
	ScalarFunction statement_place("skein_test_statement_place", {LogicalType::VARCHAR, LogicalType::BOOLEAN},
	                               LogicalType::BOOLEAN, SkeinTestStatementPlaceFunction);
	statement_place.SetStability(FunctionStability::VOLATILE);
	loader.RegisterFunction(statement_place);

	// Internal: evaluated on the workers, shows the memory limit their sub-queries run under; used by the tests.
	ScalarFunction memory_limit("skein_test_operator_memory_limit", {}, LogicalType::UBIGINT,
	                            SkeinTestOperatorMemoryLimitFunction);
	memory_limit.SetStability(FunctionStability::VOLATILE);
	loader.RegisterFunction(memory_limit);
#endif

	// Internal: proves the iceberg extension's internal C++ API is compiled in and linked.
	ScalarFunction iceberg_probe("skein_iceberg_link_probe", {}, LogicalType::VARCHAR, SkeinIcebergLinkProbeFunction);
	loader.RegisterFunction(iceberg_probe);

	// Internal: the number of rows of each row group of a Parquet file, as the scan of a piece of a large file
	// reads them from the footer; used by the tests.
	ScalarFunction parquet_row_groups("skein_parquet_row_groups", {LogicalType::VARCHAR},
	                                  LogicalType::LIST(LogicalType::UBIGINT), SkeinParquetRowGroupsFunction);
	parquet_row_groups.SetStability(FunctionStability::VOLATILE);
	parquet_row_groups.SetFallible();
	loader.RegisterFunction(parquet_row_groups);

	loader.RegisterFunction(skein::GetIcebergClusterFunction());
	loader.RegisterFunction(skein::GetIcebergBindingFunction());
	loader.RegisterFunction(skein::GetIcebergExportSplitsFunction());
	loader.RegisterFunction(skein::GetIcebergReadSplitsFunction());

	// Distributed execution: the scan of a worker sub-plan, its stand-in on the initiator, and the planner that
	// places them.
	loader.RegisterFunction(skein::GetSplitScanFunction());
	loader.RegisterFunction(skein::GetFileScanFunction());
	loader.RegisterFunction(skein::GetGatherFunction());
	loader.RegisterFunction(skein::GetExchangeScanFunction());
	loader.RegisterFunction(skein::GetLastScansFunction());
	loader.RegisterFunction(skein::GetLastCutsFunction());
	loader.RegisterFunction(skein::GetLastReportFunction());
	loader.RegisterFunction(skein::GetQueryHistoryFunction());
	loader.RegisterFunction(skein::GetSessionSettingsFunction());
	skein::RegisterWorkerSecretProvider(loader);
	auto &config = DBConfig::GetConfig(loader.GetDatabaseInstance());
	skein::RegisterConnectionPoolCallback(config);
	config.AddExtensionOption("skein_local_workers",
	                          "Number of in-process workers a distributed scan runs on; 0 disables distribution",
	                          LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_LOCAL_WORKERS));
	config.AddExtensionOption("skein_split_readahead",
	                          "Number of splits a worker scan keeps buffered ahead of its threads",
	                          LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_SPLIT_READAHEAD));
	AddBooleanOption(config, "skein_split_affinity",
	                 "Hand a file to the node its path hashes to, so that the file caches of the nodes are "
	                 "hit; false hands splits to whoever asks first",
	                 skein::DEFAULT_SPLIT_AFFINITY);
	config.AddExtensionOption("skein_steal_wait_ms",
	                          "How long the splits of a node that has not asked for work yet are kept for it before "
	                          "other nodes may take them",
	                          LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_STEAL_WAIT_MS));
	config.AddExtensionOption("skein_split_wait_ms",
	                          "How long a node that has read its own files waits for the splits of a node that "
	                          "keeps up with its own before it takes one of them",
	                          LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_SPLIT_WAIT_MS));
	config.AddExtensionOption("skein_gather_buffer_bytes",
	                          "Bytes of rows a distributed scan buffers on the initiator before its workers are held "
	                          "back",
	                          LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_GATHER_BUFFER_BYTES));
	AddBooleanOption(config, "skein_allow_approx",
	                 "Let workers pre-aggregate approximate aggregates whose merged result may differ from "
	                 "a single-node run (approx_quantile)",
	                 skein::DEFAULT_ALLOW_APPROX);
	AddBooleanOption(config, "skein_runtime_filters",
	                 "Use what a join knows about its keys once its build side is complete (their range, "
	                 "or the keys of a small build side) to prune the files of a distributed scan on "
	                 "its probe side and to filter rows on the workers",
	                 skein::DEFAULT_RUNTIME_FILTERS);
	config.AddExtensionOption("skein_runtime_filter_wait_ms",
	                          "With skein_stage_graph and skein_runtime_filters: how long a stage whose scan a join "
	                          "of another stage filters waits for the stage that sends the join its build side to "
	                          "end, before it runs without the filter",
	                          LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_RUNTIME_FILTER_WAIT_MS));
	AddBooleanOption(config, "skein_late_runtime_filters",
	                 "With skein_runtime_filter_wait_ms: a filter that is complete only after the stage that "
	                 "waited for it ran without it prunes the splits of that stage not handed out yet and "
	                 "filters those its running scans open after; off drops it",
	                 skein::DEFAULT_LATE_RUNTIME_FILTERS);
	config.AddExtensionOption("skein_runtime_filter_max_build_rows",
	                          "With skein_stage_graph and skein_runtime_filters: a stage waits for the filter of a "
	                          "join of another stage only when the join's build side is estimated at no more rows "
	                          "than this; 0: whatever its size",
	                          LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_RUNTIME_FILTER_MAX_BUILD_ROWS));
	config.AddExtensionOption("skein_runtime_filter_bloom_max_bytes",
	                          "With skein_stage_graph and skein_runtime_filters: the largest bloom filter of a key the "
	                          "tasks of a build side collect, for when its distinct values are more than "
	                          "dynamic_or_filter_threshold; sized at 12 bits per row the build side is estimated at, "
	                          "this without an estimate; below 64 collects none",
	                          LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_RUNTIME_FILTER_BLOOM_MAX_BYTES));
	config.AddExtensionOption("skein_split_max_bytes",
	                          "A data file larger than this is handed out in pieces of about this size, each the "
	                          "row groups that begin in a range of its rows, so that several nodes can read one "
	                          "large file; 0 hands out every file whole",
	                          LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_SPLIT_MAX_BYTES));
	AddBooleanOption(config, "skein_retry_lost_workers",
	                 "When a node is lost before any rows of its sub-query arrived (as with aggregates, which "
	                 "return at the end), give what it was handed to the other nodes and run the sub-query "
	                 "again on one of them; when that is not possible and no row of the scan is in use yet "
	                 "(a shuffled aggregate), run the scan again on the nodes that are left. Off fails the "
	                 "query",
	                 skein::DEFAULT_RETRY_LOST_WORKERS);
	config.AddExtensionOption("skein_broadcast_max_bytes",
	                          "Up to this size of its files, the smaller table of a join is read in full by every "
	                          "worker, which then runs the join and what is split above it (aggregates, DISTINCT, "
	                          "top-n, LIMIT); 0 has no worker read a side of a join in full",
	                          LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_BROADCAST_MAX_BYTES));
	AddBooleanOption(config, "skein_broadcast_exchange",
	                 StringUtil::Format(
	                     "Of the side of a join every worker needs in full: have each worker read it, read it "
	                     "once in a stage of its own that sends its rows to every worker, or shuffle the "
	                     "join, whichever is expected to take the least time. A side sent that way takes %llu "
	                     "times its files against skein_broadcast_max_bytes, and one that sends more than "
	                     "%llu times skein_broadcast_max_bytes fails the statement",
	                     skein::Cutter::BROADCAST_DECODE_FACTOR, skein::Cutter::BROADCAST_RUNTIME_FACTOR),
	                 skein::DEFAULT_BROADCAST_EXCHANGE);
	AddBooleanOption(config, "skein_ordered_gather",
	                 "A top-n the statement ends in (below projections and filters only) is finished by "
	                 "the workers: each returns its rows in order, and the initiator merges them and applies "
	                 "the limit and the offset instead of sorting them again",
	                 skein::DEFAULT_ORDERED_GATHER);
	AddBooleanOption(config, "skein_stage_graph",
	                 "Windows also run on the workers: one whose expressions share PARTITION BY columns "
	                 "runs in a stage of its own that reads the rows of its input by those columns, any "
	                 "other on one worker that reads all of them, and what is above it joins that stage. "
	                 "An aggregate without group keys that is a side of a join or the input of a window is "
	                 "merged on one worker, and a join of which no side can be broadcast and that cannot be "
	                 "shuffled (no equality, a cross product, a MARK join) runs on one worker that reads "
	                 "both sides. UNION, INTERSECT and EXCEPT run in a stage that reads each input by all "
	                 "its columns; the inputs of a UNION ALL below an aggregate, a window, a join that is "
	                 "shuffled or such a set operation send their rows straight to the stage that reads it",
	                 skein::DEFAULT_STAGE_GRAPH);
	AddBooleanOption(config, "skein_stage_graph_gate",
	                 "With skein_stage_graph, a statement keeps the cuts it has without that setting when "
	                 "one worker would run it, when its stages would exchange fewer rows than "
	                 "skein_stage_graph_min_rows or be more than skein_stage_graph_max_stages, or when a "
	                 "join that prunes and filters a distributed scan while the statement runs would move "
	                 "into a stage, where its filters do not reach the scan; skein_last_cuts() says why. "
	                 "Off: every statement is cut with skein_stage_graph as it is",
	                 skein::DEFAULT_STAGE_GRAPH_GATE);
	AddBooleanOption(config, "skein_stage_graph_cte",
	                 "With skein_stage_graph and skein_shuffle_join: the body of a materialized CTE whose "
	                 "readers all run in one distributed scan runs once in stages of it, and its last stage "
	                 "sends its rows to each reader; off: the CTE is read as it is without the setting",
	                 skein::DEFAULT_STAGE_GRAPH_CTE);
	AddBooleanOption(config, "skein_forward_exchange",
	                 "With skein_stage_graph_cte: a reader of a CTE that needs its rows by no key (an "
	                 "aggregate without groups, a top-n, the side of a join every worker shares) reads what "
	                 "the CTE wrote on its own node; off: such a reader of the rows of a stage has them hashed "
	                 "on all their columns, and an aggregate without groups or a top-n does not read a CTE "
	                 "in a stage",
	                 skein::DEFAULT_FORWARD_EXCHANGE);
	AddBooleanOption(config, "skein_merge_aggregates",
	                 "With skein_stage_graph and skein_shuffle_join: an aggregate or DISTINCT the initiator "
	                 "would finish between a distributed scan and a join or set operation that merges "
	                 "distributed scans into one goes into a stage first, and a side that reads a part of "
	                 "the columns of its distributed scan does not keep the join here; off: such a join or "
	                 "set operation stays on the initiator",
	                 skein::DEFAULT_MERGE_AGGREGATES);
	config.AddExtensionOption("skein_stage_graph_min_rows",
	                          "With skein_stage_graph_gate: the fewest rows, by the optimizer's estimate, the stages "
	                          "of a statement have to exchange for skein_stage_graph to apply to it; 0: any number",
	                          LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_STAGE_GRAPH_MIN_ROWS));
	config.AddExtensionOption("skein_stage_graph_max_stages",
	                          "With skein_stage_graph_gate: the most stages, over all its distributed scans, a "
	                          "statement may have for skein_stage_graph to apply to it; 0: any number",
	                          LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_STAGE_GRAPH_MAX_STAGES));
	config.AddExtensionOption("skein_stage_rows_per_task",
	                          "With skein_stage_graph: a stage that only reads other stages runs in a task per this "
	                          "many rows of its estimate (rounded up), on that many of the workers, one task per "
	                          "worker at most; 0: in a task on every worker",
	                          LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_STAGE_ROWS_PER_TASK));
	AddBooleanOption(config, "skein_inline_shared_scans",
	                 "Scan a table once per aggregate when DuckDB computes several aggregates from one "
	                 "copy of the scan (count(DISTINCT a) next to sum(b)), so that each of them runs on "
	                 "the workers; off reads the table once and aggregates on this node",
	                 skein::DEFAULT_INLINE_SHARED_SCANS);
	AddBooleanOption(config, "skein_distribute_catalog_tables",
	                 "Distribute the scans of tables of an attached Iceberg catalog that a statement "
	                 "names directly (FROM lake.sales.orders), as iceberg_cluster(catalog_table := ...) "
	                 "does; off leaves them to this node",
	                 skein::DEFAULT_DISTRIBUTE_CATALOG_TABLES);
	AddBooleanOption(config, "skein_distribute_files",
	                 "Distribute the scans of files a statement names by where they are: "
	                 "iceberg_scan('<location>'), as iceberg_cluster('<location>') does, and "
	                 "read_parquet of several files; off leaves them to this node",
	                 skein::DEFAULT_DISTRIBUTE_FILES);
	AddBooleanOption(config, "skein_require_distributed",
	                 "Fail a statement that reads an Iceberg table on this node instead of on the "
	                 "workers, with the reason; off runs it here and logs a warning",
	                 skein::DEFAULT_REQUIRE_DISTRIBUTED);
	config.AddExtensionOption("skein_order_dependent",
	                          "What happens to a statement whose result depends on the order rows are processed "
	                          "in (first() without ORDER BY, LIMIT without ORDER BY, ...): allow distributes it "
	                          "and returns any of the results SQL allows, local runs it on this node",
	                          LogicalType::VARCHAR, Value(skein::DEFAULT_ORDER_DEPENDENT), CheckOrderDependent);
	config.AddExtensionOption("skein_fallback",
	                          "What happens to a statement of which workers can run no aggregate, DISTINCT, top-n "
	                          "or LIMIT: scan lets them scan and filter and return the rows, local runs the "
	                          "statement on this node",
	                          LogicalType::VARCHAR, Value(skein::DEFAULT_FALLBACK), CheckFallback);
	config.AddExtensionOption("skein_shuffle_aggregate",
	                          "Where the groups of a distributed aggregate are finished: on spreads them over the "
	                          "workers by a hash of the group keys, each worker finishing its share, off merges "
	                          "them all on this node",
	                          LogicalType::VARCHAR, Value(skein::DEFAULT_SHUFFLE_AGGREGATE), CheckShuffleAggregate);
	config.AddExtensionOption(
	    "skein_exchange_elimination",
	    "Where the rows of a stage are spread by keys an operator above needs already (a window by "
	    "its partition keys, an aggregate by its groups, a join or a set operation by its keys), "
	    "that operator runs in the same stage instead of reading them through an exchange; and an "
	    "operator that has to be hashed is hashed on the keys the one above it needs, of its own. "
	    "report cuts as off and notes exchange-elidable where on would have no exchange",
	    LogicalType::VARCHAR, Value(skein::DEFAULT_EXCHANGE_ELIMINATION), CheckExchangeElimination);
	AddBooleanOption(config, "skein_setop_local_distinct",
	                 "With skein_stage_graph, each input of a UNION, INTERSECT or EXCEPT (not ALL) whose "
	                 "rows go through an exchange drops its duplicate rows in its own stage first, so that "
	                 "each worker sends one of equal rows it has",
	                 skein::DEFAULT_SETOP_LOCAL_DISTINCT);
	AddBooleanOption(config, "skein_rank_prune",
	                 "With skein_stage_graph, a window of one rank(), dense_rank() or row_number() of which a "
	    "filter or a top-n above keeps the rows up to a rank is first computed by each worker over "
	    "the rows it has, which keeps those up to that rank before they are exchanged",
	                 skein::DEFAULT_RANK_PRUNE);
	AddBooleanOption(config, "skein_union_all_pushdown",
	                 "With skein_stage_graph, a LIMIT of constants or a top-n above a UNION ALL is copied "
	                 "into each of its inputs, keeping as many rows as the limit and the offset add up "
	                 "to, so that the workers of each input return no more than those; an aggregate with "
	                 "group keys above a UNION ALL first aggregates the rows of each input in the stage "
	                 "of that input, which sends a row per group to the stage that merges them",
	                 skein::DEFAULT_UNION_ALL_PUSHDOWN);
	AddBooleanOption(config, "skein_shuffle_join",
	                 "Run a join of which the workers cannot read a side in full, for its size "
	                 "(skein_broadcast_max_bytes) or for the type of the join, on the workers: the rows of "
	                 "both sides are spread over them by a hash of the join keys and each joins its share; "
	                 "off returns the rows of both sides to this node, which joins them",
	                 skein::DEFAULT_SHUFFLE_JOIN);
	config.AddExtensionOption("skein_exchange_buffer_bytes",
	                          "Bytes a worker keeps per receiving worker of a shuffled aggregate before its "
	                          "aggregate is held back; a soft limit",
	                          LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_EXCHANGE_BUFFER_BYTES));
	config.AddExtensionOption("skein_exchange_total_buffer_bytes",
	                          "Bytes a worker keeps for all the receiving workers of a shuffled aggregate together: "
	                          "with many of them each gets its share of this instead of "
	                          "skein_exchange_buffer_bytes, at least one batch; a soft limit",
	                          LogicalType::UBIGINT, Value::UBIGINT(1024ULL * 1024 * 1024),
	                          CheckExchangeTotalBufferBytes);
	config.AddExtensionOption("skein_multicast_memory_bytes",
	                          "Set on a node: bytes a stage that writes several exchanges keeps in memory for each of "
	                          "them while its readers are slower than the others; what it keeps beyond that goes to "
	                          "the buffer manager, which writes it to temp_directory when memory runs short",
	                          LogicalType::UBIGINT, Value::UBIGINT(64ULL * 1024 * 1024));
#ifdef SKEIN_TESTING
	config.AddExtensionOption("skein_test_session_function",
	                          "Testing: register skein_test_session_udf as a client registers a UDF",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(false), RegisterTestSessionFunction);
#endif
	config.AddExtensionOption("skein_worker_threads",
	                          "Threads a sub-query of this session's statements scans with on each worker; 0: all "
	                          "the threads of the worker",
	                          LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_WORKER_THREADS));
	config.AddExtensionOption("skein_worker_memory_limit",
	                          "Memory the operators of a sub-query of this session's statements (hash tables, "
	                          "sorts) may hold on each worker before they spill to disk, e.g. 4GB; empty: what "
	                          "the worker allows",
	                          LogicalType::VARCHAR, Value(""), CheckMemoryLimit);
	config.AddExtensionOption("skein_max_subquery_memory",
	                          "Set on a node: the most memory the operators of one sub-query may hold here, "
	                          "whatever its session asks for with skein_worker_memory_limit; empty: no limit of "
	                          "its own",
	                          LogicalType::VARCHAR, Value(""), CheckMemoryLimit);
	config.AddExtensionOption("skein_statement_memory_limit",
	                          "Set on a node: the most memory one statement may hold there that cannot be evicted, "
	                          "all its stages together, as a size (e.g. 4GB) or a share of memory_limit (e.g. 80%); "
	                          "each stage's operators spill at their share of it, and a statement still over it "
	                          "fails with an out-of-memory error. Empty: no limit",
	                          LogicalType::VARCHAR, Value(skein::DEFAULT_STATEMENT_MEMORY_LIMIT),
	                          CheckStatementMemoryLimitSetting);
	config.AddExtensionOption("skein_query_timeout_ms",
	                          "A statement whose distributed scans are still running this many milliseconds after "
	                          "it started fails, and its sub-queries are cancelled; a worker that was not told stops "
	                          "its sub-query by itself half a minute later. 0: no limit, and a sub-query whose "
	                          "initiator stops answering without closing its connections is never stopped",
	                          LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_QUERY_TIMEOUT_MS));
	config.AddExtensionOption("skein_node_timeout_ms",
	                          "A node that has not answered for this many milliseconds while a sub-query of this "
	                          "session's statements runs on it is given up: the sub-query is run again elsewhere "
	                          "when that is still possible (skein_retry_lost_workers), else the statement fails. "
	                          "0: nodes are not asked, and a statement waits for a node that is held up for as long "
	                          "as skein_query_timeout_ms lets it",
	                          LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_NODE_TIMEOUT_MS));
	config.AddExtensionOption("skein_max_rows_to_read",
	                          "A statement whose distributed scans read more rows than this, on all nodes together, "
	                          "fails and its sub-queries are cancelled; 0: no limit",
	                          LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_MAX_ROWS_TO_READ));
	config.AddExtensionOption("skein_max_bytes_to_read",
	                          "A statement whose distributed scans read more bytes than this, on all nodes together, "
	                          "fails and its sub-queries are cancelled; 0: no limit",
	                          LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_MAX_BYTES_TO_READ));
	ExtensionOption max_statements(
	    "Distributed statements the sessions of this node run at a time, each with all of its scans; further ones "
	    "wait in the order they came, for skein_statement_queue_wait_ms at most. 0: no limit",
	    LogicalType::UBIGINT, nullptr, Value::UBIGINT(skein::DEFAULT_MAX_STATEMENTS), SetScope::GLOBAL, false, false);
	max_statements.supports_session = false;
	config.AddExtensionOption("skein_max_statements", std::move(max_statements));
	config.AddExtensionOption("skein_statement_queue_wait_ms",
	                          "How long a distributed statement waits for one of the skein_max_statements places of "
	                          "its node, within its own time (skein_query_timeout_ms), before it fails. 0: it fails "
	                          "at once",
	                          LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_STATEMENT_QUEUE_WAIT_MS));
	config.AddExtensionOption("skein_max_subqueries",
	                          "Sub-queries this node runs at a time; further ones wait their turn, except those with "
	                          "exchanges: a node without a place for one is asked again with the other nodes of its "
	                          "scan, for skein_admission_wait_ms at most. 0: no limit",
	                          LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_MAX_SUBQUERIES));
	config.AddExtensionOption("skein_max_stages",
	                          "Stages of sub-queries with exchanges this node runs at a time, each of its part of "
	                          "a sub-query taken when it is prepared; a node without enough places left is asked "
	                          "again with the other nodes of its scan, for skein_admission_wait_ms at most. 0: no "
	                          "limit",
	                          LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_MAX_STAGES));
	config.AddExtensionOption("skein_admission_wait_ms",
	                          "How long a statement asks again the nodes of a scan one of which has no place for its "
	                          "sub-query (skein_max_stages, skein_max_subqueries), within its own time "
	                          "(skein_query_timeout_ms), before it fails with 'node ... is busy'. 0: it fails at once",
	                          LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_ADMISSION_WAIT_MS));
	config.AddExtensionOption("skein_stage_drivers",
	                          "Threads of this node that drive the stages of the sub-queries it runs, however many "
	                          "run at once: they start each stage's plan, follow it while the database's threads run "
	                          "it, and deliver the end of its rows; a stage that waits holds none. 0: half of "
	                          "threads, at least one",
	                          LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_STAGE_DRIVERS));
	config.AddExtensionOption("skein_connection_pool_size",
	                          "Set on a node: connections its sub-queries have used that it keeps, reset to its own "
	                          "settings, for the stages that start later; 0 keeps none",
	                          LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_CONNECTION_POOL_SIZE));
	config.AddExtensionOption("skein_query_history_size",
	                          "Distributed statements of this process skein_query_history() keeps; 0 keeps none",
	                          LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_QUERY_HISTORY_SIZE));
#ifdef SKEIN_TESTING
	config.AddExtensionOption("skein_test_version",
	                          "Testing: the skein version this process claims to other nodes from now on, as if "
	                          "it ran another build",
	                          LogicalType::VARCHAR, Value(""), SetTestVersion);
	config.AddExtensionOption("skein_test_session_setting",
	                          "Testing: 'name=value' is sent to the workers with the settings of the session, as if "
	                          "the session had that value; empty: nothing more is",
	                          LogicalType::VARCHAR, Value(""));
	config.AddExtensionOption("skein_test_broadcast_choice",
	                          "Testing: with skein_broadcast_exchange, 'exchange' sends every side of a join that may "
	                          "be broadcast through an exchange, and never shuffles such a join instead; empty: by "
	                          "the expected time",
	                          LogicalType::VARCHAR, Value(""), CheckTestBroadcastChoice);
	config.AddExtensionOption("skein_test_single_node",
	                          "Testing: with skein_stage_graph, 'local' runs every SINGLE stage on a worker of this "
	                          "node and 'remote' on another node; empty: on the node its graph id hashes to",
	                          LogicalType::VARCHAR, Value(""), CheckTestSingleNode);
	config.AddExtensionOption("skein_test_filter_report_corrupt",
	                          "Testing: '<filter>:<task>' makes what that task of the stage that collects runtime "
	                          "filter <filter> reports unreadable to the initiator; empty: none is",
	                          LogicalType::VARCHAR, Value(""), CheckTestFilterReportCorrupt);
	config.AddExtensionOption("skein_test_build_delay_ms",
	                          "Testing: a stage whose rows give a stage that waits for them a runtime filter is held "
	                          "back this many milliseconds before it ends",
	                          LogicalType::UBIGINT, Value::UBIGINT(0));
	config.AddExtensionOption("skein_test_worker_filter_wait_ms",
	                          "Testing: how long the workers let a stage that waits for runtime filters wait for "
	                          "the initiator before it runs without them; 0: twice skein_runtime_filter_wait_ms",
	                          LogicalType::UBIGINT, Value::UBIGINT(0));
	config.AddExtensionOption("skein_test_memory_sample_ms",
	                          "Testing: how often, at most, the stages of a node sample what each statement holds in "
	                          "memory there (peak_memory_bytes); 0: each time a stage is looked at",
	                          LogicalType::UBIGINT, Value::UBIGINT(skein::StatementMemory::SAMPLE_MS));
	config.AddExtensionOption("skein_test_deliver_throws",
	                          "Testing: the stage of this number throws in each of its tasks when it first delivers "
	                          "what its output held back for slow readers; empty: none does",
	                          LogicalType::VARCHAR, Value(""));
	config.AddExtensionOption("skein_test_hold_answer_ms",
	                          "Testing: set on a node: the answer to the call that ran a sub-query waits this many "
	                          "milliseconds after the sub-query ended, unless the call is given up first, as if the "
	                          "node did not answer; 0: it does not wait",
	                          LogicalType::UBIGINT, Value::UBIGINT(0));
	AddBooleanOption(config, "skein_test_expire_worker_secrets",
	                 "Testing: workers start with credentials that storage refuses, as if the secrets of "
	                 "this session had expired on the way, and have to renew them",
	                 false);
#endif
	config.AddExtensionOption("skein_cluster_nodes",
	                          "Worker nodes of distributed scans, as a comma-separated list of host:port",
	                          LogicalType::VARCHAR, Value(""), CheckClusterNodes);
	config.AddExtensionOption("skein_max_nodes",
	                          "Nodes of skein_cluster_nodes a distributed scan uses at most, the same ones for a "
	                          "table each time; 0 uses every node",
	                          LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_MAX_NODES));
	config.AddExtensionOption("skein_listen_address", "Address this node listens on once skein_port is set",
	                          LogicalType::VARCHAR, Value("127.0.0.1"));
	config.AddExtensionOption("skein_wire_compression",
	                          "Compression of the batches of rows this node sends to initiators and to other workers: "
	                          "none, lz4, or auto "
	                          "(lz4 for as long as samples compress to at most 85% at 300 MB/s or more)",
	                          LogicalType::VARCHAR, Value(skein::DEFAULT_WIRE_COMPRESSION), CheckWireCompression);
	config.AddExtensionOption("skein_wire_max_frame_bytes",
	                          "Size up to which this node collects rows into one batch; 0 sends every chunk as its "
	                          "own batch",
	                          LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_FRAME_BYTES), CheckWireFrameBytes);
	config.AddExtensionOption("skein_wire_window_bytes",
	                          "Bytes of batches a sender on this node keeps in calls to one receiver that are not "
	                          "answered yet; a batch larger than this is sent by itself",
	                          LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_WINDOW_BYTES), CheckWireWindowBytes);
	ExtensionOption cluster_secret("Secret every node of the cluster shares: a connection between nodes is only "
	                               "accepted with a credential made from it. Required to listen on an address that "
	                               "is not a loopback address; a change applies to new connections",
	                               LogicalType::VARCHAR, SetClusterSecret, Value(""), SetScope::GLOBAL, false, false);
	cluster_secret.supports_session = false;
	config.AddExtensionOption("skein_cluster_secret", std::move(cluster_secret));
	config.AddExtensionOption("skein_node_id", "Name of this node in a cluster; default node-<port>",
	                          LogicalType::VARCHAR, Value(""));
	config.AddExtensionOption("skein_port", "Port this node serves sub-queries on; setting it starts the listener, and sets external_threads to 0 "
	                          "unless it was set: the threads that drive sub-queries do not work on them, so all of "
	                          "threads go to the scheduler",
	                          LogicalType::INTEGER, Value(LogicalType::INTEGER), SetSkeinPort, SetScope::GLOBAL);
	loader.RegisterFunction(skein::GetClusterStatusFunction());
	OptimizerExtension::Register(config, skein::GetPlannerExtension());

	// Internal: plan serialization round trips
	loader.RegisterFunction(skein::GetPlanExportFunction());
	loader.RegisterFunction(skein::GetPlanExecuteFunction());
	loader.RegisterFunction(skein::GetWorkerPlansFunction());
	loader.RegisterFunction(skein::GetDevUnshippableFunction());
}

void SkeinExtension::Load(ExtensionLoader &loader) {
	LoadInternal(loader);
}

std::string SkeinExtension::Name() {
	return "skein";
}

std::string SkeinExtension::Version() const {
	return skein::SKEIN_VERSION;
}

} // namespace duckdb

extern "C" {

DUCKDB_CPP_EXTENSION_ENTRY(skein, loader) {
	duckdb::LoadInternal(loader);
}
}
