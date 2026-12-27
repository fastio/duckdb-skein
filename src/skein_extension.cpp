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
#include "skein/membership/etcd.hpp"
#include "skein/membership/etcd_config.hpp"
#include "skein/membership/nodes.hpp"
#include "skein/iceberg/iceberg_cluster.hpp"
#include "skein/iceberg/distinct_counts.hpp"
#include "skein/iceberg/backend.hpp"
#include "skein/iceberg/row_groups.hpp"
#include "skein/planner/planner.hpp"
#include "skein/rpc/cluster_status.hpp"
#include "skein/rpc/protocol.hpp"
#include "skein/planner/cascades.hpp"
#include "skein/rpc/rpc_auth.hpp"
#include "skein/rpc/rpc_tls.hpp"
#include "skein/exec/running_statements.hpp"
#include "duckdb/logging/logger.hpp"
#include "skein/settings.hpp"
#include "skein/split/split_scan.hpp"

#ifdef SKEIN_TESTING
#include "duckdb/function/table_function.hpp"
#include "skein/cascades/replay.hpp"
#include "skein/cascades/selftest.hpp"
#include "skein/contracts/selftest.hpp"
#include "skein/rpc/transport_selftest.hpp"

#include <chrono>
#include <condition_variable>
#include <mutex>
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

static void SkeinCascadesSelftestFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	// (the library knows nothing of DuckDB: its errors are its own)
	try {
		SetConstantString(result, skein::cascades::RunCascadesSelftest());
	} catch (const skein::cascades::Error &error) {
		throw InvalidInputException(error.what());
	}
}

//! skein_cascades_replay(case_json, stats := 'given' | 'derive'): the search of a case file, one row
//! with what it did. The statistics of the groups are those of the case, or derived here.
struct CascadesReplayData : public TableFunctionData {
	string result;
};

struct CascadesReplayState : public GlobalTableFunctionState {
	bool done = false;
};

static unique_ptr<FunctionData> CascadesReplayBind(ClientContext &, TableFunctionBindInput &input,
                                                   vector<LogicalType> &types, vector<Identifier> &names) {
	names.emplace_back("result");
	types.push_back(LogicalType::VARCHAR);
	if (input.inputs[0].IsNull()) {
		throw InvalidInputException("skein_cascades_replay: the case is NULL");
	}
	string statistics = "given";
	auto named = input.named_parameters.find("stats");
	if (named != input.named_parameters.end() && !named->second.IsNull()) {
		statistics = StringValue::Get(named->second);
	}
	auto data = make_uniq<CascadesReplayData>();
	try {
		data->result = skein::cascades::ReplayCase(StringValue::Get(input.inputs[0]),
		                                           skein::cascades::ParseReplayStatistics(statistics));
	} catch (const skein::cascades::Error &error) {
		throw InvalidInputException(error.what());
	}
	return std::move(data);
}

static unique_ptr<GlobalTableFunctionState> CascadesReplayInit(ClientContext &, TableFunctionInitInput &) {
	return make_uniq<CascadesReplayState>();
}

static void CascadesReplayFunction(ClientContext &, TableFunctionInput &data, DataChunk &output) {
	auto &state = data.global_state->Cast<CascadesReplayState>();
	if (state.done) {
		output.SetChildCardinality(0);
		return;
	}
	state.done = true;
	output.data[0].SetValue(0, Value(data.bind_data->Cast<CascadesReplayData>().result));
	output.SetChildCardinality(1);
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
		holds =
		    admission->TryEnter(name, skein::UBigIntSetting(db, "skein_max_statements", skein::DEFAULT_MAX_STATEMENTS));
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

static void SkeinIcebergNdvCacheFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	SetConstantString(result, skein::DistinctCountCache::Get().Describe());
}

static void SkeinThetaSketchEstimateFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	for (idx_t row = 0; row < args.size(); row++) {
		auto blob = args.data[0].GetValue(row);
		skein::optional<double> estimate;
		if (!blob.IsNull()) {
			auto &bytes = StringValue::Get(blob);
			estimate = skein::ThetaSketchEstimate(const_data_ptr_cast(bytes.data()), bytes.size());
		}
		result.SetValue(row, estimate ? Value::DOUBLE(*estimate) : Value(LogicalType::DOUBLE));
	}
}

//! 127.x.y.z written as four numbers: a name that merely starts with "127." may resolve to any address
static bool IsLoopbackIPv4(const string &host) {
	auto parts = StringUtil::Split(host, '.');
	if (parts.size() != 4 || parts[0] != "127" || StringUtil::EndsWith(host, ".")) {
		return false;
	}
	for (auto &part : parts) {
		if (part.empty() || part.size() > 3) {
			return false;
		}
		idx_t number = 0;
		for (auto c : part) {
			if (c < '0' || c > '9') {
				return false;
			}
			number = number * 10 + idx_t(c - '0');
		}
		if (number > 255) {
			return false;
		}
	}
	return true;
}

static bool IsLoopbackAddress(const string &address) {
	auto host = StringUtil::Lower(address);
	return host == "localhost" || host == "::1" || host == "[::1]" || IsLoopbackIPv4(host);
}

static void SetClusterSecret(ClientContext &context, SetScope, Value &parameter) {
	auto secret = parameter.IsNull() ? string() : parameter.ToString();
	// (RESET comes here too, with the default)
	auto server = skein::SkeinServer::Get(DatabaseInstance::GetDatabase(context));
	if (secret.empty() && server) {
		auto address = server->Address();
		auto host = address.substr(0, address.rfind(':'));
		if (!IsLoopbackAddress(host)) {
			throw InvalidInputException("skein: this node listens on %s, so skein_cluster_secret cannot be empty: "
			                            "without it every host that reaches the port could run sub-queries on this "
			                            "node",
			                            host);
		}
	}
	skein::ClusterSecret::Set(std::move(secret));
}

#ifdef SKEIN_TESTING
static void SkeinRunningSelftestFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	result.SetVectorType(VectorType::CONSTANT_VECTOR);
	result.SetValue(0, Value(skein::RunRunningStatementsSelftest(state.GetContext(), args.GetValue(0, 0).ToString())));
}

static void SkeinTestTlsFilesFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto directory = args.GetValue(0, 0).ToString();
	auto &fs = FileSystem::GetFileSystem(state.GetContext());
	fs.CreateDirectoriesRecursive(directory);
	skein::WriteTestCertificates(directory);
	result.SetVectorType(VectorType::CONSTANT_VECTOR);
	result.SetValue(0, Value(directory));
}

//! The settings of TLS are the process's and outlive the database of a test: a test whose node listens with TLS
//! cannot RESET them, and takes them away with this when it ends.
static void SkeinTestForgetTlsFunction(DataChunk &, ExpressionState &, Vector &result) {
	skein::ClusterTls::Set(skein::TlsFile::CERT, string());
	skein::ClusterTls::Set(skein::TlsFile::KEY, string());
	skein::ClusterTls::Set(skein::TlsFile::CA, string());
	result.SetVectorType(VectorType::CONSTANT_VECTOR);
	result.SetValue(0, Value::BOOLEAN(true));
}
#endif

static void SetTlsFile(ClientContext &context, skein::TlsFile which, const char *name, Value &parameter) {
	auto path = parameter.IsNull() ? string() : parameter.ToString();
	// A node that listens in clear text would call the other nodes with TLS from here on and still be called
	// without: their calls back to it would fail. (One that listens with TLS takes new files: its calls use them,
	// its listener keeps the certificate it started with.)
	auto server = skein::SkeinServer::Get(DatabaseInstance::GetDatabase(context));
	if (!path.empty() && server && !server->Tls()) {
		throw InvalidInputException("%s has to be set before skein_port: this node listens without TLS already", name);
	}
	// One that listens with TLS would call the others in clear text from here on: the credential and the secrets
	// of the sessions would be written to the network before the node on the other side hangs up. (RESET comes here.)
	if (path.empty() && server && server->Tls()) {
		throw InvalidInputException("%s cannot be taken away while this node listens with TLS: its calls to the "
		                            "other nodes would go in clear text",
		                            name);
	}
	skein::ClusterTls::Set(which, path);
}

static void SetTlsCertFile(ClientContext &context, SetScope, Value &parameter) {
	SetTlsFile(context, skein::TlsFile::CERT, "skein_tls_cert_file", parameter);
}

static void SetTlsKeyFile(ClientContext &context, SetScope, Value &parameter) {
	SetTlsFile(context, skein::TlsFile::KEY, "skein_tls_key_file", parameter);
}

static void SetTlsCaFile(ClientContext &context, SetScope, Value &parameter) {
	SetTlsFile(context, skein::TlsFile::CA, "skein_tls_ca_file", parameter);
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
	// (before the listener: a node with half of the settings, or a file OpenSSL does not take, says so here)
	const bool tls = skein::ClusterTls::Checked() != nullptr;
	cache.Put(skein::SkeinServer::ObjectType(),
	          make_shared_ptr<skein::SkeinServer>(db, address.ToString(), port, node_id.ToString()));
	if (!tls && !IsLoopbackAddress(address.ToString())) {
		DUCKDB_LOG_WARNING(context,
		                   "skein: this node listens on %s without TLS: rows, the secrets of the sessions and the "
		                   "credentials made from skein_cluster_secret cross the network as they are, for anyone on "
		                   "it to read and to use (skein_tls_cert_file, skein_tls_key_file, skein_tls_ca_file)",
		                   address.ToString());
	}
	GiveSchedulerEveryThread(db);
	if (auto membership = skein::EtcdMembership::Get(db)) {
		auto server = skein::SkeinServer::Get(db);
		membership->Listening(server->Address(), server->NodeId());
	}
}

//! SET skein_etcd_endpoints: from then on this process reads the nodes of the cluster from etcd, and registers
//! itself there while it listens. The other skein_etcd_* settings are read here.
static void SetEtcdEndpoints(ClientContext &context, SetScope, Value &parameter) {
	auto &db = DatabaseInstance::GetDatabase(context);
	skein::EtcdConfig config;
	config.endpoints = skein::ParseEtcdEndpoints(parameter.IsNull() ? string() : parameter.ToString());
	if (config.endpoints.empty()) {
		// (RESET comes here too)
		skein::EtcdMembership::Stop(db);
		return;
	}
	config.prefix =
	    skein::NormalizeEtcdPrefix(skein::StringSetting(context, "skein_etcd_prefix", skein::DEFAULT_ETCD_PREFIX));
	config.user = skein::StringSetting(context, "skein_etcd_user", string());
	config.password = skein::StringSetting(context, "skein_etcd_password", string());
	config.ca_file = skein::StringSetting(context, "skein_etcd_ca_file", string());
	if (!config.ca_file.empty() && !FileSystem::GetFileSystem(context).FileExists(config.ca_file)) {
		throw InvalidInputException("skein_etcd_ca_file: there is no file \"%s\"", config.ca_file);
	}
	config.ttl_seconds = skein::UBigIntSetting(context, "skein_etcd_ttl", skein::DEFAULT_ETCD_TTL_SECONDS);
	config.register_node = skein::BoolSetting(context, "skein_etcd_register", true);
	auto config_prefix = skein::StringSetting(context, "skein_etcd_config_prefix", string());
	StringUtil::Trim(config_prefix);
	if (!config_prefix.empty()) {
		config.config_prefix = skein::NormalizeEtcdPrefix(config_prefix);
		if (StringUtil::StartsWith(config.config_prefix, config.prefix) ||
		    StringUtil::StartsWith(config.prefix, config.config_prefix)) {
			throw InvalidInputException("skein_etcd_config_prefix (%s) and skein_etcd_prefix (%s) are not to contain "
			                            "each other",
			                            config.config_prefix, config.prefix);
		}
	}
	config.config_cache = skein::StringSetting(context, "skein_etcd_config_cache", string());
	config.config_poll_ms =
	    skein::UBigIntSetting(context, "skein_etcd_config_poll_ms", skein::DEFAULT_ETCD_CONFIG_POLL_MS);
	config.node_id = skein::StringSetting(context, "skein_node_id", string());
	const bool configured = !config.config_prefix.empty();
	skein::EtcdMembership::Start(db, std::move(config));
	if (configured) {
		// (connections opened from now on are gated by the callback)
		skein::EtcdMembership::GateStatements(context);
	}
	if (auto server = skein::SkeinServer::Get(db)) {
		skein::EtcdMembership::Get(db)->Listening(server->Address(), server->NodeId());
	}
}

//! The settings SetEtcdEndpoints reads: one that changed under a running membership would silently not apply
static void CheckEtcdOption(ClientContext &context, const char *name) {
	if (skein::EtcdMembership::Get(DatabaseInstance::GetDatabase(context))) {
		throw InvalidInputException("%s has to be set before skein_etcd_endpoints: this process uses etcd already "
		                            "(RESET skein_etcd_endpoints, set it, and set the endpoints again)",
		                            name);
	}
}

static void CheckEtcdPrefix(ClientContext &context, SetScope, Value &parameter) {
	CheckEtcdOption(context, "skein_etcd_prefix");
	if (!parameter.IsNull()) {
		skein::NormalizeEtcdPrefix(parameter.ToString());
	}
}

static void CheckEtcdTtl(ClientContext &context, SetScope, Value &parameter) {
	CheckEtcdOption(context, "skein_etcd_ttl");
	if (parameter.IsNull()) {
		return;
	}
	auto ttl = UBigIntValue::Get(parameter);
	if (ttl < skein::MIN_ETCD_TTL_SECONDS || ttl > skein::MAX_ETCD_TTL_SECONDS) {
		throw InvalidInputException("skein_etcd_ttl must be between %llu and %llu seconds", skein::MIN_ETCD_TTL_SECONDS,
		                            skein::MAX_ETCD_TTL_SECONDS);
	}
}

static void CheckEtcdUser(ClientContext &context, SetScope, Value &) {
	CheckEtcdOption(context, "skein_etcd_user");
}

static void CheckEtcdPassword(ClientContext &context, SetScope, Value &) {
	CheckEtcdOption(context, "skein_etcd_password");
}

static void CheckEtcdCaFile(ClientContext &context, SetScope, Value &) {
	CheckEtcdOption(context, "skein_etcd_ca_file");
}

static void CheckEtcdRegister(ClientContext &context, SetScope, Value &) {
	CheckEtcdOption(context, "skein_etcd_register");
}

static void CheckEtcdConfigPrefix(ClientContext &context, SetScope, Value &parameter) {
	CheckEtcdOption(context, "skein_etcd_config_prefix");
	if (!parameter.IsNull() && !StringUtil::Replace(parameter.ToString(), " ", "").empty()) {
		skein::NormalizeEtcdPrefix(parameter.ToString());
	}
}

static void CheckEtcdConfigCache(ClientContext &context, SetScope, Value &) {
	CheckEtcdOption(context, "skein_etcd_config_cache");
}

static void CheckEtcdConfigPoll(ClientContext &context, SetScope, Value &parameter) {
	CheckEtcdOption(context, "skein_etcd_config_poll_ms");
	if (!parameter.IsNull() && UBigIntValue::Get(parameter) < skein::MIN_ETCD_CONFIG_POLL_MS) {
		throw InvalidInputException("skein_etcd_config_poll_ms must be at least %llu", skein::MIN_ETCD_CONFIG_POLL_MS);
	}
}

static void CheckConfigDrift(ClientContext &, SetScope, Value &parameter) {
	auto mode = parameter.IsNull() ? string() : StringUtil::Lower(parameter.ToString());
	if (mode != "report" && mode != "correct") {
		throw InvalidInputException("skein_config_drift must be 'report' or 'correct'");
	}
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

static void CheckCascadesNodeCount(ClientContext &, SetScope, Value &parameter) {
	if (parameter.GetValue<uint64_t>() > skein::CASCADES_MAX_NODES) {
		throw InvalidInputException("skein_cascades_node_count is %llu at most",
		                            static_cast<uint64_t>(skein::CASCADES_MAX_NODES));
	}
}

static void CheckCascadesCostConfig(ClientContext &, SetScope, Value &parameter) {
	auto text = parameter.ToString();
	if (text.empty()) {
		return;
	}
	try {
		skein::cascades::ParseCostConfig(text);
	} catch (const skein::cascades::Error &error) {
		throw InvalidInputException("skein_cascades_cost_config: %s", error.what());
	}
}

static void CheckCascadesStatHints(ClientContext &, SetScope, Value &parameter) {
	auto text = parameter.ToString();
	if (text.empty()) {
		return;
	}
	try {
		skein::cascades::TableStatisticsHints::Parse(text);
	} catch (const skein::cascades::Error &error) {
		throw InvalidInputException("skein_cascades_stat_hints: %s", error.what());
	}
}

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

#ifdef SKEIN_TESTING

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

//! Testing: the most threads this process has had in it at once. A thread stays for a moment while none has had
//! company, so that those that run side by side meet.
static void SkeinTestConcurrentEvaluationsFunction(DataChunk &, ExpressionState &, Vector &result) {
	static std::mutex lock;
	static std::condition_variable met;
	static idx_t inside = 0;
	static idx_t most = 0;
	std::unique_lock<std::mutex> guard(lock);
	inside++;
	most = MaxValue(most, inside);
	met.notify_all();
	met.wait_for(guard, std::chrono::milliseconds(20), [] { return most > 1; });
	inside--;
	result.SetVectorType(VectorType::CONSTANT_VECTOR);
	ConstantVector::GetData<uint64_t>(result)[0] = most;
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

	// Internal: the properties, the memo and the costs of the Cascades optimizer; used by the tests.
	ScalarFunction cascades_selftest("skein_cascades_selftest", {}, LogicalType::VARCHAR,
	                                 SkeinCascadesSelftestFunction);
	cascades_selftest.SetStability(FunctionStability::VOLATILE);
	loader.RegisterFunction(cascades_selftest);

	// Internal: the Cascades search of a case file; used by the tests.
	TableFunction cascades_replay("skein_cascades_replay", {LogicalType::VARCHAR}, CascadesReplayFunction,
	                              CascadesReplayBind, CascadesReplayInit);
	cascades_replay.GetSignature().AddKeywordOnly("stats", LogicalType::VARCHAR, Value("given"));
	loader.RegisterFunction(cascades_replay);

	// Internal: a statement that runs is listed and can be stopped; used by the tests.
	ScalarFunction running_selftest("skein_running_statements_selftest", {LogicalType::VARCHAR}, LogicalType::VARCHAR,
	                                SkeinRunningSelftestFunction);
	running_selftest.SetStability(FunctionStability::VOLATILE);
	loader.RegisterFunction(running_selftest);

	// Internal: writes the certificates the tests of TLS between nodes use into a directory.
	ScalarFunction tls_files("skein_test_tls_files", {LogicalType::VARCHAR}, LogicalType::VARCHAR,
	                         SkeinTestTlsFilesFunction);
	tls_files.SetStability(FunctionStability::VOLATILE);
	loader.RegisterFunction(tls_files);

	// Internal: takes the files of TLS away from the process when a test of TLS ends.
	ScalarFunction forget_tls("skein_test_forget_tls", {}, LogicalType::BOOLEAN, SkeinTestForgetTlsFunction);
	forget_tls.SetStability(FunctionStability::VOLATILE);
	loader.RegisterFunction(forget_tls);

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

	// Internal: evaluated on the workers, shows how many threads a sub-query runs on at once; used by the tests.
	ScalarFunction concurrent("skein_test_concurrent_evaluations", {}, LogicalType::UBIGINT,
	                          SkeinTestConcurrentEvaluationsFunction);
	concurrent.SetStability(FunctionStability::VOLATILE);
	loader.RegisterFunction(concurrent);
#endif

	// Internal: proves the iceberg extension's internal C++ API is compiled in and linked.
	ScalarFunction iceberg_probe("skein_iceberg_link_probe", {}, LogicalType::VARCHAR, SkeinIcebergLinkProbeFunction);
	loader.RegisterFunction(iceberg_probe);

	// Internal: what is kept of the distinct counts that statistics files of Iceberg snapshots state, and how often
	// planning found them there; used by the tests.
	ScalarFunction ndv_cache("skein_iceberg_ndv_cache", {}, LogicalType::VARCHAR, SkeinIcebergNdvCacheFunction);
	ndv_cache.SetStability(FunctionStability::VOLATILE);
	loader.RegisterFunction(ndv_cache);

	// Internal: the estimate of a theta sketch as a statistics file holds it; used by the tests.
	ScalarFunction theta_estimate("skein_theta_sketch_estimate", {LogicalType::BLOB}, LogicalType::DOUBLE,
	                              SkeinThetaSketchEstimateFunction);
	loader.RegisterFunction(theta_estimate);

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
	loader.RegisterFunction(skein::GetRunningStatementsFunction());
	loader.RegisterFunction(skein::GetCancelStatementFunction());
	loader.RegisterFunction(skein::GetMetricsFunction());
	loader.RegisterFunction(skein::GetSessionSettingsFunction());
	loader.RegisterFunction(skein::GetCascadesLastFunction());
#ifdef SKEIN_TESTING
	loader.RegisterFunction(skein::GetCascadesIngestFunction());
#endif
	skein::RegisterWorkerSecretProvider(loader);
	auto &config = DBConfig::GetConfig(loader.GetDatabaseInstance());
	skein::RegisterConnectionPoolCallback(config);
	skein::EtcdMembership::RegisterConfigGate(config);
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
	AddBooleanOption(config, "skein_parquet_value_spans",
	                 "The Cascades optimizer takes a column of whole numbers or dates of Parquet files to have no "
	                 "more distinct values than lie between its least and largest value in the first file",
	                 skein::DEFAULT_PARQUET_VALUE_SPANS);
	AddBooleanOption(config, "skein_copy_success_file",
	                 "A COPY whose files the workers write leaves a _SUCCESS file in its target once every "
	                 "worker has finished",
	                 skein::DEFAULT_COPY_SUCCESS_FILE);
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
	                          "With skein_runtime_filters: how long a stage whose scan a join "
	                          "of another stage filters waits for the stage that sends the join its build side to "
	                          "end, before it runs without the filter",
	                          LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_RUNTIME_FILTER_WAIT_MS));
	AddBooleanOption(config, "skein_late_runtime_filters",
	                 "With skein_runtime_filter_wait_ms: a filter that is complete only after the stage that "
	                 "waited for it ran without it prunes the splits of that stage not handed out yet and "
	                 "filters those its running scans open after; off drops it",
	                 skein::DEFAULT_LATE_RUNTIME_FILTERS);
	config.AddExtensionOption("skein_runtime_filter_max_build_rows",
	                          "With skein_runtime_filters: a stage waits for the filter of a "
	                          "join of another stage only when the join's build side is estimated at no more rows "
	                          "than this; 0: whatever its size",
	                          LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_RUNTIME_FILTER_MAX_BUILD_ROWS));
	config.AddExtensionOption("skein_runtime_filter_bloom_max_bytes",
	                          "With skein_runtime_filters: the largest bloom filter of a key the "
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
	config.AddExtensionOption("skein_cascades_node_count",
	                          "Number of nodes the Cascades optimizer plans for; 0 takes the workers of the session",
	                          LogicalType::UBIGINT, Value::UBIGINT(0), CheckCascadesNodeCount);
	config.AddExtensionOption("skein_cascades_cost_config",
	                          "Cost coefficients of the Cascades optimizer as JSON; empty keeps the defaults",
	                          LogicalType::VARCHAR, Value(""), CheckCascadesCostConfig);
	config.AddExtensionOption("skein_broadcast_row_limit",
	                          "A join with equality keys is shuffled, not broadcast, when the side every node would "
	                          "keep is estimated at more rows than this, unless the other side is more than ten times "
	                          "what all nodes together would keep of it; 0: no limit",
	                          LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_BROADCAST_ROW_LIMIT));
	config.AddExtensionOption("skein_cascades_task_limit",
	                          "Tasks a search of the Cascades optimizer may run; 0 takes the default",
	                          LogicalType::UBIGINT, Value::UBIGINT(0));
	config.AddExtensionOption("skein_cascades_stat_hints",
	                          "Table statistics the Cascades optimizer plans with in place of those of the scans, "
	                          "as JSON by table name (cardinality, avg_row_bytes, column_bytes, distinct_keys); "
	                          "empty plans with what the scans report",
	                          LogicalType::VARCHAR, Value(""), CheckCascadesStatHints);
	AddBooleanOption(config, "skein_force_shuffle_aggregation",
	                 "The Cascades optimizer only considers aggregations that shuffle their rows by the group keys",
	                 false);
	AddBooleanOption(config, "skein_partial_aggregation_before_shuffle",
	                 "The Cascades optimizer considers aggregating on each node before the rows are shuffled", true);
	AddBooleanOption(config, "skein_aggregation_pushdown",
	                 "The Cascades optimizer considers pushing a partial aggregation below a join", true);
	AddBooleanOption(config, "skein_runtime_filter_cost",
	                 "The Cascades optimizer prices a join whose keys filter the scan of its probe side with the "
	                 "rows the filter is estimated to drop",
	                 false);
	AddBooleanOption(config, "skein_cte_stages",
	                 "The body of a materialized CTE whose readers are all in one distributed scan runs as stages of "
	                 "that scan; false brings its rows to this node for them",
	                 true);
	AddBooleanOption(config, "skein_iceberg_bucket_exchange",
	                 "With skein_iceberg_bucket_distribution: a table whose files are in buckets of a column is "
	                 "joined by that column with an input that is not, whose rows an exchange sends to the node "
	                 "that reads the files of their bucket",
	                 true);
	AddBooleanOption(config, "skein_iceberg_bucket_distribution",
	                 "The Cascades optimizer joins and groups Iceberg tables whose files are in the same buckets of "
	                 "a column (bucket[N] partition fields) by that column without an exchange: a node reads whole "
	                 "buckets",
	                 true);
	AddBooleanOption(config, "skein_iceberg_distinct_counts",
	                 "The Cascades optimizer plans with the distinct counts of the statistics file of an Iceberg "
	                 "snapshot (its theta sketches)",
	                 true);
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
	AddBooleanOption(config, "skein_rank_prune",
	                 "A window of one rank(), dense_rank() or row_number() of which a "
	                 "filter or a top-n above keeps the rows up to a rank is first computed by each worker over "
	                 "the rows it has, which keeps those up to that rank before they are exchanged",
	                 skein::DEFAULT_RANK_PRUNE);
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
	config.AddExtensionOption("skein_test_single_node",
	                          "Testing: 'local' runs every SINGLE stage on a worker of this "
	                          "node and 'remote' on another node; empty: on the node its graph id hashes to",
	                          LogicalType::VARCHAR, Value(""), CheckTestSingleNode);
	config.AddExtensionOption("skein_test_filter_report_corrupt",
	                          "Testing: '<filter>:<task>' makes what that task of the stage that collects runtime "
	                          "filter <filter> reports unreadable to the initiator; empty: none is",
	                          LogicalType::VARCHAR, Value(""), CheckTestFilterReportCorrupt);
	config.AddExtensionOption("skein_test_broadcast_hold_bytes",
	                          "Testing: what a task takes of a BROADCAST while it waits for a runtime filter of that "
	                          "side, before the senders wait; 0: 2 GiB",
	                          LogicalType::UBIGINT, Value::UBIGINT(0));
	config.AddExtensionOption("skein_test_build_delay_ms",
	                          "Testing: a stage whose rows give a stage that waits for them a runtime filter is held "
	                          "back this many milliseconds before it ends",
	                          LogicalType::UBIGINT, Value::UBIGINT(0));
	AddBooleanOption(config, "skein_test_no_stand_in_counts",
	                 "Testing only: the Cascades optimizer plans as it did before a key nobody counted had a "
	                 "stand-in for its distinct count (a join of such keys is a cross product), for the tests whose "
	                 "plans were written for that",
	                 false);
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
	struct TlsOption {
		const char *name;
		const char *description;
		set_option_callback_t set;
	};
	const TlsOption tls_options[] = {
	    {"skein_tls_cert_file",
	     "PEM file with the certificate this node presents to the other nodes, followed by those between it and "
	     "the CA. With skein_tls_key_file and skein_tls_ca_file: the connections between nodes use TLS, and "
	     "each end only accepts a peer whose certificate the CA signed. Set the three before skein_port; a "
	     "change applies to new connections",
	     SetTlsCertFile},
	    {"skein_tls_key_file", "PEM file with the private key of the certificate in skein_tls_cert_file",
	     SetTlsKeyFile},
	    {"skein_tls_ca_file",
	     "PEM file with the CA certificate that signed the certificates of the nodes of this cluster: use a CA "
	     "that signs nothing else, any certificate of it is taken for a node",
	     SetTlsCaFile},
	};
	for (auto &tls_option : tls_options) {
		ExtensionOption option(tls_option.description, LogicalType::VARCHAR, tls_option.set, Value(""),
		                       SetScope::GLOBAL, false, false);
		option.supports_session = false;
		config.AddExtensionOption(tls_option.name, std::move(option));
	}
	config.AddExtensionOption("skein_node_id", "Name of this node in a cluster; default node-<port>",
	                          LogicalType::VARCHAR, Value(""));
	config.AddExtensionOption(
	    "skein_port",
	    "Port this node serves sub-queries on; setting it starts the listener, and sets external_threads to 0 "
	    "unless it was set: the threads that drive sub-queries do not work on them, so all of "
	    "threads go to the scheduler",
	    LogicalType::INTEGER, Value(LogicalType::INTEGER), SetSkeinPort, SetScope::GLOBAL);
	// The nodes of the cluster from etcd. Of the process, like the listener: a session cannot have its own, and
	// none of it is sent to the nodes with a session's settings.
	struct EtcdOption {
		const char *name;
		const char *description;
		LogicalType type;
		Value default_value;
		set_option_callback_t set;
	};
	const EtcdOption etcd_options[] = {
	    {"skein_etcd_prefix",
	     "The key of a node in etcd is this and its address; clusters that share an etcd take different ones. Set "
	     "before skein_etcd_endpoints",
	     LogicalType::VARCHAR, Value(skein::DEFAULT_ETCD_PREFIX), CheckEtcdPrefix},
	    {"skein_etcd_user",
	     "User this process authenticates to etcd as; empty: etcd is used without. Set before "
	     "skein_etcd_endpoints",
	     LogicalType::VARCHAR, Value(""), CheckEtcdUser},
	    {"skein_etcd_password", "Password of skein_etcd_user. Set before skein_etcd_endpoints", LogicalType::VARCHAR,
	     Value(""), CheckEtcdPassword},
	    {"skein_etcd_ca_file",
	     "PEM file of the CA the certificate of an https endpoint of etcd must be signed by; empty: the certificate "
	     "is not checked. Set before skein_etcd_endpoints",
	     LogicalType::VARCHAR, Value(""), CheckEtcdCaFile},
	    {"skein_etcd_ttl",
	     "Seconds after which a node that went away without a word is gone from etcd: the time of the lease of its "
	     "key. The lease is kept alive three times in it, and the nodes are read as often while etcd is not watched. "
	     "Set before skein_etcd_endpoints",
	     LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_ETCD_TTL_SECONDS), CheckEtcdTtl},
	    {"skein_etcd_register",
	     "Whether this process registers itself in etcd once it listens (skein_port); false for a session that only "
	     "starts statements and is to run no sub-queries of others. Set before skein_etcd_endpoints",
	     LogicalType::BOOLEAN, Value::BOOLEAN(true), CheckEtcdRegister},
	    {"skein_etcd_config_prefix",
	     "Where in etcd the configuration of the cluster is: settings, extensions, secrets, catalogs, views and "
	     "macros every node applies, and keeps applying as they change. Empty: none is read. Set before "
	     "skein_etcd_endpoints",
	     LogicalType::VARCHAR, Value(""), CheckEtcdConfigPrefix},
	    {"skein_etcd_config_cache",
	     "File this process keeps the last configuration it read from etcd in, and applies at a start while etcd "
	     "cannot be reached; empty: none. Set before skein_etcd_endpoints",
	     LogicalType::VARCHAR, Value(""), CheckEtcdConfigCache},
	    {"skein_etcd_config_poll_ms",
	     "How often this process looks at the configuration: applies again what failed, and asks etcd whether it "
	     "changed while etcd is not watched. Set before skein_etcd_endpoints",
	     LogicalType::UBIGINT, Value::UBIGINT(skein::DEFAULT_ETCD_CONFIG_POLL_MS), CheckEtcdConfigPoll},
	    {"skein_config_drift",
	     "What this node does with a setting of the configuration that was changed on it: 'report' it in "
	     "skein_config_items(), or 'correct' it back",
	     LogicalType::VARCHAR, Value(skein::DEFAULT_CONFIG_DRIFT), CheckConfigDrift},
	    {"skein_config_inline_secrets",
	     "Whether this node takes a secret from the configuration whose credentials are written in etcd as they "
	     "are, rather than as ${env:NAME} or ${file:/path}",
	     LogicalType::BOOLEAN, Value::BOOLEAN(skein::DEFAULT_CONFIG_INLINE_SECRETS), nullptr},
	    {"skein_etcd_endpoints",
	     "Client addresses of an etcd (v3.4 or later), as a comma-separated list of [http://|https://]host:port. "
	     "Setting it makes this process read the nodes of the cluster from etcd, for the statements of sessions "
	     "whose skein_cluster_nodes is empty, and register itself there while it listens. Set the other "
	     "skein_etcd_* settings first",
	     LogicalType::VARCHAR, Value(""), SetEtcdEndpoints},
	};
	for (auto &etcd_option : etcd_options) {
		ExtensionOption option(etcd_option.description, etcd_option.type, etcd_option.set, etcd_option.default_value,
		                       SetScope::GLOBAL, false, false);
		option.supports_session = false;
		config.AddExtensionOption(etcd_option.name, std::move(option));
	}
	loader.RegisterFunction(skein::GetClusterStatusFunction());
	loader.RegisterFunction(skein::GetClusterMembersFunction());
	loader.RegisterFunction(skein::GetEtcdStatusFunction());
	loader.RegisterFunction(skein::GetConfigFunction());
	loader.RegisterFunction(skein::GetConfigStatusFunction());
	loader.RegisterFunction(skein::GetConfigItemsFunction());
	skein::RegisterConfigWriting(loader);
	skein::RegisterDrain(loader);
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
