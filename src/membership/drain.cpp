// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// Draining a node: it leaves without failing what runs on it
//
// skein_drain() makes the node say that it takes no new statements of other nodes: in its key in etcd, which the
// others watch and leave it out of their statements at once, and in the answer to the call a statement asks every
// node with before it starts, which is what nodes of a skein_cluster_nodes list hear. Then it waits until the
// sub-queries the node runs for others have ended. The node goes on serving what it started and its own clients;
// stopping it is the caller's next step. skein_undrain() takes it back.
//===----------------------------------------------------------------------===//

#include "skein/exec/remote_exec.hpp"
#include "skein/exec/statement_admission.hpp"
#include "skein/membership/etcd.hpp"
#include "skein/membership/etcd_config.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension/extension_loader.hpp"

#include <chrono>
#include <thread>

namespace skein {

using namespace duckdb;

namespace {

constexpr idx_t DEFAULT_DRAIN_TIMEOUT_MS = 60000;
//! Statements that asked the node a moment before it drained may still send it their sub-queries: it is held to
//! be empty once it ran none for this long
constexpr int64_t DRAIN_QUIET_MS = 300;

struct DrainData : public TableFunctionData {
	bool drain = true;
	idx_t timeout_ms = DEFAULT_DRAIN_TIMEOUT_MS;
};

struct DrainState : public GlobalTableFunctionState {
	bool done = false;
	vector<Value> row;
};

unique_ptr<FunctionData> DrainBind(TableFunctionBindInput &input, bool drain, vector<LogicalType> &types,
                                   vector<Identifier> &names) {
	auto data = make_uniq<DrainData>();
	data->drain = drain;
	for (auto &named : input.named_parameters) {
		if (named.first.GetIdentifierName() == "timeout_ms" && !named.second.IsNull()) {
			data->timeout_ms = UBigIntValue::Get(named.second);
		}
	}
	names.emplace_back("draining");
	types.push_back(LogicalType::BOOLEAN);
	names.emplace_back("subqueries");
	types.push_back(LogicalType::BIGINT);
	names.emplace_back("statements");
	types.push_back(LogicalType::BIGINT);
	names.emplace_back("waited_ms");
	types.push_back(LogicalType::BIGINT);
	return std::move(data);
}

unique_ptr<FunctionData> DrainBindOn(ClientContext &, TableFunctionBindInput &input, vector<LogicalType> &types,
                                     vector<Identifier> &names) {
	return DrainBind(input, true, types, names);
}

unique_ptr<FunctionData> DrainBindOff(ClientContext &, TableFunctionBindInput &input, vector<LogicalType> &types,
                                      vector<Identifier> &names) {
	return DrainBind(input, false, types, names);
}

unique_ptr<GlobalTableFunctionState> DrainInit(ClientContext &context, TableFunctionInitInput &input) {
	using Clock = std::chrono::steady_clock;
	auto &data = input.bind_data->Cast<DrainData>();
	auto &db = *context.db;
	auto server = SkeinServer::Get(db);
	if (!server) {
		throw InvalidInputException(
		    "skein: this process is no node (skein_port is not set): there is nothing to drain");
	}
	server->counters->draining = data.drain ? 1 : 0;
	if (auto membership = EtcdMembership::Get(db)) {
		membership->SetDraining(data.drain);
	}
	const auto started = Clock::now();
	auto waited = [&]() {
		return std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - started).count();
	};
	if (data.drain) {
		auto quiet_since = Clock::now();
		while (waited() < NumericCast<int64_t>(data.timeout_ms)) {
			if (server->counters->running.load() > 0) {
				quiet_since = Clock::now();
			} else if (Clock::now() - quiet_since >= std::chrono::milliseconds(DRAIN_QUIET_MS)) {
				break;
			}
			context.InterruptCheck();
			std::this_thread::sleep_for(std::chrono::milliseconds(20));
		}
	}
	auto state = make_uniq<DrainState>();
	// (the statements of this node's own clients, of which this is one, are not waited for: they are told)
	state->row = {Value::BOOLEAN(data.drain), Value::BIGINT(server->counters->running.load()),
	              Value::BIGINT(NumericCast<int64_t>(StatementAdmission::Get(db)->Running())), Value::BIGINT(waited())};
	return std::move(state);
}

void DrainFunction(ClientContext &, TableFunctionInput &data, DataChunk &output) {
	auto &state = data.global_state->Cast<DrainState>();
	if (state.done) {
		output.SetChildCardinality(0);
		return;
	}
	state.done = true;
	for (idx_t column = 0; column < output.ColumnCount(); column++) {
		output.data[column].SetValue(0, state.row[column]);
	}
	output.SetChildCardinality(1);
}

} // namespace

void RegisterDrain(ExtensionLoader &loader) {
	TableFunction drain("skein_drain", {}, DrainFunction, DrainBindOn, DrainInit);
	drain.GetSignature().AddKeywordOnly("timeout_ms", LogicalType::UBIGINT, Value::UBIGINT(DEFAULT_DRAIN_TIMEOUT_MS));
	loader.RegisterFunction(drain);
	loader.RegisterFunction(TableFunction("skein_undrain", {}, DrainFunction, DrainBindOff, DrainInit));
}

} // namespace skein
