// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/rpc/cluster_status.hpp"

#include "skein/exec/remote_exec.hpp"
#include "skein/membership/nodes.hpp"
#include "skein/rpc/node_health.hpp"
#include "skein/rpc/rpc_channels.hpp"
#include "skein/rpc/protocol.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/main/client_context.hpp"

#include "skein_rpc.pb.h"

namespace skein {

using namespace duckdb;

namespace {

struct ClusterStatusState : public GlobalTableFunctionState {
	vector<vector<Value>> rows;
	idx_t next = 0;
};

unique_ptr<FunctionData> ClusterStatusBind(ClientContext &, TableFunctionBindInput &, vector<LogicalType> &types,
                                           vector<Identifier> &names) {
	child_list_t<LogicalType> columns {
	    {"address", LogicalType::VARCHAR},       {"reachable", LogicalType::BOOLEAN},
	    {"node_id", LogicalType::VARCHAR},       {"error", LogicalType::VARCHAR},
	    {"skein_version", LogicalType::VARCHAR}, {"duckdb_version", LogicalType::VARCHAR},
	    {"duckdb_build", LogicalType::VARCHAR},  {"same_build", LogicalType::BOOLEAN}};
	for (auto &counter : ServerCounters::Names()) {
		columns.emplace_back(counter, LogicalType::BIGINT);
	}
	for (auto &column : columns) {
		names.emplace_back(column.first);
		types.push_back(column.second);
	}
	return make_uniq<TableFunctionData>();
}

unique_ptr<GlobalTableFunctionState> ClusterStatusInit(ClientContext &context, TableFunctionInitInput &) {
	auto state = make_uniq<ClusterStatusState>();
	auto counters = ServerCounters::Names();
	constexpr idx_t FIRST_COUNTER = 8;
	for (auto &node : ClusterNodes(context)) {
		auto address = node.ToString();
		vector<Value> row {Value(address),
		                   Value::BOOLEAN(false),
		                   Value(LogicalType::VARCHAR),
		                   Value(LogicalType::VARCHAR),
		                   Value(LogicalType::VARCHAR),
		                   Value(LogicalType::VARCHAR),
		                   Value(LogicalType::VARCHAR),
		                   Value(LogicalType::BOOLEAN)};
		row.resize(FIRST_COUNTER + counters.size(), Value(LogicalType::BIGINT));
		try {
			auto channel = ChannelCache::Get(address, ChannelKind::CONTROL);
			rpc::SkeinService_Stub stub(channel.get());
			brpc::Controller cntl;
			PrepareCall(cntl, RPC_STATUS_TIMEOUT_MS);
			rpc::StatusRequest request;
			rpc::StatusResponse response;
			stub.Status(&cntl, &request, &response, nullptr);
			if (cntl.Failed()) {
				throw IOException(CallError(cntl, address));
			}
			NodeHealth::Instance().Succeeded(address);
			// Any build answers Status: one that differs from this one is reachable, and named, but not the same.
			NodeBuild peer;
			peer.protocol_version = response.protocol_version();
			peer.duckdb_version = response.duckdb_version();
			peer.duckdb_source_id = response.duckdb_source_id();
			peer.skein_version = response.skein_version();
			peer.node_id = response.node_id();
			row[1] = Value::BOOLEAN(true);
			row[2] = Value(peer.node_id);
			row[4] = Value(peer.skein_version);
			row[5] = Value(peer.duckdb_version);
			row[6] = Value(peer.duckdb_source_id);
			auto mismatch = BuildMismatch(peer);
			row[7] = Value::BOOLEAN(mismatch.empty());
			if (!mismatch.empty()) {
				row[3] = Value("skein: node " + address + " runs a different build and is not used: " + mismatch);
			}
			for (auto &counter : response.counters()) {
				for (idx_t i = 0; i < counters.size(); i++) {
					if (counters[i] == counter.name()) {
						row[FIRST_COUNTER + i] = Value::BIGINT(counter.value());
					}
				}
			}
		} catch (std::exception &ex) {
			auto error = ErrorData(ex).RawMessage();
			NodeHealth::Instance().Failed(address, error);
			row[3] = Value(error);
		}
		state->rows.push_back(std::move(row));
	}
	return std::move(state);
}

void ClusterStatusFunction(ClientContext &, TableFunctionInput &data, DataChunk &output) {
	auto &state = data.global_state->Cast<ClusterStatusState>();
	idx_t count = 0;
	for (; state.next < state.rows.size() && count < STANDARD_VECTOR_SIZE; state.next++, count++) {
		for (idx_t column = 0; column < output.ColumnCount(); column++) {
			output.data[column].SetValue(count, state.rows[state.next][column]);
		}
	}
	output.SetChildCardinality(count);
}

} // namespace

TableFunction GetClusterStatusFunction() {
	return TableFunction("skein_cluster_status", {}, ClusterStatusFunction, ClusterStatusBind, ClusterStatusInit);
}

} // namespace skein
