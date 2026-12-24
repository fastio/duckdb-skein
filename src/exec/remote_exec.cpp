// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/rpc/rpc_tls.hpp"
#include "skein/exec/remote_exec.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/database.hpp"

#include "skein/errors.hpp"
#include "skein/exec/exchange.hpp"
#include "skein/exec/rpc_worker.hpp"
#include "skein/exec/stage_driver.hpp"
#include "skein/exec/statement_admission.hpp"
#include "skein/rpc/rpc_server.hpp"

namespace skein {

using namespace duckdb;

idx_t SenderWindow(idx_t window_bytes, idx_t receiver_limit_bytes, idx_t senders) {
	if (senders == 0) {
		return window_bytes;
	}
	auto share = MaxValue<idx_t>(receiver_limit_bytes / senders, DEFAULT_FRAME_BYTES);
	return MinValue<idx_t>(window_bytes, share);
}

vector<std::pair<string, int64_t>> ServerCounters::Snapshot() const {
	return {{"draining", draining},
	        {"running", running},
	        {"completed", completed},
	        {"failed", failed},
	        {"cancelled", cancelled},
	        {"queued", queued},
	        {"queued_total", queued_total},
	        {"queue_wait_us", queue_wait_us},
	        {"max_cancel_us", max_cancel_us},
	        {"task_requests", task_requests},
	        {"task_wait_us", task_wait_us},
	        {"max_task_wait_us", max_task_wait_us},
	        {"scan_idle_us", scan_idle_us},
	        {"secret_renewals", secret_renewals},
	        {"data_batches", data_batches},
	        {"data_chunks", data_chunks},
	        {"data_compressed_batches", data_compressed_batches},
	        {"data_raw_bytes", data_raw_bytes},
	        {"data_wire_bytes", data_wire_bytes},
	        {"data_serialize_us", data_serialize_ns / 1000},
	        {"data_compress_us", data_compress_ns / 1000},
	        {"exchange_open", exchange_open},
	        {"exchange_rows_out", exchange_rows_out},
	        {"exchange_rows_in", exchange_rows_in},
	        {"stage_threads_peak", stage_threads_peak},
	        {"stage_driver_threads", stage_driver_threads},
	        {"stages_running", stages_running},
	        {"admission_retries", admission_retries},
	        {"statements_running", statements_running},
	        {"statements_queued", statements_queued},
	        {"statements_queued_total", statements_queued_total},
	        {"swallowed_errors", SwallowedErrors()}};
}

void ServerCounters::AddStageThreads(int64_t delta) {
	auto now = stage_threads += delta;
	auto peak = stage_threads_peak.load();
	while (now > peak && !stage_threads_peak.compare_exchange_weak(peak, now)) {
	}
}

vector<string> ServerCounters::Names() {
	vector<string> names;
	for (auto &counter : ServerCounters().Snapshot()) {
		names.push_back(counter.first);
	}
	return names;
}

WireCompression ParseWireCompression(const string &value) {
	auto name = StringUtil::Lower(value);
	if (name == "auto") {
		return WireCompression::AUTO;
	}
	if (name == "lz4") {
		return WireCompression::LZ4;
	}
	if (name == "none") {
		return WireCompression::NONE;
	}
	throw InvalidInputException("skein_wire_compression must be auto, lz4 or none, not '%s'", value);
}

SkeinServer::SkeinServer(DatabaseInstance &db_p, const string &address, int port, string node_id_p)
    : counters(make_shared_ptr<ServerCounters>()), exchanges(ExchangeRegistry::Get(db_p)),
      driver(StageDriver::Get(db_p)), db(db_p), node_id(std::move(node_id_p)) {
	if (node_id.empty() && port != 0) {
		node_id = "node-" + std::to_string(port);
	}
	auto status = [this]() {
		return Counters();
	};
	// (as RpcServer reads them when it starts, right below)
	tls = ClusterTls::Get() && ClusterTls::Get()->Any();
	if (!node_id.empty()) {
		host = make_shared_ptr<SubqueryHost>(db, node_id, counters);
		rpc = make_uniq<RpcServer>(db, address, port, node_id, status, nullptr, host);
		return;
	}
	// Named after the port it gets: nobody knows that port before it is named, so no call comes in between.
	rpc = make_uniq<RpcServer>(db, address, port, node_id, status);
	node_id = "node-" + std::to_string(rpc->Port());
	host = make_shared_ptr<SubqueryHost>(db, node_id, counters);
	rpc->Serve(node_id, host);
}

vector<std::pair<string, int64_t>> SkeinServer::Counters() {
	counters->exchange_open = NumericCast<int64_t>(exchanges->Size());
	counters->stage_driver_threads = NumericCast<int64_t>(StageDriver::Get(db)->ThreadCount());
	auto admission = StatementAdmission::Get(db);
	counters->statements_running = NumericCast<int64_t>(admission->Running());
	counters->statements_queued = NumericCast<int64_t>(admission->Queued());
	counters->statements_queued_total = NumericCast<int64_t>(admission->QueuedTotal());
	return counters->Snapshot();
}

SkeinServer::~SkeinServer() {
	// The sub-queries end and their calls are answered first: stopping the server waits for every call.
	host->Stop();
	rpc.reset();
}

string SkeinServer::Address() const {
	return rpc->Address();
}

shared_ptr<SkeinServer> SkeinServer::Get(DatabaseInstance &db) {
	return db.GetObjectCache().Get<SkeinServer>(ObjectType());
}

int SkeinServer::Port() const {
	return rpc->Port();
}

} // namespace skein
