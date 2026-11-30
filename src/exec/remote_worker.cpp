#include "skein/exec/remote_worker.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/main/client_context.hpp"

#include "skein/exec/remote_exec.hpp"
#include "skein/exec/rpc_worker.hpp"
#include "skein/exec/worker_stream.hpp"
#include "skein/planner/runtime_filter.hpp"
#include "skein/rpc/node_health.hpp"
#include "skein/rpc/rpc_channels.hpp"
#include "skein/rpc/protocol.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/main/database.hpp"

#include "skein_rpc.pb.h"

#include <brpc/channel.h>
#include <brpc/controller.h>

#include <chrono>

namespace skein {

using namespace duckdb;

//===--------------------------------------------------------------------===//
// ProbeNodes
//===--------------------------------------------------------------------===//
vector<NodeStatus> ProbeNodes(ClientContext &, const vector<NodeAddress> &addresses) {
	struct Probe {
		//! Held until the call has ended
		shared_ptr<brpc::Channel> channel;
		brpc::Controller cntl;
		rpc::StatusRequest request;
		rpc::StatusResponse response;
		bool called = false;
	};
	vector<NodeStatus> result(addresses.size());
	vector<unique_ptr<Probe>> probes(addresses.size());
	auto &health = NodeHealth::Instance();
	for (idx_t i = 0; i < addresses.size(); i++) {
		auto &status = result[i];
		status.address = addresses[i];
		auto name = addresses[i].ToString();
		if (health.ShouldSkip(name)) {
			auto last = health.LastError(name);
			status.error = "skein: node " + name + " failed a moment ago and is not asked again yet" +
			               (last.empty() ? string() : ": " + last);
			continue;
		}
		try {
			auto probe = make_uniq<Probe>();
			probe->channel = ChannelCache::Get(name, ChannelKind::CONTROL);
			PrepareCall(probe->cntl, RPC_STATUS_TIMEOUT_MS);
			rpc::SkeinService_Stub stub(probe->channel.get());
			stub.Status(&probe->cntl, &probe->request, &probe->response, brpc::DoNothing());
			probe->called = true;
			probes[i] = std::move(probe);
		} catch (std::exception &ex) {
			status.error = ErrorData(ex).RawMessage();
			health.Failed(name, status.error);
		}
	}
	// (every call is under way before the first is waited for)
	for (auto &probe : probes) {
		if (probe) {
			brpc::Join(probe->cntl.call_id());
		}
	}
	for (idx_t i = 0; i < addresses.size(); i++) {
		auto &probe = probes[i];
		if (!probe) {
			continue;
		}
		auto &status = result[i];
		auto name = addresses[i].ToString();
		if (probe->cntl.Failed()) {
			status.error = CallError(probe->cntl, name);
			health.Failed(name, status.error);
			continue;
		}
		health.Succeeded(name);
		NodeBuild peer;
		peer.protocol_version = probe->response.protocol_version();
		peer.duckdb_version = probe->response.duckdb_version();
		peer.duckdb_source_id = probe->response.duckdb_source_id();
		peer.skein_version = probe->response.skein_version();
		peer.node_id = probe->response.node_id();
		status.node_id = peer.node_id;
		auto mismatch = BuildMismatch(peer);
		if (!mismatch.empty()) {
			status.error = "skein: node " + name + " runs a different build and is not used: " + mismatch +
			               ". Every node of a query runs the build of its initiator";
		}
	}
	return result;
}

//===--------------------------------------------------------------------===//
// PingNodes
//===--------------------------------------------------------------------===//
void PingCancel::Cancel() {
	vector<uint64_t> give_up;
	{
		lock_guard<mutex> guard(lock);
		cancelled = true;
		give_up.swap(calls);
	}
	for (auto call : give_up) {
		brpc::StartCancel(brpc::CallId {call});
	}
}

vector<string> PingNodes(const vector<string> &addresses, int timeout_ms, PingCancel *cancel) {
	struct Ping {
		//! Held until the call has ended
		shared_ptr<brpc::Channel> channel;
		brpc::Controller cntl;
		rpc::StatusRequest request;
		rpc::StatusResponse response;
	};
	vector<string> errors(addresses.size());
	vector<unique_ptr<Ping>> pings(addresses.size());
	for (idx_t i = 0; i < addresses.size(); i++) {
		try {
			auto ping = make_uniq<Ping>();
			ping->channel = ChannelCache::Get(addresses[i], ChannelKind::CONTROL);
			PrepareCall(ping->cntl, timeout_ms);
			if (cancel) {
				lock_guard<mutex> guard(cancel->lock);
				if (cancel->cancelled) {
					errors[i] = "skein: the scan ended";
					continue;
				}
				cancel->calls.push_back(ping->cntl.call_id().value);
			}
			rpc::SkeinService_Stub stub(ping->channel.get());
			stub.Status(&ping->cntl, &ping->request, &ping->response, brpc::DoNothing());
			pings[i] = std::move(ping);
		} catch (std::exception &ex) {
			errors[i] = ErrorData(ex).RawMessage();
		}
	}
	// (every call is under way before the first is waited for)
	for (auto &ping : pings) {
		if (ping) {
			brpc::Join(ping->cntl.call_id());
		}
	}
	if (cancel) {
		lock_guard<mutex> guard(cancel->lock);
		cancel->calls.clear();
	}
	for (idx_t i = 0; i < addresses.size(); i++) {
		if (pings[i] && pings[i]->cntl.Failed()) {
			errors[i] = CallError(pings[i]->cntl, addresses[i]);
		}
	}
	return errors;
}

//===--------------------------------------------------------------------===//
// ScanEndpoint / ScanRegistry
//===--------------------------------------------------------------------===//
ScanEndpoint::ScanEndpoint(shared_ptr<SplitDistributor> distributor_p, shared_ptr<SplitService> service_p,
                           shared_ptr<SecretSource> secrets_p, FilterReportCallback on_filter_p,
                           StageEndCallback on_stage_end_p, TopNReportCallback on_topn_p)
    : distributor(std::move(distributor_p)), service(std::move(service_p)), secrets(std::move(secrets_p)),
      on_filter(std::move(on_filter_p)), on_stage_end(std::move(on_stage_end_p)), on_topn(std::move(on_topn_p)) {
}

void ScanEndpoint::ReportTopN(const string &, idx_t stage, const string &bound) {
	if (on_topn) {
		on_topn(stage, bound);
	}
}

void ScanEndpoint::ReportStageEnd(const string &, idx_t stage, idx_t task) {
	if (on_stage_end) {
		on_stage_end(stage, task);
	}
}

void ScanEndpoint::ReportFilter(const string &, idx_t filter, idx_t task, const string &values) {
	if (on_filter) {
		on_filter(filter, task, values);
	}
}

void ScanEndpoint::RequestSplits(const string &worker_id, const string &scan_id, idx_t count, SplitAnswer done) {
	service->Request(worker_id, scan_id, count, std::move(done));
}

void ScanEndpoint::Progress(const string &worker_id, const string &scan_id, idx_t rows, idx_t bytes,
                            idx_t output_rows) {
	distributor->OnNodeRead(worker_id, scan_id, rows, bytes, output_rows);
}

void ScanEndpoint::RenewSecret(const string &type, const string &name, const string &fingerprint,
                               std::function<void(const string &secret, const string &error)> done) {
	auto source = secrets;
	service->Post([source, type, name, fingerprint, done](bool run) {
		if (!run || !source) {
			done(string(), "skein: the scan is over");
			return;
		}
		string encoded;
		string error;
		try {
			encoded = EncodeSecret(source->Renew(type, name, fingerprint));
		} catch (std::exception &ex) {
			error = ErrorData(ex).RawMessage();
		}
		done(encoded, error);
	});
}

shared_ptr<ScanRegistry> ScanRegistry::Get(DatabaseInstance &db) {
	auto result = db.GetObjectCache().GetOrCreate<ScanRegistry>(ObjectType());
	if (!result) {
		throw InternalException("skein: the object cache holds something else under \"%s\"", ObjectType());
	}
	return result;
}

void ScanRegistry::Register(const string &query_id, shared_ptr<ScanEndpoint> endpoint) {
	lock_guard<mutex> guard(lock);
	scans[query_id] = std::move(endpoint);
}

void ScanRegistry::Unregister(const string &query_id) {
	shared_ptr<ScanEndpoint> gone;
	{
		lock_guard<mutex> guard(lock);
		auto entry = scans.find(query_id);
		if (entry == scans.end()) {
			return;
		}
		gone = std::move(entry->second);
		scans.erase(entry);
	}
}

shared_ptr<ScanEndpoint> ScanRegistry::Find(const string &query_id) {
	lock_guard<mutex> guard(lock);
	auto entry = scans.find(query_id);
	return entry == scans.end() ? nullptr : entry->second;
}

//===--------------------------------------------------------------------===//
// RemoteWorker
//===--------------------------------------------------------------------===//
struct RemoteWorker::ExecCall : public google::protobuf::Closure {
	RemoteWorker *worker = nullptr;
	string address;
	//! Held until the call's completion callback has run
	shared_ptr<brpc::Channel> channel;
	brpc::Controller cntl;
	rpc::ExecRequest request;
	rpc::ExecResponse response;

	void Run() override {
		unique_ptr<ExecCall> self(this);
		worker->Answered(*this);
	}
};

namespace {

//! A call nobody waits for: it owns itself
struct CancelCall : public google::protobuf::Closure {
	//! Held until the call's completion callback has run
	shared_ptr<brpc::Channel> channel;
	brpc::Controller cntl;
	rpc::CancelRequest request;
	rpc::CancelResponse response;

	void Run() override {
		delete this;
	}
};

//! A call nobody waits for: it owns itself
struct ReleaseCall : public google::protobuf::Closure {
	//! Held until the call's completion callback has run
	shared_ptr<brpc::Channel> channel;
	brpc::Controller cntl;
	rpc::ReleaseRequest request;
	rpc::ReleaseResponse response;

	void Run() override {
		delete this;
	}
};

//! A StopStages nobody waits for: it owns itself. When it fails, the sub-query is cancelled: it would otherwise run
//! on for a reader that is gone.
struct StopCall : public google::protobuf::Closure {
	shared_ptr<brpc::Channel> channel;
	brpc::Controller cntl;
	rpc::StopRequest request;
	rpc::StopResponse response;
	string address;

	void Run() override {
		unique_ptr<StopCall> self(this);
		if (cntl.Failed()) {
			CancelRemoteSubquery(address, request.subquery_id());
		}
	}
};

void SendCancel(const string &address, const string &subquery_id) {
	CancelRemoteSubquery(address, subquery_id);
}

//! The call never reached the node: another one may run the sub-query without anything to give back
bool NotReached(const brpc::Controller &cntl) {
	switch (cntl.ErrorCode()) {
	case ECONNREFUSED:
	case EHOSTUNREACH:
	case ENETUNREACH:
	case EHOSTDOWN:
		return true;
	default:
		return false;
	}
}

} // namespace

string RemoteSubqueryId(const string &query_id, idx_t slot, const string &worker_id) {
	return query_id + "/" + std::to_string(slot) + "/" + worker_id;
}

void CancelRemoteSubquery(const string &address, const string &subquery_id) {
	try {
		auto channel = ChannelCache::Get(address, ChannelKind::CONTROL);
		auto call = new CancelCall();
		call->channel = channel;
		call->request.set_subquery_id(subquery_id);
		PrepareCall(call->cntl, RPC_STATUS_TIMEOUT_MS);
		rpc::SkeinService_Stub stub(channel.get());
		stub.CancelSubquery(&call->cntl, &call->request, &call->response, call);
	} catch (std::exception &) {
		// a node that cannot be reached runs nothing for anyone
	}
}

bool PrepareSubqueries(const vector<PrepareTarget> &targets, string &error_type, string &error, bool &busy) {
	struct Call {
		//! Held until the call has ended
		shared_ptr<brpc::Channel> channel;
		brpc::Controller cntl;
		rpc::PrepareRequest request;
		rpc::PrepareResponse response;
	};
	vector<unique_ptr<Call>> calls(targets.size());
	vector<string> errors(targets.size());
	vector<string> types(targets.size());
	for (idx_t i = 0; i < targets.size(); i++) {
		auto &target = targets[i];
		try {
			auto call = make_uniq<Call>();
			call->channel = ChannelCache::Get(target.address, ChannelKind::CONTROL);
			call->request.set_subquery_id(target.subquery_id);
			call->request.set_worker_id(target.worker_id);
			call->cntl.request_attachment().append(target.request);
			PrepareCall(call->cntl, RPC_STATUS_TIMEOUT_MS);
			rpc::SkeinService_Stub stub(call->channel.get());
			stub.PrepareSubquery(&call->cntl, &call->request, &call->response, brpc::DoNothing());
			calls[i] = std::move(call);
		} catch (std::exception &ex) {
			types[i] = EnumUtil::ToString(ExceptionType::IO);
			errors[i] = ErrorData(ex).RawMessage();
		}
	}
	// (every call is under way before the first is waited for)
	for (auto &call : calls) {
		if (call) {
			brpc::Join(call->cntl.call_id());
		}
	}
	bool all = true;
	busy = false;
	bool only_busy = true;
	for (idx_t i = 0; i < targets.size(); i++) {
		auto &call = calls[i];
		if (call && call->cntl.Failed()) {
			types[i] = EnumUtil::ToString(ExceptionType::IO);
			errors[i] = CallError(call->cntl, targets[i].address);
		} else if (call && call->response.has_error_type()) {
			types[i] = call->response.error_type();
			errors[i] = call->response.error();
		}
		if (errors[i].empty()) {
			continue;
		}
		const bool no_place = call && !call->cntl.Failed() && IsNoPlaceError(errors[i]);
		only_busy = only_busy && no_place;
		if (all) {
			all = false;
			error_type = types[i];
			error = errors[i];
		}
	}
	busy = !all && only_busy;
	if (!all) {
		for (idx_t i = 0; i < targets.size(); i++) {
			// (a call that failed may still have reached its node)
			if (calls[i] && (errors[i].empty() || calls[i]->cntl.Failed())) {
				CancelRemoteSubquery(targets[i].address, targets[i].subquery_id);
			}
		}
	}
	return all;
}

RemoteWorker::RemoteWorker(NodeStatus node, vector<NodeStatus> nodes_p, idx_t max_takeovers_p, string query_id_p,
                           idx_t slot_p, string request_p, shared_ptr<GatherStream> stream_p,
                           shared_ptr<SplitDistributor> distributor_p)
    : nodes(std::move(nodes_p)), max_takeovers(max_takeovers_p), query_id(std::move(query_id_p)), slot(slot_p),
      request(std::move(request_p)), stream(std::move(stream_p)), distributor(std::move(distributor_p)) {
	current = nodes.size();
	for (idx_t i = 0; i < nodes.size(); i++) {
		if (nodes[i].address.ToString() == node.address.ToString()) {
			current = i;
		}
	}
	if (current == nodes.size()) {
		nodes.push_back(node);
	}
	worker_id = node.node_id;
	ExecCall *call;
	{
		lock_guard<mutex> guard(lock);
		call = Prepare(current);
	}
	Issue(call);
}

RemoteWorker::~RemoteWorker() {
	Wait();
}

void RemoteWorker::Wait() {
	unique_lock<mutex> guard(lock);
	ended_changed.wait(guard, [&]() { return ended; });
}

bool RemoteWorker::WaitUntil(std::chrono::steady_clock::time_point until) {
	unique_lock<mutex> guard(lock);
	return ended_changed.wait_until(guard, until, [&]() { return ended; });
}

string RemoteWorker::NodeId() {
	lock_guard<mutex> guard(lock);
	return worker_id;
}

vector<string> RemoteWorker::Lost() {
	lock_guard<mutex> guard(lock);
	return lost;
}

string RemoteWorker::Address() {
	lock_guard<mutex> guard(lock);
	return ended ? string() : nodes[current].address.ToString();
}

void RemoteWorker::Abandon(const string &address, const string &error) {
	string id;
	uint64_t call;
	{
		lock_guard<mutex> guard(lock);
		// (a sub-query that has moved to another node since is not the one that does not answer)
		if (ended || cancelled || !abandoned.empty() || nodes[current].address.ToString() != address) {
			return;
		}
		abandoned = error;
		id = subquery_id;
		call = call_id;
	}
	// The node may only be held up: it stops the sub-query when it gets to read this. Giving up the call ends it
	// here as a call that failed, which is what decides whether another node runs the sub-query again.
	SendCancel(address, id);
	brpc::StartCancel(brpc::CallId {call});
}

void RemoteWorker::ReleaseStage(idx_t stage, shared_ptr<const TableFilterSet> filters) {
	SendRelease(stage, filters, false);
}

void RemoteWorker::BoundTopN(idx_t stage, shared_ptr<const TableFilterSet> filters) {
	if (filters && filters->HasFilters()) {
		SendRelease(stage, filters, true);
	}
}

void RemoteWorker::SendRelease(idx_t stage, const shared_ptr<const TableFilterSet> &filters, bool topn) {
	string address;
	string id;
	{
		lock_guard<mutex> guard(lock);
		if (cancelled || ended) {
			return;
		}
		address = nodes[current].address.ToString();
		id = subquery_id;
	}
	try {
		auto channel = ChannelCache::Get(address, ChannelKind::CONTROL);
		auto call = new ReleaseCall();
		call->channel = channel;
		call->request.set_subquery_id(id);
		call->request.set_stage(stage);
		if (topn) {
			call->request.set_topn(true);
		}
		if (filters && filters->HasFilters()) {
			call->cntl.request_attachment().append(EncodeFilters(*filters));
		}
		PrepareCall(call->cntl, RPC_STATUS_TIMEOUT_MS);
		rpc::SkeinService_Stub stub(channel.get());
		stub.ReleaseStage(&call->cntl, &call->request, &call->response, call);
	} catch (std::exception &) {
		// (the node lets the stage run by itself in a while)
	}
}

void RemoteWorker::StopStages(const vector<idx_t> &stages) {
	string address;
	string id;
	{
		lock_guard<mutex> guard(lock);
		if (cancelled || ended) {
			return;
		}
		address = nodes[current].address.ToString();
		id = subquery_id;
	}
	shared_ptr<brpc::Channel> channel;
	try {
		channel = ChannelCache::Get(address, ChannelKind::CONTROL);
	} catch (std::exception &) {
		CancelRemoteSubquery(address, id);
		return;
	}
	auto call = new StopCall();
	call->channel = channel;
	call->address = address;
	call->request.set_subquery_id(id);
	for (auto stage : stages) {
		call->request.add_stages(stage);
	}
	PrepareCall(call->cntl, RPC_STATUS_TIMEOUT_MS);
	rpc::SkeinService_Stub stub(channel.get());
	stub.StopStages(&call->cntl, &call->request, &call->response, call);
}

RemoteWorker::ExecCall *RemoteWorker::Prepare(idx_t candidate) {
	current = candidate;
	auto &node = nodes[candidate];
	subquery_id = RemoteSubqueryId(query_id, slot, worker_id);
	stream->NameSender(subquery_id, worker_id, slot);
	auto call = new ExecCall();
	call->worker = this;
	call->address = node.address.ToString();
	call->request.set_subquery_id(subquery_id);
	call->request.set_worker_id(worker_id);
	call->cntl.request_attachment().append(request);
	// the call lasts as long as the sub-query; keepalive notices a node that vanished
	PrepareCall(call->cntl, -1);
	call_id = call->cntl.call_id().value;
	return call;
}

void RemoteWorker::Issue(ExecCall *call) {
	// (an early failure answers the call on this thread, before this returns)
	try {
		call->channel = ChannelCache::Get(call->address, ChannelKind::DATA);
	} catch (std::exception &ex) {
		call->cntl.SetFailed(EHOSTUNREACH, "%s", ErrorData(ex).RawMessage().c_str());
		call->Run();
		return;
	}
	// (the call may be answered, and gone, before the stub returns)
	auto channel = call->channel;
	rpc::SkeinService_Stub stub(channel.get());
	stub.ExecSubquery(&call->cntl, &call->request, &call->response, call);
}

void RemoteWorker::Cancel() {
	string address;
	string id;
	uint64_t call;
	{
		lock_guard<mutex> guard(lock);
		if (cancelled || ended) {
			cancelled = true;
			return;
		}
		cancelled = true;
		address = nodes[current].address.ToString();
		id = subquery_id;
		call = call_id;
	}
	// (the node stops on CancelSubquery; giving up the call alone would not tell it)
	SendCancel(address, id);
	brpc::StartCancel(brpc::CallId {call});
}

bool RemoteWorker::TakeOver(string &failures) {
	// Another node of the scan if one answers, else this one again (its process may be alive).
	while (tried < nodes.size()) {
		tried++;
		auto candidate = (current + 1) % nodes.size();
		current = candidate;
		auto name = nodes[candidate].address.ToString();
		if (!nodes[candidate].error.empty()) {
			continue;
		}
		if (NodeHealth::Instance().ShouldSkip(name)) {
			failures += (failures.empty() ? "" : "; ") + name + " failed a moment ago";
			continue;
		}
		return true;
	}
	return false;
}

void RemoteWorker::Answered(ExecCall &call) {
	WorkerEvent end;
	ExecCall *next = nullptr;
	{
		unique_lock<mutex> guard(lock);
		end.node_id = worker_id;
		end.kind = WorkerEventKind::EXCEPTION;
		end.exception_type = EnumUtil::ToString(ExceptionType::IO);
		if (!call.cntl.Failed()) {
			auto &response = call.response;
			NodeHealth::Instance().Succeeded(call.address);
			rows = response.rows();
			exchange_rows_out = response.exchange_rows_out();
			exchange_rows_in = response.exchange_rows_in();
			vector<StageRows> stage_rows;
			for (auto &stage : response.stages()) {
				StageRows exchanged;
				exchanged.out = stage.rows_out();
				exchanged.in = stage.rows_in();
				exchanged.bytes_out = stage.bytes_out();
				exchanged.spill_bytes = stage.spill_bytes();
				exchanged.late_filter_splits = stage.late_filter_splits();
				exchanged.topn_filter_splits = stage.topn_filter_splits();
				exchanged.stopped = stage.stopped();
				if (stage.has_start_connect_us()) {
					exchanged.has_start = true;
					exchanged.start.connect_us = stage.start_connect_us();
					exchanged.start.session_us = stage.start_session_us();
					exchanged.start.plan_us = stage.start_plan_us();
					exchanged.start.join_filter_us = stage.start_join_filter_us();
					exchanged.start.physical_us = stage.start_physical_us();
					exchanged.start.exec_us = stage.start_exec_us();
				}
				stage_rows.push_back(exchanged);
			}
			SetStages(std::move(stage_rows));
			SetPeakMemoryBytes(response.peak_memory_bytes());
			for (auto &read : response.reads()) {
				distributor->OnNodeRead(worker_id, read.scan_id(), read.rows(), read.bytes(), read.output_rows());
				if (read.has_runtime_filters()) {
					distributor->OnNodeFiltered(worker_id, read.scan_id(), read.runtime_filters());
				}
			}
			if (response.has_error_type()) {
				end.exception_type = response.error_type();
				end.message = response.error();
			} else {
				end.kind = WorkerEventKind::END_OF_STREAM;
			}
		} else if (cancelled) {
			end.exception_type = "INTERRUPT";
			end.message = "Interrupted!";
		} else {
			// (given up on a node that stopped answering: that is why, not the call that was cancelled for it)
			auto error = abandoned.empty() ? CallError(call.cntl, call.address) : abandoned;
			abandoned.clear();
			NodeHealth::Instance().Failed(call.address, error);
			auto reached = !NotReached(call.cntl);
			// The node is lost. Before any of its rows were read it has left nothing here: what it was handed is
			// given out again and a node of the scan runs the sub-query once more for whatever is left.
			if (!reached && tried > 0) {
				// a node chosen to take over could not be reached: the next one is tried
				string failures = call.address + ": " + error;
				if (TakeOver(failures)) {
					worker_id = nodes[current].node_id + "~" + std::to_string(lost.size());
					next = Prepare(current);
				}
				end.message = "skein: lost the connection to worker " + lost.back() +
				              "; no node could run its splits again (" + failures + ")";
			} else {
				end.message = "skein: lost the connection to worker " + worker_id + " (" + error + ")";
				if (takeovers < max_takeovers && stream->ForgetIfUndelivered(subquery_id)) {
					takeovers++;
					lost.push_back(worker_id);
					distributor->OnNodeLost(worker_id);
					tried = 0;
					string failures;
					if (TakeOver(failures)) {
						worker_id = nodes[current].node_id + "~" + std::to_string(lost.size());
						next = Prepare(current);
					}
					end.message += "; no node could run its splits again (" + failures + ")";
				}
			}
		}
	}
	if (next) {
		Issue(next);
		return;
	}
	End(std::move(end));
}

void RemoteWorker::End(WorkerEvent end) {
	auto id = end.node_id;
	distributor->OnNodeFinished(id);
	stream->Finish(std::move(end));
	{
		lock_guard<mutex> guard(lock);
		ended = true;
	}
	ended_changed.notify_all();
}

} // namespace skein
