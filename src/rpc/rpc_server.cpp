// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/rpc/rpc_server.hpp"

#include "skein/exec/receiver.hpp"
#include "skein/exec/remote_exec.hpp"
#include "skein/exec/remote_worker.hpp"
#include "skein/exec/rpc_worker.hpp"
#include "skein/rpc/rpc_auth.hpp"
#include "skein/rpc/rpc_tls.hpp"
#include "skein/rpc/rpc_channels.hpp"
#include "skein/rpc/rpc_pool.hpp"
#include "skein/rpc/protocol.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/mutex.hpp"

#include "skein_rpc.pb.h"

#include <brpc/closure_guard.h>
#include <brpc/controller.h>
#include <brpc/server.h>
#include <butil/endpoint.h>

#include <atomic>

namespace skein {

using namespace duckdb;

namespace {

class SkeinRpcService : public rpc::SkeinService {
public:
	SkeinRpcService(string node_id_p, StatusCounters counters_p, shared_ptr<ReceiverRegistry> receivers_p,
	                shared_ptr<SubqueryHost> host_p, shared_ptr<ScanRegistry> scans_p)
	    : counters(std::move(counters_p)), receivers(std::move(receivers_p)), scans(std::move(scans_p)),
	      node_id(std::move(node_id_p)), host(std::move(host_p)) {
	}

	void Serve(string node_id_p, shared_ptr<SubqueryHost> host_p) {
		lock_guard<mutex> guard(lock);
		node_id = std::move(node_id_p);
		host = std::move(host_p);
	}

	//! From now on every batch is answered "closed" at once
	void Stop() {
		stopping = true;
	}

	void Status(google::protobuf::RpcController *controller, const rpc::StatusRequest *, rpc::StatusResponse *response,
	            google::protobuf::Closure *done) override {
		brpc::ClosureGuard guard(done);
		auto cntl = static_cast<brpc::Controller *>(controller);
		cntl->set_response_checksum_type(brpc::CHECKSUM_TYPE_CRC32C);
		auto build = LocalBuild(NodeId());
		response->set_protocol_version(build.protocol_version);
		response->set_duckdb_version(build.duckdb_version);
		response->set_duckdb_source_id(build.duckdb_source_id);
		response->set_skein_version(build.skein_version);
		response->set_node_id(build.node_id);
		for (auto &counter : counters()) {
			auto entry = response->add_counters();
			entry->set_name(counter.first);
			entry->set_value(counter.second);
		}
	}

	void TransmitChunks(google::protobuf::RpcController *controller, const rpc::TransmitRequest *request,
	                    rpc::TransmitResponse *response, google::protobuf::Closure *done) override {
		brpc::ClosureGuard guard(done);
		auto cntl = static_cast<brpc::Controller *>(controller);
		cntl->set_response_checksum_type(brpc::CHECKSUM_TYPE_CRC32C);
		if (stopping) {
			response->set_closed(true);
			return;
		}
		ReceiverKey key {request->query_id(), request->receiver_id()};
		bool closed = false;
		bool reader_done = false;
		auto queue = receivers->Find(key, closed, reader_done);
		if (!queue) {
			if (closed) {
				response->set_closed(true);
				response->set_reader_done(reader_done);
			} else {
				cntl->SetFailed(EINVAL, "skein: node %s has no receiver %s of query %s", NodeId().c_str(),
				                key.receiver_id.c_str(), key.query_id.c_str());
			}
			return;
		}
		if (request->end()) {
			WorkerEvent end;
			end.node_id = request->sender_id();
			if (request->has_error_type()) {
				end.kind = WorkerEventKind::EXCEPTION;
				end.exception_type = request->error_type();
				end.message = request->error();
			} else {
				end.kind = WorkerEventKind::END_OF_STREAM;
			}
			queue->Finish(request->sender_id(), std::move(end),
			              request->has_batches() ? optional_idx(request->batches()) : optional_idx());
			response->set_closed(queue->IsClosed());
			response->set_reader_done(queue->IsClosed() && queue->ReaderDone());
			return;
		}
		ChunkBatch batch;
		batch.data.swap(cntl->request_attachment());
		batch.compressed = request->compressed();
		batch.rows = request->rows();
		// the queue answers the call, now or once its reader has taken the batch
		guard.release();
		auto seq = request->has_seq() ? optional_idx(request->seq()) : optional_idx();
		queue->Enqueue(
		    request->sender_id(), std::move(batch),
		    [response, done, weak_queue = weak_ptr<ReceiveQueue>(queue)](bool closed) {
			    response->set_closed(closed);
			    // (marked before the queue closed: a call it refuses for that reason sees it. Weak: the queue holds
			    // this reply until it answers it)
			    auto held = weak_queue.lock();
			    response->set_reader_done(closed && held && held->ReaderDone());
			    done->Run();
		    },
		    seq);
	}

	void ExecSubquery(google::protobuf::RpcController *controller, const rpc::ExecRequest *request,
	                  rpc::ExecResponse *response, google::protobuf::Closure *done) override {
		auto cntl = static_cast<brpc::Controller *>(controller);
		auto host = Host();
		if (!host || stopping) {
			brpc::ClosureGuard guard(done);
			cntl->SetFailed(ECANCELED, "skein: node %s runs no sub-query", NodeId().c_str());
			return;
		}
		host->Exec(cntl, request, response, done);
	}

	void PrepareSubquery(google::protobuf::RpcController *controller, const rpc::PrepareRequest *request,
	                     rpc::PrepareResponse *response, google::protobuf::Closure *done) override {
		auto cntl = static_cast<brpc::Controller *>(controller);
		auto host = Host();
		if (!host || stopping) {
			brpc::ClosureGuard guard(done);
			cntl->SetFailed(ECANCELED, "skein: node %s runs no sub-query", NodeId().c_str());
			return;
		}
		// answered by the host, from the rpc pool
		host->Prepare(cntl, request, response, done);
	}

	void CancelSubquery(google::protobuf::RpcController *controller, const rpc::CancelRequest *request,
	                    rpc::CancelResponse *, google::protobuf::Closure *done) override {
		auto cntl = static_cast<brpc::Controller *>(controller);
		auto host = Host();
		if (!host) {
			brpc::ClosureGuard guard(done);
			cntl->set_response_checksum_type(brpc::CHECKSUM_TYPE_CRC32C);
			return;
		}
		host->Cancel(cntl, request, done);
	}

	void RequestSplits(google::protobuf::RpcController *controller, const rpc::SplitsRequest *request,
	                   rpc::SplitsResponse *response, google::protobuf::Closure *done) override {
		brpc::ClosureGuard guard(done);
		auto cntl = static_cast<brpc::Controller *>(controller);
		cntl->set_response_checksum_type(brpc::CHECKSUM_TYPE_CRC32C);
		auto scan = scans->Find(request->query_id());
		if (!scan || stopping) {
			// the scan is over: its workers have nothing more to read
			response->set_exhausted(true);
			return;
		}
		guard.release();
		// answered on the scan's thread, which lists the splits
		scan->RequestSplits(request->worker_id(), request->scan_id(), request->count(),
		                    [cntl, response, done](TaskReply reply, const string &error) {
			                    if (!error.empty()) {
				                    response->set_error(error);
			                    } else {
				                    response->set_exhausted(reply.status != TaskReplyStatus::SPLITS);
				                    if (!reply.splits.empty()) {
					                    cntl->response_attachment().append(EncodeSplits(reply.splits));
				                    }
			                    }
			                    done->Run();
		                    });
	}

	void ReportProgress(google::protobuf::RpcController *controller, const rpc::ProgressRequest *request,
	                    rpc::ProgressResponse *, google::protobuf::Closure *done) override {
		brpc::ClosureGuard guard(done);
		static_cast<brpc::Controller *>(controller)->set_response_checksum_type(brpc::CHECKSUM_TYPE_CRC32C);
		auto scan = scans->Find(request->query_id());
		if (scan) {
			auto &read = request->read();
			scan->Progress(request->worker_id(), read.scan_id(), read.rows(), read.bytes(), read.output_rows());
		}
	}

	void RenewSecret(google::protobuf::RpcController *controller, const rpc::RenewSecretRequest *request,
	                 rpc::RenewSecretResponse *response, google::protobuf::Closure *done) override {
		brpc::ClosureGuard guard(done);
		auto cntl = static_cast<brpc::Controller *>(controller);
		cntl->set_response_checksum_type(brpc::CHECKSUM_TYPE_CRC32C);
		auto scan = scans->Find(request->query_id());
		if (!scan || stopping) {
			response->set_error("skein: the scan is over");
			return;
		}
		guard.release();
		scan->RenewSecret(request->type(), request->name(), request->fingerprint(),
		                  [cntl, response, done](const string &secret, const string &error) {
			                  if (!error.empty()) {
				                  response->set_error(error);
			                  } else {
				                  cntl->response_attachment().append(secret);
			                  }
			                  done->Run();
		                  });
	}

	void ReportFilter(google::protobuf::RpcController *controller, const rpc::FilterReport *request,
	                  rpc::FilterReportResponse *, google::protobuf::Closure *done) override {
		brpc::ClosureGuard guard(done);
		auto cntl = static_cast<brpc::Controller *>(controller);
		cntl->set_response_checksum_type(brpc::CHECKSUM_TYPE_CRC32C);
		auto scan = scans->Find(request->query_id());
		if (!scan || stopping) {
			return;
		}
		// Read and merged on the rpc pool, as the other calls that carry a payload are: a report can hold the bloom
		// filters of its keys, megabytes each. The reporter waits for no answer, so it is answered right away.
		auto worker_id = request->worker_id();
		auto filter = request->filter();
		auto task = request->task();
		auto values = cntl->request_attachment().to_string();
		OfferOrRun([scan, worker_id, filter, task, values]() {
			NoteOffRpcThread();
			scan->ReportFilter(worker_id, filter, task, values);
		});
	}

	void ReleaseStage(google::protobuf::RpcController *controller, const rpc::ReleaseRequest *request,
	                  rpc::ReleaseResponse *, google::protobuf::Closure *done) override {
		auto cntl = static_cast<brpc::Controller *>(controller);
		auto host = Host();
		if (!host || stopping) {
			brpc::ClosureGuard guard(done);
			cntl->set_response_checksum_type(brpc::CHECKSUM_TYPE_CRC32C);
			return;
		}
		host->ReleaseStage(cntl, request, done);
	}

	void ReportStageEnd(google::protobuf::RpcController *controller, const rpc::StageEndReport *request,
	                    rpc::StageEndResponse *, google::protobuf::Closure *done) override {
		brpc::ClosureGuard guard(done);
		auto cntl = static_cast<brpc::Controller *>(controller);
		cntl->set_response_checksum_type(brpc::CHECKSUM_TYPE_CRC32C);
		auto scan = scans->Find(request->query_id());
		if (scan && !stopping) {
			scan->ReportStageEnd(request->worker_id(), request->stage(), request->task());
		}
	}

	void ReportTopN(google::protobuf::RpcController *controller, const rpc::TopNReport *request,
	                rpc::TopNReportResponse *, google::protobuf::Closure *done) override {
		brpc::ClosureGuard guard(done);
		auto cntl = static_cast<brpc::Controller *>(controller);
		cntl->set_response_checksum_type(brpc::CHECKSUM_TYPE_CRC32C);
		auto scan = scans->Find(request->query_id());
		if (scan && !stopping) {
			scan->ReportTopN(request->worker_id(), request->stage(), request->bound());
		}
	}

	void StopStages(google::protobuf::RpcController *controller, const rpc::StopRequest *request, rpc::StopResponse *,
	                google::protobuf::Closure *done) override {
		brpc::ClosureGuard guard(done);
		auto cntl = static_cast<brpc::Controller *>(controller);
		cntl->set_response_checksum_type(brpc::CHECKSUM_TYPE_CRC32C);
		auto host = Host();
		if (!host || stopping) {
			return;
		}
		vector<idx_t> stages(request->stages().begin(), request->stages().end());
		host->StopStages(request->subquery_id(), stages);
	}

private:
	string NodeId() {
		lock_guard<mutex> guard(lock);
		return node_id;
	}
	shared_ptr<SubqueryHost> Host() {
		lock_guard<mutex> guard(lock);
		return host;
	}

	StatusCounters counters;
	shared_ptr<ReceiverRegistry> receivers;
	shared_ptr<ScanRegistry> scans;
	std::atomic<bool> stopping {false};
	mutex lock;
	string node_id;
	shared_ptr<SubqueryHost> host;
};

} // namespace

struct RpcServer::State {
	State(const string &node_id, StatusCounters counters, shared_ptr<ReceiverRegistry> receivers_p,
	      shared_ptr<SubqueryHost> host, shared_ptr<ScanRegistry> scans)
	    : authenticator(node_id), receivers(receivers_p),
	      service(node_id, std::move(counters), receivers_p, std::move(host), std::move(scans)) {
	}

	SecretAuthenticator authenticator;
	shared_ptr<ReceiverRegistry> receivers;
	SkeinRpcService service;
	string listen_address;
	brpc::Server server;
};

RpcServer::RpcServer(DatabaseInstance &db, const string &address, int port, const string &node_id,
                     StatusCounters counters, shared_ptr<ReceiverRegistry> receivers, shared_ptr<SubqueryHost> host,
                     shared_ptr<ScanRegistry> scans) {
	InitRpcRuntime();
	if (!receivers) {
		receivers = ReceiverRegistry::Get(db);
	}
	if (!scans) {
		scans = ScanRegistry::Get(db);
	}
	state = make_uniq<State>(node_id, std::move(counters), std::move(receivers), std::move(host), std::move(scans));
	state->listen_address = address;
	butil::EndPoint endpoint;
	if (butil::str2endpoint(address.c_str(), port, &endpoint) != 0 &&
	    butil::hostname2endpoint(address.c_str(), port, &endpoint) != 0) {
		throw IOException("skein: cannot listen on %s:%d: the address does not resolve", address, port);
	}
	if (state->server.AddService(&state->service, brpc::SERVER_DOESNT_OWN_SERVICE) != 0) {
		throw IOException("skein: the node's service cannot be added to its server");
	}
	brpc::ServerOptions options;
	options.auth = &state->authenticator;
	// brpc's own pages (/status, /vars, ...) would show the process's internals to anyone who reaches the port
	options.has_builtin_services = false;
	auto tls = ClusterTls::Checked();
	if (tls) {
		ApplyTls(options, *tls);
	}
	if (state->server.Start(endpoint, &options) != 0) {
		throw IOException("skein: cannot listen on %s:%d: %s", address, port, strerror(errno));
	}
}

RpcServer::~RpcServer() {
	// Join waits for every call to be answered, held ones included
	state->service.Stop();
	state->receivers->CloseAll("skein: node " + Address() + " stopped serving");
	state->server.Stop(0);
	state->server.Join();
}

void RpcServer::Serve(const string &node_id, shared_ptr<SubqueryHost> host) {
	state->service.Serve(node_id, std::move(host));
}

string RpcServer::Address() const {
	return state->listen_address + ":" + std::to_string(Port());
}

int RpcServer::Port() const {
	return state->server.listen_address().port;
}

} // namespace skein
