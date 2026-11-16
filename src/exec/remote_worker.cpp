#include "skein/exec/remote_worker.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/main/client_context.hpp"

#include "skein/exec/remote_exec.hpp"
#include "skein/exec/worker_stream.hpp"
#include "skein/wire/link.hpp"

#include <condition_variable>

#include <chrono>
#include <thread>

namespace skein {

using namespace duckdb;

static constexpr int CONNECT_TIMEOUT_MS = 2000;
static constexpr int HELLO_TIMEOUT_MS = 5000;

unique_ptr<Link> ConnectNode(const NodeAddress &address, HelloFrame &peer) {
	auto link = Link::Connect(address.host, address.port, CONNECT_TIMEOUT_MS);
	link->SetReadTimeout(HELLO_TIMEOUT_MS);
	WireFrame frame;
	if (!link->Write(FrameType::HELLO, LocalHello("")) || !link->Read(frame)) {
		throw IOException("skein: node %s did not answer the handshake", address.ToString());
	}
	if (frame.type == FrameType::EXCEPTION) {
		throw IOException("skein: %s", DecodePayload<ExceptionFrame>(frame.payload).message);
	}
	if (frame.type != FrameType::HELLO_ACK) {
		throw IOException("skein: node %s answered the handshake with %s", address.ToString(),
		                  FrameTypeToString(frame.type));
	}
	peer = DecodePayload<HelloFrame>(frame.payload);
	auto mismatch = HelloMismatch(peer);
	if (!mismatch.empty()) {
		throw IOException("skein: node %s runs a different build: %s", address.ToString(), mismatch);
	}
	link->SetReadTimeout(0);
	return link;
}

RemoteWorker::RemoteWorker(unique_ptr<Link> link_p, string node_id_p, string query_id_p,
                           shared_ptr<DistributedScan> scan_p, string plan_p,
                           shared_ptr<QueueWorkerStream> stream_p,
                           shared_ptr<SplitDistributor> distributor_p, shared_ptr<SecretSource> secrets_p,
                           shared_ptr<const SessionSnapshot> session_p)
    : link(std::move(link_p)), node_id(std::move(node_id_p)), query_id(std::move(query_id_p)),
      scan(std::move(scan_p)), plan(std::move(plan_p)), stream(std::move(stream_p)),
      distributor(std::move(distributor_p)),
      secrets(std::move(secrets_p)), session(std::move(session_p)) {
	thread = std::thread([this]() { Run(); });
}

RemoteWorker::~RemoteWorker() {
	if (thread.joinable()) {
		thread.join();
	}
}

void RemoteWorker::Cancel() {
	if (cancelled.exchange(true)) {
		return;
	}
	// The worker stops on either: the frame when the connection is healthy, the close in every case.
	link->Write(FrameType::CANCEL);
	link->Shutdown();
}

bool RemoteWorker::Push(WorkerEvent &event) {
	struct Waiter {
		mutex lock;
		std::condition_variable ready;
		bool done = false;
	};
	while (true) {
		auto waiter = make_shared_ptr<Waiter>();
		auto result = stream->TryPush(event, [waiter]() {
			{
				lock_guard<mutex> guard(waiter->lock);
				waiter->done = true;
			}
			waiter->ready.notify_all();
		});
		if (result == StreamPush::ACCEPTED) {
			return true;
		}
		if (result == StreamPush::CLOSED) {
			return false;
		}
		// Not reading the socket meanwhile is what holds the worker back.
		unique_lock<mutex> guard(waiter->lock);
		waiter->ready.wait(guard, [&]() { return waiter->done; });
	}
}

void RemoteWorker::Run() {
	WorkerEvent end;
	end.node_id = node_id;
	end.kind = WorkerEventKind::EXCEPTION;
	end.exception_type = "IO";
	end.message = "skein: lost the connection to worker " + node_id;
	try {
		SubqueryRequest request;
		request.query_id = query_id + "/" + node_id;
		request.initial_query_id = query_id;
		request.role = QueryRole::WORKER;
		request.settings = session->settings;
		request.extensions = session->extensions;
		request.secrets = session->secrets;
		request.test_expire_secrets = session->test_expire_secrets;
		request.plan = plan;
		request.plan_text = scan->plan_text;
		request.output_types = scan->output_types;
		bool alive = link->Write(FrameType::QUERY, request);
		WireFrame frame;
		while (alive && link->Read(frame)) {
			if (frame.type == FrameType::DATA) {
				auto data = DecodePayload<DataFrame>(frame.payload);
				for (auto &chunk : data.chunks) {
					if (chunk->size() == 0) {
						continue;
					}
					WorkerEvent event;
					event.node_id = node_id;
					event.kind = WorkerEventKind::DATA;
					auto count = chunk->size();
					event.chunk = std::move(chunk);
					if (!Push(event)) {
						alive = false;
						break;
					}
					rows += count;
				}
			} else if (frame.type == FrameType::TASK_REQUEST) {
				auto request_frame = DecodePayload<TaskRequestFrame>(frame.payload);
				auto reply = distributor->OnTaskRequest(node_id, request_frame.scan_id, request_frame.count);
				// Inside the steal window: the worker has nothing to send meanwhile, so the answer can wait here.
				while (reply.status == TaskReplyStatus::WAIT && !cancelled) {
					std::this_thread::sleep_for(std::chrono::milliseconds(1));
					reply = distributor->OnTaskRequest(node_id, request_frame.scan_id, request_frame.count);
				}
				TaskResponseFrame response;
				response.request_id = request_frame.request_id;
				response.splits = std::move(reply.splits);
				response.exhausted = reply.status == TaskReplyStatus::EXHAUSTED;
				alive = link->Write(FrameType::TASK_RESPONSE, response);
			} else if (frame.type == FrameType::SECRET_REQUEST) {
				auto request_frame = DecodePayload<SecretRequestFrame>(frame.payload);
				SecretResponseFrame response;
				response.request_id = request_frame.request_id;
				try {
					response.secrets.push_back(
					    secrets->Renew(request_frame.type, request_frame.name, request_frame.fingerprint));
				} catch (std::exception &ex) {
					// The worker fails its request with this; the sub-query then ends with an Exception frame.
					response.error = ErrorData(ex).RawMessage();
				}
				alive = link->Write(FrameType::SECRET_RESPONSE, response);
			} else if (frame.type == FrameType::END_OF_STREAM) {
				end.kind = WorkerEventKind::END_OF_STREAM;
				break;
			} else if (frame.type == FrameType::EXCEPTION) {
				auto exception = DecodePayload<ExceptionFrame>(frame.payload);
				end.exception_type = exception.exception_type;
				end.message = exception.message;
				break;
			}
		}
	} catch (std::exception &ex) {
		ErrorData error(ex);
		end.message = "skein: protocol error with worker " + node_id + ": " + error.RawMessage();
	}
	stream->Finish(std::move(end));
}

//===--------------------------------------------------------------------===//
// skein_cluster_status()
//===--------------------------------------------------------------------===//
namespace {

struct ClusterStatusState : public GlobalTableFunctionState {
	vector<vector<Value>> rows;
	idx_t next = 0;
};

unique_ptr<FunctionData> ClusterStatusBind(ClientContext &, TableFunctionBindInput &, vector<LogicalType> &types,
                                           vector<Identifier> &names) {
	child_list_t<LogicalType> columns {{"address", LogicalType::VARCHAR},
	                                   {"reachable", LogicalType::BOOLEAN},
	                                   {"node_id", LogicalType::VARCHAR},
	                                   {"error", LogicalType::VARCHAR}};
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
	for (auto &address : ClusterNodes(context)) {
		vector<Value> row {Value(address.ToString()), Value::BOOLEAN(false), Value(LogicalType::VARCHAR),
		                   Value(LogicalType::VARCHAR)};
		row.resize(4 + counters.size(), Value(LogicalType::BIGINT));
		try {
			HelloFrame peer;
			auto link = ConnectNode(address, peer);
			link->SetReadTimeout(HELLO_TIMEOUT_MS);
			WireFrame frame;
			if (!link->Write(FrameType::PING) || !link->Read(frame) || frame.type != FrameType::PONG) {
				throw IOException("skein: node %s did not answer the ping", address.ToString());
			}
			auto status = DecodePayload<ProfileInfoFrame>(frame.payload);
			row[1] = Value::BOOLEAN(true);
			row[2] = Value(peer.node_id);
			for (idx_t i = 0; i < counters.size(); i++) {
				row[4 + i] = Value::BIGINT(status.counters[counters[i]]);
			}
		} catch (std::exception &ex) {
			row[3] = Value(ErrorData(ex).RawMessage());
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
			output.SetValue(column, count, state.rows[state.next][column]);
		}
	}
	output.SetChildCardinality(count);
}

} // namespace

TableFunction GetClusterStatusFunction() {
	return TableFunction("skein_cluster_status", {}, ClusterStatusFunction, ClusterStatusBind, ClusterStatusInit);
}

} // namespace skein
