#include "skein/exec/remote_worker.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/main/client_context.hpp"

#include "skein/exec/remote_exec.hpp"
#include "skein/exec/worker_stream.hpp"
#include "skein/wire/link.hpp"

#include <condition_variable>

#include <chrono>
#include <deque>
#include <thread>

namespace skein {

using namespace duckdb;

static constexpr int CONNECT_TIMEOUT_MS = 2000;
static constexpr int HELLO_TIMEOUT_MS = 5000;

unique_ptr<Link> ConnectNode(const NodeAddress &address, HelloFrame &peer, bool same_build) {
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
	if (same_build && !mismatch.empty()) {
		throw IOException("skein: node %s runs a different build and is not used: %s. Every node of a query runs "
		                  "the build of its initiator",
		                  address.ToString(), mismatch);
	}
	link->SetReadTimeout(0);
	return link;
}

//===--------------------------------------------------------------------===//
// NodePool
//===--------------------------------------------------------------------===//
namespace {

//! Idle connections kept per node; more than a statement with many scans leaves behind are closed
constexpr idx_t MAX_IDLE_PER_NODE = 32;

int64_t SteadyUs() {
	return std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now().time_since_epoch())
	    .count();
}

struct IdleLink {
	NodeLink link;
	int64_t since_us;
};

struct PoolState {
	mutex lock;
	duckdb::map<string, vector<IdleLink>> idle;
};

PoolState &Pool() {
	static PoolState state;
	return state;
}

} // namespace

int64_t NodePool::IdleLimitUs(ClientContext &context) {
	Value value;
	if (!context.TryGetCurrentSetting("skein_pool_idle_seconds", value) || value.IsNull()) {
		return 60 * 1000000LL;
	}
	return NumericCast<int64_t>(UBigIntValue::Get(value.DefaultCastAs(LogicalType::UBIGINT))) * 1000000LL;
}

bool NodePool::ProbeIdle(ClientContext &context) {
	Value value;
	return !context.TryGetCurrentSetting("skein_test_pool_skip_probe", value) || value.IsNull() ||
	       !BooleanValue::Get(value);
}

NodeLink NodePool::Acquire(const NodeAddress &address, int64_t idle_limit_us, bool probe) {
	// The connections that are closed here are closed outside the lock.
	vector<IdleLink> discarded;
	NodeLink result;
	if (idle_limit_us > 0) {
		auto &pool = Pool();
		lock_guard<mutex> guard(pool.lock);
		auto &idle = pool.idle[address.ToString()];
		auto now = SteadyUs();
		// The one used last is the one most likely to be alive.
		while (!idle.empty() && !result.link) {
			auto candidate = std::move(idle.back());
			idle.pop_back();
			if (now - candidate.since_us <= idle_limit_us && (!probe || candidate.link.link->IsQuiet())) {
				result = std::move(candidate.link);
				result.reused = true;
			} else {
				discarded.push_back(std::move(candidate));
			}
		}
	}
	discarded.clear();
	if (!result.link) {
		result.link = ConnectNode(address, result.peer);
	}
	return result;
}

void NodePool::Release(const NodeAddress &address, NodeLink link, int64_t idle_limit_us) {
	if (idle_limit_us <= 0 || !link.link || !link.link->IsQuiet()) {
		return;
	}
	IdleLink entry {std::move(link), SteadyUs()};
	auto &pool = Pool();
	lock_guard<mutex> guard(pool.lock);
	auto &idle = pool.idle[address.ToString()];
	if (idle.size() < MAX_IDLE_PER_NODE) {
		idle.push_back(std::move(entry));
	}
}

RemoteWorker::RemoteWorker(NodeAddress address_p, NodeLink link_p, int64_t idle_limit_us_p, vector<NodeAddress> nodes_p,
                           idx_t max_takeovers_p, string query_id_p, shared_ptr<DistributedScan> scan_p, string plan_p,
                           shared_ptr<QueueWorkerStream> stream_p, shared_ptr<SplitDistributor> distributor_p,
                           shared_ptr<SecretSource> secrets_p, shared_ptr<const SessionSnapshot> session_p,
                           unique_ptr<ExchangeSpec> exchange_p)
    : address(std::move(address_p)), link(std::move(link_p)), idle_limit_us(idle_limit_us_p), nodes(std::move(nodes_p)),
      max_takeovers(max_takeovers_p), node_id(link.peer.node_id), worker_id(node_id), query_id(std::move(query_id_p)),
      scan(std::move(scan_p)), plan(std::move(plan_p)), stream(std::move(stream_p)),
      distributor(std::move(distributor_p)), secrets(std::move(secrets_p)), session(std::move(session_p)),
      exchange(std::move(exchange_p)) {
	thread = std::thread([this]() { Run(); });
}

RemoteWorker::~RemoteWorker() {
	if (thread.joinable()) {
		thread.join();
	}
}

string RemoteWorker::NodeId() {
	lock_guard<mutex> guard(link_lock);
	return worker_id;
}

vector<string> RemoteWorker::Lost() {
	lock_guard<mutex> guard(link_lock);
	return lost;
}

void RemoteWorker::Cancel() {
	if (cancelled.exchange(true)) {
		return;
	}
	lock_guard<mutex> guard(link_lock);
	if (!link.link) {
		// the sub-query has ended and its connection is back in the pool
		return;
	}
	// The worker stops on either: the frame when the connection is healthy, the close in every case.
	link.link->Write(FrameType::CANCEL);
	link.link->Shutdown();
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

bool RemoteWorker::Reconnect() {
	NodeLink fresh;
	fresh.link = ConnectNode(address, fresh.peer);
	if (fresh.peer.node_id != node_id) {
		throw IOException("skein: node %s now answers as %s instead of %s", address.ToString(), fresh.peer.node_id,
		                  node_id);
	}
	lock_guard<mutex> guard(link_lock);
	if (cancelled) {
		return false;
	}
	link = std::move(fresh);
	return true;
}

namespace {

//! Answers the task requests of one sub-query that the distributor told to wait, on a thread of its own, so that
//! the connection is read meanwhile: the rows and reports the node sends while it waits arrive.
class WaitingRequests {
public:
	WaitingRequests(Link &wire_p, SplitDistributor &distributor_p, string worker_id_p, const atomic<bool> &cancelled_p)
	    : wire(wire_p), distributor(distributor_p), worker_id(std::move(worker_id_p)), cancelled(cancelled_p) {
	}
	~WaitingRequests() {
		Stop();
	}

	//! Answers at once when the distributor can; else later. Returns false when the connection is gone.
	bool Answer(const TaskRequestFrame &request) {
		{
			lock_guard<mutex> guard(lock);
			// (behind those that wait: a node is answered in the order it asked)
			if (!waiting.empty()) {
				waiting.push_back(request);
				changed.notify_all();
				return !broken;
			}
		}
		auto reply = distributor.OnTaskRequest(worker_id, request.scan_id, request.count);
		if (reply.status != TaskReplyStatus::WAIT) {
			return Reply(request, reply);
		}
		lock_guard<mutex> guard(lock);
		waiting.push_back(request);
		if (!thread.joinable()) {
			thread = std::thread([this]() { Run(); });
		}
		changed.notify_all();
		return !broken;
	}

	//! Writes nothing more once it returns
	void Stop() {
		{
			lock_guard<mutex> guard(lock);
			stopped = true;
		}
		changed.notify_all();
		if (thread.joinable()) {
			thread.join();
		}
	}
	//! Why a request could not be answered; empty when nothing went wrong. After Stop.
	const string &Error() const {
		return error;
	}

private:
	bool Reply(const TaskRequestFrame &request, TaskReply &reply) {
		TaskResponseFrame response;
		response.request_id = request.request_id;
		response.splits = std::move(reply.splits);
		response.exhausted = reply.status == TaskReplyStatus::EXHAUSTED;
		if (!wire.Write(FrameType::TASK_RESPONSE, response)) {
			broken = true;
		}
		return !broken;
	}

	void Run() {
		unique_lock<mutex> guard(lock);
		while (true) {
			changed.wait(guard, [&]() { return stopped || (!waiting.empty() && !cancelled); });
			if (stopped) {
				return;
			}
			auto request = waiting.front();
			guard.unlock();
			TaskReply reply;
			try {
				reply = distributor.OnTaskRequest(worker_id, request.scan_id, request.count);
				if (reply.status != TaskReplyStatus::WAIT) {
					Reply(request, reply);
				}
			} catch (std::exception &ex) {
				guard.lock();
				error = ErrorData(ex).RawMessage();
				broken = true;
				// the reader of the connection stops and Serve reports the error
				wire.Shutdown();
				return;
			}
			guard.lock();
			if (reply.status != TaskReplyStatus::WAIT) {
				waiting.pop_front();
				continue;
			}
			// What is left is another node's, which may still read it; the distributor says nothing when that
			// changes, so it is asked again shortly.
			changed.wait_for(guard, std::chrono::milliseconds(1), [&]() { return stopped; });
		}
	}

	Link &wire;
	SplitDistributor &distributor;
	const string worker_id;
	const atomic<bool> &cancelled;
	mutex lock;
	std::condition_variable changed;
	std::deque<TaskRequestFrame> waiting;
	bool stopped = false;
	string error;
	atomic<bool> broken {false};
	std::thread thread;
};

} // namespace

bool RemoteWorker::Serve(SubqueryRequest &request, WorkerEvent &end, bool &delivered) {
	bool in_order = false;
	// A connection from the pool may be gone although it looked open (closed by the network without a word, or
	// by the node right after the check). While the node has sent nothing it has handed out no split and
	// returned no row, so the sub-query is sent once more on a new connection.
	for (bool retried = false;; retried = true) {
		// (the link is handed to the pool only by this thread, at its end)
		auto &wire = *link.link;
		WaitingRequests waiting(wire, *distributor, worker_id, cancelled);
		bool alive = wire.Write(FrameType::QUERY, request);
		bool received = false;
		WireFrame frame;
		while (alive && wire.Read(frame)) {
			received = true;
			if (frame.type == FrameType::DATA) {
				if (!delivered) {
					delivered = true;
					distributor->OnNodeDelivered(worker_id);
				}
				auto data = DecodePayload<DataFrame>(frame.payload);
				for (auto &chunk : data.chunks) {
					if (chunk->size() == 0) {
						continue;
					}
					WorkerEvent event;
					event.node_id = worker_id;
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
				alive = waiting.Answer(DecodePayload<TaskRequestFrame>(frame.payload));
			} else if (frame.type == FrameType::PROGRESS) {
				auto progress = DecodePayload<ProgressFrame>(frame.payload);
				distributor->OnNodeRead(worker_id, progress.scan_id, progress.rows_scanned, progress.bytes_scanned);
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
				alive = wire.Write(FrameType::SECRET_RESPONSE, response);
			} else if (frame.type == FrameType::END_OF_STREAM) {
				auto eos = DecodePayload<EndOfStreamFrame>(frame.payload);
				exchange_rows_out = eos.exchange_rows_out;
				exchange_rows_in = eos.exchange_rows_in;
				end.kind = WorkerEventKind::END_OF_STREAM;
				in_order = true;
				break;
			} else if (frame.type == FrameType::EXCEPTION) {
				auto exception = DecodePayload<ExceptionFrame>(frame.payload);
				end.exception_type = exception.exception_type;
				end.message = exception.message;
				in_order = true;
				break;
			}
		}
		waiting.Stop();
		if (!waiting.Error().empty()) {
			throw IOException(waiting.Error());
		}
		if (in_order || received || retried || !link.reused || cancelled) {
			break;
		}
		try {
			if (!Reconnect()) {
				break;
			}
		} catch (std::exception &ex) {
			end.message += " and could not connect again: " + ErrorData(ex).RawMessage();
			break;
		}
	}
	return in_order;
}

bool RemoteWorker::TakeOver(WorkerEvent &end) {
	distributor->OnNodeLost(worker_id);
	// Another node of the scan if one answers, else this one again (its process may be alive).
	idx_t self = 0;
	for (idx_t i = 0; i < nodes.size(); i++) {
		if (nodes[i].ToString() == address.ToString()) {
			self = i;
		}
	}
	NodeLink fresh;
	NodeAddress taken;
	string failures;
	for (idx_t i = 1; i <= nodes.size() && !fresh.link; i++) {
		auto &candidate = nodes[(self + i) % nodes.size()];
		try {
			fresh.link = ConnectNode(candidate, fresh.peer);
			taken = candidate;
		} catch (std::exception &ex) {
			failures += (failures.empty() ? "" : "; ") + ErrorData(ex).RawMessage();
		}
	}
	if (!fresh.link) {
		end.message += "; no node could run its splits again (" + failures + ")";
		return false;
	}
	lock_guard<mutex> guard(link_lock);
	if (cancelled) {
		return false;
	}
	lost.push_back(worker_id);
	link = std::move(fresh);
	address = std::move(taken);
	node_id = link.peer.node_id;
	worker_id = node_id + "~" + std::to_string(lost.size());
	return true;
}

void RemoteWorker::Run() {
	WorkerEvent end;
	end.kind = WorkerEventKind::EXCEPTION;
	end.exception_type = "IO";
	try {
		SubqueryRequest request;
		request.initial_query_id = query_id;
		request.role = QueryRole::WORKER;
		request.settings = session->settings;
		request.extensions = session->extensions;
		request.secrets = session->secrets;
		request.test_expire_secrets = session->test_expire_secrets;
		request.plan = plan;
		request.plan_text = scan->plan_text;
		request.output_types = scan->output_types;
		if (exchange) {
			// (no node takes over a shuffled sub-query: the request is sent once, or again only when the
			// connection was gone before the node saw it)
			request.output_types = scan->shuffle->output_types;
			request.exchange = std::move(exchange);
		}
		bool in_order = false;
		// A node that is lost before any of its rows arrived has left nothing here: what it was handed is given
		// out again and a node of the scan runs the sub-query once more for whatever is left.
		for (idx_t takeovers = 0;; takeovers++) {
			end.node_id = worker_id;
			end.message = "skein: lost the connection to worker " + worker_id;
			request.query_id = query_id + "/" + worker_id;
			bool delivered = false;
			in_order = Serve(request, end, delivered);
			if (in_order || delivered || cancelled || takeovers >= max_takeovers || !TakeOver(end)) {
				break;
			}
		}
		if (in_order) {
			// The worker has sent its last frame of this sub-query: the connection can carry the next one. Not
			// after a cancel, which may have closed it. Before the stream learns of the end: the scan may be
			// destroyed right after.
			lock_guard<mutex> guard(link_lock);
			if (!cancelled) {
				NodePool::Release(address, std::move(link), idle_limit_us);
				link = NodeLink();
			}
		}
	} catch (std::exception &ex) {
		ErrorData error(ex);
		end.message = "skein: protocol error with worker " + worker_id + ": " + error.RawMessage();
	}
	distributor->OnNodeFinished(worker_id);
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
	for (auto &address : ClusterNodes(context)) {
		vector<Value> row {Value(address.ToString()),   Value::BOOLEAN(false),       Value(LogicalType::VARCHAR),
		                   Value(LogicalType::VARCHAR), Value(LogicalType::VARCHAR), Value(LogicalType::VARCHAR),
		                   Value(LogicalType::VARCHAR), Value(LogicalType::BOOLEAN)};
		row.resize(FIRST_COUNTER + counters.size(), Value(LogicalType::BIGINT));
		auto set_build = [&](const HelloFrame &peer) {
			row[2] = Value(peer.node_id);
			row[4] = Value(peer.skein_version);
			row[5] = Value(peer.duckdb_version);
			row[6] = Value(peer.duckdb_source_id);
			row[7] = Value::BOOLEAN(HelloMismatch(peer).empty());
		};
		try {
			auto idle_limit_us = NodePool::IdleLimitUs(context);
			auto node = NodePool::Acquire(address, idle_limit_us, NodePool::ProbeIdle(context));
			auto ping = [&](WireFrame &frame) {
				node.link->SetReadTimeout(HELLO_TIMEOUT_MS);
				return node.link->Write(FrameType::PING) && node.link->Read(frame) && frame.type == FrameType::PONG;
			};
			WireFrame frame;
			if (!ping(frame) && node.reused) {
				// a connection from the pool that is gone: once more on a new one
				node = NodeLink();
				node.link = ConnectNode(address, node.peer);
				if (!ping(frame)) {
					throw IOException("skein: node %s did not answer the ping", address.ToString());
				}
			} else if (frame.type != FrameType::PONG) {
				throw IOException("skein: node %s did not answer the ping", address.ToString());
			}
			auto status = DecodePayload<ProfileInfoFrame>(frame.payload);
			row[1] = Value::BOOLEAN(true);
			set_build(node.peer);
			node.link->SetReadTimeout(0);
			NodePool::Release(address, std::move(node), idle_limit_us);
			for (idx_t i = 0; i < counters.size(); i++) {
				row[FIRST_COUNTER + i] = Value::BIGINT(status.counters[counters[i]]);
			}
		} catch (std::exception &ex) {
			row[3] = Value(ErrorData(ex).RawMessage());
			// A node of another build answers the handshake: say which build it is.
			try {
				HelloFrame peer;
				ConnectNode(address, peer, false);
				row[1] = Value::BOOLEAN(true);
				set_build(peer);
			} catch (std::exception &) {
			}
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
