// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/exec/send_buffer.hpp"

#include "skein/rpc/rpc_channels.hpp"

#include "duckdb/common/exception.hpp"

#include "skein_rpc.pb.h"

#include <brpc/channel.h>
#include <brpc/controller.h>

namespace skein {

using namespace duckdb;

//! A receiver answers late on purpose while its reader is behind; a peer that is gone is noticed by keepalive
static constexpr int64_t TRANSMIT_TIMEOUT_MS = -1;

//! What the request and brpc's own header take of a call's body next to the batch
static constexpr idx_t CALL_OVERHEAD_BYTES = 64 * 1024;

struct TransmitCall : public google::protobuf::Closure {
	shared_ptr<SendBuffer> buffer;
	//! Held until the call's completion callback has run
	shared_ptr<brpc::Channel> channel;
	brpc::Controller cntl;
	rpc::TransmitRequest request;
	rpc::TransmitResponse response;
	idx_t bytes = 0;
	bool end = false;

	void Run() override {
		// owns itself: brpc calls this exactly once
		unique_ptr<TransmitCall> self(this);
		buffer->Answered(*this);
	}
};

SendBuffer::SendBuffer(string address_p, ReceiverKey key_p, string sender_id_p, idx_t limit_bytes_p,
                       idx_t window_bytes_p)
    : address(std::move(address_p)), key(std::move(key_p)), sender_id(std::move(sender_id_p)),
      limit_bytes(limit_bytes_p), window_bytes(window_bytes_p), channel(ChannelCache::Get(address, ChannelKind::DATA)) {
}

idx_t SendBuffer::MaxBatchBytes() {
	return RPC_MAX_BODY_BYTES - CALL_OVERHEAD_BYTES;
}

bool SendBuffer::Stopped() const {
	return closed || !error.empty();
}

ChunkOffer SendBuffer::Offer(ChunkBatch &batch, const InterruptState &interrupt) {
	vector<TransmitCall *> calls;
	{
		lock_guard<mutex> guard(lock);
		if (Stopped() || finishing) {
			return ChunkOffer::STOP;
		}
		auto bytes = batch.data.size();
		if (bytes > MaxBatchBytes()) {
			// The receiver would close the connection on it, which fails every call to its node
			error = "skein: a batch of " + std::to_string(bytes) + " bytes for node " + address +
			        " is larger than a call between nodes carries (" + std::to_string(MaxBatchBytes()) + " bytes)";
			return ChunkOffer::STOP;
		}
		if (queued_bytes > 0 && queued_bytes + bytes > limit_bytes) {
			waiting.push_back(interrupt);
			return ChunkOffer::BLOCKED;
		}
		queued_bytes += bytes;
		pending.push_back(std::move(batch));
		calls = TakeCalls();
	}
	Start(calls);
	return ChunkOffer::ACCEPTED;
}

void SendBuffer::Finish(WorkerEvent end_p, std::function<void()> on_done_p) {
	D_ASSERT(end_p.kind != WorkerEventKind::DATA);
	vector<TransmitCall *> calls;
	std::function<void()> done_now;
	{
		lock_guard<mutex> guard(lock);
		if (finishing) {
			return;
		}
		finishing = true;
		end = std::move(end_p);
		calls = TakeCalls();
		if (in_flight == 0 && (end_answered || Stopped())) {
			done_now = std::move(on_done_p);
		} else {
			on_done = std::move(on_done_p);
		}
	}
	Start(calls);
	if (done_now) {
		done_now();
	}
}

vector<TransmitCall *> SendBuffer::TakeCalls() {
	vector<TransmitCall *> calls;
	if (Stopped()) {
		return calls;
	}
	auto make_call = [&]() {
		auto call = new TransmitCall();
		call->buffer = shared_from_this();
		call->channel = channel;
		call->request.set_query_id(key.query_id);
		call->request.set_receiver_id(key.receiver_id);
		call->request.set_sender_id(sender_id);
		calls.push_back(call);
		in_flight++;
		return call;
	};
	while (!pending.empty()) {
		auto &batch = pending.front();
		auto bytes = batch.data.size();
		// an empty window takes a batch of any size: one larger than the window has to leave too
		if (in_flight_bytes > 0 && in_flight_bytes + bytes > window_bytes) {
			break;
		}
		auto call = make_call();
		call->bytes = bytes;
		in_flight_bytes += bytes;
		call->request.set_compressed(batch.compressed);
		call->request.set_rows(batch.rows);
		call->request.set_seq(next_seq++);
		call->cntl.request_attachment().swap(batch.data);
		pending.pop_front();
	}
	// The end leaves right after the last batch instead of once every batch is answered: it says how many there
	// were, and the receiver ends the sender once it has them all. That spares the end a round trip per hop.
	if (finishing && !end_sent && pending.empty()) {
		end_sent = true;
		auto call = make_call();
		call->end = true;
		call->request.set_end(true);
		if (end.kind == WorkerEventKind::EXCEPTION) {
			call->request.set_error_type(end.exception_type);
			call->request.set_error(end.message);
		} else {
			call->request.set_batches(next_seq);
		}
	}
	return calls;
}

void SendBuffer::Start(vector<TransmitCall *> &calls) {
	for (auto call : calls) {
		PrepareCall(call->cntl, TRANSMIT_TIMEOUT_MS);
		rpc::SkeinService_Stub stub(channel.get());
		// may answer before it returns, on this thread
		stub.TransmitChunks(&call->cntl, &call->request, &call->response, call);
	}
	calls.clear();
}

void SendBuffer::Answered(TransmitCall &call) {
	vector<TransmitCall *> calls;
	vector<InterruptState> wake;
	std::function<void()> done;
	{
		lock_guard<mutex> guard(lock);
		D_ASSERT(in_flight > 0);
		in_flight--;
		D_ASSERT(in_flight_bytes >= call.bytes && queued_bytes >= call.bytes);
		in_flight_bytes -= call.bytes;
		queued_bytes -= call.bytes;
		if (call.cntl.Failed()) {
			if (error.empty()) {
				error = CallError(call.cntl, address);
				peer_gone = skein::PeerGone(call.cntl);
			}
		} else if (call.response.closed()) {
			closed = true;
			reader_done = reader_done || call.response.reader_done();
		}
		if (call.end) {
			end_answered = true;
		}
		if (Stopped()) {
			for (auto &batch : pending) {
				queued_bytes -= batch.data.size();
			}
			pending.clear();
		}
		calls = TakeCalls();
		// (a limit of 0 takes one batch at a time: the next goes once the last was answered)
		if (Stopped() || queued_bytes < MaxValue<idx_t>(limit_bytes, 1)) {
			wake.swap(waiting);
		}
		if (on_done && in_flight == 0 && (end_answered || Stopped())) {
			done.swap(on_done);
		}
	}
	Start(calls);
	for (auto &interrupt : wake) {
		interrupt.Callback();
	}
	if (done) {
		done();
	}
}

bool SendBuffer::Closed() const {
	lock_guard<mutex> guard(lock);
	return closed;
}

bool SendBuffer::ReaderDone() const {
	lock_guard<mutex> guard(lock);
	return reader_done;
}

bool SendBuffer::Done() const {
	lock_guard<mutex> guard(lock);
	return in_flight == 0 && (end_answered || Stopped());
}

string SendBuffer::Error() const {
	lock_guard<mutex> guard(lock);
	return error;
}

bool SendBuffer::PeerGone() const {
	lock_guard<mutex> guard(lock);
	return peer_gone;
}

idx_t SendBuffer::QueuedBytes() const {
	lock_guard<mutex> guard(lock);
	return queued_bytes;
}

#ifdef SKEIN_TESTING
idx_t SendBuffer::InFlightBytes() const {
	lock_guard<mutex> guard(lock);
	return in_flight_bytes;
}
#endif

} // namespace skein
