// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// rpc-sources: what a sub-query on a node asks its initiator for and sends it (splits, secrets, rows)
//===----------------------------------------------------------------------===//
#include "skein/exec/rpc_worker.hpp"

#include "skein/exec/exec_helpers.hpp"
#include "skein/exec/send_buffer.hpp"
#include "skein/rpc/rpc_call.hpp"
#include "skein/rpc/rpc_channels.hpp"
#include "skein/rpc/rpc_pool.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/parallel/interrupt.hpp"

#include "skein_rpc.pb.h"

#include <brpc/controller.h>

namespace skein {

using namespace duckdb;

//===--------------------------------------------------------------------===//
// RpcTaskSource
//===--------------------------------------------------------------------===//
namespace {

struct SplitsCall : public google::protobuf::Closure {
	shared_ptr<RpcTaskSource> source;
	//! Held until the call's completion callback has run
	shared_ptr<brpc::Channel> channel;
	std::function<void(SplitsCall &)> answered;
	brpc::Controller cntl;
	rpc::SplitsRequest request;
	rpc::SplitsResponse response;

	void Run() override {
		unique_ptr<SplitsCall> self(this);
		answered(*this);
	}
};

TaskSourceResult Exhausted() {
	TaskSourceResult result;
	result.exhausted = true;
	return result;
}

} // namespace

RpcTaskSource::RpcTaskSource(string initiator_p, string query_id_p, string worker_id_p,
                             shared_ptr<ServerCounters> counters_p, std::function<void(const string &)> on_failure_p,
                             std::function<void()> on_lost_p)
    : initiator(std::move(initiator_p)), query_id(std::move(query_id_p)), worker_id(std::move(worker_id_p)),
      counters(std::move(counters_p)), on_failure(std::move(on_failure_p)), on_lost(std::move(on_lost_p)) {
}

TaskSourceResult RpcTaskSource::Request(const string &scan_id, idx_t count) {
	struct Answer {
		mutex lock;
		std::condition_variable ready;
		bool done = false;
		TaskSourceResult result;
	};
	auto answer = make_shared_ptr<Answer>();
	RequestAsync(scan_id, count, [answer](TaskSourceResult result) {
		{
			lock_guard<mutex> guard(answer->lock);
			answer->result = std::move(result);
			answer->done = true;
		}
		answer->ready.notify_all();
	});
	unique_lock<mutex> guard(answer->lock);
	answer->ready.wait(guard, [&]() { return answer->done; });
	return std::move(answer->result);
}

void RpcTaskSource::RequestAsync(const string &scan_id, idx_t count, TaskCallback done) {
	shared_ptr<brpc::Channel> channel;
	try {
		channel = ChannelCache::Get(initiator, ChannelKind::CONTROL);
	} catch (std::exception &ex) {
		on_failure(ErrorData(ex).RawMessage());
		done(Exhausted());
		return;
	}
	auto call = new SplitsCall();
	call->channel = channel;
	call->request.set_query_id(query_id);
	call->request.set_worker_id(worker_id);
	call->request.set_scan_id(scan_id);
	call->request.set_count(count);
	// the initiator answers once there are splits for this worker, however long that takes
	PrepareCall(call->cntl, -1);
	auto id = call->cntl.call_id().value;
	{
		lock_guard<mutex> guard(lock);
		if (cancelled) {
			delete call;
			done(Exhausted());
			return;
		}
		calls.insert(id);
	}
	auto sent = NowUs();
	auto counters_p = counters;
	auto failure = on_failure;
	auto lost = on_lost;
	auto address = initiator;
	// (the source outlives the call: the closure holds it)
	call->answered = [this, id, sent, counters_p, failure, lost, address, done](SplitsCall &answered) {
		bool was_cancelled;
		{
			lock_guard<mutex> guard(lock);
			calls.erase(id);
			was_cancelled = cancelled;
		}
		auto waited = NowUs() - sent;
		counters_p->task_requests++;
		counters_p->task_wait_us += waited;
		RaiseMax(counters_p->max_task_wait_us, waited);
		if (answered.cntl.Failed() && was_cancelled) {
			done(Exhausted());
			return;
		}
		if (answered.cntl.Failed() && lost) {
			// (the scan ends only once the sub-query is stopped)
			// (what a call that came to nothing sets off is not for brpc's thread, and must not be lost)
			OfferOrRun([lost, done]() {
				lost();
				done(Exhausted());
			});
			return;
		}
		if (answered.cntl.Failed() || answered.response.has_error()) {
			auto error = answered.cntl.Failed() ? CallError(answered.cntl, address) : answered.response.error();
			// (the scan ends only once the sub-query has failed: it must not end as if it had read everything)
			OfferOrRun([failure, error, done]() {
				failure(error);
				done(Exhausted());
			});
			return;
		}
		// (on a thread of brpc's: the scan reads the splits)
		TaskSourceResult result;
		result.encoded_splits = answered.cntl.response_attachment().to_string();
		result.exhausted = answered.response.exhausted();
		done(std::move(result));
	};
	// the closure keeps this source alive until it has run
	call->source = shared_from_this();
	rpc::SkeinService_Stub stub(channel.get());
	stub.RequestSplits(&call->cntl, &call->request, &call->response, call);
}

void RpcTaskSource::Fill(rpc::ScanRead &read, const string &scan_id, const ScanRead &totals) {
	read.set_scan_id(scan_id);
	read.set_splits(totals.splits);
	read.set_rows(totals.rows);
	read.set_bytes(totals.bytes);
	read.set_output_rows(totals.output_rows);
	if (totals.runtime_filters > 0) {
		read.set_runtime_filters(totals.runtime_filters);
	}
}

void RpcTaskSource::ScanFiltered(const string &scan_id, idx_t columns) {
	lock_guard<mutex> guard(lock);
	auto &read = reads[scan_id];
	read.runtime_filters = MaxValue<idx_t>(read.runtime_filters, columns);
}

void RpcTaskSource::SplitRead(const string &scan_id, idx_t rows, idx_t bytes, idx_t output_rows) {
	// (most splits are within PROGRESS_INTERVAL_US of the last report: nothing of a call is made for them)
	ScanRead totals;
	{
		lock_guard<mutex> guard(lock);
		auto &read = reads[scan_id];
		read.splits++;
		read.rows += rows;
		read.bytes += bytes;
		read.output_rows += output_rows;
		auto now = NowUs();
		if (cancelled || now - read.sent_us < PROGRESS_INTERVAL_US) {
			return;
		}
		read.sent_us = now;
		totals = read;
	}
	// (lost, the totals go with the answer to the sub-query as well. Totals sent by two threads can arrive in either
	// order: the initiator keeps the larger ones)
	using Call = UnansweredCall<rpc::ProgressRequest, rpc::ProgressResponse>;
	SendUnanswered<rpc::ProgressRequest, rpc::ProgressResponse>(
	    initiator,
	    [&](Call &call) {
		    Fill(*call.request.mutable_read(), scan_id, totals);
		    call.request.set_query_id(query_id);
		    call.request.set_worker_id(worker_id);
	    },
	    [](brpc::Channel &channel, Call *call) {
		    rpc::SkeinService_Stub(&channel).ReportProgress(&call->cntl, &call->request, &call->response, call);
	    });
}

void RpcTaskSource::Reads(rpc::ExecResponse &response) {
	lock_guard<mutex> guard(lock);
	for (auto &entry : reads) {
		Fill(*response.add_reads(), entry.first, entry.second);
	}
}

void RpcTaskSource::Cancel() {
	duckdb::set<uint64_t> pending;
	{
		lock_guard<mutex> guard(lock);
		cancelled = true;
		pending = calls;
	}
	for (auto id : pending) {
		brpc::StartCancel(brpc::CallId {id});
	}
}

//===--------------------------------------------------------------------===//
// RpcSecretSource
//===--------------------------------------------------------------------===//
RpcSecretSource::RpcSecretSource(string initiator_p, string query_id_p, shared_ptr<ServerCounters> counters_p)
    : initiator(std::move(initiator_p)), query_id(std::move(query_id_p)), counters(std::move(counters_p)) {
}

SecretDesc RpcSecretSource::Renew(const string &type, const string &name, const string &fingerprint) {
	auto channel = ChannelCache::Get(initiator, ChannelKind::CONTROL);
	brpc::Controller cntl;
	// the initiator may have to ask its catalog
	PrepareCall(cntl, -1);
	rpc::RenewSecretRequest request;
	request.set_query_id(query_id);
	request.set_type(type);
	request.set_name(name);
	request.set_fingerprint(fingerprint);
	rpc::RenewSecretResponse response;
	auto id = cntl.call_id().value;
	{
		lock_guard<mutex> guard(lock);
		if (cancelled) {
			throw IOException("skein: the sub-query was cancelled while the %s secret \"%s\" was renewed", type, name);
		}
		calls.insert(id);
	}
	rpc::SkeinService_Stub stub(channel.get());
	stub.RenewSecret(&cntl, &request, &response, nullptr);
	bool was_cancelled;
	{
		lock_guard<mutex> guard(lock);
		calls.erase(id);
		was_cancelled = cancelled;
	}
	if (was_cancelled) {
		throw IOException("skein: the sub-query was cancelled while the %s secret \"%s\" was renewed", type, name);
	}
	if (cntl.Failed()) {
		throw IOException("skein: the initiator is gone, the %s secret \"%s\" cannot be renewed: %s", type, name,
		                  CallError(cntl, initiator));
	}
	if (response.has_error()) {
		throw IOException("skein: the initiator could not renew the %s secret \"%s\": %s", type, name,
		                  response.error());
	}
	auto secret = DecodeSecret(cntl.response_attachment().to_string());
	counters->secret_renewals++;
	return secret;
}

void RpcSecretSource::Cancel() {
	duckdb::set<uint64_t> pending;
	{
		lock_guard<mutex> guard(lock);
		cancelled = true;
		pending = calls;
	}
	for (auto id : pending) {
		brpc::StartCancel(brpc::CallId {id});
	}
}

//===--------------------------------------------------------------------===//
// RpcChunkConsumer
//===--------------------------------------------------------------------===//
struct RpcChunkConsumer::Locals {
	mutex lock;
	set<Local *> live;
};

class RpcChunkConsumer::Local : public ChunkConsumerLocal {
public:
	explicit Local(shared_ptr<Locals> owner_p) : owner(std::move(owner_p)) {
		if (owner) {
			lock_guard<mutex> guard(owner->lock);
			owner->live.insert(this);
		}
	}
	~Local() override {
		if (owner) {
			lock_guard<mutex> guard(owner->lock);
			owner->live.erase(this);
		}
	}

	//! Uncontended while the thread runs; Flush takes it to seal what a thread left behind
	mutex lock;
	BatchWriter writer;
	//! When the first chunk of the batch was added
	int64_t since = 0;

private:
	shared_ptr<Locals> owner;
};

RpcChunkConsumer::RpcChunkConsumer(shared_ptr<SendBuffer> buffer_p, WireCompression compression_p, idx_t frame_bytes_p,
                                   shared_ptr<ServerCounters> counters_p)
    : buffer(std::move(buffer_p)), compression(compression_p), frame_bytes(frame_bytes_p),
      counters(std::move(counters_p)), chooser(compression_p), locals(make_shared_ptr<Locals>()),
      shared(make_uniq<Local>(nullptr)) {
}

RpcChunkConsumer::~RpcChunkConsumer() {
}

unique_ptr<ChunkConsumerLocal> RpcChunkConsumer::MakeLocal() {
	return make_uniq<Local>(locals);
}

void RpcChunkConsumer::Seal(Local &local) {
	if (local.writer.Empty()) {
		return;
	}
	Ready entry;
	entry.chunks = local.writer.Chunks();
	entry.batch = local.writer.Finish(chooser.Compress());
	lock_guard<mutex> guard(lock);
	ready.push_back(std::move(entry));
	waiting++;
}

void RpcChunkConsumer::Add(Local &local, DataChunk &chunk) {
	if (local.writer.Empty()) {
		local.since = NowUs();
	}
	local.writer.Add(chunk);
	rows += chunk.size();
	if (local.writer.Bytes() >= frame_bytes) {
		Seal(local);
	}
}

ChunkOffer RpcChunkConsumer::SendReady(const InterruptState &interrupt) {
	while (true) {
		// Most offers find nothing to send: they must not meet on the lock
		if (waiting == 0) {
			return ChunkOffer::ACCEPTED;
		}
		Ready entry;
		{
			lock_guard<mutex> guard(lock);
			if (ready.empty()) {
				return ChunkOffer::ACCEPTED;
			}
			entry = std::move(ready.front());
			ready.pop_front();
			waiting--;
		}
		// (the buffer empties the batch it takes)
		auto &batch = entry.batch;
		const auto compressed = batch.compressed;
		const auto raw_bytes = batch.raw_bytes;
		const auto wire_bytes = batch.data.size();
		const auto serialize_ns = batch.serialize_ns;
		const auto compress_ns = batch.compress_ns;
		auto offered = buffer->Offer(batch, interrupt);
		if (offered == ChunkOffer::ACCEPTED) {
			chooser.Sampled(compressed, raw_bytes, wire_bytes, compress_ns);
			counters->data_batches++;
			counters->data_chunks += NumericCast<int64_t>(entry.chunks);
			counters->data_compressed_batches += compressed ? 1 : 0;
			counters->data_raw_bytes += NumericCast<int64_t>(raw_bytes);
			counters->data_wire_bytes += NumericCast<int64_t>(wire_bytes);
			counters->data_serialize_ns += serialize_ns;
			counters->data_compress_ns += compress_ns;
			continue;
		}
		lock_guard<mutex> guard(lock);
		ready.push_front(std::move(entry));
		waiting++;
		return offered;
	}
}

ChunkOffer RpcChunkConsumer::Offer(DataChunk &chunk, const InterruptState &interrupt,
                                   optional_ptr<ChunkConsumerLocal> local_p) {
	if (cancelled) {
		return ChunkOffer::STOP;
	}
	auto &local = local_p ? local_p->Cast<Local>() : *shared;
	if (chunk.size() > 0) {
		lock_guard<mutex> guard(local.lock);
		if (!local.writer.Empty() && NowUs() - local.since >= MAX_PENDING_US) {
			Seal(local);
		}
	}
	// Before the chunk is taken: should the buffer be full, the chunk is offered again, and must not be in a
	// batch already.
	auto sent = SendReady(interrupt);
	if (sent != ChunkOffer::ACCEPTED || chunk.size() == 0) {
		return sent;
	}
	auto view = SendView(chunk);
	lock_guard<mutex> guard(local.lock);
	Add(local, *view);
	return ChunkOffer::ACCEPTED;
}

void RpcChunkConsumer::Combine(ChunkConsumerLocal &local_p) {
	auto &local = local_p.Cast<Local>();
	lock_guard<mutex> guard(local.lock);
	Seal(local);
}

void RpcChunkConsumer::Take(unique_ptr<DataChunk> chunk, optional_ptr<ChunkConsumerLocal> local_p) {
	if (!chunk || chunk->size() == 0) {
		return;
	}
	auto &local = local_p ? local_p->Cast<Local>() : *shared;
	lock_guard<mutex> guard(local.lock);
	Add(local, *chunk);
}

ChunkOffer RpcChunkConsumer::Send(const InterruptState &interrupt) {
	if (cancelled) {
		return ChunkOffer::STOP;
	}
	return SendReady(interrupt);
}

void RpcChunkConsumer::SealAll() {
	{
		lock_guard<mutex> guard(shared->lock);
		Seal(*shared);
	}
	lock_guard<mutex> guard(locals->lock);
	for (auto local : locals->live) {
		lock_guard<mutex> local_guard(local->lock);
		Seal(*local);
	}
}

ChunkOffer RpcChunkConsumer::TryFlush(const InterruptState &interrupt) {
	SealAll();
	if (cancelled) {
		return ChunkOffer::STOP;
	}
	return SendReady(interrupt);
}

bool RpcChunkConsumer::Flush() {
	SealAll();
	while (true) {
		auto signal = make_shared_ptr<InterruptDoneSignalState>();
		{
			lock_guard<mutex> guard(lock);
			flushing = signal;
		}
		if (cancelled) {
			return false;
		}
		InterruptState interrupt {weak_ptr<InterruptDoneSignalState>(signal)};
		auto sent = SendReady(interrupt);
		if (sent != ChunkOffer::BLOCKED) {
			lock_guard<mutex> guard(lock);
			flushing.reset();
			return sent == ChunkOffer::ACCEPTED;
		}
		signal->Await();
	}
}

void RpcChunkConsumer::Finish(WorkerEvent end, std::function<void()> on_done) {
	buffer->Finish(std::move(end), std::move(on_done));
}

void RpcChunkConsumer::Cancel() {
	cancelled = true;
	shared_ptr<InterruptDoneSignalState> signal;
	{
		lock_guard<mutex> guard(lock);
		signal = flushing;
	}
	if (signal) {
		signal->Signal();
	}
}

bool RpcChunkConsumer::Done() const {
	return buffer->Done();
}

bool RpcChunkConsumer::Closed() const {
	return buffer->Closed();
}

bool RpcChunkConsumer::ReaderDone() const {
	return buffer->ReaderDone();
}

string RpcChunkConsumer::Error() const {
	return buffer->Error();
}

bool RpcChunkConsumer::PeerGone() const {
	return buffer->PeerGone();
}

} // namespace skein
