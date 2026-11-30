// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// send-buffer: the batches one sender transmits to one receiver on another node
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/exec/chunk_batch.hpp"
#include "skein/exec/chunk_collector.hpp"
#include "skein/exec/receiver.hpp"
#include "skein/exec/remote_exec.hpp"

#include "duckdb/common/mutex.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/parallel/interrupt.hpp"

#include <deque>
#include <functional>

namespace brpc {
class Channel;
} // namespace brpc

namespace skein {

struct TransmitCall;

//! Batches on their way to one receiver, bounded by bytes, of which at most `window_bytes` are in TransmitChunks
//! calls that are not answered yet; an empty window takes one batch of any size. The receiver answers a call late
//! when its reader falls behind, so a full buffer is how a slow reader holds the sender back; nothing here waits
//! on a thread. A receiver with several senders holds the windows of all of them: `window_bytes` is this sender's
//! share (SenderWindow). Calls hold a reference to the buffer: create it with make_shared_ptr.
class SendBuffer : public duckdb::enable_shared_from_this<SendBuffer> {
public:
	//! Throws IOException when `address` (the receiver's node, host:port of its brpc server) does not resolve
	SendBuffer(string address, ReceiverKey key, string sender_id, idx_t limit_bytes,
	           idx_t window_bytes = DEFAULT_WINDOW_BYTES);

	//! Takes the batch (moved from) when there is room for it; an empty buffer takes any batch. BLOCKED: not
	//! taken, interrupt.Callback() follows once it may be offered again. STOP: the receiver is closed, a call
	//! failed, or Finish was called.
	ChunkOffer Offer(ChunkBatch &batch, const duckdb::InterruptState &interrupt);
	//! The sender ended (END_OF_STREAM or EXCEPTION). Sent once every batch before it has left, with their number:
	//! the receiver holds the end until it has them all (ReceiveQueue::Finish). `on_done` is called once when
	//! Done() becomes true, at once when it is.
	void Finish(WorkerEvent end, std::function<void()> on_done = nullptr);

	//! The receiver answered "closed": it takes no more batches
	bool Closed() const;
	//! It answered "closed" because its reader needs no more rows (TransmitResponse::reader_done)
	bool ReaderDone() const;
	//! The end was answered, or nothing more will be sent (closed, or a call failed), and no call is in flight
	bool Done() const;
	//! Of the first call that failed; empty when none did
	string Error() const;
	//! That call failed because the receiver's node is gone (PeerGone): nobody is left to tell
	bool PeerGone() const;
	//! Bytes taken and not yet answered
	idx_t QueuedBytes() const;
#ifdef SKEIN_TESTING
	//! Bytes in calls that are not answered yet
	idx_t InFlightBytes() const;
#endif
	//! The largest batch a call carries: Offer refuses a larger one (STOP), and Error() says so
	static idx_t MaxBatchBytes();

private:
	friend struct TransmitCall;

	//! Calls that may start now; started by the caller once the lock is released
	vector<TransmitCall *> TakeCalls();
	void Start(vector<TransmitCall *> &calls);
	void Answered(TransmitCall &call);
	bool Stopped() const;

	const string address;
	const ReceiverKey key;
	const string sender_id;
	const idx_t limit_bytes;
	const idx_t window_bytes;
	duckdb::shared_ptr<brpc::Channel> channel;

	mutable duckdb::mutex lock;
	std::deque<ChunkBatch> pending;
	//! Of the next batch that leaves: a receiver that keeps the batches of a sender in order goes by it
	uint64_t next_seq = 0;
	idx_t queued_bytes = 0;
	idx_t in_flight = 0;
	idx_t in_flight_bytes = 0;
	bool closed = false;
	bool reader_done = false;
	string error;
	bool peer_gone = false;
	bool finishing = false;
	bool end_sent = false;
	bool end_answered = false;
	WorkerEvent end;
	std::function<void()> on_done;
	vector<duckdb::InterruptState> waiting;
};

} // namespace skein
