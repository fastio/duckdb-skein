// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// ordered-merge: the rows of workers that each return theirs in order, merged into one stream in that order
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/exec/receiver.hpp"

#include "duckdb/common/mutex.hpp"

#include <functional>

namespace skein {

//! The k-way merge of a gather whose workers each return their rows in order. A worker is a slot, read from the
//! sender that has its rows: one that runs them again for a lost worker takes the slot over. Rows are compared by
//! one column, the sort key create_sort_key made: a BLOB compared byte by byte, or a BIGINT that holds those bytes
//! and is compared as an unsigned number. The merge returns the other columns: the rows from `offset` on, `limit`
//! of them (0: all). Next is called by one reader at a time.
class OrderedMerge {
public:
	//! `senders`: the sender of each slot when the scan starts
	OrderedMerge(vector<string> senders, idx_t key_column, idx_t limit, idx_t offset);

	//! Slot `slot` is read from `sender` from now on; safe to call while Next runs
	void SetSender(idx_t slot, const string &sender);
	//! Called on the reader's thread with each chunk the merge takes, and the sender it is of
	void OnTaken(std::function<void(const string &sender, const duckdb::DataChunk &chunk)> callback);
	//! EVENT: in `result` merged rows (DATA), or an EXCEPTION, of a sender that ended with it (node_id is the sender)
	//! or of the queue (no node_id). PENDING: it waits for the next rows of a slot, and `on_ready` is registered with
	//! `queue` for them. CLOSED: every slot ended, the limit is reached, or the queue was closed.
	StreamPoll Next(ReceiveQueue &queue, WorkerEvent &result, std::function<void()> on_ready);
	//! The rows up to the limit are out: what the senders still send is not needed
	bool LimitReached() const;
	//! From now on Next returns no rows: it drops what the senders that have not ended still send, returns the
	//! EXCEPTION each of them ends with, and CLOSED once all have ended. For a reader that has the end of one
	//! sender it cannot go on without, and waits for what the others end with.
	void Discard();
	idx_t Slots() const {
		return slots.size();
	}

private:
	struct Slot {
		string sender;
		duckdb::unique_ptr<duckdb::DataChunk> chunk;
		idx_t row = 0;
		bool ended = false;
		//! It ended with an EXCEPTION, which Next returned
		bool failed = false;
		//! The sort keys of `chunk`, by row: of a BLOB key, or of a BIGINT one
		vector<duckdb::string_t> blob_keys;
		vector<uint64_t> int_keys;

		bool HasRow() const {
			return chunk && row < chunk->size();
		}
	};

	//! Takes the next chunk of each slot that has no row left. True when every slot that has not ended has one;
	//! false when Next returns `poll` (PENDING, CLOSED, or EVENT with an exception in `result`) instead
	bool Refill(ReceiveQueue &queue, WorkerEvent &result, const std::function<void()> &on_ready, StreamPoll &poll);
	//! Whether row `a` of slot `x` comes before row `b` of slot `y`
	bool Less(const Slot &x, idx_t a, const Slot &y, idx_t b) const;
	//! Whether the current row of slot `x` comes after that of slot `y`: by the key, then by the slot. The order of
	//! the heap Next takes rows by, which is also that of the scan of the slots it replaces.
	bool After(idx_t x, idx_t y) const;
	void Keep(Slot &slot, duckdb::unique_ptr<duckdb::DataChunk> chunk);

	const idx_t key_column;
	const idx_t limit;
	const idx_t offset;
	//! Guards the senders of the slots; the rest is the reader's
	mutable duckdb::mutex lock;
	vector<Slot> slots;
	std::function<void(const string &, const duckdb::DataChunk &)> on_taken;
	vector<duckdb::LogicalType> output_types;
	//! The slots that have a row, while Next merges (After)
	vector<idx_t> heap;
	idx_t skipped = 0;
	idx_t emitted = 0;
	bool done = false;
	bool limit_reached = false;
	bool discarding = false;
};

} // namespace skein
