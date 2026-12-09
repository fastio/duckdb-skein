// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/exec/ordered_merge.hpp"

#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"

#include <algorithm>
#include <cstring>

namespace skein {

using namespace duckdb;

OrderedMerge::OrderedMerge(vector<string> senders, idx_t key_column_p, idx_t limit_p, idx_t offset_p)
    : key_column(key_column_p), limit(limit_p), offset(offset_p) {
	slots.resize(senders.size());
	for (idx_t s = 0; s < senders.size(); s++) {
		slots[s].sender = std::move(senders[s]);
	}
	done = slots.empty();
}

void OrderedMerge::SetSender(idx_t slot, const string &sender) {
	lock_guard<mutex> guard(lock);
	D_ASSERT(slot < slots.size());
	slots[slot].sender = sender;
}

void OrderedMerge::OnTaken(std::function<void(const string &, const DataChunk &)> callback) {
	on_taken = std::move(callback);
}

bool OrderedMerge::LimitReached() const {
	return limit_reached;
}

void OrderedMerge::Discard() {
	discarding = true;
	for (auto &slot : slots) {
		slot.chunk.reset();
		slot.ended = slot.ended || slot.failed;
	}
}

void OrderedMerge::Keep(Slot &slot, unique_ptr<DataChunk> chunk) {
	if (key_column >= chunk->ColumnCount()) {
		throw InternalException("skein: an ordered gather got rows without their sort key (column %llu of %llu)",
		                        key_column, chunk->ColumnCount());
	}
	auto &keys = chunk->data[key_column];
	slot.blob_keys.clear();
	slot.int_keys.clear();
	switch (keys.GetType().id()) {
	case LogicalTypeId::BLOB:
		for (auto entry : keys.Values<string_t>()) {
			slot.blob_keys.push_back(entry.GetValue());
		}
		break;
	case LogicalTypeId::BIGINT:
		for (auto entry : keys.Values<int64_t>()) {
			slot.int_keys.push_back(static_cast<uint64_t>(entry.GetValue()));
		}
		break;
	default:
		throw InternalException("skein: the sort key of an ordered gather is a %s", keys.GetType().ToString());
	}
	if (output_types.empty()) {
		for (idx_t c = 0; c < chunk->ColumnCount(); c++) {
			if (c != key_column) {
				output_types.push_back(chunk->data[c].GetType());
			}
		}
	}
	slot.chunk = std::move(chunk);
	slot.row = 0;
}

bool OrderedMerge::Less(const Slot &x, idx_t a, const Slot &y, idx_t b) const {
	if (!x.int_keys.empty()) {
		return x.int_keys[a] < y.int_keys[b];
	}
	auto &left = x.blob_keys[a];
	auto &right = y.blob_keys[b];
	auto common = MinValue(left.GetSize(), right.GetSize());
	auto compared = memcmp(left.GetData(), right.GetData(), common);
	return compared < 0 || (compared == 0 && left.GetSize() < right.GetSize());
}

bool OrderedMerge::After(idx_t x, idx_t y) const {
	auto &left = slots[x];
	auto &right = slots[y];
	if (Less(right, right.row, left, left.row)) {
		return true;
	}
	return x > y && !Less(left, left.row, right, right.row);
}

bool OrderedMerge::Refill(ReceiveQueue &queue, WorkerEvent &result, const std::function<void()> &on_ready,
                          StreamPoll &poll) {
	for (auto &slot : slots) {
		while (!slot.ended && !slot.HasRow()) {
			string sender;
			{
				lock_guard<mutex> guard(lock);
				sender = slot.sender;
			}
			WorkerEvent event;
			poll = queue.TryNextOf(sender, event, on_ready);
			if (poll == StreamPoll::PENDING) {
				return false;
			}
			if (poll == StreamPoll::CLOSED) {
				done = true;
				return false;
			}
			switch (event.kind) {
			case WorkerEventKind::DATA:
				if (!event.chunk || event.chunk->size() == 0 || discarding) {
					continue;
				}
				if (on_taken) {
					on_taken(sender, *event.chunk);
				}
				Keep(slot, std::move(event.chunk));
				break;
			case WorkerEventKind::END_OF_STREAM:
				slot.ended = true;
				slot.chunk.reset();
				break;
			case WorkerEventKind::EXCEPTION:
				slot.failed = true;
				slot.ended = discarding;
				result = std::move(event);
				return false;
			}
		}
	}
	return true;
}

StreamPoll OrderedMerge::Next(ReceiveQueue &queue, WorkerEvent &result, std::function<void()> on_ready) {
	while (true) {
		if (done) {
			return StreamPoll::CLOSED;
		}
		auto poll = StreamPoll::EVENT;
		if (!Refill(queue, result, on_ready, poll)) {
			return poll;
		}
		// Every slot that has not ended has a row now: a heap of them, the one whose row comes first on top
		// (of equal rows, the one of the first slot), so that a row costs log(slots) comparisons, not 2 * slots
		heap.clear();
		for (idx_t s = 0; s < slots.size(); s++) {
			if (!slots[s].ended) {
				heap.push_back(s);
			}
		}
		const auto after = [&](idx_t x, idx_t y) {
			return After(x, y);
		};
		std::make_heap(heap.begin(), heap.end(), after);
		auto output = make_uniq<DataChunk>();
		idx_t count = 0;
		while (count < STANDARD_VECTOR_SIZE) {
			if (heap.empty()) {
				done = true;
				break;
			}
			// the slot whose row comes first, and the first row of the others
			std::pop_heap(heap.begin(), heap.end(), after);
			const auto best = heap.back();
			heap.pop_back();
			optional_idx second;
			if (!heap.empty()) {
				second = heap.front();
			}
			// the rows of that slot up to the first row of the others go out in one copy
			auto &slot = slots[best];
			auto start = slot.row;
			auto end = start + 1;
			while (end < slot.chunk->size() && end - start < STANDARD_VECTOR_SIZE - count &&
			       (!second.IsValid() || !Less(slots[second.GetIndex()], slots[second.GetIndex()].row, slot, end))) {
				end++;
			}
			slot.row = end;
			if (skipped < offset) {
				auto skip = MinValue<idx_t>(end - start, offset - skipped);
				skipped += skip;
				start += skip;
			}
			auto rows = end - start;
			if (limit > 0) {
				rows = MinValue<idx_t>(rows, limit - emitted);
			}
			if (rows > 0) {
				if (output->ColumnCount() == 0) {
					output->Initialize(Allocator::DefaultAllocator(), output_types);
				}
				idx_t target = 0;
				for (idx_t c = 0; c < slot.chunk->ColumnCount(); c++) {
					if (c == key_column) {
						continue;
					}
					VectorOperations::Copy(slot.chunk->data[c], output->data[target++], start + rows, start, count);
				}
				count += rows;
				emitted += rows;
			}
			if (limit > 0 && emitted >= limit) {
				done = true;
				limit_reached = true;
				break;
			}
			if (!slot.HasRow()) {
				// (its next chunk first: Refill)
				break;
			}
			heap.push_back(best);
			std::push_heap(heap.begin(), heap.end(), after);
		}
		if (count > 0) {
			// (the copies filled the vectors without telling them how many rows they hold)
			output->SetChildCardinality(count);
			result = WorkerEvent();
			result.kind = WorkerEventKind::DATA;
			result.chunk = std::move(output);
			return StreamPoll::EVENT;
		}
	}
}

} // namespace skein
