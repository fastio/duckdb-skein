// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/exec/chunk_batch.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/vector/dictionary_vector.hpp"

#include <lz4.h>

#include <chrono>
#include <cstdlib>
#include <memory>

namespace skein {

using namespace duckdb;

//! Below this a batch is not worth compressing
static constexpr idx_t MIN_COMPRESS_BYTES = 256;
//! A compressed batch starts with its uncompressed size, little endian
static constexpr idx_t RAW_SIZE_BYTES = 4;

static int64_t NanosSince(std::chrono::steady_clock::time_point start) {
	return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - start).count();
}

unique_ptr<DataChunk> SendView(DataChunk &chunk) {
	auto view = make_uniq<DataChunk>();
	view->InitializeEmpty(chunk.GetTypes());
	view->Reference(chunk);
	for (auto &column : view->data) {
		if (column.GetVectorType() != VectorType::DICTIONARY_VECTOR) {
			continue;
		}
		if (TypeIsConstantSize(column.GetType().InternalType())) {
			column.Flatten();
			continue;
		}
		auto dictionary_size = DictionaryVector::DictionarySize(column);
		if (dictionary_size.IsValid() && dictionary_size.GetIndex() > chunk.size()) {
			column.Flatten();
		}
	}
	return view;
}

CompressionChooser::CompressionChooser(WireCompression mode_p) : mode(mode_p) {
}

bool CompressionChooser::Compress() {
	if (mode != WireCompression::AUTO) {
		return mode == WireCompression::LZ4;
	}
	lock_guard<mutex> guard(lock);
	if (sampling) {
		return true;
	}
	if (++batches >= RUN_BATCHES) {
		sampling = true;
		batches = 0;
		sample_raw = sample_out = 0;
		sample_ns = 0;
		return true;
	}
	return use_lz4;
}

void CompressionChooser::Sampled(bool compressed, idx_t raw_bytes, idx_t out_bytes, int64_t compress_ns) {
	if (mode != WireCompression::AUTO || raw_bytes == 0) {
		return;
	}
	lock_guard<mutex> guard(lock);
	// batches that skipped the compressor (too small, or decided before sampling began) say nothing
	if (!sampling || compress_ns <= 0) {
		return;
	}
	sample_raw += raw_bytes;
	sample_out += compressed ? out_bytes : raw_bytes;
	sample_ns += compress_ns;
	if (++batches < SAMPLE_BATCHES) {
		return;
	}
	auto ratio = double(sample_out) / double(sample_raw);
	auto bytes_per_second = double(sample_raw) * 1e9 / double(MaxValue<int64_t>(sample_ns, 1));
	use_lz4 = ratio <= MAX_RATIO && bytes_per_second >= MIN_BYTES_PER_SECOND;
	sampling = false;
	batches = 0;
}

namespace {

//! Serialized bytes go straight into the blocks of an IOBuf
class IOBufWriteStream : public WriteStream {
public:
	void WriteData(const_data_ptr_t buffer, idx_t write_size) override {
		if (appender.append(buffer, write_size) != 0) {
			throw OutOfMemoryException("skein: could not allocate %llu bytes for a batch", write_size);
		}
		bytes += write_size;
	}
	void MoveTo(butil::IOBuf &target) {
		appender.move_to(target);
		bytes = 0;
	}
	idx_t Bytes() const {
		return bytes;
	}

private:
	butil::IOBufAppender appender;
	idx_t bytes = 0;
};

//! Reads the blocks of an IOBuf where they are
class IOBufReadStream : public ReadStream {
public:
	explicit IOBufReadStream(const butil::IOBuf &data_p) : data(data_p), blocks(data_p.backing_block_num()) {
	}

	void ReadData(data_ptr_t buffer, idx_t read_size) override {
		while (read_size > 0) {
			if (block >= blocks) {
				throw IOException("skein: a batch ends in the middle of a chunk");
			}
			auto piece = data.backing_block(block);
			auto size = MinValue<idx_t>(read_size, piece.size() - offset);
			memcpy(buffer, piece.data() + offset, size);
			buffer += size;
			read_size -= size;
			offset += size;
			if (offset == piece.size()) {
				block++;
				offset = 0;
			}
		}
	}
	void ReadData(QueryContext, data_ptr_t buffer, idx_t read_size) override {
		ReadData(buffer, read_size);
	}

private:
	const butil::IOBuf &data;
	const idx_t blocks;
	idx_t block = 0;
	idx_t offset = 0;
};

void Deserialize(ReadStream &stream, vector<unique_ptr<DataChunk>> &out) {
	BinaryDeserializer deserializer(stream);
	deserializer.Begin();
	deserializer.ReadList(100, "chunks", [&](Deserializer::List &list, idx_t) {
		list.ReadObject([&](Deserializer &object) {
			auto chunk = make_uniq<DataChunk>();
			chunk->Deserialize(object);
			out.push_back(std::move(chunk));
		});
	});
	deserializer.End();
}

} // namespace

//! The chunks of a batch are the elements of a list (field 100) of one object: each is serialized on its own as
//! it is added, and the bytes around them, which hold their number, are written when the batch is finished.
struct BatchWriter::Body {
	Body() : serializer(stream) {
	}
	IOBufWriteStream stream;
	BinarySerializer serializer;
};

BatchWriter::BatchWriter() {
}

BatchWriter::~BatchWriter() {
}

idx_t BatchWriter::Bytes() const {
	return body ? body->stream.Bytes() : 0;
}

void BatchWriter::Add(DataChunk &chunk) {
	auto started = std::chrono::steady_clock::now();
	if (!body) {
		body = make_uniq<Body>();
	}
	body->serializer.Begin();
	chunk.Serialize(body->serializer);
	body->serializer.End();
	rows += chunk.size();
	chunks++;
	serialize_ns += NanosSince(started);
}

ChunkBatch BatchWriter::Finish(bool compress) {
	auto started = std::chrono::steady_clock::now();
	MemoryStream frame;
	BinarySerializer serializer(frame);
	serializer.Begin();
	serializer.WriteList(100, "chunks", chunks, [](Serializer::List &, idx_t) {});
	serializer.End();
	// the object's terminator comes after the chunks
	const idx_t tail_bytes = sizeof(field_id_t);
	D_ASSERT(frame.GetPosition() > tail_bytes);
	const idx_t head_bytes = frame.GetPosition() - tail_bytes;
	auto head = const_char_ptr_cast(frame.GetData());
	auto tail = head + head_bytes;

	butil::IOBuf elements;
	if (body) {
		body->stream.MoveTo(elements);
	}
	ChunkBatch batch;
	batch.rows = rows;
	batch.raw_bytes = head_bytes + elements.size() + tail_bytes;
	batch.serialize_ns = serialize_ns + NanosSince(started);
	body.reset();
	rows = 0;
	chunks = 0;
	serialize_ns = 0;

	auto raw_bytes = batch.raw_bytes;
	if (compress && raw_bytes >= MIN_COMPRESS_BYTES && raw_bytes <= idx_t(LZ4_MAX_INPUT_SIZE)) {
		started = std::chrono::steady_clock::now();
		// lz4 wants its input in one piece
		auto raw = make_unsafe_uniq_array_uninitialized<char>(raw_bytes);
		memcpy(raw.get(), head, head_bytes);
		elements.copy_to(raw.get() + head_bytes, elements.size());
		memcpy(raw.get() + head_bytes + elements.size(), tail, tail_bytes);
		auto bound = LZ4_compressBound(NumericCast<int>(raw_bytes));
		// malloc: the batch takes the block over and frees it, so it is
		// neither zeroed before lz4 writes it nor copied afterwards
		auto out_bytes = RAW_SIZE_BYTES + NumericCast<idx_t>(bound);
		std::unique_ptr<char, void (*)(void *)> out(static_cast<char *>(malloc(out_bytes)), free);
		if (!out) {
			throw OutOfMemoryException("skein: could not allocate %llu bytes for a batch", out_bytes);
		}
		auto written = LZ4_compress_default(raw.get(), out.get() + RAW_SIZE_BYTES, NumericCast<int>(raw_bytes), bound);
		batch.compress_ns = MaxValue<int64_t>(NanosSince(started), 1);
		if (written > 0 && NumericCast<idx_t>(written) + RAW_SIZE_BYTES < raw_bytes) {
			auto size = NumericCast<uint32_t>(raw_bytes);
			for (idx_t i = 0; i < RAW_SIZE_BYTES; i++) {
				out.get()[i] = char((size >> (8 * i)) & 0xFF);
			}
			auto sent_bytes = RAW_SIZE_BYTES + NumericCast<idx_t>(written);
			// shrink: while it is queued a batch holds only the bytes it
			// sends, which is what a send buffer counts for it
			auto block = out.release();
			auto shrunk = static_cast<char *>(realloc(block, sent_bytes));
			out.reset(shrunk ? shrunk : block);
			if (batch.data.append_user_data(out.get(), sent_bytes, free) != 0) {
				throw OutOfMemoryException("skein: could not allocate %llu bytes for a batch", sent_bytes);
			}
			out.release();
			batch.compressed = true;
			return batch;
		}
	}
	batch.data.append(head, head_bytes);
	batch.data.append(elements);
	batch.data.append(tail, tail_bytes);
	return batch;
}

ChunkBatch EncodeBatch(vector<unique_ptr<DataChunk>> &chunks, bool compress) {
	BatchWriter writer;
	for (auto &chunk : chunks) {
		writer.Add(*chunk);
	}
	return writer.Finish(compress);
}

void DecodeBatch(const butil::IOBuf &data, bool compressed, vector<unique_ptr<DataChunk>> &out) {
	if (data.empty()) {
		throw IOException("skein: a batch is empty");
	}
	if (!compressed) {
		IOBufReadStream stream(data);
		Deserialize(stream, out);
		return;
	}
	if (data.size() < RAW_SIZE_BYTES) {
		throw IOException("skein: a compressed batch of %llu bytes is truncated", idx_t(data.size()));
	}
	// lz4 reads its input in one piece: a batch in one block is read where it is, one in many is merged first
	string merged;
	auto bytes = static_cast<const char *>(data.fetch1());
	if (data.backing_block_num() > 1) {
		data.copy_to(&merged);
		bytes = merged.data();
	}
	uint32_t size = 0;
	for (idx_t i = 0; i < RAW_SIZE_BYTES; i++) {
		size |= uint32_t(uint8_t(bytes[i])) << (8 * i);
	}
	if (size > uint32_t(LZ4_MAX_INPUT_SIZE)) {
		throw IOException("skein: a compressed batch claims %llu bytes", idx_t(size));
	}
	if (size == 0) {
		throw IOException("skein: a batch is empty");
	}
	auto raw = make_unsafe_uniq_array_uninitialized<data_t>(size);
	auto read = LZ4_decompress_safe(bytes + RAW_SIZE_BYTES, char_ptr_cast(raw.get()),
	                                NumericCast<int>(data.size() - RAW_SIZE_BYTES), NumericCast<int>(size));
	if (read < 0 || NumericCast<uint32_t>(read) != size) {
		throw IOException("skein: a compressed batch is corrupt");
	}
	MemoryStream stream(raw.get(), size);
	Deserialize(stream, out);
}

} // namespace skein
