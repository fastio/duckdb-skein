#include "skein/exec/chunk_batch.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"

#include <lz4.h>

#include <chrono>

namespace skein {

using namespace duckdb;

//! Below this a batch is not worth compressing
static constexpr idx_t MIN_COMPRESS_BYTES = 256;
//! A compressed batch starts with its uncompressed size, little endian
static constexpr idx_t RAW_SIZE_BYTES = 4;

static int64_t NanosSince(std::chrono::steady_clock::time_point start) {
	return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - start).count();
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
	}
	void MoveTo(butil::IOBuf &target) {
		appender.move_to(target);
	}

private:
	butil::IOBufAppender appender;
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

void Serialize(Serializer &serializer, vector<unique_ptr<DataChunk>> &chunks) {
	serializer.WriteList(100, "chunks", chunks.size(), [&](Serializer::List &list, idx_t i) {
		list.WriteObject([&](Serializer &object) { chunks[i]->Serialize(object); });
	});
}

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

ChunkBatch EncodeBatch(vector<unique_ptr<DataChunk>> &chunks, bool compress) {
	ChunkBatch batch;
	for (auto &chunk : chunks) {
		batch.rows += chunk->size();
	}
	auto started = std::chrono::steady_clock::now();
	if (!compress) {
		IOBufWriteStream stream;
		BinarySerializer serializer(stream);
		serializer.Begin();
		Serialize(serializer, chunks);
		serializer.End();
		stream.MoveTo(batch.data);
		batch.serialize_ns = NanosSince(started);
		batch.raw_bytes = batch.data.size();
		return batch;
	}
	// lz4 wants its input in one piece
	MemoryStream stream;
	BinarySerializer serializer(stream);
	serializer.Begin();
	Serialize(serializer, chunks);
	serializer.End();
	batch.serialize_ns = NanosSince(started);
	auto raw = const_char_ptr_cast(stream.GetData());
	auto raw_bytes = stream.GetPosition();
	batch.raw_bytes = raw_bytes;
	if (raw_bytes >= MIN_COMPRESS_BYTES && raw_bytes <= idx_t(LZ4_MAX_INPUT_SIZE)) {
		started = std::chrono::steady_clock::now();
		auto bound = LZ4_compressBound(NumericCast<int>(raw_bytes));
		string out(RAW_SIZE_BYTES + NumericCast<idx_t>(bound), '\0');
		auto written = LZ4_compress_default(raw, &out[RAW_SIZE_BYTES], NumericCast<int>(raw_bytes), bound);
		batch.compress_ns = MaxValue<int64_t>(NanosSince(started), 1);
		if (written > 0 && NumericCast<idx_t>(written) + RAW_SIZE_BYTES < raw_bytes) {
			auto size = NumericCast<uint32_t>(raw_bytes);
			for (idx_t i = 0; i < RAW_SIZE_BYTES; i++) {
				out[i] = char((size >> (8 * i)) & 0xFF);
			}
			batch.data.append(out.data(), RAW_SIZE_BYTES + NumericCast<idx_t>(written));
			batch.compressed = true;
			return batch;
		}
	}
	batch.data.append(raw, raw_bytes);
	return batch;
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
