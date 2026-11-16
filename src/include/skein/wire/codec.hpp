//===----------------------------------------------------------------------===//
// wire-codec: frames as bytes
//
// A frame is a fixed 24-byte header followed by its payload, the BinarySerializer form of the frame's contract
// struct (contracts/frame.hpp). Data frames are lz4-compressed when that makes them smaller; every payload
// carries a checksum of its uncompressed bytes.
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/frame.hpp"

#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"

namespace skein {

static constexpr idx_t WIRE_HEADER_BYTES = 24;
//! A frame larger than this is a protocol error, not an allocation
static constexpr idx_t WIRE_MAX_PAYLOAD_BYTES = idx_t(1) << 30;

enum class WireCodec : uint8_t { NONE = 0, LZ4 = 1 };

//! A decoded frame: its type and the uncompressed payload
struct WireFrame {
	FrameType type = FrameType::PING;
	string payload;
};

struct WireHeader {
	FrameType type = FrameType::PING;
	WireCodec codec = WireCodec::NONE;
	//! Bytes that follow the header
	uint32_t wire_bytes = 0;
	//! Payload bytes after decompression
	uint32_t raw_bytes = 0;
	uint64_t checksum = 0;
};

//! What encoding one frame cost
struct FrameEncodeStats {
	bool compressed = false;
	int64_t checksum_ns = 0;
	//! Time in the compressor, whether or not its output was used
	int64_t compress_ns = 0;
};

//! Header and payload of one frame, ready to be written. Data frames are compressed when it pays off.
//! `compress` = false sends a data frame as it is.
string EncodeFrame(FrameType type, const string &payload, FrameEncodeStats *stats = nullptr, bool compress = true);
//! Throws IOException on a malformed header
WireHeader DecodeHeader(duckdb::const_data_ptr_t header);
//! `body` holds the wire_bytes that followed the header. Throws IOException when it is corrupt.
string DecodePayload(const WireHeader &header, const string &body);

template <class T>
string EncodePayload(const T &value) {
	duckdb::MemoryStream stream;
	duckdb::BinarySerializer serializer(stream);
	serializer.Begin();
	value.Serialize(serializer);
	serializer.End();
	return string(duckdb::const_char_ptr_cast(stream.GetData()), stream.GetPosition());
}

template <class T>
T DecodePayload(const string &payload) {
	// MemoryStream reads only from a mutable buffer.
	string copy = payload;
	duckdb::MemoryStream stream(duckdb::data_ptr_cast(&copy[0]), copy.size());
	duckdb::BinaryDeserializer deserializer(stream);
	deserializer.Begin();
	auto result = T::Deserialize(deserializer);
	deserializer.End();
	return result;
}

//! Internal: frames survive encoding with and without compression, and corruption is detected. Returns a report.
string RunWireSelftest();

} // namespace skein
