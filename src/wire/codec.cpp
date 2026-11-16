#include "skein/wire/codec.hpp"

#include "duckdb/common/checksum.hpp"
#include "duckdb/common/exception.hpp"
#include "lz4.hpp"

#include <chrono>
#include <cstring>

namespace skein {

using namespace duckdb;

//! Below this a data frame is not worth compressing
static constexpr idx_t MIN_COMPRESS_BYTES = 256;

static int64_t NanosSince(std::chrono::steady_clock::time_point start) {
	return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - start).count();
}

static bool ValidFrameType(uint8_t type) {
	return type >= static_cast<uint8_t>(FrameType::HELLO) && type <= static_cast<uint8_t>(FrameType::SECRET_RESPONSE);
}

// Header layout, little endian: type u8, codec u8, reserved u16, wire_bytes u32, raw_bytes u32, reserved u32,
// checksum u64.
string EncodeFrame(FrameType type, const string &payload, FrameEncodeStats *stats, bool compress) {
	if (payload.size() > WIRE_MAX_PAYLOAD_BYTES) {
		throw IOException("skein: a %s frame of %llu bytes exceeds the frame size limit", FrameTypeToString(type),
		                  payload.size());
	}
	WireHeader header;
	header.type = type;
	header.raw_bytes = NumericCast<uint32_t>(payload.size());
	auto started = std::chrono::steady_clock::now();
	header.checksum = payload.empty() ? 0 : Checksum(const_data_ptr_cast(payload.data()), payload.size());
	if (stats) {
		stats->checksum_ns = NanosSince(started);
	}

	string frame(WIRE_HEADER_BYTES, '\0');
	idx_t wire_bytes = payload.size();
	if (compress && !IsControlFrame(type) && payload.size() >= MIN_COMPRESS_BYTES) {
		started = std::chrono::steady_clock::now();
		auto bound = duckdb_lz4::LZ4_compressBound(NumericCast<int>(payload.size()));
		frame.resize(WIRE_HEADER_BYTES + NumericCast<idx_t>(bound));
		auto written = duckdb_lz4::LZ4_compress_default(payload.data(), &frame[WIRE_HEADER_BYTES],
		                                                NumericCast<int>(payload.size()), bound);
		if (written > 0 && NumericCast<idx_t>(written) < payload.size()) {
			header.codec = WireCodec::LZ4;
			wire_bytes = NumericCast<idx_t>(written);
		}
		if (stats) {
			stats->compress_ns = NanosSince(started);
			stats->compressed = header.codec == WireCodec::LZ4;
		}
	}
	frame.resize(WIRE_HEADER_BYTES + wire_bytes);
	if (header.codec == WireCodec::NONE && !payload.empty()) {
		memcpy(&frame[WIRE_HEADER_BYTES], payload.data(), payload.size());
	}
	header.wire_bytes = NumericCast<uint32_t>(wire_bytes);

	auto out = data_ptr_cast(&frame[0]);
	out[0] = static_cast<uint8_t>(header.type);
	out[1] = static_cast<uint8_t>(header.codec);
	Store<uint32_t>(header.wire_bytes, out + 4);
	Store<uint32_t>(header.raw_bytes, out + 8);
	Store<uint64_t>(header.checksum, out + 16);
	return frame;
}

WireHeader DecodeHeader(const_data_ptr_t in) {
	WireHeader header;
	if (!ValidFrameType(in[0]) || in[1] > static_cast<uint8_t>(WireCodec::LZ4)) {
		throw IOException("skein: malformed frame header (type %d, codec %d)", int(in[0]), int(in[1]));
	}
	header.type = static_cast<FrameType>(in[0]);
	header.codec = static_cast<WireCodec>(in[1]);
	header.wire_bytes = Load<uint32_t>(in + 4);
	header.raw_bytes = Load<uint32_t>(in + 8);
	header.checksum = Load<uint64_t>(in + 16);
	if (header.wire_bytes > WIRE_MAX_PAYLOAD_BYTES || header.raw_bytes > WIRE_MAX_PAYLOAD_BYTES ||
	    (header.codec == WireCodec::NONE && header.wire_bytes != header.raw_bytes)) {
		throw IOException("skein: malformed frame header (%u bytes on the wire, %u raw)", header.wire_bytes,
		                  header.raw_bytes);
	}
	return header;
}

string DecodePayload(const WireHeader &header, const string &body) {
	string payload;
	if (header.codec == WireCodec::LZ4) {
		payload.resize(header.raw_bytes);
		auto read = duckdb_lz4::LZ4_decompress_safe(body.data(), &payload[0], NumericCast<int>(body.size()),
		                                            NumericCast<int>(header.raw_bytes));
		if (read < 0 || NumericCast<uint32_t>(read) != header.raw_bytes) {
			throw IOException("skein: a %s frame does not decompress", FrameTypeToString(header.type));
		}
	} else {
		payload = body;
	}
	auto checksum = payload.empty() ? 0 : Checksum(const_data_ptr_cast(payload.data()), payload.size());
	if (checksum != header.checksum) {
		throw IOException("skein: checksum mismatch in a %s frame", FrameTypeToString(header.type));
	}
	return payload;
}

string RunWireSelftest() {
	idx_t frames = 0;
	auto round_trip = [&](FrameType type, const string &payload, WireCodec expected_codec) {
		auto frame = EncodeFrame(type, payload);
		auto header = DecodeHeader(const_data_ptr_cast(frame.data()));
		if (header.type != type || header.codec != expected_codec || header.raw_bytes != payload.size() ||
		    header.wire_bytes != frame.size() - WIRE_HEADER_BYTES ||
		    DecodePayload(header, frame.substr(WIRE_HEADER_BYTES)) != payload) {
			throw InternalException("skein wire selftest: a %s frame does not survive a round trip",
			                        FrameTypeToString(type));
		}
		frames++;
		return frame;
	};
	string compressible(100000, 'a');
	string incompressible;
	uint64_t state = 88172645463325252ULL;
	for (idx_t i = 0; i < 4096; i++) {
		state ^= state << 13;
		state ^= state >> 7;
		state ^= state << 17;
		incompressible.push_back(static_cast<char>(state & 0xff));
	}
	round_trip(FrameType::CANCEL, string(), WireCodec::NONE);
	round_trip(FrameType::TASK_REQUEST, EncodePayload(TaskRequestFrame {7, "scan-0", 2}), WireCodec::NONE);
	// control frames are never compressed, data frames only when that helps
	round_trip(FrameType::QUERY, compressible, WireCodec::NONE);
	round_trip(FrameType::DATA, string(100, 'a'), WireCodec::NONE);
	round_trip(FrameType::DATA, incompressible, WireCodec::NONE);
	auto data = round_trip(FrameType::DATA, compressible, WireCodec::LZ4);
	auto plain = EncodeFrame(FrameType::DATA, compressible, nullptr, false);
	if (DecodeHeader(const_data_ptr_cast(plain.data())).codec != WireCodec::NONE ||
	    plain.size() != WIRE_HEADER_BYTES + compressible.size()) {
		throw InternalException("skein wire selftest: a data frame was compressed against the request");
	}
	if (DecodePayload<TaskRequestFrame>(EncodePayload(TaskRequestFrame {7, "scan-0", 2})).scan_id != "scan-0") {
		throw InternalException("skein wire selftest: a payload does not survive a round trip");
	}

	idx_t detected = 0;
	auto expect_error = [&](const string &frame) {
		try {
			auto header = DecodeHeader(const_data_ptr_cast(frame.data()));
			DecodePayload(header, frame.substr(WIRE_HEADER_BYTES, header.wire_bytes));
		} catch (IOException &) {
			detected++;
			return;
		}
		throw InternalException("skein wire selftest: a corrupt frame was accepted");
	};
	auto flipped = round_trip(FrameType::DATA, incompressible, WireCodec::NONE);
	flipped[WIRE_HEADER_BYTES + 100] ^= 0x01;
	expect_error(flipped);
	auto flipped_compressed = data;
	flipped_compressed[flipped_compressed.size() - 1] ^= 0x40;
	expect_error(flipped_compressed);
	auto bad_type = data;
	bad_type[0] = 99;
	expect_error(bad_type);
	auto bad_length = round_trip(FrameType::CANCEL, string(), WireCodec::NONE);
	Store<uint32_t>(0xffffffff, data_ptr_cast(&bad_length[4]));
	expect_error(bad_length);
	return "ok: " + std::to_string(frames) + " frames round-tripped, " + std::to_string(detected) +
	       " corruptions detected, 100000 bytes compress to " + std::to_string(data.size() - WIRE_HEADER_BYTES);
}

} // namespace skein
