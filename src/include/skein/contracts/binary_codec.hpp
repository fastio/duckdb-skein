// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// Payloads in DuckDB's binary serialization, as one buffer each: what skein sends in the attachments of its calls
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/serializer/read_stream.hpp"

#include <cstring>

#include <utility>

namespace skein {

//! What `write(serializer)` writes, as one buffer
template <class WRITE>
duckdb::string EncodeBinary(WRITE &&write) {
	duckdb::MemoryStream stream;
	duckdb::BinarySerializer serializer(stream);
	serializer.Begin();
	write(static_cast<duckdb::Serializer &>(serializer));
	serializer.End();
	return duckdb::string(duckdb::const_char_ptr_cast(stream.GetData()), stream.GetPosition());
}

//! Reads a buffer it does not own, in place
class ConstReadStream : public duckdb::ReadStream {
public:
	ConstReadStream(duckdb::const_data_ptr_t data_p, duckdb::idx_t size_p) : data(data_p), size(size_p) {
	}

	void ReadData(duckdb::data_ptr_t buffer, duckdb::idx_t read_size) override {
		if (read_size > size - position) {
			throw duckdb::SerializationException("Failed to deserialize: not enough data in buffer to fulfill read "
			                                     "request");
		}
		memcpy(buffer, data + position, read_size);
		position += read_size;
	}
	void ReadData(duckdb::QueryContext, duckdb::data_ptr_t buffer, duckdb::idx_t read_size) override {
		ReadData(buffer, read_size);
	}

private:
	duckdb::const_data_ptr_t data;
	duckdb::idx_t size;
	duckdb::idx_t position = 0;
};

//! What `read(deserializer)` returns of a buffer EncodeBinary made; throws when the bytes are not that
template <class READ>
auto DecodeBinary(const duckdb::string &bytes, READ &&read) -> decltype(read(std::declval<duckdb::Deserializer &>())) {
	ConstReadStream stream(duckdb::const_data_ptr_cast(bytes.data()), bytes.size());
	duckdb::BinaryDeserializer deserializer(stream);
	deserializer.Begin();
	auto result = read(static_cast<duckdb::Deserializer &>(deserializer));
	deserializer.End();
	return result;
}

} // namespace skein
