//===----------------------------------------------------------------------===//
// Payloads in DuckDB's binary serialization, as one buffer each: what skein sends in the attachments of its calls
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"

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

//! What `read(deserializer)` returns of a buffer EncodeBinary made; throws when the bytes are not that. The bytes
//! are read where they are: MemoryStream takes a mutable buffer but only reads from it here, as DuckDB's own readers
//! of const strings do (TypeValue::GetType), and a copy of a plan or a bloom filter would cost as much as reading it.
template <class READ>
auto DecodeBinary(const duckdb::string &bytes, READ &&read) -> decltype(read(std::declval<duckdb::Deserializer &>())) {
	duckdb::MemoryStream stream(duckdb::data_ptr_cast(const_cast<char *>(bytes.data())), bytes.size());
	duckdb::BinaryDeserializer deserializer(stream);
	deserializer.Begin();
	auto result = read(static_cast<duckdb::Deserializer &>(deserializer));
	deserializer.End();
	return result;
}

} // namespace skein
