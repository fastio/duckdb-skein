#include "skein/iceberg/row_groups.hpp"

#include "duckdb/common/file_open_flags.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/storage/external_file_cache/caching_file_system.hpp"

#include <cstring>

namespace skein {

using namespace duckdb;

namespace {

//===--------------------------------------------------------------------===//
// The footer of a Parquet file is a FileMetaData struct in Thrift's compact protocol. Of it, only the number of
// rows of each row group is read here; everything else is skipped over.
//===--------------------------------------------------------------------===//
enum CompactType : uint8_t {
	COMPACT_STOP = 0,
	COMPACT_TRUE = 1,
	COMPACT_FALSE = 2,
	COMPACT_BYTE = 3,
	COMPACT_I16 = 4,
	COMPACT_I32 = 5,
	COMPACT_I64 = 6,
	COMPACT_DOUBLE = 7,
	COMPACT_BINARY = 8,
	COMPACT_LIST = 9,
	COMPACT_SET = 10,
	COMPACT_MAP = 11,
	COMPACT_STRUCT = 12,
	COMPACT_UUID = 13
};

//! Field ids of parquet.thrift
constexpr int32_t FILE_METADATA_ROW_GROUPS = 4;
constexpr int32_t ROW_GROUP_NUM_ROWS = 3;

class FooterReader {
public:
	FooterReader(const_data_ptr_t begin, idx_t size, const string &path_p)
	    : ptr(begin), end(begin + size), path(path_p) {
	}

	//! FileMetaData: the num_rows of its row_groups
	vector<idx_t> RowGroupRows() {
		vector<idx_t> result;
		bool found = false;
		int32_t field = 0;
		uint8_t type;
		while (NextField(field, type)) {
			if (field != FILE_METADATA_ROW_GROUPS || type != COMPACT_LIST) {
				Skip(type, 0);
				continue;
			}
			found = true;
			uint8_t element_type;
			auto count = ListHeader(element_type);
			if (element_type != COMPACT_STRUCT) {
				Corrupt();
			}
			for (idx_t i = 0; i < count; i++) {
				result.push_back(RowGroupRows(1));
			}
		}
		if (!found) {
			Corrupt();
		}
		return result;
	}

private:
	[[noreturn]] void Corrupt() {
		throw IOException("skein: the footer of \"%s\" is not the metadata of a Parquet file", path);
	}

	uint8_t Byte() {
		if (ptr >= end) {
			Corrupt();
		}
		return *ptr++;
	}

	void Advance(uint64_t bytes) {
		if (bytes > NumericCast<uint64_t>(end - ptr)) {
			Corrupt();
		}
		ptr += bytes;
	}

	uint64_t Varint() {
		uint64_t result = 0;
		for (idx_t shift = 0; shift < 64; shift += 7) {
			auto byte = Byte();
			result |= uint64_t(byte & 0x7F) << shift;
			if (!(byte & 0x80)) {
				return result;
			}
		}
		Corrupt();
	}

	int64_t ZigZag() {
		auto value = Varint();
		return static_cast<int64_t>(value >> 1) ^ -static_cast<int64_t>(value & 1);
	}

	//! The next field of the struct being read: false at its end. `field`: the id of the field before it, 0 at the
	//! beginning of a struct.
	bool NextField(int32_t &field, uint8_t &type) {
		auto header = Byte();
		if (header == COMPACT_STOP) {
			return false;
		}
		type = header & 0x0F;
		auto delta = header >> 4;
		field = delta ? field + delta : NumericCast<int32_t>(ZigZag());
		return true;
	}

	//! The header of a list or set: the number of elements
	idx_t ListHeader(uint8_t &element_type) {
		auto header = Byte();
		element_type = header & 0x0F;
		idx_t count = header >> 4;
		if (count == 0x0F) {
			count = Varint();
		}
		// (every element takes a byte at least)
		if (count > NumericCast<idx_t>(end - ptr)) {
			Corrupt();
		}
		return count;
	}

	//! RowGroup: its num_rows
	idx_t RowGroupRows(idx_t depth) {
		int64_t rows = -1;
		int32_t field = 0;
		uint8_t type;
		while (NextField(field, type)) {
			if (field == ROW_GROUP_NUM_ROWS && type == COMPACT_I64) {
				rows = ZigZag();
			} else {
				Skip(type, depth);
			}
		}
		if (rows < 0) {
			Corrupt();
		}
		return NumericCast<idx_t>(rows);
	}

	void Skip(uint8_t type, idx_t depth) {
		// (the metadata nests a few structs deep; this bounds what a file that is something else can do)
		if (depth > 64) {
			Corrupt();
		}
		switch (type) {
		case COMPACT_TRUE:
		case COMPACT_FALSE:
			// the value of a Boolean field is in its header
			return;
		case COMPACT_BYTE:
			Advance(1);
			return;
		case COMPACT_I16:
		case COMPACT_I32:
		case COMPACT_I64:
			Varint();
			return;
		case COMPACT_DOUBLE:
			Advance(8);
			return;
		case COMPACT_UUID:
			Advance(16);
			return;
		case COMPACT_BINARY:
			Advance(Varint());
			return;
		case COMPACT_LIST:
		case COMPACT_SET: {
			uint8_t element_type;
			auto count = ListHeader(element_type);
			for (idx_t i = 0; i < count; i++) {
				SkipElement(element_type, depth + 1);
			}
			return;
		}
		case COMPACT_MAP: {
			auto count = Varint();
			if (count == 0) {
				return;
			}
			if (count > NumericCast<uint64_t>(end - ptr)) {
				Corrupt();
			}
			auto types = Byte();
			for (uint64_t i = 0; i < count; i++) {
				SkipElement(types >> 4, depth + 1);
				SkipElement(types & 0x0F, depth + 1);
			}
			return;
		}
		case COMPACT_STRUCT: {
			int32_t field = 0;
			uint8_t field_type;
			while (NextField(field, field_type)) {
				Skip(field_type, depth + 1);
			}
			return;
		}
		default:
			Corrupt();
		}
	}

	//! An element of a list, set or map: a Boolean one is a byte of its own there
	void SkipElement(uint8_t type, idx_t depth) {
		if (type == COMPACT_TRUE || type == COMPACT_FALSE) {
			Advance(1);
			return;
		}
		Skip(type, depth);
	}

private:
	const_data_ptr_t ptr;
	const_data_ptr_t end;
	const string &path;
};

string ReadBytes(CachingFileHandle &handle, idx_t location, idx_t size) {
	string bytes(size, '\0');
	auto buffers = handle.Read(size, location);
	buffers.CopyTo(data_ptr_cast(&bytes[0]), size);
	return bytes;
}

} // namespace

vector<idx_t> ParquetRowGroupRows(ClientContext &context, const OpenFileInfo &file) {
	// The file is opened and its end read the way the Parquet reader does both, so that the reads of the footer
	// are the same ranges of the file for the two and the external file cache has them for the second one.
	static constexpr idx_t ESTIMATED_FOOTER_RATIO = 1000;
	static constexpr idx_t MIN_PREFETCH_SIZE = 16384;
	static constexpr idx_t MAX_PREFETCH_SIZE = 262144;
	// length of the footer (4 bytes), magic bytes (4)
	static constexpr idx_t TAIL_SIZE = 8;

	auto fs = CachingFileSystem::Get(context);
	auto flags = FileFlags::FILE_FLAGS_READ;
	flags.SetRequestSizing(RequestSizing::BY_READER);
	auto handle = fs.OpenFile(context, file, flags);
	auto &path = file.path;
	auto file_size = handle->GetFileSize();
	if (!handle->CanSeek() || file_size < 12) {
		throw InvalidInputException("skein: \"%s\" is too small to be a Parquet file, or cannot be read from its end",
		                            path);
	}
	bool disable_prefetch = false;
	Value setting;
	if (context.TryGetCurrentSetting("disable_parquet_prefetching", setting) && !setting.IsNull()) {
		disable_prefetch = BooleanValue::Get(setting.DefaultCastAs(LogicalType::BOOLEAN));
	}
	idx_t prefetch_size = TAIL_SIZE;
	if (!disable_prefetch) {
		prefetch_size = ClampValue(file_size / ESTIMATED_FOOTER_RATIO, MIN_PREFETCH_SIZE, MAX_PREFETCH_SIZE);
		prefetch_size = MinValue(NextPowerOfTwo(prefetch_size), file_size);
	}
	auto end = ReadBytes(*handle, file_size - prefetch_size, prefetch_size);
	auto tail = const_data_ptr_cast(end.data()) + end.size() - TAIL_SIZE;
	if (memcmp(tail + 4, "PARE", 4) == 0) {
		throw NotImplementedException("skein: \"%s\" has an encrypted footer, which is not read here", path);
	}
	if (memcmp(tail + 4, "PAR1", 4) != 0) {
		throw InvalidInputException("No magic bytes found at end of file '%s'", path);
	}
	idx_t footer_size = Load<uint32_t>(tail);
	if (footer_size == 0 || file_size < 12 + footer_size) {
		throw IOException("Footer length error in file '%s'", path);
	}
	if (footer_size <= end.size() - TAIL_SIZE) {
		auto footer = const_data_ptr_cast(end.data()) + end.size() - TAIL_SIZE - footer_size;
		return FooterReader(footer, footer_size, path).RowGroupRows();
	}
	auto footer = ReadBytes(*handle, file_size - TAIL_SIZE - footer_size, footer_size);
	return FooterReader(const_data_ptr_cast(footer.data()), footer_size, path).RowGroupRows();
}

} // namespace skein
