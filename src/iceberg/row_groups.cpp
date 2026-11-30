// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/iceberg/row_groups.hpp"

#include "skein/settings.hpp"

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
// rows of each row group is read here, and the statistics of the columns asked for; the rest is skipped over.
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
constexpr int32_t FILE_METADATA_SCHEMA = 2;
constexpr int32_t FILE_METADATA_ROW_GROUPS = 4;
constexpr int32_t SCHEMA_ELEMENT_TYPE = 1;
constexpr int32_t SCHEMA_ELEMENT_NAME = 4;
constexpr int32_t SCHEMA_ELEMENT_NUM_CHILDREN = 5;
constexpr int32_t SCHEMA_ELEMENT_CONVERTED_TYPE = 6;
constexpr int32_t SCHEMA_ELEMENT_LOGICAL_TYPE = 10;
constexpr int32_t ROW_GROUP_COLUMNS = 1;
constexpr int32_t ROW_GROUP_NUM_ROWS = 3;
constexpr int32_t COLUMN_CHUNK_META_DATA = 3;
constexpr int32_t COLUMN_META_DATA_STATISTICS = 12;
constexpr int32_t STATISTICS_MAX = 1;
constexpr int32_t STATISTICS_MIN = 2;
constexpr int32_t STATISTICS_NULL_COUNT = 3;
constexpr int32_t STATISTICS_MAX_VALUE = 5;
constexpr int32_t STATISTICS_MIN_VALUE = 6;

//! Of the schema of a file: a top-level column, by the position of its leaf among the leaves of the schema (the
//! position of its chunk in every row group); invalid for a nested column
struct TopLevelColumn {
	string name;
	optional_idx leaf;
	int32_t physical_type = -1;
	int32_t converted_type = -1;
	int32_t logical_type = -1;
};

class FooterReader {
public:
	FooterReader(const_data_ptr_t begin, idx_t size, const string &path_p)
	    : ptr(begin), end(begin + size), path(path_p) {
	}

	//! FileMetaData: its row_groups, with the statistics of the chunks at `leaves` (positions among the chunks
	//! of a row group), each in the place of its entry in `leaves`
	vector<ParquetRowGroup> RowGroups(const vector<optional_idx> &leaves) {
		vector<ParquetRowGroup> result;
		bool found = false;
		int32_t field = 0;
		uint8_t type;
		while (NextField(field, type)) {
			if (field != FILE_METADATA_ROW_GROUPS || type != COMPACT_LIST) {
				Skip(type, 0);
				continue;
			}
			found = true;
			RowGroupList(leaves, result);
		}
		if (!found) {
			Corrupt();
		}
		return result;
	}

	//! FileMetaData in one pass: its row groups, with the statistics of the top-level columns `names` in the order
	//! of `names`; `found` is what the schema says of each of them (no leaf when it has no such column). The schema
	//! comes before the row groups as writers write the fields (by id); row groups that come first are read once
	//! the schema is known, from where they are.
	vector<ParquetRowGroup> RowGroupStats(const vector<string> &names, vector<TopLevelColumn> &found) {
		vector<ParquetRowGroup> result;
		vector<optional_idx> leaves;
		bool schema_read = false;
		bool row_groups_found = false;
		const_data_ptr_t deferred = nullptr;
		int32_t field = 0;
		uint8_t type;
		while (NextField(field, type)) {
			if (field == FILE_METADATA_SCHEMA && type == COMPACT_LIST) {
				auto columns = SchemaColumns();
				found.clear();
				leaves.clear();
				for (auto &name : names) {
					TopLevelColumn match;
					for (auto &column : columns) {
						if (column.name == name) {
							match = column;
							break;
						}
					}
					leaves.push_back(match.leaf);
					found.push_back(std::move(match));
				}
				schema_read = true;
			} else if (field == FILE_METADATA_ROW_GROUPS && type == COMPACT_LIST) {
				row_groups_found = true;
				if (schema_read) {
					RowGroupList(leaves, result);
				} else {
					deferred = ptr;
					Skip(type, 0);
				}
			} else {
				Skip(type, 0);
			}
		}
		if (!row_groups_found) {
			Corrupt();
		}
		if (!schema_read) {
			// (no column of the names: the row groups without their statistics)
			found.assign(names.size(), TopLevelColumn());
			leaves.assign(names.size(), optional_idx());
		}
		if (deferred) {
			FooterReader(deferred, NumericCast<idx_t>(end - deferred), path).RowGroupList(leaves, result);
		}
		return result;
	}

private:
	//! A list of RowGroup, from its header on, into `result`
	void RowGroupList(const vector<optional_idx> &leaves, vector<ParquetRowGroup> &result) {
		uint8_t element_type;
		auto count = ListHeader(element_type);
		if (element_type != COMPACT_STRUCT) {
			Corrupt();
		}
		for (idx_t i = 0; i < count; i++) {
			result.push_back(RowGroup(leaves));
		}
	}

	//! The schema, a list of SchemaElement from its header on: its top-level columns
	vector<TopLevelColumn> SchemaColumns() {
		vector<TopLevelColumn> result;
		uint8_t element_type;
		auto count = ListHeader(element_type);
		if (element_type != COMPACT_STRUCT) {
			Corrupt();
		}
		// (flattened depth first; the root comes first)
		vector<TopLevelColumn> elements;
		vector<idx_t> children;
		for (idx_t i = 0; i < count; i++) {
			TopLevelColumn element;
			idx_t child_count = 0;
			SchemaElement(element, child_count);
			elements.push_back(std::move(element));
			children.push_back(child_count);
		}
		idx_t leaf = 0;
		idx_t next = 1;
		auto top_level = elements.empty() ? 0 : children[0];
		for (idx_t c = 0; c < top_level && next < elements.size(); c++) {
			auto column = elements[next];
			if (children[next] == 0) {
				column.leaf = leaf;
			}
			// (the elements of its subtree, and the leaves among them)
			idx_t pending = 1;
			while (pending > 0 && next < elements.size()) {
				pending--;
				if (children[next] == 0) {
					leaf++;
				} else {
					pending += children[next];
				}
				next++;
			}
			result.push_back(std::move(column));
		}
		return result;
	}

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

	//! RowGroup: its num_rows, and the statistics of its chunks at `leaves`
	ParquetRowGroup RowGroup(const vector<optional_idx> &leaves) {
		ParquetRowGroup result;
		result.columns.resize(leaves.size());
		int64_t rows = -1;
		int32_t field = 0;
		uint8_t type;
		while (NextField(field, type)) {
			if (field == ROW_GROUP_NUM_ROWS && type == COMPACT_I64) {
				rows = ZigZag();
			} else if (field == ROW_GROUP_COLUMNS && type == COMPACT_LIST && !leaves.empty()) {
				uint8_t element_type;
				auto count = ListHeader(element_type);
				if (element_type != COMPACT_STRUCT) {
					Corrupt();
				}
				for (idx_t chunk = 0; chunk < count; chunk++) {
					bool wanted = false;
					for (auto &leaf : leaves) {
						wanted = wanted || (leaf.IsValid() && leaf.GetIndex() == chunk);
					}
					if (!wanted) {
						Skip(COMPACT_STRUCT, 2);
						continue;
					}
					auto stats = ColumnChunk();
					for (idx_t i = 0; i < leaves.size(); i++) {
						if (leaves[i].IsValid() && leaves[i].GetIndex() == chunk) {
							result.columns[i] = stats;
						}
					}
				}
			} else {
				Skip(type, 1);
			}
		}
		if (rows < 0) {
			Corrupt();
		}
		result.rows = NumericCast<idx_t>(rows);
		return result;
	}

	//! ColumnChunk: the statistics of its meta_data
	ParquetColumnStats ColumnChunk() {
		ParquetColumnStats result;
		int32_t field = 0;
		uint8_t type;
		while (NextField(field, type)) {
			if (field != COLUMN_CHUNK_META_DATA || type != COMPACT_STRUCT) {
				Skip(type, 3);
				continue;
			}
			int32_t meta_field = 0;
			uint8_t meta_type;
			while (NextField(meta_field, meta_type)) {
				if (meta_field == COLUMN_META_DATA_STATISTICS && meta_type == COMPACT_STRUCT) {
					Statistics(result);
				} else {
					Skip(meta_type, 4);
				}
			}
		}
		return result;
	}

	//! Statistics: min_value and max_value, or the deprecated min and max when they are missing, and null_count
	void Statistics(ParquetColumnStats &result) {
		string min, max, min_value, max_value;
		bool has_min = false, has_max = false, has_min_value = false, has_max_value = false;
		int32_t field = 0;
		uint8_t type;
		while (NextField(field, type)) {
			if (type == COMPACT_BINARY && field == STATISTICS_MIN) {
				min = Binary();
				has_min = true;
			} else if (type == COMPACT_BINARY && field == STATISTICS_MAX) {
				max = Binary();
				has_max = true;
			} else if (type == COMPACT_BINARY && field == STATISTICS_MIN_VALUE) {
				min_value = Binary();
				has_min_value = true;
			} else if (type == COMPACT_BINARY && field == STATISTICS_MAX_VALUE) {
				max_value = Binary();
				has_max_value = true;
			} else if (type == COMPACT_I64 && field == STATISTICS_NULL_COUNT) {
				auto nulls = ZigZag();
				if (nulls >= 0) {
					result.null_count = NumericCast<idx_t>(nulls);
				}
			} else {
				Skip(type, 5);
			}
		}
		if (has_min_value && has_max_value) {
			result.has_min_max = true;
			result.min = std::move(min_value);
			result.max = std::move(max_value);
			result.deprecated_min_max = false;
		} else if (has_min && has_max) {
			result.has_min_max = true;
			result.min = std::move(min);
			result.max = std::move(max);
			result.deprecated_min_max = true;
		}
	}

	//! SchemaElement: its type, converted_type, logicalType, name and num_children
	void SchemaElement(TopLevelColumn &element, idx_t &child_count) {
		int32_t field = 0;
		uint8_t type;
		while (NextField(field, type)) {
			if (field == SCHEMA_ELEMENT_TYPE && type == COMPACT_I32) {
				element.physical_type = NumericCast<int32_t>(ZigZag());
			} else if (field == SCHEMA_ELEMENT_CONVERTED_TYPE && type == COMPACT_I32) {
				element.converted_type = NumericCast<int32_t>(ZigZag());
			} else if (field == SCHEMA_ELEMENT_LOGICAL_TYPE && type == COMPACT_STRUCT) {
				element.logical_type = LogicalTypeMember();
			} else if (field == SCHEMA_ELEMENT_NAME && type == COMPACT_BINARY) {
				element.name = Binary();
			} else if (field == SCHEMA_ELEMENT_NUM_CHILDREN && type == COMPACT_I32) {
				auto children = ZigZag();
				if (children < 0) {
					Corrupt();
				}
				child_count = NumericCast<idx_t>(children);
			} else {
				Skip(type, 2);
			}
		}
	}

	//! LogicalType, a union: the id of the member it holds (0 when it holds none)
	int32_t LogicalTypeMember() {
		int32_t member = 0;
		int32_t field = 0;
		uint8_t type;
		while (NextField(field, type)) {
			if (type == COMPACT_STRUCT) {
				member = field;
			}
			Skip(type, 2);
		}
		return member;
	}

	string Binary() {
		auto size = Varint();
		auto begin = ptr;
		Advance(size);
		return string(const_char_ptr_cast(begin), NumericCast<size_t>(size));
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

namespace {

//! The footer of a Parquet file
string ReadFooter(ClientContext &context, const OpenFileInfo &file) {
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
	// (DuckDB's own setting, off unless set)
	const bool disable_prefetch = BoolSetting(context, "disable_parquet_prefetching", false);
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
		return end.substr(end.size() - TAIL_SIZE - footer_size, footer_size);
	}
	return ReadBytes(*handle, file_size - TAIL_SIZE - footer_size, footer_size);
}

} // namespace

vector<idx_t> ParquetRowGroupRows(ClientContext &context, const OpenFileInfo &file) {
	auto footer = ReadFooter(context, file);
	vector<idx_t> result;
	for (auto &row_group :
	     FooterReader(const_data_ptr_cast(footer.data()), footer.size(), file.path).RowGroups(vector<optional_idx>())) {
		result.push_back(row_group.rows);
	}
	return result;
}

vector<ParquetRowGroup> ParquetRowGroupStats(ClientContext &context, const OpenFileInfo &file,
                                             const vector<string> &names) {
	auto footer = ReadFooter(context, file);
	vector<TopLevelColumn> found;
	auto result =
	    FooterReader(const_data_ptr_cast(footer.data()), footer.size(), file.path).RowGroupStats(names, found);
	for (auto &row_group : result) {
		for (idx_t i = 0; i < names.size(); i++) {
			auto &stats = row_group.columns[i];
			auto valid = found[i].leaf.IsValid();
			stats.physical_type = valid ? found[i].physical_type : -1;
			stats.converted_type = valid ? found[i].converted_type : -1;
			stats.logical_type = valid ? found[i].logical_type : -1;
		}
	}
	return result;
}

} // namespace skein
