// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/split/file_scan.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "duckdb/common/multi_file/table_function_multi_file.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/execution/execution_context.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"

#include "skein/errors.hpp"
#include "skein/iceberg/row_groups.hpp"
#include "skein/settings.hpp"

namespace skein {

using namespace duckdb;

namespace {

constexpr const char *PARQUET_SCAN = "parquet_scan";
constexpr const char *READ_CSV = "read_csv";
//! The files a CSV scan may have read its schema from for workers to run it: they travel with every sub-query
constexpr idx_t MAX_SAMPLE_FILES = 100;

// Named parameters of the scan the workers do not get as the statement gave them: what the schema and the files
// are found with, which the binding states as it was resolved here, and what only this node's planning uses.
const char *const RESOLVED_OPTIONS[] = {
    "filename",
    "hive_partitioning",
    "hive_types",
    "hive_type",
    "hive_types_autocast",
    "hive_type_autocast",
    "union_by_name",
    "allow_empty",
    "schema",
    "bound_schema",
    "file_row_number",
    "column_statistics",
    "maximum_sample_files",
    "maximum_files_for_stats",
    "explicit_cardinality",
};

// The same of a CSV scan. What steers how its schema and dialect are read stays as the statement gave it: the
// workers read them from the same files again.
const char *const RESOLVED_CSV_OPTIONS[] = {
    "filename",           "hive_partitioning", "hive_types", "hive_type", "hive_types_autocast",
    "hive_type_autocast", "union_by_name",
};

template <idx_t N>
bool IsOneOf(const string &name, const char *const (&options)[N]) {
	for (auto option : options) {
		if (StringUtil::CIEquals(name, option)) {
			return true;
		}
	}
	return false;
}

bool IsTrue(const Value &value) {
	if (value.IsNull()) {
		return false;
	}
	auto flag = value.DefaultTryCastAs(LogicalType::BOOLEAN);
	return flag && !flag->IsNull() && BooleanValue::Get(*flag);
}

// Where the planner's notes on a scan go: the info of its function. The Parquet scan binds by itself and leaves
// the place empty; the CSV scan keeps there the function that reads one file, which stays what its bind finds.
struct PlainScanInfo : public TableFunctionInfo {
	FileScanInfo notes;
};

struct WrappedScanInfo : public TableFunctionMultiFileInfo {
	explicit WrappedScanInfo(const TableFunctionMultiFileInfo &wrapped)
	    : TableFunctionMultiFileInfo(wrapped.function, wrapped.settings) {
	}
	FileScanInfo notes;
};

const MultiFileBindData &BindDataOf(const LogicalGet &get) {
	return get.bind_data->Cast<MultiFileBindData>();
}

//! scheme://authority of a path; empty for a path of the file system of the machine
string StoreOf(const string &path) {
	auto scheme = path.find("://");
	if (scheme == string::npos) {
		return string();
	}
	auto end = path.find('/', scheme + 3);
	return path.substr(0, end == string::npos ? path.size() : end);
}

//! The columns of the scan as the bound_schema option takes them: a STRUCT of column name to type name
Value BoundSchemaOf(const MultiFileBindData &bind) {
	child_list_t<Value> columns;
	for (idx_t i = 0; i < bind.names.size(); i++) {
		columns.emplace_back(bind.names[i].GetIdentifierName(), Value(bind.types[i].ToString()));
	}
	return Value::STRUCT(std::move(columns));
}

} // namespace

bool IsParquetScan(const LogicalGet &get) {
	auto name = get.function.GetName().GetIdentifierName();
	if (name != PARQUET_SCAN && name != "read_parquet") {
		return false;
	}
	return get.bind_data && dynamic_cast<const MultiFileBindData *>(get.bind_data.get()) != nullptr;
}

optional_idx ParquetValueSpan(ClientContext &context, const LogicalGet &get, idx_t column) {
	if (!IsParquetScan(get)) {
		return optional_idx();
	}
	auto &bind = BindDataOf(get);
	if (!bind.initial_reader || column >= bind.names.size() || column >= bind.types.size()) {
		return optional_idx();
	}
	auto &type = bind.types[column];
	if (!type.IsIntegral() && type.id() != LogicalTypeId::DATE) {
		return optional_idx();
	}
	for (auto &partition : bind.reader_bind.hive_partitioning_indexes) {
		// (a partition column is not what the file has under that name)
		if (partition.index == column) {
			return optional_idx();
		}
	}
	try {
		auto statistics = bind.initial_reader->GetStatistics(context, bind.names[column]);
		if (!statistics || statistics->GetType() != type || !NumericStats::HasMinMax(*statistics)) {
			return optional_idx();
		}
		auto number = [&](Value value, hugeint_t &result) {
			if (value.IsNull()) {
				return false;
			}
			if (type.id() == LogicalTypeId::DATE) {
				result = hugeint_t(value.GetValue<date_t>().days);
				return true;
			}
			if (!value.DefaultTryCastAs(LogicalType::HUGEINT)) {
				return false;
			}
			result = value.GetValue<hugeint_t>();
			return true;
		};
		hugeint_t least, largest;
		if (!number(NumericStats::Min(*statistics), least) || !number(NumericStats::Max(*statistics), largest)) {
			return optional_idx();
		}
		if (largest < least) {
			return optional_idx();
		}
		auto span = largest - least + hugeint_t(1);
		if (span > hugeint_t(NumericCast<int64_t>(NumericLimits<int64_t>::Maximum()))) {
			return optional_idx();
		}
		return optional_idx(NumericCast<idx_t>(Hugeint::Cast<int64_t>(span)));
	} catch (std::exception &ex) {
		// statistics that cannot be read are none
		RethrowIfFatal(ex);
		return optional_idx();
	}
}

bool ParquetFiltersKeepAll(ClientContext &context, const LogicalGet &get) {
	if (!IsParquetScan(get) || !get.table_filters.HasFilters() || get.table_filters.HasMultiColumnFilters()) {
		return false;
	}
	auto &bind = BindDataOf(get);
	if (!bind.initial_reader) {
		return false;
	}
	try {
		bool any = false;
		for (auto &entry : get.table_filters) {
			if (ExpressionFilter::IsOptionalFilter(entry.Filter())) {
				continue;
			}
			auto &filter = ExpressionFilter::GetExpressionFilter(entry.Filter(), "ParquetFiltersKeepAll");
			auto &column_index = get.GetColumnIndex(entry.GetIndex());
			if (filter.column_indexes.size() > 1 || column_index.IsVirtualColumn()) {
				return false;
			}
			const auto column = column_index.GetPrimaryIndex();
			if (column >= bind.names.size() || column >= bind.types.size()) {
				return false;
			}
			// (a filter of a field of a struct is not one of the column the statistics are of)
			if (column_index.HasChildren() || bind.types[column].IsNested()) {
				return false;
			}
			for (auto &partition : bind.reader_bind.hive_partitioning_indexes) {
				// (a partition column is not what the file has under that name)
				if (partition.index == column) {
					return false;
				}
			}
			auto statistics = bind.initial_reader->GetStatistics(context, bind.names[column]);
			if (!statistics || statistics->GetType() != bind.types[column] ||
			    filter.CheckStatistics(context, *statistics) != FilterPropagateResult::FILTER_ALWAYS_TRUE) {
				return false;
			}
			any = true;
		}
		return any;
	} catch (std::exception &ex) {
		// statistics that cannot be read are none
		RethrowIfFatal(ex);
		return false;
	}
}

namespace {

//! The values a filter of ranges keeps of its column, as numbers: those from `least` to `largest`
struct KeptRange {
	double least = 0;
	double largest = 0;
	bool has_least = false;
	bool has_largest = false;
};

//! A value of a column of whole numbers, dates or timestamps as a number that orders as the values do and counts
//! them (the days of a date). False for any other: amounts and measures are not spread evenly enough between their
//! least and largest for a range to say what part of the rows it keeps.
bool NumberOf(const Value &value, double &result) {
	if (value.IsNull()) {
		return false;
	}
	auto &type = value.type();
	switch (type.id()) {
	case LogicalTypeId::DATE:
		result = static_cast<double>(value.GetValueUnsafe<int32_t>());
		return true;
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS:
		result = static_cast<double>(value.GetValueUnsafe<int64_t>());
		return true;
	default:
		if (!type.IsIntegral()) {
			return false;
		}
		result = value.GetValue<double>();
		return Value::IsFinite(result);
	}
}

//! Narrows `range` by `expr`, the filter of a column of type `type`: comparisons of the column with constants of
//! its type, of which every one must hold. False for anything else.
bool NarrowRange(const Expression &expr, const LogicalType &type, KeptRange &range) {
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION) {
		if (expr.GetExpressionType() != ExpressionType::CONJUNCTION_AND) {
			return false;
		}
		for (auto &child : expr.Cast<BoundConjunctionExpression>().GetChildren()) {
			if (!NarrowRange(*child, type, range)) {
				return false;
			}
		}
		return true;
	}
	if (expr.GetExpressionType() == ExpressionType::OPERATOR_IS_NOT_NULL) {
		// (which a comparison states too)
		return true;
	}
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION ||
	    !BoundComparisonExpression::IsComparison(expr)) {
		return false;
	}
	ExpressionType comparison;
	auto constant = ExpressionFilter::TryGetColumnConstantComparison(expr.Cast<BoundFunctionExpression>(), comparison);
	double bound;
	if (!constant || constant->GetValue().type() != type || !NumberOf(constant->GetValue(), bound)) {
		return false;
	}
	switch (comparison) {
	case ExpressionType::COMPARE_GREATERTHAN:
		bound += 1;
		DUCKDB_EXPLICIT_FALLTHROUGH;
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		range.least = range.has_least ? MaxValue(range.least, bound) : bound;
		range.has_least = true;
		return true;
	case ExpressionType::COMPARE_LESSTHAN:
		bound -= 1;
		DUCKDB_EXPLICIT_FALLTHROUGH;
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		range.largest = range.has_largest ? MinValue(range.largest, bound) : bound;
		range.has_largest = true;
		return true;
	default:
		return false;
	}
}

} // namespace

optional<double> ParquetRangeFiltersKeep(ClientContext &context, const LogicalGet &get, double expected) {
	if (!IsParquetScan(get) || !get.table_filters.HasFilters() || get.table_filters.HasMultiColumnFilters()) {
		return optional<double>();
	}
	auto &bind = BindDataOf(get);
	if (!bind.initial_reader) {
		return optional<double>();
	}
	try {
		double kept = 1.0;
		bool ranged = false;
		// Whether the first file says where the kept values lie in every file: it is the only one, or every range
		// ends within its values
		const bool several = ReadsSeveralFiles(get);
		bool known = true;
		for (auto &entry : get.table_filters) {
			if (ExpressionFilter::IsOptionalFilter(entry.Filter())) {
				continue;
			}
			auto &filter = ExpressionFilter::GetExpressionFilter(entry.Filter(), "ParquetRangeFiltersKeep");
			auto &column_index = get.GetColumnIndex(entry.GetIndex());
			if (filter.column_indexes.size() > 1 || column_index.IsVirtualColumn()) {
				return optional<double>();
			}
			const auto column = column_index.GetPrimaryIndex();
			if (column >= bind.names.size() || column >= bind.types.size()) {
				return optional<double>();
			}
			auto &type = bind.types[column];
			if (column_index.HasChildren() || type.IsNested()) {
				return optional<double>();
			}
			for (auto &partition : bind.reader_bind.hive_partitioning_indexes) {
				// (a partition column is not what the file has under that name)
				if (partition.index == column) {
					return optional<double>();
				}
			}
			auto statistics = bind.initial_reader->GetStatistics(context, bind.names[column]);
			if (!statistics || statistics->GetType() != type) {
				return optional<double>();
			}
			if (filter.CheckStatistics(context, *statistics) == FilterPropagateResult::FILTER_ALWAYS_TRUE) {
				continue;
			}
			KeptRange range;
			double least, largest;
			if (!filter.expr || !NarrowRange(*filter.expr, type, range) || (!range.has_least && !range.has_largest) ||
			    !NumericStats::HasMinMax(*statistics) || !NumberOf(NumericStats::Min(*statistics), least) ||
			    !NumberOf(NumericStats::Max(*statistics), largest) || largest < least) {
				return optional<double>();
			}
			if (several &&
			    !(range.has_least && range.has_largest && range.least >= least && range.largest <= largest)) {
				known = false;
			}
			const double from = range.has_least ? MaxValue(range.least, least) : least;
			const double to = range.has_largest ? MinValue(range.largest, largest) : largest;
			// (the values of both ends count)
			kept *= to < from ? 0.0 : MinValue(1.0, (to - from + 1) / (largest - least + 1));
			ranged = true;
		}
		if (!ranged) {
			return optional<double>();
		}
		return known ? kept : MaxValue(kept, expected);
	} catch (std::exception &ex) {
		// statistics that cannot be read are none
		RethrowIfFatal(ex);
		return optional<double>();
	}
}

bool IsCsvScan(const LogicalGet &get) {
	auto name = get.function.GetName().GetIdentifierName();
	if (name != READ_CSV && name != "read_csv_auto") {
		return false;
	}
	auto bind = dynamic_cast<const MultiFileBindData *>(get.bind_data.get());
	return bind && dynamic_cast<const TableFunctionMultiFileData *>(bind->bind_data.get()) != nullptr;
}

string FileScanName(const LogicalGet &get) {
	string name = IsCsvScan(get) ? "read_csv" : "read_parquet";
	if (get.parameters.size() != 1) {
		return name;
	}
	auto &files = get.parameters[0];
	return name + "(" + (files.type().id() == LogicalTypeId::VARCHAR ? files.ToSQLString() : files.ToString()) + ")";
}

optional_ptr<FileScanInfo> FileScanInfoOf(const LogicalGet &get) {
	auto info = get.function.function_info.get();
	if (auto plain = dynamic_cast<PlainScanInfo *>(info)) {
		return &plain->notes;
	}
	if (auto wrapped = dynamic_cast<WrappedScanInfo *>(info)) {
		return &wrapped->notes;
	}
	return nullptr;
}

optional_ptr<FileScanInfo> AttachFileScanInfo(LogicalGet &get) {
	if (auto known = FileScanInfoOf(get)) {
		return known;
	}
	FileScanInfo *info;
	if (!get.function.function_info) {
		auto plain = make_shared_ptr<PlainScanInfo>();
		info = &plain->notes;
		get.function.function_info = std::move(plain);
	} else if (auto wrapper = dynamic_cast<TableFunctionMultiFileInfo *>(get.function.function_info.get())) {
		auto wrapped = make_shared_ptr<WrappedScanInfo>(*wrapper);
		info = &wrapped->notes;
		get.function.function_info = std::move(wrapped);
	} else {
		return nullptr;
	}
	if (!IsCsvScan(get)) {
		return info;
	}
	// The schema of the scan comes from the first files of the list, as many as the scan samples. The workers
	// need two of them at least: a scan of one file holds that file to the options that name columns more
	// strictly than a scan of several does.
	auto &bind = BindDataOf(get);
	auto wanted = MaxValue<idx_t>(bind.file_options.maximum_sample_files, 2);
	for (auto &file : bind.file_list->Files()) {
		if (info->sample.size() >= wanted) {
			break;
		}
		if (info->sample.size() >= MAX_SAMPLE_FILES) {
			info->sample.clear();
			info->sample_too_large = true;
			break;
		}
		info->sample.push_back(file);
	}
	return info;
}

bool ReadsSeveralFiles(const LogicalGet &get) {
	auto &bind = BindDataOf(get);
	return bind.file_list && bind.file_list->GetExpandResult() == FileExpandResult::MULTIPLE_FILES;
}

string FileScanBlocker(ClientContext &context, const LogicalGet &get) {
	auto &bind = BindDataOf(get);
	if (get.source_ordinality != OrdinalityType::WITHOUT_ORDINALITY) {
		return "WITH ORDINALITY";
	}
	if (get.parameters.size() != 1 || !get.children.empty() || get.function.get_multi_file_reader) {
		return "the scan is not one of files the statement names";
	}
	if (get.extra_info.sample_options) {
		return "the scan is sampled";
	}
	// The workers bind the files they are handed under the schema of this scan (bound_schema), which DuckDB does
	// for a schema that is read from one file and mapped onto the others by name.
	auto &options = bind.file_options;
	const bool csv = IsCsvScan(get);
	if (options.union_by_name) {
		return "the schema is combined from all files (union_by_name)";
	}
	if (!csv && options.maximum_sample_files != 1) {
		return "the schema is combined from several files (maximum_sample_files)";
	}
	if (csv) {
		// The workers read the schema and the dialect from the files they were read from here.
		auto info = FileScanInfoOf(get);
		if (info && info->sample_too_large) {
			return "the schema is read from more than " + to_string(MAX_SAMPLE_FILES) + " files (files_to_sniff)";
		}
		if (!info || info->sample.empty()) {
			return "the files the schema was read from are not known anymore";
		}
		for (auto &parameter : get.named_parameters) {
			auto name = StringUtil::Lower(parameter.first.GetIdentifierName());
			if (parameter.second.IsNull()) {
				continue;
			}
			if (name == "rejects_table" || name == "rejects_scan" ||
			    (name == "store_rejects" && IsTrue(parameter.second))) {
				return "the rows that cannot be read are stored in tables of this session (store_rejects)";
			}
		}
	}
	if (!options.schema.empty()) {
		return "the scan is given a schema by field id (schema)";
	}
	for (auto &parameter : get.named_parameters) {
		if (!parameter.second.IsNull() &&
		    StringUtil::CIEquals(parameter.first.GetIdentifierName(), "encryption_config")) {
			return "the files are encrypted with a key of this session (encryption_config)";
		}
	}
	for (auto &column : get.GetColumnIds()) {
		// (a scan that returns no column reads the one that stands for "any")
		if (column.IsVirtualColumn() && column.GetPrimaryIndex() != COLUMN_IDENTIFIER_EMPTY) {
			return "the statement reads a virtual column (filename, file_row_number, ...)";
		}
	}
	for (auto &type : bind.types) {
		try {
			if (TransformStringToLogicalType(type.ToString(), context) != type) {
				return "a column of type " + type.ToString() + " cannot be described to the workers";
			}
		} catch (std::exception &ex) {
			RethrowIfFatal(ex);
			return "a column of type " + type.ToString() + " cannot be described to the workers";
		}
	}
	auto files = bind.file_list->GetAllFiles();
	if (files.empty()) {
		return "the scan has no files";
	}
	auto store = StoreOf(files[0].path);
	for (auto &file : files) {
		string secret;
		if (file.extended_info && file.extended_info->TryGetSecretName(secret)) {
			return "a file is opened with a secret it names";
		}
		if (StoreOf(file.path) != store) {
			return "the files are in several buckets";
		}
	}
	return string();
}

FileScanBinding MakeFileScanBinding(const LogicalGet &get) {
	auto &bind = BindDataOf(get);
	auto &options = bind.file_options;
	const bool csv = IsCsvScan(get);
	FileScanBinding result;
	result.function = csv ? READ_CSV : PARQUET_SCAN;
	result.types = bind.types;
	for (auto &name : bind.names) {
		result.names.push_back(name.GetIdentifierName());
	}
	// how the files are read, as the statement said
	for (auto &parameter : get.named_parameters) {
		auto name = parameter.first.GetIdentifierName();
		if (parameter.second.IsNull()) {
			continue;
		}
		if (csv ? !IsOneOf(name, RESOLVED_CSV_OPTIONS) : !IsOneOf(name, RESOLVED_OPTIONS)) {
			result.options[name] = parameter.second;
		}
	}
	// what the files are read as, as it was found here
	if (csv) {
		auto info = FileScanInfoOf(get);
		for (auto &file : info->sample) {
			result.sample.push_back(file.ToValue());
		}
	} else {
		result.options["bound_schema"] = BoundSchemaOf(bind);
	}
	result.options["hive_partitioning"] = Value::BOOLEAN(options.hive_partitioning);
	if (options.hive_partitioning && !bind.reader_bind.hive_partitioning_indexes.empty()) {
		child_list_t<Value> hive_types;
		for (auto &partition : bind.reader_bind.hive_partitioning_indexes) {
			hive_types.emplace_back(partition.value, Value(bind.types[partition.index].ToString()));
		}
		result.options["hive_types"] = Value::STRUCT(std::move(hive_types));
	}
	if (options.hive_partitioning) {
		result.options["hive_types_autocast"] = Value::BOOLEAN(false);
	}
	if (options.filename) {
		result.options["filename"] = Value(options.filename_column);
	}
	if (!csv && options.file_row_number) {
		result.options["file_row_number"] = Value::BOOLEAN(true);
	}
	return result;
}

shared_ptr<FileScanSource> MakeFileScanSource(const LogicalGet &get) {
	auto &bind = BindDataOf(get);
	auto result = make_shared_ptr<FileScanSource>();
	result->files = bind.file_list->GetAllFiles();
	result->file_options = bind.file_options;
	result->names = bind.names;
	result->types = bind.types;
	result->column_indexes = get.GetColumnIds();
	result->splittable = IsParquetScan(get);
	return result;
}

static optional_idx FileBytes(const OpenFileInfo &file) {
	idx_t size = 0;
	if (!file.extended_info || !file.extended_info->TryGetOption("file_size", size)) {
		return optional_idx();
	}
	return size;
}

optional_idx FileScanSource::KnownBytes() const {
	idx_t total = 0;
	for (auto &file : files) {
		auto size = FileBytes(file);
		if (!size.IsValid()) {
			return optional_idx();
		}
		total += size.GetIndex();
	}
	return total;
}

//===--------------------------------------------------------------------===//
// Splits
//===--------------------------------------------------------------------===//
namespace {

//! What a split says of its file: the file, and which share of it
struct FileSplit {
	OpenFileInfo file;
	//! Piece `piece` of `pieces` of the file; pieces = 1: the whole file
	idx_t piece = 0;
	idx_t pieces = 1;
};

//! A file as its split carries it: the path, and what listing the files told about it (size, version), which
//! saves the worker a request to storage
string EncodeFileSplit(const OpenFileInfo &file, idx_t piece, idx_t pieces) {
	MemoryStream stream;
	BinarySerializer serializer(stream);
	serializer.Begin();
	serializer.WriteProperty(100, "file", file.ToValue());
	serializer.WritePropertyWithDefault<idx_t>(101, "piece", piece, 0);
	serializer.WritePropertyWithDefault<idx_t>(102, "pieces", pieces, 1);
	serializer.End();
	return string(const_char_ptr_cast(stream.GetData()), stream.GetPosition());
}

FileSplit DecodeFileSplit(const string &payload, const string &function) {
	// MemoryStream reads only from a mutable buffer.
	string data = payload;
	MemoryStream stream(data_ptr_cast(&data[0]), data.size());
	BinaryDeserializer deserializer(stream);
	deserializer.Begin();
	auto file = deserializer.ReadProperty<Value>(100, "file");
	FileSplit result;
	result.piece = deserializer.ReadPropertyWithExplicitDefault<idx_t>(101, "piece", 0);
	result.pieces = deserializer.ReadPropertyWithExplicitDefault<idx_t>(102, "pieces", 1);
	deserializer.End();
	result.file = OpenFileInfo::FromValue(file, Identifier(function));
	return result;
}

class FileSplitIterator : public SplitIterator {
public:
	FileSplitIterator(string scan_id_p, shared_ptr<const FileScanSource> source_p, vector<OpenFileInfo> files_p,
	                  idx_t max_bytes_p)
	    : scan_id(std::move(scan_id_p)), source(std::move(source_p)), files(std::move(files_p)),
	      max_bytes(max_bytes_p) {
		// the files the runtime filters left out, as the splits they would have been
		duckdb::set<string> kept;
		for (auto &file : files) {
			kept.insert(file.path);
		}
		for (auto &file : source->files) {
			pruned += kept.count(file.path) ? 0 : Pieces(file);
		}
	}

	idx_t PrunedSplits() override {
		return pruned;
	}

	bool Next(SplitDesc &result) override {
		if (next >= files.size()) {
			return false;
		}
		auto &file = files[next];
		auto size = FileBytes(file);
		auto bytes = size.IsValid() ? size.GetIndex() : 0;
		if (piece == 0) {
			pieces = Pieces(file);
		}
		result = SplitDesc();
		result.split_id = next_split++;
		result.scan_id = scan_id;
		result.file_path = file.path;
		result.weight = bytes / pieces;
		result.payload = EncodeFileSplit(file, piece, pieces);
		if (++piece >= pieces) {
			piece = 0;
			next++;
		}
		return true;
	}

private:
	//! A file larger than the limit goes out in pieces of about that size, so that several nodes can read it.
	//! Where its row groups are is not known here: a piece is a share of the rows of the file, and the worker that
	//! gets it reads the row groups that begin in that share.
	idx_t Pieces(const OpenFileInfo &file) const {
		auto size = FileBytes(file);
		auto bytes = size.IsValid() ? size.GetIndex() : 0;
		if (source->splittable && max_bytes > 0 && bytes > max_bytes) {
			return (bytes + max_bytes - 1) / max_bytes;
		}
		return 1;
	}

	string scan_id;
	shared_ptr<const FileScanSource> source;
	vector<OpenFileInfo> files;
	//! skein_split_max_bytes; 0: a file is one split
	idx_t max_bytes;
	idx_t next = 0;
	idx_t next_split = 0;
	//! How far the file `next` is handed out
	idx_t piece = 0;
	idx_t pieces = 1;
	//! Splits of the files the runtime filters left out
	idx_t pruned = 0;
};

} // namespace

unique_ptr<SplitIterator> MakeFileSplitIterator(ClientContext &context, string scan_id,
                                                shared_ptr<const FileScanSource> source,
                                                optional_ptr<const TableFilterSet> runtime_filters) {
	auto files = source->files;
	if (runtime_filters && runtime_filters->HasFilters()) {
		// What DuckDB does with these filters when its own scan of the files starts: the files whose partition
		// (or name) they exclude are not read.
		auto filters = runtime_filters->Copy();
		SimpleMultiFileList list(files);
		MultiFileDynamicPushdownInfo info(context, source->file_options, source->names, source->types,
		                                  source->column_indexes, *filters);
		auto pruned = list.DynamicFilterPushdown(info);
		if (pruned) {
			files = pruned->GetAllFiles();
		}
	}
	const auto max_bytes = UBigIntSetting(context, "skein_split_max_bytes", DEFAULT_SPLIT_MAX_BYTES);
	return make_uniq<FileSplitIterator>(std::move(scan_id), std::move(source), std::move(files), max_bytes);
}

//===--------------------------------------------------------------------===//
// Reading a file on a worker
//===--------------------------------------------------------------------===//
namespace {

// The files a scan on a worker is bound to go with the info of its function, like the planner's notes above.
struct FileSplitInfo : public TableFunctionInfo {
	vector<OpenFileInfo> files;
};

struct WrappedSplitInfo : public TableFunctionMultiFileInfo {
	explicit WrappedSplitInfo(const TableFunctionMultiFileInfo &wrapped)
	    : TableFunctionMultiFileInfo(wrapped.function, wrapped.settings) {
	}
	vector<OpenFileInfo> files;
};

const vector<OpenFileInfo> &SplitFiles(const TableFunctionInfo &info) {
	if (auto wrapped = dynamic_cast<const WrappedSplitInfo *>(&info)) {
		return wrapped->files;
	}
	return info.Cast<FileSplitInfo>().files;
}

//! DuckDB's reader, with given files in place of what it would list from its argument: the paths are not expanded
//! again, and keep what the initiator knows about the files.
struct FileSplitReader : public MultiFileReader {
	explicit FileSplitReader(shared_ptr<TableFunctionInfo> info_p) : info(std::move(info_p)) {
	}

	static unique_ptr<MultiFileReader> CreateInstance(const BoundTableFunction &function) {
		return make_uniq<FileSplitReader>(function.function_info);
	}

	unique_ptr<MultiFileReader> Copy() const override {
		return make_uniq<FileSplitReader>(info);
	}

	shared_ptr<MultiFileList> CreateFileList(ClientContext &, const vector<string> &, const FileGlobInput &) override {
		return make_shared_ptr<SimpleMultiFileList>(SplitFiles(*info));
	}

	shared_ptr<MultiFileList> CreateFileList(ClientContext &, vector<OpenFileInfo>, const FileGlobInput &) override {
		return make_shared_ptr<SimpleMultiFileList>(SplitFiles(*info));
	}

	shared_ptr<TableFunctionInfo> info;
};

//! `function` of the catalog, bound to `files` with the options of `binding`. `argument` is what the function is
//! given for the files, which it does not look at: it gets `files` as they are.
unique_ptr<FunctionData> BindFiles(ClientContext &context, const FileScanBinding &binding, vector<OpenFileInfo> files,
                                   Value argument, TableFunction &function, vector<LogicalType> &types,
                                   vector<Identifier> &names) {
	auto &entry = Catalog::GetEntry<TableFunctionCatalogEntry>(
	    context, QualifiedName(SYSTEM_CATALOG, DEFAULT_SCHEMA, Identifier(binding.function)));
	function = *entry.functions.GetFunctionByArguments(context, {argument.type()});
	if (auto wrapper = dynamic_cast<TableFunctionMultiFileInfo *>(function.function_info.get())) {
		auto info = make_shared_ptr<WrappedSplitInfo>(*wrapper);
		info->files = std::move(files);
		function.function_info = std::move(info);
	} else {
		auto info = make_shared_ptr<FileSplitInfo>();
		info->files = std::move(files);
		function.function_info = std::move(info);
	}
	function.get_multi_file_reader = FileSplitReader::CreateInstance;
	vector<Value> arguments;
	arguments.push_back(std::move(argument));
	named_argument_map_t parameters;
	for (auto &option : binding.options) {
		parameters[Identifier(option.first)] = option.second;
	}
	vector<LogicalType> input_types;
	vector<Identifier> input_names;
	TableFunctionRef ref;
	BoundTableFunction bound_function(function);
	TableFunctionBindInput bind_input(arguments, parameters, input_types, input_names, nullptr, nullptr, bound_function,
	                                  ref);
	return function.bind(context, bind_input, types, names);
}

[[noreturn]] void ThrowOtherColumns(const string &path) {
	throw InvalidInputException("skein: \"%s\" binds to other columns on this node than the scan has on the "
	                            "initiator",
	                            path);
}

//! A scan of DuckDB's of the file (or of a range of its rows) as the executor of a split
class FileSplitExecutor : public SplitExecutor {
public:
	FileSplitExecutor(ClientContext &context, TableFunction function_p, unique_ptr<FunctionData> bind_p,
	                  vector<ColumnIndex> column_indexes_p, vector<idx_t> projection_ids_p,
	                  unique_ptr<TableFilterSet> filters_p)
	    : function(std::move(function_p)), bind(std::move(bind_p)), column_indexes(std::move(column_indexes_p)),
	      projection_ids(std::move(projection_ids_p)), filters(std::move(filters_p)) {
		// The reader resolves a virtual column through the map of the bind data, which this fills.
		if (function.get_virtual_columns) {
			function.get_virtual_columns(context, bind.get());
		}
		TableFunctionInitInput init(bind.get(), column_indexes, projection_ids, filters.get());
		global = function.init_global(context, init);
	}

	unique_ptr<LocalTableFunctionState> InitializeLocal(ExecutionContext &context) override {
		TableFunctionInitInput init(bind.get(), column_indexes, projection_ids, filters.get());
		return function.init_local(context, init, global.get());
	}

	bool Read(ClientContext &context, LocalTableFunctionState &local, DataChunk &output) override {
		output.Reset();
		TableFunctionInput input(bind.get(), &local, global.get());
		function.function(context, input, output);
		return output.size() > 0;
	}

private:
	// (the scan state goes before the bind data, and that before the function, which owns the file of the split)
	TableFunction function;
	unique_ptr<FunctionData> bind;
	vector<ColumnIndex> column_indexes;
	vector<idx_t> projection_ids;
	unique_ptr<TableFilterSet> filters;
	unique_ptr<GlobalTableFunctionState> global;
};

//! The type a Parquet column holds, when it is a signed integer type or DATE: from its physical type and its
//! annotations. INVALID for any other column, and for annotations it does not know.
LogicalTypeId StatisticsType(const ParquetColumnStats &column) {
	// (Type, ConvertedType and the members of LogicalType of parquet.thrift)
	static constexpr int32_t PARQUET_INT32 = 1;
	static constexpr int32_t PARQUET_INT64 = 2;
	static constexpr int32_t CONVERTED_DATE = 6;
	static constexpr int32_t CONVERTED_INT_8 = 15;
	static constexpr int32_t CONVERTED_INT_16 = 16;
	static constexpr int32_t CONVERTED_INT_32 = 17;
	static constexpr int32_t CONVERTED_INT_64 = 18;
	static constexpr int32_t LOGICAL_DATE = 6;
	static constexpr int32_t LOGICAL_INTEGER = 10;
	if (column.converted_type < 0) {
		// (a column with a LogicalType but no ConvertedType is one this does not know)
		if (column.logical_type >= 0) {
			return LogicalTypeId::INVALID;
		}
		if (column.physical_type == PARQUET_INT32) {
			return LogicalTypeId::INTEGER;
		}
		if (column.physical_type == PARQUET_INT64) {
			return LogicalTypeId::BIGINT;
		}
		return LogicalTypeId::INVALID;
	}
	auto integer = column.logical_type < 0 || column.logical_type == LOGICAL_INTEGER;
	if (column.physical_type == PARQUET_INT32) {
		switch (column.converted_type) {
		case CONVERTED_INT_8:
			return integer ? LogicalTypeId::TINYINT : LogicalTypeId::INVALID;
		case CONVERTED_INT_16:
			return integer ? LogicalTypeId::SMALLINT : LogicalTypeId::INVALID;
		case CONVERTED_INT_32:
			return integer ? LogicalTypeId::INTEGER : LogicalTypeId::INVALID;
		case CONVERTED_DATE:
			return column.logical_type < 0 || column.logical_type == LOGICAL_DATE ? LogicalTypeId::DATE
			                                                                      : LogicalTypeId::INVALID;
		default:
			return LogicalTypeId::INVALID;
		}
	}
	if (column.physical_type == PARQUET_INT64 && column.converted_type == CONVERTED_INT_64 && integer) {
		return LogicalTypeId::BIGINT;
	}
	return LogicalTypeId::INVALID;
}

//! A value of the statistics `bytes` (plain encoding) of the Parquet column `column` as a value of the scan's column
//! of type `type`: only when the column holds that very type, one of the signed integer types or DATE; invalid
//! otherwise (the statistics of a DECIMAL or unsigned column, say, are not values of the scan's type)
optional<Value> StatisticsValue(const ParquetColumnStats &column, const string &bytes, const LogicalType &type) {
	auto held = StatisticsType(column);
	if (held == LogicalTypeId::INVALID || held != type.id()) {
		return optional<Value>();
	}
	if (held == LogicalTypeId::BIGINT) {
		if (bytes.size() != sizeof(int64_t)) {
			return optional<Value>();
		}
		return Value::BIGINT(Load<int64_t>(const_data_ptr_cast(bytes.data())));
	}
	if (bytes.size() != sizeof(int32_t)) {
		return optional<Value>();
	}
	auto value = Load<int32_t>(const_data_ptr_cast(bytes.data()));
	if (held == LogicalTypeId::DATE) {
		return Value::DATE(date_t(value));
	}
	return Value::INTEGER(value).DefaultTryCastAs(type);
}

//! Whether the statistics `column` of a row group rule out every row of it for `filter`, on a column of type `type`
bool RulesOut(const TableFilter &filter, const LogicalType &type, const ParquetColumnStats &column) {
	if (!column.has_min_max) {
		return false;
	}
	auto min = StatisticsValue(column, column.min, type);
	auto max = StatisticsValue(column, column.max, type);
	if (!min || !max) {
		return false;
	}
	auto stats = NumericStats::CreateEmpty(type);
	NumericStats::SetMin(stats, *min);
	NumericStats::SetMax(stats, *max);
	stats.SetHasNoNull();
	if (!column.null_count.IsValid() || column.null_count.GetIndex() > 0) {
		stats.SetHasNull();
	}
	auto &expression = ExpressionFilter::GetExpressionFilter(filter, "skein");
	return expression.CheckStatistics(stats) == FilterPropagateResult::FILTER_ALWAYS_FALSE;
}

//! Parquet: each file is bound by itself, under the schema of the scan (bound_schema)
class ParquetScanWorker : public FileScanWorker {
public:
	explicit ParquetScanWorker(const FileScanBinding &binding_p) : binding(binding_p) {
	}

	shared_ptr<SplitExecutor> Open(ClientContext &context, const SplitDesc &split,
	                               const vector<ColumnIndex> &column_indexes, const vector<idx_t> &projection_ids,
	                               const TableFilterSet &table_filters, optional_idx &covered,
	                               optional_ptr<const TableFilterSet> prune_filters) override {
		auto piece = DecodeFileSplit(split.payload, binding.function);
		auto columns = column_indexes;
		auto projection = projection_ids;
		auto filters = table_filters.Copy();
		// The rows the split covers are those of its row groups, as the footer says: what the reader returns is
		// what is left of them after the filters.
		vector<idx_t> rows;
		vector<bool> ruled_out;
		if (prune_filters && prune_filters->HasFilters()) {
			RowGroupsRuledOut(context, piece.file, column_indexes, *prune_filters, rows, ruled_out);
		} else {
			rows = ParquetRowGroupRows(context, piece.file);
			ruled_out.resize(rows.size(), false);
		}
		idx_t total = 0;
		for (auto count : rows) {
			total += count;
		}
		// the rows of the row groups that begin in [begin, end) that are not ruled out
		auto rows_left = [&](idx_t begin, idx_t end) {
			idx_t left = 0;
			idx_t at = 0;
			for (idx_t g = 0; g < rows.size(); g++) {
				if (at >= begin && at < end && !ruled_out[g]) {
					left += rows[g];
				}
				at += rows[g];
			}
			return left;
		};
		covered = rows_left(0, total);
		if (covered == 0 && total > 0) {
			return nullptr;
		}
		if (piece.pieces > 1) {
			// The share of the rows of the file this piece stands for, narrowed to the row groups that begin in
			// it: every row group is read by one piece, whichever nodes the pieces go to.
			// (total * k / pieces, without the product)
			auto share = [&](idx_t k) {
				return total / piece.pieces * k + total % piece.pieces * k / piece.pieces;
			};
			auto begin = share(piece.piece);
			auto end = share(piece.piece + 1);
			if (!AlignToRowGroups(rows, piece.piece + 1 == piece.pieces, begin, end)) {
				covered = 0;
				return nullptr;
			}
			covered = rows_left(begin, end);
			if (covered == 0) {
				return nullptr;
			}
			// The position of a row in the file is read as one more column, which is filtered to the range and
			// not returned; the reader skips the row groups outside of it.
			if (projection.empty()) {
				for (idx_t i = 0; i < columns.size(); i++) {
					projection.push_back(i);
				}
			}
			columns.emplace_back(MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER);
			filters->PushFilter(ProjectionIndex(columns.size() - 1), RowRangeFilter(begin, end));
		}
		auto path = piece.file.path;
		TableFunction function;
		vector<LogicalType> types;
		vector<Identifier> names;
		vector<OpenFileInfo> files;
		files.push_back(std::move(piece.file));
		auto bind = BindFiles(context, binding, std::move(files), Value(path), function, types, names);
		// The sub-plan refers to the columns by their position in the schema the statement was bound to.
		bool same = types == binding.types && names.size() == binding.names.size();
		for (idx_t i = 0; same && i < names.size(); i++) {
			same = names[i].GetIdentifierName() == binding.names[i];
		}
		if (!same) {
			ThrowOtherColumns(path);
		}
		return make_shared_ptr<FileSplitExecutor>(context, std::move(function), std::move(bind), std::move(columns),
		                                          std::move(projection), std::move(filters));
	}

private:
	//! The rows of each row group of `file`, and whether the statistics of the row group rule it out for one of
	//! `prune_filters`; a filter of a column the file has no statistics of rules nothing out
	void RowGroupsRuledOut(ClientContext &context, const OpenFileInfo &file, const vector<ColumnIndex> &column_indexes,
	                       const TableFilterSet &prune_filters, vector<idx_t> &rows, vector<bool> &ruled_out) {
		vector<string> names;
		vector<LogicalType> types;
		vector<reference<const TableFilter>> column_filters;
		for (auto &entry : prune_filters) {
			auto position = entry.GetIndex().GetIndex();
			if (position >= column_indexes.size()) {
				continue;
			}
			auto &column = column_indexes[position];
			if (column.IsVirtualColumn() || column.HasChildren() || column.GetPrimaryIndex() >= binding.names.size() ||
			    column.GetPrimaryIndex() >= binding.types.size()) {
				continue;
			}
			names.push_back(binding.names[column.GetPrimaryIndex()]);
			types.push_back(binding.types[column.GetPrimaryIndex()]);
			column_filters.push_back(entry.Filter());
		}
		auto row_groups = ParquetRowGroupStats(context, file, names);
		for (auto &row_group : row_groups) {
			bool out = false;
			for (idx_t i = 0; i < names.size() && !out; i++) {
				out = RulesOut(column_filters[i].get(), types[i], row_group.columns[i]);
			}
			rows.push_back(row_group.rows);
			ruled_out.push_back(out);
		}
	}

	const FileScanBinding &binding;
};

//! CSV: the scan is bound once, to the files its schema and dialect were read from on the initiator, which gives
//! what every file of the scan is read with there. A file is then read by a copy of that scan with the file in
//! place of its list.
class CsvScanWorker : public FileScanWorker {
public:
	explicit CsvScanWorker(const FileScanBinding &binding_p) : binding(binding_p) {
	}

	shared_ptr<SplitExecutor> Open(ClientContext &context, const SplitDesc &split,
	                               const vector<ColumnIndex> &column_indexes, const vector<idx_t> &projection_ids,
	                               const TableFilterSet &table_filters, optional_idx &covered,
	                               optional_ptr<const TableFilterSet>) override {
		auto piece = DecodeFileSplit(split.payload, binding.function);
		// (the rows of a CSV file are known once it is read)
		covered = optional_idx();
		unique_ptr<FunctionData> bind;
		{
			lock_guard<mutex> guard(lock);
			if (!scan) {
				BindScan(context);
			}
			bind = scan->Copy();
		}
		vector<OpenFileInfo> files;
		files.push_back(std::move(piece.file));
		bind->Cast<MultiFileBindData>().file_list = make_shared_ptr<SimpleMultiFileList>(std::move(files));
		return make_shared_ptr<FileSplitExecutor>(context, function, std::move(bind), column_indexes, projection_ids,
		                                          table_filters.Copy());
	}

private:
	void BindScan(ClientContext &context) {
		vector<OpenFileInfo> files;
		vector<Value> paths;
		for (auto &file : binding.sample) {
			files.push_back(OpenFileInfo::FromValue(file, Identifier(binding.function)));
			paths.emplace_back(files.back().path);
		}
		if (files.empty()) {
			throw InvalidInputException("skein: a scan of CSV files without the files its schema was read from");
		}
		auto first = files[0].path;
		vector<LogicalType> types;
		vector<Identifier> names;
		auto bound = BindFiles(context, binding, std::move(files), Value::LIST(LogicalType::VARCHAR, std::move(paths)),
		                       function, types, names);
		auto &multi = bound->Cast<MultiFileBindData>();
		auto data = dynamic_cast<TableFunctionMultiFileData *>(multi.bind_data.get());
		if (!data || names.size() != binding.names.size() || multi.types.size() != names.size()) {
			ThrowOtherColumns(first);
		}
		for (idx_t i = 0; i < names.size(); i++) {
			if (names[i].GetIdentifierName() != binding.names[i]) {
				ThrowOtherColumns(first);
			}
			if (multi.types[i] == binding.types[i]) {
				continue;
			}
			// The initiator's optimizer moved a cast of this column into the scan: the reader converts to the
			// type itself (and "ignore_errors" applies to the values that do not convert).
			multi.types[i] = binding.types[i];
			if (i < multi.columns.size()) {
				multi.columns[i].type = binding.types[i];
			}
			if (i < data->options.expected_types.size()) {
				data->options.expected_types[i] = binding.types[i];
			}
		}
		// (the readers the schema was read with are for the sampled files; each file is bound when it is read)
		multi.union_readers.clear();
		multi.initial_reader.reset();
		scan = std::move(bound);
	}

	const FileScanBinding &binding;
	mutex lock;
	//! (the bind data goes before the function, which owns the files it was bound to)
	TableFunction function;
	unique_ptr<FunctionData> scan;
};

} // namespace

shared_ptr<FileScanWorker> MakeFileScanWorker(const FileScanBinding &binding) {
	if (binding.function == READ_CSV) {
		return make_shared_ptr<CsvScanWorker>(binding);
	}
	return make_shared_ptr<ParquetScanWorker>(binding);
}

} // namespace skein
