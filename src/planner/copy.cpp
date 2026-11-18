//===----------------------------------------------------------------------===//
// planner-copy: COPY ... TO a directory, written by the workers
//
// A COPY that writes a directory of files (PARTITION_BY, PER_THREAD_OUTPUT, FILE_SIZE_BYTES) over a scan chain
// workers can run goes below the cut as it is: every worker writes the rows of its splits to files of its own and
// returns what DuckDB's COPY returns, the initiator adds that up. A COPY to one file stays here: one node writes
// one file.
//
// What a COPY does once is done here, before any worker starts: the checks of the target and, with OVERWRITE,
// clearing it. The workers then write without looking at what is there. A statement that fails leaves what
// DuckDB's own COPY leaves: nothing of what it wrote under a path of this machine, everything under a remote one.
//===----------------------------------------------------------------------===//
#include "skein/planner/cutter.hpp"

#include "duckdb/common/file_system.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/function/builtin_function_lookup.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_copy_to_file.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"

#include "skein/membership/nodes.hpp"

namespace skein {

using namespace duckdb;

namespace {

//! The files below `directory`, as DuckDB's COPY lists them when it checks its target
vector<string> FilesBelow(FileSystem &fs, const string &directory) {
	vector<string> files;
	vector<string> directories;
	directories.push_back(directory);
	for (idx_t i = 0; i < directories.size(); i++) {
		auto current = directories[i];
		fs.ListFiles(current, [&](const string &name, bool is_directory) {
			auto path = fs.JoinPath(current, name);
			if (is_directory) {
				directories.push_back(std::move(path));
			} else {
				files.push_back(std::move(path));
			}
		});
	}
	return files;
}

//! The directories below `directory`, at any depth
vector<string> DirectoriesBelow(FileSystem &fs, const string &directory) {
	vector<string> directories;
	directories.push_back(directory);
	for (idx_t i = 0; i < directories.size(); i++) {
		auto current = directories[i];
		fs.ListFiles(current, [&](const string &name, bool is_directory) {
			if (is_directory) {
				directories.push_back(fs.JoinPath(current, name));
			}
		});
	}
	directories.erase(directories.begin());
	return directories;
}

//! What DuckDB's COPY does to a directory it writes to when it starts (PrepareOutputDirectory of its operator),
//! with the mode of the statement. Returns whether the directory was created.
bool PrepareTarget(FileSystem &fs, const string &target, CopyOverwriteMode mode) {
	if (!fs.IsRemoteFile(target) && fs.FileExists(target)) {
		if (mode != CopyOverwriteMode::COPY_OVERWRITE) {
			throw IOException("Cannot write to \"%s\" - it exists and is a file, not a directory! Enable OVERWRITE "
			                  "option to overwrite the file",
			                  target);
		}
		fs.RemoveFile(target);
	}
	if (!fs.DirectoryExists(target) && fs.CreateDirectoryExtended(target, {CreateDirectoryMode::SINGLE})) {
		return true;
	}
	if (mode == CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE || mode == CopyOverwriteMode::COPY_APPEND) {
		return false;
	}
	auto files = FilesBelow(fs, target);
	if (files.empty()) {
		return false;
	}
	if (mode != CopyOverwriteMode::COPY_OVERWRITE) {
		throw IOException("Directory \"%s\" is not empty! Enable OVERWRITE option to overwrite files", target);
	}
	fs.RemoveFiles(files);
	return false;
}

//! The COPY of a statement, on the initiator, while the workers write
class CopyWrite : public WriteGuard {
public:
	//! `file_column`: where the rows the workers return name the files they wrote; invalid: not kept track of
	CopyWrite(ClientContext &context, const string &path, CopyOverwriteMode mode, optional_idx file_column_p)
	    : fs(FileSystem::GetFileSystem(context)), target(fs.ExpandPath(path)), file_column(file_column_p) {
		created_target = PrepareTarget(fs, target, mode);
		if (!created_target && !fs.IsRemoteFile(target)) {
			for (auto &directory : DirectoriesBelow(fs, target)) {
				kept_directories.insert(directory);
			}
		}
	}

	~CopyWrite() override {
		if (succeeded || !file_column.IsValid()) {
			return;
		}
		// The statement failed. The workers that were stopped have removed the files they wrote, as DuckDB's COPY
		// does when it fails; those that had finished have not.
		try {
			for (auto &file : files) {
				fs.TryRemoveFile(file);
			}
			if (fs.IsRemoteFile(target)) {
				return;
			}
			// The directories of the partitions. A worker removes the ones it created, which it cannot while
			// another worker still has files in them, and that one does not remove them: they are removed here,
			// where every worker has stopped. Those that were there before the statement stay.
			auto directories = DirectoriesBelow(fs, target);
			std::sort(directories.begin(), directories.end(),
			          [](const string &left, const string &right) { return left.size() > right.size(); });
			if (created_target) {
				directories.push_back(target);
			}
			for (auto &directory : directories) {
				if (kept_directories.count(directory)) {
					continue;
				}
				try {
					// (fails, as it should, when something is left in it)
					fs.RemoveDirectoryExtended(directory, {RemoveDirectoryMode::SINGLE});
				} catch (...) { // NOLINT
				}
			}
		} catch (...) { // NOLINT
		}
	}

	void Returned(DataChunk &chunk) override {
		if (!file_column.IsValid()) {
			return;
		}
		lock_guard<mutex> guard(lock);
		auto &column = chunk.data[file_column.GetIndex()];
		for (idx_t row = 0; row < chunk.size(); row++) {
			auto value = column.GetValue(row);
			if (value.IsNull()) {
				continue;
			}
			if (value.type().id() == LogicalTypeId::LIST) {
				for (auto &file : ListValue::GetChildren(value)) {
					files.push_back(file.ToString());
				}
			} else {
				files.push_back(value.ToString());
			}
		}
	}

	void Succeeded() override {
		lock_guard<mutex> guard(lock);
		succeeded = true;
	}

private:
	FileSystem &fs;
	const string target;
	const optional_idx file_column;
	bool created_target = false;
	//! The directories that were below the target before the statement
	duckdb::set<string> kept_directories;
	mutex lock;
	//! The files the workers that finished wrote
	vector<string> files;
	bool succeeded = false;
};

//! Whether the statement writes a directory of files, so that every worker can write files of its own
bool WritesDirectory(const LogicalCopyToFile &copy) {
	return copy.partition_output || copy.per_thread_output || copy.rotate || copy.file_size_bytes.IsValid();
}

bool HasScan(const LogicalOperator &op) {
	if (IsClusterScan(op)) {
		return true;
	}
	for (auto &child : op.children) {
		if (HasScan(*child)) {
			return true;
		}
	}
	return false;
}

unique_ptr<Expression> GatherColumn(const vector<LogicalType> &types, TableIndex gather_index, idx_t column) {
	return make_uniq<BoundColumnRefExpression>(types[column], ColumnBinding(gather_index, ProjectionIndex(column)));
}

unique_ptr<Expression> Aggregate(ClientContext &context, const char *name, unique_ptr<Expression> argument) {
	auto function = GetBuiltinAggregateFunction(context, name, {argument->GetReturnType()});
	vector<unique_ptr<Expression>> arguments;
	arguments.push_back(std::move(argument));
	FunctionBinder binder(context);
	return binder.BindAggregateFunction(*function, std::move(arguments));
}

} // namespace

bool Cutter::TryCutCopy(unique_ptr<LogicalOperator> &op) {
	auto &copy = op->Cast<LogicalCopyToFile>();
	if (op->children.size() != 1 || !HasScan(*op)) {
		return false;
	}
	if (!WritesDirectory(copy) || copy.use_tmp_file) {
		// one file, which one node writes: nothing to say
		return false;
	}
	if (copy.return_type == CopyFunctionReturnType::WRITTEN_FILE_STATISTICS_AND_COLUMN_TYPES) {
		// (a COPY that wrote no file returns one row without a file for the columns: each worker would)
		Note("no-copy", "RETURN_STATS together with RETURN_COLUMN_TYPES is returned by one writer");
		return false;
	}
	string why;
	if (!ShardScan(*op->children[0])) {
		Note("no-copy", "the rows to write are not those of a scan: they are computed on this node");
		return false;
	}
	if (!WorkersCanEvaluate(*op, false, why) || !WorkersCanEvaluateTree(*op->children[0], false, true, why)) {
		Note("no-copy", why);
		return false;
	}
	auto &fs = FileSystem::GetFileSystem(context);
	const bool local = !fs.IsRemoteFile(copy.file_path);
	if (local && !ClusterNodes(context).empty()) {
		Note("no-copy", "\"" + copy.file_path + "\" is a path of this machine, where the nodes of the cluster do "
		                                        "not write");
		return false;
	}

	// What the workers return: what the statement returns, and the files they wrote where a failed statement has
	// to remove them (DuckDB's COPY removes what it wrote under a path of this machine, and keeps what it wrote
	// under a remote one).
	const auto user_type = copy.return_type;
	const auto user_base = GetCopyFunctionBaseReturnType(user_type);
	const bool with_columns = CopyFunctionReturnsColumnTypes(user_type);
	auto worker_base = user_base;
	if (local && worker_base == CopyFunctionReturnType::CHANGED_ROWS) {
		worker_base = CopyFunctionReturnType::CHANGED_ROWS_AND_FILE_LIST;
	}
	const auto worker_type = with_columns ? GetCopyFunctionReturnTypeWithColumnTypes(worker_base) : worker_base;
	optional_idx file_column;
	if (local) {
		file_column = worker_base == CopyFunctionReturnType::WRITTEN_FILE_STATISTICS ? 0 : 1;
	}

	op->ResolveOperatorTypes();
	const auto old_bindings = op->GetColumnBindings();
	const auto user_types = op->types;
	const auto mode = copy.overwrite_mode;
	const auto path = copy.file_path;
	const auto has_cardinality = op->has_estimated_cardinality;
	const auto cardinality = op->estimated_cardinality;
	// The target is checked and cleared once, here (CopyWrite); a worker that did the same would take the files
	// of the others for what was there before.
	copy.overwrite_mode = CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE;
	if (mode == CopyOverwriteMode::COPY_APPEND) {
		copy.overwrite_mode = CopyOverwriteMode::COPY_APPEND;
	}
	copy.return_type = worker_type;
	op->ResolveOperatorTypes();
	const auto worker_types = op->types;
	auto scan = Ship(op, "copy");
	if (!scan) {
		copy.overwrite_mode = mode;
		copy.return_type = user_type;
		op->ResolveOperatorTypes();
		return false;
	}
	scan->writes = true;
	scan->write_locations.push_back(path);
	scan->begin_write = [path, mode, file_column](ClientContext &run_context) -> unique_ptr<WriteGuard> {
		return make_uniq<CopyWrite>(run_context, path, mode, file_column);
	};
	auto gather_index = input.optimizer.binder.GenerateTableIndex();
	auto gather = MakeGather(std::move(scan), worker_types, gather_index);
	const string detail = "the workers write to " + path;

	if (worker_base == CopyFunctionReturnType::WRITTEN_FILE_STATISTICS) {
		// a row per file: those of all workers
		if (has_cardinality) {
			gather->SetEstimatedCardinality(cardinality);
		}
		replacer.AddReplacements(old_bindings, gather->GetColumnBindings());
		op = std::move(gather);
		Note("copy", detail);
		return true;
	}
	// A row per worker: the rows it wrote, its files, and the columns of the statement, which every worker
	// reports the same. One row comes out of them.
	vector<unique_ptr<Expression>> aggregates;
	aggregates.push_back(Aggregate(context, "sum", GatherColumn(worker_types, gather_index, 0)));
	if (user_base == CopyFunctionReturnType::CHANGED_ROWS_AND_FILE_LIST) {
		aggregates.push_back(Aggregate(context, "list", GatherColumn(worker_types, gather_index, 1)));
	}
	if (with_columns) {
		aggregates.push_back(
		    Aggregate(context, "first", GatherColumn(worker_types, gather_index, worker_types.size() - 1)));
	}
	auto group_index = input.optimizer.binder.GenerateTableIndex();
	auto aggregate_index = input.optimizer.binder.GenerateTableIndex();
	auto aggregate = make_uniq<LogicalAggregate>(group_index, aggregate_index, std::move(aggregates));
	aggregate->children.push_back(std::move(gather));
	aggregate->ResolveOperatorTypes();

	vector<unique_ptr<Expression>> select_list;
	idx_t next = 0;
	auto result_of = [&]() {
		auto column = next++;
		return unique_ptr<Expression>(make_uniq<BoundColumnRefExpression>(
		    aggregate->types[column], ColumnBinding(aggregate_index, ProjectionIndex(column))));
	};
	select_list.push_back(BoundCastExpression::AddCastToType(context, result_of(), user_types[0]));
	if (user_base == CopyFunctionReturnType::CHANGED_ROWS_AND_FILE_LIST) {
		// (the lists of the workers, as one)
		select_list.push_back(input.optimizer.BindScalarFunction("flatten", result_of()));
	}
	if (with_columns) {
		select_list.push_back(result_of());
	}
	auto projection =
	    make_uniq<LogicalProjection>(input.optimizer.binder.GenerateTableIndex(), std::move(select_list));
	projection->children.push_back(std::move(aggregate));
	projection->ResolveOperatorTypes();
	if (projection->types != user_types) {
		throw InternalException("skein: the result of a distributed COPY has other types than the COPY");
	}
	if (has_cardinality) {
		projection->SetEstimatedCardinality(cardinality);
	}
	replacer.AddReplacements(old_bindings, projection->GetColumnBindings());
	op = std::move(projection);
	Note("copy", detail);
	return true;
}

void NameWorkerFiles(LogicalOperator &plan, const string &node_id) {
	if (plan.type == LogicalOperatorType::LOGICAL_COPY_TO_FILE) {
		auto &copy = plan.Cast<LogicalCopyToFile>();
		// A name with a UUID is one no other worker gives. A counter is one every worker starts at 0: the name of
		// the node goes in front of it.
		if (!copy.filename_pattern.HasUUID()) {
			string tag;
			for (auto character : node_id) {
				tag += StringUtil::CharacterIsAlphaNumeric(character) || character == '-' ? character : '_';
			}
			auto segments = copy.filename_pattern.SerializeSegments();
			if (segments.empty()) {
				// (a pattern of text around one counter is kept as the text and where the counter goes)
				auto text = copy.filename_pattern.SerializeBase();
				auto position = MinValue<idx_t>(copy.filename_pattern.SerializePos(), text.size());
				if (position > 0) {
					segments.emplace_back(text.substr(0, position));
				}
				segments.emplace_back(FileNameSegmentType::OFFSET);
				if (position < text.size()) {
					segments.emplace_back(text.substr(position));
				}
			}
			for (idx_t i = 0; i < segments.size(); i++) {
				if (segments[i].type == FileNameSegmentType::OFFSET) {
					segments.insert(segments.begin() + NumericCast<int64_t>(i), FileNameSegment(tag + "_"));
					break;
				}
			}
			copy.filename_pattern = FilenamePattern(string(), 0, false, std::move(segments));
		}
	}
	for (auto &child : plan.children) {
		NameWorkerFiles(*child, node_id);
	}
}

} // namespace skein
