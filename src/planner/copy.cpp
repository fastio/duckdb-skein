// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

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
#include "skein/planner/copy.hpp"

#include "duckdb/optimizer/column_binding_replacer.hpp"
#include "skein/planner/planning.hpp"
#include "skein/planner/scans.hpp"
#include "skein/planner/stages.hpp"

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

#include "duckdb/planner/operator/logical_get.hpp"

#include "duckdb/main/connection.hpp"
#include "duckdb/main/client_config.hpp"
#include "skein/errors.hpp"
#include "skein/planner/plan_codec.hpp"
#include "skein/exec/gather.hpp"
#include "skein/exec/initiator_session.hpp"
#include "skein/settings.hpp"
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
	//! `tag`: what the names of the files of this statement carry (CopyFileTag). `local`: a path of this machine,
	//! where the directories the statement made go with its files. `success_file`: skein_copy_success_file
	CopyWrite(ClientContext &context_p, const string &path, CopyOverwriteMode mode, string tag_p, bool local_p,
	          bool success_file_p)
	    : context(context_p), db(context_p.db), fs(FileSystem::GetFileSystem(context_p)), target(fs.ExpandPath(path)),
	      tag(std::move(tag_p)), local(local_p), success_file(success_file_p) {
		created_target = PrepareTarget(fs, target, mode);
		if (local && !created_target) {
			for (auto &directory : DirectoriesBelow(fs, target)) {
				kept_directories.insert(directory);
			}
		}
		if (success_file) {
			// (of an earlier statement: it says nothing of this one)
			fs.TryRemoveFile(SuccessFile());
		}
	}

	~CopyWrite() override {
		if (succeeded || tag.empty()) {
			return;
		}
		// The statement failed; every worker this node could reach has stopped. A worker that was stopped while it
		// wrote a file has not finished it: DuckDB's COPY removes it, and storage that takes a file in parts never
		// had it. One whose COPY had finished keeps its files, and the rows that name them may never reach this
		// node. So: every file below the target with the tag of this statement in its name goes, whatever the
		// file system; then, under a path of this machine, the directories the statement made, deepest first.
		// What other statements wrote, before or meanwhile, stays.
		//
		// The statement's transaction is over or cannot be read in by now, and a remote file system looks up its
		// secrets in one: the cleanup has a connection of its own, with the settings of the statement's session.
		try {
			Connection connection(*db);
			try {
				ClientConfig::GetConfig(*connection.context).user_settings =
				    ClientConfig::GetConfig(context).user_settings;
				connection.BeginTransaction();
				CleanUp(FileSystem::GetFileSystem(*connection.context));
			} catch (std::exception &ex) {
				// (what is left has the tag of the statement in its name)
				LogSwallowed(*connection.context, "removing the files of a failed COPY below " + target, ex);
			}
		} catch (...) { // NOLINT
		}
	}

	void Succeeded() override {
		if (success_file) {
			// (a statement that cannot say it succeeded fails, and removes what it wrote)
			auto handle =
			    fs.OpenFile(SuccessFile(), FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
			auto text = tag + "\n";
			handle->Write(&text[0], text.size());
			handle->Close();
		}
		lock_guard<mutex> guard(lock);
		succeeded = true;
	}

private:
	void CleanUp(FileSystem &files) {
		for (auto &file : FilesBelow(files, target)) {
			if (IsCopyFileOf(file, tag)) {
				files.TryRemoveFile(file);
			}
		}
		if (!local) {
			return;
		}
		auto directories = DirectoriesBelow(files, target);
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
				files.RemoveDirectoryExtended(directory, {RemoveDirectoryMode::SINGLE});
			} catch (...) { // NOLINT
			}
		}
	}

	string SuccessFile() const {
		return fs.JoinPath(target, COPY_SUCCESS_FILE);
	}

	ClientContext &context;
	shared_ptr<DatabaseInstance> db;
	FileSystem &fs;
	const string target;
	const string tag;
	const bool local;
	const bool success_file;
	bool created_target = false;
	//! The directories below the target before the statement
	duckdb::set<string> kept_directories;
	mutex lock;
	bool succeeded = false;
};

//! Whether the statement writes a directory of files, so that every worker can write files of its own
bool WritesDirectory(const LogicalCopyToFile &copy) {
	return copy.partition_output || copy.per_thread_output || copy.rotate || copy.file_size_bytes.IsValid();
}

//! Whether the files of the statement can be written by several tasks at once
bool SeveralCanWrite(const LogicalCopyToFile &copy) {
	return WritesDirectory(copy) && !copy.use_tmp_file;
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

//! Whether the gather returns all the columns of the last stage of `scan` as they are, in order and unfiltered
bool GathersAll(const LogicalGet &gather, const DistributedScan &scan) {
	auto &column_ids = gather.GetColumnIds();
	bool whole = column_ids.size() == gather.returned_types.size() && gather.projection_ids.empty() &&
	             !gather.table_filters.HasFilters() && gather.returned_types == scan.Root().output_types;
	for (idx_t i = 0; whole && i < column_ids.size(); i++) {
		whole = column_ids[i].GetPrimaryIndex() == i;
	}
	return whole;
}

} // namespace

bool ExtendStage(Planning &planning, PlanStage &stage, TableIndex gather_index,
                 vector<unique_ptr<LogicalOperator>> chain, unique_ptr<LogicalOperator> top, string &why) {
	try {
		auto plan = DeserializePlan(planning.context, stage.serialized_plan, true);
		// What read column i of the gather reads column i of the stage as it was.
		ColumnBindingReplacer to_stage;
		auto stage_bindings = plan->GetColumnBindings();
		for (idx_t i = 0; i < stage_bindings.size(); i++) {
			to_stage.replacement_bindings.emplace_back(ColumnBinding(gather_index, ProjectionIndex(i)),
			                                           stage_bindings[i]);
		}
		to_stage.stop_operator = plan.get();
		chain.push_back(std::move(top));
		for (auto &link : chain) {
			link->children.push_back(std::move(plan));
			plan = std::move(link);
		}
		to_stage.VisitOperator(*plan);
		// (SealStage writes the stage only once the plan survived the round trip)
		SealStage(planning, *plan, stage);
		return true;
	} catch (std::exception &ex) {
		RethrowIfFatal(ex);
		why = "cannot serialize the final stage: " + ErrorData(ex).RawMessage();
		return false;
	}
}

//! Makes what `plan` has above `replacement` refer to its columns where it referred to `old_bindings`
static void RebindAbove(LogicalOperator &plan, const vector<ColumnBinding> &old_bindings,
                        LogicalOperator &replacement) {
	if (&plan == &replacement) {
		return;
	}
	ColumnBindingReplacer replacer;
	replacer.AddReplacements(old_bindings, replacement.GetColumnBindings());
	replacer.stop_operator = &replacement;
	replacer.VisitOperator(plan);
}

bool WritesFilesOfTasks(const LogicalOperator &op) {
	return op.type == LogicalOperatorType::LOGICAL_COPY_TO_FILE && SeveralCanWrite(op.Cast<LogicalCopyToFile>());
}

bool TryCutCopy(Planning &planning, unique_ptr<LogicalOperator> &plan, unique_ptr<LogicalOperator> &op) {
	auto &copy = op->Cast<LogicalCopyToFile>();
	// The rows to write are those of the last stage of a distributed scan, whose tasks then write them where they
	// are
	if (op->children.size() != 1 || op->children[0]->type != LogicalOperatorType::LOGICAL_GET) {
		return false;
	}
	auto scan = GatherScan(op->children[0]->Cast<LogicalGet>());
	if (!scan) {
		return false;
	}
	if (!SeveralCanWrite(copy)) {
		// one file, which one node writes: nothing to say
		return false;
	}
	if (copy.return_type == CopyFunctionReturnType::WRITTEN_FILE_STATISTICS_AND_COLUMN_TYPES) {
		// (a COPY that wrote no file returns one row without a file for the columns: each worker would)
		planning.Note("no-copy", "RETURN_STATS together with RETURN_COLUMN_TYPES is returned by one writer");
		return false;
	}
	string why;
	if (scan->writes || !scan->gather_order.empty() || scan->gather_limit > 0 || scan->gather_offset > 0 ||
	    !GathersAll(op->children[0]->Cast<LogicalGet>(), *scan)) {
		planning.Note("no-copy",
		              "the rows to write are not what the last stage of a distributed scan returns as it is");
		return false;
	}
	if (scan->Root().single) {
		planning.Note("no-copy", "the rows to write are those of one task: one node writes them");
		return false;
	}
	if (!WorkersCanEvaluate(planning, *op, false, why)) {
		planning.Note("no-copy", why);
		return false;
	}
	auto &fs = FileSystem::GetFileSystem(planning.context);
	const bool local = !fs.IsRemoteFile(copy.file_path);
	if (local && !ClusterNodes(planning.context).empty()) {
		planning.Note("no-copy", "\"" + copy.file_path +
		                             "\" is a path of this machine, where the nodes of the cluster do "
		                             "not write");
		return false;
	}

	// What the workers return: what the statement returns. A failed statement removes the files it wrote, which
	// carry its tag in their names (CopyWrite).
	const auto user_type = copy.return_type;
	const auto user_base = GetCopyFunctionBaseReturnType(user_type);
	const bool with_columns = CopyFunctionReturnsColumnTypes(user_type);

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
	const auto &worker_types = user_types;
	{
		// The COPY goes on top of the plan of the last stage, in place of the gather it reads here
		const auto read_index = op->children[0]->Cast<LogicalGet>().table_index;
		unique_ptr<LogicalOperator> top;
		auto rows = std::move(op->children[0]);
		op->children.clear();
		try {
			top = op->Copy(planning.context);
		} catch (std::exception &ex) {
			RethrowIfFatal(ex);
			why = "the COPY cannot be copied: " + ErrorData(ex).RawMessage();
		}
		op->children.push_back(std::move(rows));
		if (!top || !ExtendStage(planning, scan->stages.back(), read_index, vector<unique_ptr<LogicalOperator>>(),
		                         std::move(top), why)) {
			copy.overwrite_mode = mode;
			planning.Note("no-copy", why);
			return false;
		}
	}
	scan->writes = true;
	scan->write_locations.push_back(path);
	scan->begin_write = [path, mode, local](ClientContext &run_context) -> unique_ptr<WriteGuard> {
		auto session = run_context.registered_state->GetOrCreate<InitiatorSessionState>(InitiatorSessionState::KEY);
		return make_uniq<CopyWrite>(run_context, path, mode, CopyFileTag(session->StatementId()), local,
		                            BoolSetting(run_context, "skein_copy_success_file", DEFAULT_COPY_SUCCESS_FILE));
	};
	auto gather_index = planning.input.optimizer.binder.GenerateTableIndex();
	auto gather = MakeGather(planning, std::move(scan), worker_types, gather_index);
	const string detail = "the workers write to " + path;

	if (user_base == CopyFunctionReturnType::WRITTEN_FILE_STATISTICS) {
		// a row per file: those of all workers
		if (has_cardinality) {
			gather->SetEstimatedCardinality(cardinality);
		}
		RebindAbove(*plan, old_bindings, *gather);
		op = std::move(gather);
		planning.Note("copy", detail);
		return true;
	}
	// A row per worker: the rows it wrote, its files, and the columns of the statement, which every worker
	// reports the same. One row comes out of them.
	vector<unique_ptr<Expression>> aggregates;
	aggregates.push_back(Aggregate(planning.context, "sum", GatherColumn(worker_types, gather_index, 0)));
	if (user_base == CopyFunctionReturnType::CHANGED_ROWS_AND_FILE_LIST) {
		aggregates.push_back(Aggregate(planning.context, "list", GatherColumn(worker_types, gather_index, 1)));
	}
	if (with_columns) {
		aggregates.push_back(
		    Aggregate(planning.context, "first", GatherColumn(worker_types, gather_index, worker_types.size() - 1)));
	}
	auto group_index = planning.input.optimizer.binder.GenerateTableIndex();
	auto aggregate_index = planning.input.optimizer.binder.GenerateTableIndex();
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
	select_list.push_back(BoundCastExpression::AddCastToType(planning.context, result_of(), user_types[0]));
	if (user_base == CopyFunctionReturnType::CHANGED_ROWS_AND_FILE_LIST) {
		// (the lists of the workers, as one)
		select_list.push_back(planning.input.optimizer.BindScalarFunction("flatten", result_of()));
	}
	if (with_columns) {
		select_list.push_back(result_of());
	}
	auto projection =
	    make_uniq<LogicalProjection>(planning.input.optimizer.binder.GenerateTableIndex(), std::move(select_list));
	projection->children.push_back(std::move(aggregate));
	projection->ResolveOperatorTypes();
	if (projection->types != user_types) {
		throw InternalException("skein: the result of a distributed COPY has other types than the COPY");
	}
	if (has_cardinality) {
		projection->SetEstimatedCardinality(cardinality);
	}
	RebindAbove(*plan, old_bindings, *projection);
	op = std::move(projection);
	planning.Note("copy", detail);
	return true;
}

string CopyFileTag(const string &statement_id) {
	string tag;
	for (auto character : statement_id) {
		if (StringUtil::CharacterIsAlphaNumeric(character) && tag.size() < 16) {
			tag += character;
		}
	}
	return tag;
}

bool IsCopyFileOf(const string &file, const string &tag) {
	if (tag.empty()) {
		return false;
	}
	auto name_start = file.find_last_of("/\\");
	name_start = name_start == string::npos ? 0 : name_start + 1;
	return file.find(tag + "_", name_start) != string::npos;
}

void NameWorkerFiles(LogicalOperator &plan, const string &node_id, const string &statement_id) {
	if (plan.type == LogicalOperatorType::LOGICAL_COPY_TO_FILE) {
		auto &copy = plan.Cast<LogicalCopyToFile>();
		const bool has_uuid = copy.filename_pattern.HasUUID();
		// A counter is one every worker starts at 0: the name of the node goes in front of it. A UUID is a name no
		// other worker gives. Either way the tag of the statement goes in front too: a statement that fails
		// finds its files by it.
		string prefix;
		if (!has_uuid) {
			for (auto character : node_id) {
				prefix += StringUtil::CharacterIsAlphaNumeric(character) || character == '-' ? character : '_';
			}
			prefix += "_";
		}
		auto tag = CopyFileTag(statement_id);
		if (!tag.empty()) {
			prefix += tag + "_";
		}
		auto segments = copy.filename_pattern.SerializeSegments();
		if (segments.empty()) {
			// (a pattern of text around one counter or UUID is kept as the text and where that goes)
			auto text = copy.filename_pattern.SerializeBase();
			auto position = MinValue<idx_t>(copy.filename_pattern.SerializePos(), text.size());
			if (position > 0) {
				segments.emplace_back(text.substr(0, position));
			}
			segments.emplace_back(has_uuid ? FileNameSegmentType::UUID_V4 : FileNameSegmentType::OFFSET);
			if (position < text.size()) {
				segments.emplace_back(text.substr(position));
			}
		}
		for (idx_t i = 0; !prefix.empty() && i < segments.size(); i++) {
			if (segments[i].type != FileNameSegmentType::LITERAL) {
				segments.insert(segments.begin() + NumericCast<int64_t>(i), FileNameSegment(prefix));
				break;
			}
		}
		copy.filename_pattern = FilenamePattern(string(), 0, false, std::move(segments));
	}
	for (auto &child : plan.children) {
		NameWorkerFiles(*child, node_id, statement_id);
	}
}

} // namespace skein
