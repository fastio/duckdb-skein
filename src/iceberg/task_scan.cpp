#include "skein/iceberg/task_scan.hpp"

#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/execution/execution_context.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "skein/iceberg/backend.hpp"

#include <chrono>

namespace skein {

using namespace duckdb;

TaskScanGlobalState::TaskScanGlobalState(vector<ColumnIndex> column_indexes_p, optional_ptr<TableFilterSet> filters_p)
    : column_indexes(std::move(column_indexes_p)),
      filters(filters_p ? filters_p->Copy() : make_uniq<TableFilterSet>()) {
}

unique_ptr<TableFilter> RowRangeFilter(idx_t begin, idx_t end) {
	auto bound = [&](ExpressionType type, idx_t value) {
		return BoundComparisonExpression::Create(
		    type, make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0U),
		    make_uniq<BoundConstantExpression>(Value::BIGINT(NumericCast<int64_t>(value))));
	};
	vector<unique_ptr<Expression>> bounds;
	bounds.push_back(bound(ExpressionType::COMPARE_GREATERTHANOREQUALTO, begin));
	bounds.push_back(bound(ExpressionType::COMPARE_LESSTHAN, end));
	return make_uniq<ExpressionFilter>(
	    BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_AND, std::move(bounds)));
}

// The pieces of a file are ranges of its rows that the initiator chose without knowing where the row groups are.
// Read as they are, a row group that two pieces share would be read by both; this way every row group is read by
// one piece, the one its first row falls in.
bool AlignToRowGroups(const vector<idx_t> &group_rows, bool last, idx_t &begin, idx_t &end) {
	idx_t first_row = 0;
	idx_t aligned_begin = 0;
	idx_t aligned_end = 0;
	for (auto rows : group_rows) {
		if (rows > 0 && first_row >= begin && (last || first_row < end)) {
			if (aligned_end == 0) {
				aligned_begin = first_row;
			}
			aligned_end = first_row + rows;
		}
		first_row += rows;
	}
	begin = aligned_begin;
	end = aligned_end;
	return aligned_end > 0;
}

static bool AlignToRowGroups(ClientContext &context, const IcebergFileTask &task, idx_t &begin, idx_t &end) {
	// The pieces cover the rows the manifest counts; the last one also takes what the file has beyond them.
	const bool last = task.RecordCount() <= 0 || end >= NumericCast<idx_t>(task.RecordCount());
	return AlignToRowGroups(task.RowGroupRows(context), last, begin, end);
}

TaskStart TaskScanGlobalState::IcebergTask(unique_ptr<IcebergFileTask> task, idx_t row_begin, idx_t row_end) {
	// std::function needs a copyable target
	auto shared_task = shared_ptr<IcebergFileTask>(std::move(task));
	return [this, shared_task, row_begin, row_end](ClientContext &context, TaskExecutor &executor) {
		auto begin = row_begin;
		auto end = row_end;
		executor.ranged = end > 0;
		if (executor.ranged && !AlignToRowGroups(context, *shared_task, begin, end)) {
			// no row group begins in this piece: its rows belong to the piece before it
			return false;
		}
		if (executor.ranged) {
			// The position of a row in its file is read as one more column and filtered to the range; the reader
			// skips the row groups that lie outside of it.
			auto columns = column_indexes;
			columns.emplace_back(MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER);
			auto ranged_filters = filters->Copy();
			ranged_filters->PushFilter(ProjectionIndex(columns.size() - 1), RowRangeFilter(begin, end));
			executor.executor = shared_task->Open(context, std::move(columns), *ranged_filters);
		} else {
			executor.executor = shared_task->Open(context, column_indexes, *filters);
		}
		return true;
	};
}

TaskExecutor TaskScanGlobalState::AcquireExecutor(ClientContext &context) {
	unique_lock<mutex> guard(lock);
	while (true) {
		context.InterruptCheck();
		auto poll = TaskPoll::DONE;
		if (!done) {
			TaskStart start;
			poll = PollTask(context, guard, start);
			if (poll == TaskPoll::TASK) {
				// Opening the file happens outside the lock, so other threads start theirs meanwhile.
				starting++;
				guard.unlock();
				TaskExecutor executor;
				bool has_work;
				try {
					has_work = start(context, executor);
				} catch (...) {
					guard.lock();
					starting--;
					task_arrived.notify_all();
					throw;
				}
				if (!has_work) {
					// (nothing to read is read to its end: the rows of the task are elsewhere, or there are none)
					OnTaskRead(executor.rows, executor.bytes);
				}
				guard.lock();
				starting--;
				if (!has_work) {
					task_arrived.notify_all();
					continue;
				}
				joinable.push_back(executor);
				tasks_started++;
				max_active = MaxValue<idx_t>(max_active, joinable.size());
				task_arrived.notify_all();
				return Join(executor);
			}
			if (poll == TaskPoll::DONE) {
				done = true;
				task_arrived.notify_all();
			}
		}
		if (!joinable.empty()) {
			return Join(joinable[next_join++ % joinable.size()]);
		}
		if (poll == TaskPoll::DONE && starting == 0) {
			return TaskExecutor();
		}
		// Nothing to start or join right now; woken when a task arrives or an executor becomes joinable.
		if (poll != TaskPoll::PENDING) {
			task_arrived.wait_for(guard, std::chrono::milliseconds(10));
			continue;
		}
		auto parked = std::chrono::steady_clock::now();
		task_arrived.wait_for(guard, std::chrono::milliseconds(10));
		OnStarved(
		    std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - parked).count());
	}
}

TaskExecutor TaskScanGlobalState::Join(const TaskExecutor &executor) {
	auto &entry = readers[executor.executor.get()];
	if (entry.readers == 0) {
		entry.task = executor;
		// (the executor itself is kept by its readers and `joinable`, not here)
		entry.task.executor.reset();
	}
	entry.readers++;
	return executor;
}

void TaskScanGlobalState::ExecutorDrained(const shared_ptr<SplitExecutor> &executor, idx_t output_rows) {
	unique_lock<mutex> guard(lock);
	for (idx_t i = 0; i < joinable.size(); i++) {
		if (joinable[i].executor == executor) {
			joinable.erase_at(i);
			break;
		}
	}
	auto entry = readers.find(executor.get());
	if (entry == readers.end()) {
		return;
	}
	D_ASSERT(entry->second.readers > 0);
	entry->second.output_rows += output_rows;
	if (--entry->second.readers > 0) {
		return;
	}
	// No thread joins a drained executor: the last one to let go of it has read what the task holds.
	auto task = entry->second.task;
	auto rows = task.count_output ? entry->second.output_rows : task.rows;
	readers.erase(entry);
	guard.unlock();
	OnTaskRead(rows, task.bytes);
}

namespace {

struct TaskScanLocalState : public LocalTableFunctionState {
	// Release the worker's scanner before the executor it references.
	TaskExecutor active;
	unique_ptr<LocalTableFunctionState> scanner;
	//! What a ranged executor returns: the columns of the scan and the position in the file
	DataChunk ranged;
	vector<column_t> scan_columns;
	//! Rows this thread read from `active`
	idx_t output_rows = 0;
};

unique_ptr<LocalTableFunctionState> TaskScanInitLocal(ExecutionContext &, TableFunctionInitInput &,
                                                      GlobalTableFunctionState *) {
	return make_uniq<TaskScanLocalState>();
}

void TaskScanFunction(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &global = data.global_state->Cast<TaskScanGlobalState>();
	auto &local = data.local_state->Cast<TaskScanLocalState>();
	while (true) {
		context.InterruptCheck();
		if (!local.active.executor) {
			local.active = global.AcquireExecutor(context);
			if (!local.active.executor) {
				return;
			}
			ThreadContext thread(context);
			ExecutionContext execution(context, thread, nullptr);
			local.scanner = local.active.executor->InitializeLocal(execution);
		}
		if (!local.active.ranged) {
			if (local.active.executor->Read(context, *local.scanner, output)) {
				local.output_rows += output.size();
				return;
			}
		} else {
			if (local.scan_columns.empty()) {
				auto types = output.GetTypes();
				for (idx_t i = 0; i < types.size(); i++) {
					local.scan_columns.push_back(i);
				}
				types.push_back(LogicalType::BIGINT);
				local.ranged.InitializeEmpty(types);
			}
			if (local.active.executor->Read(context, *local.scanner, local.ranged)) {
				output.ReferenceColumns(local.ranged, local.scan_columns);
				local.output_rows += output.size();
				return;
			}
		}
		global.ExecutorDrained(local.active.executor, local.output_rows);
		local.output_rows = 0;
		local.scanner.reset();
		local.active = TaskExecutor();
	}
}

} // namespace

void SetTaskScanCallbacks(TableFunction &function) {
	function.function = TaskScanFunction;
	function.init_local = TaskScanInitLocal;
	function.projection_pushdown = true;
	function.filter_pushdown = true;
	function.order_preservation_type = OrderPreservationType::NO_ORDER;
}

} // namespace skein
