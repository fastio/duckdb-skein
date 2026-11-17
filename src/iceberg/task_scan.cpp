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
#include "skein/iceberg/row_groups.hpp"

#include <chrono>

namespace skein {

using namespace duckdb;

TaskScanGlobalState::TaskScanGlobalState(shared_ptr<IcebergTaskExecutionContext> execution_p,
                                         vector<ColumnIndex> column_indexes_p, optional_ptr<TableFilterSet> filters_p)
    : execution(std::move(execution_p)), column_indexes(std::move(column_indexes_p)),
      filters(filters_p ? filters_p->Copy() : make_uniq<TableFilterSet>()) {
}

//! begin <= position in the file < end, as a filter of the column the position is read as
static unique_ptr<TableFilter> RowRangeFilter(idx_t begin, idx_t end) {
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

//! Narrows [begin, end), the rows of its file a task covers, to the row groups that begin in it; false when none
//! does. The pieces of a file are ranges of its rows that the initiator chose without knowing where the row groups
//! are. Read as they are, a row group that two pieces share would be read by both; this way every row group is
//! read by one piece, the one its first row falls in.
static bool AlignToRowGroups(ClientContext &context, const IcebergFileScanTask &task, idx_t &begin, idx_t &end) {
	// The pieces cover the rows the manifest counts; the last one also takes what the file has beyond them.
	const bool last = task.record_count <= 0 || end >= NumericCast<idx_t>(task.record_count);
	idx_t first_row = 0;
	idx_t aligned_begin = 0;
	idx_t aligned_end = 0;
	for (auto rows : RowGroupRows(context, task)) {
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

TaskExecutor TaskScanGlobalState::AcquireExecutor(ClientContext &context) {
	unique_lock<mutex> guard(lock);
	while (true) {
		context.InterruptCheck();
		auto poll = TaskPoll::DONE;
		if (!done) {
			optional<IcebergFileScanTask> task;
			poll = PollTask(context, guard, task);
			if (poll == TaskPoll::TASK) {
				// One task per executor: delete processing keeps per-file reader state for the executor's
				// lifetime. Opening the file happens outside the lock, so other threads start theirs meanwhile.
				starting++;
				auto row_begin = task_row_begin;
				auto row_end = task_row_end;
				task_row_begin = task_row_end = 0;
				guard.unlock();
				TaskExecutor executor;
				executor.ranged = row_end > 0;
				try {
					if (executor.ranged && !AlignToRowGroups(context, *task, row_begin, row_end)) {
						// no row group begins in this piece: its rows belong to the piece before it
						guard.lock();
						starting--;
						task_arrived.notify_all();
						continue;
					}
					vector<IcebergFileScanTask> tasks;
					tasks.push_back(std::move(*task));
					if (executor.ranged) {
						// The position of a row in its file is read as one more column and filtered to the range;
						// the reader skips the row groups that lie outside of it.
						auto columns = column_indexes;
						columns.emplace_back(MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER);
						auto ranged_filters = filters->Copy();
						ranged_filters->PushFilter(ProjectionIndex(columns.size() - 1),
						                           RowRangeFilter(row_begin, row_end));
						executor.executor = make_shared_ptr<IcebergTaskExecutor>(
						    context, execution, std::move(tasks), std::move(columns), *ranged_filters, nullptr);
					} else {
						executor.executor = make_shared_ptr<IcebergTaskExecutor>(
						    context, execution, std::move(tasks), column_indexes, *filters, nullptr);
					}
				} catch (...) {
					guard.lock();
					starting--;
					task_arrived.notify_all();
					throw;
				}
				guard.lock();
				starting--;
				joinable.push_back(executor);
				tasks_started++;
				max_active = MaxValue<idx_t>(max_active, joinable.size());
				task_arrived.notify_all();
				return executor;
			}
			if (poll == TaskPoll::DONE) {
				done = true;
				task_arrived.notify_all();
			}
		}
		if (!joinable.empty()) {
			return joinable[next_join++ % joinable.size()];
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
		OnStarved(std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - parked)
		              .count());
	}
}

void TaskScanGlobalState::ExecutorDrained(const shared_ptr<IcebergTaskExecutor> &executor) {
	lock_guard<mutex> guard(lock);
	for (idx_t i = 0; i < joinable.size(); i++) {
		if (joinable[i].executor == executor) {
			joinable.erase_at(i);
			break;
		}
	}
}

namespace {

struct TaskScanLocalState : public LocalTableFunctionState {
	// Release the worker's scanner before the executor it references.
	TaskExecutor active;
	unique_ptr<LocalTableFunctionState> scanner;
	//! What a ranged executor returns: the columns of the scan and the position in the file
	DataChunk ranged;
	vector<column_t> scan_columns;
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
				return;
			}
		}
		global.ExecutorDrained(local.active.executor);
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
