// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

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

TaskStart TaskScanGlobalState::IcebergTask(unique_ptr<IcebergFileTask> task, idx_t row_begin, idx_t row_end,
                                           shared_ptr<const TableFilterSet> task_filters) {
	// std::function needs a copyable target
	auto shared_task = shared_ptr<IcebergFileTask>(std::move(task));
	return [this, shared_task, row_begin, row_end, task_filters](ClientContext &context, TaskExecutor &executor) {
		auto &read_filters = task_filters ? *task_filters : *filters;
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
			auto ranged_filters = read_filters.Copy();
			ranged_filters->PushFilter(ProjectionIndex(columns.size() - 1), RowRangeFilter(begin, end));
			executor.executor = shared_task->Open(context, std::move(columns), *ranged_filters);
		} else {
			executor.executor = shared_task->Open(context, column_indexes, read_filters);
		}
		return true;
	};
}

vector<InterruptState> TaskScanGlobalState::TakeBlocked() {
	task_arrived.notify_all();
	vector<InterruptState> wake;
	wake.swap(blocked_threads);
	return wake;
}

void TaskScanGlobalState::WakeScanThreads(unique_lock<mutex> &guard) {
	auto wake = TakeBlocked();
	if (wake.empty()) {
		return;
	}
	// Not under the lock: a callback waits until the task it wakes has left its thread.
	guard.unlock();
	for (auto &waiter : wake) {
		waiter.Callback();
	}
	guard.lock();
}

TaskExecutor TaskScanGlobalState::AcquireExecutor(ClientContext &context, optional_ptr<const InterruptState> interrupt,
                                                  bool &blocked) {
	blocked = false;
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
					WakeScanThreads(guard);
					throw;
				}
				if (!has_work) {
					// (nothing to read is read to its end: the rows of the task are elsewhere, or there are none)
					OnTaskRead(executor.rows, executor.bytes, 0);
				}
				guard.lock();
				starting--;
				if (!has_work) {
					WakeScanThreads(guard);
					continue;
				}
				joinable.push_back(executor);
				tasks_started++;
				max_active = MaxValue<idx_t>(max_active, joinable.size());
				// (joined before the others are woken: one of them may drain it meanwhile)
				auto joined = Join(executor);
				WakeScanThreads(guard);
				return joined;
			}
			if (poll == TaskPoll::DONE) {
				done = true;
				WakeScanThreads(guard);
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
			// (another thread is opening a file)
			task_arrived.wait_for(guard, std::chrono::milliseconds(10));
			continue;
		}
		if (interrupt) {
			// Waiting here would keep a thread of the scheduler from the scans that do have a task: with several
			// scans in one process, those that wait can hold every thread.
			blocked_threads.push_back(*interrupt);
			blocked = true;
			return TaskExecutor();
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
	auto output = entry->second.output_rows;
	auto rows = task.count_output ? output : task.rows;
	readers.erase(entry);
	guard.unlock();
	OnTaskRead(rows, task.bytes, output);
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
	//! When the thread returned blocked, until it runs again
	optional_idx blocked_since;
};

int64_t NowMicros() {
	return std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now().time_since_epoch())
	    .count();
}

unique_ptr<LocalTableFunctionState> TaskScanInitLocal(ExecutionContext &, TableFunctionInitInput &,
                                                      GlobalTableFunctionState *) {
	return make_uniq<TaskScanLocalState>();
}

void TaskScanFunction(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &global = data.global_state->Cast<TaskScanGlobalState>();
	auto &local = data.local_state->Cast<TaskScanLocalState>();
	if (local.blocked_since.IsValid()) {
		global.OnStarved(NowMicros() - NumericCast<int64_t>(local.blocked_since.GetIndex()));
		local.blocked_since = optional_idx();
	}
	// (a scan run synchronously cannot return blocked, and one without a task has nothing to call back)
	optional_ptr<const InterruptState> interrupt;
	if (data.results_execution_mode == AsyncResultsExecutionMode::TASK_EXECUTOR) {
		interrupt = data.interrupt_state;
	}
	while (true) {
		context.InterruptCheck();
		if (!local.active.executor) {
			bool blocked;
			local.active = global.AcquireExecutor(context, interrupt, blocked);
			if (blocked) {
				local.blocked_since = NumericCast<idx_t>(NowMicros());
				data.async_result = AsyncResultType::BLOCKED;
				return;
			}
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
