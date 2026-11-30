// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// Task scan: the scan loop of split-scan
//
// The tasks of a scan arrive one at a time from a source the subclass provides (the planner, encoded splits, a
// TaskSource). Each task runs in its own executor: that of the Iceberg backend for a file task of an Iceberg
// table, a Parquet scan of one file for a file of read_parquet. Several executors are active at once: a scan thread
// that needs work starts the next task if there is one, and otherwise joins an executor that still has row groups to
// hand out. Small files are read one per thread, a large file by several threads.
//
// A scan thread with nothing to start or join while the source may still have tasks does not keep its thread: the
// function returns blocked and the task is called back when that changes. Where DuckDB gives the function no task
// to call back (a scan run synchronously), the thread waits instead.
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/mutex.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckdb/planner/table_filter_set.hpp"

#include <condition_variable>
#include <functional>

namespace skein {

class IcebergFileTask;

enum class TaskPoll : uint8_t {
	TASK = 0,    //!< a task was returned
	PENDING = 1, //!< none available now, more may arrive; the scan threads are woken when the answer changes
	DONE = 2,    //!< the scan has no more tasks
};

//! Reads one task. Scan threads share it and each own a separate local scanner.
class SplitExecutor {
public:
	virtual ~SplitExecutor() = default;
	//! Creates a private scanner that claims work from the shared scan of the task.
	virtual duckdb::unique_ptr<duckdb::LocalTableFunctionState> InitializeLocal(duckdb::ExecutionContext &context) = 0;
	//! Produces one chunk, or false when this thread has exhausted its scanner.
	virtual bool Read(duckdb::ClientContext &context, duckdb::LocalTableFunctionState &local,
	                  duckdb::DataChunk &output) = 0;
};

//! The executor of one task. `ranged`: of a range of the rows of its file; it reads the row's position in the file
//! as one more column, after those of the scan.
struct TaskExecutor {
	duckdb::shared_ptr<SplitExecutor> executor;
	bool ranged = false;
	//! What the task reads once it is read to its end (TaskScanGlobalState::OnTaskRead): rows before deletes and
	//! filters, and bytes
	duckdb::idx_t rows = 0;
	duckdb::idx_t bytes = 0;
	//! The rows are not known before the file is read (CSV): the rows the executor returns are counted instead
	bool count_output = false;
};

//! A task as PollTask returns it: creates its executor, which opens the file. Called without the scan's lock, so
//! that other threads start their tasks meanwhile. Returns false when there is nothing to read for the task.
using TaskStart = std::function<bool(duckdb::ClientContext &context, TaskExecutor &executor)>;

struct TaskScanGlobalState : public duckdb::GlobalTableFunctionState {
	TaskScanGlobalState(duckdb::vector<duckdb::ColumnIndex> column_indexes,
	                    duckdb::optional_ptr<duckdb::TableFilterSet> filters);

	const duckdb::vector<duckdb::ColumnIndex> column_indexes;
	const duckdb::unique_ptr<duckdb::TableFilterSet> filters;
	duckdb::mutex lock;
	duckdb::idx_t max_threads = MAX_THREADS;
	//! Statistics, under lock
	duckdb::idx_t tasks_started = 0;
	duckdb::idx_t max_active = 0;

	duckdb::idx_t MaxThreads() const override {
		return max_threads;
	}
	//! The next task of the scan. Called with `guard` held; an implementation that has to wait for its source
	//! releases the guard meanwhile, or returns PENDING and wakes the scan threads later.
	virtual TaskPoll PollTask(duckdb::ClientContext &context, duckdb::unique_lock<duckdb::mutex> &guard,
	                          TaskStart &task) = 0;

	//! A scan thread waited `micros` because the source had no task yet and no executor was joinable: on its
	//! thread, or from when it returned blocked until it ran again
	virtual void OnStarved(int64_t micros) {
	}
	//! A task was read to its end: every thread that read it is through with it, or it had nothing to read.
	//! `output_rows`: the rows the scan returned of it. Called without the lock.
	virtual void OnTaskRead(duckdb::idx_t rows, duckdb::idx_t bytes, duckdb::idx_t output_rows) {
	}

	//! The executor a scan thread reads next; its `executor` is null when the scan is finished. `interrupt`: of the
	//! calling task, if it can return blocked. Then `blocked` is set and no executor returned when the thread has
	//! to wait for the source: the task is called back, once, when there may be something to start or join.
	TaskExecutor AcquireExecutor(duckdb::ClientContext &context,
	                             duckdb::optional_ptr<const duckdb::InterruptState> interrupt, bool &blocked);
	//! `executor` has handed out all of its work: no more threads join it. `output_rows`: what the calling thread
	//! read from it; the thread no longer reads it.
	void ExecutorDrained(const duckdb::shared_ptr<SplitExecutor> &executor, duckdb::idx_t output_rows);

protected:
	//! Wakes the scan threads that wait for a task. Called with `guard` held; it is released while the blocked
	//! ones are called back, so the caller has left the scan in a state other threads may see.
	void WakeScanThreads(duckdb::unique_lock<duckdb::mutex> &guard);
	//! The same for a caller that releases the lock itself: wakes the threads that wait on it and returns the
	//! blocked ones, which the caller calls back after it released the lock. Called with the lock held.
	duckdb::vector<duckdb::InterruptState> TakeBlocked();

	//! A file task of an Iceberg table, read with the columns and filters of this scan. [row_begin, row_end): the
	//! rows of the file the task covers, by position in the file; both 0 for the whole file. A task of a range
	//! reads the row groups that begin in it, and has nothing to read when none does. `task_filters`: read with
	//! these instead of the scan's filters when set.
	TaskStart IcebergTask(duckdb::unique_ptr<IcebergFileTask> task, duckdb::idx_t row_begin = 0,
	                      duckdb::idx_t row_end = 0,
	                      duckdb::shared_ptr<const duckdb::TableFilterSet> task_filters = nullptr);

private:
	//! Of an executor that threads read: how many do, and the rows they returned so far
	struct ExecutorReaders {
		duckdb::idx_t readers = 0;
		duckdb::idx_t output_rows = 0;
		TaskExecutor task;
	};
	//! The executor `executor` is read by one more thread. Called with the lock held.
	TaskExecutor Join(const TaskExecutor &executor);

	std::condition_variable task_arrived;
	//! Scan threads that returned blocked, each until it is called back
	duckdb::vector<duckdb::InterruptState> blocked_threads;
	//! Executors that may still have unclaimed row groups
	duckdb::vector<TaskExecutor> joinable;
	//! By executor, those some thread still reads
	duckdb::unordered_map<SplitExecutor *, ExecutorReaders> readers;
	duckdb::idx_t next_join = 0;
	//! Executors under construction, outside the lock; the scan is not finished while there are any
	duckdb::idx_t starting = 0;
	bool done = false;
};

//! Narrows [begin, end), a range of the rows of a file by their position in it, to the row groups that begin in it;
//! false when none does. `rows`: the number of rows of each row group of the file. `last`: the range is the last
//! one of the file, and takes the row groups that begin after it too.
bool AlignToRowGroups(const duckdb::vector<duckdb::idx_t> &rows, bool last, duckdb::idx_t &begin, duckdb::idx_t &end);
//! begin <= position in the file < end, as a filter of the column the position is read as
duckdb::unique_ptr<duckdb::TableFilter> RowRangeFilter(duckdb::idx_t begin, duckdb::idx_t end);

//! The init_local / function callbacks and pushdown properties of a scan whose global state is a TaskScanGlobalState.
void SetTaskScanCallbacks(duckdb::TableFunction &function);

} // namespace skein
