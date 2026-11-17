//===----------------------------------------------------------------------===//
// Task scan: the scan loop of split-scan
//
// Iceberg file tasks arrive one at a time from a source the subclass provides (the planner, encoded splits, a
// TaskSource). Each task runs in its own IcebergTaskExecutor. Several executors are active at once: a scan thread
// that needs work starts the next task if there is one, and otherwise joins an executor that still has row groups
// to hand out. Small files are read one per thread, a large file by several threads.
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/mutex.hpp"
#include "duckdb/function/table_function.hpp"
#include "execution/scan/iceberg_task_executor.hpp"

#include <condition_variable>

namespace skein {

enum class TaskPoll : uint8_t {
	TASK = 0,    //!< a task was returned
	PENDING = 1, //!< none available now, more may arrive; `task_arrived` is notified when the answer changes
	DONE = 2,    //!< the scan has no more tasks
};

//! The executor of one task. `ranged`: of a range of the rows of its file; it reads the row's position in the file
//! as one more column, after those of the scan.
struct TaskExecutor {
	duckdb::shared_ptr<duckdb::IcebergTaskExecutor> executor;
	bool ranged = false;
};

struct TaskScanGlobalState : public duckdb::GlobalTableFunctionState {
	TaskScanGlobalState(duckdb::shared_ptr<duckdb::IcebergTaskExecutionContext> execution,
	                    duckdb::vector<duckdb::ColumnIndex> column_indexes,
	                    duckdb::optional_ptr<duckdb::TableFilterSet> filters);

	const duckdb::shared_ptr<duckdb::IcebergTaskExecutionContext> execution;
	const duckdb::vector<duckdb::ColumnIndex> column_indexes;
	const duckdb::unique_ptr<duckdb::TableFilterSet> filters;
	duckdb::mutex lock;
	std::condition_variable task_arrived;
	duckdb::idx_t max_threads = MAX_THREADS;
	//! Statistics, under lock
	duckdb::idx_t tasks_started = 0;
	duckdb::idx_t max_active = 0;

	duckdb::idx_t MaxThreads() const override {
		return max_threads;
	}
	//! The next task of the scan. Called with `guard` held; an implementation that has to wait for its source
	//! releases the guard meanwhile, or returns PENDING and notifies task_arrived later. A task that covers only
	//! a range of the rows of its file says so in task_row_begin / task_row_end: it reads the row groups that begin
	//! in the range, and is skipped when none does.
	virtual TaskPoll PollTask(duckdb::ClientContext &context, duckdb::unique_lock<duckdb::mutex> &guard,
	                          duckdb::optional<duckdb::IcebergFileScanTask> &task) = 0;

	//! A scan thread was parked for `micros` because the source had no task yet and no executor was joinable
	virtual void OnStarved(int64_t micros) {
	}

	//! The executor a scan thread reads next; its `executor` is null when the scan is finished.
	TaskExecutor AcquireExecutor(duckdb::ClientContext &context);
	//! `executor` has handed out all of its work: no more threads join it.
	void ExecutorDrained(const duckdb::shared_ptr<duckdb::IcebergTaskExecutor> &executor);

protected:
	//! Set by PollTask with the task it returns: the rows of the file the task covers, by position in the file,
	//! [begin, end); both 0 for the whole file
	duckdb::idx_t task_row_begin = 0;
	duckdb::idx_t task_row_end = 0;

private:
	//! Executors that may still have unclaimed row groups
	duckdb::vector<TaskExecutor> joinable;
	duckdb::idx_t next_join = 0;
	//! Executors under construction, outside the lock; the scan is not finished while there are any
	duckdb::idx_t starting = 0;
	bool done = false;
};

//! The init_local / function callbacks and pushdown properties of a scan whose global state is a TaskScanGlobalState.
void SetTaskScanCallbacks(duckdb::TableFunction &function);

} // namespace skein
