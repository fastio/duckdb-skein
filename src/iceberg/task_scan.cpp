#include "skein/iceberg/task_scan.hpp"

#include "duckdb/execution/execution_context.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parallel/thread_context.hpp"

#include <chrono>

namespace skein {

using namespace duckdb;

TaskScanGlobalState::TaskScanGlobalState(shared_ptr<IcebergTaskExecutionContext> execution_p,
                                         vector<ColumnIndex> column_indexes_p, optional_ptr<TableFilterSet> filters_p)
    : execution(std::move(execution_p)), column_indexes(std::move(column_indexes_p)),
      filters(filters_p ? filters_p->Copy() : make_uniq<TableFilterSet>()) {
}

shared_ptr<IcebergTaskExecutor> TaskScanGlobalState::AcquireExecutor(ClientContext &context) {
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
				guard.unlock();
				shared_ptr<IcebergTaskExecutor> executor;
				try {
					vector<IcebergFileScanTask> tasks;
					tasks.push_back(std::move(*task));
					executor = make_shared_ptr<IcebergTaskExecutor>(context, execution, std::move(tasks),
					                                                column_indexes, *filters, nullptr);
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
			return nullptr;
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
		if (joinable[i] == executor) {
			joinable.erase_at(i);
			break;
		}
	}
}

namespace {

struct TaskScanLocalState : public LocalTableFunctionState {
	// Release the worker's scanner before the executor it references.
	shared_ptr<IcebergTaskExecutor> active;
	unique_ptr<LocalTableFunctionState> scanner;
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
		if (!local.active) {
			local.active = global.AcquireExecutor(context);
			if (!local.active) {
				return;
			}
			ThreadContext thread(context);
			ExecutionContext execution(context, thread, nullptr);
			local.scanner = local.active->InitializeLocal(execution);
		}
		if (local.active->Read(context, *local.scanner, output)) {
			return;
		}
		global.ExecutorDrained(local.active);
		local.scanner.reset();
		local.active.reset();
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
