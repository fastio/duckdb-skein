//===----------------------------------------------------------------------===//
// split-scan
//
// skein_split_scan is the scan of a worker sub-plan. It has no file list of its own: it asks the TaskSource of its
// session for splits while it runs and reads each one with the iceberg extension's task executor.
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/scan_binding.hpp"
#include "skein/contracts/task.hpp"

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/client_context_state.hpp"

#include <chrono>

namespace duckdb {
class LogicalOperator;
} // namespace duckdb

namespace skein {

class ExchangeInput;
class LateFilterSlot;

//! Present in the ClientContext of a session that executes a worker sub-plan. Marks the session as a worker (no
//! recursive distribution) and tells each skein_split_scan where its splits come from.
struct WorkerSessionState : public duckdb::ClientContextState {
	static constexpr const char *KEY = "skein_worker_session";

	string node_id;
	//! Where the scans of the sub-plan get their splits; a request names its scan
	duckdb::shared_ptr<TaskSource> source;
	//! Where a secret that storage refused is replaced; a request names the secret
	duckdb::shared_ptr<SecretSource> secrets;
	//! Time the scan threads of the sub-plan were parked waiting for splits
	duckdb::atomic<int64_t> scan_idle_us {0};
	//! Of a stage that reads others: where its skein_exchange_scans read this worker's bucket of every producer,
	//! by the stage that is read
	duckdb::map<idx_t, duckdb::shared_ptr<ExchangeInput>> exchanges;
	//! Of a stage that started before its runtime filters were complete: where those that come later go, and the
	//! scan they are for (`late_filter_scan`, its scan id); null otherwise
	duckdb::shared_ptr<LateFilterSlot> late_filters;
	string late_filter_scan;
	//! The splits that scan opened with filters from `late_filters`
	duckdb::atomic<idx_t> late_filter_splits {0};
	//! The splits that scan opened with the bound of the stage's top-n from `late_filters`
	duckdb::atomic<idx_t> topn_filter_splits {0};
	//! The threads its scans of splits and of exchanges run with (StageSpec::max_threads); 0: no limit
	idx_t max_threads = 0;
	//! When the physical plan of the sub-plan was made: what comes after it sets up the executor
	std::chrono::steady_clock::time_point prepared_at;

	static duckdb::shared_ptr<WorkerSessionState> Get(duckdb::ClientContext &context);
};

//! skein_split_scan: only reachable through a deserialized sub-plan, never from SQL.
duckdb::TableFunction GetSplitScanFunction();

//! skein_file_scan: the same for a scan of files (ScanFormat::FILES). It returns the columns the scan of files it
//! stands for returns, without those that are only filtered.
duckdb::TableFunction GetFileScanFunction();

//! The bind data of a skein_split_scan or skein_file_scan over `binding`
unique_ptr<duckdb::FunctionData> MakeSplitScanBindData(ScanBinding binding);

//! The scan id of the skein_split_scan or skein_file_scan of table index `table_index` in `plan`; empty when it has
//! none
string SplitScanIdOf(duckdb::LogicalOperator &plan, idx_t table_index);

} // namespace skein
