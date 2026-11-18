//===----------------------------------------------------------------------===//
// skein shared contracts: DistributedPlan, WorkerStream
//
// In-process only; never serialized as a whole (the worker sub-plans travel inside SubqueryRequest::plan).
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/scan_binding.hpp"
#include "skein/contracts/split.hpp"

#include "duckdb/common/column_index.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/planner/logical_operator.hpp"

#include <functional>

namespace duckdb {
class ClientContext;
class TableFilterSet;
class DynamicTableFilterSet;
} // namespace duckdb

namespace skein {

//! What split-source needs to enumerate the splits of a scan. Available only once the query runs: the filters
//! include the dynamic ones (join filter pushdown), which have no value before skein_gather's global init.
struct SplitIteratorInput {
	duckdb::ClientContext &context;
	//! The scan's projected columns
	const vector<duckdb::ColumnIndex> &column_indexes;
	//! Pushed-down filters, keyed by position in column_indexes; used to prune files
	duckdb::optional_ptr<const duckdb::TableFilterSet> filters;
};

//! A scan of the sub-plan that every worker reads in full: the small side of a join the workers run
struct BroadcastScan {
	string scan_id;
	ScanBinding binding;
	string table_location;
	//! As DistributedScan::make_split_iterator; every worker is handed all of its splits
	std::function<unique_ptr<SplitIterator>(const SplitIteratorInput &input)> make_split_iterator;
};

//! What the initiator keeps of a cut whose workers write (COPY ... TO) while they run. Made before the first of
//! them starts, which is when the statement does to its target what it does once. Destroyed after the workers have
//! stopped; without Succeeded() before, the statement failed and what it wrote is dealt with.
class WriteGuard {
public:
	virtual ~WriteGuard() = default;
	//! Rows the workers returned; called by several threads
	virtual void Returned(duckdb::DataChunk &chunk) = 0;
	//! Every worker has finished
	virtual void Succeeded() = 0;
};

//! The second stage of a shuffled aggregate (cut_kind aggregate-shuffle): every worker merges and finalizes the
//! groups whose keys hash to it, reading them from what every worker's worker_plan produced
struct ShuffleStage {
	//! The leading columns of worker_plan's output that decide where a row is finished
	idx_t key_count = 0;
	//! The consuming stage over skein_exchange_scan, serialized; what it returns goes to the gather
	string serialized_plan;
	string plan_text;
	vector<std::pair<string, string>> plan_summary;
	vector<duckdb::LogicalType> output_types;
};

//! One distributed scan of a query: the sub-plan the workers run and where its splits come from.
struct DistributedScan {
	string scan_id;
	//! Table index of the scan in worker_plan whose splits the workers share
	idx_t scan_table_index = 0;
	//! The other scans of worker_plan
	vector<BroadcastScan> broadcasts;
	//! Where the plan was cut: scan, aggregate, aggregate-shuffle, aggregate-exported, distinct, topn, limit or copy
	string cut_kind;
	//! Worker sub-plan: the part of the optimized plan below the cut, with the scan replaced by skein_split_scan
	unique_ptr<duckdb::LogicalOperator> worker_plan;
	vector<duckdb::LogicalType> output_types;
	ScanBinding binding;
	//! Where the table is: the secrets that apply to this path travel with the sub-query
	string table_location;
	//! worker_plan serialized with BinarySerializer: what goes into SubqueryRequest::plan
	string serialized_plan;
	//! EXPLAIN text of worker_plan
	string plan_text;
	//! worker_plan for the gather's EXPLAIN box: per operator, from the top, its name behind a marker of its depth
	//! and what its own box would say
	vector<std::pair<string, string>> plan_summary;
	//! Where joins above the scan put their runtime filters, keyed by position in the scan's columns; may be null.
	//! The scan it was planned for is gone from the initiator's plan, the joins still fill it.
	duckdb::shared_ptr<duckdb::DynamicTableFilterSet> runtime_filters;
	//! Creates the lazy split iterator once the query starts (split-source)
	std::function<unique_ptr<SplitIterator>(const SplitIteratorInput &input)> make_split_iterator;
	//! The workers write (cut_kind copy). The splits of a worker that is lost are then not run again by another:
	//! what the lost one wrote of them would be written twice.
	bool writes = false;
	//! Where they write: the secrets that apply there travel with the sub-query too
	vector<string> write_locations;
	//! Set when the workers write: called when the statement runs, before any worker starts
	std::function<unique_ptr<WriteGuard>(duckdb::ClientContext &context)> begin_write;
	//! Set when the workers also finish what they produce (cut_kind aggregate-shuffle); output_types and
	//! worker_plan are then those of the producing stage
	duckdb::unique_ptr<ShuffleStage> shuffle;
};

//! Output of planner-cut / planner-agg.
struct DistributedPlan {
	//! Initiator plan: everything above the cut, with the cut replaced by skein_gather
	unique_ptr<duckdb::LogicalOperator> initiator_plan;
	vector<DistributedScan> scans;
};

enum class WorkerEventKind : uint8_t {
	DATA = 0,
	END_OF_STREAM = 1,
	EXCEPTION = 2,
};

struct WorkerEvent {
	string node_id;
	WorkerEventKind kind = WorkerEventKind::DATA;
	//! DATA
	unique_ptr<duckdb::DataChunk> chunk;
	//! EXCEPTION
	string exception_type;
	string message;
};

enum class StreamPoll : uint8_t {
	EVENT = 0,   //!< an event was returned
	PENDING = 1, //!< nothing available yet; the wakeup callback fires when there is
	CLOSED = 2,  //!< every worker has ended; no more events
};

//! Input of gather: an ordered event stream per worker (Data / EndOfStream / Exception), merged across workers.
//! TryNext never blocks, so skein_gather can return BLOCKED from its table function and resume on wakeup.
class WorkerStream {
public:
	virtual ~WorkerStream() = default;
	//! Returns the next event. When nothing is available (PENDING), `on_ready` is registered in the same critical
	//! section and called exactly once, from another thread, when TryNext would return something else. It is not
	//! kept in the other cases.
	virtual StreamPoll TryNext(WorkerEvent &result, std::function<void()> on_ready) = 0;
};

} // namespace skein
