//===----------------------------------------------------------------------===//
// skein shared contracts: DistributedPlan, WorkerStream
//
// In-process only; never serialized as a whole (the worker sub-plans travel inside SubqueryRequest::plan).
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/scan_binding.hpp"
#include "skein/contracts/split.hpp"
#include "skein/contracts/subquery.hpp"

#include "duckdb/common/column_index.hpp"
#include "duckdb/common/optional_idx.hpp"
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
	//! As StageScan::make_split_iterator; every worker is handed all of its splits
	std::function<unique_ptr<SplitIterator>(const SplitIteratorInput &input)> make_split_iterator;
};

//! What the initiator keeps of a cut whose workers write (COPY ... TO) while they run. Made before the first of
//! them starts, which is when the statement does to its target what it does once. Destroyed after the workers have
//! stopped; without Succeeded() before, the statement failed and what it wrote is dealt with.
class WriteGuard {
public:
	virtual ~WriteGuard() = default;
	//! Every worker has finished
	virtual void Succeeded() = 0;
};

//! The scan of a stage whose splits the workers share
struct StageScan {
	string scan_id;
	//! Table index of the scan in the stage's plan
	idx_t scan_table_index = 0;
	ScanBinding binding;
	//! Where the table is: the secrets that apply to this path travel with the sub-query
	string table_location;
	//! Where joins above the scan put their runtime filters, keyed by position in the scan's columns; may be null.
	//! The scan it was planned for is gone from the initiator's plan, the joins still fill it.
	duckdb::shared_ptr<duckdb::DynamicTableFilterSet> runtime_filters;
	//! Creates the lazy split iterator once the query starts (split-source)
	std::function<unique_ptr<SplitIterator>(const SplitIteratorInput &input)> make_split_iterator;
};

//! One stage of a distributed scan: a plan every worker runs as it is. Its rows go to the stage that reads it,
//! each to the worker its hash keys select, or, from the last stage, to the gather.
struct PlanStage {
	//! Null for a stage that only reads other stages
	duckdb::unique_ptr<StageScan> scan;
	//! The other scans of the stage's plan
	vector<BroadcastScan> broadcasts;
	//! The stages it reads through skein_exchange_scan: positions in DistributedScan::stages, all before its own
	vector<idx_t> inputs;
	//! The columns of its output that decide which worker gets a row; empty for the last stage and for one a
	//! single stage reads
	vector<idx_t> hash_keys;
	//! What each of them is, in their order: the text of the join key or of the group. For EXPLAIN only; the
	//! workers are not told.
	vector<string> hash_key_names;
	//! The stage's plan serialized with BinarySerializer: what goes to the workers
	string serialized_plan;
	//! EXPLAIN text of the plan
	string plan_text;
	//! The plan for the gather's EXPLAIN box: per operator, from the top, its name behind a marker of its depth and
	//! what its own box would say
	vector<std::pair<string, string>> plan_summary;
	vector<duckdb::LogicalType> output_types;
	//! Every row goes to every task of the stage that reads it (BROADCAST) instead of where hash_keys select
	bool broadcast_output = false;
	//! Of a broadcast_output stage: what a task that reads it may receive, decoded, before the statement fails
	idx_t broadcast_max_bytes = 0;
	//! The stage runs as one task on one worker (Placement::SINGLE); the stages it reads send it all their rows
	bool single = false;
	//! The rows the stage returns, by the optimizer's estimate when it was planned; invalid without one. The
	//! initiator's planner only: the workers are not told.
	duckdb::optional_idx estimated_rows;
	//! The filters of DistributedScan::filters the stage waits for before it runs (StageSpec::start_after)
	vector<idx_t> start_after;
};

//! One distributed scan of a query: the stages the workers run and where their splits come from.
struct DistributedScan {
	string scan_id;
	//! Where the plan was cut: scan, aggregate, aggregate-shuffle, aggregate-exported, distinct, topn, limit or copy
	string cut_kind;
	//! A tree: every stage but the last is read by exactly one later stage. Children first; the last one returns
	//! what the gather returns.
	vector<PlanStage> stages;
	//! The workers write (cut_kind copy). The splits of a worker that is lost are then not run again by another:
	//! what the lost one wrote of them would be written twice.
	bool writes = false;
	//! Where they write: the secrets that apply there travel with the sub-query too
	vector<string> write_locations;
	//! Set when the workers write: called when the statement runs, before any worker starts
	std::function<unique_ptr<WriteGuard>(duckdb::ClientContext &context)> begin_write;
	//! Non-empty when each worker returns its rows in order: the columns of the last stage they are ordered by,
	//! which the gather merges them by. It returns the columns before them only.
	vector<OrderSpec> gather_order;
	//! What the gather returns of the merged rows: from `gather_offset` on, `gather_limit` of them (0: all)
	idx_t gather_limit = 0;
	idx_t gather_offset = 0;
	//! The order as the statement has it, for EXPLAIN
	string gather_order_text;
	//! The workers link the joins of each stage to the scans of the stage they filter (StageGraph::join_filters)
	bool join_filters = false;
	//! The filters the joins of one stage give the scan of another through an exchange (StageGraph::filters)
	vector<RuntimeFilterSpec> filters;

	const PlanStage &Root() const {
		return stages.back();
	}
	//! Whether rows move between the workers: there is more than one stage
	bool Exchanges() const {
		return stages.size() > 1;
	}
	//! The scan of the first stage that has one, a stage whose rows end up broadcast (its own or those of a stage
	//! it feeds) only when no other has; null when no stage has
	duckdb::optional_ptr<const StageScan> FirstScan() const {
		// (every stage reads only stages before it: from the last one down, a stage knows whether its reader's
		// rows are broadcast before its own inputs are looked at)
		vector<bool> broadcast_bound(stages.size(), false);
		for (idx_t s = stages.size(); s-- > 0;) {
			if (stages[s].broadcast_output) {
				broadcast_bound[s] = true;
			}
			for (auto input : stages[s].inputs) {
				if (input < s && broadcast_bound[s]) {
					broadcast_bound[input] = true;
				}
			}
		}
		duckdb::optional_ptr<const StageScan> broadcast;
		for (idx_t s = 0; s < stages.size(); s++) {
			auto &stage = stages[s];
			if (stage.scan && !broadcast_bound[s]) {
				return stage.scan.get();
			}
			if (stage.scan && !broadcast) {
				broadcast = stage.scan.get();
			}
		}
		return broadcast;
	}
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
