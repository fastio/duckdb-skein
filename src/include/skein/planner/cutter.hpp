//===----------------------------------------------------------------------===//
// The cutter behind planner-cut and planner-agg
//
// Walks the optimized plan from the top. At the first operator above an iceberg_cluster scan chain that workers
// can run in part (aggregate, DISTINCT, top-n, LIMIT) it splits that operator; otherwise it cuts right above the
// scan chain. What is cut out becomes a DistributedScan, a skein_gather takes its place.
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/optimizer/column_binding_replacer.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/bound_result_modifier.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_window.hpp"

#include "skein/contracts/plan.hpp"
#include "skein/exec/coordinator.hpp"
#include "skein/planner/cte.hpp"

#include <functional>

namespace skein {

//! A scan workers can read the splits of: iceberg_cluster, or a marked scan of files (MarkFileScans)
bool IsClusterScan(const duckdb::LogicalOperator &op);
//! A filter / projection chain that ends in an iceberg_cluster scan. Says nothing about its expressions: see
//! Cutter::WorkersCanRun.
bool IsScanChain(const duckdb::LogicalOperator &op);
//! A pushed-down filter that gets its value while the query runs (join and top-n pushdown)
bool IsRuntimeFilter(const duckdb::Expression &expr);

//! planner-catalog: turns the scans of tables of an attached Iceberg catalog into iceberg_cluster scans of the same
//! snapshot, before DuckDB's optimizers run. Notes each as `catalog-scan`, or as `no-catalog-scan` with what keeps
//! it on this node (skein_distribute_catalog_tables off notes nothing). With skein_distribute_files, does the same
//! to iceberg_scan('<location>') and notes it as `file-scan` or `no-file-scan`.
void RewriteCatalogScans(duckdb::ClientContext &context, duckdb::LogicalOperator &plan, vector<CutNote> &notes);
//! skein_distribute_catalog_tables
bool CatalogTablesEnabled(duckdb::ClientContext &context);
//! skein_distribute_files
bool FileScansEnabled(duckdb::ClientContext &context);

//! planner-files: read_parquet of several files, which stays the scan DuckDB bound. Both do nothing without
//! skein_distribute_files.
//! Before DuckDB's optimizers run: keeps them from planning such a scan in a way workers cannot run.
void PrepareFileScans(duckdb::ClientContext &context, duckdb::LogicalOperator &plan);
//! After they have run: marks each such scan that workers can run, and notes it as `file-scan`, or as
//! `no-file-scan` with what keeps it on this node. A scan that is marked already is left alone, so this can run
//! again on a plan that got copies of scans. `notes` may be null.
void MarkFileScans(duckdb::ClientContext &context, duckdb::LogicalOperator &plan,
                   duckdb::optional_ptr<vector<CutNote>> notes);
//! Whether MarkFileScans marked `get`
bool IsMarkedFileScan(const duckdb::LogicalGet &get);
//! Whether `get` is such a scan: with it in the plan, the statement reads several Parquet files on this node
bool IsLocalFileScan(const duckdb::LogicalGet &get);

//! The Iceberg tables `plan` reads on this node: scans of iceberg_cluster and of tables of an attached catalog that
//! are still in it, by the name the statement gave them. The table an UPDATE, DELETE or MERGE changes is not one.
//! `by_location`: iceberg_scan('<location>') counts too, and so does read_parquet of several files.
vector<string> FindLocalLakeScans(duckdb::LogicalOperator &plan, bool by_location);

//! Puts a distributed scan that aggregates share through a materialized CTE (DISTINCT aggregates next to other
//! aggregates) in place of each reference to it, when the workers can then run every one of those aggregates.
//! Says in `notes` what it did, or why not.
void InlineSharedScans(duckdb::OptimizerExtensionInput &input, unique_ptr<duckdb::LogicalOperator> &plan,
                       vector<CutNote> &notes);

//! PlanStage::plan_summary of `op`, its operators from depth `depth` on
void SummarizePlan(const duckdb::LogicalOperator &op, idx_t depth, vector<std::pair<string, string>> &result);

//! The top-n or ORDER BY of `plan` that only projections, filters and LIMITs are above: its order is that of the
//! result (below an EXPLAIN, of the statement it explains)
duckdb::optional_ptr<duckdb::LogicalOperator> FindOrderTop(duckdb::LogicalOperator &plan);
//! The rows `op` returns by the optimizer's estimate; an operator without one, the most of its children. Invalid
//! when there is none.
duckdb::optional_idx EstimatedRows(duckdb::LogicalOperator &op);
//! The most rows any operator of `op` has by the optimizer's estimate; invalid when none has one
duckdb::optional_idx MostEstimatedRows(const duckdb::LogicalOperator &op);
//! Of the top-n of a stage's plan nearest to its root, when it orders first by a column of a scan of splits of the
//! plan that only projections of columns, filters and the left sides of joins that keep no unmatched right row are
//! between: what a filter of that scan made of its bound is (TopNFilterSpec)
duckdb::optional<TopNFilterSpec> TopNFilterOf(duckdb::LogicalOperator &plan);

//! UNION, INTERSECT or EXCEPT, with or without ALL
bool IsSetOperation(const duckdb::LogicalOperator &op);
//! What SQL calls the set operation `op`: UNION, INTERSECT ALL, ...
string SetOpName(const duckdb::LogicalOperator &op);
//! Whether `type` is or holds strings with a collation: equal values whose bytes differ, which would hash apart
bool HasCollation(const duckdb::LogicalType &type);
//! The column `expression` is, or that it computes a value of that no other value of it has (what the optimizer puts
//! around a column to hold it in fewer bytes for a while); null otherwise
duckdb::optional_ptr<const duckdb::BoundColumnRefExpression> OneToOneColumn(const duckdb::Expression &expression);

//! Whether every aggregate of `aggr` already exports its state: what the optimizer lowers GROUPING SETS / ROLLUP /
//! CUBE into
bool ExportsEveryState(const duckdb::LogicalAggregate &aggr);
//! `types` with each aggregate state as its layout type: what a column of a state is declared as where it is read
//! from another stage or from the workers
vector<duckdb::LogicalType> StateLayouts(const vector<duckdb::LogicalType> &types);
//! The skein_gathers of `plan`: the distributed scans whose rows come back to the initiator
idx_t CountGathers(const duckdb::LogicalOperator &plan);

//! The two halves of a two-phase aggregate (Cutter::SplitAggregate)
struct AggregateSplit {
	//! The aggregate with every function exporting its state, without a child
	unique_ptr<duckdb::LogicalAggregate> worker;
	//! What `worker` returns once it has crossed the wire (the state columns as their layout types), and the table
	//! index of the leaf that reads it
	vector<duckdb::LogicalType> gather_types;
	duckdb::TableIndex gather_index;
	//! What referred to the aggregate: its groups, its aggregates, its GROUPING() columns; the output of `merge`
	//! has them in this order
	vector<duckdb::ColumnBinding> old_bindings;
	//! Columns of the worker part's output the shuffle hashes on: the group keys, and with several grouping sets the
	//! grouping id column SplitAggregate appends
	vector<idx_t> shuffle_keys;
	//! What EXPLAIN calls each of shuffle_keys
	vector<string> shuffle_key_names;
	//! What the note of the cut says: per aggregate, the layout of its state
	string detail;
	//! combine_aggr per state and a projection that finalizes them, above `leaf`, which returns gather_types under
	//! gather_index. Valid as long as the Cutter that made it.
	std::function<unique_ptr<duckdb::LogicalOperator>(unique_ptr<duckdb::LogicalOperator> leaf)> merge;
};

//! A scan of a sub-plan that was swapped for the scan a worker runs in its place
struct SwappedScan {
	duckdb::reference<unique_ptr<duckdb::LogicalOperator>> slot;
	unique_ptr<duckdb::LogicalOperator> original;
};
//! Puts the scans back where they were
void RestoreScans(vector<SwappedScan> &swapped);

//! skein_exchange_elimination
enum class ExchangeElimination : uint8_t {
	//! Every operator that needs its input spread by some keys gets it through an exchange of its own
	OFF,
	//! Cuts as OFF, and notes exchange-elidable for each exchange ON would not have
	REPORT,
	//! No exchange where the rows are spread as needed already; the keys an operator spreads by are chosen among
	//! those the operator above needs (Partitioning, Cutter::Deliver)
	ON,
};

//! A position of the keys the rows of a stage were hashed on: what holds its value in the output of an operator
struct PartitionKey {
	//! Columns of the output, each of which holds the value
	vector<duckdb::ColumnBinding> columns;
	//! Of a join whose sides were hashed on a pair of its keys at this position: those keys (columns of the join's
	//! output, or of what it read). Whatever the type of the join, COALESCE(left, right) holds the value: a row that
	//! matched has both equal, a row of one side alone has the other NULL.
	bool has_pair = false;
	duckdb::ColumnBinding left;
	duckdb::ColumnBinding right;
};

//! How the rows an operator returns are spread over the tasks of the stage it runs in
struct Partitioning {
	enum class Kind : uint8_t {
		//! Anywhere: split by what was scanned, or by keys no column holds
		ANY,
		//! Rows whose keys are equal are on one task: hashed on `keys` in their order
		HASH,
		//! On the one task of a SINGLE stage
		SINGLE,
	};
	Kind kind = Kind::ANY;
	vector<PartitionKey> keys;

	bool IsHash() const {
		return kind == Kind::HASH && !keys.empty();
	}
	static Partitioning Single() {
		Partitioning result;
		result.kind = Kind::SINGLE;
		return result;
	}
	//! HASH on `columns`, a key position each
	static Partitioning Hash(const vector<duckdb::ColumnBinding> &columns);
	//! Each key position as the position in `columns` of a column that holds it, all different; empty when one
	//! position has none (or this is no HASH)
	vector<idx_t> PositionsIn(const vector<duckdb::ColumnBinding> &columns) const;
	//! Whether rows with equal values in `columns` are on one task: HASH, and each key position held by one of them
	bool Within(const vector<duckdb::ColumnBinding> &columns) const;
	//! Keeps of each key position the columns of `output`; ANY when a position is left without any (and no pair)
	Partitioning Restrict(const vector<duckdb::ColumnBinding> &output) const;
	string ToString() const;
};

//! What `required`, columns of `projection`, are among the columns of its child; a computed one is left out
vector<duckdb::ColumnBinding> MapDownProjection(duckdb::LogicalProjection &projection,
                                                const vector<duckdb::ColumnBinding> &required);
//! What the partitioning of the child of `projection` is of the projection's output: a key position is held by the
//! columns that are a column holding it, or COALESCE of its pair
Partitioning MapUpProjection(duckdb::LogicalProjection &projection, const Partitioning &input);

//! How a join is spread when its sides are hashed (Cutter::PlanJoin)
struct JoinPlan {
	//! The equality conditions (positions in conditions) both sides are hashed on, in that order
	vector<idx_t> conditions;
	//! Per side: its rows are spread by them already, it stays with the join
	bool kept[2] = {false, false};
};

//! How an aggregate with group keys is spread (Cutter::PlanAggregate)
struct AggregatePlan {
	//! Its input is spread by some of its group keys already: it runs as a whole where its input does
	bool one_phase = false;
	//! Otherwise: the group keys (positions in groups) its states are hashed on, in that order
	vector<idx_t> keys;
	//! What it asks of its input (columns of its input), in order
	vector<duckdb::ColumnBinding> child_required;
};

//! How a window with partition keys is spread (Cutter::PlanWindow)
struct WindowPlan {
	//! Its input is spread by some of its partition keys already
	bool kept = false;
	//! Otherwise: the partition keys (columns of its input) it is hashed on, in that order; what it asks of its input
	vector<duckdb::ColumnBinding> keys;
};

//! How a set operation is spread (Cutter::PlanSetOp)
struct SetOpPlan {
	//! The columns (positions) every input is hashed on, in that order
	vector<idx_t> columns;
	//! Per input: its rows are spread by them already, it stays with the set operation
	vector<bool> kept;
};

//! The way from the top of a sub-plan down to the first join whose sides the workers exchange
struct StagePath {
	//! The operators on the way, top first; the last is that join
	vector<duckdb::reference<unique_ptr<duckdb::LogicalOperator>>> slots;
};

//! The columns of a stage's output its rows are hashed on, and what each is as the statement has it (EXPLAIN only)
struct HashKeys {
	vector<idx_t> columns;
	vector<string> names;
};

//! A sub-plan on its way to become the stages of a distributed scan (Cutter::ShipStages)
struct StageBuild {
	explicit StageBuild(DistributedScan &scan_p) : scan(scan_p) {
	}

	//! Gets the stages below the one that is being worked on, each when it is complete
	DistributedScan &scan;
	//! The scans that were swapped, and what else was done to the sub-plan, as what takes it back: last first
	vector<SwappedScan> swapped;
	vector<std::function<void()>> undo;
	//! What was taken out of the sub-plan: the plans of the stages, and the operators others stand in for
	vector<unique_ptr<unique_ptr<duckdb::LogicalOperator>>> taken;
	//! What skein_last_cuts() says of each join and each window whose input is shuffled, and of each stage that runs
	//! on one worker, the lowest first
	vector<CutNote> shuffles;
	//! skein_exchange_elimination = 'report': the stages whose exchange ON would not have, and what reads it; noted
	//! with the scan's id once it is known
	vector<std::pair<idx_t, string>> elidable;
	//! The CTEs whose bodies are stages of `scan`, and the last stage of each (Cutter::PlaceCte)
	duckdb::unordered_map<idx_t, idx_t> cte_roots;

	//! Keeps `op` where no later change moves it
	unique_ptr<duckdb::LogicalOperator> &Keep(unique_ptr<duckdb::LogicalOperator> op);
	//! Makes what is below `root` refer to `to` where it referred to `from`
	void Rebind(unique_ptr<duckdb::LogicalOperator> &root, const vector<duckdb::ColumnBinding> &from,
	            const vector<duckdb::ColumnBinding> &to);
	//! Puts the sub-plan back as it was
	void TakeBack();
};

//! Whether `op` is a join whose rows the workers can spread by its keys, whatever its sides: its type, and an
//! equality between its sides of values of one type. Otherwise `why` says what prevents it.
bool JoinHasShuffleKeys(const duckdb::LogicalOperator &op, string &why);
//! The sides of a join of `type` the workers may share while each gets all of the other: those whose rows the join
//! returns only matched or by themselves. False when there is none.
bool JoinSharedSides(duckdb::JoinType type, bool allowed[2]);

//! Whether the sub-plan refers to a prepared statement parameter: its value lives in the statement, not in the plan
bool HasStatementParameter(duckdb::LogicalOperator &op);

//! What a row of these types takes once decoded: the size of each fixed-width value, an assumed length for strings
//! and lists
idx_t EstimateRowWidth(const vector<duckdb::LogicalType> &types);

//! create_sort_key of the expressions of `orders` with their modifiers: one value per row, BLOB or BIGINT, whose
//! bytes compare as the rows do. Null when an order has no explicit direction or NULL placement.
unique_ptr<duckdb::Expression> MakeSortKey(duckdb::ClientContext &context,
                                           const vector<duckdb::BoundOrderByNode> &orders);

//! What the workers run of a top-n (limit + offset, no offset) or an ORDER BY (all columns of its child) when each
//! returns its rows in order, without a child; null for a top-n without a limit. `limit` / `offset`: what the merge
//! of their rows applies, 0 for an ORDER BY.
unique_ptr<duckdb::LogicalOperator> OrderedWorkerPart(duckdb::LogicalOperator &op, idx_t &limit, idx_t &offset);
//! "<orders>[; limit L[, offset O]]": what the note of an ordered gather says
string OrderedGatherDetail(const vector<duckdb::BoundOrderByNode> &orders, idx_t limit, idx_t offset);
//! MakeSortKey, null instead of an error
unique_ptr<duckdb::Expression> TryMakeSortKey(duckdb::ClientContext &context,
                                              const vector<duckdb::BoundOrderByNode> &orders);

//! What StageGraphGate tries a copy of the plan for: which joins that filter a distributed scan while the statement
//! runs still do so once the plan is cut with skein_stage_graph
struct FilterTrial {
	//! The runtime filters of the distributed scans of the plan
	duckdb::unordered_set<const duckdb::DynamicTableFilterSet *> scan_filters;
	//! The joins of the copy it is about, by their filter pushdown, and the position of each in what the gate notes
	duckdb::unordered_map<const duckdb::JoinFilterPushdownInfo *, idx_t> joins;
	//! Of those, by position, the ones whose filters reach every distributed scan of `scan_filters` they filter:
	//! the scan is in the plan of the join's own stage, as its scan or one each of its tasks reads in full, whose
	//! joins the workers link to its scans (StageGraph::join_filters), or its stage waits for the filter
	//! (PlanStage::start_after)
	duckdb::unordered_set<idx_t> kept;
	//! Of those, by position, the ones of which a join does not keep its filters: one that took the place of
	//! another may keep them where that does not
	duckdb::unordered_set<idx_t> lost;
	//! Of `joins`, those the cutter put in place of one (BroadcastIntoUnion). Once cut for real they have no filter
	//! pushdown, which the workers make for the scans of their stage: no stage waits for them
	duckdb::unordered_set<const duckdb::JoinFilterPushdownInfo *> copies;

	//! Whether the joins at `position` keep their filters
	bool Kept(idx_t position) const {
		return kept.count(position) && !lost.count(position);
	}
};

struct Cutter {
	explicit Cutter(duckdb::OptimizerExtensionInput &input);

	duckdb::OptimizerExtensionInput &input;
	duckdb::ClientContext &context;
	//! Redirects what the plan above a cut refers to; applied once, after the walk
	duckdb::ColumnBindingReplacer replacer;
	idx_t cuts = 0;
	//! What was cut where, and why an operator was not split
	vector<CutNote> notes;
	//! skein_allow_approx
	bool allow_approx = false;
	//! skein_shuffle_aggregate = on: the workers also finish the groups of an aggregate they run
	bool shuffle_aggregate = false;
	//! skein_broadcast_max_bytes; 0: no worker reads a side of a join in full
	idx_t broadcast_max_bytes = 0;
	//! skein_broadcast_exchange: a side every worker needs in full is read in full by each of them, read once in a
	//! stage of its own whose rows go to every task of the stage that joins (BROADCAST), or the join is shuffled,
	//! whichever ChooseBroadcast expects to take the least time
	bool broadcast_exchange = false;
	//! How many times their files the rows of a broadcast side are taken to be once decoded, measured on the TPC-H and
	//! TPC-DS tables (median): what a side sent through a BROADCAST exchange may take (EstimateBroadcastBytes)
	static constexpr idx_t BROADCAST_DECODE_FACTOR = 4;
	//! skein_test_broadcast_choice = 'exchange': ChooseBroadcast sends every side it may through an exchange and
	//! never prefers a shuffle, whatever the expected time
	bool force_exchange = false;
	//! The workers a scan is expected to run on (ConfiguredWorkerCount), at least 1
	idx_t worker_count = 1;
	//! What ChooseBroadcast charges, per byte, for the work on the critical path of a worker, in bytes of the same
	//! work as reading the files of a side. Chosen so that the plans of TPC-H at scale factor 10 on three nodes are
	//! the faster of the measured ones (test/bench/results/stage2_effect.tsv):
	//! reading the files of a side
	static constexpr double COST_READ = 1.0;
	//! a decoded row crossing an exchange: encoding, compression, the network, decoding at the reader
	static constexpr double COST_WIRE = 2.0;
	//! a row of the side the hash join builds on (its right child), or of the side it probes with
	static constexpr double COST_BUILD = 2.0;
	static constexpr double COST_PROBE = 0.25;
	//! An exchange between stages, whatever it carries: a stage of its own to start, and the round trip after which
	//! its reader has all of it
	static constexpr double COST_EXCHANGE = 8.0 * 1024 * 1024;
	//! How many times less a shuffle has to be expected to take before it is chosen over broadcasting a side: it
	//! moves the rows of the other side too, whose number only the optimizer's estimate of its filters tells, and
	//! that is often far off (TPC-H Q3 and Q18)
	static constexpr double SHUFFLE_GAIN = 1.5;
	//! The size estimate is the decoded size already: a task that reads a broadcast side fails the statement only when
	//! it receives this many times skein_broadcast_max_bytes
	static constexpr idx_t BROADCAST_RUNTIME_FACTOR = 4;
	//! What a task that reads a broadcast side may receive: BROADCAST_RUNTIME_FACTOR times `max_bytes`, saturated
	static idx_t BroadcastRuntimeLimit(idx_t max_bytes) {
		return max_bytes > duckdb::NumericLimits<idx_t>::Maximum() / BROADCAST_RUNTIME_FACTOR
		           ? duckdb::NumericLimits<idx_t>::Maximum()
		           : BROADCAST_RUNTIME_FACTOR * max_bytes;
	}
	//! skein_shuffle_join: a join with no side every worker can read in full runs on the workers, each joining the
	//! rows whose keys hash to it
	bool shuffle_join = false;
	//! Whether ChooseBroadcast may prefer shuffling a join: not for what a COPY writes, whose rows are those of a
	//! scan the workers share (TryCutCopy)
	bool shuffle_alternative = true;
	//! What the files of the scan with this table index add up to after pruning, counted up to a little over
	//! skein_broadcast_max_bytes; invalid when that is not known (ScanFileBytes)
	duckdb::unordered_map<idx_t, duckdb::optional_idx> scan_file_bytes;
	//! skein_ordered_gather: the top-n or ORDER BY whose order is that of the statement's result is finished by the
	//! workers, each returning its rows in order, and the gather merges them (CutOrdered, TryExtendOrdered)
	bool ordered_gather = false;
	//! That operator: the one only projections, filters and LIMITs are above; null when there is none
	duckdb::optional_ptr<duckdb::LogicalOperator> order_top;
	//! skein_stage_graph
	bool stage_graph = false;
	//! skein_stage_graph_cte: the body of a materialized CTE becomes stages of the distributed scan of its readers
	//! (TryCutCte)
	bool stage_graph_cte = true;
	//! skein_forward_exchange: a stage that needs no keys reads what the task of its input on its own node wrote
	//! (FORWARD) instead of rows hashed on all their columns
	bool forward_exchange = true;
	//! skein_merge_aggregates: an aggregate or DISTINCT between a gather and a join or set operation the merge
	//! takes in becomes a stage first (StageSide)
	bool merge_aggregates = true;
	//! skein_runtime_filters
	bool runtime_filters = true;
	//! skein_exchange_elimination
	ExchangeElimination exchange_elimination = ExchangeElimination::OFF;
	//! skein_setop_local_distinct: each input of a UNION, INTERSECT or EXCEPT that is exchanged drops its duplicate
	//! rows in its own stage first
	bool setop_local_distinct = false;
	//! The DISTINCTs LocalDistinct put in that PlaceStage has not placed yet: each runs where its input does
	duckdb::unordered_set<const duckdb::LogicalOperator *> local_distincts;
	//! The UNION ALL whose rows the DISTINCT being placed reads (with exchange elimination 'on'): a UNION
	duckdb::optional_ptr<duckdb::LogicalOperator> distinct_union;
	//! skein_rank_prune: a window of one rank(), dense_rank() or row_number() whose rows a filter or a top-n above
	//! keeps up to a rank first computes the same window over the rows of each worker, and keeps those up to it
	bool rank_prune = false;
	//! Per window of one rank(), dense_rank() or row_number(): the highest rank a filter or a top-n above keeps
	duckdb::unordered_map<const duckdb::LogicalWindow *, idx_t> rank_bounds;
	//! The windows PruneRanks put in that PlaceStage has not placed yet: each runs where its input does
	duckdb::unordered_set<const duckdb::LogicalOperator *> rank_prunes;
	//! skein_union_all_pushdown: a LIMIT or a top-n above a UNION ALL is copied into each of its inputs, and an
	//! aggregate with group keys above one exports the states of each input where the input runs
	bool union_all_pushdown = false;
	//! An aggregate TryCutAggregate cuts as a whole, in one phase where its input is (exchange elimination)
	duckdb::optional_ptr<duckdb::LogicalOperator> whole_aggregate;
	//! Set while StageGraphGate tries the cuts on a copy of the plan: AssignRuntimeFilters fills in what it keeps
	duckdb::optional_ptr<FilterTrial> filter_trial;
	//! Whether `plan`, which is to be cut, is cut with stage_graph as it is (true) or as without the setting (false):
	//! with skein_stage_graph_gate, a statement keeps the cuts it has without it when one worker would run it, when
	//! its stages would exchange fewer rows than skein_stage_graph_min_rows by the optimizer's estimate or be more
	//! than skein_stage_graph_max_stages, or when a join that filters a distributed scan while the statement runs
	//! (a runtime filter) would leave the initiator for a stage whose filters do not reach that scan (FilterTrial).
	//! Found by trying the cuts on copies of the plan.
	//! Notes no-stage-graph with the reason, or stage-graph with what the stages come to; nothing when the setting
	//! puts nothing in stages.
	bool StageGraphGate(duckdb::LogicalOperator &plan);

	void Visit(unique_ptr<duckdb::LogicalOperator> &op);
	void Note(string kind, string detail);

	// planner-normalize
	//! Whether workers may evaluate the expressions of `op`, which are prepared for them on the way (constants
	//! for what only this query knows). `below_aggregate`: the workers aggregate what `op` produces. Otherwise
	//! `why` says what keeps it here.
	bool WorkersCanEvaluate(duckdb::LogicalOperator &op, bool below_aggregate, string &why);
	//! Whether workers may run `op` on top of its child: the child is a tree they run, in stages when a join of it
	//! is shuffled (IsStageTree), and they may evaluate everything in both. Notes the reason under `note_kind` when
	//! it is the expressions that prevent it.
	bool WorkersCanRun(duckdb::LogicalOperator &op, bool below_aggregate, const string &note_kind,
	                   const string &note_prefix);
	// broadcast joins
	//! The scan whose splits the workers share when they run `op`: `op` is a tree of filters, projections and
	//! joins with that scan as one leaf, in which the other side of every join is small enough for each worker to
	//! compute in full (ChooseBroadcast), and no join returns a row of that side by itself. With skein_stage_graph a
	//! cross product is such a join too, whose side with fewer rows is the one every worker computes. Null when `op`
	//! is no such tree; a scan chain is one.
	duckdb::optional_ptr<duckdb::LogicalGet> ShardScan(duckdb::LogicalOperator &op);
	//! The child of `join` that holds the shared scan when the workers can run the join; invalid otherwise
	duckdb::optional_idx ShardSide(duckdb::LogicalOperator &join);
	//! Why ShardScan finds no scan below `op` when that is because of a join over distributed scans (through
	//! filters and projections): its type, or the side that is too large to be read in full by every worker. Empty
	//! when `op` is no such join. What a `no-join` note says.
	string JoinObstacle(duckdb::LogicalOperator &op);
	//! How a side of a join every worker needs in full gets there
	enum class BroadcastMode : uint8_t {
		//! It does not: the join cannot be run by sharing the scan of the other side, or is shuffled instead
		NONE,
		//! Each worker reads it itself (CanReadInFull)
		READ_IN_FULL,
		//! It is a stage of its own whose rows go to every worker (CanBroadcastThroughExchange)
		EXCHANGE,
	};
	//! How side `side` of `join` reaches the workers when they share the scan of the other side. Without
	//! skein_broadcast_exchange: READ_IN_FULL when CanReadInFull, else NONE. With it, of reading it in full,
	//! broadcasting it and shuffling the join (when CanShuffleJoin), what is expected to take the least time on a
	//! worker; NONE when that is the shuffle. `why`, if given, is set when the result is NONE.
	BroadcastMode ChooseBroadcast(duckdb::LogicalOperator &join, idx_t side, string *why = nullptr);
	//! Whether ShardScan(op) finds its scan through a join whose other side ChooseBroadcast sends through an
	//! exchange
	bool BroadcastsThroughExchange(duckdb::LogicalOperator &op);
	//! The decoded bytes of the rows `op` returns by the optimizer's estimate of them; invalid without one
	duckdb::optional_idx EstimateRowBytes(duckdb::LogicalOperator &op);
	//! The pruned file bytes of the scans in `op`; invalid when one of them is not known
	duckdb::optional_idx TreeFileBytes(duckdb::LogicalOperator &op);
	//! Whether every worker can read `op` in full itself: a scan chain whose files, after pruning with its filters,
	//! are within skein_broadcast_max_bytes, or filters, projections and joins of such (and cross products, with
	//! skein_stage_graph)
	bool CanReadInFull(duckdb::LogicalOperator &op);
	bool CanBroadcastScan(duckdb::LogicalGet &get);
	//! The pruned file bytes of a scan of the cluster (scan_file_bytes)
	duckdb::optional_idx ScanFileBytes(duckdb::LogicalGet &get);
	//! The decoded size of the rows of `side`, were it broadcast: with only scans, filters, projections and
	//! aggregates in it, its files times BROADCAST_DECODE_FACTOR; with a join, its estimated rows times
	//! EstimateRowWidth. Invalid when it cannot be estimated, and `why` says why.
	duckdb::optional_idx EstimateBroadcastBytes(duckdb::LogicalOperator &side, string &why);
	//! Whether `side`, a side of a join every worker needs in full, may become a stage whose rows are broadcast
	//! (skein_broadcast_exchange): FitsBroadcastExchange
	bool CanBroadcastThroughExchange(duckdb::LogicalOperator &side);
	//! Whether `side` can be a stage whose rows are broadcast, whatever skein_broadcast_exchange says: a tree
	//! ShardScan accepts, or with an aggregate in it a side the workers run in stages (IsStageSide), of which
	//! EstimateBroadcastBytes is within skein_broadcast_max_bytes
	bool FitsBroadcastExchange(duckdb::LogicalOperator &side);
	//! WorkersCanEvaluate for every operator of the tree. `shared`: on the side of the shared scan.
	bool WorkersCanEvaluateTree(duckdb::LogicalOperator &op, bool below_aggregate, bool shared, string &why);

	//! Cuts a scan chain at the highest operator workers can run: below what has to be evaluated here, and
	//! below what cannot be serialized.
	void CutChain(unique_ptr<duckdb::LogicalOperator> &op);

	// shuffled joins
	//! Whether the workers can run `join` on the rows of its sides that hash to them: its type, an equality to
	//! spread the rows by, and each side something they run and can evaluate (IsStageSide). Otherwise `why` says
	//! what prevents it. Says nothing about whether a side could be read in full instead.
	bool CanShuffleJoin(duckdb::LogicalOperator &join, string &why);
	//! Whether the workers can run `op` in stages: a tree ShardScan accepts, or filters, projections and joins of
	//! which each either has a side every worker reads in full or is shuffled (CanShuffleJoin, with
	//! skein_shuffle_join), or with skein_stage_graph runs on one worker (CanSingleJoin)
	bool IsStageTree(duckdb::LogicalOperator &op);
	//! Whether `op` can be a side of a join that is shuffled: a tree the workers run in stages, or filters and
	//! projections above an aggregate they finish (CanStageAggregate), with skein_stage_graph also above a window
	//! (CanStageWindow) or an aggregate without group keys (CanStageSingleAggregate). Otherwise `why` says what it
	//! is instead.
	bool IsStageSide(duckdb::LogicalOperator &op, string &why);
	//! Whether the workers can finish `aggr`, each the groups whose keys hash to it: group keys, one grouping set
	//! (with skein_stage_graph also several, or GROUPING()), states that can be exported and merged, a child they run
	//! in stages. skein_shuffle_aggregate is not asked.
	bool CanStageAggregate(duckdb::LogicalAggregate &aggr, string &why);
	//! Whether one worker can finish `aggr`, an aggregate without group keys (skein_stage_graph): its input is a side
	//! the workers run in stages (IsStageSide). Otherwise `why` says why.
	bool CanStageSingleAggregate(duckdb::LogicalAggregate &aggr, string &why);
	//! As ShardSide, where the side the workers share may be any tree they run in stages
	duckdb::optional_idx StageSide(duckdb::LogicalOperator &join);
	//! Whether `join` (COMPARISON_JOIN, CROSS_PRODUCT) is one the workers can neither shuffle nor broadcast a side of,
	//! and run instead in a SINGLE stage that reads both sides (stage_graph, both sides run in stages). Otherwise
	//! `why` says why not.
	bool CanSingleJoin(duckdb::LogicalOperator &join, string &why);
	//! The way from `top` to the first join that is shuffled, through filters, projections and joins with a side
	//! every worker reads in full; `top` itself may be an aggregate, DISTINCT, top-n or LIMIT. False when `top` is no
	//! such tree: also when no rows need to be exchanged for it.
	bool FindShuffleJoin(unique_ptr<duckdb::LogicalOperator> &top, StagePath &path);
	//! Turns `subtree` into the stages of a distributed scan: each side of a shuffled join in it becomes stages
	//! (PlaceSide), the last stage is the rest of `subtree`. On success `subtree` is taken. Otherwise it is left as
	//! it was and nullptr is returned.
	duckdb::shared_ptr<DistributedScan> ShipStages(unique_ptr<duckdb::LogicalOperator> &subtree, const string &kind);
	//! Makes what is below `slot` in the plan `root` the plan of `stage`: swaps its scans, and puts a
	//! skein_exchange_scan where the stages it reads were, which are complete when it returns. Throws when a stage
	//! cannot be shipped.
	//! `required`: the columns of what is in `slot` the operator above would have its rows spread by, in that
	//! order (exchange elimination). Returns how the rows of `slot` are spread over the tasks of `stage`; always ANY
	//! without skein_exchange_elimination = 'on'.
	Partitioning PlaceStage(unique_ptr<duckdb::LogicalOperator> &root, unique_ptr<duckdb::LogicalOperator> &slot,
	                        PlanStage &stage, StageBuild &build,
	                        const vector<duckdb::ColumnBinding> &required = vector<duckdb::ColumnBinding>());
	//! Makes a side of `join`, which is in the plan `root`, a stage whose rows go where the keys of the join hash to
	//! (below a projection that computes a key that is no column of the side). Returns its exchange, which a
	//! skein_exchange_scan reads in the place of the side, below a projection that drops the computed keys.
	//! `conditions`: the equality conditions it is hashed on, in that order; all of them when null. `required`: what
	//! the side is asked for inside its stage.
	idx_t PlaceSide(unique_ptr<duckdb::LogicalOperator> &root, duckdb::LogicalComparisonJoin &join, idx_t side,
	                StageBuild &build, const vector<idx_t> *conditions = nullptr,
	                const vector<duckdb::ColumnBinding> &required = vector<duckdb::ColumnBinding>());
	//! `slot`: an aggregate in the plan `root` of `stage` (CanStageAggregate). The part of it that exports states
	//! becomes a stage whose rows go where the group keys hash to; what merges and finalizes them takes its place.
	Partitioning PlaceAggregate(unique_ptr<duckdb::LogicalOperator> &root, unique_ptr<duckdb::LogicalOperator> &slot,
	                            PlanStage &stage, StageBuild &build,
	                            const vector<duckdb::ColumnBinding> &required = vector<duckdb::ColumnBinding>());
	//! `slot`: an aggregate without group keys in the plan `root` of `stage` (CanStageSingleAggregate), which becomes
	//! a SINGLE stage. The part of the aggregate that exports states runs where its input does, and `stage` merges
	//! them in its place; when its states cannot be merged, its input becomes a stage that sends `stage` all its rows.
	void PlaceSingleAggregate(unique_ptr<duckdb::LogicalOperator> &root, unique_ptr<duckdb::LogicalOperator> &slot,
	                          PlanStage &stage, StageBuild &build);
	//! `slot`: such a join (CanSingleJoin) in the plan `root` of `stage`, which becomes a SINGLE stage. Each side
	//! becomes stages whose rows all go to `stage`, which runs the join.
	void PlaceSingleJoin(unique_ptr<duckdb::LogicalOperator> &root, unique_ptr<duckdb::LogicalOperator> &slot,
	                     PlanStage &stage, StageBuild &build);
	//! skein_union_all_pushdown: the UNION ALL that filters and projections down from `aggr` end in, when the part of
	//! `aggr` that exports the states goes on top of each of its inputs (PlaceAggregateIntoUnion); null otherwise,
	//! with `why` set when it is the aggregate that keeps it above. Changes nothing.
	duckdb::optional_ptr<unique_ptr<duckdb::LogicalOperator>> AggregateUnion(duckdb::LogicalAggregate &aggr,
	                                                                         string &why);
	//! The part of `split` that exports the states, put on top of every input of `union_all` (AggregateUnion of
	//! `aggr`) with a copy of the filters and projections between them; each input is hashed on the groups into
	//! `stage`, which merges what they send. `union_all` becomes the UNION ALL of what reads them, which returns
	//! split.gather_types under split.gather_index. Notes union-all-pushdown.
	void PlaceAggregateIntoUnion(unique_ptr<duckdb::LogicalOperator> &union_all, duckdb::LogicalAggregate &aggr,
	                             AggregateSplit &split, PlanStage &stage, StageBuild &build);
	//! Makes child `child_index` of `parent`, which is in the plan `root`, a stage whose rows go where `keys` hash to
	//! (none when the stage that reads it is single), and puts a skein_exchange_scan that reads it in its place,
	//! with the states of an aggregate restored. Returns the exchange.
	idx_t PlaceInput(unique_ptr<duckdb::LogicalOperator> &root, duckdb::LogicalOperator &parent, idx_t child_index,
	                 HashKeys keys, StageBuild &build,
	                 const vector<duckdb::ColumnBinding> &required = vector<duckdb::ColumnBinding>());
	//! Whether the workers can finish `aggr`, which already exports its states, each the groups whose keys hash to it:
	//! its states can be merged and restored from their layouts. Otherwise `why` says why.
	bool CanStageExportedAggregate(duckdb::LogicalAggregate &aggr, string &why);
	//! `slot`: an aggregate that already exports its states (CanStageExportedAggregate). It becomes, as it is, a stage
	//! whose rows go where the group keys hash to, and its exchange is returned; what merges the states, and returns
	//! them as states under the aggregate's own table indexes, takes its place.
	idx_t PlaceExportedAggregate(unique_ptr<duckdb::LogicalOperator> &slot, StageBuild &build,
	                             const vector<duckdb::ColumnBinding> &required = vector<duckdb::ColumnBinding>());
	//! A projection that returns `types` from a leaf `leaf_index` that returns StateLayouts(types), and maybe more
	//! columns behind them: each state restored from its layout. Null when no column is a state, unless `always`.
	//! Throws when a state cannot be restored.
	unique_ptr<duckdb::LogicalProjection> StateRestorer(const vector<duckdb::LogicalType> &types,
	                                                    duckdb::TableIndex leaf_index, bool always);
	//! Makes side `side` of `join`, which is in the plan `root` and which BroadcastsThroughExchange accepts, a stage
	//! whose rows go to every task of the stage that reads it. Returns its exchange, which a skein_exchange_scan reads
	//! in the place of the side.
	idx_t PlaceBroadcastSide(unique_ptr<duckdb::LogicalOperator> &root, duckdb::LogicalOperator &join, idx_t side,
	                         StageBuild &build);
	//! The partition keys every window expression of `window` has: columns of its child. Empty when they share none
	//! or one expression has no PARTITION BY.
	vector<duckdb::ColumnBinding> WindowKeys(duckdb::LogicalWindow &window);
	//! Whether the workers can run `window` in a stage of its own (stage_graph, a child they run in stages,
	//! expressions they evaluate); `why` otherwise
	bool CanStageWindow(duckdb::LogicalWindow &window, string &why);
	//! `slot`: a window in the plan `root` of `stage` (CanStageWindow). Its child becomes stages whose rows go where
	//! WindowKeys hash to; the window stays in `stage`, reading them through a skein_exchange_scan. Without such keys
	//! `stage` becomes single and gets all the rows.
	Partitioning PlaceWindow(unique_ptr<duckdb::LogicalOperator> &root, unique_ptr<duckdb::LogicalOperator> &slot,
	                         PlanStage &stage, StageBuild &build,
	                         const vector<duckdb::ColumnBinding> &required = vector<duckdb::ColumnBinding>());
	//! What the note of a window without WindowKeys says: why it runs on one worker
	string SingleWindowReason(duckdb::LogicalWindow &window);
	//! A window at the top of a fragment: CutStages with kind "window" ("single" without WindowKeys), or notes
	//! no-stage-graph. False: nothing was changed.
	bool TryCutWindow(unique_ptr<duckdb::LogicalOperator> &op);
	//! With rank_prune, before the cuts: fills rank_bounds from the filters (a rank `<=`, `<` a positive constant, or
	//! `=` 1) and the top-ns (ordered by the rank first, ascending) above a window through projections of columns
	void FindRankBounds(duckdb::LogicalOperator &plan);
	//! Puts a copy of the window and a filter by `bound` below it, in what becomes the input stage. A row keeps its
	//! place among fewer rows or moves up, so every row whose rank is at most `bound` is kept. Notes rank-pruned.
	void PruneRanks(duckdb::LogicalWindow &window, idx_t bound, StageBuild &build);
	//! Whether the workers can run set operation `op` (UNION, INTERSECT, EXCEPT, with or without ALL) in a stage
	//! that reads each child hashed on all its columns (stage_graph, children of one type they run in stages, no
	//! collated strings); `why` otherwise
	bool CanStageSetOp(duckdb::LogicalOperator &op, string &why);
	//! `slot`: a set operation in the plan `root` of `stage` (CanStageSetOp). Each child becomes stages whose rows go
	//! where all their columns hash to; the set operation stays in `stage`, reading them.
	Partitioning PlaceSetOp(unique_ptr<duckdb::LogicalOperator> &root, unique_ptr<duckdb::LogicalOperator> &slot,
	                        PlanStage &stage, StageBuild &build,
	                        const vector<duckdb::ColumnBinding> &required = vector<duckdb::ColumnBinding>());
	//! `slot`: a UNION ALL whose reader hashes its rows on `keys` (columns of the UNION ALL). Each child becomes
	//! stages hashed on the same keys, all read by `stage`, where the UNION ALL stays
	//! `required`: what ON would ask of the UNION ALL (columns of it); only for what REPORT notes.
	//! `distinct_consumer`: what reads it keeps one of equal rows (LocalDistinct applies to each input)
	void PlaceUnionAll(unique_ptr<duckdb::LogicalOperator> &root, unique_ptr<duckdb::LogicalOperator> &slot,
	                   const vector<idx_t> &keys, PlanStage &stage, StageBuild &build,
	                   const vector<duckdb::ColumnBinding> &required = vector<duckdb::ColumnBinding>(),
	                   bool distinct_consumer = false);
	//! Wraps parent.children[child_index] in a DISTINCT of all its columns, which PlaceStage puts in the stage of
	//! the child, and notes setop-local-distinct; undone with the build
	void LocalDistinct(duckdb::LogicalOperator &parent, idx_t child_index, StageBuild &build);
	//! With stage_graph: the UNION ALL that filters and projections down from `op` end in, when each of `columns`
	//! (columns of `op`) is a column of it there, which `keys` then lists in their order; null otherwise
	duckdb::optional_ptr<unique_ptr<duckdb::LogicalOperator>> FindUnionAll(unique_ptr<duckdb::LogicalOperator> &op,
	                                                                       const vector<duckdb::ColumnBinding> &columns,
	                                                                       vector<idx_t> &keys);
	//! A set operation at the top of a fragment: CutStages with kind "setop", or notes no-stage-graph. A UNION ALL is
	//! left alone. False: nothing was changed.
	bool TryCutSetOp(unique_ptr<duckdb::LogicalOperator> &op);
	//! Whether the workers can run `distinct` (no DISTINCT ON), whose input is a set operation they run (CanStageSetOp)
	//! through filters and projections, in the stage that reads it: the input of a UNION ALL hashed on the targets, or
	//! another set operation all of whose columns are targets. Otherwise `why` says why.
	bool CanStageDistinct(duckdb::LogicalOperator &distinct, string &why);
	//! `slot`: such a DISTINCT in the plan `root` of `stage`, where it stays with the set operation below it
	Partitioning PlaceDistinct(unique_ptr<duckdb::LogicalOperator> &root, unique_ptr<duckdb::LogicalOperator> &slot,
	                           PlanStage &stage, StageBuild &build,
	                           const vector<duckdb::ColumnBinding> &required = vector<duckdb::ColumnBinding>());
	//! With stage_graph: an aggregate with group keys over a UNION ALL (CanStageAggregate), or a DISTINCT over a set
	//! operation (CanStageDistinct), cut with kind "setop": the inputs of the set operation send their rows where the
	//! columns it needs hash to. False: nothing was changed.
	bool TryCutOverSetOp(unique_ptr<duckdb::LogicalOperator> &op);
	//! Replaces `op` by a gather of what ShipStages makes of it
	bool CutStages(unique_ptr<duckdb::LogicalOperator> &op, const string &kind);

	// exchange elimination (partitioning.cpp)
	//! How PlaceStage with skein_exchange_elimination = 'on' would spread the rows `op` returns over the tasks of
	//! the stage it is put in, asked for `required` (columns of `op`, in order). Changes nothing.
	Partitioning Deliver(duckdb::LogicalOperator &op, const vector<duckdb::ColumnBinding> &required);
	Partitioning DeliverUncached(duckdb::LogicalOperator &op, const vector<duckdb::ColumnBinding> &required);
	//! What Deliver found for an operator and what it was asked, while the plan does not change: from the outermost
	//! call of Deliver on
	duckdb::unordered_map<string, Partitioning> deliver_cache;
	idx_t deliver_depth = 0;
	//! The keys `join` is hashed on and the sides that are spread by them already, asked for `required`
	JoinPlan PlanJoin(duckdb::LogicalComparisonJoin &join, const vector<duckdb::ColumnBinding> &required);
	//! Of `side` of `join`: the columns its keys at `conditions` are (a key that is no column is left out)
	vector<duckdb::ColumnBinding> SideKeys(duckdb::LogicalComparisonJoin &join, idx_t side,
	                                       const vector<idx_t> &conditions);
	//! The equality conditions `partitioning`, of side `side` of `join`, is hashed on, a different one per key
	//! position, in that order; empty when a position is none of them
	vector<idx_t> MatchConditions(duckdb::LogicalComparisonJoin &join, idx_t side, const Partitioning &partitioning);
	//! How the rows of `join` are spread when both sides are hashed on `conditions`
	Partitioning JoinOutput(duckdb::LogicalComparisonJoin &join, const vector<idx_t> &conditions);
	//! `aggr` has group keys and one grouping set
	AggregatePlan PlanAggregate(duckdb::LogicalAggregate &aggr, const vector<duckdb::ColumnBinding> &required);
	//! What `input`, the partitioning of the input of `aggr`, makes of its output; ANY when a key position is no
	//! group of it
	Partitioning AggregateOutput(duckdb::LogicalAggregate &aggr, const Partitioning &input);
	//! `window` has WindowKeys
	WindowPlan PlanWindow(duckdb::LogicalWindow &window, const vector<duckdb::ColumnBinding> &required);
	//! `setop` is one the workers run (CanStageSetOp)
	SetOpPlan PlanSetOp(duckdb::LogicalOperator &setop, const vector<duckdb::ColumnBinding> &required);
	//! What PlaceDistinct asks of the input of `distinct`
	vector<duckdb::ColumnBinding> DistinctRequired(duckdb::LogicalOperator &distinct,
	                                               const vector<duckdb::ColumnBinding> &required);
	//! With skein_stage_graph and skein_exchange_elimination = 'on', before the cuts, bottom up: a join one side of
	//! which is a UNION ALL of trees the workers run, and whose other side ChooseBroadcast sends to every worker, is
	//! pushed into each input of the UNION ALL with a copy of that side (union_broadcast.cpp), when it or a join
	//! above it drops the rows that do not match a filtered side. Notes
	//! union-all-broadcast for each.
	void BroadcastIntoUnions(unique_ptr<duckdb::LogicalOperator> &plan);
	//! One such join in `op`: replaced by the UNION ALL of its copies; `rebind` then takes what referred to the join
	//! to the UNION ALL. False: nothing was changed.
	bool BroadcastIntoUnion(unique_ptr<duckdb::LogicalOperator> &op, duckdb::ColumnBindingReplacer &rebind,
	                        string &detail);
	//! The most inputs of a UNION ALL a join is pushed into: each gets the broadcast side once more
	static constexpr idx_t MAX_UNION_BROADCAST_INPUTS = 8;
	//! The joins BroadcastIntoUnions may push (it marks them first)
	duckdb::unordered_set<const duckdb::LogicalOperator *> union_broadcast_joins;
	//! With skein_stage_graph and skein_union_all_pushdown, before the cuts, top down: a LIMIT of constants or a
	//! top-n above a UNION ALL (through projections) gets a copy in each of its inputs that keeps limit + offset
	//! rows, the order of a top-n taken through the projections to the columns of the input; it stays above.
	//! Notes union-all-pushdown for each; no-union-all-pushdown for a LIMIT not of constants, or a volatile order.
	void PushIntoUnions(unique_ptr<duckdb::LogicalOperator> &plan);
	//! That copy for `op`, a LIMIT or a top-n. False: nothing was changed.
	bool PushIntoUnion(duckdb::LogicalOperator &op);
	//! ON: throws when `actual` does not spread rows as `what` needs them (columns); the cut is then not made
	void CheckElided(const Partitioning &actual, const vector<duckdb::ColumnBinding> &needed, const string &what);
	//! REPORT: notes that ON would not have exchange `exchange`, which `what` reads (by the stage that writes it)
	void NoteElidable(StageBuild &build, idx_t exchange, const string &what);
	//! `op`: a filter / projection chain above a join. When rows have to be exchanged for the workers to run it
	//! (a shuffle, or a side that is broadcast once it is finished in stages), cuts at the highest operator they
	//! can run, or notes no-join-shuffle with what keeps the join here, and visits what is left below. False:
	//! nothing was done, the join is none of these.
	bool CutJoinTree(unique_ptr<duckdb::LogicalOperator> &op);

	//! Swaps the scan in `slot` for the scan a worker runs in its place and tells `stage` what it reads: as the
	//! scan its workers share the splits of (`shared`), or as one each of them reads in full
	void PlaceSplitScan(unique_ptr<duckdb::LogicalOperator> &slot, PlanStage &stage, bool shared,
	                    vector<SwappedScan> &swapped);
	//! PlaceSplitScan for every scan of `tree`, which ShardScan accepts, in the plan `root`. A side every worker
	//! reads in full becomes a stage `stage` reads instead when BroadcastsThroughExchange says so.
	//! `runtime_filters`: the shared scan keeps what the joins above it tell it while the statement runs.
	void PlaceStageScans(unique_ptr<duckdb::LogicalOperator> &root, unique_ptr<duckdb::LogicalOperator> &tree,
	                     PlanStage &stage, bool runtime_filters, StageBuild &build);
	//! Says in the notes what every worker reads in full in the stages of `scan`: `broadcast` per scan each of them
	//! reads itself, `broadcast-exchange` per stage whose rows go to every worker
	void NoteBroadcasts(const DistributedScan &scan);
	//! With DistributedScan::join_filters: the runtime filters the joins of the stages of `scan` give the scan of
	//! another stage, from what reaches them through an exchange (DistributedScan::filters), and the stages that
	//! wait for them before they run (PlanStage::start_after, noted stage-start-after). A stage waits only when the
	//! join's side is estimated at no more than skein_runtime_filter_max_build_rows and the stage that writes the
	//! exchange can end while it waits. `last` is the plan of the last stage; `build` holds the plans of the others
	//! and the scans they replaced. Leaves `scan` without filters when they cannot be told. With filter_trial, adds
	//! to it the joins of the stages whose filters still reach their scans.
	void AssignRuntimeFilters(DistributedScan &scan, StageBuild &build, duckdb::LogicalOperator &last);
	//! Of a scan made of others (MergeJoin), which keeps their filters: adds those `join` gives the scan of another
	//! stage, or of its own one through a BROADCAST it reads, as AssignRuntimeFilters does. `join` is in
	//! `join_plan`, the plan of stage `join_stage`; the scans of the other stages are found in their serialized plans.
	void AssignRuntimeFilters(DistributedScan &scan, duckdb::LogicalComparisonJoin &join,
	                          duckdb::LogicalOperator &join_plan, idx_t join_stage);
	//! With DistributedScan::join_filters, of `op`, a join whose other side the workers share and whose side `side`
	//! each of them needs in full: whether that side, were it a stage of its own whose rows are broadcast
	//! (FitsBroadcastExchange), could give a scan of another stage the join's runtime filters to wait for. It is the
	//! build side (1), DuckDB linked the join to a scan and found a filter in the side, a key of such a link is a
	//! column of the side compared for equality, and the side is estimated within
	//! skein_runtime_filter_max_build_rows.
	bool MayBroadcastForFilters(duckdb::LogicalOperator &op, idx_t side, StageBuild &build);
	//! Whether a scan DuckDB linked `join` to is the scan of a stage of `build` already: not of the stage the join
	//! is placed in, which is added last
	bool FiltersStagedScan(duckdb::LogicalComparisonJoin &join, StageBuild &build);
	//! Serializes `plan` as the plan of `stage` and checks that it survives the round trip with its types; throws
	//! when it does not
	void SealStage(duckdb::LogicalOperator &plan, PlanStage &stage);

	//! Turns `subtree` into the only stage of a distributed scan: swaps its iceberg_cluster scan for a
	//! skein_split_scan, serializes it and checks that it survives the round trip. With a shuffled join in it, into
	//! the stages ShipStages makes of it. On success `subtree` is taken. Otherwise it is left as it was and nullptr
	//! is returned.
	duckdb::shared_ptr<DistributedScan> Ship(unique_ptr<duckdb::LogicalOperator> &subtree, const string &kind);
	unique_ptr<duckdb::LogicalGet> MakeGather(duckdb::shared_ptr<DistributedScan> scan,
	                                          vector<duckdb::LogicalType> types, duckdb::TableIndex table_index);
	//! Replaces `op` by a gather that returns the same columns
	bool CutWhole(unique_ptr<duckdb::LogicalOperator> &op, const string &kind, const string &detail);
	//! Puts `worker` between `op` and its child, ships it and leaves a gather as the child of `op`
	bool CutBelow(unique_ptr<duckdb::LogicalOperator> &op, unique_ptr<duckdb::LogicalOperator> worker,
	              const string &kind, const string &detail);

	//! `op`: a top-n or ORDER BY the workers can run (WorkersCanRun). Each of them runs its part (OrderedWorkerPart)
	//! with the sort key of its order as a last column and returns its rows in that order; a gather that merges
	//! them by that key and applies the limit and the offset takes the place of `op`. Notes `ordered-gather` (and
	//! `topn` for a top-n). False: nothing was changed.
	bool CutOrdered(unique_ptr<duckdb::LogicalOperator> &op);
	//! The worker part of `op` (TOP_N: limit + offset, no offset; LIMIT: likewise; DISTINCT: a copy), without a
	//! child; null when workers cannot run a part of it (DISTINCT ON, a LIMIT that is not constant) or `op` is
	//! another operator. `detail`: what the note of the cut says about it.
	unique_ptr<duckdb::LogicalOperator> WorkerPart(duckdb::LogicalOperator &op, string &detail);

	// planner-agg
	bool TryCutAggregate(unique_ptr<duckdb::LogicalOperator> &op);
	//! Splits `aggr`, whose child is left where it is, into the part that exports states and the part that merges
	//! them. Notes no-agg-cut and returns false when an aggregate of it cannot be exported or merged.
	bool SplitAggregate(duckdb::LogicalAggregate &aggr, AggregateSplit &split);
	bool TryCutExportedAggregate(unique_ptr<duckdb::LogicalOperator> &op);

	// planner-shuffle-extend
	//! Runs after Visit and the replacer, never on a trial Cutter; does nothing unless shuffle_aggregate or
	//! stage_graph. Bottom up, for every shuffled aggregate or window, once: moves the filter / projection chain above
	//! its gather and the worker part of the operator on that chain into the final stage, or the chain up to its
	//! highest filter. Notes shuffle-extended, or no-shuffle-extend with the reason; a shape it does not handle is left
	//! alone silently.
	void ExtendShuffles(unique_ptr<duckdb::LogicalOperator> &plan);
	//! `op`: the operator on top of the chain (TOP_N / LIMIT / DISTINCT). False: nothing was changed. Otherwise
	//! a new gather is the child of `op` and all of extend_plan refers to it.
	bool TryExtendShuffle(unique_ptr<duckdb::LogicalOperator> &op);
	//! `op`: an aggregate on top of the chain. The part of it that exports states joins the final stage with the
	//! chain, and `op` becomes what merges the states above a new gather, to which all of extend_plan then refers.
	//! False: nothing was changed.
	bool TryExtendShuffleAggregate(unique_ptr<duckdb::LogicalOperator> &op);
	//! `op`: the ORDER BY of order_top on top of the chain, with ordered_gather. The chain and the ORDER BY with the
	//! sort key of its order join the final stage, and a gather that merges the workers' rows by that key takes the
	//! place of `op`; all of extend_plan then refers to it. Notes `ordered-gather`. False: nothing was changed.
	bool TryExtendOrdered(unique_ptr<duckdb::LogicalOperator> &op);
	//! `top`: a child of an operator, or the plan, where a filter / projection chain that ends in the gather of a
	//! shuffled aggregate begins. Of the links the workers can evaluate, counted from the gather, those up to the
	//! highest filter join the final stage and a new gather takes their place; a chain without such a filter stays.
	//! False: nothing was changed.
	bool TryExtendShuffleChain(unique_ptr<duckdb::LogicalOperator> &top);
	//! Puts `chain` (bottom first) and `top`, copies that still refer to the gather `gather_index`, on top of the
	//! deserialized plan of `stage`, the last stage of a scan, serializes and checks the round trip. Only then
	//! writes serialized_plan / plan_text / plan_summary / output_types; false leaves `stage` untouched and says
	//! `why`.
	bool ExtendStage(PlanStage &stage, duckdb::TableIndex gather_index,
	                 vector<unique_ptr<duckdb::LogicalOperator>> chain, unique_ptr<duckdb::LogicalOperator> top,
	                 string &why);
	//! The plan ExtendShuffles is working on
	duckdb::optional_ptr<duckdb::LogicalOperator> extend_plan;
	//! The scans whose final stage was extended: none is extended twice, whichever gather reads it
	duckdb::unordered_set<const DistributedScan *> extended_scans;

	// planner-merge
	//! After Visit and ExtendShuffles, with skein_stage_graph: an operator left on the initiator whose children are
	//! skein_gathers (through filters and projections) becomes a stage of one DistributedScan that holds both;
	//! bottom-up, as long as it can. A child that is an aggregate or a DISTINCT over a gather becomes one first
	//! (StageAboveGather). Notes merge for each, no-merge with the reason for a join that reads a distributed scan
	//! and stays (merge_refusals).
	void MergeGathers(unique_ptr<duckdb::LogicalOperator> &plan);
	//! A join or cross product whose sides are gathers of `left` and `right`: true when merged, `op` then is the new
	//! gather (below a projection that restores aggregate states, if any). False: nothing was changed, and
	//! no-merge says why.
	bool MergeJoin(unique_ptr<duckdb::LogicalOperator> &op, DistributedScan &left, DistributedScan &right);
	//! A set operation whose inputs are gathers of `inputs` (in its order), or a DISTINCT of such (a DISTINCT of a
	//! UNION ALL is how UNION is planned): true when merged, `op` then is the new gather. A UNION ALL runs in one
	//! stage with the last stages of its inputs; any other reads its inputs hashed on all their columns (of a UNION
	//! ALL, those the DISTINCT keeps one row of). False: nothing was changed, and no-merge says why.
	bool MergeSetOp(unique_ptr<duckdb::LogicalOperator> &op, vector<DistributedScan *> inputs);
	//! `op`, an aggregate of one grouping set or a DISTINCT whose child is a gather through filters and projections,
	//! and `top`, the highest of the filters and projections above it (or `op` itself): what `top` is becomes the
	//! last stage of a distributed scan with those of the gather, which reads their rows hashed on the group keys or
	//! targets (columns of the gather), or all of them in a SINGLE stage without keys; `top` then is the new gather
	//! (below a projection that restores aggregate states, if any). Whatever skein_shuffle_aggregate says: what
	//! reads it is to be merged (MergeGathers). False with `why` when nothing was changed.
	bool StageAboveGather(unique_ptr<duckdb::LogicalOperator> &top, duckdb::LogicalOperator &op, string &why);
	//! What one StageAboveGather changed, enough to put the plan back as it was
	struct Staging {
		//! Where the new gather is, and what was there, with the exchange scan in place of the old gather
		unique_ptr<duckdb::LogicalOperator> *top = nullptr;
		unique_ptr<duckdb::LogicalOperator> stage_plan;
		//! Where in stage_plan the old gather was, and the old gather
		unique_ptr<duckdb::LogicalOperator> *bottom = nullptr;
		unique_ptr<duckdb::LogicalOperator> gather;
		vector<duckdb::ColumnBinding> old_bindings;
		vector<duckdb::ColumnBinding> new_bindings;
		//! The scan of the old gather, and whether it was in extended_scans
		const DistributedScan *scan = nullptr;
		bool extended = false;
		//! The stage plan was merge_plan
		bool root = false;
		//! The position of its merge note in `notes`
		idx_t note = 0;
	};
	//! While set, StageAboveGather records what it changes here, for UndoStagings
	duckdb::optional_ptr<vector<Staging>> stagings;
	//! Puts the plan back as it was before `done` (the last one first), and drops their merge notes
	void UndoStagings(vector<Staging> &done);
	//! After MergeGathers, of the plan that had `before` gathers: notes single-graph when they became one, and
	//! no-single-graph when more than one is left, with the lowest operator that reads two of them and why it stays
	//! here (a no-merge of it, or skein_stage_graph_gate). Nothing when the session has skein_stage_graph off.
	void NoteSingleGraph(duckdb::LogicalOperator &plan, idx_t before);
	//! Why MergeGathers left an operator on the initiator: its first no-merge, by the operator
	duckdb::unordered_map<const duckdb::LogicalOperator *, string> merge_refusals;
	//! Appends the stages and exchanges of `from` to `into`, renumbering inputs, outputs, start_after, filters and
	//! the exchanges the skein_exchange_scans in the serialized plans read; returns the index of from's root in
	//! `into`. Without `with_root`, its root and what it writes are left out (no filter of `from` may refer to them),
	//! and the index is the one it would have had: the stages it reads are renumbered as the others are.
	idx_t AppendStages(DistributedScan &into, const DistributedScan &from, bool with_root = true);
	//! The plan MergeGathers is working on
	duckdb::optional_ptr<duckdb::LogicalOperator> merge_plan;
	//! Last, in every distributed scan of `plan`: a stage whose only output is a FORWARD and the stage that reads it
	//! become one stage, the plan of the first in place of the skein_exchange_scan of the second, when both would
	//! run in as many tasks (FixedTaskCount on the workers of the session); notes forward-merged for each
	void MergeForwardStages(duckdb::LogicalOperator &plan);
	//! Merges the stages that exchange `exchange` of `scan`, a FORWARD, links, as MergeForwardStages does; false
	//! when they do not qualify, and `scan` is unchanged then
	bool MergeForward(DistributedScan &scan, idx_t exchange, idx_t worker_count, idx_t rows_per_task);

	// planner-cte
	//! The materialized CTEs whose references are leaves (MakeCteExchangeScan), by their table index
	duckdb::unordered_map<idx_t, unique_ptr<CteCut>> ctes;
	//! Cuts the body of a materialized CTE into stages and turns its references into leaves the stages above read;
	//! returns false (and leaves `op` alone) unless every reference lands in one DistributedScan. The readers have to
	//! be joins, set operations and aggregates with group keys. It is cut on a copy of the plan by a cutter of its
	//! own; when every reference lands, the copy takes the place of `op` and that cutter's state is taken over
	//! (AdoptTrial). Notes `cte` with the readers, or `no-cte` with why not.
	bool TryCutCte(unique_ptr<duckdb::LogicalOperator> &op);
	//! What TryCutCte does on the copy: `op` becomes the plan that read the CTE, visited. Returns why the
	//! references did not all land in one distributed scan, empty when they did.
	string CutCte(unique_ptr<duckdb::LogicalOperator> &op);
	//! Takes over what `trial` did to a copy of a part of the plan (`copies`: by its operators, theirs), which takes
	//! the place of that part: its CTEs, binding replacements, cuts, notes and extended scans, and the operators
	//! this cutter knows by address that the copy has
	void AdoptTrial(Cutter &trial,
	                const duckdb::unordered_map<const duckdb::LogicalOperator *, duckdb::LogicalOperator *> &copies);
	//! The stage of `build` that is the last of the body of `cut`, which is put in stages of `build` when it is not
	//! yet. Throws when another distributed scan holds the body.
	idx_t PlaceCte(CteCut &cut, StageBuild &build);
	//! Swaps `leaf`, which is in the plan `root`, for what reads an exchange the last stage of its CTE writes, of
	//! `kind`, hashed on `keys` (columns of the CTE) for HASH; returns the exchange
	idx_t PlaceCteRead(unique_ptr<duckdb::LogicalOperator> &root, unique_ptr<duckdb::LogicalOperator> &leaf,
	                   StageBuild &build, HashKeys keys, ExchangeKind kind = ExchangeKind::HASH);
	//! `child`, a filter / projection chain above a CTE leaf, in the plan `root`: when the columns at `columns` of
	//! `child` are columns of the CTE, as they are, the leaf reads the CTE hashed on them (none: GATHER) and the
	//! chain stays where it is; the exchange is returned. Invalid, and nothing changed, otherwise.
	duckdb::optional_idx PlaceCteInput(unique_ptr<duckdb::LogicalOperator> &root,
	                                   unique_ptr<duckdb::LogicalOperator> &child, const vector<idx_t> &columns,
	                                   StageBuild &build);
	//! The columns of the CTE an aggregate with group keys and one grouping set reads, through filters and
	//! projections, that are some of its groups: what it is hashed on when it runs as a whole in the stage that reads
	//! the CTE. Empty when it reads no CTE that way. `groups`, if given, gets the group each of them is.
	vector<idx_t> CteGroupColumns(duckdb::LogicalAggregate &aggr, vector<idx_t> *groups = nullptr);

	// planner-copy
	//! COPY ... TO a directory over a scan chain: the workers run the COPY and write files of their own, a
	//! gather and what adds up their results take its place. Notes `copy`, or `no-copy` with the reason.
	bool TryCutCopy(unique_ptr<duckdb::LogicalOperator> &op);
};

//! planner-copy, on a worker: gives the files the COPY of `plan` writes names no other worker gives, with the name
//! of the node in them
void NameWorkerFiles(duckdb::LogicalOperator &plan, const string &node_id);

} // namespace skein
