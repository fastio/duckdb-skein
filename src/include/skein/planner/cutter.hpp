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
#include "duckdb/planner/operator/logical_get.hpp"

#include "skein/contracts/plan.hpp"
#include "skein/exec/coordinator.hpp"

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

//! Whether every aggregate of `aggr` already exports its state: what the optimizer lowers GROUPING SETS / ROLLUP /
//! CUBE into
bool ExportsEveryState(const duckdb::LogicalAggregate &aggr);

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

//! The way from the top of a sub-plan down to the first join whose sides the workers exchange
struct StagePath {
	//! The operators on the way, top first; the last is that join
	vector<duckdb::reference<unique_ptr<duckdb::LogicalOperator>>> slots;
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
	//! What skein_last_cuts() says of each join that is shuffled, the lowest first
	vector<string> shuffles;

	//! Keeps `op` where no later change moves it
	unique_ptr<duckdb::LogicalOperator> &Keep(unique_ptr<duckdb::LogicalOperator> op);
	//! Makes what is below `root` refer to `to` where it referred to `from`
	void Rebind(unique_ptr<duckdb::LogicalOperator> &root, const vector<duckdb::ColumnBinding> &from,
	            const vector<duckdb::ColumnBinding> &to);
	//! Puts the sub-plan back as it was
	void TakeBack();
};

//! Whether the sub-plan refers to a prepared statement parameter: its value lives in the statement, not in the plan
bool HasStatementParameter(duckdb::LogicalOperator &op);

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
	//! skein_shuffle_join: a join with no side every worker can read in full runs on the workers, each joining the
	//! rows whose keys hash to it
	bool shuffle_join = false;
	//! Whether the scan with this table index is small enough to broadcast (CanBroadcast)
	duckdb::unordered_map<idx_t, bool> broadcastable;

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
	//! compute in full (CanBroadcast), and no join returns a row of that side by itself. Null when `op` is no
	//! such tree; a scan chain is one.
	duckdb::optional_ptr<duckdb::LogicalGet> ShardScan(duckdb::LogicalOperator &op);
	//! The child of `join` that holds the shared scan when the workers can run the join; invalid otherwise
	duckdb::optional_idx ShardSide(duckdb::LogicalOperator &join);
	//! Why ShardScan finds no scan below `op` when that is because of a join over distributed scans (through
	//! filters and projections): its type, or the side that is too large to be read in full by every worker. Empty
	//! when `op` is no such join. What a `no-join` note says.
	string JoinObstacle(duckdb::LogicalOperator &op);
	//! Whether every worker can compute `op` in full: a scan chain whose files, after pruning with its filters,
	//! are within skein_broadcast_max_bytes, or filters, projections and joins of such
	bool CanBroadcast(duckdb::LogicalOperator &op);
	bool CanBroadcastScan(duckdb::LogicalGet &get);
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
	//! skein_shuffle_join)
	bool IsStageTree(duckdb::LogicalOperator &op);
	//! Whether `op` can be a side of a join that is shuffled: a tree the workers run in stages, or filters and
	//! projections above an aggregate they finish (CanStageAggregate). Otherwise `why` says what it is instead.
	bool IsStageSide(duckdb::LogicalOperator &op, string &why);
	//! Whether the workers can finish `aggr`, each the groups whose keys hash to it: group keys, one grouping set,
	//! states that can be exported and merged, a child they run in stages. skein_shuffle_aggregate is not asked.
	bool CanStageAggregate(duckdb::LogicalAggregate &aggr, string &why);
	//! As ShardSide, where the side the workers share may be any tree they run in stages
	duckdb::optional_idx StageSide(duckdb::LogicalOperator &join);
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
	void PlaceStage(unique_ptr<duckdb::LogicalOperator> &root, unique_ptr<duckdb::LogicalOperator> &slot,
	                PlanStage &stage, StageBuild &build);
	//! Makes a side of `join`, which is in the plan `root`, a stage whose rows go where the keys of the join hash to
	//! (below a projection that computes a key that is no column of the side). Returns the stage, which a
	//! skein_exchange_scan reads in the place of the side, below a projection that drops the computed keys.
	idx_t PlaceSide(unique_ptr<duckdb::LogicalOperator> &root, duckdb::LogicalComparisonJoin &join, idx_t side,
	                StageBuild &build);
	//! `slot`: an aggregate in the plan `root` of `stage` (CanStageAggregate). The part of it that exports states
	//! becomes a stage whose rows go where the group keys hash to; what merges and finalizes them takes its place.
	void PlaceAggregate(unique_ptr<duckdb::LogicalOperator> &root, unique_ptr<duckdb::LogicalOperator> &slot,
	                    PlanStage &stage, StageBuild &build);
	//! Replaces `op` by a gather of what ShipStages makes of it
	bool CutStages(unique_ptr<duckdb::LogicalOperator> &op, const string &kind);
	//! `op`: a filter / projection chain above a join. When rows have to be exchanged for the workers to run it,
	//! cuts at the highest operator they can run, or notes no-join-shuffle with what keeps the join here, and visits
	//! what is left below. False: nothing was done, the join is none of these.
	bool CutJoinTree(unique_ptr<duckdb::LogicalOperator> &op);

	//! Swaps the scan in `slot` for the scan a worker runs in its place and tells `stage` what it reads: as the
	//! scan its workers share the splits of (`shared`), or as one each of them reads in full
	void PlaceSplitScan(unique_ptr<duckdb::LogicalOperator> &slot, PlanStage &stage, bool shared,
	                    vector<SwappedScan> &swapped);
	//! PlaceSplitScan for every scan of `tree`, which ShardScan accepts. `runtime_filters`: the shared scan keeps
	//! what the joins above it tell it while the statement runs.
	void PlaceStageScans(unique_ptr<duckdb::LogicalOperator> &tree, PlanStage &stage, bool runtime_filters,
	                     vector<SwappedScan> &swapped);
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
	//! Runs after Visit and the replacer, never on a trial Cutter; does nothing unless shuffle_aggregate. Bottom up,
	//! for every shuffled aggregate, once: moves the filter / projection chain above its gather and the worker part
	//! of the operator on that chain into the final stage, or the chain up to its highest filter. Notes
	//! shuffle-extended, or no-shuffle-extend with the reason; a shape it does not handle is left alone silently.
	void ExtendShuffles(unique_ptr<duckdb::LogicalOperator> &plan);
	//! `op`: the operator on top of the chain (TOP_N / LIMIT / DISTINCT). False: nothing was changed. Otherwise
	//! a new gather is the child of `op` and all of extend_plan refers to it.
	bool TryExtendShuffle(unique_ptr<duckdb::LogicalOperator> &op);
	//! `op`: an aggregate on top of the chain. The part of it that exports states joins the final stage with the
	//! chain, and `op` becomes what merges the states above a new gather, to which all of extend_plan then refers.
	//! False: nothing was changed.
	bool TryExtendShuffleAggregate(unique_ptr<duckdb::LogicalOperator> &op);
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

	// planner-copy
	//! COPY ... TO a directory over a scan chain: the workers run the COPY and write files of their own, a
	//! gather and what adds up their results take its place. Notes `copy`, or `no-copy` with the reason.
	bool TryCutCopy(unique_ptr<duckdb::LogicalOperator> &op);
};

//! planner-copy, on a worker: gives the files the COPY of `plan` writes names no other worker gives, with the name
//! of the node in them
void NameWorkerFiles(duckdb::LogicalOperator &plan, const string &node_id);

} // namespace skein
